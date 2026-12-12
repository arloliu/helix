package replay

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// atLimitLine is the Warn line for a consumer observed at its pending limit with messages waiting.
// The setting names are spelled out, so a change to them fails the test.
func atLimitLine(cluster types.ClusterID, priority string, pending, limit, undelivered int) checkLine {
	return checkLine{level: "warn", msg: consumerAtPendingLimitLog, attrs: map[string]any{
		"cluster": string(cluster), "priority": priority,
		"pending": pending, "limit": limit, "undelivered": undelivered,
		"settings": "WithMaxAckPending, WithMaxRetryDelay, WithReplayClassifier, WithRetryPolicy",
	}}
}

// offLimitLine is the Info line for a consumer no longer observed at its pending limit with messages waiting.
func offLimitLine(cluster types.ClusterID, priority string, pending, limit, undelivered int) checkLine {
	return checkLine{level: "info", msg: consumerOffPendingLimitLog, attrs: map[string]any{
		"cluster": string(cluster), "priority": priority,
		"pending": pending, "limit": limit, "undelivered": undelivered,
	}}
}

// limitBackend returns a backend without a replayer, enough to call reportPendingLimit,
// and the logger that keeps its lines.
func limitBackend() (*natsBackend, *checkLogger) {
	logger := newCheckLogger()
	cfg := newTestNATSBackendConfig()
	cfg.Logger = logger

	return &natsBackend{config: &cfg}, logger
}

// consumerReads returns the names of the consumers read since the last call, in order.
// A read is sent before the call that made it returns, so after a direct check every read of that check is here.
func consumerReads(s *observedStream) []string {
	var names []string
	for len(s.reads) > 0 {
		names = append(names, <-s.reads)
	}

	return names
}

// TestNATSBackend_PendingLimitIsLoggedWhenItChanges pins the at-limit check on its own, driven with values:
// a Warn on the first read that finds a consumer at its limit with messages waiting,
// an Info on the first read that no longer does, and nothing on a read that finds what the read before it found.
func TestNATSBackend_PendingLimitIsLoggedWhenItChanges(t *testing.T) {
	type durable struct {
		cluster  types.ClusterID
		priority types.PriorityLevel
		label    string
	}
	durables := []durable{
		{types.ClusterA, types.PriorityHigh, "high"}, {types.ClusterA, types.PriorityLow, "low"},
		{types.ClusterB, types.PriorityHigh, "high"}, {types.ClusterB, types.PriorityLow, "low"},
	}
	reads := []struct {
		row                         string
		pending, limit, undelivered int
		met                         bool
	}{
		{"at the limit", 5, 5, 1, true},
		{"over the limit", 6, 5, 1, true},
		{"below the limit", 4, 5, 1, false},
		{"nothing waiting", 5, 5, 0, false},
		{"a limit of zero", 5, 0, 1, false},
		{"a negative limit", 5, -1, 1, false},
	}

	for _, d := range durables {
		name := workerConsumerName(d.label, d.cluster)
		for _, reported := range []bool{false, true} {
			for _, read := range reads {
				t.Run(fmt.Sprintf("%s, %s, reported %v", name, read.row, reported), func(t *testing.T) {
					b, logger := limitBackend()
					atLimit := map[string]bool{name: reported}

					b.reportPendingLimit(atLimit, d.cluster, d.priority, name, read.pending, read.limit, read.undelivered)

					var want []checkLine
					switch {
					case read.met && !reported:
						want = []checkLine{atLimitLine(d.cluster, d.label, read.pending, read.limit, read.undelivered)}
					case !read.met && reported:
						want = []checkLine{offLimitLine(d.cluster, d.label, read.pending, read.limit, read.undelivered)}
					}
					require.Equal(t, want, logger.logged())
					require.Equal(t, map[string]bool{name: read.met}, atLimit)
				})
			}
		}
	}

	t.Run("a sequence of reads", func(t *testing.T) {
		b, logger := limitBackend()
		name := workerConsumerName("high", types.ClusterA)
		atLimit := map[string]bool{}
		reads := []struct {
			pending, limit, undelivered int
			want                        []checkLine
		}{
			{4, 5, 1, nil},
			{5, 5, 1, []checkLine{atLimitLine(types.ClusterA, "high", 5, 5, 1)}},
			{5, 5, 1, nil},
			{4, 5, 1, []checkLine{offLimitLine(types.ClusterA, "high", 4, 5, 1)}},
			{5, 5, 1, []checkLine{atLimitLine(types.ClusterA, "high", 5, 5, 1)}},
			// A limit another process changes between two reads is compared as each read returned it.
			{5, 10, 1, []checkLine{offLimitLine(types.ClusterA, "high", 5, 10, 1)}},
			{10, 10, 1, []checkLine{atLimitLine(types.ClusterA, "high", 10, 10, 1)}},
		}
		for i, read := range reads {
			b.reportPendingLimit(atLimit, types.ClusterA, types.PriorityHigh, name, read.pending, read.limit, read.undelivered)

			require.Equal(t, read.want, logger.logged(), "read %d", i)
		}
	})

	t.Run("one durable's state does not affect another's", func(t *testing.T) {
		b, logger := limitBackend()
		highA, lowA, highB := workerConsumerName("high", types.ClusterA), workerConsumerName("low", types.ClusterA), workerConsumerName("high", types.ClusterB)
		atLimit := map[string]bool{highA: true}

		b.reportPendingLimit(atLimit, types.ClusterA, types.PriorityLow, lowA, 5, 5, 1)
		b.reportPendingLimit(atLimit, types.ClusterB, types.PriorityHigh, highB, 4, 5, 1)

		require.Equal(t, []checkLine{atLimitLine(types.ClusterA, "low", 5, 5, 1)}, logger.logged())
		require.Equal(t, map[string]bool{highA: true, lowA: true}, atLimit)
	})
}

// TestNATSBackend_ConsumerCheckHandsWhatItReadToThePendingLimitCheck pins the hand-over from the consumer check:
// every consumer the check read goes to the at-limit check with the three counts the server returned,
// whether the check compared it, found a setting that differs, or holds no handle for it,
// with one consumer-info request per consumer and no write.
// Each of the three consumers is at its limit with its own values, so values handed over for the wrong one fail the test.
func TestNATSBackend_ConsumerCheckHandsWhatItReadToThePendingLimitCheck(t *testing.T) {
	js := startNATSForTest(t)
	const stream = "LIMIT-HANDOVER"
	r, observed := checkedReplayer(t, js, stream, WithMaxAckPending(1))
	// Built before the fetches, so they write what this worker compares with.
	b, logger := checkedBackend(t, r)
	another := newTestReplayer(t, js, stream, stream, WithMaxAckPending(3))
	highA, lowA := workerConsumerName("high", types.ClusterA), workerConsumerName("low", types.ClusterA)
	highB, lowB := workerConsumerName("high", types.ClusterB), workerConsumerName("low", types.ClusterB)

	// Every message is stored before any consumer exists, so each undelivered count is exact.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	n := 0
	for _, batch := range []struct {
		cluster  types.ClusterID
		priority types.PriorityLevel
		count    int
	}{{types.ClusterA, types.PriorityHigh, 3}, {types.ClusterA, types.PriorityLow, 7}, {types.ClusterB, types.PriorityHigh, 8}} {
		for range batch.count {
			payload := numberedPayload(batch.cluster, n)
			payload.Priority = batch.priority
			require.NoError(t, r.Enqueue(ctx, payload))
			n++
		}
	}
	fetch := func(from *NATSReplayer, cluster types.ClusterID, priority types.PriorityLevel) {
		t.Helper()
		msgs, err := from.DequeueByPriority(ctx, cluster, priority, 1)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
	}

	// Compared, and the same as this process writes: 1 pending, limit 1, 2 waiting.
	fetch(r, types.ClusterA, types.PriorityHigh)
	// Compared, with a limit another process wrote: 3 pending, over the limit of 2, 4 waiting.
	// The other process raises the limit so that three can be delivered, then lowers it below the pending count.
	limitLow := func(limit int) {
		t.Helper()
		handle, err := js.Consumer(ctx, stream, lowA)
		require.NoError(t, err)
		cfg := handle.CachedInfo().Config
		cfg.MaxAckPending = limit
		_, err = js.CreateOrUpdateConsumer(ctx, stream, cfg)
		require.NoError(t, err)
	}
	fetch(r, types.ClusterA, types.PriorityLow)
	limitLow(3)
	for range 2 {
		fetch(r, types.ClusterA, types.PriorityLow)
	}
	limitLow(2)
	// Created by another process, so this one holds no handle and does not compare it: 3 pending, limit 3, 5 waiting.
	for range 3 {
		fetch(another, types.ClusterB, types.PriorityHigh)
	}
	writes := observed.writes.Load()

	b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

	require.Equal(t, []string{highA, lowA}, consumerReads(observed))
	require.Equal(t, []checkLine{
		atLimitLine(types.ClusterA, "high", 1, 1, 2),
		{level: "error", msg: consumerSettingDiffersLog, attrs: map[string]any{
			"cluster": string(types.ClusterA), "consumer": lowA, "setting": "MaxAckPending", "expected": "1", "found": "2",
		}},
		atLimitLine(types.ClusterA, "low", 3, 2, 4),
	}, logger.logged())

	b.checkConsumers(t.Context(), types.ClusterB, map[string]bool{})

	require.Equal(t, []string{highB, lowB}, consumerReads(observed))
	require.Equal(t, []checkLine{atLimitLine(types.ClusterB, "high", 3, 3, 5)}, logger.logged())
	require.Equal(t, writes, observed.writes.Load(), "the checks must write nothing")
}

// TestNATSBackend_PendingLimitLogAndGaugesDescribeTheSameRead pins how the at-limit log
// and the three gauges it shares values with follow their own rules across checks:
// both come from the same read, a failed read withdraws the gauges and leaves the log state as it was,
// and the log follows the undelivered count as well as the pending count and the limit.
func TestNATSBackend_PendingLimitLogAndGaugesDescribeTheSameRead(t *testing.T) {
	js := startNATSForTest(t)
	high := workerConsumerName("high", types.ClusterA)
	gauges := []string{ackPendingGauge, maxAckPendingGauge, undeliveredGauge, mismatchGauge}

	// history accumulates what a test expects of the four gauges of each consumer of cluster A, and checks it.
	type history map[types.PriorityLevel]map[string][]gaugeCall
	expect := func(want history, priority types.PriorityLevel, calls gaugeCalls) {
		for gauge, call := range calls {
			want[priority][gauge] = append(want[priority][gauge], call)
		}
	}
	assertGauges := func(t *testing.T, rec *gaugeRecorder, want history, step string) {
		t.Helper()
		for priority, byGauge := range want {
			for _, gauge := range gauges {
				require.Equal(t, byGauge[gauge], rec.history(priority, gauge), "%s: %s", step, gauge)
			}
		}
	}
	newHistory := func() history {
		return history{types.PriorityHigh: {}, types.PriorityLow: {}}
	}

	t.Run("a consumer at its limit until its held message is settled", func(t *testing.T) {
		r, observed := checkedReplayer(t, js, "LIMIT-SETTLED", WithMaxAckPending(1))
		rec := newGaugeRecorder()
		b, logger := checkedBackend(t, r, WithWorkerMetrics(rec))
		// Three messages and a limit of one, so the undelivered count, 2, differs from both the pending count and the limit.
		// The low-priority consumer is never created.
		enqueueNumbered(t, r, 3)
		held := fetchOne(t, highConsumerOfA(t, r))
		atLimit := map[string]bool{}
		want := newHistory()

		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Equal(t, []checkLine{atLimitLine(types.ClusterA, "high", 1, 1, 2)}, logger.logged(), "the first check")
		expect(want, types.PriorityHigh, reported(1, 1, 2, 0))
		expect(want, types.PriorityLow, withdrawn)
		assertGauges(t, rec, want, "the first check")

		observed.arm(func(context.Context, func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			return nil, errors.New("consumer info unavailable")
		})
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Equal(t, []checkLine{{level: "debug", msg: consumerReadFailedLog, attrs: map[string]any{
			"cluster": string(types.ClusterA), "consumer": high, "error": "consumer info unavailable",
		}}}, logger.logged(), "a check whose read fails")
		expect(want, types.PriorityHigh, withdrawn)
		expect(want, types.PriorityLow, withdrawn)
		assertGauges(t, rec, want, "a check whose read fails")

		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Empty(t, logger.logged(), "a check that finds the consumer still at its limit logs no second Warn")
		expect(want, types.PriorityHigh, reported(1, 1, 2, 0))
		expect(want, types.PriorityLow, withdrawn)
		assertGauges(t, rec, want, "the check after the failed one")

		// DoubleAck waits for the server's reply, so the next read finds the message settled.
		require.NoError(t, held.DoubleAck(t.Context()))
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Equal(t, []checkLine{offLimitLine(types.ClusterA, "high", 0, 1, 2)}, logger.logged(), "the check after the settle")
		// Nothing fetched the two waiting messages.
		expect(want, types.PriorityHigh, reported(0, 1, 2, 0))
		expect(want, types.PriorityLow, withdrawn)
		assertGauges(t, rec, want, "the check after the settle")
	})

	t.Run("a consumer at its limit with nothing waiting", func(t *testing.T) {
		r, _ := checkedReplayer(t, js, "LIMIT-NOTHING-WAITING", WithMaxAckPending(1))
		rec := newGaugeRecorder()
		b, logger := checkedBackend(t, r, WithWorkerMetrics(rec))
		enqueueNumbered(t, r, 2)
		handle := highConsumerOfA(t, r)
		held := fetchOne(t, handle)
		atLimit := map[string]bool{}
		want := newHistory()

		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Equal(t, []checkLine{atLimitLine(types.ClusterA, "high", 1, 1, 1)}, logger.logged(), "the first check")
		expect(want, types.PriorityHigh, reported(1, 1, 1, 0))
		expect(want, types.PriorityLow, withdrawn)
		assertGauges(t, rec, want, "the first check")

		require.NoError(t, held.DoubleAck(t.Context()))
		fetchOne(t, handle) // the second message, left unsettled
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		// The pending count is at the limit again, and the Info is logged because nothing waits behind it.
		require.Equal(t, []checkLine{offLimitLine(types.ClusterA, "high", 1, 1, 0)}, logger.logged(), "the check with nothing waiting")
		expect(want, types.PriorityHigh, reported(1, 1, 0, 0))
		expect(want, types.PriorityLow, withdrawn)
		assertGauges(t, rec, want, "the check with nothing waiting")
	})

	t.Run("a consumer the check does not read keeps what was logged", func(t *testing.T) {
		const stream = "LIMIT-UNREAD"
		r, _ := checkedReplayer(t, js, stream, WithMaxAckPending(1))
		b, logger := checkedBackend(t, r)
		enqueueNumbered(t, r, 3)
		fetchOne(t, highConsumerOfA(t, r))
		atLimit := map[string]bool{}
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)
		require.Equal(t, []checkLine{atLimitLine(types.ClusterA, "high", 1, 1, 2)}, logger.logged())

		require.NoError(t, js.DeleteConsumer(t.Context(), stream, high))
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Empty(t, logger.logged(), "a consumer that does not exist")
		require.Equal(t, map[string]bool{high: true}, atLimit)

		// Created again at its limit, the consumer gets no second Warn: the one logged before it was deleted stands.
		r.invalidateConsumer(high)
		fetchOne(t, highConsumerOfA(t, r))
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Empty(t, logger.logged(), "a consumer created again at its limit")
		require.Equal(t, map[string]bool{high: true}, atLimit)

		require.NoError(t, r.Close())
		b.checkConsumers(t.Context(), types.ClusterA, atLimit)

		require.Empty(t, logger.logged(), "a closed replayer")
		require.Equal(t, map[string]bool{high: true}, atLimit)
	})

	// The docs' example of a limit one process changed while another still exports the old one.
	t.Run("the condition evaluated per process and then aggregated", func(t *testing.T) {
		old, changed := newGaugeRecorder(), newGaugeRecorder()
		report := func(rec *gaugeRecorder, pending, limit, undelivered int) {
			rec.SetReplayConsumerAckPending(types.ClusterA, types.PriorityHigh, pending)
			rec.SetReplayConsumerMaxAckPending(types.ClusterA, types.PriorityHigh, limit)
			rec.SetReplayConsumerUndelivered(types.ClusterA, types.PriorityHigh, undelivered)
		}
		report(old, 0, 1000, 5)
		report(changed, 10, 10, 5)
		valueOf := func(rec *gaugeRecorder, gauge string) int { return rec.last(types.PriorityHigh)[gauge].value }
		inProcess := func(rec *gaugeRecorder) bool {
			return atPendingLimit(valueOf(rec, ackPendingGauge), valueOf(rec, maxAckPendingGauge), valueOf(rec, undeliveredGauge))
		}
		maxOf := func(gauge string) int { return max(valueOf(old, gauge), valueOf(changed, gauge)) }

		require.True(t, inProcess(old) || inProcess(changed), "evaluated per process, then aggregated")
		require.False(t, atPendingLimit(maxOf(ackPendingGauge), maxOf(maxAckPendingGauge), maxOf(undeliveredGauge)), "evaluated on the maxima")

		// The process that reads the changed limit logs the Warn.
		b, logger := limitBackend()
		b.reportPendingLimit(map[string]bool{}, types.ClusterA, types.PriorityHigh, high, 10, 10, 5)
		require.Equal(t, []checkLine{atLimitLine(types.ClusterA, "high", 10, 10, 5)}, logger.logged())
	})
}

// TestNATSBackend_RunningWorkerLogsThePendingLimitOnce pins that a running worker keeps what it logged from one check to the next:
// a consumer that stays at its limit is logged once, not on every check.
func TestNATSBackend_RunningWorkerLogsThePendingLimitOnce(t *testing.T) {
	js := startNATSForTest(t)
	r, observed := checkedReplayer(t, js, "LIMIT-RUNNING", WithMaxAckPending(1))
	b, logger := checkedBackend(t, r)
	gateClosed(b)
	enqueueNumbered(t, r, 3)
	fetchOne(t, highConsumerOfA(t, r))
	seam, clock, stop := startChecking(t, b)

	observed.awaitCheck(t, "the check at start")
	clock.advance(consumerCheckInterval)
	seam.tick(t, natsHousekeepingLoop, types.ClusterA)
	observed.awaitCheck(t, "the check after the interval")
	stop()

	require.Equal(t, []checkLine{atLimitLine(types.ClusterA, "high", 1, 1, 2)}, logger.logged())
}
