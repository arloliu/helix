package replay

import (
	"context"
	"errors"
	"maps"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

// budgetReplayer returns a replayer that reads its stream state from stream.
func budgetReplayer(stream jetstream.Stream) *NATSReplayer {
	return &NATSReplayer{stream: stream, config: NATSReplayerConfig{SubjectPrefix: "budget"}}
}

// budgetBackend returns a NATS backend on replayer that reports the depth to gauge
// and starts with the dead-letter counts in deadLetters.
// It runs RetryWhileRetained with a budget of two verdicts and a classifier that dead-letters every error,
// and it has no eviction watch.
func budgetBackend(replayer *NATSReplayer, gauge types.MetricsCollector, deadLetters map[uint64]int) *natsBackend {
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = gauge
	cfg.RetryPolicy = RetryWhileRetained
	cfg.MaxAttempts = 2
	cfg.Classifier = func(error) ReplayDisposition { return DispositionDeadLetter }

	return &natsBackend{replayer: replayer, config: &cfg, deadLetters: deadLetters, stopCh: make(chan struct{})}
}

// budgetStreamInfo is a stream state whose first sequence is firstSeq and whose cluster A subjects hold subjects messages.
func budgetStreamInfo(firstSeq, subjects uint64) *jetstream.StreamInfo {
	return &jetstream.StreamInfo{State: jetstream.StreamState{
		FirstSeq: firstSeq,
		Subjects: map[string]uint64{"budget.high.A": subjects},
	}}
}

// settleLog records, in order, how a test's deliveries were settled and which drops were reported.
// The executor of one test runs on a goroutine of its own, so the log takes a lock.
type settleLog struct {
	mu      sync.Mutex
	entries []string
}

func (l *settleLog) add(entry string) {
	l.mu.Lock()
	l.entries = append(l.entries, entry)
	l.mu.Unlock()
}

func (l *settleLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.entries...)
}

// loggedSeq is the stream sequence of every delivery a settleLog builds.
const loggedSeq = 7

// delivery returns a delivery of the message at stream sequence loggedSeq whose settle calls are written to l.
func (l *settleLog) delivery(deliveryCount uint64) ReplayMessage {
	return ReplayMessage{
		Payload:          numberedPayload(types.ClusterA, loggedSeq),
		ackFunc:          func() error { l.add("ack"); return nil },
		nakFunc:          func() error { l.add("nak"); return nil },
		nakWithDelayFunc: func(time.Duration) error { l.add("nak"); return nil },
		termFunc:         func() error { l.add("term"); return nil },
		DeliveryCount:    deliveryCount,
		StreamSequence:   loggedSeq,
	}
}

// A successful depth read releases the dead-letter count of every sequence below the stream's first sequence,
// without the eviction watch, and keeps the count at the first sequence and above it.
// It takes the first sequence from the reply of the depth read itself and sends no request of its own.
func TestNATSBackend_DepthReadReleasesBudgetsBelowTheFirstSequence(t *testing.T) {
	stream := &infoStream{info: budgetStreamInfo(5, 2)}
	gauge := newDepthGauge()
	b := budgetBackend(budgetReplayer(stream), gauge, map[uint64]int{3: 1, 4: 2, 5: 1, 9: 3})

	b.reportDepth(t.Context(), types.ClusterA)

	require.Equal(t, map[uint64]int{5: 1, 9: 3}, b.deadLetters,
		"the stream no longer holds sequences 3 and 4, so their counts are released; 5 and 9 keep theirs")
	require.Equal(t, 2, gauge.next(t, "the depth of the read"))
	require.Empty(t, gauge.reported, "one read reports one depth")
	require.Equal(t, int32(1), stream.calls.Load(), "the release adds no request to the depth read")
	require.Zero(t, b.replayer.settled.Load(), "a release is not a settlement")
}

// A depth read that fails, whether the request fails or the count does not fit an int, releases nothing and sets no gauge;
// the next read that succeeds releases what the failed ones left.
func TestNATSBackend_FailedDepthReadReleasesNoBudget(t *testing.T) {
	stream := &infoStream{err: errors.New("stream info refused")}
	gauge := newDepthGauge()
	b := budgetBackend(budgetReplayer(stream), gauge, map[uint64]int{3: 1})

	b.reportDepth(t.Context(), types.ClusterA)
	require.Empty(t, gauge.reported, "a failed request sets no gauge")
	require.Equal(t, map[uint64]int{3: 1}, b.deadLetters, "and releases nothing")

	stream.err = nil
	stream.info = budgetStreamInfo(5, uint64(math.MaxInt)+1)
	b.reportDepth(t.Context(), types.ClusterA)
	require.Empty(t, gauge.reported, "a count that does not fit an int sets no gauge")
	require.Equal(t, map[uint64]int{3: 1}, b.deadLetters, "and releases nothing either")

	stream.info = budgetStreamInfo(5, 1)
	b.reportDepth(t.Context(), types.ClusterA)
	require.Equal(t, 1, gauge.next(t, "the depth of the successful read"))
	require.Empty(t, b.deadLetters, "the successful read releases the count below the first sequence")
}

// A depth read can release the count of a delivery the worker is still executing,
// when the stream's first sequence has passed the message meanwhile, for instance because the stream was purged.
// The held delivery's verdict then starts a new count: it is NAK'd instead of terminated, and no drop is reported.
//
// The count it leaves is keyed by stream sequence only.
// Until a later depth read releases it, a different message at the same sequence of a stream deleted and created again
// starts from it and is terminated on its first verdict.
// That is a stated limit of the budget, see "Recreating or restoring the replay stream" in docs/replay-system.md;
// a change that removes it updates this test.
func TestNATSBackend_ReleasedBudgetOfAHeldDeliveryStartsAgain(t *testing.T) {
	stream := &infoStream{info: budgetStreamInfo(8, 0)}
	b := budgetBackend(budgetReplayer(stream), newDepthGauge(), map[uint64]int{})
	log := &settleLog{}
	b.config.OnDrop = func(types.ReplayPayload, error) { log.add("drop") }
	poison := errors.New("poison")

	b.settleRetained(log.delivery(1), poison)
	require.Equal(t, []string{"nak"}, log.snapshot(), "the first verdict of a budget of two is retried")
	require.Equal(t, map[uint64]int{7: 1}, b.deadLetters)

	entered := make(chan struct{})
	release := make(chan struct{})
	releaseHeld := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseHeld)
	b.execute = func(context.Context, types.ReplayPayload) error {
		close(entered)
		<-release

		return poison
	}
	returned := inBackground(func() { b.processMessages(t.Context(), []ReplayMessage{log.delivery(2)}, true) })
	awaitClosed(t, entered, "the second delivery must reach the executor")

	b.reportDepth(t.Context(), types.ClusterA)
	b.dlMu.Lock()
	whileHeld := maps.Clone(b.deadLetters)
	b.dlMu.Unlock()
	require.Empty(t, whileHeld, "the read releases the count while its delivery is held")

	releaseHeld()
	awaitClosed(t, returned, "processMessages must return once the held attempt has failed")
	require.Equal(t, []string{"nak", "nak"}, log.snapshot(), "the held delivery's verdict counts 1 again: NAK, no Term, no drop")
	require.Equal(t, map[uint64]int{7: 1}, b.deadLetters, "and leaves a count of 1 behind")

	b.settleRetained(log.delivery(1), poison)
	require.Equal(t, []string{"nak", "nak", "term", "drop"}, log.snapshot(),
		"a different message at sequence 7 starts from the count left behind and is terminated on its first verdict")
}

// A depth read filtered to one cluster carries the first sequence of the whole stream,
// so the read of either cluster can release the counts of both.
func TestNATSReplayer_ClusterDepthReadCarriesTheStreamsFirstSequence(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "FIRSTSEQ", "firstseq")
	ctx := t.Context()
	for _, subject := range []string{"firstseq.high.A", "firstseq.high.B", "firstseq.high.A", "firstseq.low.A"} {
		publishRawBytes(t, js, subject, []byte("x"))
	}

	// Remove sequence 1, a message for cluster A, by acknowledging it.
	// DoubleAck returns once the server has answered, so one read after it is enough.
	first := fetchOne(t, highConsumerOfA(t, r))
	meta, err := first.Metadata()
	require.NoError(t, err)
	require.Equal(t, uint64(1), meta.Sequence.Stream)
	require.NoError(t, first.DoubleAck(ctx))

	depthA, infoA, err := r.clusterDepth(ctx, types.ClusterA)
	require.NoError(t, err)
	depthB, infoB, err := r.clusterDepth(ctx, types.ClusterB)
	require.NoError(t, err)
	require.Equal(t, 2, depthA, "cluster A holds sequences 3 and 4")
	require.Equal(t, 1, depthB, "cluster B holds sequence 2")
	require.Equal(t, uint64(2), infoA.State.FirstSeq, "the first sequence of the stream, held by cluster B")
	require.Equal(t, uint64(2), infoB.State.FirstSeq)
}

// A count survives a stream that is deleted and created again under a running worker.
// The budget is keyed by stream sequence only, and the first sequence of the new stream is not above the old count's sequence,
// so the depth read keeps the count and a new message at that sequence inherits it.
// That is a stated limit of the budget, see "Recreating or restoring the replay stream" in docs/replay-system.md;
// a change that removes it updates this test.
func TestNATSBackend_BudgetCountSurvivesARecreatedStream(t *testing.T) {
	js := startNATSForTest(t)
	ctx := t.Context()
	r := newTestReplayer(t, js, "RECREATED", "recreated")
	gauge := newDepthGauge()
	b := budgetBackend(r, gauge, map[uint64]int{7: 1})

	require.NoError(t, js.DeleteStream(ctx, "RECREATED"))
	newTestReplayer(t, js, "RECREATED", "recreated") // creates the stream again
	for range 7 {
		publishRawBytes(t, js, "recreated.high.A", []byte("x"))
	}

	b.reportDepth(ctx, types.ClusterA)
	require.Equal(t, 7, gauge.next(t, "the depth of the recreated stream"), "the read of the new stream succeeded")
	require.Equal(t, map[uint64]int{7: 1}, b.deadLetters, "and kept the count at sequence 7")

	var terms int
	b.settleRetained(ReplayMessage{
		Payload:          numberedPayload(types.ClusterA, 7),
		nakWithDelayFunc: func(time.Duration) error { return nil },
		termFunc:         func() error { terms++; return nil },
		DeliveryCount:    1,
		StreamSequence:   7,
	}, errors.New("poison"))
	require.Equal(t, 1, terms, "the new message at sequence 7 is terminated on its first verdict of a budget of two")
}

// PendingByCluster keeps its results, its errors and the order of its checks.
func TestNATSReplayer_PendingByClusterContract(t *testing.T) {
	infoErr := errors.New("stream info refused")
	tests := []struct {
		name    string
		r       *NATSReplayer
		cluster types.ClusterID
		closed  bool
		want    int
		wantErr func(t *testing.T, err error)
	}{
		{
			name:    "an invalid cluster on a closed replayer is a validation error",
			r:       budgetReplayer(&infoStream{info: budgetStreamInfo(1, 1)}),
			cluster: "C",
			closed:  true,
			wantErr: func(t *testing.T, err error) { require.ErrorIs(t, err, types.ErrInvalidCluster) },
		},
		{
			name:    "a closed replayer",
			r:       budgetReplayer(&infoStream{info: budgetStreamInfo(1, 1)}),
			cluster: types.ClusterA,
			closed:  true,
			wantErr: func(t *testing.T, err error) { require.ErrorIs(t, err, types.ErrSessionClosed) },
		},
		{
			name:    "a replayer without a stream",
			r:       &NATSReplayer{},
			cluster: types.ClusterA,
			wantErr: func(t *testing.T, err error) { require.ErrorContains(t, err, "not initialized") },
		},
		{
			name:    "a failed stream info request is wrapped",
			r:       budgetReplayer(&infoStream{err: infoErr}),
			cluster: types.ClusterA,
			wantErr: func(t *testing.T, err error) {
				require.ErrorIs(t, err, infoErr)
				require.ErrorContains(t, err, "failed to get stream info")
			},
		},
		{
			name: "a count that does not fit an int",
			r: budgetReplayer(&infoStream{info: &jetstream.StreamInfo{State: jetstream.StreamState{
				Subjects: map[string]uint64{"budget.high.A": uint64(math.MaxInt), "budget.low.A": 1},
			}}}),
			cluster: types.ClusterA,
			wantErr: func(t *testing.T, err error) { require.ErrorContains(t, err, "overflows platform int") },
		},
		{
			name:    "no matching subject",
			r:       budgetReplayer(&infoStream{info: &jetstream.StreamInfo{State: jetstream.StreamState{FirstSeq: 4}}}),
			cluster: types.ClusterB,
			want:    0,
		},
		{
			name: "the counts of both priorities are summed",
			r: budgetReplayer(&infoStream{info: &jetstream.StreamInfo{State: jetstream.StreamState{
				FirstSeq: 4,
				Subjects: map[string]uint64{"budget.high.B": 2, "budget.low.B": 3},
			}}}),
			cluster: types.ClusterB,
			want:    5,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.r.closed.Store(tt.closed)

			got, err := tt.r.PendingByCluster(t.Context(), tt.cluster)

			if tt.wantErr != nil {
				tt.wantErr(t, err)
				require.Zero(t, got)

				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}

	t.Run("a cancelled context", func(t *testing.T) {
		r := newTestReplayer(t, startNATSForTest(t), "CANCELLED", "cancelled")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		got, err := r.PendingByCluster(ctx, types.ClusterA)

		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, got)
	})
}

// TestNATSBackend_SentTermThatDoesNotSettleReportsTheDropAgain shows what this worker does
// when a message it sent a Term for is delivered again, as it is when the Term never reaches the server:
// the Term released the dead-letter count, so the message starts a new one and is reported a second time,
// and a later successful replay of it is acknowledged and reported as well.
// It shows the worker's own handling of the deliveries it is given, not any delivery guarantee.
func TestNATSBackend_SentTermThatDoesNotSettleReportsTheDropAgain(t *testing.T) {
	log := &settleLog{}
	b := budgetBackend(budgetReplayer(nil), metrics.NewNopMetrics(), map[uint64]int{})
	fail := true
	b.execute = func(context.Context, types.ReplayPayload) error {
		if fail {
			return errors.New("poison")
		}

		return nil
	}
	b.config.OnDrop = func(types.ReplayPayload, error) { log.add("drop") }
	b.config.OnSuccess = func(types.ReplayPayload) { log.add("success") }
	deliver := func(deliveryCount uint64) {
		b.processMessages(t.Context(), []ReplayMessage{log.delivery(deliveryCount)}, true)
	}

	deliver(1)
	deliver(2)
	require.Equal(t, []string{"nak", "term", "drop"}, log.snapshot(), "the second verdict spends the budget")
	require.Empty(t, b.deadLetters, "the sent Term released the count")

	deliver(3)
	deliver(4)
	require.Equal(t, []string{"nak", "term", "drop", "nak", "term", "drop"}, log.snapshot(),
		"delivered again, the message starts a new count and is reported a second time")

	fail = false
	deliver(5)
	require.Equal(t, []string{"nak", "term", "drop", "nak", "term", "drop", "ack", "success"}, log.snapshot(),
		"and it can still be replayed after two reports")
}
