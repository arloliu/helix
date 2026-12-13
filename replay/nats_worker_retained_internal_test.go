package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

// tickSeam stands in for natsBackend.loopTicks.
// It hands each background loop of each cluster its own unbuffered tick channel,
// so a pass after the one at start runs only when a test sends a tick, never on a clock.
// A seam that is sent no tick keeps a loop to its first pass.
type tickSeam struct {
	mu    sync.Mutex
	loops map[tickedLoopKey]*tickedLoop
	// handed is the channel each loop was given when it asked, by the loop and the cluster it named.
	handed map[tickedLoopKey]<-chan time.Time
}

type tickedLoopKey struct {
	loop    natsLoop
	cluster types.ClusterID
}

// tickedLoop is what the seam holds for one loop of one cluster.
type tickedLoop struct {
	ticks    chan time.Time
	stopped  chan struct{} // closed by the stop function the loop was given: the loop will not receive again
	interval time.Duration // the interval the loop asked for
}

func newTickSeam() *tickSeam {
	return &tickSeam{loops: make(map[tickedLoopKey]*tickedLoop), handed: make(map[tickedLoopKey]<-chan time.Time)}
}

// of returns the entry for a loop, creating it on first use, so a test may tick a loop before the loop has asked.
func (s *tickSeam) of(loop natsLoop, cluster types.ClusterID) *tickedLoop {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := tickedLoopKey{loop: loop, cluster: cluster}
	if s.loops[key] == nil {
		s.loops[key] = &tickedLoop{ticks: make(chan time.Time), stopped: make(chan struct{})}
	}

	return s.loops[key]
}

// ticks implements the natsBackend.loopTicks seam.
func (s *tickSeam) ticks(loop natsLoop, cluster types.ClusterID, interval time.Duration) (<-chan time.Time, func()) {
	l := s.of(loop, cluster)
	s.mu.Lock()
	l.interval = interval
	s.handed[tickedLoopKey{loop: loop, cluster: cluster}] = l.ticks
	s.mu.Unlock()

	return l.ticks, sync.OnceFunc(func() { close(l.stopped) })
}

// handedTo returns the channel a loop was given when it asked for its ticks, nil if it has not asked.
func (s *tickSeam) handedTo(loop natsLoop, cluster types.ClusterID) <-chan time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.handed[tickedLoopKey{loop: loop, cluster: cluster}]
}

// intervalOf returns the interval a loop asked for, zero if it has not asked yet.
func (s *tickSeam) intervalOf(loop natsLoop, cluster types.ClusterID) time.Duration {
	l := s.of(loop, cluster)
	s.mu.Lock()
	defer s.mu.Unlock()

	return l.interval
}

// tick forces one pass of a loop.
// A loop receives only between passes, so an accepted tick also proves that the pass before it has finished.
// It also starts another pass, so a test that counts what the passes did sends no tick more than it counts.
// The send cannot hang: it fails the test if the loop has exited, or has not taken the tick within eventTimeout.
func (s *tickSeam) tick(t *testing.T, loop natsLoop, cluster types.ClusterID) {
	t.Helper()

	l := s.of(loop, cluster)
	select {
	case l.ticks <- time.Time{}:
	case <-l.stopped:
		t.Fatalf("loop %d of cluster %s exited before the tick", loop, cluster)
	case <-time.After(eventTimeout):
		t.Fatalf("loop %d of cluster %s did not take the tick", loop, cluster)
	}
}

// released reports whether a loop has called the stop function it was given with its ticks, which it does as it returns.
// Once start has returned, a loop that has not released its ticks never will.
func (s *tickSeam) released(loop natsLoop, cluster types.ClusterID) bool {
	select {
	case <-s.of(loop, cluster).stopped:
		return true
	default:
		return false
	}
}

// runStart runs b.start for cluster A on a stop channel and a wait group of its own.
// It returns the function that closes the stop channel and a channel that closes when start has returned.
// The cleanup startWorker registers stops the worker and waits for start to return,
// so a test registers the release of anything it parks after this call, and the release then runs first.
func runStart(t *testing.T, b *natsBackend) (stop func(), returned <-chan struct{}) {
	t.Helper()

	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	b.stopCh, b.wg = stopCh, &wg
	h := startWorker(t, b, stopCh, &wg, nil)

	return func() { h.once.Do(func() { close(stopCh) }) }, inBackground(wg.Wait)
}

// eventHistory reads what a worker goroutine and its fakes report, in order, and keeps every event it has read,
// so a test can wait for one event and still assert on the whole history once the worker has stopped.
type eventHistory struct {
	events chan testEvent // buffered well past what any test reports, so a reporter never waits for the test
	seen   []testEvent
}

func newEventHistory() *eventHistory {
	return &eventHistory{events: make(chan testEvent, 256)}
}

// await reads events until want has been read.
func (h *eventHistory) await(t *testing.T, want testEvent) {
	t.Helper()

	for {
		ev := recvEvent(t, h.events, fmt.Sprintf("%s of message %d", want.kind, want.id))
		h.seen = append(h.seen, ev)
		if ev == want {
			return
		}
	}
}

// awaitCount reads events until n of the given kind have been read since the test began.
func (h *eventHistory) awaitCount(t *testing.T, kind string, n int) {
	t.Helper()

	count := 0
	for _, ev := range h.seen {
		if ev.kind == kind {
			count++
		}
	}
	for count < n {
		ev := recvEvent(t, h.events, fmt.Sprintf("%s event %d of %d", kind, count+1, n))
		h.seen = append(h.seen, ev)
		if ev.kind == kind {
			count++
		}
	}
}

// complete returns every event reported, in order.
// Call it once start has returned: nothing reports after that, so what is buffered is all there is.
func (h *eventHistory) complete() []testEvent {
	for {
		select {
		case ev := <-h.events:
			h.seen = append(h.seen, ev)
		default:
			return h.seen
		}
	}
}

// countEvents returns how often want occurs in history.
func countEvents(history []testEvent, want testEvent) int {
	count := 0
	for _, ev := range history {
		if ev == want {
			count++
		}
	}

	return count
}

// marksAfter returns how many in-progress marks history holds for message id after the first occurrence of settle.
// It fails the test if settle is not in history, so a test cannot pass on a settlement that never happened.
func marksAfter(t *testing.T, history []testEvent, settle testEvent, id int) int {
	t.Helper()

	at := slices.Index(history, settle)
	require.GreaterOrEqualf(t, at, 0, "%s of message %d is not in the history %v", settle.kind, settle.id, history)

	return countEvents(history[at:], testEvent{kind: "progress", id: id})
}

// leasedBackend returns a backend that keeps a lease per cluster, as the backend of a constructed worker does,
// and that fetches batches in order from cluster A's high and low consumers alike.
// Its background loops run a pass only when the test sends a tick, and its poll wait never fires: the test stops the worker.
func leasedBackend(cfg *WorkerConfig, batches ...jetstream.MessageBatch) (*natsBackend, *tickSeam) {
	consumer := &fakeFetchConsumer{batches: batches}
	replayer := newReplayerWithFakeConsumers(map[string]jetstream.Consumer{
		workerConsumerName("high", types.ClusterA): consumer,
		workerConsumerName("low", types.ClusterA):  consumer,
	})
	seam := newTickSeam()
	if cfg.Classifier == nil {
		cfg.Classifier = DefaultReplayClassifier
	}

	return &natsBackend{
		replayer:    replayer,
		config:      cfg,
		execute:     func(context.Context, types.ReplayPayload) error { return nil },
		deadLetters: make(map[uint64]int),
		backoffWait: func(time.Duration) <-chan time.Time { return nil },
		loopTicks:   seam.ticks,
		leases:      map[types.ClusterID]*natsLease{types.ClusterA: newNATSLease(), types.ClusterB: newNATSLease()},
	}, seam
}

// holdInFirstAttempt makes the worker's first attempt report itself and then wait for its context,
// so the worker holds the whole fetched batch until it is stopped, and Stop then NAKs every message of it.
// The returned channel closes once the worker is inside that attempt.
func holdInFirstAttempt(t *testing.T, b *natsBackend, history *eventHistory) <-chan struct{} {
	t.Helper()

	b.config.ExecuteTimeout = time.Hour // only Stop ends the attempt
	entered := make(chan struct{})
	b.execute = func(ctx context.Context, payload types.ReplayPayload) error {
		history.events <- testEvent{kind: "execute", id: payloadTestID(t, payload)}
		close(entered)
		<-ctx.Done()

		return ctx.Err()
	}

	return entered
}

// holdBehindGate lets the worker fetch and then closes the gate,
// so the worker holds the whole fetched batch behind the gate until it is stopped, and Stop then NAKs every message of it.
// The poll interval is far longer than any AckWait, so nothing the hold loop does on its own cadence can keep a message alive.
// The returned channel closes once the worker is waiting at the gate.
func holdBehindGate(_ *testing.T, b *natsBackend, _ *eventHistory) <-chan struct{} {
	b.config.PollInterval = time.Hour

	return closeGateAfterTheFetch(b)
}

// TestNATSBackend_HeldBatchIsMarkedAtHandOverAndOnEveryLeaseTick proves what keeps a fetched batch from being redelivered:
// every message of it is marked in progress once when the batch is handed to the worker, before the first attempt,
// and once more on every tick of the cluster's lease loop for as long as the worker holds it.
// That holds under both retry policies, and whether the batch waits behind a slow attempt or behind a closed gate.
func TestNATSBackend_HeldBatchIsMarkedAtHandOverAndOnEveryLeaseTick(t *testing.T) {
	const (
		batchSize = 3
		sweeps    = 3
		ackWait   = 3 * time.Second
	)

	tests := []struct {
		name   string
		policy ReplayRetryPolicy
		// hold keeps the worker on the fetched batch until it is stopped; the channel closes once the worker is there.
		hold func(t *testing.T, b *natsBackend, history *eventHistory) <-chan struct{}
	}{
		{name: "RetryWhileRetained, the first attempt blocks", policy: RetryWhileRetained, hold: holdInFirstAttempt},
		{name: "RetryBounded, the first attempt blocks", policy: RetryBounded, hold: holdInFirstAttempt},
		{name: "the gate closes after the fetch", policy: RetryWhileRetained, hold: holdBehindGate},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			history := newEventHistory()
			cfg := newTestNATSBackendConfig()
			cfg.RetryPolicy = tt.policy
			b, seam := leasedBackend(&cfg, fakeBatchWithTrackedMessages(t, batchSize, nil, history.events))
			b.replayer.config.AckWait = ackWait
			held := tt.hold(t, b, history)
			stop, returned := runStart(t, b)

			history.awaitCount(t, "progress", batchSize)
			awaitClosed(t, held, "the worker never came to hold the fetched batch")

			// No tick beyond the sweeps counted below: an accepted tick starts a sweep.
			for range sweeps {
				seam.tick(t, natsLeaseLoop, types.ClusterA)
			}
			history.awaitCount(t, "progress", batchSize*(1+sweeps))

			stop()
			awaitClosed(t, returned, "start must return once the worker is stopped")
			all := history.complete()

			handOver := make([]testEvent, batchSize)
			for id := range handOver {
				handOver[id] = testEvent{kind: "progress", id: id}
			}
			require.Equal(t, handOver, all[:batchSize], "the whole batch is marked before anything else is done with it")
			for id := range batchSize {
				require.Equal(t, 1+sweeps, countEvents(all, testEvent{kind: "progress", id: id}),
					"message %d is marked at the hand-over and by each sweep, and by nothing else", id)
				require.Equal(t, 1, countEvents(all, testEvent{kind: "nak", id: id}), "Stop returns message %d once", id)
			}
			require.Equal(t, ackWait/3, seam.intervalOf(natsLeaseLoop, types.ClusterA), "the lease is swept every third of AckWait")
		})
	}
}

// TestNATSBackend_FailedMarksAreCountedAndLoggedOncePerOperation proves how a mark the server did not get is reported:
// one Debug line with the number that failed for a hand-over, one for a sweep, and none for a sweep in which every mark was sent.
func TestNATSBackend_FailedMarksAreCountedAndLoggedOncePerOperation(t *testing.T) {
	const batchSize = 3

	history := newEventHistory()
	msgs := trackedMsgs(t, batchSize, history.events)
	for _, msg := range msgs {
		// The first two marks of each message fail: the one of the hand-over and the one of the first sweep.
		var marks atomic.Int32
		msg.after = func(ev testEvent) error {
			if ev.kind == "progress" && marks.Add(1) <= 2 {
				return errors.New("mark refused")
			}

			return nil
		}
	}
	logger := &recordingWorkerLogger{}
	cfg := newTestNATSBackendConfig()
	cfg.Logger = logger
	b, seam := leasedBackend(&cfg, trackedBatch(msgs...))
	held := holdInFirstAttempt(t, b, history)
	stop, returned := runStart(t, b)
	awaitClosed(t, held, "the worker never came to hold the fetched batch")

	// Two sweeps: the first fails every mark, the second sends every one.
	for range 2 {
		seam.tick(t, natsLeaseLoop, types.ClusterA)
	}
	history.awaitCount(t, "progress", 3*batchSize)

	// start joins the lease loop, so every line the loop logs has been logged once it returns.
	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	lines := logger.matching("debug", "failed to mark held replay messages in progress")
	require.Len(t, lines, 2, "one line for the hand-over, one for the sweep that failed, none for the sweep that did not")
	for _, line := range lines {
		require.Contains(t, line, fmt.Sprint("failed", batchSize), "the line carries the number of marks that failed")
	}
}

// TestLeaseInterval pins the time between two sweeps of a lease for every kind of AckWait a replayer can carry.
// The floor is what keeps the lease loop's ticker from being asked for a zero interval, which panics.
func TestLeaseInterval(t *testing.T) {
	tests := []struct {
		name    string
		ackWait time.Duration
		want    time.Duration
	}{
		{name: "unset is read as the default", ackWait: 0, want: 10 * time.Second},
		{name: "negative is read as the default", ackWait: -time.Second, want: 10 * time.Second},
		{name: "the default", ackWait: 30 * time.Second, want: 10 * time.Second},
		{name: "a third of one second", ackWait: time.Second, want: time.Second / 3},
		{name: "a third that rounds to zero", ackWait: time.Nanosecond, want: 10 * time.Millisecond},
		{name: "a third that rounds to zero, 2ns", ackWait: 2 * time.Nanosecond, want: 10 * time.Millisecond},
		{name: "a third of one nanosecond", ackWait: 3 * time.Nanosecond, want: 10 * time.Millisecond},
		{name: "a third just under the floor", ackWait: 29 * time.Millisecond, want: 10 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := leaseInterval(tt.ackWait)

			require.Equal(t, tt.want, got)
			require.Positive(t, got, "a ticker panics on an interval that is not positive")
		})
	}
}

// TestNATSBackend_NoMarkFollowsASettle proves a message leaves its lease before its settle is published,
// whichever settle it is and whether or not the publish succeeds:
// while the settle call is held open, the sweeps that run mark the message still held and not the one being settled.
// A mark that reached the server after a delayed NAK would replace the delay with a full AckWait.
func TestNATSBackend_NoMarkFollowsASettle(t *testing.T) {
	attemptFailed := errors.New("attempt failed")
	tests := []struct {
		name       string
		settle     string // the event of the settle under test
		attemptErr error
		configure  func(cfg *WorkerConfig)
	}{
		{name: "acknowledge", settle: "ack", configure: func(*WorkerConfig) {}},
		{name: "terminate", settle: "term", attemptErr: attemptFailed, configure: func(cfg *WorkerConfig) {
			cfg.RetryPolicy = RetryWhileRetained
			cfg.Classifier = func(error) ReplayDisposition { return DispositionDeadLetter }
			cfg.MaxAttempts = 1
		}},
		{name: "plain NAK", settle: "nak", attemptErr: attemptFailed, configure: func(cfg *WorkerConfig) {
			cfg.RetryPolicy = RetryBounded
			cfg.RetryDelay = 0 // no delay to ask for
		}},
		{name: "delayed NAK", settle: "nak-delayed", attemptErr: attemptFailed, configure: func(cfg *WorkerConfig) {
			cfg.RetryPolicy = RetryWhileRetained
			cfg.RetryDelay = 10 * time.Millisecond
			cfg.MaxRetryDelay = time.Second
		}},
	}
	outcomes := []struct {
		name string
		err  error
	}{
		{name: "the publish succeeds"},
		{name: "the publish fails", err: errors.New("settle refused")},
	}
	for _, tt := range tests {
		for _, outcome := range outcomes {
			t.Run(tt.name+", "+outcome.name, func(t *testing.T) {
				history := newEventHistory()
				held := make(chan struct{})
				release := sync.OnceFunc(func() { close(held) })
				settled := testEvent{kind: tt.settle, id: 0}
				msgs := trackedMsgs(t, 2, history.events)
				msgs[0].after = func(ev testEvent) error {
					if ev != settled {
						return nil
					}
					<-held // the settle has reported itself and is still inside its publish

					return outcome.err
				}
				cfg := newTestNATSBackendConfig()
				tt.configure(&cfg)
				b, seam := leasedBackend(&cfg, trackedBatch(msgs...))
				b.execute = func(context.Context, types.ReplayPayload) error { return tt.attemptErr }
				stop, returned := runStart(t, b)
				t.Cleanup(release) // registered after the join, so it runs before it

				history.await(t, settled)
				// Two sweeps run to their end while the settle is open: the loop takes the third tick only after the second sweep.
				for range 3 {
					seam.tick(t, natsLeaseLoop, types.ClusterA)
				}
				release()
				// The worker goes on to the second message, which shows the first settle returned.
				history.await(t, testEvent{kind: tt.settle, id: 1})

				stop()
				awaitClosed(t, returned, "start must return once the worker is stopped")
				all := history.complete()
				require.Zero(t, marksAfter(t, all, settled, 0), "no mark follows the settle of a message, in %v", all)
				require.GreaterOrEqual(t, marksAfter(t, all, settled, 1), 2,
					"the sweeps ran while the settle was open, and marked the message still held, in %v", all)
			})
		}
	}
}

// TestNATSBackend_SettleWaitsForASweepInProgress proves the order between a sweep and a settle of the same message:
// a settle asked for while a sweep is marking waits until that sweep has ended, and no later sweep marks the message.
func TestNATSBackend_SettleWaitsForASweepInProgress(t *testing.T) {
	history := newEventHistory()
	markHeld := make(chan struct{})
	releaseMark := sync.OnceFunc(func() { close(markHeld) })
	msg := trackedMsg(t, 0, 1, history.events)
	var marks atomic.Int32
	msg.after = func(ev testEvent) error {
		// The first mark is the hand-over's. The second is the forced sweep's, and it stays inside the sweep.
		if ev.kind == "progress" && marks.Add(1) == 2 {
			<-markHeld
		}

		return nil
	}
	cfg := newTestNATSBackendConfig()
	cfg.RetryPolicy = RetryWhileRetained
	cfg.RetryDelay = 10 * time.Millisecond
	cfg.MaxRetryDelay = time.Second
	cfg.ExecuteTimeout = time.Hour // only the test ends the attempt
	cfg.Classifier = func(err error) ReplayDisposition {
		history.events <- testEvent{kind: "classify"}

		return DefaultReplayClassifier(err)
	}
	b, seam := leasedBackend(&cfg, trackedBatch(msg))
	attempt := make(chan struct{})
	endAttempt := sync.OnceFunc(func() { close(attempt) })
	b.execute = func(_ context.Context, payload types.ReplayPayload) error {
		history.events <- testEvent{kind: "execute", id: payloadTestID(t, payload)}
		<-attempt

		return errors.New("attempt failed")
	}
	stop, returned := runStart(t, b)
	t.Cleanup(releaseMark) // registered after the join, so both run before it
	t.Cleanup(endAttempt)

	history.await(t, testEvent{kind: "execute", id: 0})
	seam.tick(t, natsLeaseLoop, types.ClusterA)
	history.awaitCount(t, "progress", 2) // the sweep is inside its mark and holds the lease
	endAttempt()
	history.await(t, testEvent{kind: "classify"}) // the classifier returns next, and the worker asks for the settle

	// An absence has no event to wait for: one bounded wait, then the assertion.
	select {
	case ev := <-history.events:
		t.Fatalf("%s of message %d arrived while a sweep was still marking the message", ev.kind, ev.id)
	case <-time.After(100 * time.Millisecond):
	}

	releaseMark()
	settled := testEvent{kind: "nak-delayed", id: 0}
	history.await(t, settled)
	// Two more sweeps run to their end: the loop takes the third tick only after the second sweep.
	for range 3 {
		seam.tick(t, natsLeaseLoop, types.ClusterA)
	}

	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	all := history.complete()
	require.Zero(t, marksAfter(t, all, settled, 0), "no sweep marks the message once it is settled, in %v", all)
	require.Equal(t, 2, countEvents(all, testEvent{kind: "progress", id: 0}), "the hand-over and the one sweep that held it")
}

// parkedFailureMetrics runs onError inside the call that counts a failed attempt.
type parkedFailureMetrics struct {
	metrics.NopMetrics
	onError func()
}

func (m *parkedFailureMetrics) IncReplayError(types.ClusterID) { m.onError() }

// TestNATSBackend_MessageStaysCoveredUntilItsSettle proves where coverage ends:
// the message of a failed attempt is still marked while the worker works out what to do with it, however long that takes,
// and it is not marked once it has been settled.
func TestNATSBackend_MessageStaysCoveredUntilItsSettle(t *testing.T) {
	tests := []struct {
		name   string
		settle string
		// park makes one step between the failed attempt and the settle run parked, which reports itself and then waits.
		park func(cfg *WorkerConfig, parked func())
	}{
		{
			name: "the classifier blocks, RetryWhileRetained", settle: "nak-delayed",
			park: func(cfg *WorkerConfig, parked func()) {
				cfg.RetryPolicy = RetryWhileRetained
				cfg.RetryDelay = 10 * time.Millisecond
				cfg.MaxRetryDelay = time.Second
				cfg.Classifier = func(err error) ReplayDisposition {
					parked()

					return DefaultReplayClassifier(err)
				}
			},
		},
		{
			name: "the failure metrics call blocks, RetryBounded", settle: "nak",
			park: func(cfg *WorkerConfig, parked func()) {
				cfg.RetryPolicy = RetryBounded
				cfg.RetryDelay = 0 // no delay to ask for
				cfg.Metrics = &parkedFailureMetrics{onError: parked}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			history := newEventHistory()
			held := make(chan struct{})
			release := sync.OnceFunc(func() { close(held) })
			parked := testEvent{kind: "parked"}
			cfg := newTestNATSBackendConfig()
			tt.park(&cfg, func() {
				history.events <- parked
				<-held
			})
			b, seam := leasedBackend(&cfg, fakeBatchWithTrackedMessages(t, 1, nil, history.events))
			b.execute = func(context.Context, types.ReplayPayload) error { return errors.New("attempt failed") }
			stop, returned := runStart(t, b)
			t.Cleanup(release) // registered after the join, so it runs before it

			history.await(t, parked)
			// Two sweeps run to their end while the worker is parked: the loop takes the third tick only after the second sweep.
			for range 3 {
				seam.tick(t, natsLeaseLoop, types.ClusterA)
			}
			release()
			settled := testEvent{kind: tt.settle, id: 0}
			history.await(t, settled)
			// One more sweep runs to its end after the settle.
			for range 2 {
				seam.tick(t, natsLeaseLoop, types.ClusterA)
			}

			stop()
			awaitClosed(t, returned, "start must return once the worker is stopped")
			all := history.complete()
			require.Zero(t, marksAfter(t, all, settled, 0), "no sweep marks the message once it is settled, in %v", all)
			require.GreaterOrEqual(t, marksAfter(t, all, parked, 0), 2,
				"each sweep marks the message while the worker has not settled it yet, in %v", all)
		})
	}
}

// TestNATSBackend_TwoDeliveriesOfOneSequenceAreOneLeaseEntry proves the lease is keyed the way the server keys a message:
// when one batch carries a message twice, both deliveries are executed in order,
// and settling the first releases the message, so no sweep marks it through either delivery afterwards.
// The second delivery then runs without cover, which is what the server would make of a mark after that settle.
func TestNATSBackend_TwoDeliveriesOfOneSequenceAreOneLeaseEntry(t *testing.T) {
	const seq = 7

	history := newEventHistory()
	cfg := newTestNATSBackendConfig()
	cfg.ExecuteTimeout = time.Hour // only the test ends the second attempt
	b, seam := leasedBackend(&cfg, trackedBatch(trackedMsg(t, 0, seq, history.events), trackedMsg(t, 1, seq, history.events)))
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	b.execute = func(_ context.Context, payload types.ReplayPayload) error {
		id := payloadTestID(t, payload)
		history.events <- testEvent{kind: "execute", id: id}
		if id == 1 {
			<-held
		}

		return nil
	}
	stop, returned := runStart(t, b)
	t.Cleanup(release) // registered after the join, so it runs before it

	history.await(t, testEvent{kind: "execute", id: 1})
	// One sweep runs to its end while the second attempt is blocked: the loop takes the second tick only after it.
	for range 2 {
		seam.tick(t, natsLeaseLoop, types.ClusterA)
	}
	release()
	history.await(t, testEvent{kind: "ack", id: 1})

	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	all := history.complete()
	settled := testEvent{kind: "ack", id: 0}
	first, second := slices.Index(all, testEvent{kind: "execute", id: 0}), slices.Index(all, testEvent{kind: "execute", id: 1})
	require.GreaterOrEqual(t, first, 0, "the first delivery is executed, in %v", all)
	require.Less(t, first, second, "both deliveries are executed, in the order they were fetched, in %v", all)
	for id := range 2 {
		require.Equal(t, 1, countEvents(all, testEvent{kind: "progress", id: id}), "delivery %d is marked at the hand-over only, in %v", id, all)
		require.Zero(t, marksAfter(t, all, settled, id), "no mark through delivery %d once the message is settled, in %v", id, all)
	}
}

// TestNATSBackend_StopMidBatchReturnsEachHeldMessageOnce proves what Stop does with a batch the worker still holds:
// every message is NAK'd exactly once, the lease loop keeps the rest marked while a NAK is still being sent,
// no message is marked after its own NAK, and when start returns the lease is empty and both background loops have let go of their ticks.
func TestNATSBackend_StopMidBatchReturnsEachHeldMessageOnce(t *testing.T) {
	const batchSize = 3

	history := newEventHistory()
	msgs := trackedMsgs(t, batchSize, history.events)
	nakHeld := make(chan struct{})
	releaseNak := sync.OnceFunc(func() { close(nakHeld) })
	firstNak := testEvent{kind: "nak", id: 0}
	msgs[0].after = func(ev testEvent) error {
		if ev == firstNak {
			<-nakHeld // the first NAK of the tail has reported itself and is still inside its publish
		}

		return nil
	}
	cfg := newTestNATSBackendConfig()
	b, seam := leasedBackend(&cfg, trackedBatch(msgs...))
	entered := holdInFirstAttempt(t, b, history)
	stop, returned := runStart(t, b)
	t.Cleanup(releaseNak) // registered after the join, so it runs before it
	awaitClosed(t, entered, "the worker never came to hold the fetched batch")

	stop()
	history.await(t, firstNak)
	// Stop does not end the lease loop.
	// Two sweeps run to their end while the first NAK is open: the loop takes the third tick only after the second sweep.
	for range 3 {
		seam.tick(t, natsLeaseLoop, types.ClusterA)
	}
	releaseNak()

	awaitClosed(t, returned, "start must return once the tail has been returned")
	all := history.complete()
	for id := range batchSize {
		nak := testEvent{kind: "nak", id: id}
		require.Equal(t, 1, countEvents(all, nak), "Stop returns message %d once, in %v", id, all)
		require.Zero(t, marksAfter(t, all, nak, id), "message %d is not marked after its own NAK, in %v", id, all)
	}
	for id := 1; id < batchSize; id++ {
		require.GreaterOrEqual(t, marksAfter(t, all, firstNak, id), 2,
			"message %d is still held, and marked by each sweep, while the first NAK is being sent, in %v", id, all)
	}
	require.Empty(t, b.leases[types.ClusterA].held, "the lease is empty once start has returned")
	for _, loop := range []natsLoop{natsLeaseLoop, natsHousekeepingLoop} {
		require.True(t, seam.released(loop, types.ClusterA), "loop %d has let go of its ticks", loop)
	}
}

// TestNATSBackend_RedeliveredSequenceIsHeldAgain proves a release does not outlive its delivery:
// a message that was settled with a delayed NAK and then fetched again is held again,
// marked through the new delivery and never through the old one, and returned once by Stop.
func TestNATSBackend_RedeliveredSequenceIsHeldAgain(t *testing.T) {
	const seq = 7

	history := newEventHistory()
	cfg := newTestNATSBackendConfig()
	cfg.RetryPolicy = RetryWhileRetained
	cfg.RetryDelay = 10 * time.Millisecond
	cfg.MaxRetryDelay = time.Second
	cfg.ExecuteTimeout = time.Hour // only Stop ends the second attempt
	b, seam := leasedBackend(&cfg,
		trackedBatch(trackedMsg(t, 0, seq, history.events)),
		trackedBatch(trackedMsg(t, 1, seq, history.events)),
	)
	b.execute = func(ctx context.Context, payload types.ReplayPayload) error {
		id := payloadTestID(t, payload)
		history.events <- testEvent{kind: "execute", id: id}
		if id == 0 {
			return errors.New("attempt failed")
		}
		<-ctx.Done()

		return ctx.Err()
	}
	stop, returned := runStart(t, b)

	history.await(t, testEvent{kind: "execute", id: 1})
	// One sweep runs to its end while the second delivery is held: the loop takes the second tick only after it.
	for range 2 {
		seam.tick(t, natsLeaseLoop, types.ClusterA)
	}

	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	all := history.complete()
	require.Equal(t, 1, countEvents(all, testEvent{kind: "nak-delayed", id: 0}), "the first delivery is settled with a delayed NAK, in %v", all)
	require.Equal(t, 1, countEvents(all, testEvent{kind: "progress", id: 0}), "the first delivery is marked at its hand-over only, in %v", all)
	require.GreaterOrEqual(t, countEvents(all, testEvent{kind: "progress", id: 1}), 2,
		"the second delivery is marked at its hand-over and by the sweep, in %v", all)
	returnedByStop := testEvent{kind: "nak", id: 1}
	require.Equal(t, 1, countEvents(all, returnedByStop), "Stop returns the second delivery once, in %v", all)
	require.Zero(t, marksAfter(t, all, returnedByStop, 1), "and it is not marked after that, in %v", all)
	require.Empty(t, b.leases[types.ClusterA].held, "the lease is empty once start has returned")
}

// clusterDepthGauge hands the cluster of every queue depth the worker reports to the test.
// reported is buffered so that the reporting goroutine never waits for the test.
type clusterDepthGauge struct {
	metrics.NopMetrics
	reported chan types.ClusterID
}

func (g *clusterDepthGauge) SetReplayQueueDepth(cluster types.ClusterID, _ int) {
	g.reported <- cluster
}

// next returns the cluster of the next depth report, failing the test if none arrives within eventTimeout.
func (g *clusterDepthGauge) next(t *testing.T, what string) types.ClusterID {
	t.Helper()

	select {
	case cluster := <-g.reported:
		return cluster
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", what)

		return ""
	}
}

// TestNATSBackend_EachBackgroundLoopOfEachClusterTicksOnItsOwn proves how the background loops get their ticks:
// each loop of each cluster asks for a channel of its own, a tick runs one pass of that loop and of no other,
// and every loop lets go of its ticks before start returns.
func TestNATSBackend_EachBackgroundLoopOfEachClusterTicksOnItsOwn(t *testing.T) {
	clusters := []types.ClusterID{types.ClusterA, types.ClusterB}
	loops := []natsLoop{natsLeaseLoop, natsHousekeepingLoop}

	history := newEventHistory()
	gauge := &clusterDepthGauge{reported: make(chan types.ClusterID, 16)}
	cfg := newTestNATSBackendConfig()
	cfg.ExecuteTimeout = time.Hour // only Stop ends an attempt
	cfg.Metrics = gauge
	b, seam := leasedBackend(&cfg)
	for i, cluster := range clusters {
		// Message i is the one the goroutine of cluster i fetches and holds.
		consumer := &fakeFetchConsumer{batches: []jetstream.MessageBatch{
			trackedBatch(trackedMsg(t, i, uint64(i+1), history.events)),
		}}
		b.replayer.consumers[workerConsumerName("high", cluster)] = &cachedConsumer{consumer: consumer}
		b.replayer.consumers[workerConsumerName("low", cluster)] = &cachedConsumer{consumer: consumer}
	}
	b.replayer.stream = &backlogStream{msgs: 1}
	// A third of this AckWait is the housekeeping interval, so the interval cannot tell a cluster's two loops apart.
	b.replayer.config.AckWait = 3 * depthRefreshInterval
	b.execute = func(ctx context.Context, payload types.ReplayPayload) error {
		history.events <- testEvent{kind: "execute", id: payloadTestID(t, payload)}
		<-ctx.Done()

		return ctx.Err()
	}
	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	b.stopCh, b.wg = stopCh, &wg
	stop := sync.OnceFunc(func() { close(stopCh) })
	wg.Add(len(clusters))
	for _, cluster := range clusters {
		go b.start(cluster)
	}
	returned := inBackground(wg.Wait)
	t.Cleanup(func() {
		stop()
		awaitClosed(t, returned, "start must return once the worker is stopped")
	})

	// Both clusters hold their message and have reported their depth once.
	history.awaitCount(t, "execute", len(clusters))
	atStart := []types.ClusterID{gauge.next(t, "the first depth report at start"), gauge.next(t, "the second depth report at start")}
	require.ElementsMatch(t, clusters, atStart)

	seam.tick(t, natsLeaseLoop, types.ClusterA)
	history.awaitCount(t, "progress", len(clusters)+1) // one hand-over per cluster, and this sweep
	seam.tick(t, natsHousekeepingLoop, types.ClusterB)
	require.Equal(t, types.ClusterB, gauge.next(t, "the depth report of the forced housekeeping pass"))

	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	all := history.complete()
	require.Equal(t, 2, countEvents(all, testEvent{kind: "progress", id: 0}),
		"cluster A's message is marked at its hand-over and by the one sweep, in %v", all)
	require.Equal(t, 1, countEvents(all, testEvent{kind: "progress", id: 1}),
		"cluster B's message is marked at its hand-over only, in %v", all)
	require.Empty(t, gauge.reported, "the lease tick read no depth, and the housekeeping tick read one")
	// A loop asks for its ticks as it starts, on its own goroutine, so only the join shows that all four have asked.
	handed := make(map[<-chan time.Time]string)
	for _, cluster := range clusters {
		for _, loop := range loops {
			name := fmt.Sprintf("loop %d of cluster %s", loop, cluster)
			ticks := seam.handedTo(loop, cluster)
			require.NotNil(t, ticks, "%s asked for its ticks", name)
			require.NotContains(t, handed, ticks, "%s was given a channel of its own", name)
			handed[ticks] = name
			require.Equal(t, depthRefreshInterval, seam.intervalOf(loop, cluster), "%s asked for the same interval as the others", name)
			require.True(t, seam.released(loop, cluster), "%s has let go of its ticks", name)
		}
	}
}

// TestNATSBackend_BoundedFailureAsksForTheBackoffOfItsDelivery proves how a failed attempt is settled under RetryBounded:
// by a NAK that asks the server to wait for the backoff of the delivery it ends,
// and on the last delivery by a termination and one drop.
func TestNATSBackend_BoundedFailureAsksForTheBackoffOfItsDelivery(t *testing.T) {
	tests := []struct {
		name          string
		maxRetryDelay time.Duration // zero keeps the default
		want          []string      // how deliveries one to five are settled
	}{
		{
			name: "the delay doubles with each delivery",
			want: []string{"nak after 100ms", "nak after 200ms", "nak after 400ms", "nak after 800ms", "term"},
		},
		{
			name:          "MaxRetryDelay caps it",
			maxRetryDelay: 250 * time.Millisecond,
			want:          []string{"nak after 100ms", "nak after 200ms", "nak after 250ms", "nak after 250ms", "term"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := newTestNATSBackendConfig()
			cfg.RetryPolicy = RetryBounded
			if tt.maxRetryDelay > 0 {
				cfg.MaxRetryDelay = tt.maxRetryDelay
			}
			var dropped []string
			cfg.OnDrop = func(payload types.ReplayPayload, _ error) { dropped = append(dropped, payloadID(payload)) }
			var attempts []int
			cfg.OnError = func(_ types.ReplayPayload, _ error, attempt int) { attempts = append(attempts, attempt) }
			b := &natsBackend{
				config:  &cfg,
				execute: func(context.Context, types.ReplayPayload) error { return errors.New("the cluster refused the write") },
			}

			const maxDeliver = 5
			settled := make([]string, maxDeliver) // every settle call of each message, so a second call shows
			msgs := make([]ReplayMessage, maxDeliver)
			for i := range msgs {
				msgs[i] = ReplayMessage{
					Payload:       numberedPayload(types.ClusterA, i),
					DeliveryCount: uint64(i + 1),
					MaxDeliver:    maxDeliver,
					ackFunc:       func() error { settled[i] += "ack"; return nil },
					nakFunc:       func() error { settled[i] += "nak"; return nil },
					nakWithDelayFunc: func(delay time.Duration) error {
						settled[i] += "nak after " + delay.String()

						return nil
					},
					termFunc: func() error { settled[i] += "term"; return nil },
				}
			}

			b.processMessages(t.Context(), msgs, false)

			require.Equal(t, tt.want, settled)
			require.Equal(t, []string{payloadID(msgs[maxDeliver-1].Payload)}, dropped, "only the last delivery is dropped")
			require.Equal(t, []int{1, 2, 3, 4}, attempts, "OnError gets the delivery count of each retried delivery")
		})
	}
}

// The backoff is computed from a delivery count capped at 1<<30; the attempt OnError gets is not capped.
func TestNATSBackend_BoundedFailureReportsADeliveryCountAboveTheBackoffCap(t *testing.T) {
	const delivery = 1<<30 + 1
	cfg := newTestNATSBackendConfig()
	cfg.RetryPolicy = RetryBounded
	var attempts []int
	cfg.OnError = func(_ types.ReplayPayload, _ error, attempt int) { attempts = append(attempts, attempt) }
	b := &natsBackend{
		config:  &cfg,
		execute: func(context.Context, types.ReplayPayload) error { return errors.New("the cluster refused the write") },
	}
	var delays []time.Duration
	msg := ReplayMessage{
		Payload:          numberedPayload(types.ClusterA, 0),
		DeliveryCount:    delivery,
		MaxDeliver:       delivery + 1,
		nakWithDelayFunc: func(d time.Duration) error { delays = append(delays, d); return nil },
	}

	b.processMessages(t.Context(), []ReplayMessage{msg}, false)

	require.Equal(t, []time.Duration{cfg.MaxRetryDelay}, delays)
	require.Equal(t, []int{delivery}, attempts)
}

// A failed attempt under RetryWhileRetained is negatively acknowledged with
// the backoff delay for its delivery count, never terminated.
func TestNATSBackend_SettleRetained_NaksWithBackoff(t *testing.T) {
	var delays []time.Duration
	var termed, plainNak bool
	msg := ReplayMessage{
		Payload:          types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT test"},
		nakFunc:          func() error { plainNak = true; return nil },
		nakWithDelayFunc: func(d time.Duration) error { delays = append(delays, d); return nil },
		termFunc:         func() error { termed = true; return nil },
		DeliveryCount:    3,
		StreamSequence:   7,
	}

	cfg := newTestNATSBackendConfig()
	cfg.RetryPolicy = RetryWhileRetained
	cfg.RetryDelay = 10 * time.Millisecond
	cfg.MaxRetryDelay = time.Second
	cfg.MaxAttempts = 2
	cfg.Classifier = DefaultReplayClassifier
	b := &natsBackend{config: &cfg, deadLetters: make(map[uint64]int)}

	b.settleRetained(msg, errors.New("unknown failure"))

	require.Equal(t, []time.Duration{40 * time.Millisecond}, delays, "third delivery waits 10ms * 2^2")
	assert.False(t, plainNak, "a message accepts one acknowledgement: no plain Nak beside the delayed one")
	assert.False(t, termed, "an unknown error is retried, not dead-lettered")
}

// Dead-letter dispositions are counted per stream sequence and the message
// is terminated once MaxAttempts of them have been seen.
func TestNATSBackend_SettleRetained_TerminatesAfterDeadLetterBudget(t *testing.T) {
	var naks, terms int
	msg := ReplayMessage{
		Payload:          types.ReplayPayload{TargetCluster: types.ClusterB, Query: "INSERT test"},
		nakWithDelayFunc: func(time.Duration) error { naks++; return nil },
		termFunc:         func() error { terms++; return nil },
		DeliveryCount:    9, // unreachable deliveries before this one do not count
		StreamSequence:   11,
	}

	cfg := newTestNATSBackendConfig()
	cfg.RetryPolicy = RetryWhileRetained
	cfg.MaxAttempts = 2
	cfg.Classifier = DefaultReplayClassifier
	var dropped int
	cfg.OnDrop = func(types.ReplayPayload, error) { dropped++ }
	b := &natsBackend{config: &cfg, deadLetters: make(map[uint64]int)}

	poison := errors.Join(types.ErrInvalidCluster, errors.New("target C"))
	b.settleRetained(msg, poison)
	assert.Equal(t, 1, naks, "first dead-letter attempt is still retried")
	assert.Equal(t, 0, terms)

	b.settleRetained(msg, poison)
	assert.Equal(t, 1, naks)
	assert.Equal(t, 1, terms, "second dead-letter attempt exhausts MaxAttempts=2")
	assert.Equal(t, 1, dropped)
	assert.Empty(t, b.deadLetters, "the counter is released with the message")
}

// A rejected statement is retried under the default classifier and never
// consumes the poison budget: every settlement past MaxAttempts is still a
// delayed Nak on the delivery-count backoff.
func TestNATSBackend_SettleRetained_RejectedStatementDoesNotConsumeBudget(t *testing.T) {
	var delays []time.Duration
	var terms int
	msg := ReplayMessage{
		Payload:          types.ReplayPayload{TargetCluster: types.ClusterB, Query: "INSERT test"},
		nakWithDelayFunc: func(d time.Duration) error { delays = append(delays, d); return nil },
		termFunc:         func() error { terms++; return nil },
		StreamSequence:   11,
	}

	drops := &dropReasonCounter{}
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = drops
	cfg.RetryPolicy = RetryWhileRetained
	cfg.RetryDelay = 10 * time.Millisecond
	cfg.MaxRetryDelay = time.Second
	cfg.MaxAttempts = 2
	cfg.Classifier = DefaultReplayClassifier
	var dropped int
	cfg.OnDrop = func(types.ReplayPayload, error) { dropped++ }
	b := &natsBackend{config: &cfg, deadLetters: make(map[uint64]int)}

	rejected := fmt.Errorf("%w: unconfigured table", types.ErrStatementRejected)
	for delivery := uint64(1); delivery <= 3; delivery++ {
		msg.DeliveryCount = delivery
		b.settleRetained(msg, rejected)
	}

	assert.Equal(t, []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond}, delays,
		"every delivery, past MaxAttempts=2 too, is a delayed Nak")
	assert.Zero(t, terms, "a rejected statement is never terminated")
	assert.Zero(t, dropped)
	assert.Empty(t, drops.reasons)
	assert.Empty(t, b.deadLetters, "a rejected statement is not a dead-letter attempt")
}

// A Term that could not be sent on an exhausted poison budget keeps the budget:
// the message comes back after AckWait, the next settlement Terms it again
// and drops it as soon as the Term is sent, instead of starting a fresh budget for the same poison payload.
func TestNATSBackend_SettleRetained_UnsentTermKeepsDeadLetterBudget(t *testing.T) {
	const seq = 7

	var naks, terms int
	msg := ReplayMessage{
		Payload:          types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT test"},
		nakWithDelayFunc: func(time.Duration) error { naks++; return nil },
		termFunc:         func() error { terms++; return errors.New("term not sent") },
		DeliveryCount:    1,
		StreamSequence:   seq,
	}

	drops := &dropReasonCounter{}
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = drops
	cfg.RetryPolicy = RetryWhileRetained
	cfg.MaxAttempts = 2
	cfg.Classifier = func(error) ReplayDisposition { return DispositionDeadLetter }
	var dropped int
	cfg.OnDrop = func(types.ReplayPayload, error) { dropped++ }
	b := &natsBackend{config: &cfg, deadLetters: make(map[uint64]int)}

	poison := errors.New("poison")
	b.settleRetained(msg, poison)
	require.Equal(t, 1, naks, "first dead-letter attempt is still retried")

	b.settleRetained(msg, poison)
	require.Equal(t, 1, terms, "second dead-letter attempt exhausts MaxAttempts=2")
	assert.Zero(t, dropped, "a Term that could not be sent is not a drop: the message comes back")
	assert.Equal(t, 2, b.deadLetters[seq], "the unsent Term keeps the budget")

	// The server redelivers the message after AckWait; this time the Term is sent.
	msg.termFunc = func() error { terms++; return nil }
	msg.DeliveryCount = 2
	b.settleRetained(msg, poison)
	assert.Equal(t, 1, naks, "the redelivery is not retried again")
	assert.Equal(t, 2, terms, "the redelivery is terminated at once")
	assert.Equal(t, 1, dropped, "and dropped as soon as the Term is sent")
	assert.Equal(t, []string{types.ReplayDropDeadLetter}, drops.reasons)
	assert.Empty(t, b.deadLetters, "the counter is released with the message")
}

// dropReasonCounter records the reason label of every worker drop.
type dropReasonCounter struct {
	metrics.NopMetrics
	reasons []string
}

func (d *dropReasonCounter) IncReplayWorkerDropped(_ types.ClusterID, reason string) {
	d.reasons = append(d.reasons, reason)
}

func TestRedeliverySchedule(t *testing.T) {
	schedule := redeliverySchedule(2*time.Second, 30*time.Second)
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second}, schedule)

	assert.Equal(t, []time.Duration{30 * time.Second}, redeliverySchedule(30*time.Second, time.Second),
		"a max delay below AckWait collapses to AckWait")
	assert.Len(t, redeliverySchedule(time.Millisecond, time.Hour), maxRedeliverySteps,
		"the schedule is capped in length")
	assert.Equal(t, []time.Duration{3 * time.Nanosecond, 6 * time.Nanosecond, 7 * time.Nanosecond},
		redeliverySchedule(3*time.Nanosecond, 7*time.Nanosecond),
		"a step of half the limit, rounded down, is still doubled, and the next is the limit")
}

// The schedule becomes the consumer's BackOff on the server,
// so a maximum delay near the type's limit must not let a doubling wrap past it.
// Each schedule here has room left, so it ends at that maximum.
func TestRedeliveryScheduleSaturatesNearTheDurationLimit(t *testing.T) {
	maxDelay := time.Duration(math.MaxInt64)
	tests := []struct {
		name    string
		ackWait time.Duration
		want    []time.Duration
	}{
		{"1<<62", 1 << 62, []time.Duration{1 << 62, maxDelay}},
		{"1<<61", 1 << 61, []time.Duration{1 << 61, 1 << 62, maxDelay}},
		{"3<<61", 3 << 61, []time.Duration{3 << 61, maxDelay}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, redeliverySchedule(tt.ackWait, maxDelay))
		})
	}
}

// The checked constructors reject an unknown policy and a non-positive
// window, and the legacy constructors fall back to the defaults.
func TestWorkerRetryPolicyValidation(t *testing.T) {
	replayer := NewMemoryReplayer()
	execute := func(context.Context, types.ReplayPayload) error { return nil }

	_, err := NewMemoryWorkerChecked(replayer, execute,
		WithRetryPolicy(ReplayRetryPolicy(42)),
		WithRetryWindow(-time.Second),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "WithRetryPolicy")
	assert.Contains(t, err.Error(), "WithRetryWindow")

	w := NewMemoryWorker(replayer, execute,
		WithRetryPolicy(ReplayRetryPolicy(42)),
		WithRetryWindow(-time.Second),
	)
	assert.Equal(t, RetryWhileRetained, w.config.RetryPolicy, "an invalid policy falls back to the default")
	assert.Equal(t, defaultRetryWindow, w.config.RetryWindow)
	assert.NotNil(t, w.config.Classifier)
}
