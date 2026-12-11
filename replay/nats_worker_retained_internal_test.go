package replay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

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
	return &tickSeam{loops: make(map[tickedLoopKey]*tickedLoop)}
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
	s.mu.Unlock()

	return l.ticks, sync.OnceFunc(func() { close(l.stopped) })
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

// Under RetryWhileRetained every message in a batch is marked in progress
// before it is executed, so a slow batch does not outlive AckWait and get
// redelivered mid-flight.
func TestNATSBackend_ProcessMessages_MarksInProgressBeforeEachExecute(t *testing.T) {
	const batchSize = 3

	var mu sync.Mutex
	var events []string
	msgs := make([]ReplayMessage, batchSize)
	for i := range batchSize {
		msgs[i] = ReplayMessage{
			Payload:        types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT test"},
			ackFunc:        func() error { return nil },
			inProgressFunc: func() error { mu.Lock(); events = append(events, "progress"); mu.Unlock(); return nil },
			DeliveryCount:  1,
			MaxDeliver:     5,
		}
	}

	cfg := newTestNATSBackendConfig()
	b := &natsBackend{
		config: &cfg,
		execute: func(context.Context, types.ReplayPayload) error {
			mu.Lock()
			events = append(events, "execute")
			mu.Unlock()

			return nil
		},
		stopCh: make(chan struct{}),
	}

	b.processMessages(t.Context(), msgs, true)

	assert.Equal(t, []string{"progress", "execute", "progress", "execute", "progress", "execute"}, events)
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

// A refused Term on an exhausted poison budget keeps the budget: the
// message comes back after AckWait, the next settlement Terms it again and
// drops it as soon as the server accepts, instead of starting a fresh
// budget for the same poison payload.
func TestNATSBackend_SettleRetained_RefusedTermKeepsDeadLetterBudget(t *testing.T) {
	const seq = 7

	var naks, terms int
	msg := ReplayMessage{
		Payload:          types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT test"},
		nakWithDelayFunc: func(time.Duration) error { naks++; return nil },
		termFunc:         func() error { terms++; return errors.New("term refused") },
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
	assert.Zero(t, dropped, "a refused Term is not a drop: the message comes back")
	assert.Equal(t, 2, b.deadLetters[seq], "the refused Term keeps the budget")

	// The server redelivers the message after AckWait; this time it accepts the Term.
	msg.termFunc = func() error { terms++; return nil }
	msg.DeliveryCount = 2
	b.settleRetained(msg, poison)
	assert.Equal(t, 1, naks, "the redelivery is not retried again")
	assert.Equal(t, 2, terms, "the redelivery is terminated at once")
	assert.Equal(t, 1, dropped, "and dropped as soon as the server accepts the Term")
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
