package replay

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/logging"
	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

func TestWithClusterGate_ComposesByAND(t *testing.T) {
	cfg := DefaultWorkerConfig()
	cfg.Logger = logging.NewNopLogger()
	cfg.ClusterNames = types.DefaultClusterNames()
	require.True(t, cfg.allows(types.ClusterA), "no gate permits everything")

	WithClusterGate(func(c types.ClusterID) bool { return c == types.ClusterA })(&cfg)
	WithClusterGate(nil)(&cfg) // ignored
	require.True(t, cfg.allows(types.ClusterA))
	require.False(t, cfg.allows(types.ClusterB))

	WithClusterGate(func(types.ClusterID) bool { return false })(&cfg)
	require.False(t, cfg.allows(types.ClusterA), "a later gate cannot re-open what an earlier one closed")
}

func TestWithClusterGate_PanicCountsAsClosed(t *testing.T) {
	cfg := DefaultWorkerConfig()
	cfg.Logger = logging.NewNopLogger()
	cfg.ClusterNames = types.DefaultClusterNames()
	WithClusterGate(func(types.ClusterID) bool { panic("gate bug") })(&cfg)
	require.False(t, cfg.allows(types.ClusterA))
}

// gatedNATSMessages builds a batch whose InProgress calls are counted per
// message and whose NAKs are counted.
func gatedNATSMessages(n int, progress *[]int, naks *atomic.Int32, mu *sync.Mutex) []ReplayMessage {
	msgs := make([]ReplayMessage, n)
	for i := range n {
		msgs[i] = ReplayMessage{
			Payload:       types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT test"},
			ackFunc:       func() error { return nil },
			nakFunc:       func() error { naks.Add(1); return nil },
			DeliveryCount: 5,
			MaxDeliver:    5, // the last permitted delivery: a NAK would drop it
			inProgressFunc: func() error {
				mu.Lock()
				(*progress)[i]++
				mu.Unlock()

				return nil
			},
		}
	}

	return msgs
}

// TestNATSBackend_HoldsFetchedBatchWhileGated proves a gate that closes after a fetch keeps the batch with the worker:
// nothing executes and nothing is NAK'd while it is closed, and the whole batch executes once it opens.
// The hold itself sends no mark; a held batch is kept in progress by its cluster's lease.
func TestNATSBackend_HoldsFetchedBatchWhileGated(t *testing.T) {
	var mu sync.Mutex
	progress := make([]int, 3)
	var naks, executed atomic.Int32
	msgs := gatedNATSMessages(3, &progress, &naks, &mu)

	var open atomic.Bool
	cfg := newTestNATSBackendConfig()
	cfg.PollInterval = time.Millisecond
	WithClusterGate(func(types.ClusterID) bool { return open.Load() })(&cfg)
	ticks := make(chan time.Time)
	b := &natsBackend{
		replayer: &NATSReplayer{config: NATSReplayerConfig{AckWait: 30 * time.Second}},
		config:   &cfg,
		execute: func(context.Context, types.ReplayPayload) error {
			executed.Add(1)

			return nil
		},
		stopCh:      make(chan struct{}),
		backoffWait: func(time.Duration) <-chan time.Time { return ticks },
	}

	done := make(chan struct{})
	go func() { b.processMessages(t.Context(), msgs, false); close(done) }()

	// Several hold intervals pass: nothing executes or is NAK'd, and the hold loop marks nothing.
	for range 3 {
		ticks <- time.Time{}
	}
	require.Zero(t, executed.Load())
	require.Zero(t, naks.Load(), "a gated message is never NAK'd, so its last delivery is not spent")

	// The worker re-reads the gate right after each tick it consumes, so
	// opening it here may already have released the batch — and a worker
	// running the batch out never reads another tick. Offer the tick the
	// still-held worker needs, but take the finished batch instead when it
	// won the race, or this send would block until the test timed out.
	open.Store(true)
	select {
	case ticks <- time.Time{}:
	case <-done:
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the batch did not finish after the gate opened")
	}
	require.Equal(t, int32(3), executed.Load(), "the whole batch executes once the gate opens")
	require.Zero(t, naks.Load())
	// processMessages has returned, so nothing can still mark a message.
	require.Equal(t, []int{0, 0, 0}, progress, "the hold loop sends no mark")
}

// TestNATSBackend_HeldBatchAsksTheGateEveryPollInterval pins that a batch held behind a closed gate
// waits PollInterval between gate calls, also when PollInterval is longer than a third of AckWait:
// the lease keeps the batch in progress, so the hold has no reason to wake sooner.
func TestNATSBackend_HeldBatchAsksTheGateEveryPollInterval(t *testing.T) {
	var mu sync.Mutex
	progress := make([]int, 1)
	var naks atomic.Int32
	msgs := gatedNATSMessages(1, &progress, &naks, &mu)

	var open atomic.Bool
	cfg := newTestNATSBackendConfig()
	cfg.PollInterval = 10 * time.Second
	WithClusterGate(func(types.ClusterID) bool { return open.Load() })(&cfg)
	waits := make(chan time.Duration, 1)
	ticks := make(chan time.Time)
	stop := make(chan struct{})
	b := &natsBackend{
		replayer: &NATSReplayer{config: NATSReplayerConfig{AckWait: 3 * time.Second}},
		config:   &cfg,
		execute:  func(context.Context, types.ReplayPayload) error { return nil },
		stopCh:   stop,
		backoffWait: func(d time.Duration) <-chan time.Time {
			select {
			case waits <- d:
			case <-stop:
			}

			return ticks
		},
	}

	done := make(chan struct{})
	go func() { b.processMessages(t.Context(), msgs, false); close(done) }()
	// A failed assertion leaves the batch held; stopping the worker releases it.
	t.Cleanup(func() { close(stop); <-done })

	select {
	case d := <-waits:
		require.Equal(t, 10*time.Second, d, "the hold waits PollInterval, not a third of AckWait")
	case <-time.After(5 * time.Second):
		t.Fatal("the held batch never waited on the gate")
	}
	open.Store(true)
	select {
	case ticks <- time.Time{}:
	case <-time.After(5 * time.Second):
		t.Fatal("the held batch stopped waiting on its poll")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the batch did not finish after the gate opened")
	}
}

// TestNATSBackend_OpenGateReleasesWholeBatchWithoutPolling proves that a
// gate found open releases every remaining message straight away: only the
// held message waits on a poll, and the rest of the batch is not made to
// sit through another hold interval each.
//
// The gate call itself is the synchronisation point, because the worker
// makes it the moment it wakes from a poll. Holding the worker inside that
// call lets the gate open underneath it, which is the ordering a loaded
// runner produces on its own — and the one that leaves nobody reading the
// tick channel.
func TestNATSBackend_OpenGateReleasesWholeBatchWithoutPolling(t *testing.T) {
	var mu sync.Mutex
	progress := make([]int, 3)
	var naks, executed atomic.Int32
	msgs := gatedNATSMessages(3, &progress, &naks, &mu)

	var open atomic.Bool
	var gateCalls atomic.Int32
	held := make(chan struct{})
	release := make(chan struct{})

	cfg := newTestNATSBackendConfig()
	cfg.PollInterval = time.Millisecond
	WithClusterGate(func(types.ClusterID) bool {
		// The second call is the one the first tick wakes.
		if gateCalls.Add(1) == 2 {
			close(held)
			<-release
		}

		return open.Load()
	})(&cfg)

	ticks := make(chan time.Time)
	b := &natsBackend{
		replayer: &NATSReplayer{config: NATSReplayerConfig{AckWait: 30 * time.Second}},
		config:   &cfg,
		execute: func(context.Context, types.ReplayPayload) error {
			executed.Add(1)

			return nil
		},
		stopCh:      make(chan struct{}),
		backoffWait: func(time.Duration) <-chan time.Time { return ticks },
	}

	done := make(chan struct{})
	go func() { b.processMessages(t.Context(), msgs, false); close(done) }()

	ticks <- time.Time{}
	<-held
	open.Store(true)
	close(release)

	// No further tick is offered: the batch must finish on the gate alone.
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the batch did not finish once the gate opened under the worker")
	}
	require.Equal(t, int32(3), executed.Load(),
		"a gate found open releases the whole batch, not one message per poll")
	require.Zero(t, naks.Load())
}

// TestNATSBackend_StopWhileGatedNaksTailOnce proves that stopping while a
// batch is held NAKs each unprocessed message exactly once.
func TestNATSBackend_StopWhileGatedNaksTailOnce(t *testing.T) {
	var mu sync.Mutex
	progress := make([]int, 3)
	var naks, executed atomic.Int32
	msgs := gatedNATSMessages(3, &progress, &naks, &mu)

	cfg := newTestNATSBackendConfig()
	WithClusterGate(func(types.ClusterID) bool { return false })(&cfg)
	stopCh := make(chan struct{})
	ticks := make(chan time.Time)
	b := &natsBackend{
		replayer:    &NATSReplayer{config: NATSReplayerConfig{AckWait: 30 * time.Second}},
		config:      &cfg,
		execute:     func(context.Context, types.ReplayPayload) error { executed.Add(1); return nil },
		stopCh:      stopCh,
		backoffWait: func(time.Duration) <-chan time.Time { return ticks },
	}

	done := make(chan struct{})
	go func() { b.processMessages(t.Context(), msgs, false); close(done) }()
	ticks <- time.Time{} // one hold interval, so the hold loop is running
	close(stopCh)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("processMessages did not return on stop")
	}
	require.Zero(t, executed.Load())
	require.Equal(t, int32(3), naks.Load(), "each unprocessed message is NAK'd exactly once")
}

// depthGauge hands every queue depth the worker reports to the test.
// reported is buffered so that the reporting goroutine never waits for the test;
// once start has returned, whatever is still in it is a report the test did not expect.
type depthGauge struct {
	metrics.NopMetrics
	reported chan int
}

func newDepthGauge() *depthGauge {
	return &depthGauge{reported: make(chan int, 16)}
}

func (g *depthGauge) SetReplayQueueDepth(_ types.ClusterID, depth int) {
	g.reported <- depth
}

// next returns the next depth the worker reports, failing the test if none arrives within eventTimeout.
func (g *depthGauge) next(t *testing.T, what string) int {
	t.Helper()

	select {
	case depth := <-g.reported:
		return depth
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", what)

		return 0
	}
}

// backlogStream answers Info with the same per-subject backlog for cluster A, after failing the first failures calls.
type backlogStream struct {
	consumerlessStream
	msgs     uint64
	failures int // read and written only inside Info, which the replayer serialises
}

func (s *backlogStream) Info(context.Context, ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	if s.failures > 0 {
		s.failures--

		return nil, errors.New("stream info unavailable")
	}

	return &jetstream.StreamInfo{
		State: jetstream.StreamState{Subjects: map[string]uint64{"helix.replay.high.A": s.msgs}},
	}, nil
}

// TestNATSBackend_ReportsDepthWhileGated proves a closed gate leaves the
// cluster's messages server-side but still publishes their count as the
// depth gauge, so an operator watching the quarantined cluster sees its
// backlog rather than a frozen value.
func TestNATSBackend_ReportsDepthWhileGated(t *testing.T) {
	gauge := newDepthGauge()
	b := gatedDepthReader(&backlogStream{msgs: 3})
	b.config.Metrics = gauge
	stop, returned := runStart(t, b)

	require.Equal(t, 3, gauge.next(t, "the gated cluster's depth"))

	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	require.Empty(t, gauge.reported, "the gated cluster's backlog is reported as its depth, once")
}
