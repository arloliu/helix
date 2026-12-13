package helix

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arloliu/helix/adapter/cql"
	"github.com/arloliu/helix/policy"
	"github.com/arloliu/helix/replay"
	"github.com/arloliu/helix/types"
	"github.com/stretchr/testify/require"
)

// degradingStrategy is a write strategy whose degraded and latched state for
// cluster A the test sets directly.
// Driving a real strategy to its strike threshold would reach the same state
// through failing writes, slowly and with the strike thresholds as a second
// thing that can break the test.
// RecordProbeSuccess is deliberately inert, so a recovery probe tick cannot
// move state the test owns.
type degradingStrategy struct {
	*policy.ConcurrentDualWrite
	degraded atomic.Bool
	latched  atomic.Bool
}

func newDegradingStrategy() *degradingStrategy {
	return &degradingStrategy{ConcurrentDualWrite: policy.NewConcurrentDualWrite()}
}

func (s *degradingStrategy) IsDegraded(c ClusterID) bool  { return c == ClusterA && s.degraded.Load() }
func (s *degradingStrategy) IsLatched(c ClusterID) bool   { return c == ClusterA && s.latched.Load() }
func (s *degradingStrategy) RecordProbeSuccess(ClusterID) {}

// newGatedReplayClient builds a client whose cluster A is draining, so the
// first write is skipped on A and enqueued for replay, with the auto memory
// worker polling fast.
func newGatedReplayClient(t *testing.T, opts ...Option) (*CQLClient, *recordingSession) {
	t.Helper()
	sa, sb := newRecordingSession(nil), newRecordingSession(nil)
	client, err := NewCQLClient(sa, sb, append([]Option{
		WithAutoMemoryWorker(64, replay.WithPollInterval(2*time.Millisecond)),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	return client, sa
}

func TestReplayGate_DrainHoldsReplayUntilLifted(t *testing.T) {
	client, sa := newGatedReplayClient(t)
	client.drainA.Store(true)

	require.NoError(t, client.Query("INSERT INTO t (k) VALUES (?)", 1).ExecContext(t.Context()),
		"cluster B acknowledges; A's leg is skipped and replayed")
	time.Sleep(30 * time.Millisecond)
	require.Zero(t, sa.execs.Load(), "replay never runs against a draining cluster")

	client.drainA.Store(false)
	waitForExecs(t, sa, 1)
}

func TestReplayGate_OperatorPredicateHoldsReplay(t *testing.T) {
	var quarantined atomic.Bool
	quarantined.Store(true)
	client, sa := newGatedReplayClient(t,
		WithReplayGate(func(c ClusterID) bool { return c != ClusterA || !quarantined.Load() }),
	)
	client.drainA.Store(true)
	require.NoError(t, client.Query("INSERT INTO t (k) VALUES (?)", 1).ExecContext(t.Context()))
	client.drainA.Store(false)

	time.Sleep(30 * time.Millisecond)
	require.Zero(t, sa.execs.Load(), "the operator's predicate holds replay back after the drain lifted")

	quarantined.Store(false)
	waitForExecs(t, sa, 1)
}

// enqueueReplayForA makes one write that cluster A misses, by draining A for
// the duration of that write, and lifts the drain again so the remaining gate
// inputs alone decide when the payload runs.
func enqueueReplayForA(t *testing.T, client *CQLClient) {
	t.Helper()
	client.drainA.Store(true)
	require.NoError(t, client.Query("INSERT INTO t (k) VALUES (?)", 1).ExecContext(t.Context()),
		"cluster B acknowledges; A's leg is skipped and replayed")
	client.drainA.Store(false)
}

func TestReplayGate_DegradedClusterHoldsReplay(t *testing.T) {
	strategy := newDegradingStrategy()
	strategy.degraded.Store(true)
	client, sa := newGatedReplayClient(t, WithWriteStrategy(strategy))
	enqueueReplayForA(t, client)

	time.Sleep(30 * time.Millisecond)
	require.Zero(t, sa.execs.Load(),
		"replay waits while the write strategy reports cluster A degraded, even with the drain lifted")
}

func TestReplayGate_StrategyRecoveryReleasesReplay(t *testing.T) {
	strategy := newDegradingStrategy()
	strategy.degraded.Store(true)
	client, sa := newGatedReplayClient(t, WithWriteStrategy(strategy))
	enqueueReplayForA(t, client)

	time.Sleep(30 * time.Millisecond)
	require.Zero(t, sa.execs.Load(), "the degraded cluster is held back first")

	strategy.degraded.Store(false)
	waitForExecs(t, sa, 1)
}

func TestReplayGate_LatchedClusterStillReceivesReplay(t *testing.T) {
	// The operator workflow latches a cluster, drains its backlog, and only
	// then recovers it by hand, so the latch must not hold the drain back.
	strategy := newDegradingStrategy()
	strategy.degraded.Store(true)
	strategy.latched.Store(true)
	client, sa := newGatedReplayClient(t, WithWriteStrategy(strategy))
	enqueueReplayForA(t, client)

	waitForExecs(t, sa, 1)
}

func TestReplayGate_StrategyWithoutDegradedStateNeverHoldsReplay(t *testing.T) {
	client, sa := newGatedReplayClient(t, WithWriteStrategy(policy.NewConcurrentDualWrite()))
	enqueueReplayForA(t, client)

	waitForExecs(t, sa, 1)
}

func TestReplayGate_DegradedClusterReplaysWithoutARecoveryProbe(t *testing.T) {
	// Without the probe nothing but an operator could lift the hold, so
	// these clients keep replaying to a degraded cluster.
	strategy := newDegradingStrategy()
	strategy.degraded.Store(true)
	client, sa := newGatedReplayClient(t, WithWriteStrategy(strategy), WithRecoveryProbeDisabled())
	enqueueReplayForA(t, client)

	waitForExecs(t, sa, 1)
}

func TestReplayGate_ComposesWithCallerWorkerGate(t *testing.T) {
	var callerGate, operatorGate atomic.Bool
	client, sa := newGatedReplayClient(t,
		WithAutoMemoryWorker(64,
			replay.WithPollInterval(2*time.Millisecond),
			replay.WithClusterGate(func(ClusterID) bool { return callerGate.Load() }),
		),
		WithReplayGate(func(ClusterID) bool { return operatorGate.Load() }),
	)
	client.drainA.Store(true)
	require.NoError(t, client.Query("INSERT INTO t (k) VALUES (?)", 1).ExecContext(t.Context()))

	// Every input must open: the drain, the caller's worker gate, and the
	// operator's predicate, in any order.
	time.Sleep(20 * time.Millisecond)
	require.Zero(t, sa.execs.Load())
	callerGate.Store(true)
	time.Sleep(20 * time.Millisecond)
	require.Zero(t, sa.execs.Load(), "the drain and the operator gate still hold")
	client.drainA.Store(false)
	time.Sleep(20 * time.Millisecond)
	require.Zero(t, sa.execs.Load(), "the operator gate still holds")
	operatorGate.Store(true)
	waitForExecs(t, sa, 1)
}

func TestReplayGate_SuppliedWorkerWarnsOnlyWhenGatingMatters(t *testing.T) {
	const warning = "replay gating could not be applied or verified for the supplied replay worker: " +
		"pass replay.WithClusterGate when building it so drain and WithReplayGate hold replay back"
	newSupplied := func(t *testing.T, opts ...Option) *captureLogger {
		t.Helper()
		logger := &captureLogger{}
		replayer := replay.NewMemoryReplayer()
		worker := replay.NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil })
		client, err := NewCQLClient(newMockSession(), newMockSession(), append([]Option{
			WithLogger(logger),
			WithReplayer(replayer),
			WithReplayWorker(worker),
		}, opts...)...)
		require.NoError(t, err)
		t.Cleanup(client.Close)

		return logger
	}

	require.NotContains(t, warnings(newSupplied(t)), warning, "no drain and no gate: nothing to apply")
	require.Contains(t, warnings(newSupplied(t, WithReplayGate(func(ClusterID) bool { return true }))), warning)
}

// countingExecutor counts executions and offers each one on a channel a test can wait on.
type countingExecutor struct {
	count atomic.Int32
	ran   chan struct{}
}

// newCountingExecutor returns an executor with room for 16 unread signals.
func newCountingExecutor() *countingExecutor {
	return &countingExecutor{ran: make(chan struct{}, 16)}
}

func (e *countingExecutor) execute(context.Context, types.ReplayPayload) error {
	e.count.Add(1)
	select {
	case e.ran <- struct{}{}:
	default:
	}

	return nil
}

// newClientClosedOnCleanup builds a client whose Close is bounded and runs when the test ends.
// The cleanup is registered before the constructor runs, because the constructor starts a supplied worker.
func newClientClosedOnCleanup(t *testing.T, sessionA, sessionB cql.Session, opts ...Option) *CQLClient {
	t.Helper()
	var client *CQLClient
	t.Cleanup(func() {
		if client != nil {
			waitSignal(t, inBackground(client.Close), "Close to return")
		}
	})
	var err error
	client, err = NewCQLClient(sessionA, sessionB, opts...)
	require.NoError(t, err)

	return client
}

// startGatedWorker builds a memory worker on the client's exported gate and starts it,
// with a bounded Stop registered before the start.
func startGatedWorker(
	t *testing.T, client *CQLClient, replayer *replay.MemoryReplayer, executor *countingExecutor,
) *replay.Worker {
	t.Helper()
	worker := replay.NewMemoryWorker(replayer, executor.execute,
		replay.WithPollInterval(2*time.Millisecond),
		replay.WithClusterGate(client.ReplayAllowed),
	)
	t.Cleanup(func() {
		waitSignal(t, inBackground(worker.Stop), "the worker to stop")
	})
	require.NoError(t, worker.Start())

	return worker
}

// TestReplayGate_ExportedGateHoldsACallerBuiltWorker pins the built-after wiring:
// a worker built after the client takes the exported gate directly.
func TestReplayGate_ExportedGateHoldsACallerBuiltWorker(t *testing.T) {
	strategy := newDegradingStrategy()
	strategy.degraded.Store(true)
	replayer := replay.NewMemoryReplayer(replay.WithQueueCapacity(4))
	executor := newCountingExecutor()
	client := newClientClosedOnCleanup(t, newRecordingSession(nil), newRecordingSession(nil),
		WithWriteStrategy(strategy), WithReplayer(replayer))
	// Queued before the worker starts, so the wait below has something to hold.
	require.NoError(t, replayer.Enqueue(t.Context(), replayForA()))
	worker := startGatedWorker(t, client, replayer, executor)

	time.Sleep(30 * time.Millisecond)
	require.Zero(t, executor.count.Load(), "replay waits while the strategy reports cluster A degraded")

	strategy.degraded.Store(false)
	waitSignal(t, executor.ran, "the replay to run once the strategy recovers")
	waitSignal(t, inBackground(worker.Stop), "Stop to return")
	require.Equal(t, int32(1), executor.count.Load(), "the payload ran once")
}

// TestReplayGate_SuppliedWorkerBindsTheClientGateLate pins the late-bound wiring for a worker supplied through WithReplayWorker.
// The worker exists before the client,
// so its gate reads the client through a pointer published after construction, and stays closed until then.
func TestReplayGate_SuppliedWorkerBindsTheClientGateLate(t *testing.T) {
	strategy := newDegradingStrategy()
	replayer := replay.NewMemoryReplayer(replay.WithQueueCapacity(4))
	executor := newCountingExecutor()
	var bound atomic.Pointer[CQLClient]
	// The gate signals each refusal on the channel of the rule that refused, so the test sees it was asked.
	unpublished, byClient := make(chan struct{}, 1), make(chan struct{}, 1)
	refuse := func(rule chan<- struct{}) bool {
		select {
		case rule <- struct{}{}:
		default:
		}

		return false
	}
	worker := replay.NewMemoryWorker(replayer, executor.execute,
		replay.WithPollInterval(2*time.Millisecond),
		replay.WithClusterGate(func(c types.ClusterID) bool {
			client := bound.Load()
			if client == nil {
				return refuse(unpublished)
			}
			if !client.ReplayAllowed(c) {
				return refuse(byClient)
			}

			return true
		}),
	)
	// Queued before the client exists: the worker starts inside NewCQLClient.
	require.NoError(t, replayer.Enqueue(t.Context(), replayForA()))
	client := newClientClosedOnCleanup(t, newRecordingSession(nil), newRecordingSession(nil),
		WithWriteStrategy(strategy), WithReplayer(replayer), WithReplayWorker(worker))
	require.True(t, worker.IsRunning(), "the client started the supplied worker")
	require.True(t, client.ReplayAllowed(ClusterA), "the client's own rule would permit the replay")

	waitSignal(t, unpublished, "the gate to refuse before the client is published")
	require.Zero(t, executor.count.Load(), "the gate stays closed until the client is published")

	strategy.degraded.Store(true)
	bound.Store(client)
	waitSignal(t, byClient, "the gate to refuse by the client's rule")
	require.Zero(t, executor.count.Load(), "once published, the worker follows the client's composed gate")

	strategy.degraded.Store(false)
	waitSignal(t, executor.ran, "the replay to run once the strategy recovers")

	waitSignal(t, inBackground(client.Close), "Close to return")
	require.False(t, worker.IsRunning(), "the client still stops the supplied worker")
	require.Equal(t, int32(1), executor.count.Load(), "the payload ran once")
}

// TestReplayAllowed_AfterCloseStillReadsItsInputs pins that the gate is not a shutdown barrier:
// after Close it still follows the strategy and the predicate, and touches no session.
func TestReplayAllowed_AfterCloseStillReadsItsInputs(t *testing.T) {
	strategy := newDegradingStrategy()
	var quarantined atomic.Bool
	sa, sb := newRecordingSession(nil), newRecordingSession(nil)
	client := newClientClosedOnCleanup(t, sa, sb,
		WithWriteStrategy(strategy),
		WithReplayGate(func(ClusterID) bool { return !quarantined.Load() }),
	)
	waitSignal(t, inBackground(client.Close), "Close to return")
	require.True(t, sa.closed.Load())
	require.True(t, sb.closed.Load())

	require.True(t, client.ReplayAllowed(ClusterA), "the gate is not a shutdown barrier: it still answers true")
	quarantined.Store(true)
	require.False(t, client.ReplayAllowed(ClusterA), "the caller's predicate still changes the answer")
	quarantined.Store(false)
	strategy.degraded.Store(true)
	require.False(t, client.ReplayAllowed(ClusterA), "the strategy still changes the answer")
	strategy.latched.Store(true)
	require.True(t, client.ReplayAllowed(ClusterA))
	require.Zero(t, sa.execs.Load()+sb.execs.Load(), "the gate executed nothing on a session")
}

// TestReplayAllowed_ClusterDrainingAtCloseStaysRefused pins that Close freezes the drain state instead of clearing it:
// a cluster draining when Close completes stays refused afterwards.
func TestReplayAllowed_ClusterDrainingAtCloseStaysRefused(t *testing.T) {
	client := newClientClosedOnCleanup(t, newRecordingSession(nil), newRecordingSession(nil))
	client.drainA.Store(true)
	waitSignal(t, inBackground(client.Close), "Close to return")

	require.False(t, client.ReplayAllowed(ClusterA), "a cluster draining at Close stays refused")
	require.True(t, client.ReplayAllowed(ClusterB), "a cluster not draining at Close stays permitted")
}

// TestReplayAllowed_PanicsOnANilClient pins that the gate has no nil-client guard.
func TestReplayAllowed_PanicsOnANilClient(t *testing.T) {
	var client *CQLClient
	require.Panics(t, func() { client.ReplayAllowed(ClusterA) })
}

// TestReplayAllowed_DegradedTermAppliesOnlyWhereTheClientHoldsIt pins where the degraded term applies,
// through the exported method.
func TestReplayAllowed_DegradedTermAppliesOnlyWhereTheClientHoldsIt(t *testing.T) {
	degraded := func(latched bool) Option {
		s := newDegradingStrategy()
		s.degraded.Store(true)
		s.latched.Store(latched)

		return WithWriteStrategy(s)
	}
	tests := []struct {
		name    string
		single  bool
		opts    []Option
		allowed bool
	}{
		{name: "degraded with the probe running", opts: []Option{degraded(false)}, allowed: false},
		{name: "degraded and latched", opts: []Option{degraded(true)}, allowed: true},
		{name: "degraded with the probe disabled", opts: []Option{degraded(false), WithRecoveryProbeDisabled()}, allowed: true},
		{name: "degraded on a single cluster", single: true, opts: []Option{degraded(false)}, allowed: true},
		{
			name: "strategy without a degraded state",
			opts: []Option{WithWriteStrategy(policy.NewConcurrentDualWrite())}, allowed: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var client *CQLClient
			if tt.single {
				client = newClientClosedOnCleanup(t, newRecordingSession(nil), nil, tt.opts...)
			} else {
				client = newClientClosedOnCleanup(t, newRecordingSession(nil), newRecordingSession(nil), tt.opts...)
			}
			require.Equal(t, tt.allowed, client.ReplayAllowed(ClusterA))
		})
	}
}

// TestReplayAllowed_PredicatePanicReachesADirectCallerAndClosesAWorkerGate pins both sides of a panicking WithReplayGate predicate:
// it reaches a direct caller, and inside a worker it counts as closed.
func TestReplayAllowed_PredicatePanicReachesADirectCallerAndClosesAWorkerGate(t *testing.T) {
	var panicking atomic.Bool
	panicking.Store(true)
	replayer := replay.NewMemoryReplayer(replay.WithQueueCapacity(4))
	executor := newCountingExecutor()
	client := newClientClosedOnCleanup(t, newRecordingSession(nil), newRecordingSession(nil),
		WithReplayer(replayer),
		WithReplayGate(func(ClusterID) bool {
			if panicking.Load() {
				panic("predicate")
			}

			return true
		}),
	)
	require.PanicsWithValue(t, "predicate", func() { client.ReplayAllowed(ClusterA) })

	// Queued before the worker starts, so the wait below has something to hold.
	require.NoError(t, replayer.Enqueue(t.Context(), replayForA()))
	worker := startGatedWorker(t, client, replayer, executor)
	time.Sleep(30 * time.Millisecond)
	require.Zero(t, executor.count.Load(), "inside a worker a panicking gate counts as closed")

	panicking.Store(false)
	waitSignal(t, executor.ran, "the replay to run once the predicate stops panicking")
	waitSignal(t, inBackground(worker.Stop), "Stop to return")
	require.Equal(t, int32(1), executor.count.Load(), "the payload ran once")
}
