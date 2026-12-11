package helix

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/arloliu/helix/adapter/cql"
	"github.com/arloliu/helix/replay"
	"github.com/arloliu/helix/types"
	"github.com/stretchr/testify/require"
)

// closeRecorder collects the Close steps the test can observe, in the order
// they happen.
type closeRecorder struct {
	mu    sync.Mutex
	steps []string
}

func (r *closeRecorder) record(step string) {
	r.mu.Lock()
	r.steps = append(r.steps, step)
	r.mu.Unlock()
}

func (r *closeRecorder) recorded() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string(nil), r.steps...)
}

// closeOrderSession records its Close and runs onClose first, if set.
type closeOrderSession struct {
	*mockSession
	name    string
	rec     *closeRecorder
	onClose func()
}

func (s *closeOrderSession) Close() {
	if s.onClose != nil {
		s.onClose()
	}
	s.rec.record(s.name)
	s.mockSession.Close()
}

// closeOrderWorker records its Stop and runs onStop first.
type closeOrderWorker struct {
	rec    *closeRecorder
	onStop func()
}

func (w *closeOrderWorker) Start() error    { return nil }
func (w *closeOrderWorker) IsRunning() bool { return true }

func (w *closeOrderWorker) Stop() {
	w.onStop()
	w.rec.record("replay worker")
}

// degradedDeferredStrategy is a deferredStrategy that reports cluster A
// degraded, so the recovery probe runs against it.
type degradedDeferredStrategy struct {
	deferredStrategy
}

func (s *degradedDeferredStrategy) IsDegraded(cluster ClusterID) bool { return cluster == ClusterA }
func (s *degradedDeferredStrategy) RecordProbeSuccess(ClusterID)      {}

// inBackground runs fn on its own goroutine and returns a channel that closes when fn has returned.
func inBackground(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()

	return done
}

// replayForA returns a replay payload for cluster A.
func replayForA() types.ReplayPayload {
	return types.ReplayPayload{
		TargetCluster: ClusterA, Query: "INSERT INTO t (k) VALUES (1)", Timestamp: time.Now().UnixMicro(),
	}
}

// loopsCancelled reports whether Close has cancelled the topology and
// auto-refresh loops.
func loopsCancelled(c *CQLClient) (topology, autoRefresh bool) {
	return c.topology.ctx.Err() != nil, c.autoRefresh.ctx.Err() != nil
}

// TestClose_StopsComponentsInOrder pins the order in which Close stops the
// client's background components relative to one another.
func TestClose_StopsComponentsInOrder(t *testing.T) {
	rec := &closeRecorder{}
	deferred := &manualDeferredError{}
	probeEntered := make(chan struct{})
	probeReturned := make(chan struct{})

	var client *CQLClient
	var atWorkerStop struct{ topology, autoRefresh bool }
	worker := &closeOrderWorker{rec: rec, onStop: func() {
		atWorkerStop.topology, atWorkerStop.autoRefresh = loopsCancelled(client)
	}}
	var dispatcherStoppedAtSessionClose bool
	sessionA := &closeOrderSession{mockSession: newMockSession(), name: "session A", rec: rec}
	sessionB := &closeOrderSession{mockSession: newMockSession(), name: "session B", rec: rec}

	client, err := NewCQLClient(sessionA, sessionB,
		WithWriteStrategy(&degradedDeferredStrategy{deferredStrategy{result: deferred}}),
		WithReplayer(&mockReplayer{}),
		WithReplayWorker(worker),
		WithTopologyWatcher(newMockTopologyWatcher()),
		WithAutoRefresh(),
		WithSessionRefresher(func(context.Context, ClusterID, error) (cql.Session, error) {
			return nil, errors.New("refresh not expected")
		}),
		WithRecoveryProbe(RecoveryProbe{
			// Held until Close cancels it, so its return marks the probe's stop.
			Probe: func(ctx context.Context, _ cql.Session) error {
				close(probeEntered)
				<-ctx.Done()
				rec.record("probe")
				close(probeReturned)

				return ctx.Err()
			},
			Interval: time.Millisecond,
			Timeout:  time.Hour,
		}),
		WithOnClusterEvent(func(types.ClusterEvent) {}),
	)
	require.NoError(t, err)
	sessionA.onClose = func() { dispatcherStoppedAtSessionClose = client.runtime.events.stopped.Load() }

	require.NoError(t, client.Query("INSERT INTO t (id) VALUES (1)").Exec())
	waitSignal(t, probeEntered, "the recovery probe to start before Close")

	closed := make(chan struct{})
	go func() {
		client.Close()
		close(closed)
	}()

	// The deferred leg stays pending until the probe has returned, so a Close
	// that waits for deferred legs before stopping the probe hangs here.
	waitSignal(t, probeReturned, "Close to stop the recovery probe before waiting for deferred legs")
	rec.record("deferred leg")
	deferred.complete(errors.New("background failure"))

	waitSignal(t, closed, "Close to return")

	require.Equal(t,
		[]string{"probe", "deferred leg", "replay worker", "session A", "session B"},
		rec.recorded())
	require.True(t, atWorkerStop.topology, "topology watcher must stop before the replay worker")
	require.True(t, atWorkerStop.autoRefresh, "auto-refresh must stop before the replay worker")
	require.True(t, dispatcherStoppedAtSessionClose, "event dispatcher must stop before sessions close")
}

// TestCQLClient_CloseWaitsForACallersStop pins that Close does not close the sessions
// while a caller's own Stop of the same worker is still waiting for a replay attempt.
func TestCQLClient_CloseWaitsForACallersStop(t *testing.T) {
	sa, sb := newRecordingSession(nil), newRecordingSession(nil)
	replayer := replay.NewMemoryReplayer(replay.WithQueueCapacity(4))
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	worker := replay.NewMemoryWorker(replayer, func(ctx context.Context, _ types.ReplayPayload) error {
		close(entered)
		<-ctx.Done() // the caller's Stop cancels the attempt
		close(cancelled)
		<-release // the attempt is still unwinding

		return ctx.Err()
	})
	// Registered before the client starts the worker, releasing first:
	// a failed assertion still lets the attempt return and Close finish.
	releaseAttempt := sync.OnceFunc(func() { close(release) })
	var client *CQLClient
	t.Cleanup(func() {
		releaseAttempt()
		if client != nil {
			waitSignal(t, inBackground(client.Close), "Close to return once the attempt is released")
		}
	})
	var err error
	client, err = NewCQLClient(sa, sb, WithReplayer(replayer), WithReplayWorker(worker))
	require.NoError(t, err)
	require.NoError(t, replayer.Enqueue(t.Context(), replayForA()))
	waitSignal(t, entered, "the attempt to be in flight before the caller's Stop")

	stopDone := inBackground(worker.Stop)
	waitSignal(t, cancelled, "the caller's Stop to cancel the attempt")

	closeDone := inBackground(client.Close)
	// Nothing fires while Close is still waiting,
	// so it gets a bounded chance to return early before the attempt is released.
	select {
	case <-closeDone:
	case <-time.After(50 * time.Millisecond):
	}
	// Captured, not asserted: a failed assertion here would skip the release.
	closedA, closedB := sa.closed.Load(), sb.closed.Load()
	releaseAttempt()
	waitSignal(t, stopDone, "the caller's Stop to return once the attempt has")
	waitSignal(t, closeDone, "Close to return once the attempt has")

	require.False(t, closedA, "Close closed session A while a replay attempt was still in flight")
	require.False(t, closedB, "Close closed session B while a replay attempt was still in flight")
	require.True(t, sa.closed.Load(), "Close closes session A once the worker has stopped")
	require.True(t, sb.closed.Load(), "Close closes session B once the worker has stopped")
}
