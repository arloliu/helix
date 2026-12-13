package replay

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// awaitClosed fails the test with msg unless ch closes within five seconds.
func awaitClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}

// inBackground runs fn on its own goroutine and returns a channel that closes when fn has returned.
func inBackground(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()

	return done
}

// numberedPayload returns a payload for cluster whose single argument is i.
func numberedPayload(cluster types.ClusterID, i int) types.ReplayPayload {
	return types.ReplayPayload{
		TargetCluster: cluster, Query: "INSERT INTO t (id) VALUES (?)", Args: []any{i},
		Timestamp: time.Now().UnixMicro(), Priority: types.PriorityHigh,
	}
}

// stopWithQueuedPayload starts a worker whose gate is closed, so one payload stays queued, and stops it:
// the shutdown sweep reports the payload through OnDrop on a worker goroutine while Stop is waiting.
func stopWithQueuedPayload(t *testing.T, onDrop func(w *Worker)) (stopped <-chan struct{}) {
	t.Helper()
	replayer := NewMemoryReplayer(WithQueueCapacity(1))
	var worker *Worker
	worker = NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil },
		WithClusterGate(func(types.ClusterID) bool { return false }),
		WithOnDrop(func(types.ReplayPayload, error) { onDrop(worker) }),
	)
	require.NoError(t, replayer.Enqueue(t.Context(), numberedPayload(types.ClusterA, 0)))
	t.Cleanup(func() {
		awaitClosed(t, inBackground(worker.Stop), "the worker must stop")
	})
	require.NoError(t, worker.Start())

	return inBackground(worker.Stop)
}

// TestWorker_StartFromACallbackDuringStopReturnsAtOnce pins that Start called from a worker callback
// while a stop is in progress returns the stopped error at once instead of waiting for the stop.
func TestWorker_StartFromACallbackDuringStopReturnsAtOnce(t *testing.T) {
	startErr := make(chan error, 1)
	stopped := stopWithQueuedPayload(t, func(w *Worker) { startErr <- w.Start() })
	select {
	case err := <-startErr:
		require.EqualError(t, err, "helix: worker has been stopped")
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return from inside OnDrop")
	}
	awaitClosed(t, stopped, "Stop must return")
}

// TestWorker_SetClusterNamesFromACallbackDuringStopReturnsAtOnce pins that SetClusterNames called from a worker callback
// while a stop is in progress returns at once and changes nothing,
// because Stop does not hold the lifecycle lock while it waits.
func TestWorker_SetClusterNamesFromACallbackDuringStopReturnsAtOnce(t *testing.T) {
	renamed := make(chan types.ClusterNames, 1)
	var worker *Worker
	stopped := stopWithQueuedPayload(t, func(w *Worker) {
		worker = w
		w.SetClusterNames(types.ClusterNames{A: "renamed-a", B: "renamed-b"})
		renamed <- w.config.ClusterNames
	})
	select {
	case names := <-renamed:
		require.Equal(t, DefaultWorkerConfig().ClusterNames, names, "a call after Start changes nothing")
	case <-time.After(5 * time.Second):
		t.Fatal("SetClusterNames did not return from inside OnDrop")
	}
	awaitClosed(t, stopped, "Stop must return")
	require.Equal(t, DefaultWorkerConfig().ClusterNames, worker.config.ClusterNames)
}

// TestWorker_SetMetricsFromACallbackDuringStopReturnsAtOnce pins that SetMetrics called from a worker callback
// while a stop is in progress returns at once and changes nothing,
// because Stop does not hold the lifecycle lock while it waits.
func TestWorker_SetMetricsFromACallbackDuringStopReturnsAtOnce(t *testing.T) {
	configured := make(chan bool, 1)
	stopped := stopWithQueuedPayload(t, func(w *Worker) {
		w.SetMetrics(newOptionalCollector())
		configured <- w.MetricsConfigured()
	})
	select {
	case got := <-configured:
		require.False(t, got, "a call after Start changes nothing")
	case <-time.After(5 * time.Second):
		t.Fatal("SetMetrics did not return from inside OnDrop")
	}
	awaitClosed(t, stopped, "Stop must return")
}

// TestWorker_StopBeforeStartIsANoOpAndStopIsTerminal pins the lifecycle errors:
// a Stop before Start changes nothing,
// and a Stop after Start is terminal.
func TestWorker_StopBeforeStartIsANoOpAndStopIsTerminal(t *testing.T) {
	replayer := NewMemoryReplayer(WithQueueCapacity(1))
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil })
	stop := func(msg string) {
		t.Helper()
		awaitClosed(t, inBackground(worker.Stop), msg)
	}
	t.Cleanup(func() { stop("the worker must stop") })

	stop("a Stop before Start must return")
	require.False(t, worker.IsRunning())
	require.NoError(t, worker.Start(), "Stop before Start must not make the worker terminal")
	require.True(t, worker.IsRunning())
	require.EqualError(t, worker.Start(), "helix: worker already running")
	stop("Stop must return")
	require.False(t, worker.IsRunning())
	require.EqualError(t, worker.Start(), "helix: worker has been stopped")
	stop("a Stop after a completed Stop must return")
}

// TestWorker_SetClusterNamesAppliesOnlyBeforeStart pins that the names set before Start are the ones the worker keeps:
// a call while it runs or after Stop changes nothing.
func TestWorker_SetClusterNamesAppliesOnlyBeforeStart(t *testing.T) {
	worker := NewMemoryWorker(NewMemoryReplayer(WithQueueCapacity(1)), func(context.Context, types.ReplayPayload) error { return nil })
	stopOnCleanup(t, worker)
	before := types.ClusterNames{A: "east", B: "west"}

	worker.SetClusterNames(before)
	require.Equal(t, before, worker.config.ClusterNames, "a call before Start applies")

	require.NoError(t, worker.Start())
	worker.SetClusterNames(types.ClusterNames{A: "running-a", B: "running-b"})
	require.Equal(t, before, worker.config.ClusterNames, "a call while the worker runs changes nothing")

	awaitClosed(t, inBackground(worker.Stop), "Stop must return")
	worker.SetClusterNames(types.ClusterNames{A: "stopped-a", B: "stopped-b"})
	require.Equal(t, before, worker.config.ClusterNames, "a call after Stop changes nothing")
}

// TestWorker_StopAfterAFailedStartChangesNothing pins that Stop on a worker
// whose Start failed neither marks it stopped nor hides its startup error.
func TestWorker_StopAfterAFailedStartChangesNothing(t *testing.T) {
	closed := func(ch <-chan struct{}) bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
	// stopTwice also shows that neither Stop published or closed anything.
	stopTwice := func(t *testing.T, worker *Worker) {
		t.Helper()
		awaitClosed(t, inBackground(worker.Stop), "a Stop after a failed Start must return")
		awaitClosed(t, inBackground(worker.Stop), "a second Stop after a failed Start must return")
		require.False(t, worker.IsRunning())
		require.Nil(t, worker.stopDone, "a Stop that stopped nothing publishes no done channel")
		require.False(t, closed(worker.stopCh), "a Stop that stopped nothing leaves the stop channel open")
	}

	t.Run("zero value", func(t *testing.T) {
		var worker Worker
		require.EqualError(t, worker.Start(), "helix: worker is not initialized")
		stopTwice(t, &worker)
		require.EqualError(t, worker.Start(), "helix: worker is not initialized")
	})

	t.Run("stored startup error", func(t *testing.T) {
		worker := NewMemoryWorker(NewMemoryReplayer(WithQueueCapacity(1)), nil)
		startErr := worker.Start()
		require.EqualError(t, startErr, "helix: replay worker requires a non-nil execute function")
		stopTwice(t, worker)
		require.Same(t, startErr, worker.Start(), "the stored error is returned again, not the stopped error")
	})
}

// heldBackend is a worker backend a test holds at each step:
// Start's registration, each cluster's goroutine, and the eviction watch.
// Its goroutines ignore the stop channel and end only when the test releases them.
type heldBackend struct {
	wg          *sync.WaitGroup
	registering chan struct{} // closed when Start asks how many goroutines to register
	register    chan struct{} // Start gets its answer when this closes
	release     map[string]chan struct{}
}

func newHeldBackend(wg *sync.WaitGroup) *heldBackend {
	return &heldBackend{
		wg:          wg,
		registering: make(chan struct{}),
		register:    make(chan struct{}),
		release: map[string]chan struct{}{
			"cluster A": make(chan struct{}), "cluster B": make(chan struct{}), "eviction watch": make(chan struct{}),
		},
	}
}

func (b *heldBackend) numWorkers() int {
	close(b.registering)
	<-b.register

	return 2
}

func (b *heldBackend) start(cluster types.ClusterID) {
	defer b.wg.Done()
	if cluster == types.ClusterA {
		<-b.release["cluster A"]

		return
	}
	<-b.release["cluster B"]
}

func (b *heldBackend) watchEvictions() {
	defer b.wg.Done()
	<-b.release["eviction watch"]
}

func (b *heldBackend) backendType() string { return "held" }

// TestWorker_EveryStopWaitsForEachRegisteredGoroutine holds Start between marking the worker running and registering its goroutines,
// then holds each registered goroutine in turn.
// A Stop issued during registration and one issued after it must both wait for every registered goroutine.
// It is the deterministic guard for the Start and Stop race that TestWorker_StopJoinsAStartItRaces stresses.
func TestWorker_EveryStopWaitsForEachRegisteredGoroutine(t *testing.T) {
	worker := &Worker{stopCh: make(chan struct{})}
	worker.config.EvictionWatch = true
	backend := newHeldBackend(&worker.wg)
	worker.backend = backend
	steps := []string{"cluster A", "cluster B", "eviction watch"}
	finishRegistering := sync.OnceFunc(func() { close(backend.register) })
	// Registered before Start: whatever fails, every held step is released and the worker is joined.
	t.Cleanup(func() {
		finishRegistering()
		for _, step := range steps {
			select {
			case <-backend.release[step]:
			default:
				close(backend.release[step])
			}
		}
		awaitClosed(t, inBackground(worker.Stop), "the worker must stop once the backend is released")
	})
	// Nothing fires while a Stop is still waiting, so each check is a bounded chance to return early.
	returnedEarly := func(stops ...<-chan struct{}) bool {
		time.Sleep(50 * time.Millisecond)
		for _, stop := range stops {
			select {
			case <-stop:
				return true
			default:
			}
		}

		return false
	}

	started := inBackground(func() { _ = worker.Start() })
	awaitClosed(t, backend.registering, "Start must reach the backend")
	// Start has marked the worker running and has registered nothing yet.
	first := inBackground(worker.Stop)
	duringRegistration := returnedEarly(first)
	finishRegistering()
	awaitClosed(t, started, "Start must return once registration is released")
	second := inBackground(worker.Stop)

	var early []string
	for _, step := range steps {
		if returnedEarly(first, second) {
			early = append(early, step)
		}
		close(backend.release[step])
	}
	awaitClosed(t, first, "the first Stop must return once every registered goroutine has finished")
	awaitClosed(t, second, "the second Stop must return once every registered goroutine has finished")

	require.False(t, duringRegistration, "a Stop returned while Start was still registering the worker's goroutines")
	require.Empty(t, early, "a Stop returned while these registered goroutines were still running")
}
