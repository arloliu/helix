package replay

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/metrics"
)

// optionalCollector is a collector with every optional replay method, through the no-op it embeds.
// The pointer field gives each one an address of its own, so two of them never compare as the same.
type optionalCollector struct{ *metrics.NopMetrics }

func newOptionalCollector() *optionalCollector {
	return &optionalCollector{NopMetrics: metrics.NewNopMetrics()}
}

// TestWorker_SetMetricsReachesTheOptionalRecorders pins that a collector injected after construction,
// which is how a client hands its collector to a worker it was given,
// receives the optional backlog, stream and consumer series as well as the base ones.
func TestWorker_SetMetricsReachesTheOptionalRecorders(t *testing.T) {
	builders := map[string]func() *Worker{
		"memory": func() *Worker { return NewMemoryWorker(NewMemoryReplayer(), succeed) },
		"nats":   func() *Worker { return NewNATSWorker(nil, succeed) },
	}
	for name, build := range builders {
		t.Run(name, func(t *testing.T) {
			injected := newOptionalCollector()
			w := build()
			w.SetMetrics(nil)
			require.False(t, w.MetricsConfigured(), "a nil collector is not an injection")

			w.SetMetrics(injected)
			w.SetMetrics(newOptionalCollector())

			require.Same(t, injected, w.Metrics(), "the base collector")
			require.Same(t, injected, w.config.backlogMetrics(), "the backlog recorder")
			require.Same(t, injected, w.config.streamMetrics(), "the stream recorder")
			require.Same(t, injected, w.config.consumerMetrics(), "the consumer recorder")
			require.True(t, w.MetricsConfigured(), "the first injection stands against a later one")
		})
	}
}

// TestWorker_SetMetricsKeepsACollectorGivenAtConstruction pins that WithWorkerMetrics stays authoritative.
func TestWorker_SetMetricsKeepsACollectorGivenAtConstruction(t *testing.T) {
	given, later := newOptionalCollector(), newOptionalCollector()
	w := NewMemoryWorker(NewMemoryReplayer(), succeed, WithWorkerMetrics(given))

	w.SetMetrics(later)

	require.Same(t, given, w.Metrics(), "the base collector")
	require.Same(t, given, w.config.backlogMetrics(), "the backlog recorder")
	require.Same(t, given, w.config.streamMetrics(), "the stream recorder")
	require.Same(t, given, w.config.consumerMetrics(), "the consumer recorder")
}

// TestWorker_SetMetricsChangesNothingOnceStarted pins the boundary of injection:
// a worker that is running, or has been stopped, keeps the collector it had.
// Each worker is built without WithWorkerMetrics and has never been injected,
// because any other worker ignores SetMetrics whatever its state.
func TestWorker_SetMetricsChangesNothingOnceStarted(t *testing.T) {
	states := map[string]func(t *testing.T, w *Worker){
		"running": func(t *testing.T, w *Worker) {
			t.Helper()
			require.NoError(t, w.Start())
			t.Cleanup(w.Stop)
		},
		"stopped": func(t *testing.T, w *Worker) {
			t.Helper()
			require.NoError(t, w.Start())
			w.Stop()
		},
	}
	for name, enter := range states {
		t.Run(name, func(t *testing.T) {
			w := NewMemoryWorker(NewMemoryReplayer(), succeed)
			base, backlog, stream := w.Metrics(), w.config.backlogMetrics(), w.config.streamMetrics()
			consumer := w.config.consumerMetrics()
			enter(t, w)

			w.SetMetrics(newOptionalCollector())

			require.Same(t, base, w.Metrics(), "the base collector")
			require.Same(t, backlog, w.config.backlogMetrics(), "the backlog recorder")
			require.Same(t, stream, w.config.streamMetrics(), "the stream recorder")
			require.Same(t, consumer, w.config.consumerMetrics(), "the consumer recorder")
			require.False(t, w.MetricsConfigured(), "a refused injection must not count as a configured collector")
		})
	}
}

// TestWorker_SetMetricsWaitsForALifecycleChange pins that SetMetrics takes the lock Start and Stop change the worker's state under.
// Stop clears running before it sets stopped;
// a call that read the two without that lock could fall between them and replace the collector under the worker's goroutines.
func TestWorker_SetMetricsWaitsForALifecycleChange(t *testing.T) {
	w := NewMemoryWorker(NewMemoryReplayer(), succeed)
	injected := newOptionalCollector()

	w.lifecycle.Lock() // a Start or Stop in progress
	ids := make(chan string, 1)
	done := inBackground(func() {
		ids <- goroutineID()
		w.SetMetrics(injected)
	})
	id := <-ids
	// Nothing fires when a goroutine blocks on a mutex, so its state is read from a stack dump.
	require.Eventually(t, func() bool { return isClosed(done) || waitsOnMutex(id) },
		5*time.Second, time.Millisecond, "SetMetrics neither returned nor blocked")
	returnedEarly := isClosed(done)
	w.lifecycle.Unlock()
	require.False(t, returnedEarly, "SetMetrics returned while the lifecycle lock was held")

	awaitClosed(t, done, "SetMetrics must return once the lock is free")
	require.Same(t, injected, w.Metrics(), "a worker never started takes the collector once the lock is free")
}

// goroutineID returns the id of the calling goroutine, read from the header of its own stack dump.
func goroutineID() string {
	buf := make([]byte, 64)
	n := runtime.Stack(buf, false)

	return strings.Fields(string(buf[:n]))[1]
}

// waitsOnMutex reports whether the goroutine with id is blocked acquiring a sync.Mutex,
// read from the header of its entry in a dump of every goroutine.
func waitsOnMutex(id string) bool {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), "goroutine "+id+" [sync.Mutex.Lock")
		}
		buf = make([]byte, 2*len(buf)) // the dump was truncated; retry bigger
	}
}
