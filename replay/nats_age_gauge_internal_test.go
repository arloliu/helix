package replay

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

// ageGauge records, in order, every oldest-age value the worker reports for cluster A,
// and hands every queue depth it reports for cluster A to the test.
// depths is buffered and never waited on, so the reporting goroutine is not held up by a test that stopped reading.
type ageGauge struct {
	metrics.NopMetrics
	mu     sync.Mutex
	ages   []float64
	depths chan int
}

func newAgeGauge() *ageGauge {
	return &ageGauge{depths: make(chan int, 64)}
}

func (g *ageGauge) SetReplayOldestAge(cluster types.ClusterID, seconds float64) {
	if cluster != types.ClusterA {
		return
	}
	g.mu.Lock()
	g.ages = append(g.ages, seconds)
	g.mu.Unlock()
}

func (g *ageGauge) SetReplayQueueDepth(cluster types.ClusterID, depth int) {
	if cluster != types.ClusterA {
		return
	}
	select {
	case g.depths <- depth:
	default:
	}
}

// reported returns every age reported so far.
func (g *ageGauge) reported() []float64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	return append([]float64(nil), g.ages...)
}

// nextDepth returns the next depth reported for cluster A, failing the test if none arrives in time.
func (g *ageGauge) nextDepth(t *testing.T, what string) int {
	t.Helper()

	select {
	case depth := <-g.depths:
		return depth
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)

		return 0
	}
}

// hourOldPayload is a cluster A payload written an hour ago.
func hourOldPayload() types.ReplayPayload {
	return types.ReplayPayload{
		TargetCluster: types.ClusterA,
		Query:         "INSERT INTO t (k) VALUES (?)",
		Args:          []any{"k"},
		Timestamp:     time.Now().Add(-time.Hour).UnixMicro(),
		Priority:      types.PriorityHigh,
	}
}

// The age gauge is reset by a depth read that finds the cluster's backlog empty, and by no other depth read:
// one that finds messages leaves the age of the last taken message in place.
func TestNATSBackend_DepthReadOfZeroResetsTheAgeGauge(t *testing.T) {
	stream := &infoStream{info: budgetStreamInfo(1, 2)}
	gauge := newAgeGauge()
	b := budgetBackend(budgetReplayer(stream), gauge, map[uint64]int{})
	b.config.observeAge(hourOldPayload())

	b.reportDepth(t.Context(), types.ClusterA)
	require.Equal(t, 2, gauge.nextDepth(t, "the depth of the first read"))
	require.Len(t, gauge.reported(), 1, "a read that finds a backlog leaves the age as it is")

	stream.info = budgetStreamInfo(3, 0)
	b.reportDepth(t.Context(), types.ClusterA)
	require.Zero(t, gauge.nextDepth(t, "the depth of the second read"))
	ages := gauge.reported()
	require.Len(t, ages, 2, "a read that finds no backlog resets the age")
	require.Greater(t, ages[0], 3599.0)
	require.Zero(t, ages[1])
}

// A depth read that fails says nothing about the backlog, so it leaves the age gauge where it was.
func TestNATSBackend_FailedDepthReadLeavesTheAgeGauge(t *testing.T) {
	stream := &infoStream{err: errors.New("stream info refused")}
	gauge := newAgeGauge()
	b := budgetBackend(budgetReplayer(stream), gauge, map[uint64]int{})
	b.config.observeAge(hourOldPayload())

	b.reportDepth(t.Context(), types.ClusterA)

	require.Len(t, gauge.reported(), 1, "a failed read reports no age")
	require.Empty(t, gauge.depths, "and no depth")
}

// A message that keeps failing waits out a redelivery delay between its attempts,
// and the fetches that come back empty meanwhile do not reset the age gauge: the message is still in the stream.
func TestNATSWorker_AgeGaugeKeepsItsValueBetweenTheAttemptsOfAFailingMessage(t *testing.T) {
	js := startNATSForTest(t)
	r, err := NewNATSReplayer(js, WithStreamName("AGE_BETWEEN_ATTEMPTS"), WithSubjectPrefix("agebetween"))
	require.NoError(t, err)
	defer r.Close()
	require.NoError(t, r.Enqueue(t.Context(), hourOldPayload()))

	// The delay is longer than the two empty fetches, one per priority, that follow a failed attempt.
	const retryDelay = 800 * time.Millisecond
	attempted := make(chan struct{}, 16)
	gauge := newAgeGauge()
	w := NewNATSWorker(r, func(context.Context, types.ReplayPayload) error {
		attempted <- struct{}{}

		return errors.New("cluster down")
	},
		WithWorkerMetrics(gauge), WithRetryPolicy(RetryBounded),
		WithRetryDelay(retryDelay), WithMaxRetryDelay(retryDelay),
	)
	require.NoError(t, w.Start())
	for attempt := 1; attempt <= 2; attempt++ {
		select {
		case <-attempted:
		case <-time.After(10 * time.Second):
			w.Stop()
			t.Fatalf("attempt %d did not run", attempt)
		}
	}
	w.Stop()

	ages := gauge.reported()
	require.GreaterOrEqual(t, len(ages), 2, "each attempt reports the age of its message")
	for i, age := range ages {
		require.Greater(t, age, 3599.0, "age %d of %v: the message is an hour old and still in the stream", i, ages)
	}
}

// While a cluster's gate is closed the worker takes nothing for it,
// so the age gauge keeps the age of the last message taken: it is neither reset nor advanced.
// The depth gauge is what follows the backlog through a gate hold.
func TestNATSWorker_AgeGaugeIsHeldWhileTheGateIsClosed(t *testing.T) {
	js := startNATSForTest(t)
	r, err := NewNATSReplayer(js, WithStreamName("AGE_WHILE_GATED"), WithSubjectPrefix("agegated"))
	require.NoError(t, err)
	defer r.Close()
	require.NoError(t, r.Enqueue(t.Context(), hourOldPayload()))

	var gateOpen atomic.Bool
	gateOpen.Store(true)
	attempted := make(chan struct{}, 16)
	gauge := newAgeGauge()
	w := NewNATSWorker(r, func(context.Context, types.ReplayPayload) error {
		gateOpen.Store(false)
		attempted <- struct{}{}

		return errors.New("cluster down")
	},
		WithWorkerMetrics(gauge),
		WithClusterGate(func(types.ClusterID) bool { return gateOpen.Load() }),
		WithPollInterval(10*time.Millisecond),
	)
	stopOnCleanup(t, w)
	require.NoError(t, w.Start())
	select {
	case <-attempted:
	case <-time.After(10 * time.Second):
		t.Fatal("the first attempt did not run")
	}

	// Two depth reads that start after the attempt are a second apart,
	// which is about a hundred passes of the gated fetch loop.
	for len(gauge.depths) > 0 {
		<-gauge.depths
	}
	require.Equal(t, 1, gauge.nextDepth(t, "a depth read after the gate closed"))
	require.Equal(t, 1, gauge.nextDepth(t, "the depth read after that"))
	w.Stop()

	ages := gauge.reported()
	require.Len(t, ages, 1, "the gated loop reports no age, got %v", ages)
	require.Greater(t, ages[0], 3599.0)
}
