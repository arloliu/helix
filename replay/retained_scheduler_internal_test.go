package replay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// payloadID identifies a payload built by numberedPayload by its cluster and number.
func payloadID(p types.ReplayPayload) string {
	return fmt.Sprintf("%s/%v", p.TargetCluster, p.Args[0])
}

// payloadLog collects payload identities from a worker callback.
// reached closes when want identities have arrived, which is the event a test waits on;
// the whole history, including an entry too many, is read after the worker has stopped.
type payloadLog struct {
	mu      sync.Mutex
	ids     []string
	want    int
	reached chan struct{}
}

// newPayloadLog returns a log whose reached channel closes at want identities.
func newPayloadLog(want int) *payloadLog {
	return &payloadLog{want: want, reached: make(chan struct{})}
}

func (l *payloadLog) add(p types.ReplayPayload) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ids = append(l.ids, payloadID(p))
	if len(l.ids) == l.want {
		close(l.reached)
	}
}

func (l *payloadLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.ids...)
}

// memoryBackendOf returns the memory backend of a worker built by NewMemoryWorker.
func memoryBackendOf(t *testing.T, w *Worker) *memoryBackend {
	t.Helper()
	b, ok := w.backend.(*memoryBackend)
	require.True(t, ok)

	return b
}

// requireDistinct fails unless every identity in a fixture is different.
// A history comparison can tell two payloads apart only if their identities differ,
// so each test that compares histories calls it before the worker starts.
func requireDistinct(t *testing.T, ids ...string) {
	t.Helper()
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		_, twice := seen[id]
		require.False(t, twice, "fixture identity %s is used twice", id)
		seen[id] = struct{}{}
	}
}

// takeRetained moves n payloads for cluster, numbered from first, through the real enqueue and dequeue,
// so each holds its capacity slot the way a payload the worker took does.
// The number is the payload's identity within its cluster: a second call for a cluster needs its own range.
func takeRetained(
	t *testing.T, replayer *MemoryReplayer, cluster types.ClusterID, first, n int,
) []types.ReplayPayload {
	t.Helper()
	payloads := make([]types.ReplayPayload, 0, n)
	for i := first; i < first+n; i++ {
		require.NoError(t, replayer.Enqueue(t.Context(), numberedPayload(cluster, i)))
	}
	for range n {
		payload, ok := replayer.tryDequeueRetained(func(c types.ClusterID) bool { return c == cluster })
		require.True(t, ok)
		payloads = append(payloads, payload)
	}

	return payloads
}

// parkRetained puts n payloads for cluster, numbered from zero, into the retained scheduler of a worker that has not started,
// in the state the worker leaves a payload in after the gate has refused it, parked and due since the given time.
func parkRetained(
	t *testing.T, replayer *MemoryReplayer, b *memoryBackend, cluster types.ClusterID, n int, since time.Time,
) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for _, payload := range takeRetained(t, replayer, cluster, 0, n) {
		b.sched.push(&retainedItem{payload: payload, attempts: 1, firstAt: since, gatedSince: since, dueAt: since})
		ids = append(ids, payloadID(payload))
	}

	return ids
}

// retryRetained puts the payload numbered index for cluster into the retained scheduler as a retry that was never parked:
// one failed attempt behind it, and due at the given time.
func retryRetained(
	t *testing.T, replayer *MemoryReplayer, b *memoryBackend, cluster types.ClusterID, index int, dueAt time.Time,
) string {
	t.Helper()
	payload := takeRetained(t, replayer, cluster, index, 1)[0]
	b.sched.push(&retainedItem{payload: payload, attempts: 1, firstAt: dueAt, dueAt: dueAt})

	return payloadID(payload)
}

// stopOnCleanup registers a bounded Stop; call it before Start.
func stopOnCleanup(t *testing.T, worker *Worker) {
	t.Helper()
	t.Cleanup(func() {
		awaitClosed(t, inBackground(worker.Stop), "the worker must stop")
	})
}

// TestMemoryWorker_StopReturnsWithAParkedBacklogAlwaysDue pins that the retained scheduler sees Stop
// even when a parked backlog is due on every pass,
// and that the shutdown sweep reports each parked payload once.
func TestMemoryWorker_StopReturnsWithAParkedBacklogAlwaysDue(t *testing.T) {
	const perCluster = 3
	replayer := NewMemoryReplayer(WithQueueCapacity(2 * perCluster))
	var open atomic.Bool
	var executed atomic.Int32
	drops := newPayloadLog(0)
	reasons := &dropReasonCounter{}
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error {
		executed.Add(1)

		return nil
	},
		// The smallest valid interval: a refused item is due again before the scheduler's next pass.
		WithPollInterval(time.Nanosecond),
		WithClusterGate(func(types.ClusterID) bool { return open.Load() }),
		WithWorkerMetrics(reasons),
		WithOnDrop(func(p types.ReplayPayload, _ error) { drops.add(p) }),
	)
	b := memoryBackendOf(t, worker)
	since := time.Now()
	want := append(parkRetained(t, replayer, b, types.ClusterA, perCluster, since),
		parkRetained(t, replayer, b, types.ClusterB, perCluster, since)...)
	requireDistinct(t, want...)
	require.Equal(t, perCluster, replayer.PendingByCluster(types.ClusterA), "the fixture holds cluster A's slots")
	require.Equal(t, perCluster, replayer.PendingByCluster(types.ClusterB), "the fixture holds cluster B's slots")

	// Registered before Start.
	// Opening the gate lets a scheduler that never saw the stop run its backlog out and exit,
	// so a failed run is joined instead of left spinning.
	t.Cleanup(func() {
		open.Store(true)
		awaitClosed(t, inBackground(worker.Stop), "the worker must stop once the gate is open")
	})
	require.NoError(t, worker.Start())

	awaitClosed(t, inBackground(worker.Stop), "Stop must return while a parked backlog is always due")
	require.ElementsMatch(t, want, drops.all(), "every parked payload is reported once")
	gotReasons := reasons.reasons // read after Stop has joined the goroutines that record drops
	require.Len(t, gotReasons, 2*perCluster)
	for _, reason := range gotReasons {
		require.Equal(t, types.ReplayDropShutdown, reason)
	}
	require.Zero(t, executed.Load(), "a gated payload is never executed")
	require.Zero(t, replayer.Len(), "every slot is released")
}

// TestMemoryBackend_AttemptRetainedParksARetryTheGateRefuses pins how a retry
// that was never parked is parked when the gate refuses it in the retry pool.
func TestMemoryBackend_AttemptRetainedParksARetryTheGateRefuses(t *testing.T) {
	const poll = time.Second
	replayer := NewMemoryReplayer(WithQueueCapacity(1))
	var executed, drops atomic.Int32
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error {
		executed.Add(1)

		return nil
	},
		WithPollInterval(poll),
		WithClusterGate(func(types.ClusterID) bool { return false }),
		WithOnDrop(func(types.ReplayPayload, error) { drops.Add(1) }),
	)
	b := memoryBackendOf(t, worker)
	// A retry that has failed once and was never parked; the worker is not started.
	failedAt := time.Now().Add(-time.Minute)
	it := &retainedItem{payload: takeRetained(t, replayer, types.ClusterA, 0, 1)[0], attempts: 1, firstAt: failedAt}

	before := time.Now()
	b.retrySem <- struct{}{}
	b.retryWG.Add(1)
	b.attemptRetained(it)
	after := time.Now()

	require.Zero(t, executed.Load(), "a refused retry is not executed")
	require.Zero(t, drops.Load(), "and is not dropped")
	require.False(t, it.gatedSince.Before(before), "the refusal marks the item parked from now")
	require.False(t, it.gatedSince.After(after))
	require.Equal(t, it.gatedSince.Add(poll), it.dueAt, "it is due for another look one poll interval later")
	require.Equal(t, failedAt, it.firstAt, "the retry window is untouched until an attempt runs")
	require.Equal(t, 1, it.attempts, "the refusal counts no attempt")
	require.Equal(t, []*retainedItem{it}, b.sched.drain(), "the item is back in the scheduler")
	require.Equal(t, 1, replayer.PendingByCluster(types.ClusterA), "it keeps its slot")
	require.Empty(t, b.retrySem, "the pool slot is given back")
}

// TestMemoryWorker_ParkedBacklogCostsOneGateCallPerPoll pins
// that a parked backlog costs a bounded number of gate calls per poll interval, not one per payload,
// and that every payload still runs once when the gate opens.
func TestMemoryWorker_ParkedBacklogCostsOneGateCallPerPoll(t *testing.T) {
	const parked = 500
	const poll = 10 * time.Millisecond
	replayer := NewMemoryReplayer(WithQueueCapacity(parked + 1))
	var open atomic.Bool
	var gateCalls atomic.Int64
	marker := newPayloadLog(1)
	released := newPayloadLog(parked)
	drops := newPayloadLog(0)
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil },
		WithPollInterval(poll),
		WithClusterGate(func(c types.ClusterID) bool {
			if c == types.ClusterB {
				return true
			}
			gateCalls.Add(1)

			return open.Load()
		}),
		WithOnSuccess(func(p types.ReplayPayload) {
			if p.TargetCluster == types.ClusterB {
				marker.add(p)

				return
			}
			released.add(p)
		}),
		WithOnDrop(func(p types.ReplayPayload, _ error) { drops.add(p) }),
	)
	b := memoryBackendOf(t, worker)
	since := time.Now().Add(-time.Minute)
	want := parkRetained(t, replayer, b, types.ClusterA, parked, since)
	// A cluster B retry due just after the parked items.
	// The scheduler takes items in due order, so it reaches this one only when it has taken every parked item once.
	markerID := retryRetained(t, replayer, b, types.ClusterB, 0, since.Add(time.Millisecond))
	requireDistinct(t, append([]string{markerID}, want...)...)
	require.Equal(t, parked, replayer.PendingByCluster(types.ClusterA), "the fixture holds every slot")
	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())
	awaitClosed(t, marker.reached, "the scheduler must pass over the parked backlog and reach the retry behind it")

	// The claim is an absence: the backlog does not multiply gate calls.
	// A bounded window is the only shape available for that.
	// The calls counted are the ones made inside the timed interval:
	// the clock is read before the counter at the start, and after it at the end.
	start := time.Now()
	before := gateCalls.Load()
	time.Sleep(20 * poll)
	calls := gateCalls.Load() - before
	polls := int64(time.Since(start)/poll) + 1
	require.LessOrEqual(t, calls, 4*polls,
		"a parked backlog costs a fixed number of gate calls per poll interval, not one per payload")
	require.Equal(t, parked, replayer.PendingByCluster(types.ClusterA), "parked payloads keep their slots")

	open.Store(true)
	awaitClosed(t, released.reached, "every parked payload must be replayed once the gate opens")
	awaitClosed(t, inBackground(worker.Stop), "Stop must return")
	require.ElementsMatch(t, want, released.all(), "each parked payload is replayed exactly once")
	require.Equal(t, []string{markerID}, marker.all(), "the retry behind the backlog ran once")
	require.Empty(t, drops.all(), "no payload is dropped")
	require.Zero(t, replayer.Len(), "every slot is released")
}

// TestMemoryWorker_RetryBehindAParkedBacklogStillRuns pins
// that a permitted retry due behind a large parked backlog of a closed cluster still runs.
func TestMemoryWorker_RetryBehindAParkedBacklogStillRuns(t *testing.T) {
	const parked = 5000
	replayer := NewMemoryReplayer(WithQueueCapacity(parked + 1))
	successes := newPayloadLog(1)
	drops := newPayloadLog(0)
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil },
		WithPollInterval(time.Millisecond),
		WithClusterGate(func(c types.ClusterID) bool { return c == types.ClusterB }),
		WithOnSuccess(successes.add),
		WithOnDrop(func(p types.ReplayPayload, _ error) { drops.add(p) }),
	)
	b := memoryBackendOf(t, worker)
	since := time.Now().Add(-time.Minute)
	wantA := parkRetained(t, replayer, b, types.ClusterA, parked, since)
	// Due after every parked item, so each of them is ahead of it in the scheduler.
	retryID := retryRetained(t, replayer, b, types.ClusterB, 0, since.Add(time.Millisecond))
	requireDistinct(t, append([]string{retryID}, wantA...)...)
	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())

	awaitClosed(t, successes.reached, "a permitted retry must run although a closed cluster's backlog is ahead of it")
	// Read before stopping: Stop drops what is still parked and releases its slots.
	require.Equal(t, parked, replayer.PendingByCluster(types.ClusterA), "cluster A's payloads keep their slots")
	awaitClosed(t, inBackground(worker.Stop), "Stop must return")

	require.Equal(t, []string{retryID}, successes.all(), "only the permitted retry ran, once")
	gotA := drops.all()
	slices.Sort(wantA)
	slices.Sort(gotA)
	require.Equal(t, wantA, gotA, "cluster A's payloads are reported once at shutdown")
	require.Zero(t, replayer.Len())
}

// TestMemoryWorker_ClosedGateOnOneClusterDoesNotHoldTheOther pins
// that one cluster's closed gate does not hold the other cluster's parked payloads.
func TestMemoryWorker_ClosedGateOnOneClusterDoesNotHoldTheOther(t *testing.T) {
	const perCluster = 20
	replayer := NewMemoryReplayer(WithQueueCapacity(2*perCluster + 1))
	var openB atomic.Bool
	successes := newPayloadLog(perCluster)
	drops := newPayloadLog(0)
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil },
		WithPollInterval(2*time.Millisecond),
		WithClusterGate(func(c types.ClusterID) bool { return c == types.ClusterB && openB.Load() }),
		WithOnSuccess(successes.add),
		WithOnDrop(func(p types.ReplayPayload, _ error) { drops.add(p) }),
	)
	b := memoryBackendOf(t, worker)
	since := time.Now()
	wantA := parkRetained(t, replayer, b, types.ClusterA, perCluster, since)
	wantB := parkRetained(t, replayer, b, types.ClusterB, perCluster, since)
	// One cluster A retry that was never parked, numbered after the parked ones.
	// Whether the pool has parked it or the scheduler has not reached it when Stop arrives, it is reported once.
	wantA = append(wantA, retryRetained(t, replayer, b, types.ClusterA, perCluster, since))
	requireDistinct(t, append(append([]string(nil), wantA...), wantB...)...)

	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())
	openB.Store(true)
	awaitClosed(t, successes.reached, "cluster B must drain while cluster A's gate stays closed")
	// Read before stopping: Stop drops what is still parked and releases its slots.
	require.Equal(t, perCluster+1, replayer.PendingByCluster(types.ClusterA), "cluster A's payloads keep their slots")
	awaitClosed(t, inBackground(worker.Stop), "Stop must return")

	require.ElementsMatch(t, wantB, successes.all(), "only cluster B's payloads ran, each once")
	require.ElementsMatch(t, wantA, drops.all(), "cluster A's payloads are reported once at shutdown")
	require.Zero(t, replayer.Len())
}

// TestMemoryBackend_ParkedTimeDoesNotSpendRetryWindow pins that time spent parked is given back to the retry window
// when the attempt finally runs.
func TestMemoryBackend_ParkedTimeDoesNotSpendRetryWindow(t *testing.T) {
	replayer := NewMemoryReplayer(WithQueueCapacity(1))
	var drops atomic.Int32
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error {
		return errors.New("still failing")
	},
		WithRetryWindow(time.Minute),
		WithOnDrop(func(types.ReplayPayload, error) { drops.Add(1) }),
	)
	b := memoryBackendOf(t, worker)
	b.stopCtx = t.Context() // the worker is not started; one attempt is driven by hand

	// One second of failing, then two hours parked:
	// far past the one-minute window unless the parked time is given back.
	now := time.Now()
	it := &retainedItem{
		payload:    numberedPayload(types.ClusterA, 0),
		attempts:   1,
		firstAt:    now.Add(-2*time.Hour - time.Second),
		gatedSince: now.Add(-2 * time.Hour),
	}
	b.retrySem <- struct{}{}
	b.retryWG.Add(1)
	b.attemptRetained(it)

	require.Zero(t, drops.Load(), "time spent parked must not expire the retry window")
	require.Equal(t, []*retainedItem{it}, b.sched.drain(), "the item waits for its next attempt")
	require.True(t, it.gatedSince.IsZero())
	require.Equal(t, 2, it.attempts)
}

// TestMemoryBackend_ReparkedAsksTheGateOncePerPollInterval drives reparked with its own clock:
// a closed answer is reused for one poll interval per cluster,
// a permitted answer is asked again for each item,
// and no attempt or retry-window field changes.
func TestMemoryBackend_ReparkedAsksTheGateOncePerPollInterval(t *testing.T) {
	const poll = time.Second
	replayer := NewMemoryReplayer(WithQueueCapacity(8))
	// One goroutine drives everything, so plain maps are enough.
	open := map[types.ClusterID]bool{}
	asked := map[types.ClusterID]int{}
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil },
		WithPollInterval(poll),
		WithClusterGate(func(c types.ClusterID) bool {
			asked[c]++

			return open[c]
		}),
	)
	b := memoryBackendOf(t, worker)
	t0 := time.Now()
	parkedAt := t0.Add(-time.Minute)
	parked := func(cluster types.ClusterID, i int) *retainedItem {
		return &retainedItem{payload: numberedPayload(cluster, i), attempts: 1, firstAt: parkedAt, gatedSince: parkedAt}
	}
	closedUntil := make(map[types.ClusterID]time.Time)

	a1 := parked(types.ClusterA, 1)
	require.True(t, b.reparked(a1, t0, closedUntil), "a closed gate keeps a parked item waiting")
	require.Equal(t, t0.Add(poll), a1.dueAt, "the item is due one poll interval after the refusal")
	require.Equal(t, 1, asked[types.ClusterA])
	require.Equal(t, []*retainedItem{a1}, b.sched.drain(), "the item is back in the scheduler")

	a2 := parked(types.ClusterA, 2)
	require.True(t, b.reparked(a2, t0.Add(poll/2), closedUntil))
	require.Equal(t, t0.Add(poll), a2.dueAt, "an item due inside the interval shares the cluster's due time")
	require.Equal(t, 1, asked[types.ClusterA], "the gate is not asked again inside the interval")
	require.Equal(t, []*retainedItem{a2}, b.sched.drain())

	open[types.ClusterB] = true
	b1 := parked(types.ClusterB, 1)
	require.False(t, b.reparked(b1, t0.Add(poll/2), closedUntil), "cluster A's answer does not hold cluster B")
	require.Equal(t, 1, asked[types.ClusterB])
	b2 := parked(types.ClusterB, 2)
	require.False(t, b.reparked(b2, t0.Add(poll/2), closedUntil))
	require.Equal(t, 2, asked[types.ClusterB], "a permitted answer is not remembered: each released item asks")

	retry := &retainedItem{payload: numberedPayload(types.ClusterA, 3), attempts: 1, firstAt: t0}
	require.False(t, b.reparked(retry, t0.Add(poll/2), closedUntil), "a retry that was never parked goes to the pool")
	require.Equal(t, 1, asked[types.ClusterA], "and the attempt, not the scheduler, asks the gate for it")

	require.True(t, b.reparked(a1, t0.Add(poll), closedUntil))
	require.Equal(t, 2, asked[types.ClusterA], "the gate is asked again the instant the interval ends")
	require.Equal(t, t0.Add(2*poll), a1.dueAt)
	require.Equal(t, []*retainedItem{a1}, b.sched.drain())

	open[types.ClusterA] = true
	require.False(t, b.reparked(a1, t0.Add(2*poll), closedUntil), "the first ask after reopening releases the item")
	require.Equal(t, 3, asked[types.ClusterA])
	require.Empty(t, b.sched.drain(), "a released item is not put back")

	require.Equal(t, 1, a1.attempts, "waiting behind the gate counts no attempt")
	require.Equal(t, parkedAt, a1.gatedSince, "the parked time keeps running from the first refusal")
	require.Equal(t, parkedAt, a1.firstAt, "the retry window is credited only when an attempt runs")
}

// TestMemoryBackend_ReparkedTreatsAPanickingGateAsClosed pins that reparked treats a panicking gate as closed.
func TestMemoryBackend_ReparkedTreatsAPanickingGateAsClosed(t *testing.T) {
	replayer := NewMemoryReplayer(WithQueueCapacity(1))
	worker := NewMemoryWorker(replayer, func(context.Context, types.ReplayPayload) error { return nil },
		WithPollInterval(time.Second),
		WithClusterGate(func(types.ClusterID) bool { panic("gate") }),
	)
	b := memoryBackendOf(t, worker)
	now := time.Now()
	it := &retainedItem{payload: numberedPayload(types.ClusterA, 0), attempts: 1, firstAt: now, gatedSince: now}

	require.True(t, b.reparked(it, now, make(map[types.ClusterID]time.Time)))
	require.Equal(t, now.Add(time.Second), it.dueAt)
	require.Equal(t, []*retainedItem{it}, b.sched.drain())
}
