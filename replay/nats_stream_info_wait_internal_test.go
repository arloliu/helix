package replay

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// endedContext is a context that has ended before the call it is passed to, and the error it ended with.
type endedContext struct {
	name string
	ctx  context.Context
	want error
}

// hookedContext is a context whose Done runs onDone the first time it is called.
// streamInfoLock calls Done only once it has found the lock held, so onDone runs while the caller is about to wait.
type hookedContext struct {
	context.Context
	once   sync.Once
	onDone func()
}

func (c *hookedContext) Done() <-chan struct{} {
	c.once.Do(c.onDone)

	return c.Context.Done()
}

// endedContexts returns the two ways a caller's context can have ended: cancelled, and past its deadline.
func endedContexts(t *testing.T) []endedContext {
	t.Helper()
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	t.Cleanup(cancelExpired)

	return []endedContext{
		{name: "cancelled", ctx: cancelled, want: context.Canceled},
		{name: "past its deadline", ctx: expired, want: context.DeadlineExceeded},
	}
}

// holdStreamRead makes the next Info call on s wait until release is called,
// and returns a channel that closes once that call has begun waiting.
// The release is also registered for cleanup,
// after the replayer's own cleanup, so it runs first and a test that fails before it releases leaves no call waiting.
func holdStreamRead(t *testing.T, s *observedStream) (entered <-chan struct{}, release func()) {
	t.Helper()
	in, out := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(out) })
	t.Cleanup(release)
	s.mu.Lock()
	s.holdInfo = func() {
		close(in)
		<-out
	}
	s.mu.Unlock()

	return in, release
}

// noteStreamRead returns a channel that closes when the next Info call on s begins.
func noteStreamRead(s *observedStream) <-chan struct{} {
	began := make(chan struct{})
	s.mu.Lock()
	s.holdInfo = func() { close(began) }
	s.mu.Unlock()

	return began
}

// isClosed reports whether ch has been closed.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// A caller that waits for another call's stream read stops waiting when its context ends,
// returns the error the client gives for that context, and reads nothing.
// The waiters give up one after another behind one held read,
// so one that released a lock it did not hold would let the next one read beside the holder.
func TestNATSReplayer_StreamReadWaitEndsWithTheContext(t *testing.T) {
	js := startNATSForTest(t)
	r, s := checkedReplayer(t, js, "INFO-WAIT")
	require.NoError(t, r.Enqueue(t.Context(), hourOldPayload()))
	entered, release := holdStreamRead(t, s)
	var held int
	var heldErr error
	holder := inBackground(func() { held, heldErr = r.Pending(t.Context()) })
	awaitClosed(t, entered, "the holder's stream read never began")
	other := noteStreamRead(s)

	waiters := []struct {
		name string
		read func(context.Context) error
	}{
		{name: "Pending", read: func(ctx context.Context) error {
			_, err := r.Pending(ctx)
			return err
		}},
		{name: "PendingByCluster", read: func(ctx context.Context) error {
			_, err := r.PendingByCluster(ctx, types.ClusterA)
			return err
		}},
	}
	for _, w := range waiters {
		for _, end := range endedContexts(t) {
			var err error
			returned := inBackground(func() { err = w.read(end.ctx) })
			awaitClosed(t, returned, w.name+" with a context "+end.name+" did not return while another call held the stream read")
			require.ErrorIs(t, err, end.want, "%s with a context %s", w.name, end.name)
			require.ErrorContains(t, err, "helix: failed to get stream info", "%s with a context %s", w.name, end.name)
			require.False(t, isClosed(other), "%s with a context %s read the stream", w.name, end.name)
		}
	}

	release()
	awaitClosed(t, holder, "the holder never returned")
	require.NoError(t, heldErr)
	require.Equal(t, 1, held, "the holder reads the stream as if no caller had waited")
	require.False(t, isClosed(other), "no waiter read the stream after the holder")
}

// Stop ends a worker's depth read through its context,
// so the read returns when that context ends while a manual call holds the stream read,
// whether the context ended before the read began waiting or after, and it publishes no depth.
func TestNATSBackend_DepthReadEndsWithItsContextBehindAManualStreamRead(t *testing.T) {
	js := startNATSForTest(t)
	cases := []struct {
		name        string
		stream      string
		cancelFirst bool
	}{
		{name: "cancelled before the read", stream: "DEPTH-WAIT-BEFORE", cancelFirst: true},
		{name: "cancelled while the read waits", stream: "DEPTH-WAIT-AFTER"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, s := checkedReplayer(t, js, tc.stream)
			gauge := newDepthGauge()
			b := budgetBackend(r, gauge, map[uint64]int{})
			entered, release := holdStreamRead(t, s)
			var heldErr error
			holder := inBackground(func() { _, heldErr = r.Pending(t.Context()) })
			awaitClosed(t, entered, "the manual stream read never began")
			other := noteStreamRead(s)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelFirst {
				cancel()
			}
			read := inBackground(func() { b.reportDepth(ctx, types.ClusterA) })
			if !tc.cancelFirst {
				// Nothing fires when the read begins to wait, so it gets a bounded time to get there before the cancel.
				select {
				case <-read:
					t.Fatal("the depth read returned with a live context while a manual call held the stream read")
				case <-time.After(100 * time.Millisecond):
				}
				cancel()
			}
			awaitClosed(t, read, "the depth read did not return while a manual call held the stream read")
			require.False(t, isClosed(other), "the depth read read the stream")
			require.Empty(t, gauge.reported, "a depth read that ended with its context publishes no depth")

			release()
			awaitClosed(t, holder, "the manual call never returned")
			require.NoError(t, heldErr)
		})
	}
}

// Stream reads stay one at a time: a caller with a live context waits for the read in flight,
// also when a caller with an ended context has given up waiting for the same read.
func TestNATSReplayer_StreamReadsStayOneAtATime(t *testing.T) {
	js := startNATSForTest(t)
	r, s := checkedReplayer(t, js, "INFO-ONE-AT-A-TIME")
	entered, release := holdStreamRead(t, s)
	var heldErr error
	holder := inBackground(func() { _, heldErr = r.Pending(t.Context()) })
	awaitClosed(t, entered, "the holder's stream read never began")
	next := noteStreamRead(s)

	// Not awaited: whether it gives up before the second caller arrives or after,
	// the second caller still waits for the holder.
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	var gaveUpErr error
	gaveUp := inBackground(func() { _, gaveUpErr = r.PendingByCluster(cancelled, types.ClusterA) })
	var waitedErr error
	waited := inBackground(func() { _, waitedErr = r.Pending(t.Context()) })

	// Nothing fires while the second caller waits, so a read let in beside the holder gets a bounded chance to begin.
	select {
	case <-next:
		t.Fatal("a second stream read began while the first was held")
	case <-time.After(100 * time.Millisecond):
	}

	release()
	awaitClosed(t, holder, "the holder never returned")
	awaitClosed(t, waited, "the caller with a live context never returned")
	awaitClosed(t, gaveUp, "the caller with a cancelled context never returned")
	require.NoError(t, heldErr)
	require.NoError(t, waitedErr)
	require.True(t, isClosed(next), "the caller with a live context read the stream once the holder had returned")
	require.ErrorIs(t, gaveUpErr, context.Canceled)
	require.ErrorContains(t, gaveUpErr, "helix: failed to get stream info")
}

// A caller that finds no stream read in flight reads the stream even when its context has already ended,
// and returns the error the client gives for that context.
func TestNATSReplayer_StreamReadWithAnEndedContextAndNoReadInFlight(t *testing.T) {
	js := startNATSForTest(t)
	r, s := checkedReplayer(t, js, "INFO-FREE")
	for _, end := range endedContexts(t) {
		read := noteStreamRead(s)
		_, err := r.Pending(end.ctx)
		require.ErrorIs(t, err, end.want, "a context %s", end.name)
		require.ErrorContains(t, err, "helix: failed to get stream info", "a context %s", end.name)
		require.True(t, isClosed(read), "a caller with a context %s and no read in flight asks the client", end.name)
	}
}

// A caller whose context ends as the lock it waits for is freed does not keep the lock:
// it returns its context's error and leaves the lock free, though both of its wait's cases are ready at once.
func TestStreamInfoLock_WaiterWhoseContextEndsAsTheLockFreesDoesNotKeepIt(t *testing.T) {
	const rounds = 50
	kept := 0
	for range rounds {
		var l streamInfoLock
		require.NoError(t, l.lock(t.Context()))
		inner, cancel := context.WithCancel(t.Context())
		ctx := &hookedContext{Context: inner, onDone: func() {
			cancel()
			l.unlock()
		}}

		var err error
		returned := inBackground(func() { err = l.lock(ctx) })
		awaitClosed(t, returned, "the waiter did not return")
		if err == nil {
			kept++
			l.unlock()
		} else {
			require.ErrorIs(t, err, context.Canceled)
		}

		// A free lock is taken whatever the context, and a held one is not waited for by an ended one,
		// so this lock does not block either way.
		require.NoError(t, l.lock(inner), "the lock is free once the waiter has returned")
		l.unlock()
	}
	require.Zero(t, kept, "%d of %d waiters whose context ended as the lock was freed kept the lock", kept, rounds)
}
