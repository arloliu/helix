package replay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// heldCreateStream holds every consumer creation until it is released or the creating call's context ends.
// The creation holds the replayer's write lock for that long.
type heldCreateStream struct {
	jetstream.Stream
	entered  chan struct{} // one value per creation that has reached the stream
	released chan struct{}
	once     sync.Once
}

func (s *heldCreateStream) CreateOrUpdateConsumer(
	ctx context.Context,
	cfg jetstream.ConsumerConfig,
) (jetstream.Consumer, error) {
	s.entered <- struct{}{}
	select {
	case <-s.released:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	return s.Stream.CreateOrUpdateConsumer(ctx, cfg)
}

func (s *heldCreateStream) release() {
	s.once.Do(func() { close(s.released) })
}

// holdConsumerCreation puts a heldCreateStream in front of r's stream.
// The returned WaitGroup is for the goroutines the test starts:
// on any exit the creation is released first and the goroutines are joined second,
// both before the replayer's own cleanup closes it.
func holdConsumerCreation(t *testing.T, r *NATSReplayer) (*heldCreateStream, *sync.WaitGroup) {
	t.Helper()
	held := &heldCreateStream{Stream: r.stream, entered: make(chan struct{}, 8), released: make(chan struct{})}
	r.stream = held
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		held.release()
		wg.Wait()
	})

	return held, wg
}

// awaitCreation fails the test unless a consumer creation reaches the stream within five seconds.
func (s *heldCreateStream) awaitCreation(t *testing.T) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no consumer creation reached the stream")
	}
}

// withoutPanic runs call and returns a panic in it as an error,
// so a failure on a goroutine the test started fails that test and not the whole run.
func withoutPanic(call func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panicked: %v", r)
		}
	}()

	return call()
}

// TestNATSReplayer_AHeldConsumerCreationDoesNotHoldEnqueueOrPending pins that a consumer creation,
// which holds the replayer's lock across its round-trip to the server,
// does not hold the calls that only need the closed flag.
func TestNATSReplayer_AHeldConsumerCreationDoesNotHoldEnqueueOrPending(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "HELDCREATE", "heldcreate")
	held, wg := holdConsumerCreation(t, r)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	created := make(chan struct{})
	wg.Go(func() {
		defer close(created)
		_, _ = r.DequeueByPriority(ctx, types.ClusterB, types.PriorityHigh, 1)
	})
	held.awaitCreation(t)

	// One after the other, so each count is exact: the enqueue has been acknowledged before the stream is read.
	type outcome struct {
		call    string
		pending int
		err     error
	}
	outcomes := make(chan outcome, 3)
	wg.Go(func() {
		err := r.Enqueue(ctx, numberedPayload(types.ClusterA, 0))
		outcomes <- outcome{call: "Enqueue", err: err}
		pending, err := r.Pending(ctx)
		outcomes <- outcome{call: "Pending", pending: pending, err: err}
		pending, err = r.PendingByCluster(ctx, types.ClusterA)
		outcomes <- outcome{call: "PendingByCluster", pending: pending, err: err}
	})
	for _, want := range []outcome{{call: "Enqueue"}, {call: "Pending", pending: 1}, {call: "PendingByCluster", pending: 1}} {
		select {
		case got := <-outcomes:
			require.Equal(t, want, got)
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not return while a consumer creation was held", want.call)
		}
	}
	select {
	case <-created:
		t.Fatal("the consumer creation must still be held once the three calls have returned")
	default:
	}
}

// TestNATSReplayer_EveryEntryPointReportsClose pins that a closed replayer refuses every call that would use it,
// and that building a worker on it afterwards leaves it closed.
func TestNATSReplayer_EveryEntryPointReportsClose(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "CLOSED", "closed")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// A cached consumer, so Close has something to drop; the message makes its fetch return at once.
	require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, 0)))
	msgs, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.NoError(t, r.Close())

	// A worker under the default retry policy changes how the replayer creates consumers when it is built.
	NewNATSWorker(r, succeed)
	require.Nil(t, r.consumers, "building a worker on a closed replayer must not bring the consumer cache back")

	calls := map[string]func() error{
		"Enqueue": func() error { return r.Enqueue(ctx, numberedPayload(types.ClusterA, 1)) },
		"Dequeue": func() error {
			_, err := r.Dequeue(ctx, types.ClusterB, 1)

			return err
		},
		"DequeueByPriority": func() error {
			_, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)

			return err
		},
		"Pending": func() error {
			_, err := r.Pending(ctx)

			return err
		},
		"PendingByCluster": func() error {
			_, err := r.PendingByCluster(ctx, types.ClusterA)

			return err
		},
		// The creation path checks again under the write lock, for a dequeue that passed its own check before Close:
		// without that second check it would insert into the cache Close has dropped.
		"consumer creation": func() error {
			_, err := r.getOrCreateConsumer(ctx, workerConsumerName("low", types.ClusterA), "closed.low.A")

			return err
		},
	}
	for name, call := range calls {
		require.ErrorIs(t, withoutPanic(call), types.ErrSessionClosed, name)
	}
}

// TestNATSReplayer_CloseRacesEveryOtherEntryPoint runs Close against every other call
// that reads or writes the closed flag or the consumer cache.
// Its oracle is the race detector, which make test-unit runs:
// none of these calls may touch either without synchronization.
func TestNATSReplayer_CloseRacesEveryOtherEntryPoint(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "CLOSERACE", "closerace")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// Something to fetch, so that no dequeue sits in an empty fetch while the others run.
	for i := range 8 {
		require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, i)))
		require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterB, i)))
	}

	// Dequeue and DequeueByPriority take different clusters:
	// on one cluster the server refuses whichever consumer comes second.
	manual, high := "helix-worker-"+string(types.ClusterA), workerConsumerName("high", types.ClusterB)
	// Each of these is repeated until it reports the close itself,
	// so each reads the closed flag at least once after Close has set it, with nothing that orders the two.
	calls := map[string]func() error{
		// Both clusters, so that neither dequeue runs out of messages to fetch.
		"Enqueue": func() error {
			return errors.Join(
				r.Enqueue(ctx, numberedPayload(types.ClusterA, 100)),
				r.Enqueue(ctx, numberedPayload(types.ClusterB, 100)),
			)
		},
		// Each dequeue drops its cached handle first, so every one of them creates its consumer under the write lock.
		"Dequeue": func() error {
			r.invalidateConsumer(manual)
			_, err := r.Dequeue(ctx, types.ClusterA, 1)

			return err
		},
		// This one also installs the redelivery schedule first, as the constructor of a worker does.
		"DequeueByPriority": func() error {
			r.enableRetainedDelivery([]time.Duration{r.config.AckWait})
			r.invalidateConsumer(high)
			_, err := r.DequeueByPriority(ctx, types.ClusterB, types.PriorityHigh, 1)

			return err
		},
		"Pending": func() error {
			_, err := r.Pending(ctx)

			return err
		},
		"PendingByCluster": func() error {
			_, err := r.PendingByCluster(ctx, types.ClusterB)

			return err
		},
		// The consumer check of a worker reads the cache and the redelivery schedule,
		// and reads the consumer the dequeue above keeps writing.
		// It reports nothing for a closed replayer, so this call reports the close once it can see it.
		"consumer check": func() error {
			name, filterSubject := r.workerConsumer(types.ClusterB, types.PriorityHigh)
			_, err := r.checkConsumer(ctx, name, filterSubject)
			if err == nil && r.closed.Load() {
				return types.ErrSessionClosed
			}

			return err
		},
	}

	started := make(chan string, len(calls))
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = r.Close()
		wg.Wait()
	})
	for name, call := range calls {
		wg.Go(func() {
			err := withoutPanic(call)
			started <- name
			for err == nil {
				err = withoutPanic(call)
			}
			// The only error any of them may see is the close.
			assert.ErrorIs(t, err, types.ErrSessionClosed, name)
		})
	}
	for range calls {
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("not every call returned once before Close")
		}
	}

	require.NoError(t, r.Close())
	wg.Wait()
	require.Nil(t, r.consumers, "no call may bring the consumer cache back after Close")
}

// TestNATSReplayer_CloseAgainstAHeldConsumerCreation orders one consumer creation against Close.
// The creation holds the write lock while it is held, so Close cannot drop the cache under it:
// the creation's insert must find the cache it checked.
func TestNATSReplayer_CloseAgainstAHeldConsumerCreation(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "CLOSEHELD", "closeheld")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// The message makes the fetch that follows the creation return at once.
	require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, 0)))
	held, wg := holdConsumerCreation(t, r)

	created := make(chan error, 1)
	wg.Go(func() {
		created <- withoutPanic(func() error {
			_, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)

			return err
		})
	})
	held.awaitCreation(t)
	closeDone := make(chan error, 1)
	wg.Go(func() { closeDone <- r.Close() })

	held.release()
	for name, done := range map[string]chan error{"the creation": created, "Close": closeDone} {
		select {
		case err := <-done:
			require.NoError(t, err, name)
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not return", name)
		}
	}
	require.Nil(t, r.consumers)
	err := withoutPanic(func() error {
		_, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)

		return err
	})
	require.ErrorIs(t, err, types.ErrSessionClosed)
}
