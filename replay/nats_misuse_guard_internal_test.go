package replay

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// serverConsumers returns the names of the durable consumers the server holds on stream.
func serverConsumers(t *testing.T, js jetstream.JetStream, stream string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	s, err := js.Stream(ctx, stream)
	require.NoError(t, err)
	lister := s.ConsumerNames(ctx)
	var names []string
	for name := range lister.Name() {
		names = append(names, name)
	}
	require.NoError(t, lister.Err())

	return names
}

// cachedConsumers returns the names of the consumer handles r holds, sorted.
func cachedConsumers(r *NATSReplayer) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return slices.Sorted(maps.Keys(r.consumers))
}

// TestNATSReplayer_ZeroValueRefusesEveryCallThatNeedsTheServer pins that a replayer not built by NewNATSReplayer
// returns an error from each call that would reach the server, instead of panicking,
// also once a worker construction has been attempted on it,
// and that a closed one reports the close first.
func TestNATSReplayer_ZeroValueRefusesEveryCallThatNeedsTheServer(t *testing.T) {
	calls := map[string]func(r *NATSReplayer) error{
		"Enqueue": func(r *NATSReplayer) error { return r.Enqueue(t.Context(), numberedPayload(types.ClusterA, 0)) },
		"Dequeue": func(r *NATSReplayer) error {
			_, err := r.Dequeue(t.Context(), types.ClusterA, 1)

			return err
		},
		"DequeueByPriority": func(r *NATSReplayer) error {
			_, err := r.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 1)

			return err
		},
		"Pending": func(r *NATSReplayer) error {
			_, err := r.Pending(t.Context())

			return err
		},
		"PendingByCluster": func(r *NATSReplayer) error {
			_, err := r.PendingByCluster(t.Context(), types.ClusterA)

			return err
		},
	}
	setups := map[string]func(r *NATSReplayer){
		"no worker built":                    func(*NATSReplayer) {},
		"after NewNATSWorker":                func(r *NATSReplayer) { NewNATSWorker(r, succeed) },
		"after NewNATSWorkerChecked":         func(r *NATSReplayer) { _, _ = NewNATSWorkerChecked(r, succeed) },
		"after a RetryBounded NewNATSWorker": func(r *NATSReplayer) { NewNATSWorker(r, succeed, WithRetryPolicy(RetryBounded)) },
	}
	for setupName, setup := range setups {
		for name, call := range calls {
			t.Run(setupName+"/"+name, func(t *testing.T) {
				r := &NATSReplayer{}
				setup(r)

				require.ErrorIs(t, withoutPanic(func() error { return call(r) }), errNATSReplayerNotInitialized)
			})
		}
	}
	for name, call := range calls {
		t.Run("closed/"+name, func(t *testing.T) {
			r := &NATSReplayer{}
			require.NoError(t, r.Close())

			require.ErrorIs(t, withoutPanic(func() error { return call(r) }), types.ErrSessionClosed)
		})
	}
}

// TestNATSReplayer_ZeroValueAccessorsAndCloseAreSafe pins the calls a replayer not built by NewNATSReplayer answers without the server.
func TestNATSReplayer_ZeroValueAccessorsAndCloseAreSafe(t *testing.T) {
	r := &NATSReplayer{}

	require.Empty(t, r.StreamName())
	require.Equal(t, NATSReplayerConfig{}, r.Config())
	require.NoError(t, withoutPanic(r.Close))
	require.NoError(t, withoutPanic(r.Close), "a second Close is safe as well")
}

// TestNATSReplayer_DequeueRefusesABatchBelowOne pins that both dequeue methods refuse a batch below one
// before they create a consumer: none is created on the server or cached, and no client subscription is left behind.
func TestNATSReplayer_DequeueRefusesABatchBelowOne(t *testing.T) {
	js := startNATSForTest(t)
	fetches := map[string]func(r *NATSReplayer, batch int) error{
		"Dequeue": func(r *NATSReplayer, batch int) error {
			_, err := r.Dequeue(t.Context(), types.ClusterA, batch)

			return err
		},
		"DequeueByPriority": func(r *NATSReplayer, batch int) error {
			_, err := r.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, batch)

			return err
		},
	}
	batches := map[string]int{"zero": 0, "minus-one": -1}
	for name, fetch := range fetches {
		for batchName, batch := range batches {
			t.Run(name+"/"+batchName, func(t *testing.T) {
				stream := "batch-below-one-" + name + "-" + batchName
				r := newTestReplayer(t, js, stream, stream)
				subscriptions := js.Conn().NumSubscriptions()

				require.ErrorIs(t, withoutPanic(func() error { return fetch(r, batch) }), errDequeueBatchBelowOne)
				require.Empty(t, serverConsumers(t, js, stream), "no consumer is created on the server")
				require.Empty(t, cachedConsumers(r), "and none is cached")
				require.Equal(t, subscriptions, js.Conn().NumSubscriptions(), "and no subscription is left behind")
			})
		}
	}
}
