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

	"github.com/arloliu/helix/types"
)

// fetchOne pulls one message through handle with the client's own fetch, which waits up to five seconds for it.
// It settles nothing.
func fetchOne(t *testing.T, handle jetstream.Consumer) jetstream.Msg {
	t.Helper()
	batch, err := handle.Fetch(1, jetstream.FetchMaxWait(5*time.Second))
	require.NoError(t, err)
	var msgs []jetstream.Msg
	for msg := range batch.Messages() {
		msgs = append(msgs, msg)
	}
	require.NoError(t, batch.Error())
	require.Len(t, msgs, 1)

	return msgs[0]
}

// highConsumerOfA returns the replayer's handle for the high-priority consumer of cluster A,
// creating the durable the way a fetch does when the replayer does not hold one.
func highConsumerOfA(t *testing.T, r *NATSReplayer) jetstream.Consumer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	handle, err := r.getOrCreateConsumer(ctx,
		workerConsumerName("high", types.ClusterA), r.config.SubjectPrefix+".high."+string(types.ClusterA))
	require.NoError(t, err)

	return handle
}

// TestNATSReplayer_BuildingARetainedWorkerRewritesEarlierConsumers pins the reach of a RetryWhileRetained worker,
// which covers the consumers its replayer created before the worker was built:
// the next fetch from each one writes it again, with unlimited deliveries and the schedule of the worker built last.
func TestNATSReplayer_BuildingARetainedWorkerRewritesEarlierConsumers(t *testing.T) {
	tests := []struct {
		name string
		// With the default AckWait of 30s every schedule would be the single step [30s].
		replayerOpts []NATSReplayerOption
		// earlier is the retry cap of a worker built before the first fetch; zero builds none.
		earlier        time.Duration
		wantMaxDeliver int
		wantBackOff    []time.Duration
	}{
		{
			name:           "a consumer created with a finite delivery limit",
			replayerOpts:   []NATSReplayerOption{WithMaxDeliver(3), WithAckWait(time.Second)},
			wantMaxDeliver: 3,
		},
		{
			name:           "a consumer created for an earlier worker's schedule",
			replayerOpts:   []NATSReplayerOption{WithAckWait(time.Second)},
			earlier:        2 * time.Second,
			wantMaxDeliver: -1,
			wantBackOff:    []time.Duration{time.Second, 2 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			js := startNATSForTest(t)
			r := newTestReplayer(t, js, "REWRITE", "rewrite", tt.replayerOpts...)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			// One message of its own for each fetch, so that neither waits on an empty queue.
			fetch := func(i int) {
				require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, i)))
				msgs, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)
				require.NoError(t, err)
				require.Len(t, msgs, 1)
			}

			if tt.earlier > 0 {
				NewNATSWorker(r, succeed, WithMaxRetryDelay(tt.earlier))
			}
			fetch(1)
			created := consumerInfo(t, js, "REWRITE").Config
			require.Equal(t, tt.wantMaxDeliver, created.MaxDeliver, "the consumer as first created")
			require.Equal(t, tt.wantBackOff, created.BackOff, "the consumer as first created")

			// Built and never started: building is what changes the replayer.
			NewNATSWorker(r, succeed, WithMaxRetryDelay(4*time.Second))
			require.Equal(t, created, consumerInfo(t, js, "REWRITE").Config, "building a worker writes nothing by itself")
			fetch(2)

			rewritten := consumerInfo(t, js, "REWRITE").Config
			require.Equal(t, -1, rewritten.MaxDeliver)
			require.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, rewritten.BackOff)
		})
	}
}

// TestNATSWorker_RetainedWorkerKeepsRetryingOnAConsumerCreatedEarlier pins the same thing end to end:
// a consumer a manual dequeue created with a budget of one delivery does not stop a worker under the default retry policy,
// built on the same replayer afterwards, from retrying a failing message.
func TestNATSWorker_RetainedWorkerKeepsRetryingOnAConsumerCreatedEarlier(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "EARLIER", "earlier", WithMaxDeliver(1), WithAckWait(time.Second))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	msgs, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)
	require.NoError(t, err)
	require.Empty(t, msgs)
	require.Equal(t, 1, consumerInfo(t, js, "EARLIER").Config.MaxDeliver, "the consumer as the manual dequeue created it")

	attempts := make(chan types.ReplayPayload)
	done := make(chan struct{})
	var drops atomic.Int32
	w := NewNATSWorker(r,
		func(_ context.Context, payload types.ReplayPayload) error {
			select {
			case attempts <- payload:
			case <-done:
			}

			return errors.New("the target is still failing")
		},
		WithMaxRetryDelay(4*time.Second),
		WithOnDrop(func(types.ReplayPayload, error) { drops.Add(1) }),
	)
	stop := sync.OnceFunc(func() {
		close(done)
		w.Stop()
	})
	t.Cleanup(stop)
	require.NoError(t, w.Start())

	want := numberedPayload(types.ClusterA, 7)
	require.NoError(t, r.Enqueue(ctx, want))
	for attempt := 1; attempt <= 2; attempt++ {
		select {
		case got := <-attempts:
			require.Equal(t, want.Query, got.Query, "attempt %d", attempt)
			require.Len(t, got.Args, 1, "attempt %d", attempt)
			require.EqualValues(t, 7, got.Args[0], "attempt %d", attempt)
		case <-time.After(10 * time.Second):
			t.Fatalf("attempt %d of the failing message never ran", attempt)
		}
	}

	// Stop joins the worker's goroutines, so the drop count and the consumer are read with nothing left to change them.
	stop()
	require.Zero(t, drops.Load(), "a retained message must not be dropped on a delivery count")
	rewritten := consumerInfo(t, js, "EARLIER").Config
	require.Equal(t, -1, rewritten.MaxDeliver)
	require.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, rewritten.BackOff)
}

// TestNATSReplayer_ADeliveryOutstandingAcrossARewriteStaysSettleable pins that the rewrite is an update in place:
// a message delivered through the earlier handle is still pending afterwards, is not delivered a second time,
// and is removed by the acknowledgement of that first delivery.
func TestNATSReplayer_ADeliveryOutstandingAcrossARewriteStaysSettleable(t *testing.T) {
	js := startNATSForTest(t)
	// The default AckWait, so the outstanding delivery cannot come due for redelivery during the test.
	r := newTestReplayer(t, js, "OUTSTANDING", "outstanding", WithMaxDeliver(3))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, 0)))
	outstanding := fetchOne(t, highConsumerOfA(t, r))

	NewNATSWorker(r, succeed)
	msgs, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)
	require.NoError(t, err)
	require.Empty(t, msgs, "the outstanding delivery must not be delivered again by the rewrite")
	rewritten := consumerInfo(t, js, "OUTSTANDING")
	require.Equal(t, -1, rewritten.Config.MaxDeliver)
	require.Equal(t, 1, rewritten.NumAckPending, "the rewrite must keep the outstanding delivery pending")

	// DoubleAck returns once the server has answered, so one read after it is enough.
	require.NoError(t, outstanding.DoubleAck(ctx))
	require.Zero(t, consumerInfo(t, js, "OUTSTANDING").NumAckPending)
}

// TestNATSReplayer_ADelayedNakOnAMultiStepScheduleIsStretched pins how the server treats a delayed NAK
// when the consumer's redelivery schedule has more than one step,
// which a worker's WithMaxRetryDelay above the replayer's WithAckWait produces:
// the message comes back later than the NAK asked, by the schedule's step for its delivery count less AckWait.
// Only the lower bound is asserted.
func TestNATSReplayer_ADelayedNakOnAMultiStepScheduleIsStretched(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "STRETCH", "stretch", WithAckWait(time.Second))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// Never started: the schedule [1s 2s] is what the test needs from it.
	NewNATSWorker(r, succeed, WithMaxRetryDelay(2*time.Second))
	require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, 0)))
	handle := highConsumerOfA(t, r)
	require.Equal(t, []time.Duration{time.Second, 2 * time.Second}, consumerInfo(t, js, "STRETCH").Config.BackOff)

	const asked = 100 * time.Millisecond
	first := fetchOne(t, handle)
	require.NoError(t, first.NakWithDelay(asked))
	second := fetchOne(t, handle)
	// Taken before the NAK is sent, so the measured gap is never shorter than the one the server kept.
	nakked := time.Now()
	require.NoError(t, second.NakWithDelay(asked))
	third := fetchOne(t, handle)
	gap := time.Since(nakked)

	firstMeta, err := first.Metadata()
	require.NoError(t, err)
	thirdMeta, err := third.Metadata()
	require.NoError(t, err)
	require.Equal(t, firstMeta.Sequence.Stream, thirdMeta.Sequence.Stream, "the same message")
	require.EqualValues(t, 3, thirdMeta.NumDelivered)
	// The second step is 2s and AckWait is 1s, so the third delivery is due 1.1s after the NAK and not 100ms after it.
	require.GreaterOrEqual(t, gap, time.Second)
}
