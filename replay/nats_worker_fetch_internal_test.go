package replay

// Tests for how a NATS worker and the exported dequeue methods ask the server for messages.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// enqueueNumbered stores n payloads for cluster A, numbered from zero, and returns their identities in that order.
// Their arguments differ, so the stream's duplicate window keeps every one of them.
func enqueueNumbered(t *testing.T, replayer *NATSReplayer, n int) []string {
	t.Helper()

	ids := make([]string, n)
	for i := range n {
		payload := numberedPayload(types.ClusterA, i)
		ids[i] = payloadID(payload)
		require.NoError(t, replayer.Enqueue(t.Context(), payload))
	}

	return ids
}

// distinctPayload returns numberedPayload(cluster, i) with the given priority and a query no other number has.
// The stream drops a message whose identity it has already stored, so no two payloads of a test may be alike.
func distinctPayload(cluster types.ClusterID, priority types.PriorityLevel, i int) types.ReplayPayload {
	payload := numberedPayload(cluster, i)
	payload.Query = fmt.Sprintf("INSERT INTO t%d (id) VALUES (?)", i)
	payload.Priority = priority

	return payload
}

// enqueueDistinct stores n payloads of one priority for cluster A, numbered from zero, and returns their identities in that order.
func enqueueDistinct(t *testing.T, replayer *NATSReplayer, priority types.PriorityLevel, n int) []string {
	t.Helper()

	ids := make([]string, n)
	for i := range n {
		payload := distinctPayload(types.ClusterA, priority, i)
		ids[i] = payloadID(payload)
		require.NoError(t, replayer.Enqueue(t.Context(), payload))
	}

	return ids
}

// TestNewNATSWorkerChecked_BatchSizeAgainstRequestLimit proves what the checked constructor refuses:
// a batch size the replayer's consumers would refuse on every pull.
// The check adds nothing to the errors the constructor already returned.
func TestNewNATSWorkerChecked_BatchSizeAgainstRequestLimit(t *testing.T) {
	// A struct literal, because NewNATSReplayer refuses a limit of zero.
	limited := func(limit int) *NATSReplayer {
		replayer := newReplayerWithFakeConsumers(nil)
		replayer.config.MaxRequestBatch = limit

		return replayer
	}
	const overLimit = "helix: invalid option replay.NATSWorker.WithBatchSize: " +
		"must be <= 10, the replayer's WithMaxRequestBatch"

	tests := []struct {
		name     string
		replayer *NATSReplayer
		opts     []WorkerOption
		wantErr  string // empty when the worker is built
	}{
		{name: "above the limit", replayer: limited(10), opts: []WorkerOption{WithBatchSize(50)}, wantErr: overLimit},
		{name: "the default batch size above the limit", replayer: limited(10), wantErr: overLimit},
		{name: "at the limit", replayer: limited(10), opts: []WorkerOption{WithBatchSize(10)}},
		{name: "a limit of zero is no limit", replayer: limited(0), opts: []WorkerOption{WithBatchSize(500)}},
		{
			name:    "a nil replayer is the only error",
			opts:    []WorkerOption{WithBatchSize(50)},
			wantErr: "helix: invalid option replay.NATSWorker.replayer: must be non-nil",
		},
		{
			name:     "a batch size of zero is the only error",
			replayer: limited(10),
			opts:     []WorkerOption{WithBatchSize(0)},
			wantErr:  "helix: invalid option replay.NATSWorker.WithBatchSize: must be > 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			execute := func(context.Context, types.ReplayPayload) error { return nil }

			worker, err := NewNATSWorkerChecked(tt.replayer, execute, tt.opts...)

			if tt.wantErr == "" {
				require.NoError(t, err)
				require.NotNil(t, worker)

				return
			}
			require.EqualError(t, err, tt.wantErr)
			require.True(t, types.IsOptionError(err))
			require.Nil(t, worker)
		})
	}
}

// TestNATSReplayer_PullRequestIsCappedAtAPositiveLimit proves the cap on both exported dequeue methods:
// they ask for no more than the replayer's request limit, and a limit of zero caps nothing.
func TestNATSReplayer_PullRequestIsCappedAtAPositiveLimit(t *testing.T) {
	tests := []struct {
		name               string
		limit, asked, want int
	}{
		{name: "above the limit", limit: 10, asked: 50, want: 10},
		{name: "below the limit", limit: 10, asked: 5, want: 5},
		{name: "a limit of zero is no limit", limit: 0, asked: 500, want: 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			consumer := &fakeFetchConsumer{batches: []jetstream.MessageBatch{fakeBatchWithMessagesAndError(t, 0, nil)}}
			replayer := newReplayerWithFakeConsumers(map[string]jetstream.Consumer{
				"helix-worker-high-A": consumer,
				"helix-worker-A":      consumer,
			})
			replayer.config.MaxRequestBatch = tt.limit

			_, err := replayer.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, tt.asked)
			require.NoError(t, err)
			_, err = replayer.Dequeue(t.Context(), types.ClusterA, tt.asked)
			require.NoError(t, err)

			require.Equal(t, []int{tt.want, tt.want}, consumer.requested)
		})
	}
}

// TestNATSReplayer_DequeueAboveRequestLimitReturnsTheLimit proves the server accepts the capped request:
// a caller that asks for more than the limit gets that many messages and no error.
func TestNATSReplayer_DequeueAboveRequestLimitReturnsTheLimit(t *testing.T) {
	js := startNATSForTest(t)

	fetches := map[string]func(r *NATSReplayer) ([]ReplayMessage, error){
		"DequeueByPriority": func(r *NATSReplayer) ([]ReplayMessage, error) {
			return r.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 50)
		},
		"Dequeue": func(r *NATSReplayer) ([]ReplayMessage, error) {
			return r.Dequeue(t.Context(), types.ClusterA, 50)
		},
	}
	for name, fetch := range fetches {
		t.Run(name, func(t *testing.T) {
			// A stream of its own: a work-queue stream refuses the second method's consumer.
			stream := "request-limit-" + name
			replayer := newTestReplayer(t, js, stream, stream, WithMaxRequestBatch(10))
			stored := enqueueNumbered(t, replayer, 30)

			msgs, err := fetch(replayer)

			require.NoError(t, err)
			got := make([]string, len(msgs))
			for i, msg := range msgs {
				got[i] = payloadID(msg.Payload)
			}
			require.Equal(t, stored[:10], got, "the ten oldest messages, and no more")
		})
	}
}

// TestNATSWorker_BatchSizeAboveRequestLimitStillDrains covers a batch size above the request limit:
// the unchecked constructor logs one warning when the worker is built, and the worker still replays everything.
func TestNATSWorker_BatchSizeAboveRequestLimitStillDrains(t *testing.T) {
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, "batch-over-limit", "batch-over-limit", WithMaxRequestBatch(10))
	stored := enqueueNumbered(t, replayer, 30)

	logger := &recordingWorkerLogger{}
	replayed := newPayloadLog(len(stored))
	worker := NewNATSWorker(replayer,
		func(context.Context, types.ReplayPayload) error { return nil },
		WithBatchSize(50),
		WithWorkerLogger(logger),
		WithOnSuccess(replayed.add),
	)
	require.Len(t, logger.matching("warn", "WithBatchSize"), 1, "the warning is logged when the worker is built")

	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())
	awaitClosed(t, replayed.reached, "every stored message must be replayed")

	// Stop joins the worker, so nothing can be replayed after it returns.
	worker.Stop()
	require.ElementsMatch(t, stored, replayed.all(), "every message is replayed exactly once")
	require.Len(t, logger.matching("warn", "WithBatchSize"), 1, "and the warning is not repeated")
}

// TestNATSWorker_HeldBatchIsNotRedelivered proves, against a server, that a batch stays the worker's for as long as it holds it:
// with the first attempt blocked for longer than AckWait, a second reader on the same consumers finds nothing to fetch.
// It shows the marks renewing a deadline on a server that answers.
// It does not show that any AckWait survives a transport that stalls.
func TestNATSWorker_HeldBatchIsNotRedelivered(t *testing.T) {
	// The rows wait out a fixed hold each, so they run side by side, once the tests that measure a duration have finished.
	t.Parallel()

	tests := []struct {
		name          string
		ackWait       time.Duration
		maxAckPending int // zero keeps the replayer's default
		stored        int
		held          int // how many of the stored messages the server hands the worker's first fetch
		hold          time.Duration
	}{
		{name: "a whole backlog held past AckWait", ackWait: 2 * time.Second, stored: 6, held: 6, hold: 3 * time.Second},
		{
			// The lease is swept by a real ticker every 400ms here, and the consumer is full, so only a redelivery could be fetched.
			name:    "a full consumer held past two AckWaits",
			ackWait: 1200 * time.Millisecond, maxAckPending: 5, stored: 10, held: 5, hold: 2500 * time.Millisecond,
		},
	}
	for _, tt := range tests {
		for policyName, policy := range bothRetryPolicies {
			t.Run(tt.name+", "+policyName, func(t *testing.T) {
				t.Parallel()

				const stream = "held-batch"
				js := startNATSForTest(t)
				opts := []NATSReplayerOption{WithAckWait(tt.ackWait)}
				if tt.maxAckPending > 0 {
					opts = append(opts, WithMaxAckPending(tt.maxAckPending))
				}
				replayer := newTestReplayer(t, js, stream, stream, opts...)
				stored := enqueueDistinct(t, replayer, types.PriorityHigh, tt.stored)

				entered := make(chan string, 1) // the identity of the payload the first attempt was given
				release := make(chan struct{})
				var first sync.Once
				letGo := sync.OnceFunc(func() { close(release) })
				worker := NewNATSWorker(replayer,
					func(_ context.Context, payload types.ReplayPayload) error {
						first.Do(func() {
							entered <- payloadID(payload)
							<-release
						})

						return nil
					},
					WithRetryPolicy(policy), WithBatchSize(100),
				)

				// The second reader shares the worker's consumers.
				// A worker of the same policy is built on it and never started, so it asks for the consumer configuration the first one wrote.
				// Both are built before the first worker starts: building a replayer updates the stream,
				// and the server is not safe under the race detector when that overlaps a running worker creating its consumers.
				second := newTestReplayer(t, js, stream, stream, opts...)
				NewNATSWorker(second, func(context.Context, types.ReplayPayload) error { return nil }, WithRetryPolicy(policy))

				stopOnCleanup(t, worker)
				t.Cleanup(letGo) // registered after the join, so it runs before it
				require.NoError(t, worker.Start())

				select {
				case id := <-entered:
					require.Equal(t, stored[0], id, "the first attempt is for the oldest message")
				case <-time.After(5 * time.Second):
					t.Fatal("the first attempt never began")
				}
				// The first attempt begins only once its fetch has ended, so what the server counts as pending is the held batch.
				consumer, err := js.Consumer(t.Context(), stream, workerConsumerName("high", types.ClusterA))
				require.NoError(t, err)
				info, err := consumer.Info(t.Context())
				require.NoError(t, err)
				require.Equal(t, tt.held, info.NumAckPending, "the worker holds this many messages")

				// An absence has no event to wait for: the batch is held for a fixed time, longer than AckWait.
				time.Sleep(tt.hold)

				got, err := second.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 100)
				require.NoError(t, err)
				redelivered := make([]string, len(got))
				for i, msg := range got {
					redelivered[i] = fmt.Sprintf("%s (delivery %d)", payloadID(msg.Payload), msg.DeliveryCount)
				}
				require.Empty(t, redelivered, "a message the worker still holds must not be delivered to another reader")
			})
		}
	}
}
