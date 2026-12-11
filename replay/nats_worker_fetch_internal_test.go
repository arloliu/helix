package replay

// Tests for how a NATS worker and the exported dequeue methods ask the server for messages.

import (
	"context"
	"testing"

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
