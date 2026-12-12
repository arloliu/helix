package replay

// Tests for how a NATS worker and the exported dequeue methods ask the server for messages.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/logging"
	"github.com/arloliu/helix/types"
)

// succeed is an ExecuteFunc that writes nothing and reports success.
func succeed(context.Context, types.ReplayPayload) error { return nil }

// bothPriorities names the two priorities, for a test whose claim holds for either queue.
var bothPriorities = map[string]types.PriorityLevel{"high": types.PriorityHigh, "low": types.PriorityLow}

// consumerInfo returns the server's current state of the high-priority consumer of cluster A on stream.
func consumerInfo(t *testing.T, js jetstream.JetStream, stream string) *jetstream.ConsumerInfo {
	t.Helper()

	consumer, err := js.Consumer(t.Context(), stream, workerConsumerName("high", types.ClusterA))
	require.NoError(t, err)
	info, err := consumer.Info(t.Context())
	require.NoError(t, err)

	return info
}

// pullRequest is one pull request for a consumer, as a client sent it to the server.
type pullRequest struct {
	consumer  string        // the durable the request is for
	Expires   time.Duration `json:"expires"`
	Batch     int           `json:"batch"`
	NoWait    bool          `json:"no_wait"`
	Heartbeat time.Duration `json:"idle_heartbeat"`
}

// observePulls reports every pull request sent for a consumer of stream, by any client of the server, in the order sent.
// A fake consumer cannot tell which form of fetch it was asked for, because the options reach it as opaque functions.
// The request itself can be read: the server hands a copy to a plain subscription on the subject the client publishes it to.
// The test fails if a request could not be decoded or found the channel full.
func observePulls(t testing.TB, js jetstream.JetStream, stream string) <-chan pullRequest {
	t.Helper()

	pulls := make(chan pullRequest, 1024)
	var lost atomic.Int32
	sub, err := js.Conn().Subscribe("$JS.API.CONSUMER.MSG.NEXT."+stream+".>", func(m *nats.Msg) {
		pull := pullRequest{consumer: m.Subject[strings.LastIndex(m.Subject, ".")+1:]}
		if err := json.Unmarshal(m.Data, &pull); err != nil {
			lost.Add(1)

			return
		}
		select {
		case pulls <- pull:
		default:
			lost.Add(1)
		}
	})
	require.NoError(t, err)
	require.NoError(t, js.Conn().Flush(), "the subscription must reach the server before the first request does")
	t.Cleanup(func() {
		require.NoError(t, sub.Unsubscribe())
		require.Zero(t, lost.Load(), "the observer could not decode or could not keep this many pull requests")
	})

	return pulls
}

// awaitPull returns the next observed pull request that match accepts, and drops the ones before it.
func awaitPull(t *testing.T, pulls <-chan pullRequest, what string, match func(pullRequest) bool) pullRequest {
	t.Helper()

	deadline := time.After(5 * time.Second)
	for {
		select {
		case pull := <-pulls:
			if match(pull) {
				return pull
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// elapsedAt waits for done to close and returns how long after from that was.
// It waits far longer than the bound a test then puts on the result, so a slow run reports its figure and not a timeout.
func elapsedAt(t *testing.T, done <-chan struct{}, from time.Time, what string) time.Duration {
	t.Helper()

	select {
	case <-done:
		return time.Since(from)
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for %s", what)

		return 0
	}
}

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

// distinctPayload returns numberedPayload(types.ClusterA, i) with the given priority and a query no other number has.
// The stream drops a message whose identity it has already stored, so no two payloads of a test may be alike.
func distinctPayload(priority types.PriorityLevel, i int) types.ReplayPayload {
	payload := numberedPayload(types.ClusterA, i)
	payload.Query = fmt.Sprintf("INSERT INTO t%d (id) VALUES (?)", i)
	payload.Priority = priority

	return payload
}

// enqueueDistinct stores n payloads of one priority for cluster A, numbered from zero, and returns their identities in that order.
func enqueueDistinct(t *testing.T, replayer *NATSReplayer, priority types.PriorityLevel, n int) []string {
	t.Helper()

	ids := make([]string, n)
	for i := range n {
		payload := distinctPayload(priority, i)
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
		replayer.stream = &infoStream{} // never read: no worker is started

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
			replayer.stream = &infoStream{} // never read: the consumers are cached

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
				require.Equal(t, tt.held, consumerInfo(t, js, stream).NumAckPending, "the worker holds this many messages")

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

// The four tests below bound a duration from above, so they are performance checks:
// each bound sits between what the worker's 250ms fetch takes and what the one-second fetch before it took.
// A failure of the bound alone is a slow run before it is a defect.
// What proves the form of the fetch is TestNATSWorker_SchedulingPullIsHeldFor250ms, which reads the request and no clock.

// TestNATSWorker_LowPriorityBacklogDrainsPastAnEmptyHighQueue bounds what an empty high-priority queue costs a low-priority backlog.
// Each of the ten batches is reached only after a fetch on the empty high queue has expired.
func TestNATSWorker_LowPriorityBacklogDrainsPastAnEmptyHighQueue(t *testing.T) {
	const stream = "low-backlog"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream)
	stored := enqueueDistinct(t, replayer, types.PriorityLow, 1000)

	replayed := newPayloadLog(len(stored))
	worker := NewNATSWorker(replayer, succeed, WithBatchSize(100), WithOnSuccess(replayed.add))
	stopOnCleanup(t, worker)
	started := time.Now()
	require.NoError(t, worker.Start())

	took := elapsedAt(t, replayed.reached, started, "the backlog to drain")
	require.Less(t, took, 5*time.Second, "ten empty high-priority fetches")

	// Stop joins the worker, so nothing can be replayed after it returns.
	worker.Stop()
	require.ElementsMatch(t, stored, replayed.all(), "every message is replayed exactly once")
}

// TestNATSWorker_PartialBatchIsReplayedWhenItsFetchExpires bounds what a batch the server cannot fill costs:
// the server holds the fetch open for more messages until it expires.
func TestNATSWorker_PartialBatchIsReplayedWhenItsFetchExpires(t *testing.T) {
	const stream = "partial-batch"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream)
	stored := enqueueDistinct(t, replayer, types.PriorityHigh, 3)

	replayed := newPayloadLog(len(stored))
	worker := NewNATSWorker(replayer, succeed, WithBatchSize(100), WithOnSuccess(replayed.add))
	stopOnCleanup(t, worker)
	started := time.Now()
	require.NoError(t, worker.Start())

	took := elapsedAt(t, replayed.reached, started, "the three messages to be replayed")
	require.Less(t, took, 600*time.Millisecond, "one fetch, from the start of the worker")

	worker.Stop()
	require.ElementsMatch(t, stored, replayed.all(), "every message is replayed exactly once")
}

// TestNATSWorker_LowPriorityMessageIsReplayedPastAFullHighConsumer bounds what a high-priority consumer at its pending limit costs the low queue.
// Another reader holds every slot of the high consumer and acknowledges nothing, with more high-priority messages behind it,
// so the worker's fetch there lasts until it expires and returns nothing; the low-priority message then waits out its own fetch.
func TestNATSWorker_LowPriorityMessageIsReplayedPastAFullHighConsumer(t *testing.T) {
	const stream = "full-high-consumer"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream, WithMaxAckPending(5))
	replayed := newPayloadLog(1)
	// Building the worker settles the configuration the replayer creates its consumers with.
	worker := NewNATSWorker(replayer, succeed, WithOnSuccess(replayed.add))

	enqueueDistinct(t, replayer, types.PriorityHigh, 8)
	held, err := replayer.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 5)
	require.NoError(t, err)
	require.Len(t, held, 5, "the other reader takes every slot")
	info := consumerInfo(t, js, stream)
	require.Equal(t, 5, info.NumAckPending, "the high consumer is at its pending limit")
	require.EqualValues(t, 3, info.NumPending, "with messages behind it that it cannot deliver")

	low := distinctPayload(types.PriorityLow, 100)
	require.NoError(t, replayer.Enqueue(t.Context(), low))

	stopOnCleanup(t, worker)
	started := time.Now()
	require.NoError(t, worker.Start())

	took := elapsedAt(t, replayed.reached, started, "the low-priority message to be replayed")
	require.Less(t, took, 1200*time.Millisecond, "one fetch on each queue, from the start of the worker")

	worker.Stop()
	require.Equal(t, []string{payloadID(low)}, replayed.all(), "only the low-priority message can be replayed")
}

// TestNATSWorker_MessageArrivingDuringAFetchIsReplayedWhenTheFetchExpires bounds how long a message waits in an idle worker's open fetch.
// The message is stored as soon as a pull request for its queue is seen, so the server delivers it into that request.
func TestNATSWorker_MessageArrivingDuringAFetchIsReplayedWhenTheFetchExpires(t *testing.T) {
	js := startNATSForTest(t)

	for name, priority := range bothPriorities {
		t.Run(name, func(t *testing.T) {
			stream := "arrives-during-" + name
			replayer := newTestReplayer(t, js, stream, stream)
			pulls := observePulls(t, js, stream)
			replayed := newPayloadLog(1)
			worker := NewNATSWorker(replayer, succeed, WithOnSuccess(replayed.add))
			stopOnCleanup(t, worker)
			require.NoError(t, worker.Start())

			queue := workerConsumerName(name, types.ClusterA)
			awaitPull(t, pulls, "a pull request for "+queue, func(pull pullRequest) bool { return pull.consumer == queue })
			seen := time.Now()
			require.NoError(t, replayer.Enqueue(t.Context(), distinctPayload(priority, 0)))

			took := elapsedAt(t, replayed.reached, seen, "the message to be replayed")
			require.Less(t, took, 600*time.Millisecond, "the rest of one fetch")
		})
	}
}

// TestNATSWorker_FullConsumerStillFeedsTheWorkerAsSlotsFree guards the worker against a fetch that outlasts the slots it waits for.
// The consumer is at its pending limit and another reader frees one slot every 400ms.
// A fetch the server ends at its expiry returns what was freed during it;
// a fetch with no expiry would stay open, one late delivery after another, until its whole batch was there.
// The bounds are far above what either expiring form takes, so this is a guard against that other form and not a measurement.
func TestNATSWorker_FullConsumerStillFeedsTheWorkerAsSlotsFree(t *testing.T) {
	const stream = "freeing-slots"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream, WithMaxAckPending(10))
	first, replayed := newPayloadLog(1), newPayloadLog(30)
	worker := NewNATSWorker(replayer, succeed, WithOnSuccess(func(payload types.ReplayPayload) {
		first.add(payload)
		replayed.add(payload)
	}))

	stored := enqueueDistinct(t, replayer, types.PriorityHigh, 40)
	held, err := replayer.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 10)
	require.NoError(t, err)
	require.Len(t, held, 10, "the other reader takes every slot")

	// The other reader acknowledges one message every 400ms: its pace is the input of this test, not a wait for state.
	quit := make(chan struct{})
	var ackErr error
	reader := inBackground(func() {
		for _, msg := range held {
			select {
			case <-quit:
				return
			case <-time.After(400 * time.Millisecond):
			}
			ackErr = errors.Join(ackErr, msg.Ack())
		}
	})
	t.Cleanup(func() {
		close(quit)
		awaitClosed(t, reader, "the other reader must stop")
		require.NoError(t, ackErr, "the other reader's acknowledgements")
	})

	stopOnCleanup(t, worker)
	started := time.Now()
	require.NoError(t, worker.Start())

	require.Less(t, elapsedAt(t, first.reached, started, "the first message to be replayed"), 2*time.Second)
	require.Less(t, elapsedAt(t, replayed.reached, started, "all thirty messages to be replayed"), 6*time.Second)

	worker.Stop()
	require.ElementsMatch(t, stored[10:], replayed.all(), "every message behind the other reader's is replayed exactly once")
}

// TestNATSWorker_SchedulingPullIsHeldFor250ms is the regression test for the form of the worker's fetch, read from the requests it sends.
// A fetch that hands the server an expiry and the client no deadline sends exactly the wait.
// A fetch under a context of the same length would send nine tenths of it, a non-blocking fetch sends no_wait,
// and a fetch with a heartbeat sends idle_heartbeat.
func TestNATSWorker_SchedulingPullIsHeldFor250ms(t *testing.T) {
	t.Parallel()

	const stream = "pull-form"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream)
	pulls := observePulls(t, js, stream)
	logger := &recordingWorkerLogger{}
	worker := NewNATSWorker(replayer, succeed, WithWorkerLogger(logger))
	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())

	// The first two requests for each of the worker's four consumers.
	want := make(map[string][]pullRequest)
	for _, cluster := range []types.ClusterID{types.ClusterA, types.ClusterB} {
		for _, priority := range []string{"high", "low"} {
			name := workerConsumerName(priority, cluster)
			request := pullRequest{consumer: name, Expires: 250 * time.Millisecond, Batch: 100}
			want[name] = []pullRequest{request, request}
		}
	}
	got := make(map[string][]pullRequest)
	for range 2 * len(want) {
		pull := awaitPull(t, pulls, "two pull requests for each of the four consumers", func(pull pullRequest) bool {
			return len(got[pull.consumer]) < 2
		})
		got[pull.consumer] = append(got[pull.consumer], pull)
	}

	worker.Stop()
	require.Equal(t, want, got)
	require.Zero(t, logger.errorCount.Load(), "an idle worker's fetches end without an error")
}

// TestNATSReplayer_ExportedDequeueStillFetchesForUpToASecond pins what the worker's shorter fetch leaves alone:
// Dequeue and DequeueByPriority keep the one-second fetch a caller that drives replay itself relies on.
// The client derives that request's expiry from a deadline, so it is asserted as a range
// whose lower bound still separates it from the worker's 250ms fetch.
func TestNATSReplayer_ExportedDequeueStillFetchesForUpToASecond(t *testing.T) {
	t.Parallel()

	js := startNATSForTest(t)
	fetches := map[string]struct {
		consumer string
		fetch    func(r *NATSReplayer) ([]ReplayMessage, error)
	}{
		"DequeueByPriority": {
			consumer: workerConsumerName("high", types.ClusterA),
			fetch: func(r *NATSReplayer) ([]ReplayMessage, error) {
				return r.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 10)
			},
		},
		"Dequeue": {
			consumer: "helix-worker-A",
			fetch: func(r *NATSReplayer) ([]ReplayMessage, error) {
				return r.Dequeue(t.Context(), types.ClusterA, 10)
			},
		},
	}
	for name, tt := range fetches {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// A stream of its own: a work-queue stream refuses the second method's consumer.
			stream := "exported-fetch-" + name
			replayer := newTestReplayer(t, js, stream, stream)
			pulls := observePulls(t, js, stream)

			msgs, err := tt.fetch(replayer)

			require.NoError(t, err)
			require.Empty(t, msgs)
			pull := awaitPull(t, pulls, "the request of the call", func(pullRequest) bool { return true })
			require.Empty(t, pulls, "the call sends one request")
			require.Equal(t, tt.consumer, pull.consumer)
			require.GreaterOrEqual(t, pull.Expires, 500*time.Millisecond)
			require.LessOrEqual(t, pull.Expires, 900*time.Millisecond)
			pull.Expires = 0
			require.Equal(t, pullRequest{consumer: tt.consumer, Batch: 10}, pull, "no no_wait and no heartbeat")
		})
	}
}

// TestNATSWorker_BoundedRetriesWaitAtLeastTheirBackoff checks, against a server, that a failed bounded message is not retried at once:
// its attempts are at least RetryDelay and then twice RetryDelay apart, and the last one ends in one drop.
// The bounds are from below, so a slow run cannot fail them.
// The exact delay each NAK asks for is pinned by TestNATSBackend_BoundedFailureAsksForTheBackoffOfItsDelivery.
func TestNATSWorker_BoundedRetriesWaitAtLeastTheirBackoff(t *testing.T) {
	t.Parallel()

	for name, priority := range bothPriorities {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			const retryDelay = 400 * time.Millisecond
			stream := "bounded-retries-" + name
			js := startNATSForTest(t)
			replayer := newTestReplayer(t, js, stream, stream, WithMaxDeliver(3))

			var attempts []time.Time // written by cluster A's goroutine only, and read after Stop has joined it
			dropped := newPayloadLog(1)
			worker := NewNATSWorker(replayer,
				func(context.Context, types.ReplayPayload) error {
					attempts = append(attempts, time.Now())

					return errors.New("the cluster refused the write")
				},
				WithRetryPolicy(RetryBounded), WithRetryDelay(retryDelay),
				WithOnDrop(func(payload types.ReplayPayload, _ error) { dropped.add(payload) }),
			)
			require.NoError(t, replayer.Enqueue(t.Context(), distinctPayload(priority, 0)))
			stopOnCleanup(t, worker)
			require.NoError(t, worker.Start())

			select {
			case <-dropped.reached:
			case <-time.After(15 * time.Second):
				t.Fatal("the message was never dropped")
			}

			// Stop joins the worker, so the history is complete.
			worker.Stop()
			require.Len(t, attempts, 3, "one attempt per delivery")
			require.Len(t, dropped.all(), 1)
			require.GreaterOrEqual(t, attempts[1].Sub(attempts[0]), retryDelay, "the first retry")
			require.GreaterOrEqual(t, attempts[2].Sub(attempts[1]), 2*retryDelay, "the second retry")
		})
	}
}

// TestNATSWorker_LastBoundedDeliveryIsTerminatedAndFreesItsSlot pins what a failing bounded message does to its consumer's pending limit.
// A message NAK'd with a delay keeps its slot, so two failing messages fill a limit of two
// and the message behind them is not delivered while they wait out their delay.
// Their last delivery is terminated, which frees the slots at once:
// with AckWait at 30s nothing else could empty the pending count inside this test.
func TestNATSWorker_LastBoundedDeliveryIsTerminatedAndFreesItsSlot(t *testing.T) {
	t.Parallel()

	const stream = "bounded-slots"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream, WithMaxAckPending(2), WithMaxDeliver(2))
	stored := enqueueDistinct(t, replayer, types.PriorityHigh, 3)
	failing, healthy := stored[:2], stored[2]

	dropped, replayed := newPayloadLog(len(failing)), newPayloadLog(1)
	finished := newPayloadLog(len(stored)) // drops and successes, in the order the worker reported them
	worker := NewNATSWorker(replayer,
		func(_ context.Context, payload types.ReplayPayload) error {
			if slices.Contains(failing, payloadID(payload)) {
				return errors.New("the cluster refused the write")
			}

			return nil
		},
		WithRetryPolicy(RetryBounded),
		WithOnDrop(func(payload types.ReplayPayload, _ error) {
			finished.add(payload)
			dropped.add(payload)
		}),
		WithOnSuccess(func(payload types.ReplayPayload) {
			finished.add(payload)
			replayed.add(payload)
		}),
	)
	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())

	awaitClosed(t, dropped.reached, "both failing messages must be dropped")
	consumer, err := js.Consumer(t.Context(), stream, workerConsumerName("high", types.ClusterA))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := consumer.Info(t.Context())

		return err == nil && info.NumAckPending == 0
	}, 2*time.Second, 20*time.Millisecond, "the server must apply both terminations")
	awaitClosed(t, replayed.reached, "the message behind them must be replayed")

	worker.Stop()
	require.ElementsMatch(t, failing, dropped.all(), "each failing message is dropped once")
	require.Equal(t, []string{healthy}, replayed.all())
	require.Equal(t, healthy, finished.all()[len(failing)],
		"the message behind the failing ones is delivered only once their slots are free")
}

// TestNATSWorker_SharesAConsumerWithAOneSecondFetch covers a stream read by two generations of process at once:
// a reader whose fetch stays open for up to a second, as every fetch did before the worker's became shorter, and a worker beside it.
// Whatever the server hands to which of them, every message is replayed by exactly one.
func TestNATSWorker_SharesAConsumerWithAOneSecondFetch(t *testing.T) {
	t.Parallel()

	const stream = "two-fetch-forms"
	js := startNATSForTest(t)
	replayer := newTestReplayer(t, js, stream, stream)
	byWorker := make(chan string, 64)
	worker := NewNATSWorker(replayer, succeed, WithOnSuccess(func(payload types.ReplayPayload) { byWorker <- payloadID(payload) }))
	// The other reader shares the worker's consumers: a worker of the same policy is built on it and never started.
	// Both replayers are built before anything fetches, because building one updates the stream.
	other := newTestReplayer(t, js, stream, stream)
	NewNATSWorker(other, succeed)
	pulls := observePulls(t, js, stream)

	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())

	type fetched struct {
		ids []string
		err error
	}
	byOther := make(chan fetched, 1)
	go func() {
		msgs, err := other.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 100)
		got := fetched{err: err}
		for _, msg := range msgs {
			got.ids = append(got.ids, payloadID(msg.Payload))
			got.err = errors.Join(got.err, msg.Ack())
		}
		byOther <- got
	}()
	queue := workerConsumerName("high", types.ClusterA)
	awaitPull(t, pulls, "the one-second request", func(pull pullRequest) bool {
		return pull.consumer == queue && pull.Expires > 800*time.Millisecond
	})
	stored := enqueueDistinct(t, replayer, types.PriorityHigh, 20)

	var parked fetched
	select {
	case parked = <-byOther:
	case <-time.After(5 * time.Second):
		t.Fatal("the one-second fetch never ended")
	}
	require.NoError(t, parked.err)
	replayed := parked.ids
	for len(replayed) < len(stored) {
		select {
		case id := <-byWorker:
			replayed = append(replayed, id)
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d messages were replayed", len(replayed), len(stored))
		}
	}

	// Stop joins the worker, so what the channel still holds is the rest of what it replayed.
	worker.Stop()
	for range len(byWorker) {
		replayed = append(replayed, <-byWorker)
	}
	require.ElementsMatch(t, stored, replayed, "each message is replayed by exactly one of the two")
}

// stallLogger is a worker logger that reports the first Error line carrying the suspected-stall text
// and discards every other line.
type stallLogger struct {
	types.Logger
	once    sync.Once
	stalled chan struct{}
}

func (l *stallLogger) Error(_ string, kv ...any) {
	if slices.Contains(kv, any(errSuspectedFetchStall.Error())) {
		l.once.Do(func() { close(l.stalled) })
	}
}

// TestNATSWorker_LogsASuspectedStallWhenTheServerStopsAnswering proves a worker does not go quiet when its server does.
// A fetch the server never answers ends without an error on the client's side, so without the worker's own rule nothing would be logged.
// A server that shuts down in order also ends the open fetches with an error of its own, which is why only the stall's text counts here.
func TestNATSWorker_LogsASuspectedStallWhenTheServerStopsAnswering(t *testing.T) {
	t.Parallel()

	const stream = "unanswered-fetch"
	ns, js := startNATSServerForTest(t)
	replayer := newTestReplayer(t, js, stream, stream)
	pulls := observePulls(t, js, stream)
	logger := &stallLogger{Logger: logging.NewNopLogger(), stalled: make(chan struct{})}
	worker := NewNATSWorker(replayer, succeed, WithWorkerLogger(logger))
	stopOnCleanup(t, worker)
	require.NoError(t, worker.Start())

	// A pull request for a consumer of each cluster: the consumers exist and both fetch loops are running.
	fetching := make(map[string]bool)
	for len(fetching) < 2 {
		pull := awaitPull(t, pulls, "a pull request from each cluster", func(pullRequest) bool { return true })
		fetching[pull.consumer[strings.LastIndex(pull.consumer, "-")+1:]] = true
	}

	ns.Shutdown()

	awaitClosed(t, logger.stalled, "no fetch was logged as a suspected stall")
}

// heldRelay is a TCP forwarder between one client and a server that can hold back everything the server sends.
// It holds a whole direction: it cannot tell a delivery from a status.
// What the client sends always passes at once.
type heldRelay struct {
	addr string // where the client connects

	mu      sync.Mutex
	passing chan struct{} // closed while the server's bytes may pass
}

// startRelay starts a relay in front of the server at target, for the one connection a client that does not reconnect makes.
// Its cleanup closes both ends and waits for its goroutines.
func startRelay(t *testing.T, target string) *heldRelay {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server, err := net.Dial("tcp", target)
	require.NoError(t, err)
	relay := &heldRelay{addr: listener.Addr().String(), passing: make(chan struct{})}
	close(relay.passing)

	done := make(chan struct{})
	var forwarders sync.WaitGroup
	forwarders.Go(func() {
		client, err := listener.Accept()
		if err != nil {
			return // the test ended before a client connected
		}
		// Closing the client's end is what ends the copy below.
		defer func() { _ = client.Close() }()
		forwarders.Go(func() { _, _ = io.Copy(server, client) })
		relay.forward(client, server, done)
	})
	t.Cleanup(func() {
		close(done)
		_ = listener.Close()
		_ = server.Close()
		forwarders.Wait()
	})

	return relay
}

// forward copies what the server sends to the client, waiting before each write while the relay holds.
func (r *heldRelay) forward(client, server net.Conn, done <-chan struct{}) {
	buf := make([]byte, 32<<10)
	for {
		n, err := server.Read(buf)
		if n > 0 {
			r.mu.Lock()
			passing := r.passing
			r.mu.Unlock()
			select {
			case <-passing:
			case <-done:
				return
			}
			if _, err := client.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// hold keeps back everything the server sends from now on, until release.
func (r *heldRelay) hold() {
	r.mu.Lock()
	r.passing = make(chan struct{})
	r.mu.Unlock()
}

// release lets through what was held, in order, and everything after it.
// It may be called more than once.
func (r *heldRelay) release() {
	r.mu.Lock()
	defer r.mu.Unlock()

	select {
	case <-r.passing:
	default:
		close(r.passing)
	}
}

// relayedReader is a replayer whose connection to the server runs through a relay,
// with the high-priority consumer of cluster A created on it before anything is held.
type relayedReader struct {
	relay    *heldRelay
	direct   jetstream.JetStream // a connection of the test's own, straight to the server
	replayer *NATSReplayer
	stream   string
	name     string // the consumer's
	consumer jetstream.Consumer
}

func newRelayedReader(t *testing.T, stream string, opts ...NATSReplayerOption) *relayedReader {
	t.Helper()

	ns, direct := startNATSServerForTest(t)
	relay := startRelay(t, ns.Addr().String())
	conn, err := nats.Connect("nats://"+relay.addr, nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	t.Cleanup(relay.release) // registered last, so it runs first: nothing is torn down behind held bytes
	relayed, err := jetstream.New(conn)
	require.NoError(t, err)

	reader := &relayedReader{relay: relay, direct: direct, stream: stream, name: workerConsumerName("high", types.ClusterA)}
	reader.replayer = newTestReplayer(t, relayed, stream, stream, opts...)
	// A worker that is never started settles the configuration the replayer creates its consumers with.
	NewNATSWorker(reader.replayer, succeed, WithRetryPolicy(RetryBounded))
	reader.consumer, err = reader.replayer.getOrCreateConsumer(t.Context(), reader.name, highSubject(stream))
	require.NoError(t, err)

	return reader
}

// fetch is the fetch a worker makes on the consumer.
func (r *relayedReader) fetch(t *testing.T) ([]ReplayMessage, error) {
	t.Helper()

	return r.replayer.fetchReplayMessages(t.Context(), types.ClusterA, r.name, r.consumer, 10, natsFetchWait)
}

// unanswered makes one fetch whose replies the relay holds, checks that it ended as a suspected stall with nothing,
// and returns the time just before its request was sent.
// The relay is still holding when it returns.
func (r *relayedReader) unanswered(t *testing.T) (requested time.Time) {
	t.Helper()

	r.relay.hold()
	requested = time.Now()
	msgs, err := r.fetch(t)
	require.ErrorIs(t, err, errSuspectedFetchStall)
	require.Empty(t, msgs)

	return requested
}

// pending returns how many messages the server counts as delivered to the consumer and not settled.
func (r *relayedReader) pending(t *testing.T) int {
	t.Helper()

	return consumerInfo(t, r.direct, r.stream).NumAckPending
}

// longPull pulls one message from the consumer with a wait that spans what is left of AckWait after an unanswered fetch:
// a worker's own fetch would end before a message the server still counts as delivered is eligible again.
// It returns what the pull delivered and when.
func (r *relayedReader) longPull(t *testing.T) (got []*jetstream.MsgMetadata, at time.Time) {
	t.Helper()

	batch, err := r.consumer.Fetch(1, jetstream.FetchMaxWait(3*time.Second))
	require.NoError(t, err, "the pull is accepted")
	for msg := range batch.Messages() {
		at = time.Now()
		meta, err := msg.Metadata()
		require.NoError(t, err)
		got = append(got, meta)
		require.NoError(t, msg.Ack())
	}
	require.NoError(t, batch.Error(), "the pull ends without an error")

	return got, at
}

// TestNATSReplayer_FetchWhoseRepliesNeverArrive runs the real client through a fetch whose replies a relay holds back,
// and pins what a fetch with a wait does not guarantee.
// The client gives up a second after the wait with no error, and the fetch reports a suspected stall.
// A message the server delivered into that fetch reached nobody, and the server has counted the delivery.
func TestNATSReplayer_FetchWhoseRepliesNeverArrive(t *testing.T) {
	t.Parallel()

	const ackWait = 2 * time.Second

	// The server is healthy throughout: the rule cannot tell replies that are late from replies that never come.
	t.Run("an empty fetch is a suspected stall, and the next one is answered", func(t *testing.T) {
		t.Parallel()

		reader := newRelayedReader(t, "held-empty", WithAckWait(ackWait))

		reader.unanswered(t)
		reader.relay.release()

		msgs, err := reader.fetch(t)
		require.NoError(t, err)
		require.Empty(t, msgs)
	})

	t.Run("a delivery nobody received comes back once AckWait has passed", func(t *testing.T) {
		t.Parallel()

		reader := newRelayedReader(t, "held-delivery", WithAckWait(ackWait))
		publishRawBatch(t, reader.direct, highSubject(reader.stream), makeSimpleNATSMsg(t, "INSERT"))

		requested := reader.unanswered(t)
		require.Equal(t, 1, reader.pending(t), "the server counts the message as delivered")
		reader.relay.release()

		got, at := reader.longPull(t)
		require.Len(t, got, 1)
		require.EqualValues(t, 1, got[0].Sequence.Stream, "the message that was stored")
		require.EqualValues(t, 2, got[0].NumDelivered, "the lost delivery was counted")
		// The first delivery followed the first request, so this cannot fail on a slow run.
		require.GreaterOrEqual(t, at.Sub(requested), ackWait)
	})

	// The message stays in the stream with nothing pending, so the stream is not asserted empty; it goes with the test's server.
	t.Run("a delivery nobody received does not come back when it was the only one allowed", func(t *testing.T) {
		t.Parallel()

		reader := newRelayedReader(t, "held-only-delivery", WithAckWait(ackWait), WithMaxDeliver(1))
		publishRawBatch(t, reader.direct, highSubject(reader.stream), makeSimpleNATSMsg(t, "INSERT"))

		reader.unanswered(t)
		require.Equal(t, 1, reader.pending(t), "the server counts the message as delivered")
		reader.relay.release()

		got, _ := reader.longPull(t)
		require.Empty(t, got)
	})
}
