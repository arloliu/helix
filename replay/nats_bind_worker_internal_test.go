package replay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

// reportRecorder hands the queue depths, consumer limits, undelivered counts and evictions a worker reports to the test,
// each as one line such as "depth A 2".
type reportRecorder struct {
	*metrics.NopMetrics
	reports chan string
	dropped atomic.Int32 // lines the channel had no room for
	// seen is every line the test has received, in order; only the test goroutine touches it.
	seen []string
}

func newReportRecorder() *reportRecorder {
	return &reportRecorder{NopMetrics: metrics.NewNopMetrics(), reports: make(chan string, 4096)}
}

// reportf drops a line the test has no room for rather than hold up the worker, and counts it.
func (r *reportRecorder) reportf(format string, args ...any) {
	select {
	case r.reports <- fmt.Sprintf(format, args...):
	default:
		r.dropped.Add(1)
	}
}

// receiveAll receives every line still buffered.
// Called once the worker has stopped, it leaves seen holding everything the worker reported:
// no line can follow, and none was dropped.
func (r *reportRecorder) receiveAll(t *testing.T) {
	t.Helper()
	r.awaitSeen(t, time.Second, func([]string) bool { return len(r.reports) == 0 }, "the buffered reports")
	require.Zero(t, r.dropped.Load(), "the recorder dropped reports, so the history is incomplete")
}

// evicted adds up the evictions among lines.
func evicted(lines []string) int {
	sum := 0
	for _, line := range lines {
		var n int
		if _, err := fmt.Sscanf(line, "evicted %d", &n); err == nil {
			sum += n
		}
	}

	return sum
}

func (r *reportRecorder) SetReplayQueueDepth(cluster types.ClusterID, depth int) {
	r.reportf("depth %s %d", cluster, depth)
}

func (r *reportRecorder) SetReplayConsumerMaxAckPending(cluster types.ClusterID, priority types.PriorityLevel, limit int) {
	r.reportf("max ack pending %s %d %d", cluster, priority, limit)
}

func (r *reportRecorder) SetReplayConsumerUndelivered(cluster types.ClusterID, priority types.PriorityLevel, undelivered int) {
	r.reportf("undelivered %s %d %d", cluster, priority, undelivered)
}

func (r *reportRecorder) AddReplayEvicted(n int) {
	r.reportf("evicted %d", n)
}

// await returns once want has been reported, now or earlier.
func (r *reportRecorder) await(t *testing.T, want string) {
	t.Helper()
	r.awaitSeen(t, 5*time.Second, func(seen []string) bool { return slices.Contains(seen, want) }, "the report "+want)
}

// awaitEvicted returns once the evictions reported add up to at least total.
// The eviction watch reports what it finds on each poll, so one expiry can arrive in more than one report.
func (r *reportRecorder) awaitEvicted(t *testing.T, total int, within time.Duration) {
	t.Helper()
	r.awaitSeen(t, within, func(seen []string) bool { return evicted(seen) >= total }, fmt.Sprintf("%d evictions", total))
}

// awaitSeen receives reports until done holds for every line received so far.
func (r *reportRecorder) awaitSeen(t *testing.T, within time.Duration, done func(seen []string) bool, what string) {
	t.Helper()
	deadline := time.After(within)
	for !done(r.seen) {
		select {
		case line := <-r.reports:
			r.seen = append(r.seen, line)
		case <-deadline:
			t.Fatalf("timed out waiting for %s; reported so far: %v", what, r.seen)
		}
	}
}

// awaitCalls receives n signals from calls.
func awaitCalls(t *testing.T, calls <-chan struct{}, n int, what string) {
	t.Helper()
	for i := range n {
		select {
		case <-calls:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s %d of %d", what, i+1, n)
		}
	}
}

// TestNATSWorker_RunsOnABoundReplayer pins that a worker on a bound replayer reports what it reports on a managed one:
// the queue depth, the state of the consumers it has written,
// the messages the stream's MaxAge removed while a cluster was held back,
// and the backlog of a cluster it is let through, drained to zero.
func TestNATSWorker_RunsOnABoundReplayer(t *testing.T) {
	js := startNATSForTest(t)
	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "BOUND-RUN", Subjects: []string{"brun.*.*"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: 2 * time.Second, // longer than the first poll, so the eviction watch has seen the messages before they expire
	})
	require.NoError(t, err)
	r := newTestReplayer(t, js, "BOUND-RUN", "brun", WithBindExistingStream())

	rec := newReportRecorder()
	executed := make(chan struct{}, 16)
	worker := NewNATSWorker(r, func(context.Context, types.ReplayPayload) error {
		executed <- struct{}{}

		return nil
	},
		WithPollInterval(20*time.Millisecond),
		WithWorkerMetrics(rec),
		// Cluster A is held back until its messages expire; cluster B is drained.
		WithClusterGate(func(cluster types.ClusterID) bool { return cluster == types.ClusterB }),
		WithEvictionWatch(),
	)
	// Cluster A's consumers exist before the worker starts, so the check at start reports them.
	establish(t, r)
	for i := range 2 {
		require.NoError(t, r.Enqueue(t.Context(), numberedPayload(types.ClusterA, i)))
	}
	for i := range 3 {
		require.NoError(t, r.Enqueue(t.Context(), numberedPayload(types.ClusterB, i)))
	}
	require.NoError(t, worker.Start())
	t.Cleanup(worker.Stop)

	awaitCalls(t, executed, 3, "execution")
	// Cluster B held three messages from the start, so a depth of zero is read only once they are acknowledged.
	rec.await(t, "depth B 0")
	rec.await(t, "depth A 2")
	rec.await(t, fmt.Sprintf("max ack pending A %d 1000", types.PriorityHigh))
	rec.await(t, fmt.Sprintf("undelivered A %d 2", types.PriorityHigh))
	rec.awaitEvicted(t, 2, 10*time.Second)

	// Stop joins every goroutine of the worker, so what it reports from here on is the whole of it.
	worker.Stop()
	rec.receiveAll(t)
	require.Equal(t, 2, evicted(rec.seen), "each expired message is reported as evicted once, by the end of the run as well")
	require.Empty(t, executed, "only cluster B's three messages ran")
}

// boundAccountPublish is every subject a bound replayer on stream BOUND with prefix "bnd" and its worker publish to.
// Without any one but the consumer information, the binding, the publish or the worker's drain fails.
// Without the consumer information the drain still succeeds, but the worker's consumer check cannot read the consumers:
// it reports no consumer gauges, and its two reads wait out their deadlines, holding back the next depth read.
var boundAccountPublish = []string{
	"$JS.API.STREAM.INFO.BOUND",         // the lookup at build time, the depth read and the eviction watch
	"bnd.*.*",                           // the publishes
	"$JS.API.CONSUMER.CREATE.BOUND.>",   // writing the worker's consumers
	"$JS.API.CONSUMER.INFO.BOUND.>",     // the worker's consumer check
	"$JS.API.CONSUMER.MSG.NEXT.BOUND.>", // fetching
	"$JS.ACK.BOUND.>",                   // acknowledgements, negative ones and in-progress marks
}

// boundAccountSubscribe is every subject the same account subscribes to: the replies to its requests and its fetches.
var boundAccountSubscribe = []string{"_INBOX.>"}

// TestNATSReplayer_BoundReplayerNeedsOnlyItsOwnSubjects pins that an account allowed only the subjects above
// can bind, publish, and drain the stream through a worker, an attempt that fails included,
// and that the account caused no permission violation.
func TestNATSReplayer_BoundReplayerNeedsOnlyItsOwnSubjects(t *testing.T) {
	ns, admin := startNATSServerForTest(t, func(o *server.Options) {
		o.Users = []*server.User{
			{Username: "admin", Password: "admin"},
			{Username: "replayer", Password: "replayer", Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: boundAccountPublish},
				Subscribe: &server.SubjectPermission{Allow: boundAccountSubscribe},
			}},
		}
		o.NoAuthUser = "admin"
	})
	_, err := admin.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "BOUND", Subjects: []string{"bnd.*.*"}, Retention: jetstream.WorkQueuePolicy,
	})
	require.NoError(t, err)
	violations := make(chan error, 64)
	closed := make(chan struct{})
	nc, err := nats.Connect(ns.ClientURL(), nats.UserInfo("replayer", "replayer"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			select {
			case violations <- err:
			default:
			}
		}),
		// The client runs this and the error handler one after another, in the order it received what they report.
		nats.ClosedHandler(func(*nats.Conn) { close(closed) }))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)

	r := newTestReplayer(t, js, "BOUND", "bnd", WithBindExistingStream())
	low := numberedPayload(types.ClusterA, 2)
	low.Priority = types.PriorityLow
	require.NoError(t, r.Enqueue(t.Context(), numberedPayload(types.ClusterA, 1)))
	require.NoError(t, r.Enqueue(t.Context(), low))

	rec := newReportRecorder()
	executed := make(chan struct{}, 16)
	var attempts atomic.Int32
	worker := NewNATSWorker(r, func(context.Context, types.ReplayPayload) error {
		executed <- struct{}{}
		if attempts.Add(1) == 1 {
			return errors.New("the first attempt fails")
		}

		return nil
	},
		WithPollInterval(20*time.Millisecond),
		WithRetryDelay(50*time.Millisecond),
		WithMaxRetryDelay(100*time.Millisecond),
		WithWorkerMetrics(rec),
		WithEvictionWatch(),
	)
	require.NoError(t, worker.Start())
	t.Cleanup(worker.Stop)

	awaitCalls(t, executed, 3, "attempt")
	rec.await(t, "depth A 0")

	// Everything the worker sends has been sent once Stop returns, and the server has answered all of it once Flush returns.
	// The handler for closing runs after the error handler has run for every refusal received before it.
	worker.Stop()
	require.NoError(t, nc.Flush())
	nc.Close()
	awaitClosed(t, closed, "the connection's closed handler to run")
	select {
	case err := <-violations:
		t.Fatalf("the account was refused a subject: %v", err)
	default:
	}
	require.Equal(t, int32(3), attempts.Load(), "the failed attempt and the two that succeeded, and no other")
}
