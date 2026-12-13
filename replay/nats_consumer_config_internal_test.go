package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/logging"
	"github.com/arloliu/helix/internal/metrics"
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

// TestNATSReplayer_ManualDequeueAfterARetainedWorkerIsBuilt pins two things that hold for a manual Dequeue
// on a replayer a RetryWhileRetained worker was built on after the dequeue consumer was created:
// the consumer, created with the replayer's finite delivery limit, is written again at its next fetch,
// with unlimited deliveries and the replayer's redelivery schedule,
// and a message that fetch returns still carries the replayer's MaxDeliver.
func TestNATSReplayer_ManualDequeueAfterARetainedWorkerIsBuilt(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "DEQUEUE-REWRITE", "dequeue-rewrite", WithMaxDeliver(3))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// One message of its own for each fetch, so that neither waits on an empty queue.
	dequeue := func(i int) ReplayMessage {
		require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, i)))
		msgs, err := r.Dequeue(ctx, types.ClusterA, 1)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.NoError(t, msgs[0].Ack())

		return msgs[0]
	}
	dequeueConsumer := func() *jetstream.ConsumerConfig {
		consumer, err := js.Consumer(ctx, "DEQUEUE-REWRITE", "helix-worker-"+string(types.ClusterA))
		require.NoError(t, err)
		info, err := consumer.Info(ctx)
		require.NoError(t, err)

		return &info.Config
	}

	dequeue(1)
	require.Equal(t, 3, dequeueConsumer().MaxDeliver, "the consumer as first created")

	// Built and never started: its own consumers would overlap the dequeue consumer.
	NewNATSWorker(r, succeed)
	msg := dequeue(2)

	rewritten := dequeueConsumer()
	require.Equal(t, -1, rewritten.MaxDeliver)
	r.mu.RLock()
	schedule := slices.Clone(r.redeliveryBackoff)
	r.mu.RUnlock()
	require.NotEmpty(t, schedule)
	require.Equal(t, schedule, rewritten.BackOff)
	require.Equal(t, 3, msg.MaxDeliver, "the message carries the replayer's MaxDeliver, not the consumer's")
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

// checkLine is one line the consumer check logged.
type checkLine struct {
	level string // "error", "warn", "info" or "debug"
	msg   string
	attrs map[string]any
}

// differs is the Error line the check logs for one setting of cluster A's high-priority consumer.
func differs(setting, expected, found string) checkLine {
	return checkLine{level: "error", msg: consumerSettingDiffersLog, attrs: map[string]any{
		"cluster":  string(types.ClusterA),
		"consumer": workerConsumerName("high", types.ClusterA),
		"setting":  setting,
		"expected": expected,
		"found":    found,
	}}
}

// checkLogger keeps the lines of the consumer check and discards everything else a worker logs.
// lines is buffered well past what any test logs, so the worker never waits for the test.
type checkLogger struct {
	types.Logger
	lines chan checkLine
}

func newCheckLogger() *checkLogger {
	return &checkLogger{Logger: logging.NewNopLogger(), lines: make(chan checkLine, 256)}
}

func (l *checkLogger) Error(msg string, kv ...any) { l.keep("error", msg, kv) }

func (l *checkLogger) Debug(msg string, kv ...any) { l.keep("debug", msg, kv) }

// Warn keeps the line of a consumer observed at its pending limit.
func (l *checkLogger) Warn(msg string, kv ...any) { l.keep("warn", msg, kv) }

// Info keeps the line of a consumer no longer observed at its pending limit.
func (l *checkLogger) Info(msg string, kv ...any) { l.keep("info", msg, kv) }

func (l *checkLogger) keep(level, msg string, kv []any) {
	switch msg {
	case consumerSettingDiffersLog, consumerReadFailedLog, consumerAtPendingLimitLog, consumerOffPendingLimitLog:
	default:
		return
	}
	attrs := make(map[string]any, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		attrs[fmt.Sprint(kv[i])] = kv[i+1]
	}
	l.lines <- checkLine{level: level, msg: msg, attrs: attrs}
}

// logged returns the lines kept since the last call, in the order logged.
// A check logs what it found about a consumer after it has read it and before it reads the next one.
// So every line of a check is here once a direct call of the check has returned.
// For a check a running worker made, the lines about the high-priority consumer are here once both reads have been received;
// those about the low-priority one are only certain to be here once the worker has taken a later tick or has stopped.
func (l *checkLogger) logged() []checkLine {
	var lines []checkLine
	for {
		select {
		case line := <-l.lines:
			lines = append(lines, line)
		default:
			return lines
		}
	}
}

// consumerlessStream is the base of a fake stream whose test runs natsBackend.start.
// It answers the consumer check, which start runs after a depth read, as a stream without consumers does.
// Its embedded Stream is nil, so a fake defines every other method its test reaches.
type consumerlessStream struct{ jetstream.Stream }

func (consumerlessStream) Consumer(context.Context, string) (jetstream.Consumer, error) {
	return nil, jetstream.ErrConsumerNotFound
}

// consumerRead is a consumer read as a test may replace it:
// it gets the context of the call and the function that makes the real read.
type consumerRead func(ctx context.Context, read func() (jetstream.Consumer, error)) (jetstream.Consumer, error)

// observedStream stands in front of a replayer's stream.
// It reports every consumer read once the read has returned and counts the consumer writes,
// and it lets a test replace a read or hold a stream-info request.
type observedStream struct {
	jetstream.Stream
	reads  chan string  // the consumer of each Consumer call, sent once the call has returned; buffered, so no call waits for the test
	writes atomic.Int32 // CreateOrUpdateConsumer calls

	mu       sync.Mutex
	armed    []consumerRead // each replaces one Consumer call, in order
	holdInfo func()         // runs once, at the start of the next Info call
}

// observe puts an observedStream in front of r's stream.
func observe(r *NATSReplayer) *observedStream {
	s := &observedStream{Stream: r.stream, reads: make(chan string, 64)}
	r.stream = s

	return s
}

func (s *observedStream) Consumer(ctx context.Context, name string) (jetstream.Consumer, error) {
	defer func() { s.reads <- name }()

	read := func() (jetstream.Consumer, error) { return s.Stream.Consumer(ctx, name) }
	s.mu.Lock()
	var replace consumerRead
	if len(s.armed) > 0 {
		replace, s.armed = s.armed[0], s.armed[1:]
	}
	s.mu.Unlock()
	if replace != nil {
		return replace(ctx, read)
	}

	return read()
}

func (s *observedStream) CreateOrUpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	s.writes.Add(1)

	return s.Stream.CreateOrUpdateConsumer(ctx, cfg)
}

func (s *observedStream) Info(ctx context.Context, opts ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	s.mu.Lock()
	hold := s.holdInfo
	s.holdInfo = nil
	s.mu.Unlock()
	if hold != nil {
		hold()
	}

	return s.Stream.Info(ctx, opts...)
}

// arm makes the next Consumer call that is not already replaced go through replace.
func (s *observedStream) arm(replace consumerRead) {
	s.mu.Lock()
	s.armed = append(s.armed, replace)
	s.mu.Unlock()
}

// awaitCheck receives the reads of one check of cluster A, one for each of its two consumers, high first.
func (s *observedStream) awaitCheck(t *testing.T, what string) {
	t.Helper()
	want := []string{workerConsumerName("high", types.ClusterA), workerConsumerName("low", types.ClusterA)}
	got := make([]string, 0, len(want))
	for range want {
		select {
		case name := <-s.reads:
			got = append(got, name)
		case <-time.After(eventTimeout):
			t.Fatalf("timed out waiting for %s: the consumers read so far are %v", what, got)
		}
	}
	require.Equal(t, want, got, what)
}

// checkedReplayer returns a replayer on stream whose consumer reads and writes are observed.
func checkedReplayer(t *testing.T, js jetstream.JetStream, stream string, opts ...NATSReplayerOption) (*NATSReplayer, *observedStream) {
	t.Helper()
	r := newTestReplayer(t, js, stream, stream, opts...)

	return r, observe(r)
}

// checkedBackend builds a worker on r, which is never started as a worker,
// and returns its backend and the logger that keeps the lines of its consumer checks.
func checkedBackend(t *testing.T, r *NATSReplayer, opts ...WorkerOption) (*natsBackend, *checkLogger) {
	t.Helper()
	logger := newCheckLogger()
	b, ok := NewNATSWorker(r, succeed, append(opts, WithWorkerLogger(logger))...).backend.(*natsBackend)
	require.True(t, ok)

	return b, logger
}

// gateClosed closes the gate of b for good, so its fetch loop waits at the gate until the worker is stopped
// and of everything start runs only the housekeeping loop does any work.
func gateClosed(b *natsBackend) {
	WithClusterGate(func(types.ClusterID) bool { return false })(b.config)
	b.backoffWait = func(time.Duration) <-chan time.Time { return nil } // never fires; the test stops the worker
}

// establish makes r write both worker consumers of cluster A and hold their handles, as its first fetch from each does.
func establish(t *testing.T, r *NATSReplayer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, priority := range bothPriorities {
		name, filter := r.workerConsumer(types.ClusterA, priority)
		_, err := r.getOrCreateConsumer(ctx, name, filter)
		require.NoError(t, err)
	}
}

// rewrite writes cluster A's high-priority consumer on stream again as another process would:
// the configuration the server holds, with change applied.
// It returns the configuration the server holds afterwards.
func rewrite(t *testing.T, js jetstream.JetStream, stream string, change func(*jetstream.ConsumerConfig)) jetstream.ConsumerConfig {
	t.Helper()
	cfg := consumerInfo(t, js, stream).Config
	change(&cfg)
	written, err := js.CreateOrUpdateConsumer(t.Context(), stream, cfg)
	require.NoError(t, err)

	return written.CachedInfo().Config
}

// checkClock is the clock a test hands to a backend: it moves only when the test advances it.
type checkClock struct{ nanos atomic.Int64 }

func (c *checkClock) now() time.Time { return time.Unix(0, c.nanos.Load()) }

func (c *checkClock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

// startChecking runs start for cluster A on b, with ticks and a clock that only the test moves.
// A housekeeping pass after the one at start runs when the test sends a tick,
// and a consumer check is due in it when the test has advanced the clock by consumerCheckInterval since the last one began.
// stop stops the worker and waits for start to return.
func startChecking(t *testing.T, b *natsBackend) (seam *tickSeam, clock *checkClock, stop func()) {
	t.Helper()
	seam, clock = newTickSeam(), &checkClock{}
	b.loopTicks, b.now = seam.ticks, clock.now
	stopWorker, returned := runStart(t, b)

	return seam, clock, func() {
		t.Helper()
		stopWorker()
		awaitClosed(t, returned, "start must return once the worker is stopped")
	}
}

// TestNATSBackend_ConsumerCheckLogsNothingInAUniformFleet pins what a check finds when every process agrees:
// it reads both consumers of the cluster, logs nothing and writes nothing.
// In each row every process holds the consumers, written with the settings every other process would write.
func TestNATSBackend_ConsumerCheckLogsNothingInAUniformFleet(t *testing.T) {
	js := startNATSForTest(t)
	tests := []struct {
		name         string
		stream       string
		replayerOpts []NATSReplayerOption
		replayers    int
		// workers is the options of each worker built on each replayer, in order.
		// The replayer fetches from its consumers after each one is built.
		workers [][]WorkerOption
	}{
		{
			name:         "two processes under RetryBounded",
			stream:       "UNIFORM-BOUNDED",
			replayerOpts: []NATSReplayerOption{WithMaxDeliver(3)},
			replayers:    2,
			workers:      [][]WorkerOption{{WithRetryPolicy(RetryBounded)}},
		},
		{
			name:      "two processes under RetryWhileRetained with a schedule of one step",
			stream:    "UNIFORM-ONE-STEP",
			replayers: 2,
			workers:   [][]WorkerOption{{}},
		},
		{
			name:         "two processes under RetryWhileRetained with a schedule of four steps",
			stream:       "UNIFORM-FOUR-STEPS",
			replayerOpts: []NATSReplayerOption{WithAckWait(time.Second)},
			replayers:    2,
			workers:      [][]WorkerOption{{WithMaxRetryDelay(5 * time.Second)}},
		},
		{
			name:      "two workers with the same settings on one replayer",
			stream:    "UNIFORM-TWO-WORKERS",
			replayers: 1,
			workers:   [][]WorkerOption{{}, {}},
		},
		{
			// Both compare with the schedule of the worker built last, which is what the replayer wrote at its last fetch.
			name:         "two workers with different retry caps on one replayer",
			stream:       "UNIFORM-LAST-BUILT",
			replayerOpts: []NATSReplayerOption{WithAckWait(time.Second)},
			replayers:    1,
			workers:      [][]WorkerOption{{WithMaxRetryDelay(2 * time.Second)}, {WithMaxRetryDelay(4 * time.Second)}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			type process struct {
				stream *observedStream
				b      *natsBackend
				logger *checkLogger
			}
			var fleet []process
			for range tt.replayers {
				r, stream := checkedReplayer(t, js, tt.stream, tt.replayerOpts...)
				for _, opts := range tt.workers {
					b, logger := checkedBackend(t, r, opts...)
					establish(t, r)
					fleet = append(fleet, process{stream: stream, b: b, logger: logger})
				}
			}

			for i, p := range fleet {
				writes := p.stream.writes.Load()
				p.b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

				p.stream.awaitCheck(t, fmt.Sprintf("the check of process %d", i))
				require.Empty(t, p.logger.logged(), "process %d", i)
				require.Equal(t, writes, p.stream.writes.Load(), "the check of process %d must write nothing", i)
			}
		})
	}
}

// TestNATSBackend_ConsumerCheckNamesEachSettingThatDiffersAndWritesNothing pins what a check does about a consumer
// that holds another value than this process would write:
// one Error line for each setting that differs, with the value expected and the value found, on every check,
// a mismatch count that is the number of those lines,
// and no write, by the check or by the fetch that follows it.
func TestNATSBackend_ConsumerCheckNamesEachSettingThatDiffersAndWritesNothing(t *testing.T) {
	js := startNATSForTest(t)
	// A worker under RetryWhileRetained on this replayer writes the schedule [1s 2s 4s 5s].
	retained := []NATSReplayerOption{WithAckWait(time.Second)}
	retainedWorker := []WorkerOption{WithMaxRetryDelay(5 * time.Second)}
	tests := []struct {
		name         string
		stream       string
		replayerOpts []NATSReplayerOption
		workerOpts   []WorkerOption
		// another is what another process writes over the high-priority consumer.
		another func(cfg *jetstream.ConsumerConfig)
		want    []checkLine
	}{
		{
			name: "MaxDeliver", stream: "DIFFERS-MAXDELIVER", replayerOpts: retained, workerOpts: retainedWorker,
			another: func(cfg *jetstream.ConsumerConfig) { cfg.MaxDeliver = 9 },
			want:    []checkLine{differs("MaxDeliver", "-1", "9")},
		},
		{
			name: "a later step of BackOff", stream: "DIFFERS-BACKOFF", replayerOpts: retained, workerOpts: retainedWorker,
			another: func(cfg *jetstream.ConsumerConfig) {
				cfg.BackOff = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 6 * time.Second}
			},
			want: []checkLine{differs("BackOff", "[1s 2s 4s 5s]", "[1s 2s 4s 6s]")},
		},
		{
			name: "MaxAckPending", stream: "DIFFERS-MAXACKPENDING", replayerOpts: retained, workerOpts: retainedWorker,
			another: func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 },
			want:    []checkLine{differs("MaxAckPending", "1000", "7")},
		},
		{
			name: "MaxRequestBatch", stream: "DIFFERS-MAXREQUESTBATCH", replayerOpts: retained, workerOpts: retainedWorker,
			another: func(cfg *jetstream.ConsumerConfig) { cfg.MaxRequestBatch = 50 },
			want:    []checkLine{differs("MaxRequestBatch", "100", "50")},
		},
		{
			// Under RetryBounded, because a schedule pins AckWait to its first step.
			name: "AckWait", stream: "DIFFERS-ACKWAIT", workerOpts: []WorkerOption{WithRetryPolicy(RetryBounded)},
			another: func(cfg *jetstream.ConsumerConfig) { cfg.AckWait = 20 * time.Second },
			want:    []checkLine{differs("AckWait", "30s", "20s")},
		},
		{
			name: "the settings of a manual consumer written over those of a retained worker", stream: "DIFFERS-BOUNDED-SHAPE",
			replayerOpts: retained, workerOpts: retainedWorker,
			another: func(cfg *jetstream.ConsumerConfig) { cfg.MaxDeliver, cfg.BackOff = 5, nil },
			want: []checkLine{
				differs("MaxDeliver", "-1", "5"),
				differs("BackOff", "[1s 2s 4s 5s]", "[]"),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, stream := checkedReplayer(t, js, tt.stream, tt.replayerOpts...)
			rec := newGaugeRecorder()
			b, logger := checkedBackend(t, r, append(tt.workerOpts, WithWorkerMetrics(rec))...)
			establish(t, r)
			written := rewrite(t, js, tt.stream, tt.another)
			writes := stream.writes.Load()

			for i, check := range []string{"the first check", "the check after it"} {
				b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

				stream.awaitCheck(t, check)
				require.Equal(t, tt.want, logger.logged(), check)
				require.Equal(t, slices.Repeat([]gaugeCall{setTo(len(tt.want))}, i+1), rec.history(types.PriorityHigh, mismatchGauge), check)
				require.Equal(t, written, consumerInfo(t, js, tt.stream).Config, "%s must leave the consumer as it found it", check)
			}

			// A message of its own, so the fetch returns at once.
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, 0)))
			msgs, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			require.Equal(t, writes, stream.writes.Load(), "neither a check nor the fetch after it may write the consumer")
			require.Equal(t, written, consumerInfo(t, js, tt.stream).Config)
		})
	}
}

// TestDifferingConsumerSettings_AnAbsentScheduleIsAnEmptyOne pins that BackOff is compared as a sequence:
// a consumer without a schedule can come back from the server with none or with an empty one, and neither is a difference.
func TestDifferingConsumerSettings_AnAbsentScheduleIsAnEmptyOne(t *testing.T) {
	absent, empty := jetstream.ConsumerConfig{}, jetstream.ConsumerConfig{BackOff: []time.Duration{}}

	require.Empty(t, differingConsumerSettings(absent, empty))
	require.Empty(t, differingConsumerSettings(empty, absent))
}

// emptyScheduleConsumer is a consumer whose info carries an empty schedule where the server sent none.
type emptyScheduleConsumer struct {
	jetstream.Consumer
	info *jetstream.ConsumerInfo
}

func (c emptyScheduleConsumer) CachedInfo() *jetstream.ConsumerInfo { return c.info }

// TestNATSBackend_ConsumerCheckCountsAnEmptyScheduleAsNoMismatch pins the same for the check as a whole:
// a consumer that comes back with an empty schedule, where this process would write none, is logged by no line and counted as zero settings.
func TestNATSBackend_ConsumerCheckCountsAnEmptyScheduleAsNoMismatch(t *testing.T) {
	js := startNATSForTest(t)
	r, stream := checkedReplayer(t, js, "EMPTY-SCHEDULE")
	rec := newGaugeRecorder()
	b, logger := checkedBackend(t, r, WithRetryPolicy(RetryBounded), WithWorkerMetrics(rec))
	establish(t, r)
	stream.arm(func(_ context.Context, read func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
		consumer, err := read()
		if err != nil {
			return nil, err
		}
		info := *consumer.CachedInfo()
		if info.Config.BackOff != nil {
			return nil, fmt.Errorf("the server holds the schedule %v, and the test needs a consumer without one", info.Config.BackOff)
		}
		info.Config.BackOff = []time.Duration{}

		return emptyScheduleConsumer{Consumer: consumer, info: &info}, nil
	})

	b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

	require.Empty(t, logger.logged())
	require.Equal(t, []gaugeCall{setTo(0)}, rec.history(types.PriorityHigh, mismatchGauge))
}

// TestUndeliveredCount_ACountPastTheLargestIntIsReportedAsTheLargestInt pins the conversion of the one count the server sends unsigned.
func TestUndeliveredCount_ACountPastTheLargestIntIsReportedAsTheLargestInt(t *testing.T) {
	require.Equal(t, 2, undeliveredCount(2))
	require.Equal(t, math.MaxInt, undeliveredCount(uint64(math.MaxInt)))
	require.Equal(t, math.MaxInt, undeliveredCount(uint64(math.MaxInt)+1))
	require.Equal(t, math.MaxInt, undeliveredCount(math.MaxUint64))
}

// TestNATSBackend_ConsumerCheckReportsNothingItCannotCompare pins the consumers a check says nothing about:
// one it could not read, one that does not exist, and one this process has not written.
func TestNATSBackend_ConsumerCheckReportsNothingItCannotCompare(t *testing.T) {
	js := startNATSForTest(t)
	high, low := workerConsumerName("high", types.ClusterA), workerConsumerName("low", types.ClusterA)

	t.Run("a read that fails is logged at Debug", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "UNREAD")
		b, logger := checkedBackend(t, r)
		establish(t, r)
		stream.arm(func(context.Context, func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			return nil, errors.New("consumer info unavailable")
		})

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		stream.awaitCheck(t, "the check")
		require.Equal(t, []checkLine{{level: "debug", msg: consumerReadFailedLog, attrs: map[string]any{
			"cluster": string(types.ClusterA), "consumer": high, "error": "consumer info unavailable",
		}}}, logger.logged())
	})

	t.Run("a consumer that does not exist is not created", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "ABSENT")
		b, logger := checkedBackend(t, r)

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		stream.awaitCheck(t, "the check")
		require.Empty(t, logger.logged())
		require.Zero(t, stream.writes.Load())
		for _, name := range []string{high, low} {
			_, err := js.Consumer(t.Context(), "ABSENT", name)
			require.ErrorIs(t, err, jetstream.ErrConsumerNotFound, name)
		}
	})

	t.Run("a consumer this process has not written is not compared", func(t *testing.T) {
		// Another process created the consumers, with a pending limit of its own.
		another := newTestReplayer(t, js, "UNWRITTEN", "UNWRITTEN", WithMaxAckPending(7))
		establish(t, another)
		r, stream := checkedReplayer(t, js, "UNWRITTEN")
		b, logger := checkedBackend(t, r)

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		stream.awaitCheck(t, "the check")
		require.Empty(t, logger.logged())
	})

	t.Run("a consumer whose handle is dropped during the read is not compared", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "DROPPED")
		b, logger := checkedBackend(t, r)
		establish(t, r)
		rewrite(t, js, "DROPPED", func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 })
		// What a fetch does when the server reports the consumer gone, while the check waits for its answer.
		stream.arm(func(_ context.Context, read func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			r.invalidateConsumer(high)

			return read()
		})

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		stream.awaitCheck(t, "the check")
		require.Empty(t, logger.logged())
	})

	t.Run("a consumer is not compared with a configuration this process cannot build", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "UNBUILDABLE")
		b, logger := checkedBackend(t, r, WithRetryPolicy(RetryBounded))
		establish(t, r)
		rewrite(t, js, "UNBUILDABLE", func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 })
		// No option leaves a started RetryBounded worker without a delivery limit, so the test removes it.
		r.config.MaxDeliver = 0

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		stream.awaitCheck(t, "the check")
		require.Empty(t, logger.logged())
	})

	t.Run("a closed replayer is not read", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "CLOSED-CHECK")
		b, logger := checkedBackend(t, r)
		establish(t, r)
		require.NoError(t, r.Close())

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Empty(t, stream.reads)
		require.Empty(t, logger.logged())
	})

	t.Run("a replayer without a stream is not read", func(t *testing.T) {
		logger := newCheckLogger()
		cfg := newTestNATSBackendConfig()
		cfg.Logger = logger
		b := &natsBackend{replayer: newReplayerWithFakeConsumers(nil), config: &cfg}

		require.NotPanics(t, func() { b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{}) })
		require.Empty(t, logger.logged())
	})
}

// TestNATSBackend_ConsumerCheckWaitsForTheFetchThatWritesTheConsumer pins what a check says about a consumer
// that still carries what the replayer wrote before a RetryWhileRetained worker was built on it:
// nothing, for as long as the worker has not fetched from it, because this process has not written its current settings yet.
// A closed gate keeps the worker from fetching for as long as it stays closed.
func TestNATSBackend_ConsumerCheckWaitsForTheFetchThatWritesTheConsumer(t *testing.T) {
	js := startNATSForTest(t)
	r, stream := checkedReplayer(t, js, "LATE-WORKER", WithMaxDeliver(3))
	establish(t, r)
	b, logger := checkedBackend(t, r)
	gateClosed(b)
	writes := stream.writes.Load()
	seam, clock, stop := startChecking(t, b)

	stream.awaitCheck(t, "the check at start")
	clock.advance(consumerCheckInterval)
	seam.tick(t, natsHousekeepingLoop, types.ClusterA)
	stream.awaitCheck(t, "the check after the interval")

	stop()
	require.Empty(t, logger.logged(), "a consumer the worker has not fetched from yet is not compared")
	require.Equal(t, writes, stream.writes.Load(), "nothing writes the consumer while the gate is closed")
	require.Equal(t, 3, consumerInfo(t, js, "LATE-WORKER").Config.MaxDeliver)

	// The first fetch writes the consumer, and from then on it is compared.
	establish(t, r)
	b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

	stream.awaitCheck(t, "the check after the fetch")
	require.Empty(t, logger.logged())
	require.Equal(t, -1, consumerInfo(t, js, "LATE-WORKER").Config.MaxDeliver)
}

// TestNATSBackend_ConsumerCheckRunsWhileTheFetchLoopIsHeld pins where the check runs:
// on the housekeeping loop, so a batch that keeps the fetch loop for an unbounded time does not keep the check.
func TestNATSBackend_ConsumerCheckRunsWhileTheFetchLoopIsHeld(t *testing.T) {
	js := startNATSForTest(t)
	tests := []struct {
		name   string
		stream string
		// hold keeps the fetch loop on the batch it fetched until the worker is stopped;
		// the channel closes once the loop is there.
		hold func(b *natsBackend) <-chan struct{}
	}{
		{
			name: "one attempt blocks", stream: "HELD-ATTEMPT",
			hold: func(b *natsBackend) <-chan struct{} {
				b.config.ExecuteTimeout = time.Hour // only Stop ends the attempt
				entered := make(chan struct{})
				b.execute = func(ctx context.Context, _ types.ReplayPayload) error {
					close(entered)
					<-ctx.Done()

					return ctx.Err()
				}

				return entered
			},
		},
		{name: "the gate closes after the fetch", stream: "HELD-GATE", hold: closeGateAfterTheFetch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, stream := checkedReplayer(t, js, tt.stream)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			require.NoError(t, r.Enqueue(ctx, numberedPayload(types.ClusterA, 0)))
			// A batch of one is full with the one message, so the fetch returns without waiting for more.
			b, logger := checkedBackend(t, r, WithBatchSize(1))
			held := tt.hold(b)
			seam, clock, stop := startChecking(t, b)

			stream.awaitCheck(t, "the check at start")
			awaitClosed(t, held, "the fetch loop never came to hold its batch")
			// The fetch that delivered the batch wrote the consumer, so this process compares it from now on.
			rewrite(t, js, tt.stream, func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 })

			for _, check := range []string{"the first check while the batch is held", "the second"} {
				clock.advance(consumerCheckInterval)
				seam.tick(t, natsHousekeepingLoop, types.ClusterA)

				stream.awaitCheck(t, check)
				require.Equal(t, []checkLine{differs("MaxAckPending", "1000", "7")}, logger.logged(), check)
			}

			stop()
			require.Empty(t, stream.reads, "one check at start and one for each interval, and no other")
		})
	}
}

// TestNATSBackend_ConsumerCheckRunsEveryThirtySeconds pins the interval the documentation quotes:
// no check on a pass a nanosecond short of 30 seconds after the check at start, and one on the pass at 30 seconds.
func TestNATSBackend_ConsumerCheckRunsEveryThirtySeconds(t *testing.T) {
	const documented = 30 * time.Second
	js := startNATSForTest(t)
	r, stream := checkedReplayer(t, js, "EVERY-THIRTY")
	b, _ := checkedBackend(t, r)
	gateClosed(b)
	seam, clock, stop := startChecking(t, b)
	stream.awaitCheck(t, "the check at start")

	clock.advance(documented - time.Nanosecond)
	seam.tick(t, natsHousekeepingLoop, types.ClusterA)
	// The loop takes a tick only after the pass before it has ended, so this one waits out the pass above.
	seam.tick(t, natsHousekeepingLoop, types.ClusterA)
	require.Empty(t, stream.reads, "no check before 30 seconds have passed")

	clock.advance(time.Nanosecond)
	seam.tick(t, natsHousekeepingLoop, types.ClusterA)
	stream.awaitCheck(t, "the check 30 seconds after the one at start")

	stop()
	require.Empty(t, stream.reads, "two checks, and no other")
}

// TestNATSBackend_OverdueConsumerCheckRunsOnTheNextPass pins how the check keeps its schedule:
// the interval is measured on the clock, from the start of the check before,
// so a check that became due while a pass was held runs as soon as that pass lets it, and runs once.
func TestNATSBackend_OverdueConsumerCheckRunsOnTheNextPass(t *testing.T) {
	js := startNATSForTest(t)

	t.Run("a check that outlasts its own interval", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "OVERDUE-CHECK")
		b, _ := checkedBackend(t, r)
		gateClosed(b)
		seam, clock, stop := startChecking(t, b)
		stream.awaitCheck(t, "the check at start")

		reading, answered := make(chan struct{}), make(chan struct{})
		answer := sync.OnceFunc(func() { close(answered) })
		t.Cleanup(answer) // registered after the join, so it runs before it
		stream.arm(func(_ context.Context, read func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			close(reading)
			<-answered

			return read()
		})
		clock.advance(consumerCheckInterval)
		seam.tick(t, natsHousekeepingLoop, types.ClusterA)
		awaitClosed(t, reading, "the second check never began")
		// Five more intervals pass while the check waits for its first answer.
		clock.advance(5 * consumerCheckInterval)
		answer()
		stream.awaitCheck(t, "the check that was held")

		seam.tick(t, natsHousekeepingLoop, types.ClusterA)
		stream.awaitCheck(t, "the check that became due while the one before it was held")
		for range 2 {
			seam.tick(t, natsHousekeepingLoop, types.ClusterA)
		}

		stop()
		require.Empty(t, stream.reads, "three checks, and none for a tick on which no interval had passed")
	})

	t.Run("a depth read that outlasts the interval", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "OVERDUE-DEPTH")
		b, _ := checkedBackend(t, r)
		gateClosed(b)
		seam, clock, stop := startChecking(t, b)
		stream.awaitCheck(t, "the check at start")

		reading, answered := make(chan struct{}), make(chan struct{})
		answer := sync.OnceFunc(func() { close(answered) })
		t.Cleanup(answer) // registered after the join, so it runs before it
		stream.mu.Lock()
		stream.holdInfo = func() {
			close(reading)
			<-answered
		}
		stream.mu.Unlock()
		seam.tick(t, natsHousekeepingLoop, types.ClusterA)
		awaitClosed(t, reading, "the depth read of the second pass never began")
		clock.advance(consumerCheckInterval)
		answer()

		// No tick is sent: the check runs in the pass whose depth read was held.
		stream.awaitCheck(t, "the check of the pass whose depth read was held")

		stop()
		require.Empty(t, stream.reads, "two checks, and no other")
	})
}

// TestNATSBackend_StopCancelsAConsumerReadInFlightAndStartJoinsIt proves both halves of how start ends a consumer read:
// Stop cancels the read through its context, so a server that stops answering does not hold Stop for the read's timeout,
// and start does not return while the goroutine that reads is still running.
func TestNATSBackend_StopCancelsAConsumerReadInFlightAndStartJoinsIt(t *testing.T) {
	js := startNATSForTest(t)

	t.Run("a read that ends with its context", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "PARKED-READ")
		b, _ := checkedBackend(t, r)
		gateClosed(b)
		reading := make(chan struct{})
		stream.arm(func(ctx context.Context, _ func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			close(reading)
			<-ctx.Done()

			return nil, ctx.Err()
		})
		stop, returned := runStart(t, b)
		awaitClosed(t, reading, "the consumer read never began")

		stop()

		// The bound is well under the five seconds a read is given, so a read that Stop did not cancel fails it.
		select {
		case <-returned:
		case <-time.After(eventTimeout):
			t.Fatal("Stop waited for the parked consumer read instead of cancelling it")
		}
	})

	t.Run("a read that outlasts its context", func(t *testing.T) {
		r, stream := checkedReplayer(t, js, "DEAF-READ")
		b, _ := checkedBackend(t, r)
		gateClosed(b)
		reading, cancelled, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(released) })
		stream.arm(func(ctx context.Context, _ func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			close(reading)
			<-ctx.Done()
			close(cancelled)
			<-released

			return nil, ctx.Err()
		})
		stop, returned := runStart(t, b)
		t.Cleanup(release) // registered after the join, so it runs before it
		awaitClosed(t, reading, "the consumer read never began")

		stop()
		awaitClosed(t, cancelled, "Stop did not cancel the consumer read")

		select {
		case <-returned:
			t.Fatal("start returned while the goroutine it launched was still in the consumer read")
		case <-time.After(100 * time.Millisecond):
		}
		release()
		awaitClosed(t, returned, "start did not return after the consumer read ended")
	})
}

// The four consumer gauges, by the name a test reads their calls under.
const (
	ackPendingGauge    = "ack_pending"
	maxAckPendingGauge = "max_ack_pending"
	undeliveredGauge   = "undelivered"
	mismatchGauge      = "config_mismatch"
)

// gaugeCall is one call a worker made for one consumer gauge: a set with its value, or a clear.
type gaugeCall struct {
	set   bool
	value int
}

// setTo is a set call with value v.
func setTo(v int) gaugeCall { return gaugeCall{set: true, value: v} }

// cleared is a clear call.
var cleared = gaugeCall{}

// gaugeCalls is one call for each gauge of a consumer, by gauge.
type gaugeCalls map[string]gaugeCall

// reported is the calls of a check that read a consumer and compared it.
func reported(pending, limit, undelivered, mismatch int) gaugeCalls {
	return gaugeCalls{
		ackPendingGauge: setTo(pending), maxAckPendingGauge: setTo(limit),
		undeliveredGauge: setTo(undelivered), mismatchGauge: setTo(mismatch),
	}
}

// reportedUncompared is the calls of a check that read a consumer and did not compare it.
func reportedUncompared(pending, limit, undelivered int) gaugeCalls {
	return gaugeCalls{
		ackPendingGauge: setTo(pending), maxAckPendingGauge: setTo(limit),
		undeliveredGauge: setTo(undelivered), mismatchGauge: cleared,
	}
}

// withdrawn is the calls that leave a consumer without any series.
var withdrawn = gaugeCalls{
	ackPendingGauge: cleared, maxAckPendingGauge: cleared, undeliveredGauge: cleared, mismatchGauge: cleared,
}

// gaugeRecorder is a collector that keeps every call a worker makes for the consumer gauges, in order.
// Everything else it discards, through the no-op it embeds.
type gaugeRecorder struct {
	*metrics.NopMetrics
	mu    sync.Mutex
	calls map[gaugeSeries][]gaugeCall
}

// gaugeSeries names one gauge of one consumer.
type gaugeSeries struct {
	cluster  types.ClusterID
	priority types.PriorityLevel
	gauge    string
}

func newGaugeRecorder() *gaugeRecorder {
	return &gaugeRecorder{NopMetrics: metrics.NewNopMetrics(), calls: make(map[gaugeSeries][]gaugeCall)}
}

func (g *gaugeRecorder) record(cluster types.ClusterID, priority types.PriorityLevel, gauge string, call gaugeCall) {
	g.mu.Lock()
	defer g.mu.Unlock()
	series := gaugeSeries{cluster: cluster, priority: priority, gauge: gauge}
	g.calls[series] = append(g.calls[series], call)
}

func (g *gaugeRecorder) SetReplayConsumerAckPending(cluster types.ClusterID, priority types.PriorityLevel, pending int) {
	g.record(cluster, priority, ackPendingGauge, setTo(pending))
}

func (g *gaugeRecorder) ClearReplayConsumerAckPending(cluster types.ClusterID, priority types.PriorityLevel) {
	g.record(cluster, priority, ackPendingGauge, cleared)
}

func (g *gaugeRecorder) SetReplayConsumerMaxAckPending(cluster types.ClusterID, priority types.PriorityLevel, limit int) {
	g.record(cluster, priority, maxAckPendingGauge, setTo(limit))
}

func (g *gaugeRecorder) ClearReplayConsumerMaxAckPending(cluster types.ClusterID, priority types.PriorityLevel) {
	g.record(cluster, priority, maxAckPendingGauge, cleared)
}

func (g *gaugeRecorder) SetReplayConsumerUndelivered(cluster types.ClusterID, priority types.PriorityLevel, undelivered int) {
	g.record(cluster, priority, undeliveredGauge, setTo(undelivered))
}

func (g *gaugeRecorder) ClearReplayConsumerUndelivered(cluster types.ClusterID, priority types.PriorityLevel) {
	g.record(cluster, priority, undeliveredGauge, cleared)
}

func (g *gaugeRecorder) SetReplayConsumerConfigMismatch(cluster types.ClusterID, priority types.PriorityLevel, fields int) {
	g.record(cluster, priority, mismatchGauge, setTo(fields))
}

func (g *gaugeRecorder) ClearReplayConsumerConfigMismatch(cluster types.ClusterID, priority types.PriorityLevel) {
	g.record(cluster, priority, mismatchGauge, cleared)
}

// history returns every call made for one gauge of a consumer of cluster A, in order.
func (g *gaugeRecorder) history(priority types.PriorityLevel, gauge string) []gaugeCall {
	g.mu.Lock()
	defer g.mu.Unlock()

	return slices.Clone(g.calls[gaugeSeries{cluster: types.ClusterA, priority: priority, gauge: gauge}])
}

// last returns the latest call for each gauge of a consumer of cluster A; a gauge that was never called is absent.
func (g *gaugeRecorder) last(priority types.PriorityLevel) gaugeCalls {
	last := gaugeCalls{}
	for _, gauge := range []string{ackPendingGauge, maxAckPendingGauge, undeliveredGauge, mismatchGauge} {
		if calls := g.history(priority, gauge); len(calls) > 0 {
			last[gauge] = calls[len(calls)-1]
		}
	}

	return last
}

// holdOneDelivery stores three high-priority messages for cluster A before either of its consumers exists,
// and then makes r create both and fetch one message, which it leaves unsettled.
// The high-priority consumer then holds one delivery nobody has acknowledged and two messages it has not delivered,
// and the low-priority one holds nothing.
// The order makes the undelivered count exact: a consumer created after the messages are stored takes its count from the stream,
// while one that already exists is told of a new message some time after the publish was acknowledged.
func holdOneDelivery(t *testing.T, r *NATSReplayer) {
	t.Helper()
	enqueueNumbered(t, r, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	msgs, err := r.DequeueByPriority(ctx, types.ClusterA, types.PriorityHigh, 1)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	establish(t, r)
}

// TestNATSBackend_ConsumerCheckReportsWhatTheServerReturned pins the four gauges of a consumer the check compared:
// the pending count, the limit and the undelivered count are the server's, not this process's settings,
// and the mismatch count is the number of settings the same check logged.
func TestNATSBackend_ConsumerCheckReportsWhatTheServerReturned(t *testing.T) {
	js := startNATSForTest(t)
	const stream = "REPORTED"
	r, _ := checkedReplayer(t, js, stream)
	rec := newGaugeRecorder()
	b, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
	holdOneDelivery(t, r)

	b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

	require.Equal(t, reported(1, 1000, 2, 0), rec.last(types.PriorityHigh))
	require.Equal(t, reported(0, 1000, 0, 0), rec.last(types.PriorityLow))

	// The limit another process wrote is the one in force, and the one reported.
	rewrite(t, js, stream, func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 })
	b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

	require.Equal(t, reported(1, 7, 2, 1), rec.last(types.PriorityHigh))
	require.Equal(t, reported(0, 1000, 0, 0), rec.last(types.PriorityLow))

	// The limit is written back first, so the count below is of the two settings a manual consumer writes.
	rewrite(t, js, stream, func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 1000 })
	rewrite(t, js, stream, func(cfg *jetstream.ConsumerConfig) { cfg.MaxDeliver, cfg.BackOff = 5, nil })
	b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

	require.Equal(t, reported(1, 1000, 2, 2), rec.last(types.PriorityHigh))
	require.Equal(t, reported(0, 1000, 0, 0), rec.last(types.PriorityLow))
}

// TestNATSBackend_ConsumerCheckWithdrawsEveryGaugeItHasNoValueFor pins when a check clears a consumer's gauges.
// A consumer it could not read, or that does not exist, loses all four.
// One it read and did not compare keeps the three the server answered and loses the mismatch count,
// which is never set to zero for a consumer nothing was compared with.
// Each row but two first brings the four gauges to a value, so a clear that is missing leaves that value as the last call.
func TestNATSBackend_ConsumerCheckWithdrawsEveryGaugeItHasNoValueFor(t *testing.T) {
	js := startNATSForTest(t)
	high := workerConsumerName("high", types.ClusterA)
	// seeded returns a backend whose check has just reported cluster A's high-priority consumer,
	// which holds a pending limit of 7 that another process wrote.
	seeded := func(t *testing.T, stream string) (*NATSReplayer, *observedStream, *natsBackend, *gaugeRecorder) {
		t.Helper()
		r, observed := checkedReplayer(t, js, stream)
		rec := newGaugeRecorder()
		b, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
		holdOneDelivery(t, r)
		rewrite(t, js, stream, func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 })
		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})
		require.Equal(t, reported(1, 7, 2, 1), rec.last(types.PriorityHigh))

		return r, observed, b, rec
	}

	t.Run("a read that fails", func(t *testing.T) {
		_, observed, b, rec := seeded(t, "GAUGE-UNREAD")
		observed.arm(func(context.Context, func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			return nil, errors.New("consumer info unavailable")
		})

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, withdrawn, rec.last(types.PriorityHigh))
	})

	t.Run("a consumer that was deleted", func(t *testing.T) {
		_, _, b, rec := seeded(t, "GAUGE-DELETED")
		require.NoError(t, js.DeleteConsumer(t.Context(), "GAUGE-DELETED", high))

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, withdrawn, rec.last(types.PriorityHigh))
		_, err := js.Consumer(t.Context(), "GAUGE-DELETED", high)
		require.ErrorIs(t, err, jetstream.ErrConsumerNotFound, "the check must not create the consumer again")
	})

	t.Run("a handle dropped because a retained worker was built", func(t *testing.T) {
		r, _, b, rec := seeded(t, "GAUGE-REBUILT")
		NewNATSWorker(r, succeed)

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, reportedUncompared(1, 7, 2), rec.last(types.PriorityHigh))
	})

	t.Run("a handle dropped because the consumer was reported gone", func(t *testing.T) {
		r, _, b, rec := seeded(t, "GAUGE-INVALIDATED")
		r.invalidateConsumer(high)

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, reportedUncompared(1, 7, 2), rec.last(types.PriorityHigh))
	})

	t.Run("a handle dropped during the read", func(t *testing.T) {
		r, observed, b, rec := seeded(t, "GAUGE-DROPPED")
		observed.arm(func(_ context.Context, read func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			NewNATSWorker(r, succeed)

			return read()
		})

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, reportedUncompared(1, 7, 2), rec.last(types.PriorityHigh))
	})

	t.Run("a closed replayer", func(t *testing.T) {
		r, observed, b, rec := seeded(t, "GAUGE-CLOSED")
		observed.awaitCheck(t, "the check that reported the consumer")
		require.NoError(t, r.Close())

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, withdrawn, rec.last(types.PriorityHigh))
		require.Empty(t, observed.reads, "a closed replayer is not read")
	})

	// The two rows below have no earlier value, so they assert every call of the check.
	t.Run("a consumer this process has not written", func(t *testing.T) {
		// Another process created the consumers, with a pending limit of its own.
		another := newTestReplayer(t, js, "GAUGE-UNWRITTEN", "GAUGE-UNWRITTEN", WithMaxAckPending(7))
		holdOneDelivery(t, another)
		r, _ := checkedReplayer(t, js, "GAUGE-UNWRITTEN")
		rec := newGaugeRecorder()
		b, _ := checkedBackend(t, r, WithWorkerMetrics(rec))

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, []gaugeCall{setTo(1)}, rec.history(types.PriorityHigh, ackPendingGauge))
		require.Equal(t, []gaugeCall{setTo(7)}, rec.history(types.PriorityHigh, maxAckPendingGauge))
		require.Equal(t, []gaugeCall{setTo(2)}, rec.history(types.PriorityHigh, undeliveredGauge))
		require.Equal(t, []gaugeCall{cleared}, rec.history(types.PriorityHigh, mismatchGauge),
			"a consumer nothing was compared with has no mismatch count, not a count of zero")
	})

	t.Run("a replayer without a stream", func(t *testing.T) {
		rec := newGaugeRecorder()
		cfg := newTestNATSBackendConfig()
		cfg.Metrics = rec
		b := &natsBackend{replayer: newReplayerWithFakeConsumers(nil), config: &cfg}

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		for _, priority := range bothPriorities {
			for gauge := range withdrawn {
				require.Equal(t, []gaugeCall{cleared}, rec.history(priority, gauge), gauge)
			}
		}
	})

	t.Run("a read that is refused from the first check on", func(t *testing.T) {
		r, observed := checkedReplayer(t, js, "GAUGE-REFUSED")
		rec := newGaugeRecorder()
		b, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
		establish(t, r)

		// No series is ever created: every check clears each gauge once and sets none.
		for check := 1; check <= 2; check++ {
			for range bothPriorities {
				observed.arm(func(context.Context, func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
					return nil, context.DeadlineExceeded
				})
			}
			b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

			for _, priority := range bothPriorities {
				for gauge := range withdrawn {
					require.Equal(t, slices.Repeat([]gaugeCall{cleared}, check), rec.history(priority, gauge), "%s after check %d", gauge, check)
				}
			}
		}
	})
}

// TestNATSBackend_StopWithdrawsTheConsumerGaugesAfterTheLastCheck pins both halves of what Stop does to the gauges:
// a stopped worker leaves none of its series behind,
// and it withdraws them only once its housekeeping goroutine has returned, so a check still in flight cannot publish one afterwards.
func TestNATSBackend_StopWithdrawsTheConsumerGaugesAfterTheLastCheck(t *testing.T) {
	js := startNATSForTest(t)

	t.Run("a stopped worker leaves no series", func(t *testing.T) {
		r, observed := checkedReplayer(t, js, "STOPPED-GAUGES")
		rec := newGaugeRecorder()
		b, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
		gateClosed(b)
		holdOneDelivery(t, r)
		seam, _, stop := startChecking(t, b)
		observed.awaitCheck(t, "the check at start")
		// A tick the loop takes proves the pass that made the check is over.
		seam.tick(t, natsHousekeepingLoop, types.ClusterA)
		require.Equal(t, reported(1, 1000, 2, 0), rec.last(types.PriorityHigh))
		require.Equal(t, reported(0, 1000, 0, 0), rec.last(types.PriorityLow))

		stop()

		require.Equal(t, withdrawn, rec.last(types.PriorityHigh))
		require.Equal(t, withdrawn, rec.last(types.PriorityLow))
	})

	t.Run("a check in flight at Stop reports before the withdrawal", func(t *testing.T) {
		r, observed := checkedReplayer(t, js, "LATE-GAUGES")
		rec := newGaugeRecorder()
		b, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
		gateClosed(b)
		holdOneDelivery(t, r)
		seam, clock := newTickSeam(), &checkClock{}
		b.loopTicks, b.now = seam.ticks, clock.now
		stop, returned := runStart(t, b)
		observed.awaitCheck(t, "the check at start")

		// The read takes the consumer's info at once and then outlasts its context:
		// by the time it returns, the context it was given is cancelled, and a read made then would fail.
		reading, cancelled, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(released) })
		t.Cleanup(release) // registered after the join, so it runs before it
		observed.arm(func(ctx context.Context, read func() (jetstream.Consumer, error)) (jetstream.Consumer, error) {
			consumer, err := read()
			close(reading)
			<-ctx.Done()
			close(cancelled)
			<-released

			return consumer, err
		})
		// Another process changes the limit, so the read that is held reports a value no earlier check did.
		rewrite(t, js, "LATE-GAUGES", func(cfg *jetstream.ConsumerConfig) { cfg.MaxAckPending = 7 })
		clock.advance(consumerCheckInterval)
		seam.tick(t, natsHousekeepingLoop, types.ClusterA)
		awaitClosed(t, reading, "the second check never began")

		stop()
		awaitClosed(t, cancelled, "Stop did not cancel the consumer read")

		// Nothing fires when a withdrawal is not made, so this is one bounded wait:
		// a worker that withdrew before it joined the check would have cleared by now.
		select {
		case <-returned:
			t.Fatal("start returned while the consumer read was still held")
		case <-time.After(100 * time.Millisecond):
		}
		for gauge := range withdrawn {
			require.NotContains(t, rec.history(types.PriorityHigh, gauge), cleared, "%s was withdrawn before the check in flight had returned", gauge)
		}

		release()
		awaitClosed(t, returned, "start did not return after the consumer read ended")

		// The consumer whose read was held: its report, then the withdrawal.
		for gauge, call := range reported(1, 7, 2, 1) {
			calls := rec.history(types.PriorityHigh, gauge)
			require.GreaterOrEqual(t, len(calls), 2, gauge)
			require.Equal(t, []gaugeCall{call, cleared}, calls[len(calls)-2:], gauge)
		}
		// The other consumer was read with the cancelled context, so its read failed; either way it ends withdrawn.
		require.Equal(t, withdrawn, rec.last(types.PriorityLow))
	})
}

// TestNATSBackend_TwoWorkersOnOneCollectorShareTheConsumerSeries pins the behaviour
// that docs/replay-system.md ("Monitor Replay Queue Depth") tells a caller to avoid with a collector per worker.
// The series are labelled by cluster and priority, with no label for a worker,
// so two workers that report to one collector write the same series:
// the worker that stops withdraws series the other still reports, until the other's next check publishes them again.
// Nothing counts the reporters of a series; a change that does has this test to update.
func TestNATSBackend_TwoWorkersOnOneCollectorShareTheConsumerSeries(t *testing.T) {
	js := startNATSForTest(t)

	t.Run("on one replayer both report the same values", func(t *testing.T) {
		r, observed := checkedReplayer(t, js, "SHARED-SERIES")
		rec := newGaugeRecorder()
		stopping, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
		gateClosed(stopping)
		staying, _ := checkedBackend(t, r, WithWorkerMetrics(rec))
		holdOneDelivery(t, r)

		staying.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})
		observed.awaitCheck(t, "the check of the worker that stays")
		require.Equal(t, reported(1, 1000, 2, 0), rec.last(types.PriorityHigh))

		_, _, stop := startChecking(t, stopping)
		observed.awaitCheck(t, "the check of the worker that stops")
		stop()

		require.Equal(t, withdrawn, rec.last(types.PriorityHigh), "the stop of one worker withdraws the series of both")
		require.Equal(t, withdrawn, rec.last(types.PriorityLow))

		staying.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, reported(1, 1000, 2, 0), rec.last(types.PriorityHigh), "the other worker's next check publishes them again")
		require.Equal(t, reported(0, 1000, 0, 0), rec.last(types.PriorityLow))
	})

	t.Run("on two replayers the mismatch count is each one's own", func(t *testing.T) {
		const stream = "ALTERNATING-SERIES"
		rec := newGaugeRecorder()
		ours := newTestReplayer(t, js, stream, stream)
		oursBackend, _ := checkedBackend(t, ours, WithWorkerMetrics(rec))
		theirs := newTestReplayer(t, js, stream, stream, WithMaxAckPending(7))
		theirsBackend, _ := checkedBackend(t, theirs, WithWorkerMetrics(rec))
		holdOneDelivery(t, ours)
		establish(t, theirs) // written last, so its limit is the one in force

		for range 2 {
			oursBackend.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})
			require.Equal(t, reported(1, 7, 2, 1), rec.last(types.PriorityHigh))

			theirsBackend.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})
			require.Equal(t, reported(1, 7, 2, 0), rec.last(types.PriorityHigh))
		}
	})
}

// baseCollector has the methods of types.MetricsCollector and no others.
type baseCollector struct{ types.MetricsCollector }

// A worker whose collector does not take the consumer gauges reports them to this one instead.
var _ types.ReplayConsumerMetrics = metrics.NewNopMetrics()

// TestNATSBackend_ConsumerCheckReportsToTheCollectorTheWorkerHolds pins the two ends of how the check finds its collector:
// a collector without the gauge methods costs the check nothing, and one a client injects after construction receives the gauges.
func TestNATSBackend_ConsumerCheckReportsToTheCollectorTheWorkerHolds(t *testing.T) {
	js := startNATSForTest(t)
	another := func(cfg *jetstream.ConsumerConfig) { cfg.MaxDeliver = 9 }
	want := []checkLine{differs("MaxDeliver", "-1", "9")}

	t.Run("a collector without the gauge methods", func(t *testing.T) {
		r, _ := checkedReplayer(t, js, "BASE-COLLECTOR")
		b, logger := checkedBackend(t, r, WithWorkerMetrics(baseCollector{metrics.NewNopMetrics()}))
		establish(t, r)
		rewrite(t, js, "BASE-COLLECTOR", another)

		require.NotPanics(t, func() { b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{}) })

		require.Equal(t, want, logger.logged())
	})

	t.Run("a collector injected after construction", func(t *testing.T) {
		r, _ := checkedReplayer(t, js, "INJECTED-COLLECTOR")
		logger, rec := newCheckLogger(), newGaugeRecorder()
		w := NewNATSWorker(r, succeed, WithWorkerLogger(logger))
		w.SetMetrics(rec)
		b, ok := w.backend.(*natsBackend)
		require.True(t, ok)
		establish(t, r)
		rewrite(t, js, "INJECTED-COLLECTOR", another)

		b.checkConsumers(t.Context(), types.ClusterA, map[string]bool{})

		require.Equal(t, want, logger.logged())
		require.Equal(t, reported(0, 1000, 0, 1), rec.last(types.PriorityHigh))
		require.Equal(t, reported(0, 1000, 0, 0), rec.last(types.PriorityLow))
	})
}

// sliceHoldingStream hands out consumer handles of a type with a slice field, which == cannot compare,
// as a JetStream wrapper may.
type sliceHoldingStream struct{ jetstream.Stream }

func (s sliceHoldingStream) CreateOrUpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	consumer, err := s.Stream.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		return nil, err
	}

	return sliceHoldingConsumer{Consumer: consumer}, nil
}

type sliceHoldingConsumer struct {
	jetstream.Consumer
	_ []string
}

// TestNATSReplayer_ConsumerCheckComparesAHandleOfAnUncomparableType pins that the check tells a replaced handle by its cache entry
// and never compares two handles: comparing two values of a type such as sliceHoldingConsumer panics,
// and the check runs on the worker's housekeeping goroutine.
func TestNATSReplayer_ConsumerCheckComparesAHandleOfAnUncomparableType(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "UNCOMPARABLE", "UNCOMPARABLE")
	r.stream = sliceHoldingStream{Stream: r.stream}
	establish(t, r)
	name, filter := r.workerConsumer(types.ClusterA, types.PriorityHigh)

	var check consumerCheck
	var err error
	require.NotPanics(t, func() { check, err = r.checkConsumer(t.Context(), name, filter) })
	require.NoError(t, err)
	require.True(t, check.compared, "a handle the replayer still holds is compared")
	require.Empty(t, check.differing)
}
