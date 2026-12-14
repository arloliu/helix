package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/logging"
	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

func TestWorkerBackoffCalculation(t *testing.T) {
	tests := []struct {
		attempt    int
		retryDelay time.Duration
		maxDelay   time.Duration
		expected   time.Duration
	}{
		{1, 100 * time.Millisecond, 1 * time.Second, 100 * time.Millisecond},
		{2, 100 * time.Millisecond, 1 * time.Second, 200 * time.Millisecond},
		{3, 100 * time.Millisecond, 1 * time.Second, 400 * time.Millisecond},
		{4, 100 * time.Millisecond, 1 * time.Second, 800 * time.Millisecond},
		{5, 100 * time.Millisecond, 1 * time.Second, 1 * time.Second}, // Capped at max
		{10, 100 * time.Millisecond, 1 * time.Second, 1 * time.Second},
		// A cap that is no power-of-two multiple of the delay:
		// a delay of half the cap, rounded down, is still doubled, and the next is the cap.
		{2, 3 * time.Nanosecond, 7 * time.Nanosecond, 6 * time.Nanosecond},
		{3, 3 * time.Nanosecond, 7 * time.Nanosecond, 7 * time.Nanosecond},
	}

	for _, tt := range tests {
		delay := calculateBackoff(tt.attempt, tt.retryDelay, tt.maxDelay)
		assert.Equal(t, tt.expected, delay, "attempt %d", tt.attempt)
	}
}

// Validation sets no upper bound on the delays,
// so a cap near the type's limit must not let a doubling wrap past it.
func TestWorkerBackoffCalculationSaturatesNearTheDurationLimit(t *testing.T) {
	maxDelay := time.Duration(math.MaxInt64)
	tests := []struct {
		name       string
		retryDelay time.Duration
	}{
		{"1<<62", 1 << 62},
		{"1<<61", 1 << 61},
		{"3<<61", 3 << 61},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var prev time.Duration
			for attempt := 1; attempt <= 70; attempt++ {
				delay := calculateBackoff(attempt, tt.retryDelay, maxDelay)
				require.Positive(t, delay, "attempt %d", attempt)
				require.GreaterOrEqual(t, delay, prev, "attempt %d", attempt)
				prev = delay
			}
			require.Equal(t, maxDelay, prev, "the last delay is the cap")
		})
	}
}

func TestWorkerConfigOptions(t *testing.T) {
	replayer := NewMemoryReplayer(WithQueueCapacity(10))
	defer replayer.Close()

	called := false
	worker := NewMemoryWorker(replayer, nil,
		WithBatchSize(20),
		WithPollInterval(500*time.Millisecond),
		WithRetryDelay(200*time.Millisecond),
		WithMaxRetryDelay(5*time.Second),
		WithExecuteTimeout(10*time.Second),
		WithOnSuccess(func(_ types.ReplayPayload) { called = true }),
		WithOnError(func(_ types.ReplayPayload, _ error, _ int) {}),
		WithOnDrop(func(_ types.ReplayPayload, _ error) {}),
	)

	assert.Equal(t, 20, worker.config.BatchSize)
	assert.Equal(t, 500*time.Millisecond, worker.config.PollInterval)
	assert.Equal(t, 200*time.Millisecond, worker.config.RetryDelay)
	assert.Equal(t, 5*time.Second, worker.config.MaxRetryDelay)
	assert.Equal(t, 10*time.Second, worker.config.ExecuteTimeout)
	assert.NotNil(t, worker.config.OnSuccess)
	assert.NotNil(t, worker.config.OnError)
	assert.NotNil(t, worker.config.OnDrop)

	// Verify callback works
	worker.config.OnSuccess(types.ReplayPayload{})
	assert.True(t, called)
}

func TestWorkerConfigInvalidValuesAreNormalized(t *testing.T) {
	replayer := NewMemoryReplayer(WithQueueCapacity(10))
	defer replayer.Close()

	worker := NewMemoryWorker(replayer,
		func(_ context.Context, _ types.ReplayPayload) error { return nil },
		WithBatchSize(0),
		WithPollInterval(0),
		WithRetryDelay(0),
		WithMaxRetryDelay(time.Nanosecond),
		WithExecuteTimeout(0),
		WithMaxAttempts(0),
	)

	defaults := DefaultWorkerConfig()
	assert.Equal(t, defaults.BatchSize, worker.config.BatchSize)
	assert.Equal(t, defaults.PollInterval, worker.config.PollInterval)
	assert.Equal(t, defaults.RetryDelay, worker.config.RetryDelay)
	assert.Equal(t, defaults.RetryDelay, worker.config.MaxRetryDelay)
	assert.Equal(t, defaults.ExecuteTimeout, worker.config.ExecuteTimeout)
	assert.Equal(t, 1, worker.config.MaxAttempts)
}

// TestNewMemoryWorkerOverridesReplayerPriorityConfig pins that a Worker's
// HighPriorityRatio/StrictPriority become the single authority over a
// MemoryReplayer's dequeue order, even when the replayer was itself built
// with a different WithMemoryHighPriorityRatio/WithMemoryStrictPriority.
func TestNewMemoryWorkerOverridesReplayerPriorityConfig(t *testing.T) {
	replayer := NewMemoryReplayer(
		WithQueueCapacity(10),
		WithMemoryHighPriorityRatio(2),
		WithMemoryStrictPriority(true),
	)
	defer replayer.Close()

	worker := NewMemoryWorker(replayer,
		func(_ context.Context, _ types.ReplayPayload) error { return nil },
		WithHighPriorityRatio(7),
		WithStrictPriority(false),
	)

	assert.Equal(t, 7, worker.config.HighPriorityRatio)
	assert.Equal(t, 7, replayer.highPriorityRatio)
	assert.False(t, replayer.strictPriority)
}

// TestNewMemoryWorkerDefaultPriorityOverridesReplayerEvenUnset pins that the
// override in TestNewMemoryWorkerOverridesReplayerPriorityConfig applies even
// when the caller never sets WithHighPriorityRatio/WithStrictPriority: the
// Worker's defaults (10, false) still replace the replayer's own settings.
func TestNewMemoryWorkerDefaultPriorityOverridesReplayerEvenUnset(t *testing.T) {
	replayer := NewMemoryReplayer(
		WithQueueCapacity(10),
		WithMemoryHighPriorityRatio(2),
		WithMemoryStrictPriority(true),
	)
	defer replayer.Close()

	NewMemoryWorker(replayer, func(_ context.Context, _ types.ReplayPayload) error { return nil })

	defaults := DefaultWorkerConfig()
	assert.Equal(t, defaults.HighPriorityRatio, replayer.highPriorityRatio)
	assert.Equal(t, defaults.StrictPriority, replayer.strictPriority)
}

// fakeNilableMetrics satisfies types.MetricsCollector purely by embedding
// the interface, so a nil *fakeNilableMetrics is a valid (if unusable)
// value of the interface type. It is never invoked in tests that use it
// -- the point of TestWorkerConfigRejectsTypedNilOptions is that the
// nil-fallback guard must catch it before any method is ever called.
type fakeNilableMetrics struct {
	types.MetricsCollector
}

var _ types.MetricsCollector = (*fakeNilableMetrics)(nil)

// fakeNilableLogger satisfies types.Logger purely by embedding the
// interface; see fakeNilableMetrics for rationale.
type fakeNilableLogger struct {
	types.Logger
}

var _ types.Logger = (*fakeNilableLogger)(nil)

// TestWorkerConfigRejectsTypedNilOptions verifies that WithWorkerMetrics
// and WithWorkerLogger normalize a typed-nil interface value (a non-nil
// interface wrapping a nil concrete pointer, e.g. `var m *myCollector`)
// to the Nop fallback instead of storing an unusable nil-underlying
// value that would panic on first use.
func TestWorkerConfigRejectsTypedNilOptions(t *testing.T) {
	replayer := NewMemoryReplayer(WithQueueCapacity(10))
	defer replayer.Close()

	var nilMetrics *fakeNilableMetrics
	var nilLogger *fakeNilableLogger

	worker := NewMemoryWorker(replayer, nil,
		WithWorkerMetrics(nilMetrics),
		WithWorkerLogger(nilLogger),
	)

	_, isNopMetrics := worker.config.Metrics.(*metrics.NopMetrics)
	assert.True(t, isNopMetrics, "typed-nil metrics should fall back to NopMetrics, got %T", worker.config.Metrics)
	assert.False(t, worker.MetricsConfigured(), "typed-nil metrics should not count as explicitly configured")

	_, isNopLogger := worker.config.Logger.(*logging.NopLogger)
	assert.True(t, isNopLogger, "typed-nil logger should fall back to NopLogger, got %T", worker.config.Logger)
}

// TestNATSBackend_ProcessMessages_NaksWholeBatchOnShutdown verifies the
// shutdown contract: when stopCh fires mid-batch, every unprocessed
// message in the batch is Nak'd so the broker re-delivers them
// immediately rather than waiting for AckWait (default 30s) to expire.
//
// The test exercises processMessages directly with fabricated
// ReplayMessage values so we can observe ack/nak/term invocation without
// running an embedded NATS server.
func TestNATSBackend_ProcessMessages_NaksWholeBatchOnShutdown(t *testing.T) {
	const batchSize = 5

	stopCh := make(chan struct{})
	cfg := DefaultWorkerConfig()
	cfg.Metrics = metrics.NewNopMetrics()
	cfg.Logger = logging.NewNopLogger()
	cfg.ExecuteTimeout = time.Second

	// Track per-message outcomes via injected ack/nak/term funcs.
	var (
		mu          sync.Mutex
		ackCount    int
		nakedIdxs   []int
		termCount   int
		executedIdx atomic.Int32
	)

	msgs := make([]ReplayMessage, batchSize)
	for i := range batchSize {
		msgs[i] = ReplayMessage{
			Payload: types.ReplayPayload{
				TargetCluster: types.ClusterA,
				Query:         "INSERT test",
				Timestamp:     int64(i),
			},
			ackFunc: func() error {
				mu.Lock()
				ackCount++
				mu.Unlock()

				return nil
			},
			nakFunc: func() error {
				mu.Lock()
				nakedIdxs = append(nakedIdxs, i)
				mu.Unlock()

				return nil
			},
			termFunc: func() error {
				mu.Lock()
				termCount++
				mu.Unlock()

				return nil
			},
			DeliveryCount: 1,
			MaxDeliver:    5,
		}
	}

	// Execute func: succeed on the first message, then signal stop and
	// block briefly so processMessages observes stopCh on the next iteration.
	execute := func(_ context.Context, _ types.ReplayPayload) error {
		idx := executedIdx.Add(1)
		if idx == 1 {
			// Trigger shutdown after the first message acks.
			close(stopCh)
			// Brief pause to ensure the next loop iteration sees stopCh.
			time.Sleep(10 * time.Millisecond)
		}

		return nil
	}

	b := &natsBackend{
		config:  &cfg,
		execute: execute,
		stopCh:  stopCh,
	}

	b.processMessages(t.Context(), msgs, false)

	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, 1, ackCount, "exactly one message processed and ack'd before shutdown")
	assert.Equal(t, 0, termCount, "no terms — no last-attempt drops")
	require.Len(t, nakedIdxs, batchSize-1,
		"every unprocessed message in the batch must be Nak'd; tail messages can no longer rely on AckWait timeout")
	assert.Equal(t, []int{1, 2, 3, 4}, nakedIdxs,
		"Nak must hit the contiguous tail starting at the message that observed stopCh")
}

// TestNATSBackend_StopCancelsInFlightExecute proves Stop does not wait for
// an attempt that only honours its context: the attempt is cancelled, and
// the interrupted message is NAK'd for redelivery like the rest of a batch
// cut short by shutdown, neither charged a failure nor terminated.
func TestNATSBackend_StopCancelsInFlightExecute(t *testing.T) {
	settlements := make(chan testEvent, 4)
	consumer := &fakeFetchConsumer{batches: []jetstream.MessageBatch{
		fakeBatchWithTrackedMessages(t, 1, nil, settlements),
	}}
	replayer := newReplayerWithFakeConsumer("helix-worker-high-A", consumer)

	cfg := newTestNATSBackendConfig()
	cfg.ExecuteTimeout = 5 * time.Second // well past the bound Stop is held to below
	cfg.Classifier = DefaultReplayClassifier
	var failures atomic.Int32
	cfg.OnError = func(types.ReplayPayload, error, int) { failures.Add(1) }

	entered := make(chan struct{})
	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	b := &natsBackend{
		replayer: replayer,
		config:   &cfg,
		execute: func(ctx context.Context, _ types.ReplayPayload) error {
			close(entered)
			<-ctx.Done()

			return ctx.Err()
		},
		stopCh:      stopCh,
		wg:          &wg,
		deadLetters: make(map[uint64]int),
		backoffWait: func(time.Duration) <-chan time.Time { return nil }, // never fires; the test stops the worker
	}
	h := startWorker(t, b, stopCh, &wg, make(chan testEvent, 1))
	select {
	case <-entered:
	case <-time.After(eventTimeout):
		t.Fatal("the worker never executed the fetched message")
	}
	h.stop(t) // fails when Stop is held by the attempt

	require.Equal(t, "nak", recvEvent(t, settlements, "settlement of the interrupted message").kind,
		"the interrupted message is returned for redelivery")
	require.Empty(t, settlements, "and settled exactly once")
	require.Zero(t, failures.Load(), "an attempt Stop cancelled is not a failed attempt")
}

// deafStream parks Info until released and ignores its context, like a call that cannot be cancelled.
type deafStream struct {
	consumerlessStream
	entered chan struct{}
	release chan struct{}
}

func (s *deafStream) Info(context.Context, ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	close(s.entered)
	<-s.release

	return nil, errors.New("released")
}

// gatedDepthReader returns a backend whose only work is the depth read on stream:
// its gate is closed, so the fetch loop waits at the gate until the worker is stopped,
// and no tick is sent, so the read at start is the only one.
func gatedDepthReader(stream jetstream.Stream) *natsBackend {
	cfg := newTestNATSBackendConfig()
	WithClusterGate(func(types.ClusterID) bool { return false })(&cfg)

	return &natsBackend{
		replayer:    &NATSReplayer{stream: stream, config: NATSReplayerConfig{SubjectPrefix: DefaultNATSReplayerConfig().SubjectPrefix}},
		config:      &cfg,
		backoffWait: func(time.Duration) <-chan time.Time { return nil }, // never fires; the test stops the worker
		loopTicks:   newTickSeam().ticks,
	}
}

// closeGateAfterTheFetch opens the cluster gate for the check before the first fetch and closes it from then on,
// so the worker holds the batch it fetched behind the gate until it is stopped.
// The returned channel closes once the worker is waiting at the gate.
func closeGateAfterTheFetch(b *natsBackend) <-chan struct{} {
	var gateCalls atomic.Int32
	WithClusterGate(func(types.ClusterID) bool { return gateCalls.Add(1) == 1 })(b.config)

	// The fetch returns messages, so the first wait the worker asks for is the hold's own.
	held := make(chan struct{})
	var first sync.Once
	b.backoffWait = func(time.Duration) <-chan time.Time {
		first.Do(func() { close(held) })

		return nil // never fires; the test stops the worker
	}

	return held
}

// TestNATSBackend_StopCancelsADepthReadInFlightAndStartJoinsIt proves both halves of how start ends a depth read:
// Stop cancels the read through its context, so a server that stops answering does not hold Stop for the read's timeout,
// and start does not return while the goroutine that reads is still running.
func TestNATSBackend_StopCancelsADepthReadInFlightAndStartJoinsIt(t *testing.T) {
	t.Run("a read that ends with its context", func(t *testing.T) {
		stream := &parkedStream{entered: make(chan struct{})}
		stop, returned := runStart(t, gatedDepthReader(stream))
		awaitClosed(t, stream.entered, "the depth read never began")

		stop()

		awaitClosed(t, returned, "Stop waited for the parked depth read instead of cancelling it")
	})

	t.Run("a read that ignores its context until released", func(t *testing.T) {
		stream := &deafStream{entered: make(chan struct{}), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(stream.release) })
		stop, returned := runStart(t, gatedDepthReader(stream))
		t.Cleanup(release) // registered after the join, so it runs before it
		awaitClosed(t, stream.entered, "the depth read never began")

		stop()

		select {
		case <-returned:
			t.Fatal("start returned while the goroutine it launched was still in the depth read")
		case <-time.After(100 * time.Millisecond):
		}
		release()
		awaitClosed(t, returned, "start did not return after the depth read ended")
	})
}

// parkedFetchConsumer parks Fetch until released and then fails it.
type parkedFetchConsumer struct {
	jetstream.Consumer
	entered chan struct{}
	release chan struct{}
}

func (c *parkedFetchConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	close(c.entered)
	<-c.release

	return nil, errors.New("the fetch failed")
}

// TestNATSBackend_FetchThatFailsDuringStopIsNotADequeueFailure proves a fetch that fails after Stop logs no error.
// The fetch is released only after the stop channel has closed,
// so the stop can be seen when the fetch returns, whether or not the stop context has been cancelled by then.
func TestNATSBackend_FetchThatFailsDuringStopIsNotADequeueFailure(t *testing.T) {
	consumer := &parkedFetchConsumer{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(consumer.release) })
	logger := &recordingWorkerLogger{}
	cfg := newTestNATSBackendConfig()
	cfg.Logger = logger
	b := &natsBackend{
		replayer:    newReplayerWithFakeConsumer(workerConsumerName("high", types.ClusterA), consumer),
		config:      &cfg,
		backoffWait: func(time.Duration) <-chan time.Time { return nil }, // never fires; the test stops the worker
	}
	stop, returned := runStart(t, b)
	t.Cleanup(release) // registered after the join, so it runs before it

	awaitClosed(t, consumer.entered, "the fetch never began")
	stop()
	release()

	awaitClosed(t, returned, "start must return once the fetch has ended")
	require.Zero(t, logger.errorCount.Load(), "a fetch that fails while the worker stops is not a dequeue failure")
}

// TestNATSBackend_ReadsDepthWhileTheFetchLoopIsBusy proves the depth gauge does not freeze behind the fetch loop:
// while that loop is kept busy by its first batch, the depth is still read on every tick.
func TestNATSBackend_ReadsDepthWhileTheFetchLoopIsBusy(t *testing.T) {
	tests := []struct {
		name string
		// occupy keeps the fetch loop busy with its first batch.
		// busy closes once the loop is there, and release lets it go.
		occupy func(b *natsBackend) (busy <-chan struct{}, release func())
	}{
		{
			name: "a fetched batch is held behind a gate that closed after the fetch",
			occupy: func(b *natsBackend) (<-chan struct{}, func()) {
				return closeGateAfterTheFetch(b), func() {}
			},
		},
		{
			name: "one attempt blocks",
			occupy: func(b *natsBackend) (<-chan struct{}, func()) {
				entered, blocked := make(chan struct{}), make(chan struct{})
				var first sync.Once
				b.execute = func(context.Context, types.ReplayPayload) error {
					first.Do(func() {
						close(entered)
						<-blocked
					})

					return nil
				}

				return entered, sync.OnceFunc(func() { close(blocked) })
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			consumer := &fakeFetchConsumer{batches: []jetstream.MessageBatch{fakeBatchWithMessagesAndError(t, 3, nil)}}
			replayer := newReplayerWithFakeConsumers(map[string]jetstream.Consumer{
				workerConsumerName("high", types.ClusterA): consumer,
				workerConsumerName("low", types.ClusterA):  consumer,
			})
			replayer.stream = &backlogStream{msgs: 3}
			replayer.config.SubjectPrefix = DefaultNATSReplayerConfig().SubjectPrefix

			gauge := newDepthGauge()
			cfg := newTestNATSBackendConfig()
			cfg.Metrics = gauge
			seam := newTickSeam()
			b := &natsBackend{
				replayer:    replayer,
				config:      &cfg,
				execute:     func(context.Context, types.ReplayPayload) error { return nil },
				backoffWait: func(time.Duration) <-chan time.Time { return nil }, // never fires; the test stops the worker
				loopTicks:   seam.ticks,
			}
			busy, release := tt.occupy(b)
			stop, returned := runStart(t, b)
			t.Cleanup(release) // registered after the join, so it runs before it

			// The read at start is taken first, so it is not counted as a read while the loop is busy.
			require.Equal(t, 3, gauge.next(t, "the depth read at start"))
			awaitClosed(t, busy, "the fetch loop never became busy")

			for range 2 {
				seam.tick(t, natsHousekeepingLoop, types.ClusterA)
				require.Equal(t, 3, gauge.next(t, "a depth read while the fetch loop is busy"))
			}

			release()
			stop()
			awaitClosed(t, returned, "start must return once the worker is stopped")
			require.Empty(t, gauge.reported, "one read at start, one for each tick, and no other")
			require.Equal(t, depthRefreshInterval, seam.intervalOf(natsHousekeepingLoop, types.ClusterA),
				"the loop asks for the depth refresh interval")
		})
	}
}

// TestNATSBackend_FailedDepthReadReportsNothingAndTheLoopCarriesOn proves a depth read that fails is not the last one:
// it reports nothing, and the next tick reads again.
func TestNATSBackend_FailedDepthReadReportsNothingAndTheLoopCarriesOn(t *testing.T) {
	gauge := newDepthGauge()
	logger := &recordingWorkerLogger{}
	seam := newTickSeam()
	b := gatedDepthReader(&backlogStream{msgs: 5, failures: 1})
	b.config.Metrics = gauge
	b.config.Logger = logger
	b.loopTicks = seam.ticks
	stop, returned := runStart(t, b)

	// The loop takes a tick only between passes, so the read at start has failed by the time this one is accepted.
	seam.tick(t, natsHousekeepingLoop, types.ClusterA)
	require.Equal(t, 5, gauge.next(t, "the depth read after the failed one"))

	stop()
	awaitClosed(t, returned, "start must return once the worker is stopped")
	require.Empty(t, gauge.reported, "the failed read reported nothing")
	require.Len(t, logger.matching("debug", "failed to read replay backlog depth"), 1, "and it was logged once")
}

// TestNATSBackend_ProcessMessages_NakErrorsAreNonBlocking verifies that an
// error from one Nak does not prevent the rest of the batch from being
// Nak'd. Each message's ack/nak is independent.
func TestNATSBackend_ProcessMessages_NakErrorsAreNonBlocking(t *testing.T) {
	stopCh := make(chan struct{})
	close(stopCh) // already stopped

	cfg := DefaultWorkerConfig()
	cfg.Metrics = metrics.NewNopMetrics()
	cfg.Logger = logging.NewNopLogger()

	var nakedCount atomic.Int32
	mkMsg := func(failNak bool) ReplayMessage {
		return ReplayMessage{
			Payload: types.ReplayPayload{TargetCluster: types.ClusterA},
			nakFunc: func() error {
				nakedCount.Add(1)
				if failNak {
					return errors.New("nak failed")
				}

				return nil
			},
			ackFunc:  func() error { return nil },
			termFunc: func() error { return nil },
		}
	}

	msgs := []ReplayMessage{mkMsg(true), mkMsg(false), mkMsg(true)}

	b := &natsBackend{
		config:  &cfg,
		execute: func(_ context.Context, _ types.ReplayPayload) error { return nil },
		stopCh:  stopCh,
	}
	b.processMessages(t.Context(), msgs, false)

	assert.Equal(t, int32(3), nakedCount.Load(),
		"every message in the batch must have its Nak attempted, errors don't abort the loop")
}

func TestNATSBackend_ProcessMessages_AckFailureIsReportedAsError(t *testing.T) {
	logger := &recordingWorkerLogger{}
	cfg := DefaultWorkerConfig()
	cfg.Metrics = metrics.NewNopMetrics()
	cfg.Logger = logger

	var success atomic.Int32
	var errorCount atomic.Int32
	cfg.OnSuccess = func(_ types.ReplayPayload) { success.Add(1) }
	cfg.OnError = func(_ types.ReplayPayload, err error, _ int) {
		if errors.Is(err, errAckFailed) {
			errorCount.Add(1)
		}
	}

	msg := ReplayMessage{
		Payload: types.ReplayPayload{TargetCluster: types.ClusterA},
		ackFunc: func() error {
			return errAckFailed
		},
		DeliveryCount: 1,
		MaxDeliver:    5,
	}

	b := &natsBackend{
		config:  &cfg,
		execute: func(_ context.Context, _ types.ReplayPayload) error { return nil },
		stopCh:  make(chan struct{}),
	}
	b.processMessages(t.Context(), []ReplayMessage{msg}, false)

	assert.Equal(t, int32(0), success.Load(), "ack failure makes broker state uncertain; do not report success")
	assert.Equal(t, int32(1), errorCount.Load())
	assert.Equal(t, int32(1), logger.errorCount.Load())
}

// streamCounter records the optional stream metrics.
type streamCounter struct {
	metrics.NopMetrics
	corrupt, termFailed, evicted atomic.Int32
}

func (s *streamCounter) IncReplayCorrupt(types.ClusterID)    { s.corrupt.Add(1) }
func (s *streamCounter) IncReplayTermFailed(types.ClusterID) { s.termFailed.Add(1) }
func (s *streamCounter) AddReplayEvicted(n int)              { s.evicted.Add(int32(n)) }

// Under the bounded policy the last permitted delivery is a loss whether or not the Term is sent,
// so the drop is recorded and the Term that could not be sent is counted.
func TestNATSBackend_ProcessMessages_TermFailureOnLastDeliveryStillReportsDrop(t *testing.T) {
	logger := &recordingWorkerLogger{}
	sc := &streamCounter{}
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = sc
	cfg.Logger = logger

	var dropped atomic.Int32
	cfg.OnDrop = func(_ types.ReplayPayload, _ error) { dropped.Add(1) }

	msg := ReplayMessage{
		Payload: types.ReplayPayload{TargetCluster: types.ClusterA},
		termFunc: func() error {
			return errors.New("term failed")
		},
		DeliveryCount: 5,
		MaxDeliver:    5,
	}

	b := &natsBackend{
		config:  &cfg,
		execute: func(_ context.Context, _ types.ReplayPayload) error { return errors.New("execute failed") },
		stopCh:  make(chan struct{}),
	}
	b.processMessages(t.Context(), []ReplayMessage{msg}, false)

	assert.Equal(t, int32(1), dropped.Load(), "the server will not deliver the message again, so it is lost")
	assert.Equal(t, int32(1), sc.termFailed.Load())
	assert.Equal(t, int32(2), logger.errorCount.Load(), "the unsent Term and the drop are both logged")
}

// Under the retained policy a Term that could not be sent brings the message back,
// so only the failure is counted and no drop is recorded.
func TestNATSBackend_SettleRetained_TermFailureRecordsNoDrop(t *testing.T) {
	sc := &streamCounter{}
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = sc
	cfg.MaxAttempts = 1
	cfg.Classifier = func(error) ReplayDisposition { return DispositionDeadLetter }
	var dropped atomic.Int32
	cfg.OnDrop = func(_ types.ReplayPayload, _ error) { dropped.Add(1) }

	b := &natsBackend{
		config:      &cfg,
		stopCh:      make(chan struct{}),
		deadLetters: map[uint64]int{},
	}
	msg := ReplayMessage{
		Payload:        types.ReplayPayload{TargetCluster: types.ClusterA},
		termFunc:       func() error { return errors.New("term failed") },
		DeliveryCount:  1,
		StreamSequence: 7,
	}
	b.settleRetained(msg, errors.New("poison"))

	assert.Zero(t, dropped.Load(), "the message is redelivered, so it is not a drop yet")
	assert.Equal(t, int32(1), sc.termFailed.Load())
}

func TestNATSReplayer_HandleCorrupt_ReportsToTheObserverAndTheCallback(t *testing.T) {
	var gotCluster types.ClusterID
	var gotSeq uint64
	var gotDecodeErr, gotTermErr, callbackErr error
	n := &NATSReplayer{config: NATSReplayerConfig{OnCorruptMessage: func(err error) { callbackErr = err }}}
	n.setCorruptObserver(func(cluster types.ClusterID, seq uint64, decodeErr, termErr error) {
		gotCluster, gotSeq, gotDecodeErr, gotTermErr = cluster, seq, decodeErr, termErr
	})

	decodeErr := errors.New("bad bytes")
	n.handleCorrupt(types.ClusterB, 42, &fakeMsg{}, decodeErr)
	assert.Equal(t, types.ClusterB, gotCluster)
	assert.Equal(t, uint64(42), gotSeq)
	assert.Equal(t, decodeErr, gotDecodeErr)
	assert.NoError(t, gotTermErr)
	assert.Equal(t, decodeErr, callbackErr, "a sent Term leaves the decode error alone")

	n.handleCorrupt(types.ClusterA, 43, &fakeMsg{termErr: errors.New("term not sent")}, decodeErr)
	assert.Error(t, gotTermErr, "the Term error reaches the observer")
	assert.ErrorIs(t, callbackErr, decodeErr)
	assert.Contains(t, callbackErr.Error(), "term not sent", "and the callback sees both errors")
}

// Building a worker installs it as the replayer's decode observer, so a
// message terminated at decode is counted on the worker's collector.
func TestNATSWorker_ConstructionInstallsTheCorruptObserver(t *testing.T) {
	n := &NATSReplayer{}
	sc := &streamCounter{}
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = sc
	_ = newNATSWorkerWithConfig(cfg, n, func(context.Context, types.ReplayPayload) error { return nil }, nil)

	n.handleCorrupt(types.ClusterA, 1, &fakeMsg{termErr: errors.New("term not sent")}, errors.New("bad bytes"))
	assert.Equal(t, int32(1), sc.corrupt.Load())
	assert.Equal(t, int32(1), sc.termFailed.Load())
}

// TestNATSWorker_CorruptDeliveryWhoseTermFailsIsReportedPerDelivery shows
// that a delivery that does not decode is counted and reported whether or not its Term could be sent,
// so a message that comes back is counted and reported again.
func TestNATSWorker_CorruptDeliveryWhoseTermFailsIsReportedPerDelivery(t *testing.T) {
	var callbacks int
	n := &NATSReplayer{config: NATSReplayerConfig{OnCorruptMessage: func(error) { callbacks++ }}}
	sc := &streamCounter{}
	cfg := newTestNATSBackendConfig()
	cfg.Metrics = sc
	_ = newNATSWorkerWithConfig(cfg, n, func(context.Context, types.ReplayPayload) error { return nil }, nil)
	deliver := func() {
		n.handleCorrupt(types.ClusterA, 9, &fakeMsg{termErr: errors.New("term not sent")}, errors.New("bad bytes"))
	}

	deliver()
	assert.Equal(t, int32(1), sc.corrupt.Load(), "the delivery is counted")
	assert.Equal(t, 1, callbacks, "and reported")
	assert.Equal(t, int32(1), sc.termFailed.Load(), "and so is the Term that could not be sent")

	deliver()
	assert.Equal(t, int32(2), sc.corrupt.Load(), "delivered again, the message is counted again")
	assert.Equal(t, 2, callbacks, "and reported again")
	assert.Equal(t, int32(2), sc.termFailed.Load())
}

var errAckFailed = errors.New("ack failed")

// recordingWorkerLogger counts the Error lines a worker logs and keeps every line it is given.
type recordingWorkerLogger struct {
	errorCount atomic.Int32

	mu    sync.Mutex
	lines []string // "<level> <message> <keys and values>", in the order logged
}

func (l *recordingWorkerLogger) record(level, msg string, kv []any) {
	l.mu.Lock()
	l.lines = append(l.lines, level+" "+msg+" "+fmt.Sprint(kv...))
	l.mu.Unlock()
}

// matching returns the lines logged at level whose text contains substr.
func (l *recordingWorkerLogger) matching(level, substr string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var out []string
	for _, line := range l.lines {
		if strings.HasPrefix(line, level+" ") && strings.Contains(line, substr) {
			out = append(out, line)
		}
	}

	return out
}

func (l *recordingWorkerLogger) Debug(msg string, kv ...any) { l.record("debug", msg, kv) }

func (l *recordingWorkerLogger) Info(msg string, kv ...any) { l.record("info", msg, kv) }

func (l *recordingWorkerLogger) Warn(msg string, kv ...any) { l.record("warn", msg, kv) }

func (l *recordingWorkerLogger) Error(msg string, kv ...any) {
	l.errorCount.Add(1)
	l.record("error", msg, kv)
}

func (l *recordingWorkerLogger) Fatal(msg string, kv ...any) { l.record("fatal", msg, kv) }

// TestNATSWorker_WarnsOnceWhenAckWaitIsShortForAWorker proves the warning a worker logs when it is built:
// one line that names WithAckWait, from either constructor,
// when the replayer's AckWait leaves little room before a fetched message is first marked in progress,
// and nothing for a value at the recommendation or unset.
func TestNATSWorker_WarnsOnceWhenAckWaitIsShortForAWorker(t *testing.T) {
	// A struct literal, because NewNATSReplayer refuses an AckWait and a request limit of zero.
	replayerWith := func(ackWait time.Duration, limit int) *NATSReplayer {
		replayer := newReplayerWithFakeConsumers(nil)
		replayer.config.AckWait = ackWait
		replayer.config.MaxRequestBatch = limit
		replayer.stream = &infoStream{} // never read: no worker is started

		return replayer
	}
	execute := func(context.Context, types.ReplayPayload) error { return nil }
	unchecked := func(r *NATSReplayer, opts ...WorkerOption) *Worker { return NewNATSWorker(r, execute, opts...) }
	checked := func(r *NATSReplayer, opts ...WorkerOption) *Worker {
		worker, err := NewNATSWorkerChecked(r, execute, opts...)
		require.NoError(t, err)

		return worker
	}

	tests := []struct {
		name      string
		build     func(r *NATSReplayer, opts ...WorkerOption) *Worker
		replayer  *NATSReplayer
		batchSize int
		// wantAckWait and wantBatchSize are the warnings expected that name each option; no other warning is logged.
		wantAckWait, wantBatchSize int
	}{
		{name: "one second", build: unchecked, replayer: replayerWith(time.Second, 0), batchSize: 100, wantAckWait: 1},
		{name: "one nanosecond", build: unchecked, replayer: replayerWith(time.Nanosecond, 0), batchSize: 100, wantAckWait: 1},
		{name: "two nanoseconds", build: unchecked, replayer: replayerWith(2*time.Nanosecond, 0), batchSize: 100, wantAckWait: 1},
		{name: "just under the recommendation", build: unchecked, replayer: replayerWith(2*time.Second-1, 0), batchSize: 100, wantAckWait: 1},
		{name: "at the recommendation", build: unchecked, replayer: replayerWith(2*time.Second, 0), batchSize: 100},
		{name: "unset", build: unchecked, replayer: replayerWith(0, 0), batchSize: 100},
		{name: "a nil replayer", build: unchecked, replayer: nil, batchSize: 100},
		{
			name:  "a batch size above the request limit as well",
			build: unchecked, replayer: replayerWith(time.Second, 10), batchSize: 50,
			wantAckWait: 1, wantBatchSize: 1,
		},
		{name: "the checked constructor", build: checked, replayer: replayerWith(time.Second, 0), batchSize: 100, wantAckWait: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := &recordingWorkerLogger{}

			worker := tt.build(tt.replayer, WithBatchSize(tt.batchSize), WithWorkerLogger(logger))

			require.NotNil(t, worker)
			require.Len(t, logger.matching("warn", "WithAckWait"), tt.wantAckWait)
			require.Len(t, logger.matching("warn", "WithBatchSize"), tt.wantBatchSize)
			require.Len(t, logger.matching("warn", ""), tt.wantAckWait+tt.wantBatchSize, "no other warning is logged")
		})
	}
}
