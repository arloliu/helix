package replay

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/internal/typeutil"
	"github.com/arloliu/helix/types"
)

// ExecuteFunc is a function that executes a replay payload against a target cluster.
// It receives the payload and should execute the query against the appropriate cluster.
// Returns nil on success, error on failure.
//
// The worker calls it synchronously on one of its own goroutines,
// so it must not call [Worker.Stop] (see there).
type ExecuteFunc func(ctx context.Context, payload types.ReplayPayload) error

// WorkerConfig configures the replay worker.
type WorkerConfig struct {
	// BatchSize is the number of messages to fetch per dequeue operation.
	// A NATS worker asks for at most the replayer's MaxRequestBatch per fetch, whatever this is set to;
	// see [WithBatchSize].
	// Default: 100
	BatchSize int

	// PollInterval is how long a worker waits before it looks again:
	// after it found nothing to replay, and between two checks of a closed cluster gate.
	// A NATS worker has found nothing once a fetch on each priority queue has come back empty,
	// each of which the server held for 250ms before ending it;
	// it also waits PollInterval after a fetch that failed.
	// Default: 100ms
	PollInterval time.Duration

	// RetryDelay is the initial delay before retrying a failed replay.
	// The delay doubles after every failed attempt, without jitter, up to
	// MaxRetryDelay.
	// Default: 100ms
	RetryDelay time.Duration

	// MaxRetryDelay is the maximum delay between retries.
	// Default: 30 seconds
	MaxRetryDelay time.Duration

	// ExecuteTimeout is the timeout for each replay execution.
	// Default: 30 seconds
	ExecuteTimeout time.Duration

	// MaxAttempts caps the number of in-line retries for a single payload
	// in the memory backend. After MaxAttempts failures, the payload is
	// dropped and OnDrop is invoked with the final error.
	//
	// Under RetryWhileRetained it is the poison budget on both backends:
	// only attempts the classifier marks DispositionDeadLetter count toward
	// it.
	//
	// Under RetryBounded the NATS backend uses NATSReplayerConfig.MaxDeliver
	// instead and ignores this setting.
	//
	// Values <= 0 are treated as 1 (no retry beyond the initial attempt).
	// Default: 5
	MaxAttempts int

	// RetryPolicy selects how failed attempts are budgeted.
	// See ReplayRetryPolicy.
	// Default: RetryWhileRetained
	RetryPolicy ReplayRetryPolicy

	// RetryWindow bounds how long the memory backend keeps retrying a
	// payload under RetryWhileRetained, measured from its first attempt.
	// The NATS backend is bounded by the stream MaxAge instead.
	// Default: 24 hours
	RetryWindow time.Duration

	// Classifier maps an execution error to a ReplayDisposition under
	// RetryWhileRetained.
	// Default: DefaultReplayClassifier
	Classifier ReplayClassifier

	// HighPriorityRatio controls the ratio of high-priority to low-priority
	// processing. The exact unit depends on the backend:
	//
	//   - Memory backend: per-message ratio. For every N high-priority
	//     messages dequeued, 1 low-priority message is dequeued.
	//   - NATS backend: per-batch ratio. For every N high-priority batches
	//     fetched, 1 low-priority batch is fetched. With BatchSize=100 and
	//     ratio=10, this is roughly 1000 high messages : 100 low messages
	//     per scheduling cycle.
	//
	// This prevents low-priority starvation while ensuring high-priority
	// messages are preferred.
	// Set to 0 for equal priority processing (1:1).
	// Default: 10
	//
	// [NewMemoryWorker] and [NewMemoryWorkerChecked] apply this value to the
	// [MemoryReplayer] they wrap, overriding any [WithMemoryHighPriorityRatio]
	// the replayer was itself built with.
	HighPriorityRatio int

	// StrictPriority when true, drains all high-priority messages before processing any
	// low-priority messages.
	// This provides absolute priority but may cause low-priority
	// starvation under continuous high-priority load.
	// When false (default), uses HighPriorityRatio for fair scheduling.
	// Default: false
	//
	// [NewMemoryWorker] and [NewMemoryWorkerChecked] apply this value to the
	// [MemoryReplayer] they wrap, overriding any [WithMemoryStrictPriority]
	// the replayer was itself built with.
	StrictPriority bool

	// Metrics is the metrics collector for recording replay statistics.
	// If nil, no metrics are recorded.
	Metrics types.MetricsCollector

	// backlog is Metrics narrowed to the optional backlog interface, or a
	// no-op collector when Metrics does not implement it.
	// stream and consumer are the same for their interfaces.
	backlog  types.ReplayBacklogMetrics
	stream   types.ReplayStreamMetrics
	consumer types.ReplayConsumerMetrics

	// metricsExplicit is true once WithWorkerMetrics or SetMetrics has set a collector.
	// Used by [Worker.MetricsConfigured] so a parent (e.g. the
	// helix CQLClient) can detect "user did NOT pass WithWorkerMetrics"
	// and inject its own MetricsCollector to keep client+worker
	// instrumentation unified.
	metricsExplicit bool

	// Logger is the structured logger for replay worker events.
	// If nil, no logs are emitted.
	Logger types.Logger

	// ClusterNames holds custom display names for clusters in log messages.
	// Defaults to "A" and "B".
	ClusterNames types.ClusterNames

	// OnSuccess is called after a successful replay (optional).
	OnSuccess func(payload types.ReplayPayload)

	// OnError is called after a failed replay attempt (optional).
	// The error and attempt number are provided.
	OnError func(payload types.ReplayPayload, err error, attempt int)

	// OnDrop is called for each drop the worker reports, when it gives up on a payload (optional).
	// Both backends invoke it; the reason is reported through
	// the optional types.ReplayBacklogMetrics interface and the worker log.
	// The memory worker reports each payload once; on the NATS worker see [WithOnDrop].
	// The stream evicting a NATS message on its own (MaxAge expiry, or a stream limit with DiscardOld)
	// calls nothing here; watch JetStream's stream and consumer metrics for it.
	// A delivery of such a message that the worker already holds is settled like any other and can still be reported.
	OnDrop func(payload types.ReplayPayload, err error)

	// ClusterGate answers whether replay to a cluster may execute now; nil
	// permits every cluster. Set via [WithClusterGate].
	ClusterGate func(cluster types.ClusterID) bool

	// EvictionWatch starts the NATS worker's eviction watch. Set via
	// [WithEvictionWatch]; ignored by the memory worker.
	EvictionWatch bool
}

// DefaultWorkerConfig returns the default worker configuration.
func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		BatchSize:         100,
		PollInterval:      100 * time.Millisecond,
		RetryDelay:        100 * time.Millisecond,
		MaxRetryDelay:     30 * time.Second,
		ExecuteTimeout:    30 * time.Second,
		MaxAttempts:       5,
		RetryPolicy:       RetryWhileRetained,
		RetryWindow:       defaultRetryWindow,
		HighPriorityRatio: 10,
		StrictPriority:    false,
		ClusterNames:      types.DefaultClusterNames(),
	}
}

// WorkerOption configures a Worker.
type WorkerOption func(*WorkerConfig)

// WithBatchSize sets the batch size for dequeue operations.
//
// On a NATS worker the batch size must not exceed the replayer's [WithMaxRequestBatch],
// because the server refuses a pull that asks for more.
// [NewNATSWorkerChecked] rejects a larger batch size.
// [NewNATSWorker] logs a warning through the worker's logger when it is built,
// and each of its fetches asks for the limit instead.
// Both apply to the default batch size of 100 as well, when the replayer's limit is lower.
func WithBatchSize(n int) WorkerOption {
	return func(c *WorkerConfig) {
		c.BatchSize = n
	}
}

// WithPollInterval sets how long a worker waits before it looks again after it found nothing to replay;
// see [WorkerConfig.PollInterval].
func WithPollInterval(d time.Duration) WorkerOption {
	return func(c *WorkerConfig) {
		c.PollInterval = d
	}
}

// WithRetryDelay sets the initial retry delay.
func WithRetryDelay(d time.Duration) WorkerOption {
	return func(c *WorkerConfig) {
		c.RetryDelay = d
	}
}

// WithMaxRetryDelay sets the maximum retry delay.
//
// On a NATS worker under [RetryWhileRetained] it also caps the redelivery schedule, the BackOff setting,
// that the replayer writes to its consumers.
// Every process on the stream shares those consumers, and the schedule in force is the one written last,
// so every such worker on a stream must set the same value.
// Two such workers built on one replayer do not each get a schedule: the replayer writes that of the worker built last.
// A NATS worker logs an Error line when a consumer it has written holds another schedule.
// That check only reports, in the log and through [types.ReplayConsumerMetrics]; it changes nothing on the server.
func WithMaxRetryDelay(d time.Duration) WorkerOption {
	return func(c *WorkerConfig) {
		c.MaxRetryDelay = d
	}
}

// WithExecuteTimeout sets the execution timeout per replay.
// It is the outer bound: a worker built on the client's DefaultExecuteFunc
// bounds each attempt by helix.WithClusterWriteTimeout as well, when that
// option is set.
//
// The timeout ends the attempt's context;
// it bounds an [ExecuteFunc] that honours its context.
// The worker calls the executor synchronously and does not abandon it,
// so an executor that ignores its context holds [Worker.Stop] until it returns,
// however long that takes.
func WithExecuteTimeout(d time.Duration) WorkerOption {
	return func(c *WorkerConfig) {
		c.ExecuteTimeout = d
	}
}

// WithMaxAttempts sets the maximum number of attempts for a single payload
// in the memory backend before it is dropped via OnDrop.
// Under [RetryWhileRetained] it is the poison budget on both backends: only
// attempts the classifier marks [DispositionDeadLetter] count toward it.
//
// Under [RetryBounded] the NATS backend uses MaxDeliver on the consumer
// instead.
// Values <= 0 are treated as 1 (no retry beyond the initial attempt).
func WithMaxAttempts(n int) WorkerOption {
	return func(c *WorkerConfig) {
		c.MaxAttempts = n
	}
}

// WithHighPriorityRatio sets the ratio of high-priority to low-priority processing.
//
// For every N high-priority batches processed, 1 low-priority batch is processed.
// This prevents low-priority starvation while ensuring high-priority messages are preferred.
// Set to 0 for equal priority processing (1:1 ratio).
// Default: 10 (10:1 ratio)
//
// Parameters:
//   - n: Number of high-priority batches to process before 1 low-priority batch
//
// Returns:
//   - WorkerOption: Configuration option
func WithHighPriorityRatio(n int) WorkerOption {
	return func(c *WorkerConfig) {
		c.HighPriorityRatio = n
	}
}

// WithStrictPriority enables strict priority mode.
//
// When enabled, all high-priority messages are drained before processing any
// low-priority messages. This provides absolute priority but may cause low-priority
// starvation under continuous high-priority load.
//
// When disabled (default), uses HighPriorityRatio for fair scheduling.
//
// Parameters:
//   - strict: true to enable strict priority mode
//
// Returns:
//   - WorkerOption: Configuration option
func WithStrictPriority(strict bool) WorkerOption {
	return func(c *WorkerConfig) {
		c.StrictPriority = strict
	}
}

// WithOnSuccess sets the success callback,
// invoked synchronously on a worker goroutine after a successful replay.
// It must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
func WithOnSuccess(fn func(types.ReplayPayload)) WorkerOption {
	return func(c *WorkerConfig) {
		c.OnSuccess = fn
	}
}

// WithOnError sets the error callback,
// invoked synchronously on a worker goroutine after a failed attempt with the payload, the error, and the attempt number.
// It must not call [Worker.Stop] or the owning client's Close:
// both wait for the goroutine that invoked it and would deadlock (see [Worker.Stop]).
func WithOnError(fn func(types.ReplayPayload, error, int)) WorkerOption {
	return func(c *WorkerConfig) {
		c.OnError = fn
	}
}

// WithEvictionWatch makes a NATS worker poll the stream state once a second
// and report the messages the stream removed without this process
// acknowledging them (MaxAge expiry, DiscardOld under a limit, a purge):
// [types.ReplayStreamMetrics.AddReplayEvicted], one
// [types.EventReplayEvicted] event per poll that saw removals, and a Warn
// line.
//
// The count is best effort and a signal to investigate, not a loss total:
// the watch assumes this process runs the only workers on the stream
// (another process's acknowledgements count as removals it did not make),
// and an acknowledgement the server applies just before a poll and the
// worker counts just after it is reported once and offset in the next
// interval.
// The count can be low as well:
// the watch subtracts every acknowledgement and Term this process sent,
// so one that never reached the server cancels a real removal in the same interval.
// The memory worker ignores the option.
//
// A NATS worker releases the dead-letter budgets ([RetryWhileRetained]) of the sequences the stream no longer holds
// on each successful read of its queue depth, with or without this option,
// and this poll releases them as well.
//
// Returns:
//   - WorkerOption: Configuration option
func WithEvictionWatch() WorkerOption {
	return func(c *WorkerConfig) {
		c.EvictionWatch = true
	}
}

// WithClusterGate installs a predicate that decides whether replay to a
// cluster may execute right now.
//
// The gate is consulted before every execution attempt, on both backends:
// the memory worker's first attempt and every retry, and every message of
// a fetched NATS batch. A gated payload is parked, not counted: the memory
// worker holds it without consuming an attempt or its retry window, and
// the NATS worker keeps the fetched batch in progress without NAKing, so a
// bounded consumer's delivery budget is never spent while gated.
// The memory dequeue and the NATS fetch also skip a gated cluster,
// so queued work stays queued or server-side.
//
// After a refusal, the next check of a held payload becomes due within PollInterval.
// That is a due time, not a time by which replay has resumed.
// On the memory worker the check is subject to the retained scheduler's progress,
// so a large retained backlog can delay it,
// and a permitted payload then needs a slot in the retry pool both clusters share.
// While a cluster's gate is closed, the memory worker asks it about that cluster's parked payloads
// once per PollInterval, not once per payload.
//
// Repeated WithClusterGate options compose by logical AND: every gate must
// permit a cluster before replay runs, whichever order the options came in.
// A helix client that builds its own worker appends a gate driven by drain
// and its operator predicate (see helix.WithReplayGate).
// A worker the client does not build gets the same gate by passing helix.CQLClient.ReplayAllowed here.
//
// The predicate must be cheap, non-blocking, and safe for concurrent use.
// A gate that panics counts as closed.
// It is called on the worker's goroutines,
// including the memory worker's retained scheduler, which both clusters share:
// a gate that blocks there stalls both clusters' retries.
// It must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
//
// Parameters:
//   - gate: Returns true when replay to the cluster may execute; nil is
//     ignored
//
// Returns:
//   - WorkerOption: Configuration option
func WithClusterGate(gate func(cluster types.ClusterID) bool) WorkerOption {
	return func(c *WorkerConfig) {
		if gate == nil {
			return
		}
		if prev := c.ClusterGate; prev != nil {
			c.ClusterGate = func(cluster types.ClusterID) bool {
				return prev(cluster) && gate(cluster)
			}

			return
		}
		c.ClusterGate = gate
	}
}

// WithOnDrop sets the drop callback,
// invoked synchronously on a worker goroutine for each drop the worker reports,
// including during the shutdown sweep while [Worker.Stop] is waiting.
// It must not call [Worker.Stop] or the owning client's Close:
// both wait for the goroutine that invoked it and would deadlock (see [Worker.Stop]).
//
// The memory worker reports each payload it gives up on once, and the payload is gone.
// On the NATS worker a report is a notification, not a record.
// The worker sends a [ReplayMessage.Term] for a message, or tries to, before it reports it,
// and the server does not confirm the Term.
// Under [RetryWhileRetained] a Term that never reaches the server brings the message back,
// so one message can be reported more than once, and a reported message can still be replayed later.
// Under [RetryBounded] a message whose Term never reaches the server stays in the stream undelivered
// until the stream's limits remove it.
// A message can also go unreported:
// when the process stops between the Term and the callback,
// under [RetryWhileRetained] when the stream removed the message while the worker was executing it,
// which starts its dead-letter count again,
// and under [RetryBounded] when the last delivery the server permits ends without an attempt,
// for example because the process ended while it held the message.
// A callback that feeds a dead-letter store therefore needs an insert that is idempotent on the payload,
// and the store is not a complete record of the payloads the worker gave up on.
func WithOnDrop(fn func(types.ReplayPayload, error)) WorkerOption {
	return func(c *WorkerConfig) {
		c.OnDrop = fn
	}
}

// WithWorkerMetrics sets the metrics collector for the worker.
//
// Marks the configuration as "metrics explicitly set" so a parent caller
// (e.g. helix.NewCQLClient) does not auto-inject a different collector
// later via [Worker.SetMetrics] / [Worker.MetricsConfigured].
//
// A typed-nil m (e.g. a nil `*myCollector` assigned to the
// types.MetricsCollector variable) is treated the same as an untyped
// nil: it is ignored so [finalizeWorkerConfig] can still install the
// Nop fallback, instead of the config being left holding an interface
// value that panics on first use.
//
// The collector is called on every worker goroutine,
// so it must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
func WithWorkerMetrics(m types.MetricsCollector) WorkerOption {
	return func(c *WorkerConfig) {
		if typeutil.IsNilInterface(m) {
			return
		}
		c.Metrics = m
		c.metricsExplicit = true
	}
}

// WithWorkerLogger sets the logger for the worker.
//
// A typed-nil l is ignored for the same reason described in
// [WithWorkerMetrics]: it leaves the config free to fall back to the Nop
// logger instead of storing an unusable interface value.
//
// The logger is called on every worker goroutine,
// so it must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
func WithWorkerLogger(l types.Logger) WorkerOption {
	return func(c *WorkerConfig) {
		if typeutil.IsNilInterface(l) {
			return
		}
		c.Logger = l
	}
}

// WithWorkerClusterNames sets the cluster display names for log messages.
func WithWorkerClusterNames(names types.ClusterNames) WorkerOption {
	return func(c *WorkerConfig) {
		c.ClusterNames = names
	}
}

// Worker processes replay messages from a queue and re-executes failed writes.
//
// The worker uses a backend strategy pattern to support different queue implementations.
// It manages the lifecycle (Start/Stop) while delegating queue-specific processing to the backend.
type Worker struct {
	config     WorkerConfig
	execute    ExecuteFunc
	backend    workerBackend
	stopCh     chan struct{}
	wg         sync.WaitGroup
	startupErr error
	running    atomic.Bool
	stopped    atomic.Bool
	emitter    atomic.Pointer[types.ClusterEventEmitter] // installed by SetEventEmitter

	// lifecycle guards the Start and Stop transitions;
	// it is never held across the wait for the worker's goroutines,
	// so a callback can still call Start during a stop and get its error.
	lifecycle sync.Mutex
	// stopDone is non-nil once a Stop has begun,
	// and is closed when that Stop has joined the goroutines Start registered.
	stopDone chan struct{}
}

// SetEventEmitter installs the emitter the worker's cluster events are
// delivered to (today [types.EventReplayEvicted] from the eviction watch);
// nil disables emission. helix.NewCQLClient calls it with the client's
// dispatcher before Start.
// The eviction watch calls the emitter inline on a worker goroutine,
// so it must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
//
// Parameters:
//   - em: The event emitter
func (w *Worker) SetEventEmitter(em types.ClusterEventEmitter) {
	w.emitter.Store(&em)
}

// EvictionWatchEnabled reports whether this worker runs the eviction watch:
// a NATS worker built with [WithEvictionWatch]. helix.NewCQLClient uses it
// to classify [types.EventReplayEvicted] as reachable.
//
// Returns:
//   - bool: true when the watch runs while the worker runs
func (w *Worker) EvictionWatchEnabled() bool {
	_, ok := w.evictionWatcher()

	return ok
}

// evictionWatcher is implemented by a backend that can run the eviction
// watch.
type evictionWatcher interface {
	watchEvictions()
}

// evictionWatcher returns the backend that runs the eviction watch, if
// this worker has one and the option is set.
func (w *Worker) evictionWatcher() (evictionWatcher, bool) {
	ew, ok := w.backend.(evictionWatcher)

	return ew, ok && w.config.EvictionWatch
}

// workerBackend abstracts queue-specific processing logic.
// This interface is unexported - users interact with Worker via NewMemoryWorker/NewNATSWorker.
type workerBackend interface {
	// start begins processing for a specific cluster.
	// Both backends start one goroutine per cluster.
	// Must call wg.Done() when finished.
	start(cluster types.ClusterID)

	// numWorkers returns how many goroutines should be spawned.
	// Both backends: 2, one per cluster.
	numWorkers() int

	// backendType returns a string identifier for debugging/logging.
	backendType() string
}

// Start begins processing replay messages.
//
// Both backends replay each cluster on its own goroutine,
// so a target that hangs holds up only its own cluster's payloads.
// On the memory backend the two loops share the retry pool and the queue
// capacity;
// see [NewMemoryWorker] for what that still couples.
//
// Returns:
//   - error: If the worker is already running or has been stopped,
//     or the validation error [NewMemoryWorker] or [NewNATSWorker] left for Start to report
func (w *Worker) Start() error {
	if w.startupErr != nil {
		return w.startupErr
	}
	if w.backend == nil {
		return errors.New("helix: worker is not initialized")
	}

	// Marking the worker running and registering its goroutines happen under one lock,
	// so a Stop never sees a running worker with nothing to wait for.
	w.lifecycle.Lock()
	defer w.lifecycle.Unlock()

	if w.stopped.Load() {
		return errors.New("helix: worker has been stopped")
	}
	if !w.running.CompareAndSwap(false, true) {
		return errors.New("helix: worker already running")
	}

	numWorkers := w.backend.numWorkers()
	w.wg.Add(numWorkers)

	if numWorkers == 1 {
		// A backend that serves both clusters from one goroutine.
		go w.backend.start(types.ClusterA)
	} else {
		// One goroutine per cluster, which is what both backends ask for.
		go w.backend.start(types.ClusterA)
		go w.backend.start(types.ClusterB)
	}
	if ew, ok := w.evictionWatcher(); ok {
		w.wg.Add(1)
		go ew.watchEvictions()
	}

	return nil
}

// Stop gracefully stops the worker.
//
// It signals the worker's goroutines to stop and waits for them to finish their current work.
// Every call, the first or one made while another Stop is in progress,
// returns only when every executor call and every callback of the worker has returned
// and the goroutines Start registered have exited.
// A Stop before Start does nothing;
// a Stop after a completed Stop returns at once.
//
// A NATS worker also waits for a fetch in flight to end, because nothing can cancel one.
// That is up to about 250ms while the server answers and about 1.25s when it does not,
// and longer when the server's replies arrive late.
// Once the worker has seen the stop it starts no further fetch.
//
// Stop must not be called from anything the worker calls synchronously:
// the [ExecuteFunc], a callback such as [WithOnDrop], the cluster gate,
// the metrics collector, the logger or the event emitter.
// Stop waits for the goroutine that made the call, so it never returns,
// and neither does any other Stop or the owning client's Close.
// To stop from a callback, hand the Stop to another goroutine and do not wait for it there.
// [Worker.Start] from a callback is allowed:
// once a stop has begun it returns an error, and a stopped worker cannot be started again.
func (w *Worker) Stop() {
	w.lifecycle.Lock()
	if done := w.stopDone; done != nil {
		// A stop is in progress or has finished: wait for it.
		w.lifecycle.Unlock()
		<-done

		return
	}
	if !w.running.CompareAndSwap(true, false) {
		w.lifecycle.Unlock()

		return
	}
	done := make(chan struct{})
	w.stopDone = done
	w.stopped.Store(true)
	close(w.stopCh)
	w.lifecycle.Unlock()

	w.wg.Wait()
	close(done)
}

// IsRunning returns whether the worker is currently running.
func (w *Worker) IsRunning() bool {
	return w.running.Load()
}

// SetClusterNames sets custom display names for clusters in log messages.
//
// This method is called by the client during initialization to propagate
// cluster names configured via WithClusterNames.
//
// It is a call to make before [Worker.Start].
// On a worker that has been started, whether it is still running or has been stopped,
// SetClusterNames changes nothing.
// It is not safe while a Dequeue or DequeueByPriority on the worker's [NATSReplayer] may report a corrupt message,
// before Start as well:
// that report runs on the caller's goroutine and reads the names.
//
// Parameters:
//   - names: The cluster names to use in log messages
func (w *Worker) SetClusterNames(names types.ClusterNames) {
	// Start and Stop make their transitions under the same lock,
	// so the names are written before any worker goroutine exists or not at all.
	w.lifecycle.Lock()
	defer w.lifecycle.Unlock()

	if w.running.Load() || w.stopped.Load() {
		return
	}
	w.config.ClusterNames = names
}

// MetricsConfigured reports whether the worker has been given a metrics collector:
// one passed to [WithWorkerMetrics] at construction,
// or one that a [Worker.SetMetrics] call installed.
// A nil collector passed to either does not count,
// and neither does a SetMetrics call that changed nothing.
//
// The helix CQLClient uses this to detect a worker that has not been
// given a metrics collector and inject its own (via [Worker.SetMetrics])
// so client and worker metrics share the same collector — preventing
// the surprise where worker-side IncReplaySuccess/Dropped/Error are
// silently invisible because the worker is using its internal NopMetrics.
//
// Returns:
//   - bool: true once WithWorkerMetrics or SetMetrics has set a collector
func (w *Worker) MetricsConfigured() bool {
	return w.config.metricsExplicit
}

// SetMetrics replaces the worker's metrics collector,
// for the base replay series and for every optional replay interface the collector implements.
//
// It is a call to make before [Worker.Start].
// On a worker that has been started, whether it is still running or has been stopped,
// SetMetrics changes nothing and logs nothing.
// A call made while Start or Stop is changing the worker's state waits for that change.
//
// SetMetrics also changes nothing once [Worker.MetricsConfigured] returns true
// (the caller's explicit choice wins) or if m is nil.
// A successful injection marks the configuration as explicit, so later calls change nothing.
//
// Intended for parent callers like helix.CQLClient that want to ensure
// client and worker metrics are unified without overwriting a deliberate
// per-worker choice.
//
// Parameters:
//   - m: The metrics collector to use
func (w *Worker) SetMetrics(m types.MetricsCollector) {
	// Stop clears running before it sets stopped, under this lock;
	// a call that read the two without it could fall between them and replace the collector under the worker's goroutines.
	w.lifecycle.Lock()
	defer w.lifecycle.Unlock()

	if w.running.Load() || w.stopped.Load() {
		return
	}
	if w.config.metricsExplicit {
		return
	}
	if typeutil.IsNilInterface(m) {
		return
	}
	w.config.Metrics = m
	w.config.metricsExplicit = true
	w.config.resolveOptionalMetrics()
}

// Metrics returns the worker's metrics collector. Useful for tests and
// for parent callers verifying metrics propagation.
func (w *Worker) Metrics() types.MetricsCollector {
	return w.config.Metrics
}

// BackendType returns the type of backend being used ("memory" or "nats").
// Useful for debugging and logging.
func (w *Worker) BackendType() string {
	return w.backend.backendType()
}

// resolveOptionalMetrics narrows Metrics to the optional backlog, stream and consumer interfaces once,
// so the workers can report without a type assertion per payload.
// It clears what an earlier call resolved first:
// each accessor returns its resolved value before it looks at Metrics,
// so a collector set since then would otherwise never be asked.
func (c *WorkerConfig) resolveOptionalMetrics() {
	c.backlog, c.stream, c.consumer = nil, nil, nil
	c.backlog = c.backlogMetrics()
	c.stream = c.streamMetrics()
	c.consumer = c.consumerMetrics()
}

// consumerMetrics returns the resolved consumer collector,
// deriving it from Metrics for configurations built without finalizeWorkerConfig.
func (c *WorkerConfig) consumerMetrics() types.ReplayConsumerMetrics {
	if c.consumer != nil {
		return c.consumer
	}
	if cm, ok := c.Metrics.(types.ReplayConsumerMetrics); ok {
		return cm
	}

	return metrics.NewNopMetrics()
}

// streamMetrics returns the resolved stream collector, deriving it from
// Metrics for configurations built without finalizeWorkerConfig.
func (c *WorkerConfig) streamMetrics() types.ReplayStreamMetrics {
	if c.stream != nil {
		return c.stream
	}
	if sm, ok := c.Metrics.(types.ReplayStreamMetrics); ok {
		return sm
	}

	return metrics.NewNopMetrics()
}

// backlogMetrics returns the resolved backlog collector, deriving it from
// Metrics for configurations built without finalizeWorkerConfig.
func (c *WorkerConfig) backlogMetrics() types.ReplayBacklogMetrics {
	if c.backlog != nil {
		return c.backlog
	}
	if bm, ok := c.Metrics.(types.ReplayBacklogMetrics); ok {
		return bm
	}

	return metrics.NewNopMetrics()
}

// observeAge publishes how old the payload about to be executed is,
// measured from its client-side write timestamp (microseconds).
func (c *WorkerConfig) observeAge(payload types.ReplayPayload) {
	if payload.Timestamp <= 0 {
		return
	}
	c.backlogMetrics().SetReplayOldestAge(payload.TargetCluster,
		max(float64(time.Now().UnixMicro()-payload.Timestamp)/1e6, 0))
}

// observeIdle resets the age gauge for a cluster with nothing pending.
func (c *WorkerConfig) observeIdle(cluster types.ClusterID) {
	c.backlogMetrics().SetReplayOldestAge(cluster, 0)
}

// allows reports whether replay to cluster may execute now. A nil gate
// permits everything; a gate that panics counts as closed.
func (c *WorkerConfig) allows(cluster types.ClusterID) (allowed bool) {
	if c.ClusterGate == nil {
		return true
	}
	defer func() {
		if r := recover(); r != nil {
			c.Logger.Error("replay cluster gate panicked; treating the cluster as gated",
				"cluster", c.ClusterNames.Name(cluster), "panic", r)
			allowed = false
		}
	}()

	return c.ClusterGate(cluster)
}

// observeDrop reports one drop: the drop counters, the per-reason series, the log line, and OnDrop.
// Each call is one report; on the NATS worker one message can be reported more than once (see WithOnDrop).
// reason is one of the types.ReplayDrop constants; attrs are extra log
// fields.
func (c *WorkerConfig) observeDrop(payload types.ReplayPayload, err error, reason string, attrs ...any) {
	cluster := payload.TargetCluster
	c.Metrics.IncReplayDropped(cluster)
	c.backlogMetrics().IncReplayWorkerDropped(cluster, reason)
	c.Logger.Error("replay message dropped", append([]any{
		"cluster", c.ClusterNames.Name(cluster),
		"reason", reason,
		"error", errString(err),
	}, attrs...)...)
	if c.OnDrop != nil {
		c.OnDrop(payload, err)
	}
}

// stopContext returns a context that ends when stopCh closes or when the
// returned cancel runs.
// A remote call in flight under it cannot hold Worker.Stop for its own timeout.
// The goroutine that bridges stopCh to the context lives until either
// happens; call cancel when the goroutine that owns the context returns.
func stopContext(stopCh <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	return ctx, cancel
}

// calculateBackoff calculates the backoff delay with exponential increase.
// Both backends use it to space out retries of a failed payload.
func calculateBackoff(attempt int, retryDelay, maxRetryDelay time.Duration) time.Duration {
	delay := retryDelay

	// Exponential backoff: delay * 2^(attempt-1)
	for i := 1; i < attempt && delay < maxRetryDelay; i++ {
		delay = doubleWithin(delay, maxRetryDelay)
	}

	if delay > maxRetryDelay {
		delay = maxRetryDelay
	}

	return delay
}

// doubleWithin returns twice d, or limit when the doubling would pass limit.
// It compares before doubling, so a delay near the type's limit cannot wrap negative.
func doubleWithin(d, limit time.Duration) time.Duration {
	if d > limit/2 {
		return limit
	}

	return d * 2
}
