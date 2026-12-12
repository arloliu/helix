package replay

import (
	"context"
	"fmt"
	"maps"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/arloliu/helix/types"
)

// depthRefreshInterval is how often a NATS worker asks the server for stream state:
// one queue depth read per cluster, on that cluster's housekeeping loop,
// and, under WithEvictionWatch, the eviction watch.
const depthRefreshInterval = time.Second

// consumerCheckInterval is how long a NATS worker leaves between two checks of a cluster's consumers,
// measured from the start of one check to the start of the next.
// The check runs on the housekeeping pass that first finds the interval elapsed, so a slow pass makes it later.
// docs/replay-system.md, the changelog and the Godoc of types.ReplayConsumerMetrics quote the value.
const consumerCheckInterval = 30 * time.Second

// The log lines of the consumer check.
// docs/replay-system.md quotes the first with its attributes.
const (
	consumerSettingDiffersLog = "replay consumer setting differs from this worker's configuration"
	consumerReadFailedLog     = "failed to read replay consumer"
)

// The log lines of a consumer observed at its pending limit with messages waiting, and no longer observed so.
// docs/replay-system.md quotes both with their attributes.
const (
	consumerAtPendingLimitLog  = "replay consumer is at its pending limit with messages waiting"
	consumerOffPendingLimitLog = "replay consumer is no longer observed at its pending limit with messages waiting"
)

// pendingLimitSettings names the settings that change how a consumer comes to be at its pending limit.
// docs/replay-system.md, "Failing messages and the consumer's pending limit", says what each does and does not do.
const pendingLimitSettings = "WithMaxAckPending, WithMaxRetryDelay, WithReplayClassifier, WithRetryPolicy"

// natsLoop names a background loop that natsBackend.start runs beside its fetch loop.
// The tick seam uses it to tell the loops of one cluster apart.
type natsLoop int

const (
	// natsHousekeepingLoop is the loop that keeps a cluster's gauges current while the fetch loop is busy.
	natsHousekeepingLoop natsLoop = iota
	// natsLeaseLoop is the loop that keeps the messages a cluster goroutine holds marked in progress.
	natsLeaseLoop
)

// maxRedeliverySteps caps the length of the server-side redelivery schedule
// handed to a consumer under RetryWhileRetained.
const maxRedeliverySteps = 8

// minLeaseInterval is the shortest time between two sweeps of a lease.
// A third of a very short AckWait rounds to zero, and a ticker panics on a zero interval.
const minLeaseInterval = 10 * time.Millisecond

// recommendedWorkerAckWait is the AckWait below which a worker warns when it is built.
// A message is first marked in progress once the fetch that carried it has ended.
// A fetch the server does not fill ends after natsFetchWait while the server answers,
// and natsFetchSilence or more later when its replies are late,
// so a shorter AckWait leaves little or no room before that mark.
const recommendedWorkerAckWait = 2 * time.Second

// natsBackend implements workerBackend for NATSReplayer.
type natsBackend struct {
	// emitter is the worker's cluster event emitter slot, shared with the
	// Worker that owns it.
	emitter  *atomic.Pointer[types.ClusterEventEmitter]
	replayer *NATSReplayer
	config   *WorkerConfig
	execute  ExecuteFunc
	stopCh   <-chan struct{}
	wg       *sync.WaitGroup

	// deadLetters counts, per stream sequence, the attempts the classifier
	// marked dead-letter under RetryWhileRetained. Both cluster goroutines
	// share it; sequence numbers are unique across the stream. It is not
	// persisted, so a restart resets the poison budget.
	// An entry is dropped when its message is terminated,
	// and when the stream reports it no longer holds the sequence:
	// on each successful depth read of either cluster, and under WithEvictionWatch on each poll.
	// So a message the stream removed by MaxAge, DiscardOld or a purge does not keep its budget for the process's lifetime.
	// Either report can arrive while a cluster goroutine still holds a delivery of that sequence,
	// whose next dead-letter verdict then starts a new count.
	dlMu        sync.Mutex
	deadLetters map[uint64]int

	// boundViolations is the last result of checkBoundStream, empty while the stream passes;
	// it starts empty because the replayer checked the stream when it was built.
	// boundMu guards it.
	boundMu         sync.Mutex
	boundViolations string

	// backoffWait is a test seam allowing deterministic observation of
	// backoff entry: when set, start() calls it instead of time.After to
	// obtain the channel it waits on before retrying a dequeue. Production
	// code always leaves this nil, in which case start() falls back to
	// time.After — zero behavior change outside of tests.
	backoffWait func(d time.Duration) <-chan time.Time

	// loopTicks is a test seam for the ticks of the background loops start runs.
	// When set, a loop calls it in place of time.NewTicker, with its own name, its cluster and the interval it wants,
	// waits on the channel it gets back between passes, and calls the returned function as it returns.
	// Production code leaves it nil.
	loopTicks func(loop natsLoop, cluster types.ClusterID, interval time.Duration) (<-chan time.Time, func())

	// now is a test seam for the clock the housekeeping loop reads to decide whether a consumer check is due.
	// Production code leaves it nil, and the loop reads time.Now.
	now func() time.Time

	// leases holds, per cluster, the messages that cluster's goroutine has fetched and not yet settled.
	// The worker constructor fills it.
	// A backend without a lease for a cluster marks nothing for it and runs no lease loop.
	leases map[types.ClusterID]*natsLease
}

// Compile-time assertion that natsBackend implements workerBackend.
var _ workerBackend = (*natsBackend)(nil)

// natsLease is the set of messages one cluster goroutine has fetched and not yet settled.
// While a message is in it, the cluster's lease loop marks it in progress on every sweep,
// so the server does not redeliver it however long its batch takes.
//
// A message enters at the hand-over of its batch and leaves inside its own settle call, before the settle is published.
// The mutex orders the two: a sweep holds it from its first mark to its last,
// so a release waits for a sweep in progress, and a sweep that starts later no longer sees the message.
// A mark must never follow a settle of the same message,
// because the server would read it as a new deadline and replace the delay of a delayed NAK with a full AckWait.
//
// The lease is keyed by stream sequence because the server is:
// two deliveries of one message are one entry, and settling either of them releases it.
type natsLease struct {
	mu sync.Mutex
	// held maps a stream sequence to the in-progress call of the latest delivery handed over for it.
	held map[uint64]func() error
}

func newNATSLease() *natsLease {
	return &natsLease{held: make(map[uint64]func() error)}
}

// handOver takes a fetched batch into the lease and marks each of its messages in progress once.
// It also replaces each message's settle functions with ones that release the message first,
// so every path that settles a message lets go of it before the settle is published.
// A message whose metadata could not be read has sequence zero, which is never a real sequence, and is not held.
//
// Returns:
//   - []error: The marks that failed, nil when every mark was sent
func (l *natsLease) handOver(msgs []ReplayMessage) []error {
	l.mu.Lock()
	defer l.mu.Unlock()

	var failed []error
	for i := range msgs {
		seq := msgs[i].StreamSequence
		if seq == 0 {
			continue
		}
		// The delivery as it was fetched keeps its own functions; the message the worker settles gets the wrapped ones.
		delivery := msgs[i]
		msgs[i].ackFunc = func() error { l.release(seq); return delivery.Ack() }
		msgs[i].nakFunc = func() error { l.release(seq); return delivery.Nak() }
		msgs[i].nakWithDelayFunc = func(delay time.Duration) error { l.release(seq); return delivery.NakWithDelay(delay) }
		msgs[i].termFunc = func() error { l.release(seq); return delivery.Term() }

		l.held[seq] = delivery.InProgress
		if err := delivery.InProgress(); err != nil {
			failed = append(failed, err)
		}
	}

	return failed
}

// sweep marks every held message in progress once.
//
// Returns:
//   - []error: The marks that failed, nil when every mark was sent
func (l *natsLease) sweep() []error {
	l.mu.Lock()
	defer l.mu.Unlock()

	var failed []error
	for _, mark := range l.held {
		if err := mark(); err != nil {
			failed = append(failed, err)
		}
	}

	return failed
}

// release lets a message go.
// It returns once no sweep is marking the message and none will mark it again.
func (l *natsLease) release(seq uint64) {
	l.mu.Lock()
	delete(l.held, seq)
	l.mu.Unlock()
}

// leaseInterval returns the time between two sweeps of a lease for a consumer's AckWait.
// It is a third of AckWait, so a sweep that does not reach the server leaves a third of AckWait of slack for the next one.
// An AckWait that is not set is read as the default.
// The result is never under minLeaseInterval,
// so with an AckWait under three times that floor the marks are further apart than a third of it.
func leaseInterval(ackWait time.Duration) time.Duration {
	if ackWait <= 0 {
		ackWait = DefaultNATSReplayerConfig().AckWait
	}

	return max(ackWait/3, minLeaseInterval)
}

func (b *natsBackend) numWorkers() int {
	return 2 // One per cluster
}

func (b *natsBackend) backendType() string {
	return "nats"
}

// natsDequeueResult holds the result of a priority-aware dequeue operation.
// msgs may be non-empty even when err is non-nil — a batch fetch interrupted
// mid-stream can still carry successfully fetched messages, and callers must
// forward/process those before handling err.
type natsDequeueResult struct {
	msgs          []ReplayMessage
	err           error
	highProcessed int
}

// start processes messages for a specific cluster from NATSReplayer.
// Uses priority-aware dequeue with configurable ratio-based fair scheduling.
func (b *natsBackend) start(cluster types.ClusterID) {
	defer b.wg.Done()

	// Stop cancels the depth read, the consumer read and the attempt in flight,
	// so a server or a cluster that stops answering cannot hold Worker.Stop for their timeouts.
	// It does not cancel a fetch in flight, which nothing can: the fetch loop reads it to its end and then stops.
	// So Stop waits for one fetch, the one in flight or one that had just passed the stop check in pull.
	// fetchReplayMessages says what ends one; a delivery that arrives late keeps it open, so the wait has no constant bound.
	base, cancelBase := stopContext(b.stopCh)

	// The housekeeping goroutine is cancelled first and joined second,
	// so nothing this function launched is still running when it returns.
	// The consumer gauges are withdrawn third: a check in flight at Stop has reported by then,
	// so nothing publishes a series of this worker after its withdrawal.
	var housekeeping sync.WaitGroup
	housekeeping.Go(func() { b.housekeep(base, cluster) })
	defer func() {
		cancelBase()
		housekeeping.Wait()
		for _, priority := range workerPriorities {
			b.reportConsumer(cluster, priority, consumerCheck{})
		}
	}()

	// The lease loop is stopped only here, after the fetch loop below has returned and settled what it held,
	// and not by Stop itself: a batch being returned to the server stays marked until its last message is released.
	stopLease := b.startLease(cluster)
	defer stopLease()

	highProcessed := 0
	ratio := b.config.HighPriorityRatio
	if ratio <= 0 {
		ratio = 1 // 1:1 equal priority
	}

	retained := b.config.RetryPolicy == RetryWhileRetained

	for {
		if b.stopping() {
			return
		}

		if !b.config.allows(cluster) {
			// Leave the cluster's messages server-side while it is gated.
			select {
			case <-b.stopCh:
				return
			case <-b.after(b.config.PollInterval):
				continue
			}
		}

		ctx, cancel := context.WithTimeout(base, 5*time.Second)
		result := b.dequeueWithPriority(ctx, cluster, highProcessed, ratio)
		cancel()

		highProcessed = result.highProcessed

		// A batch fetch that is interrupted mid-stream (consumer deleted, transport error)
		// can still carry successfully fetched messages alongside the error.
		// Process those first so they are Ack'd/Nak'd/Term'd before the error branch below backs off:
		// otherwise each occurrence would burn a JetStream delivery attempt
		// without execute() ever running on the fetched messages.
		if len(result.msgs) > 0 {
			b.handOver(cluster, result.msgs)
			b.processMessages(base, result.msgs, retained)
		}

		if result.err != nil {
			if b.stopping() {
				return // A pull the stop refused, or a fetch that failed while the worker was stopping, is not a failure.
			}
			b.config.Logger.Error("failed to dequeue replay messages",
				"cluster", b.clusterName(cluster),
				"error", result.err.Error(),
			)
			// Wait before retrying
			select {
			case <-b.stopCh:
				return
			case <-b.after(b.config.PollInterval):
				continue
			}
		}

		if len(result.msgs) == 0 {
			// No messages, wait before polling again.
			// An empty fetch is not an empty backlog: a failing message waiting out its redelivery delay is still in the stream.
			// So the age gauge is left alone here and reset by the depth read.
			select {
			case <-b.stopCh:
				return
			case <-b.after(b.config.PollInterval):
				continue
			}
		}
	}
}

// startLease starts the loop that keeps what one cluster goroutine holds marked in progress.
// The returned function stops the loop and waits for it to return.
// A backend without a lease for the cluster starts nothing.
func (b *natsBackend) startLease(cluster types.ClusterID) (stop func()) {
	lease := b.leases[cluster]
	if lease == nil {
		return func() {}
	}

	done := make(chan struct{})
	var loop sync.WaitGroup
	loop.Go(func() { b.keepLease(lease, cluster, done) })

	return func() {
		close(done)
		loop.Wait()
	}
}

// keepLease sweeps a cluster's lease on every tick of the lease interval until done closes.
// It does nothing else, and it reads nothing from the server: a mark must never wait behind a slow request.
// A sweep slower than the interval delays the next one, and the ticks in between are dropped.
func (b *natsBackend) keepLease(lease *natsLease, cluster types.ClusterID, done <-chan struct{}) {
	ticks, stopTicks := b.ticker(natsLeaseLoop, cluster, leaseInterval(b.replayer.config.AckWait))
	defer stopTicks()

	for {
		select {
		case <-done:
			return
		case <-ticks:
			b.logFailedMarks(cluster, lease.sweep())
		}
	}
}

// handOver gives a fetched batch to its cluster's lease before the worker does anything with it.
// From here on every message of the batch is kept in progress until it is settled.
// A backend without a lease for the cluster leaves the batch as it was fetched.
func (b *natsBackend) handOver(cluster types.ClusterID, msgs []ReplayMessage) {
	if lease := b.leases[cluster]; lease != nil {
		b.logFailedMarks(cluster, lease.handOver(msgs))
	}
}

// logFailedMarks reports the marks one hand-over or one sweep could not send, as one line with their number.
// It runs after the lease has let go of its mutex, so a logger that blocks delays the next sweep and never a settle.
func (b *natsBackend) logFailedMarks(cluster types.ClusterID, failed []error) {
	if len(failed) == 0 {
		return
	}
	b.config.Logger.Debug("failed to mark held replay messages in progress",
		"cluster", b.clusterName(cluster),
		"failed", len(failed),
		"error", failed[0].Error(),
	)
}

// stopping reports whether Stop has been called.
// It reads the stop channel itself: the stop context is cancelled by another goroutine,
// which may not have run yet when the caller looks.
func (b *natsBackend) stopping() bool {
	select {
	case <-b.stopCh:
		return true
	default:
		return false
	}
}

// housekeep keeps one cluster's gauges current until ctx ends,
// with one pass when it starts and one on every tick of depthRefreshInterval.
// It runs on its own goroutine because the fetch loop cannot keep a schedule:
// a held batch, a closed gate or one slow attempt keeps that loop away for an unbounded time.
// A pass slower than the interval delays the next one, and the ticks in between are dropped.
func (b *natsBackend) housekeep(ctx context.Context, cluster types.ClusterID) {
	ticks, stopTicks := b.ticker(natsHousekeepingLoop, cluster, depthRefreshInterval)
	defer stopTicks()

	// checkDue is when the next consumer check is due.
	// It is zero before the first check, so the pass at start runs one.
	var checkDue time.Time
	// atLimit holds, per durable, whether the consumer check last logged it at its pending limit.
	// It is this goroutine's alone, so it starts empty in each worker and goes with it.
	atLimit := make(map[string]bool, len(workerPriorities))
	for {
		// A tick can be waiting when Stop arrives, and no pass starts after Stop.
		if b.stopping() || ctx.Err() != nil {
			return
		}
		checkDue = b.housekeepingPass(ctx, cluster, checkDue, atLimit)

		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
	}
}

// housekeepingPass runs the steps of one housekeeping pass that are due, each read under its own deadline.
// The depth read, which also resets the age gauge at a depth of zero and releases dead-letter counts, is due on every pass.
// The consumer check is due once checkDue has passed on the clock.
// Its interval is measured on the clock and not counted in ticks,
// because a pass slower than a tick drops the ticks in between.
// The clock is read after the depth read, so an overdue check waits for that one read and for nothing else.
// atLimit is handed to the consumer check, which keeps it.
//
// Returns:
//   - time.Time: When the next consumer check is due
func (b *natsBackend) housekeepingPass(ctx context.Context, cluster types.ClusterID, checkDue time.Time, atLimit map[string]bool) time.Time {
	// The depth gauge is read from the stream, not the consumers,
	// so it is kept current while the cluster is gated too:
	// the backlog it holds is what an operator watches while the gate is closed.
	depthCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	b.reportDepth(depthCtx, cluster)
	cancel()

	started := b.clock()
	if started.Before(checkDue) {
		return checkDue
	}
	b.checkConsumers(ctx, cluster, atLimit)

	return started.Add(consumerCheckInterval)
}

// clock is time.Now, or the test seam installed in now.
func (b *natsBackend) clock() time.Time {
	if b.now != nil {
		return b.now()
	}

	return time.Now()
}

// workerPriorities is the priorities a worker has a consumer for in each cluster, in the order a check reads them.
var workerPriorities = [...]types.PriorityLevel{types.PriorityHigh, types.PriorityLow}

// checkConsumers reads the cluster's two consumers from the server, each read under its own deadline,
// reports what each read returned to the consumer gauges,
// and logs at Error every setting one of them holds with another value than this process would write to it.
// It repairs nothing:
// it writes to no consumer, so a difference is logged again by every check until an operator removes it.
// A read that fails is logged at Debug, and the consumer is read again by the next check.
// checkConsumer says which consumers are compared.
// Every consumer it read, compared or not, goes to reportPendingLimit with atLimit;
// one it did not read leaves its entry in atLimit as it was.
func (b *natsBackend) checkConsumers(ctx context.Context, cluster types.ClusterID, atLimit map[string]bool) {
	for _, priority := range workerPriorities {
		name, filterSubject := b.replayer.workerConsumer(cluster, priority)
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		check, err := b.replayer.checkConsumer(readCtx, name, filterSubject)
		cancel()
		if err != nil {
			b.config.Logger.Debug(consumerReadFailedLog,
				"cluster", b.clusterName(cluster),
				"consumer", name,
				"error", err.Error(),
			)
		}
		// After a read that failed the check is the zero value, which withdraws the gauges and names no setting.
		b.reportConsumer(cluster, priority, check)
		for _, setting := range check.differing {
			b.config.Logger.Error(consumerSettingDiffersLog,
				"cluster", b.clusterName(cluster),
				"consumer", name,
				"setting", setting.name,
				"expected", setting.expected,
				"found", setting.found,
			)
		}
		if check.info != nil {
			// The values the gauges were set from above.
			b.reportPendingLimit(atLimit, cluster, priority, name,
				check.info.NumAckPending, check.info.Config.MaxAckPending, undeliveredCount(check.info.NumPending))
		}
	}
}

// reportPendingLimit logs a change in whether one consumer is at its pending limit with messages waiting,
// as atPendingLimit decides it.
// It logs a Warn the first time a read finds the consumer so, and an Info the first time a later read does not,
// and nothing for a read that finds what the read before it found.
// atLimit holds, per durable name, whether the last line logged was the Warn.
// A read finds the consumer as it was at that moment,
// so a consumer that comes to its limit and leaves it between two reads is not logged.
func (b *natsBackend) reportPendingLimit(atLimit map[string]bool, cluster types.ClusterID, priority types.PriorityLevel, name string,
	pending, limit, undelivered int,
) {
	now := atPendingLimit(pending, limit, undelivered)
	if now == atLimit[name] {
		return
	}
	atLimit[name] = now

	priorityName := "low"
	if priority == types.PriorityHigh {
		priorityName = "high"
	}
	attrs := []any{
		"cluster", b.clusterName(cluster),
		"priority", priorityName,
		"pending", pending,
		"limit", limit,
		"undelivered", undelivered,
	}
	if now {
		b.config.Logger.Warn(consumerAtPendingLimitLog, append(attrs, "settings", pendingLimitSettings)...)

		return
	}
	b.config.Logger.Info(consumerOffPendingLimitLog, attrs...)
}

// atPendingLimit reports whether a consumer is at its pending limit with messages waiting:
// its limit is positive, its pending count is at or over the limit, and its undelivered count is above zero.
// The Godoc of types.ReplayConsumerMetrics states the same condition on the gauges.
func atPendingLimit(pending, limit, undelivered int) bool {
	return limit > 0 && pending >= limit && undelivered > 0
}

// reportConsumer brings the four gauges of one consumer in line with what a check found:
// a gauge is set to a value the check produced and cleared when the check produced none,
// so a series is exported only while the worker's latest check of that consumer produced its number.
// The zero check clears all four, which is also how a worker that stops withdraws them.
// A consumer that was read and not compared keeps the three numbers the server returned and loses its mismatch count:
// a count of zero would say that the settings agree.
func (b *natsBackend) reportConsumer(cluster types.ClusterID, priority types.PriorityLevel, check consumerCheck) {
	gauges := b.config.consumerMetrics()
	if check.info == nil {
		gauges.ClearReplayConsumerAckPending(cluster, priority)
		gauges.ClearReplayConsumerMaxAckPending(cluster, priority)
		gauges.ClearReplayConsumerUndelivered(cluster, priority)
		gauges.ClearReplayConsumerConfigMismatch(cluster, priority)

		return
	}
	gauges.SetReplayConsumerAckPending(cluster, priority, check.info.NumAckPending)
	// The limit the server holds, which another process may have written, and not this process's own setting.
	gauges.SetReplayConsumerMaxAckPending(cluster, priority, check.info.Config.MaxAckPending)
	gauges.SetReplayConsumerUndelivered(cluster, priority, undeliveredCount(check.info.NumPending))
	if check.compared {
		gauges.SetReplayConsumerConfigMismatch(cluster, priority, len(check.differing))
	} else {
		gauges.ClearReplayConsumerConfigMismatch(cluster, priority)
	}
}

// undeliveredCount converts a consumer's count of messages it has not delivered, which the server sends unsigned.
// A count past the largest int is reported as the largest int and not as a negative number.
func undeliveredCount(pending uint64) int {
	return int(min(pending, math.MaxInt)) //nolint:gosec // clamped before conversion
}

// ticker returns the channel a background loop waits on between passes and the function that releases it:
// a time.Ticker, or what the test seam installed in loopTicks hands out.
func (b *natsBackend) ticker(loop natsLoop, cluster types.ClusterID, interval time.Duration) (<-chan time.Time, func()) {
	if b.loopTicks != nil {
		return b.loopTicks(loop, cluster, interval)
	}
	ticker := time.NewTicker(interval)

	return ticker.C, ticker.Stop
}

// pull fetches one batch of one priority for the fetch loop, asking the server to hold the request for natsFetchWait.
// It sends nothing once the stop has been seen, and returns context.Canceled:
// a fetch with a wait cannot be cancelled, so a worker that went on to the next one would keep Stop waiting for it too.
// The check and the send are two steps, so a stop that arrives between them does not prevent that one pull.
func (b *natsBackend) pull(ctx context.Context, cluster types.ClusterID, priority types.PriorityLevel) ([]ReplayMessage, error) {
	if b.stopping() {
		return nil, context.Canceled
	}

	return b.replayer.dequeueWithWait(ctx, cluster, priority, b.config.BatchSize, natsFetchWait)
}

// dequeueWithPriority fetches messages based on priority settings.
func (b *natsBackend) dequeueWithPriority(ctx context.Context, cluster types.ClusterID, highProcessed, ratio int) natsDequeueResult {
	if b.config.StrictPriority {
		return b.dequeueStrict(ctx, cluster)
	}

	return b.dequeueWithRatio(ctx, cluster, highProcessed, ratio)
}

// dequeueStrict drains high priority completely before low priority.
func (b *natsBackend) dequeueStrict(ctx context.Context, cluster types.ClusterID) natsDequeueResult {
	msgs, err := b.pull(ctx, cluster, types.PriorityHigh)
	if err != nil || len(msgs) > 0 {
		return natsDequeueResult{msgs: msgs, err: err}
	}
	// High queue empty, try low
	msgs, err = b.pull(ctx, cluster, types.PriorityLow)

	return natsDequeueResult{msgs: msgs, err: err}
}

// dequeueWithRatio uses ratio-based fair scheduling between priorities.
func (b *natsBackend) dequeueWithRatio(ctx context.Context, cluster types.ClusterID, highProcessed, ratio int) natsDequeueResult {
	shouldProcessLow := highProcessed >= ratio

	if shouldProcessLow {
		return b.dequeueLowFirst(ctx, cluster)
	}

	return b.dequeueHighFirst(ctx, cluster, highProcessed)
}

// dequeueLowFirst tries low priority first, falls back to high.
func (b *natsBackend) dequeueLowFirst(ctx context.Context, cluster types.ClusterID) natsDequeueResult {
	msgs, err := b.pull(ctx, cluster, types.PriorityLow)
	if err != nil {
		// Forward messages fetched before the error; see natsDequeueResult.
		// highProcessed is left at its zero value here, matching the
		// success branch below: dequeueLowFirst has no incoming counter to
		// preserve (unlike dequeueHighFirst, it isn't passed one), and any
		// msgs forwarded alongside the error are still low-priority
		// progress, so resetting is the correct, consistent fairness
		// accounting whether or not msgs is empty.
		return natsDequeueResult{msgs: msgs, err: err}
	}
	if len(msgs) > 0 {
		return natsDequeueResult{msgs: msgs, highProcessed: 0} // Reset counter
	}
	// Low queue empty, fall back to high
	msgs, err = b.pull(ctx, cluster, types.PriorityHigh)
	newCount := 0
	if len(msgs) > 0 {
		newCount = 1
	}

	return natsDequeueResult{msgs: msgs, err: err, highProcessed: newCount}
}

// dequeueHighFirst tries high priority first, falls back to low.
func (b *natsBackend) dequeueHighFirst(ctx context.Context, cluster types.ClusterID, highProcessed int) natsDequeueResult {
	msgs, err := b.pull(ctx, cluster, types.PriorityHigh)
	if err != nil {
		// Forward messages fetched before the error; see natsDequeueResult.
		// Only advance the counter when messages were actually forwarded:
		// start() processes and forwards result.msgs regardless of err, so
		// a forwarded batch is real high-priority progress and must count
		// toward HighPriorityRatio the same as the error-free success
		// branch below. A zero-message error means nothing was processed,
		// so the counter is left untouched — advancing it here would let
		// repeated empty-batch errors fabricate progress and unfairly
		// starve low priority once ratio-many errors accumulate.
		newCount := highProcessed
		if len(msgs) > 0 {
			newCount = highProcessed + 1
		}

		return natsDequeueResult{msgs: msgs, err: err, highProcessed: newCount}
	}
	if len(msgs) > 0 {
		return natsDequeueResult{msgs: msgs, highProcessed: highProcessed + 1}
	}
	// High queue empty, try low (don't starve if high is empty)
	msgs, err = b.pull(ctx, cluster, types.PriorityLow)
	newCount := highProcessed
	if len(msgs) > 0 {
		newCount = 0 // Reset counter
	}

	return natsDequeueResult{msgs: msgs, err: err, highProcessed: newCount}
}

// processMessages processes a batch of NATS replay messages; ctx ends
// when the worker stops and bounds every attempt.
//
// On shutdown, the current message AND all remaining messages in the batch
// are Nak'd so they redeliver immediately. Without naking the tail, those
// messages would sit unacknowledged until AckWait expires (default 30s)
// before a restarted worker could re-process them — a long visible delay
// during graceful restarts.
// An attempt that ctx cancels is treated the same way:
// the message was not tried, so it is not charged a failure.
//
// Nothing here marks a message in progress.
// A batch that start fetched was handed to the cluster's lease first,
// which keeps every message of it marked until the message is settled, under either retry policy.
//
// Under RetryWhileRetained failures are settled by settleRetained.
func (b *natsBackend) processMessages(ctx context.Context, msgs []ReplayMessage, retained bool) {
	for i, msg := range msgs {
		select {
		case <-b.stopCh:
			b.nakTail(msgs[i:])

			return
		default:
		}
		if !b.holdWhileGated(msgs[i:]) {
			b.nakTail(msgs[i:])

			return
		}

		b.config.observeAge(msg.Payload)

		start := time.Now()
		err := b.executeOnce(ctx, msg.Payload)
		elapsed := time.Since(start).Seconds()

		if err != nil && ctx.Err() != nil {
			// Stop cancelled the attempt: the message goes back with the
			// rest of the batch rather than being settled as a failure.
			b.nakTail(msgs[i:])

			return
		}

		if err != nil {
			b.config.Metrics.IncReplayError(msg.Payload.TargetCluster)
			b.config.Metrics.ObserveReplayDuration(msg.Payload.TargetCluster, elapsed)

			if retained {
				b.settleRetained(msg, err)

				continue
			}

			// Compare using uint64 to avoid integer overflow warning
			// MaxDeliver is always a small positive int (typically 1-10), so this is safe
			isLastAttempt := msg.MaxDeliver > 0 && msg.DeliveryCount >= uint64(msg.MaxDeliver)

			if isLastAttempt {
				// This is the last attempt.
				// While every worker on the stream runs RetryBounded,
				// the server will not deliver the message again whether or not the Term is sent or arrives,
				// so the drop is recorded either way.
				// A RetryWhileRetained worker on another replayer of the stream, in this process or another,
				// writes the consumers with unlimited deliveries,
				// and a Term that is lost then lets the message come back after the drop.
				b.termMessage(msg, "max retries exceeded")
				b.recordDrop(msg, err, types.ReplayDropMaxAttempts)
			} else {
				// NAK for redelivery after the backoff of this delivery, so a failing message is not retried once per fetch.
				attempt := int(min(msg.DeliveryCount, 1<<30)) //nolint:gosec // clamped before conversion
				b.nakMessage(msg, "retry", calculateBackoff(attempt, b.config.RetryDelay, b.config.MaxRetryDelay))
				b.config.Logger.Warn("replay execution failed, will retry",
					"cluster", b.clusterName(msg.Payload.TargetCluster),
					"attempt", msg.DeliveryCount,
					"maxDeliver", msg.MaxDeliver,
					"error", err.Error(),
				)
				if b.config.OnError != nil {
					// Safe cast: DeliveryCount is always a small positive number (typically 1-10)
					b.config.OnError(msg.Payload, err, int(msg.DeliveryCount)) //nolint:gosec // safe conversion for small values
				}
			}
		} else {
			// Ack on success
			if ackErr := b.ackMessage(msg); ackErr != nil {
				b.config.Metrics.IncReplayError(msg.Payload.TargetCluster)
				b.config.Metrics.ObserveReplayDuration(msg.Payload.TargetCluster, elapsed)
				if b.config.OnError != nil {
					b.config.OnError(msg.Payload, ackErr, int(msg.DeliveryCount)) //nolint:gosec // safe conversion for small values
				}

				continue
			}
			if retained {
				b.forgetDeadLetters(msg.StreamSequence)
			}
			b.config.Metrics.IncReplaySuccess(msg.Payload.TargetCluster)
			b.config.Metrics.ObserveReplayDuration(msg.Payload.TargetCluster, elapsed)
			if b.config.OnSuccess != nil {
				b.config.OnSuccess(msg.Payload)
			}
		}
	}
}

// after is time.After, or the test seam installed in backoffWait.
func (b *natsBackend) after(d time.Duration) <-chan time.Time {
	if b.backoffWait != nil {
		return b.backoffWait(d)
	}

	return time.After(d)
}

// nakTail NAKs every message in tail; see processMessages for why a
// shutdown NAKs the unprocessed rest of a batch.
func (b *natsBackend) nakTail(tail []ReplayMessage) {
	for _, msg := range tail {
		b.nakMessage(msg, "shutdown", 0)
	}
}

// holdWhileGated keeps a fetched batch with the worker while the gate refuses its cluster,
// asking the gate again every PollInterval.
// It sends nothing to the server: the cluster's lease keeps the parked messages marked in progress,
// so nothing is redelivered or charged a delivery while it waits.
// It returns true once the gate permits execution and false when the worker stops first.
func (b *natsBackend) holdWhileGated(tail []ReplayMessage) bool {
	cluster := tail[0].Payload.TargetCluster
	for !b.config.allows(cluster) {
		select {
		case <-b.stopCh:
			return false
		case <-b.after(b.config.PollInterval):
		}
	}

	return true
}

// settleRetained handles a failed attempt under RetryWhileRetained: a
// dead-letter disposition consumes the poison budget (MaxAttempts) and
// terminates the message once it is exhausted; every other disposition
// asks the server to redeliver after the backoff delay, for as long as the
// stream retains the message.
//
// The budget is released once the Term has been sent, the client call having returned nil.
// A Term that could not be sent keeps it: the message comes back after AckWait,
// and it is terminated again then rather than starting a fresh budget.
// A Term that was sent and never reaches the server brings the message back too,
// and then with a fresh budget and, at its end, a second drop report.
func (b *natsBackend) settleRetained(msg ReplayMessage, err error) {
	disposition := b.config.Classifier(err)
	attempt := int(min(msg.DeliveryCount, 1<<30)) //nolint:gosec // clamped before conversion

	if disposition == DispositionDeadLetter {
		count := b.countDeadLetter(msg.StreamSequence)
		if count >= b.config.MaxAttempts {
			if b.termMessage(msg, "dead-lettered") {
				b.recordDrop(msg, err, types.ReplayDropDeadLetter)
				b.forgetDeadLetters(msg.StreamSequence)
			}

			return
		}
		attempt = count
	}

	delay := calculateBackoff(attempt, b.config.RetryDelay, b.config.MaxRetryDelay)
	b.nakMessage(msg, "retry", delay)
	b.config.Logger.Warn("replay execution failed, will retry",
		"cluster", b.clusterName(msg.Payload.TargetCluster),
		"attempt", msg.DeliveryCount,
		"disposition", disposition.String(),
		"delay", delay.String(),
		"error", err.Error(),
	)
	if b.config.OnError != nil {
		b.config.OnError(msg.Payload, err, attempt)
	}
}

// countDeadLetter increments and returns the dead-letter count for a
// stream sequence.
func (b *natsBackend) countDeadLetter(seq uint64) int {
	b.dlMu.Lock()
	defer b.dlMu.Unlock()

	b.deadLetters[seq]++

	return b.deadLetters[seq]
}

// forgetDeadLetters clears the dead-letter count once the worker has sent a Term
// or an acknowledgement for the message.
func (b *natsBackend) forgetDeadLetters(seq uint64) {
	b.dlMu.Lock()
	delete(b.deadLetters, seq)
	b.dlMu.Unlock()
}

// forgetDeadLettersBelow clears the dead-letter counts of every sequence
// the stream has dropped below firstSeq.
//
// A budget is otherwise released only when this worker sends a Term or an acknowledgement for it,
// so a payload the stream removed some other way — MaxAge, DiscardOld, a
// purge — would keep its entry for as long as the process runs. The
// sequence at firstSeq is still in the stream and is kept; an empty stream
// reports firstSeq as one past its last sequence, which clears everything.
//
// Parameters:
//   - firstSeq: The oldest sequence the stream still holds
func (b *natsBackend) forgetDeadLettersBelow(firstSeq uint64) {
	b.dlMu.Lock()
	defer b.dlMu.Unlock()

	maps.DeleteFunc(b.deadLetters, func(seq uint64, _ int) bool { return seq < firstSeq })
}

// recordDrop reports a drop of a message the worker gave up on; the reason is one of
// the types.ReplayDrop constants.
func (b *natsBackend) recordDrop(msg ReplayMessage, err error, reason string) {
	b.config.observeDrop(msg.Payload, err, reason,
		"attempt", msg.DeliveryCount,
		"maxDeliver", msg.MaxDeliver,
	)
}

// reportDepth publishes the outstanding message count for a cluster as the queue depth gauge,
// resets the cluster's age gauge when that count is zero,
// and releases the dead-letter counts of the sequences below the stream's first sequence, which the same reply carries.
// For a bound replayer it also checks the stream's configuration, which the same reply carries too;
// see checkBoundStream.
// A read that fails, or that Stop cancels, publishes, resets, releases and checks nothing.
// The release covers the whole stream, so each cluster's read releases the counts of both clusters.
func (b *natsBackend) reportDepth(ctx context.Context, cluster types.ClusterID) {
	depth, info, err := b.replayer.clusterDepth(ctx, cluster)
	if err != nil {
		b.config.Logger.Debug("failed to read replay backlog depth",
			"cluster", b.clusterName(cluster),
			"error", err.Error(),
		)

		return
	}
	b.config.Metrics.SetReplayQueueDepth(cluster, depth)
	if depth == 0 {
		// The only reset of the age gauge: the stream keeps a message until it is acknowledged,
		// so a depth of zero means nothing is waiting and nothing is being executed.
		// The fetch loop sets the gauge from its own goroutine,
		// so this zero can land after the age of a message published and taken since the reply was built;
		// the gauge then reads 0 until that message, or the next one, is taken again.
		b.config.observeIdle(cluster)
	}
	b.forgetDeadLettersBelow(info.State.FirstSeq)
	if b.replayer.config.BindExistingStream {
		b.checkBoundStream(info.Config)
	}
}

// checkBoundStream runs the checks a bound stream passed when the replayer was built on the configuration a depth read carries,
// because an administrator can change the stream at any time.
// It logs an error when the stream starts failing them or fails them differently,
// and an info line when it passes them again; it stops nothing and changes nothing.
// The result is the worker's, not a cluster's: the reads of both clusters carry the same stream.
func (b *natsBackend) checkBoundStream(cfg jetstream.StreamConfig) {
	violations := ""
	if err := validateBoundStreamConfig(cfg, b.replayer.config.SubjectPrefix); err != nil {
		violations = err.Error()
	}

	// The housekeeping loops of both clusters call this; the lock covers the comparison and its log line.
	b.boundMu.Lock()
	defer b.boundMu.Unlock()
	if violations == b.boundViolations {
		return
	}
	b.boundViolations = violations
	if violations == "" {
		b.config.Logger.Info("replay stream meets the conditions of a bound stream again",
			"stream", b.replayer.config.StreamName,
		)

		return
	}
	b.config.Logger.Error("replay stream no longer meets the conditions of a bound stream; the worker changes nothing",
		"stream", b.replayer.config.StreamName,
		"violations", violations,
	)
}

// redeliverySchedule builds the server-side redelivery delays for
// unacknowledged messages under RetryWhileRetained: it starts at ackWait,
// which the server also adopts as the consumer's AckWait, and doubles up to
// the larger of ackWait and maxDelay.
func redeliverySchedule(ackWait, maxDelay time.Duration) []time.Duration {
	if ackWait <= 0 {
		ackWait = DefaultNATSReplayerConfig().AckWait
	}
	limit := max(maxDelay, ackWait)
	schedule := make([]time.Duration, 0, maxRedeliverySteps)
	for d := ackWait; len(schedule) < maxRedeliverySteps && d < limit; d = doubleWithin(d, limit) {
		schedule = append(schedule, d)
	}
	if len(schedule) < maxRedeliverySteps {
		schedule = append(schedule, limit)
	}

	return schedule
}

func (b *natsBackend) ackMessage(msg ReplayMessage) error {
	err := msg.Ack()
	if err == nil {
		return nil
	}

	wrapped := fmt.Errorf("helix: failed to ack replay message after successful execution: %w", err)
	b.config.Logger.Error("failed to ack replay message after successful execution",
		"cluster", b.clusterName(msg.Payload.TargetCluster),
		"attempt", msg.DeliveryCount,
		"error", err.Error(),
	)

	return wrapped
}

// nakMessage requests redelivery, after delay when it is positive.
// The delay is a floor: the next attempt runs when a later fetch on the message's queue has delivered it and ended.
func (b *natsBackend) nakMessage(msg ReplayMessage, reason string, delay time.Duration) {
	// A message accepts one acknowledgement: a plain Nak followed by a
	// delayed one would redeliver immediately and fail the second call.
	var err error
	if delay > 0 {
		err = msg.NakWithDelay(delay)
	} else {
		err = msg.Nak()
	}
	if err != nil {
		b.config.Logger.Error("failed to nak replay message",
			"cluster", b.clusterName(msg.Payload.TargetCluster),
			"reason", reason,
			"attempt", msg.DeliveryCount,
			"error", err.Error(),
		)
	}
}

// observeCorrupt records a delivery the replayer could not decode, once it has sent a Term for it or failed to,
// with termErr the error of a Term that could not be sent.
// The log line makes no claim that the server removed the message.
// The worker owns the metrics and the logger, so it reports on the replayer's behalf.
func (b *natsBackend) observeCorrupt(cluster types.ClusterID, streamSeq uint64, decodeErr, termErr error) {
	stream := b.config.streamMetrics()
	stream.IncReplayCorrupt(cluster)
	attrs := []any{
		"cluster", b.clusterName(cluster),
		"streamSequence", streamSeq,
		"error", decodeErr.Error(),
	}
	if termErr != nil {
		stream.IncReplayTermFailed(cluster)
		attrs = append(attrs, "termError", termErr.Error())
	}
	b.config.Logger.Error("corrupt replay message could not be decoded", attrs...)
}

// termMessage sends a Term for a message the worker gave up on and reports
// whether it was sent, the client call having returned nil; the server does not confirm it.
// A Term that could not be sent is counted, because the message may be delivered again.
func (b *natsBackend) termMessage(msg ReplayMessage, reason string) bool {
	if err := msg.Term(); err != nil {
		b.config.streamMetrics().IncReplayTermFailed(msg.Payload.TargetCluster)
		b.config.Logger.Error("failed to terminate replay message",
			"cluster", b.clusterName(msg.Payload.TargetCluster),
			"reason", reason,
			"attempt", msg.DeliveryCount,
			"maxDeliver", msg.MaxDeliver,
			"error", err.Error(),
		)

		return false
	}

	return true
}

// executeOnce executes a single replay attempt, bounded by ExecuteTimeout
// and by ctx.
func (b *natsBackend) executeOnce(ctx context.Context, payload types.ReplayPayload) error {
	ctx, cancel := context.WithTimeout(ctx, b.config.ExecuteTimeout)
	defer cancel()

	return b.execute(ctx, payload)
}

// clusterName returns the display name for the given cluster.
func (b *natsBackend) clusterName(cluster types.ClusterID) string {
	return b.config.ClusterNames.Name(cluster)
}

// NewNATSWorker creates a worker that processes messages from a NATSReplayer.
//
// Parameters:
//   - replayer: The NATS replayer to consume from
//   - execute: Function to execute replay payloads
//   - opts: Optional configuration options
//
// Returns:
//   - *Worker: A new worker instance
//
// For production configuration that should fail fast on invalid inputs,
// use [NewNATSWorkerChecked].
// This constructor replaces an invalid option value with a usable one, as each option documents,
// and keeps an invalid input, such as a nil execute or a replayer not built by [NewNATSReplayer],
// as the error [Worker.Start] returns.
// With valid inputs it keeps, as that error, the [types.OptionError] on [WithRetryPolicy]
// for a retry policy other than the one the first worker built on the replayer fixed;
// see [WithRetryPolicy].
// A worker with such an error changes nothing on the replayer.
// Without one, building the worker installs it as the replayer's observer of corrupt messages,
// and under [RetryWhileRetained] changes how the replayer writes its consumers; see [WithRetryPolicy].
//
// A batch size above the replayer's [WithMaxRequestBatch] is not an error here:
// the worker logs one warning when it is built and each fetch asks for the limit instead.
func NewNATSWorker(replayer *NATSReplayer, execute ExecuteFunc, opts ...WorkerOption) *Worker {
	config := buildWorkerConfig(opts...)
	normalizeWorkerConfig(&config)
	finalizeWorkerConfig(&config)

	if err := validateNATSBatchSize(config.BatchSize, replayer); err != nil {
		// A usable value exists, the limit itself, and every fetch is capped at it,
		// so this constructor reports the mismatch and keeps working.
		config.Logger.Warn("replay worker batch size is above the replayer's request limit; every fetch asks for the limit instead",
			"batchSize", config.BatchSize,
			"error", err.Error(),
		)
	}

	var notBuilt error
	if replayer != nil && replayer.stream == nil {
		notBuilt = errNATSReplayerNotInitialized
	}

	startupErr := joinValidationErrors(
		validateWorkerInputs(replayer != nil, execute),
		notBuilt,
		validateNATSRetryBudget(config.RetryPolicy, replayer),
	)
	if startupErr == nil {
		startupErr = replayer.claimRetryPolicy(config.RetryPolicy)
	}

	return newNATSWorkerWithConfig(config, replayer, execute, startupErr)
}

// NewNATSWorkerChecked creates a worker that processes messages from a
// NATSReplayer and returns a validation error when constructor inputs or
// option values are invalid.
//
// It also rejects a batch size above the replayer's [WithMaxRequestBatch],
// which the server would refuse on every fetch;
// see [WithBatchSize].
// A replayer not built by [NewNATSReplayer] is refused as an option error on the replayer.
// Once every other input is valid,
// a retry policy other than the one the first worker built on the replayer fixed
// is refused as an option error on [WithRetryPolicy]; see [WithRetryPolicy].
// When it returns an error it leaves the replayer as it was.
//
// Parameters:
//   - replayer: The NATS replayer to consume from
//   - execute: Function to execute replay payloads
//   - opts: Optional configuration options
//
// Returns:
//   - *Worker: A new worker instance
//   - error: Joined [types.OptionError] values when one or more inputs are invalid,
//     or the one on WithRetryPolicy when the replayer has the other policy fixed
func NewNATSWorkerChecked(replayer *NATSReplayer, execute ExecuteFunc, opts ...WorkerOption) (*Worker, error) {
	config := buildWorkerConfig(opts...)
	validationErr := joinValidationErrors(
		validateWorkerInputsForChecked(natsWorkerComponent, replayer != nil, execute),
		validateNATSReplayerBuilt(replayer),
		validateWorkerConfigForChecked(config, natsWorkerComponent),
		validateNATSRetryBudget(config.RetryPolicy, replayer),
		validateNATSBatchSize(config.BatchSize, replayer),
	)
	if validationErr != nil {
		return nil, validationErr
	}
	if err := replayer.claimRetryPolicy(config.RetryPolicy); err != nil {
		return nil, err
	}
	finalizeWorkerConfig(&config)

	return newNATSWorkerWithConfig(config, replayer, execute, nil), nil
}

func newNATSWorkerWithConfig(
	config WorkerConfig,
	replayer *NATSReplayer,
	execute ExecuteFunc,
	startupErr error,
) *Worker {
	w := &Worker{
		config:     config,
		execute:    execute,
		stopCh:     make(chan struct{}),
		startupErr: startupErr,
	}

	// Create and inject the NATS backend
	backend := &natsBackend{
		replayer:    replayer,
		config:      &w.config,
		execute:     execute,
		stopCh:      w.stopCh,
		wg:          &w.wg,
		deadLetters: make(map[uint64]int),
		leases: map[types.ClusterID]*natsLease{
			types.ClusterA: newNATSLease(),
			types.ClusterB: newNATSLease(),
		},
	}

	backend.emitter = &w.emitter
	w.backend = backend
	if replayer != nil {
		if ackWait := replayer.config.AckWait; ackWait > 0 && ackWait < recommendedWorkerAckWait {
			config.Logger.Warn("replayer AckWait is short for a replay worker: "+
				"a fetched message can be redelivered before the worker first marks it in progress; raise WithAckWait",
				"ackWait", ackWait.String(),
				"recommended", recommendedWorkerAckWait.String(),
			)
		}
		// A worker that Start will refuse must not change a replayer that another worker or caller may be using.
		if startupErr == nil {
			replayer.setCorruptObserver(backend.observeCorrupt)
			if config.RetryPolicy == RetryWhileRetained {
				replayer.enableRetainedDelivery(
					redeliverySchedule(replayer.config.AckWait, config.MaxRetryDelay),
				)
			}
		}
	}

	return w
}
