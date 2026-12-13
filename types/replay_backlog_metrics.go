package types

// Reasons a replay worker gives when it reports a drop of a payload it gave up on.
// They are the values of the reason label on the per-reason drop series
// reported through [ReplayBacklogMetrics].
const (
	// ReplayDropMaxAttempts: the bounded retry budget was exhausted.
	ReplayDropMaxAttempts = "max_attempts"

	// ReplayDropRetryPoolSaturated: the memory worker's in-flight retry pool
	// was full under the bounded policy, so the payload was dropped instead of
	// queued behind running retries.
	ReplayDropRetryPoolSaturated = "retry_pool_saturated"

	// ReplayDropShutdown: the memory worker stopped
	// while the payload was still queued, waiting to retry, or being attempted.
	ReplayDropShutdown = "shutdown"

	// ReplayDropDeadLetter: the payload was classified as unprocessable often
	// enough to exhaust the poison budget.
	ReplayDropDeadLetter = "dead_letter"

	// ReplayDropRetryWindowExpired: the memory worker's retention window
	// elapsed before the payload could be replayed.
	ReplayDropRetryWindowExpired = "retry_window_expired"

	// ReplayDropRequeueFailed: the memory worker could not put a payload
	// back in its queue after the cluster gate closed between dequeue and
	// execution. The payload still holds its capacity slot and the queues
	// are sized to the full capacity, so this reason marks a broken
	// accounting invariant rather than queue pressure.
	ReplayDropRequeueFailed = "requeue_failed"
)

// ReplayBacklogMetrics is an OPTIONAL interface that [MetricsCollector]
// implementations may satisfy to receive per-cluster replay backlog signals
// from the bundled replay workers.
//
// The workers type-assert on this interface and silently no-op if the
// configured collector does not implement it, so by-hand [MetricsCollector]
// implementations stay source-compatible.
// Bundled collectors (for example contrib/metrics/vm) implement it directly.
//
// Semantics:
//   - SetReplayOldestAge: age of the payload the worker most recently took
//     for execution, computed from the payload's client timestamp.
//     Payloads leave the queue oldest first, so this approximates the age of
//     the backlog head.
//     Reset to 0 when the worker finds the cluster's backlog empty:
//     the memory worker when its queue holds nothing for the cluster,
//     the NATS worker when its periodic read of the stream counts no message for the cluster.
//     Between takes the gauge keeps its last value and does not advance:
//     while a cluster's gate is closed, or while every message waits for redelivery,
//     it reads the age the last taken message had when it was taken.
//     A NATS worker whose read of the stream fails leaves the gauge where it was.
//     A NATS worker's read that counts no message can reset the gauge
//     after a message published since the server answered that read has been taken:
//     the gauge then reads 0 until that message, or the next one, is taken again.
//     Read it together with the queue depth gauge.
//   - IncReplayWorkerDropped: incremented for each drop the worker reports,
//     labelled with one of the ReplayDrop reason constants.
//     It counts reports: the NATS worker can report one message more than once,
//     and the count then includes it each time (see the replay package's WithOnDrop).
//     Unlike the replay_dropped_total series it never counts enqueue
//     failures.
type ReplayBacklogMetrics interface {
	// SetReplayOldestAge sets the backlog-head age gauge for a cluster.
	// Metric: [prefix]_replay_oldest_age_seconds{cluster="..."}
	SetReplayOldestAge(cluster ClusterID, seconds float64)

	// IncReplayWorkerDropped increments the per-reason worker drop counter.
	// Metric: [prefix]_replay_worker_dropped_total{cluster="...",reason="..."}
	IncReplayWorkerDropped(cluster ClusterID, reason string)
}
