package replay

import (
	"errors"
	"time"

	"github.com/arloliu/helix/types"
)

// defaultRetryWindow is how long the memory worker keeps retrying a payload
// under [RetryWhileRetained] before giving up.
// It matches the default NATS stream MaxAge so both backends offer the same
// survival window out of the box.
const defaultRetryWindow = 24 * time.Hour

// ReplayDisposition is what a worker does with a payload whose attempt failed.
//
// A [ReplayClassifier] maps the execution error to one of these values.
// The distinction only matters under [RetryWhileRetained]; the bounded policy
// counts every failed attempt the same way.
type ReplayDisposition int

const (
	// DispositionRetry is the default for errors the classifier does not
	// recognise: the payload is retried on the backoff schedule.
	// It never consumes the poison budget.
	DispositionRetry ReplayDisposition = iota

	// DispositionDefer means the target cluster could not be reached.
	// The payload is retried on the backoff schedule for as long as it is
	// retained.
	// It never consumes the poison budget.
	DispositionDefer

	// DispositionDeadLetter means the statement itself cannot be processed,
	// for example because its target cluster is unknown.
	// Each such attempt consumes one unit of the poison budget, MaxAttempts
	// on either backend.
	// When the budget is exhausted the payload is dropped through OnDrop.
	DispositionDeadLetter
)

// String returns the disposition name used in log output.
func (d ReplayDisposition) String() string {
	switch d {
	case DispositionRetry:
		return "retry"
	case DispositionDefer:
		return "defer"
	case DispositionDeadLetter:
		return "dead-letter"
	default:
		return "unknown"
	}
}

// ReplayRetryPolicy selects how a worker budgets failed replay attempts.
type ReplayRetryPolicy int

const (
	// RetryBounded gives a payload MaxAttempts attempts on the memory worker
	// or MaxDeliver deliveries on the NATS worker, then drops it through
	// OnDrop. It was the default before RetryWhileRetained existed and is
	// kept for callers that prefer a short, fixed retry buffer.
	// With default settings the backoff between a payload's attempts totals about 1.5 seconds on the memory worker.
	// The NATS worker asks the server for the same delays, and each retry then waits for a fetch to deliver it,
	// which takes the total to between 2 and 3 seconds for a message alone in its queue.
	// Either way a payload only survives an outage of a few seconds.
	//
	// On NATS every worker on a stream must run the same policy,
	// and a replayer refuses a worker of the other policy once its first worker is built; see [WithRetryPolicy].
	RetryBounded ReplayRetryPolicy = iota

	// RetryWhileRetained is the default: a payload is retried for as long as
	// it is retained, the worker's RetryWindow on the memory backend, the
	// stream's MaxAge on the NATS backend.
	// Only [DispositionDeadLetter] attempts consume the attempt budget, which
	// is MaxAttempts on both backends; the NATS replayer's MaxDeliver is not
	// used.
	//
	// The memory worker holds the payload's queue slot for its whole
	// lifetime, so queue capacity bounds queued, executing, and waiting
	// payloads together and new admissions fail with
	// [types.ErrReplayQueueFull] when the backlog is full.
	// Building a NATS worker under this policy makes its replayer write its consumers with unlimited deliveries,
	// each at the next fetch from it,
	// and the worker asks the server to redeliver a failed message after the backoff delay.
	// Every worker on a stream must run the same policy,
	// and a replayer refuses a worker of the other policy once its first worker is built; see [WithRetryPolicy].
	RetryWhileRetained
)

// valid reports whether p is one of the defined policies.
func (p ReplayRetryPolicy) valid() bool {
	return p == RetryBounded || p == RetryWhileRetained
}

// ReplayClassifier maps a replay execution error to a [ReplayDisposition].
//
// Unknown errors should map to [DispositionRetry]; the worker never
// dead-letters a payload the classifier did not explicitly reject.
type ReplayClassifier func(err error) ReplayDisposition

// DefaultReplayClassifier is the classifier a worker uses when none is set
// through [WithReplayClassifier].
//
// It relies on the typed sentinels the bundled adapters produce:
//   - [types.ErrClusterUnreachable] -> [DispositionDefer]
//   - [types.ErrInvalidCluster] -> [DispositionDeadLetter]
//   - [types.ErrInvalidTimestamp] -> [DispositionDeadLetter]
//   - anything else -> [DispositionRetry]
//
// Parameters:
//   - err: The error returned by the worker's ExecuteFunc
//
// Returns:
//   - ReplayDisposition: What the worker should do with the payload
func DefaultReplayClassifier(err error) ReplayDisposition {
	switch {
	case errors.Is(err, types.ErrClusterUnreachable):
		return DispositionDefer
	case errors.Is(err, types.ErrInvalidCluster), errors.Is(err, types.ErrInvalidTimestamp):
		return DispositionDeadLetter
	default:
		return DispositionRetry
	}
}

// WithRetryPolicy selects the retry policy for a worker.
//
// The default is [RetryWhileRetained], which survives cluster outages
// that fit within the retention window.
// Choose [RetryBounded] to give up after [WorkerConfig.MaxAttempts]
// attempts as workers did before the retained policy became the default.
//
// On NATS the policy decides the delivery limit of consumers that every process on the stream shares,
// and the limit in force is the one written last.
// Run one policy on a stream, and stop every worker on it before changing the policy:
// under a limit a RetryBounded process wrote, the server stops delivering a message a RetryWhileRetained worker still means to retry.
// A NATS worker logs an Error line when a consumer it has written holds another limit than its own.
// That check only reports, in the log and through [types.ReplayConsumerMetrics]; it changes nothing on the server.
//
// Within one process a [NATSReplayer] enforces one policy:
// the first NATS worker built on it fixes the policy, whether or not that worker is ever started,
// and nothing resets it, neither stopping the worker nor closing the replayer.
// A later worker with the other policy is refused:
// [NewNATSWorkerChecked] returns a [types.OptionError] on WithRetryPolicy,
// and [NewNATSWorker] keeps that error for [Worker.Start].
// A refused worker changes nothing on the replayer.
// To change the policy in one process, stop every worker and build a new replayer.
//
// Parameters:
//   - p: The policy to apply
//
// Returns:
//   - WorkerOption: Configuration option
func WithRetryPolicy(p ReplayRetryPolicy) WorkerOption {
	return func(c *WorkerConfig) {
		c.RetryPolicy = p
	}
}

// WithRetryWindow bounds how long the memory worker keeps retrying a payload
// under [RetryWhileRetained], measured from its first attempt.
//
// Memory only; the NATS backend is bounded by the stream's MaxAge instead.
// Default: 24 hours.
//
// Parameters:
//   - d: The window; values <= 0 fall back to the default
//
// Returns:
//   - WorkerOption: Configuration option
func WithRetryWindow(d time.Duration) WorkerOption {
	return func(c *WorkerConfig) {
		c.RetryWindow = d
	}
}

// WithReplayClassifier replaces [DefaultReplayClassifier] for a worker.
//
// Use it when a custom ExecuteFunc produces errors the default classifier
// does not recognise.
// A nil classifier keeps the default.
// The classifier is called on a worker goroutine after a failed attempt,
// so it must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
//
// Parameters:
//   - fn: The classifier to use
//
// Returns:
//   - WorkerOption: Configuration option
func WithReplayClassifier(fn ReplayClassifier) WorkerOption {
	return func(c *WorkerConfig) {
		if fn != nil {
			c.Classifier = fn
		}
	}
}
