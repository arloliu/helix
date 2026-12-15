package policy

import (
	"time"

	"github.com/arloliu/helix/types"
)

const defaultLatencyAbsoluteMax = 2 * time.Second

// LatencyCircuitBreaker extends CircuitBreaker with latency awareness.
//
// In addition to tracking consecutive errors, this policy also treats
// slow responses (latency > absoluteMax) as "soft failures". This helps
// detect degraded clusters that are technically responding but too slow
// to be useful.
//
// This policy implements the LatencyRecorder interface, which means the
// Helix client automatically calls RecordLatency() after successful read
// operations. No manual integration is required.
//
// A latency sample needs a read that succeeds slowly, so absoluteMax only
// has an effect below the client's helix.WithClusterReadTimeout: a leg that
// deadline cuts off returns types.ErrClusterTimeout and is counted as an
// ordinary hard failure instead.
// Set absoluteMax at or above that deadline and the latency branch never
// fires, leaving this policy behaving exactly like the embedded
// CircuitBreaker.
// Iterator reads and every write path likewise produce no latency sample;
// see the LatencyCircuitBreaker section of docs/strategy-policy.md.
//
// LatencyCircuitBreaker is also the only built-in failover policy that
// implements the route-veto interface (see [LatencyCircuitBreaker.VetoRoute]
// and [helix.WithRouteVeto]); the embedded CircuitBreaker does not.
//
// Example:
//
//	lcb := policy.NewLatencyCircuitBreaker(
//	    policy.WithLatencyAbsoluteMax(2 * time.Second),
//	    policy.WithLatencyThreshold(3),
//	)
//
//	client, _ := helix.NewCQLClient(ctx, sessionA, sessionB,
//	    helix.WithFailoverPolicy(lcb),
//	)
//	// Latency is recorded automatically on each read!
//
// Zero value: a bare LatencyCircuitBreaker{} never panics — every method is
// safe to call — but it is not functionally a circuit breaker: the embedded
// *CircuitBreaker is nil until one of the constructors runs. CircuitBreaker
// is embedded by pointer (not by value) so that copying a LatencyCircuitBreaker
// value only copies the pointer, not CircuitBreaker's mutexes/atomics —
// copying it, even before first use, would otherwise trip `go vet`
// copylocks and break existing external composite literals/selectors that
// depend on the pointer field shape. Because the embed can be nil, every
// method that forwards to the embedded breaker is an explicit wrapper with
// a nil guard rather than a compiler-promoted method: promotion would
// dereference the nil embed and panic, so the guard is what the zero value
// is safe by. Each such method says so in its own godoc.
//
// Removing a wrapper to "let promotion supply it" therefore changes
// behaviour rather than saving a line. Use one of the constructors
// (NewLatencyCircuitBreaker / NewLatencyCircuitBreakerChecked) to get a
// fully configured, functional LatencyCircuitBreaker.
type LatencyCircuitBreaker struct {
	*CircuitBreaker
	absoluteMax time.Duration
}

// LatencyCircuitBreakerOption configures a LatencyCircuitBreaker policy.
type LatencyCircuitBreakerOption func(*LatencyCircuitBreaker)

// WithLatencyAbsoluteMax sets the latency threshold for soft failures.
//
// If a successful operation takes longer than this duration, it is
// treated as a failure for circuit breaker purposes.
//
// Only a read that succeeds is measured.
// Under helix.WithClusterReadTimeout(t), a leg slower than t is cut off and counted as an ordinary failure,
// so t must be strictly greater than this duration for it to have any effect;
// with t at or below it, the breaker behaves exactly like [CircuitBreaker].
// An iterator from Query.Iter or Query.IterContext is never measured: its clean close counts as a success however long its pages took.
//
// Default: 2s
//
// Parameters:
//   - d: Maximum acceptable latency
//
// Returns:
//   - LatencyCircuitBreakerOption: Configuration option
func WithLatencyAbsoluteMax(d time.Duration) LatencyCircuitBreakerOption {
	return func(l *LatencyCircuitBreaker) {
		l.absoluteMax = d
	}
}

// WithLatencyThreshold sets the number of consecutive failures before failover.
//
// This applies to both hard failures (errors) and soft failures (slow responses).
//
// Default: 3
//
// Parameters:
//   - n: Number of failures required
//
// Returns:
//   - LatencyCircuitBreakerOption: Configuration option
func WithLatencyThreshold(n int) LatencyCircuitBreakerOption {
	return func(l *LatencyCircuitBreaker) {
		if n > maxInt32 {
			l.threshold = 0
			return
		}
		l.threshold = n
	}
}

// WithLatencyFailoverBelowThreshold lets a failed read retry on the other
// cluster while the breaker is still closed. See
// [WithFailoverBelowThreshold] for the semantics.
//
// Default: false (the legacy v1 behaviour; a client logs a startup warning
// while it is in effect).
//
// Parameters:
//   - enabled: true to fail over below the threshold
//
// Returns:
//   - LatencyCircuitBreakerOption: Configuration option
func WithLatencyFailoverBelowThreshold(enabled bool) LatencyCircuitBreakerOption {
	return func(l *LatencyCircuitBreaker) {
		l.failoverBelowThreshold = enabled
	}
}

// WithLatencyResetTimeout sets how long an open breaker waits after its last
// failure before the client's recovery probe may test the cluster.
//
// A zero value leaves a client using helix.WithRouteVeto with no way to
// reopen a vetoed cluster but a failover leg from the other one, and the
// client warns about the combination at startup.
//
// Default: 30s
//
// Parameters:
//   - d: Reset timeout duration; 0 disables probing
//
// Returns:
//   - LatencyCircuitBreakerOption: Configuration option
func WithLatencyResetTimeout(d time.Duration) LatencyCircuitBreakerOption {
	return func(l *LatencyCircuitBreaker) {
		l.resetTimeout = d
	}
}

// WithLatencyMetrics sets the metrics collector for the latency circuit breaker.
//
// Without this option the circuit breaker uses a no-op collector, so circuit
// trip events are never recorded. Provide a real collector in production to
// observe open/close transitions.
//
// Parameters:
//   - m: The metrics collector
//
// Returns:
//   - LatencyCircuitBreakerOption: Configuration option
func WithLatencyMetrics(m types.MetricsCollector) LatencyCircuitBreakerOption {
	return func(l *LatencyCircuitBreaker) {
		if m == nil {
			return
		}
		l.metrics = m
		l.metricsExplicit = true
	}
}

// WithLatencyLogger sets the logger for the latency circuit breaker.
//
// Without this option the circuit breaker uses a no-op logger, so circuit
// trip/close events are never logged. Provide a real logger in production.
//
// Parameters:
//   - log: The logger
//
// Returns:
//   - LatencyCircuitBreakerOption: Configuration option
func WithLatencyLogger(log types.Logger) LatencyCircuitBreakerOption {
	return func(l *LatencyCircuitBreaker) {
		if log == nil {
			return
		}
		l.logger = log
		l.loggerExplicit = true
	}
}

// NewLatencyCircuitBreaker creates a new LatencyCircuitBreaker policy.
//
// Defaults:
//   - absoluteMax: 2s
//   - threshold: 3 (inherited from CircuitBreaker)
//   - resetTimeout: 30s (inherited from CircuitBreaker)
//
// Parameters:
//   - opts: Optional configuration options
//
// Returns:
//   - *LatencyCircuitBreaker: A new latency-aware circuit breaker policy
//
// For production configuration that should fail fast on invalid option values,
// use [NewLatencyCircuitBreakerChecked].
func NewLatencyCircuitBreaker(opts ...LatencyCircuitBreakerOption) *LatencyCircuitBreaker {
	l := newLatencyCircuitBreakerWithDefaults()
	applyLatencyCircuitBreakerOptions(l, opts...)
	normalizeLatencyCircuitBreakerForLegacy(l)
	finalizeCircuitBreaker(l.CircuitBreaker)

	return l
}

// NewLatencyCircuitBreakerChecked creates a new LatencyCircuitBreaker policy
// and returns a validation error when any option value is invalid.
//
// Parameters:
//   - opts: Optional configuration options
//
// Returns:
//   - *LatencyCircuitBreaker: A new latency-aware circuit breaker policy
//   - error: Joined [types.OptionError] values when one or more options are invalid
func NewLatencyCircuitBreakerChecked(opts ...LatencyCircuitBreakerOption) (*LatencyCircuitBreaker, error) {
	l := newLatencyCircuitBreakerWithDefaults()
	applyLatencyCircuitBreakerOptions(l, opts...)
	if err := validateLatencyCircuitBreaker(l); err != nil {
		return nil, err
	}
	finalizeCircuitBreaker(l.CircuitBreaker)

	return l, nil
}

func newLatencyCircuitBreakerWithDefaults() *LatencyCircuitBreaker {
	return &LatencyCircuitBreaker{
		CircuitBreaker: newCircuitBreakerWithDefaults(),
		absoluteMax:    defaultLatencyAbsoluteMax,
	}
}

func applyLatencyCircuitBreakerOptions(l *LatencyCircuitBreaker, opts ...LatencyCircuitBreakerOption) {
	for _, opt := range opts {
		opt(l)
	}
}

func validateLatencyCircuitBreaker(l *LatencyCircuitBreaker) error {
	errList := make([]error, 0, 3)

	if l.absoluteMax <= 0 {
		errList = append(errList, optionErrPositiveDuration(latencyCircuitComponent, "WithLatencyAbsoluteMax"))
	}
	if l.threshold <= 0 || l.threshold > maxInt32 {
		errList = append(errList, optionErrInt32Range(latencyCircuitComponent, "WithLatencyThreshold"))
	}
	if l.resetTimeout < 0 {
		errList = append(errList, optionErrNonNegativeDuration(latencyCircuitComponent, "WithLatencyResetTimeout"))
	}

	return joinValidationErrors(errList)
}

func normalizeLatencyCircuitBreakerForLegacy(l *LatencyCircuitBreaker) {
	normalizeCircuitBreakerForLegacy(l.CircuitBreaker)

	if l.absoluteMax <= 0 {
		l.absoluteMax = defaultLatencyAbsoluteMax
	}
}

// RecordLatency checks if the operation latency exceeds the absolute maximum.
//
// If latency > absoluteMax, this is treated as a "soft failure" and
// RecordFailure() is called internally. Otherwise, RecordSuccess() is called
// to reset the failure counter.
//
// A client configured with this policy calls it after every successful
// read other than an iterator; see [WithLatencyAbsoluteMax] for when a
// slow read never gets here.
//
// Parameters:
//   - cluster: The cluster that was accessed
//   - latency: The operation latency
func (l *LatencyCircuitBreaker) RecordLatency(cluster types.ClusterID, latency time.Duration) {
	if latency > l.absoluteMax {
		l.RecordFailure(cluster)
	} else {
		l.RecordSuccess(cluster)
	}
}

// VetoRoute reports whether reads should be routed away from cluster
// because its breaker is open. It implements the optional route-veto
// interface a helix client consults after the read strategy's selection
// (see helix.WithRouteVeto); it reads an atomic snapshot of the open state
// and takes no lock. A zero-value LatencyCircuitBreaker (nil embedded
// *CircuitBreaker) never vetoes.
//
// Parameters:
//   - cluster: The cluster the read strategy selected
//
// Returns:
//   - bool: true while the breaker for cluster is open
func (l *LatencyCircuitBreaker) VetoRoute(cluster types.ClusterID) bool {
	if l.CircuitBreaker == nil {
		return false
	}
	state := l.stateFor(cluster)
	if state == nil {
		return false
	}

	return state.open.Load()
}

// FailoverBelowThreshold reports the [WithLatencyFailoverBelowThreshold]
// setting. A zero-value LatencyCircuitBreaker (nil embedded
// *CircuitBreaker) reports false.
//
// Returns:
//   - bool: true when a failed read below the threshold may fail over
func (l *LatencyCircuitBreaker) FailoverBelowThreshold() bool {
	if l.CircuitBreaker == nil {
		return false
	}

	return l.CircuitBreaker.FailoverBelowThreshold()
}

// TryBeginFailoverProbe reserves an open breaker for one recovery probe.
// See [CircuitBreaker.TryBeginFailoverProbe]. A zero-value
// LatencyCircuitBreaker (nil embedded *CircuitBreaker) never reserves.
//
// Parameters:
//   - cluster: The cluster to probe
//
// Returns:
//   - uint64: The reservation token
//   - bool: true when a probe should run now
func (l *LatencyCircuitBreaker) TryBeginFailoverProbe(cluster types.ClusterID) (uint64, bool) {
	if l.CircuitBreaker == nil {
		return 0, false
	}

	return l.CircuitBreaker.TryBeginFailoverProbe(cluster)
}

// CompleteFailoverProbe settles a probe reservation. See
// [CircuitBreaker.CompleteFailoverProbe]. A zero-value
// LatencyCircuitBreaker (nil embedded *CircuitBreaker) safely no-ops.
//
// Parameters:
//   - cluster: The cluster that was probed
//   - token: The reservation token
//   - outcome: What the probe found
func (l *LatencyCircuitBreaker) CompleteFailoverProbe(cluster types.ClusterID, token uint64, outcome types.ProbeOutcome) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.CompleteFailoverProbe(cluster, token, outcome)
}

// ProbeScheduled reports whether a client's recovery probe can ever reserve
// this breaker. See [CircuitBreaker.ProbeScheduled]. A zero-value
// LatencyCircuitBreaker (nil embedded *CircuitBreaker) reports false.
//
// Returns:
//   - bool: true when the reset timeout is positive
func (l *LatencyCircuitBreaker) ProbeScheduled() bool {
	if l.CircuitBreaker == nil {
		return false
	}

	return l.CircuitBreaker.ProbeScheduled()
}

// AbsoluteMax returns the configured latency threshold.
//
// Returns:
//   - time.Duration: The absolute maximum latency threshold
func (l *LatencyCircuitBreaker) AbsoluteMax() time.Duration {
	return l.absoluteMax
}

// ShouldFailover returns true while the breaker is open or half-open,
// and otherwise the [WithFailoverBelowThreshold] setting. See
// [CircuitBreaker.ShouldFailover] for the full semantics. A zero-value
// LatencyCircuitBreaker (nil embedded *CircuitBreaker) safely returns
// false.
//
// Parameters:
//   - cluster: The cluster that failed
//   - err: The error (unused)
//
// Returns:
//   - bool: true if failover should occur
func (l *LatencyCircuitBreaker) ShouldFailover(cluster types.ClusterID, err error) bool {
	if l.CircuitBreaker == nil {
		return false
	}

	return l.CircuitBreaker.ShouldFailover(cluster, err)
}

// RecordFailure increments the failure counter for a cluster. See
// [CircuitBreaker.RecordFailure]. A zero-value LatencyCircuitBreaker (nil
// embedded *CircuitBreaker) safely no-ops.
//
// Parameters:
//   - cluster: The cluster that failed
func (l *LatencyCircuitBreaker) RecordFailure(cluster types.ClusterID) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.RecordFailure(cluster)
}

// RecordSuccess resets the failure counter for a cluster. See
// [CircuitBreaker.RecordSuccess]. A zero-value LatencyCircuitBreaker (nil
// embedded *CircuitBreaker) safely no-ops.
//
// Parameters:
//   - cluster: The cluster that succeeded
func (l *LatencyCircuitBreaker) RecordSuccess(cluster types.ClusterID) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.RecordSuccess(cluster)
}

// Failures returns the current failure count for a cluster. See
// [CircuitBreaker.Failures]. A zero-value LatencyCircuitBreaker (nil
// embedded *CircuitBreaker) safely returns 0.
//
// Parameters:
//   - cluster: The cluster to check
//
// Returns:
//   - int: Number of consecutive failures
func (l *LatencyCircuitBreaker) Failures(cluster types.ClusterID) int {
	if l.CircuitBreaker == nil {
		return 0
	}

	return l.CircuitBreaker.Failures(cluster)
}

// SetClusterNames sets custom display names for clusters in log messages.
// See [CircuitBreaker.SetClusterNames]. A zero-value LatencyCircuitBreaker
// (nil embedded *CircuitBreaker) safely no-ops.
//
// Parameters:
//   - names: The cluster names to use in log messages
func (l *LatencyCircuitBreaker) SetClusterNames(names types.ClusterNames) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.SetClusterNames(names)
}

// MetricsConfigured reports whether the metrics collector was explicitly
// set via [WithLatencyMetrics]. See [CircuitBreaker.MetricsConfigured]. A
// zero-value LatencyCircuitBreaker (nil embedded *CircuitBreaker) safely
// returns false.
//
// Returns:
//   - bool: true if WithLatencyMetrics was called at construction time
func (l *LatencyCircuitBreaker) MetricsConfigured() bool {
	if l.CircuitBreaker == nil {
		return false
	}

	return l.CircuitBreaker.MetricsConfigured()
}

// SetMetrics replaces the metrics collector. See
// [CircuitBreaker.SetMetrics]. A zero-value LatencyCircuitBreaker (nil
// embedded *CircuitBreaker) safely no-ops.
//
// Parameters:
//   - m: The metrics collector to use
func (l *LatencyCircuitBreaker) SetMetrics(m types.MetricsCollector) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.SetMetrics(m)
}

// SetEventEmitter sets the cluster event emitter used for circuit
// breaker open/close notifications. See [CircuitBreaker.SetEventEmitter]
// for the full contract. A zero-value LatencyCircuitBreaker (nil
// embedded *CircuitBreaker) safely no-ops, mirroring SetMetrics.
//
// Parameters:
//   - em: The event emitter; nil disables emission
func (l *LatencyCircuitBreaker) SetEventEmitter(em types.ClusterEventEmitter) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.SetEventEmitter(em)
}

// LoggerConfigured reports whether the logger was explicitly set via
// [WithLatencyLogger]. See [CircuitBreaker.LoggerConfigured]. A zero-value
// LatencyCircuitBreaker (nil embedded *CircuitBreaker) safely returns false.
//
// Returns:
//   - bool: true if WithLatencyLogger was called at construction time
func (l *LatencyCircuitBreaker) LoggerConfigured() bool {
	if l.CircuitBreaker == nil {
		return false
	}

	return l.CircuitBreaker.LoggerConfigured()
}

// SetLogger replaces the logger. See [CircuitBreaker.SetLogger]. A
// zero-value LatencyCircuitBreaker (nil embedded *CircuitBreaker) safely
// no-ops.
//
// Parameters:
//   - log: The logger to use
func (l *LatencyCircuitBreaker) SetLogger(log types.Logger) {
	if l.CircuitBreaker == nil {
		return
	}

	l.CircuitBreaker.SetLogger(log)
}
