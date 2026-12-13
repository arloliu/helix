package helix

import (
	"context"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/arloliu/helix/adapter/cql"
	"github.com/arloliu/helix/internal/logging"
	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/internal/typeutil"
	"github.com/arloliu/helix/replay"
	"github.com/arloliu/helix/types"
)

// autoInjectMetricsAndLogger threads the client-level metrics and logger
// into components that opt into auto-injection via the [Instrumentable] /
// [LoggerSetter] interfaces.
//
// The replay worker auto-injects metrics so worker-side replay metrics
// land in the same collector the client uses. Write strategies follow the
// same pattern — AdaptiveDualWrite emits IncWriteError + Warn from its
// fire-and-forget background goroutine, which would otherwise hit a
// NopMetrics / NopLogger and be invisible.
func autoInjectMetricsAndLogger(config *ClientConfig) {
	if config.Metrics != nil {
		if config.ReplayWorker != nil {
			if mw, ok := config.ReplayWorker.(Instrumentable); ok && !mw.MetricsConfigured() {
				mw.SetMetrics(config.Metrics)
			}
		}
		if !typeutil.IsNilInterface(config.ReadStrategy) {
			if rs, ok := config.ReadStrategy.(Instrumentable); ok && !rs.MetricsConfigured() {
				rs.SetMetrics(config.Metrics)
			}
		}
		if config.WriteStrategy != nil {
			if ws, ok := config.WriteStrategy.(Instrumentable); ok && !ws.MetricsConfigured() {
				ws.SetMetrics(config.Metrics)
			}
		}
		if config.FailoverPolicy != nil {
			if fp, ok := config.FailoverPolicy.(Instrumentable); ok && !fp.MetricsConfigured() {
				fp.SetMetrics(config.Metrics)
			}
		}
	}

	if config.Logger != nil {
		if config.WriteStrategy != nil {
			if ws, ok := config.WriteStrategy.(LoggerSetter); ok {
				ws.SetLogger(config.Logger)
			}
		}
		if config.FailoverPolicy != nil {
			if fp, ok := config.FailoverPolicy.(LoggerSetter); ok {
				fp.SetLogger(config.Logger)
			}
		}
	}
}

// warnNoEffectOptions logs one warning per option that the rest of the
// configuration renders inert, one per legacy default that a configured
// component could improve on (such as a failover policy that can veto
// routes while WithRouteVeto is off), and one for a route veto that nothing
// but a failover leg can lift (see warnRouteVeto), so a
// misconfiguration is discovered at startup rather than during an incident.
func warnNoEffectOptions(config *ClientConfig) {
	if config.MirrorReplayer != nil && !config.mirrorTargetSet {
		config.Logger.Warn("WithMirrorReplayer has no effect without WithMirror; failed mirror writes are only retried in target mode")
	}
	if config.RecoveryProbe != nil && !config.recoveryProbeOff {
		pr, fp := probeReporters(config)
		if pr == nil && fp == nil {
			config.Logger.Warn("WithRecoveryProbe has no effect: neither the write strategy nor the failover policy asks for probes, so no probe will run")
		}
	}
	if reporter, ok := config.FailoverPolicy.(FailoverBelowThresholdReporter); ok && !reporter.FailoverBelowThreshold() {
		config.Logger.Warn("the failover policy returns the first threshold-1 read failures to the caller (the v1 default); " +
			"enable failover below the threshold with the policy's WithFailoverBelowThreshold(true) or WithLatencyFailoverBelowThreshold(true)")
	}
	if !config.AutoMemoryWorker && config.ReplayWorker != nil && (config.TopologyWatcher != nil || config.ReplayGate != nil) {
		config.Logger.Warn("replay gating could not be applied or verified for the supplied replay worker: " +
			"pass replay.WithClusterGate when building it so drain and WithReplayGate hold replay back")
	}
	warnRouteVeto(config)
}

// warnRouteVeto logs the one warning that fits the route veto's
// configuration: that the veto cannot take effect, that it is available but
// off, or — the three ways a vetoed cluster is left with no closer but a
// failover leg from the other cluster — that the recovery probe is disabled,
// that the failover policy cannot be reserved for a probe, or that it
// schedules none.
func warnRouteVeto(config *ClientConfig) {
	_, canVeto := config.FailoverPolicy.(RouteVeto)
	_, canProbe := config.FailoverPolicy.(FailoverProbeReporter)
	schedule, reportsSchedule := config.FailoverPolicy.(FailoverProbeScheduleReporter)
	switch {
	case config.RouteVeto && !canVeto:
		config.Logger.Warn("WithRouteVeto has no effect: the failover policy cannot veto routes")
	case !config.RouteVeto && canVeto:
		config.Logger.Warn("the failover policy can veto routes but WithRouteVeto is off (the v1 default): " +
			"reads keep going to a cluster whose breaker is open; enable it with WithRouteVeto(true)")
	case config.RouteVeto && canVeto && config.recoveryProbeOff:
		// A vetoed cluster receives no ordinary or fallback read, so the
		// policy's RecordSuccess is reached only by a failover leg from
		// the other cluster; without the probe nothing else closes it.
		config.Logger.Warn("WithRecoveryProbeDisabled with WithRouteVeto on (also set by WithBehaviorProfile(Safe)): " +
			"a vetoed cluster is reopened only by a recovery probe or by a failover leg landing on it, " +
			"so a breaker that opens while the other cluster stays healthy never closes and reads stay single-cluster; " +
			"drop WithRecoveryProbeDisabled or set WithRouteVeto(false)")
	case config.RouteVeto && canVeto && !canProbe:
		// The probe runs, but it has no reservation to make against this
		// policy, so it can never close the breaker that vetoed.
		config.Logger.Warn("WithRouteVeto on (also set by WithBehaviorProfile(Safe)) with a failover policy the recovery probe cannot reserve " +
			"(it does not implement helix.FailoverProbeReporter): " +
			"a vetoed cluster is reopened only by a recovery probe or by a failover leg landing on it, " +
			"so a breaker that opens while the other cluster stays healthy never closes and reads stay single-cluster; " +
			"implement FailoverProbeReporter on the policy or set WithRouteVeto(false)")
	case config.RouteVeto && canVeto && reportsSchedule && !schedule.ProbeScheduled():
		// A zero reset timeout makes TryBeginFailoverProbe always refuse,
		// which strands a vetoed cluster exactly as a disabled probe does.
		config.Logger.Warn("WithResetTimeout(0) or WithLatencyResetTimeout(0) with WithRouteVeto on (also set by WithBehaviorProfile(Safe)): " +
			"the failover policy schedules no recovery probe, and a vetoed cluster is reopened only by a recovery probe " +
			"or by a failover leg landing on it, " +
			"so a breaker that opens while the other cluster stays healthy never closes and reads stay single-cluster; " +
			"set a positive reset timeout or set WithRouteVeto(false)")
	}
}

// warnMissingLegDeadlines logs one warning per leg deadline a dual-cluster
// client left unset.
// Without a leg deadline a leg is bounded only by the caller's context, so
// a cluster that accepts connections and then never answers is attributed
// to the caller rather than to itself: it never fails over, never trips a
// breaker, and never appears in the per-cluster error counters.
// A single-cluster client is never warned, because neither option applies
// to it — a leg there has no alternative cluster to preserve budget for —
// which is why dual is tested here rather than at the call site.
func warnMissingLegDeadlines(config *ClientConfig, dual bool) {
	if !dual {
		return
	}
	if config.ClusterReadTimeout <= 0 {
		config.Logger.Warn("dual-cluster mode with no ClusterReadTimeout: " +
			"a read leg that never answers is bounded only by the caller's context and is never attributed to the cluster; " +
			"set one with WithClusterReadTimeout")
	}
	if config.ClusterWriteTimeout <= 0 {
		config.Logger.Warn("dual-cluster mode with no ClusterWriteTimeout: " +
			"a write leg that never answers is bounded only by the caller's context and is never attributed to the cluster; " +
			"set one with WithClusterWriteTimeout")
	}
}

// createEventDispatcher installs the client's event dispatcher when a handler
// is registered, and does nothing otherwise.
//
// NewCQLClient calls this before mirror setup so the mirror error handler can
// capture the dispatcher when it is built. Delivery does not begin here: the
// dispatcher buffers events until startEventDelivery runs, which happens after
// the constructor's last step that can fail, so an error path never leaves a
// delivery goroutine behind.
func (c *CQLClient) createEventDispatcher() {
	config := c.config
	if config.OnClusterEvent == nil {
		return
	}

	c.runtime.events = newEventDispatcher(config.OnClusterEvent, config.Logger)
	// Attach the optional drop-total metric. The dispatcher reconciles it
	// from its own goroutine, never from the emit hot path, so an
	// arbitrary collector implementation cannot slow emitters down.
	if cem, ok := config.Metrics.(types.ClusterEventMetrics); ok {
		c.runtime.events.metrics = cem
	}
}

// orderedClusterEventKinds lists every cluster event kind in the order
// docs/cluster-events.md documents them. eventKindUnreachable's switch is
// exhaustive-lint enforced, so adding a kind to types without classifying
// it here fails lint.
var orderedClusterEventKinds = []types.ClusterEventKind{
	types.EventFailover,
	types.EventReadDivergence,
	types.EventReadRouteChanged,
	types.EventCircuitBreakerOpen,
	types.EventCircuitBreakerClosed,
	types.EventWriteDegraded,
	types.EventWriteRecovered,
	types.EventWriteFlapping,
	types.EventDrainEntered,
	types.EventDrainExited,
	types.EventReplayDropped,
	types.EventReplayEvicted,
	types.EventMirrorReplayDropped,
	types.EventSessionRefreshAttempt,
	types.EventSessionRefreshSuccess,
	types.EventSessionRefreshError,
}

// eventKindUnreachable reports whether kind can never fire given the rest
// of the configuration. Reachability mirrors the Requires column of
// docs/cluster-events.md: most kinds come from an optional component, and
// seven additionally require dual-cluster mode. read_divergence is treated
// as reachable in dual-cluster mode because FallbackRead is a per-read
// runtime opt-in the constructor cannot see. mirror_replay_dropped is
// best-effort: a caller-supplied mirror.WithOnError also suppresses it,
// but mirror options are opaque here.
func eventKindUnreachable(kind types.ClusterEventKind, config *ClientConfig, dualCluster bool) bool {
	switch kind {
	case types.EventFailover, types.EventReadDivergence:
		return !dualCluster
	case types.EventReadRouteChanged:
		_, ok := config.ReadStrategy.(EventEmitterSetter)

		return !ok || !dualCluster
	case types.EventCircuitBreakerOpen, types.EventCircuitBreakerClosed:
		_, ok := config.FailoverPolicy.(EventEmitterSetter)
		return !ok || !dualCluster
	case types.EventWriteDegraded, types.EventWriteRecovered, types.EventWriteFlapping:
		_, ok := config.WriteStrategy.(EventEmitterSetter)
		return !ok || !dualCluster
	case types.EventDrainEntered, types.EventDrainExited:
		return config.TopologyWatcher == nil
	case types.EventReplayDropped:
		return !dualCluster || config.Replayer == nil
	case types.EventReplayEvicted:
		w, ok := config.ReplayWorker.(evictionWatchReporter)

		return !ok || !w.EvictionWatchEnabled()
	case types.EventMirrorReplayDropped:
		return !config.mirrorTargetSet || config.MirrorReplayer == nil
	case types.EventSessionRefreshAttempt, types.EventSessionRefreshSuccess, types.EventSessionRefreshError:
		return !config.AutoRefresh.Enabled || config.SessionRefresher == nil
	}

	return false
}

// unreachableEventKinds returns the cluster event kinds that can never
// fire given the rest of the configuration, in docs order.
func unreachableEventKinds(config *ClientConfig, dualCluster bool) []string {
	var kinds []string
	for _, kind := range orderedClusterEventKinds {
		if eventKindUnreachable(kind, config, dualCluster) {
			kinds = append(kinds, string(kind))
		}
	}

	return kinds
}

// logUnreachableEventKinds emits one construction-time Info line listing
// the event kinds the registered handler can never receive, so a handler
// written for an unconfigured kind is discovered at startup rather than
// during an incident. No-op when every kind is reachable or no handler
// is registered. Follows the "dual-cluster mode with no Replayer" warning
// precedent: one concise line, not one per kind.
func (c *CQLClient) logUnreachableEventKinds() {
	if c.runtime.events == nil {
		return
	}
	config := c.config
	kinds := unreachableEventKinds(config, !c.singleCluster)
	if len(kinds) == 0 {
		return
	}
	config.Logger.Info("cluster event handler registered but some kinds are unreachable with the current configuration - see docs/cluster-events.md for per-kind prerequisites",
		"unreachableKinds", strings.Join(kinds, ","),
	)
}

// startEventDelivery installs the emitter into the components that accept one
// and starts the dispatcher's delivery goroutine. No-op when no handler is
// registered.
//
// NewCQLClient calls this after its last step that can fail, so no error path
// leaks the dispatcher goroutine, and before the auto-refresh and
// recovery-probe goroutines start: a probe that succeeds on its first tick
// reports a recovery, and injecting the emitter afterwards would race that
// report and lose the event.
func (c *CQLClient) startEventDelivery() {
	if c.runtime.events == nil {
		return
	}

	c.autoInjectEventEmitter()
	c.runtime.events.start()
}

// autoInjectEventEmitter threads the client's event dispatcher into
// components that opt in by exposing a SetEventEmitter method — the same
// type-assertion pattern autoInjectMetricsAndLogger uses. Called after the
// constructor's last step that can fail and before any background goroutine
// starts, so a component never observes a half-installed emitter.
func (c *CQLClient) autoInjectEventEmitter() {
	config := c.config
	if !typeutil.IsNilInterface(config.ReadStrategy) {
		if rs, ok := config.ReadStrategy.(EventEmitterSetter); ok {
			rs.SetEventEmitter(c.runtime.events)
		}
	}
	if config.WriteStrategy != nil {
		if ws, ok := config.WriteStrategy.(EventEmitterSetter); ok {
			ws.SetEventEmitter(c.runtime.events)
		}
	}
	if config.FailoverPolicy != nil {
		if fp, ok := config.FailoverPolicy.(EventEmitterSetter); ok {
			fp.SetEventEmitter(c.runtime.events)
		}
	}
}

// shouldLogOverrideErr returns true on the first occurrence and on every
// power-of-2 occurrence thereafter (1, 2, 4, 8, 16 …). This prevents a
// misconfigured AllowedClusters provider from flooding the log at high QPS
// while still ensuring the error is visible immediately and periodically.
func (c *CQLClient) shouldLogOverrideErr() bool {
	return logging.Escalate(c.overrideErrSeq.Add(1))
}

// emitClusterEvent forwards ev to the event dispatcher. Safe when no handler
// is registered: the dispatcher is then nil and every method no-ops.
func (c *CQLClient) emitClusterEvent(ev types.ClusterEvent) {
	c.runtime.events.EmitClusterEvent(ev)
}

// emitReplayDropped invokes the legacy OnReplayDropped callback, if any, and
// then emits an EventReplayDropped cluster event for a write that could not
// be enqueued for replay. Both write-path call sites that hit this failure
// share the same callback-then-event sequence.
func (c *CQLClient) emitReplayDropped(cluster ClusterID, payload types.ReplayPayload, enqueueErr error) {
	if c.config.OnReplayDropped != nil {
		c.config.OnReplayDropped(payload, enqueueErr)
	}
	c.emitClusterEvent(types.ClusterEvent{
		Kind:    types.EventReplayDropped,
		Cluster: cluster,
		Err:     enqueueErr,
	})
}

// startReplayWorker hands the configured replay worker the event
// dispatcher and starts it. The worker is an event source, so it holds the
// dispatcher before its goroutines can emit; without a handler there is no
// dispatcher and a caller-supplied worker keeps its own emitter. A failed
// Start takes the dispatcher back, because the constructor stops it next.
func (c *CQLClient) startReplayWorker() error {
	es, emits := c.config.ReplayWorker.(EventEmitterSetter)
	inject := emits && c.runtime.events != nil
	if inject {
		es.SetEventEmitter(c.runtime.events)
	}
	err := c.config.ReplayWorker.Start()
	if err != nil && inject {
		es.SetEventEmitter(nil)
	}

	return err
}

// abortEventDispatcher stops the event dispatcher created earlier in
// NewCQLClient on a constructor error path, so any event already buffered is
// counted as dropped instead of sitting undelivered forever. Safe to call on
// a never-started dispatcher.
func (c *CQLClient) abortEventDispatcher() {
	c.runtime.events.stop()
}

// NewCQLClient creates a new Helix CQL client.
//
// The client supports two modes:
//   - Single-cluster mode: Pass sessionB as nil. Operations are executed directly
//     on sessionA without dual-write or failover logic. This provides a drop-in
//     replacement for existing single-cluster applications.
//   - Dual-cluster mode: Pass both sessions. Operations use configured strategies
//     for dual writes, sticky reads, and failover.
//
// If a ReplayWorker is configured, it will be started automatically.
// The worker will be stopped when Close() is called.
//
// If a TopologyWatcher is configured, it will be started automatically to
// monitor drain mode signals. Writes to draining clusters are skipped and
// enqueued for replay. Reads are failed over away from draining clusters.
//
// Parameters:
//   - sessionA: CQL session for cluster A (required)
//   - sessionB: CQL session for cluster B (optional, nil for single-cluster mode)
//   - opts: Optional configuration options
//
// Returns:
//   - *CQLClient: A new CQL client
//   - error: [types.ErrNilSession] if sessionA is nil, joined
//     [types.OptionError] values for invalid options, sentinel errors such as
//     [types.ErrMirrorModeConflict], [types.ErrNilMirrorTarget], or
//     [types.ErrNilMirrorPublisher] for invalid mirror configuration, or an
//     error from starting configured background components such as replay
//     workers or topology watchers
func NewCQLClient(sessionA, sessionB cql.Session, opts ...Option) (*CQLClient, error) {
	client, err := buildCQLClient(sessionA, sessionB, opts...)
	if err != nil {
		return nil, err
	}

	return client, nil
}

// buildCQLClient is NewCQLClient without the final nil-on-error guard: when
// a step after the client value exists fails, the partially built client is
// returned together with the error so its already-stopped components can be
// inspected. Only NewCQLClient and this package's tests call it.
func buildCQLClient(sessionA, sessionB cql.Session, opts ...Option) (*CQLClient, error) {
	if sessionA == nil {
		return nil, types.ErrNilSession
	}

	config := DefaultConfig()
	for _, opt := range opts {
		opt(config)
	}

	// Ensure metrics is never nil
	if config.Metrics == nil {
		config.Metrics = metrics.NewNopMetrics()
	}

	// Ensure logger is never nil
	if config.Logger == nil {
		config.Logger = logging.NewNopLogger()
	}

	// Ensure timestamp provider is never nil
	if config.TimestampProvider == nil {
		config.TimestampProvider = DefaultTimestampProvider
	}

	// Ensure NowProvider is never nil — auto-refresh + stats helpers
	// dereference it on every recorded op outcome.
	if config.NowProvider == nil {
		config.NowProvider = DefaultNowProvider
	}

	if err := validateNewCQLClientConfig(config); err != nil {
		return nil, err
	}

	client := &CQLClient{
		config:        config,
		singleCluster: sessionB == nil,
		closeDone:     make(chan struct{}),
	}
	if config.RouteVeto {
		client.routeVeto, _ = config.FailoverPolicy.(RouteVeto)
	}
	// The gate reads the client's live drain state, so the hub can only be
	// built once the client exists.
	client.health = newClusterHealth(config, sessionB != nil, client.failoverAllowed)
	client.storeSessionA(sessionA)
	// Store sessionB even if nil; in single-cluster mode the holder wraps a
	// nil cql.Session so loadSessionB() returns nil safely without a
	// nil-pointer-deref-risk on the holder pointer itself.
	client.storeSessionB(sessionB)

	// The replay gate below asks the write strategy whether a cluster is
	// degraded, so resolve that reporter before the gate is installed.
	// config.WriteStrategy is immutable from here on, and singleCluster was
	// fixed when the client value was built.
	client.degradedWrites = newDegradedWriteReporter(config, client.singleCluster)

	// Create auto memory worker if configured.
	// The auto-created worker
	// inherits the client's metrics collector by default so client and
	// worker metrics are unified — this prevents the gotcha where
	// worker-side IncReplaySuccess/Dropped/Error go into a separate
	// NopMetrics and are silently invisible to the client's collector.
	// Caller-supplied AutoMemoryWorkerOpts that include WithWorkerMetrics
	// override this default (last-option-wins).
	if config.AutoMemoryWorker {
		memReplayer := replay.NewMemoryReplayer(
			replay.WithQueueCapacity(config.AutoMemoryCapacity),
		)
		config.Replayer = memReplayer
		// The client's gate goes last: gates compose by AND, so a
		// caller-supplied gate in AutoMemoryWorkerOpts and this one must
		// both permit a cluster.
		workerOpts := append(
			[]replay.WorkerOption{replay.WithWorkerMetrics(config.Metrics)},
			config.AutoMemoryWorkerOpts...,
		)
		workerOpts = append(workerOpts, replay.WithClusterGate(client.ReplayAllowed))
		worker, workerErr := replay.NewMemoryWorkerChecked(
			memReplayer,
			client.DefaultExecuteFunc(),
			workerOpts...,
		)
		if workerErr != nil {
			return nil, workerErr
		}
		config.ReplayWorker = worker
	}

	// Propagate cluster names to components that support it. This happens
	// after strict constructor validation, including auto-created worker
	// validation, so rejected configurations do not mutate caller-owned
	// components.
	propagateClusterNames(config)

	// Warn about missing Replayer in dual-cluster mode
	if sessionB != nil && config.Replayer == nil {
		config.Logger.Warn("dual-cluster mode with no Replayer configured - partial write failures will be lost and cannot be reconciled")
	}
	warnMissingLegDeadlines(config, sessionB != nil)
	warnNoEffectOptions(config)
	warnReplayStreamDefaults(config.Logger, "replayer", config.Replayer)
	warnReplayStreamDefaults(config.Logger, "mirror replayer", config.MirrorReplayer)

	// Must run before mirror setup: the mirror error handler captures the
	// dispatcher by value when it is built below.
	client.createEventDispatcher()
	client.logUnreachableEventKinds()

	// Auto-inject client metrics/logger into components that opt in via
	// type-assertion-based interfaces (replay.Worker, AdaptiveDualWrite).
	// This keeps client and component instrumentation unified without
	// expanding the public ReplayWorker / WriteStrategy interfaces.
	autoInjectMetricsAndLogger(config)

	if err := client.setupMirror(); err != nil {
		client.abortEventDispatcher()

		return client, err
	}

	// Start topology watcher if configured. It is stopped on any subsequent
	// initialization error, preventing the watchTopology goroutine from
	// leaking.
	if config.TopologyWatcher != nil {
		client.topology.start(client.watchTopology)
	}

	// Start replay worker if configured. On failure, stop and join the
	// topology watcher and stop any mirror components setupMirror already
	// started above, in Close's order.
	if config.ReplayWorker != nil {
		if err := client.startReplayWorker(); err != nil {
			client.topology.stop()
			client.topology.wait()
			client.stopMirrorComponents()
			client.abortEventDispatcher()

			return client, err
		}
	}

	// Must run after every constructor step above that can still return an
	// error (so no error path leaves a delivery goroutine running) and
	// before the auto-refresh and recovery-probe goroutines below start
	// (so a fast successful probe cannot race the emitter installation and
	// lose an event).
	client.startEventDelivery()

	// Start the auto-refresh detector if enabled AND a refresher is
	// registered. Without a refresher the detector cannot do anything
	// useful, so we skip the goroutine entirely.
	if config.AutoRefresh.Enabled && config.SessionRefresher != nil {
		client.autoRefresh.start(client.autoRefreshLoop)
	}

	// Start background recovery probe goroutines when AdaptiveDualWrite is
	// detected and the probe has not been explicitly disabled. The probe
	// advances cluster recovery without requiring live dual-writes.
	client.startRecoveryProbes()

	return client, nil
}

// newDegradedWriteReporter resolves the write strategy's degraded reporter
// for the replay gate, once, at construction.
// It returns nil wherever [CQLClient.startRecoveryProbes] would also start
// no probe for the write strategy — the probe disabled, a single cluster, or
// a strategy that does not report degradation — because the probe is the one
// path out of degraded that does not depend on caller traffic.
// Without it a hold could only be lifted by an operator, so those clients
// keep replaying to a degraded cluster.
func newDegradedWriteReporter(config *ClientConfig, singleCluster bool) *degradedWriteReporter {
	if config.recoveryProbeOff || singleCluster {
		return nil
	}
	pr, _ := probeReporters(config)
	if pr == nil {
		return nil
	}
	// A latched cluster is the operator's decision, read the same way the
	// probe reads it.
	latch, _ := pr.(LatchReporter)

	return &degradedWriteReporter{probe: pr, latch: latch}
}

// holdsReplay reports whether replay to cluster must wait because the write
// strategy reports it degraded and the operator has not latched it.
// Replay keeps running to a latched cluster on purpose: the operator
// workflow is to latch a cluster, drain its backlog, and only then recover
// it, so honouring the latch here would make that drain wait on the manual
// recovery that is waiting on the drain.
// The receiver is nil for a client that resolved no reporter, and that holds
// nothing back.
func (r *degradedWriteReporter) holdsReplay(cluster ClusterID) bool {
	if r == nil {
		return false
	}

	return r.probe.IsDegraded(cluster) && (r.latch == nil || !r.latch.IsLatched(cluster))
}

// ReplayAllowed reports whether replay to cluster may run now,
// by the rule the client applies to the worker it builds for [WithAutoMemoryWorker].
//
// It answers false while the cluster is draining,
// while the client holds it as degraded,
// or while the [WithReplayGate] predicate refuses it.
// The degraded term applies only where the client resolved a degraded hold:
// two clusters, the recovery probe not disabled, and a write strategy that reports degradation.
// It never applies to a cluster the operator has latched.
//
// Pass it to a worker the client does not build, with [replay.WithClusterGate].
// A worker built after the client takes the method value directly.
// A worker supplied through [WithReplayWorker] exists before the client,
// so its gate reads the client through a pointer stored once [NewCQLClient] has returned,
// and stays closed until then.
// A custom [ReplayWorker] calls it before each attempt.
//
// What it does not cover:
//   - Its drain term permits replay to a cluster
//     until the client has applied the first [TopologyWatcher] update that concerns that cluster,
//     which the bundled watchers deliver asynchronously.
//     The gate as a whole answers true only when the degraded hold and the predicate permit it too.
//   - It does not consult the failover policy or any circuit breaker.
//   - It is not a shutdown barrier, and true is no promise that the sessions are open.
//     After [CQLClient.Close] the drain state is frozen at its last value,
//     so a cluster draining at Close stays refused,
//     while the write strategy and the predicate can still change the answer.
//   - It is local to the worker that asks.
//     Another process on the same stream, a worker without it,
//     and a manual Dequeue do not inherit it.
//     A NATS worker that holds a cluster leaves its messages in the stream,
//     where they keep ageing toward MaxAge and the stream limits.
//
// It reads two drain flags, the strategy's IsDegraded and IsLatched, and the predicate,
// and never touches a session; it costs what those calls cost.
// It is safe for concurrent use as far as the strategy and the predicate are.
// A panic in the predicate reaches a direct caller;
// inside a replay worker it is recovered and counts as closed.
// Calling it on a nil client panics.
//
// Parameters:
//   - cluster: [ClusterA] or [ClusterB]; any other value is answered with cluster B's drain state
//
// Returns:
//   - bool: true when replay to cluster may run now
//
// Example:
//
//	// Built after the client, which injects nothing into it
//	// (see docs/replay-system.md for what it misses):
//	worker := replay.NewMemoryWorker(replayer, client.DefaultExecuteFunc(),
//	    replay.WithClusterGate(client.ReplayAllowed),
//	    replay.WithWorkerMetrics(collector),   // the client's collector
//	    replay.WithWorkerClusterNames(names), // the client's cluster names
//	)
//
//	// Supplied through WithReplayWorker:
//	var bound atomic.Pointer[helix.CQLClient]
//	worker := replay.NewNATSWorker(replayer, executeFunc,
//	    replay.WithClusterGate(func(c types.ClusterID) bool {
//	        client := bound.Load()
//	        return client != nil && client.ReplayAllowed(c)
//	    }),
//	)
//	client, err := helix.NewCQLClient(sessionA, sessionB,
//	    helix.WithReplayer(replayer),
//	    helix.WithReplayWorker(worker),
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	bound.Store(client) // replay is held until this line
func (c *CQLClient) ReplayAllowed(cluster ClusterID) bool {
	drainA, drainB := c.getDrainStates()
	if c.clusterIsDraining(cluster, drainA, drainB) {
		return false
	}
	if c.degradedWrites.holdsReplay(cluster) {
		return false
	}

	return c.config.ReplayGate == nil || c.config.ReplayGate(cluster)
}

// DefaultExecuteFunc returns an ExecuteFunc for use with replay workers.
//
// This is a convenience method that creates an executor which routes replay
// payloads to the appropriate cluster session. It handles both single queries
// and batch operations, preserving the original timestamp for idempotency.
//
// The returned function:
//   - Routes to sessionA or sessionB based on payload.TargetCluster
//   - Handles batch operations (IsBatch=true) with proper BatchType
//   - Preserves the original write timestamp for idempotent replays
//   - Respects context cancellation and timeouts via ExecContext
//
// When [WithClusterWriteTimeout] is set, each replay attempt runs under its
// own deadline of that duration, exactly like a live write leg.
// An attempt the deadline ends returns [types.ErrClusterTimeout], which
// [replay.DefaultReplayClassifier] treats as retryable, so a stalled cluster
// costs the leg timeout per attempt instead of holding the attempt open for
// the worker's whole budget.
// Under [replay.RetryWhileRetained], the default, a retryable attempt does
// not consume the poison budget, so the payload stays queued and is
// attempted again.
// Under [replay.RetryBounded] every failed attempt spends one of
// [replay.WithMaxAttempts], so the shorter leg timeout also reaches the drop
// sooner.
// [replay.WithExecuteTimeout] remains the outer bound on the attempt.
// A replay attempt runs outside the client's health accounting, so an expiry
// here reaches the worker's classifier without recording a cluster failure.
//
// The executor does not consult the client's replay gate:
// give the worker [CQLClient.ReplayAllowed] through [replay.WithClusterGate],
// as the example does, so it holds replay to a draining or degraded cluster.
//
// Example:
//
//	client, _ := helix.NewCQLClient(sessionA, sessionB, helix.WithReplayer(replayer))
//
//	// Create worker with the default executor
//	worker := replay.NewMemoryWorker(replayer, client.DefaultExecuteFunc(),
//	    replay.WithClusterGate(client.ReplayAllowed),
//	    replay.WithOnSuccess(func(p types.ReplayPayload) {
//	        log.Printf("Replay succeeded for cluster %s", p.TargetCluster)
//	    }),
//	)
//
// Returns:
//   - replay.ExecuteFunc: A function that executes replay payloads
func (c *CQLClient) DefaultExecuteFunc() replay.ExecuteFunc {
	return func(ctx context.Context, payload types.ReplayPayload) error {
		if payload.TargetCluster != ClusterA && payload.TargetCluster != ClusterB {
			return fmt.Errorf("%w: replay target %q", types.ErrInvalidCluster, payload.TargetCluster)
		}
		if payload.Timestamp == 0 {
			// The driver would stamp the replay with the current time, so
			// it could outrank data written after the original.
			return types.ErrInvalidTimestamp
		}
		session := c.getSession(payload.TargetCluster)

		// A replay attempt is a cluster leg like any other write leg,
		// so it is bounded the same way.
		// With no ClusterWriteTimeout configured legContext hands back the
		// worker's own context unchanged, and clusterTimeoutIfExpired then
		// never fires because the expired context is the parent itself.
		legCtx, cancel := c.legContext(ctx)
		defer cancel()

		if payload.IsBatch {
			batch := session.Batch(payload.BatchType)
			for _, stmt := range payload.BatchStatements {
				batch = batch.Query(stmt.Query, stmt.Args...)
			}
			if payload.Consistency != nil {
				batch = batch.Consistency(*payload.Consistency)
			}
			if payload.SerialConsistency != nil {
				batch = batch.SerialConsistency(*payload.SerialConsistency)
			}

			return clusterTimeoutIfExpired(legCtx, ctx,
				batch.WithTimestamp(payload.Timestamp).ExecContext(legCtx))
		}

		query := session.Query(payload.Query, payload.Args...)
		if payload.Consistency != nil {
			query = query.Consistency(*payload.Consistency)
		}
		if payload.SerialConsistency != nil {
			query = query.SerialConsistency(*payload.SerialConsistency)
		}

		return clusterTimeoutIfExpired(legCtx, ctx,
			query.WithTimestamp(payload.Timestamp).ExecContext(legCtx))
	}
}

// warnReplayStreamDefaults logs once per client when a NATS replayer keeps a
// stream default that silently narrows the replay recovery window: a single
// replica on file storage, or evicting the oldest unreplayed messages when
// the stream is full.
// For a replayer bound to an existing stream the conditions read the stream's own settings,
// which only its administrator can change, so those warnings name no option and assume no storage type.
func warnReplayStreamDefaults(logger types.Logger, component string, replayer Replayer) {
	nr, ok := replayer.(*replay.NATSReplayer)
	if !ok {
		return
	}
	cfg := nr.Config()
	if cfg.Replicas == 1 {
		msg := "replay stream has a single replica on file storage; losing that node's disk loses the whole replay backlog"
		fix := "replay.WithReplicas(3)"
		if cfg.BindExistingStream {
			msg = "replay stream has a single replica; losing that node loses the whole replay backlog"
			fix = "the stream's administrator raises its replicas"
		}
		logger.Warn(msg,
			"component", component,
			"stream", cfg.StreamName,
			"fix", fix,
		)
	}
	if cfg.DiscardPolicy == jetstream.DiscardOld {
		msg := "replay stream evicts the oldest unreplayed messages when MaxMsgs or MaxBytes is reached"
		fix := "replay.WithRejectNewOnLimit()"
		if cfg.BindExistingStream {
			msg = "replay stream evicts the oldest unreplayed messages when its message or byte limit is reached"
			fix = "the stream's administrator sets its discard policy to new"
		}
		logger.Warn(msg,
			"component", component,
			"stream", cfg.StreamName,
			"fix", fix,
		)
	}
}
