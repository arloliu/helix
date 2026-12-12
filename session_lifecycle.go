package helix

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arloliu/helix/adapter/cql"
	"github.com/arloliu/helix/types"
)

// autoRefreshLoop runs in a background goroutine when WithAutoRefresh is
// enabled and a SessionRefresher is registered. It ticks every
// AutoRefresh.CheckInterval and asks maybeAutoRefresh to evaluate each
// cluster.
//
// Started by NewCQLClient, stopped by Close.
func (c *CQLClient) autoRefreshLoop() {
	t := time.NewTicker(c.config.AutoRefresh.CheckInterval)
	defer t.Stop()

	for {
		select {
		case <-c.autoRefresh.ctx.Done():
			return
		case <-t.C:
			c.maybeAutoRefresh(ClusterA)
			if !c.singleCluster {
				c.maybeAutoRefresh(ClusterB)
			}
		}
	}
}

// maybeAutoRefresh evaluates the trigger condition for the given cluster
// and invokes RefreshSession if all three predicates hold:
//
//  1. consecutiveFailures >= AutoRefresh.FailureThreshold
//  2. now - lastSuccess  >= AutoRefresh.SustainedFailureWindow
//  3. now - lastRefresh  >= AutoRefresh.MinRetryInterval (throttle)
//
// Each predicate is evaluated against atomic loads — no lock. The
// throttle stamp (lastRefreshNanos) is set BEFORE invoking the refresher
// so a hung refresher cannot cause re-entrant double-fire on the next
// tick. On successful refresh, consecutiveFailures is reset (so a
// fresh-session-also-dead scenario must re-accumulate threshold-many
// failures before re-triggering); lastSuccessNanos is left stale until
// the next genuinely successful op proves the new session is healthy.
//
// Exported for tests via direct invocation; production callers should
// not call this — the goroutine drives it.
func (c *CQLClient) maybeAutoRefresh(cluster ClusterID) {
	if c.closed.Load() {
		return
	}
	if c.config.SessionRefresher == nil {
		return // can't refresh; the loop is moot for this cluster
	}

	// Qualify one holder and refresh exactly that one, so a session
	// installed meanwhile (SwapSession, another refresh) is never
	// replaced on the strength of its predecessor's failures.
	holder := c.holderFor(cluster)
	s := &holder.stats
	lastRefresh := c.lastRefreshFor(cluster)
	now := c.config.NowProvider()
	cfg := c.config.AutoRefresh

	// Capture the failure count once: it feeds both the trigger predicate
	// and the attempt event below, so the event reports the exact count
	// that qualified this refresh even if concurrent successes reset the
	// live counter before the event is read downstream.
	//
	// FailureThreshold is an int but compared against an int32 atomic;
	// widen both sides so gosec doesn't flag the narrowing conversion.
	failures := s.consecutiveFailures.Load()
	if int64(failures) < int64(cfg.FailureThreshold) {
		return
	}
	if now-s.lastSuccessNanos.Load() < int64(cfg.SustainedFailureWindow) {
		return
	}
	if now-lastRefresh.Load() < int64(cfg.MinRetryInterval) {
		return
	}

	// Throttle stamp first — any future tick within MinRetryInterval will
	// see this and bail at the predicate above, even if RefreshSession
	// hangs or panics.
	lastRefresh.Store(now)

	refreshMetrics, _ := c.config.Metrics.(types.SessionRefreshMetrics)
	if refreshMetrics != nil {
		refreshMetrics.IncSessionRefreshAttempt(cluster)
	}
	c.emitClusterEvent(types.ClusterEvent{
		Kind:    types.EventSessionRefreshAttempt,
		Cluster: cluster,
		Count:   int(failures),
	})
	c.config.Logger.Info("auto-refresh: session believed dead, invoking refresher",
		"cluster", c.clusterName(cluster),
		"consecutiveFailures", failures,
		"secondsSinceLastSuccess", (now-s.lastSuccessNanos.Load())/int64(time.Second),
	)

	ctx, cancel := context.WithTimeout(c.autoRefresh.ctx, cfg.RefreshTimeout)
	defer cancel()

	slot, err := c.sessionSlot(cluster)
	if err != nil {
		return
	}
	if err := c.replaceHolder(ctx, cluster, slot, holder); err != nil {
		if refreshMetrics != nil {
			refreshMetrics.IncSessionRefreshError(cluster)
		}
		c.emitClusterEvent(types.ClusterEvent{
			Kind:    types.EventSessionRefreshError,
			Cluster: cluster,
			Err:     err,
		})
		c.config.Logger.Warn("auto-refresh: session refresh failed",
			"cluster", c.clusterName(cluster),
			"error", err.Error(),
		)

		return
	}

	if refreshMetrics != nil {
		refreshMetrics.IncSessionRefreshSuccess(cluster)
	}
	c.emitClusterEvent(types.ClusterEvent{
		Kind:    types.EventSessionRefreshSuccess,
		Cluster: cluster,
	})
	c.config.Logger.Info("auto-refresh: session refreshed",
		"cluster", c.clusterName(cluster),
	)
	// The new session carries fresh stats on its holder: the detector
	// requires a genuinely successful op against it before considering it
	// healthy, and the throttle above prevents a spurious re-fire.
}

// watchTopology monitors topology updates and updates drain state.
//
// Cancellation does not rely solely on the configured [TopologyWatcher]
// closing its update channel when c.topology.ctx is cancelled — a nil channel,
// or a custom/misbehaving TopologyWatcher that never closes it, would
// otherwise block this goroutine forever and defeat [CQLClient.Close]'s
// cancellation of that context. The select loop below (mirroring
// autoRefreshLoop) gives c.topology.ctx.Done() an independent exit path.
//
// An update channel that closes while the client is still open
// (the caller closed the watcher, or its watch loop exited)
// leaves the drain flags at their last value:
// nothing will ever clear them,
// a cluster frozen as draining keeps having its writes skipped and enqueued for replay,
// and the replay gate keeps refusing that same cluster.
// The flags are deliberately not reset — the cluster may well still be draining —
// so the exit is logged with the state each cluster is frozen at.
func (c *CQLClient) watchTopology() {
	updates := c.config.TopologyWatcher.Watch(c.topology.ctx)
	if updates == nil {
		return
	}

	for {
		select {
		case <-c.topology.ctx.Done():
			return
		case update, ok := <-updates:
			if !ok {
				if c.topology.ctx.Err() == nil {
					c.warnTopologyStopped()
				}

				return
			}

			var previousDrain bool
			switch update.Cluster {
			case ClusterA:
				previousDrain = c.drainA.Swap(update.DrainMode)
			case ClusterB:
				previousDrain = c.drainB.Swap(update.DrainMode)
			}

			// Record drain mode transitions
			if !previousDrain && update.DrainMode {
				c.config.Metrics.IncDrainModeEntered(update.Cluster)
				c.config.Metrics.SetClusterDraining(update.Cluster, true)
				c.config.Logger.Warn("cluster entering drain mode",
					"cluster", c.clusterName(update.Cluster),
				)
				c.emitClusterEvent(types.ClusterEvent{
					Kind:    types.EventDrainEntered,
					Cluster: update.Cluster,
				})
			} else if previousDrain && !update.DrainMode {
				c.config.Metrics.IncDrainModeExited(update.Cluster)
				c.config.Metrics.SetClusterDraining(update.Cluster, false)
				c.config.Logger.Info("cluster exiting drain mode",
					"cluster", c.clusterName(update.Cluster),
				)
				c.emitClusterEvent(types.ClusterEvent{
					Kind:    types.EventDrainExited,
					Cluster: update.Cluster,
				})
			}
		}
	}
}

// warnTopologyStopped logs that the watcher's update channel closed while the client is open,
// with the drain state each cluster is now frozen at.
func (c *CQLClient) warnTopologyStopped() {
	kvs := []any{
		"clusterA", c.clusterName(ClusterA),
		"drainingA", c.drainA.Load(),
	}
	if !c.singleCluster {
		kvs = append(kvs,
			"clusterB", c.clusterName(ClusterB),
			"drainingB", c.drainB.Load(),
		)
	}
	c.config.Logger.Warn("topology updates stopped; keeping last drain state", kvs...)
}

// IsDraining returns whether the specified cluster is currently in drain mode.
//
// When a cluster is draining:
//   - Writes to the cluster are skipped and enqueued for replay
//   - Reads (Scan, Iter, slice reads, and CAS) are routed to the
//     non-draining cluster, except a paged read that carries the draining
//     cluster's own cursor
//   - A FallbackRead probe does not contact it unless
//     [WithFallbackReadOnDrainingCluster] is set
//   - With both clusters draining, writes fail with
//     [types.ErrBothClustersDraining] and reads proceed on the selected
//     cluster
//
// Parameters:
//   - cluster: The cluster to check
//
// Returns:
//   - bool: true if the cluster is being drained
func (c *CQLClient) IsDraining(cluster ClusterID) bool {
	switch cluster {
	case ClusterA:
		return c.drainA.Load()
	case ClusterB:
		return c.drainB.Load()
	}

	return false
}

// Close marks the client closed, stops background components, and closes the
// currently installed sessions.
//
// The topology watcher, auto-refresh detector, and recovery probe are stopped
// first, so the probe cannot release a degraded cluster back to replay during
// shutdown.
// After Close is called, the client cannot be reused; new public
// operations including SwapSession and RefreshSession return
// [types.ErrSessionClosed].
//
// Close does not wait for in-flight reads, strict writes, or detached
// fire-and-forget writes to finish.
// Work that already captured a session may continue racing with shutdown
// and can fail when that session is closed.
// Close does wait for a replaying dual write in progress to hand its legs
// to the replay queue, and for a background leg whose strategy reports its
// result through [DeferredWriteResult] to complete, so every replay is
// enqueued before the worker stops.
// Close sets no bound of its own on that wait: it lasts as long as
// [WriteStrategy.Execute], the strategy's background legs, the replayer's
// Enqueue (called with a context that ignores the caller's cancellation),
// and the synchronous replay-dropped handler and logger take to return.
// A [WithOnReplayDropped] handler must not call Close: like a cluster
// event handler, it would wait for the write that invoked it.
//
// Close DOES wait for the configured ReplayWorker to finish via its Stop()
// method, which blocks until the worker's in-flight batch returns,
// also when another goroutine is already stopping the same worker.
// A NATS worker's Stop also waits for a fetch in flight to end:
// up to about 250ms while the server answers and about 1.25s when it does not,
// and longer when the server's replies arrive late.
// Close stops the ReplayWorker and the mirror replay worker one after the other,
// and waits that long for each of them that is a NATS worker.
// The worker's own timeouts bound an executor that honours its context;
// Close waits for as long as an executor or a worker callback takes to return.
//
// Close waits for both recovery probe loops to return.
// A loop in the middle of a probe call is not interrupted by the
// cancellation on its own: [RecoveryProbe.Probe] is invoked with a context
// derived from it, but the probe itself must honor cancellation for the
// call to return promptly.
// A custom [RecoveryProbe.Probe] that ignores its context blocks Close for
// as long as that call takes.
//
// Close also drains the mirror engine synchronously, which on a full
// queue can take minutes. mirror.WithDrainTimeout bounds only how long
// queued captures keep starting; Close still waits for the executions and
// synchronous callbacks in flight. A replay or mirror callback
// (replay.WithOnDrop, replay.WithOnError, mirror.WithOnDrop,
// mirror.WithOnError) must not call Close either: Close waits for the
// worker that invoked it.
// The same holds for everything a replay worker calls synchronously;
// replay.Worker.Stop lists it.
//
// A concurrent Close returns once the first one has finished.
//
// When a handler is registered via [WithOnClusterEvent], Close also stops
// event intake, drains the buffered events to that handler, and waits for
// the in-flight handler invocation to return; the final drop report is
// written through the configured Logger. A handler that does not return, or
// a Logger that blocks, therefore blocks Close. For the same reason the
// handler must never call Close itself — it would wait for its own
// invocation to finish and deadlock. Trigger shutdown from another
// goroutine instead.
//
// Calling Close concurrently with SwapSession or RefreshSession is undefined:
// Close may end up closing either the old or the new session depending on
// scheduling, and the caller of SwapSession still owns the session it
// received. Synchronize externally if you need a deterministic order. The
// underlying [cql.Session] adapters bundled with Helix (adapter/cql/v1 and
// adapter/cql/v2) make Close idempotent so a double-Close on the same
// session does not panic; custom [cql.Session] implementations must follow
// the same contract or callers must serialize Close with their own swap.
func (c *CQLClient) Close() {
	if !c.closed.CompareAndSwap(false, true) {
		<-c.closeDone

		return
	}
	defer close(c.closeDone)

	// Shutdown follows dependencies between components, not the reverse of
	// construction order:
	//  1. Topology watcher, auto-refresh detector, and recovery probe.
	//     They only feed drain state, replacement sessions, and recovery
	//     credit into the client, so stopping them first keeps those inputs
	//     from changing the steps below.
	//     A deferred leg that completes fast can still credit recovery.
	//  2. Deferred legs.
	//     A write still in progress hands its failed legs to the replay queue,
	//     so this finishes before the replay worker stops.
	//  3. Mirror engine, then mirror replay worker.
	//     The engine produces the failures that worker drains.
	//     Mirroring and the replay worker do not depend on each other.
	//  4. Replay worker.
	//  5. Event dispatcher.
	//     Every step above can emit an event, so it stops after all of them.
	//  6. Sessions, which every step above may use.

	// A refresh in flight sees its context cancelled and returns;
	// a refresher that ignores its context delays Close.
	c.topology.stop()
	c.autoRefresh.stop()
	c.recoveryProbe.stop()
	c.topology.wait()
	c.autoRefresh.wait()
	c.recoveryProbe.wait()

	c.deferred.wait()

	c.stopMirrorComponents()

	if c.config.ReplayWorker != nil {
		c.config.ReplayWorker.Stop()
	}

	// Intake halts, buffered events drain to the handler,
	// and the in-flight handler invocation is awaited.
	c.runtime.events.stop()

	c.retired.closeAll()
	c.loadSessionA().Close()
	if !c.singleCluster {
		c.loadSessionB().Close()
	}
}

// SwapSession atomically replaces the live session for the given cluster
// with newSession and returns the previous session. The caller is
// responsible for closing the returned session once any in-flight work
// using it has drained.
//
// SwapSession is the lowest-level escape hatch for callers who have already
// built a fresh [cql.Session] (typically because they detected the live one
// is unrecoverable — e.g., the cluster restarted at a different endpoint).
// For most callers, [CQLClient.RefreshSession] combined with
// [WithSessionRefresher] is more ergonomic.
//
// Behavior:
//   - The swap is lock-free on the read path; concurrent Query/Batch/Iter
//     callers see either the old or the new session, never a partial state.
//   - Operations that have already resolved their session (in-flight Iter
//     or CAS, mid-execution synchronous calls, fire-and-forget writes
//     captured into a goroutine) continue against the session they
//     captured. Only operations that resolve the session after the swap
//     observe the new one.
//   - This method does NOT change cluster cardinality. Calling it with
//     ClusterB on a single-cluster client returns [types.ErrInvalidCluster].
//   - The returned old session is NOT closed by this method. The caller
//     decides when in-flights are quiet and calls [cql.Session.Close]
//     accordingly. Calling Close on the returned session before in-flights
//     drain may abort them.
//     Whatever an in-flight on the old session reports after the swap is not charged to the cluster:
//     the failover policy and the read strategy hear only about the installed session.
//
// Parameters:
//   - cluster: The cluster whose session to replace.
//   - newSession: The replacement session. Must not be nil.
//
// Returns:
//   - cql.Session: The previous session for the given cluster.
//   - error: [types.ErrSessionClosed] if the client has been closed, or if
//     it closed while the swap was in progress — in which case newSession
//     is closed before returning and no old session is returned,
//     [types.ErrNilSession] if newSession is nil,
//     [types.ErrInvalidCluster] for ClusterB on a single-cluster client
//     or any unrecognized ClusterID.
func (c *CQLClient) SwapSession(cluster ClusterID, newSession cql.Session) (cql.Session, error) {
	if c.closed.Load() {
		return nil, types.ErrSessionClosed
	}
	if newSession == nil {
		return nil, types.ErrNilSession
	}

	slot, err := c.sessionSlot(cluster)
	if err != nil {
		return nil, err
	}

	holder := c.newSessionHolder(newSession)
	old := slot.Swap(holder)

	// Close marks the client closed before it tears anything down, so a
	// swap that finds the flag set here may have installed its holder
	// after Close closed the session it found. Nothing would ever close
	// the new one, so this swap disposes of it.
	if c.closed.Load() {
		disposeUninstalled(holder)

		return nil, types.ErrSessionClosed
	}

	old.retired.Store(true)

	return old.s, nil
}

// RefreshSession invokes the [SessionRefresher] registered via
// [WithSessionRefresher], atomically installs the returned session in place
// of the existing one for the given cluster, and closes the old session
// once a grace period has passed.
//
// This is the high-level recovery entry point for the case where the live
// session is permanently unrecoverable (e.g., the cluster restarted at a
// new endpoint and gocql cannot reconnect). The decoupling principle —
// Helix does not know how to construct a [cql.Session] for any specific
// driver version — is preserved by delegating session construction to the
// caller-supplied refresher.
//
// Unlike [CQLClient.SwapSession], RefreshSession DOES close the old session
// because the refresh contract implies the old one is dead. If the
// refresher returns an error or a nil session, no swap occurs and the
// existing session remains live.
//
// The old session is closed after a grace period of
// [AutoRefreshConfig.RefreshTimeout] so in-flight operations that already
// captured it can finish; [CQLClient.Close] closes any such session at
// once. Without [WithAutoRefresh] the grace period is zero and the old
// session closes immediately after the swap, and drivers that fail
// outstanding work on Close will abort in-flight operations that captured
// it.
// Their callers see the driver's error, but the outcome is not charged to the cluster:
// once the swap has happened, the failover policy and the read strategy hear nothing about the old session.
// Use RefreshSession only when the old session is already
// non-functional; to control the teardown yourself, use SwapSession and
// close the returned session once the in-flights are quiet.
//
// Behavior:
//   - The refresher is invoked synchronously on the calling goroutine.
//     A long-running rebuild (e.g., re-handshake against a slow cluster)
//     blocks the caller; respect the passed context.
//   - If the refresher succeeds but the swap subsequently fails (the client
//     was closed, or someone else installed a session for the cluster
//     while the refresher ran), the newly-built session is closed before
//     returning the error so no connection is leaked, and the session
//     that is installed stays untouched. A client that closes once the
//     swap has landed is the one case where the refresher's session was
//     installed: it is retired and closed as well, so nothing outlives
//     Close.
//   - The lastErr passed to the refresher is the most recently observed
//     failure error against this cluster (or nil if no op has failed
//     yet). Refreshers can inspect it to tailor reconnection strategy.
//
// Parameters:
//   - ctx: Context for the refresher and any timeouts the refresher honors.
//   - cluster: The cluster to refresh.
//
// Returns:
//   - error: [types.ErrSessionClosed] if the client has been closed, or if
//     it closed while the refresh was in progress — in which case the
//     refresher's session is closed before returning,
//     [types.ErrNoSessionRefresher] if no refresher was configured,
//     [types.ErrInvalidCluster] for an unsupported cluster on this client,
//     [types.ErrNilSession] if the refresher returned a nil session,
//     [types.ErrSessionReplaced] if another session was installed for the
//     cluster while the refresher ran (the refresher's session is closed
//     and the newer one kept), or a wrapped error from the refresher.
func (c *CQLClient) RefreshSession(ctx context.Context, cluster ClusterID) error {
	if c.closed.Load() {
		return types.ErrSessionClosed
	}
	if c.config.SessionRefresher == nil {
		return types.ErrNoSessionRefresher
	}

	// Validate cluster before calling the (potentially expensive) refresher.
	slot, err := c.sessionSlot(cluster)
	if err != nil {
		return err
	}

	return c.replaceHolder(ctx, cluster, slot, slot.Load())
}

// replaceHolder runs the refresher and installs its session in place of
// exactly holder. If anyone installs a different session while the
// refresher runs, that session is newer than what the refresher saw and
// must not be closed underneath them.
func (c *CQLClient) replaceHolder(
	ctx context.Context,
	cluster ClusterID,
	slot *atomic.Pointer[sessionHolder],
	holder *sessionHolder,
) error {
	// Thread the most recently observed failure for this cluster through
	// to the refresher so it can tailor reconnection strategy to the
	// observed failure mode (e.g. "no hosts available" suggests a hard
	// reachability issue while "timeout" suggests a slow but reachable
	// cluster). Nil if the cluster has had no recorded failures.
	var lastErr error
	if e := holder.stats.lastErr.Load(); e != nil {
		lastErr = *e
	}

	newSession, err := c.config.SessionRefresher(ctx, cluster, lastErr)
	if err != nil {
		return fmt.Errorf("session refresher: %w", err)
	}
	if newSession == nil {
		return types.ErrNilSession
	}

	if c.closed.Load() {
		// Don't leak the just-built session when the client closed while
		// the refresher ran.
		newSession.Close()

		return types.ErrSessionClosed
	}
	installed := c.newSessionHolder(newSession)
	if !slot.CompareAndSwap(holder, installed) {
		newSession.Close()

		return types.ErrSessionReplaced
	}
	// Retire before closing, so whatever the close aborts is already withheld from the routing authorities when it reports.
	holder.retired.Store(true)

	// Refresh contract: the old session is dead, so close it on the
	// caller's behalf. SwapSession's contract differs ("caller closes")
	// because the caller may have other references they want to drain;
	// RefreshSession owns the swap end-to-end so it owns the close too,
	// after a grace period that lets in-flight operations finish.
	// A client that is already closing takes the grace away and closes the
	// old session at once, so this hands it over whichever side of Close
	// the swap landed on.
	if holder.s != nil {
		c.retired.add(holder.s, c.config.AutoRefresh.RefreshTimeout)
	}

	// The same window SwapSession has: Close marks the client closed before
	// it tears anything down, so a refresh that finds the flag set here may
	// have installed its holder after Close closed the session it found.
	// Nothing would ever close the refresher's session, so dispose of it.
	if c.closed.Load() {
		disposeUninstalled(installed)

		return types.ErrSessionClosed
	}

	return nil
}

// disposeUninstalled retires holder and closes its session, for a holder a
// swap or a refresh installed after Close had already torn the client down.
// Retiring comes first, as it does for a holder the swap uninstalls: an
// outcome an in-flight operation reports against a holder that is not
// installed reaches neither the failover policy nor the read strategy,
// whichever end of the swap it describes.
func disposeUninstalled(holder *sessionHolder) {
	holder.retired.Store(true)
	holder.s.Close()
}

// retiredSessions holds sessions that RefreshSession replaced and closes
// each once its grace period elapses, or all of them at once on Close.
type retiredSessions struct {
	mu      sync.Mutex
	closing bool
	entries []*retiredSession
	wg      sync.WaitGroup
}

// retiredSession is one replaced session; closed guards its single Close
// between the grace timer and closeAll.
type retiredSession struct {
	s      cql.Session
	timer  *time.Timer
	closed atomic.Bool
}

// closeOnce closes the session on the first call only.
func (e *retiredSession) closeOnce() {
	if e.closed.CompareAndSwap(false, true) {
		e.s.Close()
	}
}

// add schedules s to close after grace. A non-positive grace, or a client
// that is already closing, closes s at once.
func (r *retiredSessions) add(s cql.Session, grace time.Duration) {
	r.mu.Lock()
	if r.closing || grace <= 0 {
		r.mu.Unlock()
		s.Close()

		return
	}
	entry := &retiredSession{s: s}
	r.wg.Add(1)
	entry.timer = time.AfterFunc(grace, func() {
		defer r.wg.Done()
		entry.closeOnce()
		r.forget(entry)
	})
	r.entries = append(r.entries, entry)
	r.mu.Unlock()
}

// forget drops a closed entry so a long-lived client does not keep every
// session it ever retired.
func (r *retiredSessions) forget(entry *retiredSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if i := slices.Index(r.entries, entry); i >= 0 {
		r.entries = slices.Delete(r.entries, i, i+1)
	}
}

// closeAll closes every pending session now and waits for any grace timer
// that is already running.
func (r *retiredSessions) closeAll() {
	r.mu.Lock()
	r.closing = true
	entries := r.entries
	r.entries = nil
	r.mu.Unlock()
	for _, entry := range entries {
		if entry.timer.Stop() {
			// The timer never fired, so its callback will not release the
			// wait group; do both here.
			entry.closeOnce()
			r.wg.Done()
		}
	}
	r.wg.Wait()
}

// sessionSlot returns the atomic holder for cluster, or
// [types.ErrInvalidCluster] for an unknown cluster or for ClusterB on a
// single-cluster client.
func (c *CQLClient) sessionSlot(cluster ClusterID) (*atomic.Pointer[sessionHolder], error) {
	switch cluster {
	case ClusterA:
		return &c.sessionA, nil
	case ClusterB:
		if c.singleCluster {
			return nil, types.ErrInvalidCluster
		}

		return &c.sessionB, nil
	default:
		return nil, types.ErrInvalidCluster
	}
}
