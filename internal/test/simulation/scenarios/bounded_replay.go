package scenarios

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/arloliu/helix/internal/test/simulation/types"
	"github.com/arloliu/helix/internal/test/simulation/workload"
	"github.com/arloliu/helix/replay"
	htypes "github.com/arloliu/helix/types"
	"github.com/gocql/gocql"
)

// ReplayLedger follows one replay worker through its callbacks:
// which written rows its drops left missing, and how many payloads succeeded after a failed attempt.
// A payload is known by the id of its first row, which the simulation's writes bind as their first argument.
// A dropped payload whose statement binds no row id first excuses nothing,
// so its missing row still fails the consistency check.
type ReplayLedger struct {
	mu      sync.Mutex
	failing map[gocql.UUID]struct{}             // payloads whose latest attempt failed
	dropped map[htypes.ClusterID][][]gocql.UUID // per cluster, the rows of each payload OnDrop reported
	retried int64                               // payloads that succeeded after a failed attempt
}

// WorkerOptions returns the callbacks that feed the ledger.
func (l *ReplayLedger) WorkerOptions() []replay.WorkerOption {
	return []replay.WorkerOption{
		replay.WithOnError(func(p htypes.ReplayPayload, _ error, _ int) { l.failed(p) }),
		replay.WithOnSuccess(l.succeeded),
		replay.WithOnDrop(func(p htypes.ReplayPayload, _ error) { l.droppedPayload(p) }),
	}
}

func (l *ReplayLedger) failed(p htypes.ReplayPayload) {
	keys := payloadKeys(p)
	if len(keys) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.failing == nil {
		l.failing = make(map[gocql.UUID]struct{})
	}
	l.failing[keys[0]] = struct{}{}
}

func (l *ReplayLedger) succeeded(p htypes.ReplayPayload) {
	keys := payloadKeys(p)
	if len(keys) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, ok := l.failing[keys[0]]; ok {
		delete(l.failing, keys[0])
		l.retried++
	}
}

func (l *ReplayLedger) droppedPayload(p htypes.ReplayPayload) {
	keys := payloadKeys(p)
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.dropped == nil {
		l.dropped = make(map[htypes.ClusterID][][]gocql.UUID)
	}
	l.dropped[p.TargetCluster] = append(l.dropped[p.TargetCluster], keys)
	if len(keys) > 0 {
		delete(l.failing, keys[0])
	}
}

// Retried returns how many payloads succeeded after a failed attempt.
func (l *ReplayLedger) Retried() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.retried
}

// Drops returns how many drops the worker reported for cluster through OnDrop.
func (l *ReplayLedger) Drops(cluster htypes.ClusterID) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()

	return int64(len(l.dropped[cluster]))
}

// ExcuseDrops tells tracker that each dropped row may be missing from the cluster it was dropped for,
// so the group's consistency check fails only on a row missing without a reported drop.
func (l *ReplayLedger) ExcuseDrops(tracker *workload.WriteTracker) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for cluster, payloads := range l.dropped {
		for _, keys := range payloads {
			for _, key := range keys {
				tracker.ExcuseMissing(cluster, key)
			}
		}
	}
}

// payloadKeys returns the row ids a payload writes: the first argument of its statement,
// or of each statement in a batch.
// It returns nil if any statement does not bind a row id first.
func payloadKeys(p htypes.ReplayPayload) []gocql.UUID {
	if !p.IsBatch {
		if key, ok := firstUUID(p.Args); ok {
			return []gocql.UUID{key}
		}

		return nil
	}
	keys := make([]gocql.UUID, 0, len(p.BatchStatements))
	for _, stmt := range p.BatchStatements {
		key, ok := firstUUID(stmt.Args)
		if !ok {
			return nil
		}
		keys = append(keys, key)
	}

	return keys
}

func firstUUID(args []any) (gocql.UUID, bool) {
	if len(args) == 0 {
		return gocql.UUID{}, false
	}
	key, ok := args[0].(gocql.UUID)

	return key, ok
}

// BoundedReplay checks a replay worker under replay.RetryBounded,
// which gives a payload MaxAttempts attempts and then drops it.
//
// It fails cluster B twice.
// A blip far shorter than the retry budget must cost no payload, and some payload must succeed on a later attempt.
// An outage far longer than the budget must make the worker give up on some payload with reason max_attempts,
// and every drop must be one it reported through OnDrop, for a reason it may give mid-run.
// After each outage every payload enqueued for B must be settled: replayed or dropped.
// Rows the reported drops left missing from B are excused from the group's consistency check;
// any other missing row still fails it.
type BoundedReplay struct {
	Ledger *ReplayLedger
}

// Name returns the scenario name.
func (s *BoundedReplay) Name() string {
	return "bounded-replay"
}

// Description returns the scenario description.
func (s *BoundedReplay) Description() string {
	return "Fails cluster B for less, then for more, than a bounded replay worker's retry budget"
}

// The default retry budget (MaxAttempts 5, RetryDelay 100ms doubling) waits about 1.5s across a payload's attempts.
const (
	boundedBlip   = 300 * time.Millisecond
	boundedOutage = 5 * time.Second
)

// replayCounts is the B-side replay accounting at one moment.
type replayCounts struct {
	enqueued, succeeded, dropped, reported, retried int64
	maxAttempts, saturated                          int64 // dropped, for these two reasons
}

func readReplayCounts(env *types.Environment, ledger *ReplayLedger) replayCounts {
	return replayCounts{
		enqueued:  env.Metrics.GetReplayEnqueued(htypes.ClusterB),
		succeeded: env.Metrics.GetReplaySuccess(htypes.ClusterB),
		dropped:   env.Metrics.GetReplayDropped(htypes.ClusterB),
		reported:  ledger.Drops(htypes.ClusterB),
		retried:   ledger.Retried(),

		maxAttempts: env.Metrics.GetReplayWorkerDropped(htypes.ClusterB, htypes.ReplayDropMaxAttempts),
		saturated:   env.Metrics.GetReplayWorkerDropped(htypes.ClusterB, htypes.ReplayDropRetryPoolSaturated),
	}
}

func (c replayCounts) since(base replayCounts) replayCounts {
	return replayCounts{
		enqueued:  c.enqueued - base.enqueued,
		succeeded: c.succeeded - base.succeeded,
		dropped:   c.dropped - base.dropped,
		reported:  c.reported - base.reported,
		retried:   c.retried - base.retried,

		maxAttempts: c.maxAttempts - base.maxAttempts,
		saturated:   c.saturated - base.saturated,
	}
}

// Run executes the scenario.
func (s *BoundedReplay) Run(ctx context.Context, env *types.Environment) error {
	env.Logger.Info("Starting BoundedReplay scenario")
	defer s.Ledger.ExcuseDrops(env.Tracker)

	droppedABase := env.Metrics.GetReplayDropped(htypes.ClusterA)

	blip, err := s.fail(ctx, env, "blip", boundedBlip)
	if err != nil {
		return err
	}
	if blip.dropped != 0 {
		return fmt.Errorf("a %v blip on cluster B, inside the retry budget, dropped %d of %d payloads",
			boundedBlip, blip.dropped, blip.enqueued)
	}
	if blip.retried == 0 {
		return fmt.Errorf("no payload for cluster B succeeded after a failed attempt during the %v blip, so the retries never ran",
			boundedBlip)
	}

	outage, err := s.fail(ctx, env, "outage", boundedOutage)
	if err != nil {
		return err
	}
	env.Logger.Info("Bounded replay outage drops", "maxAttempts", outage.maxAttempts, "retryPoolSaturated", outage.saturated)

	if outage.maxAttempts == 0 {
		return fmt.Errorf("a %v outage on cluster B, beyond the retry budget, dropped no payload for max_attempts", boundedOutage)
	}
	if other := outage.dropped - outage.maxAttempts - outage.saturated; other != 0 {
		return fmt.Errorf("%d payloads for cluster B were dropped for a reason other than max_attempts or retry_pool_saturated", other)
	}
	if droppedA := env.Metrics.GetReplayDropped(htypes.ClusterA) - droppedABase; droppedA != 0 {
		return fmt.Errorf("%d payloads for cluster A were dropped while only B failed", droppedA)
	}

	return nil
}

// fail makes cluster B fail every request for d, then waits until every payload enqueued for B since then is settled,
// and returns the accounting of that window.
func (s *BoundedReplay) fail(ctx context.Context, env *types.Environment, phase string, d time.Duration) (replayCounts, error) {
	base := readReplayCounts(env, s.Ledger)

	env.Logger.Info("Failing cluster B", "phase", phase, "for", d)
	env.ChaosB.SetErrorRate(1)
	timer := time.NewTimer(d)
	select {
	case <-ctx.Done():
		timer.Stop()
		env.ChaosB.SetErrorRate(0)

		return replayCounts{}, ctx.Err()
	case <-timer.C:
	}
	env.ChaosB.SetErrorRate(0)

	var delta replayCounts
	settled := func() bool {
		delta = readReplayCounts(env, s.Ledger).since(base)

		return delta.enqueued == delta.succeeded+delta.dropped
	}
	if err := waitUntil(ctx, 30*time.Second, settled); err != nil {
		return delta, fmt.Errorf("%s: payloads for cluster B not settled: enqueued=%d succeeded=%d dropped=%d",
			phase, delta.enqueued, delta.succeeded, delta.dropped)
	}
	env.Logger.Info("Cluster B replay settled", "phase", phase,
		"enqueued", delta.enqueued, "succeeded", delta.succeeded, "dropped", delta.dropped,
		"reported", delta.reported, "retried", delta.retried)

	if delta.enqueued == 0 {
		return delta, fmt.Errorf("%s: no payload was enqueued for cluster B while it failed", phase)
	}
	if delta.reported != delta.dropped {
		return delta, fmt.Errorf("%s: %d drops for cluster B, but OnDrop reported %d", phase, delta.dropped, delta.reported)
	}

	return delta, nil
}
