package scenarios

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arloliu/helix/internal/test/simulation/types"
	"github.com/arloliu/helix/replay"
	htypes "github.com/arloliu/helix/types"
)

// GateWatch watches a gated replay worker's gate answers and attempts for cluster B.
// The strategy group that builds the worker wraps its gate and executor with it,
// and GatedReplayFlapping marks each hold and reads what the worker did during it.
//
// While B is held, a payload may start at most one attempt:
// one the gate admitted just before the hold may already be on its way.
// A payload written after the hold began may start none.
// The hold ends at the first permitting answer to a gate call that began after Hold.
type GateWatch struct {
	refused   atomic.Int64
	permitted atomic.Int64 // for the summary only
	attempts  atomic.Int64 // for the summary only

	mu          sync.Mutex
	gen         uint64              // advanced by Hold, so a gate call can tell which hold it began in
	holdSince   int64               // UnixMicro when the current hold was marked; 0 when B is not held
	inHold      map[string]int      // attempts started during the current hold, by payload
	failing     map[string]struct{} // payloads whose latest attempt failed
	retriesHeld int                 // payloads waiting on a retry when a hold was marked, over all holds
	violations  []string
}

// Hold marks cluster B as held from now on.
// Call it only after the client has stopped allowing replay to B.
func (g *GateWatch) Hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gen++
	g.holdSince = time.Now().UnixMicro()
	g.inHold = make(map[string]int)
	g.retriesHeld += len(g.failing)
}

// Holding reports whether the hold marked by Hold has not yet ended.
func (g *GateWatch) Holding() bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.holdSince != 0
}

// RetriesHeld reports how many payloads, over all holds so far,
// were waiting on a retry after a failed attempt when their hold was marked.
func (g *GateWatch) RetriesHeld() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.retriesHeld
}

// TakeViolations returns the attempts that broke the hold since the last call.
func (g *GateWatch) TakeViolations() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	v := g.violations
	g.violations = nil

	return v
}

// Gate wraps gate, counting its answers for cluster B
// and ending the hold on a permitting answer to a call that began during it.
func (g *GateWatch) Gate(gate func(htypes.ClusterID) bool) func(htypes.ClusterID) bool {
	return func(cluster htypes.ClusterID) bool {
		if cluster != htypes.ClusterB {
			return gate(cluster)
		}
		g.mu.Lock()
		gen := g.gen
		g.mu.Unlock()
		allowed := gate(cluster)
		if !allowed {
			g.refused.Add(1)

			return false
		}
		g.permitted.Add(1)
		g.mu.Lock()
		if gen == g.gen {
			g.holdSince = 0
		}
		g.mu.Unlock()

		return true
	}
}

// Execute wraps execute, counting every attempt against cluster B,
// recording each one that breaks the current hold,
// and keeping track of the payloads whose latest attempt failed.
func (g *GateWatch) Execute(execute replay.ExecuteFunc) replay.ExecuteFunc {
	return func(ctx context.Context, p htypes.ReplayPayload) error {
		if p.TargetCluster != htypes.ClusterB {
			return execute(ctx, p)
		}
		g.attempts.Add(1)
		// shortcut: two payloads with the same timestamp, statement and arguments share an entry;
		// the workload's writes carry fresh keys, so they never do.
		id := fmt.Sprint(p.Timestamp, p.Query, p.Args, p.BatchStatements)
		g.checkHold(p, id)
		err := execute(ctx, p)
		g.mu.Lock()
		if g.failing == nil {
			g.failing = make(map[string]struct{})
		}
		if err != nil {
			g.failing[id] = struct{}{}
		} else {
			delete(g.failing, id)
		}
		g.mu.Unlock()

		return err
	}
}

func (g *GateWatch) checkHold(p htypes.ReplayPayload, id string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.holdSince == 0 {
		return
	}
	// The payload's timestamp is the client's default, UnixMicro from this process's clock,
	// so it orders the write against the mark.
	if p.Timestamp >= g.holdSince {
		g.violations = append(g.violations,
			fmt.Sprintf("payload written %dµs into the hold was attempted", p.Timestamp-g.holdSince))

		return
	}
	g.inHold[id]++
	if g.inHold[id] > 1 {
		g.violations = append(g.violations,
			fmt.Sprintf("payload admitted before the hold started attempt %d during it", g.inHold[id]))
	}
}

// GatedReplayFlapping flaps Cluster B against a replay worker gated by CQLClient.ReplayAllowed.
// It runs only in a group whose worker was built with Watch's Gate and Execute.
type GatedReplayFlapping struct {
	Watch *GateWatch
}

func (s *GatedReplayFlapping) Name() string {
	return "gated-replay-flapping"
}

func (s *GatedReplayFlapping) Description() string {
	return "Flaps Cluster B to verify a gated replay worker holds B's backlog while B is degraded and drains it after recovery"
}

// Run flaps Cluster B three times.
// In each DOWN phase it marks the hold once the client holds B,
// and waits until the worker has been refused several times and more payloads for B are enqueued.
// In each UP phase it waits for the gate to permit B again,
// requires that no attempt broke the hold (see GateWatch),
// and waits for replay to B to make progress.
// After the last UP it requires the backlog to drain with every payload replayed and none dropped,
// and that some payload was waiting on a retry when a hold began, so the retry path met the hold.
func (s *GatedReplayFlapping) Run(ctx context.Context, env *types.Environment) error {
	env.Logger.Info("Starting GatedReplayFlapping scenario")

	enqueuedBase := env.Metrics.GetReplayEnqueued(htypes.ClusterB)
	successBase := env.Metrics.GetReplaySuccess(htypes.ClusterB)
	droppedBase := env.Metrics.GetReplayDropped(htypes.ClusterB)

	for round := 1; round <= 3; round++ {
		if err := s.down(ctx, env, round); err != nil {
			env.ChaosB.SetErrorRate(0)

			return err
		}
		if err := s.up(ctx, env, round); err != nil {
			return err
		}
	}

	if err := waitUntil(ctx, 30*time.Second, func() bool {
		return env.MemReplayer.Len() == 0
	}); err != nil {
		return fmt.Errorf("replay queue did not drain after the final recovery: pending=%d", env.MemReplayer.Len())
	}

	enqueued := env.Metrics.GetReplayEnqueued(htypes.ClusterB) - enqueuedBase
	succeeded := env.Metrics.GetReplaySuccess(htypes.ClusterB) - successBase
	dropped := env.Metrics.GetReplayDropped(htypes.ClusterB) - droppedBase
	env.Logger.Info("Gated replay to cluster B after flapping",
		"enqueued", enqueued, "succeeded", succeeded, "dropped", dropped,
		"refused", s.Watch.refused.Load(), "permitted", s.Watch.permitted.Load(), "attempts", s.Watch.attempts.Load(),
		"retriesHeld", s.Watch.RetriesHeld())

	if dropped != 0 {
		return fmt.Errorf("replay dropped %d payloads for cluster B while it flapped", dropped)
	}
	if s.Watch.RetriesHeld() == 0 {
		return errors.New("no payload for cluster B was waiting on a retry when B was held, so the retry path never met the hold")
	}
	if succeeded != enqueued {
		return fmt.Errorf("replay to cluster B succeeded %d times for %d enqueued payloads", succeeded, enqueued)
	}
	if !env.Client.ReplayAllowed(htypes.ClusterB) {
		return errors.New("client still holds cluster B after the final recovery")
	}

	env.Logger.Info("GatedReplayFlapping scenario completed")

	return nil
}

// down fails Cluster B, marks the hold once the client holds B,
// and lets a backlog for B build up while the worker is refused.
func (s *GatedReplayFlapping) down(ctx context.Context, env *types.Environment, round int) error {
	env.Logger.Info(fmt.Sprintf("Gated flap %d: Cluster B DOWN", round))
	env.ChaosB.SetErrorRate(1.0)

	if err := waitUntil(ctx, 15*time.Second, func() bool {
		return !env.Client.ReplayAllowed(htypes.ClusterB)
	}); err != nil {
		return fmt.Errorf("gated flap %d: client never held cluster B: %w", round, err)
	}
	s.Watch.Hold()

	refused := s.Watch.refused.Load()
	if err := waitUntil(ctx, 10*time.Second, func() bool {
		return s.Watch.refused.Load() >= refused+3
	}); err != nil {
		return fmt.Errorf("gated flap %d: worker never asked the gate for cluster B: %w", round, err)
	}
	enqueued := env.Metrics.GetReplayEnqueued(htypes.ClusterB)
	if err := waitUntil(ctx, 10*time.Second, func() bool {
		return env.Metrics.GetReplayEnqueued(htypes.ClusterB) >= enqueued+20
	}); err != nil {
		return fmt.Errorf("gated flap %d: no backlog for cluster B built up while it was held: %w", round, err)
	}
	if !s.Watch.Holding() {
		return fmt.Errorf("gated flap %d: gate permitted cluster B while the client held it", round)
	}

	return nil
}

// up restores Cluster B, waits for the gate to end the hold,
// checks the attempts made during it, and waits for replay to B to progress.
func (s *GatedReplayFlapping) up(ctx context.Context, env *types.Environment, round int) error {
	env.Logger.Info(fmt.Sprintf("Gated flap %d: Cluster B UP", round))
	successAtUp := env.Metrics.GetReplaySuccess(htypes.ClusterB)
	env.ChaosB.SetErrorRate(0)

	if err := waitUntil(ctx, 30*time.Second, func() bool {
		return !s.Watch.Holding()
	}); err != nil {
		return fmt.Errorf("gated flap %d: gate never permitted cluster B after recovery: %w", round, err)
	}
	if v := s.Watch.TakeViolations(); len(v) > 0 {
		return fmt.Errorf("gated flap %d: %d replay attempts against cluster B broke the hold; first: %s", round, len(v), v[0])
	}
	if err := waitUntil(ctx, 10*time.Second, func() bool {
		return env.Metrics.GetReplaySuccess(htypes.ClusterB) > successAtUp
	}); err != nil {
		return fmt.Errorf("gated flap %d: no replay to cluster B succeeded after the gate opened: %w", round, err)
	}

	return nil
}
