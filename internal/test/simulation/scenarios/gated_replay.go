package scenarios

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/arloliu/helix/internal/test/simulation/types"
	"github.com/arloliu/helix/replay"
	htypes "github.com/arloliu/helix/types"
)

// GateCounts counts a gated replay worker's gate answers and attempts for cluster B.
// The strategy group that builds the worker wraps its gate and executor with it,
// and GatedReplayFlapping reads the counts.
type GateCounts struct {
	refused   atomic.Int64
	permitted atomic.Int64
	attempts  atomic.Int64
}

// Gate wraps gate, counting its answers for cluster B.
func (g *GateCounts) Gate(gate func(htypes.ClusterID) bool) func(htypes.ClusterID) bool {
	return func(cluster htypes.ClusterID) bool {
		allowed := gate(cluster)
		if cluster != htypes.ClusterB {
			return allowed
		}
		if allowed {
			g.permitted.Add(1)
		} else {
			g.refused.Add(1)
		}

		return allowed
	}
}

// Execute wraps execute, counting every attempt against cluster B.
func (g *GateCounts) Execute(execute replay.ExecuteFunc) replay.ExecuteFunc {
	return func(ctx context.Context, p htypes.ReplayPayload) error {
		if p.TargetCluster == htypes.ClusterB {
			g.attempts.Add(1)
		}

		return execute(ctx, p)
	}
}

// GatedReplayFlapping flaps Cluster B against a replay worker gated by CQLClient.ReplayAllowed.
// It runs only in a group whose worker was built with Counts' Gate and Execute.
type GatedReplayFlapping struct {
	Counts *GateCounts
}

func (s *GatedReplayFlapping) Name() string {
	return "gated-replay-flapping"
}

func (s *GatedReplayFlapping) Description() string {
	return "Flaps Cluster B to verify a gated replay worker holds B's backlog while B is degraded and drains it after recovery"
}

// Run flaps Cluster B three times.
// In each DOWN phase it waits until the client holds B and the worker has been refused several times,
// then requires that no attempt against B starts while more payloads for B are enqueued.
// In each UP phase it waits for the client to permit B again and for replay to B to make progress.
// After the last UP it requires the backlog to drain with every payload replayed and none dropped.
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
		"refused", s.Counts.refused.Load(), "permitted", s.Counts.permitted.Load(), "attempts", s.Counts.attempts.Load())

	if dropped != 0 {
		return fmt.Errorf("replay dropped %d payloads for cluster B while it flapped", dropped)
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

// down fails Cluster B and checks that the worker holds B's backlog while the client holds B.
func (s *GatedReplayFlapping) down(ctx context.Context, env *types.Environment, round int) error {
	env.Logger.Info(fmt.Sprintf("Gated flap %d: Cluster B DOWN", round))
	env.ChaosB.SetErrorRate(1.0)

	if err := waitUntil(ctx, 15*time.Second, func() bool {
		return !env.Client.ReplayAllowed(htypes.ClusterB)
	}); err != nil {
		return fmt.Errorf("gated flap %d: client never held cluster B: %w", round, err)
	}
	// Several refusals span several poll intervals,
	// so an attempt admitted before the hold has started by now.
	refusedAtHold := s.Counts.refused.Load()
	if err := waitUntil(ctx, 10*time.Second, func() bool {
		return s.Counts.refused.Load() >= refusedAtHold+3
	}); err != nil {
		return fmt.Errorf("gated flap %d: worker never asked the gate for cluster B: %w", round, err)
	}

	attempts := s.Counts.attempts.Load()
	permitted := s.Counts.permitted.Load()
	enqueued := env.Metrics.GetReplayEnqueued(htypes.ClusterB)
	if err := waitUntil(ctx, 10*time.Second, func() bool {
		return env.Metrics.GetReplayEnqueued(htypes.ClusterB) >= enqueued+20
	}); err != nil {
		return fmt.Errorf("gated flap %d: no backlog for cluster B built up while it was held: %w", round, err)
	}
	if got := s.Counts.permitted.Load(); got != permitted {
		return fmt.Errorf("gated flap %d: gate permitted cluster B %d times while the client held it", round, got-permitted)
	}
	if got := s.Counts.attempts.Load(); got != attempts {
		return fmt.Errorf("gated flap %d: %d replay attempts against cluster B while the client held it", round, got-attempts)
	}

	return nil
}

// up restores Cluster B and waits for the gate to open and replay to B to progress.
func (s *GatedReplayFlapping) up(ctx context.Context, env *types.Environment, round int) error {
	env.Logger.Info(fmt.Sprintf("Gated flap %d: Cluster B UP", round))
	permitted := s.Counts.permitted.Load()
	successAtUp := env.Metrics.GetReplaySuccess(htypes.ClusterB)
	env.ChaosB.SetErrorRate(0)

	if err := waitUntil(ctx, 30*time.Second, func() bool {
		return s.Counts.permitted.Load() > permitted
	}); err != nil {
		return fmt.Errorf("gated flap %d: gate never permitted cluster B after recovery: %w", round, err)
	}
	if err := waitUntil(ctx, 10*time.Second, func() bool {
		return env.Metrics.GetReplaySuccess(htypes.ClusterB) > successAtUp
	}); err != nil {
		return fmt.Errorf("gated flap %d: no replay to cluster B succeeded after the gate opened: %w", round, err)
	}

	return nil
}
