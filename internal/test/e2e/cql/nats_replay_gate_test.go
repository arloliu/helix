//go:build e2e

package cql_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix"
	"github.com/arloliu/helix/internal/test/testutil"
	"github.com/arloliu/helix/policy"
	"github.com/arloliu/helix/replay"
	htypes "github.com/arloliu/helix/types"
)

// gateEvent is one entry of a gateLog.
type gateEvent string

const (
	gateRefused gateEvent = "refuse"
	gatePermits gateEvent = "permit"
	attemptB    gateEvent = "execute"
)

// gateLog records, in order, the worker's gate decisions for cluster B and
// every replay attempt the worker starts against B.
// The gate and the attempt run on the same worker goroutine, so the order in
// the log is the order in which they happened.
type gateLog struct {
	mu      sync.Mutex
	entries []gateEvent
}

func (l *gateLog) add(e gateEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, e)
}

func (l *gateLog) snapshot() []gateEvent {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.entries)
}

func (l *gateLog) count(e gateEvent) int {
	n := 0
	for _, got := range l.snapshot() {
		if got == e {
			n++
		}
	}

	return n
}

// TestS1c_PauseB_GatedNATSReplayWaitsForRecovery runs a NATS worker gated
// by CQLClient.ReplayAllowed while B is really paused, and checks that the
// worker replays nothing to B until the client stops holding B as degraded.
//
// Sequence:
//  1. Pause B, degrade it with ordinary writes (not ForceDegrade, which
//     latches B and lets replay through), write the test keys, and hold the
//     outage until every B leg has failed and enqueued its payload.
//  2. Only then start the worker, so no attempt can predate the hold.
//     Require that the worker asked the gate for B and was refused,
//     and that it neither fetched from nor executed against B.
//  3. Unpause B, wait for the recovery probe to clear B's degraded state,
//     and wait for the backlog to drain.
//  4. Require that no B attempt started before the first permitting gate
//     decision, that every payload was replayed and none dropped, and that
//     both clusters hold each key with the same WRITETIME.
//
// Scylla-only for the same reason as TestStrict_RecoveryProbe_DefaultProbeRestoresCluster:
// the client must leave degraded through the recovery probe,
// and Cassandra does not survive Pause+Unpause under the probe's reconnection cadence.
func TestS1c_PauseB_GatedNATSReplayWaitsForRecovery(t *testing.T) {
	a, b := sharedClusters(t)
	if b.Type != testutil.CQLClusterTypeScyllaDB {
		t.Skipf("gated replay test requires Scylla on cluster B (Cassandra Pause/Unpause is unreliable under the probe reconnection cadence; see SPIKE_FINDINGS.md §1); got %s", b.Type)
	}
	withRestoredCluster(t, b)

	table := createKVTableOnBoth(t, "s1c_gated_nats")
	stmt := fmt.Sprintf("INSERT INTO %s (key, value) VALUES (?, ?)", table)

	for _, d := range allDrivers {
		t.Run(d.name, func(t *testing.T) {
			ensureReachable(t, a, d)
			ensureReachable(t, b, d)

			js := testutil.StartEmbeddedNATS(t)
			stream := "test-s1c-" + d.name
			natsReplayer, err := replay.NewNATSReplayer(js,
				replay.WithStreamName(stream),
				replay.WithSubjectPrefix("test.s1c."+d.name),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = natsReplayer.Close() })

			adw := policy.NewAdaptiveDualWrite(
				policy.WithAdaptiveStrikeThreshold(2),
				policy.WithAdaptiveDeltaThreshold(50*time.Millisecond),
				policy.WithAdaptiveRecoveryThreshold(3),
			)
			mc := testutil.NewTestMetricsCollector()
			client, err := helix.NewCQLClient(d.wrap(a), d.wrap(b),
				helix.WithWriteStrategy(adw),
				helix.WithReadStrategy(policy.NewStickyRead()),
				helix.WithFailoverPolicy(policy.NewActiveFailover()),
				helix.WithReplayer(natsReplayer),
				helix.WithMetrics(mc),
				helix.WithRecoveryProbe(helix.RecoveryProbe{
					Interval: 200 * time.Millisecond,
					Timeout:  100 * time.Millisecond,
				}),
				helix.WithLogger(testutil.NewTestLogger(t)),
			)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			// 1. Degrade B and build the backlog.
			ctx := context.Background()
			pauseB(t, b)
			degradeB(t, adw, client, stmt, d.name)
			const keyCount = 10
			keys := make([]string, 0, keyCount+1)
			keys = append(keys, "warmup_"+d.name)
			for i := range keyCount {
				key := fmt.Sprintf("s1c_%s_%02d", d.name, i)
				qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := client.Query(stmt, key, "v").ExecContext(qCtx)
				cancel()
				requireWriteAccepted(t, d.name, key, err)
				keys = append(keys, key)
			}
			time.Sleep(outageHold)

			enqueued := mc.GetReplayEnqueued(htypes.ClusterB)
			require.GreaterOrEqual(t, enqueued, int64(keyCount+1),
				"[%s] every test key and the warmup write must enqueue a B payload", d.name)
			pending, err := natsReplayer.PendingByCluster(ctx, htypes.ClusterB)
			require.NoError(t, err)
			require.Equal(t, int(enqueued), pending, "[%s] B backlog in the stream", d.name)
			require.False(t, client.ReplayAllowed(htypes.ClusterB), "[%s] client must hold B", d.name)
			require.True(t, client.ReplayAllowed(htypes.ClusterA), "[%s] client must not hold A", d.name)

			// 2. Start the gated worker and see it refuse B.
			log := &gateLog{}
			refusedThrice := make(chan struct{})
			gate := func(cluster htypes.ClusterID) bool {
				allowed := client.ReplayAllowed(cluster)
				if cluster != htypes.ClusterB {
					return allowed
				}
				if allowed {
					log.add(gatePermits)
				} else {
					log.add(gateRefused)
					if log.count(gateRefused) == 3 { // B's gate is asked from one goroutine only
						close(refusedThrice)
					}
				}

				return allowed
			}
			var successes atomic.Int64
			drained := make(chan struct{})
			execute := client.DefaultExecuteFunc()
			worker := replay.NewNATSWorker(natsReplayer,
				func(ctx context.Context, p htypes.ReplayPayload) error {
					if p.TargetCluster == htypes.ClusterB {
						log.add(attemptB)
					}

					return execute(ctx, p)
				},
				replay.WithClusterGate(gate),
				replay.WithPollInterval(50*time.Millisecond),
				replay.WithRetryDelay(50*time.Millisecond),
				replay.WithMaxAttempts(20),
				replay.WithWorkerMetrics(mc),
				replay.WithOnSuccess(func(p htypes.ReplayPayload) {
					if p.TargetCluster == htypes.ClusterB && successes.Add(1) == enqueued {
						close(drained)
					}
				}),
			)
			require.NoError(t, worker.Start())
			t.Cleanup(worker.Stop)

			// Several refusals span several poll intervals, so a worker that
			// ignored the gate would have started an attempt by now.
			select {
			case <-refusedThrice:
			case <-time.After(5 * time.Second):
				t.Fatalf("[%s] worker must keep asking the gate for B", d.name)
			}
			require.Zero(t, log.count(attemptB), "[%s] B attempts while B is held", d.name)
			// The worker creates a cluster's consumers on its first fetch, so a
			// B consumer means it fetched through the closed gate; A's consumers
			// show the names checked are the ones the worker uses.
			for _, prio := range []string{"high", "low"} {
				require.Eventually(t, func() bool {
					_, err := js.Consumer(ctx, stream, "helix-worker-"+prio+"-"+string(htypes.ClusterA))
					return err == nil
				}, 5*time.Second, 50*time.Millisecond, "[%s] worker must fetch A (%s)", d.name, prio)
				_, err := js.Consumer(ctx, stream, "helix-worker-"+prio+"-"+string(htypes.ClusterB))
				require.ErrorIs(t, err, jetstream.ErrConsumerNotFound,
					"[%s] worker fetched B (%s) while B is held", d.name, prio)
			}

			// 3. Recover B and drain.
			require.NoError(t, b.Unpause(ctx))
			// The gate permits B only once the probe has cleared B's degraded state.
			select {
			case <-drained:
			case <-time.After(convergenceTimeout):
				t.Fatalf("[%s] B backlog must drain to %d successes; B degraded: %v", d.name, enqueued, adw.IsDegraded(htypes.ClusterB))
			}
			worker.Stop()
			require.False(t, adw.IsDegraded(htypes.ClusterB), "[%s] B left degraded through the probe", d.name)

			// 4. Order, accounting and convergence.
			events := log.snapshot()
			firstPermit := slices.Index(events, gatePermits)
			require.GreaterOrEqual(t, firstPermit, 0, "[%s] gate never permitted B", d.name)
			require.NotContains(t, events[:firstPermit], attemptB,
				"[%s] B attempts started before the gate first permitted B", d.name)
			require.Equal(t, enqueued, mc.GetReplayEnqueued(htypes.ClusterB), "[%s] enqueued(B)", d.name)
			require.Equal(t, enqueued, mc.GetReplaySuccess(htypes.ClusterB), "[%s] success(B)", d.name)
			require.Zero(t, mc.GetReplayDropped(htypes.ClusterB), "[%s] admission and worker drops of B", d.name)
			pending, err = natsReplayer.PendingByCluster(ctx, htypes.ClusterB)
			require.NoError(t, err)
			require.Zero(t, pending, "[%s] B backlog after the drain", d.name)
			for _, key := range keys {
				requireConverged(t, d.name, a, b, table, key, "v")
			}
		})
	}
}
