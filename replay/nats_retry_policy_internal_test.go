package replay

import (
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// natsWorkerConstructors builds a NATS worker under a retry policy through each constructor
// and returns the error the construction was refused with:
// the checked constructor's error, or the one the legacy constructor stored for Start.
var natsWorkerConstructors = map[string]func(r *NATSReplayer, execute ExecuteFunc, policy ReplayRetryPolicy) error{
	"NewNATSWorkerChecked": func(r *NATSReplayer, execute ExecuteFunc, policy ReplayRetryPolicy) error {
		_, err := NewNATSWorkerChecked(r, execute, WithRetryPolicy(policy))

		return err
	},
	"NewNATSWorker": func(r *NATSReplayer, execute ExecuteFunc, policy ReplayRetryPolicy) error {
		return NewNATSWorker(r, execute, WithRetryPolicy(policy)).startupErr
	},
}

// otherRetryPolicy returns the retry policy that is not p.
func otherRetryPolicy(p ReplayRetryPolicy) ReplayRetryPolicy {
	if p == RetryBounded {
		return RetryWhileRetained
	}

	return RetryBounded
}

// requireRetryPolicyRefused requires err to be the option error a NATS worker is refused with
// when an earlier worker on its replayer fixed the policy named fixed.
func requireRetryPolicyRefused(t *testing.T, err error, fixed string) {
	t.Helper()
	var optErr *types.OptionError
	require.ErrorAs(t, err, &optErr)
	require.Equal(t, natsWorkerComponent, optErr.Component)
	require.Equal(t, "WithRetryPolicy", optErr.Option)
	require.Contains(t, optErr.Reason, fixed, "the reason names the policy in force")
}

// TestNATSWorker_AWorkerOfTheOtherRetryPolicyIsRefusedOnceOneIsBuilt pins that the first NATS worker built on a replayer
// fixes the replayer's retry policy, whichever constructor built it:
// a later worker with the other policy is refused by the checked constructor with an option error on WithRetryPolicy,
// and the legacy constructor stores that error, so Start returns it and starts nothing.
func TestNATSWorker_AWorkerOfTheOtherRetryPolicyIsRefusedOnceOneIsBuilt(t *testing.T) {
	js := startNATSForTest(t)
	for firstName, first := range bothRetryPolicies {
		for firstCtor, build := range natsWorkerConstructors {
			stream := "fixed-policy-" + firstCtor + "-" + firstName

			t.Run(firstCtor+"/"+firstName+"/then NewNATSWorkerChecked", func(t *testing.T) {
				r := newTestReplayer(t, js, stream+"-checked", stream+"-checked")
				require.NoError(t, build(r, succeed, first))

				worker, err := NewNATSWorkerChecked(r, succeed, WithRetryPolicy(otherRetryPolicy(first)))

				requireRetryPolicyRefused(t, err, firstName)
				require.Nil(t, worker)
			})

			t.Run(firstCtor+"/"+firstName+"/then NewNATSWorker", func(t *testing.T) {
				r := newTestReplayer(t, js, stream+"-legacy", stream+"-legacy")
				require.NoError(t, build(r, succeed, first))

				worker := NewNATSWorker(r, succeed, WithRetryPolicy(otherRetryPolicy(first)))
				stopOnCleanup(t, worker)

				requireRetryPolicyRefused(t, worker.Start(), firstName)
				require.False(t, worker.IsRunning())
			})
		}
	}
}

// TestNATSWorker_ARefusedRetryPolicyLeavesTheReplayerAsItWas pins that a worker refused for the other retry policy,
// through either constructor and in either order,
// changes neither the redelivery schedule, the corrupt-message observer, the cached consumers,
// nor the configuration the replayer writes to a consumer.
func TestNATSWorker_ARefusedRetryPolicyLeavesTheReplayerAsItWas(t *testing.T) {
	js := startNATSForTest(t)
	for firstName, first := range bothRetryPolicies {
		for ctorName, build := range natsWorkerConstructors {
			t.Run(firstName+"/then "+ctorName, func(t *testing.T) {
				stream := "refused-unchanged-" + firstName + "-" + ctorName
				r := newTestReplayer(t, js, stream, stream)
				_, err := NewNATSWorkerChecked(r, succeed, WithRetryPolicy(first))
				require.NoError(t, err)
				_, err = r.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 1)
				require.NoError(t, err)

				before := takeReplayerSnapshot(t, r)
				require.NotEmpty(t, before.cached)

				err = build(r, succeed, otherRetryPolicy(first))

				after := takeReplayerSnapshot(t, r)
				require.Equal(t, before.backoff, after.backoff, "the redelivery schedule is kept")
				require.Same(t, before.observer, after.observer, "the corrupt-message observer is kept")
				require.Equal(t, before.cached, after.cached, "the cached consumers are kept")
				require.Equal(t, before.consumer, after.consumer, "the consumer configuration is kept")
				requireRetryPolicyRefused(t, err, firstName)
			})
		}
	}
}

// replayerSnapshot is what a worker construction can change on a replayer.
type replayerSnapshot struct {
	backoff  []time.Duration
	observer *corruptObserver
	cached   []string
	// consumer is the configuration the replayer would write to the high-priority consumer of cluster A.
	consumer jetstream.ConsumerConfig
}

// takeReplayerSnapshot reads a replayerSnapshot of r under one hold of its lock.
func takeReplayerSnapshot(t *testing.T, r *NATSReplayer) replayerSnapshot {
	t.Helper()
	r.mu.RLock()
	defer r.mu.RUnlock()

	name, filterSubject := r.workerConsumer(types.ClusterA, types.PriorityHigh)
	consumer, err := r.consumerConfig(name, filterSubject)
	require.NoError(t, err)

	return replayerSnapshot{
		backoff:  slices.Clone(r.redeliveryBackoff),
		observer: r.corrupt.Load(),
		cached:   slices.Sorted(maps.Keys(r.consumers)),
		consumer: consumer,
	}
}

// TestNATSWorker_AWorkerRefusedForAnotherReasonFixesNoRetryPolicy pins that a construction refused for another reason,
// here a nil execute, does not fix its retry policy on the replayer:
// a worker with the other policy is built afterwards through the same constructor.
func TestNATSWorker_AWorkerRefusedForAnotherReasonFixesNoRetryPolicy(t *testing.T) {
	js := startNATSForTest(t)
	for policyName, policy := range bothRetryPolicies {
		for ctorName, build := range natsWorkerConstructors {
			t.Run(ctorName+"/"+policyName, func(t *testing.T) {
				stream := "other-reason-" + ctorName + "-" + policyName
				r := newTestReplayer(t, js, stream, stream)

				require.Error(t, build(r, nil, policy), "a nil execute is refused")

				require.NoError(t, build(r, succeed, otherRetryPolicy(policy)))
			})
		}
	}
}

// TestNATSWorker_ARefusedWorkerLeavesTheFixedRetryPolicyInPlace pins that a worker refused for the other retry policy
// does not take the replayer's policy over:
// a worker with the policy in force is still built afterwards, through either constructor.
func TestNATSWorker_ARefusedWorkerLeavesTheFixedRetryPolicyInPlace(t *testing.T) {
	js := startNATSForTest(t)
	for policyName, policy := range bothRetryPolicies {
		for ctorName, build := range natsWorkerConstructors {
			t.Run(ctorName+"/"+policyName, func(t *testing.T) {
				stream := "kept-policy-" + ctorName + "-" + policyName
				r := newTestReplayer(t, js, stream, stream)
				require.NoError(t, build(r, succeed, policy))

				requireRetryPolicyRefused(t, build(r, succeed, otherRetryPolicy(policy)), policyName)

				require.NoError(t, build(r, succeed, policy), "the policy in force is still accepted")
			})
		}
	}
}

// TestNATSWorker_TheFirstWorkerFixesTheRetryPolicyWhetherOrNotItRan pins that building the first worker
// is what fixes the policy:
// a worker that was never started, and one that was started and stopped, keep the other policy out alike.
func TestNATSWorker_TheFirstWorkerFixesTheRetryPolicyWhetherOrNotItRan(t *testing.T) {
	js := startNATSForTest(t)
	lives := []struct {
		name string
		live func(t *testing.T, w *Worker)
	}{
		{name: "never-started", live: func(*testing.T, *Worker) {}},
		{name: "started-and-stopped", live: func(t *testing.T, w *Worker) {
			require.NoError(t, w.Start())
			w.Stop()
			require.False(t, w.IsRunning())
		}},
	}
	for _, life := range lives {
		for policyName, policy := range bothRetryPolicies {
			t.Run(life.name+"/"+policyName, func(t *testing.T) {
				stream := "first-fixes-" + life.name + "-" + policyName
				r := newTestReplayer(t, js, stream, stream)
				first, err := NewNATSWorkerChecked(r, succeed, WithRetryPolicy(policy))
				require.NoError(t, err)
				life.live(t, first)

				_, err = NewNATSWorkerChecked(r, succeed, WithRetryPolicy(otherRetryPolicy(policy)))

				requireRetryPolicyRefused(t, err, policyName)
			})
		}
	}
}

// TestNATSWorker_OppositeRetryPoliciesBuiltAtOnceShareOnePolicy pins that workers of both policies
// built concurrently on one replayer, through both constructors, are all of one policy,
// and that a refused RetryWhileRetained worker installed no redelivery schedule.
// The replayer has a fake stream and no server: building a worker sends nothing.
func TestNATSWorker_OppositeRetryPoliciesBuiltAtOnceShareOnePolicy(t *testing.T) {
	const rounds, builders = 200, 8
	for round := range rounds {
		r := newReplayerWithFakeConsumers(nil)
		r.stream = &infoStream{}
		start := make(chan struct{})
		built := make([]bool, builders)
		var wg sync.WaitGroup
		for i := range builders {
			// Even builders run RetryBounded, odd ones RetryWhileRetained;
			// the first half goes through the checked constructor, the second through the legacy one.
			policy := RetryBounded
			if i%2 == 1 {
				policy = RetryWhileRetained
			}
			wg.Go(func() {
				<-start
				if i < builders/2 {
					_, err := NewNATSWorkerChecked(r, succeed, WithRetryPolicy(policy))
					built[i] = err == nil
				} else {
					built[i] = NewNATSWorker(r, succeed, WithRetryPolicy(policy)).startupErr == nil
				}
			})
		}
		close(start)
		wg.Wait()

		var bounded, retained int
		for i, ok := range built {
			switch {
			case ok && i%2 == 0:
				bounded++
			case ok:
				retained++
			}
		}
		require.Truef(t, (bounded == 0) != (retained == 0),
			"round %d: %d RetryBounded and %d RetryWhileRetained workers were built", round, bounded, retained)
		require.Equalf(t, builders/2, bounded+retained, "round %d: every worker of the policy in force is built", round)
		if bounded > 0 {
			require.Nil(t, r.redeliveryBackoff, "round %d: a refused RetryWhileRetained worker installed its schedule", round)
		} else {
			require.NotNil(t, r.redeliveryBackoff, "round %d", round)
		}
	}
}

// TestNewNATSWorker_AnInvalidRetryPolicyFixesTheDefaultPolicy pins that the legacy constructor
// fixes the policy its worker will run:
// it replaces an invalid policy value with the default, RetryWhileRetained, before the policy is fixed,
// so a RetryBounded worker is refused afterwards.
func TestNewNATSWorker_AnInvalidRetryPolicyFixesTheDefaultPolicy(t *testing.T) {
	r := newReplayerWithFakeConsumers(nil)
	r.stream = &infoStream{}
	require.NoError(t, NewNATSWorker(r, succeed, WithRetryPolicy(ReplayRetryPolicy(99))).startupErr)

	_, err := NewNATSWorkerChecked(r, succeed, WithRetryPolicy(RetryBounded))

	requireRetryPolicyRefused(t, err, "RetryWhileRetained")
}
