package scenarios

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	htypes "github.com/arloliu/helix/types"
)

// TestGateWatch_PermitAskedBeforeTheHoldDoesNotEndIt pins that only a gate call
// that began after Hold can end the hold: a permit decided before it, but
// reported after it, is stale.
func TestGateWatch_PermitAskedBeforeTheHoldDoesNotEndIt(t *testing.T) {
	w := &GateWatch{}
	asked := make(chan struct{})
	answer := make(chan struct{})
	stale := w.Gate(func(htypes.ClusterID) bool {
		close(asked)
		<-answer

		return true
	})
	done := make(chan bool, 1)
	go func() { done <- stale(htypes.ClusterB) }()

	<-asked
	w.Hold()
	close(answer)
	require.True(t, <-done)
	require.True(t, w.Holding(), "a permit asked for before the hold must not end it")

	fresh := w.Gate(func(htypes.ClusterID) bool { return true })
	require.True(t, fresh(htypes.ClusterB))
	require.False(t, w.Holding(), "a permit asked for during the hold ends it")
}

// TestGateWatch_JudgesAttemptsAgainstTheHold pins the per-payload rule:
// a payload written before the hold may start one attempt during it,
// a second is a violation, and a payload written during the hold may start none.
// It also pins that a payload whose last attempt failed counts as a retry held.
func TestGateWatch_JudgesAttemptsAgainstTheHold(t *testing.T) {
	w := &GateWatch{}
	var result error
	execute := w.Execute(func(context.Context, htypes.ReplayPayload) error { return result })
	ctx := t.Context()

	// Timestamps a second either side of the mark, so the test never depends on crossing a microsecond.
	old := htypes.ReplayPayload{TargetCluster: htypes.ClusterB, Timestamp: time.Now().Add(-time.Second).UnixMicro(), Query: "old"}
	result = errors.New("cluster B is down")
	require.Error(t, execute(ctx, old))
	w.Hold()
	require.Equal(t, 1, w.RetriesHeld(), "the failed payload is waiting on a retry")

	require.Error(t, execute(ctx, old))
	require.Empty(t, w.TakeViolations(), "one attempt admitted before the hold may still start")
	require.Error(t, execute(ctx, old))
	require.Len(t, w.TakeViolations(), 1, "a second attempt during the hold breaks it")

	written := htypes.ReplayPayload{TargetCluster: htypes.ClusterB, Timestamp: time.Now().Add(time.Second).UnixMicro(), Query: "new"}
	require.Error(t, execute(ctx, written))
	require.Len(t, w.TakeViolations(), 1, "a payload written during the hold may not start")

	other := htypes.ReplayPayload{TargetCluster: htypes.ClusterA, Timestamp: time.Now().UnixMicro(), Query: "a"}
	require.Error(t, execute(ctx, other))
	require.Empty(t, w.TakeViolations(), "attempts against A are not judged")
}
