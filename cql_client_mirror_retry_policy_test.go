package helix_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix"
	"github.com/arloliu/helix/internal/test/testutil"
	"github.com/arloliu/helix/replay"
	"github.com/arloliu/helix/types"
)

// TestNewCQLClient_FailsWhenTheMirrorReplayerHasARetryBoundedWorker pins that NewCQLClient fails
// when WithMirrorReplayer names a NATS replayer that already has a RetryBounded worker:
// the worker the client builds for it runs RetryWhileRetained, the replayer refuses it,
// and the client returns the option error wrapped as a failed start of the mirror replay worker.
// The package's goroutine check covers the claim that the failed construction leaves nothing running.
func TestNewCQLClient_FailsWhenTheMirrorReplayerHasARetryBoundedWorker(t *testing.T) {
	js := testutil.StartEmbeddedNATS(t)
	replayer, err := replay.NewNATSReplayer(js,
		replay.WithStreamName("test-mirror-retry-policy"),
		replay.WithSubjectPrefix("test.mirror.retry.policy"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = replayer.Close() })
	execute := func(context.Context, types.ReplayPayload) error { return nil }
	_, err = replay.NewNATSWorkerChecked(replayer, execute, replay.WithRetryPolicy(replay.RetryBounded))
	require.NoError(t, err)

	target, err := helix.NewCQLClient(newAlwaysOKSession(), nil)
	require.NoError(t, err)
	t.Cleanup(target.Close)

	client, err := helix.NewCQLClient(newAlwaysOKSession(), newAlwaysOKSession(),
		helix.WithMirror(target),
		helix.WithMirrorReplayer(replayer),
	)
	if client != nil {
		t.Cleanup(client.Close)
	}

	require.ErrorContains(t, err, "start mirror replay worker: ")
	var optErr *types.OptionError
	require.ErrorAs(t, err, &optErr)
	require.Equal(t, "WithRetryPolicy", optErr.Option)
	require.Contains(t, optErr.Reason, "RetryBounded")
	require.Nil(t, client)
}
