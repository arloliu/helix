package replay

import (
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/types"
)

// boundCheckBackend returns a worker backend on a replayer whose stream is the fake stream,
// bound when bound is set, and the logger that keeps the lines it logs.
func boundCheckBackend(stream jetstream.Stream, bound bool) (*natsBackend, *recordingWorkerLogger) {
	r := budgetReplayer(stream)
	r.config.StreamName = "admin-stream"
	r.config.BindExistingStream = bound
	b := budgetBackend(r, metrics.NewNopMetrics(), map[uint64]int{})
	logger := &recordingWorkerLogger{}
	b.config.Logger = logger

	return b, logger
}

// TestNATSBackend_DepthReadChecksTheBoundStreamAgain pins how a worker on a bound replayer
// reports a stream whose configuration changes after the replayer was built:
// one error line when the check starts failing or its violations change,
// one info line when it passes again, nothing while the result stays the same,
// one result for the whole worker whichever cluster's read carries it,
// and nothing for a read that fails.
func TestNATSBackend_DepthReadChecksTheBoundStreamAgain(t *testing.T) {
	passing := jetstream.StreamConfig{Subjects: []string{"budget.*.*"}, Retention: jetstream.WorkQueuePolicy}
	limits := passing
	limits.Retention = jetstream.LimitsPolicy
	limitsNoAck := limits
	limitsNoAck.NoAck = true

	stream := &infoStream{}
	b, logger := boundCheckBackend(stream, true)
	read := func(cluster types.ClusterID, cfg jetstream.StreamConfig) {
		stream.info, stream.err = &jetstream.StreamInfo{Config: cfg}, nil
		b.reportDepth(t.Context(), cluster)
	}

	read(types.ClusterA, passing)
	require.Empty(t, logger.matching("error", ""), "a stream that passes is not reported")
	require.Empty(t, logger.matching("info", ""))

	read(types.ClusterA, limits)
	read(types.ClusterB, limits)
	read(types.ClusterA, limits)
	errorsLogged := logger.matching("error", "")
	require.Len(t, errorsLogged, 1, "the same violations are reported once, whichever cluster reads them")
	require.Contains(t, errorsLogged[0], "admin-stream")
	require.Contains(t, errorsLogged[0], "retention is Limits, must be WorkQueue")

	read(types.ClusterB, limitsNoAck)
	errorsLogged = logger.matching("error", "")
	require.Len(t, errorsLogged, 2, "a change of the violations is reported")
	require.Contains(t, errorsLogged[1], "retention is Limits, must be WorkQueue")
	require.Contains(t, errorsLogged[1], "no-ack is true, must be false")

	stream.err = errors.New("stream info refused")
	b.reportDepth(t.Context(), types.ClusterA)
	read(types.ClusterA, passing)
	read(types.ClusterB, passing)
	infos := logger.matching("info", "")
	require.Len(t, infos, 1, "passing again is reported once")
	require.Contains(t, infos[0], "admin-stream")
	require.Len(t, logger.matching("error", ""), 2, "a failed read reports nothing")
}

// TestNATSBackend_DepthReadDoesNotCheckAManagedStream pins that a worker on a managed replayer never checks the stream,
// whose configuration the replayer writes itself:
// a reply whose configuration would fail every condition, as a fake stream's empty one does, logs nothing.
func TestNATSBackend_DepthReadDoesNotCheckAManagedStream(t *testing.T) {
	stream := &infoStream{info: &jetstream.StreamInfo{}}
	b, logger := boundCheckBackend(stream, false)

	b.reportDepth(t.Context(), types.ClusterA)
	b.reportDepth(t.Context(), types.ClusterB)

	require.Empty(t, logger.matching("error", ""))
	require.Empty(t, logger.matching("info", ""))
}
