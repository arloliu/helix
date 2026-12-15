package scenarios

import (
	"testing"

	htypes "github.com/arloliu/helix/types"
	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
)

func insertPayload(cluster htypes.ClusterID, key any) htypes.ReplayPayload {
	return htypes.ReplayPayload{
		TargetCluster: cluster,
		Query:         "INSERT INTO test_data (id, data) VALUES (?, ?)",
		Args:          []any{key, []byte{0}},
	}
}

func TestReplayLedger_CountsASuccessAfterAFailedAttempt(t *testing.T) {
	var l ReplayLedger
	retried, fresh := insertPayload(htypes.ClusterB, gocql.TimeUUID()), insertPayload(htypes.ClusterB, gocql.TimeUUID())

	l.succeeded(fresh)
	require.Zero(t, l.Retried(), "a first-attempt success is not a retry")

	l.failed(retried)
	l.failed(retried)
	l.succeeded(retried)
	l.succeeded(retried)
	require.EqualValues(t, 1, l.Retried(), "one payload succeeded after failing")
}

func TestReplayLedger_ExcusesExactlyTheDroppedRows(t *testing.T) {
	var l ReplayLedger
	k1, k2 := gocql.TimeUUID(), gocql.TimeUUID()
	l.droppedPayload(htypes.ReplayPayload{
		TargetCluster: htypes.ClusterB,
		IsBatch:       true,
		BatchStatements: []htypes.BatchStatement{
			{Query: "INSERT", Args: []any{k1, []byte{0}}},
			{Query: "INSERT", Args: []any{k2, []byte{0}}},
		},
	})
	l.droppedPayload(insertPayload(htypes.ClusterB, "not a row id"))
	require.EqualValues(t, 2, l.Drops(htypes.ClusterB))
	require.Zero(t, l.Drops(htypes.ClusterA))
	require.Equal(t, [][]gocql.UUID{{k1, k2}, nil}, l.dropped[htypes.ClusterB],
		"every row of the dropped batch, and none for a payload with no row id")
}
