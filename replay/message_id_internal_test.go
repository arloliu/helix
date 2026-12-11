package replay

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

func identityOf(t *testing.T, payload types.ReplayPayload) string {
	t.Helper()
	msg, err := newNATSReplayMessage(payload)
	require.NoError(t, err)

	return msg.messageID()
}

func TestMessageID_IsStableAndCanonical(t *testing.T) {
	base := types.ReplayPayload{
		TargetCluster: types.ClusterA,
		Query:         "INSERT INTO t (k, v) VALUES (?, ?)",
		Args:          []any{1, map[string]any{"b": 2, "a": map[string]any{"y": 1, "x": 2}}},
		Timestamp:     1_700_000_000_000_000,
		Priority:      types.PriorityHigh,
	}
	first := identityOf(t, base)
	require.Equal(t, first, identityOf(t, base), "the same payload always gets the same id")

	reordered := base
	reordered.Args = []any{1, map[string]any{"a": map[string]any{"x": 2, "y": 1}, "b": 2}}
	require.Equal(t, first, identityOf(t, reordered), "map key order does not change the id, even nested")
}

func TestMessageID_DistinguishesEveryIdentityField(t *testing.T) {
	quorum := types.Quorum
	base := types.ReplayPayload{
		TargetCluster: types.ClusterA,
		Query:         "INSERT INTO t (k, v) VALUES (?, ?)",
		Args:          []any{1, "v"},
		Timestamp:     1_700_000_000_000_000,
	}
	first := identityOf(t, base)

	variants := map[string]func(p *types.ReplayPayload){
		"arguments":            func(p *types.ReplayPayload) { p.Args = []any{1, "w"} },
		"cluster":              func(p *types.ReplayPayload) { p.TargetCluster = types.ClusterB },
		"timestamp":            func(p *types.ReplayPayload) { p.Timestamp++ },
		"priority":             func(p *types.ReplayPayload) { p.Priority = types.PriorityLow },
		"consistency presence": func(p *types.ReplayPayload) { c := types.Consistency(0); p.Consistency = &c },
		"consistency value":    func(p *types.ReplayPayload) { p.Consistency = &quorum },
		"serial consistency":   func(p *types.ReplayPayload) { p.SerialConsistency = &quorum },
		"variant": func(p *types.ReplayPayload) {
			p.IsBatch = true
			p.BatchStatements = []types.BatchStatement{{Query: p.Query, Args: p.Args}}
			p.Query, p.Args = "", nil
		},
	}
	for name, change := range variants {
		p := base
		change(&p)
		require.NotEqual(t, first, identityOf(t, p), "%s is part of the identity", name)
	}
}

func TestMessageID_BatchOrderMatters(t *testing.T) {
	batch := types.ReplayPayload{
		TargetCluster: types.ClusterA,
		IsBatch:       true,
		BatchType:     types.LoggedBatch,
		BatchStatements: []types.BatchStatement{
			{Query: "INSERT INTO t (k) VALUES (?)", Args: []any{1}},
			{Query: "INSERT INTO t (k) VALUES (?)", Args: []any{2}},
		},
		Timestamp: 1_700_000_000_000_000,
	}
	first := identityOf(t, batch)
	swapped := batch
	swapped.BatchStatements = []types.BatchStatement{batch.BatchStatements[1], batch.BatchStatements[0]}
	require.NotEqual(t, first, identityOf(t, swapped))
}

func TestMessageID_AbsentForNonIdempotentPayloads(t *testing.T) {
	counter := types.ReplayPayload{
		TargetCluster: types.ClusterA,
		Query:         "UPDATE counters SET hits = hits + 1 WHERE id = ?",
		Args:          []any{1},
		Timestamp:     1_700_000_000_000_000,
		NonIdempotent: true,
	}
	require.Empty(t, identityOf(t, counter), "two distinct counter updates may share every field")
}

// The identity layout is pinned by a golden value: a change to the fields
// or their order must bump identitySchema on purpose.
func TestMessageID_GoldenValue(t *testing.T) {
	msg := makeSimpleNATSMsg(t, "INSERT INTO t (k) VALUES (?)", 1)
	require.Equal(t, "bdbd96d86c608e9623084a995e0e9ec445ace8cc25146fcd57497c81060dece4", msg.messageID())
}

// TestMessageID_StableAcrossNilPointerAndTimePointerEncoding pins message ids recorded from the encoder
// before nil pointers and *time.Time were handled.
// Every argument that encoded the same then keeps its id;
// a nil pointer that encoded to a value now has the id of any nil argument,
// and a *time.Time in a zone whose offset has a seconds part has the id of its time.Time value.
func TestMessageID_StableAcrossNilPointerAndTimePointerEncoding(t *testing.T) {
	single := func(args ...any) types.ReplayPayload {
		return types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT", Args: args, Timestamp: 1, Priority: types.PriorityHigh}
	}
	id := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	text := "x"

	stable := []struct {
		name    string
		payload types.ReplayPayload
		want    string
	}{
		{name: "ordinary values", payload: single(int64(1), "v", true, 1.5), want: "bd5f76df3f655052cf8f1084e0076316bcdbe31b23bd78f550452d924e5240cd"},
		{name: "*string", payload: single(&text), want: "78859421a8e775a736c53a6ca8c7a131812080e10865ed4452b1b3621373f4d2"},
		{name: "*uuid.UUID", payload: single(&id), want: "aeda5c5d104fb7cedc840c10493db6539c260bf2db05a186516e2e95bf498b18"},
		{name: "one-key map", payload: single(map[string]any{"k": "v"}), want: "7384d766a229d20daac71f2f198dc3f0a70cb62661e154bdcfd9389d8dfba255"},
		{name: "batch", payload: types.ReplayPayload{
			TargetCluster: types.ClusterA, IsBatch: true, Timestamp: 1, Priority: types.PriorityHigh,
			BatchStatements: []types.BatchStatement{{Query: "INSERT", Args: []any{int64(1), "v", true, 1.5, &text, &id, map[string]any{"k": "v"}}}},
		}, want: "16b7dff17109d73016dc0345b6d9eb137745b28cdf5f445b68eabe5a1a2f7eaf"},
	}
	for _, tt := range stable {
		t.Run("stable/"+tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, identityOf(t, tt.payload))
		})
	}

	nilID := identityOf(t, single((*string)(nil)))
	changed := []struct {
		name  string
		arg   any
		oldID string
	}{
		{name: "nil-safe pointer-receiver MarshalBinary", arg: (*nilSafeBinary)(nil), oldID: "8658262a48d49adc1b15910ac4574f900bfdba38e1334d654a53bceba6939c6e"},
		{name: "nil-safe pointer-receiver MarshalMsg", arg: (*nilSafeMsg)(nil), oldID: "40ae29b9a19cbe45e90cdce710234cdffb0502cc79aa089cd8e857b345a0e94a"},
		{name: "nil-safe extension", arg: (*nilSafeExtension)(nil), oldID: "606d2e7e9055ad5db6b676050c585c2ed89ff0a179129bb1b1d8f606a7e78f0f"},
		{name: "extension with zero Len", arg: (*emptyExtension)(nil), oldID: "cf90de9529dba807e6f2170d810f65257aeba761fa58a686a7e7923c6878dadc"},
	}
	for _, tt := range changed {
		t.Run("nil pointer/"+tt.name, func(t *testing.T) {
			got := identityOf(t, single(tt.arg))
			require.NotEqual(t, tt.oldID, got)
			require.Equal(t, nilID, got)
		})
	}

	t.Run("*time.Time with a seconds offset", func(t *testing.T) {
		at := time.Date(2026, 12, 10, 1, 2, 3, 4000, time.FixedZone("odd", 3601))
		got := identityOf(t, single(&at))
		require.NotEqual(t, "4d8f0c3ff46775b4306d0a46c4d031f6e10bf8b31658ca0471b9a5fdbff1132e", got)
		require.Equal(t, identityOf(t, single(at)), got)
	})
}
