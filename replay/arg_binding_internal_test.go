package replay

import (
	"testing"
	"time"

	gocqlv2 "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// marshalFunc binds a value to one CQL type through one driver's Marshal, without a database.
type marshalFunc func(value any) ([]byte, error)

// drivers returns the marshal function of each pinned driver for one CQL type.
func drivers(v1 gocql.TypeInfo, v2 gocqlv2.TypeInfo) map[string]marshalFunc {
	return map[string]marshalFunc{
		"gocql":   func(value any) ([]byte, error) { return gocql.Marshal(v1, value) },
		"gocqlv2": func(value any) ([]byte, error) { return gocqlv2.Marshal(v2, value) },
	}
}

// nativeType returns the marshal function of each pinned driver for one native CQL type.
func nativeType(v1 gocql.Type, v2 gocqlv2.Type) map[string]marshalFunc {
	return drivers(gocql.NewNativeType(4, v1, ""), gocqlv2.NewNativeType(4, v2, ""))
}

// replayedForm returns what a replay worker hands the driver for arg:
// the value encoded by the NATS replayer and decoded again.
func replayedForm(t *testing.T, arg any) any {
	t.Helper()

	raw, err := encodeArgs([]any{arg})
	require.NoError(t, err)
	decoded, err := decodeArgs(raw)
	require.NoError(t, err)
	require.Len(t, decoded, 1)

	return decoded[0]
}

// TestReplayedArgumentBindsLikeTheOriginal asserts, for each pinned driver, that the replayed form of
// a *time.Time and of a nil pointer binds to the same bytes as the argument the live write bound.
// It covers only the shapes the replay encoder claims to carry faithfully.
func TestReplayedArgumentBindsLikeTheOriginal(t *testing.T) {
	timestamp := nativeType(gocql.TypeTimestamp, gocqlv2.TypeTimestamp)
	text := nativeType(gocql.TypeVarchar, gocqlv2.TypeVarchar)
	uuidType := nativeType(gocql.TypeUUID, gocqlv2.TypeUUID)
	blob := nativeType(gocql.TypeBlob, gocqlv2.TypeBlob)

	utc := time.Date(2026, 12, 10, 1, 2, 3, 4000, time.UTC)
	ist := time.Date(2026, 12, 10, 1, 2, 3, 4000, time.FixedZone("ist", 19800))
	odd := time.Date(2026, 12, 10, 1, 2, 3, 4000, time.FixedZone("odd", 3601))

	tests := []struct {
		name     string
		arg      any
		types    map[string]marshalFunc
		wantNull bool
	}{
		{name: "*time.Time in UTC", arg: &utc, types: timestamp},
		{name: "*time.Time at +05:30", arg: &ist, types: timestamp},
		{name: "*time.Time with a seconds offset", arg: &odd, types: timestamp},
		{name: "nil *time.Time", arg: (*time.Time)(nil), types: timestamp, wantNull: true},
		{name: "nil *string", arg: (*string)(nil), types: text, wantNull: true},
		{name: "nil *uuid.UUID", arg: (*uuid.UUID)(nil), types: uuidType, wantNull: true},
		{name: "nil-safe pointer-receiver MarshalBinary", arg: (*nilSafeBinary)(nil), types: blob, wantNull: true},
	}

	for _, tt := range tests {
		for driver, marshal := range tt.types {
			t.Run(tt.name+"/"+driver, func(t *testing.T) {
				live, err := marshal(tt.arg)
				require.NoError(t, err)
				replayed, err := marshal(replayedForm(t, tt.arg))
				require.NoError(t, err)
				require.Equal(t, live, replayed)
				if tt.wantNull {
					require.Nil(t, live)
				}
			})
		}
	}
}

// TestReplayedTypedNilInAnySliceBindsAsNullTupleComponentWhereTheLiveWriteBindsEmpty pins a known limitation
// of the NATS replayer: a typed nil pointer inside a []any bound to a tuple is bound by the live write
// as an empty component and replayed as a NULL one.
// A typed pointer slice binds as NULL on both sides.
func TestReplayedTypedNilInAnySliceBindsAsNullTupleComponentWhereTheLiveWriteBindsEmpty(t *testing.T) {
	v1Tuple := gocql.TupleTypeInfo{
		NativeType: gocql.NewNativeType(4, gocql.TypeTuple, ""),
		Elems:      []gocql.TypeInfo{gocql.NewNativeType(4, gocql.TypeVarchar, "")},
	}
	v2Tuple := gocqlv2.TupleTypeInfo{Elems: []gocqlv2.TypeInfo{gocqlv2.NewNativeType(4, gocqlv2.TypeVarchar, "")}}
	for driver, marshal := range drivers(v1Tuple, v2Tuple) {
		t.Run(driver, func(t *testing.T) {
			anySlice := []any{(*string)(nil)}
			live, err := marshal(anySlice)
			require.NoError(t, err)
			require.Equal(t, []byte{0x00, 0x00, 0x00, 0x00}, live)
			replayed, err := marshal(replayedForm(t, anySlice))
			require.NoError(t, err)
			require.Equal(t, []byte{0xff, 0xff, 0xff, 0xff}, replayed)

			typed := []*string{nil}
			live, err = marshal(typed)
			require.NoError(t, err)
			replayed, err = marshal(replayedForm(t, typed))
			require.NoError(t, err)
			require.Equal(t, live, replayed)
		})
	}
}
