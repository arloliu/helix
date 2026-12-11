package replay

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
	"gopkg.in/inf.v0"

	"github.com/arloliu/helix/types"
)

// TestArgRoundtripRegression is the full matrix of CQL argument types that a
// replay payload must carry through the NATS encode/decode path without loss.
// Each row states the Go value a caller passes to the driver and the value the
// replay worker must hand back to the driver after a round-trip.
//
// Varint, decimal, inet, CQL duration, and empty blob values travel as
// explicit encodings; a driver duration comes back as a [types.Duration],
// which the bundled adapters convert when binding.
func TestArgRoundtripRegression(t *testing.T) {
	bigValue, ok := new(big.Int).SetString("123456789012345678901234567890", 10)
	require.True(t, ok)

	tests := []struct {
		name  string
		input any
		want  any
	}{
		// Already correct: msgp widens all signed integers to int64, which gocql
		// marshals back into int/bigint/smallint/tinyint columns.
		{
			name:  "int widens to int64",
			input: int(42),
			want:  int64(42),
		},
		// Already correct: the instant survives, the zone is normalized to UTC.
		{
			name:  "time.Time keeps the instant",
			input: time.Date(2026, 9, 2, 10, 30, 0, 0, time.FixedZone("CST", 8*3600)),
			want:  time.Date(2026, 9, 2, 2, 30, 0, 0, time.UTC),
		},
		// Already correct: UUID-shaped arrays travel as a msgp extension and come
		// back as a 16-byte slice, which gocql accepts for uuid/timeuuid/blob.
		{
			name:  "[16]byte becomes 16-byte slice",
			input: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			want:  []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		},
		{
			name:  "gocql.UUID becomes 16-byte slice",
			input: gocql.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			want:  []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		},

		// Assumption: a varint argument decodes back to an equal *big.Int so the worker can pass it to the driver unchanged.
		// Any other representation is acceptable only if gocql marshals it to the same varint bytes.
		{
			name:  "*big.Int round-trips as equal *big.Int",
			input: bigValue,
			want:  bigValue,
		},
		{
			name:  "*inf.Dec round-trips as equal *inf.Dec",
			input: inf.NewDec(12345, 2),
			want:  inf.NewDec(12345, 2),
		},
		{
			name:  "net.IP v4 round-trips as equal net.IP",
			input: net.ParseIP("10.0.0.1"),
			want:  net.ParseIP("10.0.0.1"),
		},
		{
			name:  "net.IP v6 round-trips as equal net.IP",
			input: net.ParseIP("2001:db8::1"),
			want:  net.ParseIP("2001:db8::1"),
		},
		{
			name:  "gocql.Duration round-trips as the equal types.Duration",
			input: gocql.Duration{Months: 1, Days: 2, Nanoseconds: 3},
			want:  types.Duration{Months: 1, Days: 2, Nanoseconds: 3},
		},
		// An empty blob must stay an empty blob: decoding it as nil makes the
		// replay write NULL (a tombstone) where the original wrote an empty value.
		{
			name:  "empty []byte stays empty and non-nil",
			input: []byte{},
			want:  []byte{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := encodeArgs([]any{tt.input})
			require.NoError(t, err)

			decoded, err := decodeArgs(encoded)
			require.NoError(t, err)
			require.Len(t, decoded, 1)

			requireArgEqual(t, tt.want, decoded[0])
		})
	}
}

// TestMemoryReplayerEnqueueRejectsUnsupportedArgType asserts that the memory backend refuses argument types
// no backend can carry, at enqueue time, instead of accepting them silently.
// The NATS backend already fails for these types when it encodes;
// both backends must apply the same check so callers get the same answer regardless of which replayer is configured.
func TestMemoryReplayerEnqueueRejectsUnsupportedArgType(t *testing.T) {
	type udt struct {
		Name string
		Age  int
	}

	tests := []struct {
		name string
		arg  any
	}{
		{name: "map with non-string keys", arg: map[int]string{1: "a"}},
		{name: "struct value", arg: udt{Name: "x", Age: 1}},
		{name: "struct pointer", arg: &udt{Name: "x", Age: 1}},
		{name: "invalid inet", arg: net.IP{1, 2, 3}},
		{name: "invalid inet inside a slice", arg: []net.IP{{1, 2, 3}}},
		{name: "pointer to a pointer to a varint", arg: new(new(big.Int).SetInt64(1))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			replayer := NewMemoryReplayer()
			t.Cleanup(replayer.Close)

			err := replayer.Enqueue(t.Context(), types.ReplayPayload{
				TargetCluster: "A",
				Query:         "INSERT INTO t (k, v) VALUES (?, ?)",
				Args:          []any{"k", tt.arg},
			})
			require.ErrorIs(t, err, types.ErrUnsupportedReplayArg, "enqueue must reject %T", tt.arg)
			require.Equal(t, 0, replayer.Len(), "rejected payload must not be queued")
		})
	}
}

// requireArgEqual compares a decoded argument against the desired value using
// the equality each type defines, since plain require.Equal treats a nil and an
// empty byte slice as the same and compares big numbers structurally.
func requireArgEqual(t *testing.T, want, got any) {
	t.Helper()

	switch w := want.(type) {
	case *big.Int:
		g, ok := got.(*big.Int)
		require.True(t, ok, "want *big.Int, got %T", got)
		require.Zero(t, w.Cmp(g), "want %s, got %s", w, g)
	case *inf.Dec:
		g, ok := got.(*inf.Dec)
		require.True(t, ok, "want *inf.Dec, got %T", got)
		require.Zero(t, w.Cmp(g), "want %s, got %s", w, g)
	case net.IP:
		g, ok := got.(net.IP)
		require.True(t, ok, "want net.IP, got %T", got)
		require.True(t, w.Equal(g), "want %s, got %s", w, g)
	case time.Time:
		g, ok := got.(time.Time)
		require.True(t, ok, "want time.Time, got %T", got)
		require.True(t, w.Equal(g), "want %s, got %s", w, g)
	case []byte:
		g, ok := got.([]byte)
		require.True(t, ok, "want []byte, got %T", got)
		require.NotNil(t, g, "want non-nil []byte, got nil")
		require.Equal(t, w, g)
	default:
		require.Equal(t, want, got)
	}
}

// valueReceiverBinary has a value-receiver MarshalBinary,
// so calling it through a nil pointer panics.
type valueReceiverBinary [4]byte

func (valueReceiverBinary) MarshalBinary() ([]byte, error) { return []byte{1, 2, 3}, nil }

// valueReceiverMsg has a value-receiver MarshalMsg,
// so calling it through a nil pointer panics.
type valueReceiverMsg struct{}

func (valueReceiverMsg) MarshalMsg(b []byte) ([]byte, error) { return msgp.AppendString(b, "v"), nil }

// nilSafeBinary has a pointer-receiver MarshalBinary that accepts a nil receiver
// and returns 16 zero bytes for it.
type nilSafeBinary struct{ b [16]byte }

func (p *nilSafeBinary) MarshalBinary() ([]byte, error) {
	if p == nil {
		return make([]byte, 16), nil
	}

	return p.b[:], nil
}

// nilSafeMsg has a pointer-receiver MarshalMsg that accepts a nil receiver
// and writes the string "absent" for it.
type nilSafeMsg struct{ s string }

func (p *nilSafeMsg) MarshalMsg(b []byte) ([]byte, error) {
	if p == nil {
		return msgp.AppendString(b, "absent"), nil
	}

	return msgp.AppendString(b, p.s), nil
}

// nilSafeExtension implements only msgp.Extension, with methods that accept a nil receiver.
type nilSafeExtension struct{}

func (*nilSafeExtension) ExtensionType() int8 { return 99 }
func (*nilSafeExtension) Len() int            { return 3 }
func (*nilSafeExtension) MarshalBinaryTo(b []byte) error {
	copy(b, "nil")

	return nil
}
func (*nilSafeExtension) UnmarshalBinary([]byte) error { return nil }

// emptyExtension implements only msgp.Extension with a zero Len,
// so msgp never calls its MarshalBinaryTo, which would panic on a nil receiver.
type emptyExtension struct{ x byte }

func (*emptyExtension) ExtensionType() int8 { return 98 }
func (*emptyExtension) Len() int            { return 0 }
func (e *emptyExtension) MarshalBinaryTo(b []byte) error {
	b[0] = e.x

	return nil
}
func (*emptyExtension) UnmarshalBinary([]byte) error { return nil }

// nilErrorMsgCalls counts every call of nilErrorMsg.MarshalMsg.
var nilErrorMsgCalls atomic.Int64

// nilErrorMsg has a pointer-receiver MarshalMsg that accepts a nil receiver
// and returns an ordinary error for it.
type nilErrorMsg struct{ s string }

func (p *nilErrorMsg) MarshalMsg(b []byte) ([]byte, error) {
	nilErrorMsgCalls.Add(1)
	if p == nil {
		return b, errors.New("nilErrorMsg: nil receiver")
	}

	return msgp.AppendString(b, p.s), nil
}

// panickingBinary has a MarshalBinary that panics.
type panickingBinary struct{}

func (panickingBinary) MarshalBinary() ([]byte, error) { panic("caller marshaler exploded") }

// panickingMsg has a MarshalMsg that appends bytes and then panics.
type panickingMsg struct{}

func (panickingMsg) MarshalMsg(b []byte) ([]byte, error) {
	b = msgp.AppendString(b, "partial")
	panic(fmt.Sprintf("caller marshaler exploded after %d bytes", len(b)))
}

// panickingExtension is a msgp extension whose MarshalBinaryTo panics.
type panickingExtension struct{}

func (panickingExtension) ExtensionType() int8          { return 97 }
func (panickingExtension) Len() int                     { return 1 }
func (panickingExtension) MarshalBinaryTo([]byte) error { panic("caller marshaler exploded") }
func (panickingExtension) UnmarshalBinary([]byte) error { return nil }

// selfPanickingValue panics with itself when it is formatted,
// which fmt does not absorb the way it absorbs a String that panics with a string.
type selfPanickingValue struct{}

func (v selfPanickingValue) String() string { panic(v) }

// selfPanickingBinary has a MarshalBinary that panics with a selfPanickingValue.
type selfPanickingBinary struct{}

func (selfPanickingBinary) MarshalBinary() ([]byte, error) { panic(selfPanickingValue{}) }

// encodeOneArg encodes arg as the only argument of a list and returns the result as hex.
func encodeOneArg(t *testing.T, arg any) string {
	t.Helper()

	var (
		raw msgp.Raw
		err error
	)
	require.NotPanics(t, func() { raw, err = encodeArgs([]any{arg}) })
	require.NoError(t, err)

	return hex.EncodeToString(raw)
}

// TestEncodeArgs_NilPointerEncodesAsNil asserts that a nil pointer argument is encoded as nil whatever its type,
// before any of its methods can be called.
func TestEncodeArgs_NilPointerEncodesAsNil(t *testing.T) {
	tests := []struct {
		name string
		arg  any
		// oldHex is what an earlier encoder produced for this argument; it must not be produced any more.
		oldHex string
	}{
		{name: "*time.Time", arg: (*time.Time)(nil)},
		{name: "*uuid.UUID", arg: (*uuid.UUID)(nil)},
		{name: "*netip.Addr", arg: (*netip.Addr)(nil)},
		{name: "*replay.UUID", arg: (*UUID)(nil)},
		{name: "value-receiver MarshalBinary", arg: (*valueReceiverBinary)(nil)},
		{name: "value-receiver MarshalMsg", arg: (*valueReceiverMsg)(nil)},
		{name: "nil-safe pointer-receiver MarshalBinary", arg: (*nilSafeBinary)(nil), oldHex: "91d80a00000000000000000000000000000000"},
		{name: "nil-safe pointer-receiver MarshalMsg", arg: (*nilSafeMsg)(nil), oldHex: "91a6616273656e74"},
		{name: "nil-safe extension", arg: (*nilSafeExtension)(nil), oldHex: "91c703636e696c"},
		{name: "extension with zero Len", arg: (*emptyExtension)(nil), oldHex: "91c70062"},
		{name: "nil-safe MarshalMsg returning an error", arg: (*nilErrorMsg)(nil)},
		{name: "*string", arg: (*string)(nil)},
		{name: "*int64", arg: (*int64)(nil)},
		{name: "*[16]byte", arg: (*[16]byte)(nil)},
		{name: "*gocql.UUID", arg: (*gocql.UUID)(nil)},
		{name: "*net.IP", arg: (*net.IP)(nil)},
		{name: "*types.Duration", arg: (*types.Duration)(nil)},
		{name: "*big.Int", arg: (*big.Int)(nil)},
		{name: "*inf.Dec", arg: (*inf.Dec)(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := encodeOneArg(t, tt.arg)
			require.Equal(t, "91c0", got)
			if tt.oldHex != "" {
				require.NotEqual(t, tt.oldHex, got)
			}
		})
	}
}

// TestEncodeArgs_NilPointerElementDoesNotPanicAndEncodesAsNilElement asserts that a nil pointer inside a slice,
// an array or a string-keyed map is encoded as a nil element at its position.
// It does not claim the replayed element binds like the original; see the tuple test below.
func TestEncodeArgs_NilPointerElementDoesNotPanicAndEncodesAsNilElement(t *testing.T) {
	tests := []struct {
		name string
		arg  any
		want string
	}{
		{name: "[]any with a nil *time.Time", arg: []any{(*time.Time)(nil)}, want: "9191c0"},
		{name: "[]any with a nil *replay.UUID", arg: []any{(*UUID)(nil)}, want: "9191c0"},
		{name: "[]*time.Time with a nil element", arg: []*time.Time{nil}, want: "9191c0"},
		{name: "[1]*uuid.UUID with a nil element", arg: [1]*uuid.UUID{nil}, want: "9191c0"},
		{name: "nested []any with a nil *time.Time", arg: []any{[]any{(*time.Time)(nil)}}, want: "919191c0"},
		{name: "map value that is a nil *uuid.UUID", arg: map[string]any{"k": (*uuid.UUID)(nil)}, want: "9181a16bc0"},
		{name: "[]any with a nil *string", arg: []any{(*string)(nil)}, want: "9191c0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, encodeOneArg(t, tt.arg))
		})
	}
}

// TestEncodeArgs_NonNilPointerBytesAreUnchanged pins the bytes of non-nil pointer arguments,
// recorded from the encoder before nil pointers were handled,
// so a later change that starts dereferencing pointers fails here.
func TestEncodeArgs_NonNilPointerBytesAreUnchanged(t *testing.T) {
	id := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	const uuidHex = "91d80a6ba7b8109dad11d180b400c04fd430c8"
	gocqlID := gocql.UUID(id)
	arrayID := [16]byte(id)
	replayID := UUID(id)
	ip4 := net.IP{10, 0, 0, 1}
	ip16 := net.ParseIP("10.0.0.1")
	duration := types.Duration{Months: 1, Days: 2, Nanoseconds: 3}
	gocqlDuration := gocql.Duration{Months: 1, Days: 2, Nanoseconds: 3}

	tests := []struct {
		name string
		arg  any
		want string
	}{
		{name: "*string", arg: new("x"), want: "91a178"},
		{name: "*int64", arg: new(int64(7)), want: "9107"},
		{name: "*float64", arg: new(1.5), want: "91cb3ff8000000000000"},
		{name: "*bool", arg: new(true), want: "91c3"},
		{name: "*[]byte", arg: new([]byte{1, 2, 3}), want: "91c403010203"},
		{name: "*uuid.UUID", arg: &id, want: uuidHex},
		{name: "*gocql.UUID", arg: &gocqlID, want: uuidHex},
		{name: "*[16]byte", arg: &arrayID, want: uuidHex},
		{name: "*replay.UUID", arg: &replayID, want: uuidHex},
		{name: "*net.IP of 4 bytes", arg: &ip4, want: "91940a000001"},
		{name: "*net.IP of 16 bytes", arg: &ip16, want: "91dc001000000000000000000000ccffccff0a000001"},
		{name: "*gocql.Duration", arg: &gocqlDuration, want: "91d80e00000001000000020000000000000003"},
		{name: "*types.Duration", arg: &duration, want: "91d80e00000001000000020000000000000003"},
		{name: "*[]string", arg: new([]string{"a", "b"}), want: "9192a161a162"},
		{name: "pointer to []any holding a UUID", arg: new([]any{id}), want: "9191dc00106bcca7ccb810cc9dccad11ccd1cc80ccb400ccc04fccd430ccc8"},
		{name: "pointer to a one-key map", arg: new(map[string]any{"k": id}), want: "9181a16bdc00106bcca7ccb810cc9dccad11ccd1cc80ccb400ccc04fccd430ccc8"},
		{name: "pointer-receiver MarshalBinary", arg: &nilSafeBinary{b: id}, want: uuidHex},
		{name: "pointer-receiver MarshalMsg", arg: &nilSafeMsg{s: "x"}, want: "91a178"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, encodeOneArg(t, tt.arg))
		})
	}

	for _, arg := range []any{new(big.NewInt(1)), new(inf.NewDec(1, 0))} {
		t.Run(fmt.Sprintf("%T stays refused", arg), func(t *testing.T) {
			_, err := encodeArgs([]any{arg})
			require.ErrorIs(t, err, types.ErrUnsupportedReplayArg)
		})
	}
}

// TestEncodeArgs_TimePointerEncodesAsTheTimeValue asserts that a non-nil *time.Time is encoded
// exactly as the time.Time it points to, including in a zone whose offset has a seconds part.
func TestEncodeArgs_TimePointerEncodesAsTheTimeValue(t *testing.T) {
	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	tests := []struct {
		name string
		at   time.Time
	}{
		{name: "UTC", at: time.Date(2026, 12, 10, 1, 2, 3, 4000, time.UTC)},
		{name: "+05:30", at: time.Date(2026, 12, 10, 1, 2, 3, 4000, time.FixedZone("ist", 19800))},
		{name: "offset with a seconds part", at: time.Date(2026, 12, 10, 1, 2, 3, 4000, time.FixedZone("odd", 3601))},
		{name: "local mean time of 1850 in New York", at: time.Date(1850, 1, 1, 0, 0, 0, 0, newYork)},
		{name: "now with a monotonic reading", at: time.Now()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			at := tt.at
			require.Equal(t, encodeOneArg(t, at), encodeOneArg(t, &at))
			requireArgEqual(t, at, replayedForm(t, &at))
		})
	}

	t.Run("bytes an earlier publisher stored still decode", func(t *testing.T) {
		// An earlier encoder wrote a *time.Time whose zone offset has a seconds part as a 16-byte UUID extension.
		raw, err := hex.DecodeString("91d80a020000000ee2abe2fa00000fa0003c01")
		require.NoError(t, err)
		decoded, err := decodeArgs(raw)
		require.NoError(t, err)
		require.Len(t, decoded, 1)
		got, ok := decoded[0].([]byte)
		require.True(t, ok, "want []byte, got %T", decoded[0])
		require.Len(t, got, 16)
	})
}

// TestEncodeArgs_PanicWhileEncodingIsAnUnsupportedArgument asserts that a panic raised while an argument is encoded
// becomes types.ErrUnsupportedReplayArg with a nil result,
// and that the error names the argument and the types involved without formatting the panic value.
func TestEncodeArgs_PanicWhileEncodingIsAnUnsupportedArgument(t *testing.T) {
	nilInner := (*UUID)(nil)

	tests := []struct {
		name      string
		arg       any
		argType   string
		panicType string
		// message is text of the panic value that must not appear in the error.
		message string
	}{
		{name: "MarshalBinary panics", arg: panickingBinary{}, argType: "replay.panickingBinary", panicType: "string", message: "exploded"},
		{name: "MarshalMsg appends and panics", arg: panickingMsg{}, argType: "replay.panickingMsg", panicType: "string", message: "exploded"},
		{name: "extension MarshalBinaryTo panics", arg: panickingExtension{}, argType: "replay.panickingExtension", panicType: "string", message: "exploded"},
		{name: "panic value panics when formatted", arg: selfPanickingBinary{}, argType: "replay.selfPanickingBinary", panicType: "replay.selfPanickingValue"},
		{name: "pointer to a nil *replay.UUID", arg: &nilInner, argType: "**replay.UUID", panicType: "runtime.errorString", message: "nil pointer"},
		{name: "pointer to []any holding a nil *replay.UUID", arg: &[]any{(*UUID)(nil)}, argType: "*[]interface {}", panicType: "runtime.errorString", message: "nil pointer"},
		{name: "second element of a slice panics", arg: []any{"ok", panickingBinary{}}, argType: "[]interface {}", panicType: "string", message: "exploded"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				raw msgp.Raw
				err error
			)
			require.NotPanics(t, func() { raw, err = encodeArgs([]any{"k", tt.arg}) })
			require.ErrorIs(t, err, types.ErrUnsupportedReplayArg)
			require.Nil(t, raw)

			var text string
			require.NotPanics(t, func() { text = err.Error() })
			require.Contains(t, text, "argument 1")
			require.Contains(t, text, "is "+tt.argType+":")
			require.Contains(t, text, "a value of type "+tt.panicType)
			if tt.message != "" {
				require.NotContains(t, text, tt.message)
			}
		})
	}
}

// TestReplayers_RefusePanickingArgumentAndStoreNothing asserts that both replayers refuse a payload
// whose argument panics while it is encoded, store nothing for it, and still admit the next payload.
func TestReplayers_RefusePanickingArgumentAndStoreNothing(t *testing.T) {
	valid := types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT", Args: []any{"k"}, Timestamp: 1}

	memoryRows := []struct {
		name string
		arg  any
	}{
		{name: "panicking marshaler", arg: panickingBinary{}},
		{name: "unsupported value", arg: struct{ A int }{A: 1}},
	}
	for _, tt := range memoryRows {
		t.Run("memory/"+tt.name, func(t *testing.T) {
			replayer := NewMemoryReplayer()
			t.Cleanup(replayer.Close)

			var err error
			require.NotPanics(t, func() {
				err = replayer.Enqueue(t.Context(), types.ReplayPayload{
					TargetCluster: types.ClusterA, Query: "INSERT", Args: []any{"k", tt.arg}, Timestamp: 1,
				})
			})
			require.ErrorIs(t, err, types.ErrUnsupportedReplayArg)
			require.Equal(t, 0, replayer.Len())

			require.NoError(t, replayer.Enqueue(t.Context(), valid))
			require.Equal(t, 1, replayer.Len())
		})
	}

	t.Run("NATS", func(t *testing.T) {
		js := startNATSForTest(t)
		replayer := newTestReplayer(t, js, "refuse-panicking-arg", "refuse.panicking.arg")
		ctx := t.Context()

		var err error
		require.NotPanics(t, func() {
			err = replayer.Enqueue(ctx, types.ReplayPayload{
				TargetCluster: types.ClusterA,
				IsBatch:       true,
				Timestamp:     1,
				BatchStatements: []types.BatchStatement{
					{Query: "INSERT", Args: []any{"k"}},
					{Query: "INSERT", Args: []any{"k", panickingBinary{}}},
				},
			})
		})
		require.ErrorIs(t, err, types.ErrUnsupportedReplayArg)
		pending, err := replayer.Pending(ctx)
		require.NoError(t, err)
		require.Equal(t, 0, pending)

		require.NoError(t, replayer.Enqueue(ctx, valid))
		pending, err = replayer.Pending(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, pending)
	})
}

// TestReplayers_AdmitNilPointerArguments asserts that both replayers admit a payload with nil pointer arguments,
// whose methods would panic or fail if called, without calling any of those methods.
func TestReplayers_AdmitNilPointerArguments(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		replayer := NewMemoryReplayer()
		t.Cleanup(replayer.Close)
		nilErrorMsgCalls.Store(0)

		args := []any{(*time.Time)(nil), (*UUID)(nil), (*nilErrorMsg)(nil)}
		var err error
		require.NotPanics(t, func() {
			err = replayer.Enqueue(t.Context(), types.ReplayPayload{TargetCluster: types.ClusterA, Query: "INSERT", Args: args, Timestamp: 1})
		})
		require.NoError(t, err)
		require.Equal(t, 1, replayer.Len())

		got, ok := replayer.TryDequeue()
		require.True(t, ok)
		require.Equal(t, args, got.Args)
		require.Zero(t, nilErrorMsgCalls.Load(), "no method of a nil pointer argument is called")
	})

	t.Run("NATS batch statement", func(t *testing.T) {
		js := startNATSForTest(t)
		replayer := newTestReplayer(t, js, "admit-nil-pointer", "admit.nil.pointer")
		ctx := t.Context()
		nilErrorMsgCalls.Store(0)

		var err error
		require.NotPanics(t, func() {
			err = replayer.Enqueue(ctx, types.ReplayPayload{
				TargetCluster:   types.ClusterA,
				IsBatch:         true,
				Timestamp:       1,
				BatchStatements: []types.BatchStatement{{Query: "INSERT", Args: []any{"k", (*uuid.UUID)(nil), (*nilErrorMsg)(nil)}}},
			})
		})
		require.NoError(t, err)
		pending, err := replayer.Pending(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, pending)

		msgs, err := replayer.Dequeue(ctx, types.ClusterA, 1)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Len(t, msgs[0].Payload.BatchStatements, 1)
		require.Equal(t, []any{"k", nil, nil}, msgs[0].Payload.BatchStatements[0].Args)
		require.NoError(t, msgs[0].Ack())
		require.Zero(t, nilErrorMsgCalls.Load(), "no method of a nil pointer argument is called")
	})
}
