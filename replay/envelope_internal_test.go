package replay

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"

	"github.com/arloliu/helix/types"
)

// v1 envelopes captured from the previous release: no version field and
// no consistency levels. A worker must keep reading them.
const (
	v1QueryHex = "88ae7461726765745f636c7573746572a142a57175657279d922494e5345525420494e544f207420286b2c2076292056414c55455320283f2c203f29a46172677392a16b07a974696d657374616d70d300060a24181e4000a87072696f7269747901a869735f6261746368c2aa62617463685f7479706500b062617463685f73746174656d656e747390"
	v1BatchHex = "88ae7461726765745f636c7573746572a141a57175657279a0a461726773c0a974696d657374616d7005a87072696f7269747900a869735f6261746368c3aa62617463685f7479706501b062617463685f73746174656d656e74739182a57175657279be5550444154452074205345542076203d203f205748455245206b203d2031a46172677391a178"
)

func TestEnvelope_ReadsVersionOneMessages(t *testing.T) {
	data, err := hex.DecodeString(v1QueryHex)
	require.NoError(t, err)

	var msg natsReplayMessage
	_, err = msg.UnmarshalMsg(data)
	require.NoError(t, err)
	require.Equal(t, "B", msg.TargetCluster)
	require.Equal(t, "INSERT INTO t (k, v) VALUES (?, ?)", msg.Query)
	require.Equal(t, int64(1700000000000000), msg.Timestamp)
	require.Zero(t, msg.Version, "a version 1 message carries no version")
	require.False(t, msg.HasConsistency, "a version 1 message has no consistency; it must not decode as level zero")
	require.False(t, msg.HasSerialConsistency)

	args, err := decodeArgs(msg.Args)
	require.NoError(t, err)
	require.Equal(t, []any{"k", int64(7)}, args)

	data, err = hex.DecodeString(v1BatchHex)
	require.NoError(t, err)
	var batch natsReplayMessage
	_, err = batch.UnmarshalMsg(data)
	require.NoError(t, err)
	require.True(t, batch.IsBatch)
	require.Len(t, batch.BatchStatements, 1)
	require.False(t, batch.HasConsistency)
}

func TestEnvelope_CarriesConsistencyWhenSet(t *testing.T) {
	quorum, serial := types.Quorum, types.LocalSerial
	msg := natsReplayMessage{
		TargetCluster:        "A",
		Query:                "UPDATE t SET v = 1",
		Version:              replayEnvelopeVersion,
		HasConsistency:       true,
		Consistency:          uint16(quorum),
		HasSerialConsistency: true,
		SerialConsistency:    uint16(serial),
	}
	data, err := msg.MarshalMsg(nil)
	require.NoError(t, err)

	var decoded natsReplayMessage
	_, err = decoded.UnmarshalMsg(data)
	require.NoError(t, err)
	require.Equal(t, msg, decoded)

	// Absent levels stay absent through a version 2 round trip too.
	plain := natsReplayMessage{TargetCluster: "A", Query: "q", Version: replayEnvelopeVersion}
	data, err = plain.MarshalMsg(nil)
	require.NoError(t, err)
	var decodedPlain natsReplayMessage
	_, err = decodedPlain.UnmarshalMsg(data)
	require.NoError(t, err)
	require.False(t, decodedPlain.HasConsistency)
	require.False(t, decodedPlain.HasSerialConsistency)
}

// envelopeDecoders are the two generated decoders of the replay envelope.
var envelopeDecoders = map[string]func(data []byte) (natsReplayMessage, error){
	"UnmarshalMsg": func(data []byte) (natsReplayMessage, error) {
		var msg natsReplayMessage
		_, err := msg.UnmarshalMsg(data)

		return msg, err
	},
	"DecodeMsg": func(data []byte) (natsReplayMessage, error) {
		var msg natsReplayMessage
		err := msg.DecodeMsg(msgp.NewReader(bytes.NewReader(data)))

		return msg, err
	},
}

// envelopeDeclaringStatements returns an envelope that declares n batch statements and then ends.
func envelopeDeclaringStatements(n uint32) []byte {
	data := msgp.AppendMapHeader(nil, 1)
	data = msgp.AppendString(data, "batch_statements")

	return msgp.AppendArrayHeader(data, n)
}

// envelopeWithStatement returns a batch envelope whose single statement is the raw bytes stmt.
func envelopeWithStatement(stmt []byte) []byte {
	data := msgp.AppendMapHeader(nil, 3)
	data = msgp.AppendString(data, "target_cluster")
	data = msgp.AppendString(data, "A")
	data = msgp.AppendString(data, "is_batch")
	data = msgp.AppendBool(data, true)
	data = msgp.AppendString(data, "batch_statements")
	data = msgp.AppendArrayHeader(data, 1)

	return append(data, stmt...)
}

// batchOfStatements returns a batch message with n minimal statements.
func batchOfStatements(n int) natsReplayMessage {
	msg := natsReplayMessage{TargetCluster: "A", IsBatch: true, Timestamp: 1, Version: replayEnvelopeVersion, BatchStatements: make([]batchStatement, n)}
	for i := range msg.BatchStatements {
		msg.BatchStatements[i].Query = "Q"
	}

	return msg
}

func TestEnvelope_RejectsDeclaredBatchCountAboveTheLimit(t *testing.T) {
	for name, decode := range envelopeDecoders {
		t.Run(name, func(t *testing.T) {
			// A decoder without the limit allocates 65536 statements at the first count and fails there,
			// so it never reaches the second, which it would try to allocate in full.
			for _, n := range []uint32{maxReplayBatchStatements + 1, math.MaxUint32} {
				msg, err := decode(envelopeDeclaringStatements(n))
				require.ErrorIs(t, err, msgp.ErrLimitExceeded, n)
				require.Empty(t, msg.BatchStatements, n)
			}
		})
	}
}

// TestEnvelope_BatchCountBoundary also ties the decode limit to the admission limit,
// so a publisher never stores a batch its workers refuse.
func TestEnvelope_BatchCountBoundary(t *testing.T) {
	for _, n := range []int{maxReplayBatchStatements, maxReplayBatchStatements + 1} {
		msg := batchOfStatements(n)
		marshalled, err := msg.MarshalMsg(nil)
		require.NoError(t, err, "the limit applies to decoding only")
		var encoded bytes.Buffer
		w := msgp.NewWriter(&encoded)
		require.NoError(t, msg.EncodeMsg(w), "the limit applies to decoding only")
		require.NoError(t, w.Flush())
		require.Equal(t, marshalled, encoded.Bytes(), "both encoders write the same bytes")

		for name, decode := range envelopeDecoders {
			t.Run(fmt.Sprintf("%s/%d statements", name, n), func(t *testing.T) {
				decoded, err := decode(marshalled)
				if n > maxReplayBatchStatements {
					require.ErrorIs(t, err, msgp.ErrLimitExceeded)

					return
				}
				require.NoError(t, err)
				require.Len(t, decoded.BatchStatements, n)
			})
		}
	}
}

func TestEnvelope_RefusesArgumentCountLargerThanTheMessage(t *testing.T) {
	huge := msgp.AppendArrayHeader(nil, math.MaxUint32)
	topLevel := append(msgp.AppendString(msgp.AppendMapHeader(nil, 1), "args"), huge...)
	nestedArray := append(msgp.AppendArrayHeader(msgp.AppendString(msgp.AppendMapHeader(nil, 1), "args"), 1), huge...)
	nestedMap := msgp.AppendMapHeader(msgp.AppendArrayHeader(msgp.AppendString(msgp.AppendMapHeader(nil, 1), "args"), 1), math.MaxUint32)
	stmt := append(msgp.AppendString(msgp.AppendMapHeader(nil, 1), "args"), huge...)

	tests := map[string][]byte{
		"top level":            topLevel,
		"nested in an array":   nestedArray,
		"nested as a map":      nestedMap,
		"in a batch statement": envelopeWithStatement(stmt),
	}
	for name, data := range tests {
		t.Run(name, func(t *testing.T) {
			var msg natsReplayMessage
			_, err := msg.UnmarshalMsg(data)
			require.ErrorIs(t, err, msgp.ErrShortBytes)
		})
	}
}

func TestEnvelope_StatementFieldsAndArgumentCollectionsAreNotCapped(t *testing.T) {
	t.Run("unknown statement fields", func(t *testing.T) {
		stmt := msgp.AppendMapHeader(nil, 4)
		stmt = msgp.AppendString(stmt, "query")
		stmt = msgp.AppendString(stmt, "Q")
		stmt = msgp.AppendString(stmt, "x1")
		stmt = msgp.AppendInt(stmt, 1)
		stmt = msgp.AppendString(stmt, "x2")
		stmt = msgp.AppendString(stmt, "s")
		stmt = msgp.AppendString(stmt, "x3")
		stmt = msgp.AppendNil(stmt)
		for name, decode := range envelopeDecoders {
			msg, err := decode(envelopeWithStatement(stmt))
			require.NoError(t, err, name)
			require.Len(t, msg.BatchStatements, 1, name)
			require.Equal(t, "Q", msg.BatchStatements[0].Query, name)
		}
	})

	t.Run("statement map of 65536 entries", func(t *testing.T) {
		stmt := msgp.AppendMapHeader(nil, 65536)
		stmt = msgp.AppendString(stmt, "query")
		stmt = msgp.AppendString(stmt, "Q")
		for i := range 65535 {
			stmt = msgp.AppendString(stmt, fmt.Sprintf("k%05d", i))
			stmt = msgp.AppendNil(stmt)
		}
		for name, decode := range envelopeDecoders {
			msg, err := decode(envelopeWithStatement(stmt))
			require.NoError(t, err, name)
			require.Len(t, msg.BatchStatements, 1, name)
			require.Equal(t, "Q", msg.BatchStatements[0].Query, name)
		}
	})

	t.Run("statement map that only declares 65536 entries", func(t *testing.T) {
		data := envelopeWithStatement(msgp.AppendMapHeader(nil, 65536))

		_, err := envelopeDecoders["UnmarshalMsg"](data)
		require.ErrorIs(t, err, msgp.ErrShortBytes)
		require.NotErrorIs(t, err, msgp.ErrLimitExceeded)

		_, err = envelopeDecoders["DecodeMsg"](data)
		require.ErrorIs(t, err, io.EOF)
		require.ErrorContains(t, err, "BatchStatements/0")
		require.NotErrorIs(t, err, msgp.ErrLimitExceeded)
	})

	array := make([]any, 65536)
	keyed := make(map[string]any, 65536)
	for i := range 65536 {
		array[i] = int64(i)
		keyed[fmt.Sprintf("k%05d", i)] = int64(i)
	}
	collections := map[string]any{"an array of 65536 elements": array, "a map of 65536 entries": keyed}
	for name, arg := range collections {
		t.Run("argument holding "+name, func(t *testing.T) {
			raw, err := encodeArgs([]any{arg})
			require.NoError(t, err)
			stmt := msgp.AppendMapHeader(nil, 2)
			stmt = msgp.AppendString(stmt, "query")
			stmt = msgp.AppendString(stmt, "Q")
			stmt = msgp.AppendString(stmt, "args")
			stmt = append(stmt, raw...)

			for decoder, decode := range envelopeDecoders {
				msg, err := decode(envelopeWithStatement(stmt))
				require.NoError(t, err, decoder)
				require.Len(t, msg.BatchStatements, 1, decoder)
				args, err := decodeArgs(msg.BatchStatements[0].Args)
				require.NoError(t, err, decoder)
				require.Len(t, args, 1, decoder)
				require.IsType(t, arg, args[0], decoder)
				require.Len(t, args[0], 65536, decoder)
				var first, last any
				switch v := args[0].(type) {
				case []any:
					first, last = v[0], v[65535]
				case map[string]any:
					first, last = v["k00000"], v["k65535"]
				}
				require.Equal(t, int64(0), first, decoder)
				require.Equal(t, int64(65535), last, decoder)
			}
		})
	}
}
