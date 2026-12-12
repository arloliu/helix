package replay

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// expectedStreamHeader is the header a bound replayer's publishes carry.
const expectedStreamHeader = "Nats-Expected-Stream"

// Server error codes of the refusals a bound replayer's publish can meet.
const (
	errCodeStreamNotMatch   = 10060 // expected stream does not match
	errCodeMessageTooLarge  = 10054 // message size exceeds maximum allowed
	errCodeMaxBytesExceeded = 10077 // maximum bytes exceeded
	boundHeaderStoredBytes  = 52    // stored cost of the header alone, stream named "helix-replay"
)

// requireAPIErrorCode fails the test unless err carries the server's error code.
func requireAPIErrorCode(t *testing.T, err error, code jetstream.ErrorCode) {
	t.Helper()

	var apiErr *jetstream.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode, "server error: %v", err)
}

// streamMsgs returns the number of messages stream holds.
func streamMsgs(t *testing.T, js jetstream.JetStream, stream string) uint64 {
	t.Helper()

	return takeStreamInfo(t, js, stream).State.Msgs
}

// moveSubjects gives the subjects "{prefix}.*.*" of stream to a new stream "moved",
// as an administrator who reorganizes the streams would.
func moveSubjects(t *testing.T, js jetstream.JetStream, stream, prefix string) {
	t.Helper()

	s, err := js.Stream(t.Context(), stream)
	require.NoError(t, err)
	cfg := s.CachedInfo().Config
	cfg.Subjects = []string{"elsewhere.*.*"}
	_, err = js.UpdateStream(t.Context(), cfg)
	require.NoError(t, err)
	createBindableStream(t, js, "moved", prefix)
}

// TestNATSReplayer_BoundEnqueueIsRefusedByAnotherStream pins that a bound replayer's publish
// is refused once its subjects have moved to another stream, which then holds nothing,
// while a managed replayer's publish still lands in the other stream.
// The managed half passes without the expected-stream header: it pins that managed publishes do not carry one.
func TestNATSReplayer_BoundEnqueueIsRefusedByAnotherStream(t *testing.T) {
	t.Run("bound", func(t *testing.T) {
		js := startNATSForTest(t)
		createBindableStream(t, js, "original", "mv")
		r := newTestReplayer(t, js, "original", "mv", WithBindExistingStream())
		moveSubjects(t, js, "original", "mv")

		err := r.Enqueue(t.Context(), numberedPayload(types.ClusterA, 1))

		requireAPIErrorCode(t, err, errCodeStreamNotMatch)
		require.ErrorContains(t, err, "expected stream does not match")
		require.Zero(t, streamMsgs(t, js, "moved"))
		require.Zero(t, streamMsgs(t, js, "original"))
	})

	t.Run("managed", func(t *testing.T) {
		js := startNATSForTest(t)
		r := newTestReplayer(t, js, "original", "mv")
		moveSubjects(t, js, "original", "mv")

		require.NoError(t, r.Enqueue(t.Context(), numberedPayload(types.ClusterA, 1)))
		require.EqualValues(t, 1, streamMsgs(t, js, "moved"))
		require.Zero(t, streamMsgs(t, js, "original"))
	})
}

// TestNATSReplayer_OnlyABoundPublishNamesTheExpectedStream pins the headers each kind of replayer stores with a message:
// a managed replayer only the message id of an idempotent payload, a bound one also the name of its stream.
func TestNATSReplayer_OnlyABoundPublishNamesTheExpectedStream(t *testing.T) {
	js := startNATSForTest(t)
	managed := newTestReplayer(t, js, "managed", "mng")
	createBindableStream(t, js, "bound", "bnd")
	bound := newTestReplayer(t, js, "bound", "bnd", WithBindExistingStream())
	nonIdempotent := numberedPayload(types.ClusterA, 2)
	nonIdempotent.NonIdempotent = true

	for _, p := range []types.ReplayPayload{numberedPayload(types.ClusterA, 1), nonIdempotent} {
		require.NoError(t, managed.Enqueue(t.Context(), p))
		require.NoError(t, bound.Enqueue(t.Context(), p))
	}

	stored := takeStreamSnapshot(t, js, "managed").messages
	require.Len(t, stored, 2)
	require.Equal(t, []string{"Nats-Msg-Id"}, headerNames(stored[0]))
	require.Empty(t, headerNames(stored[1]))

	stored = takeStreamSnapshot(t, js, "bound").messages
	require.Len(t, stored, 2)
	require.Equal(t, []string{expectedStreamHeader, "Nats-Msg-Id"}, headerNames(stored[0]))
	require.Equal(t, []string{expectedStreamHeader}, headerNames(stored[1]))
	for _, msg := range stored {
		require.Equal(t, "bound", msg.Header.Get(expectedStreamHeader))
	}
}

// headerNames returns the names of the headers msg was stored with, sorted.
func headerNames(msg *jetstream.RawStreamMsg) []string {
	return slices.Sorted(maps.Keys(msg.Header))
}

// TestNATSReplayer_BoundHeaderCostsRoomInTheStream pins what the expected-stream header costs a bound replayer
// at the stream's limits, for a payload that carries no message id and so no other header.
// A message that fits the message-size limit exactly without the header is refused with it.
// In a stream with room for exactly one more message without the header,
// the publish is refused under DiscardNew and evicts the oldest message under DiscardOld.
func TestNATSReplayer_BoundHeaderCostsRoomInTheStream(t *testing.T) {
	const name, prefix = "helix-replay", "hc"
	payload := numberedPayload(types.ClusterA, 1)
	payload.NonIdempotent = true
	msg, err := newNATSReplayMessage(payload)
	require.NoError(t, err)
	data, err := msg.MarshalMsg(nil)
	require.NoError(t, err)
	subject := prefix + ".high.A"
	publish := func(t *testing.T, js jetstream.JetStream, data []byte) error {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := js.Publish(ctx, subject, data)

		return err
	}

	t.Run("message-size limit", func(t *testing.T) {
		js := startNATSForTest(t)
		_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
			Name: name, Subjects: []string{prefix + ".*.*"}, Retention: jetstream.WorkQueuePolicy,
			MaxMsgSize: int32(len(data)),
		})
		require.NoError(t, err)
		requireAPIErrorCode(t, publish(t, js, append(append([]byte(nil), data...), 'x')), errCodeMessageTooLarge)
		require.NoError(t, publish(t, js, data), "the message fits the limit exactly without the header")
		r := newTestReplayer(t, js, name, prefix, WithBindExistingStream())

		err = r.Enqueue(t.Context(), payload)

		requireAPIErrorCode(t, err, errCodeMessageTooLarge)
		require.ErrorContains(t, err, "message size exceeds maximum allowed")
		require.EqualValues(t, 1, streamMsgs(t, js, name))
	})

	for _, discard := range []jetstream.DiscardPolicy{jetstream.DiscardNew, jetstream.DiscardOld} {
		t.Run("byte limit under "+discard.String(), func(t *testing.T) {
			js := startNATSForTest(t)
			streamConfig := jetstream.StreamConfig{
				Name: name, Subjects: []string{prefix + ".*.*"}, Retention: jetstream.WorkQueuePolicy, Discard: discard,
			}
			_, err := js.CreateStream(t.Context(), streamConfig)
			require.NoError(t, err)
			// The stored size of one message without the header, as the server counts it.
			require.NoError(t, publish(t, js, data))
			before := takeStreamInfo(t, js, name).State
			one := before.Bytes
			s, err := js.Stream(t.Context(), name)
			require.NoError(t, err)
			require.NoError(t, s.Purge(t.Context()))
			streamConfig.MaxBytes = int64(2 * one)
			_, err = js.UpdateStream(t.Context(), streamConfig)
			require.NoError(t, err)
			require.NoError(t, publish(t, js, data), "the first message leaves room for one more without the header")
			r := newTestReplayer(t, js, name, prefix, WithBindExistingStream())

			err = r.Enqueue(t.Context(), payload)

			after := takeStreamInfo(t, js, name).State
			if discard == jetstream.DiscardNew {
				requireAPIErrorCode(t, err, errCodeMaxBytesExceeded)
				require.ErrorContains(t, err, "maximum bytes exceeded")
				require.EqualValues(t, 1, after.Msgs)
				require.Equal(t, one, after.Bytes)

				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 1, after.Msgs, "the older message was evicted to make room")
			require.Equal(t, before.LastSeq+2, after.FirstSeq, "the message left is the bound one")
			require.EqualValues(t, one+boundHeaderStoredBytes, after.Bytes)
		})
	}
}

// takeStreamInfo returns what the server reports about stream now.
func takeStreamInfo(t *testing.T, js jetstream.JetStream, stream string) *jetstream.StreamInfo {
	t.Helper()

	s, err := js.Stream(t.Context(), stream)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)

	return info
}
