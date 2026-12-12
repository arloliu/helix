package replay

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// recordingJetStream counts the stream lookups and the stream writes a replayer sends through it.
// Every other call goes to the JetStream handle it wraps.
type recordingJetStream struct {
	jetstream.JetStream

	lookups atomic.Int32
	// writes counts stream creations, updates and deletions.
	writes atomic.Int32
	// lookupErr, when set, is returned by Stream instead of asking the server.
	lookupErr error
}

func (r *recordingJetStream) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	r.lookups.Add(1)
	if r.lookupErr != nil {
		return nil, r.lookupErr
	}

	return r.JetStream.Stream(ctx, name)
}

func (r *recordingJetStream) CreateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	r.writes.Add(1)

	return r.JetStream.CreateStream(ctx, cfg)
}

func (r *recordingJetStream) UpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	r.writes.Add(1)

	return r.JetStream.UpdateStream(ctx, cfg)
}

func (r *recordingJetStream) CreateOrUpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	r.writes.Add(1)

	return r.JetStream.CreateOrUpdateStream(ctx, cfg)
}

func (r *recordingJetStream) DeleteStream(ctx context.Context, name string) error {
	r.writes.Add(1)

	return r.JetStream.DeleteStream(ctx, name)
}

// createBindableStream creates, as an administrator would, a stream a bound replayer accepts.
func createBindableStream(t *testing.T, js jetstream.JetStream, name, prefix string) {
	t.Helper()

	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:      name,
		Subjects:  []string{prefix + ".*.*"},
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.FileStorage,
	})
	require.NoError(t, err)
}

// TestNewNATSReplayer_BindRefusesStreamOptions pins that a stream option given together with WithBindExistingStream
// is refused with an option error naming it, before any request reaches the server,
// and that the same option at its default value is accepted.
func TestNewNATSReplayer_BindRefusesStreamOptions(t *testing.T) {
	defaults := DefaultNATSReplayerConfig()
	tests := []struct {
		name       string
		option     string
		changed    NATSReplayerOption
		atDefault  NATSReplayerOption
		wantReason string
	}{
		{"max age", "WithMaxAge", WithMaxAge(time.Hour), WithMaxAge(defaults.MaxAge), ""},
		{"max msgs", "WithMaxMsgs", WithMaxMsgs(10), WithMaxMsgs(defaults.MaxMsgs), ""},
		{"max bytes", "WithMaxBytes", WithMaxBytes(1 << 20), WithMaxBytes(defaults.MaxBytes), ""},
		{"replicas", "WithReplicas", WithReplicas(3), WithReplicas(defaults.Replicas), ""},
		{"discard policy", "WithDiscardPolicy", WithDiscardPolicy(jetstream.DiscardNew), WithDiscardPolicy(defaults.DiscardPolicy), ""},
		{"reject new on limit", "WithDiscardPolicy", WithRejectNewOnLimit(), WithDiscardPolicy(defaults.DiscardPolicy), "WithRejectNewOnLimit"},
		{"duplicate window", "WithDuplicateWindow", WithDuplicateWindow(time.Minute), WithDuplicateWindow(defaults.DuplicateWindow), ""},
	}

	js := startNATSForTest(t)
	createBindableStream(t, js, "bound", "bound")

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recordingJetStream{JetStream: js}
			r, err := NewNATSReplayer(rec, WithStreamName("bound"), WithSubjectPrefix("bound"),
				WithBindExistingStream(), tt.changed)

			require.Nil(t, r)
			var optErr *types.OptionError
			require.ErrorAs(t, err, &optErr)
			require.Equal(t, natsReplayerComponent, optErr.Component)
			require.Equal(t, tt.option, optErr.Option)
			require.ErrorContains(t, err, "WithBindExistingStream")
			require.ErrorContains(t, err, tt.wantReason)
			require.Zero(t, rec.lookups.Load(), "the option is refused before the stream is looked up")
			require.Zero(t, rec.writes.Load(), "the option is refused before any stream write")

			r, err = NewNATSReplayer(js, WithStreamName("bound"), WithSubjectPrefix("bound"),
				WithBindExistingStream(), tt.atDefault)
			require.NoError(t, err, "the option at its default value is accepted")
			require.NoError(t, r.Close())
		})
	}
}

// TestNewNATSReplayer_BindReportsStreamOptionsWithTheOtherOptionErrors pins that the refusal of stream options
// is joined with the other option errors, so one call reports all of them.
func TestNewNATSReplayer_BindReportsStreamOptionsWithTheOtherOptionErrors(t *testing.T) {
	rec := &recordingJetStream{JetStream: startNATSForTest(t)}

	r, err := NewNATSReplayer(rec, WithBindExistingStream(),
		WithMaxAge(time.Hour), WithMaxBytes(1<<20), WithPublishTimeout(0))

	require.Nil(t, r)
	require.True(t, types.IsOptionError(err))
	require.ErrorContains(t, err, "WithMaxAge")
	require.ErrorContains(t, err, "WithMaxBytes")
	require.ErrorContains(t, err, "WithPublishTimeout")
	require.Len(t, joinedErrors(err), 3)
	require.Zero(t, rec.lookups.Load())
	require.Zero(t, rec.writes.Load())
}

// joinedErrors returns the errors err joins, or err alone when it joins none.
func joinedErrors(err error) []error {
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		return joined.Unwrap()
	}

	return []error{err}
}
