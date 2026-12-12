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

// streamSnapshot is what an administrator would compare to see whether a stream was changed:
// its configuration, its sequence range and every message it holds.
type streamSnapshot struct {
	config   jetstream.StreamConfig
	firstSeq uint64
	lastSeq  uint64
	msgs     uint64
	messages []*jetstream.RawStreamMsg
}

func takeStreamSnapshot(t *testing.T, js jetstream.JetStream, name string) streamSnapshot {
	t.Helper()

	s, err := js.Stream(t.Context(), name)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)

	snap := streamSnapshot{
		config:   info.Config,
		firstSeq: info.State.FirstSeq,
		lastSeq:  info.State.LastSeq,
		msgs:     info.State.Msgs,
	}
	for seq := info.State.FirstSeq; seq > 0 && seq <= info.State.LastSeq; seq++ {
		msg, err := s.GetMsg(t.Context(), seq)
		require.NoError(t, err)
		snap.messages = append(snap.messages, msg)
	}

	return snap
}

// createAdministratorStream creates a stream with settings Helix never writes and a backlog,
// so that any rewrite of it shows.
func createAdministratorStream(t *testing.T, js jetstream.JetStream) {
	t.Helper()

	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:              "admin",
		Description:       "administrator-owned replay queue",
		Subjects:          []string{"adm.*.*", "extra.>"},
		Retention:         jetstream.WorkQueuePolicy,
		Storage:           jetstream.FileStorage,
		MaxAge:            time.Hour,
		MaxMsgs:           50_000,
		MaxBytes:          10 << 20,
		Discard:           jetstream.DiscardNew,
		Duplicates:        10 * time.Minute,
		MaxMsgSize:        1 << 20,
		MaxMsgsPerSubject: 10_000,
		MaxConsumers:      10,
		Metadata:          map[string]string{"owner": "ops"},
		AllowDirect:       true,
		Compression:       jetstream.S2Compression,
	})
	require.NoError(t, err)
	publishRawBytes(t, js, "adm.high.A", []byte("first"))
	publishRawBytes(t, js, "adm.low.B", []byte("second"))
	publishRawBytes(t, js, "extra.other", []byte("third"))
}

// TestNewNATSReplayer_BindNeverWritesTheStream pins that a bound replayer leaves the stream's configuration,
// sequence range and messages as they were,
// and sends no stream creation, update or deletion, whether binding succeeds or fails.
func TestNewNATSReplayer_BindNeverWritesTheStream(t *testing.T) {
	js := startNATSForTest(t)
	createAdministratorStream(t, js)
	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "limits", Subjects: []string{"lim.*.*"}, Retention: jetstream.LimitsPolicy,
	})
	require.NoError(t, err)

	t.Run("stream that passes the checks", func(t *testing.T) {
		before := takeStreamSnapshot(t, js, "admin")
		rec := &recordingJetStream{JetStream: js}

		r, err := NewNATSReplayer(rec, WithStreamName("admin"), WithSubjectPrefix("adm"), WithBindExistingStream())

		require.NoError(t, err)
		t.Cleanup(func() { _ = r.Close() })
		require.Zero(t, rec.writes.Load())
		require.Equal(t, before, takeStreamSnapshot(t, js, "admin"))
	})

	failures := []struct {
		name      string
		stream    string
		prefix    string
		lookupErr error
		opts      []NATSReplayerOption
		wantErr   string
	}{
		{name: "missing stream", stream: "absent", prefix: "abs", wantErr: "not found"},
		{name: "stream option given", stream: "admin", prefix: "adm", opts: []NATSReplayerOption{WithMaxMsgs(5)}, wantErr: "WithMaxMsgs"},
		{name: "stream that fails a check", stream: "limits", prefix: "lim", wantErr: "retention"},
		{name: "unreadable information", stream: "admin", prefix: "adm", lookupErr: context.DeadlineExceeded, wantErr: "could not read"},
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			var before streamSnapshot
			if tt.stream != "absent" {
				before = takeStreamSnapshot(t, js, tt.stream)
			}
			rec := &recordingJetStream{JetStream: js, lookupErr: tt.lookupErr}

			r, err := NewNATSReplayer(rec, append([]NATSReplayerOption{
				WithStreamName(tt.stream), WithSubjectPrefix(tt.prefix), WithBindExistingStream(),
			}, tt.opts...)...)

			require.Nil(t, r)
			require.ErrorContains(t, err, tt.wantErr)
			require.Zero(t, rec.writes.Load())
			if tt.stream != "absent" {
				require.Equal(t, before, takeStreamSnapshot(t, js, tt.stream))
			}
		})
	}
}

// TestNewNATSReplayer_BindReportsAStreamItCannotRead pins the two ways a lookup fails:
// a missing stream keeps the client's not-found error and is not created,
// and any other failure says that a denied permission and an unreachable server look the same.
func TestNewNATSReplayer_BindReportsAStreamItCannotRead(t *testing.T) {
	js := startNATSForTest(t)

	t.Run("missing stream", func(t *testing.T) {
		r, err := NewNATSReplayer(js, WithStreamName("absent"), WithSubjectPrefix("abs"), WithBindExistingStream())

		require.Nil(t, r)
		require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
		require.ErrorContains(t, err, `replay stream "absent" not found`)
		require.ErrorContains(t, err, "never creates")
		_, err = js.Stream(t.Context(), "absent")
		require.ErrorIs(t, err, jetstream.ErrStreamNotFound, "the stream is still missing")
	})

	t.Run("information unreadable", func(t *testing.T) {
		createBindableStream(t, js, "unreadable", "unr")
		rec := &recordingJetStream{JetStream: js, lookupErr: context.DeadlineExceeded}

		r, err := NewNATSReplayer(rec, WithStreamName("unreadable"), WithSubjectPrefix("unr"), WithBindExistingStream())

		require.Nil(t, r)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, jetstream.ErrStreamNotFound)
		require.ErrorContains(t, err, `could not read the information of replay stream "unreadable"`)
		require.ErrorContains(t, err, "permission")
		require.ErrorContains(t, err, "unreachable")
	})
}

// TestNATSReplayer_BoundConfigReportsTheStreamSettings pins that a bound replayer's Config
// holds the stream's own values of the six stream settings, as the server reports them,
// read once when the replayer was built,
// and keeps the caller's values of everything else.
func TestNATSReplayer_BoundConfigReportsTheStreamSettings(t *testing.T) {
	js := startNATSForTest(t)
	streamConfig := jetstream.StreamConfig{
		Name:      "settings",
		Subjects:  []string{"set.*.*"},
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    90 * time.Minute,
		Discard:   jetstream.DiscardNew,
	}
	_, err := js.CreateStream(t.Context(), streamConfig)
	require.NoError(t, err)

	r := newTestReplayer(t, js, "settings", "set", WithBindExistingStream(),
		WithPublishTimeout(2*time.Second), WithAckWait(3*time.Second))

	want := DefaultNATSReplayerConfig()
	want.StreamName = "settings"
	want.SubjectPrefix = "set"
	want.PublishTimeout = 2 * time.Second
	want.AckWait = 3 * time.Second
	want.BindExistingStream = true
	want.MaxAge = 90 * time.Minute
	want.MaxMsgs = -1
	want.MaxBytes = -1
	want.Replicas = 1
	want.DiscardPolicy = jetstream.DiscardNew
	want.DuplicateWindow = 2 * time.Minute
	require.Equal(t, want, r.Config())

	// An administrator raises a limit; the stream's information is read again by a depth read.
	streamConfig.MaxMsgs = 500
	_, err = js.UpdateStream(t.Context(), streamConfig)
	require.NoError(t, err)
	_, err = r.PendingByCluster(t.Context(), types.ClusterA)
	require.NoError(t, err)
	require.Equal(t, want, r.Config(), "the values are those read when the replayer was built")

	// A standalone server holds one replica only, which is also the default; a reported three tells a copy from the default.
	r3, err := NewNATSReplayer(threeReplicasJetStream{JetStream: js},
		WithStreamName("settings"), WithSubjectPrefix("set"), WithBindExistingStream())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r3.Close() })
	require.Equal(t, 3, r3.Config().Replicas)
}

// threeReplicasJetStream returns streams whose cached information reports three replicas.
type threeReplicasJetStream struct {
	jetstream.JetStream
}

func (j threeReplicasJetStream) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	s, err := j.JetStream.Stream(ctx, name)
	if err != nil {
		return nil, err
	}

	return threeReplicasStream{Stream: s}, nil
}

type threeReplicasStream struct {
	jetstream.Stream
}

func (s threeReplicasStream) CachedInfo() *jetstream.StreamInfo {
	info := *s.Stream.CachedInfo()
	info.Config.Replicas = 3

	return &info
}

// TestValidateBoundStreamConfig pins each condition a stream must meet to be bound,
// judged from its configuration alone, and that every violation is reported at once.
func TestValidateBoundStreamConfig(t *testing.T) {
	passing := func() jetstream.StreamConfig {
		return jetstream.StreamConfig{Subjects: []string{"p.q.*.*"}, Retention: jetstream.WorkQueuePolicy}
	}
	tests := []struct {
		name   string
		change func(c *jetstream.StreamConfig)
		want   []string
	}{
		{name: "work-queue stream covering every subject", change: func(*jetstream.StreamConfig) {}},
		{name: "subjects covered by a full wildcard", change: func(c *jetstream.StreamConfig) { c.Subjects = []string{"p.>"} }},
		{name: "subjects covered one by one, next to others", change: func(c *jetstream.StreamConfig) {
			c.Subjects = []string{"other.>", "p.q.high.*", "p.q.low.A", "p.q.low.B"}
		}},
		{name: "transform of other subjects", change: func(c *jetstream.StreamConfig) {
			c.SubjectTransform = &jetstream.SubjectTransformConfig{Source: "other.>", Destination: "moved.>"}
		}},
		{name: "limits retention", change: func(c *jetstream.StreamConfig) { c.Retention = jetstream.LimitsPolicy },
			want: []string{"retention is Limits, must be WorkQueue"}},
		{name: "interest retention", change: func(c *jetstream.StreamConfig) { c.Retention = jetstream.InterestPolicy },
			want: []string{"retention is Interest, must be WorkQueue"}},
		{name: "subjects missing a cluster", change: func(c *jetstream.StreamConfig) { c.Subjects = []string{"p.q.*.A"} },
			want: []string{`subjects ["p.q.*.A"] do not cover p.q.high.B, p.q.low.B`}},
		{name: "transform of every subject", change: func(c *jetstream.StreamConfig) {
			c.SubjectTransform = &jetstream.SubjectTransformConfig{Destination: "moved.>"}
		}, want: []string{`subject transform source "" rewrites the replay subjects`}},
		{name: "transform of a replay subject", change: func(c *jetstream.StreamConfig) {
			c.SubjectTransform = &jetstream.SubjectTransformConfig{Source: "p.q.low.*", Destination: "moved.*"}
		}, want: []string{`subject transform source "p.q.low.*" rewrites the replay subjects`}},
		{name: "sealed", change: func(c *jetstream.StreamConfig) { c.Sealed = true },
			want: []string{"sealed is true"}},
		{name: "mirror", change: func(c *jetstream.StreamConfig) {
			c.Subjects = nil
			c.Mirror = &jetstream.StreamSource{Name: "origin"}
		}, want: []string{`mirror is set, of stream "origin"`, "subjects [] do not cover"}},
		{name: "no ack", change: func(c *jetstream.StreamConfig) { c.NoAck = true },
			want: []string{"no-ack is true"}},
		{name: "consumer inactivity threshold", change: func(c *jetstream.StreamConfig) {
			c.ConsumerLimits.InactiveThreshold = time.Minute
		}, want: []string{"consumer limits inactive threshold is 1m0s, must be unset"}},
		{name: "subject delete markers", change: func(c *jetstream.StreamConfig) { c.SubjectDeleteMarkerTTL = time.Hour },
			want: []string{"subject delete marker TTL is 1h0m0s, must be unset"}},
		{name: "two violations", change: func(c *jetstream.StreamConfig) {
			c.Retention = jetstream.LimitsPolicy
			c.NoAck = true
		}, want: []string{"retention is Limits, must be WorkQueue", "no-ack is true"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := passing()
			tt.change(&cfg)

			err := validateBoundStreamConfig(cfg, "p.q")

			if len(tt.want) == 0 {
				require.NoError(t, err)

				return
			}
			require.Len(t, joinedErrors(err), len(tt.want))
			for _, want := range tt.want {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

// TestSubjectMatches pins the subject matcher the bound stream's checks use:
// "*" matches one token and ">" the one or more tokens that remain.
func TestSubjectMatches(t *testing.T) {
	tests := []struct {
		subject string
		pattern string
		want    bool
	}{
		{"p.high.A", "p.high.A", true},
		{"p.high.A", "p.high.B", false},
		{"p.high.A", "p.*.A", true},
		{"p.high.A", "p.*.*", true},
		{"p.high.A", "*.high", false},
		{"p.high.A", "p.>", true},
		{"p.high.A", ">", true},
		{"p.high.A", "p.high.A.>", false},
		{"p.high.A", "p.high", false},
		{"p.high.A", "p.high.A.B", false},
		{"p.high.A", "q.>", false},
		{"a.b.high.A", "a.b.*.A", true},
		{"a.b.high.A", "a.*.A", false},
	}
	for _, tt := range tests {
		t.Run(tt.subject+" against "+tt.pattern, func(t *testing.T) {
			require.Equal(t, tt.want, subjectMatches(tt.subject, tt.pattern))
		})
	}
}
