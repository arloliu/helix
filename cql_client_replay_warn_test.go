package helix_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix"
	"github.com/arloliu/helix/internal/test/testutil"
	"github.com/arloliu/helix/policy"
	"github.com/arloliu/helix/replay"
)

type warnCollector struct {
	mu    sync.Mutex
	warns []string
}

func (l *warnCollector) Debug(string, ...any) {}
func (l *warnCollector) Info(string, ...any)  {}
func (l *warnCollector) Error(string, ...any) {}
func (l *warnCollector) Fatal(string, ...any) {}
func (l *warnCollector) Warn(msg string, kv ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, fmt.Sprintf("%s %v", msg, kv))
}

// streamWarnings returns the warnings about a replay stream, with their keys and values, in the order logged.
func (l *warnCollector) streamWarnings() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var out []string
	for _, w := range l.warns {
		if strings.HasPrefix(w, "replay stream ") {
			out = append(out, w)
		}
	}

	return out
}

func (l *warnCollector) joined() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Join(l.warns, "\n")
}

func newClientWithNATSReplayer(t *testing.T, logger *warnCollector, opts ...replay.NATSReplayerOption) {
	t.Helper()
	newClientWithNATSReplayerOn(t, testutil.StartEmbeddedNATS(t), logger, opts...)
}

// newClientWithNATSReplayerOn is newClientWithNATSReplayer on a server the test has prepared.
func newClientWithNATSReplayerOn(t *testing.T, js jetstream.JetStream, logger *warnCollector, opts ...replay.NATSReplayerOption) {
	t.Helper()
	replayer, err := replay.NewNATSReplayer(js, append([]replay.NATSReplayerOption{
		replay.WithStreamName(warnStreamName(t)),
		replay.WithSubjectPrefix("test.warn"),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = replayer.Close() })

	client, err := helix.NewCQLClient(newAlwaysOKSession(), newAlwaysOKSession(),
		helix.WithWriteStrategy(policy.NewSyncDualWrite()),
		helix.WithReadStrategy(policy.NewStickyRead()),
		helix.WithFailoverPolicy(policy.NewActiveFailover()),
		helix.WithReplayer(replayer),
		helix.WithLogger(logger),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)
}

// warnStreamName is the stream the replayer of a warning test uses.
func warnStreamName(t *testing.T) string {
	return "test-warn-" + strings.ReplaceAll(t.Name(), "/", "-")
}

// A NATS replayer keeping the stream defaults that narrow the recovery
// window is called out once at construction.
func TestNewCQLClient_WarnsAboutReplayStreamDefaults(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		logger := &warnCollector{}
		newClientWithNATSReplayer(t, logger)

		warns := logger.joined()
		require.Contains(t, warns, "single replica")
		require.Contains(t, warns, "evicts the oldest")
	})

	t.Run("safe settings", func(t *testing.T) {
		logger := &warnCollector{}
		// The embedded server is a single node, so keep Replicas at 1 but
		// prove the discard warning is independent of it.
		newClientWithNATSReplayer(t, logger, replay.WithRejectNewOnLimit())

		warns := logger.joined()
		require.Contains(t, warns, "single replica")
		require.NotContains(t, warns, "evicts the oldest")
	})
}

// The two stream warnings of a managed replayer name the options that fix them, word for word.
// The bound replayer's warnings read the stream's own values, which only its administrator can change,
// so they keep their conditions but name no Helix option and do not assume file storage.
func TestNewCQLClient_WarnsAboutABoundReplayStream(t *testing.T) {
	t.Run("managed", func(t *testing.T) {
		logger := &warnCollector{}
		newClientWithNATSReplayer(t, logger)

		stream := warnStreamName(t)
		require.Equal(t, []string{
			"replay stream has a single replica on file storage; losing that node's disk loses the whole replay backlog " +
				"[component replayer stream " + stream + " fix replay.WithReplicas(3)]",
			"replay stream evicts the oldest unreplayed messages when MaxMsgs or MaxBytes is reached " +
				"[component replayer stream " + stream + " fix replay.WithRejectNewOnLimit()]",
		}, logger.streamWarnings())
	})

	for _, discard := range []jetstream.DiscardPolicy{jetstream.DiscardOld, jetstream.DiscardNew} {
		t.Run("bound under "+discard.String(), func(t *testing.T) {
			js := testutil.StartEmbeddedNATS(t)
			stream := warnStreamName(t)
			_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
				Name: stream, Subjects: []string{"test.warn.*.*"}, Retention: jetstream.WorkQueuePolicy,
				Storage: jetstream.MemoryStorage, Discard: discard,
			})
			require.NoError(t, err)
			logger := &warnCollector{}
			newClientWithNATSReplayerOn(t, js, logger, replay.WithBindExistingStream())

			want := []string{
				"replay stream has a single replica; losing that node loses the whole replay backlog " +
					"[component replayer stream " + stream + " fix the stream's administrator raises its replicas]",
			}
			if discard == jetstream.DiscardOld {
				want = append(want, "replay stream evicts the oldest unreplayed messages when its message or byte limit is reached "+
					"[component replayer stream "+stream+" fix the stream's administrator sets its discard policy to new]")
			}
			require.Equal(t, want, logger.streamWarnings())
		})
	}
}
