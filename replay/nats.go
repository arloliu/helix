// Package replay provides replay queue implementations for failed write reconciliation.
package replay

import (
	"context"
	"encoding"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/tinylib/msgp/msgp"
	"gopkg.in/inf.v0"

	"github.com/arloliu/helix/types"
)

// natsFetchWait is how long a worker asks the server to hold a pull request it cannot fill.
// An empty queue and a partial batch cost a worker this long, and Worker.Stop waits for a fetch in flight to end.
// The Godoc of WorkerConfig.PollInterval, Worker.Stop and CQLClient.Close and docs/replay-system.md quote the value.
const natsFetchWait = 250 * time.Millisecond

// natsFetchSilence is how long the client goes on reading a fetch after the expiry it asked the server for.
// When nothing has reached it by then it ends the fetch without an error; anything it does receive starts the time again.
// It is the client library's own figure and not a setting: this package only reads it, for the stall rule.
const natsFetchSilence = time.Second

// errSuspectedFetchStall is what a fetch with a wait returns when it ended with nothing from the server:
// no message, no status and no error, although the wait and natsFetchSilence have passed.
// A server that answers ends an empty fetch at the wait, so the connection may be stalled.
// A reply that is only late looks the same, and a stall that sets in after a delivery is not reported.
var errSuspectedFetchStall = errors.New("helix: suspected stall: a replay fetch ended without any reply from the server")

// errNATSReplayerNotInitialized is what a replayer not built by NewNATSReplayer returns from every call that needs the server.
var errNATSReplayerNotInitialized = errors.New("helix: NATS replayer not initialized, use NewNATSReplayer")

// errDequeueBatchBelowOne refuses a dequeue batch the client would panic on or answer only after creating the consumer.
var errDequeueBatchBelowOne = errors.New("helix: dequeue batch size must be at least 1")

// NATSReplayerConfig configures the NATS JetStream replayer.
type NATSReplayerConfig struct {
	// StreamName is the JetStream stream name for storing replay messages.
	// Default: "helix-replay"
	StreamName string

	// SubjectPrefix is the prefix for subjects. Messages are published to
	// "{SubjectPrefix}.{priority}.{cluster}" (e.g., "helix.replay.high.A").
	// Default: "helix.replay"
	SubjectPrefix string

	// MaxAge is the maximum age of messages in the stream.
	// With BindExistingStream it must be left at the default, and on success it holds the stream's own value.
	// Default: 24 hours
	MaxAge time.Duration

	// MaxMsgs is the maximum number of messages in the stream.
	// With BindExistingStream it must be left at the default, and on success it holds the stream's own value.
	// Default: 1,000,000
	MaxMsgs int64

	// MaxBytes is the maximum total size of the stream in bytes.
	// With BindExistingStream it must be left at the default, and on success it holds the stream's own value.
	// Default: 1GB
	MaxBytes int64

	// DiscardPolicy controls what JetStream does when MaxMsgs or MaxBytes
	// is reached. Default: DiscardOld, preserving write availability by
	// retaining the newest replay window and evicting older messages.
	// With BindExistingStream it must be left at the default, and on success it holds the stream's own value.
	DiscardPolicy jetstream.DiscardPolicy

	// DuplicateWindow is the stream's duplicate window; zero keeps the
	// server default. Set via [WithDuplicateWindow].
	// With BindExistingStream it must be left at the default, and on success it holds the stream's own value.
	DuplicateWindow time.Duration

	// Replicas is the number of stream replicas (for fault tolerance).
	// With BindExistingStream it must be left at the default, and on success it holds the stream's own value.
	// Default: 1 (use 3 for production clusters)
	Replicas int

	// PublishTimeout is the timeout for publishing messages.
	// Default: 5 seconds
	PublishTimeout time.Duration

	// MaxAckPending is the maximum number of outstanding unacknowledged messages
	// per consumer. Once reached, the server suspends message delivery until
	// acknowledgments are received. This provides backpressure to prevent
	// slow consumers from causing unbounded memory growth.
	// Default: 1000
	MaxAckPending int

	// MaxRequestBatch is the maximum batch size for a single pull request.
	// This limits memory consumption per fetch operation.
	// Dequeue, DequeueByPriority and a worker's fetches ask for at most this many messages.
	// Every process that shares the stream must set the same value;
	// see [WithMaxRequestBatch].
	// Default: 100
	MaxRequestBatch int

	// AckWait is how long the server waits for an acknowledgment before it redelivers a message.
	// A [Worker] keeps the messages it has fetched marked in progress from the moment a batch is handed to it,
	// so for a worker AckWait covers the time before that hand-over and not the time a batch takes;
	// 2s or more is recommended.
	// For a caller of Dequeue or DequeueByPriority it must be longer than the time the caller takes to settle a message.
	// Every process that shares the stream must set the same value;
	// see [WithAckWait].
	// Default: 30 seconds
	AckWait time.Duration

	// MaxDeliver is the maximum number of delivery attempts for a message under [RetryBounded]:
	// after this many failed attempts NATS stops redelivering it and the worker's OnDrop callback runs.
	// A worker under the default [RetryWhileRetained] does not use it:
	// once one is built on the replayer, the replayer writes its consumers with unlimited deliveries
	// and the stream's MaxAge bounds retries.
	// Until then it is the delivery limit of every consumer the replayer writes; see [WithMaxDeliver].
	// Default: 5
	MaxDeliver int

	// OnCorruptMessage is called for each delivery that cannot be decoded,
	// after the replayer has sent a Term for it or failed to,
	// so it can run more than once for one message (see [WithOnCorruptMessage]).
	// Use it for alerting or metrics.
	// Unlike MaxDeliver exhaustion, the Term is sent on the first decode failure — retrying would never succeed.
	OnCorruptMessage func(err error)

	// BindExistingStream makes [NewNATSReplayer] use a stream that already exists,
	// named by StreamName, instead of creating or updating one.
	// The replayer never creates, updates or deletes that stream.
	// MaxAge, MaxMsgs, MaxBytes, Replicas, DiscardPolicy and DuplicateWindow are the stream's own settings then:
	// they must keep their defaults, and on success they hold the stream's values.
	// Set via [WithBindExistingStream].
	// Default: false
	BindExistingStream bool
}

// DefaultNATSReplayerConfig returns the default configuration.
//
// Returns:
//   - NATSReplayerConfig: Default configuration with reasonable defaults
func DefaultNATSReplayerConfig() NATSReplayerConfig {
	return NATSReplayerConfig{
		StreamName:      "helix-replay",
		SubjectPrefix:   "helix.replay",
		MaxAge:          24 * time.Hour,
		MaxMsgs:         1_000_000,
		MaxBytes:        1 << 30, // 1GB
		DiscardPolicy:   jetstream.DiscardOld,
		Replicas:        1,
		PublishTimeout:  5 * time.Second,
		MaxAckPending:   1000,
		MaxRequestBatch: 100,
		AckWait:         30 * time.Second,
		MaxDeliver:      5,
	}
}

// NATSReplayer implements a durable replay queue using NATS JetStream.
//
// Unlike MemoryReplayer, messages persisted to JetStream survive process crashes.
// This is the recommended replayer for production use.
//
// Build it with [NewNATSReplayer].
// A replayer built any other way, the zero value included,
// returns an error from Enqueue, Dequeue, DequeueByPriority, Pending and PendingByCluster,
// and [NewNATSWorker] and [NewNATSWorkerChecked] refuse it.
type NATSReplayer struct {
	js        jetstream.JetStream
	stream    jetstream.Stream
	config    NATSReplayerConfig
	consumers map[string]*cachedConsumer
	// closed is set by Close, under mu, and read without it,
	// so a call that only needs to know whether the replayer is closed does not wait for a consumer creation.
	closed atomic.Bool
	// mu guards consumers and redeliveryBackoff.
	// A consumer creation holds it for writing across its round-trip to the server,
	// which keeps Close from dropping the cache between the creation's closed check and its insert.
	mu sync.RWMutex
	// infoMu serializes stream.Info, which writes the handle's cached info.
	infoMu streamInfoLock

	// corrupt is the worker's observer of messages terminated at decode,
	// installed when a worker is built without a validation error; the last such worker wins.
	corrupt atomic.Pointer[corruptObserver]
	// settled counts the acknowledgements and Terms that were sent, the client call having returned nil;
	// the server does not confirm them.
	// The worker's eviction watch swaps it to zero once a poll.
	settled atomic.Uint64

	// redeliveryBackoff is set when a worker running RetryWhileRetained is built without a validation error,
	// which happens only while the replayer's retry policy is unset or RetryWhileRetained.
	// Every consumer the replayer writes from then on allows unlimited deliveries
	// and uses this server-side redelivery schedule for unacknowledged messages.
	// That includes a consumer it created earlier, which it writes again at the next fetch from it.
	redeliveryBackoff []time.Duration

	// retryPolicy is the retry policy of the first worker built on this replayer without a validation error:
	// 0 until then, 1 for RetryBounded, 2 for RetryWhileRetained.
	// claimRetryPolicy sets it once, and nothing resets it.
	retryPolicy atomic.Int32
}

// NATSReplayerOption configures a NATSReplayer.
type NATSReplayerOption func(*NATSReplayerConfig)

// cachedConsumer is a consumer handle as the replayer's cache holds it.
// The cache holds a pointer to it, so checkConsumer can tell a handle that was replaced by the entry's identity:
// comparing two jetstream.Consumer values panics when their type cannot be compared, as a wrapper's may not be.
type cachedConsumer struct {
	consumer jetstream.Consumer
}

// streamInfoLock is a mutex whose wait ends with the waiter's context.
// Its zero value is unlocked, so a replayer built as a struct literal needs no setup.
type streamInfoLock struct {
	once sync.Once
	held chan struct{} // holds one value while the lock is held
}

// WithStreamName sets the JetStream stream name.
//
// Parameters:
//   - name: Stream name
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithStreamName(name string) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.StreamName = name
	}
}

// WithSubjectPrefix sets the subject prefix for replay messages.
//
// Parameters:
//   - prefix: Subject prefix
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithSubjectPrefix(prefix string) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.SubjectPrefix = prefix
	}
}

// WithMaxAge sets the maximum age of messages in the stream.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Parameters:
//   - d: Maximum age duration
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithMaxAge(d time.Duration) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.MaxAge = d
	}
}

// WithMaxMsgs sets the maximum number of messages in the stream.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Parameters:
//   - n: Maximum number of messages
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithMaxMsgs(n int64) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.MaxMsgs = n
	}
}

// WithMaxBytes sets the maximum total size of the stream.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Parameters:
//   - n: Maximum bytes
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithMaxBytes(n int64) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.MaxBytes = n
	}
}

// WithDuplicateWindow sets how long the stream remembers a message id.
//
// Every idempotent payload is published with a Nats-Msg-Id derived from
// its identity, so a publish retried after an ambiguous timeout is stored
// once as long as the retry starts within this window of the first
// attempt; the window bounds the delay between attempts, not the publish
// timeout. A non-idempotent payload carries no id and is not safe to
// retry.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Parameters:
//   - d: The duplicate window; zero keeps the server default of two minutes
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithDuplicateWindow(d time.Duration) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.DuplicateWindow = d
	}
}

// WithDiscardPolicy sets the JetStream discard policy used when stream limits are reached.
//
// The default is [jetstream.DiscardOld], an availability-first policy that
// keeps accepting new replay messages and retains the newest repair window.
// Use [jetstream.DiscardNew] when preserving already-admitted replay work is
// more important than keeping enqueue calls successful during a prolonged outage.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Parameters:
//   - policy: JetStream discard policy for MaxMsgs/MaxBytes pressure
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithDiscardPolicy(policy jetstream.DiscardPolicy) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.DiscardPolicy = policy
	}
}

// WithRejectNewOnLimit configures JetStream to reject new replay messages when full.
//
// This is a backpressure-first mode. Existing replay messages are preserved
// when MaxMsgs or MaxBytes is reached, and new Enqueue calls fail instead of
// evicting older replay work.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithRejectNewOnLimit() NATSReplayerOption {
	return WithDiscardPolicy(jetstream.DiscardNew)
}

// WithReplicas sets the number of stream replicas.
//
// Refused together with [WithBindExistingStream] unless the value is the default.
//
// Parameters:
//   - n: Number of replicas (1 for dev, 3 for production)
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithReplicas(n int) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.Replicas = n
	}
}

// WithPublishTimeout sets the timeout for publishing messages.
//
// The timeout bounds how long [NATSReplayer.Enqueue] waits for the server's acknowledgement.
// The client enqueues a failed write leg on the caller's goroutine, outside the caller's deadline,
// so this is also the longest a failed leg can hold the caller beyond [helix.WithClusterWriteTimeout]
// when the server does not answer.
//
// Parameters:
//   - d: Publish timeout duration
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithPublishTimeout(d time.Duration) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.PublishTimeout = d
	}
}

// WithMaxAckPending sets the maximum number of unacknowledged messages per consumer.
//
// This provides backpressure to prevent slow consumers from causing unbounded
// memory growth on the NATS server. Once the limit is reached, message delivery
// is suspended until acknowledgments are received.
// A NATS worker logs a Warn line when it reads a consumer at this limit with messages waiting,
// and reports the counts through [types.ReplayConsumerMetrics].
//
// Every process that shares the stream must set the same value.
// The replayer writes the limit to consumers that all of them share, and the limit in force is the one written last.
// A NATS worker logs an Error line when a consumer it has written holds another value.
// That check only reports, in the log and through [types.ReplayConsumerMetrics]; it changes nothing on the server.
//
// Parameters:
//   - n: Maximum pending acknowledgments (default: 1000)
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithMaxAckPending(n int) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.MaxAckPending = n
	}
}

// WithMaxRequestBatch sets the maximum batch size for pull requests.
//
// This limits memory consumption per fetch operation on both the client
// and server side.
// The replayer creates its consumers with this limit, and the server refuses a pull that asks for more,
// so [NATSReplayer.Dequeue], [NATSReplayer.DequeueByPriority] and a worker's fetches ask for at most n messages.
// A NATS worker's batch size must not exceed it; see [WithBatchSize].
//
// Every process that shares the stream must set the same value.
// The server enforces the limit stored on the shared consumers, which another process may have written,
// while each replayer caps its requests at its own value:
// a replayer whose value is higher than the stored one has its larger requests refused.
// A NATS worker logs an Error line when a consumer it has written holds another value.
// That check only reports, in the log and through [types.ReplayConsumerMetrics]; it changes nothing on the server.
//
// Parameters:
//   - n: Maximum batch size (default: 100)
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithMaxRequestBatch(n int) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.MaxRequestBatch = n
	}
}

// WithAckWait sets how long the server waits for an acknowledgment before it redelivers a message.
//
// A [Worker] built on the replayer does not need AckWait to cover the time a batch takes.
// When a fetched batch is handed to the worker, every message of it is marked in progress,
// and the mark is renewed every third of AckWait, and never more often than every 10ms, until the message is settled.
// The worker loses a message it still holds only when no mark for it reaches the server for a whole AckWait,
// as happens while the connection is down or the process is stalled.
//
// No mark covers the time before the hand-over:
// the rest of the fetch that delivered the message, the decoding of its batch,
// and every [WithOnCorruptMessage] callback the batch causes.
// A message whose AckWait runs out in that time is redelivered while the worker still holds it,
// so it is attempted twice, and under [RetryBounded] it has spent a delivery.
// 2s or more is recommended for a worker, and a worker built on a replayer with a shorter AckWait logs one warning.
// With an AckWait under 30ms the marks are further apart than a third of it.
//
// Nothing marks the messages that [NATSReplayer.Dequeue] and [NATSReplayer.DequeueByPriority] return.
// For a caller of those, AckWait must be longer than the time the caller takes to settle a message.
//
// Every process that shares the stream must set the same value.
// The server applies the AckWait stored on the shared consumers, which another process may have written,
// while each worker spaces its marks for its own value:
// a worker whose value is three times the stored one or more renews its marks too late to keep what it holds.
// A NATS worker logs an Error line when a consumer it has written holds another value.
// That check only reports, in the log and through [types.ReplayConsumerMetrics]; it changes nothing on the server.
//
// Parameters:
//   - d: Acknowledgment wait duration (default: 30 seconds)
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithAckWait(d time.Duration) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.AckWait = d
	}
}

// WithMaxDeliver sets the maximum number of delivery attempts for a message
// under [RetryBounded].
//
// After this many failed delivery attempts (Nak's), NATS stops redelivering
// the message and the OnDrop callback in WorkerConfig runs.
// A worker under the default [RetryWhileRetained] does not use the value:
// once one is built on the replayer, the replayer writes its consumers with -1 (unlimited),
// so any value configured here is accepted.
// Under [RetryBounded] the value is the budget, so it must be positive:
// [NewNATSWorkerChecked] reports a non-positive one and [NewNATSWorker]
// returns it from Start.
//
// While no RetryWhileRetained worker has been built on the replayer,
// the value is the delivery limit of every consumer the replayer writes,
// for a caller of [NATSReplayer.Dequeue] or [NATSReplayer.DequeueByPriority] as for a RetryBounded worker.
// Every process on the stream shares those consumers, and the limit in force is the one written last.
// So every process that shares the stream must set the same value,
// and a process that writes a limit must not share a stream with RetryWhileRetained workers:
// the server stops delivering a message at that limit, whatever the worker that holds it intends.
// A NATS worker logs an Error line when a consumer it has written holds another limit.
// That check only reports, in the log and through [types.ReplayConsumerMetrics]; it changes nothing on the server.
//
// Parameters:
//   - n: Maximum delivery attempts (default: 5)
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithMaxDeliver(n int) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.MaxDeliver = n
	}
}

// WithOnCorruptMessage sets a callback invoked for each delivery that cannot be decoded.
//
// The replayer sends a Term for such a message on the first decode failure —
// retrying would never succeed since the payload bytes are irrecoverably malformed.
// The callback runs whether or not the Term could be sent.
// A Term that could not be sent, or that never reaches the server, leaves the message in the stream.
// The server delivers it again while the consumer's delivery limit allows another delivery,
// so the callback can run more than once for one message.
//
// The callback runs on the goroutine that fetched the message:
// a worker goroutine when a [Worker] fetches it, the caller's own on a manual Dequeue.
// Called from a worker goroutine it must not call [Worker.Stop] or the owning client's Close (see [Worker.Stop]).
//
// Parameters:
//   - fn: Callback receiving the decode error
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithOnCorruptMessage(fn func(err error)) NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.OnCorruptMessage = fn
	}
}

// WithBindExistingStream makes the replayer use a stream an administrator has already created,
// instead of creating or updating the stream itself.
//
// [NewNATSReplayer] looks the stream up by its name, [WithStreamName] or the default,
// and never creates, updates or deletes it, whether the lookup succeeds or fails.
// It fails when the stream does not exist, when its information cannot be read,
// and when its configuration does not suit a replay queue:
// a retention other than work-queue, subjects that do not cover "{prefix}.{high,low}.{A,B}",
// a subject transform of those subjects, a sealed, mirror or no-ack stream,
// a consumer inactivity threshold or subject delete markers.
// The error lists every condition the stream fails.
//
// A [Worker] built on a bound replayer checks the same conditions again on each depth read, about once a second,
// because the administrator can change the stream at any time.
// It logs an error when the stream starts failing them or fails them differently,
// and an info line when it meets them again; it stops nothing and changes nothing.
//
// Every publish of a bound replayer names the stream it expects,
// so the server refuses a message whose subject another stream holds now; see [NATSReplayer.Enqueue].
//
// The stream's limits belong to the administrator,
// so [WithMaxAge], [WithMaxMsgs], [WithMaxBytes], [WithReplicas], [WithDiscardPolicy], [WithRejectNewOnLimit] and [WithDuplicateWindow]
// are refused together with this option unless they leave their default value.
// On success [NATSReplayer.Config] reports the stream's values of those settings, as read once when the replayer is built.
//
// Returns:
//   - NATSReplayerOption: Configuration option
func WithBindExistingStream() NATSReplayerOption {
	return func(c *NATSReplayerConfig) {
		c.BindExistingStream = true
	}
}

// NewNATSReplayer creates a new NATS JetStream replayer.
//
// By default it creates or updates the JetStream stream that stores the replay messages,
// writing the stream's subjects and limits from the options.
// With [WithBindExistingStream] it looks up a stream an administrator has created instead,
// checks it, and never creates, updates or deletes it.
// Every request runs under one 10-second deadline.
// The caller is responsible for creating the JetStream context from their NATS connection.
//
// Parameters:
//   - js: A JetStream context (created via jetstream.New(conn))
//   - opts: Optional configuration options
//
// Returns:
//   - *NATSReplayer: A new NATS replayer
//   - error: an error for a nil js;
//     joined [types.OptionError] values for invalid options, before any request is sent;
//     otherwise, by default, an error if the stream cannot be created or updated;
//     with [WithBindExistingStream], an error wrapping [jetstream.ErrStreamNotFound] for a missing stream,
//     an error for a stream whose information cannot be read, which is what a denied permission and an unreachable server both return,
//     and an error listing every condition the stream fails
//
// Example:
//
//	nc, _ := nats.Connect("nats://localhost:4222")
//	js, _ := jetstream.New(nc)
//	replayer, _ := replay.NewNATSReplayer(js)
func NewNATSReplayer(js jetstream.JetStream, opts ...NATSReplayerOption) (*NATSReplayer, error) {
	if js == nil {
		return nil, errors.New("helix: JetStream context is nil")
	}

	config := DefaultNATSReplayerConfig()
	for _, opt := range opts {
		opt(&config)
	}
	if err := validateNATSReplayerConfigForChecked(config); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var stream jetstream.Stream
	var err error
	if config.BindExistingStream {
		stream, err = bindNATSStream(ctx, js, &config)
		if err != nil {
			return nil, err
		}
	} else {
		// Create or update the stream
		streamConfig := jetstream.StreamConfig{
			Name:        config.StreamName,
			Description: "Helix dual-cluster replay queue",
			Subjects:    []string{config.SubjectPrefix + ".*.*"}, // {prefix}.{priority}.{cluster}
			Retention:   jetstream.WorkQueuePolicy,
			MaxAge:      config.MaxAge,
			MaxMsgs:     config.MaxMsgs,
			MaxBytes:    config.MaxBytes,
			Replicas:    config.Replicas,
			Storage:     jetstream.FileStorage,
			Discard:     config.DiscardPolicy,
			Duplicates:  config.DuplicateWindow,
		}
		stream, err = js.CreateOrUpdateStream(ctx, streamConfig)
		if err != nil {
			return nil, fmt.Errorf("helix: failed to create/update stream: %w", err)
		}
	}

	return &NATSReplayer{
		js:        js,
		stream:    stream,
		config:    config,
		consumers: make(map[string]*cachedConsumer),
	}, nil
}

// bindNATSStream looks up the stream an administrator created and checks that it can serve as the replay queue.
// The lookup is its only request, so it never creates, updates or deletes the stream.
// On success it copies the stream's six settings into config,
// as the server reports them: -1 for no limit,
// and for a duplicate window left at zero the one the server chose, two minutes unless MaxAge or the account's limit is shorter.
func bindNATSStream(ctx context.Context, js jetstream.JetStream, config *NATSReplayerConfig) (jetstream.Stream, error) {
	stream, err := js.Stream(ctx, config.StreamName)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, fmt.Errorf("helix: replay stream %q not found; WithBindExistingStream never creates a stream: %w",
			config.StreamName, err)
	}
	if err != nil {
		return nil, fmt.Errorf("helix: could not read the information of replay stream %q; "+
			"an account without permission to read it fails the same way as an unreachable server: %w",
			config.StreamName, err)
	}

	// Copied now, once: every depth read replaces the information the handle holds.
	streamConfig := stream.CachedInfo().Config
	if err := validateBoundStreamConfig(streamConfig, config.SubjectPrefix); err != nil {
		return nil, fmt.Errorf("helix: replay stream %q cannot be bound: %w", config.StreamName, err)
	}
	config.MaxAge = streamConfig.MaxAge
	config.MaxMsgs = streamConfig.MaxMsgs
	config.MaxBytes = streamConfig.MaxBytes
	config.Replicas = streamConfig.Replicas
	config.DiscardPolicy = streamConfig.Discard
	config.DuplicateWindow = streamConfig.Duplicates

	return stream, nil
}

// newNATSReplayMessage builds the wire envelope of a payload, encoding
// every argument list once; the message id is derived from the same
// encoded fields.
func newNATSReplayMessage(payload types.ReplayPayload) (natsReplayMessage, error) {
	// Serialize Args to msgp.Raw
	argsRaw, err := encodeArgs(payload.Args)
	if err != nil {
		return natsReplayMessage{}, err
	}

	// Build batch statements if this is a batch
	var batchStmts []batchStatement
	if payload.IsBatch {
		batchStmts = make([]batchStatement, len(payload.BatchStatements))
		for i, stmt := range payload.BatchStatements {
			stmtArgsRaw, err := encodeArgs(stmt.Args)
			if err != nil {
				return natsReplayMessage{}, err
			}
			batchStmts[i] = batchStatement{
				Query: stmt.Query,
				Args:  stmtArgsRaw,
			}
		}
	}

	// Build the message
	msg := natsReplayMessage{
		TargetCluster:   string(payload.TargetCluster),
		Query:           payload.Query,
		Args:            argsRaw,
		Timestamp:       payload.Timestamp,
		Priority:        int(payload.Priority),
		IsBatch:         payload.IsBatch,
		BatchType:       uint8(payload.BatchType),
		BatchStatements: batchStmts,
		Version:         replayEnvelopeVersion,
		NonIdempotent:   payload.NonIdempotent,
	}
	msg.HasConsistency, msg.Consistency = consistencyToWire(payload.Consistency)
	msg.HasSerialConsistency, msg.SerialConsistency = consistencyToWire(payload.SerialConsistency)

	return msg, nil
}

// Enqueue adds a failed write to the NATS JetStream replay queue.
//
// The message is published with subject "{prefix}.{priority}.{cluster}".
// JetStream provides at-least-once delivery guarantees.
//
// A replayer built with [WithBindExistingStream] names its stream in every publish,
// so the server refuses the message when another stream holds the subject.
// The header that carries the name is stored with the message,
// so it counts against the stream's message-size and byte limits.
//
// Parameters:
//   - ctx: Context for cancellation and timeout
//   - payload: The write operation to replay
//
// Returns:
//   - error: nil on success; [types.ErrSessionClosed] after Close;
//     an error for a replayer not built by [NewNATSReplayer], for an invalid payload, or on publish failure
func (n *NATSReplayer) Enqueue(ctx context.Context, payload types.ReplayPayload) error {
	if n.closed.Load() {
		return types.ErrSessionClosed
	}
	if n.stream == nil {
		return errNATSReplayerNotInitialized
	}

	if err := validateTargetCluster(payload.TargetCluster); err != nil {
		return err
	}
	if err := validateBatchStatementCount(payload); err != nil {
		return err
	}

	msg, err := newNATSReplayMessage(payload)
	if err != nil {
		return err
	}

	// Use msgp for efficient serialization
	data, err := msg.MarshalMsg(nil)
	if err != nil {
		return fmt.Errorf("helix: failed to marshal replay message: %w", err)
	}

	// Build subject: {prefix}.{priority}.{cluster}
	priorityStr := "low"
	if payload.Priority == types.PriorityHigh {
		priorityStr = "high"
	}
	subject := n.config.SubjectPrefix + "." + priorityStr + "." + string(payload.TargetCluster)

	// An idempotent payload carries an id, so a retried publish is stored
	// once; the server's duplicate acknowledgement is a success.
	var opts []jetstream.PublishOpt
	if id := msg.messageID(); id != "" {
		opts = append(opts, jetstream.WithMsgID(id))
	}
	// A bound replayer does not own the subjects: the server refuses the publish
	// rather than store it in whichever stream holds them now.
	if n.config.BindExistingStream {
		opts = append(opts, jetstream.WithExpectStream(n.config.StreamName))
	}

	// Publish with timeout
	pubCtx, cancel := context.WithTimeout(ctx, n.config.PublishTimeout)
	defer cancel()

	_, err = n.js.Publish(pubCtx, subject, data, opts...)
	if err != nil {
		return fmt.Errorf("helix: failed to publish replay message: %w", err)
	}

	return nil
}

// Dequeue retrieves a batch of replay messages for processing.
//
// The required pull consumer is created lazily on first use and reused for
// subsequent fetches. The returned messages must be acknowledged after
// successful processing using the Ack method on each message.
//
// Dequeue is for driving replay processing directly, without a [Worker].
// It creates a consumer named "helix-worker-<cluster>", which collides with
// the "helix-worker-{high,low}-<cluster>" consumers a running [Worker]
// creates via DequeueByPriority on the same stream: JetStream rejects the
// second consumer on a WorkQueuePolicy stream, so do not call Dequeue
// alongside a [Worker] processing the same cluster.
// The consumer filters the cluster's high and low priority subjects and no other,
// so it leaves other messages on a bound stream alone;
// two filter subjects need nats-server 2.10 or later.
//
// Parameters:
//   - ctx: Context for cancellation
//   - cluster: Target cluster to get messages for (ClusterA or ClusterB)
//   - batchSize: Maximum number of messages to fetch, at least 1;
//     a value above the replayer's MaxRequestBatch fetches at most that many
//
// Returns:
//   - []ReplayMessage: Batch of messages to process
//   - error: [types.ErrSessionClosed] after Close;
//     an error for a replayer not built by [NewNATSReplayer] or a batchSize below 1,
//     returned before any consumer is created;
//     or an error if the fetch fails
func (n *NATSReplayer) Dequeue(ctx context.Context, cluster types.ClusterID, batchSize int) ([]ReplayMessage, error) {
	if err := n.checkDequeue(batchSize); err != nil {
		return nil, err
	}

	consumerName := "helix-worker-" + string(cluster)
	// The two replay subjects and not "{prefix}.*.{cluster}":
	// a bound stream may hold other messages under the prefix, and one of them would fail to decode and be terminated.
	_, highSubject := n.workerConsumer(cluster, types.PriorityHigh)
	_, lowSubject := n.workerConsumer(cluster, types.PriorityLow)

	consumer, err := n.getOrCreateConsumer(ctx, consumerName, highSubject, lowSubject)
	if err != nil {
		return nil, err
	}

	return n.fetchReplayMessages(ctx, cluster, consumerName, consumer, batchSize, 0)
}

// DequeueByPriority retrieves a batch of replay messages for a specific priority.
//
// The required pull consumer is created lazily on first use and reused for
// subsequent fetches. The returned messages must be acknowledged after
// successful processing using the Ack method on each message.
//
// Use this method for priority-aware processing where you want to control
// the order of high vs low priority message processing.
//
// The consumer is "helix-worker-{high,low}-<cluster>", the one a [Worker] on the stream fetches from,
// and every process on the stream shares it.
// The replayer writes the consumer whole when it creates it,
// with [WithMaxDeliver] as its delivery limit while no [RetryWhileRetained] worker has been built on the replayer.
// A process that calls DequeueByPriority and builds no such worker must therefore not share a stream with RetryWhileRetained workers:
// the server stops delivering their messages at that limit.
// A RetryWhileRetained worker built on the same replayer afterwards makes the replayer write the consumer again,
// with unlimited deliveries, at the next fetch from it.
//
// Parameters:
//   - ctx: Context for cancellation
//   - cluster: Target cluster to get messages for (ClusterA or ClusterB)
//   - priority: Priority level to fetch (PriorityHigh or PriorityLow)
//   - batchSize: Maximum number of messages to fetch, at least 1;
//     a value above the replayer's MaxRequestBatch fetches at most that many
//
// Returns:
//   - []ReplayMessage: Batch of messages to process
//   - error: [types.ErrSessionClosed] after Close;
//     an error for a replayer not built by [NewNATSReplayer] or a batchSize below 1,
//     returned before any consumer is created;
//     or an error if the fetch fails
func (n *NATSReplayer) DequeueByPriority(ctx context.Context, cluster types.ClusterID, priority types.PriorityLevel, batchSize int) ([]ReplayMessage, error) {
	if err := n.checkDequeue(batchSize); err != nil {
		return nil, err
	}

	return n.dequeueWithWait(ctx, cluster, priority, batchSize, 0)
}

// checkDequeue is the check the exported dequeue methods make before they create a consumer:
// closed first, then a replayer NewNATSReplayer did not build, then the batch size.
// The worker's fetch does not make it.
// Both worker constructors refuse such a replayer instead;
// NewNATSWorkerChecked rejects a batch size below 1,
// and NewNATSWorker replaces it with the default.
func (n *NATSReplayer) checkDequeue(batchSize int) error {
	if n.closed.Load() {
		return types.ErrSessionClosed
	}
	if n.stream == nil {
		return errNATSReplayerNotInitialized
	}
	if batchSize < 1 {
		return errDequeueBatchBelowOne
	}

	return nil
}

// dequeueWithWait is DequeueByPriority with the form of the fetch chosen by wait; see fetchReplayMessages.
// The exported method passes zero, and a worker passes natsFetchWait.
func (n *NATSReplayer) dequeueWithWait(
	ctx context.Context,
	cluster types.ClusterID,
	priority types.PriorityLevel,
	batchSize int,
	wait time.Duration,
) ([]ReplayMessage, error) {
	if n.closed.Load() {
		return nil, types.ErrSessionClosed
	}

	consumerName, filterSubject := n.workerConsumer(cluster, priority)

	consumer, err := n.getOrCreateConsumer(ctx, consumerName, filterSubject)
	if err != nil {
		return nil, err
	}

	return n.fetchReplayMessages(ctx, cluster, consumerName, consumer, batchSize, wait)
}

func (n *NATSReplayer) getOrCreateConsumer(
	ctx context.Context,
	consumerName string,
	filterSubjects ...string,
) (jetstream.Consumer, error) {
	n.mu.RLock()
	cached, ok := n.consumers[consumerName]
	n.mu.RUnlock()
	if ok {
		return cached.consumer, nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Read under the write lock, which Close also takes: the insert below must not find a cache Close has dropped.
	if n.closed.Load() {
		return nil, types.ErrSessionClosed
	}
	if cached, ok = n.consumers[consumerName]; ok {
		return cached.consumer, nil
	}

	cfg, err := n.consumerConfig(consumerName, filterSubjects...)
	if err != nil {
		return nil, err
	}
	consumer, err := n.stream.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("helix: failed to create consumer: %w", err)
	}

	n.consumers[consumerName] = &cachedConsumer{consumer: consumer}

	return consumer, nil
}

// consumerConfig returns the configuration this replayer writes to the durable consumerName as things stand now.
// It is a whole configuration, not a change to one,
// and it depends on whether a worker has installed a redelivery schedule.
// One filter subject is written as FilterSubject, and more as FilterSubjects, which needs nats-server 2.10 or later.
// The caller holds mu, which guards that schedule.
func (n *NATSReplayer) consumerConfig(consumerName string, filterSubjects ...string) (jetstream.ConsumerConfig, error) {
	consumerConfig := jetstream.ConsumerConfig{
		Name:            consumerName,
		Durable:         consumerName,
		AckPolicy:       jetstream.AckExplicitPolicy,
		DeliverPolicy:   jetstream.DeliverAllPolicy,
		MaxDeliver:      n.config.MaxDeliver,
		MaxAckPending:   n.config.MaxAckPending,
		MaxRequestBatch: n.config.MaxRequestBatch,
		AckWait:         n.config.AckWait,
	}
	if len(filterSubjects) == 1 {
		consumerConfig.FilterSubject = filterSubjects[0]
	} else {
		consumerConfig.FilterSubjects = filterSubjects
	}
	if n.redeliveryBackoff != nil {
		// The worker owns the poison budget; the server must never drop a
		// message on its own. BackOff only governs redelivery of messages
		// that were never acknowledged (worker crash mid-batch); explicit
		// delayed NAKs carry their own delay.
		consumerConfig.MaxDeliver = -1
		consumerConfig.BackOff = n.redeliveryBackoff
	} else if consumerConfig.MaxDeliver <= 0 {
		// Nothing has taken over the budget, so MaxDeliver is it.
		// JetStream reads a non-positive MaxDeliver as unlimited, which
		// would retry a poison message for the stream's whole MaxAge
		// without ever calling OnDrop, so refuse the consumer instead of
		// creating that one.
		return jetstream.ConsumerConfig{}, optionErrPositiveInt(natsReplayerComponent, "WithMaxDeliver")
	}

	return consumerConfig, nil
}

// consumerSetting is one setting of a durable consumer that the server holds with another value than this replayer would write.
// The two values are rendered for a log line.
type consumerSetting struct {
	name     string
	expected string
	found    string
}

// differingConsumerSettings returns the settings a worker depends on that differ between two consumer configurations:
// MaxDeliver, BackOff, MaxAckPending, MaxRequestBatch and AckWait, in that order.
// The name, the filter subject and the acknowledgement and delivery policies are not compared:
// this package writes the same ones to every consumer of a name.
func differingConsumerSettings(expected, found jetstream.ConsumerConfig) []consumerSetting {
	var differing []consumerSetting
	differ := func(name string, expected, found any) {
		differing = append(differing, consumerSetting{name: name, expected: fmt.Sprint(expected), found: fmt.Sprint(found)})
	}
	if expected.MaxDeliver != found.MaxDeliver {
		differ("MaxDeliver", expected.MaxDeliver, found.MaxDeliver)
	}
	// Compared as sequences, so a schedule that is absent and one that is empty are the same.
	if !slices.Equal(expected.BackOff, found.BackOff) {
		differ("BackOff", expected.BackOff, found.BackOff)
	}
	if expected.MaxAckPending != found.MaxAckPending {
		differ("MaxAckPending", expected.MaxAckPending, found.MaxAckPending)
	}
	if expected.MaxRequestBatch != found.MaxRequestBatch {
		differ("MaxRequestBatch", expected.MaxRequestBatch, found.MaxRequestBatch)
	}
	if expected.AckWait != found.AckWait {
		differ("AckWait", expected.AckWait, found.AckWait)
	}

	return differing
}

// consumerCheck is what one check of a durable consumer found.
// The zero value is the result for a consumer that was not read or does not exist.
type consumerCheck struct {
	// info is what the server returned for the consumer.
	// It is nil when the consumer was not read or does not exist.
	info *jetstream.ConsumerInfo
	// compared says whether the consumer's settings were compared with those this replayer would write.
	compared bool
	// differing is the settings that differ, and is empty when none does or nothing was compared.
	differing []consumerSetting
}

// checkConsumer reads the durable consumerName from the server
// and returns what the server holds for it,
// with the settings it holds there with another value than this replayer would write to it now.
// It sends one consumer-info request and writes nothing:
// it creates no consumer, changes none, and leaves the cache as it is.
//
// The read is made for every consumer, and the comparison only for one this replayer has written and still holds:
// a cached handle is the record that a request carrying the current configuration succeeded.
// So a consumer the replayer has not fetched from since it started, since the handle was dropped,
// or since a RetryWhileRetained worker was built on it, is read and not compared,
// and so is one whose handle was dropped or replaced while the read was in flight.
// A consumer that does not exist is not an error.
// A closed replayer and one without a stream are not read.
//
// Returns:
//   - consumerCheck: What the read returned and what the comparison found, the zero value when the consumer was not read
//   - error: Why the read failed
func (n *NATSReplayer) checkConsumer(ctx context.Context, consumerName, filterSubject string) (consumerCheck, error) {
	if n.closed.Load() || n.stream == nil {
		return consumerCheck{}, nil
	}

	n.mu.RLock()
	held, written := n.consumers[consumerName]
	expected, buildErr := n.consumerConfig(consumerName, filterSubject)
	n.mu.RUnlock()

	// Not Info on the cached handle, which would write that handle's cached info without a lock.
	read, err := n.stream.Consumer(ctx, consumerName)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return consumerCheck{}, nil
	}
	if err != nil {
		return consumerCheck{}, err
	}
	check := consumerCheck{info: read.CachedInfo()}
	// A configuration that cannot be built is never written, so no consumer can be compared with it.
	if !written || buildErr != nil {
		return check, nil
	}
	n.mu.RLock()
	current := n.consumers[consumerName]
	n.mu.RUnlock()
	if current != held {
		return check, nil
	}
	check.compared = true
	check.differing = differingConsumerSettings(expected, check.info.Config)

	return check, nil
}

// cappedBatch returns how many messages a pull may ask for when its caller wants batchSize.
// The server refuses a pull that asks for more than the consumer's MaxRequestBatch,
// so the request is lowered to the limit this replayer creates its consumers with.
// Zero is JetStream's "no limit" and lowers nothing.
func (n *NATSReplayer) cappedBatch(batchSize int) int {
	if limit := n.config.MaxRequestBatch; limit > 0 {
		return min(batchSize, limit)
	}

	return batchSize
}

// startFetch sends one pull request for up to batchSize messages, in the form wait selects; see fetchReplayMessages.
// The caller calls the returned function once it has read the batch to its end.
func startFetch(
	ctx context.Context,
	consumer jetstream.Consumer,
	batchSize int,
	wait time.Duration,
) (jetstream.MessageBatch, context.CancelFunc, error) {
	if wait <= 0 {
		// The client reads the batch under this context, so it is released by the caller and not here.
		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msgs, err := consumer.Fetch(batchSize, jetstream.FetchContext(fetchCtx))

		return msgs, cancel, err
	}

	// Nothing can cancel this request once it is sent, so a caller that has already given up sends none.
	if err := ctx.Err(); err != nil {
		return nil, func() {}, err
	}
	msgs, err := consumer.Fetch(batchSize, jetstream.FetchMaxWait(wait))

	return msgs, func() {}, err
}

// fetchReplayMessages sends one pull request to consumer and returns the messages it delivers, decoded.
//
// wait selects the form of the request.
// Zero is the form of Dequeue and DequeueByPriority:
// the fetch lives under a one-second context, so it ends within a second and ends early when ctx does.
// A positive wait is the form a worker uses.
// The server holds the request for that long and then ends it,
// and the client reads until the server has said so, the batch is full,
// or nothing has reached it for natsFetchSilence past the wait.
// ctx cannot end such a fetch: it is only checked before the request is sent.
// When the client gave up with nothing at all, the fetch returns errSuspectedFetchStall.
func (n *NATSReplayer) fetchReplayMessages(
	ctx context.Context,
	cluster types.ClusterID,
	consumerName string,
	consumer jetstream.Consumer,
	batchSize int,
	wait time.Duration,
) ([]ReplayMessage, error) {
	// Dequeue, DequeueByPriority and the worker all fetch through here, so this is the one place a request is capped.
	batchSize = n.cappedBatch(batchSize)

	started := time.Now()
	msgs, release, err := startFetch(ctx, consumer, batchSize, wait)
	defer release()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jetstream.ErrNoMessages) {
			return nil, nil // No messages available
		}
		// Out-of-band consumer deletion (admin removed it, server reset,
		// stream recreated) leaves a stale entry in n.consumers that would
		// fail every subsequent fetch. Evict so the next call rebuilds.
		if isConsumerGoneErr(err) {
			n.invalidateConsumer(consumerName)
		}

		return nil, fmt.Errorf("helix: failed to fetch messages: %w", err)
	}

	maxDeliver := n.config.MaxDeliver
	result := make([]ReplayMessage, 0, batchSize)
	deliveries := 0
msgLoop:
	for msg := range msgs.Messages() {
		deliveries++

		// Extract delivery metadata
		meta, metaErr := msg.Metadata()
		var deliveryCount uint64 = 1
		var streamSeq uint64
		if metaErr == nil {
			deliveryCount = meta.NumDelivered
			streamSeq = meta.Sequence.Stream
		}

		var natsMsg natsReplayMessage
		if _, err := natsMsg.UnmarshalMsg(msg.Data()); err != nil {
			// Permanently corrupt — Term immediately; no retry will fix bad bytes.
			n.handleCorrupt(cluster, streamSeq, msg, err)

			continue
		}

		// A target no client can resolve is as unprocessable as bad bytes.
		if err := validateTargetCluster(types.ClusterID(natsMsg.TargetCluster)); err != nil {
			n.handleCorrupt(cluster, streamSeq, msg, err)

			continue
		}

		// Decode Args from msgp.Raw
		args, err := decodeArgs(natsMsg.Args)
		if err != nil {
			n.handleCorrupt(cluster, streamSeq, msg, err)

			continue
		}

		// Decode batch statements if this is a batch
		var batchStmts []types.BatchStatement
		if natsMsg.IsBatch {
			batchStmts = make([]types.BatchStatement, len(natsMsg.BatchStatements))
			for i, stmt := range natsMsg.BatchStatements {
				stmtArgs, err := decodeArgs(stmt.Args)
				if err != nil {
					n.handleCorrupt(cluster, streamSeq, msg, err)

					continue msgLoop
				}
				batchStmts[i] = types.BatchStatement{
					Query: stmt.Query,
					Args:  stmtArgs,
				}
			}
		}

		payload := types.ReplayPayload{
			TargetCluster:   types.ClusterID(natsMsg.TargetCluster),
			Query:           natsMsg.Query,
			Args:            args,
			Timestamp:       natsMsg.Timestamp,
			Priority:        types.PriorityLevel(natsMsg.Priority),
			IsBatch:         natsMsg.IsBatch,
			BatchType:       types.BatchType(natsMsg.BatchType),
			BatchStatements: batchStmts,
			NonIdempotent:   natsMsg.NonIdempotent,
		}
		payload.Consistency = consistencyFromWire(natsMsg.HasConsistency, natsMsg.Consistency)
		payload.SerialConsistency = consistencyFromWire(natsMsg.HasSerialConsistency, natsMsg.SerialConsistency)

		result = append(result, ReplayMessage{
			Payload:          payload,
			ackFunc:          n.settling(msg.Ack),
			nakFunc:          msg.Nak,
			nakWithDelayFunc: msg.NakWithDelay,
			inProgressFunc:   msg.InProgress,
			termFunc:         n.settling(msg.Term),
			DeliveryCount:    deliveryCount,
			MaxDeliver:       maxDeliver,
			StreamSequence:   streamSeq,
		})
	}

	// With no delivery the loop body never ran, so this is how long the client took to end the fetch,
	// and it holds no decoding and no callback.
	elapsed := time.Since(started)

	// Check for errors during iteration
	batchErr := msgs.Error()
	if batchErr != nil && !errors.Is(batchErr, jetstream.ErrNoMessages) {
		if isConsumerGoneErr(batchErr) {
			n.invalidateConsumer(consumerName)
		}

		return result, fmt.Errorf("helix: error during message fetch: %w", batchErr)
	}
	if wait > 0 && deliveries == 0 && batchErr == nil && elapsed >= wait+natsFetchSilence {
		return result, errSuspectedFetchStall
	}

	return result, nil
}

// isConsumerGoneErr reports whether err indicates the cached JetStream
// consumer reference is stale and must be rebuilt.
//
// jetstream.ErrConsumerNotFound is returned by management calls when the
// consumer was already missing at request time. jetstream.ErrConsumerDeleted
// is surfaced via MessageBatch.Error when a delete races with an in-flight
// pull. nats.ErrNoResponders surfaces in practice from consumer.Fetch when
// the durable consumer was deleted out of band — the subject the pull
// request targets has no subscriber. Treating ErrNoResponders as "evict
// and retry" is also safe under transient JetStream unreachability: the
// next call simply re-creates the consumer via CreateOrUpdateConsumer.
func isConsumerGoneErr(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, jetstream.ErrConsumerDeleted) ||
		errors.Is(err, nats.ErrNoResponders)
}

// invalidateConsumer removes a stale consumer entry from the cache so the
// next Dequeue/DequeueByPriority for that name re-creates it via
// CreateOrUpdateConsumer. Safe to call when the entry is already absent.
func (n *NATSReplayer) invalidateConsumer(consumerName string) {
	n.mu.Lock()
	delete(n.consumers, consumerName)
	n.mu.Unlock()
}

// avgArgEncodedSize is a rough per-argument capacity hint for encodeArgs'
// output buffer, covering common CQL argument encodings (short strings,
// numbers, UUID extensions) without inspecting each argument's concrete
// type. A per-type estimate (e.g. msgp.GuessSize) was benchmarked and
// rejected: msgp.GuessSize doesn't recognize UUID-like values (this
// package's UUID extension methods use a pointer receiver, and driver
// UUID types aren't msgp builtins) and falls back to a 512-byte default
// per UUID, and even a UUID-aware estimate doubles the per-argument
// type-switch cost paid again moments later by appendArg. A flat hint
// avoids both problems while still cutting reallocations for the common
// case.
const avgArgEncodedSize = 24

// encodeArgs encodes []any arguments to msgp.Raw.
//
// msgp doesn't directly support []any, so we use msgp's AppendIntf which
// handles interface{} values by encoding them according to their underlying type.
//
// Special handling is provided for UUID types ([16]byte arrays) which are
// encoded as MessagePack extensions to preserve their type through serialization.
//
// Encoding can call caller code, a marshal method of the argument's type,
// and it runs on goroutines the caller cannot guard,
// so a panic raised while an argument is encoded is recovered here
// and returned as types.ErrUnsupportedReplayArg with a nil result.
// The error names the argument's index and type and the type of the panic value;
// it never formats the panic value, because formatting it can run caller code that panics again.
//
// Parameters:
//   - args: Slice of arguments to encode
//
// Returns:
//   - msgp.Raw: Encoded arguments as raw MessagePack bytes
//   - error: Encoding error if any argument type is not supported or its encoding panics
func encodeArgs(args []any) (raw msgp.Raw, err error) {
	if len(args) == 0 {
		return nil, nil
	}

	i := 0
	defer func() {
		if r := recover(); r != nil {
			raw, err = nil, fmt.Errorf("%w: argument %d is %T: encoding panicked with a value of type %T",
				types.ErrUnsupportedReplayArg, i, args[i], r)
		}
	}()

	// Encode as a MessagePack array
	// Note: the queries typically have < 100 parameters, so overflow is not a concern
	// in practice, but we add a check for safety.
	if len(args) > int(^uint32(0)) {
		return nil, errors.New("helix: too many arguments to encode")
	}

	buf := make([]byte, 0, msgp.ArrayHeaderSize+len(args)*avgArgEncodedSize)
	//nolint:gosec // overflow checked above
	buf = msgp.AppendArrayHeader(buf, uint32(len(args)))

	// The loop assigns the outer i so the recover above names the argument that panicked.
	for i = range args {
		buf, err = appendArg(buf, args[i])
		if err != nil {
			return nil, fmt.Errorf("%w: argument %d is %T: %w", types.ErrUnsupportedReplayArg, i, args[i], err)
		}
	}

	return buf, nil
}

// appendArg encodes a single argument to the buffer.
//
// UUID-shaped values, big integers, decimals, IP addresses, and CQL
// durations travel as MessagePack extensions so they decode back to the
// value the driver expects. A nil byte slice is encoded as nil and an empty
// one as an empty binary, so a replayed empty blob stays an empty blob.
//
// A *time.Time is encoded as the time.Time it points to.
// Any other nil pointer is encoded as nil before any of its methods can be called,
// which is how both drivers bind it; a non-nil pointer is encoded as before.
// The nil check does not reach a nil pointer behind a non-nil pointer,
// which msgp walks itself; encodeArgs recovers a panic raised there.
func appendArg(buf []byte, arg any) ([]byte, error) {
	switch v := arg.(type) {
	case nil, bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64,
		float32, float64, time.Time:
		// The common scalars take msgp's own path without any reflection.
		return msgp.AppendIntf(buf, arg)
	case *time.Time:
		if v == nil {
			return msgp.AppendNil(buf), nil
		}

		return msgp.AppendTime(buf, *v), nil
	case *big.Int:
		if v == nil {
			return msgp.AppendNil(buf), nil
		}
		ext := &varintExt{}
		ext.value.Set(v)

		return msgp.AppendExtension(buf, ext)
	case *inf.Dec:
		if v == nil {
			return msgp.AppendNil(buf), nil
		}
		ext := &decimalExt{}
		ext.value.Set(v)

		return msgp.AppendExtension(buf, ext)
	case net.IP:
		if v == nil {
			return msgp.AppendNil(buf), nil
		}
		if canonicalIP(v) == nil {
			return buf, errInvalidInet
		}

		return msgp.AppendExtension(buf, &inetExt{value: v})
	case []byte:
		if v == nil {
			return msgp.AppendNil(buf), nil
		}

		return msgp.AppendBytes(buf, v), nil
	}

	if rv := reflect.ValueOf(arg); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return msgp.AppendNil(buf), nil
	}
	if uuid, ok := tryConvertToUUID(arg); ok {
		return msgp.AppendExtension(buf, &uuid)
	}
	if d, ok := durationFromValue(arg); ok {
		return msgp.AppendExtension(buf, &durationExt{value: d})
	}
	if out, ok, err := appendCollection(buf, arg); ok {
		return out, err
	}

	// Fall back to standard msgp encoding
	return msgp.AppendIntf(buf, arg)
}

// appendCollection encodes a slice, array, or string-keyed map element by
// element through appendArg, so an extension type nested in a collection
// is carried like a top-level one. A nil slice or map stays nil, which the
// driver binds as NULL. It reports false for any other kind of value.
func appendCollection(buf []byte, arg any) ([]byte, bool, error) {
	rv := reflect.ValueOf(arg)
	kind := rv.Kind()
	if kind == reflect.Slice || kind == reflect.Array {
		if kind == reflect.Slice && rv.IsNil() {
			return msgp.AppendNil(buf), true, nil
		}
		n := rv.Len()
		//nolint:gosec // an argument collection never approaches the header's range
		buf = msgp.AppendArrayHeader(buf, uint32(n))
		for i := range n {
			var err error
			buf, err = appendArg(buf, rv.Index(i).Interface())
			if err != nil {
				return buf, true, err
			}
		}

		return buf, true, nil
	}
	if kind != reflect.Map || rv.Type().Key().Kind() != reflect.String {
		return buf, false, nil
	}
	if rv.IsNil() {
		return msgp.AppendNil(buf), true, nil
	}
	//nolint:gosec // an argument collection never approaches the header's range
	buf = msgp.AppendMapHeader(buf, uint32(rv.Len()))
	// Keys are written in sorted order so the same map always encodes to
	// the same bytes, which the message id relies on; decoding does not
	// depend on key order.
	keys := rv.MapKeys()
	slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(a.String(), b.String()) })
	for _, key := range keys {
		buf = msgp.AppendString(buf, key.String())
		var err error
		buf, err = appendArg(buf, rv.MapIndex(key).Interface())
		if err != nil {
			return buf, true, err
		}
	}

	return buf, true, nil
}

// tryConvertToUUID attempts to convert an argument to a UUID extension.
// It handles gocql.UUID, google/uuid.UUID, and any other [16]byte array types.
func tryConvertToUUID(arg any) (UUID, bool) {
	switch v := arg.(type) {
	case [16]byte:
		// Direct [16]byte array
		return UUID(v), true
	case *[16]byte:
		// Pointer to [16]byte array
		if v != nil {
			return UUID(*v), true
		}
		return UUID{}, false
	case UUID:
		// Already our UUID type
		return v, true
	case *UUID:
		// Pointer to our UUID type
		if v != nil {
			return *v, true
		}
		return UUID{}, false
	default:
		// Optimization: Check for encoding.BinaryMarshaler (implemented by google/uuid)
		if bm, ok := arg.(encoding.BinaryMarshaler); ok {
			if data, err := bm.MarshalBinary(); err == nil && len(data) == 16 {
				var u UUID
				copy(u[:], data)
				return u, true
			}
		}

		// Fallback: Use reflection to handle named types that are underlying [16]byte
		// This covers gocql.UUID (which doesn't implement BinaryMarshaler) without importing it
		rv := reflect.ValueOf(arg)

		// Handle pointers by dereferencing
		if rv.Kind() == reflect.Pointer {
			if rv.IsNil() {
				return UUID{}, false
			}
			rv = rv.Elem()
		}

		// Check if it's an array of 16 bytes
		if rv.Kind() == reflect.Array && rv.Type().Len() == 16 && rv.Type().Elem().Kind() == reflect.Uint8 {
			// Create a new UUID and copy bytes
			var u UUID
			byteType := reflect.TypeFor[byte]()
			// We can't directly cast, so we copy
			// reflect.Copy requires both to be slices or arrays, but we can iterate
			// or use Unsafe, but iteration is safer and fast enough for 16 bytes
			for i := range 16 {
				converted, ok := rv.Index(i).Convert(byteType).Interface().(byte)
				if !ok {
					return UUID{}, false
				}
				u[i] = converted
			}

			return u, true
		}

		return UUID{}, false
	}
}

// decodeArgs decodes msgp.Raw back to []any arguments.
//
// Parameters:
//   - raw: Raw MessagePack bytes to decode
//
// Returns:
//   - []any: Decoded arguments
//   - error: Decoding error if the data is malformed
func decodeArgs(raw msgp.Raw) ([]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}

	// Read array header
	sz, buf, err := msgp.ReadArrayHeaderBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("helix: failed to read array header: %w", err)
	}

	args := make([]any, sz)
	for i := range sz {
		var val any
		val, buf, err = msgp.ReadIntfBytes(buf)
		if err != nil {
			return nil, fmt.Errorf("helix: failed to decode argument %d: %w", i, err)
		}

		args[i] = unwrapArg(val)
	}

	return args, nil
}

// unwrapArg turns a decoded MessagePack value into the value handed to the
// driver: extensions become their Go types, an empty binary stays an
// empty, non-nil byte slice, and collections are unwrapped element by
// element.
func unwrapArg(val any) any {
	switch v := val.(type) {
	case []any:
		for i, e := range v {
			v[i] = unwrapArg(e)
		}

		return v
	case map[string]any:
		for k, e := range v {
			v[k] = unwrapArg(e)
		}

		return v
	case *UUID:
		// []byte is universally accepted by CQL drivers for both UUID and
		// blob columns.
		return v.Bytes()
	case *varintExt:
		return &v.value
	case *decimalExt:
		return &v.value
	case *inetExt:
		return v.value
	case *durationExt:
		return v.value
	case []byte:
		if v == nil {
			return []byte{}
		}

		return v
	}

	return val
}

// ReplayMessage wraps a replay payload with acknowledgment functions.
type ReplayMessage struct {
	Payload          types.ReplayPayload
	ackFunc          func() error
	nakFunc          func() error
	nakWithDelayFunc func(time.Duration) error
	inProgressFunc   func() error
	termFunc         func() error

	// DeliveryCount is the number of times this message has been delivered.
	// Starts at 1 for the first delivery.
	DeliveryCount uint64

	// MaxDeliver is the replayer's [WithMaxDeliver] value,
	// the delivery limit its consumers carry while no [RetryWhileRetained] worker has been built on it.
	// While that limit is in force, a message whose DeliveryCount has reached MaxDeliver is not delivered again.
	// Once such a worker has been built, the replayer writes its consumers with unlimited deliveries,
	// and the worker's MaxAttempts bounds dead-letter attempts instead;
	// MaxDeliver still carries the configured value, on a message from a manual Dequeue or DequeueByPriority as well.
	MaxDeliver int

	// StreamSequence is the message's sequence number in the stream.
	// It identifies the message across redeliveries.
	StreamSequence uint64
}

// Ack acknowledges successful processing of the message.
//
// It returns once the acknowledgement is handed to the client's publish path, which may buffer it.
// The server does not confirm it, so a nil error does not show that the server applied it.
//
// Returns:
//   - error: Error if the acknowledgement could not be sent
func (m *ReplayMessage) Ack() error {
	if m.ackFunc != nil {
		return m.ackFunc()
	}

	return nil
}

// Nak negatively acknowledges the message for redelivery.
//
// Returns:
//   - error: Error if negative acknowledgment fails
func (m *ReplayMessage) Nak() error {
	if m.nakFunc != nil {
		return m.nakFunc()
	}

	return nil
}

// NakWithDelay negatively acknowledges the message and asks the server to
// redeliver it no sooner than delay from now.
//
// Parameters:
//   - delay: Minimum time before redelivery
//
// Returns:
//   - error: Error if negative acknowledgment fails
func (m *ReplayMessage) NakWithDelay(delay time.Duration) error {
	if m.nakWithDelayFunc != nil {
		return m.nakWithDelayFunc(delay)
	}

	return nil
}

// InProgress tells the server the message is still being processed,
// resetting its AckWait timer so a long batch is not redelivered mid-flight.
//
// Returns:
//   - error: Error if the notification fails
func (m *ReplayMessage) InProgress() error {
	if m.inProgressFunc != nil {
		return m.inProgressFunc()
	}

	return nil
}

// Term asks the server to stop delivering the message.
//
// Use this when you want to permanently stop processing a message,
// regardless of remaining delivery attempts.
// A [Worker] sends it when it gives up on a message.
//
// It returns once the request is handed to the client's publish path, which may buffer it.
// The server does not confirm it: a request that never arrives leaves the message in the stream,
// to be delivered again if the consumer's delivery limit allows another delivery.
//
// Returns:
//   - error: Error if the request could not be sent
func (m *ReplayMessage) Term() error {
	if m.termFunc != nil {
		return m.termFunc()
	}

	return nil
}

// Pending returns the number of pending messages in the stream.
//
// Pending is for driving replay processing directly, without a [Worker].
// Pair it with [NATSReplayer.Dequeue] to size a manual batch.
// It reports a whole-stream count and creates no consumer of its own, so it
// has no consumer-name collision to worry about — see [NATSReplayer.Dequeue]
// for the collision that method has with a running [Worker].
//
// The replayer reads the stream's state one call at a time.
// Pending returns when ctx ends, also while it waits for another call that is reading that state.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - int: Number of pending messages
//   - error: Error if unable to get stream info, or if the stream's message
//     count overflows the platform int width (only possible on 32-bit
//     builds with a very large stream)
func (n *NATSReplayer) Pending(ctx context.Context) (int, error) {
	if n.closed.Load() {
		return 0, types.ErrSessionClosed
	}

	info, err := n.streamInfo(ctx)
	if err != nil {
		return 0, err
	}

	return msgsToInt(info.State.Msgs)
}

// streamInfo fetches the stream's state under infoMu, because the handle
// writes its cached info without locking.
// A caller that has to wait for another call's read stops waiting when ctx ends,
// so a worker's depth read and eviction poll, whose context Stop cancels, do not hold Stop behind a manual Pending.
func (n *NATSReplayer) streamInfo(ctx context.Context, opts ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	if n.stream == nil {
		return nil, errNATSReplayerNotInitialized
	}
	if err := n.infoMu.lock(ctx); err != nil {
		return nil, fmt.Errorf("helix: failed to get stream info: %w", err)
	}
	defer n.infoMu.unlock()
	info, err := n.stream.Info(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("helix: failed to get stream info: %w", err)
	}

	return info, nil
}

// lock takes the lock, waiting until it is free or ctx ends.
// A free lock is taken whatever the state of ctx,
// so a caller whose context has ended still reads through the client and gets the client's error, as with a plain mutex.
// A caller that had to wait does not keep the lock if ctx has ended by the time it gets it.
//
// Returns:
//   - error: ctx.Err() when ctx ended while the caller waited for another caller to release the lock;
//     the lock is then not held
func (l *streamInfoLock) lock(ctx context.Context) error {
	l.once.Do(func() { l.held = make(chan struct{}, 1) })
	// Try first: a select over both cases below picks at random when the lock is free and ctx has ended.
	select {
	case l.held <- struct{}{}:
		return nil
	default:
	}
	select {
	case l.held <- struct{}{}:
		// The send can win while ctx.Done is ready too, when the lock frees as ctx ends.
		if err := ctx.Err(); err != nil {
			<-l.held

			return err
		}

		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unlock releases a lock that lock returned nil for.
func (l *streamInfoLock) unlock() {
	<-l.held
}

// msgsToInt converts a JetStream stream's uint64 message count to a
// platform int, returning an error instead of a fabricated sentinel value
// when the count overflows the local int width (only reachable on 32-bit
// builds with a very large stream, or when Msgs exceeds math.MaxInt64).
func msgsToInt(msgs uint64) (int, error) {
	if msgs > math.MaxInt {
		return 0, fmt.Errorf("helix: pending count %d overflows platform int", msgs)
	}

	return int(msgs), nil
}

// handleCorrupt sends a Term for a message that cannot be decoded and invokes the
// OnCorruptMessage callback if configured.
//
// Corrupt messages are terminated immediately rather than Nak'd:
// since the payload bytes are irrecoverably malformed,
// no number of redeliveries would allow the message to be processed successfully.
// Calling Term() asks the server to remove the message from the queue without waiting for MaxDeliver exhaustion.
// The observer and the callback run whether or not the Term could be sent.
func (n *NATSReplayer) handleCorrupt(cluster types.ClusterID, streamSeq uint64, msg jetstream.Msg, err error) {
	termErr := n.settling(msg.Term)()
	if observe := n.corrupt.Load(); observe != nil {
		(*observe)(cluster, streamSeq, err, termErr)
	}
	if termErr != nil {
		err = errors.Join(err, fmt.Errorf("helix: failed to terminate corrupt replay message: %w", termErr))
	}
	if n.config.OnCorruptMessage != nil {
		n.config.OnCorruptMessage(err)
	}
}

// settling wraps an acknowledgement or a Term so one that was sent, the call having returned nil,
// is counted as a settlement for the eviction watch, whether or not it reaches the server.
func (n *NATSReplayer) settling(settle func() error) func() error {
	return func() error {
		err := settle()
		if err == nil {
			n.settled.Add(1)
		}

		return err
	}
}

// corruptObserver receives a delivery that failed to decode:
// the consumer's cluster, the stream sequence, the decode error, and the Term error if the Term could not be sent.
type corruptObserver func(cluster types.ClusterID, streamSeq uint64, decodeErr, termErr error)

// setCorruptObserver installs the worker's observer; a later worker
// replaces an earlier one.
func (n *NATSReplayer) setCorruptObserver(fn corruptObserver) {
	n.corrupt.Store(&fn)
}

// Close closes the replayer.
//
// Note: This does NOT close the NATS connection - that is the caller's responsibility.
func (n *NATSReplayer) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.closed.Store(true)
	// Drop cached consumer references; the durable consumers themselves
	// remain on the server and are owned by the caller's NATS connection.
	n.consumers = nil
	// We don't close the NATS connection - caller owns it

	return nil
}

// StreamName returns the JetStream stream name.
//
// Returns:
//   - string: The stream name
func (n *NATSReplayer) StreamName() string {
	return n.config.StreamName
}

// Config returns a copy of the effective replayer configuration.
//
// For a replayer built with [WithBindExistingStream],
// MaxAge, MaxMsgs, MaxBytes, Replicas, DiscardPolicy and DuplicateWindow are the stream's own values,
// as the server reported them when the replayer was built:
// -1 for no message or byte limit,
// and for a duplicate window left at zero the one the server chose, two minutes unless MaxAge or the account's limit is shorter.
// They are read once and do not follow later changes to the stream.
//
// Returns:
//   - NATSReplayerConfig: The configuration after defaults and options
func (n *NATSReplayer) Config() NATSReplayerConfig {
	return n.config
}

// PendingByCluster returns the number of messages for one cluster that have
// not yet been replayed successfully: not yet delivered, delivered but not
// acknowledged, and waiting for redelivery, across both priority levels.
//
// The count is read from the stream rather than from this replayer's
// consumers, so a freshly started process sees the durable backlog before
// any worker has fetched from it.
//
// The replayer reads the stream's state one call at a time.
// PendingByCluster returns when ctx ends, also while it waits for another call that is reading that state.
//
// Parameters:
//   - ctx: Context for cancellation
//   - cluster: The target cluster to count
//
// Returns:
//   - int: Outstanding messages for that cluster
//   - error: [types.ErrInvalidCluster] for a cluster other than A or B, or
//     an error if stream info cannot be fetched
func (n *NATSReplayer) PendingByCluster(ctx context.Context, cluster types.ClusterID) (int, error) {
	depth, _, err := n.clusterDepth(ctx, cluster)

	return depth, err
}

// clusterDepth is PendingByCluster that also returns the reply the count was read from.
// The subject filter narrows only the per-subject counts;
// the reply's first sequence and configuration are those of the whole stream.
//
// Returns:
//   - int: Outstanding messages for that cluster
//   - *jetstream.StreamInfo: The reply, as the server sent it; nil when the read failed
//   - error: As PendingByCluster
func (n *NATSReplayer) clusterDepth(ctx context.Context, cluster types.ClusterID) (int, *jetstream.StreamInfo, error) {
	if err := validateTargetCluster(cluster); err != nil {
		return 0, nil, err
	}
	if n.closed.Load() {
		return 0, nil, types.ErrSessionClosed
	}

	// The stream is a work queue: a message stays under its subject until
	// it is acknowledged, so the per-subject counts are the outstanding
	// backlog whether or not the consumers exist yet.
	filter := n.config.SubjectPrefix + ".*." + string(cluster)
	info, err := n.streamInfo(ctx, jetstream.WithSubjectFilter(filter))
	if err != nil {
		return 0, nil, err
	}

	// A bound stream can hold other subjects of the same shape, so only the two replay subjects are counted.
	_, high := n.workerConsumer(cluster, types.PriorityHigh)
	_, low := n.workerConsumer(cluster, types.PriorityLow)
	depth, err := msgsToInt(info.State.Subjects[high] + info.State.Subjects[low])

	return depth, info, err
}

// enableRetainedDelivery makes every consumer this replayer writes from now on allow unlimited deliveries
// and use backoff as its redelivery schedule for unacknowledged messages.
// It also drops the cached consumer handles,
// so a consumer the replayer created earlier is written again at the next fetch from it
// and does not keep the delivery limit or the schedule it was created with.
// A worker running RetryWhileRetained calls it when it is built without a validation error,
// whether or not it is ever started.
// A replayer whose first worker ran RetryBounded refuses such a worker before this point,
// so its consumers keep the finite delivery limit that worker counts on.
func (n *NATSReplayer) enableRetainedDelivery(backoff []time.Duration) {
	n.mu.Lock()
	n.redeliveryBackoff = backoff
	// After Close the cache is nil, and clearing it leaves it nil.
	clear(n.consumers)
	n.mu.Unlock()
}

// claimRetryPolicy fixes p as the retry policy of every worker built on this replayer, if none is fixed yet,
// and returns nil when p is the policy fixed.
// It returns an option error on WithRetryPolicy when the other policy is:
// the two policies want different delivery limits on the consumers this replayer writes.
// Both worker constructors call it last, once every other check has passed,
// so a worker refused for another reason fixes nothing.
func (n *NATSReplayer) claimRetryPolicy(p ReplayRetryPolicy) error {
	// other names the policy that is not p: the one in force whenever p is refused.
	want, other := int32(1), "RetryWhileRetained"
	if p == RetryWhileRetained {
		want, other = 2, "RetryBounded"
	}
	if n.retryPolicy.CompareAndSwap(0, want) || n.retryPolicy.Load() == want {
		return nil
	}

	return newOptionError(natsWorkerComponent, "WithRetryPolicy",
		"must be "+other+", the retry policy fixed by the first worker built on this replayer")
}

// workerConsumer returns the name of the durable consumer a worker uses for one priority level of one cluster,
// and the subject that consumer is filtered on.
func (n *NATSReplayer) workerConsumer(cluster types.ClusterID, priority types.PriorityLevel) (name, filterSubject string) {
	priorityStr := "low"
	if priority == types.PriorityHigh {
		priorityStr = "high"
	}

	return workerConsumerName(priorityStr, cluster), n.config.SubjectPrefix + "." + priorityStr + "." + string(cluster)
}

// workerConsumerName is the durable consumer a worker uses for one
// priority level of one cluster.
func workerConsumerName(priority string, cluster types.ClusterID) string {
	return "helix-worker-" + priority + "-" + string(cluster)
}
