package replay

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/arloliu/helix/types"
)

// TestNATSReplayer_DequeueLeavesOtherSubjectsOfABoundStream pins that Dequeue on a bound stream
// whose subjects also hold messages that are not replay messages, here "p.audit.A",
// neither reports such a message as corrupt nor removes it from the stream,
// and still returns the replay messages of both priorities.
// It also pins that PendingByCluster, which the worker's depth read shares, does not count that message:
// counting it kept the depth above zero after every replay message was settled,
// so the worker's oldest-age gauge was never reset.
func TestNATSReplayer_DequeueLeavesOtherSubjectsOfABoundStream(t *testing.T) {
	js := startNATSForTest(t)
	_, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:      "admin",
		Subjects:  []string{"p.>"},
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.FileStorage,
	})
	require.NoError(t, err)
	publishRawBytes(t, js, "p.audit.A", []byte("an audit record, not a replay message"))

	var corrupt []error
	r := newTestReplayer(t, js, "admin", "p", WithBindExistingStream(),
		WithOnCorruptMessage(func(err error) { corrupt = append(corrupt, err) }))
	high := numberedPayload(types.ClusterA, 1)
	low := numberedPayload(types.ClusterA, 2)
	low.Priority = types.PriorityLow
	require.NoError(t, r.Enqueue(t.Context(), high))
	require.NoError(t, r.Enqueue(t.Context(), low))
	pending, err := r.PendingByCluster(t.Context(), types.ClusterA)
	require.NoError(t, err)
	require.Equal(t, 2, pending, "both priorities, and not the audit record")

	msgs, err := r.Dequeue(t.Context(), types.ClusterA, 10)

	require.NoError(t, err)
	require.Len(t, msgs, 2)
	priorities := []types.PriorityLevel{msgs[0].Payload.Priority, msgs[1].Payload.Priority}
	require.ElementsMatch(t, []types.PriorityLevel{types.PriorityHigh, types.PriorityLow}, priorities)
	for _, msg := range msgs {
		require.NoError(t, msg.Ack())
	}
	require.Empty(t, corrupt)
	// Acks are fire-and-forget and the count lives on the server, so wait for both to land.
	// A Term of the audit record would have been sent before them on the same connection,
	// so once both have landed the count no longer moves.
	require.Eventually(t, func() bool { return streamMsgs(t, js, "admin") <= 1 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, uint64(1), streamMsgs(t, js, "admin"), "only the audit record should remain")
	pending, err = r.PendingByCluster(t.Context(), types.ClusterA)
	require.NoError(t, err)
	require.Zero(t, pending, "the audit record is not replay backlog")
}

// TestNATSReplayer_DequeueRewritesAnEarlierWildcardConsumer pins that Dequeue
// rewrites a durable consumer an earlier release created with the filter "{prefix}.*.{cluster}"
// to filter exactly the two replay subjects of the cluster.
func TestNATSReplayer_DequeueRewritesAnEarlierWildcardConsumer(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "managed", "m")
	consumerName := "helix-worker-" + string(types.ClusterA)
	_, err := r.stream.CreateOrUpdateConsumer(t.Context(), jetstream.ConsumerConfig{
		Name:          consumerName,
		Durable:       consumerName,
		FilterSubject: "m.*." + string(types.ClusterA),
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		MaxDeliver:    r.config.MaxDeliver,
	})
	require.NoError(t, err)
	require.NoError(t, r.Enqueue(t.Context(), numberedPayload(types.ClusterA, 1)))

	msgs, err := r.Dequeue(t.Context(), types.ClusterA, 10)

	require.NoError(t, err)
	require.Len(t, msgs, 1)
	consumer, err := r.stream.Consumer(t.Context(), consumerName)
	require.NoError(t, err)
	cfg := consumer.CachedInfo().Config
	require.Empty(t, cfg.FilterSubject)
	require.ElementsMatch(t, []string{"m.high.A", "m.low.A"}, cfg.FilterSubjects)
}

// TestNATSReplayer_DequeueIsRefusedBesideAPriorityConsumer pins the documented collision:
// once DequeueByPriority has created a consumer for a cluster,
// the server refuses the consumer Dequeue would create for the same cluster.
func TestNATSReplayer_DequeueIsRefusedBesideAPriorityConsumer(t *testing.T) {
	js := startNATSForTest(t)
	r := newTestReplayer(t, js, "collide", "c")
	_, err := r.DequeueByPriority(t.Context(), types.ClusterA, types.PriorityHigh, 1)
	require.NoError(t, err)

	_, err = r.Dequeue(t.Context(), types.ClusterA, 1)

	require.ErrorContains(t, err, "filtered consumer not unique")
}
