package types

// ReplayStreamMetrics is an OPTIONAL interface that [MetricsCollector] implementations may satisfy
// to receive the NATS replay worker's stream-level signals:
// deliveries it could not decode, Terms it could not send,
// and an estimate of the messages the stream removed without the worker's acknowledgement.
// A Term or an acknowledgement counts as sent once the client call returns nil;
// the server does not confirm it.
//
// The worker type-asserts on this interface and silently no-ops if the
// configured collector does not implement it.
// By-hand [MetricsCollector] implementations stay source-compatible and
// may opt in by adding the methods below.
// Bundled collectors (e.g. contrib/metrics/vm) implement this interface
// directly.
//
// Counter semantics:
//   - IncReplayCorrupt ([prefix]_replay_corrupt_total{cluster}): a
//     delivery did not decode (bad bytes, an unknown target cluster, or
//     undecodable arguments), and a Term was sent for it or could not be;
//     cluster is the consumer's cluster, which is known even when the payload is not.
//     It counts deliveries: a message whose Term does not take effect is delivered again
//     while the consumer's delivery limit allows it, and is then counted again.
//   - IncReplayTermFailed ([prefix]_replay_term_failed_total{cluster}): a
//     Term could not be sent, so a message the worker gave up on may be
//     delivered again.
//     A Term that was sent and never reached the server is not counted.
//   - AddReplayEvicted ([prefix]_replay_evicted_total): an estimate of the messages the stream
//     removed without an acknowledgement from this process, as counted by
//     the worker's opt-in eviction watch; the stream does not say which
//     cluster they targeted.
//     It can be high, when another process settled messages,
//     and low, when an acknowledgement or a Term this process sent never reached the server.
type ReplayStreamMetrics interface {
	// IncReplayCorrupt is called for each delivery that failed to decode.
	IncReplayCorrupt(cluster ClusterID)

	// IncReplayTermFailed is called for each Term the worker could not send.
	IncReplayTermFailed(cluster ClusterID)

	// AddReplayEvicted adds n (always > 0) messages the stream removed
	// without this process acknowledging them.
	AddReplayEvicted(n int)
}
