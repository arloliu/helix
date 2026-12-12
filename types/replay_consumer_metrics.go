package types

// ReplayConsumerMetrics is an OPTIONAL interface that [MetricsCollector] implementations may satisfy to receive the state of the durable consumers a NATS replay worker fetches from.
//
// The worker type-asserts on this interface and silently no-ops if the configured collector does not implement it.
// By-hand [MetricsCollector] implementations stay source-compatible and may opt in by adding the methods below.
// A collector receives none of the four gauges until it implements all eight methods.
// Bundled collectors (e.g. contrib/metrics/vm) implement this interface directly.
//
// A worker has one consumer per cluster and priority, and every process on the stream shares it.
// The worker reads each consumer when it starts and then on a schedule of 30 seconds, later when a read is slow,
// and reports what that read returned.
// The gauges of one read are set by separate calls,
// and a scrape already in progress can still export a series that was cleared after it began.
// The read needs permission to request consumer info on the stream.
// A read that fails is logged at Debug and clears the consumer's four gauges,
// so an absent series does not mean a healthy consumer.
//
// Each gauge has a Set method and a Clear method.
// Set carries what the worker's latest read produced.
// Clear means the worker has no current value:
// the collector must stop exporting the series, not export a number for it.
// The worker calls Clear when the read failed, when the consumer does not exist, and when the worker stops.
//
// Gauge semantics:
//   - SetReplayConsumerAckPending ([prefix]_replay_consumer_ack_pending{cluster,priority}):
//     messages the consumer has delivered that no process has acknowledged yet.
//   - SetReplayConsumerMaxAckPending ([prefix]_replay_consumer_max_ack_pending{cluster,priority}):
//     the consumer's limit on that count as the server holds it.
//     It is the value of the process that wrote the consumer last, which can differ from this process's own setting.
//     A value that is not positive means the server applies no limit.
//   - SetReplayConsumerUndelivered ([prefix]_replay_consumer_undelivered{cluster,priority}):
//     messages waiting for the consumer that it has not delivered to any process yet.
//     A count above the largest int is reported as the largest int,
//     so a value at that limit is a floor and not an exact count.
//   - SetReplayConsumerConfigMismatch ([prefix]_replay_consumer_config_mismatch{cluster,priority}):
//     how many of the consumer settings a worker depends on
//     (MaxDeliver, BackOff, MaxAckPending, MaxRequestBatch, AckWait)
//     differ on the server from this process's configuration, 0 to 5.
//     The series is also cleared whenever nothing was compared:
//     while this process has not written its own configuration to the consumer,
//     and after it stops holding the consumer it wrote, until it writes again.
//
// Every process on the stream reports the same consumer.
// The pending count, the limit and the undelivered count therefore carry the same number from each process,
// read at different moments: aggregate any of them across processes with max, never with sum.
// A consumer is at its pending limit with messages waiting when, in the series of one process,
// the limit is positive, the pending count is at or over the limit, and the undelivered count is above zero.
// Evaluate that within one process and aggregate the result;
// the maxima of different series can come from different processes.
// The mismatch count is relative to the reporting process,
// so two processes can report different numbers for one consumer.
//
// The series carry no label for the worker,
// so two NATS workers that report to one collector write the same series.
// On one replayer they read the same consumers, and a stopped worker's Clear lasts until the other's next read.
// On replayers of different streams each read overwrites the other's values.
// Give each such worker its own collector, or let only one of them report these gauges.
type ReplayConsumerMetrics interface {
	// SetReplayConsumerAckPending sets the consumer's count of delivered, unacknowledged messages.
	SetReplayConsumerAckPending(cluster ClusterID, priority PriorityLevel, pending int)

	// ClearReplayConsumerAckPending removes the pending-count series for the consumer.
	// The worker can call it before any Set and more than once; it must not create the series.
	ClearReplayConsumerAckPending(cluster ClusterID, priority PriorityLevel)

	// SetReplayConsumerMaxAckPending sets the consumer's server-held MaxAckPending.
	SetReplayConsumerMaxAckPending(cluster ClusterID, priority PriorityLevel, limit int)

	// ClearReplayConsumerMaxAckPending removes the limit series for the consumer.
	// The worker can call it before any Set and more than once; it must not create the series.
	ClearReplayConsumerMaxAckPending(cluster ClusterID, priority PriorityLevel)

	// SetReplayConsumerUndelivered sets the consumer's count of messages it has not delivered yet.
	SetReplayConsumerUndelivered(cluster ClusterID, priority PriorityLevel, undelivered int)

	// ClearReplayConsumerUndelivered removes the undelivered-count series for the consumer.
	// The worker can call it before any Set and more than once; it must not create the series.
	ClearReplayConsumerUndelivered(cluster ClusterID, priority PriorityLevel)

	// SetReplayConsumerConfigMismatch sets the number of consumer settings that differ from this process's configuration.
	SetReplayConsumerConfigMismatch(cluster ClusterID, priority PriorityLevel, fields int)

	// ClearReplayConsumerConfigMismatch removes the mismatch series for the consumer.
	// The worker can call it before any Set and more than once; it must not create the series.
	ClearReplayConsumerConfigMismatch(cluster ClusterID, priority PriorityLevel)
}
