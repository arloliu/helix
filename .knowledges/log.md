# Log

## 2026-08-05
* **Creation**: [Replay outcome classification](/root/replay-outcome-classification.md) documents normal dual-write result handling below the public contract.

## 2026-09-13
* **Update**: [Observation hub](/root/observation-hub.md) adds the two entry points it omitted (`deferredWriteLeg`, `probe`), why the entry points do not share one clock, when a holder may be nil, and that the failover gate is a constructor argument.

## 2026-09-17
* **Update**: [Observation hub](/root/observation-hub.md) documents the new `readStatementErr` kind —
  `readFailed` and `iterClosed` now gate on `isReadError()` for the metric and `isHealthSignal()` for everything else,
  so a rejected statement counts a read error without touching stats, the failover policy, or the read strategy.
  Cited `read_path.go` as a source (it was already an uncited pointer target) and backfilled digest/revision for all four sources.

## 2026-09-18
* **Update**: [Observation hub](/root/observation-hub.md) refreshes the `read_path.go` digest;
  the later edits to that file are comments and the routing the entry already describes, so the prose is unchanged.
* **Update**: [Replay outcome classification](/root/replay-outcome-classification.md) rewritten against `write_path.go`;
  it still cited `cql_client.go` and `enqueueReplayIfNeeded`, which no longer exist.
  Now covers the leg kinds, `AckMode` and `NoSynchronousAckError`, deferred background legs,
  a draining leg classified as draining even when the strategy returned it as async,
  and the both-draining return counting each leg in `write_total` and `write_skipped`.
  Status drops to draft pending an independent verification.

## 2026-09-24
* **Creation**: [Client lifecycle order](/root/client-lifecycle-order.md) records the start sequence, the constructor error unwind, and how both relate to the shutdown order Close documents.
* **Update**: [Client lifecycle order](/root/client-lifecycle-order.md) a replay worker start failure now joins the topology watcher instead of only cancelling it.
* **Update**: [Cluster gate](/replay/cluster-gate.md) sources gain digests so the freshness pass sees the entry.
  A verify pass corrected the bounded requeue path, the `holdWhileGated` timing, how a nil `LatchReporter` reads, and which callers consult a cluster's gate.
* **Update**: [Circuit breaker probe reservation](/policy/circuit-breaker-probe-reservation.md) sources gain digests, and `policy/latency_circuit_breaker.go` is now cited.
  A verify pass corrected when a probe is abandoned: a retired session abandons it as well as Close.
* **Update**: [Observation hub](/root/observation-hub.md) now cites `write_path.go` and the other files its pointers name.
  A verify pass corrected the dual-write leg's holder and clock, the iterator-close and write-leg recording rules, and added the bounded first page and retired holders.

## 2026-11-14
* **Update**: [Observation hub](/root/observation-hub.md) adds the invariant that a `Query.ScanVerified` callback's verdict is read after its leg was reported as a success,
  so a rejected row is never an observation.

## 2026-11-15
* **Creation**: [Not-found folding](/root/not-found-folding.md) records the sites that produce a single-row read's not-found and which of them return `ErrNotFoundUnconfirmed`.

## 2026-12-11
* **Creation**: [Replay argument encoding](/replay/argument-encoding.md) records the order of checks in `appendArg`, the nil-pointer check before any caller method, the `*time.Time` case, and the recover in `encodeArgs`.
* **Update**: [Replay argument encoding](/replay/argument-encoding.md) adds the batch statement limit, checked at admission before any argument is encoded and at decode by the file-level msgp limit directive.

## 2026-12-12
* **Update**: [Client lifecycle order](/root/client-lifecycle-order.md) adds the failure mode that `Close` closes the sessions as soon as its own `ReplayWorker.Stop` returns,
  so it relies on a `Stop` that finds another stop in progress waiting for it; `replay/worker.go` is now cited.
* **Update**: [Observation hub](/root/observation-hub.md), [Replay argument encoding](/replay/argument-encoding.md) and [Cluster gate](/replay/cluster-gate.md) refresh digests only;
  the edits to `session_lifecycle.go`, `replay/nats.go` and `replay/worker.go` are doc comments and the worker's `Start` and `Stop`, which those entries do not describe.
* **Update**: [Cluster gate](/replay/cluster-gate.md) records how the retained scheduler handles a parked item that falls due:
  `reparked` keeps it on the scheduler goroutine and reuses a closed answer per cluster for one `PollInterval`,
  and `runRetained` checks for shutdown on every pass.
  The reopening invariant now states a due time, the scheduler joins the list of gate callers,
  and the `replay/memory_worker.go` and `replay/memory.go` digests are refreshed for priority-configuration changes the entry does not describe.
* **Update**: [Client lifecycle order](/root/client-lifecycle-order.md) refreshes the `replay/worker.go` digest; the edit is a doc comment.
* **Update**: [Cluster gate](/replay/cluster-gate.md) follows the rename of the client's gate to the exported `(*CQLClient).ReplayAllowed`,
  and records that a caller can now put it on a worker the client does not build, directly or through a pointer stored after construction,
  and that it has no closed-client check.
* **Update**: [Client lifecycle order](/root/client-lifecycle-order.md) and [Observation hub](/root/observation-hub.md) refresh the `wiring.go` digest;
  the edit renames the replay gate method and adds doc comments, neither of which those entries describe.
* **Creation**: [NATS worker loop](/replay/nats-worker-loop.md) records where the size of a pull request is decided:
  `fetchReplayMessages` caps it at the replayer's local `MaxRequestBatch`,
  and each worker constructor treats a batch size above that limit in its own way.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) adds the housekeeping loop, which reads the depth off the fetch loop,
  its join inside `start`, the tick seam, and why the loop reads the stop channel and not the stop context.
* **Update**: [Cluster gate](/replay/cluster-gate.md) refreshes the `replay/nats_worker.go` digest only;
  the hold loop it describes is unchanged, and the depth read that moved was not part of the entry.
* **Update**: [Replay argument encoding](/replay/argument-encoding.md), [Cluster gate](/replay/cluster-gate.md) and [Client lifecycle order](/root/client-lifecycle-order.md) refresh digests only;
  the edits to the files they cite add the pull request cap, its construction check and doc comments,
  which those entries do not describe.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) adds the lease:
  the per-cluster set of held messages keyed by stream sequence, the hand-over and the sweep every third of `AckWait`,
  the release before every settle publish, the window before the hand-over that nothing covers,
  and why `start` and not `Stop` ends the lease loop.
* **Update**: [Cluster gate](/replay/cluster-gate.md) no longer says the gate hold refreshes its batch
  or polls at a fraction of `AckWait`:
  `holdWhileGated` polls the gate every `PollInterval` and sends nothing, and the lease keeps the held batch in progress.
* **Update**: [Replay argument encoding](/replay/argument-encoding.md) refreshes the `replay/nats.go` digest only;
  the edit rewrites the `AckWait` doc comments, which that entry does not describe.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) adds the two forms of a fetch:
  the worker's pull asks the server to hold the request for 250ms and cannot be cancelled,
  why that form was taken over a shorter context and over a fetch that does not wait,
  the stop check before each pull, what `Stop` waits for, the suspected-stall rule,
  and the delayed NAK of a bounded retry.
* **Update**: [Cluster gate](/replay/cluster-gate.md), [Replay argument encoding](/replay/argument-encoding.md),
  [Client lifecycle order](/root/client-lifecycle-order.md) and [Observation hub](/root/observation-hub.md) refresh digests only;
  the edits to the files they cite are the fetch wait, the bounded retry delay and doc comments, which those entries do not describe.
* **Update**: [Cluster gate](/replay/cluster-gate.md), [NATS worker loop](/replay/nats-worker-loop.md)
  and [Client lifecycle order](/root/client-lifecycle-order.md) refresh the `replay/worker.go` digest only;
  the edit is to `SetMetrics` and to how the optional metrics interfaces are resolved,
  which those entries do not describe.
* **Creation**: [NATS consumers](/replay/nats-consumers.md) records what the replayer's lock covers and what it does not:
  the closed flag is an atomic value outside it,
  a consumer creation holds the write lock across its round-trip to the server,
  every fetch, `Close`, cache invalidation and the retained-delivery hook wait behind it,
  `Enqueue`, `Pending` and `PendingByCluster` do not, and the creation reads the flag again under the write lock.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) and [Replay argument encoding](/replay/argument-encoding.md)
  refresh the `replay/nats.go` digest only;
  the edit is the closed flag and where it is read, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) adds what a consumer write carries and when it happens:
  `consumerConfig` builds a complete configuration from the replayer's local state,
  a replayer writes a durable only on a cache miss,
  and building a `RetryWhileRetained` worker now empties the cache,
  so a consumer created earlier is written again at the next fetch from it,
  with unlimited deliveries and the schedule of the worker built last.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) points at `consumerConfig` for the consumer's request limit,
  and refreshes the `replay/nats.go` and `replay/validation.go` digests.
  [Replay argument encoding](/replay/argument-encoding.md) refreshes the same two digests only;
  the edit is the consumer configuration and the retained-delivery hook, which that entry does not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) adds the consumer check a NATS worker runs:
  the four things `checkConsumer` does for one durable, why a cached handle is the condition for comparing,
  why the read does not go through that handle, and that the check sends consumer-info requests and nothing else.
  It also records what the check never sees, and what a denied consumer-info permission costs each check.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) gives the housekeeping pass its second step:
  the consumer check, due on the pass at start and then when `consumerCheckInterval` has passed on the clock
  since the check before it began, with the clock read after the depth read.
  [Cluster gate](/replay/cluster-gate.md), [Replay argument encoding](/replay/argument-encoding.md)
  and [Client lifecycle order](/root/client-lifecycle-order.md) refresh the digests of
  `replay/nats.go`, `replay/nats_worker.go` and `replay/worker.go` only;
  the edit is the consumer check and Godoc on the options, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) adds the four consumer gauges:
  that `reportConsumer` makes one call, a set or a clear, for each gauge of each durable on every check,
  the table of which result sets and which clears, that the values are the server's and not this replayer's settings,
  and why a stopping worker withdraws its gauges only after the housekeeping goroutine has returned.
  It newly cites `replay/worker.go`, for the accessor that resolves the collector, and `types/replay_consumer_metrics.go`.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) adds the third thing the deferred function in `start` does,
  the withdrawal of the cluster's consumer gauges after the join, and that the consumer check reports to those gauges.
  [Cluster gate](/replay/cluster-gate.md), [Replay argument encoding](/replay/argument-encoding.md)
  and [Client lifecycle order](/root/client-lifecycle-order.md) refresh the digests of
  `replay/nats.go`, `replay/nats_worker.go` and `replay/worker.go` only;
  the edit is the consumer gauges, which those entries do not describe.
* **Creation**: [Series created on first use](/contrib/metrics/vm/first-use-series.md) records
  which series the VictoriaMetrics collector registers at a recorder's first call,
  how a replay consumer gauge is registered together with its value so no scrape exports it at zero first,
  and that those four are the only series the collector removes.
* **Creation**: [NATS poison budget](/replay/nats-poison-budget.md) records the per-sequence dead-letter count of a NATS worker:
  one map per worker shared by both cluster goroutines and the eviction watch,
  released on a sent `Term`, on a successful replay, and below the stream's first sequence on each successful depth read of either cluster,
  and what that release does to a delivery still held.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) adds that the depth step of the housekeeping pass also releases dead-letter counts.
  [NATS consumers](/replay/nats-consumers.md), [Cluster gate](/replay/cluster-gate.md), [Replay argument encoding](/replay/argument-encoding.md)
  and [Client lifecycle order](/root/client-lifecycle-order.md) refresh the digests of
  `replay/nats.go`, `replay/nats_worker.go` and `replay/worker.go` only;
  the edit is the release on the depth read and its Godoc, which those entries do not describe.
* **Update**: [NATS poison budget](/replay/nats-poison-budget.md) adds the failure mode of a `Term` whose client call returned nil and that never reached the server:
  the redelivery starts a new count and is reported a second time.
  [NATS consumers](/replay/nats-consumers.md), [NATS worker loop](/replay/nats-worker-loop.md), [Cluster gate](/replay/cluster-gate.md),
  [Replay argument encoding](/replay/argument-encoding.md) and [Client lifecycle order](/root/client-lifecycle-order.md)
  refresh the digests of `replay/nats.go`, `replay/nats_worker.go` and `replay/worker.go` only,
  and [Series created on first use](/contrib/metrics/vm/first-use-series.md) that of `contrib/metrics/vm/vm.go`;
  the edits are doc comments on what a sent `Ack` or `Term` and a reported drop mean, and the text of the corrupt-message log line, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) adds the at-limit log:
  the consumer check hands every durable it read, compared or not, to `reportPendingLimit` with the three values the gauges were set from,
  and nothing for a durable it did not read;
  the per-durable boolean lives in a map `housekeep` keeps beside `checkDue`, so each cluster goroutine owns its own,
  and a failed read, a missing durable or a skipped check leaves it as it was.
  [NATS worker loop](/replay/nats-worker-loop.md) adds that the check logs a consumer coming to or leaving its pending limit,
  and where that state is kept.
  [NATS poison budget](/replay/nats-poison-budget.md) and [Cluster gate](/replay/cluster-gate.md)
  refresh the digest of `replay/nats_worker.go` only; the edit is the at-limit log, which those entries do not describe.
* **Update**: [Cluster gate](/replay/cluster-gate.md), [NATS consumers](/replay/nats-consumers.md), [NATS worker loop](/replay/nats-worker-loop.md)
  and [Client lifecycle order](/root/client-lifecycle-order.md) refresh the `replay/worker.go` digest,
  and [Series created on first use](/contrib/metrics/vm/first-use-series.md) that of `contrib/metrics/vm/vm.go`;
  the edits are doc comments, which those entries do not describe.
* **Update**: every entry that cites `replay/nats.go`, `replay/worker.go` or `types/replay_consumer_metrics.go` refreshes that digest only;
  the edits are doc comments on the consumer check, the consumer gauges, `Worker.Start`, `Worker.Stop` and `ReplayMessage.Term`, which those entries do not describe.
* **Update**: every entry that cites `replay/worker.go` refreshes that digest only;
  the edit is the doc comment of `Worker.MetricsConfigured`, which those entries do not describe.
* **Update**: [Replay argument encoding](/replay/argument-encoding.md) names the error a batch above the statement limit is refused with,
  `types.ErrReplayBatchTooLarge`, and refreshes the `replay/validation.go` digest.
  [NATS worker loop](/replay/nats-worker-loop.md) refreshes the `replay/validation.go` digest
  and [Not-found folding](/root/not-found-folding.md) that of `types/types.go`;
  those entries do not describe the batch limit.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) records that the depth read is the only reset of the oldest-age gauge,
  at a depth of zero, where the fetch loop reset it on every empty fetch and gated pass;
  the gauge now has two writers, and it holds its last value while nothing is taken.
* **Update**: [NATS consumers](/replay/nats-consumers.md) records that a `NewNATSWorker` that keeps an error for `Start`
  installs neither the redelivery schedule nor the corrupt-message observer,
  and that `Enqueue` and the exported dequeue methods refuse a replayer with no stream after the closed flag,
  the dequeue methods then a batch below 1, before the cache is read.
  [NATS worker loop](/replay/nats-worker-loop.md) adds that both worker constructors refuse a replayer with no stream
  and that a test replayer built as a struct literal needs a fake stream to go through them or the exported dequeue methods.
  Every other entry that cites `replay/nats.go`, `replay/nats_worker.go`, `replay/worker.go` or `replay/validation.go` refreshes that digest only;
  the edits are those checks and the guard on `Worker.SetClusterNames`, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) adds the retry-policy claim:
  the first NATS worker built on a replayer fixes its retry policy in `retryPolicy`, by one compare-and-swap,
  both constructors claim it last, once every other check has passed,
  and a worker of the other policy is refused with an option error on `WithRetryPolicy`
  before it installs the corrupt-message observer or the redelivery schedule;
  nothing resets the policy, and manual dequeue claims nothing.
  [NATS worker loop](/replay/nats-worker-loop.md) records why a `RetryBounded` worker still counts a drop whose `Term` was lost:
  its replayer refuses a `RetryWhileRetained` worker, so only a worker on another replayer can lift the limit.
  Every other entry that cites `replay/nats.go`, `replay/nats_worker.go`, `replay/worker.go` or `mirror_dispatch.go`
  refreshes that digest only;
  the edits are the claim and doc comments, which those entries do not describe.

## 2026-12-13
* **Creation**: [NATS stream ownership](/replay/nats-stream-ownership.md) records what `NewNATSReplayer` sends in managed and in bound mode,
  the checks a bound stream must pass, the settings a bound replayer copies once from the lookup,
  the expected-stream header on a bound publish, and the state and lock of a worker's later check.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) adds that the depth read checks a bound stream again,
  only after a read that succeeds.
  Every other entry that cites `replay/nats.go`, `replay/nats_worker.go`, `replay/validation.go` or `wiring.go` refreshes that digest only;
  the edits are the bound mode, the depth read returning the stream info it read, and the wording of the stream warnings for a bound replayer,
  which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) records that `redeliverySchedule` doubles through `doubleWithin`,
  which takes the limit once doubling would pass it, so no step wraps negative,
  with the invariant that every step is positive, non-decreasing and within the limit;
  and that on replayers of different streams two workers on one collector alternate every consumer series,
  a pair a client sets up by default through `buildMirrorReplayWorker` and `autoInjectMetricsAndLogger`,
  which the entry now cites with `mirror_dispatch.go` and `wiring.go`.
  [NATS worker loop](/replay/nats-worker-loop.md) records that `calculateBackoff` doubles through the same helper,
  so a delay no longer wraps negative into a NAK with no delay.
  Every other entry that cites `replay/nats_worker.go` or `replay/worker.go` refreshes that digest only;
  the edits are those two loops, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) records that a caller waiting for `infoMu` stops when its context ends, without reading the stream or keeping the lock,
  that one finding it free takes it whatever its context, and that one `stream.Info` still runs at a time.
  [NATS worker loop](/replay/nats-worker-loop.md) records that a depth read's wait for that lock ends with its context,
  so a manual `Pending` that holds the lock does not hold `Worker.Stop`.
  [NATS poison budget](/replay/nats-poison-budget.md), [NATS stream ownership](/replay/nats-stream-ownership.md)
  and [Replay argument encoding](/replay/argument-encoding.md) refresh the `replay/nats.go` digest only;
  the edits are the lock and the Godoc of `Pending` and `PendingByCluster`, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) records that a manual `Dequeue` writes its consumer with two filter subjects,
  the cluster's high and low ones, as `FilterSubjects`, and every other consumer keeps one `FilterSubject`.
  [NATS worker loop](/replay/nats-worker-loop.md), [NATS poison budget](/replay/nats-poison-budget.md),
  [NATS stream ownership](/replay/nats-stream-ownership.md) and [Replay argument encoding](/replay/argument-encoding.md)
  refresh the `replay/nats.go` digest only; the edit is `Dequeue`'s filter, which those entries do not describe.
* **Update**: [Not-found folding](/root/not-found-folding.md) records that the failover site keeps a session's own not-found in the chain,
  wrapped together with `ErrNotFoundUnconfirmed`, and turns only the bare sentinel into the marker itself.
  [Observation hub](/root/observation-hub.md) refreshes the `read_path.go` digest only.
  [NATS consumers](/replay/nats-consumers.md), [NATS worker loop](/replay/nats-worker-loop.md), [Cluster gate](/replay/cluster-gate.md)
  and [Client lifecycle order](/root/client-lifecycle-order.md) refresh the `replay/worker.go` digest only;
  the edit is `Worker.SetMetrics` taking the lifecycle lock, which those entries do not describe.
* **Update**: [NATS consumers](/replay/nats-consumers.md) records that the cache holds each consumer handle in an entry kept by pointer,
  and that the consumer check compares those entries, never the handles, whose comparison panics for a type that cannot be compared.
  [NATS worker loop](/replay/nats-worker-loop.md), [NATS poison budget](/replay/nats-poison-budget.md),
  [NATS stream ownership](/replay/nats-stream-ownership.md) and [Replay argument encoding](/replay/argument-encoding.md)
  refresh the `replay/nats.go` digest only.
  [NATS stream ownership](/replay/nats-stream-ownership.md), [Cluster gate](/replay/cluster-gate.md),
  [Client lifecycle order](/root/client-lifecycle-order.md), [Observation hub](/root/observation-hub.md)
  and [NATS consumers](/replay/nats-consumers.md) refresh the `wiring.go` digest only;
  the edit is the `ReplayAllowed` Godoc example, which those entries do not describe.
* **Update**: [Observation hub](/root/observation-hub.md) records that an iterator whose first page failed over still reports the alternative's own error to `iterClosed`,
  and that only the error the caller gets pairs it with the leg that failed over.
  [Not-found folding](/root/not-found-folding.md) refreshes the `types/types.go` digest only;
  the edit is the `DualClusterError` Godoc's read sentence, which that entry does not describe.

## 2026-12-14

* **Update**: [Argument encoding](/replay/argument-encoding.md) refreshes the `replay/nats_message.go` digest only;
  the edit is the `go:generate` line, which now runs msgp by version instead of through a separate modfile.
* **Update**: [NATS worker loop](/replay/nats-worker-loop.md) records that the depth read counts only the cluster's high and low priority subjects,
  so another subject of a bound stream with the same shape no longer holds the depth, and with it the oldest-age gauge, above zero.
  [NATS poison budget](/replay/nats-poison-budget.md), [Argument encoding](/replay/argument-encoding.md),
  [NATS stream ownership](/replay/nats-stream-ownership.md) and [NATS consumers](/replay/nats-consumers.md)
  refresh the `replay/nats.go` digest only.
