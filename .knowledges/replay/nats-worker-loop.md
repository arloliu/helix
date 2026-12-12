---
type: Mechanic
title: NATS worker loop
description: How a NATS worker's cluster goroutine asks the server for messages, where the size of each pull request is decided, what keeps a fetched batch from being redelivered while the worker holds it, what runs beside the fetch loop, and how the loop sees Stop.
tags: [replay, nats, worker, fetch, batch-size, lease, in-progress, ack-wait, housekeeping, depth-gauge, stop]
status: draft
generated: {by: "claude/fable-5.2", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: replay/nats_worker.go, digest: sha256:cc41f631931128f4, revision: 9416532}
  - {resource: replay/nats.go, digest: sha256:758f81c4229819a8, revision: 9416532}
  - {resource: replay/worker.go, digest: sha256:cbf8784e7748a541, revision: 9416532}
  - {resource: replay/validation.go, digest: sha256:04bb4d5ed1d72820, revision: 9416532}
---

# What it does

Answers: how a NATS worker's cluster goroutine asks the server for messages,
what decides the size of each pull request, what runs beside the fetch loop, and how the loop sees `Stop`.
The Godoc of `WithBatchSize` and `WithMaxRequestBatch` gives the rule a caller sees,
that no pull asks for more than the replayer's limit.
It does not say where the cap is applied, which value it reads,
or how the two worker constructors come to treat a larger batch size differently.
`docs/replay-system.md` ("Monitor Replay Queue Depth") says the depth is read once a second on its own schedule;
it does not say which goroutine reads it, who ends that goroutine, or what `Stop` waits for.
The Godoc of `WithAckWait` says a worker keeps what it holds marked in progress and what that does not cover.
It does not say why a message is released before its settle is published, why the set is keyed by stream sequence,
or why the loop that marks is stopped by `start` and not by `Stop`.

# How it works

`Worker.Start` runs `natsBackend.start` once per cluster.
Every pass of that loop calls `dequeueWithPriority`, which makes at most two pulls,
one on the cluster's high-priority durable and one on its low-priority durable, in the order the priority settings give.
Each pull is a `DequeueByPriority` call that is handed the worker's `BatchSize` unchanged.

The size of the request is decided in one place, `fetchReplayMessages`,
which `Dequeue` and `DequeueByPriority`, and through the latter the worker, all end in.
It passes the requested size through `cappedBatch` before it calls the consumer's `Fetch`.
`cappedBatch` lowers a request to the replayer's `MaxRequestBatch` when that is positive.
The value is the replayer's local configuration, the one `getOrCreateConsumer` creates its consumers with.
It is not read back from the consumer, so a limit another process wrote to the shared durable is not seen.
A limit of zero lowers nothing.
`NewNATSReplayer` refuses zero, so that arm is reached only by a replayer built as a struct literal,
which is how the tests build a replayer around fake consumers.

The worker's `BatchSize` is never rewritten.
`validateNATSBatchSize` asks `cappedBatch` at construction whether the batch size would be lowered:
`NewNATSWorkerChecked` joins its error into the validation error and returns no worker,
and `NewNATSWorker` logs the same error as one warning and keeps the worker,
because the cap already gives it a usable request size.
The warning is not part of the worker's startup error, so `Start` succeeds.
Both constructors check the configuration after the options have been applied to the defaults,
so the default batch size of 100 is checked like any other.

**The lease.**
The backend holds one `natsLease` per cluster, created by the worker constructor.
A lease is a set of held messages behind one mutex, keyed by stream sequence;
an entry is the in-progress call of the latest delivery handed over for that sequence.
When a pass returns messages, `start` calls `handOver` before `processMessages`.
The hand-over adds every message, marks each one in progress once,
and replaces the message's acknowledge, NAK, delayed-NAK and terminate functions with ones that call `release` first.
`ackMessage`, `nakMessage`, `termMessage` and `nakTail` settle through those functions,
so every settle path releases before it publishes.
`start` also launches `keepLease` for its cluster, which calls `sweep` on every tick of `leaseInterval`:
a third of `AckWait`, never under 10ms, with an unset `AckWait` read as the default.
A sweep marks every held message and holds the mutex from its first mark to its last.
Nothing else marks: `processMessages` and `holdWhileGated` send no in-progress call under either retry policy.

Why the release comes before the publish:
the server applies a mark to any message still in its pending list, by stream sequence alone,
and a delayed NAK leaves the message there with its deadline moved to the delay.
A mark that arrived after it would replace the delay with a full `AckWait`.
The release takes the mutex the sweep holds, so a sweep in progress ends first and a later one no longer sees the sequence,
and the settle is then published on the same connection as the marks.
Why the key is the stream sequence: one fetch can carry a message twice when it expires while the fetch is open,
and the server treats both deliveries as one message, so settling either must stop the marks through the other.
The second delivery then runs without cover.
A sequence that is settled and fetched again is held again; the lease remembers nothing about a released sequence.
A message whose metadata could not be read has sequence zero and is never held.

Coverage starts at the hand-over and not at delivery.
The rest of the fetch, the decoding of the batch and every `OnCorruptMessage` callback run before it,
and the server's deadline runs from delivery, so `AckWait` has to cover that window; nothing in the worker bounds it.
The constructor logs one warning when the replayer's `AckWait` is set and under `recommendedWorkerAckWait`, 2s.
Coverage ends inside the message's own settle call.
The classifier, the failure metrics call and the dead-letter count therefore run on a message that is still marked,
and `OnError` and the log line after the settle do not.

The lease loop is stopped by a signal of its own, which `start` gives through the function `startLease` returned,
after the fetch loop has returned and so after `nakTail` has released the tail.
`Stop` does not end it: while a tail is being NAK'd message by message, the messages still waiting stay marked.
Marks that fail are collected by the hand-over or the sweep and logged by `logFailedMarks` after the mutex is released,
as one Debug line with their number, so a logger that blocks delays the next sweep and never a settle.
A backend built without a lease for a cluster, which only tests do, skips the hand-over and the loop for it.
Messages returned by the exported `Dequeue` and `DequeueByPriority` never pass through `start` and are not held.

**The housekeeping loop.**
`start` launches one more goroutine per cluster, `housekeep`, under the stop context it creates,
and joins it before it returns: one deferred function cancels the context first and waits second.
`housekeep` runs `housekeepingPass` once when it starts and once on every tick of `depthRefreshInterval`.
Before each pass it checks the stop channel and the context,
so a tick that was already waiting when `Stop` arrived starts nothing.
A pass is a list of steps, each under its own deadline.
It has one step, `reportDepth` under five seconds, which sets the queue depth gauge when the read succeeds.
The fetch loop reads no depth itself.
A closed gate, a fetched batch held in `holdWhileGated` and a slow attempt keep the fetch loop away for an unbounded time;
they do not delay the housekeeping loop.

The ticks of both background loops come from `ticker`: a `time.Ticker`, or what the `loopTicks` test seam returns.
The seam is a function of the loop's name (a `natsLoop` value), the cluster and the interval,
and returns the tick channel and a release function the loop defers.
Production leaves it nil.
It is separate from `backoffWait`, which every poll wait and the eviction watch go through.

**How the loop sees `Stop`.**
The stop context comes from `stopContext`, which cancels on a goroutine of its own when the stop channel closes.
For a short time after the channel has closed the context can still look live.
The fetch loop therefore asks `stopping`, which reads the stop channel itself,
at the top of each pass and before it logs a fetch that failed, and the housekeeping loop asks it before each pass.

# Invariants

- Every goroutine `start` launches is joined before `start` returns,
  so `Worker.Stop` returning means no housekeeping read and no sweep is in flight.
- A message is released from its lease before its settle is published, on every settle path, whether or not the publish succeeds.
- No sweep marks a message after its release has returned.
- A lease is empty when `start` returns.
- The lease loop does nothing but mark: no read from the server, and no logging while it holds the mutex.
- `leaseInterval` is positive for every `AckWait`; a ticker panics on an interval that is not.
- No housekeeping pass starts after the stop channel has closed or the stop context has ended.
- The depth gauge is set only by a read that succeeds.
- A fetch that fails after the stop channel has closed is not logged as a dequeue failure.
- No pull request leaves `fetchReplayMessages` asking for more than a positive local `MaxRequestBatch`.
- The cap is applied in `fetchReplayMessages` only; no constructor clamps `BatchSize`.
- `validateNATSBatchSize` and the cap share `cappedBatch`, so the rule for a limit of zero is stated once.
- `validateNATSBatchSize` makes no network call and returns nil for a nil replayer.

# Failure modes

- A durable whose `MaxRequestBatch` another process lowered below this worker's capped request:
  the server refuses every pull,
  the loop logs "failed to dequeue replay messages" at Error once per pass and waits `PollInterval`,
  and nothing is fetched until the durable carries a large enough limit again.
  Nothing in this package detects the difference.

- An `AckWait` shorter than the window before the hand-over:
  a message is redelivered while the worker still holds it, is attempted twice, and under `RetryBounded` has spent a delivery.
- An `AckWait` under 30ms: the 10ms floor spaces the marks further apart than a third of `AckWait`.
- A consumer whose `AckWait` another process shortened to a third of this worker's value or less:
  the marks arrive too late and held messages are redelivered.
- Marks that do not reach the server for a whole `AckWait`, as while the connection is down or the process is stalled:
  the held messages are redelivered.
- A settle whose publish fails has still released its message,
  so it is not marked again and is redelivered once its deadline passes.
- A mark that blocks on a stalled socket holds the lease mutex, and a settle of that cluster waits for it;
  the settle's own publish would wait on the same connection.

- A depth read that does not end with its context holds `start`, and with it `Worker.Stop`, until it returns.
  The read waits for the replayer's stream-info mutex without watching its context,
  so a manual `Pending` call that holds the mutex under a context of its own is one way to get there.
- A pass slower than the interval delays the next one and the ticks in between are dropped,
  so the gauge is then older than a second.
- A failed read logs "failed to read replay backlog depth" at Debug and leaves the gauge at its last value;
  the read at start is an attempt, not a guaranteed first value.

# Where to look

- request cap: `replay/nats.go` → `(*NATSReplayer).cappedBatch`, `(*NATSReplayer).fetchReplayMessages`
- consumer limit at creation: `replay/nats.go` → `(*NATSReplayer).getOrCreateConsumer`
- construction check: `replay/validation.go` → `validateNATSBatchSize`
- reject and warn: `replay/nats_worker.go` → `NewNATSWorkerChecked`, `NewNATSWorker`
- the pulls of one pass: `replay/nats_worker.go` → `(*natsBackend).start`, `(*natsBackend).dequeueWithPriority`
- lease: `replay/nats_worker.go` → `natsLease`, `(*natsLease).handOver`, `(*natsLease).sweep`, `(*natsLease).release`,
  `leaseInterval`
- hand-over and lease loop: `replay/nats_worker.go` → `(*natsBackend).handOver`, `(*natsBackend).startLease`,
  `(*natsBackend).keepLease`, `(*natsBackend).logFailedMarks`
- lease creation and the `AckWait` warning: `replay/nats_worker.go` → `newNATSWorkerWithConfig`, `recommendedWorkerAckWait`
- gate hold: `replay/nats_worker.go` → `(*natsBackend).holdWhileGated`
- housekeeping loop and its join: `replay/nats_worker.go` → `(*natsBackend).start`, `(*natsBackend).housekeep`,
  `(*natsBackend).housekeepingPass`, `(*natsBackend).reportDepth`
- tick seam: `replay/nats_worker.go` → `(*natsBackend).ticker`, `natsLoop`, `natsHousekeepingLoop`, `natsLeaseLoop`
- stop check: `replay/nats_worker.go` → `(*natsBackend).stopping`; `replay/worker.go` → `stopContext`
- stream-info mutex: `replay/nats.go` → `(*NATSReplayer).streamInfo`, `(*NATSReplayer).PendingByCluster`
