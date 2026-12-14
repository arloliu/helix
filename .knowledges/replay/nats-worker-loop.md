---
type: Mechanic
title: NATS worker loop
description: How a NATS worker's cluster goroutine asks the server for messages, how long each pull request is held and what ends it, where its size is decided, what keeps a fetched batch from being redelivered while the worker holds it, what runs beside the fetch loop and on which schedule, and how the loop sees Stop.
tags: [replay, nats, worker, fetch, fetch-wait, suspected-stall, batch-size, lease, in-progress, ack-wait, housekeeping, depth-gauge, consumer-check, stop]
status: draft
generated: {by: "claude/opus-5.5", at: 2026-12-13T00:00:00Z}
sources:
  - {resource: replay/nats_worker.go, digest: sha256:cea1f8f235f6bec3, revision: 06386a0}
  - {resource: replay/nats.go, digest: sha256:1bbc86aa25899ccd, revision: 348105a}
  - {resource: replay/worker.go, digest: sha256:c0f364f3158241d1, revision: 7e95ea5}
  - {resource: replay/validation.go, digest: sha256:c187cd7d5d6ad39d, revision: 2075478}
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
The Godoc of `Worker.Stop` says a NATS worker waits for a fetch in flight.
It does not say why the worker's fetch cannot be cancelled, what ends one, or what the suspected-stall error is decided from.

# How it works

`Worker.Start` runs `natsBackend.start` once per cluster.
Every pass of that loop calls `dequeueWithPriority`, which makes at most two pulls,
one on the cluster's high-priority durable and one on its low-priority durable, in the order the priority settings give.
Each pull goes through `pull`, which returns `context.Canceled` without sending anything when the stop channel is closed,
and otherwise calls `dequeueWithWait` with the worker's `BatchSize` unchanged and a wait of `natsFetchWait`, 250ms.

**The two forms of a fetch.**
`fetchReplayMessages` takes that wait, and `startFetch` sends the request in the form it selects.
Zero is the form of the exported `Dequeue` and `DequeueByPriority`:
`FetchContext` under a one-second context, which makes the client ask the server for an expiry of 90% of the time left,
stop reading when the context ends, and end early when the caller's context does.
A positive wait is `Fetch` with `FetchMaxWait`: the server holds a request it cannot fill for the wait and then ends it with a status,
and the client reads until that status, a full batch, or `natsFetchSilence` (one second) past the wait in which nothing reached it.
Every delivery the client receives starts that silence again.
Nothing can cancel a request in this form.
`startFetch` therefore checks the context once, before it sends, and the receive loop reads the batch to its end whatever the context does.

Why the worker uses the second form and not a shorter context:
under a context the client stops reading at its own deadline while the server's expiry is 90% of it,
so the room for the reply shrinks with the deadline, to 25ms at 250ms,
and a delivery that reaches the client after it has stopped reading is lost to the worker until its deadline passes.
With `FetchMaxWait` the client waits a second past the expiry it asked for.
Why not a fetch that does not wait: it ends on a status, a full batch, or a second in which no message arrived,
and it cannot be cancelled either.
At a consumer at `MaxAckPending` whose slots free one at a time, each delivery starts that second again:
with ten slots freeing 400ms apart one such fetch stayed open for 5.0s, and its first message was executed only then.

A fetch in the second form returns `errSuspectedFetchStall` when it ends with no delivery and no error from the batch,
`natsFetchWait` plus `natsFetchSilence` or more after it began:
the client gave up without the server's status ever arriving.
`deliveries` counts every message the client handed over, decoded or not,
so a corrupt message that was terminated in the fetch does not make it a stall.
The loop treats the error like any other fetch error: one Error line, then `PollInterval`.
No metric counts it.

The size of the request is decided in one place, `fetchReplayMessages`,
which `Dequeue`, `DequeueByPriority` and the worker's `pull` all end in.
It passes the requested size through `cappedBatch` before it calls the consumer's `Fetch`.
`cappedBatch` lowers a request to the replayer's `MaxRequestBatch` when that is positive.
The value is the replayer's local configuration, the one `consumerConfig` writes to its consumers.
It is not read back from the consumer, so a limit another process wrote to the shared durable is not seen.
A limit of zero lowers nothing.
`NewNATSReplayer` refuses zero, so that arm is reached only by a replayer built as a struct literal,
which is how the tests build a replayer around fake consumers.
Such a replayer has no stream unless the test gives it a fake one,
and the exported dequeue methods and both worker constructors refuse a replayer without a stream,
so a test that goes through them sets one.

The worker's `BatchSize` is never rewritten.
`validateNATSBatchSize` asks `cappedBatch` at construction whether the batch size would be lowered:
`NewNATSWorkerChecked` joins its error into the validation error and returns no worker,
and `NewNATSWorker` logs the same error as one warning and keeps the worker,
because the cap already gives it a usable request size.
The warning is not part of the worker's startup error, so `Start` succeeds.
Both constructors check the configuration after the options have been applied to the defaults,
so the default batch size of 100 is checked like any other.
Both also refuse a replayer with no stream, one `NewNATSReplayer` did not build:
`NewNATSWorkerChecked` with an option error on `replayer` from `validateNATSReplayerBuilt`,
`NewNATSWorker` with `errNATSReplayerNotInitialized` joined into the error `Start` returns.
The worker's `pull` does not check the stream itself, so this is what keeps a worker from fetching through a nil one.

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
Third, the same function withdraws the cluster's consumer gauges, once no check can report after it
([NATS consumers](/replay/nats-consumers.md) says why the order matters).
`housekeep` runs `housekeepingPass` once when it starts and once on every tick of `depthRefreshInterval`.
Before each pass it checks the stop channel and the context,
so a tick that was already waiting when `Stop` arrived starts nothing.
A pass is a list of steps, each read under its own deadline.
It has two.
`reportDepth` runs on every pass, under five seconds, and sets the queue depth gauge when the read succeeds;
the depth is the stream's count of the cluster's high and low priority subjects only (`clusterDepth`),
so another subject of a bound stream with the same `{prefix}.*.{cluster}` shape is not counted;
a depth of zero also resets the cluster's oldest-age gauge, which nothing else resets:
the fetch loop sets that gauge when it takes a message and leaves it alone on an empty fetch and on a gated pass.
The same read then releases the dead-letter counts below the stream's first sequence
([NATS poison budget](/replay/nats-poison-budget.md)),
and, for a bound replayer only, checks the stream configuration its reply carries again and logs a change in the result
([NATS stream ownership](/replay/nats-stream-ownership.md)).
`checkConsumers` runs on the pass at start and then on the first pass that finds `consumerCheckInterval` elapsed on the clock
since the check before it began;
it reads the cluster's two consumers, each under five seconds, reports what it read to the consumer gauges,
logs the settings that differ from this process's own, and logs a consumer that comes to or leaves its pending limit
([NATS consumers](/replay/nats-consumers.md) says which consumers it compares, and where the at-limit state lives:
a map `housekeep` keeps beside the time the next check is due).
The clock is `time.Now`, or the `now` test seam, and is read after the depth read.
A pass that runs a check keeps the cluster's next depth read waiting for those two reads.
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
at the top of each pass, before each pull and before it logs a fetch that failed, and the housekeeping loop asks it before each pass.
The stop cancels a depth read, a consumer read and an attempt in flight; it does not end a fetch in flight.
`start` returns only after that fetch has ended, so `Worker.Stop` waits for at most one fetch per cluster:
the one in flight, or one that had passed the check in `pull` just before the stop.
Whatever that fetch delivered is NAK'd by `nakTail` like any other unprocessed tail.

**Bounded retries.**
Under `RetryBounded` a failed delivery that is not the last is settled with a delayed NAK of
`calculateBackoff(deliveryCount, RetryDelay, MaxRetryDelay)`, the schedule `settleRetained` uses.
`calculateBackoff` doubles `RetryDelay` once per earlier delivery through `doubleWithin`,
which takes `MaxRetryDelay` itself once doubling would pass it, comparing before it doubles,
so a `MaxRetryDelay` near the largest duration does not wrap the delay negative,
which `nakMessage` would send as a NAK with no delay.
The last delivery is terminated, which is what frees its place in the consumer's pending count.
The drop is recorded on that delivery whether or not the `Term` arrives:
the worker's own replayer refuses a `RetryWhileRetained` worker once a `RetryBounded` one is built
(see [NATS consumers](/replay/nats-consumers.md)), so its consumers keep the limit,
unless a `RetryWhileRetained` worker on another replayer of the stream, in this process or another,
has written them with unlimited deliveries.

# Invariants

- Every goroutine `start` launches is joined before `start` returns,
  so `Worker.Stop` returning means no housekeeping read and no sweep is in flight.
- A message is released from its lease before its settle is published, on every settle path, whether or not the publish succeeds.
- No sweep marks a message after its release has returned.
- A lease is empty when `start` returns.
- The lease loop does nothing but mark: no read from the server, and no logging while it holds the mutex.
- `leaseInterval` is positive for every `AckWait`; a ticker panics on an interval that is not.
- No housekeeping pass starts after the stop channel has closed or the stop context has ended.
- No pull request is sent once `pull` has seen the stop channel closed, and none in the worker's form under a context that has ended.
- A fetch that was sent is read to its end; nothing the client received is dropped because the worker is stopping.
- `errSuspectedFetchStall` is returned only for the worker's form, and only when nothing at all was delivered.
- The exported `Dequeue` and `DequeueByPriority` keep the one-second form; only `pull` passes a wait.
- The depth gauge is set, the age gauge is reset, dead-letter counts are released, and a bound stream is checked again,
  only by a read that succeeds.
- A fetch that fails after the stop channel has closed is not logged as a dequeue failure.
- No pull request leaves `fetchReplayMessages` asking for more than a positive local `MaxRequestBatch`.
- The cap is applied in `fetchReplayMessages` only; no constructor clamps `BatchSize`.
- `validateNATSBatchSize` and the cap share `cappedBatch`, so the rule for a limit of zero is stated once.
- `validateNATSBatchSize` makes no network call and returns nil for a nil replayer.
- For a positive `RetryDelay` no larger than `MaxRetryDelay`, `calculateBackoff` returns a positive delay,
  at most `MaxRetryDelay`, and never a smaller one for a later attempt.

# Failure modes

- A durable whose `MaxRequestBatch` another process lowered below this worker's capped request:
  the server refuses every pull,
  the loop logs "failed to dequeue replay messages" at Error once per pass and waits `PollInterval`,
  and nothing is fetched until the durable carries a large enough limit again.
  Nothing in this package detects the difference.

- A server that does not answer: each fetch ends after `natsFetchWait` plus `natsFetchSilence`,
  the loop logs "failed to dequeue replay messages" at Error with the suspected-stall text and waits `PollInterval`.
  `Worker.Stop` called during such a fetch waits out the rest of it.
- Replies that are only late: a server whose status reaches the client after the silence has run out produces the same error,
  and a delivery that reaches the client after it has given up is lost to the worker.
  The server has counted that delivery, so under `RetryBounded` it has spent one.
  The message is delivered again while it is still retained and its delivery budget allows another delivery,
  once the deadline the server applies to it has passed, and it is received again only when a later pull asks for it.
- A stall that begins after a delivery is not reported: the fetch returns the messages it has, with no error.
- A failing bounded message keeps its place in the consumer's `MaxAckPending` through its delays,
  so `MaxAckPending` failing messages hold back everything behind them until their last delivery is terminated.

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

- A depth read holds `start`, and with it `Worker.Stop`, until it returns; it relies on its context to end.
  Its wait for the replayer's stream-info lock ends with that context,
  so a manual `Pending` that holds the lock under a context of its own does not hold `Stop`.
- A pass slower than the interval delays the next one and the ticks in between are dropped,
  so the gauge is then older than a second.
- A failed read logs "failed to read replay backlog depth" at Debug and leaves the gauge at its last value;
  the read at start is an attempt, not a guaranteed first value.
- The age gauge has two writers, the fetch loop and the housekeeping loop of the same cluster.
  A zero from a depth read can land after the age of a message published and taken since the reply was built;
  the gauge then reads 0 with a backlog until that message, or the next one, is taken again.
- While nothing is taken, a gated cluster or messages all waiting for redelivery, the age gauge keeps its last value and does not advance.

# Where to look

- request cap: `replay/nats.go` → `(*NATSReplayer).cappedBatch`, `(*NATSReplayer).fetchReplayMessages`
- consumer limit as written: `replay/nats.go` → `(*NATSReplayer).consumerConfig`
- construction check: `replay/validation.go` → `validateNATSBatchSize`
- reject and warn: `replay/nats_worker.go` → `NewNATSWorkerChecked`, `NewNATSWorker`
- the pulls of one pass: `replay/nats_worker.go` → `(*natsBackend).start`, `(*natsBackend).dequeueWithPriority`,
  `(*natsBackend).pull`
- the two forms of a fetch: `replay/nats.go` → `startFetch`, `(*NATSReplayer).fetchReplayMessages`,
  `(*NATSReplayer).dequeueWithWait`, `natsFetchWait`, `natsFetchSilence`, `errSuspectedFetchStall`
- bounded retry delay: `replay/nats_worker.go` → `(*natsBackend).processMessages`, `(*natsBackend).nakMessage`;
  `replay/worker.go` → `calculateBackoff`, `doubleWithin`
- lease: `replay/nats_worker.go` → `natsLease`, `(*natsLease).handOver`, `(*natsLease).sweep`, `(*natsLease).release`,
  `leaseInterval`
- hand-over and lease loop: `replay/nats_worker.go` → `(*natsBackend).handOver`, `(*natsBackend).startLease`,
  `(*natsBackend).keepLease`, `(*natsBackend).logFailedMarks`
- lease creation and the `AckWait` warning: `replay/nats_worker.go` → `newNATSWorkerWithConfig`, `recommendedWorkerAckWait`
- gate hold: `replay/nats_worker.go` → `(*natsBackend).holdWhileGated`
- housekeeping loop and its join: `replay/nats_worker.go` → `(*natsBackend).start`, `(*natsBackend).housekeep`,
  `(*natsBackend).housekeepingPass`, `(*natsBackend).reportDepth`, `(*natsBackend).checkBoundStream`
- tick seam: `replay/nats_worker.go` → `(*natsBackend).ticker`, `natsLoop`, `natsHousekeepingLoop`, `natsLeaseLoop`
- stop check: `replay/nats_worker.go` → `(*natsBackend).stopping`; `replay/worker.go` → `stopContext`
- stream-info lock: `replay/nats.go` → `(*NATSReplayer).streamInfo`, `streamInfoLock`, `(*NATSReplayer).PendingByCluster`
