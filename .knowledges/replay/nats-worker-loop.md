---
type: Mechanic
title: NATS worker loop
description: How a NATS worker's cluster goroutine asks the server for messages, where the size of each pull request is decided, what runs beside the fetch loop, and how the loop sees Stop.
tags: [replay, nats, worker, fetch, batch-size, housekeeping, depth-gauge, stop]
status: draft
generated: {by: "claude/fable-5.2", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: replay/nats_worker.go, digest: sha256:5a6b9feb8819caa1, revision: 9416532}
  - {resource: replay/nats.go, digest: sha256:6f3d52c297ea4318, revision: 9416532}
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

The ticks come from `ticker`: a `time.Ticker`, or what the `loopTicks` test seam returns.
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
  so `Worker.Stop` returning means no housekeeping read is in flight.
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
- housekeeping loop and its join: `replay/nats_worker.go` → `(*natsBackend).start`, `(*natsBackend).housekeep`,
  `(*natsBackend).housekeepingPass`, `(*natsBackend).reportDepth`
- tick seam: `replay/nats_worker.go` → `(*natsBackend).ticker`, `natsLoop`, `natsHousekeepingLoop`
- stop check: `replay/nats_worker.go` → `(*natsBackend).stopping`; `replay/worker.go` → `stopContext`
- stream-info mutex: `replay/nats.go` → `(*NATSReplayer).streamInfo`, `(*NATSReplayer).PendingByCluster`
