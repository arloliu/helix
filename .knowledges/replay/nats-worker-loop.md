---
type: Mechanic
title: NATS worker loop
description: How a NATS worker's cluster goroutine asks the server for messages, and where the size of each pull request is decided.
tags: [replay, nats, worker, fetch, batch-size]
status: draft
generated: {by: "claude/fable-5.2", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: replay/nats_worker.go, digest: sha256:da0d70f550c4a347, revision: 9416532}
  - {resource: replay/nats.go, digest: sha256:6f3d52c297ea4318, revision: 9416532}
  - {resource: replay/validation.go, digest: sha256:04bb4d5ed1d72820, revision: 9416532}
---

# What it does

Answers: how a NATS worker's cluster goroutine asks the server for messages,
and what decides the size of each pull request.
The Godoc of `WithBatchSize` and `WithMaxRequestBatch` gives the rule a caller sees,
that no pull asks for more than the replayer's limit.
It does not say where the cap is applied, which value it reads,
or how the two worker constructors come to treat a larger batch size differently.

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

# Invariants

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

# Where to look

- request cap: `replay/nats.go` → `(*NATSReplayer).cappedBatch`, `(*NATSReplayer).fetchReplayMessages`
- consumer limit at creation: `replay/nats.go` → `(*NATSReplayer).getOrCreateConsumer`
- construction check: `replay/validation.go` → `validateNATSBatchSize`
- reject and warn: `replay/nats_worker.go` → `NewNATSWorkerChecked`, `NewNATSWorker`
- the pulls of one pass: `replay/nats_worker.go` → `(*natsBackend).start`, `(*natsBackend).dequeueWithPriority`
