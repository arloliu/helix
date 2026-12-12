---
type: Mechanic
title: NATS poison budget
description: How a NATS worker keeps its dead-letter count per stream sequence under RetryWhileRetained, which goroutines create and release an entry, and what a release does to a delivery the worker still holds.
tags: [replay, nats, worker, retained, poison-budget, dead-letter, depth-read, eviction-watch, stream-sequence, recreate]
status: draft
generated: {by: "claude/opus-5.5", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: replay/nats_worker.go, digest: sha256:bf48408a79a45d07, revision: 2075478}
  - {resource: replay/nats.go, digest: sha256:83fc127159f51322, revision: 2075478}
  - {resource: replay/eviction_watch.go, digest: sha256:2cc2d58c05702593, revision: 2075478}
---

# What it does

Answers: when a NATS worker creates and releases the dead-letter count of a stream sequence, from which goroutines, and what a release does to a delivery still held.
`docs/replay-system.md` ("Recreating or restoring the replay stream") gives the release rules a caller sees and the rule for replacing a stream.
It does not say that one map serves both cluster goroutines and the eviction watch,
that the release from a depth read covers the whole stream whichever cluster read it,
or that a release can land while a cluster goroutine is executing a delivery of the released sequence.

# How it works

`natsBackend.deadLetters` maps a stream sequence to the number of `DispositionDeadLetter` verdicts this worker has seen for it.
There is one map per worker, behind `dlMu`, and both cluster goroutines and the eviction watch use it.
A newly built worker starts with an empty map, and a stopped worker cannot be started again, so a count lives as long as its worker.

`settleRetained` increments the count through `countDeadLetter` for a dead-letter verdict only.
When the count reaches `MaxAttempts` it sends a `Term`;
if the client call returns nil it reports the drop and deletes the entry, and if it returns an error the entry stays,
so the redelivery is terminated again at once instead of starting a new budget.
A successful replay deletes the entry through `forgetDeadLetters` after its acknowledgement returns nil.

`forgetDeadLettersBelow` deletes every entry below a first sequence.
It has two callers.
`reportDepth`, the depth step of each cluster's housekeeping pass, calls it after every successful read,
with the `State.FirstSeq` of the reply `clusterDepth` already received for the queue depth;
the read sends no extra request.
That reply is filtered to one cluster's subjects, but its first sequence is that of the whole stream,
so either cluster's read releases the entries of both.
`watchEvictions` calls it on each poll under `WithEvictionWatch`.
Both run on goroutines of their own, apart from the cluster goroutine that settles.
A read that fails, or whose count overflows an int, releases nothing.

Entries are keyed by sequence only.
Within one stream a first sequence never goes down and no retained message sits below it, so a release never removes the count of a message still in the stream.
A stream deleted and created again, or restored, reuses sequences, and the map cannot tell.

# Invariants

- Every access to `deadLetters` holds `dlMu`, and nothing holds `dlMu` across a server request:
  the depth read and the eviction poll release only after their reply has arrived.
- A release from a depth read happens only after a read that succeeded, after the depth gauge is set.
- The eviction watch keeps its own call; the depth read's call does not depend on it.

# Failure modes

- A release that lands while a cluster goroutine executes a delivery of the released sequence,
  because a purge, `MaxAge` or a limit moved the first sequence past it:
  the delivery's verdict counts 1 again, so with `MaxAttempts` above 1 a verdict that would have spent the budget is a NAK, not a `Term`,
  and no `OnDrop` call or drop count follows.
  The count of 1 it leaves stays until a later release.
- A stream deleted and created again before that later release: a new message at the same sequence starts from the leftover count.
  More generally, a recreated or restored stream lets a new message inherit an old count,
  and a depth read of the old stream applied after the new one holds messages can release a live count.
- A `Term` whose client call returned nil but that never reached the server:
  the entry is already gone, so the redelivery starts a new count,
  and at its end the worker sends another `Term` and reports a second drop.
  The client does not confirm a `Term`, so nothing in the worker can tell this from a `Term` the server applied.
- An entry above the first sequence whose message another process settled stays until the first sequence passes it;
  under `WithMaxAge(0)` that can be never.

# Where to look

- the map and its lock: `replay/nats_worker.go` → `natsBackend`, `(*natsBackend).countDeadLetter`, `(*natsBackend).forgetDeadLetters`,
  `(*natsBackend).forgetDeadLettersBelow`
- create, terminate and release on settle: `replay/nats_worker.go` → `(*natsBackend).settleRetained`, `(*natsBackend).processMessages`
- release on the depth read: `replay/nats_worker.go` → `(*natsBackend).reportDepth`; `replay/nats.go` → `(*NATSReplayer).clusterDepth`
- release on the eviction poll: `replay/eviction_watch.go` → `(*natsBackend).watchEvictions`
- a new map per worker: `replay/nats_worker.go` → `newNATSWorkerWithConfig`
