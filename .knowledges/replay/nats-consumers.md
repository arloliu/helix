---
type: Mechanic
title: NATS consumers
description: When a NATS replayer writes a durable consumer, which calls wait for that write, and what its lock and its closed flag each protect.
tags: [replay, nats, consumer, durable, cache, lock, closed-flag, close, enqueue]
status: draft
generated: {by: "claude/fable-5.2", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: replay/nats.go, digest: sha256:53cc57280362eebd, revision: 2075478}
---

# What it does

Answers: when a `NATSReplayer` writes a durable consumer to the server, which of its calls wait for that write,
and why the calls that do not wait are safe against `Close`.
The Godoc of `Dequeue` and `DequeueByPriority` says the pull consumer is created lazily on first use and reused.
It does not say that the creation holds the replayer's lock across its round-trip to the server,
which calls queue behind that lock,
or what keeps a closed replayer from getting a consumer cache back.

# How it works

A replayer caches one handle per durable consumer name in `consumers`.
`getOrCreateConsumer` looks the name up under the read lock of `mu`,
and returns a cached handle without asking the server.
On a miss it takes the write lock and, without releasing it,
reads the closed flag, looks the name up again, sends `CreateOrUpdateConsumer` and inserts the handle it gets back.
The request runs under the caller's context:
the five seconds of one pass for a worker's fetch loop, which the worker's stop also ends,
and whatever a manual `Dequeue` or `DequeueByPriority` caller passed.
`invalidateConsumer` removes one name under the write lock;
`fetchReplayMessages` calls it when a fetch fails because the consumer is gone,
so the next fetch writes the durable again.

**The lock and the flag.**
`mu` guards the cache and `redeliveryBackoff`, the schedule `enableRetainedDelivery` installs.
The closed flag is an atomic value outside it.
`Close` takes the write lock, sets the flag and sets the cache to nil.
`Enqueue`, `Pending` and `PendingByCluster` read the flag and never take `mu`.
`Dequeue` and `dequeueWithWait` read it without the lock as well, and then go through `getOrCreateConsumer`.

So a creation in flight holds back every fetch of either cluster, since the cached lookup takes the read lock,
and with them `Close`, `invalidateConsumer` and `enableRetainedDelivery`,
which the constructor of a `RetryWhileRetained` worker calls.
It does not hold back `Enqueue`, `Pending` or `PendingByCluster`.
The last two wait for `infoMu` instead, which serializes the stream-info read.

Why `getOrCreateConsumer` reads the flag a second time, under the write lock:
a dequeue can pass its own check, lose the processor to `Close`, and reach the creation afterwards.
`Close` and the creation exclude each other through the write lock,
so a creation that finds the flag clear inserts into a cache `Close` has not dropped yet,
and one that runs after `Close` returns `types.ErrSessionClosed` before it touches the nil map.
Why the other reads need no lock:
the flag only ever goes from clear to set, and nothing those calls do afterwards depends on the cache.
`Close` does not touch the NATS connection, so a publish or a stream read that overlaps it completes.

# Invariants

- The cache is written only under the write lock of `mu`, and never after `Close` has set it to nil.
- `Close` sets the flag and drops the cache in one critical section.
- The closed flag never goes back to clear.
- `Enqueue`, `Pending` and `PendingByCluster` do not take `mu`.
- `infoMu` is never taken while `mu` is held.

# Failure modes

- A consumer creation the server is slow to answer holds every fetch of both clusters, `Close`,
  cache invalidation and the construction of a `RetryWhileRetained` worker until the creating call returns.
  No bound is promised: a worker's own creation ends with its five-second pass or its stop,
  a manual caller's with the context it passed.
- A `Worker.Stop` cancels a creation its own goroutines started.
  It does not release a worker goroutine that waits for the lock behind a manual caller's creation, and waits for it.
- An `Enqueue` that passed its check just before `Close` still publishes.

# Where to look

- cache lookup, creation and insert: `replay/nats.go` → `(*NATSReplayer).getOrCreateConsumer`
- callers: `replay/nats.go` → `(*NATSReplayer).Dequeue`, `(*NATSReplayer).dequeueWithWait`
- drop of one handle: `replay/nats.go` → `(*NATSReplayer).invalidateConsumer`, `(*NATSReplayer).fetchReplayMessages`,
  `isConsumerGoneErr`
- close: `replay/nats.go` → `(*NATSReplayer).Close`
- flag readers without the lock: `replay/nats.go` → `(*NATSReplayer).Enqueue`, `(*NATSReplayer).Pending`,
  `(*NATSReplayer).PendingByCluster`
- stream-info mutex: `replay/nats.go` → `(*NATSReplayer).streamInfo`
