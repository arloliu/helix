---
type: Mechanic
title: NATS consumers
description: When a NATS replayer writes a durable consumer and what the write carries, what building a retained worker does to consumers created earlier, which calls wait for a write, and what its lock and its closed flag each protect.
tags: [replay, nats, consumer, durable, cache, consumer-config, max-deliver, backoff, retained-delivery, lock, closed-flag, close, enqueue]
status: draft
generated: {by: "claude/fable-5.2", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: replay/nats.go, digest: sha256:a1f4ae0c2c369c94, revision: 2075478}
  - {resource: replay/nats_worker.go, digest: sha256:ca70296f8f17de9b, revision: 2075478}
---

# What it does

Answers: when a `NATSReplayer` writes a durable consumer to the server and what the write carries,
which of its calls wait for that write,
and why the calls that do not wait are safe against `Close`.
The Godoc of `Dequeue` and `DequeueByPriority` says the pull consumer is created lazily on first use and reused.
It does not say what makes the replayer write a consumer it has already created,
that the creation holds the replayer's lock across its round-trip to the server,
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

**What is written, and when.**
`consumerConfig` builds what `getOrCreateConsumer` sends, with the lock held.
It is a complete configuration, built from the replayer's local state alone; nothing reads the consumer first.
It carries the name, the filter subject, explicit acknowledgement and delivery from the start of the stream,
and `MaxDeliver`, `MaxAckPending`, `MaxRequestBatch` and `AckWait` from the replayer's configuration.
While `redeliveryBackoff` is set, it carries `MaxDeliver` -1 in place of the configured value,
and that schedule as `BackOff`.
While it is not set, a non-positive `MaxDeliver` is refused with an error and nothing is sent.
A replayer writes a durable on a cache miss and at no other time, which makes three occasions:
its first fetch from the durable, the fetch after `invalidateConsumer` dropped the handle,
and the fetch after `enableRetainedDelivery` dropped all of them.
The server updates an existing durable in place:
a delivery outstanding across the write stays pending, is not delivered a second time by it,
and is settled by the acknowledgement of that first delivery.

**The retained-delivery hook.**
`newNATSWorkerWithConfig` calls `enableRetainedDelivery` when it builds a `RetryWhileRetained` worker on a replayer,
whether or not the worker is ever started.
The schedule it passes comes from `redeliverySchedule`:
the replayer's `AckWait`, doubled up to the worker's `MaxRetryDelay`.
Under the write lock the hook stores the schedule and empties the cache.
Emptying the cache is what reaches a consumer the replayer created earlier,
with a finite delivery limit or with another worker's schedule:
the next fetch from it misses the cache and writes it again.
The hook itself sends nothing, so until that fetch the durable keeps what it last received.
Nothing sets `redeliveryBackoff` back to nil.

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
- Every `CreateOrUpdateConsumer` request carries what `consumerConfig` returned under the same hold of the write lock.
- `enableRetainedDelivery` empties the cache map and never replaces it, so the cache of a closed replayer stays nil.
- `redeliveryBackoff` is only ever replaced by another schedule.

# Failure modes

- A consumer creation the server is slow to answer holds every fetch of both clusters, `Close`,
  cache invalidation and the construction of a `RetryWhileRetained` worker until the creating call returns.
  No bound is promised: a worker's own creation ends with its five-second pass or its stop,
  a manual caller's with the context it passed.
- A `Worker.Stop` cancels a creation its own goroutines started.
  It does not release a worker goroutine that waits for the lock behind a manual caller's creation, and waits for it.
- An `Enqueue` that passed its check just before `Close` still publishes.
- A durable keeps its last write until the replayer next fetches from it.
  After a `RetryWhileRetained` worker is built, a worker's fetch loop reaches its own durables on its next pass;
  the durable of a manual `Dequeue` keeps its finite limit until the next manual `Dequeue`.
- Two `RetryWhileRetained` workers with different `MaxRetryDelay` on one replayer do not each get their schedule:
  every consumer of the replayer is written with the schedule of the worker built last.
- Each `RetryWhileRetained` worker built on a replayer costs one more write per durable the replayer fetches from.
- On a schedule of more than one step the server brings a delayed NAK back later than the NAK asked.
  With `AckWait` 1s and the schedule `[1s 2s]`,
  a message NAKed with a 100 ms delay on its second delivery comes back no sooner than a second later.

# Where to look

- cache lookup, creation and insert: `replay/nats.go` → `(*NATSReplayer).getOrCreateConsumer`
- configuration written: `replay/nats.go` → `(*NATSReplayer).consumerConfig`
- schedule and cache drop: `replay/nats.go` → `(*NATSReplayer).enableRetainedDelivery`;
  `replay/nats_worker.go` → `newNATSWorkerWithConfig`, `redeliverySchedule`
- callers: `replay/nats.go` → `(*NATSReplayer).Dequeue`, `(*NATSReplayer).dequeueWithWait`
- drop of one handle: `replay/nats.go` → `(*NATSReplayer).invalidateConsumer`, `(*NATSReplayer).fetchReplayMessages`,
  `isConsumerGoneErr`
- close: `replay/nats.go` → `(*NATSReplayer).Close`
- flag readers without the lock: `replay/nats.go` → `(*NATSReplayer).Enqueue`, `(*NATSReplayer).Pending`,
  `(*NATSReplayer).PendingByCluster`
- stream-info mutex: `replay/nats.go` → `(*NATSReplayer).streamInfo`
