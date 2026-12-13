---
type: Mechanic
title: NATS consumers
description: When a NATS replayer writes a durable consumer and what the write carries, what building a retained worker does to consumers created earlier, how the first worker built fixes the replayer's retry policy, which consumers a worker's check compares with that configuration and when, which call sets or clears each of the four consumer gauges, when a worker logs a consumer at its pending limit, which calls wait for a write, and what its lock and its closed flag each protect.
tags: [replay, nats, consumer, durable, cache, consumer-config, consumer-check, consumer-gauges, pending-limit-log, max-ack-pending, metrics, max-deliver, backoff, retained-delivery, retry-policy, lock, closed-flag, close, enqueue]
status: draft
generated: {by: "claude/opus-5.5", at: 2026-12-13T23:10:00Z}
sources:
  - {resource: replay/nats.go, digest: sha256:de2c06c3e37bf71d, revision: 2744723}
  - {resource: replay/nats_worker.go, digest: sha256:cea1f8f235f6bec3, revision: 06386a0}
  - {resource: replay/worker.go, digest: sha256:c0f364f3158241d1, revision: 7e95ea5}
  - {resource: types/replay_consumer_metrics.go, digest: sha256:0ccf0c312c4b4764, revision: 06386a0}
  - {resource: mirror_dispatch.go, digest: sha256:492e175860792985, revision: 06386a0}
  - {resource: wiring.go, digest: sha256:2a45597c773673f7, revision: 313852e}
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
`docs/replay-system.md` ("One Configuration per Stream") says a NATS worker reads its consumers every 30 seconds
and logs each setting that differs from its own.
It does not say what makes a consumer one the worker compares, why the read does not go through the cached handle,
or what the 30 seconds are counted from.
The Godoc of `types.ReplayConsumerMetrics` says when a worker sets and clears the four consumer gauges.
It does not say which code makes those calls, or why a stopping worker clears them only after its last check has returned.
`docs/replay-system.md` ("Failing messages and the consumer's pending limit") gives the at-limit `Warn` and `Info` lines and when each is logged.
It does not say where the state behind them lives or which reads reach it.

# How it works

A replayer caches one handle per durable consumer name in `consumers`, each in a `cachedConsumer` the map holds by pointer.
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
It carries the name, explicit acknowledgement and delivery from the start of the stream,
the filter as `FilterSubject` when there is one subject and as `FilterSubjects` when there are more,
which only a manual `Dequeue` sends: the cluster's high and low subjects, so a bound stream's other subjects never reach it,
and `MaxDeliver`, `MaxAckPending`, `MaxRequestBatch` and `AckWait` from the replayer's configuration.
While `redeliveryBackoff` is set, it carries `MaxDeliver` -1 in place of the configured value,
and that schedule as `BackOff`.
While it is not set, a non-positive `MaxDeliver` is refused with an error and nothing is sent.
Which of the two a replayer writes follows the retry policy its first worker fixed (see the claim below),
so a replayer never writes both for workers of both policies.
A replayer writes a durable on a cache miss and at no other time, which makes three occasions:
its first fetch from the durable, the fetch after `invalidateConsumer` dropped the handle,
and the fetch after `enableRetainedDelivery` dropped all of them.
The server updates an existing durable in place:
a delivery outstanding across the write stays pending, is not delivered a second time by it,
and is settled by the acknowledgement of that first delivery.

**The retained-delivery hook.**
`newNATSWorkerWithConfig` calls `enableRetainedDelivery` when it builds a `RetryWhileRetained` worker on a replayer
with no error kept for `Start`,
whether or not the worker is ever started.
A `NewNATSWorker` that keeps an error for `Start` calls neither it nor `setCorruptObserver`,
so it leaves the schedule, the observer and the cache as they were;
`NewNATSWorkerChecked` returns its error before it builds anything.
The schedule it passes comes from `redeliverySchedule`:
the replayer's `AckWait`, doubled up to the worker's `MaxRetryDelay` or `AckWait`, whichever is larger,
in at most `maxRedeliverySteps` steps, the last of them that limit when there is room for it.
Each doubling goes through `doubleWithin`, which takes the limit itself once doubling would pass it,
comparing before it doubles, so a limit near the largest duration does not wrap a step negative.
Under the write lock the hook stores the schedule and empties the cache.
Emptying the cache is what reaches a consumer the replayer created earlier,
with a finite delivery limit or with another worker's schedule:
the next fetch from it misses the cache and writes it again.
The hook itself sends nothing, so until that fetch the durable keeps what it last received.
Nothing sets `redeliveryBackoff` back to nil.

**The retry-policy claim.**
`retryPolicy`, an atomic integer on the replayer, holds the policy of the first NATS worker built on it:
0 until then, 1 for `RetryBounded`, 2 for `RetryWhileRetained`.
`claimRetryPolicy` stores the worker's policy with one compare-and-swap from 0,
and passes a worker whose policy is the one stored;
any other worker gets a `types.OptionError` on `WithRetryPolicy` that names the stored policy.
Both constructors call it last, once every other check has passed:
`NewNATSWorkerChecked` returns its error,
and `NewNATSWorker` keeps it as the error for `Start`,
so a refused worker calls neither `setCorruptObserver` nor `enableRetainedDelivery`.
A construction refused for another reason never reaches the claim and fixes nothing.
`NewNATSWorker` claims the policy the worker will run, an invalid value having been replaced by the default before.
The claim takes no lock, and nothing resets the value: not `Stop`, not `Close`, not a worker that is discarded.
So `redeliveryBackoff` is never set on a replayer whose first worker ran `RetryBounded`.
Manual `Dequeue` and `DequeueByPriority` claim nothing:
a consumer they create before a `RetryWhileRetained` worker is built carries the finite limit until its next write,
and every message carries the configured `MaxDeliver` in `ReplayMessage.MaxDeliver`, whatever the consumer allows.

**The consumer check.**
`checkConsumers` is the second step of a NATS worker's housekeeping pass
(see [NATS worker loop](/replay/nats-worker-loop.md) for the pass).
For each of the cluster's two durables, high priority first, it calls `checkConsumer` under a five-second deadline of its own,
hands the result to `reportConsumer` for the gauges,
and logs what comes back: a failed read at Debug, and one Error line for each setting that differs,
with the consumer, the setting, the value expected and the value found.
`checkConsumer` returns a `consumerCheck`: the info the server sent, whether the durable was compared, and the settings that differ.
The zero value stands for a durable that was not read or does not exist, and is what a failed read returns beside its error.
`checkConsumer` does four things for one durable:

1. Under the read lock of `mu`, it takes the cached handle, if there is one, and builds what `consumerConfig` would send now.
2. With no lock held, it reads the durable through `stream.Consumer`,
   which sends one consumer-info request and returns a new handle that carries the answer.
   It does not call `Info` on the cached handle: that stores the answer in the handle, without a lock, while a fetch may be using it.
3. It stops without comparing when no handle was cached, when the configuration could not be built,
   or when the cache, read under the lock again, no longer holds that same entry.
   It compares the two entries by pointer and never the handles:
   comparing two `jetstream.Consumer` values panics when their dynamic type cannot be compared, as a wrapper's may not be,
   and the check runs on the worker's housekeeping goroutine.
   The result then carries the info and nothing else.
4. Otherwise `differingConsumerSettings` compares `MaxDeliver`, `BackOff`, `MaxAckPending`, `MaxRequestBatch` and `AckWait`.
   `BackOff` is compared as a sequence, so an absent schedule equals an empty one.

Why a cached handle is the condition:
the replayer's configuration does not change after construction, and `enableRetainedDelivery`,
the only thing that changes what `consumerConfig` returns, empties the cache in the same critical section.
So a handle in the cache means a write that carried what `consumerConfig` returns now has succeeded,
and a durable without one may still hold what another process, or this one before the hook, wrote.
The read is made either way, compared or not.
A durable that does not exist is not an error: nothing is logged and nothing is created.
A closed replayer and one without a stream are not read.
The check sends no other request and never touches the cache, so a difference is logged again by every check
until some process writes the durable.

When it runs:
`housekeep` keeps the time the next check is due in a local, zero at first, so the pass at start runs one.
`housekeepingPass` reads the clock after the depth read, `time.Now` or the `now` test seam,
and runs the check when that time has passed.
The next one is due `consumerCheckInterval` after the clock value read before the check, not after its end.
The interval is not counted in ticks, because a pass slower than a tick drops the ticks in between.

**The consumer gauges.**
`reportConsumer` is the only code that calls the eight methods of `types.ReplayConsumerMetrics`.
It makes one call for each of the four gauges of one durable, a set or a clear, from one `consumerCheck`:

| What the check found | Pending count | Limit | Undelivered count | Mismatch count |
|---|---|---|---|---|
| Read and compared | set to `NumAckPending` | set to `Config.MaxAckPending` | set to `NumPending` | set to the number of settings that differ |
| Read and not compared (step 3) | set | set | set | cleared |
| Not read: the durable does not exist, the read failed, the replayer is closed or has no stream | cleared | cleared | cleared | cleared |

All three values come from the info the server sent, so the limit is the one in force and not this replayer's `MaxAckPending`.
`undeliveredCount` converts `NumPending`, which is unsigned, and reports a count past the largest int as the largest int.
The mismatch count is cleared, not set to zero, when nothing was compared: zero would say the settings agree.
`checkConsumers` calls `reportConsumer` once for each durable on every check, after a failed read as well,
so each series is exported only while the worker's latest check of that durable produced its number.

A worker that stops withdraws all four gauges of both durables of the cluster:
the deferred function in `start` that joins the housekeeping goroutine calls `reportConsumer` with the zero check afterwards.
The order matters.
`Stop` cancels a consumer read in flight, but a read that already holds its answer still returns it,
and the check then reports it; a withdrawal made before the join would be followed by that report,
and the series would outlive the worker.

The collector is `WorkerConfig.consumerMetrics`: the worker's `Metrics` when it implements the interface,
and a no-op otherwise.
`resolveOptionalMetrics` resolves it once beside the backlog and stream recorders,
and clears all three first, so a collector `Worker.SetMetrics` injects after construction receives the gauges.
The series carry a cluster and a priority and nothing that names a worker.

**The at-limit log.**
`checkConsumers` hands every durable it read, compared or not, to `reportPendingLimit`,
after `reportConsumer` and the Error lines for that durable:
`NumAckPending`, `Config.MaxAckPending` and `undeliveredCount(NumPending)`, the three values the gauges were just set from.
It hands over nothing for a durable whose result has no info, which is a failed read, a durable that does not exist,
a closed replayer and one without a stream; there is no other request and no schedule of its own.
The condition, `atPendingLimit`, is the one the Godoc of `types.ReplayConsumerMetrics` states:
the limit is positive, the pending count is at or over it, and the undelivered count is above zero.
The clamp in `undeliveredCount` keeps "above zero" as the server's count has it.

The state is one boolean per durable name, the `atLimit` map.
`housekeep` makes it beside `checkDue` and threads it through `housekeepingPass` into `checkConsumers`,
so each cluster goroutine has its own and nothing else writes it.
`reportPendingLimit` compares the condition with the boolean and returns when they agree.
When they do not, it stores the condition and logs one line:
a Warn when the condition holds, with the cluster, the priority, the three values and `pendingLimitSettings`,
and an Info when it does not, with the same attributes but the settings.
An entry is written only on a change, so a durable that was never at its limit has none.
Nothing removes an entry: a durable not read keeps it, a deleted and recreated one keeps it until a read clears it with an Info,
and the map goes with the goroutine, so the next worker starts with none.

**The lock and the flag.**
`mu` guards the cache and `redeliveryBackoff`, the schedule `enableRetainedDelivery` installs.
The closed flag is an atomic value outside it.
`Close` takes the write lock, sets the flag and sets the cache to nil.
`Enqueue`, `Pending` and `PendingByCluster` read the flag and never take `mu`.
`Dequeue` and `DequeueByPriority` read it in `checkDequeue`, and `dequeueWithWait` reads it again, without the lock as well,
and then go through `getOrCreateConsumer`.
After the flag, `Enqueue` and `checkDequeue` refuse a replayer with no stream, one `NewNATSReplayer` did not build,
and `checkDequeue` then a batch size below 1,
so neither case reaches the cache or creates a consumer.
The worker's fetch calls `dequeueWithWait` directly and makes neither check;
the worker constructors refuse such a replayer instead.

So a creation in flight holds back every fetch of either cluster, since the cached lookup takes the read lock,
and with them `Close`, `invalidateConsumer` and `enableRetainedDelivery`,
which the constructor of a `RetryWhileRetained` worker calls.
It does not hold back `Enqueue`, `Pending` or `PendingByCluster`.
The last two wait for `infoMu` instead, which serializes the stream-info read.
A caller that has to wait for it stops when its context ends, without reading the stream;
a waiter that gets the lock after its context has ended gives it back at once.
One that finds it free takes it whatever its context, and the client then returns the context's error.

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
- One `stream.Info` runs at a time;
  a caller whose context ends while it waits for `infoMu` reads nothing and returns without holding the lock.
- Every `CreateOrUpdateConsumer` request carries what `consumerConfig` returned under the same hold of the write lock.
- `enableRetainedDelivery` empties the cache map and never replaces it, so the cache of a closed replayer stays nil.
- `redeliveryBackoff` is only ever replaced by another schedule, and is never set on a replayer whose first worker ran `RetryBounded`.
- Every step of a schedule `redeliverySchedule` returns is positive,
  none is smaller than the one before, and none passes its limit.
- `retryPolicy` goes from 0 to a policy once, by compare-and-swap, and never changes after.
- A worker refused by the claim installs neither the corrupt-message observer nor the redelivery schedule.
- The consumer check sends consumer-info requests and nothing else, and never writes the cache.
- A durable is compared only when the cache held the same handle for it before and after the read.
- Every check makes exactly one call, a set or a clear, for each of the four gauges of each durable it covers.
- The mismatch gauge is set only for a durable that was compared in the same check.
- A worker's withdrawal of its consumer gauges at stop runs after its housekeeping goroutine has returned.
- The at-limit check runs only for a durable whose read returned info, after that durable's gauge calls and Error lines.
- The at-limit state of a cluster is read and written only by that cluster's housekeeping goroutine.
- At most one at-limit line per durable per check.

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
- A worker of the other retry policy is refused even when the first worker was never started or has stopped;
  only a new replayer takes another policy.
- The claim is local to one replayer: a worker of the other policy on another replayer of the same stream,
  in this process or another, is refused nothing, and only the consumer check reports the limit it writes.
- The worker `WithMirrorReplayer` builds runs `RetryWhileRetained` unless its options say otherwise,
  so a `RetryBounded` worker on the same replayer, built before or after the client, makes either `NewCQLClient` or that worker fail.
- Each `RetryWhileRetained` worker built on a replayer costs one more write per durable the replayer fetches from.
- On a schedule of more than one step the server brings a delayed NAK back later than the NAK asked.
  With `AckWait` 1s and the schedule `[1s 2s]`,
  a message NAKed with a 100 ms delay on its second delivery comes back no sooner than a second later.
- A durable this replayer has not fetched from since it last dropped the handle is never compared.
  That is every durable at the check a worker runs when it starts, both of a cluster while its gate stays closed,
  and the low-priority one while strict priority keeps it unfetched.
- A configuration another process writes and replaces between two checks is never seen.
- A process without permission to request consumer info gets no answer:
  each read runs to its five-second deadline, the check takes ten seconds per cluster,
  and that cluster's depth read waits behind it on the same goroutine.
  Nothing backs the check off.
- `Stop` cancels a consumer read in flight.
  The check does not look at the stop between its two durables, so the second is then read with a cancelled context,
  fails at once and is logged at Debug.
- Two workers that report to one collector write the same series, and nothing counts the reporters of one.
  The worker that stops withdraws series the other still reports, until the other's next check sets them again.
  On two replayers with different settings the shared mismatch series alternates between the two counts,
  and on replayers of different streams every series alternates between the two streams' consumers.
  A client sets up that pair by default:
  `buildMirrorReplayWorker` puts the client's collector first in the options of the worker `WithMirrorReplayer` builds,
  and `autoInjectMetricsAndLogger` hands it to a replay worker built without `WithWorkerMetrics`,
  so the two share it unless one of them was given its own with `WithWorkerMetrics`.
- A process that is denied the consumer-info read never sets a gauge: every check clears all four.
- A process that is denied the read never logs an at-limit line, and one that loses the permission keeps its last state silently:
  the Debug line of the failed read is the only trace.
- A pending count that is at the limit on one read and below it on the next alternates Warn and Info, one line per read;
  a dip that begins and ends between two reads logs nothing.

# Where to look

- cache lookup, creation and insert: `replay/nats.go` → `(*NATSReplayer).getOrCreateConsumer`
- configuration written: `replay/nats.go` → `(*NATSReplayer).consumerConfig`
- schedule and cache drop: `replay/nats.go` → `(*NATSReplayer).enableRetainedDelivery`;
  `replay/nats_worker.go` → `newNATSWorkerWithConfig`, `redeliverySchedule`; `replay/worker.go` → `doubleWithin`
- consumer check: `replay/nats.go` → `(*NATSReplayer).checkConsumer`, `differingConsumerSettings`,
  `(*NATSReplayer).workerConsumer`;
  `replay/nats_worker.go` → `(*natsBackend).checkConsumers`, `(*natsBackend).housekeepingPass`, `consumerCheckInterval`
- consumer gauges: `replay/nats.go` → `consumerCheck`;
  `replay/nats_worker.go` → `(*natsBackend).reportConsumer`, `undeliveredCount`, `workerPriorities`, `(*natsBackend).start`;
  `replay/worker.go` → `(*WorkerConfig).consumerMetrics`, `(*WorkerConfig).resolveOptionalMetrics`;
  `types/replay_consumer_metrics.go` → `ReplayConsumerMetrics`
- a client's collector on its workers: `mirror_dispatch.go` → `buildMirrorReplayWorker`;
  `wiring.go` → `autoInjectMetricsAndLogger`
- at-limit log: `replay/nats_worker.go` → `(*natsBackend).reportPendingLimit`, `atPendingLimit`, `(*natsBackend).checkConsumers`, `(*natsBackend).housekeep`,
  `consumerAtPendingLimitLog`, `consumerOffPendingLimitLog`, `pendingLimitSettings`
- callers: `replay/nats.go` → `(*NATSReplayer).Dequeue`, `(*NATSReplayer).DequeueByPriority`, `(*NATSReplayer).checkDequeue`,
  `(*NATSReplayer).dequeueWithWait`
- drop of one handle: `replay/nats.go` → `(*NATSReplayer).invalidateConsumer`, `(*NATSReplayer).fetchReplayMessages`,
  `isConsumerGoneErr`
- close: `replay/nats.go` → `(*NATSReplayer).Close`
- flag readers without the lock: `replay/nats.go` → `(*NATSReplayer).Enqueue`, `(*NATSReplayer).Pending`,
  `(*NATSReplayer).PendingByCluster`
- stream-info lock: `replay/nats.go` → `(*NATSReplayer).streamInfo`, `streamInfoLock`
