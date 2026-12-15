# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- **`NATSReplayer.PendingByCluster` and the NATS worker's queue depth count replay messages only.**
  They counted every subject matching `{prefix}.*.{cluster}`,
  so on a bound stream that also holds other messages of that shape, such as `{prefix}.audit.A`,
  the count stayed above zero after every replay message was settled,
  and `{prefix}_replay_oldest_age_seconds`, which the worker resets only at a depth of zero, was never reset.
  They now count the cluster's high and low priority subjects and no other.
  A replayer that manages its own stream was affected only if something else published to its subjects.

### Documentation

- **`WithLatencyAbsoluteMax` and `WithClusterReadTimeout` say how the two interact.**
  Only a read that succeeds is measured against `absoluteMax`;
  a leg the cluster read timeout cuts off counts as an ordinary failure.
  So with the timeout at or below `absoluteMax`, a `LatencyCircuitBreaker` behaves exactly like a `CircuitBreaker`,
  and an iterator from `Query.Iter` or `Query.IterContext` is never measured at all.
  The `LatencyCircuitBreaker` type and `docs/strategy-policy.md` already said so; the two options did not,
  and the `policy` package example suggested calling `RecordLatency` by hand, which the client already does.

## [1.13.0] — 2026-12-14

### Security

- **Dependency bumps resolving two Dependabot alerts.**
  The vulnerable packages are linked only by Helix's own test packages under `internal/test/`.
  - `github.com/klauspost/compress` 1.19.0 → 1.20.2
    (GHSA-fpmh-frq8-7rj8, high: zstd panics on two-block frames).
    The root, `replay`, `topology` and `mirror` packages link its `flate` package through `nats.go`;
    its `zstd` package is linked only by the test helpers.
  - `go.opentelemetry.io/otel/trace` 1.44.0 → 1.47.0
    (GHSA-q7gw-24fr-5p69, moderate: `AttributeValueLengthLimit` is bypassed), through `moby/moby/client` in the tests.
    `otel` and `otel/metric` move to 1.47.0 with it.
  - `otel` 1.47.0 requires `github.com/stretchr/testify` 1.12.1, so that test dependency moves up from 1.11.1;
    a module that requires Helix and an older testify gets 1.12.1.
  - `go mod tidy` also moves `go-logr/logr` to 1.4.4,
    and marks `moby/moby/api` as the direct dependency it already was.
  - No source changes: `go.mod` and `go.sum` only.
- **`golang.org/x/crypto` 0.54.0 → 0.56.0**, resolving three `govulncheck` findings in its `ssh` package:
  GO-2026-6354 and GO-2026-6355 (a deadlocked channel can deny service)
  and GO-2026-6303 (the source-address option is not enforced for non-public-key authentication).
  The root, `replay`, `topology` and `mirror` packages link its `nacl/box` and `curve25519` packages through `nats.go`;
  its `ssh` package is linked only by the test helpers, through `testcontainers-go`.
  A module that requires Helix and an older `x/crypto` gets 0.56.0.
  No source changes: `go.mod` and `go.sum` only.

### Added

- **`ErrNotFoundUnconfirmed`**, the not-found a single-row read returns when only one cluster answered
  and Helix got no answer from the other one it meant to read.
  `Scan`, `MapScan` and `ScanVerified` return it when the selected cluster failed and the cluster failed over to has no row,
  and when the selected cluster has no row and the second read of a FallbackRead or a ScanVerified failed
  or was vetoed by an open circuit breaker.
  It wraps `ErrNotFound`, so `IsNotFound` and `errors.Is(err, ErrNotFound)` still report true;
  a caller that must not take an unread row for a missing one checks `errors.Is(err, ErrNotFoundUnconfirmed)` first.
  After a failover, a not-found the session returned as an error of its own that wraps `ErrNotFound`
  stays in the chain, so `errors.As` still finds it.
  A draining alternative, one an `AllowedClusters` override excludes,
  and a read without FallbackRead still return a plain `ErrNotFound`.
  See the [FallbackRead Guide](docs/fallback-read.md#availability-semantics).
- **`CQLClient.ReplayAllowed`**, the replay gate the client installs on the worker it builds for `WithAutoMemoryWorker`:
  false while a cluster is draining, while the client holds it as degraded, or while the `WithReplayGate` predicate refuses it.
  A worker the client does not build gets the same gate with `replay.WithClusterGate(client.ReplayAllowed)`,
  directly when it is built after the client,
  or through a pointer stored after `NewCQLClient` returns when it is supplied through `WithReplayWorker`.
  Such a worker was ungated unless the caller wrote its own gate, and the client still installs none on it.
  A NATS worker holding a cluster leaves its messages in the stream, where they age toward `MaxAge`;
  the gate is local to the worker that asks, and a manual `Dequeue` does not consult it.
  See [Hold Replay Back per Cluster](docs/replay-system.md#9-hold-replay-back-per-cluster).
- **A NATS worker reports consumer settings that differ from its own.**
  When it starts and then every 30 seconds, it reads the two consumers of each cluster from the server
  and logs at `Error` each of `MaxDeliver`, `BackOff`, `MaxAckPending`, `MaxRequestBatch` and `AckWait`
  that a consumer its process has written holds with another value than that process would write.
  The line names the consumer, the setting, the value expected and the value found.
  The check reports and repairs nothing: it never writes to a consumer,
  so the line repeats until a process writes the consumer again.
  Every process on a stream shares those consumers, and the configuration written last is in force.
  So six settings must be the same in every process that shares a stream,
  a process that calls `DequeueByPriority` and builds no worker included:
  `WithRetryPolicy`, `WithMaxDeliver`, `WithAckWait`, `WithMaxAckPending`, `WithMaxRequestBatch` and a worker's `WithMaxRetryDelay`.
  Changing the retry policy, or `WithMaxDeliver` under `RetryBounded`, means stopping every worker on the stream first.
  The check needs permission to request consumer info on the stream, which a worker did not need before.
  Without it each read waits its full 5 seconds, a check takes 10 seconds per cluster,
  that cluster's `replay_queue_depth` gauge is not refreshed during it,
  and the NATS client reports a permissions violation for each request.
  With the permission, the depth read that follows a check is later by the two requests the check sends.
  See [One Configuration per Stream](docs/replay-system.md#12-one-configuration-per-stream),
  and [Messages Stay in the Stream and Are Never Delivered](docs/replay-system.md#messages-stay-in-the-stream-and-are-never-delivered)
  for the messages a finite delivery limit left behind.
- **A NATS worker exports the state of its consumers as four gauges.**
  `types.ReplayConsumerMetrics` is a new optional `MetricsCollector` interface, implemented by `contrib/metrics/vm`:
  `{prefix}_replay_consumer_ack_pending{cluster,priority}`,
  `{prefix}_replay_consumer_max_ack_pending{cluster,priority}`,
  `{prefix}_replay_consumer_undelivered{cluster,priority}`
  and `{prefix}_replay_consumer_config_mismatch{cluster,priority}`.
  A NATS worker sets them from the consumer read it makes at start and every 30 seconds,
  which needs permission to request consumer info on the stream.
  A process that is denied the read exports none of the four, and each of its reads costs what the entry above describes.
  A series is absent while the worker has no current value for it:
  the collector removes it, and absent means unknown, not zero.
  Every process on a stream reports the same consumers, so aggregate across processes with `max`, never with `sum`.
  The eight methods are the whole interface:
  a hand-written collector receives the gauges once it implements all eight.
  See [Monitor Replay Queue Depth](docs/replay-system.md#5-monitor-replay-queue-depth).
- **`replay.WithBindExistingStream`** and the field it sets, **`replay.NATSReplayerConfig.BindExistingStream`**:
  `NewNATSReplayer` uses a stream an administrator has created, named by `WithStreamName` or the default,
  instead of creating or updating its own.
  It looks the stream up and checks it, and never creates, updates or deletes it, whether it succeeds or fails.
  It fails for a missing stream, with an error wrapping `jetstream.ErrStreamNotFound`,
  for a stream whose information it cannot read,
  and for a stream that is not a work queue for the replay subjects:
  retention other than work-queue, subjects that do not cover `{prefix}.{high,low}.{A,B}`,
  a subject transform of those subjects, a sealed, mirror or no-ack stream,
  a consumer inactivity threshold, or subject delete markers.
  The stream's limits are the administrator's:
  `WithMaxAge`, `WithMaxMsgs`, `WithMaxBytes`, `WithReplicas`, `WithDiscardPolicy`, `WithRejectNewOnLimit` and `WithDuplicateWindow`
  are refused with it unless they keep their default,
  and `Config()` reports the stream's values, read once when the replayer is built.
  Every publish of a bound replayer names its stream in a header,
  so the server refuses a message whose subject another stream holds now;
  the header is stored with the message and counts toward the stream's message-size and byte limits.
  A worker on a bound replayer checks the stream again on each successful depth read,
  logs an error when the stream starts failing them or fails them differently,
  and an info line when it meets them again; it changes nothing.
  Binding does not bind the worker's consumers, which Helix still creates and updates on the stream,
  and it protects the stream only once every process on it binds:
  a process that does not bind still rewrites the stream's subjects and limits on every start.
  A replayer without the option behaves as before.
  See [Bind to a Stream an Administrator Owns](docs/replay-system.md#14-bind-to-a-stream-an-administrator-owns).

### Changed

- **Those reads no longer return the bare `ErrNotFound` value.**
  Code that compares with `==` instead of `errors.Is` or `IsNotFound` stops matching in the cases above.
- **A panic raised while a replay argument is encoded is an enqueue error.**
  Both bundled replayers return `types.ErrUnsupportedReplayArg`, naming the argument's index and type and the type of the panic value,
  and the write is reported as a dropped replay, or as a failed mirror write for a mirror publisher.
  The panic used to reach the caller, or end the process on a goroutine Helix owns.
- **A nil pointer argument whose type's own `MarshalBinary`, `MarshalMsg` or msgp extension methods accept a nil receiver replays as NULL**,
  instead of what those methods produced.
  One whose method returned an error is now admitted as NULL instead of refused.
- **Message ids change for two kinds of argument:** such a nil pointer, and a `*time.Time` whose zone offset has a seconds part,
  wherever the encoder meets them in a statement's arguments.
  The top-level arguments of a batch are not part of its id, a non-idempotent payload has no id,
  and a message already in a stream keeps the bytes and the id it was stored with.
  During a rolling upgrade, the same payload published by an old and a new process within the duplicate window is stored twice.
  Helix publishes each failed leg once, so that takes an application that re-enqueues a payload,
  or the same write with a caller-set timestamp issued from processes of both versions.
- **A batch of more than 65535 statements is refused at enqueue**, the drivers' own batch limit.
  Both bundled replayers return the new `types.ErrReplayBatchTooLarge`,
  and the write is reported as a dropped replay, or as a failed mirror write for a mirror publisher.
  Such a batch used to be stored and then fail at execution with `ErrTooManyStmts`.
  A NATS worker terminates a stored message that declares more statements as corrupt when it decodes it,
  and reports it through `WithOnCorruptMessage` and the corrupt-message counter.
  That decode limit protects only an upgraded worker, so upgrade every worker before relying on it.
- **A `replay.Worker.Stop` called during another `Stop` now waits for the worker to stop**, where it returned at once.
  So does the `Stop` inside `CQLClient.Close`.
  A worker callback that calls `Stop`, or the owning client's `Close`, while a stop is in progress now blocks for ever,
  as one that calls it with no stop in progress already did:
  `Stop` waits for the goroutine the callback runs on.
  Hand the stop to another goroutine instead.
  `WithExecuteTimeout` is now documented as bounding only an executor that honours its context;
  `Stop` waits for one that does not, however long it takes.
  The `ReplayWorker` interface now states the same requirement for a custom worker handed to `WithReplayWorker`:
  `Close` closes the sessions as soon as its `Stop` returns.
- **`replay.NewNATSWorkerChecked` rejects a batch size above the replayer's `WithMaxRequestBatch`.**
  It returns a `types.OptionError` naming `WithBatchSize`,
  also when the batch size is the default of 100 and the replayer's limit is lower.
  It used to accept that combination and return a worker that never fetched a message.
  `NewNATSWorker` still accepts it:
  it logs one warning when the worker is built, and each fetch asks for the limit instead.
- **`NATSReplayer.Dequeue` and `DequeueByPriority` return at most `MaxRequestBatch` messages**
  when `batchSize` is above the replayer's limit, where they failed with the server's `Exceeded MaxRequestBatch` error.
- **A NATS worker built on a replayer whose `AckWait` is under 2s logs one warning when it is built.**
  Nothing is rejected.
  With so short an `AckWait` a message can be redelivered before the worker first marks it in progress.
- **A `RetryBounded` NATS worker sends in-progress marks.**
  It sent none outside a gate hold.
  It now sends one for each fetched message, and one more for each message it still holds every third of `AckWait`.
- **In-progress marks that fail are logged as one Debug line with their number**,
  for each batch handed to the worker and each renewal, where every failed mark logged a line of its own.
- **A NATS worker that holds a fetched batch behind a closed gate asks the gate every `PollInterval`.**
  It asked at least every third of `AckWait` as well, which made a difference only for a `PollInterval` longer than that.
- **`replay.Worker.Stop` on a NATS worker waits for a fetch in flight to end**, where it cancelled the fetch.
  Nothing can cancel a fetch the worker now sends.
  The wait is up to about 250ms while the server answers and about 1.25s when it does not (both measured on one machine),
  and longer when the server's replies arrive late.
  Once the worker has seen the stop it starts no further fetch.
  `CQLClient.Close` stops its replay worker and its mirror replay worker one after the other,
  and waits that long for each of them that is a NATS worker.
- **A NATS worker fetch that ends with no reply from the server is logged as a suspected stall.**
  It is the worker's Error line for a failed fetch with an error text of its own,
  one every 1.35s per cluster while the server stays silent (measured, with the default `PollInterval`).
  Nothing else reports it: no metric counts it.
  A server whose replies are more than a second late produces the same line,
  and a stall that sets in after a delivery is not reported.
- **An idle NATS worker process sends about 7 pull requests a second, up from about 2**
  (7.0 and 2.5 measured over the first four seconds, with the default `PollInterval`).
- **`RetryBounded` on a NATS worker waits between the attempts of a failing message.**
  It asks the server to redeliver the message no sooner than `RetryDelay`, doubling with each delivery up to `MaxRetryDelay`,
  where it asked for redelivery at once.
  The delay is a floor: the retry runs when a later fetch has delivered the message.
  A failing message keeps its place in the consumer's `MaxAckPending` through those delays as well as through its attempts.
- **The NATS worker resets `{prefix}_replay_oldest_age_seconds` only when the cluster's backlog is empty.**
  It reset the gauge after every fetch that returned nothing and on every pass with the cluster's gate closed,
  so the gauge read 0 while a failing message waited for redelivery and throughout a gate hold.
  It now keeps the age of the last message taken until a read of the stream counts no message for the cluster,
  as the memory worker does.
  An alert on the age that never fired during an outage can start to fire.
  The gauge does not advance while nothing is taken,
  and a worker that cannot read the stream state never resets it.
- **`replay.Worker.SetMetrics` changes nothing on a worker that has been started.**
  It is a call to make before `Start`, which is when `NewCQLClient` makes it.
  On a worker that is running or has been stopped it returns without replacing the collector and logs nothing,
  where it replaced the collector under the worker's goroutines, a data race.
  A call made while `Start` or `Stop` is changing the worker's state waits for that change.
- **`replay.Worker.SetClusterNames` changes nothing on a worker that has been started.**
  It is a call to make before `Start`, which is when `NewCQLClient` makes it.
  On a worker that is running or has been stopped it returns without changing the names,
  where it wrote them under the worker's goroutines, a data race.
- **The NATS worker's log line for a message that does not decode reads `corrupt replay message could not be decoded`,**
  where it read `corrupt replay message terminated`.
  The level (`Error`) and the attributes are unchanged.
  The line is written whether or not the `Term` could be sent, so it no longer says the message was terminated.
- **A NATS worker logs a consumer it observes at its pending limit with messages waiting.**
  On the consumer read it makes at start and every 30 seconds,
  it logs one `Warn` on the first read that finds the consumer's limit positive,
  its pending count at or over the limit, and messages it has not delivered yet,
  and one `Info` on the first later read that no longer finds that.
  The lines carry the cluster, the priority and the three counts,
  and the `Warn` also names the settings the documentation describes for this state.
  A healthy, busy fleet whose messages in flight fill the limit while more wait logs the `Warn` too.
  A failed read logs neither line and leaves what was logged standing.
  The same three counts are exported as `{prefix}_replay_consumer_ack_pending`, `{prefix}_replay_consumer_max_ack_pending`
  and `{prefix}_replay_consumer_undelivered`.
  See [Failing messages and the consumer's pending limit](docs/replay-system.md#failing-messages-and-the-consumers-pending-limit).
- **`NATSReplayer.Dequeue` and `DequeueByPriority` refuse a batch size below 1**
  with `helix: dequeue batch size must be at least 1`, before any consumer is created.
  For a batch of 0 that error is Helix's own and no longer wraps the NATS client's error,
  which came only after the consumer had been created on the server and cached,
  and left one client subscription behind per call;
  a batch of -1 panicked in the client.
- **A `NATSReplayer` runs one retry policy: the first NATS worker built on it fixes the policy.**
  A later worker with the other policy is refused, in either order:
  `replay.NewNATSWorkerChecked` returns a `types.OptionError` on `WithRetryPolicy`,
  and `replay.NewNATSWorker` keeps that error, so `Start` returns it.
  A refused worker changes nothing on the replayer.
  The policy is fixed whether or not the first worker is started, and stays fixed after it stops,
  so changing the policy in one process needs every worker stopped and a new replayer.
  Such a pair used to be accepted:
  a `RetryWhileRetained` worker built after a `RetryBounded` one rewrote the consumers to unlimited deliveries,
  and a `RetryBounded` worker built after a `RetryWhileRetained` one dropped messages at its own count on consumers with no limit.
  **`NewCQLClient` with `WithMirrorReplayer` now fails** on a NATS replayer that already has a `RetryBounded` worker,
  with `start mirror replay worker:` wrapping that error,
  because the worker it builds runs `RetryWhileRetained` unless its options set `WithRetryPolicy`;
  built the other way round, the `RetryBounded` worker is refused.
  Workers on different replayers, in one process or several, are not affected.
  See [Retry Policies](docs/replay-system.md#retry-policies).
- **An iterator whose first page failed over returns both clusters' errors when the alternative then fails.**
  With `WithClusterReadTimeout`, a first page that expires is fetched from the other cluster.
  When that iterator's `Close()`, `Scanner().Err()` or `SliceMap()` then returns a cluster error or a rejected statement,
  the caller gets a `*types.DualClusterError` pairing the first cluster's `ErrClusterTimeout` with it, as a failing `Scan` does,
  so `errors.Is` now matches `ErrBothClustersFailed` and `ErrClusterTimeout` there;
  it used to be the alternative's error alone.
  A caller-context error is still returned on its own, and what each cluster records is unchanged.
  `Scanner().Err()` called after `Close()` now returns the error `Close()` returned.

### Fixed

- **A manual `Dequeue` no longer deletes messages on a bound stream that are not replay messages.**
  Its consumer filtered `{prefix}.*.{cluster}`,
  so on a stream whose subjects also cover other messages under the prefix, such as `{prefix}.audit.A`,
  it fetched them, reported them as corrupt and terminated them, which removes them from a work-queue stream.
  It now filters the cluster's high and low priority subjects and no other,
  written as two filter subjects, which needs nats-server 2.10 or later.
  `Dequeue` rewrites the durable `helix-worker-<cluster>` an earlier release created,
  and a process on an earlier release that shares it writes the old filter back the next time it writes the durable.
  Workers and `DequeueByPriority` were not affected.
- **A nil pointer argument no longer panics at replay admission.**
  A nil `*time.Time`, `*uuid.UUID`, `*netip.Addr` or `*replay.UUID`, or a nil pointer to any type with a value-receiver marshal method,
  panicked when a bundled replayer encoded it.
  On a leg `AdaptiveDualWrite` completed in the background, a capture admitted by a mirror publisher,
  or a failed mirror write handed to the mirror replayer, the panic ended the process.
  Every nil pointer is now replayed as NULL, which is how both drivers bind it.
- **A `*time.Time` in a zone whose offset has a seconds part replays as its instant.**
  It was carried as 16 bytes that neither driver binds to a timestamp, so its replay could never execute.
- **A replay message's declared batch length is checked before it is allocated.**
  A NATS worker allocated every statement a message declared before reading the first one,
  so a 23-byte message declaring 2^32-1 statements asked for about 160 GiB.
- **`CQLClient.Close` no longer closes the sessions while a replay attempt is still returning.**
  When another goroutine was already stopping the client's replay worker, `Close` returned from its own `Stop` at once
  and closed both sessions under the attempt.
- **A `replay.Worker.Stop` that races `Start` no longer returns before the worker's goroutines have finished.**
  It could return while `Start` was still launching them, and they then ran their shutdown after `Stop` had returned.
- **The memory worker no longer re-dispatches every gated retry on each poll.**
  Under `RetryWhileRetained`, every payload parked behind a closed gate took a retry-pool slot, a goroutine and a gate call each `PollInterval`,
  so the cost grew with the backlog an outage left behind,
  and a panicking gate logged one Error line per payload per poll.
  The retained scheduler now keeps parked payloads on its own goroutine
  and asks the gate once per cluster per `PollInterval` while it stays closed.
  The gate is therefore also called on that scheduler goroutine, which both clusters share,
  so a gate that blocks stalls both clusters' retries.
  When the gate reopens, each released payload is checked twice, once by the scheduler and once before its attempt.
- **A NATS worker whose batch size is above the replayer's `WithMaxRequestBatch` fetches again.**
  The server refused every pull of such a worker, so it replayed nothing and logged an error for each attempt.
  Every pull is now capped at the replayer's own limit.
  The cap reads the replayer's configuration and not the consumer,
  so a consumer whose limit another process lowered still refuses a larger request:
  every process that shares a stream must set the same `WithMaxRequestBatch`.
- **The NATS worker's replay queue depth gauge keeps updating while a fetched batch is held or slow.**
  The depth was read by the goroutine that fetches and replays,
  so the gauge froze for as long as a fetched batch waited behind a closed gate, or one attempt took.
  Each cluster's depth is now read once a second on a goroutine of its own.
  The gauge still changes only when a read succeeds.
- **A NATS worker no longer waits about a second on an empty queue or a partial batch.**
  The server held a fetch it could not fill for 0.9s.
  A low-priority backlog behind an empty high-priority queue paid that once per batch,
  and a batch smaller than the batch size reached the executor 0.9s after it was fetched.
  The worker now asks the server to hold such a fetch for 250ms.
  Measured on one machine against a server in the same process:
  1000 low-priority messages in batches of 100 drained in 9.0s and now drain in 2.5s,
  and three stored messages reached the executor 0.9s after the worker started and now reach it after 0.25s.
  `Dequeue` and `DequeueByPriority` keep their one-second fetch.
- **A NATS worker keeps a fetched batch in progress for as long as it holds it.**
  Outside a gate hold, a message was marked in progress once, just before its own attempt,
  and only under `RetryWhileRetained`.
  A batch that took longer than `AckWait` was therefore redelivered while the worker was still working through it:
  its messages were attempted twice, and under `RetryBounded` each had spent a delivery.
  Every message of a batch is now marked when the batch is handed to the worker,
  and the mark is renewed every third of `AckWait` on a goroutine per cluster until the message is settled,
  under both retry policies.
  A message the worker holds is redelivered only when no mark for it reaches the server for a whole `AckWait`.
  The time before the hand-over is not covered:
  the rest of the fetch, the decoding of the batch and any `WithOnCorruptMessage` callback it causes.
  `AckWait` must still be longer than that, and every process that shares a stream must set the same `WithAckWait`.
- **A replay worker that takes the client's collector reports the optional replay series to it.**
  `NewCQLClient` hands its `WithMetrics` collector to a worker it was given through `WithReplayWorker`,
  when that worker was built without `WithWorkerMetrics`.
  Such a worker sent that collector the base replay series only:
  the calls of `types.ReplayBacklogMetrics` and `types.ReplayStreamMetrics` went to a no-op,
  with no error and no log line.
  On `contrib/metrics/vm` that left `{prefix}_replay_oldest_age_seconds` exported at a constant 0,
  and left `{prefix}_replay_worker_dropped_total` and the NATS worker's `{prefix}_replay_corrupt_total`,
  `{prefix}_replay_term_failed_total` and `{prefix}_replay_evicted_total` absent.
  The age gauge now carries the age, and each counter appears the first time it is counted,
  so an alert on the age gauge that never fired on this wiring can start to fire, which is the alert working.
  A worker built with `WithWorkerMetrics`, and the worker `WithAutoMemoryWorker` builds, were not affected.
- **`NATSReplayer.Enqueue`, `Pending` and `PendingByCluster` no longer wait while a consumer is being created.**
  A fetch that has to create its consumer holds the replayer's lock until the server has answered,
  and those three calls took the same lock to see whether the replayer was closed.
  So a write whose failed leg was being enqueued could wait out a slow consumer creation,
  and only then begin the publish that `WithPublishTimeout` bounds.
  The three calls now read the closed state without the lock.
  Every fetch, `Close` and building a `RetryWhileRetained` worker on the replayer still wait for a creation in flight.
- **A NATS worker's `Stop` no longer waits for a manual `Pending` or `PendingByCluster` to return.**
  The replayer reads the stream's state one call at a time,
  and a call that waited for another call's read went on waiting after its own context had ended.
  So a worker's depth read or eviction poll, which `Stop` cancels,
  held `Stop` until a manual call on the same replayer returned, for as long as that call's deadline allowed.
  `Pending`, `PendingByCluster` and the worker's reads now stop waiting when their context ends,
  and return `helix: failed to get stream info` wrapping the context's error,
  the error a read whose context had ended already returned.
  A call that finds no read in flight behaves as before.
  `Stop` still waits for a consumer creation in flight on the same replayer.
- **A NATS consumer created before a `RetryWhileRetained` worker was built no longer keeps its delivery limit.**
  A replayer that had already fetched through a manual `DequeueByPriority` had created that consumer then,
  with `WithMaxDeliver` as the delivery limit, and went on using it as created.
  Under a `RetryWhileRetained` worker built on that replayer afterwards,
  the server stopped delivering a message once it had been delivered that many times:
  unless the worker had dropped the message itself by then, no further attempt ran and `OnDrop` was never called for it.
  Building such a worker now makes the replayer write each of its consumers again at the next fetch from it,
  with unlimited deliveries and the worker's redelivery schedule.
  Until that fetch a consumer keeps its earlier limit.
  Every `RetryWhileRetained` worker built on a replayer causes that one write per consumer,
  a second worker on the same replayer included, and the schedule written is that of the worker built last.
- **A NATS worker releases the dead-letter count of a message the stream no longer holds, without `WithEvictionWatch`.**
  Under `RetryWhileRetained` the worker counts dead-letter verdicts per stream sequence.
  A count was released when the worker sent the message's `Term` or replayed it,
  and only under `WithEvictionWatch` when the stream's first sequence passed it,
  so without the watch the count of a message another process settled, or the stream removed,
  stayed for the life of the process.
  Each successful read of a cluster's queue depth now releases every count below the stream's first sequence,
  with or without the watch, from the reply that read already receives.
  A count above the first sequence stays until the first sequence passes it.
  A message the stream removes while the worker is executing it, by a purge, `MaxAge` or a limit, loses its count too:
  the verdict on that delivery starts a new count,
  so under a `WithMaxAttempts` above 1, a verdict that would have spent the budget NAKs the message instead of terminating it,
  and no `OnDrop` call or drop count follows for it.
  Under `WithEvictionWatch` that was already the case.
  The counts are keyed by stream sequence only,
  so stop every worker on a stream before deleting and creating it again or restoring it:
  see [Recreating or restoring the replay stream](docs/replay-system.md#recreating-or-restoring-the-replay-stream).
- **A `NATSReplayer` that `NewNATSReplayer` did not build returns errors where it panicked.**
  `Enqueue`, `Dequeue` and `DequeueByPriority` on such a replayer, the zero value included,
  return `helix: NATS replayer not initialized, use NewNATSReplayer`, as `Pending` and `PendingByCluster` already did;
  a closed one still returns `ErrSessionClosed`.
  `NewNATSWorkerChecked` refuses it with an option error on `replayer`,
  and `NewNATSWorker` keeps the not-initialized error for `Start`.
  A worker built on it started and then panicked on its own goroutine, which ended the process.
- **A `replay.NewNATSWorker` that keeps an error for `Start` leaves the replayer as it was.**
  With a nil execute function, for example, it installed its corrupt-message observer on the replayer,
  and under `RetryWhileRetained` its redelivery schedule, which also dropped the replayer's cached consumers,
  although `Start` would refuse the worker.
- **A replay worker's retry delays no longer overflow near the largest duration.**
  Both workers doubled a delay before comparing it with `WithMaxRetryDelay`,
  and nothing bounds that maximum from above,
  so with a maximum above about 146 years a large delay wrapped:
  the wait before a failed payload's next attempt came out negative and then zero,
  and a `RetryWhileRetained` NATS worker's redelivery schedule,
  which its replayer sends as the consumers' `BackOff`, held a negative step followed by zeros.
  A delay now becomes the maximum once doubling would pass it.
  Delays that did not overflow are unchanged.

### Documentation

- **`OnDrop`, `OnCorruptMessage` and the replay drop and stream counters now say what a report means.**
  A NATS worker's `Ack` or `Term` is sent when the client call returns nil:
  it is handed to the client's publish path, which may buffer it, and the server does not confirm it.
  On the NATS worker `OnDrop` and the worker drop counters therefore count reports, not messages:
  under `RetryWhileRetained` a `Term` that never reaches the server brings the message back,
  which can be reported a second time and can still be replayed after it was reported.
  A drop can also go unreported, when the process stops between the `Term` and the callback,
  or when the stream removed the message while the worker was executing it,
  and under `RetryBounded` a message is given up without a report
  when the last delivery the server permits ends without an attempt.
  A dead-letter store fed by `OnDrop` needs an insert that is idempotent on the payload, and it is not a complete record.
  `OnCorruptMessage` and `{prefix}_replay_corrupt_total` count deliveries that did not decode,
  whether or not the `Term` could be sent;
  `{prefix}_replay_term_failed_total` counts `Term`s the client could not send, not ones lost after;
  and the eviction count of `WithEvictionWatch` can be low as well as high.
  The memory worker reports each payload it gives up on once.
  The behaviour is not new; the documentation said "once" and "permanently".
- **The replay docs describe how messages that keep failing fill a NATS consumer's pending limit.**
  Under `RetryWhileRetained` a message that keeps failing stays pending for as long as the stream retains it,
  unless the classifier dead-letters it,
  and once a consumer's pending count reaches its `MaxAckPending` the server delivers no new message from it.
  A new section states the condition
  and what `WithMaxAckPending`, `WithMaxRetryDelay`, `WithReplayClassifier` and `RetryBounded` do and do not do to it:
  see [Failing messages and the consumer's pending limit](docs/replay-system.md#failing-messages-and-the-consumers-pending-limit).
  None of them guarantees progress for new messages.
- **The replay docs say that NATS workers sharing a collector share its consumer gauges.**
  The four consumer series carry no label for the worker,
  so two NATS workers that report to one collector write the same series:
  on one replayer a stopped worker's withdrawal lasts until the other's next read,
  and on replayers of different streams each read overwrites the other's values.
  Give each such worker its own collector, or let only one of them report the consumer gauges.
  A client hands its `WithMetrics` collector to both its replay worker and its mirror replay worker
  unless they were built with `WithWorkerMetrics`;
  with NATS workers on replayers of different streams,
  pass `WithWorkerMetrics` in the worker options of `WithMirrorReplayer`.
  See [Monitor Replay Queue Depth](docs/replay-system.md#5-monitor-replay-queue-depth).

## [1.12.0] — 2026-11-14

### Added

- **`Query.ScanVerified(accept)`, `Query.ScanVerifiedContext(ctx, accept)`, and `ErrReadRejected`**,
  a caller-verified single-row read.
  `accept` scans the row a cluster returned and reports whether it is acceptable;
  on a rejected row, or on not-found, Helix reads the other cluster once and calls `accept` with that row.
  A read that obtains no accepted row returns `ErrReadRejected`.
  It is for a caller that can recognise a stale row after a dual write reached only one cluster.
  See the [FallbackRead Guide](docs/fallback-read.md#scanverified-caller-verified-rows).
  Code that implements `helix.Query` itself, such as a hand-written or generated mock, must add the two methods.
- **`policy.NewStickyReadChecked` and `policy.NewPrimaryOnlyReadChecked`**,
  error-returning constructors that reject an unknown `WithPreferredCluster` cluster
  and a negative `WithStickyReadCooldown` or `WithPrimaryOnlyRecoveryTimeout`
  instead of silently falling back to the legacy default.
- **A nightly-only e2e tier running one ScyllaDB cluster of two nodes at replication factor 2**
  (`make test-e2e-multinode`), which pins the boundary the single-node tiers cannot express:
  one node failing inside a cluster must not be escalated to a cluster-level failover.

### Changed

- **`CQLClient.Close` stops the recovery probe first,**
  together with the topology watcher and the auto-refresh detector,
  instead of after the replay worker.
  A probe that succeeds while Close waits for in-progress writes
  and drains the mirror can no longer release a degraded cluster
  back to replay midway through shutdown.
- **The `test/` tree moved to `internal/test/`.**
  The simulation, e2e, integration, and testutil packages are no longer
  importable from outside the module.
  `gorelease` reports these as removed packages for this release;
  that is expected and accepted.

### Fixed

- **A `NewCQLClient` that fails to start its replay worker now waits for the topology watcher goroutine to exit before returning,**
  instead of only cancelling it.
  A `TopologyWatcher.Watch` call that never returns now blocks that failed constructor,
  as it already blocks `Close`.
- **`replay.WithHighPriorityRatio` and `replay.WithStrictPriority` now take effect on `NewMemoryWorker` and `NewMemoryWorkerChecked`,**
  instead of being silently ignored by the memory backend.
  They override any `WithMemoryHighPriorityRatio` / `WithMemoryStrictPriority`
  the wrapped `MemoryReplayer` was itself built with,
  including when left at their defaults.

## [1.11.0] — 2026-09-20

### Added

- **`types.ErrStatementRejected`**, a new sentinel marking a driver error
  where the cluster's coordinator rejected the statement itself —
  not a connectivity or health problem.
  Both bundled adapters (`adapter/cql/v1`, `adapter/cql/v2`) wrap CQL protocol error codes `0x2000` (syntax), `0x2100` (unauthorized), `0x2200` (invalid, including an unconfigured table), and `0x2300` (config) in this sentinel.
  The driver error stays reachable through `errors.Is`/`errors.As`.

### Changed

- **The bundled v2 driver moves to `v2.7.3-otter`,
  which repairs three connection-pool defects that never healed on their own.**
  A connection that died between being established and being added to its pool stayed
  there as a dead slot: it counted toward the pool's size, so no refill was ever due,
  the host stayed up, and `Pick` preferred it because all of its streams were free.
  With one connection per host, every query to that host then failed with a closed-connection
  error until the pool was torn down for some unrelated reason —
  a per-host fault that presents as a cluster fault, and can trip a circuit breaker
  and move a sticky read for good.
  The other two: a connection removal that landed while a fill cycle held the gate left no
  refill obligation behind, and a fill result was published against the host rather than the
  pool it ran on.
  A fourth fix, a panic on a non-positive speculative-execution delay, does not reach helix,
  which exposes no speculative-execution setting.

- **The memory replay worker now runs one dequeue loop per cluster**, the way the NATS worker already does.
  It ran a single loop for both clusters,
  so a target that hung held the healthy cluster's payloads behind it for one attempt timeout each —
  at most the shorter of `WithExecuteTimeout` (30s by default) and `helix.WithClusterWriteTimeout`.
  A backlog of 1000 payloads behind a hung cluster therefore took hours to drain at the default timeout;
  it now drains at full speed.
  No API or option changes, and the public `Dequeue`/`TryDequeue` rotation is unchanged.
  Two couplings remain on purpose.
  The 100-slot retry pool is still shared,
  so when *both* clusters are failing a hung cluster's retries can still delay the other's under `RetryWhileRetained`,
  or drop them with the reason `retry_pool_saturated` under `RetryBounded`.
  Queue capacity is still shared,
  so a hung cluster's backlog can reach the limit on its own and make the healthy cluster's enqueues fail with `types.ErrReplayQueueFull` —
  size the queue for the worst cluster, not the average one.
- **Replay to a cluster the write strategy reports degraded is now held back.**
  The gate the client installs on the worker it builds for `WithAutoMemoryWorker` consulted the drain state and `WithReplayGate` only,
  so a cluster `AdaptiveDualWrite` had already marked degraded was still replayed to.
  Such a cluster now receives no replay until the strategy recovers it,
  which stops the worker spending attempts, log volume and (under `RetryBounded`) the payload's attempt budget on a cluster already known to be bad.
  The per-cluster dequeue loops above are what keep a hung cluster away from its sibling;
  this gate and those loops are complementary, not alternatives.
  A latched cluster keeps receiving replay on purpose, so the `ForceDegrade`, drain, `ForceRecover` workflow still finishes.
  The rule applies only where the client also runs the recovery probe for the strategy —
  two clusters, a strategy that reports degradation, and no `WithRecoveryProbeDisabled` —
  because the probe is the only release path that does not depend on caller traffic.
  Nothing is lost or charged while a payload waits: it keeps its queue slot, counts no attempt, and consumes no retry window.
  Three consequences to plan for.
  The drain now starts when the strategy leaves degraded rather than the moment the cluster answers,
  which is at least about 10 seconds later with the default probe interval and recovery threshold.
  With `ExcludeWhileReplayBacklog`, reads stay off the cluster until the strategy recovers *and* the backlog drains,
  where the backlog used to drain immediately.
  And where the other cluster holds no write sample or is itself degraded,
  a probe must return in under 100ms to earn recovery credit at all,
  so a cluster answering more slowly than that stays degraded until caller traffic resumes or `ForceRecover` is called.
  A worker supplied through `WithReplayWorker` is unaffected, as before;
  `docs/replay-system.md` shows the equivalent `replay.WithClusterGate` written by hand.
- **A rejected statement on a read no longer triggers failover or trips a circuit breaker.**
  Previously such an error looked like any other cluster fault:
  it moved `ReadStrategy`'s preference, called `FailoverPolicy.RecordFailure`, and could open a `CircuitBreaker` or `LatencyCircuitBreaker`.
  Callers who previously saw a failover or a breaker trip on a bad statement now get the error back directly, on the first read, with one read-error metric for the cluster that returned it —
  no failover, no breaker state change, no auto-refresh impact.
  FallbackRead and normal failover fold a rejection on the alternative cluster the same way they already fold an unreachable alternative.
  See `docs/strategy-policy.md` for the full contract.
  On the write path, a rejected statement on a write leg is still replayed.
- **A rejected statement no longer degrades a cluster under `AdaptiveDualWrite`.**
  A write leg that fails with `types.ErrStatementRejected` used to count as a strike,
  so malformed CQL, or a staggered schema migration where one cluster still rejects a new table,
  could degrade a healthy cluster and make `Strict()` writes skip it.
  Such a leg now records no strike, and it neither clears the cluster's slow strikes nor earns it recovery credit.
  It is still a write error and is still replayed.
- **A write leg to a draining cluster now counts as skipped on every path.**
  With `AdaptiveDualWrite` and the draining cluster also degraded,
  its leg used to show up in `{prefix}_write_async_total`;
  it now shows up in `{prefix}_write_skipped_total` instead,
  and its replay is enqueued at once rather than when the background leg reports.
  The leg never reached the cluster either way, so the caller's result is unchanged.
- **A write refused because both clusters are draining is now counted.**
  Each leg adds one to `{prefix}_write_total` and one to `{prefix}_write_skipped_total`,
  for plain and `Strict()` writes alike.
  Previously a plain write counted nothing and a strict write counted only `write_skipped`,
  so dashboards undercounted writes during a full drain.
  The errors returned (`ErrBothClustersDraining`, or a `DualClusterError` for a strict write) are unchanged,
  and nothing is replayed.
  `write_skipped` needs a collector implementing `types.StrictMetrics`, as the bundled `contrib/metrics/vm` one does.

### Fixed

- **A failed batch read through `adapter/cql/v1` is no longer reported as a success.**
  gocql v1 has no batch call that returns an iterator,
  so the v1 adapter executed the batch and returned an empty iterator, discarding the execution error:
  `Close`, `SliceMap` and `Scanner().Err()` all answered nil.
  A batch that never reached the cluster, timed out, or was rejected therefore looked like an empty result set to the caller,
  and counted as a read success for the cluster's health:
  the read strategy was told the read succeeded, and the failover policy recorded a success.
  The iterator now carries the execution error
  and returns it from `Close`, from `SliceMap`, and from its scanner's `Scan` and `Err`,
  mapped like every other v1 adapter error,
  so a rejected statement arrives as `types.ErrStatementRejected`
  and an unreachable cluster as `types.ErrClusterUnreachable`.
  `adapter/cql/v2` already behaved this way; this closes a v1-only divergence.
  A caller who ignored the iterator's error will now see batch failures surface where they previously passed silently.

### Documentation

- **`LatencyCircuitBreaker`'s latency threshold and the per-leg read deadline interact.**
  `RecordLatency` needs a read that *succeeds* slowly, so a leg `WithClusterReadTimeout(d)`
  cuts off is counted as an ordinary hard failure instead. Setting `absoluteMax` at or above
  `d` therefore leaves the latency branch dead and the policy behaving exactly like
  `CircuitBreaker` — failover still works, but nothing is gained and no warning is emitted.
  Documented in `docs/strategy-policy.md`, `docs/auto-recovery.md` and both options' Godoc.
- **Two paths never produce a latency sample.** Iterators report at `Close()`, which has no
  single sample and always calls `RecordSuccess`; no write path consults the `FailoverPolicy`
  at all, so `WithClusterWriteTimeout` can never trip a breaker.
- **What a `DualClusterError` means for a write.**
  No cluster confirmed the write and Helix does not replay it,
  but a leg that timed out or was cancelled may still have applied it,
  so the caller must retry idempotently or check first.
  With `SyncDualWrite`, if the first leg fails and the caller's context has ended by then, the second leg is not sent:
  the write returns `DualClusterError`, nothing is replayed, and the unsent leg is not counted as caller-expired.
  Documented in `docs/strategy-policy.md`, `docs/strict-write.md`, the package overview, and the Godoc of `DualClusterError`, `SyncDualWrite.Execute` and `Query.Exec`.
- **What waiting on a rejected statement costs.**
  A write leg rejected for an unconfigured table is retried only while the payload is retained, and is dropped after that.
  Until then it holds replay capacity like an outage backlog, and once backoff saturates it retries at `MaxRetryDelay` with a `Warn` line per attempt.
  Documented in `docs/replay-system.md`, next to the advice not to dead-letter `0x2200`.
- **How the memory replay worker behaves against a hanging or recovering cluster.**
  First attempts run one at a time on a single loop that serves both clusters,
  so a cluster that hangs rather than failing fast
  holds replay to the other cluster for up to one attempt timeout per payload.
  The gate on a client-built worker follows drain state and `WithReplayGate`, not `AdaptiveDualWrite`'s degraded state.
  After a fast-failing outage, up to 100 retries can reach the cluster at once when it returns;
  `WithReplayGate` is the way to hold replay back.
  Documented in `docs/replay-system.md`, which previously said a failing payload never blocks the other cluster's.
- **A `replay_dropped` from a `NATSReplayer` publish timeout is possible loss, not certain loss.**
  A publish made while the NATS client is reconnecting stays in its reconnect buffer
  and is sent once the connection returns, so a payload counted as dropped during a short NATS outage may still be replayed.
  Documented in `docs/replay-system.md` and `docs/cluster-events.md`.

## [1.10.2] — 2026-09-15

### Fixed

- **`v1.UnwrapSession(nil)` no longer panics.** Both adapters shipped this helper
  dereferencing the pointer it was handed. v2 gained a nil guard, and the "may be nil"
  wording for the parameter, in v1.5.3; v1 was missed and kept panicking. v1 now agrees
  and returns nil, and its doc comment, which promised a session unconditionally, was
  corrected to match. Note that the panic does not disappear so much as move: a caller who
  unwraps nil and uses the result still panics, now at the first use of the returned
  `*gocql.Session` rather than at the unwrap.

- **`MemoryReplayer.Close` now releases callers blocked in `Dequeue`.** `Close` stored a flag
  and left the payload channels open, deliberately, so that a concurrent `Enqueue` could not
  panic on a closed channel. The side effect was that a caller already parked in `Dequeue`'s
  blocking select never woke: it stayed there until its context was cancelled or a payload
  arrived, even though `Dequeue` documents returning false once the replayer is closed and
  empty. A consumer loop driven by `context.Background()` hung for good. `Close` now also
  closes a separate `done` channel, once, and `Dequeue` waits on it — draining whatever is
  still queued before it reports completion, since a closed replayer is not necessarily a
  drained one. The payload channels are still left open, so the `Enqueue` safety that
  motivated the original design is unchanged. Helix's own replay worker never took this path,
  so this reaches callers using `MemoryReplayer` directly.

### Changed

- **`AdaptiveDualWrite` samples latency through its own clock seam.** The strategy already
  injected its hysteresis clock; latency measurement called `time.Now` directly, which left
  every threshold test simulating latency by sleeping for it. Sampling now reads an internal
  per-cluster clock that defaults to the same monotonic source, so behaviour is unchanged for
  every caller. The seam is per-cluster because the two legs run concurrently: a single shared
  counter could not attribute a duration to one of them. Replacing `time.Since` on a
  `time.Time` with an int64 subtraction also made the healthy dual-write path measurably
  cheaper — `BenchmarkAdaptiveDualWrite_Execute_BothHealthy` moved from 419 to 390 ns/op and
  `..._ExecuteStrict_BothHealthy` from 432 to 401 ns/op, each the median of five runs.

## [1.10.1] — 2026-09-13

A maintenance release. `gorelease` reports it as a patch: no exported API changes. There is
one narrow behavior change in strict-write leg accounting; the rest is documentation the
public options were missing, plus internal consolidation of the read and write reporting
paths so the two can no longer drift apart.

### Behavior change

- **A strict write now classifies its legs before it reads the clock**, where it previously
  read the clock first. Both write paths report through one helper, which had to pick an
  order. Two consequences, neither of which changes the error a caller receives:

  *Reported timings move by the cost of classifying both legs.* One timestamp serves both
  legs, so that cost now lands in `ObserveWriteDuration` for each of them — including a leg
  that succeeded — and in the stored success and failure timestamps, of which the
  last-success one is an input to the auto-refresh detector.
  Classification is `errors.Is` over the leg's error, so this is normally bookkeeping-sized;
  an error whose `Is` or `Unwrap` chain is expensive makes it larger. Ordinary writes reach
  this, not just exotic ones.

  *A leg the strategy never dispatched can change classification.* Such a leg is judged
  against the context as it stands when classification runs, so one that fails without a
  Helix sentinel can move between the failed and caller-cancelled kinds, which decides
  whether `IncWriteError` fires for it. A dispatched leg keeps the cancellation provenance
  recorded when it returned, and the bundled strategies' own skips (`SyncDualWrite` after
  cancellation, `AdaptiveDualWrite` for a degraded cluster) classify stably, so reaching
  this one needs a custom `StrictWriter`.

### Changed

- **Both write paths report through one helper.** `executeDualWrite` and
  `executeStrictDualWrite` each classified both legs, recorded their metrics and reported
  them to the observation hub in eight near-identical lines that differed only in where the
  clock was captured. Each path keeps its own aggregation, which genuinely differs — the
  replaying path tests the classified kinds because replay can carry an unacknowledged leg,
  while strict tests the raw results because nothing will. See **Behavior change** for what
  unifying the reporting moved.

- **Every read failover passes through one gate.** `executeRead` now calls the same
  failover-target helper the iterator's first page already used, so the override and
  strategy gatings cannot diverge.

- **The observation hub's failover gate is a constructor argument.** It was a field left nil
  and patched by wiring on the next line, which made its nil branch unreachable.

### Fixed

- Two latent races in the test suite. A gated replay batch test sent on a channel its worker
  might already have stopped reading, which hangs until the package timeout — this is what
  failed in CI. A topology-watcher test's only synchronisation point was equally satisfied by
  a goroutine that had not started yet, so it asserted against a warning nothing had written;
  its wait was bounded, so it failed rather than hung. No production code was involved.

### Documentation

- **Every option `NewCQLClient` can reject now says so in its own Godoc.** Eleven did not:
  `WithAckMode`, `WithBehaviorProfile`, `WithTimestampProvider`, `WithClusterNames`,
  `WithReplayer`, `WithReplayWorker`, and the five `WithAutoRefresh*` overrides. The wording
  matches the `Validation` column of `docs/configuration.md`. `WithTimestampProvider` is the
  one worth reading: a provider returning zero is refused because both drivers treat a zero
  value as unset and substitute their own process clock as the frame is written, so a
  replayed write would carry the time it was replayed rather than the time it was first
  issued — which is what decides last-write-wins between the clusters.

- **`WithReplayer` and `WithReplayWorker` state that they cannot be combined with
  `WithAutoMemoryWorker`.** The exclusion binds all three but was recorded only on
  `WithAutoMemoryWorker`, both in Godoc and in the configuration table.

- **`LoggerConfigured` no longer claims a role it does not have.** Its Godoc on
  `CircuitBreaker` and `AdaptiveDualWrite` said it exists so the client can apply the same
  auto-injection guard it uses for metrics. The client asks `MetricsConfigured` through
  `Instrumentable` before injecting a collector, but asks nothing before injecting a logger:
  `SetLogger` lets an explicit choice win by itself. The method is unchanged.

- **`LatencyCircuitBreaker`'s type doc describes its nil-guarded wrappers rather than listing
  them.** The list had drifted: `FailoverBelowThreshold`, `TryBeginFailoverProbe` and
  `CompleteFailoverProbe` forward like the rest and were never added to it. The doc now also
  states why such a wrapper cannot simply be deleted: the embedded `*CircuitBreaker` may be
  nil, so method promotion would panic where the wrapper returns a zero value or
  safely does nothing.

## [1.10.0] — 2026-09-09

A correctness release. The themes are dual-write data integrity (a background leg could
observe a caller's reused buffer, and a NULL blob was replayed as an empty one), read
accounting (iterator reads were invisible to the metrics and to the failover policy), a
`Close` that could hang or leave a session open, and the v2 CQL adapter's fork pin moving to
`v2.7.0-otter`, which fixes a panic that froze ring maintenance for the life of a session.

It is a MINOR release by intent. The one change `gorelease` reports as incompatible is the
renumbering of `types.ProbeOutcome`, which affects only a caller that persists the underlying
integers — see **Behavior change** below.

### Added

- `helix.FailoverProbeScheduleReporter`, an optional interface a `FailoverPolicy` can
  implement to tell the client whether a recovery probe is scheduled at all. Both bundled
  breakers implement it through the new `policy.CircuitBreaker.ProbeScheduled` and
  `policy.LatencyCircuitBreaker.ProbeScheduled`. It backs the startup warnings for a vetoed
  cluster that no probe can reopen; a policy that does not implement it is unaffected.

### Behavior change

- **`types.ProbeAbandoned` is now the zero value of `types.ProbeOutcome`**, ahead of
  `ProbeSucceeded` and `ProbeFailed` (the integers move: 2→0, 0→1, 1→2). The most permissive
  outcome used to be the one a caller got for free, so a `FailoverProbeReporter` consumer that
  left the outcome unset closed an open circuit breaker on a probe that had never succeeded.
  All three names are unchanged and code that reports an outcome by name is unaffected; only a
  caller that persists or transmits the underlying integers needs to look.

- **`WithAdaptiveFireForgetLimit` now bounds the replay admissions** a degraded cluster's
  background writes wait in, not only the writes themselves. A leg previously released its slot
  before reporting its failure, so with a blocking `Enqueue`, 32 writes under a limit of 4 left
  32 goroutines and 32 payloads waiting at once. A leg now holds its slot until its completion
  callback returns; a write that finds every slot held is dropped as before (`ErrWriteDropped`,
  which the client replays) and its payload is admitted on the caller's goroutine, so a slow
  `Enqueue` is felt by the caller instead of accumulating goroutines behind it.

- **`Scanner().Err()` now ends the read exactly as `Close` does**, so a consumer that drains
  with `Scanner()` and never calls `Close()` no longer leaves a failing cluster with a clean
  record. See **Fixed** for the accounting this restores.

- **`WithMaxDeliver` is now checked where the value is used** rather than at every
  `NewNATSReplayer`. It is the delivery budget only under `RetryBounded`; the default
  `RetryWhileRetained` overwrites the consumer's `MaxDeliver` with -1. `NewNATSReplayer` now
  accepts any value, and a worker built with `RetryBounded` over a replayer whose `MaxDeliver`
  is not positive reports it — from `NewNATSWorkerChecked`, or from `Start` on a worker built
  with `NewNATSWorker`. A consumer created outside a worker is refused on the same rule.

### Fixed

**Dual writes**

- Byte-slice arguments are now copied before a dual write is dispatched, so a background leg
  can no longer marshal a buffer the caller reused after `Exec` returned. The leg then reported
  success and the correct replay snapshot was discarded, leaving the two clusters with
  different data. A write with no bytes to copy allocates nothing extra.
- A `[]byte(nil)` argument (a NULL blob) is replayed and mirrored as NULL instead of an empty
  value; `cloneArgs` copied it into a non-nil zero-length slice, which the driver encodes
  differently.
- A leg that fails while the caller is still waiting is the cluster's failure even when the
  caller's context ends before the sibling leg returns. Both legs were previously classified
  after joining, so a fast refusal on one cluster was reclassified as the caller's alongside a
  slow sibling: that cluster recorded no write error, took no `AdaptiveDualWrite` strike, and
  the write returned `*types.DualClusterError` instead of falling back to fire-and-forget with
  replay.
- `AdaptiveDualWrite` recovers both clusters after they were degraded together by slow writes.
  Recovery credit was judged against the sibling's stale slow sample, so every fast write
  measured "fast against stale slow", failed the delta check, and earned nothing — both
  clusters stayed in fire-and-forget until `ForceDegrade`/`Reset`. A successful background
  write now records its latency whether or not it earns credit, a write under `minFloor` earns
  credit on its own against a degraded sibling, and a recovered cluster drops the sample it
  took while degraded.
- `AdaptiveDualWrite`'s degrade hysteresis is measured on a monotonic clock. A backward wall
  clock step made the interval since the last recovery negative, so a degrade hours later was
  classified as a re-degrade: doubled dwell, and `write_flapping` for a cluster that had not
  flapped.
- `WithAdaptiveMinDegradedDwell` on its own now switches on the re-degrade backoff. The window
  and cap are derived as four times the minimum dwell unless `WithAdaptiveRedegradeBackoff`
  sets them; previously a caller who set only the dwell got the hold on recovery but
  `write_flapping_total` could never fire. Defaults are unchanged.
- `AdaptiveDualWrite.ForceDegrade` logs the operator latch it sets on an already-degraded
  cluster, with `alreadyDegraded=true`. The call reported only through the healthy-to-degraded
  transition, so isolating a cluster that had just degraded on its own was invisible while the
  latch quietly turned off automatic recovery.
- `Close` no longer hangs after a `Replayer.Enqueue` or auto-refresh `FailureClassifier`
  panicked while a background write leg reported its failure. The leg's registration is now
  released on every exit from the completion callback.

**Reads and iterators**

- `Scan` and `MapScan` send a query carrying a `PageState` token to the cluster that issued it,
  as `Iter`, `SliceMap` and `SliceScan` already did. A page resumed with `Scan` went wherever
  the read strategy pointed, so a driver that rejects the foreign cursor charged one read error
  and one breaker failure per resumed page, and one that accepts it returned rows from the
  wrong cursor. The paging rule now lives where every entry point resolves its read options.
- Reads made through an iterator appear on `read_total`, `read_duration_seconds` and
  `read_errors_total`. `IterContext`, a batch's `IterContext` and both batch CAS entry points
  counted nothing, so a cluster failing only its iterator reads showed a flat error counter
  against a `read_total` that never moved. An iterator's duration spans open to close; a
  bounded first page still observes its own leg and its close adds no second sample.
- A second `Scanner().Err()` call no longer panics. Both drivers release their iterator inside
  their own `Err` and dereference it unguarded next time, so logging the error and then
  returning it crashed the caller's process. `Err` is now idempotent and the read is still
  reported exactly once.
- A cluster error reported when an iterator closes moves the read strategy's preference only
  where a failing `Scan` would have been allowed to fail over — the close path skipped the
  `ShouldFailover` gate and the drain check. The close still never fails over.
- A read failover the client refuses no longer moves the read strategy's preference, so
  `read_preferred` and `read_route_changed` keep describing where reads actually go. The drain
  gate and the context check now run before `ReadStrategy.OnFailure` is consulted.
- The context bounding an iterator's first page under `WithClusterReadTimeout` no longer
  returns an error from `Err` while `Done` is still open — a disagreement `context.Context`
  forbids, which a driver that polls `Err` would act on.
- `RoundRobinRead`'s first `Select` returns cluster A; the counter was read after the
  increment.

**Sessions**

- `RefreshSession` and `SwapSession` no longer leave a session nobody closes when the client is
  closed mid-swap. The closed flag is re-checked after the swap, and a swap that finds the
  client closed retires the holder it installed, closes the session, and returns
  `types.ErrSessionClosed`.
- `RefreshSession` no longer charges its own teardown of the old session to the cluster. Reads
  still in flight on the closed session failed with "session closed" and reached
  `FailoverPolicy.RecordFailure`, which could open the breaker on a cluster that had just been
  given a healthy session. A holder is marked retired the moment it is uninstalled: its
  outcomes still update session stats and read metrics but reach neither the failover policy
  nor the read strategy, and a probe caught this way settles as `ProbeAbandoned`.

**Replay**

- `Worker.Stop` — and so `CQLClient.Close` — returns as soon as the worker's remote calls
  honour cancellation, instead of waiting out the in-flight attempt (30s by default) and the
  stream lookup behind it. This covers both the NATS and the memory worker; a cancelled
  attempt is NAK'd for immediate redelivery (NATS) or reported through `WithOnDrop` with reason
  `shutdown` (memory), and is counted as neither a replay error nor a delivery. An
  `ExecuteFunc` that ignores its context still holds `Stop` for up to `WithExecuteTimeout`.
- The NATS worker under `RetryWhileRetained` keeps a payload's poison budget when the server
  refuses the `Term`. The budget was released either way, and a refused `Term` issues no NAK,
  so a poison payload came back with a fresh budget and churned for the stream's `MaxAge` —
  about 2,880 attempts at the default 24h/30s — with no `OnDrop` call.
- Dead-letter budgets no longer accumulate for the life of the process. A sequence that
  dead-lettered and then left the stream another way (`MaxAge`, `DiscardOld`, a purge) kept its
  entry forever. Each eviction-watch poll now drops the budgets of sequences the stream no
  longer holds, so this rides on `WithEvictionWatch`.
- `replay_queue_depth` stays current for a cluster whose replay gate is closed. The gated
  branch slept before the once-a-second depth report, so during a quarantine — exactly the
  window an operator watches — the depth gauge froze and the age gauge read zero.

**Metrics and startup warnings**

- A fire-and-forget write leg contributes its own duration to `write_duration_seconds`,
  observed when the leg completes. The old sample was taken while the leg was still running,
  so a degraded cluster's histogram looked exactly like the healthy cluster's. A leg that never
  ran — dropped at the concurrency limit, or skipped for a draining cluster — now contributes
  none.
- `NewCQLClient` warns when `WithRouteVeto(true)` (or `WithBehaviorProfile(Safe)`) is combined
  with something that leaves a vetoed cluster's breaker with no closer: `WithRecoveryProbeDisabled()`,
  a reset timeout of zero, or a custom policy implementing `RouteVeto` without
  `FailoverProbeReporter`. A vetoed cluster receives no ordinary or fallback read, so reads
  stayed single-cluster for the life of the process with nothing logged. Routing is unchanged.
- The client warns when the topology watcher's update channel closes while the client is open,
  naming the drain state each cluster is frozen at. The watch loop returned silently, so a
  cluster left marked as draining had every write skipped and enqueued for replay while the
  replay gate refused that same cluster, and the backlog grew with no operator signal.

### Changed

- The v2 CQL adapter's `replace` directive now pins the `arloliu/cassandra-gocql-driver` fork
  at `v2.7.0-otter`, up from `v2.5.0-otter`. Go ignores `replace` in dependencies, so a module
  using the v2 adapter must update the line in its own `go.mod`:

  ```
  replace github.com/apache/cassandra-gocql-driver/v2 => github.com/arloliu/cassandra-gocql-driver/v2 v2.7.0-otter
  ```

  The fork adds no exported symbol and changes no exported signature, but one exported field
  changes meaning.

  **A `system.peers` row the driver could not parse killed ring maintenance for the life of the
  session** — new nodes never appeared and departed ones never left. Three narrower ring bugs go
  with it: a node that changed only its port was never reconciled, a transiently invalid peer
  row could evict a healthy node with nothing left to rediscover it, and node-event debouncing
  was unbounded.

  **`ReconnectInterval` is now the cap on the retry delay, not the interval between retries.**
  A host marked DOWN is retried after one second and the delay doubles to the cap — at the 60s
  default: 1, 2, 4, … 32, 60, 60. A recovered node is therefore readmitted in about a second
  instead of up to a minute, so recovery probes and circuit breakers close sooner. The backoff
  is per session and resets only once every known host is UP. A value below one second is
  unchanged in effect; `ReconnectInterval = 0` still disables scheduled retries.

  Three further changes are not configurable:
  - A full ring refresh runs every five minutes even while every host is UP, regardless of
    `ReconnectInterval`. Topology logging will show background activity that was not there before.
  - A session with `ReconnectInterval = 0` carries one extra goroutine for that refresh.
    `Close` cancels its context but does not wait for it, so **a goroutine-leak assertion taken
    immediately after `Close` may need a slightly wider tolerance.**
  - Node-event debouncing is bounded at 4 seconds.

  **A cancelled read no longer risks losing its connection slot.** Cancelling an in-flight
  request is how `WithClusterReadTimeout` ends a leg, and a cancelled request whose answer then
  arrived had roughly a coin-flip chance of never returning its stream to the connection —
  unlogged, and accumulating precisely in the tail-latency case the option exists to cut, until
  the connection was rebuilt about 30 seconds later and the cycle began again. Two smaller
  fixes ride along: a connection that lost a frame boundary is now retired instead of reading
  the leftover body as the next frame's header (reachable on native protocol v4, which is what
  ScyllaDB negotiates), and a read's deadline is armed outside the five-attempt retry loop.

  **A paged read no longer races on the consistency it carries forward.** Each page after the
  first copied the whole query struct, so a retry policy lowering consistency on one page could
  be read while the next was assembled. Fields are now carried across explicitly with the
  consistency read atomically; paging is otherwise unchanged. Two reclamation fixes ride along:
  a retry that supersedes an iterator closes it first (live for any statement not marked
  `NonIdempotent`), and a panic out of an observer, host-marking or retry-policy callback closes
  the iterator it was holding — the panic still reaches the caller unchanged.

  **A cancelled query surfaces the cancellation itself.** Once the driver observes the query's
  context has ended it makes no further attempt, and the iterator carries `context.Canceled` or
  `context.DeadlineExceeded` rather than the attempt's own error. Helix already attributed a
  context error seen after the caller's context ended to the caller, so a leg ended by
  `WithClusterReadTimeout` classifies as before.

### Documentation

- The README's CQL examples now use the v2 adapter, and the Quick Start carries the `go.mod`
  lines it needs. The v1 adapter remains supported and needs no `replace` line; the fork's
  fault-tolerance work simply lands in v2 while v1 follows upstream gocql's pace.
- `WithReadStrategy`, `WithWriteStrategy`, `WithFailoverPolicy`, `WithReplayWorker` and
  `WithTopologyWatcher` now state that **an instance serves exactly one client for its
  lifetime.** `NewCQLClient` installs its dispatcher, cluster names, metrics and logger into
  these as single slots, and `topology.Local`/`topology.NATS` hand every `Watch` caller the same
  channel — so sharing redirected one client's events to the other and let the first `Close`
  cancel both watches. No guard was added; the sharing was never supported. A `Replayer` carries
  no client state and may still be shared.
- `docs/mirror.md` no longer claims mirror and replay payload arguments are deep-copied. **Only
  `[]byte` values are copied into a fresh buffer**; `[]string`, `map[K]V` and other nested
  list/set/map values share the caller's header, so a caller must not mutate or reuse one after
  `Exec` returns until the mirror leg has run.
- `WithClusterReadTimeout` now records the one case where its deadline is not a bound: a
  token-aware first page can block on another caller's in-flight routing-metadata load, which
  neither driver makes cancellable, so such a leg can end on the driver's own request timeout
  instead.
- `Batch.IterContext`'s Godoc and the read-timeout section of `docs/strategy-policy.md` now say
  a batch iterator's first page is never bounded by `WithClusterReadTimeout`, unlike a query
  iterator's, so a frozen cluster can strand it for the caller's whole context budget.
- `WithClusterWriteTimeout`, `WithReplayer` and `replay.WithPublishTimeout` now state that a
  failed leg's replay enqueue runs on the caller's goroutine on a context without the caller's
  deadline, so with the bundled `NATSReplayer` the caller also waits up to `WithPublishTimeout`
  (5s by default). Behaviour is unchanged.
- `docs/strategy-policy.md` now describes `AdaptiveDualWrite`'s actual recovery gate — the
  delta test against the sibling's last latency, or `minFloor` when the sibling has no baseline
  or is itself degraded, with the credited count held until `minDegradedDwell` elapses — instead
  of a stale "recoveryThreshold consecutive fast writes" summary.
- `CircuitBreaker`'s Godoc no longer claims a `VetoRoute` method it does not have; only
  `LatencyCircuitBreaker` implements route veto.
- `Close`'s Godoc lists a caller-supplied `RecoveryProbe` that ignores its context among the
  things that can block it.
- `NATSReplayer.Dequeue` and `Pending` are documented as driving replay without a running
  `Worker`; `Dequeue` creates a consumer that collides with a `Worker`'s own, so the two must
  not run against the same cluster at once.
- `WithMaxDeliver`'s Godoc states its value is honoured only under `RetryBounded`.

## [1.9.0] — 2026-09-06

This release answers the fault-suite feedback on 1.8.1: a leg deadline now bounds an
iterator's first page and every replay attempt, a dual-cluster client warns at startup when a
leg timeout is left at 0, a caller can count how often its own context expired a leg,
`contrib/log/slog` wires a standard library logger in, and the v2 CQL adapter's fork pin moves
to `v2.5.0-otter`, which halves the time a silent node takes to be detected.

It is a MINOR release by intent. The one change `gorelease` reports as incompatible is
`RowScanner.Columns`, which affects only an out-of-tree implementation of that interface.

### Added

- `helix.RowScanner`, the narrow surface a `SliceScan` / `SliceScanContext`
  callback receives, now has `Columns() []ColumnInfo` alongside `Scan`. A
  callback could previously only map a row by destination position, which is
  brittle for a `SELECT *` and unusable for a generic struct mapper; it can now
  read the result's column metadata and map by name. The metadata describes the
  query rather than the row, so the drain converts it once and hands every row
  the same slice — the column conversion costs nothing per row. Adding
  a method to an exported interface breaks an out-of-tree implementation of
  `RowScanner`; the bundled `test/testutil` mock is updated, and its new
  `MockQuery.SetSliceScanColumns` configures what a callback sees.
- `contrib/log/slog`, an adapter that wires a standard library
  `*log/slog.Logger` into `helix.WithLogger`. `*slog.Logger` already has the
  `(msg string, args ...any)` signature `types.Logger` requires for Debug,
  Info, Warn and Error, so the only method it lacks is Fatal — until now every
  slog user had to write the same small wrapper for that one method.
  Its `New` returns a `*Logger` — the adapter's own type — embedding the
  wrapped `*log/slog.Logger`, so the full `log/slog` API stays reachable
  through it; passing `nil` wraps `slog.Default()` as it stands at that moment,
  and a later `slog.SetDefault` does not redirect a logger already built. Its
  `Fatal` logs at Error level with a leading `fatal=true` attribute and returns
  — a record the handler filters by level like any other: Helix never calls it,
  and a library-provided adapter must not end the caller's process, which would
  skip every deferred `Close` and discard a replay backlog a graceful shutdown
  would have drained. An application that wants a fatal log to exit keeps that
  decision in its own `types.Logger`. The record is handed to the handler
  directly rather than routed through `Error`, so a handler configured with
  `AddSource` names the caller's file rather than the adapter's.
- The bundled `contrib/metrics/vm` collector now implements the optional
  `types.RecoveryProbeMetrics` and `types.StrictMetrics` interfaces, which it
  had been the only bundled collector to leave unimplemented. Helix already
  type-asserted on both and silently no-opped, so a `vm` user got no
  recovery-probe or skipped-write counters at all. The new series are
  `{prefix}_recovery_probe_success_total{cluster}` and
  `{prefix}_recovery_probe_failure_total{cluster}`, incremented for every probe
  against a degraded cluster, and `{prefix}_write_skipped_total{cluster}`,
  incremented when a write leg is skipped because the cluster is degraded or
  draining. All three are pre-created at zero, so a scrape sees them before the
  first event. A skip stays an operational state: `{prefix}_write_errors_total`
  is not incremented alongside it.
- `types.CallerContextMetrics` is a new optional `MetricsCollector` extension
  that reports legs Helix attributes to the caller rather than to the cluster.
  A leg whose error arrives after the caller's context is already done triggers
  no failover, no `RecordFailure`, and no error counter — correct attribution,
  but it left a frozen cluster invisible: with no `WithClusterReadTimeout` or
  `WithClusterWriteTimeout` a leg has no deadline of its own, so a cluster that
  accepts connections and never answers ends every request that way while its
  health counters stay clean. `IncReadCallerExpired(cluster)` fires once per
  read attempt that ended after the caller's context was done (an iterator's
  `Close` included) and `IncWriteCallerExpired(cluster)` once per dispatched
  write leg, in single-cluster mode as well as dual. The bundled
  `contrib/metrics/vm` collector implements the interface and exports
  `{prefix}_read_caller_expired_total{cluster}` and
  `{prefix}_write_caller_expired_total{cluster}`, both pre-created at zero; a
  counter climbing while the matching `errors_total` stays flat identifies the
  cluster.

### Changed

- The v2 CQL adapter's `replace` directive now pins the `arloliu/cassandra-gocql-driver` fork at `v2.5.0-otter`, up from `v2.4.2-otter`.
  Go ignores `replace` in dependencies, so a module that uses the v2 adapter must update the line in its own `go.mod` to pick this up (see the README's Requirements):

  ```
  replace github.com/apache/cassandra-gocql-driver/v2 => github.com/arloliu/cassandra-gocql-driver/v2 v2.5.0-otter
  ```

  A module that stays on `v2.4.2-otter` keeps working; the fork's only exported addition is a new `ClusterConfig` field, and no exported signature changed.

  **A query's context now bounds how long it waits for a prepared statement.**
  On the v2 adapter, a leg deadline set with `WithClusterReadTimeout` or `WithClusterWriteTimeout` therefore reaches a statement's first execution too, where it used to be ignored until the driver's own `Timeout` elapsed.
  The v1 adapter already behaved this way: `gocql` lets a caller stop waiting on its own context, so the two adapters now agree.
  The PREPARE itself is unchanged: it is shared with every concurrent caller of the same statement, so it runs to completion and fills the cache even after the leg that started it gave up.
  The driver treats the give-up as the caller's cancellation rather than as a host failure, so it does not retry the query on another node.

  **Default detection of a node that stops answering drops from roughly 66-71 seconds to 30-35.**
  The heartbeat timeout no longer derives from `ClusterConfig.Timeout`; it is the fork's new `ClusterConfig.HeartbeatTimeout`, which `NewCluster` sets to 5 seconds.
  A cluster that keeps its sockets open and answers nothing therefore has its connections torn down about twice as fast, which is how soon the recovery probe, the breakers, and auto-refresh see a hard failure rather than a stalled read.
  If you raised `Timeout` on a v2 cluster config *because* you wanted a longer heartbeat round-trip — a cross-region link where a multi-second OPTIONS is normal — that no longer follows: set `HeartbeatTimeout` explicitly to the value you relied on.
  Everyone else needs no change.
  A `HeartbeatTimeout` below 5 seconds is now honoured rather than raised to the old floor, so a short value can turn transient jitter into a closed connection.

  **`Session.Close` is terminal.**
  It cancels the session context before joining the refreshers, so a reconnect parked in a per-host dial — unbounded while a node is paused — no longer holds `Close` open, and it closes every dialled candidate still in flight, so a reconnect that lands after `Close` can no longer leak a connection or re-publish its host to the selection policy.
  A post-reconnect schema refresh no longer deadlocks the control connection against the schema flusher, which was the other way `Close` could hang.
  Three reachable panics are gone: a CQL `NULL` scanned into a nil `interface{}` through `Scan`, `MapScan` or a `Scanner`; `TokenAwareHostPolicy`'s DC- and rack-aware fallbacks on a ring holding no tokens; and a panic in an application `HostUp`, `OnHostUp` or logger callback fired from a pool refill, which every dropped connection on a live host takes.

  The fork still gates the recovery of a host it has marked down on `ReconnectInterval` rather than retrying sooner, so how soon Helix's recovery probe can succeed against a cluster that has just come back is still bounded by that interval.

- A dual-cluster client that leaves `WithClusterReadTimeout` or
  `WithClusterWriteTimeout` unset is now warned about it once, at construction,
  next to the existing "no Replayer configured" warning. Each warning names the
  option that fixes it, and every dual-cluster client on default settings will
  see both lines in its startup log. Single-cluster clients are not warned:
  neither option applies there, because a leg has no alternative cluster to
  preserve budget for.

- `CQLClient.DefaultExecuteFunc` now bounds each replay attempt by
  `WithClusterWriteTimeout`, the same deadline a live write leg runs under. A
  replay is a leg of the write that failed, so a cluster that accepts
  connections but never answers used to hold an attempt open for the worker's
  whole `replay.WithExecuteTimeout` budget (30s by default) instead of the much
  shorter leg timeout the same client applies to its live writes. An attempt the
  leg deadline ends now returns `types.ErrClusterTimeout` after that timeout,
  and `replay.DefaultReplayClassifier` still classifies it as retryable rather
  than dead-lettering it. Under `RetryWhileRetained`, the default, a retryable
  attempt spends no poison budget, so the payload stays queued and is attempted
  again. Under `RetryBounded` every failed attempt spends one of
  `WithMaxAttempts`, so a stalled cluster now exhausts that budget in
  `MaxAttempts` x `ClusterWriteTimeout` instead of `MaxAttempts` x
  `ExecuteTimeout` — the payload is dropped sooner than before, on the same
  attempt count. `WithExecuteTimeout` remains the outer bound. This changes
  behaviour only for clients that set `WithClusterWriteTimeout`: with the
  option unset the attempt runs on the worker's context exactly as before.
- `types.Logger.Fatal`'s documented contract no longer requires the
  implementation to call `os.Exit(1)`. Helix never calls `Fatal`, and the
  method exists only so an application can hand one logger to both its own code
  and the library, so mandating process termination made every conforming
  adapter — including the bundled `contrib/log/slog` — unable to be a good
  library citizen. Terminating is now the implementation's choice: an
  application-owned logger may still exit, a library-provided adapter must not.
  No behaviour changes for an existing implementation that does exit.

- **Behaviour change.**
  With a dual-cluster client and `WithClusterReadTimeout(d)`,
  the page an iterator fetches inside `Query.IterContext` is now a read leg
  like any other: it is bounded by `d`, it counts as that cluster's failure
  when it expires (`read_error`, the session stats,
  `FailoverPolicy.RecordFailure`), and the read may then be served by the
  other cluster under the same failover gating a `Scan` uses.
  Such a page used to run until the caller's own deadline ended it and to
  report nothing, so a frozen cluster held every iterator read for the
  caller's whole budget and neither tripped the breaker nor moved the sticky
  preference.
  The pages the caller drains afterwards are unchanged: they run on the
  caller's context and are attributed at `Close`.
  A query carrying a `PageState` is still bounded and counted but never
  moves cluster.
  Single-cluster clients and clients that leave the timeout unset are
  unaffected; the restore path is `WithClusterReadTimeout(0)`.

- For dashboards: `read_total` and `read_duration` now count iterator first
  pages, one of each per leg attempt, so an iterator-heavy workload with a
  read timeout sees its read rate rise (a first page that fails over counts
  two of each).
  Neither series moves for a single-cluster client or with the timeout unset.

### Fixed

- `types.Logger`'s Godoc claimed compatibility with `zap.SugaredLogger`, which
  the signature does not provide: `SugaredLogger.Debug` takes
  `Debug(args ...any)` and builds a message from them, while `types.Logger`
  wants `Debug(msg string, keysAndValues ...any)`. Only zap's `Debugw` family
  matches. `helix.WithLogger`'s Godoc repeated the claim and its example,
  `helix.WithLogger(logger.Sugar())`, did not compile. Both now state the exact
  signature contract, point slog users at `contrib/log/slog`, and show the
  small zap wrapper an application owns; zap is still not a dependency.
- `helix.WithClusterWriteTimeout`'s Godoc described the deadline it puts on the
  background legs of a degraded `policy.AdaptiveDualWrite` without saying what
  happens to a background leg that succeeds. It now states that only a
  background leg reporting a failure is enqueued for replay: a strategy
  returning `types.ErrWriteAsync` through `DeferredWriteResult` defers the
  decision, so a successful background leg is never replayed and its statement
  is not applied twice.
- `types.StrictMetrics`'s Godoc claimed the bundled `contrib/metrics/vm`
  collector implemented the interface, which it did not. The claim is now true
  rather than merely corrected. `types.RecoveryProbeMetrics`'s Godoc, which
  correctly said the opposite, was updated for the same reason.
- `types.StrictMetrics`'s Godoc described `IncWriteSkipped` as firing only for
  `Strict()` writes. A degraded cluster is indeed skipped only by a strict
  write, but since 1.7.0 moved the drain check inside the write legs, a
  draining cluster's leg is skipped by every write and increments the counter
  too. The Godoc and the strict-write guide now say so, and a test pins it;
  the behaviour is unchanged.

## [1.8.1] — 2026-09-06

This release moves the v2 CQL adapter's fork pin forward. No Helix source changes.

### Changed

- The v2 CQL adapter's `replace` directive now pins the
  `arloliu/cassandra-gocql-driver` fork at `v2.4.2-otter`, up from
  `v2.3.1-otter`. Go ignores `replace` in dependencies, so a module that uses
  the v2 adapter must update the line in its own `go.mod` to pick this up (see
  the README's Requirements); a module that stays on `v2.3.1-otter` keeps
  working, since nothing exported changed.

  The fork makes a node that rejoins the cluster at a different address under
  the same host id rediscoverable without server events: every reconnect tick
  that finds a host down now also re-reads the peers tables, so a moved node is
  found within `ReconnectInterval` even when the topology event was lost.
  Chasing that fix closed three defects in the same paths — a control-connection
  reconnect that could wait on itself and hang `Session.Close`, pool admission
  and host removal that could act on a host object the ring had already
  replaced, and a ring snapshot read across two control connections that could
  evict the healthy new control host. The last two matter most in the
  port-mapped and translated deployments where a connect address differs from a
  broadcast address, which is also where Helix's paused-node recovery is
  exercised.

  The cost is bounded: while any host is down, each `ReconnectInterval` tick
  adds two control queries per session (a third where the server rejects
  `system.peers_v2`), and nothing at all while every host is up. Sessions that
  set `ReconnectInterval` to zero are unaffected, as the reconnect sweep is off
  for them too.

  The fork's other changes since `v2.3.1-otter` do not reach Helix: `Query.Binding`
  and the `Query.Bind` callback fix apply to queries that carry a binding
  callback, and the retry fixes apply to `HostPoolHostPolicy` and to speculative
  execution. Helix uses none of them.

- `github.com/pierrec/lz4/v4` moves from v4.1.8 to v4.1.27, pulled in by the
  fork. It appears in a consumer's `go.sum` even though Helix does not call it
  directly. The block API the driver uses is unchanged; the decoder drops the
  fast paths that carried its out-of-bounds problems and gains explicit
  empty-input and length-overflow guards, which is the point of the upgrade for
  a driver that decompresses frames off a socket.

## [1.8.0] — 2026-09-05

This release completes the health-authority, per-cluster replay, auto-recovery, and
observability phases of the [roadmap](docs/plans/roadmap.md).

Every health observation (reads, synchronous and background write legs, recovery probes) now
enters through one hub, so the circuit breakers, the adaptive write strategy, and auto-refresh
see the same evidence.
`ForceDegrade` is a sticky operator latch that the probe cannot undo.
The breakers stay open until a completed recovery probe or a successful read closes them, and
`StickyRead` moves off a dead preferred cluster during its cooldown.
Auto-refresh counts only connectivity failures, so a schema or query error can no longer
replace a healthy session.
The memory replayer keeps a queue pair per cluster, and replay execution can be gated per
cluster on both backends, so one cluster's backlog no longer delays the other and a draining
cluster is never replayed into.
Route changes, write flapping, breaker probe outcomes, replay eviction, corrupt-message
terminations, mirror drain drops, and policy outbox drops are now observable, so every cluster
event kind has a metric counterpart.

All API changes are additive: new optional collector and emitter interfaces, two event kinds
(`read_route_changed`, `replay_evicted`), and new options that default to the previous behaviour.
`AutoRefreshConfig`, `policy.StickyRead`, and `policy.PrimaryOnlyRead` gained function-typed
fields and are no longer comparable with `==`; the strategies are meant to be held by the
pointer their constructors return.
Defaults that changed are listed under "Behavior change" with a one-line restore where one exists.

### Added

- `WithClusterWriteTimeout(d)` bounds each cluster's leg of a dual write
  independently of the caller's context. A leg that exceeds `d` is replayed
  like any other failed leg and counts as that cluster's health failure,
  while the other leg's acknowledgement stands. It applies to normal and
  strict dual writes, including the background legs a degraded
  `AdaptiveDualWrite` dispatches; it does not apply to single-cluster
  writes, reads, or mirror writes. A leg whose driver is re-establishing the
  connection can still return on the driver's own request timeout instead of
  on `d`, so give callers a deadline that outlives it — a leg that finishes
  after the caller's deadline counts against the caller and records no health
  failure. Outliving it is enough for the strategies that run both legs
  together; `SyncDualWrite` runs them one after another and skips the second
  once the context has ended, so it needs about `r + d` like a read does.
  Default 0 (disabled).
- `WithClusterReadTimeout(d)` bounds each cluster's leg of a read
  independently of the caller's context. A leg that exceeds `d` counts as
  that cluster's health failure and leaves the rest of the caller's budget
  for the alternative, so failover still has time to reach it. It applies to
  the selected cluster, the failover attempt, and the FallbackRead probe,
  for both single-row and slice reads; it does not apply to single-cluster
  reads, to writes, or to iterators from `Iter`. Give callers at least `2*d`
  so both legs can have their full allowance; a leg whose driver is
  re-establishing the connection returns on the driver's request timeout `r`
  instead of on `d`, so a caller that must survive that case needs about
  `r + d` — the alternative still needs its own `d` afterwards. Default 0
  (disabled), which keeps a leg on the caller's context as before. Set it
  when the driver under the v2 adapter lets a caller's deadline override the
  connection's request timeout, because the first cluster can otherwise
  consume the whole request budget.
- `WithAutoRefreshFailureClassifier(fn)` and
  `DefaultAutoRefreshFailureClassifier` select which errors count toward
  auto-refresh; `types.ErrClusterTimeout` marks a Helix-owned write-leg,
  read-leg, or probe deadline that expired while the caller was still
  waiting.
- `policy.WithAdaptiveMinDegradedDwell(d)` keeps a degraded cluster degraded
  for at least `d`, and `policy.WithAdaptiveRedegradeBackoff(window, maxDwell)`
  doubles that dwell on every strike-driven degrade that follows a recovery
  within `window`, up to `maxDwell`. Reaching the cap emits the new
  `write_flapping` cluster event (`types.EventWriteFlapping`). Both default
  to off.
- `WithRouteVeto(true)` lets a failover policy that implements the new
  `RouteVeto` interface steer ordinary reads away from a cluster.
  `policy.LatencyCircuitBreaker` implements it: while its breaker is open,
  reads that are not pinned to a paging cursor, not under an
  `AllowedClusters` override, and not CAS move to the other cluster when
  that cluster is neither draining nor vetoed, and a FallbackRead probe
  skips a vetoed alternative. Previously an open latency breaker never moved
  the next read away from the slow cluster. Off by default in v1; a client
  whose failover policy can veto logs a startup warning while it is off.
- `policy.WithFailoverBelowThreshold(bool)` and
  `policy.WithLatencyFailoverBelowThreshold(bool)` let a failed read retry on
  the other cluster while the breaker is still closed. Default `false` keeps
  the v1 behaviour of returning the first `threshold-1` errors to the caller;
  a client logs a startup warning while the default is in effect. The
  breakers implement the new `FailoverBelowThresholdReporter` and
  `FailoverProbeReporter` interfaces, and `types.ProbeOutcome` carries a
  probe's result.
- `policy.StickyRead.SetPreferred(cluster)` and `policy.StickyRead.Reset()`
  let an operator move the read preference by hand.
- `ExcludeWhileReplayBacklog(depth, threshold)` builds an `AllowedClustersFunc`
  that keeps reads away from a cluster while its replay backlog exceeds the
  threshold, so reads return to a recovered cluster only after its backlog
  has drained. `replay.MemoryReplayer.PendingByCluster` can be passed
  directly; sample `replay.NATSReplayer.PendingByCluster` into atomics first.
- `WithBehaviorProfile(Safe)` selects the defaults a future major version
  will adopt for the client-owned options kept at their v1 value for
  compatibility; today that is `WithRouteVeto(true)`. It is pure option
  expansion, so a later option in the same call overrides it. Options owned
  by a policy or replayer constructor (`WithFailoverBelowThreshold`,
  `WithLatencyFailoverBelowThreshold`, the replay stream settings) keep
  their own defaults and their startup warnings.
- `replay.WithClusterGate(func(types.ClusterID) bool)` lets a replay worker
  hold execution back per cluster on both backends: a gated payload is
  parked without consuming an attempt or its retry window, a fetched NATS
  batch is kept in progress rather than NAK'd, and repeated gates compose by
  AND. `WithReplayGate(func(ClusterID) bool)` is the client's operator
  control; the client composes it with drain and installs the result on the
  worker it builds for `WithAutoMemoryWorker`, so replay never runs against
  a draining cluster. A worker supplied through `WithReplayWorker` must
  carry its own gate; the client warns at startup when drain or a replay
  gate is configured with one. Mirror workers are never gated by the source
  client. A payload the gate refuses after dequeue keeps its capacity slot
  while it is put back; the new drop reason `requeue_failed` guards that
  accounting invariant and is not expected in practice.
- `replay.NATSReplayer.Enqueue` publishes every idempotent payload with a
  `Nats-Msg-Id` derived from its identity (cluster, timestamp, priority,
  consistency levels, statement and arguments), so a publish retried after
  an ambiguous timeout is stored once within the stream's duplicate window
  (`replay.WithDuplicateWindow`, server default two minutes). A
  non-idempotent payload carries no id. Map arguments are now encoded in
  sorted key order.
- `replay.WithEvictionWatch()` makes a NATS worker poll the stream state
  once a second and report the messages the stream removed without this
  process acknowledging them (`MaxAge` expiry, `DiscardOld`, a purge):
  `{prefix}_replay_evicted_total`, a `replay_evicted` cluster event with
  the count, and a `Warn` line. Best effort and off by default; the watch
  assumes one worker process per stream. `replay.Worker` accepts the
  client's event dispatcher (`helix.EventEmitterSetter`), which the client
  installs before starting it.
- `types.ReplayStreamMetrics` lets a collector count the NATS worker's
  stream-level losses: `{prefix}_replay_corrupt_total{cluster}` (a fetched
  message that did not decode was terminated, also logged at `Error`) and
  `{prefix}_replay_term_failed_total{cluster}` (a `Term` the server
  refused). Under `RetryBounded` a refused `Term` on the last permitted
  delivery now records the `max_attempts` drop as well; previously neither
  was counted. See `docs/replay-system.md`.
- `types.ReadRouteMetrics` (`SetReadPreferred`) and the
  `{prefix}_read_preferred{cluster}` gauge report which cluster
  `policy.StickyRead` or `policy.PrimaryOnlyRead` currently prefers, and
  the new `read_route_changed` cluster event reports every move with its
  reason (`failover`, `alternative known good`, `manual`, `recovered`).
  The client installs its collector and event dispatcher on a read strategy
  that implements `helix.Instrumentable` / `helix.EventEmitterSetter`.
- `types.WriteFlappingMetrics` (`{prefix}_write_flapping_total{cluster}`)
  counts the `write_flapping` transitions, and `types.BreakerProbeMetrics`
  (`{prefix}_circuit_breaker_probe_total{cluster,outcome}`) counts how each
  recovery probe a breaker reserved ended (`succeeded`, `failed`,
  `abandoned`), so every cluster event kind now has a metric counterpart.
- The cluster event buffer grows from 128 to 160 slots and the four
  per-operation kinds (`failover`, `read_divergence`, `replay_dropped`,
  `mirror_replay_dropped`) may hold at most 128 of them, so a storm of
  per-operation events can no longer evict a state transition; delivery
  stays in enqueue order. The policies' outbox drops (overflow, an emitter
  removed or panicking mid-delivery) now reach the dispatcher through the
  optional `types.ClusterEventDropReporter` interface and count in
  `{prefix}_cluster_events_dropped_total`; previously they were counted
  internally and never reported.
- `mirror.WithDrainTimeout(d)` cuts the mirror engine's shutdown drain
  short: the captures still queued after `d` are dropped once through
  `mirror.WithOnDrop`, `Stats().Dropped`, and the new optional
  `types.MirrorShutdownMetrics` (`{prefix}_mirror_drain_dropped_total`).
  The synchronous drain in `Close` and the rule that replay and mirror
  callbacks must not call `Close` are now documented.

### Behavior change

- `policy.StickyRead` moves its preference during the cooldown when the
  current preferred cluster fails and the other cluster is known good (it
  reported a success since its own last failure). Previously the cooldown
  pinned reads to a dead preferred for up to five minutes after a single
  blip on the other cluster; two clusters that keep failing in turn still
  do not oscillate.
- `policy.PrimaryOnlyRead` hands cluster A to exactly one caller as the
  recovery probe once the recovery timeout has elapsed; the other callers
  keep reading cluster B until that probe reports. Previously every
  concurrent caller was sent to A at once. A probe whose caller never
  reports expires after another recovery timeout.
- `policy.CircuitBreaker` and `policy.LatencyCircuitBreaker` no longer turn
  a caller's read into the recovery probe. Previously, once `resetTimeout`
  had elapsed since the last failure, `ShouldFailover` returned false so the
  next failed read reached the caller, and the following `RecordFailure`
  discarded the stale count and closed the open span with the reason
  `"reset timeout elapsed"`. Now the breaker stays open (`ShouldFailover`
  true) until a successful read on that cluster closes it or until the
  client's recovery probe, which reserves the breaker once the timeout has
  elapsed, succeeds; that close carries the new reason `"probe succeeded"`,
  and the `circuit_breaker_state` gauge reports 1 (half-open) while the
  probe is in flight. Failure counts are no longer reset by a quiet gap.
  A breaker that is never probed (`resetTimeout` 0, `WithRecoveryProbeDisabled`,
  single-cluster mode) stays open until a successful read.
- The recovery probe now runs whenever the write strategy implements
  `ProbeReporter` or the failover policy implements the new
  `FailoverProbeReporter`; a client with a built-in breaker and a plain
  write strategy therefore starts the probe loop. One probe per tick serves
  both.
- Auto-refresh counts only connectivity failures toward its failure
  threshold: errors that wrap `types.ErrClusterUnreachable` or the new
  `types.ErrClusterTimeout` (a `WithClusterWriteTimeout` or
  `WithClusterReadTimeout` leg, or a recovery probe, that exceeded its
  Helix-owned deadline). A schema or query error
  proves the session is reachable and no longer counts, so it cannot
  replace a healthy session. Restore the previous behaviour with one line:
  `helix.WithAutoRefresh(helix.WithAutoRefreshFailureClassifier(func(error) bool { return true }))`.
  A custom adapter that does not normalise driver errors needs its own
  classifier to trigger auto-refresh.
- The auto-refresh sustained-failure window is armed when a session is
  installed (construction, `SwapSession`, `RefreshSession`) instead of
  being satisfied by an empty last-success timestamp, so a burst of
  failures on a fresh client cannot trigger a refresh before the window
  has elapsed.
- Failures on `AdaptiveDualWrite` fire-and-forget legs and recovery-probe
  outcomes now reach the auto-refresh counters, so a degraded cluster whose
  session is dead is refreshed even when no synchronous traffic reaches it.
- `RefreshSession` closes the replaced session after a grace period of
  `AutoRefreshConfig.RefreshTimeout` instead of immediately, so in-flight
  operations that captured it can finish; `Close` closes it at once.
  Without `WithAutoRefresh` the grace period is zero and the previous
  behaviour is unchanged.
- The recovery probe now credits `AdaptiveDualWrite` recovery only when the
  probe itself was fast: under `WithAdaptiveAbsoluteMax` and within
  `WithAdaptiveDeltaThreshold` of the other cluster's last write (or under
  `WithAdaptiveMinFloor` when the other cluster has no baseline). A cluster
  whose probe query is cheap but whose writes are still slow is no longer
  restored by the probe. The new `helix.ProbeLatencyReporter` interface
  carries the probe's latency; strategies that only implement
  `ProbeReporter` keep receiving `RecordProbeSuccess`.
- `AdaptiveDualWrite.ForceDegrade` is now a sticky operator latch: fast
  background writes and successful recovery probes no longer restore
  synchronous writes on a cluster degraded by hand, and the client skips the
  recovery probe for a latched cluster. Only `ForceRecover` or `Reset`
  clears the latch. Previously a healthy cluster was restored by the probe
  within a few ticks of `ForceDegrade`, silently undoing the operator's
  isolation. The new `helix.LatchReporter` interface and
  `AdaptiveDualWrite.IsLatched` expose the latch.
- `replay.NATSReplayer.PendingByCluster` counts the stream's messages for
  the cluster instead of the consumers this replayer has created, so a
  freshly started process (or one whose worker is gated and has fetched
  nothing yet) reports the durable backlog. Previously such a replayer
  reported 0, which let `helix.AllowedClusters` re-admit reads to a cluster
  whose backlog had not drained.
- `topology.NewNATS` rejects a zero or negative `WithPollInterval` with an
  error. Previously the value was accepted and the watcher panicked when it
  first fell back to polling.

### Changed

- The v2 CQL adapter is built against the `arloliu/cassandra-gocql-driver` fork
  (tag `v2.3.1-otter`) through a `replace` directive in `go.mod`. The fork
  makes a node that stops answering without dropping its sockets — a paused
  container, a host gone behind a NAT — recoverable: it marks hosts down by
  identity rather than by an address lookup that missed in port-mapped and
  translated deployments, waits for a pool fill that is already in flight
  instead of failing a query on an empty pool, bounds the TLS handshake by
  `ConnectTimeout`, and keeps the control host's port across a ring refresh.
  Go ignores `replace` in dependencies, so a module that uses the v2 adapter
  must repeat the line in its own `go.mod` (see the README's Requirements);
  without it the module builds against upstream v2.1.2, which is
  API-compatible.
- The fork also lets a caller's context deadline override the
  connection-level request timeout, so a read leg against the v2 adapter is
  no longer capped by `Session.Timeout`: set `WithClusterReadTimeout` when a
  caller passes a deadline, or the first cluster can consume the whole budget
  and failover never reaches the second. Writes need a caller deadline longer than
  the driver's own request timeout for the same reason a leg deadline exists —
  a leg that finishes after the caller's deadline is attributed to the caller,
  records no health failure, and so does not degrade the cluster.
- Session-liveness stats (the auto-refresh detector's consecutive failure
  count, last success, and last error) now live on the installed session
  rather than on the client: `SwapSession` and `RefreshSession` install a
  session with fresh stats, and an operation that started on the replaced
  session reports to that session, never to the new one. All health
  observations now enter through one internal observation hub with a fixed
  authority order; the read strategy, failover policy, and latency recorder
  receive exactly the calls they received before.
- The recovery probe logs a failing probe at `Warn` on the first failure and
  on every power-of-two count of consecutive failures, and at `Debug`
  otherwise; the first success after failures is logged at `Info`.
  Previously every failure was a `Debug` line.
- `topology.NATS` retries the KV watch on every poll tick after falling
  back to polling, so a transient watch failure no longer leaves the watcher
  polling for the rest of its life.
- `replay.MemoryReplayer` keeps a separate queue pair per target cluster and
  alternates between clusters on dequeue, so a backlog for one cluster no
  longer delays the other cluster's replays. Each channel is still sized to
  the full capacity, so the reserved buffer is now about four times
  `WithQueueCapacity` instead of two; the enforced pending limit is unchanged.

## [1.7.0] — 2026-09-03

### Behavior change

- `replay.RetryWhileRetained` is now the default retry policy on both
  replay backends: a payload is retried, with exponential backoff, for as
  long as it is retained (the memory worker's `WithRetryWindow`, default
  24 h; the NATS stream's `MaxAge`), and only attempts the classifier marks
  dead-letter consume the `MaxAttempts` poison budget. Previously the
  default budget was five attempts, about 1.5 s on the memory backend, so
  any longer outage lost every replayed write. The NATS consumer is now
  created with unlimited deliveries and delayed redelivery. Restore the
  old policy with one line: `replay.WithRetryPolicy(replay.RetryBounded)`.
- A FallbackRead probe no longer contacts a draining alternative: drain is
  the operator's signal that the cluster should not serve reads, and a
  draining cluster may hold stale rows. The probe returns not-found
  without asking, as the slice methods already did. Restore the previous
  `Scan` / `MapScan` behaviour with one line:
  `helix.WithFallbackReadOnDrainingCluster(true)`.
- A dual-cluster write that no cluster acknowledged synchronously now
  returns `*types.NoSynchronousAckError` instead of `nil`. This covers every
  leg pair without an acknowledgement: fire-and-forget plus
  fire-and-forget (both clusters degraded under `AdaptiveDualWrite`),
  fire-and-forget or dropped plus a failure, dropped plus dropped, and a
  draining leg beside any of them. The error names each leg's result and
  whether the write was admitted to the replay queue, and matches
  `errors.Is(err, types.ErrNoSynchronousAck)`. A write with one
  acknowledgement still returns `nil`. A leg still running in the
  background counts as admitted provisionally: its failure is enqueued
  when it completes, and a failure to enqueue it then is reported only
  through `WithOnReplayDropped` and `EventReplayDropped`. Restore the
  previous result for queued writes with one line:
  `helix.WithAckMode(helix.AckOnReplayAdmission)`; a value outside the two
  declared modes is rejected by `NewCQLClient`.
- Without a `Replayer`, a leg that needed replay is now counted in
  `IncReplayDropped` and reported through `WithOnReplayDropped` and
  `EventReplayDropped` with `types.ErrNoReplayer`; previously it was
  silently lost.

### Fixed

- Replay carries every common CQL argument type through the NATS wire
  format: `*big.Int` (varint), `*inf.Dec` (decimal), `net.IP` (inet), and
  CQL durations (a driver duration or the new `types.Duration`) now
  round-trip as equal values, and an empty `[]byte` stays an empty blob
  instead of becoming NULL. Previously varint, decimal, and duration
  arguments failed at enqueue, an inet argument failed on every replay
  attempt, and an empty blob replayed as a tombstone. Both replayers now
  reject an argument no backend can carry (a struct or user-defined type,
  or a map with non-string keys, or an invalid `net.IP`) at enqueue with
  `types.ErrUnsupportedReplayArg`, so the write is reported as a dropped
  replay on the memory backend as well. The extension types are carried
  inside slices, arrays, and string-keyed maps as well as at the top
  level, a nil slice or map replays as NULL, and the bundled adapters bind
  `types.Duration` inside a `[]types.Duration` and inside the decoded
  `[]any` / `map[string]any` collections.
- A write to a cluster that `AdaptiveDualWrite` has degraded is no longer
  replayed beside a background attempt that succeeds (an ambiguous failure
  such as a timeout can still lead to a replay of a statement the cluster
  applied). The fire-and-forget leg's result now implements the new
  `helix.DeferredWriteResult` interface, and the client enqueues replay
  for that leg only if the background write reports a failure, instead of
  eagerly as a safety net beside a write that then succeeds. `Close`
  waits for replaying dual writes in progress and for such legs before
  stopping the replay worker, so a failure reported during shutdown is
  still enqueued, and `AdaptiveDualWrite` releases its background slot
  before reporting the result. A `WithOnReplayDropped` handler must not
  call `Close`. A custom
  strategy that returns a plain `types.ErrWriteAsync` keeps the immediate
  enqueue.
- `Close` waits for the auto-refresh detector and topology watcher
  goroutines to exit before closing the sessions, so a refresh or drain
  update of theirs can no longer run after `Close` returns.
- `RefreshSession` only replaces the session it set out to replace. If a
  `SwapSession` or another refresh installed a different session while the
  refresher ran, it closes the refresher's session, keeps the newer one,
  and returns `types.ErrSessionReplaced` instead of closing the newer
  session.
- `Iter`, batch `IterContext`, and the CAS operations now avoid a draining
  cluster like every other read, because drain-aware re-selection moved
  into the shared read-target resolver. Previously only Scan, MapScan, and
  the slice reads honoured drain state.
- A paged read is sent to the cluster that issued its paging token.
  `Iter.PageState` now wraps the driver's token with the issuing cluster,
  and `Query.PageState` routes `Iter`, `SliceMap`, and `SliceScan` to that
  cluster regardless of the read strategy or drain state; an
  `AllowedClusters` override that excludes it fails the read with
  `types.ErrNoValidClusters`. Previously `Iter` re-resolved the cluster on
  every page and could ship one cluster's cursor to the other once the
  sticky preference moved. The token is Helix-specific and must be handed
  back to a Helix client; a driver token still works and resumes on the
  cluster the strategy selects.
- A write timestamp of zero is rejected: `WithTimestamp(0)` on a query or
  batch fails at execution with `types.ErrInvalidTimestamp`, and
  `NewCQLClient` rejects a `TimestampProvider` that returns zero with a
  `types.OptionError`. The drivers treat zero as "use the current time", so
  a replayed write would have carried a newer timestamp than the original
  and overwritten later data. `DefaultExecuteFunc` and the built-in mirror
  executor reject a payload with a zero timestamp (one enqueued before this
  release) with `types.ErrInvalidTimestamp`, which
  `replay.DefaultReplayClassifier` dead-letters.
- `Iter.Close` now reports its outcome to the failover policy and the read
  strategy like every other read: a clean close is a `RecordSuccess`, and a
  cluster error is a `RecordFailure` plus `OnFailure` (the suggested
  alternative is ignored because an iterator cannot be retried). Only the
  first `Close` reports; a repeated `Close` returns the same error.
  Previously an iterator-heavy workload never tripped a circuit breaker,
  never moved the sticky preference, and a clean close never reset a
  breaker.
- `LatencyRecorder` documents that `RecordLatency` stands in for
  `RecordSuccess` on the read path and must reset the failure counter for a
  fast sample. Calling both would let `RecordSuccess` erase the slow-read
  count a latency breaker accumulates, which is why the client calls only
  `RecordLatency` for such policies.
- An error observed after the caller's context was cancelled or expired is
  no longer counted as a cluster failure. On every read entry point it is
  returned as-is without `IncReadError`, `RecordFailure`, `OnFailure`, the
  auto-refresh failure counter, or a failover attempt with the dead context,
  and a `FallbackRead` probe is not started with a dead context (the
  caller's context error is returned instead); on writes the leg is
  replayed exactly when a failed leg would be (a pair of unacknowledged
  hard failures still returns `DualClusterError` without replay) but
  neither `IncWriteError`, the auto-refresh counter, nor an
  `AdaptiveDualWrite` strike records it; a failover attempt is skipped
  once the caller's context has ended. A
  context error the driver reports while the caller's context is still
  live is a cluster error like any other. Previously one cancelled request
  counted as a failure on both clusters and could flip the sticky read
  preference.
- The NATS worker sends one negative acknowledgement per failed attempt
  under `RetryWhileRetained`. Previously a plain `Nak` preceded the delayed
  one, so JetStream redelivered immediately and logged the delayed call as
  already acknowledged; the documented backoff never applied.
- The built-in mirror executor applies the captured consistency and serial
  consistency levels, as `DefaultExecuteFunc` does; previously a mirrored
  write ran at the destination's session defaults.
- A paging token from `Iter.PageState` carries a checksum, so a driver
  token that happens to start with the Helix header is passed through
  unchanged instead of being misread.
- A concurrent `Close` returns only after the first one finished shutting
  the client down; previously it returned immediately.

### Added

- Replay preserves the consistency and serial consistency a write set.
  `types.ReplayPayload` gains `Consistency` and `SerialConsistency`
  (nil for a session-default write), the client records them on every
  replay and mirror payload, and `DefaultExecuteFunc` applies them. The
  NATS envelope is now versioned: version 2 messages carry the levels and
  the non-idempotent marker, and workers keep reading version 1 messages.
  Upgrade every worker before any publisher: an older worker replays a
  version 2 message at its session default, as it did before, but cannot
  bind the varint, decimal, inet, and duration encodings that are new in
  this release and drops such a message after its retries. `USING TTL`
  drift on replay is documented.
- `Query.NonIdempotent` and `Batch.NonIdempotent` mark a statement that
  must not be applied twice, such as a counter update or a collection
  append. The write takes the strict path (synchronous on both clusters,
  no fire-and-forget, no replay) and a partial failure surfaces as
  `*types.PartialWriteError`; unlike `Strict`, it may be combined with
  `Mirror`: `types.ReplayPayload.NonIdempotent` carries the marker, so
  the destination executes the statement on its strict path and never
  replays it within its own pair (mirror delivery itself may still be
  retried, as before). A `CounterBatch` is non-idempotent automatically,
  so it is no longer replayed.
- `helix.DeferredWriteResult`: the optional interface on a write strategy's
  fire-and-forget leg result through which the client learns the leg's
  final outcome.
- `helix.ProbeReporter`, `helix.EventEmitterSetter`, `helix.Instrumentable`,
  and `helix.LoggerSetter` name the optional capabilities the client
  discovers on a write strategy, failover policy, or replay worker by type
  assertion: recovery probing, cluster-event emission, and metrics / logger
  injection. They were previously unexported, so a custom strategy could
  not tell from the documentation how to opt in.

### Changed

- `CQLClient.Config` returns a copy of the effective configuration instead
  of the client's live pointer, so assigning to its fields after
  construction no longer changes the client. Callers that set
  `Config().ReplayWorker` after building a worker with `DefaultExecuteFunc`
  must instead stop that worker themselves before `Close`, as
  [docs/replay-system.md](docs/replay-system.md) shows.
- `NewCQLClient` rejects `WithAutoMemoryWorker` combined with `WithReplayer`
  or `WithReplayWorker` with a `types.OptionError`; previously the
  auto-built replayer and worker silently replaced the caller's. It also
  logs a warning for `WithMirrorReplayer` without `WithMirror` and for
  `WithRecoveryProbe` with a write strategy that does not report degraded
  clusters, both of which have no effect.
- `ClientConfig` no longer exposes the components `NewCQLClient` builds:
  the `MirrorEngine` and `MirrorReplayWorker` fields are gone. The mirror
  engine is still available through `CQLClient.Mirror`. This is a
  source-incompatible change for code that read those fields; it is the
  only exported removal in this release.

- A write to a dual cluster with one cluster draining now runs through the
  configured `WriteStrategy` like every other write: the draining cluster's
  leg returns `types.ErrClusterDraining` without contacting the session and
  is enqueued for replay, while the other leg is executed by the strategy.
  Previously the healthy cluster was written directly, bypassing the
  strategy. Observable differences: the draining cluster now counts in
  `IncWriteTotal` and, when the collector implements `types.StrictMetrics`,
  in `IncWriteSkipped` (previously only strict writes did); the replay log
  line reads "write skipped on draining cluster, enqueued for replay".
  `AdaptiveDualWrite` no longer counts a draining leg as a background write
  error.

## [1.6.1] — 2026-09-03

### Added

- `replay.WithRetryPolicy(replay.RetryWhileRetained)`: an opt-in worker
  policy that keeps retrying a payload for as long as it is retained (the
  memory worker's `WithRetryWindow`, default 24 h; the NATS stream's
  `MaxAge`) instead of dropping it after a fixed number of attempts.
  Failed attempts are classified by a `replay.ReplayClassifier`
  (`DefaultReplayClassifier`, override with `WithReplayClassifier`) into
  `DispositionDefer`, `DispositionRetry`, or `DispositionDeadLetter`; only
  dead-letter attempts consume the poison budget (`MaxAttempts` on both
  backends). Under this policy the memory worker holds a
  payload's queue slot until it succeeds or is dropped, so `Len()` counts
  waiting payloads and new enqueues fail loudly at capacity; the NATS
  worker creates its consumers with unlimited deliveries and requests
  redelivery with `NakWithDelay` on the existing `RetryDelay` /
  `MaxRetryDelay` schedule. The default policy, `RetryBounded`, is
  unchanged. See [docs/replay-system.md](docs/replay-system.md#retry-policies).
- `types.ErrClusterUnreachable`: both CQL adapters wrap driver errors that
  mean the cluster could not be reached (no connections, closed session,
  dropped connection, coordinator unavailable) in this sentinel while
  keeping the driver error reachable through `errors.Is` / `errors.As`.
- `types.ReplayBacklogMetrics` (optional `MetricsCollector` interface):
  `{prefix}_replay_oldest_age_seconds{cluster}` and
  `{prefix}_replay_worker_dropped_total{cluster,reason}`, implemented by
  `contrib/metrics/vm`.
- `replay.MemoryReplayer.PendingByCluster` and
  `replay.NATSReplayer.PendingByCluster` report the per-cluster backlog;
  `replay.NATSReplayer.Config` returns the effective configuration;
  `replay.ReplayMessage` gains `NakWithDelay`, `InProgress`, and
  `StreamSequence`.

### Changed

- Replay payloads copy byte-slice arguments on the failure path, so a
  caller buffer reused after `Exec` returns can no longer be replayed with
  the wrong bytes.
- A replay payload whose `TargetCluster` is neither `A` nor `B` is rejected
  at enqueue on both backends, terminated at NATS decode like a corrupt
  message, and refused by `DefaultExecuteFunc` with
  `types.ErrInvalidCluster`, instead of falling through to cluster B.
- The bundled workers now publish `{prefix}_replay_queue_depth{cluster}`
  (previously always 0): slots held per cluster on the memory backend,
  undelivered plus unacknowledged messages per cluster on the NATS backend.
- Under `RetryWhileRetained` the NATS worker marks each message in progress
  before executing it, so a batch that takes longer than `AckWait` is not
  redelivered while it is still being worked through.
- `NewCQLClient` logs a warning when a NATS replayer keeps a single stream
  replica or the `DiscardOld` policy.
- Memory worker drop reasons in the log are now `max_attempts`,
  `retry_pool_saturated`, and `shutdown` (previously free-form text), and
  the worker option docs no longer claim retry jitter, which was never
  implemented.

### Fixed

- `docs/replay-system.md` stated that NATS retry backoff is controlled by
  `AckWait`; the bounded policy requests immediate redelivery. The guide
  now documents each backend's effective survival window, stream isolation
  per deployment, and how the backlog follows a cluster slot across
  `SwapSession`.

## [1.6.0] — 2026-07-30

### Added

- `helix.WithOnClusterEvent`: register a handler for typed cluster-health
  events (`types.ClusterEvent`) — failover, read divergence, circuit
  breaker open/close, adaptive-write degrade/recover, drain enter/exit,
  replay drops, mirror replay drops (unless a caller-supplied
  `mirror.WithOnError` replaces the internal mirror error handler), and
  session refresh attempt/success/error. Delivery is asynchronous and
  best-effort on a dedicated goroutine; circuit-breaker and adaptive-write
  events are delivered in per-cluster transition order, per policy instance.
  Registering the handler is not sufficient on its own: most kinds are
  produced by an optional component (a circuit-breaker failover policy, an
  adaptive write strategy, a replayer, a topology watcher, auto-refresh) and
  stay silent without it — the constructor logs one Info line listing the
  kinds left unreachable by the configuration. See
  [docs/cluster-events.md](docs/cluster-events.md) for the per-kind
  prerequisites.
- `policy`: `SetEventEmitter` on `CircuitBreaker`, `LatencyCircuitBreaker`,
  and `AdaptiveDualWrite` for standalone (non-`CQLClient`) usage; the
  emitter is always invoked outside policy state locks.
- `policy.AdaptiveDualWrite` now logs degrade/recover transitions
  (previously silent) and emits a recovery event from `Reset`.
- `types.AdaptiveWriteMetrics` (optional `MetricsCollector` interface):
  `AdaptiveDualWrite` records a degraded-state gauge and per-direction
  transition counters on collectors that implement it. `contrib/metrics/vm`
  exposes them as `{prefix}_write_degraded{cluster}` (1=degraded, 0=healthy),
  `{prefix}_write_degraded_total{cluster}`, and
  `{prefix}_write_recovered_total{cluster}`.
- `types.ClusterEventMetrics` (optional `MetricsCollector` interface): the
  cluster event dispatcher reconciles its drop total into collectors that
  implement it — from the dispatcher goroutine, never from the read/write
  hot path — so applications can alert on event loss.
  `contrib/metrics/vm` exposes it as
  `{prefix}_cluster_events_dropped_total`.
- `types.MirrorReplayMetrics` (optional `MetricsCollector` interface): the
  internal mirror error handler counts mirror captures that could not be
  enqueued for mirror replay. `contrib/metrics/vm` exposes it as
  `{prefix}_mirror_replay_dropped_total` (no cluster label — mirror targets
  a logical sink). A caller-supplied `mirror.WithOnError` replaces the
  internal handler and suppresses this metric along with the event.
  With these three interfaces every cluster event kind has a metric
  counterpart; existing by-hand `MetricsCollector` implementations remain
  source-compatible and opt in by adding the methods.
- `contrib/metrics/vm`: `WithDurationBuckets` option (validated: strictly
  increasing, finite, positive values) and `DefaultDurationBuckets()`
  accessor for the default bucket bounds.

### Changed

- **`contrib/metrics/vm` (dashboard migration required):** all
  `*_duration_seconds` histograms (read, write, replay, mirror exec) are
  now classic Prometheus histograms (`_bucket{le=...}`, `_sum`, `_count`)
  instead of VictoriaMetrics-native `vmrange` histograms.
  `histogram_quantile()` over `le` buckets now works with vanilla
  Prometheus, but existing `vmrange`-based dashboard queries against these
  metrics will no longer return data and must be rewritten against `le`
  buckets:

  ```promql
  histogram_quantile(0.99, sum(rate(helix_read_duration_seconds_bucket[5m])) by (le))
  ```

  Queries built on the `_sum` and `_count` series — average latency,
  throughput — are unaffected; only quantile queries break.

### Fixed

- **`policy.CircuitBreaker` / `policy.LatencyCircuitBreaker`: circuit
  breaker state gauge stuck at open.** When a tripped breaker went quiet
  for longer than its reset timeout, the next `RecordFailure` cleared the
  trip internally but never wrote `SetCircuitBreakerState(cluster, 0)`, and
  the following `RecordSuccess` saw an already-cleared flag and wrote
  nothing either. Any metrics collector kept reporting the breaker as open
  (`2`) for a cluster that was closed and serving, so alerts built on that
  gauge never cleared. The reset now records the close: it writes the gauge,
  logs the transition, and emits
  `types.EventCircuitBreakerClosed` with Reason `"reset timeout elapsed"`.
  A breaker whose stale failure count merely aged out without ever tripping
  is unaffected and still emits nothing. With threshold 1 the same call
  closes and immediately re-opens, so the gauge correctly ends at open.
- **`policy.CircuitBreaker` / `policy.LatencyCircuitBreaker`: circuit
  breaker state gauge could report closed for a cluster whose breaker was
  actually open.** A transition was latched under the cluster's state
  mutex but its gauge write and log line happened after that mutex was
  released, so two transitions on the same cluster could report out of
  order: a call that closed the breaker, if descheduled before writing the
  gauge, could still write `SetCircuitBreakerState(cluster, 0)` after a
  concurrent re-trip had already written `2` — the inverse of the stuck-open
  bug above. Each cluster's transitions are now sequenced, and a call writes
  the gauge and the log line only while its transition is still the newest
  one latched for that cluster; an older call that lost the race skips both
  writes rather than overwriting a state the breaker has already left. Its
  `types.ClusterEvent` is still delivered, in order. One consequence worth
  knowing: because a superseded transition no longer logs, a count of
  "circuit breaker tripped" log lines can now run below
  `{prefix}_circuit_breaker_trips_total`, which counts every trip whether or
  not it was later superseded.

## [1.5.3] — 2026-07-12

### Security

- **Dependency upgrade resolving `GO-2026-5052`**:
  `software.sslmate.com/src/go-pkcs12` 0.6.0 → 0.7.3 — reachable via
  testcontainers' Cassandra module from `test/testutil`, not from any path a
  library consumer's binary pulls in.
- **Minimum Go version raised `1.25.0` → `1.26.0`**. Helix does not pin a
  `toolchain` directive, so consumers build with whatever Go 1.26.x patch
  they have installed — picking up upstream `crypto/tls`, `crypto/x509`,
  `net`, and `net/http` CVE fixes shipped in later 1.26 patch releases is
  the build environment's responsibility, not something this library forces.

### Changed

- **Dependency bumps** (direct): `VictoriaMetrics/metrics` 1.40.2 → 1.44.0,
  `apache/cassandra-gocql-driver/v2` 2.0.0 → 2.1.2, `nats-server/v2` 2.12.6
  → 2.14.3, `nats.go` 1.49.0 → 1.52.0, `testcontainers-go` (+ `cassandra` /
  `scylladb` modules) 0.42.0 → 0.43.0, `moby/moby/client` 0.4.0 → 0.5.0,
  `tinylib/msgp` 1.6.1 → 1.6.4.
  - Transitive deps pulled forward by `go mod tidy`: `golang.org/x/crypto`,
    `golang.org/x/sys`, `nats-io/jwt/v2`, `nats-io/nkeys`, `otel`,
    `otel/metric`, `otel/trace`, `otel/contrib/otelhttp`,
    `antithesishq/antithesis-sdk-go`, and others.
  - No source changes — `go.mod`/`go.sum` only. Wire behavior and public
    API are unaffected. Verified with `go build`, `make lint`, `make
    vet`, `make test-unit` (race detector), and `make test-integration`
    (real Cassandra/ScyllaDB containers via testcontainers).

## [1.5.2] — 2026-07-11

### Security

- **Dependency bumps resolving 29 Dependabot alerts** (7 critical, 10 high,
  12 moderate):
  - `golang.org/x/crypto` 0.48.0 → 0.52.0 (12 alerts, up to critical —
    SSH auth bypass, deadlocks, panics).
  - `github.com/nats-io/nats-server/v2` 2.12.2 → 2.12.6 (15 alerts, up to
    high — pre-auth DoS, ACL/auth bypasses, credential exposure). Only
    reachable from `test/testutil` (embedded NATS for tests) and
    `examples/replay`, not from any path a library consumer's binary pulls
    in.
  - `go.opentelemetry.io/otel/sdk` / `otel/sdk/metric` 1.37.0 → 1.43.0 (2
    alerts, high — PATH hijacking / arbitrary code execution).
  - Transitive deps pulled forward by `go mod tidy` to satisfy the new
    requirements: `nats.go`, `nats-io/jwt/v2`, `nats-io/nkeys`, `otel`,
    `otel/metric`, `otel/trace`, `golang.org/x/sys`, `golang.org/x/time`,
    `antithesishq/antithesis-sdk-go`, `google/go-tpm`.
  - No source changes — `go.mod`/`go.sum` only. Wire behavior and public
    API are unaffected.

## [1.5.1] — 2026-07-11

### Performance

- **`adapter/cql/v2.Batch` allocation reduction**: The adapter kept its own
  `[]cql.BatchEntry` slice, appended in lockstep with the underlying gocql
  batch's `Entries` on every `Query` — a redundant second growing slice that
  only fed `Size()`/`Statements()`. Removed it; both now derive from the
  gocql batch. 100-statement batch: 17 → 9 allocs/op, 28352 → 16416 B/op.
- **`adapter/cql/v1.Batch` allocation reduction**: Same fix ported to the
  gocql v1 adapter. 100-statement batch: 17 → 8 allocs/op, 28368 → 16208
  B/op.
- Wire behavior, public API, and `Statements()`/`Size()` return values are
  unchanged — this is a build-time bookkeeping change only.

### Documentation

- **`cql.Batch.Statements()` contract pinned**: The interface godoc now
  states the returned slice is a fresh copy the caller may keep, and that
  the per-entry `Args` are shared with the batch and must not be mutated —
  matching what both adapters have always done.

### Tests

- New `TestBatchSizeAndStatementsDeriveFromGocql` and
  `BenchmarkAdapterBatchQuery` in both `adapter/cql/v1` and
  `adapter/cql/v2`, proving `Size`/`Statements` correctness and guarding
  the allocation win against regression.
- New `BenchmarkCQLBatchBuildExec` in the root package's benchmark suite,
  measuring the full single-cluster batch build/exec path.

## [1.5.0] — 2026-05-11

### Breaking Changes

#### Interface additions (compile-time)

The following methods were added to exported interfaces. **Custom implementations
must be updated to compile.**

| Interface | New methods | Purpose |
|---|---|---|
| `helix.Query` / `adapter/cql.Query` | `MaxRows(n int) Query` | Per-query row cap for slice methods |
| `helix.Query` / `adapter/cql.Query` | `SliceMap() ([]map[string]any, error)` | Bounded multi-row read into maps |
| `helix.Query` / `adapter/cql.Query` | `SliceMapContext(ctx) ([]map[string]any, error)` | Context-aware variant of `SliceMap` |
| `helix.Query` / `adapter/cql.Query` | `SliceScan(fn func(RowScanner) error) (int, error)` | Bounded multi-row read via callback |
| `helix.Query` / `adapter/cql.Query` | `SliceScanContext(ctx, fn func(RowScanner) error) (int, error)` | Context-aware variant of `SliceScan` |

**Migration for `helix.Query` / `adapter/cql.Query` implementors**: Add the
five new methods. The `testutil.MockQuery` already implements them. For custom
mocks or decorators, wire through the delegate. Temporary compile-only stubs
must match each method signature: `MaxRows` returns the receiver/delegate,
`SliceMap` / `SliceMapContext` return `nil, nil`, and `SliceScan` /
`SliceScanContext` return `0, nil` while migrating.

### Added

- **Slice read methods** (`SliceMap`, `SliceMapContext`, `SliceScan`,
  `SliceScanContext`) on `Query` and `adapter/cql.Query`: bounded multi-row
  reads that materialize results into memory before returning. Unlike `Iter`
  (streaming cursor), slice methods drain the full result set — up to the
  configured row cap — and support `FallbackRead` empty-retry for recovering
  partitions lagging behind on one cluster.
  - `SliceMap` / `SliceMapContext`: returns `[]map[string]any`, one map per row
    keyed by column name. Zero-row result: `(nil, nil)`.
  - `SliceScan` / `SliceScanContext`: invokes a callback once per row with a
    `RowScanner`; returns `(rowCount int, err error)`. Zero-row result:
    `(0, nil)`. Does not participate in the standard failover path
    (primary-error → retry secondary); `FallbackRead` empty-retry still applies.
- **`RowScanner` interface** (`helix`): narrow scan surface passed to
  `SliceScan` callbacks. Exposes only `Scan(dest ...any) error` — callbacks
  cannot accidentally advance or close the underlying iterator.
- **`MaxRows(n int) Query`** method on `Query`: per-query row cap for slice
  methods. When the (N+1)th row is read, the method aborts with
  `ErrRowLimitExceeded` and discards the partial accumulator. `MaxRows(0)` on a
  query clears the per-query override and falls back to `Config.DefaultMaxRows`.
  Has no effect on `Scan`, `MapScan`, `Iter`, `Exec`, or CAS operations.
- **`Config.DefaultMaxRows`** and **`WithDefaultMaxRows(n)`**: client-wide
  default row cap for all slice methods. Unset (0) means no cap — drain is
  unbounded. Per-query `MaxRows(n>0)` always wins over the client default.
- **`ErrRowLimitExceeded`** sentinel (root package and `types`) and
  **`IsRowLimitExceeded`** helper (root package): application-level cap signal,
  not a cluster fault. Helix never records it as a read error, never advances
  circuit-breaker / auto-refresh state, and never triggers `FallbackRead`
  empty-retry. Check with `helix.IsRowLimitExceeded(err)` or
  `errors.Is(err, helix.ErrRowLimitExceeded)`.
- **`SliceScanAs[T]`** generic free function (root package): typed helper
  layered over `SliceScanContext` that returns `[]T` instead of using a
  side-effecting accumulator. Returns `(nil, nil)` on empty drain; returns
  `(nil, err)` on any error without exposing the partial accumulator. All
  `Query` options — `FallbackRead`, `MaxRows`, `PageState`, etc. — apply
  transparently through the underlying `SliceScanContext` call. Use `SliceScan`
  directly when partial results on error are required.
- **FallbackRead extended to slice methods**: `FallbackRead()` on
  `SliceMap`/`SliceScan` retries the query against the alternative cluster when
  the primary returns zero rows. Slice-specific behaviors differ from
  `Scan`/`MapScan`: zero-row results return `(nil, nil)` / `(0, nil)` rather
  than `ErrNotFound`; when the alternative cluster is draining, the fallback
  attempt is skipped rather than reading from a cluster in transition.
- **Page-size clamp**: when `MaxRows` is active, Helix clamps the gocql page
  size to `min(pageSize, maxRows+1)` before issuing the first request. The
  `+1` lets Helix detect the overflow row without fetching a second page,
  preventing over-fetching on large partitions with small caps.

### Bug Fixes

- **User-callback `ErrNotFound` incorrectly treated as slice empty-signal**: A
  `SliceScan` callback that deliberately returns `types.ErrNotFound` (e.g., to
  signal a malformed row) was misinterpreted by the FallbackRead pipeline as an
  empty-drain signal, triggering a spurious retry against the alternative
  cluster. The callback's `ErrNotFound` is now propagated as a real error and
  never treated as an empty-row indicator.
- **Single-cluster success-path policy gating regression**: A pre-refactor guard
  that invoked `OnSuccess` / `OnFailure` on the read strategy only for
  dual-cluster reads was accidentally dropped during the slice-read
  restructuring. Single-cluster reads now correctly advance strategy state on
  both success and failure paths.

### Documentation

- `docs/slice-read.md`: new guide covering all four slice methods, `MaxRows`
  semantics, page-size clamping, `FallbackRead` integration, `SliceScanAs[T]`,
  error handling table, and a method-selection guide.
- `docs/fallback-read.md`: updated to document slice-method integration —
  empty-result shape, drain-aware skip, and the full availability table for all
  affected read methods.
- Stale API references in `docs/mirror.md`, `docs/adaptive-dual-write.md`, and
  `docs/replay-system.md` corrected to match current exported symbols.

### Tests

- 94 unit tests across 6 test files covering slice method correctness, `MaxRows`
  bounding, page-size clamping, FallbackRead empty-retry on slice paths,
  drain-skip, `ErrRowLimitExceeded` classification (no failover, no health
  impact), `SliceScanAs[T]`, and nil-callback guards.
- 7 integration tests in `test/integration/cql_slice_read_integration_test.go`
  against real Cassandra clusters: `SliceMap`, `SliceScan`, `SliceScanAs`,
  `MaxRows` cap enforcement, `FallbackRead` multi-row recovery, `DefaultMaxRows`
  inheritance, and both-empty short-circuit.
- 5 e2e tests in `test/e2e/cql/slice_read_test.go`: container-level chaos
  covering slice read under partial cluster failure, `FallbackRead` divergence
  recovery, and `MaxRows` propagation through real gocql page boundaries.

### Internal

- **Two-layer read helper extracted**: the shared coordinator for primary-read
  then optional FallbackRead empty-retry was factored out of the single-row
  (`Scan`/`MapScan`) path to serve both the single-row and slice paths without
  duplication.
- **`go fix` modernizations**: applied `go fix` across the entire codebase to
  adopt current Go idioms (loop-variable capture, `any` aliases, etc.).
- **golangci-lint v2.12.2 compatibility**: lint errors for the updated linter
  version resolved; additional valuable rules enabled post-audit.

## [1.4.0] — 2026-05-10

### Added

- **Strict writes** (`Strict()` per-query/batch option): bypasses replay and
  fire-and-forget. Partial failure returns `*types.PartialWriteError` immediately;
  full failure returns `*types.DualClusterError`. Draining clusters are skipped
  and reported as unacknowledged. `Strict().Mirror()` is rejected before any
  write. No-op in single-cluster and CAS/LWT mode.
- **`StrictWriter` interface** (`helix`): optional interface for write strategies
  supporting strict semantics. Implemented by `ConcurrentDualWrite`,
  `SyncDualWrite`, and `AdaptiveDualWrite`. `AdaptiveDualWrite.ExecuteStrict`
  fast-fails degraded clusters with `ErrClusterDegraded`; `RecordProbeSuccess`
  advances the recovery counter.
- **Background recovery probe** for `AdaptiveDualWrite`: background goroutine
  probes degraded clusters (default 2 s interval) and restores them without
  operator action. Configure with `WithRecoveryProbe(cfg)` or disable with
  `WithRecoveryProbeDisabled()`. Stops cleanly on `Close()`.
- **Async mirror writes** (`Mirror()` per-query/batch option): fire-and-forget
  writes to a second `*CQLClient` for zero-downtime Cassandra migrations. Fires
  only after primary write success; preserves original timestamps for
  WRITETIME/LWW/TTL correctness; deep-copies args before return. Two modes:
  in-process (`helix.WithMirror(target)`) and out-of-process
  (`helix.WithMirrorPublisher(publisher)` + `helix.NewMirrorWorker`). Mutually
  exclusive — `NewCQLClient` returns `types.ErrMirrorModeConflict` if both are
  set. Failed mirror writes retry via `helix.WithMirrorReplayer`. Runtime
  control via `*CQLClient.Mirror()` (`Enable`, `Disable`, `Enabled`, `Stats`).
  Optional `types.MirrorMetrics` interface auto-wired from the client's
  `MetricsCollector`.
- **New optional metrics interfaces** (`types`): `StrictMetrics` adds
  `IncWriteSkipped(cluster)`; `RecoveryProbeMetrics` adds
  `IncRecoveryProbeSuccess` / `IncRecoveryProbeFailure`. Neither breaks existing
  `MetricsCollector` implementations.
- **Root re-exports** (`helix`): `PartialWriteError`, `DualClusterError`,
  `ErrClusterDegraded`, `ErrClusterDraining`, `ErrStrictUnsupported`,
  `ErrStrictMirrorUnsupported`, `AsPartialWriteError`, `IsPartialWrite` —
  accessible without importing `types`.
- **e2e coverage expansion**: new parameterized e2e tests covering network
  disconnect failover, NATSReplayer drain, cascading A→B→A failures,
  `CircuitBreaker` trip/half-open/close cycle, `FallbackRead` real-cluster paths,
  and mirror scenarios with `Pause`/`Unpause`, `AdaptiveDualWrite`, `Stop`/`Start`,
  and SIGKILL + `AutoRefresh` recovery.
- **Strict option validation**: `types.OptionError` and `types.IsOptionError` for
  structured constructor error handling. Checked constructors —
  `policy.NewAdaptiveDualWriteChecked`, `policy.NewCircuitBreakerChecked`,
  `policy.NewLatencyCircuitBreakerChecked` — return joined `*types.OptionError`
  on invalid inputs. `NewNATSReplayer` validates all option fields at
  construction. `NewCQLClient` validates root options (auto-refresh knobs,
  recovery probe, mirror mode conflicts) before any side effects on
  caller-supplied strategies, policies, or workers; invalid `WithAutoMemoryWorker`
  options also surface as construction errors.

### Bug Fixes

- **`FailoverPolicy` metrics/logger not auto-injected**: `CircuitBreaker` and
  `LatencyCircuitBreaker` now implement `metricsAware`/`loggerAware` so
  `helix.WithMetrics(collector)` auto-wires failover policy observability.
  Explicit `WithCircuitBreakerMetrics` / `WithLatencyMetrics` calls still win.
- **`MemoryReplayer.Len()` is not a drain-done signal**: payloads in-flight
  between retry attempts are outside the queue, so `Len()` can transiently
  report 0 while work remains. Added Godoc note; the S1 e2e test now uses
  row-count convergence as the authoritative drain signal.
- **NATS replay worker hardening**: `Stop` is now terminal (restarting returns an
  error). Invalid startup options are rejected rather than silently normalized.
  Dequeue correctly honours context cancellation. Broker ack, nak, and term
  failures are surfaced instead of being swallowed as uncertain success or silent
  drop. NATS stream names and subject prefixes with surrounding whitespace are
  rejected (`strings.TrimSpace(input) != input`).
- **`StickyRead` / `RoundRobinRead` input validation**: `StickyRead` rejects
  negative cooldown durations and unknown preferred-cluster IDs. `RoundRobinRead`
  fails closed for unknown cluster IDs.
- **`NewCQLClient` side-effect atomicity**: `propagateClusterNames` and the
  missing-`Replayer` warning now run only after all validation passes — rejected
  configurations no longer mutate caller-supplied components.

### Documentation

- `docs/strict-write.md`: usage, behavior table, error types, `PartialWriteError`
  helpers, recovery probe configuration, drain interaction, and `StrictWriter`
  implementation guide.
- `docs/mirror.md`: target/publisher modes, semantics, runtime control,
  observability, and known parity gaps. `examples/mirror/` runnable examples.

## [1.3.0] — 2026-05-08

### Added

- **Session refresh — manual API**: `*CQLClient.SwapSession(cluster, newSession)`
  and `*CQLClient.RefreshSession(ctx, cluster)` recover from a permanently-dead
  underlying `cql.Session` (cluster restart with port reassignment, DNS
  rotation, host migration) without rebuilding the client. The topology
  watcher, replay worker, and any application-side references stay alive
  across the swap.
  - `SwapSession`: lowest-level escape hatch. Caller passes a fresh session
    they built; receives the old session back and decides when to close it.
    Lock-free on the read path via `atomic.Pointer[sessionHolder]`.
  - `RefreshSession`: high-level entry point. Invokes the registered
    `SessionRefresher`, atomically swaps the result in, and closes the old
    session.
  - `WithSessionRefresher(fn SessionRefresher)`: caller-supplied factory.
    Helix never imports a specific gocql driver — only the caller knows
    how to construct a session. The refresher receives the most recently
    observed failure error against this cluster (or nil if none) so it can
    tailor reconnection strategy.
  - New sentinels: `types.ErrInvalidCluster` (cluster B on a single-cluster
    client; unknown ClusterID), `types.ErrNoSessionRefresher` (RefreshSession
    called without a registered refresher).
- **Session refresh — automatic detection (`WithAutoRefresh`)**: Helix
  observes per-cluster op outcomes via a background goroutine and invokes
  the registered `SessionRefresher` automatically when a cluster's session
  is observed to be permanently dead. The decision is policy-independent
  (works with any `FailoverPolicy`) and references no driver-specific
  error types.
  - Trigger condition (all three required): `consecutiveFailures >=
    FailureThreshold` AND `time.Since(lastSuccess) >= SustainedFailureWindow`
    AND `time.Since(lastRefresh) >= MinRetryInterval` (throttle).
  - Conservative defaults (10 / 5 min / 1 min / 30 s / 30 s) — refresh
    storms are operationally far worse than slow recovery. Tunable via
    per-knob options: `WithAutoRefreshFailureThreshold`,
    `WithAutoRefreshSustainedFailureWindow`,
    `WithAutoRefreshMinRetryInterval`, `WithAutoRefreshCheckInterval`,
    `WithAutoRefreshRefreshTimeout`.
  - Throttle stamp set BEFORE invoking the refresher so a hung refresher
    cannot cause re-entrant double-fire.
  - Optional metrics interface `types.SessionRefreshMetrics` (Inc
    SessionRefreshAttempt / Success / Error). The CQLClient
    type-asserts on this interface and silently no-ops if the configured
    collector does not implement it, so by-hand `MetricsCollector`
    implementations stay source-compatible. The bundled
    `contrib/metrics/vm` collector implements it.
- **`NowProvider`** abstraction in `config.go`, mirroring `TimestampProvider`.
  Lets tests substitute a deterministic clock for the auto-refresh detector.
- **Session Refresh Guide** (`docs/session-refresh.md`): when you need this,
  quick start, decision logic, throttling, operational-state filtering,
  manual SwapSession/RefreshSession semantics, concurrency rules,
  observability, documented non-goals, production-shaped refresher example.
- **e2e/cql test suite** (`test/e2e/cql/`, build tag `e2e`): real-container
  failure-mode scenarios on Cassandra/ScyllaDB. Tests S1–S11 cover read/write
  failover, the LCB half-open transition, container Pause/Unpause and
  Stop/Start, hard SIGKILL, manual + auto session refresh, and the
  replay-queue conservation law under deliberate sustained-load overflow.
  Runs via `make test-e2e`; gated to opt-in via the build tag.
- **`testutil.CQLCluster` lifecycle methods**: `Stop`, `Start`, `Pause`,
  `Unpause`, `Kill`, `NetworkDisconnect`, `NetworkReconnect`, `Reconnect`,
  `RefreshHost`. Supports the e2e suite's container-level chaos.
- **Bounded retry for the memory replay worker**: New
  `WorkerConfig.MaxAttempts` field (default `5`) and `WithMaxAttempts(n)`
  option. The memory backend runs the first attempt synchronously on the
  dequeue loop and dispatches attempts 2..MaxAttempts to a bounded
  retry-goroutine pool, then drops via `OnDrop`. Splitting attempt 1
  from the rest keeps unrelated traffic flowing while a single payload
  retries; the bounded pool prevents goroutine fan-out under sustained
  failure storms. Mirrors the bounded-retry contract NATS already
  provides via JetStream's `MaxDeliver`.
- **Observability for `AdaptiveDualWrite` background writes**:
  `WithAdaptiveMetrics(m)`, `WithAdaptiveLogger(l)`,
  `WithAdaptiveClusterNames(names)` options on the strategy.
  `helix.NewCQLClient` auto-injects the client-level metrics collector and
  logger via `MetricsConfigured`/`SetMetrics` and
  `LoggerConfigured`/`SetLogger` interfaces, so the new visibility lights
  up by default with no caller change. Explicit `WithAdaptiveMetrics` /
  `WithAdaptiveLogger` configuration wins over auto-injection — callers
  who deliberately route background-write logs or metrics to a separate
  sink keep that routing.

### Bug Fixes

- **`CircuitBreaker.ShouldFailover` had no half-open probe path**: once the
  breaker tripped on a cluster, it stayed open indefinitely if traffic
  routed away (e.g., `StickyRead` to the survivor) — no `RecordSuccess`
  ever fired against the failed cluster, so the breaker had no path back
  to closed. Fix is two-part: (a) `ShouldFailover` now returns false when
  `time.Since(lastFailure) > resetTimeout`, allowing a probe; (b)
  `RecordFailure` clears the trip latch on the timeout-reset branch so
  multi-cycle outages emit `IncCircuitBreakerTrip` once per trip rather
  than once per the entire outage. "Leaky" half-open semantics are
  documented (concurrent callers may all probe the same cycle).
- **Auto-injection of metrics into replay worker**: when `WithMetrics(mc)`
  is set on the client but the worker is built without
  `WithWorkerMetrics(mc)`, worker-side `IncReplaySuccess` / `IncReplayDropped`
  / `IncReplayError` previously went into the worker's internal `NopMetrics`
  and were silently invisible to the client's collector. `NewCQLClient`
  now detects this via type-assertion (`MetricsConfigured() bool` +
  `SetMetrics(types.MetricsCollector)` on `*replay.Worker`) and injects
  the client's mc. Caller-supplied `WithWorkerMetrics(otherMc)` is NOT
  overwritten. The auto-memory worker (created internally when
  `WithAutoMemoryWorker` is set) inherits the client's mc by default.
- **Integration test `TestAllowedClusters_Integration_CAS_NotOverridden`
  fails on Scylla**: Scylla's `IF NOT EXISTS` returns 3 columns
  (`[applied]`, key, value) regardless of applied=true vs false, while
  Cassandra returns just `[applied]` when applied=true. gocql's `ScanCAS`
  errors on column-count mismatch. Fixed by passing two destination
  values to `ScanCAS` to match Scylla's wider response — works on both
  backends.
- **`CircuitBreaker.RecordFailure` mishandled `resetTimeout == 0`**: The
  half-open work above (a) made `ShouldFailover` skip the timed
  transition when `resetTimeout=0`, and (b) reset the failure counter to
  1 on the timeout-reset branch in `RecordFailure`. The (b) branch was
  missing a matching `resetTimeout > 0` guard, so with `resetTimeout=0`
  every failure after the first matched
  `time.Duration(now-lastFailure) > 0` and reset the counter to 1 — the
  breaker could never accumulate to threshold and silently failed open.
  `RecordFailure` now mirrors `ShouldFailover`: with `resetTimeout=0`,
  failures keep accumulating until an explicit `RecordSuccess` closes
  the breaker.
- **Memory replay worker had inert exponential backoff and no
  max-attempts cap**: `executeWithRetry` was always invoked with
  `attempt=1` from the polling loop, so `calculateBackoff` always
  returned the base `RetryDelay` regardless of attempt number — the
  documented "exponential backoff" was effectively a fixed delay. The
  re-enqueue retry strategy also had no upper bound: a permanently
  broken cluster bounced the same payload through the queue forever
  (until `ErrReplayQueueFull` happened to drop it via the re-enqueue
  path, with the misleading log line "queue full"). Replaced with a
  synchronous-first attempt + bounded asynchronous retries: attempt 1
  runs on the dequeue loop, attempts 2..MaxAttempts run in a dedicated
  retry goroutine pool (default 100). The dequeue loop is therefore
  never blocked behind a permanently-failing payload, including
  payloads targeting a different cluster. After MaxAttempts the
  payload drops via `OnDrop` with the actual failure error.
  **Behavior change**: callers that relied on infinite retry should
  set `WithMaxAttempts` higher (or use `NATSReplayer` whose
  `MaxDeliver` semantics are unchanged). When the retry pool is full
  under sustained failure, further failures drop immediately via
  `OnDrop` (reason `retry pool saturated`) rather than queue behind
  in-flight retries.
- **`topology/nats` watcher silently undrained clusters on transient
  errors**: Both `fetchAndEmit` (any `kv.Get` error) and `processEntry`
  (any `json.Unmarshal` error) called `handleNoDrain`, clearing drain
  state for both clusters. A NATS KV blip during the pollLoop fallback
  path or a malformed config push from operator tooling could silently
  undrain a cluster the operator had marked offline for maintenance.
  Fail closed instead: only `jetstream.ErrKeyNotFound` and explicit
  Delete/Purge operations clear drain state. All other errors preserve
  the last-known-good drain state, forcing an authoritative valid
  config (or an explicit Delete) to actually undrain.
- **`AdaptiveDualWrite` swallowed background-write errors**: When a
  degraded cluster's fire-and-forget goroutine returned a real error
  (not `ErrWriteAsync`/`ErrWriteDropped`), it returned silently — no
  metric, no log, no strike. The replay safety net handled eventual
  consistency, but operators couldn't tell a degraded cluster had
  progressed to permanently broken until they noticed replay backlog
  growing. The goroutine now emits `IncWriteError(cluster)` and a Warn
  log on real errors, so the transition from "merely degraded" to
  "actively erroring" is visible in dashboards.
- **NATS replay worker delayed redelivery for the unprocessed batch
  tail on shutdown**: When `stopCh` fired mid-batch, only the current
  message was Nak'd. Remaining messages in the batch stayed
  unacknowledged and relied on `AckWait` (default 30 s) before the
  broker re-delivered them — inserting a 30-second visible delay
  during graceful restarts before a fresh worker could see those
  messages again. `processMessages` now Naks every unprocessed message
  in the batch on shutdown so the broker re-delivers immediately. Each
  Nak is independent; an error on one does not block the others.
- **Adapter `Session.Close()` idempotency depended on driver internals**:
  Both `adapter/cql/v1.Session` and `adapter/cql/v2.Session` delegated
  Close directly to `gocql.Session.Close`. The `CQLClient` docstring
  promises Close on bundled adapters is idempotent, but in practice
  that guarantee leaned on each driver's own internal sync.Once — a
  future driver release that drops its internal idempotency would
  silently break the Helix promise. Added an explicit `sync.Once` in
  each adapter so idempotency is a Helix-level contract independent of
  any specific driver release.

### Documentation

- **`WithAllowedClusters` scope clarified**: The override applies to
  reads ONLY. Writes (`Exec`/`ExecContext`, batch `Exec`) and CAS
  operations always go through normal routing. To fence a cluster from
  writes, drain it via `TopologyWatcher`/`TopologyOperator` — drain
  skips writes to the affected cluster and enqueues them for replay.
  The previous godoc only flagged CAS as exempt, leaving dual-write
  behavior under override ambiguous.
- **`WorkerConfig.HighPriorityRatio` unit clarified**: The ratio is
  per-message for the memory backend but per-batch for the NATS
  backend. With `BatchSize=100` and `HighPriorityRatio=10`, NATS
  effectively processes ~1000 high-priority messages : ~100
  low-priority messages per scheduling cycle. Memory worker users who
  expected per-message semantics on NATS will see different operational
  behavior and can plan accordingly.
- **`NewMemoryWorker` shutdown burst documented**: `Stop` drains every
  pending payload via `OnDrop`. High-throughput systems can see a
  sudden burst of `OnDrop` callbacks at shutdown proportional to queue
  depth — size the handler (and any synchronous fallback persistence)
  accordingly.

### Internal

- **`*CQLClient.sessionA` / `sessionB`** migrated from `cql.Session` fields
  to `atomic.Pointer[sessionHolder]`. Pure refactor; existing tests pass
  unchanged. The wrapper struct is required because `cql.Session` is an
  interface, `atomic.Pointer[T]` requires a concrete type, and
  `atomic.Value` would panic when successive Stores have different
  dynamic types — which the upcoming `SwapSession` feature explicitly
  supports.
- **Per-cluster op-outcome tracking** (`recordOpOutcome` helper) wired
  into every hot-path success/failure site, including the dual-write
  per-cluster paths. Operational/data states (`ErrWriteAsync`,
  `ErrWriteDropped`, `ErrNotFound`) are filtered structurally — they
  don't accumulate as failures. The dual-write wiring is per-cluster
  (not gated on "all clusters succeeded") so a partial-success outage
  on B doesn't starve A's `lastSuccess`, preventing false-positive
  auto-refresh on the healthy cluster.
- **testcontainers-go** upgraded `v0.40.0 → v0.42.0`. Docker SDK API
  breakage in `ContainerPause` / `ContainerUnpause` (now require options
  structs and return result values) absorbed in the testutil shim.
- **`policy.safeWrite` panic recovery captures `runtime.Stack`**: The
  recovered panic error now embeds the goroutine stack, mirroring the
  `callAllowedClusters` recovery pattern in `cql_client.go`. Without
  the stack, "panic: ..." with no trace was useless for debugging
  panics that originated several frames deep in driver or caller code.
- **`NewCQLClient` auto-injection helper extracted**: Metrics and
  logger auto-injection for `ReplayWorker` and `WriteStrategy` moved
  into `autoInjectMetricsAndLogger` to keep cyclomatic complexity
  within the project's lint cap as new auto-inject targets land.

## [1.2.0] — 2026-04-15

### Added

- **`WithAllowedClusters`**: Operator-driven read routing override. When the
  provided `AllowedClustersFunc` returns a non-empty cluster list, the read
  strategy is bypassed and the list directly controls routing with optional
  failover. Strategy state (OnSuccess/OnFailure) is frozen during the override
  to prevent drift, and resumes cleanly when the override is removed. Key
  behaviors:
  - **Fail-closed**: unknown cluster IDs, drain conflicts, and panics all
    return errors (`ErrInvalidClusterOverride`, `ErrNoValidClusters`,
    `ErrClusterOverridePanic`) rather than falling through silently.
  - **FallbackRead fencing**: FallbackRead only probes the alternative cluster
    if it appears in the allowed list.
  - **CAS bypass**: CAS operations (ScanCAS, MapScanCAS, batch ExecCAS) are
    unaffected — they are write-like, single-cluster operations.
  - **Power-of-2 log backoff**: misconfiguration errors log on the 1st, 2nd,
    4th, 8th, … occurrence to prevent log storms at high QPS.
  - **Iterator paths**: override errors are deferred to `Close()`. Always call
    `Close()` and check its error.
- **`AllowedClustersFunc`** type: function signature for the override provider.
- **`ErrNoValidClusters`**, **`ErrInvalidClusterOverride`**,
  **`ErrClusterOverridePanic`**: New sentinel errors in `types/` for
  AllowedClusters fail-closed conditions.
- **Auto-recovery guide** (`docs/auto-recovery.md`): End-to-end recovery
  lifecycle documentation — when auto-recovery suffices, when operator
  intervention is needed, the coordinated 4-phase workflow, and common mistakes.
- **AllowedClusters section in `docs/strategy-policy.md`**: Override semantics,
  strategy freezing, drain intersection, FallbackRead fencing, CAS bypass,
  fail-closed behavior, and operator workflow.

### Bug Fixes

- **`PrimaryOnlyRead.OnFailure` drops reads when ClusterB fails in failed-over
  state**: When ClusterA failed and reads moved to ClusterB, a subsequent
  ClusterB failure returned `("", false)` — the read failed entirely even if
  ClusterA had recovered. `OnFailure` now returns ClusterA as a probe target.
  If the probe succeeds, `OnSuccess(ClusterA)` clears the failover state. If
  ClusterA is also down, both attempts fail (DualClusterError) and the next
  `Select()` still returns ClusterB — avoiding request-level A/B flipping.
- **`StickyRead.OnFailure` drops reads during cooldown**: When the preferred
  cluster failed and cooldown was still active, `OnFailure` returned
  `("", false)` — the read failed entirely. Now returns the alternative cluster
  for the current request without changing preferred. Reads succeed via retry,
  but each request during the cooldown window pays the cost of trying the
  preferred cluster first (elevated latency and error counts until cooldown
  expires and preferred can switch).

### Internal

- **`tryFallbackCluster` extraction**: The ~35 lines of shared failover tail
  logic (metrics, logging, session read, not-found handling, DualClusterError
  construction) duplicated between `executeOverrideFailover` and
  `executeNormalFailover` were extracted into a single helper.

### Tests

- 32 unit tests for AllowedClusters: single-cluster routing, failover within
  override, nil/empty return (normal behavior), toggle on/off, failover policy
  denial, drain filtering, drain conflict, strategy state freezing/resumption,
  iterator paths, CAS bypass, FallbackRead fencing, unknown cluster IDs, panic
  recovery, duplicate deduplication, single-cluster mode edge cases, snapshot
  consistency, and batch iterator paths.
- 17 integration tests for AllowedClusters against real Cassandra clusters:
  override routing, failover within override, drain interaction, single-cluster
  mode, CAS bypass, panic recovery, FallbackRead fencing, ForceDegrade
  coordination, and DefaultFallbackRead fencing.
- 7 unit tests for failover-back fixes: `PrimaryOnlyRead` ClusterB failure
  probes ClusterA, non-failed-over B failure does not probe, dual failure
  (both down), recovery timeout timer preservation; `StickyRead` cooldown
  still fails over (per-request), cooldown expired switches preferred,
  non-preferred failure with no cooldown bypass.
- 3 integration tests for failover-back behavior against real Cassandra
  clusters.
- 8 simulation soak-loop tests covering duration-bounded randomized scenario
  replay with inter-iteration queue drains and pre-verify drains.

---

## [1.1.0] — 2026-04-12

### Breaking Changes

#### Interface additions (compile-time)

The following methods were added to exported interfaces. **Custom implementations
must be updated to compile.**

| Interface | New method | Purpose |
|---|---|---|
| `helix.Query` / `adapter/cql.Query` | `FallbackRead() Query` | Enables best-effort read from both clusters |
| `types.MetricsCollector` | `IncReadDivergence(cluster ClusterID)` | Tracks fallback-read divergence events |

**Migration for `helix.Query` implementors**: Add a no-op `FallbackRead()` method
that returns the receiver. The testutil `MockQuery` already implements this.

**Migration for `MetricsCollector` implementors**: Add a no-op
`IncReadDivergence` method. See `internal/metrics/NopMetrics` for reference.

#### Not-found error contract change (silent behavior change)

The v1 and v2 CQL adapters now map `gocql.ErrNotFound` to `types.ErrNotFound`
in `Scan`, `ScanContext`, `MapScan`, and `MapScanContext`. This is a **silent
breaking change** for callers that check `errors.Is(err, gocql.ErrNotFound)`
directly — those checks will stop matching.

**Migration**: Replace:

```go
// Before — stops working after this release
if errors.Is(err, gocql.ErrNotFound) { ... }

// After — works with both old and new releases
if helix.IsNotFound(err) { ... }
// or
if errors.Is(err, helix.ErrNotFound) { ... }
```

### Removed

- **SQL client**: `SQLClient`, `NewSQLClient`, `NewSQLClientFromDB`, and the
  `adapter/sql` package have been deleted. The feature was incomplete and is not
  being carried forward. Helix is CQL-only going forward.

### Added

- **`FallbackRead`**: Best-effort read from both clusters for critical
  read-after-write scenarios. When the selected cluster returns not-found,
  Helix silently tries the other cluster before returning not-found to the
  caller. Activated per-query (`.FallbackRead()`), per-context
  (`helix.WithFallbackRead(ctx)`), or per-client
  (`helix.WithDefaultFallbackRead(true)`). Precedence:
  per-query > context > client default.
- **`types.ErrNotFound`** / **`helix.IsNotFound`**: Canonical not-found
  sentinel and helper. Adapters map driver-specific not-found errors to this
  sentinel at the boundary.
- **`IncReadDivergence` metric**: Fired when FallbackRead finds data on the
  alternative cluster, labeled with the stale cluster for replay-lag
  correlation.
- **`helix.ErrNotFound`** / **`helix.IsNotFound`**: Root-package re-exports
  for convenience.

### Bug Fixes

- **Not-found incorrectly treated as cluster failure**: `gocql.ErrNotFound`
  was flowing through the read path as a real error, triggering
  `IncReadError`, `RecordFailure`, and `OnFailure`. Not-found is now
  classified as a successful cluster response with no data — it never
  poisons health state or triggers failover.
- **Failover not-found leaking into `DualClusterError`**: When the primary
  cluster had a real error and the failover cluster returned not-found,
  the combined `DualClusterError` satisfied `helix.IsNotFound()` — callers
  would treat an inconclusive partial outage as "row definitively absent."
  Now returns the healthy cluster's `ErrNotFound` directly (no
  `DualClusterError`), preserving availability during single-cluster outages.
- **Failover not-found poisoning healthy cluster**: In the same path,
  `IncReadError` and `RecordFailure` were called on the failover cluster even
  when it correctly returned not-found. Repeated reads for missing rows during
  a partial outage could trip the healthy cluster's circuit breaker.
- **FallbackRead returning error when alternative is unreachable**: When the
  primary (healthy) cluster returned not-found and the alternative was down,
  `executeFallbackRead` returned the alternative's connection error. This
  made FallbackRead *decrease* availability versus not using it — the
  primary's not-found would have been returned cleanly without FallbackRead.
  Now returns `ErrNotFound` (the primary's healthy answer) while still
  recording health metrics on the unreachable cluster.
- **`WithTimestampProvider(nil)` panics on first write**: Passing `nil` to
  `WithTimestampProvider` stored a nil function pointer with no validation.
  Any subsequent write calling `getTimestamp()` would panic with a nil
  function dereference. `NewCQLClient` now resets a nil provider to
  `DefaultTimestampProvider` after options are applied, matching the existing
  nil-guard pattern for `Metrics` and `Logger`.
- **`MemoryReplayer.Dequeue` blocks forever after `Close`**: After `Close()`
  was called with both queues empty, `Dequeue` fell into a blocking `select`
  with no escape path — the underlying channels are intentionally never
  closed to prevent Enqueue panics. The documented contract ("returns false
  when closed and empty") was not implemented. `Dequeue` now checks
  `closed && Len() == 0` before entering the blocking select; remaining
  queued items are still drained before returning false.
- **Phantom `replay.NewWorker` / `WithExecutor` / `WithMaxRetries` in docs**:
  The README "Minimal Production Example", `docs/adaptive-dual-write.md`, and
  `replay/doc.go` all referenced a non-existent `replay.NewWorker` constructor
  and phantom `WithExecutor` / `WithMaxRetries` options. The actual
  constructors are `replay.NewMemoryWorker` and `replay.NewNATSWorker`.
  All three files have been corrected to use real API symbols.

### Tests

- 29 unit tests for FallbackRead behavior, error classification, metrics,
  drain bypass, chaining, precedence, and single-cluster mode.
- 16 integration tests against real Cassandra clusters:
  - 4 adapter round-trip tests proving `gocql.ErrNotFound` → `types.ErrNotFound`
    mapping through v1 and v2 adapters (Scan + MapScan).
  - 5 FallbackRead end-to-end tests: write-to-one-cluster read-back, MapScan
    variant, both-not-found, primary-has-data short-circuit, v2 adapter.
  - 1 partial-write + replay convergence scenario.
  - 1 primary-error + failover-not-found returns real error (not false
    not-found).
  - 3 metrics verification: divergence on stale cluster, not-found never trips
    failover, ReadTotal accounting for both clusters.
  - 2 activation-level tests: `WithDefaultFallbackRead(true)`,
    `WithFallbackRead(ctx)`.

---

## [1.0.0] — 2026-04-09

This release stabilizes the public API for long-term support. All interfaces
are now minimal and free of deprecated methods; the concrete adapter types
retain full backward compatibility for callers who used the deprecated API.

### Breaking Changes

The following methods have been **removed from the `CQLSession`, `Query`, and
`Batch` interfaces** in the root `helix` package and `adapter/cql` package.
They remain available on the concrete types in `adapter/cql/v1` and
`adapter/cql/v2` for callers who depend on them directly.

#### `CQLSession` / `adapter/cql.Session`

| Removed method | Replacement |
|---|---|
| `NewBatch(kind BatchType) Batch` | `Batch(kind BatchType) Batch` |
| `ExecuteBatch(batch Batch) error` | Use `Batch(...).Exec()` |
| `ExecuteBatchCAS(batch Batch, dest ...any) (bool, Iter, error)` | Use `Batch(...).ExecCAS(dest...)` |
| `MapExecuteBatchCAS(batch Batch, dest map[string]any) (bool, Iter, error)` | Use `Batch(...).MapExecCAS(dest)` |

#### `Query` / `adapter/cql.Query`

| Removed method | Replacement |
|---|---|
| `WithContext(ctx context.Context) Query` | Use `ExecContext`, `ScanContext`, `IterContext`, `MapScanContext`, `ScanCASContext`, `MapScanCASContext` |
| `SetConsistency(c Consistency) Query` | `Consistency(c Consistency) Query` |

#### `Batch` / `adapter/cql.Batch`

| Removed method | Replacement |
|---|---|
| `WithContext(ctx context.Context) Batch` | Use `ExecContext`, `ExecCASContext`, `MapExecCASContext` |
| `SetConsistency(c Consistency) Batch` | `Consistency(c Consistency) Batch` |

**Migration**: Replace `WithContext(ctx).Exec()` chains with the direct
`*Context(ctx)` variant (e.g. `.ExecContext(ctx)`, `.ScanContext(ctx)`).
These methods have been the recommended pattern since v0.4.0 and are
thread-safe, whereas `WithContext` mutated shared state without synchronization.

### Bug Fixes

#### `adapter/cql` — context propagation and nil-safety (v1 and v2 adapters)

- **v1 `Batch.ExecCASContext` / `MapExecCASContext`**: `batch.WithContext(ctx)`
  was called but its return value was discarded (gocql v1 returns a copy).
  Context was never applied; canceled contexts were silently ignored.
- **v2 `Query.ScanCAS` / `MapScanCAS` / `Batch.ExecCAS` / `MapExecCAS`**: The
  context stored by the deprecated `WithContext` call was not forwarded to the
  underlying driver, so a pre-canceled context had no effect.
- **v1 / v2 `NewSession(nil)`**: Passing a nil driver session silently created
  a deferred nil-dereference trap that bypassed `NewCQLClient`'s nil guard.
  `NewSession` now panics immediately with a descriptive message.
- **v2 doc.go**: Corrected wrong import path for `cassandra-gocql-driver`.

#### `policy` — data races, TOCTOU, and resilience gaps

- **`CircuitBreaker`**: Added per-cluster mutexes to serialize the
  load→check→store compound in `RecordFailure`/`RecordSuccess`, eliminating a
  TOCTOU race that could lose failure counts or emit duplicate metrics.
  Introduced one-shot trip flag so the `circuit-opened` metric fires exactly
  once per trip. Changed `clusterNames` to `atomic.Pointer` so
  `SetClusterNames` is race-free with concurrent record calls.
- **`LatencyCircuitBreaker`**: Added `WithLatencyMetrics` and
  `WithLatencyLogger` options; previously the embedded `CircuitBreaker` was
  always wired to no-op implementations, silently dropping all circuit-trip
  metrics and log events.
- **`SyncDualWrite.Execute`**: Added `ctx.Err()` check between the two
  sequential writes; skips the second write and returns `ctx.Err()` when the
  context is already canceled.
- **`AdaptiveDualWrite.ForceDegrade`**: Acquires mutex and resets `fastStrikes`
  atomically with the `isDegraded` transition, preventing stale fast-strike
  credit from immediately recovering a force-degraded cluster.

#### `policy` — `AdaptiveDualWrite` correctness (6 fixes)

- **Both-async returns `DualClusterError` (P0)**: When both clusters were in
  degraded (fire-and-forget) state, `executeDualWrite` returned
  `DualClusterError` and enqueued no replay. Now correctly returns
  `ErrWriteAsync` and enqueues replay for the non-nil result.
- **`recordFast` TOCTOU with `ForceRecover`**: Mutex acquired before
  `isDegraded` check so `slowStrikes` is always reset on a healthy cluster.
- **Counter compound transitions**: Replaced separate `atomic.Int32` fields
  with `sync.Mutex` + plain `int32` to make strike counter transitions
  race-free; `isDegraded` remains `atomic.Bool` for fast-path reads.
- **`ErrWriteDropped` recorded as slow strike**: Excluded `ErrWriteDropped`
  from `recordStrike` to avoid penalizing already-degraded clusters.
- **Duplicate delta strike**: `processLatencies` now skips the delta strike
  when the absolute-cap already fired in the same cycle.
- **Metric classification**: `ErrWriteAsync`/`ErrWriteDropped` are now
  classified as operational sentinels (emit `IncWriteAsync`/`IncWriteDropped`)
  rather than errors (previously emitted `IncWriteError`). Added
  `IncWriteAsync` and `IncWriteDropped` to `MetricsCollector`.

### Tests

- Added 13 new integration tests covering adapter/cql fix verification and
  previously untested code paths:
  - 6 fix-verification tests in `context_test.go` proving Fix #1 (v1 CAS
    context drop) and Fix #4 (v2 CAS `WithContext` ignored) are corrected
  - 3 v1 gap tests: `ScanCAS`, `ScanCASContext`, `Batch.ExecCAS`,
    `Batch.ExecCASContext`
  - 4 v2 comprehensive tests: context methods, CAS operations, batch CAS,
    batch context operations
- Documented Cassandra LWT column ordering in test code: partition key first,
  then non-key columns alphabetically (not in `CREATE TABLE` order).

---

## [0.5.0] — prior release

See git history for changes prior to v1.0.0.
