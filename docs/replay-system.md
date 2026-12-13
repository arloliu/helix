# Helix Replay System

The Helix Replay System provides **asynchronous reconciliation** for partial write failures in dual-cluster deployments. When a write succeeds on one cluster but fails on another, the failed write is enqueued for later replay.

## Quick Reference: Replayer vs ReplayWorker

| Component | Purpose | Config Option | Required? |
|-----------|---------|---------------|-----------|
| **Replayer** | **Queue** - stores failed writes | `WithReplayer()` | Yes, for production |
| **ReplayWorker** | **Consumer** - processes the queue | `WithReplayWorker()` | Optional* |

**In simple terms:**
- `Replayer` = "Where do I put failed writes?" (the queue)
- `ReplayWorker` = "Who processes the queue?" (the consumer)

**\*When to use each:**

```go
// Development: Both in same process (simple)
// The worker carries its own gate: see "Hold Replay Back per Cluster".
client, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithReplayer(replayer),       // Queue
    helix.WithReplayWorker(worker),     // Consumer (auto-starts)
)

// Production microservices: Separate processes
// App instances: Only the queue
client, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithReplayer(replayer),       // Queue only
    // No worker - handled by dedicated replay service
)
```

See [Deployment Patterns](#deployment-patterns) for detailed examples.

---

## Overview

```mermaid
%%{init:{'theme':'neutral'}}%%

flowchart TB
    subgraph Application
        A[Application] --> B["CQLClient.Query().Exec()"]
    end

    B --> C[Cluster A]
    B --> D[Cluster B]

    C -->|SUCCESS| E[Return nil to caller]
    D -->|FAILURE| F["Replayer.Enqueue()"]

    F --> G[(Replay Queue)]
    G --> H[Worker dequeues & replays to Cluster B]
```

## Components

### Replayer (Queue Interface)

The `Replayer` interface abstracts the message queue:

```go
type Replayer interface {
    Enqueue(ctx context.Context, payload ReplayPayload) error
}
```

The client calls `Enqueue` on the goroutine of the write whose leg failed, on a context that keeps the caller's values but not its deadline, so a slow `Enqueue` holds the caller beyond the leg's own `WithClusterWriteTimeout` — with `NATSReplayer`, for up to `WithPublishTimeout` (5s by default) when the server does not acknowledge the publish.
A leg that a strategy completes in the background (an `AdaptiveDualWrite` leg on a degraded cluster) is admitted from that goroutine instead, and it holds its fire-and-forget slot for the whole admission, so `WithAdaptiveFireForgetLimit` bounds how many of those are pending at once.
A write that finds every slot held is dropped (`ErrWriteDropped`) and its payload is admitted on the calling goroutine, so the caller waits out the slow `Enqueue` rather than the strategy accumulating goroutines behind it.
A custom `Enqueue` must return within a bounded time — reject or time out — rather than block until space appears, since while every slot is held no further background write is accepted and each new write to the degraded cluster is dropped and admitted by its own caller; `MemoryReplayer` returns `ErrReplayQueueFull` at once and `NATSReplayer` gives up after `WithPublishTimeout`.

A `NATSReplayer` publish that times out because the connection to the server is down is not necessarily lost.
The NATS client keeps publishes made while it is reconnecting in its reconnect buffer (`nats.ReconnectBufSize`, 8 MB by default)
and sends them once the connection is back, so such a payload may still reach the stream and be replayed.
The client still counts it in `{prefix}_replay_dropped_total`, logs it, and emits `replay_dropped`,
because `Enqueue` returned an error:
for a short NATS outage, read that drop as possible loss, not certain loss.
Once the reconnect buffer is full, publishes fail at once and those payloads are lost.

**Implementations:**

| Implementation | Durability | Use Case |
|---------------|------------|----------|
| `MemoryReplayer` | Volatile (lost on crash) | Development, testing |
| `NATSReplayer` | Durable within configured retention limits | Production |

**Configuration validation:**

- `NewMemoryReplayer` is the compatibility constructor.
    Invalid capacity values are normalized to a safe minimum.
- `NewMemoryReplayerChecked` returns `error`
    (joined `*types.OptionError`) when options are invalid.
- `NewNATSReplayer` already returns `error` and now validates option
    values at construction time, returning joined `*types.OptionError`
    values for invalid configuration.

```go
replayer, err := replay.NewMemoryReplayerChecked(
        replay.WithQueueCapacity(10000),
        replay.WithMemoryHighPriorityRatio(10),
)
if err != nil {
        return fmt.Errorf("configure memory replayer: %w", err)
}
```

`NATSReplayer` is intentionally bounded by `MaxAge`, `MaxMsgs`, and
`MaxBytes`. The default stream policy is availability-first: when the stream
hits a size/count limit, JetStream discards older replay messages so newer
partial writes can still be admitted. This keeps the service accepting writes
and prioritizes convergence of recent data, but it means the replay recovery
window is finite. Use `WithRejectNewOnLimit()` for backpressure-first behavior
that preserves already-admitted replay messages and fails new enqueue attempts
when the stream is full.
On a stream an administrator owns, the limits and the discard policy are the administrator's;
see [Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns).

### Replay Worker (Consumer)

The `Worker` consumes messages from the queue and executes them against the target cluster:

```go
type ReplayWorker interface {
    Start() error
    Stop()
    IsRunning() bool
}
```

`Stop()` blocks until the worker's in-flight batch returns, and `client.Close()` waits for it in turn.
Every call waits, including one made while another `Stop()` is in progress,
so a worker can be stopped from several goroutines,
and `client.Close()` still closes the sessions only after the worker has stopped.
When `Stop()` returns, every executor call and every callback of the worker has returned,
and the goroutines `Start()` registered have exited.
Both workers cancel the context of the attempt in flight, so `Stop()` returns as soon as the `ExecuteFunc` honours it,
and neither counts the interrupted attempt as a replay error.
The NATS worker NAKs the interrupted message for redelivery, so a restarted worker picks it up again;
the memory worker reports the interrupted payload through `WithOnDrop` with the reason `shutdown`,
as it does for the payloads still waiting in its queue, because that queue does not survive the process.
`WithExecuteTimeout` bounds an `ExecuteFunc` that honours its context.
One that ignores its context holds `Stop()` until it returns, however long that takes.
A NATS worker's `Stop()` also waits for a fetch in flight to end, because nothing can cancel one:
up to about 250ms while the server answers, about 1.25s when it does not, and longer when the server's replies arrive late.
Once the worker has seen the stop it starts no further fetch.
`Stop()` also waits for a consumer creation in flight on the same replayer,
which every fetch from that replayer waits for:
up to five seconds when only workers use the replayer,
and as long as the caller's deadline allows when a manual `Dequeue` or `DequeueByPriority` is creating the consumer.
`client.Close()` stops the client's replay worker and its mirror replay worker,
and waits that long for each of them that runs on NATS.
A manual `Pending` or `PendingByCluster` does not hold `Stop()`:
the worker's own reads of the stream's state wait for such a call, and stop waiting when the worker is stopped.

Everything the worker calls synchronously runs on a goroutine that `Stop()` waits for,
so none of it may call `Stop()` or the client's `Close()`:
the call would wait for itself, and every other `Stop()` and `Close()` would wait with it.

| Called by the worker | Runs on |
|---|---|
| `ExecuteFunc` | The cluster's loop, or a retry-pool goroutine on the memory worker |
| `WithOnSuccess`, `WithOnError` | The same goroutines as the executor |
| `WithOnDrop` | The same goroutines, and the shutdown sweep while `Stop()` is waiting |
| `WithReplayClassifier` | The same goroutines, after a failed attempt under `RetryWhileRetained` |
| `WithClusterGate` | Both cluster loops, and on the memory worker the retry-pool goroutines and the retained scheduler both clusters share |
| Metrics collector (`WithWorkerMetrics`, or the client's) | Every worker goroutine, the eviction watch included |
| `WithWorkerLogger` | Every worker goroutine |
| Event emitter (`SetEventEmitter`) | The eviction watch, inline |
| `WithOnCorruptMessage` on the NATS replayer | The worker goroutine that fetched the message; the caller's own on a manual `Dequeue` |

To stop from a callback, hand the stop to another goroutine and do not wait for it there.
`Start()` from a callback is allowed: once a stop has begun, it returns the stopped error.

`Stop()` is terminal for a worker instance. After a worker has been stopped,
construct a new worker rather than calling `Start()` again.

`WithExecuteTimeout` is the outer bound on one attempt.
A worker built on `client.DefaultExecuteFunc()` also bounds each attempt by
`helix.WithClusterWriteTimeout` when that option is set, exactly as it bounds a
live write leg.
An attempt that expires returns `types.ErrClusterTimeout`, which
`DefaultReplayClassifier` treats as retryable, so a stalled cluster costs the
leg timeout per attempt rather than the worker's whole execute budget.
Under `RetryWhileRetained` (the default) a retryable attempt spends no poison
budget, so the payload stays queued and is attempted again.
Under `RetryBounded` every failed attempt spends one of `WithMaxAttempts`, so
the shorter per-attempt bound also reaches the drop sooner: `MaxAttempts x
ClusterWriteTimeout` rather than `MaxAttempts x ExecuteTimeout`.

**Implementations:**

| Implementation | Processing Model | Use Case |
|---------------|------------------|----------|
| `MemoryWorker` | One dequeue goroutine per cluster + a shared bounded retry pool | Paired with MemoryReplayer |
| `NATSWorker` | One dequeue goroutine per cluster | Paired with NATSReplayer |

**Configuration validation:**

- `NewMemoryWorker` and `NewNATSWorker` are compatibility constructors.
    They replace an invalid option value with a usable one, which is not always the default:
    a non-positive batch size, poll interval, retry delay, maximum retry delay, execute timeout or retry window takes its default,
    a non-positive `WithMaxAttempts` becomes 1,
    a `WithMaxRetryDelay` below `WithRetryDelay` is raised to it,
    a retry policy other than `RetryBounded` or `RetryWhileRetained` becomes `RetryWhileRetained`,
    and a negative `WithHighPriorityRatio` schedules 1:1.
    Invalid cluster names are used as given.
    They keep an invalid input, such as a nil execute function, as the error `Start` returns,
    and `NewNATSWorker` does the same for `RetryBounded` on a replayer whose `WithMaxDeliver` is not positive.
- `NewMemoryWorkerChecked` and `NewNATSWorkerChecked`
    return `error` (joined `*types.OptionError`) when constructor inputs
    or options are invalid.
- A NATS worker's batch size (100 by default) must not exceed the replayer's `WithMaxRequestBatch`,
    because the server refuses a pull that asks for more.
    `NewNATSWorkerChecked` rejects a larger batch size.
    `NewNATSWorker` logs one warning when the worker is built, and each fetch asks for the limit instead.
- Both NATS worker constructors refuse a replayer that `NewNATSReplayer` did not build, the zero value included:
    `NewNATSWorkerChecked` with an option error on `replayer`,
    `NewNATSWorker` with the error `Start` returns.
- A `NewNATSWorker` that keeps an error for `Start` leaves the replayer as it was:
    it installs no corrupt-message observer and no redelivery schedule, and keeps the cached consumers.

The memory worker runs one dequeue loop per cluster
and dispatches retry attempts to a bounded goroutine pool (default 100) shared by both,
so neither a permanently-failing payload nor a target that hangs stalls the payloads behind it.
Retries and drop semantics are detailed in
[Retry Policies](#retry-policies) below.

---

## Deployment Patterns

### Pattern 1: Embedded Worker (Development/Simple Deployments)

The worker runs in the same process as the application. This is the simplest setup but offers limited durability.

```mermaid
%%{init:{'theme':'neutral'}}%%

flowchart LR
    subgraph "Application Process"
        A[CQLClient<br/>writes] --> B[MemoryReplayer<br/>in-memory]
        C[MemoryWorker<br/>goroutines] --> B
    end
```

**Code Example (Recommended - using DefaultExecuteFunc):**

```go
package main

import (
    "log"
    "time"

    "github.com/arloliu/helix"
    "github.com/arloliu/helix/replay"
)

func main() {
    // Create sessions for both clusters
    sessionA := createSession("cluster-a.example.com")
    sessionB := createSession("cluster-b.example.com")

    // Create in-memory replayer
    replayer := replay.NewMemoryReplayer(
        replay.WithQueueCapacity(10000),
    )

    // Create client first (needed for DefaultExecuteFunc)
    client, err := helix.NewCQLClient(sessionA, sessionB,
        helix.WithReplayer(replayer),
    )
    if err != nil {
        log.Fatal(err)
    }

    // Create worker using DefaultExecuteFunc - automatically routes
    // replays to the correct cluster and preserves timestamps.
    // ExecuteTimeout is the outer bound; add helix.WithClusterWriteTimeout
    // to the client to bound each attempt more tightly.
    // WithClusterGate(client.ReplayAllowed) holds replay to a cluster the
    // client sees as draining or degraded, as the client's own worker does.
    worker := replay.NewMemoryWorker(replayer, client.DefaultExecuteFunc(),
        replay.WithClusterGate(client.ReplayAllowed),
        replay.WithPollInterval(100*time.Millisecond),
        replay.WithExecuteTimeout(30*time.Second),
    )

    // Start the worker; stop it before closing the client.
    if err := worker.Start(); err != nil {
        log.Fatal(err)
    }
    defer client.Close()
    defer worker.Stop()

    // Use client normally
    err = client.Query("INSERT INTO users (id, name) VALUES (?, ?)",
        "user-1", "Alice").Exec()
    if err != nil {
        log.Printf("Both clusters failed: %v", err)
    }
    // If only one cluster failed, err is nil and replay is enqueued
}
```

**When to use:**
- Development and testing
- Single-instance deployments
- When message loss on crash is acceptable

**Limitations:**
- Messages lost if application crashes
- No horizontal scaling of replay processing

---

### Pattern 2: NATS with Embedded Worker

Durable queue with NATS JetStream, worker still in same process:

```mermaid
%%{init:{'theme':'neutral'}}%%

flowchart TB
    subgraph "Application Process"
        A[CQLClient<br/>writes] --> B[NATSReplayer]
        C[NATSWorker<br/>goroutines] --> B
    end

    B <--> D[(NATS JetStream<br/>durable)]
```

**Code Example:**

```go
package main

import (
    "log"
    "time"

    "github.com/nats-io/nats.go"
    "github.com/nats-io/nats.go/jetstream"

    "github.com/arloliu/helix"
    "github.com/arloliu/helix/replay"
    "github.com/arloliu/helix/types"
)

func main() {
    // Connect to NATS
    nc, err := nats.Connect("nats://localhost:4222")
    if err != nil {
        log.Fatal(err)
    }
    defer nc.Close()

    // Create JetStream context
    js, err := jetstream.New(nc)
    if err != nil {
        log.Fatal(err)
    }

    // Create sessions
    sessionA := createSession("cluster-a.example.com")
    sessionB := createSession("cluster-b.example.com")

    // Create NATS replayer (durable); it creates or updates the stream with these limits.
    // For a stream an administrator owns, see Best Practices 14 instead.
    replayer, err := replay.NewNATSReplayer(js,
        replay.WithStreamName("helix-replay"),
        replay.WithSubjectPrefix("helix.replay"),
        replay.WithMaxAge(24*time.Hour),        // Retain for 24 hours
        replay.WithMaxMsgs(1_000_000),          // Max 1M messages
        replay.WithReplicas(3),                 // 3-way replication
    )
    if err != nil {
        log.Fatal(err)
    }
    defer replayer.Close()

    // Create client first (needed for DefaultExecuteFunc)
    client, err := helix.NewCQLClient(sessionA, sessionB,
        helix.WithReplayer(replayer),
    )
    if err != nil {
        log.Fatal(err)
    }

    // Create NATS worker using DefaultExecuteFunc, gated like the client's own worker
    worker := replay.NewNATSWorker(replayer, client.DefaultExecuteFunc(),
        replay.WithClusterGate(client.ReplayAllowed),
        replay.WithBatchSize(100),
        replay.WithPollInterval(500*time.Millisecond),
        replay.WithExecuteTimeout(30*time.Second),
        replay.WithOnSuccess(func(p types.ReplayPayload) {
            log.Printf("Replay succeeded: cluster=%s query=%s",
                p.TargetCluster, p.Query)
        }),
        replay.WithOnError(func(p types.ReplayPayload, err error, attempt int) {
            log.Printf("Replay failed: cluster=%s attempt=%d err=%v",
                p.TargetCluster, attempt, err)
        }),
    )

    // Start the worker; stop it before closing the client.
    if err := worker.Start(); err != nil {
        log.Fatal(err)
    }
    defer client.Close()
    defer worker.Stop()

    // Use client...
}
```

While the gate holds a cluster, its messages stay in the stream,
where they keep ageing toward `MaxAge` and count against the stream limits.
The gate is local to this worker: another process on the stream, a worker built without it,
and a manual `Dequeue` do not apply it.

**When to use:**
- Small to medium deployments
- When you need durability but not dedicated replay infrastructure
- Single-tenant applications

**Limitations:**
- Worker lifecycle tied to application
- Limited horizontal scaling

---

### Using DefaultExecuteFunc

The `client.DefaultExecuteFunc()` method provides a convenient way to create the execute function
for replay workers. It automatically handles:

- **Routing**: Directs replays to the correct cluster (A or B) based on `payload.TargetCluster`
- **Batch Operations**: Properly handles batch payloads with correct `BatchType`
- **Timestamp Preservation**: Applies the original write timestamp for idempotency
- **Context Handling**: Respects context cancellation and timeouts

It does not consult the client's replay gate.
Give the worker `replay.WithClusterGate(client.ReplayAllowed)`, as the patterns above do,
so replay waits while the client sees a cluster as draining or degraded or its `WithReplayGate` predicate refuses it.
A worker built after the client gets nothing from it, where a worker passed to `WithReplayWorker` gets three things:
give it `replay.WithWorkerMetrics` with the client's collector, or its replay metrics go nowhere,
and `replay.WithWorkerClusterNames`, or its log lines name the clusters A and B.
The third, the client's event dispatcher, is not exported:
a NATS worker with `WithEvictionWatch` delivers its `EventReplayEvicted` events to your `WithOnClusterEvent` handler
only through an emitter you give its `SetEventEmitter` before `Start`.

**When to use DefaultExecuteFunc:**
- All patterns (embedded worker or dedicated service)
- When you want the simplest setup with automatic routing

**When NOT to use DefaultExecuteFunc:**
- When you need custom logic (transformations, filtering, custom metrics per query)
- When you want to use raw `gocql.Session` without helix adapters

---

### Pattern 3: Dedicated Replay Service (Production Recommended)

For production deployments, run the replay worker as a **separate service**:

```mermaid
%%{init:{'theme':'neutral'}}%%

flowchart TB
    subgraph "Application Pod 1"
        A1[CQLClient] --> B1[NATSReplayer<br/>Enqueue only]
    end

    subgraph "Application Pod 2"
        A2[CQLClient] --> B2[NATSReplayer<br/>Enqueue only]
    end

    B1 --> NATS[(NATS JetStream<br/>durable)]
    B2 --> NATS

    NATS --> C1
    NATS --> C2

    subgraph "Replay Service Pod 1"
        C1[NATSWorker<br/>Dequeue only]
    end

    subgraph "Replay Service Pod 2"
        C2[NATSWorker<br/>Dequeue only]
    end
```

**Application Code (Enqueue Only):**

```go
// cmd/app/main.go
package main

import (
    "log"

    "github.com/nats-io/nats.go"
    "github.com/nats-io/nats.go/jetstream"

    "github.com/arloliu/helix"
    "github.com/arloliu/helix/replay"
)

func main() {
    nc, _ := nats.Connect("nats://nats.example.com:4222")
    defer nc.Close()

    js, _ := jetstream.New(nc)

    sessionA := createSession("cluster-a.example.com")
    sessionB := createSession("cluster-b.example.com")

    // Create replayer - NO WORKER
    replayer, _ := replay.NewNATSReplayer(js,
        replay.WithStreamName("helix-replay"),
    )
    defer replayer.Close()

    // Create client with replayer only (no worker)
    client, _ := helix.NewCQLClient(sessionA, sessionB,
        helix.WithReplayer(replayer),
        // NOTE: No WithReplayWorker - handled by separate service
    )
    defer client.Close()

    // Application logic...
    // Failed writes are enqueued but processed by the replay service
}
```

**Replay Service Code (Dequeue Only):**

```go
// cmd/replay-service/main.go
package main

import (
    "log"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/nats-io/nats.go"
    "github.com/nats-io/nats.go/jetstream"

    "github.com/arloliu/helix"
    "github.com/arloliu/helix/replay"
    "github.com/arloliu/helix/types"
)

func main() {
    // Connect to NATS
    nc, err := nats.Connect("nats://nats.example.com:4222")
    if err != nil {
        log.Fatal(err)
    }
    defer nc.Close()

    js, _ := jetstream.New(nc)

    // Create sessions to both clusters
    sessionA := createSession("cluster-a.example.com")
    sessionB := createSession("cluster-b.example.com")

    // Create replayer (same config as application)
    replayer, err := replay.NewNATSReplayer(js,
        replay.WithStreamName("helix-replay"),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer replayer.Close()

    // Create a CQLClient to get DefaultExecuteFunc
    // Note: This client is only used for replay execution, not for writes
    client, err := helix.NewCQLClient(sessionA, sessionB)
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    // Create worker with DefaultExecuteFunc and callbacks for observability
    worker := replay.NewNATSWorker(replayer, client.DefaultExecuteFunc(),
        replay.WithClusterGate(client.ReplayAllowed),
        replay.WithBatchSize(100),
        replay.WithPollInterval(500*time.Millisecond),
        replay.WithOnSuccess(func(p types.ReplayPayload) {
            metrics.ReplaySuccessTotal.Inc()
            log.Printf("Replay OK: cluster=%s", p.TargetCluster)
        }),
        replay.WithOnError(func(p types.ReplayPayload, err error, attempt int) {
            metrics.ReplayErrorTotal.Inc()
            log.Printf("Replay FAIL: cluster=%s attempt=%d err=%v",
                p.TargetCluster, attempt, err)
        }),
        replay.WithOnDrop(func(p types.ReplayPayload, err error) {
            metrics.ReplayDropTotal.Inc()
            log.Printf("Replay DROPPED: cluster=%s query=%s err=%v",
                p.TargetCluster, p.Query, err)
        }),
    )

    // Start worker
    if err := worker.Start(); err != nil {
        log.Fatal(err)
    }

    log.Println("Replay service started, waiting for messages...")

    // Wait for shutdown signal
    sigCh := make(chan os.Signal, 1)
    signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
    <-sigCh

    log.Println("Shutting down...")
    worker.Stop()
    log.Println("Replay service stopped")
}
```

In the replay service, `client.ReplayAllowed` applies only drain, when the service has a `TopologyWatcher`,
and the service's own `WithReplayGate`:
the degraded state lives in the application pods that perform the live writes, and does not reach this process.
Messages held for a gated cluster stay in the stream, subject to `MaxAge` and the stream limits.

On a stream an administrator owns, the application pods and the replay service all bind,
and only the replay service runs a worker, so only it reports a later change of the stream;
see [Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns).

**When to use:**
- Production deployments
- Multi-tenant or high-throughput systems
- When you need independent scaling of replay processing
- When you need isolation between application and replay logic

**Benefits:**
- **Horizontal scaling**: Add more replay service pods independently
- **Isolation**: Replay failures don't affect main application
- **Resource management**: Dedicate CPU/memory to replay processing
- **Resilience**: Application can crash, messages persist, replay continues
- **Observability**: Centralized metrics and logging for replay operations

---

## Retry Policies

A worker decides what happens after a replay attempt fails.
Both backends offer two policies, selected with `WithRetryPolicy`;
`RetryWhileRetained` is the default.

On NATS the policy belongs to the stream, not to one worker.
Every process on a stream shares the same durable consumers, and the policy decides the delivery limit they carry,
so every worker on a stream must run the same policy
(see [One Configuration per Stream](#12-one-configuration-per-stream)).
Changing the policy, or changing `WithMaxDeliver` under `RetryBounded`, is not a rolling change:
stop every worker on the stream first.

Within one process a `NATSReplayer` enforces one policy.
The first NATS worker built on it fixes the policy, whether or not that worker is ever started,
and a later worker with the other policy is refused:
`NewNATSWorkerChecked` returns a `types.OptionError` on `WithRetryPolicy`,
and `NewNATSWorker` keeps that error for `Start`.
A refused worker changes nothing on the replayer.
Nothing resets the policy, neither stopping the workers nor closing the replayer,
so changing it in one process needs every worker stopped and a new replayer.
The worker `WithMirrorReplayer` builds counts too:
it runs `RetryWhileRetained` unless its options set `WithRetryPolicy`,
so given a replayer that already has a `RetryBounded` worker,
`NewCQLClient` fails with `start mirror replay worker:` wrapping that error,
and a `RetryBounded` worker built on the replayer after the client is refused.
Across replayers, in one process or several, nothing is refused;
the consumer check reports the difference (see [One Configuration per Stream](#12-one-configuration-per-stream)).
A switch from `RetryWhileRetained` to `RetryBounded` also strands every message whose delivery count is already at or over the new limit,
unless the consumers are deleted before the workers start again
(see [Messages Stay in the Stream and Are Never Delivered](#messages-stay-in-the-stream-and-are-never-delivered)).

### `RetryBounded`

Every failed attempt consumes one unit of a fixed budget:
`WithMaxAttempts` on the memory worker, `WithMaxDeliver` on the NATS replayer.
When the budget is spent the worker gives the payload up and reports the drop through `OnDrop`,
with the meaning [Drop reasons](#drop-reasons) gives it.
Select it with `replay.WithRetryPolicy(replay.RetryBounded)`.

This is a short retry buffer, not an outage backlog.
With default settings a payload survives only a few seconds:

| Backend | Budget | Delay between attempts | Effective survival window |
|---------|--------|------------------------|---------------------------|
| Memory | `MaxAttempts` = 5 | 100 ms, 200 ms, 400 ms, 800 ms | about 1.5 s after the first attempt |
| NATS | `MaxDeliver` = 5 | at least 100 ms, 200 ms, 400 ms, 800 ms | 2 to 3 s after the first attempt |

On NATS the worker asks the server for each delay with a delayed `Nak`, `RetryDelay` doubling up to `MaxRetryDelay`.
The delay is a floor: the retry runs once the server has redelivered the message into one of the worker's fetches and that fetch has ended.
The window in the table is for a message alone in its queue.
A message that is waiting out its delay still counts toward the consumer's `MaxAckPending`.

Any outage longer than that leaves the returning cluster permanently behind.
Use this policy only when replay loss is acceptable.

### `RetryWhileRetained` (default)

A payload is retried for as long as it is retained, on an exponential backoff
starting at `RetryDelay` and capped by `MaxRetryDelay`:

| Backend | Retained until | What holds the payload |
|---------|----------------|------------------------|
| Memory | `WithRetryWindow` elapses (default 24 h) | Its capacity slot, held from dequeue until success or drop |
| NATS | The stream's `MaxAge` elapses | The stream; the worker's consumers carry unlimited deliveries and every failed attempt is a delayed `Nak` |

Each failed attempt is classified into a **disposition** by a
`ReplayClassifier` (`DefaultReplayClassifier` unless `WithReplayClassifier`
is set):

| Disposition | Produced by default for | Effect |
|-------------|-------------------------|--------|
| `DispositionDefer` | `types.ErrClusterUnreachable` (no connections, closed session, coordinator unavailable) | Retry on the backoff schedule; never counts toward the poison budget |
| `DispositionRetry` | Every other error | Same as defer |
| `DispositionDeadLetter` | `types.ErrInvalidCluster`, `types.ErrInvalidTimestamp` | Counts toward the poison budget (`WithMaxAttempts` on either backend); when it is spent the payload is dropped |

The bundled adapters wrap driver connectivity errors in
`types.ErrClusterUnreachable`, so the default classifier works out of the box
with `DefaultExecuteFunc`.
A custom `ExecuteFunc` that returns its own errors is retried until the
retention bound unless a custom classifier dead-letters them.

```go
worker := replay.NewMemoryWorker(replayer, client.DefaultExecuteFunc(),
    replay.WithClusterGate(client.ReplayAllowed),
    replay.WithRetryPolicy(replay.RetryWhileRetained),
    replay.WithRetryWindow(6*time.Hour), // memory only
    replay.WithReplayClassifier(func(err error) replay.ReplayDisposition {
        if errors.Is(err, myPoisonErr) {
            return replay.DispositionDeadLetter
        }
        return replay.DefaultReplayClassifier(err)
    }),
)
```

Under this policy the NATS worker keeps a dead-letter count per stream
sequence in memory.
A worker restart resets that count; the message is simply retried again.

#### Recreating or restoring the replay stream

The NATS worker keys each dead-letter count by the message's stream sequence and nothing else,
and each worker keeps counts of its own.
A count is released when the worker sends a `Term` for the message or replays it successfully,
and on each successful read of a cluster's queue depth,
which releases every count below the stream's first sequence, the oldest sequence the stream still holds.
A count above the first sequence stays until the first sequence passes it;
under `WithMaxAge(0)` nothing makes it pass, so counts can gather behind one message that is never settled.

A stream that is deleted and created again, or restored from a snapshot, while a worker keeps running,
uses sequences it has used before, and the worker cannot tell.
A new message can then start from the count an old message left at the same sequence,
and be given up after fewer dead-letter verdicts than `WithMaxAttempts`.
A depth read answered by the old stream and applied after the new stream holds messages can release a live count,
so that message gets more dead-letter verdicts than `WithMaxAttempts` before it is given up.
Each occurrence is bounded by `WithMaxAttempts`, and the effect lasts as long as the worker does:
a stopped worker cannot be started again, and a new worker starts with no counts.

Stop every worker on the stream before its sequence history is replaced, and build new workers afterwards.
The rule holds for an administrator who replaces a stream that replayers bind to,
see [Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns).
Replacing the workers afterwards ends the effect, but does not bring back a message already given up.

#### Failing messages and the consumer's pending limit

On NATS a failed attempt that is not given up on is a delayed `Nak`,
and the message keeps its place in its consumer's pending count until it succeeds or is given up on.
Under the default classifier that is every error except `types.ErrInvalidCluster` and `types.ErrInvalidTimestamp`,
so a backlog of messages that keep failing for a reason the classifier does not name stays pending for as long as the stream retains it.
The server hands out redeliveries that are due before new messages,
so a growing failing backlog first slows new messages for that cluster and priority.
Once the pending count reaches the consumer's `MaxAckPending` (default 1000, shared by every process on the stream),
the server delivers no new message from that consumer until the count falls;
with nothing else done, that is when the stream's limits remove the failing messages.
[Monitor Replay Queue Depth](#5-monitor-replay-queue-depth) gives the gauges that show a consumer in this state.

None of these settings guarantees progress for new messages.

| Setting | What it does | What it does not do |
|---|---|---|
| `WithMaxAckPending(n)` on the replayer (must be positive) | Raising it raises the number of failing messages that can wait before new messages stop being delivered. | It does not put new messages ahead of redeliveries that are due. Lowering it makes the block start sooner. The value is written to a consumer that every process on the stream shares, so the value of the process that wrote it last is the one in effect (see [One Configuration per Stream](#12-one-configuration-per-stream)). There is no unlimited setting. |
| `WithMaxRetryDelay(d)` on the worker | Caps the delay the worker asks for when it returns a failed message for redelivery. A longer cap asks for fewer attempts per second from the same backlog. `NewNATSWorkerChecked` rejects a value that is not positive or is below `WithRetryDelay`; `NewNATSWorker` replaces a value that is not positive with the default and raises a value below `WithRetryDelay` to it. | It does not free pending slots, and a shorter cap raises the load. It is a request, not a schedule: the server applies it only if the request arrives. If the request is lost, the message follows the consumer's own redelivery schedule: under `RetryWhileRetained` at most eight steps doubling from `AckWait` up to the larger of `AckWait` and `d`, which can be much shorter than `d`, and under `RetryBounded` `AckWait`. If the request arrives on a `RetryWhileRetained` consumer, the redelivery can come later than asked, by the consumer's schedule step for that delivery minus `AckWait`; at the first step that difference is zero. A delivery that is already outstanding is not recalled. |
| `WithReplayClassifier(fn)` | A caller who knows an error is permanent returns `DispositionDeadLetter` for it. Once one worker has seen `WithMaxAttempts` such verdicts for a message, that worker asks the server to stop delivering it. | The count is kept per worker, is not shared between two workers in one process, and is lost when the worker is replaced, so with several processes or restarts a message can be attempted more than `WithMaxAttempts` times. The request to stop delivery is not confirmed: the message is removed only if the request reaches the server. |
| `WithRetryPolicy(RetryBounded)` | The worker asks the server to stop delivering a message on the delivery that reaches `WithMaxDeliver`, and the server stops at that count on its own as well. A failing message then holds its place in the pending count only until that delivery, not for as long as the stream retains it. | It gives up retrying for as long as the message is retained, for every failure, an unreachable cluster included. A failing message still holds its place through each of its deliveries and the delays between them, so enough failing messages still fill the limit for that long. It changes the consumer every process shares, so every worker on the stream must be stopped to change it (see [One Configuration per Stream](#12-one-configuration-per-stream)), and a process changing it needs a new replayer (see [Retry Policies](#retry-policies)). A delivery that never reaches execution still counts, so a message can be given up without an `OnDrop` call, and a message the server has stopped delivering stays in the stream until the stream's limits remove it. |

A NATS worker logs a consumer it observes in this state.
It observes a consumer through the read its consumer check makes when the worker starts and then every 30 seconds,
which needs permission to request consumer info (see [One Configuration per Stream](#12-one-configuration-per-stream)).
On the first successful read that finds the consumer's limit positive, its pending count at or over the limit,
and messages it has not delivered yet, the worker logs one line at `Warn`:

```text
replay consumer is at its pending limit with messages waiting
    cluster=A priority=high pending=1000 limit=1000 undelivered=250 settings="WithMaxAckPending, WithMaxRetryDelay, WithReplayClassifier, WithRetryPolicy"
```

`limit` is the value the server holds, which another process may have written,
and `settings` names the settings in the table above.
On the first successful read after that which no longer finds the consumer so, it logs one line at `Info`,
with the same attributes except `settings`:

```text
replay consumer is no longer observed at its pending limit with messages waiting
    cluster=A priority=high pending=990 limit=1000 undelivered=250
```

A successful read that finds what the previous successful read found logs nothing,
so a consumer gets at most one of these lines per read,
and a pending count that moves around the limit can log a `Warn` and an `Info` on consecutive reads.
What the lines do and do not say:

- The `Warn` says the consumer is at its limit with messages waiting, not that it is stalled.
  A healthy, busy fleet whose messages in flight fill the limit while more wait logs it too;
  how often that happens has not been measured.
- The `Info` says the state is no longer observed.
  The pending count may have fallen, but it may also be that no message is waiting any more or that the limit changed;
  it does not say that messages made progress.
- Every worker logs what its own reads find.
  Every process on the stream reads the same consumers, so each of them logs its own lines.
- A state that begins and ends between two reads is never seen,
  and neither is a backlog that stays just under the limit while redeliveries that are due crowd out new messages.
- A worker remembers what it logged by the consumer's name for as long as the worker lasts.
  A new worker logs a consumer that is still at its limit again,
  and a consumer that is deleted and created again while its `Warn` stands gets no new `Warn` until an `Info` has been logged for it.

The values of the same reads are exported as three gauges:
`{prefix}_replay_consumer_ack_pending`, `{prefix}_replay_consumer_max_ack_pending` and `{prefix}_replay_consumer_undelivered`.
[Monitor Replay Queue Depth](#5-monitor-replay-queue-depth) writes the same condition from them and says how to aggregate it across processes.
The log and the gauges follow different rules when a read does not succeed:

| What a check finds | The `Warn` and `Info` lines | The three gauges |
|---|---|---|
| The read succeeded | A line only when it finds otherwise than the previous successful read, as above | Set to the values read |
| The read failed, a denied permission included | Nothing; what was logged stands | Withdrawn |
| The consumer does not exist | Nothing; what was logged stands | Withdrawn |
| The replayer is closed, so nothing is read | Nothing; what was logged stands | Withdrawn |
| The worker stops | What was logged is forgotten with the worker | Withdrawn |
| A consumer this process has not written | Logged from the read like any other | Set to the values read |

What was logged stands so that a failure that passes does not log a second `Warn` for a state already reported.
The gauges are withdrawn so that a state nobody read is not exported as a number.
So after a failed read no at-limit `Warn` or `Info` is logged,
the read failure is logged at `Debug`, and the three series are withdrawn;
neither the missing line nor the absent series means the state has ended.
The three gauges of one read are set by separate calls, so a scrape can pair values of two reads:
they approximate what the log reports and are not promised to agree with it.

#### Example: dead-letter CQL syntax errors

A malformed statement never becomes valid by being retried,
so it is worth dead-lettering rather than letting it burn the retention window.
gocql v1 has no distinct Go type for a syntax error — the driver returns an unexported value that satisfies the exported `gocql.RequestError` interface — so the classifier matches the interface and discriminates on `Code()`:

```go
import (
    "errors"

    "github.com/arloliu/helix/replay"
    "github.com/gocql/gocql"
)

replay.WithReplayClassifier(func(err error) replay.ReplayDisposition {
    var reqErr gocql.RequestError
    if errors.As(err, &reqErr) && reqErr.Code() == gocql.ErrCodeSyntax { // 0x2000
        return replay.DispositionDeadLetter
    }

    return replay.DefaultReplayClassifier(err)
})
```

The adapter no longer passes a server-side query error through untouched.
A rejected statement is wrapped in `types.ErrStatementRejected`, the same four codes as above (`0x2000`/`0x2100`/`0x2200`/`0x2300`).
A connectivity failure is wrapped in `types.ErrClusterUnreachable`, as before.
Both wraps use `fmt.Errorf("%w: %w", sentinel, err)`,
so the driver error stays in the chain and `errors.As` still finds it — the classifier above still works unchanged.
`replay/statement_rejected_test.go` proves this pair:
the classifier reaches the wrapped `gocql.RequestError` and still dead-letters only `ErrCodeSyntax`.
The v2 adapter's driver, `github.com/apache/cassandra-gocql-driver/v2`, exposes the same `RequestError` interface and `ErrCodeSyntax` constant, so only the import path changes — it additionally returns a typed `*gocql.RequestErrSyntax`, if you would rather match on the type.

**Do not widen the check to `ErrCodeInvalid` (0x2200).**
Matching the interface alone would also catch 0x2200, so the `Code()` comparison must stay narrow.
Cassandra returns 0x2200 for an *unconfigured table* — the same code a cluster returns while a schema migration has not reached it yet.
That lag is precisely what replay exists to absorb, so dead-lettering 0x2200 would discard writes for a table that is about to exist.

Replay absorbs the lag only while it retains the payload:
until `WithRetryWindow` elapses on the memory worker, counted from the first attempt,
or until the stream's `MaxAge` elapses on NATS, counted from publish.
A migration that takes longer loses the write,
as a `retry_window_expired` drop on memory
and as a stream expiry on NATS, which Helix reports only through the opt-in `WithEvictionWatch()`
(see [Drop reasons](#drop-reasons)).
The worker does not track why a payload is waiting,
so a backlog of rejected statements holds capacity just as an outage backlog does.
Once the memory queue is full, new admissions fail with `ErrReplayQueueFull`;
the client logs each one at `Error`, counts it in `{prefix}_replay_dropped_total{cluster}`, and emits a `replay_dropped` event.
Under its default `DiscardOld` policy, a full NATS stream evicts its oldest messages instead,
unless `WithRejectNewOnLimit()` is set,
or, on a stream an administrator owns, the administrator has set its discard policy to new.
Once backoff reaches `MaxRetryDelay` (default 30 s), each waiting payload is retried at that interval,
so 10,000 of them, the default memory capacity, cost about 333 failing attempts a second,
each logged at `Warn`.
To count them by cause, use `WithOnError` and match with `errors.Is(err, types.ErrStatementRejected)`.

On the read path the same rejection is not a retry-and-wait situation.
A read has no queue to wait in, so a rejected statement is returned to the caller immediately.
It never trips failover, the failover policy, or the read strategy —
see [What does not count as a cluster failure](strategy-policy.md#what-does-not-count-as-a-cluster-failure).

### Memory worker execution model

The memory worker runs one dequeue loop per cluster.
The first attempt for each payload runs inline on its cluster's loop.
A target that fails fast costs that loop almost nothing,
but a target that hangs instead holds it until each attempt ends:
at most the shorter of the worker's `ExecuteTimeout` (default 30 s) and `WithClusterWriteTimeout` when that is set,
and sooner when the driver times the request out first.
The other cluster's loop keeps draining throughout.
Later attempts run in a bounded pool of goroutines (100),
so only first attempts are serialised on a loop.

Two resources stay shared between the loops, and both still couple the clusters.

The retry pool is one pool of 100 slots for both clusters.
It only bites when *both* clusters are failing:
under `RetryWhileRetained` a hung cluster's retries occupy slots the other cluster's retries then wait for,
and under `RetryBounded` the other cluster's payloads are dropped with the reason `retry_pool_saturated`.
A healthy cluster's payloads never enter the pool, because their first attempt succeeds.

Queue capacity is one budget for both clusters.
A hung cluster's backlog can reach the capacity on its own,
and the healthy cluster's enqueues then fail with `types.ErrReplayQueueFull`.
Size the queue for the worst cluster, not the average one.

The gate on a client-built worker (`WithAutoMemoryWorker`)
consults the cluster's drain state,
the write strategy's degraded state,
and the operator gate
(`WithReplayGate`, see [Hold Replay Back per Cluster](#9-hold-replay-back-per-cluster)).
Per-cluster loops do not make that gate redundant.
The loops keep a hung cluster away from its sibling;
the gate is what stops the worker spending anything at all on a cluster already known to be bad —
attempts, log volume, and, under `RetryBounded`, the payload's attempt budget.
A cluster that `AdaptiveDualWrite` has marked degraded receives no replay until the strategy recovers it,
so its own loop stops running first attempts against it rather than working through the backlog one timeout at a time.

| Aspect | `RetryBounded` | `RetryWhileRetained` |
|--------|----------------|----------------------|
| Waiting between attempts | One goroutine per waiting payload | A timer queue; goroutines are used only while executing |
| Pool full | Payload dropped with reason `retry_pool_saturated` | Attempt waits for a free slot |
| Capacity slot | Released once the gate admits the payload to its first attempt; `Len()` excludes in-flight payloads | Held until success or drop; `Len()` and `PendingByCluster()` count queued, executing, and waiting payloads, and new enqueues fail with `ErrReplayQueueFull` when the backlog is full |

### Drop reasons

`OnDrop` runs for each drop the worker reports, when it gives up on a payload it holds.
The memory worker reports each payload once, and the payload is gone.
On the NATS worker a report is a notification, not a record:

- The worker sends a `Term` for the message, or tries to, before it reports the drop.
  A `Term`, like an acknowledgement, is sent once the client call returns nil:
  it is handed to the client's publish path, which may buffer it, and the server does not confirm it.
- Under `RetryWhileRetained` a `Term` that never reaches the server brings the message back.
  It then starts a new dead-letter count, so it can be reported a second time,
  and it can also succeed after it was reported.
  Under `RetryBounded` such a message stays in the stream undelivered until the stream's limits remove it.
- A drop can go unreported:
  when the process stops between the `Term` and the callback,
  and under `RetryWhileRetained` when the stream removed the message while the worker was executing it,
  which starts its dead-letter count again
  (see [Recreating or restoring the replay stream](#recreating-or-restoring-the-replay-stream)).
  Under `RetryBounded` a message is also given up without a report
  when the last delivery the server permits ends without an attempt,
  for example because the process ended while it held the message.

The drop counters below count reports, so they can count one message twice.

The stream evicting a NATS message on its own (`MaxAge` expiry, or `DiscardOld` under a stream limit) calls no `OnDrop`;
the opt-in eviction watch described below reports those, or watch them through JetStream's stream and consumer metrics.
A delivery of such a message that the worker already holds is settled like any other and can still be reported.
The reason appears in the worker log and, on collectors implementing
`types.ReplayBacklogMetrics`, as the `reason` label of
`{prefix}_replay_worker_dropped_total{cluster,reason}`:

- `max_attempts`: the bounded budget was exhausted.
- `retry_pool_saturated`: bounded policy only, see above.
- `shutdown`: memory only, `Worker.Stop` was called while the payload was queued, waiting, or being attempted.
- `dead_letter`: the classifier dead-lettered the payload enough times.
- `retry_window_expired`: memory only, `RetryWindow` elapsed.
- `requeue_failed`: memory only, a payload the gate closed on after dequeue could not be
  returned to its queue; the queues are sized so this does not happen.

Three NATS losses are not drops of a payload the worker held and appear on
collectors implementing `types.ReplayStreamMetrics` instead:

- `{prefix}_replay_corrupt_total{cluster}`: a delivery did not decode
  (bad bytes, an unknown target cluster, undecodable arguments);
  the replayer sends a `Term` for it at once, and whether or not the `Term` could be sent,
  the worker logs it at `Error` with the stream sequence
  and the replayer's `WithOnCorruptMessage` callback runs.
  It counts deliveries: a message whose `Term` does not take effect is delivered again
  while the consumer's delivery limit allows it, and is then counted, logged and reported again.
  A delivery that does not decode is never reported through `OnDrop`, on its last permitted delivery included.
  `cluster` is the consumer's cluster, known even when the payload is not.
  A message that declares more than 65535 batch statements is counted and terminated here too;
  its error is msgp's bare "configured reader limit exceeded", which does not name the field.
- `{prefix}_replay_term_failed_total{cluster}`: a `Term` could not be sent, the client call returned an error.
  A `Term` that was sent and never reached the server is not counted.
  Under `RetryBounded`, after an execution that failed on the last permitted delivery,
  a `Term` that could not be sent is still recorded as a `max_attempts` drop,
  because, while every worker on the stream runs `RetryBounded`, the server will not deliver the message again either way;
  under `RetryWhileRetained` the message comes back and is settled again, so only the failure is counted.
- `{prefix}_replay_evicted_total`, with a `replay_evicted` cluster event and
  a `Warn` line: messages the stream removed without this process
  acknowledging them.
  Opt in with `replay.WithEvictionWatch()` on the NATS worker.
  The watch polls the stream state once a second and subtracts the worker's
  own acknowledgements and terminations from the messages that left the
  stream, so a purge, whole or partial, is reported like an expiry.
  The count is best effort and can be low as well as high;
  the option's documentation states the assumptions (one worker process per stream, asynchronous acknowledgements).

### Comparing Memory and NATS

| Concern | Memory backend | NATS backend |
|---------|----------------|--------------|
| Poison budget | `WithMaxAttempts(n)` (worker config, default 5) | `RetryBounded`: `WithMaxDeliver(n)` (replayer config, default 5); `RetryWhileRetained`: `WithMaxAttempts(n)` |
| Retention bound | `WithRetryWindow(d)` (default 24 h) | Stream `MaxAge` (default 24 h) |
| Backoff | `RetryDelay` doubling up to `MaxRetryDelay` | Same schedule under both retry policies, carried by delayed `Nak`; a retry also waits for the fetch that delivers it |
| Where retries run | In-process goroutine pool | NATS server redelivery |
| Survives process crash | No (in-memory) | Yes (JetStream durable) |
| Drop visibility | `OnDrop` callback | `OnDrop` callback for worker-directed drops; `MaxAge` expiry and `DiscardOld` eviction happen inside JetStream; `WithEvictionWatch()` reports them (best effort), otherwise watch the stream's own metrics |

---

## Configuration Reference

### MemoryReplayer Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithQueueCapacity(n)` | 10,000 | Total capacity shared across both clusters' high/low priority queues |
| `WithMemoryHighPriorityRatio(n)` | 10 | Process N high-priority items before 1 low-priority |
| `WithMemoryStrictPriority(bool)` | false | Drain all high-priority before any low-priority |

### Message ids

Every idempotent payload is published with a `Nats-Msg-Id` derived from its
identity: the target cluster, the timestamp, the priority, the consistency
levels, and the statement with its arguments (or the batch type and every
statement in order), with map arguments encoded in sorted key order so the
same arguments always give the same id.
A publish that times out on the client after the server stored the message
can therefore be retried: JetStream stores the payload once as long as the
retry starts within the duplicate window (`WithDuplicateWindow`, server
default two minutes) of the first attempt, and reports the second as a
duplicate, which `Enqueue` treats as success.
The window bounds the delay between the first attempt and its retry, not
the publish timeout.
A non-idempotent payload (`Query.NonIdempotent()`, a counter batch) carries
no id, because two distinct such writes can share every identity field
within one microsecond; its publish is not safe to retry after an ambiguous
timeout.
Two idempotent writes with the same identity are the same write under the
client-side timestamp, so storing one of them is correct.

### NATSReplayer Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithStreamName(s)` | `"helix-replay"` | JetStream stream name |
| `WithSubjectPrefix(s)` | `"helix.replay"` | Subject prefix for messages |
| `WithMaxAge(d)` | 24 hours | Message retention period |
| `WithMaxMsgs(n)` | 1,000,000 | Maximum messages in stream |
| `WithMaxBytes(n)` | 1 GB | Maximum stream size |
| `WithDiscardPolicy(p)` | `jetstream.DiscardOld` | Stream-limit policy; default keeps newest replay window |
| `WithRejectNewOnLimit()` | off | Use `DiscardNew` so full streams reject new replay messages instead of evicting old ones |
| `WithReplicas(n)` | 1 | Replication factor (use 3 for production) |
| `WithPublishTimeout(d)` | 5s | Publish timeout |
| `WithDuplicateWindow(d)` | server default (2m) | How long the stream remembers a message id, see [Message ids](#message-ids) |
| `WithMaxAckPending(n)` | 1000 | Max unacked messages per consumer (backpressure). Set the same value in every process that shares the stream, see below |
| `WithMaxRequestBatch(n)` | 100 | Max batch size per pull request. `Dequeue`, `DequeueByPriority` and a worker's fetches ask for at most this many messages. Set the same value in every process that shares the stream, see below |
| `WithAckWait(d)` | 30s | Time before an unacknowledged message is redelivered. A worker keeps what it has fetched marked in progress, so this need not cover the time a batch takes; 2s or more is recommended for a worker. Set the same value in every process that shares the stream, see below |
| `WithMaxDeliver(n)` | 5 | Max delivery attempts before a message is dropped under `RetryBounded`. A `RetryWhileRetained` worker makes the replayer write its consumers with unlimited deliveries instead; until one is built on the replayer, the value is the limit of every consumer it writes. Set the same value in every process that shares the stream, see below |
| `WithOnCorruptMessage(fn)` | nil | Callback invoked with the decode error for each delivery that cannot be decoded, after the replayer has sent a `Term` for it or failed to; it can run more than once for one message. A worker calls it inside the fetch, before the batch is handed over, so a callback that blocks delays the whole batch and can let its messages be redelivered |
| `WithBindExistingStream()` | off | Use the stream an administrator created under the `WithStreamName` name, after checking it, instead of creating or updating it; the replayer never creates, updates or deletes that stream. `WithMaxAge`, `WithMaxMsgs`, `WithMaxBytes`, `WithDiscardPolicy`, `WithRejectNewOnLimit`, `WithReplicas` and `WithDuplicateWindow` are refused with it unless they keep their default, see [Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns) |

Every process that shares a stream must set the same `WithMaxRequestBatch`.
The server enforces the limit stored on the shared consumers, which another process may have written,
while each replayer caps its requests at its own value.
A replayer whose value is higher than the stored one has every request above the stored limit refused.
A worker whose fetches are refused that way logs an error for each one,
and replays nothing until the consumers carry a limit at or above the size of its requests again.

Every process that shares a stream must set the same `WithAckWait` as well.
The server applies the `AckWait` stored on the shared consumers,
while each worker spaces its in-progress marks for its own value.
A worker whose value is three times the stored one or more renews its marks too late to keep what it holds.

`WithMaxAckPending` and `WithMaxDeliver` are written to the same shared consumers,
and so are the retry policy and a worker's `WithMaxRetryDelay`.
[One Configuration per Stream](#12-one-configuration-per-stream) lists the settings that must agree
and says what a worker logs when they do not.

A NATS worker does not need `AckWait` to cover the time a batch takes.
When a fetched batch is handed to the worker, every message of it is marked in progress,
and the worker renews the mark every third of `AckWait`, and never more often than every 10ms,
until the message is settled.
That holds under both retry policies,
for a message waiting its turn, one parked behind a closed gate and one being executed.
A held message is lost to a redelivery only when no mark for it reaches the server for a whole `AckWait`,
as happens while the connection is down or the process is stalled.

No mark covers the time before the hand-over:
the rest of the fetch that delivered the message, the decoding of its batch,
and every `WithOnCorruptMessage` callback the batch causes.
A message whose `AckWait` runs out in that time is redelivered while the worker still holds it,
so it is attempted twice, and under `RetryBounded` it has spent a delivery.
Set `AckWait` to 2s or more for a worker; a worker built on a replayer with a shorter one logs a warning.
The messages returned by a manual `Dequeue` or `DequeueByPriority` are not marked by anything,
so for those `AckWait` must exceed the time the caller takes to settle a message.

### Worker Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithBatchSize(n)` | 100 | Messages per dequeue (NATS only). Must not exceed the replayer's `WithMaxRequestBatch`, see [Replay Worker](#replay-worker-consumer) |
| `WithPollInterval(d)` | 100ms | Pause before a worker looks again after it found nothing to replay, and between two checks of a closed gate. A NATS worker has by then had a 250ms fetch on each priority queue come back empty; it pauses this long after a failed fetch too |
| `WithRetryDelay(d)` | 100ms | Base retry delay; doubles after every failed attempt |
| `WithMaxRetryDelay(d)` | 30s | Maximum retry delay. On NATS under `RetryWhileRetained` it also caps the redelivery schedule written to the shared consumers, so set the same value in every such worker on the stream, see [One Configuration per Stream](#12-one-configuration-per-stream) |
| `WithRetryPolicy(p)` | `RetryWhileRetained` | `RetryWhileRetained` or `RetryBounded`, see [Retry Policies](#retry-policies). On NATS, one policy per stream |
| `WithRetryWindow(d)` | 24h | **Memory only.** How long `RetryWhileRetained` keeps retrying a payload |
| `WithReplayClassifier(fn)` | `DefaultReplayClassifier` | Maps an execution error to a `ReplayDisposition` under `RetryWhileRetained` |
| `WithExecuteTimeout(d)` | 30s | Timeout per replay execution |
| `WithMaxAttempts(n)` | 5 | `RetryBounded`: memory only, total attempts (1 inline + N-1 retried) before drop via `OnDrop`, NATS uses `WithMaxDeliver` instead. `RetryWhileRetained`: the poison budget on both backends. |
| `WithHighPriorityRatio(n)` | 10 | Memory: per-message ratio. NATS: per-batch ratio (10 high batches : 1 low batch). |
| `WithStrictPriority(bool)` | false | Drain all high-priority before any low-priority |
| `WithWorkerMetrics(m)` | nil | Metrics collector for statistics |
| `WithWorkerLogger(l)` | nil | Structured logger for events |
| `WithWorkerClusterNames(n)` | A/B | Custom cluster display names |
| `WithOnSuccess(fn)` | nil | Callback on successful replay |
| `WithOnError(fn)` | nil | Callback on failed replay (fires per attempt) |
| `WithOnDrop(fn)` | nil | Callback for each drop the worker reports; on NATS it can repeat for one message or be missing, see [Drop reasons](#drop-reasons) |
| `WithClusterGate(fn)` | nil | Hold replay back for a cluster while `fn` returns false, see [Hold Replay Back per Cluster](#9-hold-replay-back-per-cluster) |
| `WithEvictionWatch()` | off | **NATS only.** Poll the stream state and report messages removed without this process's acknowledgement, see [Drop reasons](#drop-reasons) |

---

## Best Practices

### 1. Avoid Counter Operations with Replay

**WARNING**: Counter operations (e.g., `UPDATE ... SET counter = counter + 1`) are **NOT idempotent**.

The Replay System relies on client-generated timestamps for idempotency, but counter updates are additive - they don't use timestamps for conflict resolution. If a counter update succeeds on Cluster A but times out on Cluster B (while actually succeeding), the replay will increment B again, causing **double-counting**.

**Alternatives for counters:**
- Mark the statement `NonIdempotent()` (a `CounterBatch` is marked automatically): it is written synchronously to both clusters, never replayed by this client or by a mirror destination's pair, and a partial failure surfaces as `*types.PartialWriteError`; mirror-level delivery may still retry it, see the idempotence row in [mirror.md](mirror.md#semantics)
- Use single-cluster mode for counter tables
- Implement application-level deduplication using unique operation IDs
- Use a separate reconciliation strategy that compares counter values between clusters

The same caution applies to values the server computes.
`now()`, `uuid()` and `toTimestamp(now())` are evaluated by each cluster on its own,
and again when the statement is replayed,
so the two clusters store different values that last-write-wins never reconciles.
Generate such values in the client and pass them as arguments.

### 2. Know Which Argument Types Replay Carries

Both replayers accept the same argument types at enqueue and reject
anything else with `types.ErrUnsupportedReplayArg`, so switching backends
never changes which writes are reconcilable:

| Go argument | Replayed as |
|---|---|
| bool, string, integers, floats | the same value (integers widen to `int64`) |
| `[]byte` | `[]byte`; nil stays nil, empty stays empty |
| `time.Time`, `*time.Time` | the same instant in UTC |
| a nil pointer of any type | NULL |
| `gocql.UUID`, `[16]byte`, `google/uuid.UUID` | a 16-byte slice |
| `*big.Int` (varint) | an equal `*big.Int` |
| `*inf.Dec` (decimal) | an equal `*inf.Dec` |
| `net.IP` (inet) | an equal `net.IP` |
| a driver `Duration` or `types.Duration` | `types.Duration`; the bundled adapters bind it as the driver's type |
| slices, arrays, string-keyed maps of the above | `[]any` / `map[string]any`, element by element; a nil slice or map stays nil (NULL) |

The bundled adapters convert `types.Duration` to the driver's type at the
top level, inside a `[]types.Duration`, and inside the `[]any` and
`map[string]any` collections a replay decodes.
Bind any other typed collection of durations with the driver's own type.
An invalid `net.IP` (neither 4 nor 16 bytes) is rejected at enqueue.

Any other non-nil pointer is carried as before.
That is right for a pointer to a bool, string, integer, float or `[]byte`,
and for a `*gocql.UUID` or `*gocql.Duration` of the driver in use.
It is not right for a `*net.IP`, a pointer to a slice or a map, or a pointer to a pointer:
pass the value, not a pointer.
A non-nil `*types.Duration` is not bound by the live write either, so pass the `types.Duration` value.
With the NATS replayer, a nil pointer inside a `[]any` bound to a tuple is replayed as a NULL component,
where the live write binds an empty one.
A value that is not a 16-byte array but whose `MarshalBinary` returns 16 bytes is carried as those 16 bytes, as a UUID would be;
a named string type with such a method therefore replays different text with no error.
An argument whose own encoding method panics is rejected at enqueue like an unsupported type.

Structs, user-defined types (UDTs), and maps with non-string keys are not
carried; bind them as a driver-supported representation or use `Strict()`.

### 3. What a Replay Preserves

A replay re-executes the original statement with its original arguments and
client timestamp, at the consistency and serial consistency the original
write set (`Query.Consistency`, `SerialConsistency`, and the batch
equivalents). A write that used the session default replays at the
worker session's default.

Two things are not preserved:

- **TTL.** `USING TTL` text is replayed as written, but the server computes
  expiry from the time it applies the write, not from `USING TIMESTAMP`. A
  row replayed after a long outage therefore expires later on the replayed
  cluster than on the one that took the original write; the drift equals
  the delay between the original write and the replay.
- **Deployment identity.** Nothing in the payload names the deployment; see
  the stream isolation rule below.

**Envelope versions and rollout.** NATS messages carry an envelope version.
Version 2 adds the consistency levels and the non-idempotent marker; a
version 1 message, or a version 2 message for a session-default write,
decodes with no level and replays at the worker's default.
Workers read every version, so upgrade the workers before the publishers.
An older worker that receives a version 2 message ignores the new fields
and replays at its session default, exactly as it did before, provided the
arguments use encodings it knows: varint, decimal, inet, and duration
arguments are new in version 2, and an older worker cannot bind them, so
it retries and finally drops such a message.
Keep publishers on the previous release until every worker is upgraded.
Both replayers refuse a batch of more than 65535 statements, the drivers' own batch limit,
at enqueue with `types.ErrReplayBatchTooLarge`,
and a worker terminates a stored message that declares more as corrupt as soon as it decodes it.
That decode limit protects only a worker that has it:
workers share a consumer, so upgrade every worker before relying on it.
A version 1 message with a zero timestamp is dead-lettered: `DefaultExecuteFunc`
rejects it with `types.ErrInvalidTimestamp` rather than letting the driver
stamp it with the current time.

### 4. Always Set Timestamps

Helix automatically sets timestamps on all writes. This ensures **idempotency** during replay - replaying a write won't overwrite newer data.

```go
// Helix sets this automatically, but you can override:
client.Query("INSERT INTO users (id, name) VALUES (?, ?)", id, name).
    WithTimestamp(time.Now().UnixMicro()).
    Exec()
```

### 5. Monitor Replay Queue Depth

Both workers publish `{prefix}_replay_queue_depth{cluster}`:
the memory worker reports the slots held per cluster after every dequeue,
and the NATS worker reads undelivered plus unacknowledged messages per cluster from the stream once a second.
The NATS worker's read runs on its own schedule, apart from fetching and replaying,
so a closed gate, a fetched batch that is held and a slow attempt do not hold it up.
Once a second is the schedule of the reads, not a promise about the gauge:
the gauge changes only when a read succeeds, and a read that takes longer than a second delays the next one,
as does the check of the cluster's consumers that the worker runs between two reads every 30 seconds
(see [One Configuration per Stream](#12-one-configuration-per-stream)).
Collectors implementing `types.ReplayBacklogMetrics` also receive
`{prefix}_replay_oldest_age_seconds{cluster}`, the age of the payload most
recently taken for execution measured from its write timestamp, and the
per-reason drop counter described above.
The age gauge is reset to 0 only when the worker finds the cluster's backlog empty;
the NATS worker learns that from the same read of the stream that sets the depth gauge.
Between takes the gauge keeps its last value and does not advance:
while a cluster's gate is closed, or while a failing message waits for redelivery,
it reads the age the last taken message had when it was taken.
An alert on the age alone therefore lags a backlog that is gated, so pair it with `{prefix}_replay_queue_depth`.
A NATS worker that cannot read the stream state leaves the age gauge where it was.

Collectors implementing `types.ReplayConsumerMetrics` also receive four gauges from the NATS worker,
one series per cluster and priority (`high`, `low`):

- `{prefix}_replay_consumer_ack_pending{cluster,priority}`:
  messages the consumer has delivered that no process has acknowledged yet.
- `{prefix}_replay_consumer_max_ack_pending{cluster,priority}`:
  the limit on that count as the server holds it.
  It is the value of the process that wrote the consumer last.
- `{prefix}_replay_consumer_undelivered{cluster,priority}`:
  messages waiting for the consumer that it has not delivered to any process yet.
- `{prefix}_replay_consumer_config_mismatch{cluster,priority}`:
  how many of the consumer settings a worker depends on differ on the server from this process's configuration, 0 to 5
  (see [One Configuration per Stream](#12-one-configuration-per-stream)).

The worker reads its consumers when it starts and then every 30 seconds, so the gauges are no fresher than that.
The read needs permission to request consumer info on the stream.
Without that permission each read waits its full 5 seconds, so a check takes 10 seconds per cluster,
that cluster's `{prefix}_replay_queue_depth` gauge is not refreshed during it,
and the NATS client reports a permissions violation for each request.
A process that is denied the read exports none of the four series.

A series is exported only while the latest read produced its value.
It is absent after a failed read, for a consumer that does not exist, and after `Worker.Stop`,
unless another worker reports to the same collector, as described below.
A withdrawal takes effect for scrapes that begin after it; a scrape already in progress can still export the series.
The mismatch series is also absent while this process has not written its own configuration to the consumer,
which is the case until its first fetch from that consumer.
When that stops being the case later, the mismatch series is withdrawn at the next read and can hold its last value until then.
Absent means unknown, not zero.
One failed read withdraws all four series of a consumer until the next read, 30 seconds later,
so a rule on these series should tolerate a gap of at least that long,
and an absence that lasts is itself the sign of a read that keeps failing.

The series carry no label for the worker,
so two NATS workers that report to one collector write the same series.
On one replayer they read the same consumers,
and a stopped worker's withdrawal lasts until the other's next read.
On replayers of different streams each read overwrites the other's values.
Give each such worker its own collector,
or let only one of them report these gauges:
give the others a collector that does not implement `types.ReplayConsumerMetrics`.
Two `contrib/metrics/vm` collectors with the same prefix and cluster names still export series of the same name and labels.
A client with `WithMetrics` wires two such workers to its collector by default
when its replay worker and its mirror replay worker are NATS workers on replayers of different streams.
It hands that collector to a worker passed to `WithReplayWorker` without `WithWorkerMetrics`,
and to the worker `WithMirrorReplayer` builds,
unless the worker options passed to `WithMirrorReplayer` include `WithWorkerMetrics`.
Pass `WithWorkerMetrics` there to give the mirror worker a collector of its own.

Every process on the stream reports the same consumer.
Aggregate the pending count, the limit or the undelivered count across processes with `max by (cluster, priority)`, never with `sum`.
To compare the pending count with the limit, compare the two series of one process first and aggregate the result:
after a change of the limit the two maxima can come from different processes.
The mismatch count is relative to the process that reports it,
so two processes can report different numbers for one consumer.
When comparing the pending count with the limit, require a positive limit:
a value that is not positive means the server applies none.

A consumer is at its pending limit with messages waiting behind it when, in the series of one process,
the limit is positive, the pending count is at or over the limit, and the undelivered count is above zero.
Evaluate that within one process first, then aggregate the result across processes with `max by (cluster, priority)`.
The three series are updated by separate calls and only at each read,
so a scrape can pair values of two reads: treat the result as an approximation.
A NATS worker also logs this condition from the same reads,
see [Failing messages and the consumer's pending limit](#failing-messages-and-the-consumers-pending-limit).

An undelivered count above the largest value the gauge can carry is reported as that largest value.
The number of waiting pull requests is not exported.

For NATS you can also inspect the stream directly:

```bash
# Check stream info
nats stream info helix-replay

# Watch message counts
nats stream info helix-replay --json | jq '.state.messages'
```

### 6. Set Appropriate Retention and Overflow Policy

Configure retention based on your recovery requirements:

```go
replay.NewNATSReplayer(js,
    replay.WithMaxAge(24*time.Hour),    // Keep for 24 hours
    replay.WithMaxMsgs(1_000_000),      // Or max 1M messages
)
```

By default, Helix uses `DiscardOld` when `MaxMsgs` or `MaxBytes` is reached.
That policy keeps new writes flowing and retains the newest repair window,
which is usually the most valuable data during recovery. If your domain needs
to preserve every accepted replay message even when that creates write-path
pressure, opt into reject-new behavior:

```go
replay.NewNATSReplayer(js,
    replay.WithRejectNewOnLimit(),
)
```

In either mode, `MaxAge` still bounds replay durability by time.

A replayer bound to a stream an administrator owns takes the stream's retention and discard policy as they are,
and refuses these options unless they keep their default;
see [Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns).

### 7. Handle Poison Messages

Both backends bound poison messages and report the payloads they give up on via the
`OnDrop` callback.
Under `RetryBounded` every failed attempt counts, against
`WithMaxDeliver` on the NATS replayer config or `WithMaxAttempts` on the
memory worker config (default 5 each).
Under `RetryWhileRetained` only attempts the classifier marks
`DispositionDeadLetter` count, against `WithMaxAttempts` on either backend,
so an unreachable cluster never burns the budget.
See [Retry Policies](#retry-policies).

Wire `OnDrop` to a dead-letter store and alerting on either backend.
The callback is a notification, not a record (see [Drop reasons](#drop-reasons)):
make the insert idempotent on the payload,
and do not treat the store as a complete record of the payloads the worker gave up on.

```go
replay.NewNATSWorker(replayer, executeFunc,
    replay.WithOnDrop(func(p types.ReplayPayload, err error) {
        log.Printf("Poison message dropped: %+v", p)
        deadLetterQueue.Enqueue(p)
        alerting.SendAlert("Replay message dropped", p, err)
    }),
)
```

Or for the memory backend:

```go
replay.NewMemoryWorker(replayer, executeFunc,
    replay.WithMaxAttempts(5),
    replay.WithOnDrop(func(p types.ReplayPayload, err error) {
        deadLetterQueue.Enqueue(p)
    }),
)
```

### 8. Use Priority Levels

Helix supports two priority levels for replay operations:

```go
// High priority (default) - critical writes, processed first
client.Query("INSERT INTO orders ...").
    WithPriority(helix.PriorityHigh).
    Exec()

// Low priority - best-effort writes, processed after high priority
client.Query("INSERT INTO analytics ...").
    WithPriority(helix.PriorityLow).
    Exec()

// Batches also support priority
client.Batch(helix.LoggedBatch).
    Query("INSERT ...").
    WithPriority(helix.PriorityLow).
    Exec()
```

**Priority Processing Modes:**

| Mode | Description | Use Case |
|------|-------------|----------|
| **Ratio-based (default)** | Process N high-priority batches, then 1 low-priority | Fair scheduling with priority preference |
| **Strict priority** | Drain all high-priority before any low-priority | Absolute priority (may starve low) |

**Configure worker priority behavior:**

```go
// Default: 10:1 ratio (process 10 high-priority batches, then 1 low-priority)
worker := replay.NewMemoryWorker(replayer, executeFunc,
    replay.WithHighPriorityRatio(10),   // Default
    replay.WithStrictPriority(false),   // Default
)

// Strict priority mode: high must be empty before processing low
worker := replay.NewMemoryWorker(replayer, executeFunc,
    replay.WithStrictPriority(true),
)

// Equal priority (1:1 ratio)
worker := replay.NewMemoryWorker(replayer, executeFunc,
    replay.WithHighPriorityRatio(0),
)
```

**Starvation Prevention:**

The default ratio-based scheduling ensures low-priority messages are eventually processed even under continuous high-priority load. For every 10 high-priority batches processed, 1 low-priority batch is processed.

The memory replayer also keeps a separate queue pair per target cluster and alternates between clusters on dequeue,
so a long backlog for one cluster never delays the other cluster's payloads.
Within one cluster and priority, payloads stay in enqueue order.

The NATS replayer uses separate subjects per priority (`helix.replay.high.A`, `helix.replay.low.B`), enabling independent monitoring and processing.

When consuming manually, do not mix `Dequeue()` and `DequeueByPriority()` for
the same stream/cluster. `Dequeue()` creates a broad durable consumer for all
priorities on that cluster, while `DequeueByPriority()` creates separate high
and low priority durable consumers. NATS work-queue streams require consumers
for the same messages to be non-overlapping. The built-in `NATSWorker` uses
`DequeueByPriority()` exclusively.

While no `RetryWhileRetained` worker has been built on a replayer,
a consumer it creates for a manual `Dequeue()` or `DequeueByPriority()` carries `WithMaxDeliver` as its delivery limit.
Building such a worker on the same replayer afterwards makes the replayer write the consumer again,
at the next fetch from it,
with unlimited deliveries and that worker's redelivery schedule.
Until that fetch the consumer keeps the earlier limit.
A manual dequeue is not a worker and fixes no retry policy on the replayer.
Each message it returns carries the replayer's `WithMaxDeliver` in `ReplayMessage.MaxDeliver`,
also once the consumer allows unlimited deliveries.

Every process on the stream shares those consumers,
and a process that consumes manually and builds no such worker writes them with a finite delivery limit.
It must not share a stream with `RetryWhileRetained` workers:
the server stops delivering their messages at that limit
(see [Messages Stay in the Stream and Are Never Delivered](#messages-stay-in-the-stream-and-are-never-delivered)).

---

### 9. Hold Replay Back per Cluster

The replay worker consults a cluster gate before every execution attempt:
`replay.WithClusterGate(func(types.ClusterID) bool)` on either backend, and repeated gates compose by
AND. A gated cluster's payloads stay queued (memory) or server-side (NATS) without consuming an
attempt or the retry window; a NATS batch already fetched is kept in progress rather than NAK'd, so a
bounded consumer's delivery budget is never spent while gated.
The marks that keep such a batch come from the worker's lease on everything it holds,
renewed every third of `AckWait` whatever `PollInterval` is (see [NATSReplayer Options](#natsreplayer-options)).
After a refusal, the next check of a held payload becomes due within `PollInterval`.
That is a due time, not a time by which replay has resumed:
on the memory worker the check is subject to the retained scheduler's progress,
so a large retained backlog can delay it,
and a permitted payload then needs a free slot in the retry pool both clusters share.
While a cluster's gate is closed,
the memory worker asks it about that cluster's parked payloads once per `PollInterval`, not once per payload.

A `helix.NewCQLClient` with `WithAutoMemoryWorker` installs its own gate on the worker it builds:
replay never runs against a draining cluster,
and `helix.WithReplayGate(func(helix.ClusterID) bool)` adds the operator's control, for example to quarantine a cluster during a repair.
Mirror workers are not gated by the source client,
and a worker supplied through `WithReplayWorker` must carry its own gate.
The client cannot see whether a supplied worker is gated.
It logs a startup warning through its logger
whenever a supplied worker is combined with a `TopologyWatcher` or with a non-nil `WithReplayGate` predicate,
whether or not that worker has a gate, and it does not log this warning in any other configuration.
So the warning is a reminder to check the worker, and its absence does not mean the worker is gated.

The client's gate is exported as `client.ReplayAllowed`.
A worker built after the client takes it with `replay.WithClusterGate(client.ReplayAllowed)`
(see [Pattern 1](#pattern-1-embedded-worker-developmentsimple-deployments)).
A worker supplied through `WithReplayWorker` exists before the client,
so its gate reads the client through a pointer stored once `NewCQLClient` has returned:

```go
var bound atomic.Pointer[helix.CQLClient]
worker := replay.NewNATSWorker(replayer, executeFunc,
    replay.WithClusterGate(func(c types.ClusterID) bool {
        client := bound.Load()
        return client != nil && client.ReplayAllowed(c)
    }),
)
client, err := helix.NewCQLClient(sessionA, sessionB,
    helix.WithReplayer(replayer),
    helix.WithReplayWorker(worker),
    helix.WithWriteStrategy(policy.NewAdaptiveDualWrite()),
)
if err != nil {
    log.Fatal(err)
}
bound.Store(client) // replay is held until this line
```

The client still starts the worker and `Close` still stops it.
The gate stays closed until the pointer is stored, so a caller that forgets the store has a worker that never replays.
A custom `ReplayWorker` asks `client.ReplayAllowed` directly before each attempt.
The gate is local to each worker:
another process on the same stream, a worker built without it, and a manual `Dequeue` do not consult it.
The drain term of `ReplayAllowed` permits replay to a cluster
until the client has applied the first `TopologyWatcher` update that concerns that cluster;
the gate as a whole answers true only when the degraded hold and the `WithReplayGate` predicate permit it too.
`ReplayAllowed` does not consult the failover policy or any circuit breaker.

```go
var quarantined atomic.Bool
client, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithAutoMemoryWorker(10000),
    helix.WithReplayGate(func(c helix.ClusterID) bool {
        return c != helix.ClusterA || !quarantined.Load()
    }),
)
```

#### The write strategy closes that gate too

The client's gate also closes while the write strategy reports the cluster degraded
and the operator has not latched it.
The memory worker runs one dequeue loop per cluster,
so a hung cluster no longer holds the healthy cluster's payloads behind it either way
(see [Memory worker execution model](#memory-worker-execution-model)).
What the gate adds on top of that is not spending anything on a cluster already known to be bad:
no attempts, no failure logs,
and, under `RetryBounded`, none of the payload's attempt budget.

It applies only where the client also runs the recovery probe for that strategy:
two clusters, a strategy that reports degradation such as `AdaptiveDualWrite`,
and no `WithRecoveryProbeDisabled`.
The probe is the one path out of degraded that does not depend on caller traffic.
Where there is none, nothing but `ForceRecover` could lift the hold,
so those clients keep replaying to a degraded cluster as before.

A latched cluster keeps receiving replay.
The operator workflow is `ForceDegrade`, drain the backlog while latched, then `ForceRecover`
(see [auto-recovery](auto-recovery.md)),
and honouring the latch here would make that drain wait on the manual recovery that is waiting on the drain.

What this costs:

- **The drain starts when the strategy leaves degraded, not the moment the cluster answers again.**
    With the default probe interval (2s) and recovery threshold (5 credited probes)
    that is at least about 10 seconds later, and longer under `WithAdaptiveMinDegradedDwell`.
- **With `ExcludeWhileReplayBacklog`, reads stay off the cluster until the strategy recovers *and* the backlog drains.**
    The backlog used to start draining immediately,
    so the read exclusion ended a short time after the cluster came back;
    the two waits are now in series.
- **A probe earns recovery credit by comparison with the other cluster's last write latency.**
    Where that cluster holds no write sample, or is itself degraded,
    a probe must return in under 100ms to earn any credit.
    A cluster answering more slowly than that stays degraded — and its replay held —
    until caller traffic resumes or the operator calls `ForceRecover`.
- A cluster that is slow but alive is degraded by the latency and delta strikes too,
    and would have replayed fine.
    Its backlog waits instead, and resumes when the strategy recovers.

A worker supplied through `WithReplayWorker` receives no gate from the client, this one included.
Bind it to `client.ReplayAllowed` as shown above, which applies this rule together with drain and `WithReplayGate`,
or build the degraded rule alone into the worker's own gate:

```go
strategy := policy.NewAdaptiveDualWrite()
worker := replay.NewMemoryWorker(replayer, executeFunc,
    replay.WithClusterGate(func(c types.ClusterID) bool {
        // Hold replay back while the strategy reports the cluster
        // degraded, except while the operator has it latched.
        return !strategy.IsDegraded(c) || strategy.IsLatched(c)
    }),
)
client, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithWriteStrategy(strategy),
    helix.WithReplayer(replayer),
    helix.WithReplayWorker(worker),
)
```

### 10. Isolate Streams per Deployment

Every message is routed by subject prefix, priority, and target cluster
(`{prefix}.{priority}.{A|B}`).
Two deployments sharing one JetStream server must use distinct
`WithSubjectPrefix` and `WithStreamName` values; otherwise one deployment's
workers replay the other's writes against their own clusters.
Nothing in the payload identifies the deployment, so this isolation is a
configuration rule, not something the worker can check.
A bound replayer checks that its stream's subjects cover its own prefix,
not that no other deployment uses the same stream;
see [Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns).

### 11. Backlog Follows the Cluster Slot

A payload records which logical cluster (`A` or `B`) it targets, not which
session.
`DefaultExecuteFunc` resolves the session at execution time, so after
`SwapSession` or an automatic session refresh the backlog is replayed
against the new session in that slot.
Point a slot at a different physical cluster only after its backlog has
drained, or the old cluster's missing writes land on the new one.
A payload whose target is neither `A` nor `B` is rejected at enqueue and,
on NATS, terminated at decode like a corrupt message.

### 12. One Configuration per Stream

A NATS worker fetches from four durable consumers, `helix-worker-{high,low}-{A,B}`,
and every process on the stream shares them.
A process writes a consumer whole: at its first fetch from it after start,
at a fetch after the server reported the consumer gone,
and at the first fetch after a `RetryWhileRetained` worker was built on its replayer.
The configuration in force is the one written last, whichever process wrote it.
So six settings must be the same in every process that shares a stream:

| Setting | Consumer setting it decides | While another value is in force |
|---------|-----------------------------|---------------------------------|
| `WithRetryPolicy` | `MaxDeliver`: unlimited under `RetryWhileRetained`, `WithMaxDeliver` under `RetryBounded`; and whether the consumer has a `BackOff` schedule | See the `MaxDeliver` row |
| `WithMaxDeliver` | `MaxDeliver` under `RetryBounded` | A finite limit under a `RetryWhileRetained` worker: the server stops delivering a message that has used that many deliveries, and no `OnDrop` runs. A limit lower than a `RetryBounded` worker's own: the worker asks for a retry the server never delivers, and no `OnDrop` runs. Writing the right value back does not bring those messages back, see [Messages Stay in the Stream and Are Never Delivered](#messages-stay-in-the-stream-and-are-never-delivered) |
| `WithMaxRetryDelay` (worker, `RetryWhileRetained`) | `BackOff`, with `WithAckWait` as its first step | Unsettled messages are redelivered on the schedule in force, not on the one this worker would have written |
| `WithAckWait` | `AckWait` | See [NATSReplayer Options](#natsreplayer-options) |
| `WithMaxAckPending` | `MaxAckPending` | Under a lower limit no new message is delivered while that many are unacknowledged |
| `WithMaxRequestBatch` | `MaxRequestBatch` | See [NATSReplayer Options](#natsreplayer-options) |

A process that calls `DequeueByPriority` and builds no worker is one of those processes:
it writes the consumers as a `RetryBounded` worker would.

A NATS worker checks the rule and enforces nothing.
When it starts and then every 30 seconds, it reads the two consumers of each cluster from the server
and compares `MaxDeliver`, `BackOff`, `MaxAckPending`, `MaxRequestBatch` and `AckWait` with what its own process would write.
For each setting that differs it logs one line at `Error`:

```text
replay consumer setting differs from this worker's configuration
    cluster=A consumer=helix-worker-high-A setting=MaxDeliver expected=-1 found=5
```

`expected` is the value this process would write and `found` the value on the server.
The line does not say which process wrote that value.
A collector that implements `types.ReplayConsumerMetrics` also receives the number of those lines for each consumer,
as `{prefix}_replay_consumer_config_mismatch{cluster,priority}`;
[Monitor Replay Queue Depth](#5-monitor-replay-queue-depth) describes that gauge and the three beside it.
The check never writes to a consumer,
so the line is logged again by every check until a process writes the consumer again.
To repair a difference, bring the settings of every process in line,
then restart a worker process that carries the intended configuration:
its first fetch from each consumer writes it.
During a rolling change of one of these settings, the processes still on the old value log until they are restarted.

What the check does not report, in its log line or in the mismatch gauge:

- A worker compares only a consumer that its own process has written and still holds.
  The check at start normally compares nothing, because the worker has not fetched yet,
  and a consumer the worker does not fetch from is never compared:
  both of a cluster's while its gate stays closed, and the low-priority one while `WithStrictPriority` keeps it unfetched.
- A configuration that is written and replaced between two checks is never seen.
- A process that runs no worker with this check, an earlier release or a manual `DequeueByPriority` caller, writes and never checks.
  When the checking side wrote last, nobody logs, and the other side runs on values it did not set.
- A reported difference does not bring back messages the server stopped delivering while a finite limit was in force.

The check sends one consumer-info request for each consumer, four per worker every 30 seconds.
It needs permission to request consumer info on the stream (`$JS.API.CONSUMER.INFO.<stream>.<consumer>`),
which fetching and the depth read do not need.
Without that permission each read gets no reply and waits its full 5 seconds, so a check takes 10 seconds per cluster,
that cluster's `{prefix}_replay_queue_depth` gauge is not refreshed during it,
and the NATS client reports a permissions violation for each request.
A read that fails is logged at `Debug`, and nothing is compared.
[Bind to a Stream an Administrator Owns](#14-bind-to-a-stream-an-administrator-owns) lists every permission a process needs on a stream an administrator owns.

Two `RetryWhileRetained` workers built on one replayer do not get a redelivery schedule each.
The replayer holds one schedule, that of the worker built last, whether or not that worker was started,
and both workers compare with it.
A replayer refuses a worker of the other retry policy (see [Retry Policies](#retry-policies)),
so two workers of one replayer never disagree on the delivery limit.
Each of them runs its own check, so the requests and the log lines double.

### 13. Do Not Edit the Worker's Consumers

Do not edit, pre-create or re-create the worker's four durable consumers,
`helix-worker-{high,low}-{A,B}`.
The worker writes each of them whole.
A change to a setting the worker depends on is logged as a difference by a process that has already written its own configuration to the consumer and still holds it,
and a change to any other setting, except a pause, which the server keeps, is replaced the next time a process writes the consumer.

One case does not recover on its own.
A consumer that carries a value the server refuses to change in an update,
`MaxWaiting` for example, makes every later write by a worker fail.
The server refuses that change for an administrator as well,
so the case arises when the consumer is created by hand,
or deleted and created again by hand, with such a value.
Every fetch of a process that has to write the consumer then fails with a logged error.
Restarting the process does not help: the first fetch after the restart is the same refused write.
A process that was already fetching keeps working until it next has to write the consumer:
after a restart, after the consumer was reported gone, or when a worker with the retained policy is built in that process.
So the failure can appear long after the change.
Neither the line the consumer check logs nor the mismatch gauge reports it.
To recover, delete the consumer and let a worker create it again;
[Messages Stay in the Stream and Are Never Delivered](#messages-stay-in-the-stream-and-are-never-delivered) says what deleting a consumer does.

### 14. Bind to a Stream an Administrator Owns

By default `NewNATSReplayer` creates its stream, or updates it when it exists,
with the subjects `{prefix}.*.*` and the limits its options give, defaults included, on every start.
Where an administrator owns the stream and Helix must not change it, bind to it instead:

```go
replayer, err := replay.NewNATSReplayer(js,
    replay.WithBindExistingStream(),
    replay.WithStreamName("orders-replay"),     // the administrator's stream
    replay.WithSubjectPrefix("orders.replay"),  // its subjects cover orders.replay.{high,low}.{A,B}
)
if err != nil {
    log.Fatal(err)
}
```

The replayer looks the stream up by its name, `WithStreamName` or the default `helix-replay`, and checks it.
It never creates, updates or deletes the stream, whether the lookup and the checks succeed or fail.
The lookup runs under the constructor's 10-second deadline.
Helix still creates and updates its own durable consumers on the stream, `helix-worker-{high,low}-{A,B}`,
exactly as it does on a stream it manages;
[One Configuration per Stream](#12-one-configuration-per-stream) and [Do Not Edit the Worker's Consumers](#13-do-not-edit-the-workers-consumers) apply unchanged.

The stream's limits are the administrator's.
`WithMaxAge`, `WithMaxMsgs`, `WithMaxBytes`, `WithReplicas`, `WithDiscardPolicy`, `WithRejectNewOnLimit` and `WithDuplicateWindow`
are each refused together with `WithBindExistingStream`, as a `*types.OptionError` before any request is sent,
unless they leave their default value.
A process that passes those options from its own configuration stops passing them when it binds.

#### The administrator's checklist

`NewNATSReplayer` refuses the stream unless it meets every condition below,
and its error lists every condition the stream fails.

| The stream | What goes wrong without it |
|------------|----------------------------|
| Exists under the configured name | `NewNATSReplayer` returns an error wrapping `jetstream.ErrStreamNotFound`. A bound replayer never creates a stream |
| Has work-queue retention | The replayer treats the stream as a work queue: the queue depth counts the messages under the replay subjects as the backlog, which holds while an acknowledged message leaves the stream. Under interest retention a message published while no consumer exists is discarded at once, and one message can be delivered to two consumers |
| Has subjects that cover `{prefix}.high.A`, `{prefix}.high.B`, `{prefix}.low.A` and `{prefix}.low.B` | The publish to a subject the stream does not hold fails, while creating that subject's consumer and reading its depth succeed and report nothing, so nothing else shows the gap |
| Has no subject transform whose source is empty or matches one of those subjects | The enqueue succeeds, but the message is stored under another subject: the cluster's queue depth reads 0 and the worker's fetch gets nothing, while the stream holds the message |
| Is not sealed | Every enqueue fails |
| Is not a mirror | A mirror cannot hold subjects, so it cannot take the replay publishes. A bound replayer's publish names the mirror and is refused; one that named no stream would go to whichever stream holds the subjects, such as the mirror's origin |
| Has no-ack off | The enqueue stores the message and then returns a deadline error, so the caller sees a failure for a message the stream holds |
| Sets no consumer inactivity threshold in its consumer limits | The worker's durable consumers inherit it, and the server deletes a consumer that stays idle that long, and with it the delivery count of every message |
| Sets no subject delete marker TTL | An expiry can leave a marker message under the replay subject; it is counted in the queue depth, and the worker terminates it as a message that cannot be decoded |

The checks read only the stream's configuration from the lookup's reply; they send no other request.

Helix does not check these settings, and the administrator decides them:

- the storage type;
  memory storage keeps the messages in the server's memory only, so a restart loses a single-replica memory stream's backlog;
- the number of replicas;
- the age, message and byte limits, and the discard policy,
  which decides whether a stream at a limit refuses new messages or removes the oldest;
- the duplicate window, see [Message ids](#message-ids);
- the message-size and per-subject limits;
- other subjects on the same stream.
  The queue depth of a cluster counts every subject that matches `{prefix}.*.{cluster}`,
  and `WithEvictionWatch` counts messages that left the stream under any of its subjects.

These fail at first use, as they would on a stream Helix manages, and are not checked when the replayer is built:

- a consumer the stream refuses to create;
- a missing or revoked permission, see [Permissions](#permissions) below;
- the stream deleted after the replayer was built; a bound replayer never creates it again.

A consumer read that fails withdraws that consumer's gauges,
a depth read that fails leaves the depth and age gauges at their last value,
and an eviction read that fails skips that report.

#### What the expected-stream header costs

Every publish of a bound replayer names its stream in a `Nats-Expected-Stream` header.
When another stream holds the subject now, the server refuses the publish with "expected stream does not match"
instead of storing the message in that other stream.
A replayer that does not bind sends no such header, and its publish goes to whichever stream holds the subject.

The header is stored with every message of a bound replayer.
Measured on nats-server 2.14.3 with the default stream name `helix-replay`,
it adds 52 bytes to a message that carries no other header,
which is a non-idempotent payload's,
and 36 bytes to one that already carries a message id,
which is an idempotent payload's (see [Message ids](#message-ids)).
It grows with the stream name.
It counts toward the stream's message-size limit and toward its byte limit:

- A message that fits the message-size limit without the header is refused with it, with "message size exceeds maximum allowed".
  This was observed on a stream with the discard policy old.
- In a stream with room left for exactly one more message without the header,
  the publish is refused with "maximum bytes exceeded" under the discard policy new,
  and is stored under the discard policy old, which removes the oldest message to make room.

So a bound stream refuses or evicts slightly earlier than the same messages would without the header.

#### Permissions

An account that runs a bound replayer and its worker on stream `<stream>`, with subject prefix `<prefix>`,
needs permission to publish to these subjects:

| Subject | What it is for |
|---------|----------------|
| `$JS.API.STREAM.INFO.<stream>` | The lookup when the replayer is built, the worker's depth read, and `WithEvictionWatch` |
| `<prefix>.*.*` | The publishes |
| `$JS.API.CONSUMER.CREATE.<stream>.>` | Writing the worker's consumers |
| `$JS.API.CONSUMER.INFO.<stream>.>` | The worker's consumer check |
| `$JS.API.CONSUMER.MSG.NEXT.<stream>.>` | Fetching |
| `$JS.ACK.<stream>.>` | Acknowledgements, negative acknowledgements and in-progress marks |

and to subscribe to `_INBOX.>`, where the replies to its requests and its fetches arrive.
With exactly these, a bound replayer and its worker were built, published,
and drained the stream, a failed attempt included,
with no permission violation, on nats-server 2.14.3.

Grant the consumer information as well.
Without it the worker still drains the stream, but it exports no consumer gauges,
and the depth gauge refreshes late, because the reads of the consumer check wait out their deadlines first
(see [One Configuration per Stream](#12-one-configuration-per-stream)).

An account denied the stream's information cannot be told from a server that does not answer:
`NewNATSReplayer` fails when its 10-second deadline expires,
and its error says that an account without permission to read the stream fails the same way as an unreachable server.

#### What binding cannot promise

The checklist is checked when the replayer is built, and the administrator can change the stream at any time afterwards.
A running worker on a bound replayer checks the same conditions again on each successful depth read, about once a second.
When the stream starts failing them, or fails them differently, it logs at `Error`:

```text
replay stream no longer meets the conditions of a bound stream; the worker changes nothing
    stream=orders-replay violations="..."
```

When the stream meets them again, it logs once at `Info`:

```text
replay stream meets the conditions of a bound stream again
    stream=orders-replay
```

The worker stops nothing and changes nothing.
A process without a worker, one that only publishes, reports nothing.
A depth read that fails checks nothing, so a deleted stream or a revoked permission shows up as the failed read,
logged at `Debug`, not as this line.
A change of the limits, the discard policy, the replicas or the duplicate window passes the checks and is not logged.

#### Roll out to every process on the stream

Binding protects the stream only once every process that builds a replayer on it binds,
processes that only publish and processes on releases without `WithBindExistingStream` included.
On every start, `NewNATSReplayer` in a process that does not bind:

- replaces the stream's subjects with `{prefix}.*.*`, whatever they were;
- rewrites the age, message and byte limits, the replicas, the discard policy and the duplicate window
  with its own options or their defaults;
- resets settings Helix never sets to the server's defaults:
  the message-size and per-subject limits, the metadata, direct get, compression,
  the consumer limits and the maximum number of consumers;
- replaces the stream's description with Helix's own;
- under the discard policy old, removes backlog at once when it lowers a limit below what the stream holds,
  as observed for the message limit.

A bound process cannot tell this happened.
Its worker logs only a change that makes the stream fail the checklist.

#### `Config()` and the client's warnings

On success `Config()` returns the stream's own `MaxAge`, `MaxMsgs`, `MaxBytes`, `Replicas`, `DiscardPolicy` and `DuplicateWindow`,
as the server reported them when the replayer was built:
-1 for no message or byte limit,
and for a duplicate window left at zero the one the server chose, two minutes unless `MaxAge` or the account's limit is shorter.
They are read once, so they are out of date after the administrator changes the stream.

`NewCQLClient` reads those values for its two startup warnings about a replayer passed with `WithReplayer` or as the mirror replayer,
and words them for a stream it does not own.
With a single replica it logs at `Warn`
"replay stream has a single replica; losing that node loses the whole replay backlog",
with the fix "the stream's administrator raises its replicas".
With the discard policy old it logs
"replay stream evicts the oldest unreplayed messages when its message or byte limit is reached",
with the fix "the stream's administrator sets its discard policy to new".

## Troubleshooting

### Messages Not Being Processed

1. **Check worker is running:**
   ```go
   if !worker.IsRunning() {
       worker = replay.NewNATSWorker(replayer, executeFunc)
       worker.Start()
   }
   ```

2. **Check NATS connectivity:**
   ```bash
   nats server ping
   ```

3. **Check stream exists:**
   ```bash
   nats stream ls
   ```

### Consumer Configuration Differs

A NATS worker logs this line at `Error`, once for each setting, every 30 seconds:

```text
replay consumer setting differs from this worker's configuration
    cluster=A consumer=helix-worker-high-A setting=MaxDeliver expected=-1 found=5
```

A consumer this process has written holds another value (`found`) than this process would write (`expected`).
The usual cause is another process on the stream that runs with other settings:
a different retry policy, an earlier release, or a caller of `DequeueByPriority` that builds no worker.
A consumer edited by hand produces the same line.
The worker changes nothing about it.
The same check sets `{prefix}_replay_consumer_config_mismatch{cluster,priority}` to the number of settings it logged for the consumer,
on a collector that implements `types.ReplayConsumerMetrics`
(see [Monitor Replay Queue Depth](#5-monitor-replay-queue-depth)).

1. **Find the processes that run with another value** and bring their settings in line.
   [One Configuration per Stream](#12-one-configuration-per-stream) lists the option behind each consumer setting.
   The line does not name the process that wrote the value.

2. **Restart a worker process that carries the intended configuration.**
   Its first fetch from each consumer writes it, and from the next check on the line stops and the mismatch gauge is 0.
   Until a process writes the consumer again the value found stays in force, also for the process that reported it.

3. **When the setting is `MaxDeliver`, look for messages the server no longer delivers.**
   A finite value found under `RetryWhileRetained`, or one lower than the expected value under `RetryBounded`, can have left some.
   The next entry says how to tell and what brings them back.

A worker that logs no such line, or reports a mismatch gauge of 0, has not shown that the stream is uniform:
[One Configuration per Stream](#12-one-configuration-per-stream) lists what the check does not report.

### Messages Stay in the Stream and Are Never Delivered

A worker consumer that carried a finite `MaxDeliver` stops delivering a message once the message has used that many deliveries.
The message stays in the stream, the consumer counts it as neither undelivered nor unacknowledged, and no worker attempts it again.
Under `RetryWhileRetained` this happens when another process wrote a finite limit onto a consumer the worker shares
(see [Consumer Configuration Differs](#consumer-configuration-differs) above);
under `RetryBounded` it happens when another process wrote a lower limit than the worker's own.
Correcting the configuration does not bring such a message back.
Deleting the consumer does: the next fetch re-creates it, and it delivers every message the stream still holds.

1. **Stop whatever writes the differing configuration**, or bring its settings in line.
   The worker's log line names the setting and the value it found, not the process that wrote it.
   Until this is done the limit returns, and the rest of the procedure only starts the count again.

2. **End every process that has fetched from the affected consumer, or close its NATS connection.**
   That is every worker process on the stream, and every caller of `Dequeue` or `DequeueByPriority`.
   `Worker.Stop` and `NATSReplayer.Close` are not enough: both leave the connection open,
   and an acknowledgement can still be sent on an open connection, for example one buffered during a reconnect.
   An acknowledgement issued for a delivery of the old consumer that arrives after the consumer was re-created settles the new consumer's delivery of the same message.
   The message then leaves the stream without an attempt and without an `OnDrop` call.

   Closing the connection or ending the process stops later acknowledgements only.
   Nothing in this procedure confirms that the server has processed the ones already sent,
   so one that is still in transit when the consumer is deleted can have the same effect.
   Leave time between this step and step 4; no duration can be given.
   Treat a message that disappears without an attempt after the procedure as a possible effect of it.

3. **Identify the affected consumer.**
   Worker consumers are named `helix-worker-high-A`, `helix-worker-low-A`, `helix-worker-high-B` and `helix-worker-low-B`.
   Compare the stream's message count for the subject `{prefix}.{priority}.{cluster}` with the undelivered and unacknowledged counts that `nats consumer info` reports for the consumer.
   A subject that holds more messages than the consumer counts is affected.
   The acknowledgement floor in the consumer info is not a usable sign.

4. **Delete that consumer.**
   ```bash
   nats consumer rm <stream> <consumer>
   ```

5. **Start the processes again.**
   The first fetch re-creates the consumer, which starts at the oldest message the stream still holds.

6. **Verify:** `{prefix}_replay_queue_depth` for the cluster falls,
   `nats consumer info` shows the expected configuration, and the worker no longer logs a consumer setting that differs.

Limits:

- Only messages the stream still retains come back;
  `MaxAge` and the stream's size limits keep removing messages throughout.
- Every unacknowledged message on that subject is delivered again, not only the stuck ones,
  and every delivery count starts again at 1, so under `RetryBounded` each message gets a full budget again.
- The same applies to `helix-worker-A` and `helix-worker-B`, the consumers `Dequeue` uses, and to their callers in step 2.

### High Replay Latency

1. **Increase batch size:**
   ```go
   replay.WithBatchSize(100)
   ```

2. **Add more worker instances** (dedicated service pattern)

3. **Check target cluster performance**

### Queue Growing Unbounded

1. **Check target cluster availability**
2. **Review error callbacks for failure patterns**
3. **Consider temporary rate limiting on writes**

### Load on a Recovering Cluster

Replay has no pacing of its own.
On the memory worker, first attempts are serial per cluster, one payload at a time on that cluster's dequeue loop.
Retries are not: a payload whose attempt failed waits out its backoff
and then runs in the retry pool, which executes up to 100 attempts at once across both clusters.
After an outage that failed fast, most of the backlog is waiting on backoff,
so when the cluster returns, up to 100 retries can reach it at the same moment,
alongside the first attempts still coming off its loop.

The NATS worker replays each cluster on one goroutine.
Each fetches a batch and executes its messages one after another,
and retries come back as redeliveries through the same loop,
so a cluster sees at most one replay attempt at a time from each worker process.
Each pass fetches from one priority queue and, when that comes back empty, from the other.
The server holds a fetch it cannot fill for 250ms,
so an empty queue costs a pass 250ms before the other queue is asked,
and a batch the server cannot fill reaches the executor only when its fetch expires.
A fetch that fills its batch returns at once.
With the default `PollInterval` an idle worker process sends about 7 pull requests a second.
A fetch that ends with no reply from the server at all is logged at Error as a suspected stall;
a server whose replies are only late can produce the same line.

To hold replay back while a cluster warms up, close its gate:
`helix.WithReplayGate` on a client-built worker, or `replay.WithClusterGate` on a worker you build
(see [Hold Replay Back per Cluster](#9-hold-replay-back-per-cluster)).
On a worker you build, `replay.WithClusterGate(client.ReplayAllowed)`
applies `WithReplayGate`, drain and the degraded hold as well.
Payloads stay queued without spending an attempt.
Once the gate opens, a held payload's next check is due within `PollInterval`;
on the memory worker it is subject to the retained scheduler's progress,
and execution also needs a free slot in the retry pool.

---

## Strict Writes (Bypass Replay)

> For the complete guide — error types, batch support, recovery probe configuration, drain-mode
> interaction, and custom strategy support — see the dedicated [Strict Write Guide](strict-write.md).

`Strict()` is a per-statement option that opts a single write out of the replay
system entirely. When one cluster fails, the caller receives the error immediately
rather than waiting for async reconciliation.

```go
err := client.Query("INSERT INTO orders (id, status) VALUES (?, ?)", id, "placed").
    Strict().
    ExecContext(ctx)

var pwe *helix.PartialWriteError
if errors.As(err, &pwe) {
    // One cluster acknowledged; the other did not.
    // No replay was enqueued — the caller must decide what to do.
    log.Printf("partial write: acked by %v, not acked by %v: %v",
        pwe.Acknowledged, pwe.Unacknowledged, pwe.Cause)
}
```

### Trade-offs vs. replay-based eventual consistency

| | Replay (default) | Strict() |
|---|---|---|
| **Partial failure handling** | Enqueued for async replay | Caller receives `*PartialWriteError` immediately |
| **Caller complexity** | Low — Helix reconciles silently | Higher — caller must handle partial errors |
| **Consistency window** | Eventually consistent (replay lag) | No replay lag; no background repair |
| **Divergence risk** | Minimized by replay | Present until caller reconciles |
| **Fire-and-forget bypass** | No — `AdaptiveDualWrite` may async-write | Yes — `ExecuteStrict` never fire-and-forgets |

Use `Strict()` when the caller must know immediately whether both clusters
acknowledged the write — for example, financial records, inventory commits, or
operations that must not silently diverge.

### FallbackRead after a strict partial write

`FallbackRead()` helps when a strict partial write leaves the selected cluster
without the row — it will attempt the other cluster before returning
`ErrNotFound`. It does **not** detect divergence (rows that differ between
clusters); that case returns whichever value the selected cluster holds.

### Recovery probe and auto-healing under AdaptiveDualWrite

When the write strategy is `AdaptiveDualWrite`, degraded clusters are skipped
by `ExecuteStrict` rather than receiving fire-and-forget goroutines. This means
strict-only workloads do not generate the live dual-writes that normally
advance `AdaptiveDualWrite`'s recovery counter.

The **background recovery probe** (enabled by default) compensates: a goroutine
periodically executes a lightweight probe query against each degraded cluster
and calls `RecordProbeSuccess` on each success. After the existing
`recoveryThreshold` successes the cluster is restored to healthy, and
subsequent strict writes resume dual-cluster behavior — no operator action
required.

To tune or disable the probe:

```go
// Custom probe interval and timeout
client, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithWriteStrategy(policy.NewAdaptiveDualWrite()),
    helix.WithRecoveryProbe(helix.RecoveryProbe{
        Interval: 5 * time.Second,
        Timeout:  2 * time.Second,
    }),
)

// Disable the probe (manual ForceRecover only)
client, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithWriteStrategy(policy.NewAdaptiveDualWrite()),
    helix.WithRecoveryProbeDisabled(),
)
```

### Drain-mode interaction

When a cluster is in drain mode and the write is `Strict()`, the draining
cluster is treated the same as a degraded cluster: it is skipped, and the
caller receives `*PartialWriteError{Cause: ErrClusterDraining}`. No replay
is enqueued regardless of whether a `Replayer` is configured.

### Incompatibility with Mirror

`Strict().Mirror()` is rejected before any write attempt with
`ErrStrictMirrorUnsupported`. Mirror writes are fire-and-forget by design and
cannot provide the acknowledgement guarantees that `Strict()` requires.

---

## See Also

- [Auto-Recovery Guide](auto-recovery.md) - End-to-end recovery lifecycle and operator workflow
- [Cluster Events Guide](cluster-events.md) - The `replay_dropped` event, and why it counts fewer drops than `replay_dropped_total`
- [NATS JetStream Documentation](https://docs.nats.io/nats-concepts/jetstream)
