---
type: Unit
title: replay
description: Failed-write replay queues and workers.
---

# Responsibility

Owns bounded memory and JetStream replay queues plus workers that retry partial writes.

# Boundary

The root package decides when to enqueue a partial write; replay payload contracts belong to `types`.

# Entries

* [Cluster gate](/replay/cluster-gate.md) - how a worker holds replay back per cluster without spending attempts or deliveries.
* [Replay argument encoding](/replay/argument-encoding.md) - the order the encoder tries each argument, which steps run caller code, and where their panics are caught.
* [NATS worker loop](/replay/nats-worker-loop.md) - how a NATS worker asks the server for messages, how long a pull is held and what `Stop` waits for, what sizes each pull, how it keeps a fetched batch from being redelivered, and what its housekeeping pass runs.
* [NATS consumers](/replay/nats-consumers.md) - when a NATS replayer writes a durable consumer and what the write carries, what building a retained worker does to consumers created earlier, how the first worker built fixes the replayer's retry policy, which consumers a worker's check compares and when, which call sets or clears each consumer gauge, when a worker logs a consumer at its pending limit, which calls wait for a write, and what its lock and its closed flag each protect.
* [NATS poison budget](/replay/nats-poison-budget.md) - when a NATS worker creates and releases the dead-letter count of a stream sequence, which goroutines release it, and what a release does to a delivery still held.
* [NATS stream ownership](/replay/nats-stream-ownership.md) - what `NewNATSReplayer` sends in managed and in bound mode, which checks a bound stream must pass and where a worker runs them again, which settings a bound replayer copies from the stream, and what a bound publish adds.

# Entry points

- memory queue construction: `replay/memory.go` → `NewMemoryReplayer`
- JetStream queue construction: `replay/nats.go` → `NewNATSReplayer`
- replay worker: `replay/worker.go` → `NewWorker`
