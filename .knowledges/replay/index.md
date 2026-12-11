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

# Entry points

- memory queue construction: `replay/memory.go` → `NewMemoryReplayer`
- JetStream queue construction: `replay/nats.go` → `NewNATSReplayer`
- replay worker: `replay/worker.go` → `NewWorker`
