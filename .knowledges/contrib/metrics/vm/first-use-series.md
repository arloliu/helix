---
type: Mechanic
title: Series created on first use
description: Which series the VictoriaMetrics collector registers at a recorder's first call instead of in New, how the four replay consumer gauges are registered so that none is exported before its value, and that those four are the only series the collector removes.
tags: [metrics, victoriametrics, collector, gauge, first-use, unregister, replay, consumer-gauges, scrape]
status: draft
generated: {by: "claude/fable-5.2", at: 2026-12-12T00:00:00Z}
sources:
  - {resource: contrib/metrics/vm/vm.go, digest: sha256:245465227a6f6c2f, revision: 2075478}
---

# What it does

Answers: which series of the bundled collector do not exist until a recorder is called,
and how a series can leave a scrape again.
The package documentation says the collector pre-creates its metrics and that a few are created on first use.
It does not say which, why the replay consumer gauges cannot be created the way the collector's other gauges are,
or what a scrape that overlaps a removal exports.

# How it works

`initMetrics`, which `New` calls, registers every counter, histogram and gauge that has a field on `Collector`.
A counter or a gauge among those is in a scrape from the start of the process, at zero until its recorder is called.
The gauges are registered with a function that reads an atomic field.

**Series registered at a recorder's first call.**
Eleven recorders build the series name from the prefix and the cluster names when they are called
and register the series then, so it is absent from a scrape until the first call:

- counters, through `GetOrCreateCounter`: `IncCircuitBreakerProbe`, `IncReplayWorkerDropped`, `IncReplayCorrupt`,
  `IncReplayTermFailed`, `IncWriteFlapping`, `AddReplayEvicted` and `AddMirrorDrainDropped`;
- gauges, through `setConsumerGauge`: `SetReplayConsumerAckPending`, `SetReplayConsumerMaxAckPending`,
  `SetReplayConsumerUndelivered` and `SetReplayConsumerConfigMismatch`.

A counter that appears at its first increment is still correct at zero before it.
The four consumer gauges are not: a limit of zero or a mismatch count of zero for a consumer no worker has read would be a false value,
and a deployment on the memory replayer would export sixteen of them.
So they are not registered in `New`.

**How a consumer gauge is registered.**
The collector keeps `consumerGauges`, a map from series name to a cell, an atomic integer, under `consumerMu`.
`setConsumerGauge` takes the mutex.
For a name the map holds, it stores the value in that cell.
For a name it does not hold, it makes a cell, stores the value in it, records the cell,
and only then registers the gauge with a function that reads that cell.
The series is therefore never in the set without its value.
Registering a plain gauge and calling `Set` on it would not give that:
the library adds the gauge to the set at zero before it returns it, and a scrape between the two calls exports the zero.

The function reads its own cell and nothing else.
The library copies its list of metrics under its lock and calls each gauge's function after releasing it,
so the function can run while a setter stores, and after the series was removed.
It takes no lock and looks nothing up by name.

**Removal.**
`clearConsumerGauge` takes the mutex, unregisters the name from the set and deletes the map entry.
Unregistering a name the set does not hold does nothing, so a clear for a series that is not exported is a no-op.
A cell is never reused or zeroed.
A removal leaves it to the function that still holds it, and the next value for the name gets a new cell and a new registration.
The mutex makes each publication and each removal one step with respect to the others,
so a publication after a removal registers the series again and none stores into a cell that has left the map.
These four are the only series the collector ever removes.

# Invariants

- A consumer gauge series is registered only by a call that carries its value, with a function that already reads that value.
- `Gauge.Set` is never called on a consumer gauge; the library panics on it for a gauge registered with a function.
- A consumer gauge's function reads one cell and takes no lock.
- `consumerGauges` holds an entry exactly for the consumer series the collector has registered and not removed.
- No series other than the four consumer gauges is unregistered.

# Failure modes

- A scrape that copied the library's list before a removal still exports the removed series once, with the value of its cell.
  Several overlapping scrapes can each do so.
- The collector cannot tell a held value from a fresh one and has no clock for these series:
  a series stays exported until a worker clears it, and a process that is killed clears nothing.
- A metrics set shared with other code that registers one of these names itself keeps that registration:
  `GetOrCreateGauge` returns the existing gauge, and the collector's cell is never read.

# Where to look

- consumer gauges: `contrib/metrics/vm/vm.go` → `(*Collector).setConsumerGauge`, `(*Collector).clearConsumerGauge`,
  `(*Collector).consumerGaugeName`, `Collector.consumerGauges`
- first-use counters: `contrib/metrics/vm/vm.go` → `(*Collector).IncReplayWorkerDropped`, `(*Collector).IncReplayCorrupt`,
  `(*Collector).IncCircuitBreakerProbe`, `(*Collector).IncWriteFlapping`, `(*Collector).AddMirrorDrainDropped`
- series registered at construction: `contrib/metrics/vm/vm.go` → `(*Collector).initMetrics`
