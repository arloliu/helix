---
type: Unit
title: contrib/metrics/vm
description: VictoriaMetrics collector integration.
---

# Responsibility

Implements Helix metrics collection and Prometheus exposition with VictoriaMetrics.

# Boundary

Metric contracts belong to `types`; client behavior that produces metrics belongs to the root package and feature units.

# Entries

* [Series created on first use](/contrib/metrics/vm/first-use-series.md) - which series the collector registers at a recorder's first call, how the four replay consumer gauges are registered so none is exported before its value, and that they are the only series it removes.

# Entry points

- collector construction: `contrib/metrics/vm/vm.go` → `New`
