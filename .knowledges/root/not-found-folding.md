---
type: Mechanic
title: Not-found folding
description: Where a single-row read's not-found is produced, and which producers mark it as unconfirmed.
tags: [root, reads, fallback-read, scan-verified, failover, not-found]
status: draft
generated: {by: "claude/opus-5.5", at: 2026-12-13T21:00:00Z}
sources:
  - {resource: read_path.go, digest: sha256:6c9e35af97f5dd13, revision: 7e95ea5}
  - {resource: slice_read.go, digest: sha256:c6400060a700096f, revision: 8ce9252}
  - {resource: scan_verified.go, digest: sha256:09cc1b2257b1f605, revision: 8ce9252}
  - {resource: types/types.go, digest: sha256:d08e87c367dfc1fe, revision: 3298911}
---

# What it does

Answers: which code path turned a read into a not-found,
and why does that one carry `types.ErrNotFoundUnconfirmed` or not?
The Godoc of `types.ErrNotFoundUnconfirmed` and `docs/fallback-read.md` list the caller-visible cases.
They leave out the six producing sites, the two consumers that erase the marker,
and the fact that every internal check goes through `classifyReadErr`.
A comment in `SliceScanContext` says `executeFallbackRead` returns not-found "only when alt also drained empty";
that is imprecise, since it also returns one when the alternative failed or was not asked.

# How it works

A not-found reaches the caller from one of six sites.

1. `runPrimaryRead`: the selected cluster has no row and no probe follows
   (`opts.fallbackRead` off, or single-cluster).
   The adapter's bare `types.ErrNotFound` is returned.
2. `executeFallbackRead`, override fence: the alternative is outside the allowed set, so the bare `ErrNotFound`.
3. `executeFallbackRead`, drain-skip: the alternative is draining and `opts.readDrainingAlt` is off,
   so the bare `ErrNotFound`.
4. `executeFallbackRead`, route veto: `routeVetoed` reports the alternative's breaker open,
   so `ErrNotFoundUnconfirmed`.
5. `executeFallbackRead`, the final fold: the alternative returned a cluster error or a rejected statement
   and `opts.propagateAltErr` did not ask for it, so `ErrNotFoundUnconfirmed`.

6. `tryFallbackCluster`: it runs after the selected cluster failed,
   and `unconfirmedNotFound` marks a `readNotFound` from the failover cluster.
   The bare sentinel becomes `ErrNotFoundUnconfirmed` itself;
   a session's own error that wraps `ErrNotFound` is wrapped together with the marker, so `errors.As` still finds it.
   Sites 4 and 5 never hold the selected cluster's error, so they return the marker alone.

When the alternative itself answers not-found,
the classification switch in `executeFallbackRead` returns that bare error.

`ErrNotFoundUnconfirmed` wraps `ErrNotFound`, and `classifyReadErr` uses `errors.Is`,
so both classify as `readNotFound` everywhere inside the read path.

Two consumers erase the distinction.
`rereadRejected` (the selected cluster returned a row that `Query.ScanVerified` rejected)
maps every not-found from `executeFallbackRead` to `types.ErrReadRejected`.
`SliceMapContext` and `SliceScanContext` synthesize `ErrNotFound` on an empty drain so the probe runs,
then translate `readNotFound` back to `(nil, nil)` and `(0, nil)`.

`ScanVerifiedContext` forces `opts.fallbackRead` on for an unpaged read,
so its not-found always went through `executeFallbackRead` or `tryFallbackCluster`.

# Invariants

- The marker is set only where Helix meant to read the other cluster and got no answer about the row:
  failover, an alternative that errored, and an alternative vetoed by an open breaker.
- A site that skips the alternative on an operator's instruction (drain, override fence) returns the bare sentinel.
- A read without FallbackRead can carry the marker only through `tryFallbackCluster`.
- A caller whose context ended gets the context error from `executeFallbackRead`, never a not-found.
- Slice reads never return a not-found of either kind.

# Failure modes

- An outage looks like a confirmed absence when the final fold or `tryFallbackCluster` returns the bare sentinel;
  `TestNotFoundUnconfirmed_SingleRowReads` and `TestScanVerified_Outcomes` fail.
- Marking the drain-skip or the override fence makes every not-found during a planned drain retryable;
  the same table fails on its "alternative draining" and "alternative excluded by an override" cells.
- Comparing an error to `types.ErrNotFound` with `==` inside the read path stops matching the marked cases.
- Returning the marker alone from `tryFallbackCluster` drops a session's own error type from the chain;
  `TestNotFoundUnconfirmed_FailoverKeepsTheSessionsOwnError` fails.

# Where to look

- selected-cluster not-found and the probe gate: `read_path.go` → `(*CQLClient).runPrimaryRead`
- fence, drain-skip, veto and final fold: `read_path.go` → `(*CQLClient).executeFallbackRead`
- failover not-found: `read_path.go` → `(*CQLClient).tryFallbackCluster`, `unconfirmedNotFound`
- rejection erasing the marker: `read_path.go` → `(*CQLClient).rereadRejected`
- classification: `read_path.go` → `classifyReadErr`
- empty-drain synthesis and translation: `slice_read.go` → `(*cqlQuery).SliceMapContext`, `(*cqlQuery).SliceScanContext`
- forced probe: `scan_verified.go` → `(*cqlQuery).ScanVerifiedContext`
- the sentinel: `types/types.go` → `ErrNotFoundUnconfirmed`
