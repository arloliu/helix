# FallbackRead Guide

FallbackRead is a best-effort mechanism for recovering data that exists on only one cluster due to partial write failures or replay lag. When the selected cluster returns "not found," Helix silently tries the other cluster before returning the result to the caller.

> FallbackRead is available only on Helix CQL reads through `helix.CQLClient` and `helix.Query`.

## When to Use

FallbackRead is designed for **critical read-after-write scenarios** where a recent dual-write partially failed and replay has not yet converged.

| Use case | FallbackRead? | Why |
|----------|---------------|-----|
| User profile lookup after registration | Yes | Must find the user even if one write failed |
| Order status after placement | Yes | Read-after-write must succeed for the user |
| Session token validation | Yes | Token must be found regardless of which cluster received the write |
| Time-series event ingestion | No | Missing a few events during an outage is acceptable |
| Analytics aggregation queries | No | Eventual consistency is sufficient |
| Batch data pipeline reads | No | Retries will catch up naturally |

**Rule of thumb:** Use FallbackRead when a false "not found" would cause a user-visible error or an incorrect business decision. Leave it off when missing data is tolerable.

## How It Works

```
           ┌─────────────────────────────────────────────┐
           │  Query.FallbackRead()                       │
           │  .Scan(&dest)  /  .SliceMapContext(ctx)     │
           │                /  .SliceScanContext(ctx, fn)│
           │                   (and non-Context variants)│
           └──────────────────┬──────────────────────────┘
                              │
                              ▼
           ┌──────────────────────────┐
           │  ReadStrategy.Select()   │
           │  → selectedCluster (A)   │
           └────────────┬─────────────┘
                        │
                        ▼
           ┌──────────────────────────┐
           │  Read from cluster A     │
           └────────────┬─────────────┘
                        │
              ┌─────────┼─────────┐
              │         │         │
           success   empty†    error
              │         │         │
              ▼         ▼         ▼
           return    try B     normal failover
           nil       (below)   path (no change)
                        │
                        ▼
           ┌──────────────────────────────────────────┐
           │  Read from cluster B                     │
           │  (skipped if alt is draining, unless      │
           │   WithFallbackReadOnDrainingCluster)     │
           └────────────┬─────────────────────────────┘
                        │
              ┌─────────┼─────────┐
              │         │         │
           success   empty†    error
              │         │         │
              ▼         ▼         ▼
           return    return    return
           nil +     empty†    ErrNotFound
           diverge   result    (primary's
           metric              healthy answer)
```

† *Empty signal by method:* `Scan`/`MapScan` emit `ErrNotFound`; `SliceMap`/`SliceScan` return zero rows with nil error. See "Slice Methods" for the full both-empty result shapes.

**Key behaviors:**

- FallbackRead is CQL-only. It is exposed on `helix.Query` returned by `helix.CQLClient`; raw adapter sessions do not support it.
- FallbackRead applies to `Scan`, `ScanContext`, `MapScan`, `MapScanContext`, `SliceMap`, `SliceMapContext`, `SliceScan`, and `SliceScanContext`. It has no effect on `Iter` (streaming cursors have no not-found signal) or `Exec` (write operations).
- Not-found is never treated as a cluster failure. It never triggers `IncReadError`, `RecordFailure`, or failover — regardless of whether FallbackRead is enabled.
- When the primary returns a real error (timeout, connection refused), the normal failover path handles it. FallbackRead only activates on not-found.
- An error observed after the caller's own context was cancelled or expired is the caller's, not the cluster's: it is returned as-is, records no `IncReadError` or `RecordFailure`, and never triggers failover or the FallbackRead probe. A driver-side timeout while the caller's context is still live is a cluster error like any other.
- FallbackRead does not read a draining alternative: drain is the operator's "do not read here" signal, so the probe returns not-found without asking. `helix.WithFallbackReadOnDrainingCluster(true)` restores the old behaviour for `Scan` and `MapScan` when a draining cluster is known to hold current data.
- The fallback attempt reuses the same statement, bound values, and query options on the alternative cluster.
- Both attempts share the caller's context and deadline. FallbackRead does not create a fresh timeout for the second read. `helix.WithClusterReadTimeout(d)` gives each attempt its own deadline of `d` within that shared budget, so an attempt that stalls on a reachable cluster leaves the rest of the budget for the other. The deadline is not a hard cap: an attempt whose driver is re-establishing the connection returns on the driver's own request timeout instead, because cancelling the attempt does not interrupt that path (see the option's Godoc).

## Slice Methods

> For general slice-method usage, MaxRows configuration, `SliceScanAs[T]`, and performance notes, see the [Slice Read Guide](slice-read.md). This section covers only the FallbackRead-specific behaviors.

FallbackRead works with all four bounded multi-row read methods — `SliceMap`, `SliceMapContext`, `SliceScan`, and `SliceScanContext` — with two behavioral differences from `Scan`/`MapScan`:

**Empty-result shape.** When both clusters return zero rows, slice methods return a clean empty rather than `ErrNotFound`:

| Method | Both-empty result |
|--------|-------------------|
| `Scan` / `MapScan` | `ErrNotFound` |
| `SliceMap` / `SliceMapContext` | `(nil, nil)` |
| `SliceScan` / `SliceScanContext` | `(0, nil)` |

**Drain-aware skip on alt.** When the alternative cluster is currently draining, every method skips it and returns not-found. `Scan`/`MapScan` can be told to read it anyway with `helix.WithFallbackReadOnDrainingCluster(true)`; slice methods never do, because a draining cluster cannot provide a consistent paged result and falling back would risk returning a partial page from the wrong origin.

### MaxRows and overflow

`MaxRows` (or the client-wide `helix.WithDefaultMaxRows`) caps the number of rows admitted by slice methods. When the (N+1)th row is read, the method aborts with `ErrRowLimitExceeded` and discards the partial accumulator. FallbackRead does not retry on `ErrRowLimitExceeded` — the limit was hit on the primary, which successfully returned data.

```go
rows, err := client.Query("SELECT * FROM users WHERE org = ?", orgID).
    FallbackRead().
    MaxRows(10_000).
    SliceMapContext(ctx)
if helix.IsRowLimitExceeded(err) {
    // Primary returned > 10,000 rows — partition too large for one call.
    // Paginate or narrow the query.
}
```

### When to use which read method

| Scenario | Method | Why |
|----------|--------|-----|
| Single-row lookup | `Scan` / `MapScan` | Simple; `ErrNotFound` when absent |
| Single-row lookup where a stale row is recognisable | `ScanVerified` | The callback rejects the stale row and the other cluster is read |
| Bounded multi-row, fallback wanted | `SliceMap` / `SliceScan` | Collects all rows; FallbackRead recovers missing partitions |
| Strongly-typed slice | `SliceScanAs[T]` | Generic wrapper over `SliceScan`; all options apply transparently |
| Streaming or unbounded | `Iter` | No FallbackRead; use when missing rows are tolerable |

### Not-found on slice methods

`errors.Is(err, helix.ErrNotFound)` will never return `true` for slice methods. An empty result is `(nil, nil)` / `(0, nil)`, not an error. Check for an empty slice or zero row count instead:

```go
rows, err := client.Query("SELECT * FROM orders WHERE user = ?", userID).
    FallbackRead().SliceMapContext(ctx)
if err != nil {
    return nil, fmt.Errorf("read failed: %w", err)
}
if len(rows) == 0 {
    return nil, ErrOrderNotFound  // no rows on either cluster
}
```

## Activation Levels

FallbackRead can be activated at three levels, with strict precedence: per-query > context > client default.

### Per-Query (most granular)

```go
// Critical: check both clusters
var user User
err := client.Query("SELECT * FROM users WHERE id = ?", userID).
    FallbackRead().Scan(&user.Name, &user.Email)

// Bulk: no fallback, accept eventual consistency
iter := client.Query("SELECT * FROM events WHERE ts > ?", since).Iter()
```

### Per-Context (request-scoped)

```go
// Enable FallbackRead for all queries in this request handler
ctx := helix.WithFallbackRead(r.Context())

// Both queries below use FallbackRead
err := client.Query("SELECT ...").ScanContext(ctx, &dest)
err = client.Query("SELECT ...").MapScanContext(ctx, result)
```

### Per-Client (global default)

```go
// All queries on this client use FallbackRead by default
criticalClient, _ := helix.NewCQLClient(sessionA, sessionB,
    helix.WithDefaultFallbackRead(true),
)

// Bulk data uses a separate client without FallbackRead
bulkClient, _ := helix.NewCQLClient(sessionA, sessionB)
```

## Availability Semantics

Helix is an AP system. FallbackRead favors availability over strict consistency:

| Scenario | Primary | Alternative | Result | Health impact |
|----------|---------|-------------|--------|---------------|
| Both have data | success | not tried | return data | OnSuccess(primary) |
| Primary missing, alt has data | not-found | success | return data + divergence metric | OnSuccess(alt), IncReadDivergence(primary) |
| Both missing | not-found | not-found | ErrNotFound | none |
| Primary missing, alt down | not-found | error | **ErrNotFoundUnconfirmed** | IncReadError(alt), RecordFailure(alt) |
| Primary missing, alt rejects the statement | not-found | error (rejected) | **ErrNotFoundUnconfirmed** | IncReadError(alt) only — no RecordFailure |
| Primary down, alt missing | error | not-found | **ErrNotFoundUnconfirmed** | IncReadError(primary), RecordFailure(primary) |
| Caller's context ended | any | context error | the context error | none |
| Primary down, alt has data | error | success | return data via normal failover | IncReadError(primary), RecordFailure(primary), OnSuccess(alt) |
| Both have real failures | error | error | DualClusterError | failure recorded on both |

The bold rows are the AP availability guarantee:
**a healthy cluster's "not found" is always returned to the caller**, even when the other cluster is unreachable or rejects the statement.
The alternative — returning a cluster error — would make every read for genuinely nonexistent rows fail during single-cluster outages.
FallbackRead must not decrease availability compared to not using it.

In the bold rows the error is `helix.ErrNotFoundUnconfirmed`.
It wraps `ErrNotFound`, so `helix.IsNotFound(err)` is still true,
and it tells the caller that only one cluster answered: the row may exist on the other.
The same error is returned when the alternative is not asked because an open circuit breaker vetoes it (`WithRouteVeto(true)`).

It is not returned when Helix did not mean to ask the other cluster:
a read without FallbackRead, a draining alternative, or one an `AllowedClusters` override excludes.
Those return a plain `ErrNotFound`.
Slice methods return an empty result with a nil error, so they cannot carry it.

> Health recording is unaffected by the return value:
> `IncReadError` still fires on the cluster that actually failed,
> and `RecordFailure` fires alongside it unless that failure was a rejected statement
> — the coordinator answered, so only the metric applies.
> Operators see the degradation in dashboards; callers see a usable response.

## Divergence Metric

When FallbackRead finds data on the alternative cluster that the primary was missing, `IncReadDivergence` is emitted with the stale cluster's label. This metric directly correlates with replay lag:

```
helix_read_divergence_total{cluster="us_east"} 42
```

A rising divergence count on a specific cluster means replay is falling behind for that cluster. Alert on the rate of change, not the absolute value.

## Error Handling

Use `helix.IsNotFound()` to check for not-found results:

```go
err := client.Query("SELECT * FROM users WHERE id = ?", userID).
    FallbackRead().Scan(&name)

if helix.IsNotFound(err) {
    // Row absent on all reachable clusters (see Availability Semantics
    // for behavior when one cluster is unreachable)
    return nil, ErrUserNotFound
}
if err != nil {
    // Both clusters had real failures — DualClusterError
    return nil, fmt.Errorf("read failed: %w", err)
}
```

A caller for which a missing row and a row it could not read are different outcomes
checks for the unconfirmed case first:

```go
if errors.Is(err, helix.ErrNotFoundUnconfirmed) {
    // Only one cluster answered; the row may exist on the other. Retry later.
    return nil, ErrTryAgain
}
```

**Important:** Always use `helix.IsNotFound(err)` or `errors.Is(err, helix.ErrNotFound)` — not `errors.Is(err, gocql.ErrNotFound)`. The adapter layer maps driver-specific errors to `types.ErrNotFound` at the boundary.

With FallbackRead, a non-nil, non-NotFound error means **both clusters had real failures** (a `DualClusterError`). This only happens when neither cluster could respond at all.

## Single-Cluster Mode

When `sessionB` is nil (single-cluster mode), FallbackRead is a safe no-op. There is no alternative cluster to try, so the primary's result is returned directly. You can safely enable `WithDefaultFallbackRead(true)` on a single-cluster client — it won't panic or change behavior. This allows code to be written once and work in both single-cluster (development) and dual-cluster (production) deployments without conditional logic.

## Performance & Latency Overhead

FallbackRead is **sequential, not parallel**. It issues the query to the primary cluster first. Only if the primary cluster responds with `ErrNotFound` will it issue a second query to the alternative cluster.

* **Latency Overhead**: Successful reads (data found on the primary) incur zero extra latency. Queries for definitively missing rows (e.g., queries for a non-existent UUID) will incur the latency of *two* sequential database round-trips.
* **Cluster Load**: FallbackRead does not double your base read load. However, the throughput cost for queries that yield zero rows will double since both clusters must confirm the row is absent.
* **Timeout Budgeting**: The fallback attempt runs under the same context deadline as the first attempt. If your timeout budget is very tight, the second read may have little or no time left to complete. Set `helix.WithClusterReadTimeout(d)` to bound what the first attempt normally consumes, and give the caller a deadline of at least `2*d` so both attempts can have their full allowance. An attempt whose driver has to reconnect returns on the driver's request timeout `r` instead of on `d`, so a caller that must survive that case needs roughly `r + d` — the second attempt still needs its own `d` after the first has spent `r`.

## Missing Data vs. Stale Data

FallbackRead specifically resolves **missing rows** (where the primary cluster has no record of the row, but the alternative cluster does). **It does not resolve stale data.**

If the primary cluster has an older version of the row (e.g., `status = 'pending'`) while the alternative cluster has the updated version (`status = 'completed'`), FallbackRead will **not** activate. Because the primary cluster successfully returned a row (no `ErrNotFound` was generated), Helix returns that row immediately and short-circuits. FallbackRead won't compare timestamps across clusters; it strictly activates when zero rows are returned.

When the caller can tell a stale row from its contents, use [`ScanVerified`](#scanverified-caller-verified-rows) instead.

FallbackRead also does **not** repair the stale or missing cluster on read. A fallback hit emits a divergence metric, but convergence still depends on the replay system.

### Partial-replication blind spot

For slice methods, FallbackRead only recovers the **entire-partition-missing** case: the primary returned zero rows and the alternative has the full partition. It does not recover row-level partial state. If the primary has *some* rows for a partition (e.g., 40 out of 50) and the alternative has the complete set, the primary's partial result is returned — FallbackRead does not activate because the primary's result was non-empty.

If row-level completeness is critical, the replay system must converge the clusters before the read rather than relying on FallbackRead to compensate at read time.

The same holds for `Iter`, with or without FallbackRead, and no multi-row read has a counterpart to `ScanVerified`:
a lagging cluster returns the rows it has, and nothing marks the result as partial.

## ScanVerified: Caller-Verified Rows

`Query.ScanVerified(accept)` covers the stale-row case for a single-row read.
The caller supplies a callback that scans the row a cluster returned and reports whether it is acceptable.
When the callback rejects the row, or the selected cluster has no row, Helix reads the other cluster once.

```go
var endedAt int64
err := client.Query("SELECT ended_at FROM runs WHERE id = ?", id).
    ScanVerifiedContext(ctx, func(r helix.RowScanner) bool {
        var v int64
        if r.Scan(&v) != nil || v == 0 {
            return false // stale: read the other cluster
        }
        endedAt = v
        return true
    })
if errors.Is(err, helix.ErrReadRejected) {
    // Neither cluster has the finished run yet; retry later.
}
```

Use it only where a correct row can never fail the callback.
A callback that rejects rows which are correct on both clusters doubles every such read and ends each one in `ErrReadRejected`.

| Selected cluster | Other cluster | Result |
|------------------|---------------|--------|
| row accepted | not read | `nil` |
| row rejected | row accepted | `nil` + divergence metric |
| row rejected | row rejected | `ErrReadRejected` |
| row rejected | not found, error, or not read† | `ErrReadRejected` |
| not found | row accepted | `nil` + divergence metric |
| not found | row rejected | `ErrReadRejected` |
| not found | not found | `ErrNotFound` |
| not found | error, or vetoed by an open circuit breaker | `ErrNotFoundUnconfirmed` |
| not found | not read: draining or excluded† | `ErrNotFound` |
| error | row accepted (failover) | `nil` |
| error | row rejected (failover) | `ErrReadRejected` |
| error | not found (failover) | `ErrNotFoundUnconfirmed` |

† The other cluster is not read while it is draining (unless `WithFallbackReadOnDrainingCluster(true)`),
vetoed by an open circuit breaker under `WithRouteVeto(true)`, or excluded by an `AllowedClusters` override.
Only the vetoed case makes a not-found unconfirmed: draining and exclusion are an operator's instruction, not a fault.

**Key behaviors:**

- `ScanVerified` includes the not-found probe; `FallbackRead()` does not need to be set.
- Helix keeps nothing from a row.
  The callback scans into variables of its own and stores what the caller wants:
  an accepted row and, if it is of use, a rejected one.
- A rejection is the caller's verdict, not a cluster fault.
  The cluster that returned the row is credited with a successful read,
  and nothing reaches `IncReadError`, `RecordFailure`, or failover.
- A failed `RowScanner.Scan` is the read's error, whatever the callback returns.
- The callback runs at most twice, on the calling goroutine, and there is never a third read.
- The callback runs inside the read it judges,
  so its time counts toward that read's latency and `WithClusterReadTimeout`.
  Keep it cheap.
- A caller whose context has ended before the second read gets that context's error, and the other cluster is not read.
- Both reads share the caller's deadline.
  Set `helix.WithClusterReadTimeout(d)` so the second read has a budget left.
- A single-cluster client, and a read carrying a `PageState`, have no other cluster to read.
  The callback judges the one row, and a rejection returns `ErrReadRejected` at once.
- Like FallbackRead, it does not repair the stale cluster; convergence still depends on replay.

## Best Practices

1. **Separate clients for different data tiers.** Create one client with `WithDefaultFallbackRead(true)` for critical data (user profiles, orders, sessions) and another without it for bulk data (events, metrics, logs). This is cleaner than per-query opt-in when entire services operate on one data tier.

2. **Monitor `read_divergence_total`.** A sustained rate above zero means replay is lagging. Investigate the replay queue depth and worker throughput for the stale cluster.

3. **FallbackRead does not replace the replay system.** FallbackRead is a read-time safety net; replay is the write-time convergence mechanism. Without replay, FallbackRead may recover reads temporarily but the clusters will not converge.

4. **Do not use FallbackRead with `Iter`.** Iterators return a streaming cursor where "no rows" is an empty iteration with nil error — there is no not-found signal to trigger a fallback. For bounded multi-row queries where completeness matters, use `SliceMap` or `SliceScan` instead — they collect all rows (up to MaxRows) into memory and participate in FallbackRead.

5. **Understand the partial-outage trade-off.** When one cluster is down and the other says not-found, FallbackRead returns `ErrNotFound` to preserve availability. In the common case the row genuinely doesn't exist. In the rare case where the row exists only on the unreachable cluster, this is a false negative. If this is unacceptable for your use case, check `errors.Is(err, helix.ErrNotFoundUnconfirmed)` and retry with backoff — the down cluster may recover between attempts.

6. **Use context-level activation for request-scoped critical reads.** When a single request handler needs FallbackRead for some queries but not others, `helix.WithFallbackRead(ctx)` is more readable than per-query chaining.

7. **Budget for two round-trips when you set deadlines.** If you want FallbackRead to be effective under load, size your read timeout for a normal read plus one extra sequential fallback attempt.
