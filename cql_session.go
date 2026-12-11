package helix

import "context"

// CQLSession mirrors gocql.Session and provides a drop-in replacement interface.
//
// This interface abstracts over different gocql versions (v1 and v2) and allows
// Helix to perform dual-cluster operations transparently.
type CQLSession interface {
	// Query creates a new Query instance for the given statement.
	//
	// The method called on the returned Query determines the strategy:
	//   - Exec/ExecContext: Triggers Write Strategy (Dual Write)
	//   - Scan/Iter/MapScan: Triggers Read Strategy (Sticky Read)
	//
	// Parameters:
	//   - stmt: CQL statement with ? placeholders
	//   - values: Values to bind to placeholders
	//
	// Returns:
	//   - Query: A query builder for further configuration
	Query(stmt string, values ...any) Query

	// Batch creates a new Batch instance for grouping multiple mutations.
	//
	// All statements in a batch are executed atomically against both clusters
	// using the Write Strategy.
	//
	// Parameters:
	//   - kind: Type of batch (Logged, Unlogged, or Counter)
	//
	// Returns:
	//   - Batch: A batch builder for adding statements
	Batch(kind BatchType) Batch

	// Close terminates connections to both clusters.
	//
	// After Close is called, the session cannot be reused. Implementations
	// must be idempotent: a second Close on an already-closed session must
	// not panic and must not block indefinitely. [CQLClient] satisfies this
	// contract; alternative implementations (mocks, decorators) must do the
	// same.
	Close()
}

// Query mirrors gocql.Query and provides chainable configuration.
//
// The method called to execute the query determines whether it's a read or write:
//   - Exec/ExecContext → Write Strategy (Dual Write)
//   - Scan/Iter/MapScan → Read Strategy (Sticky Read)
//
// # Context Usage
//
// Pass context directly to the *Context method variants:
//
//	err := query.ExecContext(ctx)
//	err = query.ScanContext(ctx, &dest)
//	iter := query.IterContext(ctx)
type Query interface {
	// Consistency sets the consistency level for the query.
	//
	// Parameters:
	//   - c: Consistency level
	//
	// Returns:
	//   - Query: The same query for chaining
	Consistency(c Consistency) Query

	// PageSize sets the number of rows to fetch per page.
	//
	// Parameters:
	//   - n: Number of rows per page
	//
	// Returns:
	//   - Query: The same query for chaining
	PageSize(n int) Query

	// PageState sets the pagination state for resuming iteration.
	//
	// A token from [Iter.PageState] names the cluster that issued it, and
	// the resumed read is sent to that cluster regardless of the read
	// strategy or drain state; an AllowedClusters override that excludes
	// that cluster fails the read with [types.ErrNoValidClusters]. A token
	// produced by a driver directly resumes on whatever cluster the
	// strategy selects, without drain-aware re-selection.
	//
	// Parameters:
	//   - state: Opaque pagination token from a previous Iter.PageState()
	//
	// Returns:
	//   - Query: The same query for chaining
	PageState(state []byte) Query

	// WithTimestamp sets a specific timestamp for the write operation.
	//
	// This is critical for idempotency in dual-write scenarios.
	// If not set, the client's TimestampProvider is used. A zero timestamp
	// is rejected with [types.ErrInvalidTimestamp] when the write executes,
	// because the drivers would replace it with the current time and a
	// replayed write could then overwrite newer data.
	//
	// Parameters:
	//   - ts: Timestamp in microseconds since Unix epoch, non-zero
	//
	// Returns:
	//   - Query: The same query for chaining
	WithTimestamp(ts int64) Query

	// WithPriority sets the replay priority level for this write operation.
	//
	// Priority affects replay processing order when a write fails on one cluster.
	// High priority writes are processed before low priority writes.
	// If not set, defaults to PriorityHigh.
	//
	// Parameters:
	//   - p: Priority level (PriorityHigh or PriorityLow)
	//
	// Returns:
	//   - Query: The same query for chaining
	WithPriority(p PriorityLevel) Query

	// SerialConsistency sets the consistency level for the serial phase of CAS operations.
	//
	// This only applies to conditional updates (INSERT/UPDATE with IF clause).
	// Valid values are Serial or LocalSerial.
	//
	// Parameters:
	//   - c: Serial consistency level (Serial or LocalSerial)
	//
	// Returns:
	//   - Query: The same query for chaining
	SerialConsistency(c Consistency) Query

	// Mirror marks this write to be asynchronously mirrored to the helix
	// mirror destination configured via [WithMirror], or published through
	// [WithMirrorPublisher].
	//
	// Mirroring is fire-and-forget: the mirror write is dispatched on a
	// background worker pool exactly when the primary Exec returns nil.
	// Normally that means at least one current-pair cluster acknowledged
	// the write; with [AckOnReplayAdmission] it also covers a write no
	// cluster acknowledged that was admitted to replay or is still running
	// in the background. A [Query.NonIdempotent] write acknowledged by one
	// cluster returns a [*types.PartialWriteError] and is not mirrored.
	// Errors on the mirror leg are never surfaced to the caller. Captures
	// are dropped silently (with metrics and a log entry) when the mirror
	// queue is full or the engine is disabled.
	//
	// Mirror has no effect on read or CAS operations and no effect when
	// neither mirror mode was configured. The write timestamp resolved when
	// Exec began is preserved on the mirror exec, so server-side WRITETIME,
	// LWW, and tombstone semantics match the primary cluster; USING TTL
	// does not, because the server counts expiry from the time it applies
	// the mirrored write (see docs/mirror.md).
	//
	// Returns:
	//   - Query: The same query for chaining
	Mirror() Query

	// Strict marks the statement for strong-consistency dual-write semantics.
	//
	// On partial failure (one cluster fails, times out, is degraded, or is
	// draining), Strict returns [*types.PartialWriteError] instead of silently
	// enqueueing for replay. On [policy.AdaptiveDualWrite], Strict fast-fails to
	// degraded clusters rather than fire-and-forgetting; the recovery probe
	// continues running in the background so degraded clusters still self-heal.
	// Pair with [Query.FallbackRead] on reads when the row may be absent on one cluster.
	//
	// What Strict guarantees: no Helix-side replay; no fire-and-forget;
	// explicit partial-failure surface to the caller.
	//
	// What Strict does NOT guarantee: atomic dual-cluster writes,
	// exactly-once delivery, or divergence detection. A [*types.PartialWriteError]
	// means the unacknowledged cluster did not respond OK before the deadline;
	// the mutation MAY have applied. Caller retries on PartialWriteError can
	// still double-apply non-idempotent ops.
	//
	// Use only for writes whose replay is unsafe (counters, list/set append,
	// tombstone-race-sensitive flows). Normal column overwrites are already
	// replay-safe via timestamps; using Strict() for those is unnecessary.
	//
	// Strict and Mirror are mutually exclusive: combining them returns
	// [types.ErrStrictMirrorUnsupported] before any write is attempted.
	//
	// In single-cluster mode or CAS operations, Strict is a documented no-op.
	//
	// Returns:
	//   - Query: The same query for chaining
	Strict() Query

	// NonIdempotent marks the statement as unsafe to apply twice, such as a
	// counter update or a collection append, and excludes it from replay.
	//
	// The write is executed synchronously on both clusters, never
	// dispatched fire-and-forget, and never enqueued for replay: replaying
	// a statement the cluster may already have applied would apply it
	// again. A partial failure surfaces as [*types.PartialWriteError] and a
	// total failure as [*types.DualClusterError], exactly like [Query.Strict].
	// Unlike Strict, NonIdempotent may be combined with [Query.Mirror]: the
	// marker travels with the mirror payload, so the destination executes
	// the statement on the same strict path, never replaying it within
	// its own pair. Mirror delivery itself may still be retried after an
	// ambiguous failure (see docs/mirror.md).
	//
	// Batches created with [types.CounterBatch] are non-idempotent
	// automatically.
	//
	// Returns:
	//   - Query: The same query for chaining
	NonIdempotent() Query

	// FallbackRead enables best-effort read from both clusters for this query.
	//
	// When the selected cluster returns not-found (zero rows), Helix silently
	// tries the other cluster before returning not-found to the caller.
	//
	// This is a best-effort check, not a guaranteed dual-cluster read.
	// If the alternative cluster is unreachable (timeout, connection refused,
	// etc.), FallbackRead returns [ErrNotFound] from the healthy primary
	// cluster — it does NOT propagate the alternative's network error to the
	// caller. Health metrics ([MetricsCollector.IncReadError]) and failure
	// tracking ([FailoverPolicy.RecordFailure]) are still recorded on the
	// unreachable cluster, but the caller sees only a clean not-found result.
	// This preserves availability: without this behavior, enabling FallbackRead
	// would cause reads to fail during single-cluster outages for rows that
	// genuinely do not exist.
	//
	// That not-found is [ErrNotFoundUnconfirmed], which wraps [ErrNotFound]:
	// only one cluster answered, and the row may exist on the other.
	// The same error is returned when the alternative is not asked because
	// an open circuit breaker vetoes it,
	// and when a read fails over from a failed cluster to one that has no row.
	// A draining alternative, or one an AllowedClusters override excludes,
	// is not asked on the operator's instruction,
	// and the not-found is then a plain [ErrNotFound].
	//
	// Not-found results are never recorded as cluster health failures regardless
	// of whether FallbackRead is set. FallbackRead only controls whether
	// a second cluster is attempted after a not-found.
	//
	// FallbackRead applies to Scan, ScanContext, MapScan, MapScanContext, SliceMap,
	// SliceMapContext, SliceScan, and SliceScanContext. It has no effect on Iter,
	// Exec, or CAS operations. Iter returns a streaming cursor where "no rows" is
	// an empty iteration with nil error — there is no not-found signal to trigger
	// a fallback.
	//
	// Circuit-breaker note: a cluster that consistently lags behind (replay
	// backlog) will produce many not-found results that are silently recovered
	// via FallbackRead. Not-found is not treated as a health failure, so the
	// lagging cluster will NOT trip a [CircuitBreaker] or [LatencyCircuitBreaker]
	// through FallbackRead reads alone. Monitor [MetricsCollector.IncReadDivergence]
	// to detect persistent replay lag and alert before it becomes a write-path issue.
	//
	// Returns:
	//   - Query: The same query for chaining
	FallbackRead() Query

	// Exec executes a write query using the Write Strategy.
	//
	// This triggers concurrent dual-write to both clusters.
	// Returns nil if at least one cluster acknowledges the write (partial
	// writes are handled via the Replayer). A write no cluster acknowledged
	// synchronously returns [types.NoSynchronousAckError] unless the client
	// runs with [AckOnReplayAdmission]; both clusters failing returns
	// [types.DualClusterError], which is not replayed and does not prove
	// the write was not applied.
	//
	// A nil result does not say that both clusters hold the write.
	// The other cluster's leg may have failed and been enqueued for replay,
	// or may still be running in the background under AdaptiveDualWrite.
	// A background leg is enqueued only once it fails,
	// so a process that exits first leaves no replay record for it.
	// With no [Replayer] configured, or with its queue full, a failed leg is dropped
	// and the write stays on one cluster until it is written again.
	// A dropped leg is reported through [WithOnReplayDropped] and
	// [types.EventReplayDropped], never through the returned error.
	//
	// The contents of byte-slice arguments are copied before the write is
	// dispatched, so a buffer may be reused as soon as this call returns even
	// while a cluster leg is still in flight.
	// Arguments of any other type are passed by value and must not be mutated
	// after this call is made.
	//
	// Returns:
	//   - error: nil when at least one cluster acknowledged the write
	Exec() error

	// ExecContext executes a write query with the given context.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//
	// Returns:
	//   - error: nil when at least one cluster acknowledged the write; see [Query.Exec]
	ExecContext(ctx context.Context) error

	// Scan executes a read query and scans a single row into dest.
	//
	// This triggers the Read Strategy (Sticky Read with failover).
	//
	// Parameters:
	//   - dest: Pointers to variables to receive column values
	//
	// Returns:
	//   - error: nil on success, error if read fails on all clusters
	Scan(dest ...any) error

	// ScanContext executes a read query with context.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - dest: Pointers to variables to receive column values
	//
	// Returns:
	//   - error: nil on success, error if read fails
	ScanContext(ctx context.Context, dest ...any) error

	// ScanVerified reads a single row, lets the caller judge it,
	// and reads the other cluster when the row is rejected.
	//
	// It is for a caller that can tell a stale row from its contents:
	// after a dual write that reached only one cluster,
	// the other serves the older row until replay catches up.
	//
	// accept receives the row a cluster returned as a [RowScanner],
	// scans it into its own variables, and reports whether it is acceptable.
	// When it returns false, or the selected cluster has no row,
	// Helix reads the other cluster once and calls accept with that row.
	// A row accepted there ends the read with a nil error and is counted on
	// [MetricsCollector.IncReadDivergence] for the cluster that was behind.
	// accept also judges a row obtained by failing over from a cluster error.
	//
	// When no accepted row is obtained the read returns [ErrReadRejected].
	// That covers a second row accept rejected as well,
	// and a second read that found nothing, failed,
	// or was not made because that cluster is draining,
	// vetoed by an open circuit breaker, or excluded by an override.
	// When the selected cluster has no row and the other yields none either,
	// the read returns [ErrNotFound].
	// It is [ErrNotFoundUnconfirmed], which wraps ErrNotFound,
	// when that second read failed or an open circuit breaker vetoed it,
	// and when the selected cluster failed and the one failed over to has no row.
	// A caller whose context ended before the second read gets that
	// context's error, and the other cluster is not read.
	//
	// Helix keeps nothing from a row: accept stores what the caller wants,
	// an accepted row and, if it is of use, a rejected one.
	// Use what accept stored as the result only when the read returns nil.
	// accept is called at most twice, on the calling goroutine,
	// and each call must scan into variables of its own.
	// The RowScanner is valid only for the duration of that call.
	//
	// A rejection is the caller's verdict, not a cluster fault:
	// the cluster that returned the row is credited with a successful read,
	// and a rejection never triggers failover.
	// A failed [RowScanner.Scan] is the read's error, whatever accept returns.
	// accept runs inside the read it judges, so its time counts toward that
	// read's latency and [WithClusterReadTimeout]; keep it cheap.
	// Both reads share the caller's deadline,
	// so set [WithClusterReadTimeout] to leave the second one a budget.
	//
	// A single-cluster client, and a read that carries a PageState,
	// have no other cluster to read: accept judges the one row,
	// and a rejection returns [ErrReadRejected] at once.
	//
	// Parameters:
	//   - accept: Scans the row and reports whether it is acceptable; must not be nil
	//
	// Returns:
	//   - error: nil when accept accepted a row; [ErrReadRejected],
	//     [ErrNotFound], or the read's error otherwise
	//
	// Example:
	//
	//	var endedAt int64
	//	err := client.Query("SELECT ended_at FROM runs WHERE id = ?", id).
	//	    ScanVerified(func(r helix.RowScanner) bool {
	//	        var v int64
	//	        if r.Scan(&v) != nil || v == 0 {
	//	            return false
	//	        }
	//	        endedAt = v
	//	        return true
	//	    })
	//	if errors.Is(err, helix.ErrReadRejected) {
	//	    // Neither cluster has the finished run yet; retry later.
	//	}
	ScanVerified(accept func(r RowScanner) bool) error

	// ScanVerifiedContext is [Query.ScanVerified] with a context.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout, shared by both reads
	//   - accept: Scans the row and reports whether it is acceptable; must not be nil
	//
	// Returns:
	//   - error: nil when accept accepted a row; [ErrReadRejected],
	//     [ErrNotFound], or the read's error otherwise
	ScanVerifiedContext(ctx context.Context, accept func(r RowScanner) bool) error

	// Iter returns an iterator for reading multiple rows.
	//
	// This triggers the Read Strategy.
	// The iterator reads from the selected cluster based on sticky routing
	// and failover; see IterContext for what "failover" covers.
	//
	// Returns:
	//   - Iter: Iterator for scanning rows
	Iter() Iter

	// IterContext returns an iterator with the given context.
	//
	// There is no failover mid-stream: once the iterator is handed over, a
	// cluster error reaches the caller and is reported at Close rather than
	// retried on the other cluster.
	// The first page is the exception, and only for a dual-cluster client
	// that sets [WithClusterReadTimeout]: the page fetched before this call
	// returns is a read leg bounded by that timeout, counted against its
	// cluster, and eligible for one attempt on the alternative.
	// A query carrying a PageState stays on the cluster that issued it
	// whatever happens to its first page.
	//
	// Always end the read: Close reports its outcome and releases the
	// iterator's resources, and a Scanner consumer's Scanner().Err() does
	// the same. A Scanner loop under a deferred Close reports once.
	// An iterator that is simply abandoned reports nothing and leaks the
	// driver's iterator, as it always has.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//
	// Returns:
	//   - Iter: Iterator for scanning rows
	IterContext(ctx context.Context) Iter

	// MapScan executes a read and scans a single row into the map.
	//
	// Parameters:
	//   - m: Map to receive column name → value pairs
	//
	// Returns:
	//   - error: nil on success, error if read fails
	MapScan(m map[string]any) error

	// MapScanContext executes a read with context and scans a single row into the map.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - m: Map to receive column name → value pairs
	//
	// Returns:
	//   - error: nil on success, error if read fails
	MapScanContext(ctx context.Context, m map[string]any) error

	// ScanCAS executes a lightweight transaction (INSERT/UPDATE with IF clause).
	//
	// If the transaction fails because conditions weren't met, the previous
	// values are stored in dest.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - dest: Pointers to variables to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - err: error if the operation failed
	ScanCAS(dest ...any) (applied bool, err error)

	// ScanCASContext executes a lightweight transaction with context.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - dest: Pointers to variables to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - err: error if the operation failed
	ScanCASContext(ctx context.Context, dest ...any) (applied bool, err error)

	// MapScanCAS executes a lightweight transaction and returns previous values as a map.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - dest: Map to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - err: error if the operation failed
	MapScanCAS(dest map[string]any) (applied bool, err error)

	// MapScanCASContext executes a lightweight transaction with context.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - dest: Map to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - err: error if the operation failed
	MapScanCASContext(ctx context.Context, dest map[string]any) (applied bool, err error)

	// MaxRows caps the number of rows admitted by [Query.SliceMap],
	// [Query.SliceMapContext], [Query.SliceScan], and [Query.SliceScanContext].
	//
	// The (N+1)th row aborts the read with [ErrRowLimitExceeded]. The bound
	// applies independently per cluster: if both clusters yield more than
	// N rows, both reads abort with the same sentinel.
	//
	// Passing 0 clears the per-query override. A negative value is
	// programmer error; see the implementation for the panic boundary
	// introduced alongside Config.DefaultMaxRows.
	//
	// MaxRows has no effect on [Query.Scan], [Query.MapScan], [Query.Iter],
	// or CAS methods.
	//
	// Returns:
	//   - Query: The same query for chaining
	MaxRows(n int) Query

	// SliceMap drains the query into a slice of column-name → value maps.
	//
	// Semantics match Iter().SliceMap() except:
	//   - Bounded by [Query.MaxRows] / Config.DefaultMaxRows. Exceeding the
	//     bound returns (nil, [ErrRowLimitExceeded]) and discards the
	//     partially materialized buffer.
	//   - When [Query.FallbackRead] is enabled and the selected cluster
	//     returns zero rows, Helix silently retries the drain on the
	//     alternative cluster (best-effort; the alternative is skipped if
	//     draining). Empty result on the alternative is returned as
	//     (nil, nil).
	//
	// The full result set is materialized in memory. Use [Query.Iter] for
	// unbounded or large result sets.
	//
	// Returns:
	//   - []map[string]any: All rows up to the configured cap; nil on empty or error
	//   - error: nil on success, [ErrRowLimitExceeded] on overflow, or a
	//     cluster error
	SliceMap() ([]map[string]any, error)

	// SliceMapContext is the context-aware variant of [Query.SliceMap].
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//
	// Returns:
	//   - []map[string]any: All rows up to the configured cap; nil on empty or error
	//   - error: nil on success, [ErrRowLimitExceeded] on overflow, ctx error
	//     on cancellation, or a cluster error
	SliceMapContext(ctx context.Context) ([]map[string]any, error)

	// SliceScan drains the query and invokes scanFn once per row.
	//
	// scanFn receives a [RowScanner] positioned at the current row; the
	// caller uses RowScanner.Scan(dest...) to copy column values via the
	// driver's destination-driven unmarshalling path, and
	// RowScanner.Columns() to map them by column name instead of by
	// position.
	// Returning a non-nil error from scanFn aborts iteration and
	// propagates the error.
	// The RowScanner is valid only for the duration of the callback — do
	// not retain it after scanFn returns.
	//
	// If scanFn is nil, SliceScan returns an error before any cluster
	// contact — neither the primary nor the alternative cluster is queried.
	//
	// SliceScan does NOT participate in standard executeRead failover for
	// selected-cluster errors. Any error from the selected cluster is
	// returned to the caller with the number of completed scanFn
	// invocations; the caller is expected to retry with a fresh
	// accumulator. The conservative all-error rule prevents post-callback
	// silent corruption: re-running on the alternative would invoke scanFn
	// a second time on rows already mutated into the caller's accumulator
	// from the failed primary. [Query.FallbackRead] empty-retry still
	// applies — a selected cluster that returns zero rows triggers a
	// single drain attempt on the alternative.
	//
	// Bounded by [Query.MaxRows] / Config.DefaultMaxRows. On overflow,
	// SliceScan returns (N, [ErrRowLimitExceeded]) where N is the number
	// of scanFn invocations that returned nil before the (N+1)th row was
	// detected. The caller's accumulator state on err != nil is undefined
	// per the failover contract above; rowCount is diagnostic-only.
	//
	// Parameters:
	//   - scanFn: Callback invoked once per row with a narrow RowScanner
	//
	// Returns:
	//   - rowCount: Number of successful scanFn invocations before return
	//   - err: nil on success, [ErrRowLimitExceeded] on overflow, the
	//     scanFn-returned error if non-nil, or a cluster error
	SliceScan(scanFn func(r RowScanner) error) (rowCount int, err error)

	// SliceScanContext is the context-aware variant of [Query.SliceScan].
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - scanFn: Callback invoked once per row with a narrow RowScanner
	//
	// Returns:
	//   - rowCount: Number of successful scanFn invocations before return
	//   - err: nil on success, [ErrRowLimitExceeded] on overflow, the
	//     scanFn-returned error if non-nil, ctx error on cancellation,
	//     or a cluster error
	SliceScanContext(ctx context.Context, scanFn func(r RowScanner) error) (rowCount int, err error)
}

// RowScanner is the narrow scan surface presented to a [Query.SliceScan]
// callback.
// It exposes reading only — [RowScanner.Scan] for the row's values and
// [RowScanner.Columns] for the result's column metadata — so a callback
// cannot accidentally advance or close the underlying iterator, both of
// which are owned by Helix's counted-drain loop.
//
// The pointer types passed to Scan follow the same destination-driven
// convention as [Query.Scan]: custom UnmarshalCQL, blob coercion, and any
// other driver unmarshalling rules apply unchanged.
// The RowScanner is valid only for the duration of a single scanFn
// invocation.
type RowScanner interface {
	// Scan reads the current row's columns into the destination pointers.
	//
	// Parameters:
	//   - dest: Pointers to variables to receive column values
	//
	// Returns:
	//   - error: Any error from the underlying driver scan
	Scan(dest ...any) error

	// Columns returns the column metadata of the result the drain is
	// reading, in the order Scan expects its destinations.
	//
	// It lets a callback map a row onto a struct by column name instead of
	// by position.
	// The metadata describes the query, not the row, so it is the same on
	// every invocation; the drain converts it once and hands back the same
	// slice each time.
	// Treat it as read-only — mutating it changes what later rows in the
	// same drain observe.
	//
	// Returns:
	//   - []ColumnInfo: One entry per selected column, empty if the driver
	//     reports none
	Columns() []ColumnInfo
}

// Batch mirrors gocql.Batch for grouping multiple mutations.
//
// All statements in a batch are executed atomically and use the Write Strategy.
type Batch interface {
	// Query adds a statement to the batch.
	//
	// Parameters:
	//   - stmt: CQL statement with ? placeholders
	//   - args: Values to bind to placeholders
	//
	// Returns:
	//   - Batch: The same batch for chaining
	Query(stmt string, args ...any) Batch

	// Consistency sets the consistency level for the batch.
	//
	// Parameters:
	//   - c: Consistency level
	//
	// Returns:
	//   - Batch: The same batch for chaining
	Consistency(c Consistency) Batch

	// WithTimestamp sets a specific timestamp for all statements in the batch.
	//
	// A zero timestamp is rejected with [types.ErrInvalidTimestamp] when the
	// batch executes; see [Query.WithTimestamp].
	//
	// Parameters:
	//   - ts: Timestamp in microseconds since Unix epoch, non-zero
	//
	// Returns:
	//   - Batch: The same batch for chaining
	WithTimestamp(ts int64) Batch

	// WithPriority sets the replay priority level for this batch operation.
	//
	// Priority affects replay processing order when a write fails on one cluster.
	// High priority writes are processed before low priority writes.
	// If not set, defaults to PriorityHigh.
	//
	// Parameters:
	//   - p: Priority level (PriorityHigh or PriorityLow)
	//
	// Returns:
	//   - Batch: The same batch for chaining
	WithPriority(p PriorityLevel) Batch

	// SerialConsistency sets the consistency level for the serial phase of CAS operations.
	//
	// This only applies to batch CAS operations.
	// Valid values are Serial or LocalSerial.
	//
	// Parameters:
	//   - c: Serial consistency level (Serial or LocalSerial)
	//
	// Returns:
	//   - Batch: The same batch for chaining
	SerialConsistency(c Consistency) Batch

	// Mirror marks this batch to be asynchronously mirrored to the helix
	// mirror destination configured via [WithMirror]. The whole batch is
	// mirrored atomically; mixed mirror/non-mirror statements within a
	// single batch are not supported.
	//
	// See [Query.Mirror] for full semantics.
	//
	// Returns:
	//   - Batch: The same batch for chaining
	Mirror() Batch

	// Strict marks the batch for strong-consistency dual-write semantics.
	//
	// See [Query.Strict] for full semantics and guarantees.
	//
	// Returns:
	//   - Batch: The same batch for chaining
	Strict() Batch

	// NonIdempotent marks the batch as unsafe to apply twice and excludes
	// it from replay. A [types.CounterBatch] is marked automatically.
	//
	// See [Query.NonIdempotent] for full semantics.
	//
	// Returns:
	//   - Batch: The same batch for chaining
	NonIdempotent() Batch

	// Size returns the number of statements in the batch.
	//
	// Returns:
	//   - int: Number of statements added to the batch
	Size() int

	// Exec executes the batch using the Write Strategy.
	//
	// This triggers concurrent dual-write to both clusters.
	//
	// Statement arguments follow the copy rules described on [Query.Exec]:
	// byte slices are copied before dispatch, everything else is passed by
	// value and must not be mutated after this call is made.
	//
	// Returns:
	//   - error: nil when at least one cluster acknowledged the write; see [Query.Exec]
	Exec() error

	// ExecContext executes the batch with the given context.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//
	// Returns:
	//   - error: nil when at least one cluster acknowledged the write; see [Query.Exec]
	ExecContext(ctx context.Context) error

	// IterContext executes the batch with context and returns an iterator.
	//
	// This is useful for accessing execution metadata like latency and attempts.
	// The iterator reads from the selected cluster based on sticky routing.
	//
	// Unlike [Query.IterContext], the first page here has no leg-timeout
	// exception: it always runs on ctx directly, even when the client sets
	// [WithClusterReadTimeout]. A frozen selected cluster can strand this
	// call for the caller's whole context budget with no failover attempt.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//
	// Returns:
	//   - Iter: Iterator for accessing batch execution results
	IterContext(ctx context.Context) Iter

	// ExecCAS executes a batch with lightweight transactions.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - dest: Pointers to variables to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - iter: Iterator for scanning additional CAS result rows
	//   - err: error if the operation failed
	ExecCAS(dest ...any) (applied bool, iter Iter, err error)

	// ExecCASContext executes a batch with lightweight transactions and context.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - dest: Pointers to variables to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - iter: Iterator for scanning additional CAS result rows
	//   - err: error if the operation failed
	ExecCASContext(ctx context.Context, dest ...any) (applied bool, iter Iter, err error)

	// MapExecCAS executes a batch with lightweight transactions and returns previous values as a map.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - dest: Map to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - iter: Iterator for scanning additional CAS result rows
	//   - err: error if the operation failed
	MapExecCAS(dest map[string]any) (applied bool, iter Iter, err error)

	// MapExecCASContext executes a batch with lightweight transactions, context, and map result.
	//
	// NOTE: CAS operations are executed on a single cluster and are NOT replicated.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout
	//   - dest: Map to receive previous values if not applied
	//
	// Returns:
	//   - applied: true if the CAS operation was applied
	//   - iter: Iterator for scanning additional CAS result rows
	//   - err: error if the operation failed
	MapExecCASContext(ctx context.Context, dest map[string]any) (applied bool, iter Iter, err error)
}

// ColumnInfo holds metadata about a column in query results.
type ColumnInfo struct {
	// Keyspace is the keyspace containing the table.
	Keyspace string

	// Table is the table name.
	Table string

	// Name is the column name.
	Name string

	// TypeInfo describes the CQL type (implementation-specific).
	TypeInfo any
}

// Scanner provides database/sql-style row scanning.
type Scanner interface {
	// Next advances to the next row, returning true if a row is available.
	Next() bool

	// Scan reads the current row into dest.
	Scan(dest ...any) error

	// Err returns any error from iteration and releases resources.
	//
	// It also ends the read: the outcome reaches the read strategy, the
	// failover policy and auto-refresh exactly as it does from
	// [Iter.Close], so a consumer that drains with a Scanner and never
	// calls Close still reports a failing cluster.
	//
	// Err is idempotent. Only the first call ends the read; later calls
	// return the same error without touching the driver's iterator.
	Err() error
}

// Iter mirrors gocql.Iter for iterating over query results.
type Iter interface {
	// Scan reads the next row into dest.
	//
	// Parameters:
	//   - dest: Pointers to variables to receive column values
	//
	// Returns:
	//   - bool: true if a row was read, false if no more rows
	Scan(dest ...any) bool

	// Close closes the iterator and returns any error.
	//
	// Returns:
	//   - error: Any error that occurred during iteration
	Close() error

	// MapScan reads the next row into the map.
	//
	// Parameters:
	//   - m: Map to receive column name → value pairs
	//
	// Returns:
	//   - bool: true if a row was read, false if no more rows
	MapScan(m map[string]any) bool

	// SliceMap reads all remaining rows into a slice of maps.
	//
	// Returns:
	//   - []map[string]any: All remaining rows
	//   - error: Any error that occurred
	SliceMap() ([]map[string]any, error)

	// PageState returns the pagination token for resuming iteration.
	//
	// The token is Helix-specific: it wraps the driver's paging state with
	// the cluster that issued it, so it must be handed back to
	// [Query.PageState] on a Helix client rather than to a driver session.
	// It is nil or empty when no pages remain.
	//
	// Returns:
	//   - []byte: Opaque pagination token
	PageState() []byte

	// NumRows returns the number of rows in the current page.
	//
	// Note: This only reflects rows in the current page, not total results.
	// The value updates when new pages are fetched.
	//
	// Returns:
	//   - int: Number of rows in current page
	NumRows() int

	// Columns returns metadata about the columns in the result set.
	//
	// Returns:
	//   - []ColumnInfo: Slice of column metadata
	Columns() []ColumnInfo

	// Scanner returns a database/sql-style scanner for the iterator.
	//
	// After calling Scanner, the iterator should not be used directly.
	//
	// Returns:
	//   - Scanner: Scanner for row-by-row processing
	Scanner() Scanner

	// Warnings returns any warnings from the Cassandra server.
	//
	// Available in CQL protocol v4 and above.
	//
	// Returns:
	//   - []string: Server warning messages
	Warnings() []string
}
