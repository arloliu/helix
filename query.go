package helix

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/arloliu/helix/adapter/cql"
	"github.com/arloliu/helix/types"
)

// Query creates a new Query for the given statement.
//
// The method called on the returned Query determines the strategy:
//   - Exec/ExecContext → Write Strategy (Dual Write)
//   - Scan/Iter/MapScan → Read Strategy (Sticky Read)
//
// Parameters:
//   - stmt: CQL statement with ? placeholders
//   - values: Values to bind to placeholders
//
// Returns:
//   - Query: A query builder for further configuration
func (c *CQLClient) Query(stmt string, values ...any) Query {
	return &cqlQuery{
		client:    c,
		statement: stmt,
		values:    values,
	}
}

// pagedReadOptions returns the routing options for a read that carries a
// PageState: the issuing cluster is pinned when the token names one, and
// drain-aware re-selection is suppressed either way. Without a PageState
// the zero options apply.
func (q *cqlQuery) pagedReadOptions() readOptions {
	var opts readOptions
	q.applyPagedRouting(&opts)

	return opts
}

// applyPagedRouting sets the PageState routing fields on opts; see
// pagedReadOptions.
func (q *cqlQuery) applyPagedRouting(opts *readOptions) {
	if q.pageState == nil {
		return
	}
	opts.preserveSelectedCluster = true
	opts.pinnedCluster, _ = decodePageState(q.pageState)
}

// cqlQuery implements the Query interface for CQLClient.
type cqlQuery struct {
	client            *CQLClient
	statement         string
	values            []any
	ctx               context.Context
	consistency       *Consistency
	serialConsistency *Consistency
	pageSize          *int
	pageState         []byte
	timestamp         *int64
	priority          *PriorityLevel
	maxRows           *int
	fallbackRead      bool
	mirror            bool
	strict            bool
	nonIdempotent     bool
}

func (q *cqlQuery) WithContext(ctx context.Context) Query {
	q.ctx = ctx
	return q
}

func (q *cqlQuery) Consistency(c Consistency) Query {
	q.consistency = &c
	return q
}

// SetConsistency sets the consistency level for this query.
//
// Deprecated: Use Consistency() instead for the modern fluent API.
// This method is provided for compatibility with gocql v1 users.
func (q *cqlQuery) SetConsistency(c Consistency) {
	q.Consistency(c)
}

func (q *cqlQuery) SerialConsistency(c Consistency) Query {
	q.serialConsistency = &c
	return q
}

func (q *cqlQuery) PageSize(n int) Query {
	q.pageSize = &n
	return q
}

func (q *cqlQuery) PageState(state []byte) Query {
	q.pageState = state
	return q
}

func (q *cqlQuery) WithTimestamp(ts int64) Query {
	q.timestamp = &ts
	return q
}

func (q *cqlQuery) WithPriority(p PriorityLevel) Query {
	q.priority = &p
	return q
}

func (q *cqlQuery) FallbackRead() Query {
	q.fallbackRead = true
	return q
}

func (q *cqlQuery) Mirror() Query {
	q.mirror = true
	return q
}

func (q *cqlQuery) Strict() Query {
	q.strict = true
	return q
}

func (q *cqlQuery) NonIdempotent() Query {
	q.nonIdempotent = true
	return q
}

func (q *cqlQuery) MaxRows(n int) Query {
	if n == 0 {
		q.maxRows = nil
		return q
	}
	if n < 0 || n >= math.MaxInt32 {
		panic(fmt.Sprintf("helix: MaxRows(%d) out of range [0, math.MaxInt32-1]", n))
	}
	q.maxRows = &n

	return q
}

func (q *cqlQuery) getContext() context.Context {
	if q.ctx != nil {
		return q.ctx
	}
	return context.Background()
}

// writeTimestamp returns the client-side timestamp for this write; see
// resolveWriteTimestamp.
func (q *cqlQuery) writeTimestamp() (int64, error) {
	return resolveWriteTimestamp(q.timestamp, q.client.config.TimestampProvider)
}

func (q *cqlQuery) getPriority() PriorityLevel {
	if q.priority != nil {
		return *q.priority
	}
	return PriorityHigh
}

func (q *cqlQuery) applyConfig(query cql.Query) cql.Query {
	if q.consistency != nil {
		query = query.Consistency(*q.consistency)
	}
	if q.serialConsistency != nil {
		query = query.SerialConsistency(*q.serialConsistency)
	}
	if q.pageSize != nil {
		query = query.PageSize(*q.pageSize)
	}
	if q.pageState != nil {
		_, raw := decodePageState(q.pageState)
		query = query.PageState(raw)
	}

	return query
}

func (q *cqlQuery) Exec() error {
	return q.ExecContext(q.getContext())
}

func (q *cqlQuery) ExecContext(ctx context.Context) (err error) {
	ts, err := q.writeTimestamp()
	if err != nil {
		return err
	}
	priority := q.getPriority()

	if q.strict && q.mirror {
		return types.ErrStrictMirrorUnsupported
	}

	wc := writeContext{
		statement: q.statement,
		args:      q.values,
		timestamp: ts,
		priority:  priority,
		// A non-idempotent statement takes the strict path: synchronous on
		// both clusters, no fire-and-forget, no replay.
		strict:            q.strict || q.nonIdempotent,
		nonIdempotent:     q.nonIdempotent,
		consistency:       q.consistency,
		serialConsistency: q.serialConsistency,
	}

	if q.mirror {
		defer func() {
			if err == nil {
				q.client.dispatchMirror(wc)
			}
		}()
	}

	// Fast path for single-cluster mode to avoid allocations
	if q.client.IsSingleCluster() {
		if q.client.closed.Load() {
			return types.ErrSessionClosed
		}

		holder := q.client.holderFor(ClusterA)
		query := holder.s.Query(q.statement, q.values...)
		query = q.applyConfig(query)
		// Important for writes to generate the timestamp on the client side
		// to ensure consistency across clusters
		query = query.WithTimestamp(ts)

		err = query.ExecContext(ctx)
		q.client.health.writeLeg(holder, ClusterA, classifyWriteLeg(ctx, err), err, q.client.config.NowProvider())

		return err
	}

	// A write strategy may keep a leg running after this call returns, and the
	// driver marshals the arguments when the leg runs.
	// Copy the byte-slice contents once, before dispatch, so the caller may
	// reuse its buffers as soon as Exec returns.
	values := snapshotByteArgs(q.values)
	wc.args = values

	err = q.client.executeWriteWithReplay(ctx, wc, func(ctx context.Context, session cql.Session) error {
		query := session.Query(q.statement, values...)
		query = q.applyConfig(query)
		// Important for writes to generate the timestamp on the client side
		// to ensure consistency across clusters
		query = query.WithTimestamp(ts)

		return query.ExecContext(ctx)
	})

	return err
}

func (q *cqlQuery) Scan(dest ...any) error {
	return q.ScanContext(q.getContext(), dest...)
}

func (q *cqlQuery) ScanContext(ctx context.Context, dest ...any) error {
	opts := q.client.resolveReadOptions(ctx, q)
	return q.client.executeRead(ctx, opts, func(ctx context.Context, session cql.Session) error {
		query := session.Query(q.statement, q.values...)
		query = q.applyConfig(query)

		return query.ScanContext(ctx, dest...)
	})
}

func (q *cqlQuery) Iter() Iter {
	return q.IterContext(q.getContext())
}

// IterContext executes the query and returns an iterator.
//
// NOTE: there is no failover mid-stream.
// If the selected cluster fails while the caller is draining rows, the
// error is returned to the caller.
// Close still reports the outcome: a clean Close is a success for the read
// strategy (unless an AllowedClusters override is active) and the failover
// policy, and a cluster error is a failure for both, so an iterator-heavy
// workload trips the breaker and moves the sticky preference like Scan
// traffic does.
// Only the retry itself is skipped.
// Auto-refresh accounting is updated on Close for every outcome except a
// caller-context error.
//
// The first page is the exception, and only for a dual-cluster client that
// sets [WithClusterReadTimeout]: the page the driver fetches inside this
// call is a read leg like any other, bounded by that timeout, counted
// against the cluster that owns it, and eligible for one attempt on the
// alternative when the leg expires and the failover gating allows it.
// An iterator that moved this way and then fails returns a
// [types.DualClusterError] holding both clusters' errors, as a Scan does.
// The pages the caller drains afterwards run on the caller's own context,
// so the leg deadline never cuts a drain short.
//
// A query that carries a PageState is sent to the cluster that issued the
// token, whatever the read strategy or drain state say now: a paging cursor
// is only meaningful on the cluster that produced it.
// Such a read never moves cluster, not even when its first page expires.
// A token without the Helix routing header keeps whatever cluster resolves
// first and skips the drain-aware re-selection.
//
// If resolveReadTarget returns an error (fail-closed), an errorIter is returned
// that defers the error to Close(). Always call Close() and check its error.
func (q *cqlQuery) IterContext(ctx context.Context) Iter {
	if q.client.closed.Load() {
		return &errorIter{err: types.ErrSessionClosed}
	}

	rt := q.client.resolveReadTarget(ctx, q.pagedReadOptions())
	if rt.err != nil {
		return &errorIter{err: rt.err}
	}

	if q.client.legTimeoutActive() {
		return q.iterFirstPage(ctx, rt)
	}

	holder := q.client.holderFor(rt.cluster)
	query := holder.s.Query(q.statement, q.values...)
	query = q.applyConfig(query)

	// One read_total for the cluster attempt, as attemptRead counts one for
	// a Scan; Close observes the duration this starts.
	q.client.config.Metrics.IncReadTotal(rt.cluster)
	startedAt := time.Now()

	return &cqlIter{
		iter:           query.IterContext(ctx),
		client:         q.client,
		cluster:        rt.cluster,
		holder:         holder,
		ctx:            ctx,
		overrideActive: rt.snap.active,
		startedAt:      startedAt,
	}
}

func (q *cqlQuery) MapScan(m map[string]any) error {
	return q.MapScanContext(q.getContext(), m)
}

func (q *cqlQuery) MapScanContext(ctx context.Context, m map[string]any) error {
	opts := q.client.resolveReadOptions(ctx, q)
	return q.client.executeRead(ctx, opts, func(ctx context.Context, session cql.Session) error {
		query := session.Query(q.statement, q.values...)
		query = q.applyConfig(query)

		return query.MapScanContext(ctx, m)
	})
}

// ScanCAS executes a lightweight transaction (IF clause) and scans the result.
// CAS operations are executed on a single cluster and are NOT replicated.
func (q *cqlQuery) ScanCAS(dest ...any) (applied bool, err error) {
	return q.ScanCASContext(q.getContext(), dest...)
}

// ScanCASContext executes a lightweight transaction with context and scans the result.
// CAS operations are executed on a single cluster and are NOT replicated.
func (q *cqlQuery) ScanCASContext(ctx context.Context, dest ...any) (applied bool, err error) {
	selectedCluster := q.client.selectClusterForCAS(ctx)

	session := q.client.getSession(selectedCluster)
	query := session.Query(q.statement, q.values...)
	query = q.applyConfig(query)

	return query.ScanCASContext(ctx, dest...)
}

// MapScanCAS executes a lightweight transaction and scans the result into a map.
// CAS operations are executed on a single cluster and are NOT replicated.
func (q *cqlQuery) MapScanCAS(dest map[string]any) (applied bool, err error) {
	return q.MapScanCASContext(q.getContext(), dest)
}

// MapScanCASContext executes a lightweight transaction with context and scans into a map.
// CAS operations are executed on a single cluster and are NOT replicated.
func (q *cqlQuery) MapScanCASContext(ctx context.Context, dest map[string]any) (applied bool, err error) {
	selectedCluster := q.client.selectClusterForCAS(ctx)

	session := q.client.getSession(selectedCluster)
	query := session.Query(q.statement, q.values...)
	query = q.applyConfig(query)

	return query.MapScanCASContext(ctx, dest)
}
