package helix

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"sync"
	"time"

	"github.com/arloliu/helix/adapter/cql"
)

// cqlIter implements the Iter interface for CQLClient.
type cqlIter struct {
	iter      cql.Iter
	client    *CQLClient
	cluster   ClusterID
	holder    *sessionHolder  // the session the iterator was opened on
	ctx       context.Context // the caller's context, for error provenance on Close
	firstPage *firstPageCtx   // the leg context the driver keeps; nil when the first page was not bounded
	// startedAt is when the iterator was opened, so its close can observe
	// how long the caller held it.
	// Zero for an iterator whose duration was already observed as a bounded
	// first-page leg, which measures the leg WithClusterReadTimeout bounds
	// rather than the caller's scan.
	startedAt time.Time
	// priorLegErr is the error of the first-page leg on the other cluster
	// that failed over to this one; nil for every other iterator.
	priorLegErr error

	closeOnce sync.Once
	// overrideActive is captured from readTarget at creation, not
	// re-evaluated; it sits beside closeOnce to fill that field's padding.
	overrideActive bool
	closeErr       error
}

// toColumnInfo restates the adapter's column metadata in the public
// [ColumnInfo] shape.
// It is the single conversion both column surfaces share: [Iter.Columns] and
// the [RowScanner] a [Query.SliceScan] callback receives.
// The result is freshly allocated for the caller, and empty rather than nil
// when the adapter reports no columns.
func toColumnInfo(cqlCols []cql.ColumnInfo) []ColumnInfo {
	cols := make([]ColumnInfo, len(cqlCols))
	for idx, col := range cqlCols {
		cols[idx] = ColumnInfo{
			Keyspace: col.Keyspace,
			Table:    col.Table,
			Name:     col.Name,
			TypeInfo: col.TypeInfo,
		}
	}

	return cols
}

func (i *cqlIter) Scan(dest ...any) bool {
	return i.iter.Scan(dest...)
}

// Close closes the iterator and reports its outcome like any other read:
// a clean close is a success for the read strategy and the failover
// policy, a cluster error is a failure for the policy and moves the
// strategy only when the failover gate agrees, and data sentinels or a
// caller-context error are neither.
// The strategy's suggested alternative is ignored, because an iterator
// cannot be retried.
// Auto-refresh accounting sees every outcome except a caller-context error.
// Only the first Close reports; later calls return the same error.
func (i *cqlIter) Close() error {
	i.closeOnce.Do(func() { i.closeErr = i.report(i.iter.Close()) })

	return i.closeErr
}

// endFromScanner ends the iterator on behalf of a Scanner consumer, whose
// Err has already closed the driver iterator.
//
// It shares closeOnce with Close, so the everyday idiom — a Scanner loop
// under a deferred Close — reports the read exactly once, and whichever of
// the two ends the read first decides the error both return: a Close that
// follows returns the error the Scanner already saw rather than closing the
// driver iterator a second time.
func (i *cqlIter) endFromScanner(err error) error {
	i.closeOnce.Do(func() { i.closeErr = i.report(err) })

	return i.closeErr
}

// report releases the leg context, observes how long the read took, and
// records its outcome.
// It never touches the driver iterator, so both the Close path and the
// Scanner path reach it once the driver has let its own resources go.
//
// The duration spans the whole read the caller saw — the first page the
// constructor fetched plus every later page it drained — because that is
// the interval an iterator occupies a cluster's connection for.
// A bounded first page has already observed its own leg instead.
//
// It returns the error the caller gets (see callerErr); the outcome is
// recorded with this cluster's own error.
func (i *cqlIter) report(err error) error {
	i.finishFirstPage()
	if !i.startedAt.IsZero() {
		i.client.config.Metrics.ObserveReadDuration(i.cluster, time.Since(i.startedAt).Seconds())
	}
	kind := classifyReadErr(i.ctx, err)
	i.client.health.iterClosed(i.holder, i.cluster, kind, err, i.overrideActive)

	return i.callerErr(kind, err)
}

// callerErr returns the error the caller gets for err, of kind.
// For an iterator whose first page failed over, a read error is paired with
// the leg that failed over, as tryFallbackCluster pairs a Scan's;
// any other error is returned as it is.
func (i *cqlIter) callerErr(kind readErrKind, err error) error {
	if i.priorLegErr != nil && kind.isReadError() {
		return dualReadError(i.client.alternativeCluster(i.cluster), i.priorLegErr, err)
	}

	return err
}

// finishFirstPage releases the leg context the first page ran under,
// however the caller is done with the iterator.
//
// It runs after the driver has closed its iterator — from Close, or from a
// Scanner consumer's Err — so a prefetch the driver was still reading from
// is cancelled only once the driver has let it go, and cleanup can never
// turn a clean close into an error.
func (i *cqlIter) finishFirstPage() {
	if i.firstPage == nil {
		return
	}
	i.firstPage.finish()
}

// pageStateHeader identifies a paging token issued by Helix: a magic and a
// format version, followed by the issuing cluster's letter and a CRC-32 of
// the driver token. The checksum keeps a driver token that happens to
// start with the magic from being misread as a Helix token.
const pageStateHeader = "hx1"

const pageStatePrefixLen = len(pageStateHeader) + 1 + crc32.Size

// encodePageState prepends the issuing cluster to a driver paging token.
// An empty token (no more pages) is returned unchanged so callers keep the
// driver's "nil means done" convention.
func encodePageState(cluster ClusterID, raw []byte) []byte {
	if len(raw) == 0 {
		return raw
	}
	out := make([]byte, 0, pageStatePrefixLen+len(raw))
	out = append(out, pageStateHeader...)
	out = append(out, cluster...)
	out = binary.BigEndian.AppendUint32(out, crc32.ChecksumIEEE(raw))

	return append(out, raw...)
}

// decodePageState splits a token produced by encodePageState into the
// issuing cluster and the driver token. A token without a valid Helix
// header (one produced by a driver directly, or by an older Helix) is
// returned as-is with an empty cluster.
func decodePageState(state []byte) (cluster ClusterID, raw []byte) {
	if len(state) <= pageStatePrefixLen || !bytes.HasPrefix(state, []byte(pageStateHeader)) {
		return "", state
	}
	cluster = ClusterID(state[len(pageStateHeader) : len(pageStateHeader)+1])
	if cluster != ClusterA && cluster != ClusterB {
		return "", state
	}
	raw = state[pageStatePrefixLen:]
	if binary.BigEndian.Uint32(state[len(pageStateHeader)+1:]) != crc32.ChecksumIEEE(raw) {
		return "", state
	}

	return cluster, raw
}

// errorIter is returned when resolveReadTarget fails. It defers the error
// to Close() since IterContext's signature cannot return an error directly.
// Scan()/MapScan() always return false. Close()/SliceMap() return the error.
// Metadata methods return zero values.
type errorIter struct {
	err error
}

func (e *errorIter) Scan(...any) bool                    { return false }
func (e *errorIter) Close() error                        { return e.err }
func (e *errorIter) MapScan(map[string]any) bool         { return false }
func (e *errorIter) SliceMap() ([]map[string]any, error) { return nil, e.err }
func (e *errorIter) PageState() []byte                   { return nil }
func (e *errorIter) NumRows() int                        { return 0 }
func (e *errorIter) Columns() []ColumnInfo               { return nil }
func (e *errorIter) Scanner() Scanner                    { return &errorScanner{err: e.err} }
func (e *errorIter) Warnings() []string                  { return nil }

// errorScanner is returned by errorIter.Scanner() so callers using the
// Scanner API get a graceful error instead of a nil-pointer panic.
type errorScanner struct{ err error }

func (s *errorScanner) Next() bool        { return false }
func (s *errorScanner) Scan(...any) error { return s.err }
func (s *errorScanner) Err() error        { return s.err }

func (i *cqlIter) MapScan(m map[string]any) bool {
	return i.iter.MapScan(m)
}

// SliceMap drains the iterator into rows. It reports nothing: Close still
// ends the read, and its error is paired the way Close pairs it.
func (i *cqlIter) SliceMap() ([]map[string]any, error) {
	rows, err := i.iter.SliceMap()

	return rows, i.callerErr(classifyReadErr(i.ctx, err), err)
}

// PageState returns the token for resuming this iteration. When more pages
// remain, the token carries the cluster that issued it so the next page is
// read from the same cluster whatever the read routing decides meanwhile.
func (i *cqlIter) PageState() []byte {
	return encodePageState(i.cluster, i.iter.PageState())
}

func (i *cqlIter) NumRows() int {
	return i.iter.NumRows()
}

func (i *cqlIter) Columns() []ColumnInfo {
	return toColumnInfo(i.iter.Columns())
}

func (i *cqlIter) Scanner() Scanner {
	return &cqlScanner{scanner: i.iter.Scanner(), owner: i}
}

func (i *cqlIter) Warnings() []string {
	return i.iter.Warnings()
}

// cqlScanner wraps cql.Scanner to implement helix.Scanner.
// It keeps the iterator it came from, because a consumer that switches to
// the Scanner API stops using that iterator directly and ends the read
// through Err instead of Close.
type cqlScanner struct {
	scanner cql.Scanner
	owner   *cqlIter

	errOnce sync.Once
	err     error
}

func (s *cqlScanner) Next() bool {
	return s.scanner.Next()
}

func (s *cqlScanner) Scan(dest ...any) error {
	return s.scanner.Scan(dest...)
}

// Err ends the read with the iterator's error and returns what Close
// returns for it: the outcome reaches the read strategy, the failover
// policy and auto-refresh exactly as it does from Close, and the leg
// context the first page ran under is released.
//
// Reporting from here is what keeps a Scanner consumer's cluster failures
// visible. Without it a caller that drains with Scanner and never calls
// Close would leave a failing cluster with a clean record: no breaker
// input, no degraded marking, and reads still routed to it.
//
// The driver's own Err has already closed the iterator, so this adds no
// second close.
//
// Only the first call reaches the driver; later calls return the same
// error. Both drivers release their iterator inside Scanner.Err and
// dereference it unguarded on the next call, so asking twice would panic
// rather than repeat an answer.
func (s *cqlScanner) Err() error {
	s.errOnce.Do(func() { s.err = s.owner.endFromScanner(s.scanner.Err()) })

	return s.err
}
