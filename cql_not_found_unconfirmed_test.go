package helix

import (
	"context"
	"testing"

	"github.com/arloliu/helix/policy"
	"github.com/arloliu/helix/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNotFoundUnconfirmed_SingleRowReads pins which not-found results of Scan
// and MapScan carry ErrNotFoundUnconfirmed.
// Cluster A is the selected cluster and B the alternative in every case.
// The marker is set when Helix meant to read B and got no answer from it,
// and left off when B answered or when Helix did not mean to ask.
func TestNotFoundUnconfirmed_SingleRowReads(t *testing.T) {
	notFound := func(context.Context) error { return types.ErrNotFound }
	down := func(context.Context) error { return errReadProbeCluster }
	onlyA := func() []ClusterID { return []ClusterID{ClusterA} }

	tests := []struct {
		name            string
		a, b            func(context.Context) error
		fallbackRead    bool
		opts            []Option
		drainB          bool
		wantUnconfirmed bool
		wantReadsB      int64
	}{
		{
			name: "selected failed, failover finds no row", a: down, b: notFound,
			wantUnconfirmed: true, wantReadsB: 1,
		},
		{
			name: "alternative failed", a: notFound, b: down, fallbackRead: true,
			wantUnconfirmed: true, wantReadsB: 1,
		},
		{
			name: "alternative vetoed", a: notFound, b: notFound, fallbackRead: true,
			opts:            []Option{WithFailoverPolicy(newVetoPolicy(ClusterB)), WithRouteVeto(true)},
			wantUnconfirmed: true,
		},
		{
			name: "draining alternative read on request, and failed", a: notFound, b: down, fallbackRead: true,
			opts: []Option{WithFallbackReadOnDrainingCluster(true)}, drainB: true,
			wantUnconfirmed: true, wantReadsB: 1,
		},
		{name: "both answered not-found", a: notFound, b: notFound, fallbackRead: true, wantReadsB: 1},
		{name: "no FallbackRead", a: notFound, b: notFound},
		{name: "alternative draining", a: notFound, b: notFound, fallbackRead: true, drainB: true},
		{
			name: "alternative excluded by an override", a: notFound, b: notFound, fallbackRead: true,
			opts: []Option{WithAllowedClusters(onlyA)},
		},
	}

	reads := map[string]func(ctx context.Context, q Query) error{
		"Scan": func(ctx context.Context, q Query) error {
			var v string

			return q.ScanContext(ctx, &v)
		},
		"MapScan": func(ctx context.Context, q Query) error {
			return q.MapScanContext(ctx, map[string]any{})
		},
	}

	for _, tt := range tests {
		for method, read := range reads {
			t.Run(tt.name+"/"+method, func(t *testing.T) {
				sa, sb := newReadProbeSession(), newReadProbeSession()
				sa.setScan(tt.a)
				sb.setScan(tt.b)
				opts := append([]Option{
					WithReadStrategy(policy.NewStickyRead(policy.WithPreferredCluster(ClusterA))),
				}, tt.opts...)
				client := newReadProbeClient(t, sa, sb, opts...)
				client.drainB.Store(tt.drainB)

				q := client.Query("SELECT v FROM t")
				if tt.fallbackRead {
					q = q.FallbackRead()
				}
				err := read(t.Context(), q)

				require.ErrorIs(t, err, types.ErrNotFound, "every case is still a not-found")
				assert.True(t, types.IsNotFound(err))
				if tt.wantUnconfirmed {
					assert.ErrorIs(t, err, types.ErrNotFoundUnconfirmed)
				} else {
					assert.NotErrorIs(t, err, types.ErrNotFoundUnconfirmed)
				}
				assert.Equal(t, int64(1), sa.scans.Load(), "the selected cluster is read once")
				assert.Equal(t, tt.wantReadsB, sb.scans.Load(), "reads on the alternative")
			})
		}
	}
}

// TestNotFoundUnconfirmed_CallerContextEndedDuringSecondRead verifies that a
// caller whose context ends while the alternative is read gets that context's
// error, not a not-found of either kind.
func TestNotFoundUnconfirmed_CallerContextEndedDuringSecondRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	sa, sb := newReadProbeSession(), newReadProbeSession()
	sa.setScan(func(context.Context) error { return types.ErrNotFound })
	sb.setScan(func(ctx context.Context) error {
		cancel()

		return ctx.Err()
	})
	client := newReadProbeClient(t, sa, sb,
		WithReadStrategy(policy.NewStickyRead(policy.WithPreferredCluster(ClusterA))))

	var v string
	err := client.Query("SELECT v FROM t").FallbackRead().ScanContext(ctx, &v)

	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, types.ErrNotFound)
	assert.Equal(t, int64(1), sb.scans.Load(), "the alternative was being read")
}
