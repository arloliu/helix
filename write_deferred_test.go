package helix

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/arloliu/helix/internal/metrics"
	"github.com/arloliu/helix/policy"
	"github.com/arloliu/helix/replay"
	"github.com/arloliu/helix/types"
	"github.com/stretchr/testify/require"
)

// writeDurationSpy records every write_duration sample, per cluster, in call order.
type writeDurationSpy struct {
	metrics.NopMetrics
	mu      sync.Mutex
	samples map[ClusterID][]float64
}

func newWriteDurationSpy() *writeDurationSpy {
	return &writeDurationSpy{samples: make(map[ClusterID][]float64)}
}

func (m *writeDurationSpy) ObserveWriteDuration(cluster types.ClusterID, seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples[cluster] = append(m.samples[cluster], seconds)
}

func (m *writeDurationSpy) samplesFor(cluster ClusterID) []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]float64(nil), m.samples[cluster]...)
}

// TestAdaptiveWrite_DeferredFailureIsReplayed asserts that a fire-and-forget
// leg that fails in the background is enqueued for replay once, and that
// the write itself is still success because the other cluster acknowledged.
func TestAdaptiveWrite_DeferredFailureIsReplayed(t *testing.T) {
	failB := errors.New("cluster B rejected the background write")
	sa, sb := newRecordingSession(nil), newRecordingSession(failB)
	adaptive := policy.NewAdaptiveDualWrite()
	adaptive.ForceDegrade(ClusterB)
	replayer := &mockReplayer{}

	client, err := NewCQLClient(sa, sb,
		WithWriteStrategy(adaptive),
		WithRecoveryProbeDisabled(),
		WithReplayer(replayer),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	const writes = 2
	for i := range writes {
		require.NoError(t, client.Query("INSERT INTO t (k, v) VALUES (?, ?)", i, "v").ExecContext(t.Context()))
	}
	waitForExecs(t, sb, writes)

	require.Eventually(t, func() bool {
		replayer.Lock()
		defer replayer.Unlock()

		return len(replayer.payloads) >= writes
	}, regressionWaitTimeout, time.Millisecond, "each failed background leg must be enqueued for replay")

	// Close waits for the background legs, so nothing can be enqueued after
	// it returns.
	client.Close()

	replayer.Lock()
	defer replayer.Unlock()
	require.Len(t, replayer.payloads, writes, "each failed background leg is enqueued once")
	for _, p := range replayer.payloads {
		require.Equal(t, ClusterB, p.TargetCluster)
		require.Equal(t, "INSERT INTO t (k, v) VALUES (?, ?)", p.Query)
	}
}

// TestAdaptiveWrite_BackgroundLegObservesItsOwnDuration asserts that a fire-and-forget leg contributes exactly one write_duration sample,
// taken when the leg itself completes and covering the whole time the leg ran.
// A leg that is still in flight has no duration yet and must contribute nothing.
func TestAdaptiveWrite_BackgroundLegObservesItsOwnDuration(t *testing.T) {
	sa, sb := newRecordingSession(nil), newRecordingSession(nil)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	sb.gate = release

	adaptive := policy.NewAdaptiveDualWrite()
	adaptive.ForceDegrade(ClusterB)
	spy := newWriteDurationSpy()

	client, err := NewCQLClient(sa, sb,
		WithWriteStrategy(adaptive),
		WithRecoveryProbeDisabled(),
		WithMetrics(spy),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	// Registered last so it runs first: Close waits for the background leg, which is holding the gate.
	t.Cleanup(releaseOnce)

	require.NoError(t, client.Query("INSERT INTO t (k, v) VALUES (?, ?)", 1, "v").ExecContext(t.Context()))
	waitForExecs(t, sb, 1) // the background leg is inside the session now, held on the gate

	require.Len(t, spy.samplesFor(ClusterA), 1, "the synchronous leg observes its duration once")
	require.Empty(t, spy.samplesFor(ClusterB), "a leg that is still running has no duration to observe yet")

	releaseOnce()

	require.Eventually(t, func() bool {
		return len(spy.samplesFor(ClusterB)) >= 1
	}, regressionWaitTimeout, time.Millisecond, "the background leg must observe its duration when it completes")

	// The gate is already released, so Close returns once the background leg
	// has finished and the sample counts below are final.
	client.Close()
	require.Len(t, spy.samplesFor(ClusterB), 1, "the background leg observes its duration once")

	held := sb.heldFor()
	require.Positive(t, held, "the leg must have been held long enough to measure")
	require.GreaterOrEqual(t, spy.samplesFor(ClusterB)[0], held.Seconds(),
		"the sample must cover the time the leg itself spent running, not the time until the sibling leg returned")
	require.Len(t, spy.samplesFor(ClusterA), 1, "the synchronous leg is not observed a second time")
}

// TestAdaptiveWrite_DeferredFailureWithoutReplayerIsReported asserts that a
// background failure with no replayer is counted as a dropped replay.
func TestAdaptiveWrite_DeferredFailureWithoutReplayerIsReported(t *testing.T) {
	failB := errors.New("cluster B rejected the background write")
	sa, sb := newRecordingSession(nil), newRecordingSession(failB)
	adaptive := policy.NewAdaptiveDualWrite()
	adaptive.ForceDegrade(ClusterB)
	mc := newReplayDropCounter()
	dropped := make(chan types.ClusterEvent, 4)

	client, err := NewCQLClient(sa, sb,
		WithWriteStrategy(adaptive),
		WithRecoveryProbeDisabled(),
		WithMetrics(mc),
		WithOnClusterEvent(func(ev types.ClusterEvent) {
			if ev.Kind == types.EventReplayDropped {
				dropped <- ev
			}
		}),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, client.Query("INSERT INTO t (k, v) VALUES (?, ?)", 1, "v").ExecContext(t.Context()))
	waitForExecs(t, sb, 1)

	select {
	case ev := <-dropped:
		require.Equal(t, ClusterB, ev.Cluster)
		require.ErrorIs(t, ev.Err, types.ErrNoReplayer)
	case <-time.After(regressionWaitTimeout):
		t.Fatal("the failed background leg must be reported as a dropped replay")
	}
	require.Equal(t, int32(1), mc.dropped[ClusterB].Load())
}

// blockingReplayer is a Replayer whose Enqueue reports the payload and then
// waits for the test to release it.
// It stands in for a queue that is slow to admit, such as a NATS server that
// has not acknowledged the publish yet.
type blockingReplayer struct {
	entered chan types.ReplayPayload
	release chan struct{}
}

func (r *blockingReplayer) Enqueue(_ context.Context, p types.ReplayPayload) error {
	r.entered <- p
	<-r.release

	return nil
}

// TestAdaptiveWrite_FireForgetLimitBoundsPendingAdmissions asserts that the
// fire-and-forget limit bounds the background legs waiting in
// Replayer.Enqueue, not only the legs whose write is still running.
// A write that finds every slot held by a pending admission takes the
// over-limit path instead of starting one more.
func TestAdaptiveWrite_FireForgetLimitBoundsPendingAdmissions(t *testing.T) {
	failB := errors.New("cluster B rejected the background write")
	gate := make(chan struct{})
	sa, sb := newRecordingSession(nil), newRecordingSession(failB)
	sb.gate = gate

	adaptive := policy.NewAdaptiveDualWrite(policy.WithAdaptiveFireForgetLimit(2))
	adaptive.ForceDegrade(ClusterB)
	replayer := &blockingReplayer{
		entered: make(chan types.ReplayPayload, 4),
		release: make(chan struct{}),
	}
	mc := &mockMetricsCollector{}

	client, err := NewCQLClient(sa, sb,
		WithWriteStrategy(adaptive),
		WithRecoveryProbeDisabled(),
		WithReplayer(replayer),
		WithMetrics(mc),
	)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	// Registered after Close so it runs before it: Close waits for the
	// background legs, which cannot finish while the replayer holds them.
	release := sync.OnceFunc(func() { close(replayer.release) })
	t.Cleanup(release)

	// Both writes return as soon as cluster A acknowledges.
	// Each leaves a background leg holding a slot, parked inside the gated session.
	const filled = 2
	for i := range filled {
		require.NoError(t, client.Query("INSERT INTO t (k, v) VALUES (?, ?)", i, "v").ExecContext(t.Context()))
	}
	waitForExecs(t, sb, filled)

	// Releasing the gate fails both legs, so each one moves from its write
	// into the replay admission that now blocks.
	close(gate)
	for range filled {
		select {
		case <-replayer.entered:
		case <-time.After(regressionWaitTimeout):
			t.Fatal("both failed background legs must reach the replayer")
		}
	}

	// The third write finds both slots held by those pending admissions.
	third := make(chan error, 1)
	go func() {
		third <- client.Query("INSERT INTO t (k, v) VALUES (?, ?)", filled, "v").ExecContext(t.Context())
	}()

	require.Eventually(t, func() bool {
		mc.Lock()
		defer mc.Unlock()

		return mc.writeDropped[ClusterB] >= 1
	}, regressionWaitTimeout, time.Millisecond,
		"a write that cannot get a slot must be dropped, not start a third pending admission")
	require.Equal(t, int32(filled), sb.execs.Load(), "the dropped write is never attempted on cluster B")

	// The dropped leg is admitted on the caller's goroutine, so the third
	// write settles only once the replayer lets go of all three payloads.
	select {
	case <-replayer.entered:
	case <-time.After(regressionWaitTimeout):
		t.Fatal("the dropped leg must be admitted for replay by its caller")
	}
	release()

	select {
	case err := <-third:
		require.NoError(t, err, "cluster A acknowledged the write")
	case <-time.After(regressionWaitTimeout):
		t.Fatal("the third write must return once the replayer releases it")
	}

	// Close waits for every background leg, so no further write can be
	// dropped after it returns.
	client.Close()
	mc.Lock()
	defer mc.Unlock()
	require.EqualValues(t, 1, mc.writeDropped[ClusterB], "exactly one write is dropped over the limit")
}

// panickingMarshaler is an argument whose MarshalBinary panics.
// The test sessions never call it; the replay encoder does.
type panickingMarshaler struct{}

func (panickingMarshaler) MarshalBinary() ([]byte, error) { panic("caller marshaler exploded") }

// admissionRow is one argument a replay admission must survive on a goroutine Helix owns.
type admissionRow struct {
	name string
	arg  any
	// wantErr is the admission result; nil means the payload is queued.
	wantErr error
}

// admissionRows returns a nil pointer, which must be admitted,
// and a value whose marshaler panics, which must be refused without a panic.
func admissionRows() []admissionRow {
	return []admissionRow{
		{name: "nil pointer", arg: (*time.Time)(nil)},
		{name: "panicking marshaler", arg: panickingMarshaler{}, wantErr: types.ErrUnsupportedReplayArg},
	}
}

// admissionRecorder is a Replayer that admits through a real MemoryReplayer
// and reports the result of every Enqueue on a buffered channel.
// Each send also selects on the test's context, so an unexpected extra admission cannot block the test.
type admissionRecorder struct {
	queue   *replay.MemoryReplayer
	ctx     context.Context
	results chan error
}

func newAdmissionRecorder(t *testing.T) *admissionRecorder {
	t.Helper()

	queue := replay.NewMemoryReplayer()
	t.Cleanup(queue.Close)

	return &admissionRecorder{queue: queue, ctx: t.Context(), results: make(chan error, 4)}
}

func (r *admissionRecorder) Enqueue(ctx context.Context, p types.ReplayPayload) error {
	err := r.queue.Enqueue(ctx, p)
	select {
	case r.results <- err:
	case <-r.ctx.Done():
	}

	return err
}

// next waits for the result of the next admission.
func (r *admissionRecorder) next(t *testing.T) error {
	t.Helper()

	select {
	case err := <-r.results:
		return err
	case <-time.After(regressionWaitTimeout):
		t.Fatal("the failed write must reach replay admission")

		return nil
	}
}

// requireAdmittedOnce asserts, at a point where nothing can admit any more,
// that exactly one admission happened with the row's result, and what the queue holds.
func (r *admissionRecorder) requireAdmittedOnce(t *testing.T, tt admissionRow, first error) {
	t.Helper()

	require.Empty(t, r.results, "exactly one admission")
	if tt.wantErr != nil {
		require.ErrorIs(t, first, tt.wantErr)
		require.Zero(t, r.queue.Len(), "a refused payload is not queued")

		return
	}
	require.NoError(t, first)
	require.Equal(t, 1, r.queue.Len())
	queued, ok := r.queue.TryDequeue()
	require.True(t, ok)
	require.Equal(t, []any{tt.arg}, queued.Args[len(queued.Args)-1:])
}

// TestAdaptiveWrite_BackgroundLegAdmission_NilPointerAndPanickingArgument asserts that replay admission of a failed leg
// neither panics nor loses the outcome, both on the strategy's goroutine and inline on the caller,
// for a nil pointer argument and for an argument whose marshaler panics.
func TestAdaptiveWrite_BackgroundLegAdmission_NilPointerAndPanickingArgument(t *testing.T) {
	for _, tt := range admissionRows() {
		t.Run("strategy goroutine/"+tt.name, func(t *testing.T) {
			failB := errors.New("cluster B rejected the background write")
			sa, sb := newRecordingSession(nil), newRecordingSession(failB)
			gate := make(chan struct{})
			sb.gate = gate
			adaptive := policy.NewAdaptiveDualWrite()
			adaptive.ForceDegrade(ClusterB)
			recorder := newAdmissionRecorder(t)
			dropped := make(chan error, 4)

			client, err := NewCQLClient(sa, sb,
				WithWriteStrategy(adaptive),
				WithRecoveryProbeDisabled(),
				WithReplayer(recorder),
				WithOnReplayDropped(func(_ types.ReplayPayload, err error) { dropped <- err }),
			)
			require.NoError(t, err)
			t.Cleanup(client.Close)
			// Registered after Close so it runs before it: Close waits for the leg the gate holds.
			release := sync.OnceFunc(func() { close(gate) })
			t.Cleanup(release)

			require.NoError(t, client.Query("INSERT INTO t (k, v) VALUES (?, ?)", 1, tt.arg).ExecContext(t.Context()))
			// The completion callback is registered once ExecContext has returned,
			// so the leg's failure is admitted on the strategy's goroutine, not inline.
			release()
			first := recorder.next(t)

			// Close waits for the background leg, so nothing can be admitted or dropped after it returns.
			client.Close()
			recorder.requireAdmittedOnce(t, tt, first)
			requireDropReports(t, dropped, tt)
		})
	}

	for _, tt := range admissionRows() {
		t.Run("inline/"+tt.name, func(t *testing.T) {
			deferred := &manualDeferredError{}
			recorder := newAdmissionRecorder(t)
			dropped := make(chan error, 4)
			client, err := NewCQLClient(newMockSession(), newMockSession(),
				WithWriteStrategy(&deferredStrategy{result: deferred}),
				WithReplayer(recorder),
				WithOnReplayDropped(func(_ types.ReplayPayload, err error) { dropped <- err }),
			)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			// The leg completed before the client registers, so its admission runs inline on this goroutine.
			deferred.complete(errors.New("background failure"))
			var execErr error
			require.NotPanics(t, func() {
				execErr = client.Query("INSERT INTO t (id, v) VALUES (1, ?)", tt.arg).Exec()
			})
			require.NoError(t, execErr, "cluster A acknowledged the write")
			first := recorder.next(t)

			client.Close()
			recorder.requireAdmittedOnce(t, tt, first)
			requireDropReports(t, dropped, tt)
		})
	}
}

// requireDropReports asserts that a refused admission was reported once as a dropped replay and an admitted one not at all.
func requireDropReports(t *testing.T, dropped chan error, tt admissionRow) {
	t.Helper()

	if tt.wantErr == nil {
		require.Empty(t, dropped, "an admitted write is not a dropped replay")

		return
	}
	require.Len(t, dropped, 1, "a refused admission is reported once")
	require.ErrorIs(t, <-dropped, tt.wantErr)
}
