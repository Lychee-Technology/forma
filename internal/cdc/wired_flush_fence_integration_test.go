package cdc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lychee-technology/forma/internal/cdcv2"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/publication"
)

// freeze raises the schema's promotion fence as backfill-promotion does,
// and answers its freeze.
func (f *wiredFixture) freeze(ctx context.Context) (int64, error) {
	return promotionstate.Freeze(ctx, f.pool, f.engine, f.registry, wiredSchema)
}

// activate lowers the fence and raises the writer floor to generation, as
// apply-schema does when it activates a promotion.
func (f *wiredFixture) activate(ctx context.Context, generation, seq int64) error {
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := promotionstate.Activate(ctx, tx, f.registry, wiredSchema, generation, seq); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// TestWiredFlushLeavesAFencedSchemasEntriesDirty (R2-F3): while an
// EAV-to-bound promotion of the schema is backfilled, a flush on the old
// declaration consumes none of the entries the backfill queued. A flush
// that starts frozen skips the schema and stages nothing. One that the
// freeze overtakes after its export is refused in its publication
// transaction and marks nothing. Once the promotion activates a generation
// after the one a run loaded, that run's marks are refused too, even when
// its RequireUnchanged check passed before the apply. A run on the new
// generation publishes the entries.
func TestWiredFlushLeavesAFencedSchemasEntriesDirty(t *testing.T) {
	f := newWiredFixture(t)
	f.register(t, publication.Unpublished)
	f.seed(t, 2, time.Now().UnixMilli()-60_000)
	rec, dirty := mustRecord(t, f), f.dirty(t)

	// The freeze overtakes a flush between its export and its publication.
	var seq int64
	_, err := f.flush(t, nil, false, runAt(string(cdcv2.PointBegin), func(ctx context.Context) error {
		var err error
		seq, err = f.freeze(ctx)
		return err
	}))
	require.ErrorIs(t, err, promotionstate.ErrWritesFrozen)
	require.Equal(t, dirty, f.dirty(t), "a publication under the fence marks nothing")
	require.Equal(t, rec, mustRecord(t, f), "a publication under the fence moves no record")

	// A flush that starts while the schema is frozen skips it.
	_, before := f.objects(t)
	rep, err := f.flush(t, nil, false)
	require.NoError(t, err)
	require.Empty(t, rep.Flushed)
	_, after := f.objects(t)
	require.Equal(t, before, after, "a flush of a frozen schema stages no manifest")
	require.Equal(t, dirty, f.dirty(t))

	// A run on generation 1 starts with the fence down (here: released), and
	// a freeze, its backfill and the apply of generation 2 all commit
	// between its export and its publication.
	release, err := f.pool.Begin(context.Background())
	require.NoError(t, err)
	_, err = promotionstate.Release(context.Background(), release, f.registry, wiredSchema)
	require.NoError(t, err)
	require.NoError(t, release.Commit(context.Background()))
	stale := &trackingRegistry{active: 1}
	_, err = f.flush(t, stale, false, runAt(string(cdcv2.PointBegin), func(ctx context.Context) error {
		again, err := f.freeze(ctx)
		if err != nil {
			return err
		}
		require.Greater(t, again, seq)
		return f.activate(ctx, 2, again)
	}))
	require.ErrorIs(t, err, promotionstate.ErrStaleGeneration)
	require.Equal(t, dirty, f.dirty(t), "a run on a superseded generation marks nothing")

	rep, err = f.flush(t, &trackingRegistry{active: 2, loaded: 2}, false)
	require.NoError(t, err)
	require.Len(t, rep.Flushed, 1)
	require.Empty(t, f.dirty(t), "a run on the activated generation publishes the queued entries")
}
