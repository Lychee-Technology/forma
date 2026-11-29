package internal

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/testdb"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestRepositoryWritesCheckThePromotionFence (#742): every write reaches
// the engine through rowLocking, so a repository built WithWriteFence
// refuses a create, a delete and a batch delete while an EAV-to-bound
// promotion of the schema is backfilled, and, once the promotion activated
// generation 2, refuses them from a process that loaded generation 1 and
// takes them from one on generation 2. A repository with no fence checks
// nothing.
func TestRepositoryWritesCheckThePromotionFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testdb.Connect(t, ctx)
	tables := createTempPersistentTables(t, ctx, pool)
	registry := fmt.Sprintf("fence_registry_%d", time.Now().UnixNano())
	_, err := pool.Exec(ctx, promotionstate.Statement(registry))
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+promotionstate.Table(registry)) })

	loaded := int64(1)
	fence := promotionstate.NewFence(forma.EnginePostgreSQL, registry, func(int16) (int64, bool) { return loaded, true })
	repo := NewDBPersistentRecordRepository(pool, concurrencyTestCache(t, 1), WithWriteFence(fence))
	unfenced := NewDBPersistentRecordRepository(pool, concurrencyTestCache(t, 1))
	existing := commitTestRecord()
	require.NoError(t, repo.InsertPersistentRecord(ctx, tables, existing), "no promotion is pending: the write passes")

	seq, err := promotionstate.Freeze(ctx, pool, forma.EnginePostgreSQL, registry, 1)
	require.NoError(t, err)
	requireRefused := func(sentinel error) {
		t.Helper()
		require.ErrorIs(t, repo.InsertPersistentRecord(ctx, tables, commitTestRecord()), sentinel)
		require.ErrorIs(t, repo.DeletePersistentRecord(ctx, tables, 1, existing.RowID, model.RowGuard{}), sentinel)
		require.ErrorIs(t, repo.BatchDeletePersistentRecords(ctx, tables,
			[]model.PersistentRecordKey{{SchemaID: 1, RowID: existing.RowID}, {SchemaID: 1, RowID: uuid.New()}}), sentinel)
	}
	requireRefused(promotionstate.ErrWritesFrozen)
	require.NoError(t, unfenced.InsertPersistentRecord(ctx, tables, commitTestRecord()), "a repository without a fence checks nothing")

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, promotionstate.Activate(ctx, tx, registry, 1, 2, seq))
	require.NoError(t, tx.Commit(ctx))
	requireRefused(promotionstate.ErrStaleGeneration)

	// A fence that cannot say what generation the process loaded refuses
	// once a promotion raised the floor (R2-F1): fail closed.
	blind := NewDBPersistentRecordRepository(pool, concurrencyTestCache(t, 1),
		WithWriteFence(promotionstate.NewFence(forma.EnginePostgreSQL, registry, func(int16) (int64, bool) { return 0, false })))
	require.ErrorIs(t, blind.InsertPersistentRecord(ctx, tables, commitTestRecord()), promotionstate.ErrStaleGeneration)

	loaded = 2
	require.NoError(t, repo.InsertPersistentRecord(ctx, tables, commitTestRecord()), "a process on the activated generation writes")
	require.NoError(t, repo.DeletePersistentRecord(ctx, tables, 1, existing.RowID, model.RowGuard{}))
}
