package internal

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotionstate"
)

// WithWriteFence makes every write transaction check fence for each schema
// it writes before it takes a row lock (#742): a write is refused while an
// EAV-to-bound promotion of its schema is backfilled, and once a promotion
// activated a generation after the one the process loaded. A nil fence
// checks nothing, as for a registry without a generation ledger.
func WithWriteFence(fence *promotionstate.Fence) RepoOption {
	return func(r *DBPersistentRecordRepository) { r.fence = fence }
}

// fencedLocking is a rowLocking that checks the promotion fence before each
// lock. Every write path reaches the engine through rowLocking, so the check
// precedes every write a transaction makes to a row.
type fencedLocking struct {
	rowLocking
	fence *promotionstate.Fence
}

func (l fencedLocking) lockRow(ctx context.Context, tx pgx.Tx, tables model.StorageTables, schemaID int16, rowID uuid.UUID) error {
	if err := l.fence.Check(ctx, tx, schemaID); err != nil {
		return fmt.Errorf("write row %s: %w", rowID, err)
	}
	return l.rowLocking.lockRow(ctx, tx, tables, schemaID, rowID)
}

func (l fencedLocking) lockRows(ctx context.Context, tx pgx.Tx, tables model.StorageTables, keys []model.PersistentRecordKey) error {
	ids := make([]int16, 0, 1)
	for _, k := range keys {
		ids = append(ids, k.SchemaID)
	}
	if err := l.fence.Check(ctx, tx, ids...); err != nil {
		return fmt.Errorf("write %d row(s): %w", len(keys), err)
	}
	return l.rowLocking.lockRows(ctx, tx, tables, keys)
}

func (l fencedLocking) tryLockRows(ctx context.Context, tx pgx.Tx, tables model.StorageTables, schemaID int16, rowIDs []uuid.UUID) ([]uuid.UUID, error) {
	if err := l.fence.Check(ctx, tx, schemaID); err != nil {
		return nil, fmt.Errorf("write %d row(s): %w", len(rowIDs), err)
	}
	return l.rowLocking.tryLockRows(ctx, tx, tables, schemaID, rowIDs)
}
