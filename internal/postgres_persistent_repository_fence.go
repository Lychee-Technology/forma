package internal

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// writeFence is the repository's side of the promotion fence (#742,
// schemaledger/fence.go): what a write transaction needs to check that it may
// write a schema.
type writeFence struct {
	// registry is the schema registry table, whose row holds the fence.
	registry string
	// loaded answers the generation the process started on for a schema,
	// and false for a schema the generation gate did not admit.
	loaded func(schemaID int16) (int64, bool)
}

// WithWriteFence makes every write of the repository check the promotion
// fence of each schema it writes, in its own transaction and before it locks
// the schema's first row. registry is the schema registry table. loaded
// answers the generation the process started on; a schema it does not know
// is never written. The factory always installs it: a repository without
// one stores an attribute wherever its declaration says, whatever a
// promotion has activated since.
func WithWriteFence(registry string, loaded func(schemaID int16) (int64, bool)) RepoOption {
	return func(r *DBPersistentRecordRepository) { r.fence = &writeFence{registry: registry, loaded: loaded} }
}

// fencedLocking is a rowLocking that admits the transaction at the promotion
// fence before it takes a schema's first row lock. The row lock is the one
// place every write path passes (rowLocking), so no path writes unfenced.
//
// On PostgreSQL the admission takes the fence's shared advisory lock and
// then reads the fence, so the read must see a freeze the lock waited for:
// every write transaction therefore runs at READ COMMITTED, whichever level
// its own reads need. On Aurora DSQL the admission is a read of the
// transaction's snapshot, and a freeze excludes the transaction by outliving
// it (schemaledger.DSQLDrainMillis).
type fencedLocking struct {
	rowLocking
	fence *writeFence
	// advisory says the engine has advisory locks.
	advisory bool
}

func fenceLocking(inner rowLocking, fence *writeFence) rowLocking {
	_, advisory := inner.(advisoryLocking)
	return fencedLocking{rowLocking: inner, fence: fence, advisory: advisory}
}

func (l fencedLocking) writeTxOptions(bool) pgx.TxOptions { return l.rowLocking.writeTxOptions(true) }

func (l fencedLocking) lockRow(ctx context.Context, tx pgx.Tx, tables model.StorageTables, schemaID int16, rowID uuid.UUID) error {
	if err := l.admit(ctx, tx, schemaID); err != nil {
		return err
	}
	return l.rowLocking.lockRow(ctx, tx, tables, schemaID, rowID)
}

func (l fencedLocking) lockRows(ctx context.Context, tx pgx.Tx, tables model.StorageTables, keys []model.PersistentRecordKey) error {
	schemas := make([]int16, 0, 1)
	for _, key := range keys {
		if !slices.Contains(schemas, key.SchemaID) {
			schemas = append(schemas, key.SchemaID)
		}
	}
	slices.Sort(schemas)
	for _, schemaID := range schemas {
		if err := l.admit(ctx, tx, schemaID); err != nil {
			return err
		}
	}
	return l.rowLocking.lockRows(ctx, tx, tables, keys)
}

func (l fencedLocking) tryLockRows(ctx context.Context, tx pgx.Tx, tables model.StorageTables, schemaID int16, rowIDs []uuid.UUID) ([]uuid.UUID, error) {
	if err := l.admit(ctx, tx, schemaID); err != nil {
		return nil, err
	}
	return l.rowLocking.tryLockRows(ctx, tx, tables, schemaID, rowIDs)
}

// admit checks schemaID's fence on tx. A Tx admits a schema once: the
// admission holds until the transaction ends, on PostgreSQL through the lock
// it took and on Aurora DSQL through the snapshot it read.
func (l fencedLocking) admit(ctx context.Context, tx pgx.Tx, schemaID int16) error {
	session, metered := tx.(*meteredTx)
	if metered && session.fenceAdmitted(schemaID) {
		return nil
	}
	loaded, known := l.fence.loaded(schemaID)
	if err := schemaledger.AdmitWriter(ctx, tx, l.fence.registry, schemaID, loaded, known, l.advisory); err != nil {
		return fmt.Errorf("write of schema id %d refused at the promotion fence: %w", schemaID, err)
	}
	if metered {
		session.admitFence(schemaID)
	}
	return nil
}
