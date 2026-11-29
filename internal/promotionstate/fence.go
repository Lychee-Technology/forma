package promotionstate

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma"
)

// ErrWritesFrozen reports a write refused because an EAV-to-bound
// promotion of its schema is being backfilled.
var ErrWritesFrozen = errors.New("writes to the schema are frozen while an EAV-to-bound promotion is backfilled")

// ErrStaleGeneration reports a write refused because the process loaded a
// generation of its schema before the one an EAV-to-bound promotion
// activated: it must restart on the new declaration.
var ErrStaleGeneration = errors.New("the process loaded a generation an EAV-to-bound promotion has superseded")

// Fence is the check every write transaction of a data-plane process makes
// for each schema it writes, before it takes a row lock (internal's
// rowLocking).
type Fence struct {
	engine   forma.DatabaseEngine
	registry string
	// loaded answers the generation the process loaded for a schema.
	loaded func(schemaID int16) (int64, bool)
}

// NewFence answers the fence of a process on engine whose schema registry
// table is registry, and which loaded the generations loaded answers.
func NewFence(engine forma.DatabaseEngine, registry string, loaded func(schemaID int16) (int64, bool)) *Fence {
	return &Fence{engine: engine.Resolved(), registry: registry, loaded: loaded}
}

// Check refuses a write to any of schemaIDs while its schema is frozen, or
// once a promotion activated a generation after the one the process loaded.
// On PostgreSQL it first takes the schema's fence lock shared until the
// transaction ends, so a freeze waits for the transaction, and reads the
// state after the lock is granted: a write transaction there runs at READ
// COMMITTED wherever it reads under a lock, so the read sees a freeze that
// committed while it waited.
func (f *Fence) Check(ctx context.Context, tx pgx.Tx, schemaIDs ...int16) error {
	if f == nil || len(schemaIDs) == 0 {
		return nil
	}
	ids := slices.Clone(schemaIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if f.engine == forma.EnginePostgreSQL {
		keys := make([]int32, len(ids))
		for i, id := range ids {
			keys[i] = int32(id)
		}
		rows, err := tx.Query(ctx, sharedLockSQL, int32(lockClass), keys)
		if err != nil {
			return fmt.Errorf("take the promotion fence lock of schema ids %v: %w", ids, err)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("take the promotion fence lock of schema ids %v: %w", ids, err)
		}
	}
	rows, err := tx.Query(ctx, checkSQL(f.registry), ids)
	if err != nil {
		return readError(f.registry, err)
	}
	states, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (State, error) {
		var s State
		return s, row.Scan(&s.SchemaID, &s.FrozenAt, &s.DrainMillis, &s.WriterFloor, &s.VerifiedGeneration)
	})
	if err != nil {
		return readError(f.registry, err)
	}
	for _, s := range states {
		if err := f.admit(s); err != nil {
			return err
		}
	}
	return nil
}

func (f *Fence) admit(s State) error {
	if s.Frozen() {
		return fmt.Errorf("schema id %d: %w; retry once the promotion is applied or released "+
			"(forma-tools apply-schema, or backfill-promotion --release)", s.SchemaID, ErrWritesFrozen)
	}
	if s.WriterFloor == 0 || f.loaded == nil {
		return nil
	}
	loaded, ok := f.loaded(s.SchemaID)
	if !ok {
		return nil
	}
	if loaded < s.WriterFloor {
		return fmt.Errorf("schema id %d: this process loaded generation %d, but generation %d activated an EAV-to-bound promotion: %w; "+
			"restart it on the new declaration", s.SchemaID, loaded, s.WriterFloor, ErrStaleGeneration)
	}
	return nil
}

// sharedLockSQL takes the fence lock of each schema shared, PostgreSQL only.
const sharedLockSQL = `SELECT pg_advisory_xact_lock_shared($1, u.s) FROM unnest($2::int4[]) AS u(s) ORDER BY u.s`

// checkSQL reads the state of the schemas a write checks.
func checkSQL(registry string) string {
	return readSQL(registry) + " WHERE schema_id IN (SELECT u.s FROM unnest($1::smallint[]) AS u(s))"
}
