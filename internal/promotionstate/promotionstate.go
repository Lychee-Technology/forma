// Package promotionstate keeps, per schema, the state that makes an
// EAV-to-bound promotion's activation an enforced boundary (#742): the write
// fence that keeps every data-plane writer out while the promotion's values
// move into the column, the writer floor that refuses a process still on the
// generation before it, and the generation verified to hold no eav_data
// record a bound column does not hold.
//
// The protocol, per schema:
//
//  1. Freeze (backfill-promotion). Every write transaction of this release
//     checks the fence of each schema it writes (Fence.Check) and refuses
//     while the schema is frozen. On PostgreSQL the check holds a shared
//     transaction advisory lock of the schema and the freeze takes it
//     exclusively, so the freeze commits only once every write that passed
//     the check has ended, and every later check sees it. On Aurora DSQL,
//     which has no advisory locks and whose reads never conflict, a write
//     whose snapshot predates the freeze can still commit after it; DSQL
//     ends every transaction within five minutes, so the freeze records how
//     long such a write can last (DrainFor) and nothing is backfilled or
//     activated until that has passed (Drained).
//  2. Backfill, with no writer of the schema left.
//  3. Activate (apply-schema): in the transaction that records the new
//     generation, after verifying every row against the column, the fence is
//     lifted and the writer floor set to the new generation. A write whose
//     snapshot predates the apply sees the freeze; any later one sees the
//     floor, and a process that loaded an earlier generation refuses to
//     write until it restarts, which the generation gate admits only on the
//     new declaration.
//
// Release lifts a freeze without activating anything, for a promotion that is
// abandoned or must be repaired first; the generation stays as it was.
//
// The fence binds the processes of this release and later. A process of an
// earlier release checks nothing, so the first promotion after an upgrade
// needs every process of the earlier release gone (docs/schema-evolution.md).
package promotionstate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/sqlutil"
)

// TableSuffix names the state table after the schema registry table, as the
// ledger tables are named.
const TableSuffix = "_promotion_state"

// DSQLDrain is how long a freeze waits on Aurora DSQL before anything is
// backfilled or activated: DSQL's five-minute transaction limit, plus a
// margin for the clocks of the database's nodes.
const DSQLDrain = 5*time.Minute + 30*time.Second

// lockClass is the first key of the fence's two-key advisory lock. It is
// above every smallint, so it never equals the schema id the CDC schema
// lock (internal/cdc/schema_lock.go) uses as both of its keys.
const lockClass = 742_000

// Table answers the state table of registry, sanitized for a statement.
func Table(registry string) string {
	return sqlutil.SanitizeIdentifier(sqlutil.SuffixedIdentifier(registry, TableSuffix))
}

// The state is plain rows, as the ledger's are. Times are epoch milliseconds
// on the database clock; 0 means unset.
const ddl = `CREATE TABLE IF NOT EXISTS %s (
		schema_id           SMALLINT NOT NULL,
		frozen_at           BIGINT   NOT NULL DEFAULT 0,
		drain_ms            BIGINT   NOT NULL DEFAULT 0,
		writer_floor        BIGINT   NOT NULL DEFAULT 0,
		verified_generation BIGINT   NOT NULL DEFAULT 0,
		PRIMARY KEY (schema_id)
	)`

// Statement answers the state table's DDL for registry.
func Statement(registry string) string {
	return fmt.Sprintf(ddl, Table(registry))
}

// nowMillis is the database clock, as the ledger's recorded_at reads it.
const nowMillis = `(EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT`

// Querier reads.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Execer reads and writes, inside a transaction the caller commits.
type Execer interface {
	Querier
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Beginner begins the transactions Freeze commits.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// State is one schema's row; the zero State is a schema without one.
type State struct {
	SchemaID int16
	// FrozenAt is when the fence was raised, 0 when it is down.
	FrozenAt int64
	// DrainMillis is how long after FrozenAt a write that began before it
	// can still commit.
	DrainMillis int64
	// WriterFloor is the lowest generation a process may have loaded and
	// still write.
	WriterFloor int64
	// VerifiedGeneration is the generation verified to hold no eav_data
	// record a bound column does not hold, 0 when none is.
	VerifiedGeneration int64
}

// Frozen reports a raised fence.
func (s State) Frozen() bool { return s.FrozenAt != 0 }

const selectColumns = `schema_id, frozen_at, drain_ms, writer_floor, verified_generation`

// Read answers schemaID's state, the zero State when it has no row.
func Read(ctx context.Context, q Querier, registry string, schemaID int16) (State, error) {
	all, err := read(ctx, q, registry, " WHERE schema_id = $1", schemaID)
	if err != nil {
		return State{}, err
	}
	return all[schemaID], nil
}

// ReadAll answers every schema's state that has a row.
func ReadAll(ctx context.Context, q Querier, registry string) (map[int16]State, error) {
	return read(ctx, q, registry, "")
}

func read(ctx context.Context, q Querier, registry, filter string, args ...any) (map[int16]State, error) {
	rows, err := q.Query(ctx, readSQL(registry)+filter, args...)
	if err != nil {
		return nil, readError(registry, err)
	}
	states, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (State, error) {
		var s State
		return s, row.Scan(&s.SchemaID, &s.FrozenAt, &s.DrainMillis, &s.WriterFloor, &s.VerifiedGeneration)
	})
	if err != nil {
		return nil, readError(registry, err)
	}
	out := make(map[int16]State, len(states))
	for _, s := range states {
		out[s.SchemaID] = s
	}
	return out, nil
}

func readError(registry string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return fmt.Errorf("the promotion state table %s does not exist; run init-db to create it (#742): %w", Table(registry), err)
	}
	return fmt.Errorf("read the promotion state table %s: %w", Table(registry), err)
}

// DrainFor answers how long a freeze on engine waits for the writes that
// began before it.
func DrainFor(engine forma.DatabaseEngine) time.Duration {
	if engine.Resolved() == forma.EngineAuroraDSQL {
		return DSQLDrain
	}
	return 0
}

// Freeze raises schemaID's fence and commits it. On PostgreSQL it first
// takes the fence lock exclusively, so it commits only once every write
// that passed Fence.Check has ended. A schema already frozen keeps the time
// it was frozen at, so a re-run does not restart the drain.
func Freeze(ctx context.Context, db Beginner, engine forma.DatabaseEngine, registry string, schemaID int16) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin the freeze of schema id %d: %w", schemaID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if engine.Resolved() == forma.EnginePostgreSQL {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1, $2)", int32(lockClass), int32(schemaID)); err != nil {
			return fmt.Errorf("wait for the writers of schema id %d: %w", schemaID, err)
		}
	}
	if _, err := tx.Exec(ctx, freezeSQL(registry), schemaID, DrainFor(engine).Milliseconds()); err != nil {
		return fmt.Errorf("freeze the writers of schema id %d: %w", schemaID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit the freeze of schema id %d: %w", schemaID, err)
	}
	return nil
}

// Remaining answers how much longer a write that began before schemaID's
// freeze can commit, on the database clock, and whether the schema is
// frozen at all.
func Remaining(ctx context.Context, q Querier, registry string, schemaID int16) (time.Duration, bool, error) {
	rows, err := q.Query(ctx, remainingSQL(registry), schemaID)
	if err != nil {
		return 0, false, readError(registry, err)
	}
	left, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, false, readError(registry, err)
	}
	if len(left) == 0 {
		return 0, false, nil
	}
	return time.Duration(left[0]) * time.Millisecond, true, nil
}

// ErrNotFrozen reports a schema whose fence is down, or not yet drained,
// where an activation needs it raised and drained.
var ErrNotFrozen = errors.New("the schema's writers are not fenced")

// Drained answers nil when schemaID is frozen and every write that began
// before the freeze has ended, and ErrNotFrozen otherwise.
func Drained(ctx context.Context, q Querier, registry string, schemaID int16) error {
	left, frozen, err := Remaining(ctx, q, registry, schemaID)
	if err != nil {
		return err
	}
	if !frozen {
		return fmt.Errorf("schema id %d is not frozen: %w", schemaID, ErrNotFrozen)
	}
	if left > 0 {
		return fmt.Errorf("schema id %d was frozen too recently: a write that began before the freeze can commit for %s more: %w",
			schemaID, left.Round(time.Second), ErrNotFrozen)
	}
	return nil
}

// WaitDrained waits until Drained answers nil, sleeping on the database
// clock's answer, and returns at once when the schema is not frozen.
func WaitDrained(ctx context.Context, q Querier, registry string, schemaID int16) error {
	for {
		left, frozen, err := Remaining(ctx, q, registry, schemaID)
		if err != nil {
			return err
		}
		if !frozen {
			return fmt.Errorf("schema id %d is not frozen: %w", schemaID, ErrNotFrozen)
		}
		if left == 0 {
			return nil
		}
		timer := time.NewTimer(left)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("wait for the writers of schema id %d to drain: %w", schemaID, ctx.Err())
		case <-timer.C:
		}
	}
}

// Release lowers schemaID's fence without activating anything. The caller
// commits tx.
func Release(ctx context.Context, tx Execer, registry string, schemaID int16) error {
	if _, err := tx.Exec(ctx, releaseSQL(registry), schemaID); err != nil {
		return fmt.Errorf("release the writers of schema id %d: %w", schemaID, err)
	}
	return nil
}

// Activate lowers schemaID's fence and refuses every write of a process
// that loaded a generation before generation, in the transaction tx that
// records it. The caller commits tx.
func Activate(ctx context.Context, tx Execer, registry string, schemaID int16, generation int64) error {
	if _, err := tx.Exec(ctx, activateSQL(registry), schemaID, generation); err != nil {
		return fmt.Errorf("activate generation %d for the writers of schema id %d: %w", generation, schemaID, err)
	}
	return nil
}

// MarkVerified records that generation of schemaID holds no eav_data record
// a bound column does not hold. The caller commits tx.
func MarkVerified(ctx context.Context, tx Execer, registry string, schemaID int16, generation int64) error {
	if _, err := tx.Exec(ctx, markSQL(registry), schemaID, generation); err != nil {
		return fmt.Errorf("mark generation %d of schema id %d verified: %w", generation, schemaID, err)
	}
	return nil
}

// The statements, each built once per call from the registry's name.

func readSQL(registry string) string {
	return fmt.Sprintf("SELECT %s FROM %s", selectColumns, Table(registry))
}

// freezeSQL raises the fence, keeping the time an earlier freeze recorded.
func freezeSQL(registry string) string {
	return fmt.Sprintf(`INSERT INTO %s AS s (schema_id, frozen_at, drain_ms) VALUES ($1, %s, $2)
ON CONFLICT (schema_id) DO UPDATE SET
  frozen_at = CASE WHEN s.frozen_at = 0 THEN EXCLUDED.frozen_at ELSE s.frozen_at END,
  drain_ms = GREATEST(s.drain_ms, EXCLUDED.drain_ms)`, Table(registry), nowMillis)
}

func remainingSQL(registry string) string {
	return fmt.Sprintf("SELECT GREATEST(frozen_at + drain_ms - %s, 0) FROM %s WHERE schema_id = $1 AND frozen_at <> 0", nowMillis, Table(registry))
}

func releaseSQL(registry string) string {
	return fmt.Sprintf("UPDATE %s SET frozen_at = 0, drain_ms = 0 WHERE schema_id = $1", Table(registry))
}

func activateSQL(registry string) string {
	return fmt.Sprintf(`INSERT INTO %s AS s (schema_id, writer_floor) VALUES ($1, $2)
ON CONFLICT (schema_id) DO UPDATE SET frozen_at = 0, drain_ms = 0, writer_floor = GREATEST(s.writer_floor, EXCLUDED.writer_floor)`, Table(registry))
}

func markSQL(registry string) string {
	return fmt.Sprintf(`INSERT INTO %s (schema_id, verified_generation) VALUES ($1, $2)
ON CONFLICT (schema_id) DO UPDATE SET verified_generation = EXCLUDED.verified_generation`, Table(registry))
}
