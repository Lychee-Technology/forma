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
//  2. Backfill, with no writer of the schema left. A pass that leaves every
//     row mirrored records the freeze it ran under and the promotions it
//     covered (MarkBackfilled); each Freeze that raises a lowered fence
//     numbers a new freeze (FreezeSeq). Every page of a pass holds the
//     freeze it started under (Hold): it writes the state row, as Release,
//     Activate, Freeze and the apply's judgement (Armed) do, so it commits
//     only while that freeze is in force, and a pass that outlives it
//     writes nothing more.
//  3. Activate (apply-schema): in the transaction that records the new
//     generation, after verifying every row against the column under a
//     freeze a pass over the very promotions it activates completed in
//     (Armed), the fence is lifted and the
//     writer floor set to the new generation, only while that same freeze
//     is still in force; a Release, or a Release and a Freeze again, in
//     between makes the activation fail and the apply roll back. A write whose
//     snapshot predates the apply sees the freeze; any later one sees the
//     floor, and a process that loaded an earlier generation refuses to
//     write until it restarts, which the generation gate admits only on the
//     new declaration.
//
// Release lifts a freeze without activating anything, for a promotion that is
// abandoned or must be repaired first; the generation stays as it was.
//
// The CDC writer's marks check the same fence (Fence.CheckSQL), so the rows
// a backfill queued stay dirty until the promoted declaration is active.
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
		freeze_seq          BIGINT   NOT NULL DEFAULT 0,
		backfilled_seq      BIGINT   NOT NULL DEFAULT 0,
		backfilled_targets  TEXT COLLATE "C" NOT NULL DEFAULT '',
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
	// FreezeSeq numbers the freezes of the schema: each Freeze that raises a
	// lowered fence advances it, so a fence released and raised again is
	// told from the one a backfill pass and an activation were judged under.
	FreezeSeq int64
	// BackfilledSeq is the FreezeSeq of the last freeze a backfill pass
	// completed under (MarkBackfilled).
	BackfilledSeq int64
	// BackfilledTargets names the promotions that pass covered: the key
	// its caller derived from them (eavpromote.PassKey). An activation
	// requires the key of the promotions it activates (Armed), so a pass
	// over one declaration never arms the apply of another (R3-F2).
	BackfilledTargets string
}

// Frozen reports a raised fence.
func (s State) Frozen() bool { return s.FrozenAt != 0 }

const selectColumns = `schema_id, frozen_at, drain_ms, writer_floor, verified_generation, freeze_seq, backfilled_seq, backfilled_targets`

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
	states, err := pgx.CollectRows(rows, scanState)
	if err != nil {
		return nil, readError(registry, err)
	}
	out := make(map[int16]State, len(states))
	for _, s := range states {
		out[s.SchemaID] = s
	}
	return out, nil
}

// scanState scans one row of selectColumns.
func scanState(row pgx.CollectableRow) (State, error) {
	var s State
	err := row.Scan(&s.SchemaID, &s.FrozenAt, &s.DrainMillis, &s.WriterFloor, &s.VerifiedGeneration, &s.FreezeSeq, &s.BackfilledSeq,
		&s.BackfilledTargets)
	return s, err
}

func readError(registry string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return fmt.Errorf("the promotion state table %s does not exist; run init-db to create it (#742): %w", Table(registry), err)
	}
	return fmt.Errorf("read the promotion state table %s: %w", Table(registry), err)
}

// readSQL reads every column of the state table.
func readSQL(registry string) string {
	return fmt.Sprintf("SELECT %s FROM %s", selectColumns, Table(registry))
}
