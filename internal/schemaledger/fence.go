package schemaledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The promotion fence (#742) keeps every writer off a schema while
// apply-promotion backfills it, and keeps a process that loaded a declaration
// from before the promotion off it for good. Its state is the three fence
// columns of the schema's registry row (ddl.go), beside the active
// generation, so each step is one conditional write of that row:
//
//	BeginFreeze   active = N                      sets frozen_at, next freeze_seq
//	StartDrain    active = N, frozen, seq = P     frozen_at = now, next freeze_seq
//	Freeze.Hold   active = N, frozen, seq = S     writes nothing new
//	Write (apply) active = N, not frozen          active = N+1
//	Write (promotion) active = N, frozen, seq = S active = N+1, floor = N+1, not frozen
//	Freeze.Release frozen, seq = S                not frozen, next freeze_seq
//
// PostgreSQL orders two of them through the row's lock; Aurora DSQL fails
// the later of two overlapping commits that write the row. Either way a step
// commits only if the state it named still held when it committed, which is
// what lets a backfill page and the activation both rely on "this freeze is
// still in force".
//
// Writers do not write the row. Each write transaction reads it (Admit), and
// a freeze makes that read sufficient in an engine's own way: on PostgreSQL
// the writer holds a shared advisory lock from before its read until it ends
// and BeginFreeze takes the lock exclusively, so a freeze commits only after
// every write that read the row unfrozen has ended. Aurora DSQL has no locks
// and a read conflicts with nothing, but it ends every transaction five
// minutes after it began, so a freeze there is in force only once its drain
// is DSQLDrainMillis old.
//
// The drain is measured from a time no earlier than the freeze's commit.
// NOW() is a transaction's start, so BeginFreeze's own statement time says
// nothing about when its commit became visible: a writer that began just
// before that commit read the row unfrozen, and lives up to five minutes
// from then. StartDrain therefore stamps frozen_at in a second transaction
// the caller begins only after BeginFreeze's committed, and takes the next
// freeze number with it, so Hold and the activation match only a freeze
// whose drain was stamped that way: a PendingFreeze has no Hold.

// Fence errors. A writer matches the first two; the control plane the rest.
var (
	// ErrWritesFrozen refuses a write of a schema apply-promotion is
	// backfilling. The write is safe to send again once the promotion
	// activates or is aborted.
	ErrWritesFrozen = errors.New("the schema is frozen for an EAV-to-bound promotion")
	// ErrWriterSuperseded refuses a write from a process that loaded a
	// generation from before the schema's last promotion, or cannot say
	// which generation it loaded: restart it on the promoted declaration.
	ErrWriterSuperseded = errors.New("the process loaded a declaration from before the schema's last EAV-to-bound promotion")
	// ErrSchemaFrozen refuses an apply while the schema is frozen.
	ErrSchemaFrozen = errors.New("the schema is frozen for an EAV-to-bound promotion; let apply-promotion finish, or lower the freeze with apply-promotion --abort")
	// ErrFreezeLost reports a step of a promotion whose freeze is no longer
	// the one in force: it was aborted, taken over by another run, or the
	// generation moved. The step wrote nothing.
	ErrFreezeLost = errors.New("the promotion freeze is no longer in force")
)

// DSQLDrainMillis is how old a freeze must be on Aurora DSQL before it
// excludes every writer: DSQL's five-minute transaction limit plus a margin
// for the gap between a freeze's statement and its commit.
const DSQLDrainMillis = 330_000

// writerLockClass is the first key of the fence's advisory lock; the schema
// id is the second. The CDC schema lock uses (schema id, schema id), and a
// schema id is a smallint, so a class above 32767 never meets it; the per-row
// write lock uses the single-bigint key space.
const writerLockClass = 0x464d5746

const (
	writerLockSQL = "SELECT pg_advisory_xact_lock_shared($1, $2)"
	freezeLockSQL = "SELECT pg_advisory_xact_lock($1, $2)"
	nowMillisSQL  = "(EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT"
)

// fenceHint is the remediation for a registry the fence's DDL has not
// reached.
const fenceHint = "run init-db, which adds the promotion fence columns to an existing registry " +
	"(on DSQL, the manual statements in docs/schema-evolution.md)"

func wrapFenceError(err error, registry string, what string) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == sqlstateUndefinedColumn {
		return fmt.Errorf("schema registry table %s has no promotion fence: %s: %w", registry, fenceHint, err)
	}
	return fmt.Errorf("failed to %s in schema registry table %s: %w", what, registry, err)
}

// FenceState is a schema's registry row as the fence reads it.
type FenceState struct {
	// Generation is the active generation, 0 when the schema has none.
	Generation int64
	// FrozenAt is non-zero while a freeze is in force: the epoch
	// milliseconds on the database clock its drain started at (StartDrain),
	// or BeginFreeze's statement time until then. It is 0 when the schema is
	// not frozen.
	FrozenAt int64
	// FreezeSeq counts the schema's freezes.
	FreezeSeq int64
	// Floor is the generation the schema's last promotion activated.
	Floor int64
}

// Frozen reports a freeze in force.
func (s FenceState) Frozen() bool { return s.FrozenAt != 0 }

// Admit answers why a process that loaded generation loaded of the schema
// may not write it, and nil when it may. known is false for a process that
// cannot say which generation it loaded, which is refused: it may store a
// promoted attribute in eav_data.
func (s FenceState) Admit(schemaID int16, loaded int64, known bool) error {
	switch {
	case s.Frozen():
		return fmt.Errorf("schema id %d: %w", schemaID, ErrWritesFrozen)
	case !known:
		return fmt.Errorf("schema id %d: this process has no generation the gate admitted for it: %w", schemaID, ErrWriterSuperseded)
	case loaded < s.Floor:
		return fmt.Errorf("schema id %d: this process loaded generation %d and the promotion recorded as generation %d bound an "+
			"attribute it stores in eav_data: %w", schemaID, loaded, s.Floor, ErrWriterSuperseded)
	}
	return nil
}

// ReadFence reads schemaID's fence state. An unregistered schema is an
// error.
func ReadFence(ctx context.Context, q Querier, registry string, schemaID int16) (FenceState, error) {
	t := TablesFor(registry)
	query := fmt.Sprintf("SELECT COALESCE(%s, 0), COALESCE(%s, 0), COALESCE(%s, 0), COALESCE(%s, 0) FROM %s WHERE schema_id = $1",
		PointerColumn, FrozenAtColumn, FreezeSeqColumn, WriterFloorColumn, t.Registry)
	rows, err := q.Query(ctx, query, schemaID)
	if err != nil {
		return FenceState{}, wrapFenceError(err, registry, "read the promotion fence")
	}
	state, err := pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (FenceState, error) {
		var s FenceState
		return s, row.Scan(&s.Generation, &s.FrozenAt, &s.FreezeSeq, &s.Floor)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return FenceState{}, fmt.Errorf("schema id %d is not registered in schema registry table %s", schemaID, registry)
	}
	if err != nil {
		return FenceState{}, wrapFenceError(err, registry, "read the promotion fence")
	}
	return state, nil
}

// AdmitWriter is a write transaction's check of schemaID's fence, sent on tx
// before the write locks its first row. locks says the engine has advisory
// locks: the transaction then takes the fence's shared lock first and keeps
// it until it ends, and must read at READ COMMITTED so the read that follows
// sees a freeze the lock waited for.
func AdmitWriter(ctx context.Context, tx Execer, registry string, schemaID int16, loaded int64, known, locks bool) error {
	if locks {
		if _, err := tx.Exec(ctx, writerLockSQL, int32(writerLockClass), int32(schemaID)); err != nil {
			return fmt.Errorf("take the promotion fence's writer lock of schema id %d: %w", schemaID, err)
		}
	}
	state, err := ReadFence(ctx, tx, registry, schemaID)
	if err != nil {
		return err
	}
	return state.Admit(schemaID, loaded, known)
}

// Freeze is one run's freeze of a schema whose drain has started: the state
// every later step of the run names. Only StartDrain answers one.
type Freeze struct {
	SchemaID int16
	// Generation is the active generation the freeze was raised under.
	Generation int64
	// Seq is the freeze's number, which only this run holds.
	Seq int64
	// FrozenAt is when the freeze's drain started: the start of a
	// transaction that began after the freeze had committed, so no writer
	// that read the schema unfrozen began after it.
	FrozenAt int64
}

// PendingFreeze is a freeze BeginFreeze raised. Once its transaction commits
// no writer is admitted, but writers admitted before that commit may still
// be in flight, so nothing may act under it before StartDrain.
type PendingFreeze struct {
	SchemaID   int16
	Generation int64
	Seq        int64
}

// BeginFreeze freezes schemaID while generation is its active generation,
// or takes over the freeze an earlier run left on it, and answers the freeze
// under its own number: no step of an earlier run matches the row again. It
// answers ErrGenerationConflict when another generation is active. locks
// says the engine has advisory locks; the statement then waits for every
// write in flight. The caller commits tx, then starts the drain with
// StartDrain on a transaction it begins after that commit.
func BeginFreeze(ctx context.Context, tx Execer, registry string, schemaID int16, generation int64, locks bool) (PendingFreeze, error) {
	if locks {
		if _, err := tx.Exec(ctx, freezeLockSQL, int32(writerLockClass), int32(schemaID)); err != nil {
			return PendingFreeze{}, fmt.Errorf("wait for the writes in flight on schema id %d: %w", schemaID, err)
		}
	}
	t := TablesFor(registry)
	update := fmt.Sprintf(`UPDATE %[1]s SET %[2]s = COALESCE(%[2]s, 0) + 1, %[3]s = COALESCE(%[3]s, %[4]s)
		WHERE schema_id = $1 AND %[5]s = $2 RETURNING %[2]s`,
		t.Registry, FreezeSeqColumn, FrozenAtColumn, nowMillisSQL, PointerColumn)
	rows, err := tx.Query(ctx, update, schemaID, generation)
	if err != nil {
		return PendingFreeze{}, wrapFenceError(err, registry, "freeze the schema")
	}
	seq, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if errors.Is(err, pgx.ErrNoRows) {
		return PendingFreeze{}, fmt.Errorf("schema id %d: generation %d is no longer active, so nothing was frozen: %w", schemaID, generation, ErrGenerationConflict)
	}
	if err != nil {
		return PendingFreeze{}, wrapFenceError(err, registry, "freeze the schema")
	}
	return PendingFreeze{SchemaID: schemaID, Generation: generation, Seq: seq}, nil
}

// StartDrain starts the drain of a freeze BeginFreeze committed: it stamps
// frozen_at with tx's start and takes the next freeze number, on condition
// that the freeze is still p's. tx must begin after BeginFreeze's
// transaction committed, so the stamp is no earlier than the moment the
// freeze became visible to writers, and a writer admitted before it began
// earlier still. It answers ErrFreezeLost when the freeze is no longer p's.
// A take-over waits a full drain again: the freeze it took over may never
// have been stamped.
func (p PendingFreeze) StartDrain(ctx context.Context, tx Execer, registry string) (Freeze, error) {
	t := TablesFor(registry)
	update := fmt.Sprintf(`UPDATE %[1]s SET %[2]s = %[2]s + 1, %[3]s = %[4]s
		WHERE schema_id = $1 AND %[5]s = $2 AND %[2]s = $3 AND %[3]s IS NOT NULL RETURNING %[2]s, %[3]s`,
		t.Registry, FreezeSeqColumn, FrozenAtColumn, nowMillisSQL, PointerColumn)
	rows, err := tx.Query(ctx, update, p.SchemaID, p.Generation, p.Seq)
	if err != nil {
		return Freeze{}, wrapFenceError(err, registry, "start the promotion freeze's drain")
	}
	freeze, err := pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (Freeze, error) {
		f := Freeze{SchemaID: p.SchemaID, Generation: p.Generation}
		return f, row.Scan(&f.Seq, &f.FrozenAt)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Freeze{}, fmt.Errorf("schema id %d: freeze %d of generation %d: %w", p.SchemaID, p.Seq, p.Generation, ErrFreezeLost)
	}
	if err != nil {
		return Freeze{}, wrapFenceError(err, registry, "start the promotion freeze's drain")
	}
	return freeze, nil
}

// Release lowers a freeze whose drain never started, as Freeze.Release
// does.
func (p PendingFreeze) Release(ctx context.Context, tx Execer, registry string) (bool, error) {
	return release(ctx, tx, registry, p.SchemaID, &p.Seq)
}

// Hold makes tx commit only while the freeze is in force and at least
// drainMillis old: it writes the schema's registry row on that condition and
// answers ErrFreezeLost when the row no longer matches. Every transaction
// that acts under the freeze sends it first. On PostgreSQL it then holds the
// row's lock, so an abort, a take-over and an apply wait for the
// transaction; on Aurora DSQL the later of the two commits fails.
func (f Freeze) Hold(ctx context.Context, tx Execer, registry string, drainMillis int64) error {
	t := TablesFor(registry)
	update := fmt.Sprintf(`UPDATE %[1]s SET %[2]s = %[2]s WHERE schema_id = $1 AND %[3]s = $2 AND %[2]s = $3
		AND %[4]s IS NOT NULL AND %[4]s + $4 <= %[5]s`,
		t.Registry, FreezeSeqColumn, PointerColumn, FrozenAtColumn, nowMillisSQL)
	tag, err := tx.Exec(ctx, update, f.SchemaID, f.Generation, f.Seq, drainMillis)
	if err != nil {
		return wrapFenceError(err, registry, "hold the promotion freeze")
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("schema id %d: freeze %d of generation %d: %w", f.SchemaID, f.Seq, f.Generation, ErrFreezeLost)
	}
	return nil
}

// DrainRemaining answers how many milliseconds remain before the freeze is
// drainMillis old on the database clock, and 0 once it is.
func (f Freeze) DrainRemaining(ctx context.Context, q Querier, drainMillis int64) (int64, error) {
	rows, err := q.Query(ctx, "SELECT "+nowMillisSQL)
	if err != nil {
		return 0, fmt.Errorf("read the database clock: %w", err)
	}
	now, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, fmt.Errorf("read the database clock: %w", err)
	}
	return max(f.FrozenAt+drainMillis-now, 0), nil
}

// Release lowers the freeze without activating anything and reports whether
// it did: false means the freeze was no longer this run's. The schema's
// freeze number advances, so a page of this run still in flight writes
// nothing after it.
func (f Freeze) Release(ctx context.Context, tx Execer, registry string) (bool, error) {
	return release(ctx, tx, registry, f.SchemaID, &f.Seq)
}

// ReleaseAny lowers whatever freeze is in force on schemaID and reports
// whether there was one: apply-promotion --abort, for a freeze an
// interrupted run left behind.
func ReleaseAny(ctx context.Context, tx Execer, registry string, schemaID int16) (bool, error) {
	return release(ctx, tx, registry, schemaID, nil)
}

func release(ctx context.Context, tx Execer, registry string, schemaID int16, seq *int64) (bool, error) {
	t := TablesFor(registry)
	update := fmt.Sprintf(`UPDATE %[1]s SET %[2]s = NULL, %[3]s = COALESCE(%[3]s, 0) + 1 WHERE schema_id = $1 AND %[2]s IS NOT NULL`,
		t.Registry, FrozenAtColumn, FreezeSeqColumn)
	args := []any{schemaID}
	if seq != nil {
		update += fmt.Sprintf(" AND %s = $2", FreezeSeqColumn)
		args = append(args, *seq)
	}
	tag, err := tx.Exec(ctx, update, args...)
	if err != nil {
		return false, wrapFenceError(err, registry, "lower the promotion freeze")
	}
	return tag.RowsAffected() == 1, nil
}

// HoldGeneration makes tx commit only while generation is schemaID's active
// generation and the schema is not frozen: repair-retained sends it first in
// every page, so the binding it judged a record against is still the active
// one when the page commits. It answers ErrGenerationConflict or
// ErrSchemaFrozen otherwise.
func HoldGeneration(ctx context.Context, tx Execer, registry string, schemaID int16, generation int64) error {
	t := TablesFor(registry)
	update := fmt.Sprintf(`UPDATE %[1]s SET %[2]s = %[2]s WHERE schema_id = $1 AND %[2]s = $2 AND %[3]s IS NULL`,
		t.Registry, PointerColumn, FrozenAtColumn)
	tag, err := tx.Exec(ctx, update, schemaID, generation)
	if err != nil {
		return wrapFenceError(err, registry, "hold the active generation")
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return unmatchedPointer(ctx, tx, registry, schemaID, generation)
}

// unmatchedPointer names why a conditional write that expected generation
// active and no freeze matched no row.
func unmatchedPointer(ctx context.Context, q Querier, registry string, schemaID int16, generation int64) error {
	state, err := ReadFence(ctx, q, registry, schemaID)
	if err != nil {
		return err
	}
	if state.Frozen() && state.Generation == generation {
		return fmt.Errorf("schema id %d: %w", schemaID, ErrSchemaFrozen)
	}
	return fmt.Errorf("schema id %d: expected active generation %s, found %s: %w",
		schemaID, fromLabel(generation), fromLabel(state.Generation), ErrGenerationConflict)
}
