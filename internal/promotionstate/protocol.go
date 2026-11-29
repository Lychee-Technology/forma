package promotionstate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma"
)

// ErrNotFrozen reports a schema whose fence is down, not yet drained, or
// not the freeze a step was judged under, where the step needs that very
// freeze in force; and a freeze no backfill pass over the promotions an
// activation would activate has completed under.
var ErrNotFrozen = errors.New("the schema's writers are not fenced")

// DrainFor answers how long a freeze on engine waits for the writes that
// began before it.
func DrainFor(engine forma.DatabaseEngine) time.Duration {
	if engine.Resolved() == forma.EngineAuroraDSQL {
		return DSQLDrain
	}
	return 0
}

// Freeze raises schemaID's fence, commits it and answers its FreezeSeq. On
// PostgreSQL it first takes the fence lock exclusively, so it commits only
// once every write that passed Fence.Check has ended. A schema already
// frozen keeps the time it was frozen at and its FreezeSeq, so a re-run does
// not restart the drain; a schema whose fence was lowered gets the next
// FreezeSeq, which no backfill pass has completed under yet.
func Freeze(ctx context.Context, db Beginner, engine forma.DatabaseEngine, registry string, schemaID int16) (int64, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin the freeze of schema id %d: %w", schemaID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if engine.Resolved() == forma.EnginePostgreSQL {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1, $2)", int32(lockClass), int32(schemaID)); err != nil {
			return 0, fmt.Errorf("wait for the writers of schema id %d: %w", schemaID, err)
		}
	}
	rows, err := tx.Query(ctx, freezeSQL(registry), schemaID, DrainFor(engine).Milliseconds())
	if err != nil {
		return 0, fmt.Errorf("freeze the writers of schema id %d: %w", schemaID, err)
	}
	seq, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, fmt.Errorf("freeze the writers of schema id %d: %w", schemaID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit the freeze of schema id %d: %w", schemaID, err)
	}
	return seq, nil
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

// Armed answers the FreezeSeq an activation of schemaID must find still in
// force when it commits (Activate): the schema is frozen, every write that
// began before the freeze has ended, and a backfill pass over exactly the
// promotions the activation activates, whose key is covered, completed
// under this very freeze (MarkBackfilled). It answers ErrNotFrozen
// otherwise. A pass judges and queues only the promotions it is given:
// one over another declaration of the schema, under the same freeze, never
// queued the rows of a promotion it did not cover, so it arms nothing else
// (R3-F2).
func Armed(ctx context.Context, q Querier, registry string, schemaID int16, covered string) (int64, error) {
	left, frozen, err := Remaining(ctx, q, registry, schemaID)
	if err != nil {
		return 0, err
	}
	if !frozen {
		return 0, fmt.Errorf("schema id %d is not frozen: %w", schemaID, ErrNotFrozen)
	}
	if left > 0 {
		return 0, fmt.Errorf("schema id %d was frozen too recently: a write that began before the freeze can commit for %s more: %w",
			schemaID, left.Round(time.Second), ErrNotFrozen)
	}
	state, err := Read(ctx, q, registry, schemaID)
	if err != nil {
		return 0, err
	}
	if state.BackfilledSeq != state.FreezeSeq {
		return 0, fmt.Errorf("schema id %d: no backfill pass has completed since its fence was raised (freeze %d): %w",
			schemaID, state.FreezeSeq, ErrNotFrozen)
	}
	if state.BackfilledTargets != covered {
		return 0, fmt.Errorf("schema id %d: the backfill pass completed under freeze %d covered the promotions [%s], "+
			"not the ones this declaration activates [%s]: %w", schemaID, state.FreezeSeq, state.BackfilledTargets, covered, ErrNotFrozen)
	}
	return state.FreezeSeq, nil
}

// WaitDrained waits until every write that began before schemaID's freeze
// has ended, sleeping on the database clock's answer, and answers
// ErrNotFrozen at once when the schema is not frozen.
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

// MarkBackfilled records that a backfill pass, which judged and wrote
// every row of the promotions whose key is covered, completed under freeze
// seq. It replaces the record of an earlier pass. It answers ErrNotFrozen,
// recording nothing, when that freeze is no longer in force: the fence was
// lowered during the pass, so a writer may have changed a row the pass had
// judged.
func MarkBackfilled(ctx context.Context, tx Execer, registry string, schemaID int16, seq int64, covered string) error {
	tag, err := tx.Exec(ctx, backfilledSQL(registry), schemaID, seq, covered)
	if err != nil {
		return fmt.Errorf("record the backfill pass of schema id %d: %w", schemaID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("schema id %d: the fence the backfill pass ran under (freeze %d) was lowered or raised again during it: %w",
			schemaID, seq, ErrNotFrozen)
	}
	return nil
}

// Release lowers schemaID's fence without activating anything, and reports
// whether it was raised. The caller commits tx. Activate and Release update
// the same row: on PostgreSQL the later one waits for the earlier and then
// finds the fence as it left it, and on Aurora DSQL the later commit fails.
func Release(ctx context.Context, tx Execer, registry string, schemaID int16) (bool, error) {
	tag, err := tx.Exec(ctx, releaseSQL(registry), schemaID)
	if err != nil {
		return false, fmt.Errorf("release the writers of schema id %d: %w", schemaID, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Activate lowers schemaID's fence and refuses every write of a process
// that loaded a generation before generation, in the transaction tx that
// records it. The caller commits tx. It updates the state only while freeze
// seq, the one Armed answered before the apply judged the rows, is still in
// force, and answers ErrNotFrozen otherwise: a Release, or a Release and a
// Freeze again, committed since, so a writer may have changed a row the
// apply judged, and the apply must roll back. On Aurora DSQL a Release that
// commits after tx began also fails tx's commit, since both write the row.
func Activate(ctx context.Context, tx Execer, registry string, schemaID int16, generation, seq int64) error {
	tag, err := tx.Exec(ctx, activateSQL(registry), schemaID, generation, seq)
	if err != nil {
		return fmt.Errorf("activate generation %d for the writers of schema id %d: %w", generation, schemaID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("schema id %d: the fence the apply judged its rows under (freeze %d) was lowered or raised again "+
			"before generation %d committed: %w", schemaID, seq, generation, ErrNotFrozen)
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

// freezeSQL raises the fence and answers its FreezeSeq. A fence already
// raised keeps its time and its FreezeSeq; a lowered one gets the next.
func freezeSQL(registry string) string {
	return fmt.Sprintf(`INSERT INTO %s AS s (schema_id, frozen_at, drain_ms, freeze_seq) VALUES ($1, %s, $2, 1)
ON CONFLICT (schema_id) DO UPDATE SET
  frozen_at = CASE WHEN s.frozen_at = 0 THEN EXCLUDED.frozen_at ELSE s.frozen_at END,
  freeze_seq = CASE WHEN s.frozen_at = 0 THEN s.freeze_seq + 1 ELSE s.freeze_seq END,
  drain_ms = GREATEST(s.drain_ms, EXCLUDED.drain_ms)
RETURNING freeze_seq`, Table(registry), nowMillis)
}

func remainingSQL(registry string) string {
	return fmt.Sprintf("SELECT GREATEST(frozen_at + drain_ms - %s, 0) FROM %s WHERE schema_id = $1 AND frozen_at <> 0", nowMillis, Table(registry))
}

func backfilledSQL(registry string) string {
	return fmt.Sprintf("UPDATE %s SET backfilled_seq = freeze_seq, backfilled_targets = $3 WHERE schema_id = $1 AND frozen_at <> 0 AND freeze_seq = $2",
		Table(registry))
}

func releaseSQL(registry string) string {
	return fmt.Sprintf("UPDATE %s SET frozen_at = 0, drain_ms = 0 WHERE schema_id = $1 AND frozen_at <> 0", Table(registry))
}

func activateSQL(registry string) string {
	return fmt.Sprintf(`UPDATE %s SET frozen_at = 0, drain_ms = 0, writer_floor = GREATEST(writer_floor, $2)
WHERE schema_id = $1 AND frozen_at <> 0 AND freeze_seq = $3`, Table(registry))
}

func markSQL(registry string) string {
	return fmt.Sprintf(`INSERT INTO %s (schema_id, verified_generation) VALUES ($1, $2)
ON CONFLICT (schema_id) DO UPDATE SET verified_generation = EXCLUDED.verified_generation`, Table(registry))
}
