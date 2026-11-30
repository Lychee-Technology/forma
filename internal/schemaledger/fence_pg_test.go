package schemaledger

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
)

// inTx runs body in one committed transaction.
func inTx(t *testing.T, pool *pgxpool.Pool, body func(tx pgx.Tx) error) error {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := body(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return nil
}

// freezeCommitted raises a freeze as apply-promotion does: BeginFreeze in
// one committed transaction, then StartDrain in a second one.
func freezeCommitted(t *testing.T, pool *pgxpool.Pool, registry string, generation int64) (Freeze, error) {
	t.Helper()
	return freezeCommittedOn(t, pool, registry, generation, true)
}

func freezeCommittedOn(t *testing.T, pool *pgxpool.Pool, registry string, generation int64, locks bool) (Freeze, error) {
	t.Helper()
	var pending PendingFreeze
	err := inTx(t, pool, func(tx pgx.Tx) error {
		var err error
		pending, err = BeginFreeze(context.Background(), tx, registry, 9, generation, locks)
		return err
	})
	if err != nil {
		return Freeze{}, err
	}
	var freeze Freeze
	err = inTx(t, pool, func(tx pgx.Tx) error {
		var err error
		freeze, err = pending.StartDrain(context.Background(), tx, registry)
		return err
	})
	return freeze, err
}

func fenceOf(t *testing.T, pool *pgxpool.Pool, registry string) FenceState {
	t.Helper()
	state, err := ReadFence(context.Background(), pool, registry, 9)
	if err != nil {
		t.Fatalf("ReadFence: %v", err)
	}
	return state
}

// fencedLedger is a ledger whose schema has generation 1 with one EAV-only
// attribute.
func fencedLedger(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	pool, registry := ledgerFixture(t)
	if err := writeCommitted(t, pool, registry, record(0, "h1", eav(1, "qty", forma.ValueTypeInteger))); err != nil {
		t.Fatalf("record generation 1: %v", err)
	}
	return pool, registry
}

// TestFenceTransitions walks the registry row through a promotion: every
// step is a conditional write of the row, and matches only the state it
// names.
func TestFenceTransitions(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	if state := fenceOf(t, pool, registry); state != (FenceState{Generation: 1}) {
		t.Fatalf("an untouched schema reads %+v", state)
	}
	if _, err := freezeCommitted(t, pool, registry, 7); !errors.Is(err, ErrGenerationConflict) {
		t.Fatalf("a freeze under a generation that is not active = %v, want ErrGenerationConflict", err)
	}
	first, err := freezeCommitted(t, pool, registry, 1)
	if err != nil || first.Seq != 2 || first.FrozenAt == 0 {
		t.Fatalf("BeginFreeze = %+v, %v", first, err)
	}
	// Frozen: no writer writes, whatever it loaded, and no apply records.
	if err := fenceOf(t, pool, registry).Admit(9, 1, true); !errors.Is(err, ErrWritesFrozen) {
		t.Fatalf("Admit while frozen = %v", err)
	}
	if err := writeCommitted(t, pool, registry, record(1, "h2", eav(1, "qty", forma.ValueTypeInteger))); !errors.Is(err, ErrSchemaFrozen) {
		t.Fatalf("an apply while frozen = %v, want ErrSchemaFrozen", err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return HoldGeneration(ctx, tx, registry, 9, 1) }); !errors.Is(err, ErrSchemaFrozen) {
		t.Fatalf("HoldGeneration while frozen = %v, want ErrSchemaFrozen", err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return first.Hold(ctx, tx, registry, 0) }); err != nil {
		t.Fatalf("Hold under the freeze in force: %v", err)
	}

	// A second run takes the freeze over: its own number, a drain of its
	// own, and the first run holds nothing any more.
	time.Sleep(5 * time.Millisecond)
	second, err := freezeCommitted(t, pool, registry, 1)
	if err != nil || second.Seq != 4 || second.FrozenAt <= first.FrozenAt {
		t.Fatalf("a take-over = %+v, %v, want freeze 4 draining from after %d", second, err, first.FrozenAt)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return first.Hold(ctx, tx, registry, 0) }); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("Hold under a freeze that was taken over = %v, want ErrFreezeLost", err)
	}
	promoted := record(1, "h2", bound(1, "qty", forma.ValueTypeInteger, "integer_01"))
	promoted.Activates = &first
	if err := writeCommitted(t, pool, registry, promoted); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("an activation under a freeze that was taken over = %v, want ErrFreezeLost", err)
	}
	var lowered bool
	if err := inTx(t, pool, func(tx pgx.Tx) (err error) { lowered, err = first.Release(ctx, tx, registry); return err }); err != nil || lowered {
		t.Fatalf("the first run lowered the second's freeze: %t, %v", lowered, err)
	}

	// The second run activates: generation 2, the floor at 2, no freeze.
	promoted.Activates = &second
	if err := writeCommitted(t, pool, registry, promoted); err != nil {
		t.Fatalf("the activation: %v", err)
	}
	state := fenceOf(t, pool, registry)
	if state.Generation != 2 || state.Floor != 2 || state.Frozen() || state.FreezeSeq != 4 {
		t.Fatalf("after the activation the fence reads %+v", state)
	}
	if err := state.Admit(9, 1, true); !errors.Is(err, ErrWriterSuperseded) {
		t.Fatalf("Admit of a process on generation 1 = %v, want ErrWriterSuperseded", err)
	}
	if err := state.Admit(9, 2, false); !errors.Is(err, ErrWriterSuperseded) {
		t.Fatalf("Admit of a process that knows no generation = %v, want ErrWriterSuperseded", err)
	}
	if err := state.Admit(9, 2, true); err != nil {
		t.Fatalf("Admit of a process on generation 2: %v", err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return second.Hold(ctx, tx, registry, 0) }); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("Hold after the activation = %v, want ErrFreezeLost", err)
	}
	// An apply after the promotion leaves the floor where the promotion set it.
	if err := writeCommitted(t, pool, registry, record(2, "h3", bound(1, "qty", forma.ValueTypeInteger, "integer_01"))); err != nil {
		t.Fatalf("an apply after the promotion: %v", err)
	}
	if state := fenceOf(t, pool, registry); state.Generation != 3 || state.Floor != 2 {
		t.Fatalf("after a later apply the fence reads %+v", state)
	}
}

// TestAReleasedFreezeCannotActivateEvenWhenFrozenAgain: an abort followed by
// a new freeze of the same generation is another freeze. The run that was
// aborted backfilled before writers wrote again, so its activation must not
// match the row.
func TestAReleasedFreezeCannotActivateEvenWhenFrozenAgain(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	aborted, err := freezeCommitted(t, pool, registry, 1)
	if err != nil {
		t.Fatalf("BeginFreeze: %v", err)
	}
	var lowered bool
	if err := inTx(t, pool, func(tx pgx.Tx) (err error) { lowered, err = ReleaseAny(ctx, tx, registry, 9); return err }); err != nil || !lowered {
		t.Fatalf("ReleaseAny = %t, %v", lowered, err)
	}
	if state := fenceOf(t, pool, registry); state.Frozen() || state.Admit(9, 1, true) != nil {
		t.Fatalf("after the abort the fence reads %+v", state)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) (err error) { lowered, err = ReleaseAny(ctx, tx, registry, 9); return err }); err != nil || lowered {
		t.Fatalf("a second ReleaseAny = %t, %v, want nothing to lower", lowered, err)
	}
	again, err := freezeCommitted(t, pool, registry, 1)
	if err != nil || again.Seq <= aborted.Seq {
		t.Fatalf("the next freeze = %+v, %v, want a later number than %d", again, err, aborted.Seq)
	}
	promoted := record(1, "h2", bound(1, "qty", forma.ValueTypeInteger, "integer_01"))
	promoted.Activates = &aborted
	if err := writeCommitted(t, pool, registry, promoted); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("the aborted run's activation = %v, want ErrFreezeLost", err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return aborted.Hold(ctx, tx, registry, 0) }); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("the aborted run's Hold = %v, want ErrFreezeLost", err)
	}
	if state := fenceOf(t, pool, registry); state.Generation != 1 || !state.Frozen() {
		t.Fatalf("the fence reads %+v, want generation 1 frozen by the second run", state)
	}
}

// TestAFreezeIsInForceOnlyOnceItHasDrained: where a freeze excludes writers
// by its age (Aurora DSQL), neither a page nor the activation matches the
// row before the drain has passed on the database clock.
func TestAFreezeIsInForceOnlyOnceItHasDrained(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	freeze, err := freezeCommittedOn(t, pool, registry, 1, false)
	if err != nil {
		t.Fatalf("freeze: %v", err)
	}
	const drain = int64(600)
	if remaining, err := freeze.DrainRemaining(ctx, pool, drain); err != nil || remaining <= 0 || remaining > drain {
		t.Fatalf("DrainRemaining = %d, %v", remaining, err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return freeze.Hold(ctx, tx, registry, drain) }); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("Hold before the drain = %v, want it refused", err)
	}
	promoted := record(1, "h2", bound(1, "qty", forma.ValueTypeInteger, "integer_01"))
	promoted.Activates, promoted.DrainMillis = &freeze, drain
	if err := writeCommitted(t, pool, registry, promoted); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("an activation before the drain = %v, want it refused", err)
	}
	time.Sleep(time.Duration(drain+100) * time.Millisecond)
	if remaining, err := freeze.DrainRemaining(ctx, pool, drain); err != nil || remaining != 0 {
		t.Fatalf("DrainRemaining after the drain = %d, %v", remaining, err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return freeze.Hold(ctx, tx, registry, drain) }); err != nil {
		t.Fatalf("Hold after the drain: %v", err)
	}
	if err := writeCommitted(t, pool, registry, promoted); err != nil {
		t.Fatalf("the activation after the drain: %v", err)
	}
}

// TestAFreezeWaitsForAWriterThatReadTheFenceUnfrozen is the PostgreSQL
// exclusion: a writer keeps the fence's shared lock until it ends, and the
// freeze takes it exclusively, so the freeze commits only after every write
// that read the schema unfrozen has ended, and a write that asks afterwards
// reads it frozen.
func TestAFreezeWaitsForAWriterThatReadTheFenceUnfrozen(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	writer, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin the writer: %v", err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if err := AdmitWriter(ctx, writer, registry, 9, 1, true, true); err != nil {
		t.Fatalf("AdmitWriter before any freeze: %v", err)
	}
	frozen := make(chan error, 1)
	go func() {
		_, err := freezeCommitted(t, pool, registry, 1)
		frozen <- err
	}()
	select {
	case err := <-frozen:
		t.Fatalf("the freeze committed while an admitted writer was in flight: %v", err)
	case <-time.After(400 * time.Millisecond):
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("commit the writer: %v", err)
	}
	if err := <-frozen; err != nil {
		t.Fatalf("the freeze after the writer ended: %v", err)
	}
	late, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin the late writer: %v", err)
	}
	defer func() { _ = late.Rollback(ctx) }()
	if err := AdmitWriter(ctx, late, registry, 9, 1, true, true); !errors.Is(err, ErrWritesFrozen) {
		t.Fatalf("AdmitWriter after the freeze = %v, want ErrWritesFrozen", err)
	}
}

// TestFenceNamesTheUpgradeStep: a registry the fence's columns have not
// reached refuses a write with the remedy, rather than admitting it.
func TestFenceNamesTheUpgradeStep(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	for _, column := range FenceColumns {
		if _, err := pool.Exec(ctx, "ALTER TABLE "+registry+" DROP COLUMN "+column); err != nil {
			t.Fatalf("drop %s: %v", column, err)
		}
	}
	err := inTx(t, pool, func(tx pgx.Tx) error { return AdmitWriter(ctx, tx, registry, 9, 1, true, true) })
	if err == nil || !errorMentions(err, "has no promotion fence", "init-db") {
		t.Fatalf("AdmitWriter on a registry without the fence = %v, want the upgrade step named", err)
	}
}

func errorMentions(err error, wants ...string) bool {
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			return false
		}
	}
	return true
}
