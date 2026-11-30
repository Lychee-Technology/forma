package schemaledger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma"
)

// TestADrainStartsNoEarlierThanTheFreezeCommits (R1-F1): where a freeze
// excludes writers by its age (Aurora DSQL), the age is measured from a time
// no earlier than the freeze's commit. Here the freeze's transaction is slow
// to commit, longer than a whole drain, and a writer reads the schema
// unfrozen just before the commit. Measured from the freeze statement's own
// time (NOW(), the transaction's start) the drain would already be over at
// the commit, and a backfill page or the activation could commit while that
// writer is still in flight. Measured from StartDrain, neither matches the
// row until a whole drain after the commit, by which time the writer, which
// lives at most writerLife from its start as a DSQL transaction lives at most
// five minutes, has ended.
func TestADrainStartsNoEarlierThanTheFreezeCommits(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	const drain = int64(800)
	const writerLife = 600 * time.Millisecond

	freezeTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the freeze: %v", err)
	}
	defer func() { _ = freezeTx.Rollback(ctx) }()
	pending, err := BeginFreeze(ctx, freezeTx, registry, 9, 1, false)
	if err != nil {
		t.Fatalf("BeginFreeze: %v", err)
	}
	var statementAt int64
	if err := freezeTx.QueryRow(ctx, "SELECT "+nowMillisSQL).Scan(&statementAt); err != nil {
		t.Fatalf("read the freeze statement's time: %v", err)
	}
	time.Sleep(time.Duration(drain+200) * time.Millisecond)

	writer, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin the writer: %v", err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	writerStart := time.Now()
	if err := AdmitWriter(ctx, writer, registry, 9, 1, true, false); err != nil {
		t.Fatalf("a writer before the freeze commits: %v, want it admitted", err)
	}
	if err := freezeTx.Commit(ctx); err != nil {
		t.Fatalf("commit the freeze: %v", err)
	}
	var freeze Freeze
	if err := inTx(t, pool, func(tx pgx.Tx) (err error) { freeze, err = pending.StartDrain(ctx, tx, registry); return err }); err != nil {
		t.Fatalf("StartDrain: %v", err)
	}
	var committedAt int64
	if err := pool.QueryRow(ctx, "SELECT "+nowMillisSQL).Scan(&committedAt); err != nil {
		t.Fatalf("read the clock: %v", err)
	}
	if statementAt+drain > committedAt {
		t.Fatalf("the freeze statement at %d is not a whole drain older than its commit at %d: the case is not exercised", statementAt, committedAt)
	}
	if freeze.FrozenAt <= statementAt+drain {
		t.Fatalf("the drain started at %d, within a drain of the freeze statement at %d", freeze.FrozenAt, statementAt)
	}

	promoted := record(1, "h2", bound(1, "qty", forma.ValueTypeInteger, "integer_01"))
	promoted.Activates, promoted.DrainMillis = &freeze, drain
	for time.Since(writerStart) < writerLife {
		if err := inTx(t, pool, func(tx pgx.Tx) error { return freeze.Hold(ctx, tx, registry, drain) }); !errors.Is(err, ErrFreezeLost) {
			t.Fatalf("a backfill page's Hold %s after a writer was admitted = %v, want it refused", time.Since(writerStart), err)
		}
		if err := writeCommitted(t, pool, registry, promoted); !errors.Is(err, ErrFreezeLost) {
			t.Fatalf("the activation %s after a writer was admitted = %v, want it refused", time.Since(writerStart), err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("commit the writer: %v", err)
	}

	for {
		remaining, err := freeze.DrainRemaining(ctx, pool, drain)
		if err != nil {
			t.Fatalf("DrainRemaining: %v", err)
		}
		if remaining == 0 {
			break
		}
		time.Sleep(time.Duration(remaining) * time.Millisecond)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return freeze.Hold(ctx, tx, registry, drain) }); err != nil {
		t.Fatalf("Hold after the drain: %v", err)
	}
	if err := writeCommitted(t, pool, registry, promoted); err != nil {
		t.Fatalf("the activation after the drain: %v", err)
	}
}

// TestAPendingFreezeIsNotOneAStepCanActUnder: StartDrain takes the next
// freeze number, so no step matches the freeze under the number BeginFreeze
// answered, and a freeze taken over before its drain started cannot be
// drained or lowered by the run that raised it.
func TestAPendingFreezeIsNotOneAStepCanActUnder(t *testing.T) {
	pool, registry := fencedLedger(t)
	ctx := context.Background()
	begin := func() PendingFreeze {
		t.Helper()
		var pending PendingFreeze
		if err := inTx(t, pool, func(tx pgx.Tx) (err error) { pending, err = BeginFreeze(ctx, tx, registry, 9, 1, false); return err }); err != nil {
			t.Fatalf("BeginFreeze: %v", err)
		}
		return pending
	}
	pending := begin()
	var freeze Freeze
	if err := inTx(t, pool, func(tx pgx.Tx) (err error) { freeze, err = pending.StartDrain(ctx, tx, registry); return err }); err != nil {
		t.Fatalf("StartDrain: %v", err)
	}
	undrained := Freeze{SchemaID: pending.SchemaID, Generation: pending.Generation, Seq: pending.Seq, FrozenAt: freeze.FrozenAt}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return undrained.Hold(ctx, tx, registry, 0) }); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("Hold under the number BeginFreeze answered = %v, want ErrFreezeLost", err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { return freeze.Hold(ctx, tx, registry, 0) }); err != nil {
		t.Fatalf("Hold under the drained number: %v", err)
	}

	stale := begin()
	if _, err := freezeCommittedOn(t, pool, registry, 1, false); err != nil {
		t.Fatalf("a take-over: %v", err)
	}
	if err := inTx(t, pool, func(tx pgx.Tx) error { _, err := stale.StartDrain(ctx, tx, registry); return err }); !errors.Is(err, ErrFreezeLost) {
		t.Fatalf("StartDrain of a freeze taken over = %v, want ErrFreezeLost", err)
	}
	var lowered bool
	if err := inTx(t, pool, func(tx pgx.Tx) (err error) { lowered, err = stale.Release(ctx, tx, registry); return err }); err != nil || lowered {
		t.Fatalf("the stale freeze lowered the take-over's: %t, %v", lowered, err)
	}
}
