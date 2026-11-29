package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/promotionstate"
)

// TestApplyRollsBackWhenItsFenceIsReleasedDuringIt is the release, write and
// apply interleaving (R2-F2). The apply judges every row under the freeze
// the backfill raised. A --release then commits before the apply records the
// generation, and a writer on the EAV-only declaration changes a row the
// apply has already judged. Whether the fence then stays down or a new
// freeze raises it again, the apply's activation finds that the freeze it
// judged under is no longer in force. It fails and rolls back, so the
// binding never activates over the column the write left stale. The next
// backfill pass then mirrors the write, and the apply activates.
//
// On PostgreSQL the judgement holds the state row (promotionstate.Armed),
// so a release waits for the apply instead
// (TestAReleaseDuringTheApplysJudgementWaitsForIt). On Aurora DSQL reads
// hold nothing and the release commits; the test models that by judging in
// a transaction it ends before the release, and activating in another.
func TestApplyRollsBackWhenItsFenceIsReleasedDuringIt(t *testing.T) {
	for _, refreeze := range []bool{false, true} {
		t.Run(fmt.Sprintf("refreeze=%t", refreeze), func(t *testing.T) {
			lt := newPromotionTarget(t)
			ctx := context.Background()
			row := lt.seedMain(t, 100, nil)
			lt.seedRecord(t, row, 3, strp("open"), nil)
			lt.declare(t, promotionAfter...)
			if out, err := lt.backfill(t, false); err != nil {
				t.Fatalf("backfill: %v\n%s", err, out)
			}

			opts := lt.promotionOpts(false)
			judge, err := lt.pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin the apply's judgement: %v", err)
			}
			armed := make(map[int16]int64)
			plans, refusals, err := planSchemas(ctx, judge, opts, armed)
			_ = judge.Rollback(ctx)
			if err != nil || len(refusals) != 0 || armed[100] == 0 {
				t.Fatalf("the apply's judgement = %v, %v, armed %v; want every row mirrored under a freeze", refusals, err, armed)
			}

			var out bytes.Buffer
			if err := releasePromotions(ctx, lt.pool, opts, &out); err != nil {
				t.Fatalf("release during the apply: %v\n%s", err, out.String())
			}
			write, err := lt.beginWrite(t, 1, row)
			if err != nil {
				t.Fatalf("a write after the release must pass the fence: %v", err)
			}
			lt.exec1Tx(t, write, fmt.Sprintf("UPDATE %s SET value_text = 'changed' WHERE row_id = $1 AND attr_id = 3",
				quoteIdentifier(lt.opts.eavTable)), row)
			if err := write.Commit(ctx); err != nil {
				t.Fatalf("commit the write: %v", err)
			}
			if refreeze {
				if _, err := promotionstate.Freeze(ctx, lt.pool, forma.EnginePostgreSQL, lt.opts.schemaTable, 100); err != nil {
					t.Fatalf("freeze again: %v", err)
				}
			}

			tx, err := lt.pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin the activation: %v", err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := recordPlans(ctx, tx, opts.schemaTable, plans, armed); !errors.Is(err, promotionstate.ErrNotFrozen) {
				t.Fatalf("the activation after a release = %v, want ErrNotFrozen", err)
			}
			_ = tx.Rollback(ctx)
			if n := lt.active(t, 100).Number; n != 1 {
				t.Fatalf("a rolled-back apply left generation %d active", n)
			}
			if s := lt.state(t); s.WriterFloor != 0 || s.Frozen() != refreeze {
				t.Fatalf("a rolled-back apply wrote the promotion state: %+v", s)
			}
			if got := lt.column(t, row, "text_02"); got != "open" {
				t.Fatalf("text_02 = %q before the next pass, want the value the first pass wrote", got)
			}

			if out, err := lt.backfill(t, false); err != nil {
				t.Fatalf("the next pass: %v\n%s", err, out)
			}
			if got := lt.column(t, row, "text_02"); got != "changed" {
				t.Fatalf("text_02 = %q after the next pass, want the write's value", got)
			}
			lt.requireRecorded(t, 2)
		})
	}
}

// TestAReleaseDuringTheApplysJudgementWaitsForIt (R4-F1): on PostgreSQL
// the apply's judgement writes the state row before it reads a row
// (promotionstate.Armed), so a --release that comes while the apply is
// judging waits for it. The apply then activates under the freeze it
// judged, and the release finds the fence down and lowers nothing.
func TestAReleaseDuringTheApplysJudgementWaitsForIt(t *testing.T) {
	lt := newPromotionTarget(t)
	ctx := context.Background()
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("open"), nil)
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill: %v\n%s", err, out)
	}
	opts := lt.promotionOpts(false)
	tx, err := lt.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the apply: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	armed := make(map[int16]int64)
	plans, refusals, err := planSchemas(ctx, tx, opts, armed)
	if err != nil || len(refusals) != 0 || armed[100] == 0 {
		t.Fatalf("the apply's judgement = %v, %v, armed %v", refusals, err, armed)
	}

	done := make(chan error, 1)
	var out bytes.Buffer
	go func() { done <- releasePromotions(ctx, lt.pool, opts, &out) }()
	lt.waitForLockWait(t, "frozen_at = 0")
	if _, err := recordPlans(ctx, tx, opts.schemaTable, plans, armed); err != nil {
		t.Fatalf("the activation after the judgement: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the apply: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("release: %v\n%s", err, out.String())
	}
	requireContains(t, "release", out.String(), "nothing to release")
	if s := lt.state(t); s.Frozen() || s.WriterFloor != 2 || lt.active(t, 100).Number != 2 {
		t.Fatalf("after the apply and the release: %+v, generation %d", s, lt.active(t, 100).Number)
	}
}

// TestReleaseAfterAnActivationWaitsAndLowersNothing: a --release that
// reaches the state row while an apply's activation holds it waits for the
// apply, then finds the fence the activation lowered and reports nothing
// released; the floor the activation raised stays.
func TestReleaseAfterAnActivationWaitsAndLowersNothing(t *testing.T) {
	lt := newPromotionTarget(t)
	ctx := context.Background()
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("open"), nil)
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill: %v\n%s", err, out)
	}
	opts := lt.promotionOpts(false)
	tx, err := lt.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the apply: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	armed := make(map[int16]int64)
	plans, refusals, err := planSchemas(ctx, tx, opts, armed)
	if err != nil || len(refusals) != 0 {
		t.Fatalf("the apply's judgement = %v, %v", refusals, err)
	}
	if _, err := recordPlans(ctx, tx, opts.schemaTable, plans, armed); err != nil {
		t.Fatalf("record the plans: %v", err)
	}

	done := make(chan error, 1)
	var out bytes.Buffer
	go func() { done <- releasePromotions(ctx, lt.pool, opts, &out) }()
	lt.waitForLockWait(t, "frozen_at = 0")
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the apply: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("release: %v\n%s", err, out.String())
	}
	requireContains(t, "release", out.String(), "nothing to release")
	if s := lt.state(t); s.Frozen() || s.WriterFloor != 2 || lt.active(t, 100).Number != 2 {
		t.Fatalf("after the apply and the release: %+v, generation %d", s, lt.active(t, 100).Number)
	}
}
