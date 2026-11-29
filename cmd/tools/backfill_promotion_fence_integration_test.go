package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/rowguard"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// beginWrite opens one write transaction of row as a data-plane process
// that loaded generation loaded makes it: the promotion fence check every
// write makes before its row lock (promotionstate.Fence.Check, which the
// repository's rowLocking runs), then the row's write lock
// (rowguard.VersionLockKey). It answers the fence's refusal, if any.
func (lt *ledgerTarget) beginWrite(t *testing.T, loaded int64, row uuid.UUID) (pgx.Tx, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := lt.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatalf("begin a write: %v", err)
	}
	fence := promotionstate.NewFence(forma.EnginePostgreSQL, lt.opts.schemaTable, func(int16) (int64, bool) { return loaded, true })
	if err := fence.Check(ctx, tx, 100); err != nil {
		_ = tx.Rollback(ctx)
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", rowguard.VersionLockKey(100, row)); err != nil {
		t.Fatalf("lock row %s: %v", row, err)
	}
	return tx, nil
}

// waitForLockWait waits, bounded, until a backend of the test database
// waits on a lock in a statement that names what: the fence or the page is
// queued behind an open write.
func (lt *ledgerTarget) waitForLockWait(t *testing.T, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := lt.pool.QueryRow(context.Background(),
			"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'",
			what).Scan(&n); err != nil {
			t.Fatalf("read pg_stat_activity: %v", err)
		}
		if n > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no backend queued on a lock in a statement naming %q", what)
}

// TestPromotionFenceHoldsWritesAcrossVerificationAndActivation is the
// enforced activation boundary (#742). An Unset in flight when the backfill
// starts holds the fence lock, so the fence waits for it and the backfill
// reads its commit: the cleared value is not resurrected (the interleaving
// the Unset ruling names, #684). From the fence to the apply every write of
// the schema is refused, on either declaration, so nothing lands between
// the verification and the activation. After the apply a process that
// loaded the EAV-only generation is refused, and one on the new generation
// writes.
func TestPromotionFenceHoldsWritesAcrossVerificationAndActivation(t *testing.T) {
	lt := newPromotionTarget(t)
	ctx := context.Background()
	cleared := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, cleared, 3, strp("open"), nil)
	kept := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, kept, 3, strp("kept"), nil)
	lt.declare(t, promotionAfter...)

	unset, err := lt.beginWrite(t, 1, cleared)
	if err != nil {
		t.Fatalf("a write before the fence must pass it: %v", err)
	}
	defer func() { _ = unset.Rollback(ctx) }()
	lt.exec1Tx(t, unset, fmt.Sprintf("DELETE FROM %s WHERE row_id = $1 AND attr_id = 3", quoteIdentifier(lt.opts.eavTable)), cleared)

	done := make(chan error, 1)
	var out bytes.Buffer
	go func() {
		done <- backfillPromotions(ctx, lt.pool, lt.promotionOpts(false), eavpromote.Options{Engine: forma.EnginePostgreSQL}, &out)
	}()
	lt.waitForLockWait(t, "pg_advisory_xact_lock")
	select {
	case err := <-done:
		t.Fatalf("the backfill must wait for the write in flight, it ended: %v\n%s", err, out.String())
	default:
	}
	if err := unset.Commit(ctx); err != nil {
		t.Fatalf("commit the unset: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("backfill: %v\n%s", err, out.String())
	}
	if got := lt.column(t, cleared, "text_02"); got != "NULL" {
		t.Fatalf("the backfill resurrected the cleared value: text_02 = %q", got)
	}

	// Between the verification and the activation, every write is refused.
	for _, loaded := range []int64{1, 2} {
		if _, err := lt.beginWrite(t, loaded, kept); !errors.Is(err, promotionstate.ErrWritesFrozen) {
			t.Fatalf("a write of a process on generation %d while the schema is fenced = %v, want ErrWritesFrozen", loaded, err)
		}
	}
	lt.requireRecorded(t, 2)
	if got := lt.column(t, kept, "text_02"); got != "kept" {
		t.Fatalf("text_02 = %q after the activation", got)
	}

	if _, err := lt.beginWrite(t, 1, kept); !errors.Is(err, promotionstate.ErrStaleGeneration) {
		t.Fatalf("a write of a process on the EAV-only generation after the activation = %v, want ErrStaleGeneration", err)
	}
	write, err := lt.beginWrite(t, 2, kept)
	if err != nil {
		t.Fatalf("a write of a process on the new generation must pass: %v", err)
	}
	_ = write.Rollback(ctx)
}

func (lt *ledgerTarget) exec1Tx(t *testing.T, tx pgx.Tx, query string, args ...any) {
	t.Helper()
	if _, err := tx.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// TestPromotionReleaseLowersTheFenceAndKeepsTheGeneration: a promotion
// abandoned before its apply lowers the fence with --release; the active
// generation and every eav_data record stay as they were, so the old
// declaration keeps reading them, and a later backfill fences again.
func TestPromotionReleaseLowersTheFenceAndKeepsTheGeneration(t *testing.T) {
	lt := newPromotionTarget(t)
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("open"), nil)
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill: %v\n%s", err, out)
	}
	var out bytes.Buffer
	if err := releasePromotions(context.Background(), lt.pool, lt.promotionOpts(false), &out); err != nil {
		t.Fatalf("release: %v\n%s", err, out.String())
	}
	requireContains(t, "release", out.String(), "Lowered the write fence of schema orders (id 100)")
	if lt.state(t).Frozen() || lt.active(t, 100).Number != 1 || lt.records(t, 3)[row] != "open" {
		t.Fatalf("after the release: state %+v, generation %d, records %v", lt.state(t), lt.active(t, 100).Number, lt.records(t, 3))
	}
	write, err := lt.beginWrite(t, 1, row)
	if err != nil {
		t.Fatalf("a write after the release must pass: %v", err)
	}
	_ = write.Rollback(context.Background())
	lt.requireRefused(t, 1, "refused unless the schema's writers are fenced")
}

// TestPromotionPageWaitsForAWriterOfItsRow: a page takes the lock every
// writer of its rows takes before it reads them, so an adopting cleanup that
// runs while the bound declaration's writers run (the repair of an upgrade)
// waits for an update in flight and judges its commit: it never writes a
// record's image over the value the update wrote.
func TestPromotionPageWaitsForAWriterOfItsRow(t *testing.T) {
	lt := newPromotionTarget(t)
	ctx := context.Background()
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill: %v\n%s", err, out)
	}
	lt.requireRecorded(t, 2)
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("retained"), nil)

	update, err := lt.beginWrite(t, 2, row)
	if err != nil {
		t.Fatalf("begin the update: %v", err)
	}
	defer func() { _ = update.Rollback(ctx) }()
	lt.exec1Tx(t, update, fmt.Sprintf("UPDATE %s SET text_02 = 'updated' WHERE ltbase_row_id = $1", quoteIdentifier(lt.opts.entityMain)), row)
	lt.exec1Tx(t, update, fmt.Sprintf("DELETE FROM %s WHERE row_id = $1 AND attr_id = 3", quoteIdentifier(lt.opts.eavTable)), row)

	type result struct {
		out string
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := lt.cleanup(t, false, true)
		done <- result{out, err}
	}()
	lt.waitForLockWait(t, "pg_advisory_xact_lock")
	if err := update.Commit(ctx); err != nil {
		t.Fatalf("commit the update: %v", err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("cleanup: %v\n%s", r.err, r.out)
	}
	if got := lt.column(t, row, "text_02"); got != "updated" {
		t.Fatalf("the cleanup wrote over the update: text_02 = %q", got)
	}
}

// TestUpgradeGatesStartupUntilARepairVerifiesTheRetainedRecords is the
// upgrade past a promotion recorded before #742 (#742): the release that
// recorded it read a retained record behind a NULL column, and this one
// reads the column alone, so no process of this release starts until a
// repair has moved every such record. A repair interrupted midway leaves
// the generation unverified and the rows it had not reached as they were,
// their records still readable by the earlier release; a re-run finishes
// it, queues each adopted row for the next flush, and marks the generation.
func TestUpgradeGatesStartupUntilARepairVerifiesTheRetainedRecords(t *testing.T) {
	lt := newPromotionTarget(t)
	var rows []uuid.UUID
	for i := range 3 {
		row := lt.seedMain(t, 100, nil)
		lt.seedRecord(t, row, 3, strp(fmt.Sprintf("value %d", i)), nil)
		rows = append(rows, row)
	}
	// The earlier release recorded the promotion with no backfill and no
	// verification mark.
	lt.recordAsEarlierRelease(t, nil, promotionAfter...)
	err := lt.startOn(t, promotionAfter...)
	if !errors.Is(err, schemaledger.ErrUnverified) || !strings.Contains(err.Error(), "backfill-promotion --cleanup") {
		t.Fatalf("start before the repair = %v, want ErrUnverified naming the repair", err)
	}

	// The repair fails on its second page.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pages := 0
	interrupted := eavpromote.Options{Adopt: true, Batch: 1, Engine: forma.EnginePostgreSQL, Now: func() time.Time {
		if pages++; pages == 2 {
			cancel()
		}
		return time.Now()
	}}
	if out, err := lt.cleanupWith(t, ctx, interrupted); err == nil {
		t.Fatalf("the interrupted repair must fail\n%s", out)
	}
	if err := lt.startOn(t, promotionAfter...); !errors.Is(err, schemaledger.ErrUnverified) {
		t.Fatalf("start after an interrupted repair = %v, want ErrUnverified", err)
	}
	records := lt.records(t, 3)
	adopted := 0
	for i, row := range rows {
		switch got := lt.column(t, row, "text_02"); {
		case got == fmt.Sprintf("value %d", i) && records[row] == "":
			adopted++
		case got != "NULL" || records[row] != fmt.Sprintf("value %d", i):
			t.Fatalf("row %s the repair did not reach must keep its record and its NULL column: text_02 %q, records %v", row, got, records)
		}
	}
	if adopted != 1 {
		t.Fatalf("the interrupted repair adopted %d row(s), want the first page's one", adopted)
	}

	out, err := lt.cleanup(t, false, true)
	if err != nil {
		t.Fatalf("repair: %v\n%s", err, out)
	}
	requireContains(t, "repair", out, "generation 2 is verified")
	if err := lt.startOn(t, promotionAfter...); err != nil {
		t.Fatalf("start after the repair: %v", err)
	}
	queued := lt.queued(t)
	for i, row := range rows {
		if got := lt.column(t, row, "text_02"); got != fmt.Sprintf("value %d", i) || queued[row] == 0 {
			t.Fatalf("row %s: text_02 = %q, queued %v", row, got, queued)
		}
	}
	if n := len(lt.records(t, 3)); n != 0 {
		t.Fatalf("the repair left %d record(s)", n)
	}
}

// TestPromotionToASystemColumnIsRefusedAndItsRecordsKeepTheGenerationUnverified
// (#742): a system column holds the row's own value, so binding an EAV-only
// attribute to one is refused by apply-schema and backfill-promotion. A
// ledger that recorded such a binding before keeps the attribute's records,
// which no route serves: the validator reports each, and the repair lists
// them and leaves the generation unverified, so no process of this release
// starts on it until a person decides them.
func TestPromotionToASystemColumnIsRefusedAndItsRecordsKeepTheGenerationUnverified(t *testing.T) {
	before := append(append([]string(nil), promotionBefore...), eavAttr("stamp", 5, "bigint"))
	after := append(append([]string(nil), promotionBefore...), boundAttr("stamp", 5, "bigint", "ltbase_created_at"))
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(before...)})
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 5, nil, strp("1700000000000"))

	lt.declare(t, after...)
	lt.requireRefused(t, 1, "attribute stamp (id 5)", "system column ltbase_created_at", "No lossless migration exists")
	if out, err := lt.backfill(t, false); err == nil || !strings.Contains(err.Error(), "nothing was backfilled") {
		t.Fatalf("backfill = %v\n%s", err, out)
	}

	lt.recordAsEarlierRelease(t, nil, after...)
	var report bytes.Buffer
	v := schemaConsistencyValidator{pool: lt.pool, schemaDir: lt.opts.schemaDir, schemaTable: lt.opts.schemaTable, eavTable: lt.opts.eavTable,
		widths: widthAuditOptions{changeLogTable: lt.opts.changeLog, entityMainTable: lt.opts.entityMain}, out: &report}
	if err := v.run(context.Background()); err == nil {
		t.Fatalf("the validator must fail on the alias's record\n%s", report.String())
	}
	requireContains(t, "validator", report.String(), retainedAliasCategory+" in "+lt.opts.eavTable+
		": schema=orders schema_id=100 attr_id=5 attribute=stamp column=ltbase_created_at row "+row.String())

	out, err := lt.cleanup(t, false, true)
	if err == nil || !strings.Contains(err.Error(), "1 retained record(s)") {
		t.Fatalf("repair = %v\n%s", err, out)
	}
	requireContains(t, "repair", out, "attribute stamp (id 5) column ltbase_created_at: 1 row(s) hold an eav_data record", "row "+row.String())
	if err := lt.startOn(t, after...); !errors.Is(err, schemaledger.ErrUnverified) {
		t.Fatalf("start on the alias = %v, want ErrUnverified", err)
	}
}
