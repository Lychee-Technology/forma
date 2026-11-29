package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
)

// The promotion tests run on schema orders (id 100): name is bound to
// text_01 throughout; status (text) and qty (integer) start EAV-only and the
// promoted declaration binds them to text_02 and integer_01.
var (
	promotionBefore = []string{boundAttr("name", 1, "text", "text_01"), eavAttr("qty", 2, "integer"), eavAttr("status", 3, "text")}
	promotionAfter  = []string{boundAttr("name", 1, "text", "text_01"), boundAttr("qty", 2, "integer", "integer_01"),
		boundAttr("status", 3, "text", "text_02")}
)

func newPromotionTarget(t *testing.T) *ledgerTarget {
	t.Helper()
	return newLedgerTarget(t, map[string]string{"orders": attrsFile(promotionBefore...)})
}

func (lt *ledgerTarget) promotionOpts(dryRun bool) ledgerToolOptions {
	return ledgerToolOptions{schemaTable: lt.opts.schemaTable, schemaDir: lt.opts.schemaDir, dryRun: dryRun,
		entityMain: lt.opts.entityMain, eavTable: lt.opts.eavTable, changeLog: lt.opts.changeLog}
}

func (lt *ledgerTarget) backfill(t *testing.T, dryRun bool) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := backfillPromotions(context.Background(), lt.pool, lt.promotionOpts(dryRun),
		eavpromote.Options{DryRun: dryRun, Batch: 2, Engine: forma.EnginePostgreSQL}, &out)
	return out.String(), err
}

func (lt *ledgerTarget) cleanup(t *testing.T, dryRun, adopt bool) (string, error) {
	t.Helper()
	return lt.cleanupWith(t, context.Background(), eavpromote.Options{DryRun: dryRun, Adopt: adopt, Batch: 2, Engine: forma.EnginePostgreSQL})
}

func (lt *ledgerTarget) cleanupWith(t *testing.T, ctx context.Context, run eavpromote.Options) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := cleanupPromotions(ctx, lt.pool, lt.promotionOpts(run.DryRun), run, &out)
	return out.String(), err
}

// state answers schema orders' promotion state.
func (lt *ledgerTarget) state(t *testing.T) promotionstate.State {
	t.Helper()
	s, err := promotionstate.Read(context.Background(), lt.pool, lt.opts.schemaTable, 100)
	if err != nil {
		t.Fatalf("read the promotion state: %v", err)
	}
	return s
}

// queued answers the change_log versions queued for the next flush, by row.
func (lt *ledgerTarget) queued(t *testing.T) map[uuid.UUID]int64 {
	t.Helper()
	rows, err := lt.pool.Query(context.Background(), fmt.Sprintf(
		"SELECT row_id, changed_at FROM %s WHERE schema_id = 100 AND flushed_at = 0", quoteIdentifier(lt.opts.changeLog)))
	if err != nil {
		t.Fatalf("read change_log: %v", err)
	}
	defer rows.Close()
	out := map[uuid.UUID]int64{}
	for rows.Next() {
		var id uuid.UUID
		var v int64
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out[id] = v
	}
	return out
}

// seedRecord inserts one eav_data record of row; a numeric value is its
// NUMERIC text.
func (lt *ledgerTarget) seedRecord(t *testing.T, row uuid.UUID, attrID int16, text, numeric *string) {
	t.Helper()
	query := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text, value_numeric) VALUES (100, $1, $2, '', $3, $4::numeric)",
		quoteIdentifier(lt.opts.eavTable))
	if _, err := lt.pool.Exec(context.Background(), query, row, attrID, text, numeric); err != nil {
		t.Fatalf("seed a record of attr %d on row %s: %v", attrID, row, err)
	}
}

func strp(s string) *string { return &s }

// records answers each row's record of attrID, rendered.
func (lt *ledgerTarget) records(t *testing.T, attrID int16) map[uuid.UUID]string {
	t.Helper()
	rows, err := lt.pool.Query(context.Background(), fmt.Sprintf(
		"SELECT row_id, COALESCE(value_text, value_numeric::text) FROM %s WHERE schema_id = 100 AND attr_id = $1", quoteIdentifier(lt.opts.eavTable)), attrID)
	if err != nil {
		t.Fatalf("read records: %v", err)
	}
	defer rows.Close()
	out := map[uuid.UUID]string{}
	for rows.Next() {
		var id uuid.UUID
		var v string
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out[id] = v
	}
	return out
}

// column answers one row's column, rendered, "NULL" for NULL.
func (lt *ledgerTarget) column(t *testing.T, row uuid.UUID, col string) string {
	t.Helper()
	var v *string
	query := fmt.Sprintf("SELECT %s::text FROM %s WHERE ltbase_row_id = $1", quoteIdentifier(col), quoteIdentifier(lt.opts.entityMain))
	if err := lt.pool.QueryRow(context.Background(), query, row).Scan(&v); err != nil {
		t.Fatalf("read %s of row %s: %v", col, row, err)
	}
	if v == nil {
		return "NULL"
	}
	return *v
}

func (lt *ledgerTarget) exec1(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := lt.pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// requireQueued requires each of written to be queued for the next flush,
// and none of untouched.
func (lt *ledgerTarget) requireQueued(t *testing.T, written, untouched []uuid.UUID) {
	t.Helper()
	queued := lt.queued(t)
	for _, row := range written {
		if queued[row] == 0 {
			t.Fatalf("row %s was written but not queued for the next flush: %v", row, queued)
		}
	}
	for _, row := range untouched {
		if _, ok := queued[row]; ok {
			t.Fatalf("row %s was not written but is queued: %v", row, queued)
		}
	}
}

func requireContains(t *testing.T, label, got string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Fatalf("%s lacks %q:\n%s", label, want, got)
		}
	}
}

// TestBackfillPromotionMirrorsTheRecordsBeforeApplyRecordsTheBinding walks
// the procedure end to end (#742). apply-schema refuses the promotion until
// every row's column mirrors its record; the backfill writes the image of
// each record (over a NULL column or another value), clears a value the row
// has no record of, lists a record it cannot move losslessly and leaves it,
// and keeps every record. Once the backfill is complete the apply records
// the binding, the old declaration no longer starts, and the cleanup
// deletes the records the columns hold.
func TestBackfillPromotionMirrorsTheRecordsBeforeApplyRecordsTheBinding(t *testing.T) {
	lt := newPromotionTarget(t)
	open := lt.seedMain(t, 100, map[string]any{"text_01": "a"})
	lt.seedRecord(t, open, 3, strp("open"), nil)
	lt.seedRecord(t, open, 2, nil, strp("5"))
	differs := lt.seedMain(t, 100, map[string]any{"text_02": "not the record"})
	lt.seedRecord(t, differs, 3, strp("closed"), nil)
	stray := lt.seedMain(t, 100, map[string]any{"text_02": "nobody's value"})
	fraction := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, fraction, 2, nil, strp("1001.5"))
	empty := lt.seedMain(t, 100, nil)
	other := lt.seedMain(t, 101, map[string]any{"text_02": "another schema's"})

	lt.declare(t, promotionAfter...)
	if err := lt.startOn(t, promotionAfter...); err == nil {
		t.Fatal("the promoted declaration must not start before apply-schema records it")
	}
	lt.requireRefused(t, 1, "schema orders (id 100): an EAV-to-bound promotion is refused unless the schema's writers are fenced",
		"backfill-promotion")

	out, err := lt.backfill(t, true)
	if err == nil || !strings.Contains(err.Error(), "dry run") {
		t.Fatalf("a dry run with work left must exit non-zero: %v\n%s", err, out)
	}
	if got := lt.column(t, open, "text_02"); got != "NULL" {
		t.Fatalf("a dry run wrote %q", got)
	}
	if lt.state(t).Frozen() || len(lt.queued(t)) != 0 {
		t.Fatalf("a dry run must neither fence nor queue: %+v", lt.state(t))
	}

	out, err = lt.backfill(t, false)
	if err == nil {
		t.Fatalf("the backfill must exit non-zero while a record cannot move\n%s", out)
	}
	requireContains(t, "backfill", out, "Fenced the writers of schema orders (id 100)", "overwrote 1 other value(s), cleared 1 stray value(s)",
		fmt.Sprintf("row %s: record the column cannot hold losslessly", fraction), "1001.5")
	if !lt.state(t).Frozen() {
		t.Fatal("the backfill must leave the schema's writers fenced")
	}
	// Every row the backfill wrote is queued for the next flush; the row it
	// left and the rows it found mirrored are not.
	lt.requireQueued(t, []uuid.UUID{open, differs, stray}, []uuid.UUID{fraction, empty, other})
	for row, want := range map[uuid.UUID]string{open: "open", differs: "closed", stray: "NULL", empty: "NULL", other: "another schema's"} {
		if got := lt.column(t, row, "text_02"); got != want {
			t.Fatalf("text_02 of row %s = %q, want %q", row, got, want)
		}
	}
	if got := lt.column(t, open, "integer_01"); got != "5" {
		t.Fatalf("integer_01 = %q, want 5", got)
	}
	if got := lt.column(t, fraction, "integer_01"); got != "NULL" {
		t.Fatalf("an unconvertible record must be left alone, column holds %q", got)
	}
	if n := len(lt.records(t, 3)); n != 2 {
		t.Fatalf("the backfill must keep every record, %d of status remain", n)
	}
	// A pass that left a row unmirrored is not complete: the apply refuses
	// until a pass completes under this freeze (R2-F2).
	lt.requireRefused(t, 1, "no backfill pass has completed since its fence was raised")

	// The repair: the operator decides the value while the writers are fenced.
	lt.exec1(t, fmt.Sprintf("UPDATE %s SET value_numeric = 1001 WHERE row_id = $1 AND attr_id = 2", quoteIdentifier(lt.opts.eavTable)), fraction)
	if out, err := lt.backfill(t, false); err != nil || !strings.Contains(out, "Every row mirrors its record") {
		t.Fatalf("backfill after the repair = %v\n%s", err, out)
	}
	if out, err := lt.backfill(t, false); err != nil || !strings.Contains(out, "wrote 0 image(s)") {
		t.Fatalf("a re-run must write nothing: %v\n%s", err, out)
	}
	lt.requireQueued(t, []uuid.UUID{fraction}, nil)
	lt.requireRecorded(t, 2)
	if s := lt.state(t); s.Frozen() || s.WriterFloor != 2 || s.VerifiedGeneration != 2 {
		t.Fatalf("after the apply the fence is down, the floor is generation 2 and generation 2 is verified: %+v", s)
	}
	if err := lt.startOn(t, promotionBefore...); err == nil {
		t.Fatal("the EAV-only declaration must not start once the binding is active")
	}
	if err := lt.startOn(t, promotionAfter...); err != nil {
		t.Fatalf("the promoted declaration must start: %v", err)
	}
	if out, err := lt.backfill(t, false); err != nil || !strings.Contains(out, "nothing to backfill") {
		t.Fatalf("after the apply nothing is pending: %v\n%s", err, out)
	}

	if out, err := lt.cleanup(t, true, false); err != nil || len(lt.records(t, 3)) != 2 {
		t.Fatalf("a dry-run cleanup must delete nothing: %v\n%s", err, out)
	}
	out, err = lt.cleanup(t, false, false)
	if err != nil {
		t.Fatalf("cleanup: %v\n%s", err, out)
	}
	if n := len(lt.records(t, 3)) + len(lt.records(t, 2)); n != 0 {
		t.Fatalf("the cleanup left %d record(s) the columns hold", n)
	}
	if got := lt.column(t, fraction, "integer_01"); got != "1001" {
		t.Fatalf("integer_01 = %q after the cleanup", got)
	}
}

// TestApplyRefusesAPromotionAWriteOutranAfterItsBackfill: a write that
// lands after the backfill without checking the fence (a process of a
// release before it; this release's writers are refused,
// TestPromotionFenceHoldsWritesAcrossVerificationAndActivation) leaves a row
// the column does not mirror, so apply-schema refuses until a re-run
// backfills it. The Unset's row is cleared, not resurrected.
func TestApplyRefusesAPromotionAWriteOutranAfterItsBackfill(t *testing.T) {
	lt := newPromotionTarget(t)
	cleared := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, cleared, 3, strp("open"), nil)
	updated := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, updated, 3, strp("open"), nil)
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill: %v\n%s", err, out)
	}

	lt.exec1(t, fmt.Sprintf("DELETE FROM %s WHERE row_id = $1 AND attr_id = 3", quoteIdentifier(lt.opts.eavTable)), cleared)
	lt.exec1(t, fmt.Sprintf("UPDATE %s SET value_text = 'shipped' WHERE row_id = $1 AND attr_id = 3", quoteIdentifier(lt.opts.eavTable)), updated)
	created := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, created, 3, strp("new"), nil)
	lt.requireRefused(t, 1, "refused while 3 row(s)", "1 column NULL beside a record",
		"1 column holds another value than the record", "1 column holds a value the row has no record of")

	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("re-run: %v\n%s", err, out)
	}
	for row, want := range map[uuid.UUID]string{cleared: "NULL", updated: "shipped", created: "new"} {
		if got := lt.column(t, row, "text_02"); got != want {
			t.Fatalf("text_02 of row %s = %q, want %q", row, got, want)
		}
	}
	lt.requireRecorded(t, 2)
}

// TestCleanupKeepsAndListsARecordTheColumnDoesNotHold: after activation a
// record the column does not hold is one a process on the EAV-only
// declaration wrote, or one a promotion recorded before #742 kept. No route
// serves it, so the cleanup keeps it, lists it and exits non-zero rather
// than delete it unseen, and the generation stays unverified. --adopt-retained
// writes a NULL column's record into it and queues the row for the next
// flush; a column that holds another value stays the attribute's value.
func TestCleanupKeepsAndListsARecordTheColumnDoesNotHold(t *testing.T) {
	lt := newPromotionTarget(t)
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill: %v\n%s", err, out)
	}
	lt.requireRecorded(t, 2)
	null := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, null, 3, strp("written by an old process"), nil)
	held := lt.seedMain(t, 100, map[string]any{"text_02": "the column's"})
	lt.seedRecord(t, held, 3, strp("another"), nil)
	mirrored := lt.seedMain(t, 100, map[string]any{"text_02": "same"})
	lt.seedRecord(t, mirrored, 3, strp("same"), nil)

	// The validator reports the two under the promotion's category, and the
	// mirrored one as informational.
	var report bytes.Buffer
	v := schemaConsistencyValidator{pool: lt.pool, schemaDir: lt.opts.schemaDir, schemaTable: lt.opts.schemaTable, eavTable: lt.opts.eavTable,
		widths: widthAuditOptions{changeLogTable: lt.opts.changeLog, entityMainTable: lt.opts.entityMain}, out: &report}
	if err := v.run(context.Background()); err == nil || !strings.Contains(err.Error(), "failed with 2 issue(s)") {
		t.Fatalf("validator = %v\n%s", err, report.String())
	}
	requireContains(t, "validator", report.String(),
		retainedLostCategory+" in "+lt.opts.eavTable+": schema=orders schema_id=100 attr_id=3 attribute=status column=text_02 row "+null.String()+": column NULL beside a record",
		"row "+held.String()+": column holds another value than the record; column holds the column's; record holds value_text \"another\"",
		retainedHeldCategory+" in "+lt.opts.eavTable+": schema=orders schema_id=100 attr_id=3 attribute=status column=text_02 rows=1")

	out, err := lt.cleanup(t, false, false)
	if err == nil || !strings.Contains(err.Error(), "2 retained record(s) the column does not hold were kept") {
		t.Fatalf("cleanup = %v\n%s", err, out)
	}
	requireContains(t, "cleanup", out, fmt.Sprintf("row %s: column NULL beside a record", null),
		fmt.Sprintf("row %s: column holds another value than the record", held), "deleted the record(s) of 1 row(s)")
	if got := lt.records(t, 3); len(got) != 2 || got[mirrored] != "" {
		t.Fatalf("records after the cleanup = %v", got)
	}
	if len(lt.queued(t)) != 0 {
		t.Fatalf("a cleanup that only deletes records the column holds changes no read, so it queues nothing: %v", lt.queued(t))
	}

	out, err = lt.cleanup(t, false, true)
	if err == nil || !strings.Contains(err.Error(), "1 retained record(s)") {
		t.Fatalf("adopting cleanup = %v\n%s", err, out)
	}
	if got := lt.column(t, null, "text_02"); got != "written by an old process" {
		t.Fatalf("the adopted record's column = %q", got)
	}
	if queued := lt.queued(t); len(queued) != 1 || queued[null] == 0 {
		t.Fatalf("the adopted row must be queued for the next flush, and only it: %v", queued)
	}
	if got := lt.column(t, held, "text_02"); got != "the column's" {
		t.Fatalf("an adopting cleanup must not overwrite a column, it holds %q", got)
	}
	if got := lt.records(t, 3); len(got) != 1 || got[held] != "another" {
		t.Fatalf("records after adopting = %v", got)
	}
}

// TestBackfillPromotionRefusesADeclarationApplyRefuses: a binding the
// ownership rule refuses names a column another attribute holds or held
// (#741), whose values the backfill must never touch.
func TestBackfillPromotionRefusesADeclarationApplyRefuses(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("name", 1, "text", "text_01"),
		eavAttr("status", 3, "text"), boundAttr("old", 4, "text", "text_02"))})
	row := lt.seedMain(t, 100, map[string]any{"text_02": "old's value"})
	lt.seedRecord(t, row, 3, strp("open"), nil)
	// old's entry is deleted by hand; the ledger still records it on text_02.
	lt.declare(t, boundAttr("name", 1, "text", "text_01"), boundAttr("status", 3, "text", "text_02"))
	out, err := lt.backfill(t, false)
	if err == nil || !strings.Contains(err.Error(), "nothing was backfilled") || !strings.Contains(err.Error(), "main column text_02") {
		t.Fatalf("backfill = %v\n%s", err, out)
	}
	if got := lt.column(t, row, "text_02"); got != "old's value" {
		t.Fatalf("text_02 = %q", got)
	}
}
