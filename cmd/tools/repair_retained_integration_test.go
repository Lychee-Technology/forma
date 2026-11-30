package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// dirtyVersion answers the version change_log queues the row at for the
// next flush, and false when the row is not queued.
func (pt *promotionTarget) dirtyVersion(t *testing.T, rowID uuid.UUID) (int64, bool) {
	t.Helper()
	var version *int64
	err := pt.pool.QueryRow(context.Background(), fmt.Sprintf(
		"SELECT MAX(changed_at) FROM %s WHERE schema_id = $1 AND row_id = $2 AND flushed_at = 0", quoteIdentifier(pt.opts.changeLog)),
		promotionSchemaID, rowID).Scan(&version)
	if err != nil {
		t.Fatalf("read the change log of %s: %v", rowID, err)
	}
	if version == nil {
		return 0, false
	}
	return *version, true
}

// markFlushed models a flush of every queued row, so a test can tell a row
// the repair queued again.
func (pt *promotionTarget) markFlushed(t *testing.T) {
	t.Helper()
	_, err := pt.pool.Exec(context.Background(), fmt.Sprintf("UPDATE %s SET flushed_at = changed_at WHERE flushed_at = 0", quoteIdentifier(pt.opts.changeLog)))
	if err != nil {
		t.Fatalf("mark the change log flushed: %v", err)
	}
}

func (pt *promotionTarget) validate(t *testing.T) (string, error) {
	t.Helper()
	var out strings.Builder
	validator := schemaConsistencyValidator{
		pool: pt.pool, schemaDir: pt.opts.schemaDir, schemaTable: pt.opts.schemaTable, eavTable: pt.opts.eavTable,
		widths: widthAuditOptions{entityMainTable: pt.opts.entityMain, changeLogTable: pt.opts.changeLog}, out: &out,
	}
	err := validator.run(context.Background())
	return out.String(), err
}

// TestRetainedRecordsAreRefusedReportedAndRepaired is the state a binding
// recorded without a backfill left (a release before apply-promotion): the
// attribute is bound and eav_data still holds its value.
//
//   - Behind a NULL column the row is refused, on a read and on an update
//     that would otherwise delete the record, the validator reports it, and
//     repair-retained moves it, advances the row's version and queues it.
//   - Beside a different column value the row is refused too, on a read and
//     on an unrelated update, which would otherwise replace the row's
//     eav_data records and delete the only copy of the record's value
//     (R1-F4). The validator and the repair report it, nothing overwrites the
//     column, and only an explicit --keep-column or --keep-record settles it.
//   - A record the column already holds is informational, and deleted only
//     with --delete-mirrored.
func TestRetainedRecordsAreRefusedReportedAndRepaired(t *testing.T) {
	pt := newPromotionTargetOn(t, ordersPromoted())
	em := pt.manager(t)
	behindNull := createOrder(t, em, map[string]any{"sku": "a"})
	conflicting := createOrder(t, em, map[string]any{"sku": "b", "qty": 5})
	mirrored := createOrder(t, em, map[string]any{"sku": "c", "qty": 6})
	pt.insertRecord(t, behindNull, 2, nil, 7)
	pt.insertRecord(t, conflicting, 2, nil, 9)
	pt.insertRecord(t, mirrored, 2, nil, 6)
	pt.markFlushed(t)
	before := pt.stored(t, behindNull)

	_, err := em.Get(context.Background(), getRequest(behindNull))
	if err == nil || !strings.Contains(err.Error(), "repair-retained") || !strings.Contains(err.Error(), "integer_01") {
		t.Fatalf("a read of the row behind a NULL column = %v, want a refusal naming repair-retained and the column", err)
	}
	if err := updateOrder(em, behindNull, map[string]any{"sku": "a2"}); err == nil {
		t.Fatalf("an unrelated update of the row succeeded: it would have deleted the record")
	}
	if s := pt.stored(t, behindNull); s.records != 1 || s.version != before.version {
		t.Fatalf("the refused update changed the row: %+v", s)
	}
	conflictBefore := pt.stored(t, conflicting)
	if _, err := em.Get(context.Background(), getRequest(conflicting)); err == nil || !strings.Contains(err.Error(), "holds 5 and the record holds 9") ||
		!strings.Contains(err.Error(), "--keep-column") {
		t.Fatalf("a read of the row with a conflicting record = %v, want a refusal naming both values and the resolution", err)
	}
	if err := updateOrder(em, conflicting, map[string]any{"sku": "b2"}); err == nil {
		t.Fatalf("an unrelated update of the conflicting row succeeded: it would have deleted the record")
	}
	if s := pt.stored(t, conflicting); s.records != 1 || s.version != conflictBefore.version || s.qty == nil || *s.qty != 5 {
		t.Fatalf("the refused update changed the conflicting row: %+v", s)
	}

	report, err := pt.validate(t)
	if err == nil {
		t.Fatalf("the validator passed over retained records the columns do not hold:\n%s", report)
	}
	for _, want := range []string{
		"- " + retainedUnheldCategory + ", in " + pt.opts.eavTable + ": schema=orders schema_id=100 attribute=qty row_id=" + behindNull.String() + ": main column integer_01 is NULL and the record holds 7",
		"- " + retainedUnheldCategory + ", in " + pt.opts.eavTable + ": schema=orders schema_id=100 attribute=qty row_id=" + conflicting.String() + ": main column integer_01 holds 5 and the record holds 9",
		"- " + retainedMirroredCategory + ", in " + pt.opts.eavTable + ": schema=orders schema_id=100 records=1",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("the validator's report lacks %q:\n%s", want, report)
		}
	}

	out, err := pt.repair(t, func(o *retainedRepairOptions) { o.dryRun = true })
	if err == nil || !strings.Contains(out, "1 record(s) moved") || pt.stored(t, behindNull).qty != nil {
		t.Fatalf("a dry run = %v, want the move counted and nothing written\n%s", err, out)
	}
	out, err = pt.repair(t)
	if err == nil || !strings.Contains(out, "1 record(s) moved") || !strings.Contains(out, conflicting.String()) {
		t.Fatalf("repair-retained = %v, want one record moved and the conflict listed\n%s", err, out)
	}
	after := pt.stored(t, behindNull)
	if after.qty == nil || *after.qty != 7 || after.version <= before.version || after.records != 1 {
		t.Fatalf("the repaired row stores %+v, want the column filled, a later version and the record kept", after)
	}
	if queued, ok := pt.dirtyVersion(t, behindNull); !ok || queued != after.version {
		t.Fatalf("the repaired row is queued at %d (%t), want its new version %d", queued, ok, after.version)
	}
	if _, ok := pt.dirtyVersion(t, mirrored); ok {
		t.Fatalf("a row the repair did not write was queued")
	}
	if got := getOrder(t, em, behindNull); fmt.Sprint(got["qty"]) != "7" {
		t.Fatalf("after the repair the row reads %v", got)
	}
	if s := pt.stored(t, conflicting); s.qty == nil || *s.qty != 5 || s.records != 1 {
		t.Fatalf("the repair changed the conflicting row: %+v", s)
	}

	settleTheConflictForTheRecord(t, pt, em, behindNull, mirrored, conflicting, conflictBefore.version)
}

// settleTheConflictForTheRecord is the rest of
// TestRetainedRecordsAreRefusedReportedAndRepaired: --delete-mirrored leaves
// the conflict, an update still cannot settle it, and --keep-record does.
func settleTheConflictForTheRecord(t *testing.T, pt *promotionTarget, em forma.EntityManager, behindNull, mirrored, conflicting uuid.UUID, version int64) {
	t.Helper()
	// --delete-mirrored removes the records the columns hold and leaves the
	// conflict, which an update still cannot settle.
	out, err := pt.repair(t, func(o *retainedRepairOptions) { o.deleteMirrored = true })
	if err == nil || !strings.Contains(out, "2 deleted") {
		t.Fatalf("repair-retained --delete-mirrored = %v\n%s", err, out)
	}
	if pt.stored(t, behindNull).records != 0 || pt.stored(t, mirrored).records != 0 || pt.stored(t, conflicting).records != 1 {
		t.Fatalf("--delete-mirrored left the wrong records")
	}
	if err := updateOrder(em, conflicting, map[string]any{"sku": "b2"}); err == nil || pt.stored(t, conflicting).records != 1 {
		t.Fatalf("an update after --delete-mirrored = %v: it must not delete the conflicting record", err)
	}

	// --keep-record settles the conflict for the record: its value moves into
	// the column, and the row is queued at its next version.
	out, err = pt.repair(t, func(o *retainedRepairOptions) { o.keepRecord = true; o.deleteMirrored = true })
	if err != nil || !strings.Contains(out, "1 record(s) moved") {
		t.Fatalf("repair-retained --keep-record = %v\n%s", err, out)
	}
	settled := pt.stored(t, conflicting)
	if settled.qty == nil || *settled.qty != 9 || settled.records != 0 || settled.version <= version {
		t.Fatalf("--keep-record stores %+v, want the record's 9 in the column, the record gone and a later version", settled)
	}
	if queued, ok := pt.dirtyVersion(t, conflicting); !ok || queued != settled.version {
		t.Fatalf("the settled row is queued at %d (%t), want its new version %d", queued, ok, settled.version)
	}
	if got := getOrder(t, em, conflicting); fmt.Sprint(got["qty"]) != "9" {
		t.Fatalf("after --keep-record the row reads %v", got)
	}
	if out, err := pt.repair(t); err != nil {
		t.Fatalf("repair-retained after the conflict was settled: %v\n%s", err, out)
	}
	if report, err := pt.validate(t); err != nil {
		t.Fatalf("the validator after the repair: %v\n%s", err, report)
	}
}

// TestKeepColumnSettlesAConflictForTheColumn: --keep-column deletes the
// conflicting record by the operator's choice, leaves the column and the
// row's version alone, and the row reads and updates again (R1-F4).
func TestKeepColumnSettlesAConflictForTheColumn(t *testing.T) {
	pt := newPromotionTargetOn(t, ordersPromoted())
	em := pt.manager(t)
	conflicting := createOrder(t, em, map[string]any{"sku": "b", "qty": 5})
	pt.insertRecord(t, conflicting, 2, nil, 9)
	before := pt.stored(t, conflicting)

	if _, err := pt.repair(t, func(o *retainedRepairOptions) { o.keepColumn = true; o.keepRecord = true }); err == nil {
		t.Fatalf("a repair asked to keep both the column and the record ran")
	}
	if pt.stored(t, conflicting).records != 1 {
		t.Fatalf("the refused repair deleted the record")
	}
	out, err := pt.repair(t, func(o *retainedRepairOptions) { o.keepColumn = true })
	if err != nil || !strings.Contains(out, "1 deleted") {
		t.Fatalf("repair-retained --keep-column = %v\n%s", err, out)
	}
	if s := pt.stored(t, conflicting); s.records != 0 || s.qty == nil || *s.qty != 5 || s.version != before.version {
		t.Fatalf("--keep-column stores %+v, want the column's 5 kept, the record gone and the version unchanged", s)
	}
	if err := updateOrder(em, conflicting, map[string]any{"sku": "b2"}); err != nil {
		t.Fatalf("update the settled row: %v", err)
	}
	if got := getOrder(t, em, conflicting); fmt.Sprint(got["qty"]) != "5" || got["sku"] != "b2" {
		t.Fatalf("the settled row reads %v", got)
	}
}

// TestARepairStopsWhenTheGenerationMoves: a repair judges a record against
// the binding its generation records, so a page commits only while that
// generation is active. An interrupted repair leaves the remaining rows
// refused, never half-moved, and a second run finishes them.
func TestARepairStopsWhenTheGenerationMoves(t *testing.T) {
	pt := newPromotionTargetOn(t, ordersPromoted())
	em := pt.manager(t)
	rows := make([]uuid.UUID, 3)
	for i := range rows {
		rows[i] = createOrder(t, em, map[string]any{"sku": fmt.Sprintf("s%d", i)})
		pt.insertRecord(t, rows[i], 2, nil, i+1)
	}
	other := t.TempDir()
	writeOrders(t, other, "{"+boundAttr("sku", 1, "text", "text_01")+","+boundAttr("qty", 2, "integer", "integer_01")+","+
		boundAttr("note", 3, "text", "text_02")+","+eavAttr("extra", 4, "text")+"}")

	var applyErr error
	out, err := pt.repair(t, func(o *retainedRepairOptions) {
		o.pageSize = 1
		o.afterPage = once(func() {
			var applied strings.Builder
			applyErr = applySchemas(context.Background(), pt.pool,
				ledgerToolOptions{schemaTable: pt.opts.schemaTable, schemaDir: other, entityMain: pt.opts.entityMain}, &applied)
		})
	})
	if applyErr != nil {
		t.Fatalf("the apply between two pages: %v", applyErr)
	}
	if !errors.Is(err, schemaledger.ErrGenerationConflict) {
		t.Fatalf("the repair across an apply = %v, want ErrGenerationConflict\n%s", err, out)
	}
	if s := pt.stored(t, rows[0]); s.qty == nil || *s.qty != 1 {
		t.Fatalf("the page before the apply stores %+v", s)
	}
	if s := pt.stored(t, rows[2]); s.qty != nil || s.records != 1 {
		t.Fatalf("a row after the interruption stores %+v, want it untouched", s)
	}
	pt.declare(t, "{"+boundAttr("sku", 1, "text", "text_01")+","+boundAttr("qty", 2, "integer", "integer_01")+","+
		boundAttr("note", 3, "text", "text_02")+","+eavAttr("extra", 4, "text")+"}")
	if out, err := pt.repair(t); err != nil {
		t.Fatalf("the second run: %v\n%s", err, out)
	}
	for i, row := range rows {
		if s := pt.stored(t, row); s.qty == nil || int(*s.qty) != i+1 {
			t.Fatalf("row %d stores %+v after the second run", i, s)
		}
	}
}
