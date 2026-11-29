//go:build e2e

package production

import (
	"context"
	"testing"

	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/compaction"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemaledger/ledgertest"
)

const republishRetiredProps = `{
    "name": { "type": "string" },
    "value": { "type": "number" },
    "rank": { "type": "integer" }
  }`

const republishRetiredAttrs = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text", "retired": true },
  "rank": { "attributeID": 4, "valueType": "integer" }
}
`

// TestPromotionRepairRepublishesARowFlushedFromANullColumn (#742): a
// promotion recorded before #742, with no backfill, left a row's value in
// eav_data while its bound column was NULL, and a flush after it exported
// the row from that NULL column. The repair (backfill-promotion --cleanup
// --adopt-retained) writes the record into the column, and because it
// queues the row for the next flush, every route answers the value: before
// the flush (the row is dirty, so the hot tier serves it), after the flush
// and after compaction. Without the queueing the DuckDB route would keep
// serving the published NULL through every later flush and compaction.
func TestPromotionRepairRepublishesARowFlushedFromANullColumn(t *testing.T) {
	ctx := context.Background()
	v1 := writeSimpleSchemaDir(t, backfillProps, backfillV1Attrs)
	v2 := writeSimpleSchemaDir(t, backfillProps, backfillV2Attrs)
	lc := &promotionLifecycle{env: NewEnv(t, SharedCluster(t), WithSchemaDir(v1)), schema: DefaultSchemaFixtures()[0]}
	lc.create(ctx, t, "unflushed at the old promotion", "p-1", 1)
	lc.create(ctx, t, "unflushed at the old promotion, too", "p-2", 2)

	// The promotion as a release before #742 recorded it: no backfill.
	if err := lc.env.ForceEvolveSchema(ctx, v2); err != nil {
		t.Fatalf("record the promotion as an earlier release did: %v", err)
	}
	mustFlush(ctx, t, lc.env)

	tables := eavpromote.Tables{EntityMain: lc.env.Tables.EntityMain, EAV: lc.env.Tables.EAVData, ChangeLog: lc.env.Tables.ChangeLog}
	active, ok, err := schemaledger.ReadActive(ctx, lc.env.Pool, lc.env.Tables.SchemaRegistry, lc.schema.ID)
	if err != nil || !ok {
		t.Fatalf("read the active generation: ok=%t err=%v", ok, err)
	}
	for _, target := range eavpromote.Bound(lc.schema.Name, active, nil) {
		report, err := eavpromote.Cleanup(ctx, lc.env.Pool, tables, target, eavpromote.Options{Adopt: true, Engine: forma.EnginePostgreSQL})
		if err != nil || report.Kept() != 0 {
			t.Fatalf("repair %s: %v, %s", target, err, report.Summary())
		}
	}
	lc.requireNoRecords(ctx, t)
	lc.check(ctx, t, "repaired, unflushed")

	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "repaired and flushed")

	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "repair to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "repaired and compacted into base")

	lc.update(ctx, t, lc.rows[0], forma.EntityOperation{Updates: map[string]any{"name": "an unrelated update"}})
	lc.check(ctx, t, "after an unrelated update")
}

// TestPromotionBackfillRepublishesARowFlushedWhileItsAttributeWasRetired
// (#742): an attribute retired while its rows were flushed is not exported,
// so their parquet copies lack it. Declared again, bound, it is promoted:
// the backfill writes each retained record into the column and queues the
// row, so after the activation every route answers the value, through the
// flush and through compaction.
func TestPromotionBackfillRepublishesARowFlushedWhileItsAttributeWasRetired(t *testing.T) {
	ctx := context.Background()
	v1 := writeSimpleSchemaDir(t, backfillProps, backfillV1Attrs)
	retired := writeSimpleSchemaDir(t, republishRetiredProps, republishRetiredAttrs)
	v2 := writeSimpleSchemaDir(t, backfillProps, backfillV2Attrs)
	lc := &promotionLifecycle{env: NewEnv(t, SharedCluster(t), WithSchemaDir(v1)), schema: DefaultSchemaFixtures()[0]}
	lc.create(ctx, t, "written before the retirement", "r-1", 1)
	if err := lc.env.EvolveSchema(ctx, retired); err != nil {
		t.Fatalf("retire status: %v", err)
	}
	mustFlush(ctx, t, lc.env)

	targets := lc.pending(ctx, t, v2)
	if len(targets) != 2 {
		t.Fatalf("pending promotions = %v, want status (retired) and rank", targets)
	}
	tables := eavpromote.Tables{EntityMain: lc.env.Tables.EntityMain, EAV: lc.env.Tables.EAVData, ChangeLog: lc.env.Tables.ChangeLog}
	for _, target := range targets {
		if _, err := eavpromote.Backfill(ctx, lc.env.Pool, tables, target, eavpromote.Options{Engine: forma.EnginePostgreSQL}); err != nil {
			t.Fatalf("backfill %s: %v", target, err)
		}
		if report := lc.verify(ctx, t, tables, target); report.Unmirrored() != 0 {
			t.Fatalf("%s: after the backfill %d row(s) do not mirror: %s", target, report.Unmirrored(), report.Summary())
		}
	}
	if err := lc.env.EvolveSchema(ctx, v2); err != nil {
		t.Fatalf("evolve to the promoted declaration: %v", err)
	}
	lc.check(ctx, t, "promoted, unflushed")

	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "promoted and flushed")

	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "promotion to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "promoted and compacted into base")
}

// TestPromotionRepublishWorkSurvivesAFlushBeforeTheApply (R2-F3): the
// backfill queues the rows of an attribute reactivated after its
// retirement while the old declaration, which still retires it, is active.
// A flush between the backfill and the apply would export those rows
// without the attribute and consume their entries. The promotion's write
// fence holds the flush's marks back, so the entries stay dirty, and the
// first flush after the activation exports them from the column. Every
// route then answers the value through that flush and through compaction.
func TestPromotionRepublishWorkSurvivesAFlushBeforeTheApply(t *testing.T) {
	ctx := context.Background()
	v1 := writeSimpleSchemaDir(t, backfillProps, backfillV1Attrs)
	retired := writeSimpleSchemaDir(t, republishRetiredProps, republishRetiredAttrs)
	v2 := writeSimpleSchemaDir(t, backfillProps, backfillV2Attrs)
	lc := &promotionLifecycle{env: NewEnv(t, SharedCluster(t), WithSchemaDir(v1)), schema: DefaultSchemaFixtures()[0]}
	lc.create(ctx, t, "written before the retirement", "r-1", 1)
	if err := lc.env.EvolveSchema(ctx, retired); err != nil {
		t.Fatalf("retire status: %v", err)
	}
	mustFlush(ctx, t, lc.env)

	seq, err := promotionstate.Freeze(ctx, lc.env.Pool, forma.EnginePostgreSQL, lc.env.Tables.SchemaRegistry, lc.schema.ID)
	if err != nil {
		t.Fatalf("fence the schema's writers: %v", err)
	}
	tables := eavpromote.Tables{EntityMain: lc.env.Tables.EntityMain, EAV: lc.env.Tables.EAVData, ChangeLog: lc.env.Tables.ChangeLog}
	for _, target := range lc.pending(ctx, t, v2) {
		report, err := eavpromote.Backfill(ctx, lc.env.Pool, tables, target, eavpromote.Options{Engine: forma.EnginePostgreSQL})
		if err != nil {
			t.Fatalf("backfill %s: %v", target, err)
		}
		if target.Republish && report.Requeued+report.Written[eavpromote.Missing] == 0 {
			t.Fatalf("%s: the backfill queued no row of a reactivated attribute: %s", target, report.Summary())
		}
	}

	// The flush between the backfill and the apply runs on the declaration
	// that still retires status.
	flush, err := lc.env.RunFlush(ctx)
	if err != nil {
		t.Fatalf("flush before the apply: %v", err)
	}
	if flush.UnflushedAfter == 0 {
		t.Fatal("a flush under the promotion's fence consumed the rows the backfill queued")
	}

	if err := lc.env.EvolveSchema(ctx, v2); err != nil {
		t.Fatalf("evolve to the promoted declaration: %v", err)
	}
	active, ok, err := schemaledger.ReadActive(ctx, lc.env.Pool, lc.env.Tables.SchemaRegistry, lc.schema.ID)
	if err != nil || !ok {
		t.Fatalf("read the active generation: ok=%t err=%v", ok, err)
	}
	tx, err := lc.env.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the activation: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := promotionstate.Activate(ctx, tx, lc.env.Tables.SchemaRegistry, lc.schema.ID, active.Number, seq); err != nil {
		t.Fatalf("activate generation %d: %v", active.Number, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the activation: %v", err)
	}
	lc.check(ctx, t, "promoted, its republish work still queued")

	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "promoted and flushed after the activation")

	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "promotion to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "promoted and compacted into base")
}

// reactivateRetiredAttrs retires status while it is bound to text_02, as an
// earlier release could record it after a promotion with no backfill.
const reactivateRetiredAttrs = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text", "column_binding": { "col_name": "text_02" }, "retired": true },
  "rank": { "attributeID": 4, "valueType": "integer", "column_binding": { "col_name": "integer_01" } }
}
`

// TestUpgradeRepairOfARetiredBoundAttributeSurvivesItsReactivation (R2-F4)
// is the legacy history end to end. An earlier release promoted status
// without a backfill, which left the row's record behind a NULL column, and
// then retired it while bound. The deployment upgrades (no verification
// mark). The repair judges the retired attribute too and adopts its record
// into the column, so when status is declared again with the same binding,
// every route answers the value: before the flush, after an unrelated
// update (which deletes any record under a bound attribute's id), after the
// flush and after compaction.
func TestUpgradeRepairOfARetiredBoundAttributeSurvivesItsReactivation(t *testing.T) {
	ctx := context.Background()
	v1 := writeSimpleSchemaDir(t, backfillProps, backfillV1Attrs)
	v2 := writeSimpleSchemaDir(t, backfillProps, backfillV2Attrs)
	retired := writeSimpleSchemaDir(t, republishRetiredProps, reactivateRetiredAttrs)
	lc := &promotionLifecycle{env: NewEnv(t, SharedCluster(t), WithSchemaDir(v1)), schema: DefaultSchemaFixtures()[0]}
	lc.create(ctx, t, "written before the earlier release's promotion", "legacy", 1)
	for _, dir := range []string{v2, retired} {
		if err := lc.env.ForceEvolveSchema(ctx, dir); err != nil {
			t.Fatalf("record %s as an earlier release did: %v", dir, err)
		}
	}
	registry := lc.env.Tables.SchemaRegistry
	if err := ledgertest.Unverify(ctx, lc.env.Pool, registry, lc.schema.ID); err != nil {
		t.Fatalf("model the upgrade: %v", err)
	}

	active, ok, err := schemaledger.ReadActive(ctx, lc.env.Pool, registry, lc.schema.ID)
	if err != nil || !ok {
		t.Fatalf("read the active generation: ok=%t err=%v", ok, err)
	}
	held, err := schemaledger.ReadHolders(ctx, lc.env.Pool, registry, lc.schema.ID)
	if err != nil {
		t.Fatalf("read the recorded bindings: %v", err)
	}
	tables := eavpromote.Tables{EntityMain: lc.env.Tables.EntityMain, EAV: lc.env.Tables.EAVData, ChangeLog: lc.env.Tables.ChangeLog}
	judged := false
	for _, target := range eavpromote.Bound(lc.schema.Name, active, held) {
		judged = judged || target.Meta.AttributeName == "status"
		report, err := eavpromote.Cleanup(ctx, lc.env.Pool, tables, target, eavpromote.Options{Adopt: true, Engine: forma.EnginePostgreSQL})
		if err != nil || report.Kept() != 0 {
			t.Fatalf("repair %s: %v, %s", target, err, report.Summary())
		}
	}
	if !judged {
		t.Fatal("the repair did not judge the retired status")
	}
	lc.requireNoRecords(ctx, t)

	if err := lc.env.EvolveSchema(ctx, v2); err != nil {
		t.Fatalf("declare status again: %v", err)
	}
	lc.check(ctx, t, "declared again, unflushed")
	lc.update(ctx, t, lc.rows[0], forma.EntityOperation{Updates: map[string]any{"name": "an unrelated update"}})
	lc.check(ctx, t, "after an unrelated update")
	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "declared again and flushed")
	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "reactivation to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "declared again and compacted into base")
}
