//go:build e2e

package production

import (
	"context"
	"testing"

	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/compaction"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/schemaledger"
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
	for _, target := range eavpromote.Bound(lc.schema.Name, active) {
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
