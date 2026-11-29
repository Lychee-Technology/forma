//go:build e2e

package production

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/google/uuid"

	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/compaction"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

const backfillProps = `{
    "name": { "type": "string" },
    "value": { "type": "number" },
    "status": { "type": "string" },
    "rank": { "type": "integer" }
  }`

const backfillV1Attrs = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text" },
  "rank": { "attributeID": 4, "valueType": "integer" }
}
`

const backfillV2Attrs = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text", "column_binding": { "col_name": "text_02" } },
  "rank": { "attributeID": 4, "valueType": "integer", "column_binding": { "col_name": "integer_01" } }
}
`

// promotionRow is one entity of the promotion lifecycle: want holds the
// promoted attributes' current values, a missing key being absent.
type promotionRow struct {
	label string
	id    uuid.UUID
	want  map[string]any
}

type promotionLifecycle struct {
	env    *Env
	schema SchemaRef
	rows   []*promotionRow
}

// TestPromotionBackfillAnswersAlikeOnEveryRouteAndTier is #742's end-to-end
// acceptance. Rows are written under the EAV-only declaration of status
// (text) and rank (integer): two flushed to parquet before the promotion,
// two still unflushed when it happens, a flushed row updated while
// unflushed, and a row whose status an Unset cleared. The backfill copies
// each record into its column, apply's verification passes, and the binding
// activates. From then on Get and Query on the PostgreSQL route and Query
// on the DuckDB route answer each row's values, through filters on the
// promoted attributes, once the unflushed rows flush from the column, after
// a compaction promotes the tiers into base, after the cleanup deletes the
// records, and after a write under the new declaration.
func TestPromotionBackfillAnswersAlikeOnEveryRouteAndTier(t *testing.T) {
	ctx := context.Background()
	v1 := writeSimpleSchemaDir(t, backfillProps, backfillV1Attrs)
	v2 := writeSimpleSchemaDir(t, backfillProps, backfillV2Attrs)
	lc := &promotionLifecycle{env: NewEnv(t, SharedCluster(t), WithSchemaDir(v1)), schema: DefaultSchemaFixtures()[0]}

	flushed1 := lc.create(ctx, t, "flushed", "f-1", 1)
	lc.create(ctx, t, "flushed, kept", "f-2", 2)
	mustFlush(ctx, t, lc.env)
	lc.create(ctx, t, "unflushed", "h-1", 3)
	cleared := lc.create(ctx, t, "unflushed, status cleared", "h-2", 4)
	lc.update(ctx, t, flushed1, forma.EntityOperation{Updates: map[string]any{"status": "f-1-updated", "rank": float64(10)}})
	lc.update(ctx, t, cleared, forma.EntityOperation{UpdateOps: []forma.UpdateOp{forma.Unset("status")}})
	lc.check(ctx, t, "EAV-only")

	// The cutover, every writer stopped: the backfill, the apply's
	// verification, the apply, the restart on the new declaration.
	targets := lc.pending(ctx, t, v2)
	if len(targets) != 2 {
		t.Fatalf("pending promotions = %v, want status and rank", targets)
	}
	tables := eavpromote.Tables{EntityMain: lc.env.Tables.EntityMain, EAV: lc.env.Tables.EAVData, ChangeLog: lc.env.Tables.ChangeLog}
	for _, target := range targets {
		if report := lc.verify(ctx, t, tables, target); report.Unmirrored() == 0 {
			t.Fatalf("%s: before the backfill no row mirrors, verification found %s", target, report.Summary())
		}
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
	lc.check(ctx, t, "promoted, two rows unflushed")

	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "promoted, flushed from the columns")

	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "promotion to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "promoted, compacted into base")

	for _, target := range targets {
		report, err := eavpromote.Cleanup(ctx, lc.env.Pool, tables, target, eavpromote.Options{Engine: forma.EnginePostgreSQL})
		if err != nil || report.Kept() != 0 || report.Deleted == 0 {
			t.Fatalf("cleanup %s: %v, %s, deleted %d", target, err, report.Summary(), report.Deleted)
		}
	}
	lc.requireNoRecords(ctx, t)
	lc.check(ctx, t, "records cleaned up")

	lc.update(ctx, t, flushed1, forma.EntityOperation{Updates: map[string]any{"rank": float64(11)}})
	lc.check(ctx, t, "written under the promoted declaration")
	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "written and flushed")
}

func (lc *promotionLifecycle) create(ctx context.Context, t *testing.T, label, status string, rank int) *promotionRow {
	t.Helper()
	rec, err := lc.env.EntityManager().Create(ctx, &forma.EntityOperation{
		EntityIdentifier: forma.EntityIdentifier{SchemaName: lc.schema.Name},
		Type:             forma.OperationCreate,
		Data:             map[string]any{"name": label, "value": float64(rank), "status": status, "rank": float64(rank)},
	})
	if err != nil {
		t.Fatalf("create the %s row: %v", label, err)
	}
	r := &promotionRow{label: label, id: rec.RowID, want: map[string]any{"status": status, "rank": float64(rank)}}
	lc.rows = append(lc.rows, r)
	return r
}

// update applies op to r through the public API and folds it into r.want.
func (lc *promotionLifecycle) update(ctx context.Context, t *testing.T, r *promotionRow, op forma.EntityOperation) {
	t.Helper()
	op.EntityIdentifier = forma.EntityIdentifier{SchemaName: lc.schema.Name, RowID: r.id}
	op.Type = forma.OperationUpdate
	if _, err := lc.env.EntityManager().Update(ctx, &op); err != nil {
		t.Fatalf("update the %s row: %v", r.label, err)
	}
	for k, v := range op.Updates {
		r.want[k] = v
	}
	for _, u := range op.UpdateOps {
		delete(r.want, u.Attribute)
	}
}

// pending plans the declaration in schemaDir against the active generation
// as apply-schema does, and answers its promotions.
func (lc *promotionLifecycle) pending(ctx context.Context, t *testing.T, schemaDir string) []eavpromote.Target {
	t.Helper()
	decl, _, err := schemameta.ReadDeclaration(schemaDir, lc.schema.Name, lc.schema.ID)
	if err != nil {
		t.Fatalf("read the promoted declaration: %v", err)
	}
	registry := lc.env.Tables.SchemaRegistry
	active, ok, err := schemaledger.ReadActive(ctx, lc.env.Pool, registry, lc.schema.ID)
	if err != nil || !ok {
		t.Fatalf("read the active generation: ok=%t err=%v", ok, err)
	}
	held, err := schemaledger.ReadHolders(ctx, lc.env.Pool, registry, lc.schema.ID)
	if err != nil {
		t.Fatalf("read the recorded bindings: %v", err)
	}
	plan := schemaledger.PlanApply(active, held, decl)
	if refusals := plan.Refusals(); len(refusals) > 0 {
		t.Fatalf("apply refuses the promoted declaration: %v", refusals)
	}
	return eavpromote.Pending(plan, active)
}

func (lc *promotionLifecycle) verify(ctx context.Context, t *testing.T, tables eavpromote.Tables, target eavpromote.Target) eavpromote.Report {
	t.Helper()
	report, err := eavpromote.Verify(ctx, lc.env.Pool, tables, target)
	if err != nil {
		t.Fatalf("verify %s: %v", target, err)
	}
	return report
}

func (lc *promotionLifecycle) requireNoRecords(ctx context.Context, t *testing.T) {
	t.Helper()
	var n int
	query := fmt.Sprintf("SELECT count(*) FROM %s WHERE schema_id = $1 AND attr_id IN (3, 4)", lc.env.Tables.EAVData)
	if err := lc.env.Pool.QueryRow(ctx, query, lc.schema.ID).Scan(&n); err != nil {
		t.Fatalf("count the promoted attributes' records: %v", err)
	}
	if n != 0 {
		t.Fatalf("%d record(s) of the promoted attributes remain after the cleanup", n)
	}
}

// check requires every route to answer each row's promoted values: Get,
// an unfiltered Query on both routes, and on both routes an equals filter on
// each row's status and rank and an is_null filter on status.
func (lc *promotionLifecycle) check(ctx context.Context, t *testing.T, stage string) {
	t.Helper()
	for _, r := range lc.rows {
		rec, err := lc.env.EntityManager().Get(ctx, &forma.QueryRequest{SchemaName: lc.schema.Name, RowID: &r.id})
		if err != nil {
			t.Fatalf("%s: Get the %s row: %v", stage, r.label, err)
		}
		lc.compare(t, stage+" Get", r, jsonNormalizedAttrs(t, rec.Attributes))
	}
	for _, route := range absenceRoutes {
		label := stage + " " + route.name
		all := lc.query(ctx, t, label, route, nil)
		for _, r := range lc.rows {
			got, ok := all[r.id]
			if !ok {
				t.Fatalf("%s: Query did not return the %s row", label, r.label)
			}
			lc.compare(t, label+" Query", r, got)
		}
		for _, r := range lc.rows {
			for _, attr := range []string{"status", "rank"} {
				want, ok := r.want[attr]
				if !ok {
					continue
				}
				cond := &forma.KvCondition{Attr: attr, Value: fmt.Sprintf("equals:%v", want)}
				lc.requireSelected(t, label, cond, lc.query(ctx, t, label, route, cond), func(o *promotionRow) bool {
					return reflect.DeepEqual(o.want[attr], want)
				})
			}
		}
		cond := &forma.KvCondition{Attr: "status", Value: "is_null:true"}
		lc.requireSelected(t, label, cond, lc.query(ctx, t, label, route, cond), func(o *promotionRow) bool {
			_, ok := o.want["status"]
			return !ok
		})
	}
}

func (lc *promotionLifecycle) compare(t *testing.T, label string, r *promotionRow, got map[string]any) {
	t.Helper()
	for _, attr := range []string{"status", "rank"} {
		want, present := r.want[attr]
		have, has := got[attr]
		switch {
		case !present && has:
			t.Errorf("%s: the %s row holds %s = %#v, want it absent", label, r.label, attr, have)
		case present && !has:
			t.Errorf("%s: the %s row has no %s, want %#v", label, r.label, attr, want)
		case present && !reflect.DeepEqual(have, want):
			t.Errorf("%s: the %s row holds %s = %#v, want %#v", label, r.label, attr, have, want)
		}
	}
}

func (lc *promotionLifecycle) query(ctx context.Context, t *testing.T, label string, route absenceRoute, cond forma.Condition) map[uuid.UUID]map[string]any {
	t.Helper()
	res, err := route.manager(lc.env).Query(ctx, &forma.QueryRequest{
		SchemaName: lc.schema.Name, Page: 1, ItemsPerPage: 100, Condition: cond, IncludeExecutionPlan: true,
	})
	if err != nil {
		t.Fatalf("%s: Query %s: %v", label, describeCondition(cond), err)
	}
	switch {
	case route.duckdb && (res.ExecutionPlan == nil || !res.ExecutionPlan.Routing.UsedDuckDB):
		t.Fatalf("%s: Query %s did not read through DuckDB: %+v", label, describeCondition(cond), res.ExecutionPlan)
	case !route.duckdb && res.ExecutionPlan != nil:
		t.Fatalf("%s: Query %s entered the federated engine", label, describeCondition(cond))
	}
	out := make(map[uuid.UUID]map[string]any, len(res.Data))
	for _, rec := range res.Data {
		if _, dup := out[rec.RowID]; dup {
			t.Errorf("%s: Query %s returned row %s more than once", label, describeCondition(cond), rec.RowID)
			continue
		}
		out[rec.RowID] = jsonNormalizedAttrs(t, rec.Attributes)
	}
	return out
}

func (lc *promotionLifecycle) requireSelected(t *testing.T, label string, cond forma.Condition, got map[uuid.UUID]map[string]any, selected func(*promotionRow) bool) {
	t.Helper()
	for _, r := range lc.rows {
		if _, ok := got[r.id]; ok != selected(r) {
			t.Errorf("%s: Query %s selects the %s row = %v, want %v", label, describeCondition(cond), r.label, ok, !ok)
		}
	}
}
