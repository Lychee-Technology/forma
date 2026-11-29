//go:build e2e

package production

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/google/uuid"

	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// EAV-to-bound promotion end to end (#742). The fixture is e2e_simple with
// two attributes that start EAV-only, status (text) and rank (integer), and
// are promoted to text_02 and integer_01. Env.EvolveSchema records the
// promotion as an operator does, through apply-promotion (internal/promotion):
// it freezes the schema, fills the columns from eav_data and records the
// generation, and the Env restarts on the promoted declaration.

const eavPromotionProps = `{
    "name": { "type": "string" },
    "value": { "type": "number" },
    "status": { "type": "string" },
    "rank": { "type": "integer" }
  }`

const eavPromotionEAVOnly = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text" },
  "rank": { "attributeID": 4, "valueType": "integer" }
}
`

const eavPromotionBound = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text", "column_binding": { "col_name": "text_02" } },
  "rank": { "attributeID": 4, "valueType": "integer", "column_binding": { "col_name": "integer_01" } }
}
`

// promotedAttrs are the attributes under test, with the ids eav_data keeps
// their records under.
var promotedAttrs = []struct {
	name   string
	attrID int16
}{{"status", 3}, {"rank", 4}}

// promotedRow is one entity of a promotion scenario. want is what each
// promoted attribute holds now; a missing key is an absent attribute.
type promotedRow struct {
	label string
	id    uuid.UUID
	want  map[string]any
}

// promotionScenario is the rows of one test and every value a promoted
// attribute has held on them, each of which every stage probes with equals.
type promotionScenario struct {
	env    *Env
	schema SchemaRef
	rows   []*promotedRow
	probes map[string][]any
}

func newPromotionScenario(t *testing.T, schemaDir string) *promotionScenario {
	t.Helper()
	return &promotionScenario{
		env:    NewEnv(t, SharedCluster(t), WithSchemaDir(schemaDir)),
		schema: DefaultSchemaFixtures()[0],
		probes: map[string][]any{},
	}
}

// create writes a row holding attrs of the promoted attributes.
func (s *promotionScenario) create(ctx context.Context, t *testing.T, label string, attrs map[string]any) *promotedRow {
	t.Helper()
	data := map[string]any{"name": label, "value": float64(len(s.rows) + 1)}
	row := &promotedRow{label: label, want: map[string]any{}}
	for k, v := range attrs {
		data[k] = v
		s.expect(row, k, v)
	}
	rec, err := s.env.EntityManager().Create(ctx, &forma.EntityOperation{
		EntityIdentifier: forma.EntityIdentifier{SchemaName: s.schema.Name}, Type: forma.OperationCreate, Data: data,
	})
	if err != nil {
		t.Fatalf("create the %s row: %v", label, err)
	}
	row.id = rec.RowID
	s.rows = append(s.rows, row)
	return row
}

// expect records that row now holds value for attr, as a read answers it.
func (s *promotionScenario) expect(row *promotedRow, attr string, value any) {
	if n, ok := value.(int); ok {
		value = float64(n)
	}
	row.want[attr] = value
	for _, seen := range s.probes[attr] {
		if seen == value {
			return
		}
	}
	s.probes[attr] = append(s.probes[attr], value)
}

// update writes updates and unsets to row through manager.
func (s *promotionScenario) update(ctx context.Context, manager forma.EntityManager, row *promotedRow, updates map[string]any, unset ...string) error {
	op := &forma.EntityOperation{
		EntityIdentifier: forma.EntityIdentifier{SchemaName: s.schema.Name, RowID: row.id}, Type: forma.OperationUpdate, Updates: updates,
	}
	for _, attr := range unset {
		op.UpdateOps = append(op.UpdateOps, forma.Unset(attr))
	}
	if _, err := manager.Update(ctx, op); err != nil {
		return fmt.Errorf("update the %s row: %w", row.label, err)
	}
	for k, v := range updates {
		if k == "status" || k == "rank" {
			s.expect(row, k, v)
		}
	}
	for _, attr := range unset {
		delete(row.want, attr)
	}
	return nil
}

// check requires every route to answer each row's promoted attributes
// alike: Get, and on the PostgreSQL and the DuckDB route an unfiltered
// Query, is_null, is_not_null and an equals predicate on every value an
// attribute has held.
func (s *promotionScenario) check(ctx context.Context, t *testing.T, stage string) {
	t.Helper()
	for _, row := range s.rows {
		rec, err := s.env.EntityManager().Get(ctx, &forma.QueryRequest{SchemaName: s.schema.Name, RowID: &row.id})
		if err != nil {
			t.Fatalf("%s: Get the %s row: %v", stage, row.label, err)
		}
		s.compare(t, stage+", Get", row, jsonNormalizedAttrs(t, rec.Attributes))
	}
	for _, route := range absenceRoutes {
		label := stage + ", " + route.name
		all := s.query(ctx, t, label, route, nil)
		s.requireSelected(t, label, nil, all, func(*promotedRow) bool { return true })
		for _, row := range s.rows {
			if attrs, ok := all[row.id]; ok {
				s.compare(t, label+" Query", row, attrs)
			}
		}
		for _, a := range promotedAttrs {
			attr := a.name
			s.requireSelected(t, label, forma.IsNull(attr), s.query(ctx, t, label, route, forma.IsNull(attr)),
				func(r *promotedRow) bool { _, ok := r.want[attr]; return !ok })
			s.requireSelected(t, label, forma.IsNotNull(attr), s.query(ctx, t, label, route, forma.IsNotNull(attr)),
				func(r *promotedRow) bool { _, ok := r.want[attr]; return ok })
			for _, value := range s.probes[attr] {
				cond := &forma.KvCondition{Attr: attr, Value: fmt.Sprintf("equals:%v", value)}
				s.requireSelected(t, label, cond, s.query(ctx, t, label, route, cond),
					func(r *promotedRow) bool { held, ok := r.want[attr]; return ok && held == value })
			}
		}
	}
}

func (s *promotionScenario) compare(t *testing.T, label string, row *promotedRow, got map[string]any) {
	t.Helper()
	for _, a := range promotedAttrs {
		want, present := row.want[a.name]
		have, has := got[a.name]
		switch {
		case !present && has:
			t.Errorf("%s: the %s row holds %s = %#v, want it absent", label, row.label, a.name, have)
		case present && !has:
			t.Errorf("%s: the %s row has no %s, want %#v", label, row.label, a.name, want)
		case present && !reflect.DeepEqual(have, want):
			t.Errorf("%s: the %s row holds %s = %#v, want %#v", label, row.label, a.name, have, want)
		}
	}
}

// query answers cond on route with each row's JSON-normalized attributes.
// The DuckDB route must have read through DuckDB, and the PostgreSQL route
// must not have entered the engine.
func (s *promotionScenario) query(ctx context.Context, t *testing.T, label string, route absenceRoute, cond forma.Condition) map[uuid.UUID]map[string]any {
	t.Helper()
	res, err := route.manager(s.env).Query(ctx, &forma.QueryRequest{
		SchemaName: s.schema.Name, Page: 1, ItemsPerPage: 100, Condition: cond, IncludeExecutionPlan: true,
	})
	if err != nil {
		t.Fatalf("%s: Query %s: %v", label, describeCondition(cond), err)
	}
	switch {
	case route.duckdb && (res.ExecutionPlan == nil || !res.ExecutionPlan.Routing.UsedDuckDB):
		t.Fatalf("%s: Query %s did not read through DuckDB: %+v", label, describeCondition(cond), res.ExecutionPlan)
	case !route.duckdb && res.ExecutionPlan != nil:
		t.Fatalf("%s: Query %s entered the federated engine: %+v", label, describeCondition(cond), res.ExecutionPlan.Routing)
	}
	out := make(map[uuid.UUID]map[string]any, len(res.Data))
	for _, rec := range res.Data {
		if _, dup := out[rec.RowID]; dup {
			t.Errorf("%s: Query %s returned row %s more than once", label, describeCondition(cond), rec.RowID)
		}
		out[rec.RowID] = jsonNormalizedAttrs(t, rec.Attributes)
	}
	return out
}

func (s *promotionScenario) requireSelected(t *testing.T, label string, cond forma.Condition, got map[uuid.UUID]map[string]any, selected func(*promotedRow) bool) {
	t.Helper()
	for _, row := range s.rows {
		if _, ok := got[row.id]; ok != selected(row) {
			t.Errorf("%s: Query %s selects the %s row = %v, want %v", label, describeCondition(cond), row.label, ok, !ok)
		}
	}
	if len(got) > len(s.rows) {
		t.Errorf("%s: Query %s returned %d rows, and the scenario wrote %d", label, describeCondition(cond), len(got), len(s.rows))
	}
}

// storedPromotion is what PostgreSQL stores for a row's promoted attributes.
type storedPromotion struct {
	status  *string
	rank    *int32
	version int64
	// records counts the eav_data records under the promoted attributes.
	records int
	// dirty says the row holds an unflushed change_log entry.
	dirty bool
}

func (s *promotionScenario) stored(ctx context.Context, t *testing.T, row *promotedRow) storedPromotion {
	t.Helper()
	var st storedPromotion
	tables := s.env.Tables
	err := s.env.Pool.QueryRow(ctx, fmt.Sprintf(
		"SELECT text_02, integer_01, ltbase_updated_at FROM %s WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2", tables.EntityMain),
		s.schema.ID, row.id).Scan(&st.status, &st.rank, &st.version)
	if err != nil {
		t.Fatalf("read the main row of the %s row: %v", row.label, err)
	}
	err = s.env.Pool.QueryRow(ctx, fmt.Sprintf(
		"SELECT COUNT(*) FROM %s WHERE schema_id = $1 AND row_id = $2 AND attr_id IN (3, 4)", tables.EAVData),
		s.schema.ID, row.id).Scan(&st.records)
	if err != nil {
		t.Fatalf("count the eav_data records of the %s row: %v", row.label, err)
	}
	err = s.env.Pool.QueryRow(ctx, fmt.Sprintf(
		"SELECT COUNT(*) > 0 FROM %s WHERE schema_id = $1 AND row_id = $2 AND flushed_at = 0", tables.ChangeLog),
		s.schema.ID, row.id).Scan(&st.dirty)
	if err != nil {
		t.Fatalf("read the change_log entry of the %s row: %v", row.label, err)
	}
	return st
}

// compact merges the delta tier into a new base object.
func (s *promotionScenario) compact(ctx context.Context, t *testing.T) {
	t.Helper()
	res, err := s.env.RunCompactionWith(ctx, s.schema, absencePromote)
	if err != nil {
		t.Fatalf("compaction: %v", err)
	}
	if res.NewBaseKey == "" {
		t.Fatalf("compaction outcome = %s, want a new base object", res.Outcome)
	}
}

// TestEAVPromotionAnswersAlikeOnEveryRouteAndTier is #742's acceptance case
// and its tier matrix. Rows are written under the EAV-only declaration: one
// is flushed, so its parquet copy is the EAV pivot; one is still unflushed
// when the attributes are promoted, so its parquet copy is exported from the
// columns the promotion filled; one never held the attributes. After the
// promotion, after the flush and after a compaction, Get and the PostgreSQL
// and DuckDB routes answer the same value for every row, and the same rows
// for is_null, is_not_null and equals on the promoted attributes. The same
// holds for an update and an Unset written under the promoted declaration.
//
// The promotion changes nothing a flush has published: a flushed row keeps
// its version and stays clean, and every eav_data record stays for the
// processes still on the old declaration, which are refused their writes.
func TestEAVPromotionAnswersAlikeOnEveryRouteAndTier(t *testing.T) {
	ctx := context.Background()
	s := newPromotionScenario(t, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionEAVOnly))
	flushed := s.create(ctx, t, "flushed", map[string]any{"status": "st-flushed", "rank": 1})
	bare := s.create(ctx, t, "bare", nil)
	mustFlush(ctx, t, s.env)
	hot := s.create(ctx, t, "hot", map[string]any{"status": "st-hot", "rank": 2})
	s.check(ctx, t, "EAV-only, one row unflushed")
	before, old := s.stored(ctx, t, flushed), s.env.EntityManager()

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound)); err != nil {
		t.Fatalf("promote status and rank: %v", err)
	}
	if number, ok, err := schemaledger.ReadPointer(ctx, s.env.Pool, s.env.Tables.SchemaRegistry, s.schema.ID); err != nil || !ok || number != 2 {
		t.Fatalf("active generation after the promotion = %d (ok %t, err %v), want 2", number, ok, err)
	}
	after := s.stored(ctx, t, flushed)
	if after.status == nil || *after.status != "st-flushed" || after.rank == nil || *after.rank != 1 {
		t.Fatalf("the flushed row stores %+v, want both columns filled from eav_data", after)
	}
	if after.version != before.version || after.dirty || after.records != 2 {
		t.Fatalf("the promotion left the flushed row at %+v, was %+v: want its version, its clean change_log and its records kept", after, before)
	}
	if st := s.stored(ctx, t, hot); st.status == nil || *st.status != "st-hot" || st.rank == nil || *st.rank != 2 || !st.dirty {
		t.Fatalf("the unflushed row stores %+v, want both columns filled and the row still queued", st)
	}
	if st := s.stored(ctx, t, bare); st.status != nil || st.rank != nil {
		t.Fatalf("the row that never held the attributes stores %+v", st)
	}
	if err := s.update(ctx, old, flushed, map[string]any{"status": "st-stale"}); !errors.Is(err, schemaledger.ErrWriterSuperseded) {
		t.Fatalf("a write from the process on the EAV-only declaration = %v, want ErrWriterSuperseded", err)
	}

	s.check(ctx, t, "promoted, one row unflushed")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "promoted, flushed")
	s.compact(ctx, t)
	s.check(ctx, t, "promoted, compacted")

	if err := s.update(ctx, s.env.EntityManager(), flushed, map[string]any{"status": "st-updated", "rank": 9}); err != nil {
		t.Fatal(err)
	}
	if err := s.update(ctx, s.env.EntityManager(), hot, nil, "status", "rank"); err != nil {
		t.Fatal(err)
	}
	if st := s.stored(ctx, t, flushed); st.status == nil || *st.status != "st-updated" || st.records != 0 {
		t.Fatalf("after an update under the promoted declaration the row stores %+v, want the column written and no record", st)
	}
	if st := s.stored(ctx, t, hot); st.status != nil || st.rank != nil || st.records != 0 {
		t.Fatalf("after an Unset under the promoted declaration the row stores %+v, want NULL columns and no record", st)
	}
	s.check(ctx, t, "written under the promoted declaration, unflushed")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "written under the promoted declaration, flushed")
	s.compact(ctx, t)
	s.check(ctx, t, "written under the promoted declaration, compacted")
}
