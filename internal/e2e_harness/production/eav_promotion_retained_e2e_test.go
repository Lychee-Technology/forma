//go:build e2e

package production

import (
	"context"
	"fmt"
	"strings"
	"testing"

	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotion"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// retainedCensus judges the schema's retained records as
// validate-schema-consistency does, and writes nothing.
func (s *promotionScenario) retainedCensus(ctx context.Context, t *testing.T) promotion.Totals {
	t.Helper()
	active, ok, err := schemaledger.ReadActive(ctx, s.env.Pool, s.env.Tables.SchemaRegistry, s.schema.ID)
	if err != nil || !ok {
		t.Fatalf("read the active generation: ok=%t err=%v", ok, err)
	}
	tables := model.StorageTables{EntityMain: s.env.Tables.EntityMain, EAVData: s.env.Tables.EAVData}
	totals, err := promotion.Census(ctx, s.env.Pool, tables, s.schema.ID, promotion.BoundTargets(active))
	if err != nil {
		t.Fatalf("retained-record census: %v", err)
	}
	return totals
}

// repairRetained runs repair-retained on the schema with the registry the
// Env's data plane runs.
func (s *promotionScenario) repairRetained(ctx context.Context, t *testing.T, deleteMirrored bool) promotion.Totals {
	t.Helper()
	var report strings.Builder
	totals, err := promotion.Repair(ctx, s.env.Pool, promotion.RepairOptions{
		Options: s.env.PromotionOptions(&report), DeleteMirrored: deleteMirrored, Registered: s.env.Registry,
	}, s.schema.Name, s.schema.ID)
	if err != nil {
		t.Fatalf("repair-retained: %v\n%s", err, report.String())
	}
	t.Logf("repair-retained:\n%s", report.String())
	return totals
}

// TestRetainedRecordBehindANullColumnIsRefusedReportedAndRepaired covers the
// state a release before #742 could leave: status is bound to text_02, a
// row's column is NULL, and eav_data still holds the value under the
// attribute's id, with the row already flushed from the NULL column. The
// tiers disagree about the row, and nothing answers the record silently:
//
//   - parquet says status is absent, and the federated route answers that;
//   - the OLTP read refuses the row, naming repair-retained, and so does an
//     update of another attribute, which writes nothing;
//   - the census validate-schema-consistency reports from lists the record;
//   - repair-retained moves it into the column and queues the row, after
//     which every route answers the value, hot and from parquet;
//   - with the record deleted the answers stay the same.
func TestRetainedRecordBehindANullColumnIsRefusedReportedAndRepaired(t *testing.T) {
	ctx := context.Background()
	s := newPromotionScenario(t, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound))
	legacy := s.create(ctx, t, "legacy", nil)
	s.create(ctx, t, "control", map[string]any{"status": "st-control", "rank": 5})
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "bound from the start, flushed")
	if _, err := s.env.Pool.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text) VALUES ($1, $2, 3, '', 'st-legacy')", s.env.Tables.EAVData),
		s.schema.ID, legacy.id); err != nil {
		t.Fatalf("leave a record behind the NULL column: %v", err)
	}
	before := s.stored(ctx, t, legacy)

	// The row is clean, so the federated route answers it from parquet.
	fromParquet := s.query(ctx, t, "retained, federated", absenceRoutes[1], forma.IsNull("status"))
	if _, ok := fromParquet[legacy.id]; !ok {
		t.Fatalf("the federated route must still answer the legacy row from its parquet copy, where status is absent: %v", fromParquet)
	}
	_, err := s.env.EntityManager().Get(ctx, &forma.QueryRequest{SchemaName: s.schema.Name, RowID: &legacy.id})
	if err == nil || !strings.Contains(err.Error(), "repair-retained") || !strings.Contains(err.Error(), "text_02") {
		t.Fatalf("Get of the legacy row = %v, want it refused naming the column and repair-retained", err)
	}
	err = s.update(ctx, s.env.EntityManager(), legacy, map[string]any{"value": float64(42)})
	if err == nil || !strings.Contains(err.Error(), "repair-retained") {
		t.Fatalf("an update of another attribute = %v, want it refused over the row it cannot read", err)
	}
	if st := s.stored(ctx, t, legacy); st.status != nil || st.version != before.version || st.records != 1 || st.dirty {
		t.Fatalf("the refused update changed the row: %+v, was %+v", st, before)
	}

	census := s.retainedCensus(ctx, t)
	if census.Filled != 1 || census.Refused != 0 || len(census.Pending) != 1 ||
		census.Pending[0].RowID != legacy.id || census.Pending[0].Target != "status" {
		t.Fatalf("census = %+v, want the one record behind the NULL column, by row and attribute", census)
	}

	if repaired := s.repairRetained(ctx, t, false); repaired.Filled != 1 || repaired.Deleted != 0 {
		t.Fatalf("repair-retained = %+v, want one record moved and none deleted", repaired)
	}
	s.expect(legacy, "status", "st-legacy")
	after := s.stored(ctx, t, legacy)
	if after.status == nil || *after.status != "st-legacy" || !after.dirty || after.version <= before.version || after.records != 1 {
		t.Fatalf("after the repair the row stores %+v, was %+v: want the column filled, a later version, the row queued and the record kept", after, before)
	}
	s.check(ctx, t, "repaired, unflushed")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "repaired, flushed")
	s.compact(ctx, t)
	s.check(ctx, t, "repaired, compacted")

	if cleaned := s.repairRetained(ctx, t, true); cleaned.Filled != 0 || cleaned.Mirrored != 1 || cleaned.Deleted != 1 {
		t.Fatalf("repair-retained --delete-mirrored = %+v, want the one mirrored record deleted", cleaned)
	}
	if st := s.stored(ctx, t, legacy); st.records != 0 || st.version != after.version || st.dirty {
		t.Fatalf("after the cleanup the row stores %+v: want no record, and the version and change_log untouched", st)
	}
	if census := s.retainedCensus(ctx, t); census.Rows != 0 {
		t.Fatalf("census after the cleanup = %+v, want no row holding a retained record", census)
	}
	s.check(ctx, t, "cleaned up")
}
