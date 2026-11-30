//go:build e2e

package production

import (
	"context"
	"fmt"
	"strings"
	"testing"

	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/promotion"
)

// TestARepairWhileRetiredMovesNothingAPublishedCopyWouldLack (R2-F2 of
// round 2): status is bound to text_02 and a row keeps a record of it behind
// the NULL column, as a release before #742 could leave. While status is
// retired no flush exports it, and declaring it again is an ordinary apply
// that republishes nothing. So a repair that moved the record into the
// column then would queue a row the flush while retired publishes without
// status, and once status is declared again the column would answer a value
// its clean parquet copy lacks.
//
// The repair while retired lists the record and writes nothing; the flush
// while retired publishes the row as it is; declared again, the row is
// refused until the repair moves the record and queues the row, and every
// route answers alike before and after the next flush and a compaction.
func TestARepairWhileRetiredMovesNothingAPublishedCopyWouldLack(t *testing.T) {
	ctx := context.Background()
	bound := writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound)
	s := newPromotionScenario(t, bound)
	legacy := s.create(ctx, t, "legacy", nil)
	s.create(ctx, t, "control", map[string]any{"status": "st-control", "rank": 5})
	mustFlush(ctx, t, s.env)
	if _, err := s.env.Pool.Exec(ctx, fmt.Sprintf(
		"INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text) VALUES ($1, $2, 3, '', 'st-legacy')", s.env.Tables.EAVData),
		s.schema.ID, legacy.id); err != nil {
		t.Fatalf("leave a record behind the NULL column: %v", err)
	}

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionRetired)); err != nil {
		t.Fatalf("retire status and rank: %v", err)
	}
	before := s.stored(ctx, t, legacy)
	var report strings.Builder
	totals, err := promotion.Repair(ctx, s.env.Pool, promotion.RepairOptions{
		Options: s.env.PromotionOptions(&report), Registered: s.env.Registry,
	}, s.schema.Name, s.schema.ID)
	if err == nil || totals.Filled != 0 || totals.Refused != 1 || !strings.Contains(report.String(), "status is retired") {
		t.Fatalf("repair-retained while status is retired = %v, %+v, want the record listed and nothing moved\n%s", err, totals, report.String())
	}
	if st := s.stored(ctx, t, legacy); st != before {
		t.Fatalf("the repair while retired wrote the row: %+v, was %+v", st, before)
	}

	if err := s.update(ctx, s.env.EntityManager(), legacy, map[string]any{"name": "rewritten while retired"}); err != nil {
		t.Fatalf("a write while status is retired: %v", err)
	}
	mustFlush(ctx, t, s.env)

	if err := s.env.EvolveSchema(ctx, bound); err != nil {
		t.Fatalf("declare status and rank again: %v", err)
	}
	if st := s.stored(ctx, t, legacy); st.status != nil || st.dirty || st.records != 1 {
		t.Fatalf("declared again, the row stores %+v, want the NULL column, the record and the row clean", st)
	}
	_, err = s.env.EntityManager().Get(ctx, &forma.QueryRequest{SchemaName: s.schema.Name, RowID: &legacy.id})
	if err == nil || !strings.Contains(err.Error(), "repair-retained") {
		t.Fatalf("Get of the legacy row once status is declared again = %v, want it refused naming repair-retained", err)
	}
	if repaired := s.repairRetained(ctx, t, false); repaired.Filled != 1 {
		t.Fatalf("repair-retained once status is declared again = %+v, want the record moved", repaired)
	}
	s.expect(legacy, "status", "st-legacy")
	if st := s.stored(ctx, t, legacy); st.status == nil || *st.status != "st-legacy" || !st.dirty {
		t.Fatalf("after the repair the row stores %+v, want the column filled and the row queued", st)
	}

	s.check(ctx, t, "repaired once declared again, unflushed")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "repaired once declared again, flushed")
	s.compact(ctx, t)
	s.check(ctx, t, "repaired once declared again, compacted")
}
