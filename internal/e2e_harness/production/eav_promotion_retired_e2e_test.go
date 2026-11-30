//go:build e2e

package production

import (
	"context"
	"testing"
)

// eavPromotionRetired is eavPromotionEAVOnly with status and rank retired:
// the ledger records both retired, and their eav_data records stay.
const eavPromotionRetired = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" }
}
`

// TestAPromotionAfterARetirementRepublishesWhatAFlushPublishedWithoutIt
// (R1-F3) runs the sequence the ledger rules prescribe for a retired
// attribute: retire status and rank, flush while they are retired, declare
// them again EAV-only, then promote them. The flush while retired published
// the row without either attribute, and the declaration again republished
// nothing, so without more the promoted column and the OLTP read would hold
// values the parquet copy lacks. The promotion queues the rows that hold a
// record of a once-retired attribute, so every route answers alike after the
// promotion, after the next flush and after a compaction.
func TestAPromotionAfterARetirementRepublishesWhatAFlushPublishedWithoutIt(t *testing.T) {
	ctx := context.Background()
	eavOnly := writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionEAVOnly)
	s := newPromotionScenario(t, eavOnly)
	retiredRow := s.create(ctx, t, "flushed while retired", map[string]any{"status": "st-retired", "rank": 1})
	s.create(ctx, t, "never held them", nil)
	mustFlush(ctx, t, s.env)

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionRetired)); err != nil {
		t.Fatalf("retire status and rank: %v", err)
	}
	if err := s.update(ctx, s.env.EntityManager(), retiredRow, map[string]any{"name": "rewritten while retired"}); err != nil {
		t.Fatalf("a write while status and rank are retired: %v", err)
	}
	mustFlush(ctx, t, s.env)
	if st := s.stored(ctx, t, retiredRow); st.records != 2 || st.dirty {
		t.Fatalf("while retired the row stores %+v, want both records kept and the row flushed", st)
	}

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionEAVOnly)); err != nil {
		t.Fatalf("declare status and rank again EAV-only: %v", err)
	}
	if st := s.stored(ctx, t, retiredRow); st.dirty {
		t.Fatalf("declaring them again queued the row; the case is not exercised")
	}
	before := s.stored(ctx, t, retiredRow)
	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound)); err != nil {
		t.Fatalf("promote status and rank: %v", err)
	}
	st := s.stored(ctx, t, retiredRow)
	if st.status == nil || *st.status != "st-retired" || st.rank == nil || *st.rank != 1 || !st.dirty || st.version <= before.version {
		t.Fatalf("the promoted row stores %+v, want its columns filled, the row queued at a version past %d", st, before.version)
	}

	s.check(ctx, t, "promoted after a retirement, queued")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "flushed on the promoted declaration")
	s.compact(ctx, t)
	s.check(ctx, t, "compacted")
}
