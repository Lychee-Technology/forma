//go:build e2e

package production

import (
	"context"
	"errors"
	"testing"

	"github.com/lychee-technology/forma/cdc"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// eavPromotionBeforeAddition is the declaration from before status and rank
// were added: the generation gate admits it on every later generation that
// holds name and value unchanged, as a process older than an addition.
const (
	eavPromotionBeforeAdditionProps = `{
    "name": { "type": "string" },
    "value": { "type": "number" }
  }`
	eavPromotionBeforeAddition = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" }
}
`
)

// TestAGatedDeclarationThatOmitsAPromotedAttributeCannotFlush (R2-F1 of
// round 2): a CDC process restarted on a declaration from before status and
// rank were added, after they were added and promoted, is admitted by the
// generation gate on the promoted generation, so the generation it loaded
// is the active one. A write after the promotion stores both in their
// columns. A flush through that declaration would export the row without
// either, publish it and mark it flushed; it is refused instead, before any
// side effect, and so is the same declaration before the promotion, when it
// omits the attributes as EAV-only ones. The run on the recorded
// declaration then publishes every row with its values.
func TestAGatedDeclarationThatOmitsAPromotedAttributeCannotFlush(t *testing.T) {
	ctx := context.Background()
	beforeAddition := writeSimpleSchemaDir(t, eavPromotionBeforeAdditionProps, eavPromotionBeforeAddition)
	s := newPromotionScenario(t, beforeAddition)
	s.create(ctx, t, "written before the addition", nil)
	mustFlush(ctx, t, s.env)

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionEAVOnly)); err != nil {
		t.Fatalf("add status and rank EAV-only: %v", err)
	}
	eavRow := s.create(ctx, t, "written EAV-only", map[string]any{"status": "st-eav", "rank": 1})
	staleFlush := func(stage string) {
		t.Helper()
		stale, _, err := s.env.loadRegistry(ctx, s.env.Pool, beforeAddition)
		if err != nil {
			t.Fatalf("%s: the gate must admit the declaration from before the addition: %v", stage, err)
		}
		tracker := stale.(schemaledger.Tracker)
		loaded, _ := tracker.LoadedGeneration(s.schema.ID)
		active, _, err := tracker.ActiveGeneration(ctx, s.schema.ID)
		if err != nil || loaded != active {
			t.Fatalf("%s: the stale declaration loaded generation %d, active %d (%v); the case is not exercised", stage, loaded, active, err)
		}
		before := manifestPaths(ctx, t, s.env, s.schema)
		report, err := s.env.RunFlushWith(ctx, FlushOverrides{Registry: stale})
		if !errors.Is(err, cdc.ErrDeclarationIncomplete) {
			t.Fatalf("%s: a flush through the declaration from before the addition = %v, want ErrDeclarationIncomplete", stage, err)
		}
		if report.UnflushedAfter != report.UnflushedBefore {
			t.Fatalf("%s: the refused run marked rows flushed: %d unflushed before, %d after", stage, report.UnflushedBefore, report.UnflushedAfter)
		}
		stoppedBatch(t, s.env, s.schema, report.NewObjects)
		if got := manifestPaths(ctx, t, s.env, s.schema); len(got) != len(before) {
			t.Fatalf("%s: the refused run changed the published generation from %v to %v", stage, before, got)
		}
	}
	staleFlush("added EAV-only")

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound)); err != nil {
		t.Fatalf("promote status and rank: %v", err)
	}
	if err := s.update(ctx, s.env.EntityManager(), eavRow, map[string]any{"status": "st-rewritten", "rank": 3}); err != nil {
		t.Fatalf("a write under the promoted declaration: %v", err)
	}
	written := s.create(ctx, t, "written promoted", map[string]any{"status": "st-promoted", "rank": 4})
	waitClockPastMillis(s.stored(ctx, t, written).version)
	staleFlush("promoted")
	for _, row := range []*promotedRow{eavRow, written} {
		if st := s.stored(ctx, t, row); st.status == nil || st.records != 0 || !st.dirty {
			t.Fatalf("the %s row stores %+v, want its columns, no record and the row still queued", row.label, st)
		}
	}

	s.check(ctx, t, "after the refused flushes")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "flushed on the promoted declaration")
	s.compact(ctx, t)
	s.check(ctx, t, "compacted")
}
