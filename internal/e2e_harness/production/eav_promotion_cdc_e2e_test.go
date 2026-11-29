//go:build e2e

package production

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lychee-technology/forma/internal/schemaledger"
)

// TestCDCFlushStopsABatchExportedAcrossAPromotion is the stale exporter of
// #742. A flush that started on the EAV-only declaration exports status and
// rank from eav_data. Once the promotion is recorded, a writer on the
// promoted declaration stores them in the columns and deletes the row's
// records, so that run would export the row without either attribute and
// mark it flushed. It stops instead, as across any new generation (#733):
// nothing is staged, published or marked, and the run on the promoted
// declaration exports the row from its columns.
func TestCDCFlushStopsABatchExportedAcrossAPromotion(t *testing.T) {
	ctx := context.Background()
	s := newPromotionScenario(t, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionEAVOnly))
	s.create(ctx, t, "flushed", map[string]any{"status": "st-flushed", "rank": 1})
	mustFlush(ctx, t, s.env)
	before := manifestPaths(ctx, t, s.env, s.schema)
	hot := s.create(ctx, t, "hot", map[string]any{"status": "st-hot", "rank": 2})

	promoted := writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound)
	registry := &startedRegistry{SchemaRegistry: s.env.Registry, tracker: s.env.Registry.(schemaledger.Tracker)}
	registry.onStarted = func(ctx context.Context) error {
		if err := s.env.EvolveSchema(ctx, promoted); err != nil {
			return fmt.Errorf("promote status and rank: %w", err)
		}
		if err := s.update(ctx, s.env.EntityManager(), hot, map[string]any{"status": "st-rewritten", "rank": 3}); err != nil {
			return err
		}
		waitClockPastMillis(s.stored(ctx, t, hot).version)
		return nil
	}
	report, err := s.env.RunFlushWith(ctx, FlushOverrides{Registry: registry})
	if registry.err != nil {
		t.Fatalf("promotion during the run: %v", registry.err)
	}
	if !errors.Is(err, schemaledger.ErrGenerationChanged) {
		t.Fatalf("flush across a promotion = %v, want ErrGenerationChanged", err)
	}
	if report.UnflushedAfter != report.UnflushedBefore {
		t.Fatalf("the stopped run marked rows flushed: %d unflushed before, %d after", report.UnflushedBefore, report.UnflushedAfter)
	}
	stoppedBatch(t, s.env, s.schema, report.NewObjects)
	if got := manifestPaths(ctx, t, s.env, s.schema); len(got) != len(before) {
		t.Fatalf("the stopped run changed the published generation from %v to %v", before, got)
	}
	if st := s.stored(ctx, t, hot); st.status == nil || *st.status != "st-rewritten" || st.records != 0 || !st.dirty {
		t.Fatalf("the row written under the promoted declaration stores %+v, want its columns, no record and the row still queued", st)
	}

	s.check(ctx, t, "promoted during a flush, unflushed")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "flushed by a run on the promoted declaration")
	s.compact(ctx, t)
	s.check(ctx, t, "compacted")
}
