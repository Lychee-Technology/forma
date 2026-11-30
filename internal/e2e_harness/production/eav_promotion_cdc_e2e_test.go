//go:build e2e

package production

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/cdc"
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

// untrackedRegistry is a caller's own schema registry: it serves the
// declaration it was given and knows no generation (it is no
// schemaledger.Tracker).
type untrackedRegistry struct{ forma.SchemaRegistry }

// publicFlush runs one flush pass through the public cdc package, as a
// caller embedding Forma does, and answers what it left unflushed before and
// after and the objects it wrote.
func publicFlush(ctx context.Context, t *testing.T, env *Env, cfg cdc.Config, registry forma.SchemaRegistry) (*FlushReport, error) {
	t.Helper()
	before, err := env.countUnflushed(ctx)
	if err != nil {
		t.Fatalf("count unflushed entries: %v", err)
	}
	keysBefore, err := env.listS3Keys(ctx)
	if err != nil {
		t.Fatalf("list objects: %v", err)
	}
	runner := cdc.NewFlushRunner(nil)
	defer func() { _ = runner.Close() }()
	_, runErr := runner.RunOnce(ctx, cfg, env.Cluster.S3, false, registry)
	report := &FlushReport{UnflushedBefore: before}
	if report.UnflushedAfter, err = env.countUnflushed(ctx); err != nil {
		t.Fatalf("count unflushed entries: %v", err)
	}
	keysAfter, err := env.listS3Keys(ctx)
	if err != nil {
		t.Fatalf("list objects: %v", err)
	}
	report.NewObjects = diffKeys(keysBefore, keysAfter)
	return report, runErr
}

// TestAStaleRegistryThatTracksNoGenerationCannotFlushAcrossAPromotion
// (R1-F2): the public CDC runner given a registry that tracks no generation,
// loaded on the EAV-only declaration, is refused the schema once a promotion
// has bound status and rank. A write after the promotion stores them in the
// columns and deletes the row's records, so that run would export the row
// from eav_data without either attribute, publish it and mark it flushed.
// Before the promotion the same registry still flushes, and after the
// refusal a run through the gated registry on the promoted declaration
// exports the row from its columns. Without SchemaRegistryTable such a
// registry cannot read the fence at all, and is refused even before any
// promotion. A registry that tracks no generation is refused the schema for
// good once it is promoted, whichever declaration it loaded: it cannot show
// which one that was.
func TestAStaleRegistryThatTracksNoGenerationCannotFlushAcrossAPromotion(t *testing.T) {
	ctx := context.Background()
	s := newPromotionScenario(t, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionEAVOnly))
	stale := untrackedRegistry{s.env.Registry}
	s.create(ctx, t, "flushed", map[string]any{"status": "st-flushed", "rank": 1})

	noTable := s.env.CDC
	noTable.SchemaRegistryTable = ""
	noTable.RegistryEpochs = s.env.RegistryEpochs
	if _, err := publicFlush(ctx, t, s.env, noTable, stale); !errors.Is(err, cdc.ErrGenerationUnverifiable) {
		t.Fatalf("a flush through a registry that tracks no generation, with no registry table = %v, want ErrGenerationUnverifiable", err)
	}
	report, err := publicFlush(ctx, t, s.env, s.env.CDC, stale)
	if err != nil || report.UnflushedAfter != 0 {
		t.Fatalf("a flush through a registry that tracks no generation before any promotion = %v, %d left unflushed", err, report.UnflushedAfter)
	}
	hot := s.create(ctx, t, "hot", map[string]any{"status": "st-hot", "rank": 2})

	if err := s.env.EvolveSchema(ctx, writeSimpleSchemaDir(t, eavPromotionProps, eavPromotionBound)); err != nil {
		t.Fatalf("promote status and rank: %v", err)
	}
	if err := s.update(ctx, s.env.EntityManager(), hot, map[string]any{"status": "st-rewritten", "rank": 3}); err != nil {
		t.Fatalf("a write under the promoted declaration: %v", err)
	}
	waitClockPastMillis(s.stored(ctx, t, hot).version)
	before := manifestPaths(ctx, t, s.env, s.schema)

	report, err = publicFlush(ctx, t, s.env, s.env.CDC, stale)
	if !errors.Is(err, cdc.ErrGenerationUnverifiable) {
		t.Fatalf("a flush through the stale registry after the promotion = %v, want ErrGenerationUnverifiable", err)
	}
	if report.UnflushedAfter != report.UnflushedBefore {
		t.Fatalf("the refused run marked rows flushed: %d unflushed before, %d after", report.UnflushedBefore, report.UnflushedAfter)
	}
	stoppedBatch(t, s.env, s.schema, report.NewObjects)
	if got := manifestPaths(ctx, t, s.env, s.schema); len(got) != len(before) {
		t.Fatalf("the refused run changed the published generation from %v to %v", before, got)
	}
	if st := s.stored(ctx, t, hot); st.status == nil || *st.status != "st-rewritten" || st.records != 0 || !st.dirty {
		t.Fatalf("the row written after the promotion stores %+v, want its columns, no record and the row still queued", st)
	}

	s.check(ctx, t, "after the refused flush")
	mustFlush(ctx, t, s.env)
	s.check(ctx, t, "flushed through the gated registry on the promoted declaration")
	s.compact(ctx, t)
	s.check(ctx, t, "compacted")
}
