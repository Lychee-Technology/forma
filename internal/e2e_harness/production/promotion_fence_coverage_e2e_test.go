//go:build e2e

package production

import (
	"context"
	"errors"
	"testing"

	forma "github.com/lychee-technology/forma"
	publiccdc "github.com/lychee-technology/forma/cdc"
	"github.com/lychee-technology/forma/internal/compaction"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// callerRegistry is a SchemaRegistry a caller of the public CDC API
// supplies: it serves the schemas, but it is not the generation gate's, so
// it neither says which generation it loaded (schemaledger.Tracker) nor
// names the registry table it was loaded from.
type callerRegistry struct{ forma.SchemaRegistry }

// backfillFor fences the schema, backfills every promotion the declaration
// in schemaDir would activate and records the pass complete under the
// freeze for exactly those promotions, as backfill-promotion does. It
// answers the freeze and the pass's key.
func (lc *promotionLifecycle) backfillFor(ctx context.Context, t *testing.T, schemaDir string) (int64, string) {
	t.Helper()
	registry := lc.env.Tables.SchemaRegistry
	seq, err := promotionstate.Freeze(ctx, lc.env.Pool, forma.EnginePostgreSQL, registry, lc.schema.ID)
	if err != nil {
		t.Fatalf("fence the schema's writers: %v", err)
	}
	tables := eavpromote.Tables{EntityMain: lc.env.Tables.EntityMain, EAV: lc.env.Tables.EAVData, ChangeLog: lc.env.Tables.ChangeLog}
	targets := lc.pending(ctx, t, schemaDir)
	for _, target := range targets {
		lc.backfillUnder(ctx, t, tables, target, seq)
		if report := lc.verify(ctx, t, tables, target); report.Unmirrored() != 0 {
			t.Fatalf("%s: %d row(s) do not mirror after the backfill: %s", target, report.Unmirrored(), report.Summary())
		}
	}
	key := eavpromote.PassKey(targets)
	lc.inTx(ctx, t, "record the backfill pass", func(tx schemaTx) error {
		return promotionstate.MarkBackfilled(ctx, tx, registry, lc.schema.ID, seq, key)
	})
	return seq, key
}

// backfillUnder runs one backfill pass of target under freeze seq, which
// each of its pages holds (eavpromote.Options.Freeze), and answers its
// report.
func (lc *promotionLifecycle) backfillUnder(ctx context.Context, t *testing.T, tables eavpromote.Tables, target eavpromote.Target,
	seq int64) eavpromote.Report {
	t.Helper()
	report, err := eavpromote.Backfill(ctx, lc.env.Pool, tables, target, eavpromote.Options{Engine: forma.EnginePostgreSQL,
		Freeze: eavpromote.Freeze{Registry: lc.env.Tables.SchemaRegistry, Seq: seq}})
	if err != nil {
		t.Fatalf("backfill %s: %v", target, err)
	}
	return report
}

// schemaTx is the transaction the promotion state is written in.
type schemaTx = promotionstate.Execer

func (lc *promotionLifecycle) inTx(ctx context.Context, t *testing.T, what string, fn func(schemaTx) error) {
	t.Helper()
	tx, err := lc.env.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %s: %v", what, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %s: %v", what, err)
	}
}

// apply activates the declaration in schemaDir as apply-schema does once it
// is armed: it records the generation and, in one transaction, lowers the
// fence and raises the writer floor under the freeze the pass completed in.
func (lc *promotionLifecycle) apply(ctx context.Context, t *testing.T, schemaDir string, seq int64) {
	t.Helper()
	if err := lc.env.EvolveSchema(ctx, schemaDir); err != nil {
		t.Fatalf("evolve to %s: %v", schemaDir, err)
	}
	registry := lc.env.Tables.SchemaRegistry
	active, ok, err := schemaledger.ReadActive(ctx, lc.env.Pool, registry, lc.schema.ID)
	if err != nil || !ok {
		t.Fatalf("read the active generation: ok=%t err=%v", ok, err)
	}
	lc.inTx(ctx, t, "activate the promotion", func(tx schemaTx) error {
		return promotionstate.Activate(ctx, tx, registry, lc.schema.ID, active.Number, seq)
	})
}

// callerFlush runs one public cdc.RunOnce on a caller-supplied registry,
// with the run's registry table named or not, and answers its error and the
// entries left unflushed.
func (lc *promotionLifecycle) callerFlush(ctx context.Context, t *testing.T, nameTable bool) (int64, error) {
	t.Helper()
	cfg := lc.env.CDC
	if !nameTable {
		cfg.SchemaRegistryTable = ""
	}
	runner := publiccdc.NewFlushRunner(nil)
	defer func() { _ = runner.Close() }()
	_, runErr := runner.RunOnce(ctx, cfg, lc.env.Cluster.S3, false, callerRegistry{lc.env.Registry})
	left, err := lc.env.countUnflushed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return left, runErr
}

// TestAPublicFlushOnACallerRegistryNeverConsumesAPromotionsRepublishWork
// (R3-F1): the backfill queues the rows of status, reactivated after its
// retirement, while the declaration that retires it is active. A flush
// through the public API on a caller-supplied registry that is not the
// generation gate's must not consume those entries under that declaration,
// whose export omits status. With no registry table named it cannot find
// the promotion state, so it is refused before any work; with the table
// named the fence holds its marks while the schema is frozen, and after the
// activation too, since the registry cannot say it loaded the promoted
// generation. The first flush on the gated registry exports the rows from
// the column, and every route answers status through it and compaction.
func TestAPublicFlushOnACallerRegistryNeverConsumesAPromotionsRepublishWork(t *testing.T) {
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

	seq, _ := lc.backfillFor(ctx, t, v2)
	queued, err := lc.env.countUnflushed(ctx)
	if err != nil || queued == 0 {
		t.Fatalf("the backfill queued no row of the reactivated status: %d (%v)", queued, err)
	}
	for _, nameTable := range []bool{false, true} {
		left, err := lc.callerFlush(ctx, t, nameTable)
		if !nameTable && !errors.Is(err, publiccdc.ErrSchemaRegistryTableRequired) {
			t.Fatalf("a public flush that cannot find the promotion state = %v, want ErrSchemaRegistryTableRequired", err)
		}
		if nameTable && err != nil {
			t.Fatalf("a public flush of a frozen schema skips it: %v", err)
		}
		if left != queued {
			t.Fatalf("a public flush on a caller registry (table named: %t) during the freeze left %d of %d entries", nameTable, left, queued)
		}
	}

	lc.apply(ctx, t, v2, seq)
	lc.check(ctx, t, "promoted, its republish work still queued")
	for _, nameTable := range []bool{false, true} {
		if left, _ := lc.callerFlush(ctx, t, nameTable); left != queued {
			t.Fatalf("a public flush on a caller registry (table named: %t) after the activation left %d of %d entries", nameTable, left, queued)
		}
	}

	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "promoted and flushed on the gated registry")
	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "promotion to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "promoted and compacted into base")
}

// coverageStatusAttrs promotes the retired status alone; coverageRankAttrs
// promotes rank alone, status still retired.
const (
	coverageStatusAttrs = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text", "column_binding": { "col_name": "text_02" } },
  "rank": { "attributeID": 4, "valueType": "integer" }
}
`
	coverageRankAttrs = `{
  "name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } },
  "value": { "attributeID": 2, "valueType": "numeric" },
  "status": { "attributeID": 3, "valueType": "text", "retired": true },
  "rank": { "attributeID": 4, "valueType": "integer", "column_binding": { "col_name": "integer_01" } }
}
`
)

// TestAPassOverAnotherDeclarationArmsNoActivation (R3-F2): a pass promoting
// the retired status queued its row and was released, and a flush on the
// declaration that still retires status consumed the entry, publishing the
// row without status while its column mirrors the record. A pass promoting
// rank alone then completes under a new freeze and queues nothing of
// status. The declaration promoting both is not armed by it: every row
// mirrors, but the pass did not cover status. A pass over that very
// declaration queues the status row again, the activation follows, and
// every route answers status through the flush and compaction.
func TestAPassOverAnotherDeclarationArmsNoActivation(t *testing.T) {
	ctx := context.Background()
	v1 := writeSimpleSchemaDir(t, backfillProps, backfillV1Attrs)
	retired := writeSimpleSchemaDir(t, republishRetiredProps, republishRetiredAttrs)
	statusOnly := writeSimpleSchemaDir(t, backfillProps, coverageStatusAttrs)
	rankOnly := writeSimpleSchemaDir(t, republishRetiredProps, coverageRankAttrs)
	both := writeSimpleSchemaDir(t, backfillProps, backfillV2Attrs)
	lc := &promotionLifecycle{env: NewEnv(t, SharedCluster(t), WithSchemaDir(v1)), schema: DefaultSchemaFixtures()[0]}
	lc.create(ctx, t, "written before the retirement", "r-1", 1)
	if err := lc.env.EvolveSchema(ctx, retired); err != nil {
		t.Fatalf("retire status: %v", err)
	}
	mustFlush(ctx, t, lc.env)
	registry := lc.env.Tables.SchemaRegistry

	lc.backfillFor(ctx, t, statusOnly)
	lc.inTx(ctx, t, "release the fence", func(tx schemaTx) error {
		_, err := promotionstate.Release(ctx, tx, registry, lc.schema.ID)
		return err
	})
	mustFlush(ctx, t, lc.env) // on the declaration that retires status

	seq, passed := lc.backfillFor(ctx, t, rankOnly)
	if left, err := lc.env.countUnflushed(ctx); err != nil || left == 0 {
		t.Fatalf("the pass over rank queued nothing: %d (%v)", left, err)
	}
	wanted := eavpromote.PassKey(lc.pending(ctx, t, both))
	if _, err := promotionstate.Armed(ctx, lc.env.Pool, registry, lc.schema.ID, wanted); !errors.Is(err, promotionstate.ErrNotFrozen) {
		t.Fatalf("a pass over [%s] armed the activation of [%s]: %v", passed, wanted, err)
	}

	again, key := lc.backfillFor(ctx, t, both)
	if again != seq || key != wanted {
		t.Fatalf("the pass over the applied declaration ran under freeze %d for [%s], want freeze %d for [%s]", again, key, seq, wanted)
	}
	if armed, err := promotionstate.Armed(ctx, lc.env.Pool, registry, lc.schema.ID, wanted); err != nil || armed != seq {
		t.Fatalf("the pass over the applied declaration must arm its activation: %d, %v", armed, err)
	}
	lc.apply(ctx, t, both, seq)
	lc.check(ctx, t, "promoted, status queued again by the covering pass")
	mustFlush(ctx, t, lc.env)
	lc.check(ctx, t, "promoted and flushed")
	res, err := lc.env.RunCompactionWith(ctx, lc.schema, CompactionOverrides{TargetBaseSizeBytes: 1})
	requireCompaction(t, "promotion to base", res, err, compaction.PromotionApplied)
	lc.check(ctx, t, "promoted and compacted into base")
}
