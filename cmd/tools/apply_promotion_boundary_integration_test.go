package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/factory"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// plainRegistry is a caller's own schema registry: it serves a declaration
// and knows nothing of generations (it is no schemaledger.Tracker).
type plainRegistry struct{ forma.SchemaRegistry }

// TestACallersOwnRegistryIsFencedLikeAnyOther: the fence admits a write by
// the generation the factory's own gate admitted, whatever registry the
// manager converts documents with, and the factory refuses a registry that
// stores an attribute differently from that gated declaration. So a process
// on a caller-supplied registry cannot write eav_data values of a promoted
// attribute during the backfill or after it.
func TestACallersOwnRegistryIsFencedLikeAnyOther(t *testing.T) {
	pt := newPromotionTarget(t)
	loaded, err := factory.NewFileSchemaRegistry(pt.pool, pt.opts.schemaTable, pt.opts.schemaDir)
	if err != nil {
		t.Fatalf("load the registry: %v", err)
	}
	stale := plainRegistry{loaded}
	if _, tracks := any(stale).(schemaledger.Tracker); tracks {
		t.Fatalf("the fixture's registry tracks generations")
	}
	em, err := pt.managerWith(stale, pt.opts.schemaDir, forma.EnginePostgreSQL)
	if err != nil {
		t.Fatalf("start a manager on a caller's own registry: %v", err)
	}
	t.Cleanup(func() { _ = em.Close() })
	rows := fiveOrders(t, em)

	pt.declare(t, ordersPromoted())
	var frozenErr error
	out, err := pt.promote(t, func(o *promotionOptions) {
		o.afterPage = once(func() { frozenErr = updateOrder(em, rows[0], map[string]any{"qty": 50}) })
	})
	if err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if !errors.Is(frozenErr, schemaledger.ErrWritesFrozen) {
		t.Fatalf("a write during the freeze = %v, want ErrWritesFrozen", frozenErr)
	}
	if err := updateOrder(em, rows[0], map[string]any{"qty": 50}); !errors.Is(err, schemaledger.ErrWriterSuperseded) {
		t.Fatalf("a write after the activation = %v, want ErrWriterSuperseded", err)
	}
	if s := pt.stored(t, rows[0]); s.qty == nil || *s.qty != 1 || s.records != 1 {
		t.Fatalf("the refused writes changed the row: %+v", s)
	}

	// Restarted on the promoted directory, the stale registry is refused:
	// it would store qty in eav_data under a generation the fence admits.
	if _, err := pt.managerWith(stale, pt.opts.schemaDir, forma.EnginePostgreSQL); err == nil ||
		!strings.Contains(err.Error(), "config.SchemaRegistry rejected") || !strings.Contains(err.Error(), "the registry declares id 3 text EAV-only") {
		t.Fatalf("a manager on the stale registry = %v, want it refused for an attribute it still declares EAV-only", err)
	}
	// One that serves the promoted declaration writes.
	current, err := schemameta.NewControlPlaneSchemaRegistryContext(context.Background(), pt.pool, pt.opts.schemaTable, pt.opts.schemaDir)
	if err != nil {
		t.Fatalf("load the promoted declaration: %v", err)
	}
	after, err := pt.managerWith(plainRegistry{current}, pt.opts.schemaDir, forma.EnginePostgreSQL)
	if err != nil {
		t.Fatalf("start a manager on a registry serving the promoted declaration: %v", err)
	}
	t.Cleanup(func() { _ = after.Close() })
	if err := updateOrder(after, rows[0], map[string]any{"qty": 51}); err != nil {
		t.Fatalf("write through it: %v", err)
	}
	if s := pt.stored(t, rows[0]); s.qty == nil || *s.qty != 51 || s.records != 0 {
		t.Fatalf("the row stores %+v", s)
	}
}

// TestAPromotionUnderTheDSQLEngineWaitsOutItsDrain runs the procedure under
// the aurora-dsql engine's forms on PostgreSQL: guard rows for row locks, no
// advisory lock, and a freeze that excludes writers by its age. The drain
// here is a fraction of a second; on Aurora DSQL it is the transaction limit
// plus a margin (schemaledger.DSQLDrainMillis).
func TestAPromotionUnderTheDSQLEngineWaitsOutItsDrain(t *testing.T) {
	pt := newPromotionTarget(t)
	registry, err := factory.NewFileSchemaRegistry(pt.pool, pt.opts.schemaTable, pt.opts.schemaDir)
	if err != nil {
		t.Fatalf("load the registry: %v", err)
	}
	em, err := pt.managerWith(registry, pt.opts.schemaDir, forma.EngineAuroraDSQL)
	if err != nil {
		t.Fatalf("start an aurora-dsql manager: %v", err)
	}
	t.Cleanup(func() { _ = em.Close() })
	rows := fiveOrders(t, em)

	const drain = 700 * time.Millisecond
	pt.declare(t, ordersPromoted())
	var frozenErr error
	started := time.Now()
	out, err := pt.promote(t, func(o *promotionOptions) {
		o.engine, o.drainMillis = forma.EngineAuroraDSQL, drain.Milliseconds()
		o.afterPage = once(func() { frozenErr = updateOrder(em, rows[4], map[string]any{"qty": 50}) })
	})
	if err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if elapsed := time.Since(started); elapsed < drain || !strings.Contains(out, "Waiting") {
		t.Fatalf("the run took %s and reported no wait, want at least the %s drain\n%s", elapsed, drain, out)
	}
	if !errors.Is(frozenErr, schemaledger.ErrWritesFrozen) {
		t.Fatalf("a write during the freeze = %v, want ErrWritesFrozen", frozenErr)
	}
	if err := updateOrder(em, rows[4], map[string]any{"qty": 50}); !errors.Is(err, schemaledger.ErrWriterSuperseded) {
		t.Fatalf("a write from the old declaration = %v, want ErrWriterSuperseded", err)
	}
	for i, row := range rows {
		if s := pt.stored(t, row); s.qty == nil || int(*s.qty) != i+1 {
			t.Fatalf("row %d stores %+v", i, s)
		}
	}
}

// TestARepairPageWaitsForTheWriterOfItsRow: a page takes its rows' write
// locks before it reads them, so it judges what the previous writer left.
// Here that writer deletes the row: the record the page selected is gone by
// the time the page reads, and nothing is written back.
func TestARepairPageWaitsForTheWriterOfItsRow(t *testing.T) {
	pt := newPromotionTargetOn(t, ordersPromoted())
	em := pt.manager(t)
	row := createOrder(t, em, map[string]any{"sku": "a"})
	pt.insertRecord(t, row, 2, nil, 7)
	txr, err := factory.NewTransactor(em)
	if err != nil {
		t.Fatalf("transactor: %v", err)
	}
	ctx := context.Background()
	deleted, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- txr.InTx(ctx, func(ctx context.Context, tx forma.Tx) error {
			err := tx.Delete(ctx, &forma.EntityOperation{EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema, RowID: row}})
			close(deleted)
			<-release
			return err
		})
	}()
	<-deleted
	repaired := make(chan error, 1)
	var out string
	go func() {
		var err error
		out, err = pt.repair(t)
		repaired <- err
	}()
	select {
	case err := <-repaired:
		t.Fatalf("the repair finished while a writer held its row: %v\n%s", err, out)
	case <-time.After(500 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("the delete in flight: %v", err)
	}
	if err := <-repaired; err != nil || !strings.Contains(out, "0 record(s) moved") {
		t.Fatalf("the repair after the delete = %v, want nothing moved\n%s", err, out)
	}
	var left int
	if err := pt.pool.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE ltbase_row_id = $1", quoteIdentifier(pt.opts.entityMain)), row).Scan(&left); err != nil || left != 0 {
		t.Fatalf("the deleted row: %d left, err %v", left, err)
	}
}

// TestARecordUnderASystemColumnAliasIsRefusedAndDiscardedOnlyOnRequest: an
// alias reads the store's own value and no write reaches its column, so a
// record under it can be moved nowhere. The read refuses the row rather than
// answer the system value over it, and only --discard-aliased deletes it.
func TestARecordUnderASystemColumnAliasIsRefusedAndDiscardedOnlyOnRequest(t *testing.T) {
	attrs := "{" + boundAttr("sku", 1, "text", "text_01") + "," + boundAttr("made", 4, "bigint", "ltbase_created_at") + "}"
	pt := newPromotionTargetOn(t, attrs)
	em := pt.manager(t)
	row := createOrder(t, em, map[string]any{"sku": "a"})
	pt.insertRecord(t, row, 4, nil, 123)

	if _, err := em.Get(context.Background(), getRequest(row)); err == nil || !strings.Contains(err.Error(), "aliases system column ltbase_created_at") {
		t.Fatalf("a read of the row = %v, want a refusal naming the alias", err)
	}
	if report, err := pt.validate(t); err == nil || !strings.Contains(report, retainedUnheldCategory) || !strings.Contains(report, "aliases system column") {
		t.Fatalf("the validator = %v\n%s", err, report)
	}
	out, err := pt.repair(t)
	if err == nil || !strings.Contains(out, "--discard-aliased") {
		t.Fatalf("repair-retained = %v, want the record listed\n%s", err, out)
	}
	if out, err := pt.repair(t, func(o *retainedRepairOptions) { o.discardAliased = true }); err != nil || !strings.Contains(out, "1 deleted") {
		t.Fatalf("repair-retained --discard-aliased = %v\n%s", err, out)
	}
	if got := getOrder(t, em, row); got["made"] == nil {
		t.Fatalf("after the discard the row reads %v, want the alias answered from its column", got)
	}
}

// TestABackfillWaitsOutAWriterAdmittedJustBeforeASlowFreezeCommit (R1-F1):
// under the aurora-dsql engine a freeze excludes writers by its age, and the
// age is counted from no earlier than the freeze's commit. Here the freeze's
// transaction takes longer than a whole drain to commit, and a write
// transaction is admitted just before the commit: it reads the schema
// unfrozen, writes another row first and the first page's row after half a
// drain. Counted from the freeze statement, the drain would be over at the
// commit, the first page would backfill the row before that write, and the
// binding would be recorded over a column that lacks its value. Counted from
// the commit, the page runs after the writer ended, and moves what it wrote.
func TestABackfillWaitsOutAWriterAdmittedJustBeforeASlowFreezeCommit(t *testing.T) {
	pt := newPromotionTarget(t)
	registry, err := factory.NewFileSchemaRegistry(pt.pool, pt.opts.schemaTable, pt.opts.schemaDir)
	if err != nil {
		t.Fatalf("load the registry: %v", err)
	}
	em, err := pt.managerWith(registry, pt.opts.schemaDir, forma.EngineAuroraDSQL)
	if err != nil {
		t.Fatalf("start an aurora-dsql manager: %v", err)
	}
	t.Cleanup(func() { _ = em.Close() })
	txr, err := factory.NewTransactor(em)
	if err != nil {
		t.Fatalf("transactor: %v", err)
	}
	rows := fiveOrders(t, em)
	first, last := rows[0], rows[4]

	const drain = 800 * time.Millisecond
	ctx := context.Background()
	admitted, wrote := make(chan struct{}), make(chan error, 1)
	pt.declare(t, ordersPromoted())
	out, err := pt.promote(t, func(o *promotionOptions) {
		o.engine, o.drainMillis = forma.EngineAuroraDSQL, drain.Milliseconds()
		o.beforeFreezeCommit = func() {
			time.Sleep(drain + 200*time.Millisecond)
			go func() {
				wrote <- txr.InTx(ctx, func(ctx context.Context, tx forma.Tx) error {
					if _, err := tx.Update(ctx, orderUpdate(last, 50)); err != nil {
						return err
					}
					close(admitted)
					time.Sleep(drain / 2)
					_, err := tx.Update(ctx, orderUpdate(first, 10))
					return err
				})
			}()
			<-admitted
		}
	})
	if err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if err := <-wrote; err != nil {
		t.Fatalf("the write admitted before the freeze committed: %v", err)
	}
	if s := pt.stored(t, first); s.qty == nil || *s.qty != 10 {
		t.Fatalf("the first page's row stores %+v, want the in-flight write's 10 in the column", s)
	}
	if s := pt.stored(t, last); s.qty == nil || *s.qty != 50 {
		t.Fatalf("the last row stores %+v, want the in-flight write's 50 in the column", s)
	}
	promoted := pt.manager(t)
	if got := getOrder(t, promoted, first); fmt.Sprint(got["qty"]) != "10" {
		t.Fatalf("after the promotion the first row reads %v", got)
	}
}

// orderUpdate sets qty on row.
func orderUpdate(row uuid.UUID, qty int) *forma.EntityOperation {
	return &forma.EntityOperation{
		EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema, RowID: row}, Updates: map[string]any{"qty": qty},
	}
}
