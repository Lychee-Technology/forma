package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/factory"
	"github.com/lychee-technology/forma/internal/promotion"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// fiveOrders creates five rows that each hold qty, and answers them in
// row-id order: with the fixture's two-row pages a pass takes three pages.
func fiveOrders(t *testing.T, em forma.EntityManager) []uuid.UUID {
	t.Helper()
	rows := make([]uuid.UUID, 5)
	for i := range rows {
		rows[i] = createOrder(t, em, map[string]any{"sku": fmt.Sprintf("s%d", i), "qty": i + 1})
	}
	for i := 1; i < len(rows); i++ {
		if bytes.Compare(rows[i-1][:], rows[i][:]) >= 0 {
			t.Fatalf("row ids are not in creation order: %s then %s", rows[i-1], rows[i])
		}
	}
	return rows
}

// once wraps f so a page hook runs it after the first page only.
func once(f func()) func() {
	var o sync.Once
	return func() { o.Do(f) }
}

// TestAFreezeWaitsForTheWriteInFlight: a write that passed the fence before
// the freeze commits first, and the backfill moves what it wrote. Without
// the wait the page could judge the row before the write committed, and the
// binding would be recorded over a column that lacks the value.
func TestAFreezeWaitsForTheWriteInFlight(t *testing.T) {
	pt := newPromotionTarget(t)
	em := pt.manager(t)
	row := createOrder(t, em, map[string]any{"sku": "a", "qty": 1})
	txr, err := factory.NewTransactor(em)
	if err != nil {
		t.Fatalf("transactor: %v", err)
	}
	ctx := context.Background()
	written, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- txr.InTx(ctx, func(ctx context.Context, tx forma.Tx) error {
			_, err := tx.Update(ctx, &forma.EntityOperation{
				EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema, RowID: row}, Updates: map[string]any{"qty": 2},
			})
			close(written)
			<-release
			return err
		})
	}()
	<-written

	pt.declare(t, ordersPromoted())
	promoted := make(chan error, 1)
	var out string
	go func() {
		var err error
		out, err = pt.promote(t)
		promoted <- err
	}()
	select {
	case err := <-promoted:
		t.Fatalf("the promotion finished while a write was in flight: %v\n%s", err, out)
	case <-time.After(500 * time.Millisecond):
	}
	if pt.fence(t).Frozen() {
		t.Fatalf("the freeze committed while a write that read the schema unfrozen was in flight")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("the write in flight: %v", err)
	}
	if err := <-promoted; err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if s := pt.stored(t, row); s.qty == nil || *s.qty != 2 {
		t.Fatalf("the row stores %+v, want the in-flight write's 2 in the column", s)
	}
}

// TestAFrozenSchemaRefusesWritesAndApplies: between the freeze and the
// activation no writer writes the schema and no apply records a generation
// for it, so the rows a page judged stay as it judged them.
func TestAFrozenSchemaRefusesWritesAndApplies(t *testing.T) {
	pt := newPromotionTarget(t)
	em := pt.manager(t)
	rows := fiveOrders(t, em)
	other := t.TempDir()
	writeOrders(t, other, "{"+boundAttr("sku", 1, "text", "text_01")+","+eavAttr("qty", 2, "integer")+","+eavAttr("note", 3, "text")+","+eavAttr("extra", 4, "text")+"}")

	pt.declare(t, ordersPromoted())
	var updateErr, createErr, applyErr error
	var applyOut bytes.Buffer
	out, err := pt.promote(t, func(o *promotionOptions) {
		o.afterPage = once(func() {
			updateErr = updateOrder(em, rows[0], map[string]any{"qty": 50})
			_, createErr = em.Create(context.Background(), &forma.EntityOperation{
				EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema}, Data: map[string]any{"sku": "late", "qty": 9},
			})
			applyErr = applySchemas(context.Background(), pt.pool,
				ledgerToolOptions{schemaTable: pt.opts.schemaTable, schemaDir: other, entityMain: pt.opts.entityMain}, &applyOut)
		})
	})
	if err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if !errors.Is(updateErr, schemaledger.ErrWritesFrozen) || !errors.Is(createErr, schemaledger.ErrWritesFrozen) {
		t.Fatalf("writes during the freeze = %v and %v, want ErrWritesFrozen", updateErr, createErr)
	}
	if !errors.Is(applyErr, schemaledger.ErrSchemaFrozen) {
		t.Fatalf("an apply during the freeze = %v, want ErrSchemaFrozen\n%s", applyErr, applyOut.String())
	}
	if s := pt.stored(t, rows[0]); s.qty == nil || *s.qty != 1 {
		t.Fatalf("the row stores %+v, want the value from before the freeze", s)
	}
}

// TestAPassStopsOnceAnotherRunActivatedThePromotion: a run still paging when
// a second run takes its freeze over and records the generation writes
// nothing more. Its next page would otherwise judge a row a writer on the
// promoted declaration has since written, find a column value with no
// record, and clear it.
func TestAPassStopsOnceAnotherRunActivatedThePromotion(t *testing.T) {
	pt := newPromotionTarget(t)
	rows := fiveOrders(t, pt.manager(t))
	last := rows[len(rows)-1]

	pt.declare(t, ordersPromoted())
	var secondErr, lateErr error
	var secondOut string
	out, err := pt.promote(t, func(o *promotionOptions) {
		o.afterPage = once(func() {
			secondOut, secondErr = pt.promote(t)
			lateErr = updateOrder(pt.manager(t), last, map[string]any{"qty": 99})
		})
	})
	if secondErr != nil || lateErr != nil {
		t.Fatalf("the second run = %v, the write after it = %v\n%s", secondErr, lateErr, secondOut)
	}
	if !errors.Is(err, schemaledger.ErrFreezeLost) || !strings.Contains(out, "lowered nothing") {
		t.Fatalf("the first run = %v, want ErrFreezeLost and nothing lowered\n%s", err, out)
	}
	if s := pt.stored(t, last); s.qty == nil || *s.qty != 99 || s.records != 0 {
		t.Fatalf("the row written after the activation stores %+v, want its 99 kept", s)
	}
	if state := pt.fence(t); state.Frozen() || state.Generation != 2 {
		t.Fatalf("fence = %+v, want generation 2 and no freeze", state)
	}
}

// TestAPassStopsOnceItsFreezeIsAborted: after --abort the run writes nothing
// more, the old generation stays active and its writers write again. A later
// run moves what they wrote.
func TestAPassStopsOnceItsFreezeIsAborted(t *testing.T) {
	pt := newPromotionTarget(t)
	em := pt.manager(t)
	rows := fiveOrders(t, em)
	last := rows[len(rows)-1]

	pt.declare(t, ordersPromoted())
	var abortErr, writeErr error
	out, err := pt.promote(t, func(o *promotionOptions) {
		o.afterPage = once(func() {
			_, abortErr = pt.promote(t, func(o *promotionOptions) { o.abort = true })
			writeErr = updateOrder(em, last, map[string]any{"qty": 50})
		})
	})
	if abortErr != nil || writeErr != nil {
		t.Fatalf("abort = %v, the write after it = %v", abortErr, writeErr)
	}
	if !errors.Is(err, schemaledger.ErrFreezeLost) {
		t.Fatalf("the aborted run = %v, want ErrFreezeLost\n%s", err, out)
	}
	if state := pt.fence(t); state.Frozen() || state.Generation != 1 || state.Floor != 0 {
		t.Fatalf("fence after the abort = %+v, want generation 1, no freeze and no floor", state)
	}
	if s := pt.stored(t, last); s.qty != nil || s.records != 1 {
		t.Fatalf("the row the aborted run never reached stores %+v", s)
	}
	if got := getOrder(t, em, last); fmt.Sprint(got["qty"]) != "50" {
		t.Fatalf("the old declaration reads %v after the abort", got)
	}
	if out, err := pt.promote(t); err != nil {
		t.Fatalf("the next run: %v\n%s", err, out)
	}
	if s := pt.stored(t, last); s.qty == nil || *s.qty != 50 {
		t.Fatalf("after the next run the row stores %+v", s)
	}
}

// TestAStalePlanFreezesNothing: a run that planned against a generation an
// apply has since replaced freezes nothing and touches no column. Here the
// apply bound another attribute to the column the plan promotes onto, and a
// writer stored its value there.
func TestAStalePlanFreezesNothing(t *testing.T) {
	pt := newPromotionTarget(t)
	ctx := context.Background()
	row := createOrder(t, pt.manager(t), map[string]any{"sku": "a", "qty": 7})

	promotedDir := t.TempDir()
	writeOrders(t, promotedDir, ordersPromoted())
	decl, _, err := schemameta.ReadDeclaration(promotedDir, promotionSchema, promotionSchemaID)
	if err != nil {
		t.Fatalf("read the promoted declaration: %v", err)
	}
	plan, err := promotion.Plan(ctx, pt.pool, pt.opts.schemaTable, decl)
	if err != nil || promotion.Promotable(plan) != nil {
		t.Fatalf("plan = %v, promotable = %v", err, promotion.Promotable(plan))
	}

	withRank := "{" + boundAttr("sku", 1, "text", "text_01") + "," + eavAttr("qty", 2, "integer") + "," + eavAttr("note", 3, "text") + "," +
		boundAttr("rank", 4, "integer", "integer_01") + "}"
	pt.declare(t, withRank)
	if out, err := pt.apply(t, false); err != nil {
		t.Fatalf("the competing apply: %v\n%s", err, out)
	}
	if err := updateOrder(pt.manager(t), row, map[string]any{"rank": 4}); err != nil {
		t.Fatalf("write rank: %v", err)
	}

	var out bytes.Buffer
	err = promotion.Apply(ctx, pt.pool, pt.promotionOptions().run(&out), plan)
	if !errors.Is(err, schemaledger.ErrGenerationConflict) {
		t.Fatalf("the stale run = %v, want ErrGenerationConflict\n%s", err, out.String())
	}
	if s := pt.stored(t, row); s.qty == nil || *s.qty != 4 {
		t.Fatalf("integer_01 holds %v, want rank's 4 untouched", s.qty)
	}
	if state := pt.fence(t); state.Frozen() || state.Generation != 2 {
		t.Fatalf("fence = %+v, want generation 2 and no freeze", state)
	}
	// Planned again, the promotion is refused: the column is rank's, and
	// dropping rank from the declaration does not release it.
	pt.declare(t, ordersPromoted())
	refused, err := pt.promote(t)
	if err == nil || !strings.Contains(refused, "holds the stored values of attribute rank") {
		t.Fatalf("promoting onto rank's column = %v\n%s", err, refused)
	}
}
