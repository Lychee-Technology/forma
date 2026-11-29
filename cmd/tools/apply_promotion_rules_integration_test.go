package main

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/factory"
)

// insertRecord writes an eav_data record directly, as a release from before
// the fence, or direct SQL, could have left it.
func (pt *promotionTarget) insertRecord(t *testing.T, rowID uuid.UUID, attrID int16, text *string, numeric any) {
	t.Helper()
	_, err := pt.pool.Exec(context.Background(), fmt.Sprintf(
		"INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text, value_numeric) VALUES ($1, $2, $3, '', $4, $5)",
		quoteIdentifier(pt.opts.eavTable)), promotionSchemaID, rowID, attrID, text, numeric)
	if err != nil {
		t.Fatalf("insert a record of attribute %d on %s: %v", attrID, rowID, err)
	}
}

func (pt *promotionTarget) deleteRecords(t *testing.T, rowID uuid.UUID, attrID int16) {
	t.Helper()
	_, err := pt.pool.Exec(context.Background(), fmt.Sprintf("DELETE FROM %s WHERE schema_id = $1 AND row_id = $2 AND attr_id = $3",
		quoteIdentifier(pt.opts.eavTable)), promotionSchemaID, rowID, attrID)
	if err != nil {
		t.Fatalf("delete the records of attribute %d on %s: %v", attrID, rowID, err)
	}
}

// TestAnUnsetInFlightAtTheFreezeIsNotWrittenBack is the interleaving the
// Unset ruling names (#684): a clear of the attribute must not be undone by
// a backfill that read the record before it. The freeze waits for the Unset
// in flight, and the page reads the row after it.
func TestAnUnsetInFlightAtTheFreezeIsNotWrittenBack(t *testing.T) {
	pt := newPromotionTarget(t)
	em := pt.manager(t)
	row := createOrder(t, em, map[string]any{"sku": "a", "qty": 7, "note": "keep"})
	txr, err := factory.NewTransactor(em)
	if err != nil {
		t.Fatalf("transactor: %v", err)
	}
	ctx := context.Background()
	cleared, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- txr.InTx(ctx, func(ctx context.Context, tx forma.Tx) error {
			_, err := tx.Update(ctx, &forma.EntityOperation{
				EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema, RowID: row}, UpdateOps: []forma.UpdateOp{forma.Unset("qty")},
			})
			close(cleared)
			<-release
			return err
		})
	}()
	<-cleared
	pt.declare(t, ordersPromoted())
	promoted := make(chan error, 1)
	var out string
	go func() {
		var err error
		out, err = pt.promote(t)
		promoted <- err
	}()
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("the Unset in flight: %v", err)
	}
	if err := <-promoted; err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if s := pt.stored(t, row); s.qty != nil || s.note == nil || *s.note != "keep" {
		t.Fatalf("the row stores %+v, want qty cleared and note moved", s)
	}
	if got := getOrder(t, pt.manager(t), row); got["qty"] != nil || got["note"] != "keep" {
		t.Fatalf("the promoted declaration reads %v, want no qty", got)
	}
}

// TestAFailedPromotionKeepsTheOldGenerationAndARetryMovesWhatChanged covers
// failure, recovery and the conflict rules of a promotion. A record with no
// lossless image stops the run: nothing is recorded, the freeze is lowered,
// and the old declaration reads and writes as before. The columns the failed
// run filled are then outdated by an update and an Unset under the old
// declaration, and the next run makes each column hold the record again,
// clearing the one whose record is gone.
func TestAFailedPromotionKeepsTheOldGenerationAndARetryMovesWhatChanged(t *testing.T) {
	pt := newPromotionTarget(t)
	em := pt.manager(t)
	updated := createOrder(t, em, map[string]any{"sku": "a", "qty": 7})
	unset := createOrder(t, em, map[string]any{"sku": "b", "qty": 8})
	bad := createOrder(t, em, map[string]any{"sku": "c"})
	// A fraction under an integer attribute: the EAV-only read refuses it
	// (#729), so it has no image.
	pt.insertRecord(t, bad, 2, nil, 1.5)

	pt.declare(t, ordersPromoted())
	out, err := pt.promote(t)
	if err == nil || !strings.Contains(out, "have no lossless image") || !strings.Contains(out, bad.String()) || !strings.Contains(out, "Lowered the freeze") {
		t.Fatalf("apply-promotion = %v, want the record listed and the freeze lowered\n%s", err, out)
	}
	if state := pt.fence(t); state.Frozen() || state.Generation != 1 || state.Floor != 0 {
		t.Fatalf("fence after the failed run = %+v, want generation 1 active and writable", state)
	}
	if s := pt.stored(t, updated); s.qty == nil || *s.qty != 7 || s.records != 1 {
		t.Fatalf("the failed run left %+v, want its column filled and its record kept", s)
	}
	if got := getOrder(t, em, updated); fmt.Sprint(got["qty"]) != "7" {
		t.Fatalf("the old declaration reads %v after the failed run", got)
	}

	// The old declaration writes again; the columns above are now stale.
	if err := updateOrder(em, updated, map[string]any{"qty": 70}); err != nil {
		t.Fatalf("update under the old declaration: %v", err)
	}
	if err := updateOrder(em, unset, nil, forma.Unset("qty")); err != nil {
		t.Fatalf("unset under the old declaration: %v", err)
	}
	if s := pt.stored(t, unset); s.qty == nil || *s.qty != 8 || s.records != 0 {
		t.Fatalf("after the Unset the row stores %+v: the test needs the stale column value", s)
	}
	pt.deleteRecords(t, bad, 2)

	out, err = pt.promote(t)
	if err != nil || !strings.Contains(out, "cleared 1 column value(s)") {
		t.Fatalf("the retry = %v\n%s", err, out)
	}
	if s := pt.stored(t, updated); s.qty == nil || *s.qty != 70 {
		t.Fatalf("the updated row stores %+v, want the record's 70 over the stale 7", s)
	}
	if s := pt.stored(t, unset); s.qty != nil {
		t.Fatalf("the unset row stores %+v, want the stale column value cleared, not served as the attribute", s)
	}
	after := pt.manager(t)
	if got := getOrder(t, after, unset); got["qty"] != nil {
		t.Fatalf("the promoted declaration reads %v for the unset row", got)
	}
	// Idempotent: nothing is left to promote, and the tool says so.
	if _, err := pt.promote(t); err == nil || !strings.Contains(err.Error(), "promotes no attribute") {
		t.Fatalf("a run after the promotion = %v", err)
	}
}

// TestApplySchemaRefusesEveryBindingOfAnEAVOnlyAttribute: no apply-schema
// path records an EAV-only attribute on a column. A system column is refused
// outright, since no backfill could move a value there, and so is a retired
// attribute declared again with a binding.
func TestApplySchemaRefusesEveryBindingOfAnEAVOnlyAttribute(t *testing.T) {
	pt := newPromotionTarget(t)
	row := createOrder(t, pt.manager(t), map[string]any{"sku": "a", "qty": 7})

	sku, note := boundAttr("sku", 1, "text", "text_01"), eavAttr("note", 3, "text")
	// stamp is an EAV-only bigint, the type a timestamp system column admits.
	pt.declare(t, "{"+sku+","+eavAttr("qty", 2, "integer")+","+note+","+eavAttr("stamp", 4, "bigint")+"}")
	if out, err := pt.apply(t, false); err != nil {
		t.Fatalf("add stamp: %v\n%s", err, out)
	}
	cases := map[string]struct{ attrs, want string }{
		"a main column": {"{" + sku + "," + boundAttr("qty", 2, "integer", "integer_01") + "," + note + "," + eavAttr("stamp", 4, "bigint") + "}",
			"apply-promotion"},
		"a system column": {"{" + sku + "," + eavAttr("qty", 2, "integer") + "," + note + "," + boundAttr("stamp", 4, "bigint", "ltbase_created_at") + "}",
			"is a system column"},
	}
	for name, tc := range cases {
		pt.declare(t, tc.attrs)
		out, err := pt.apply(t, false)
		if err == nil || !strings.Contains(out, tc.want) {
			t.Fatalf("%s: apply-schema = %v, want a refusal naming %q\n%s", name, err, tc.want, out)
		}
		// apply-promotion refuses what no backfill exists for.
		if name == "a system column" {
			if out, err := pt.promote(t); err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("%s: apply-promotion = %v\n%s", name, err, out)
			}
		}
	}
	// Retire qty, then declare it again bound: refused, with the order to follow.
	pt.declare(t, "{"+sku+","+note+","+eavAttr("stamp", 4, "bigint")+"}")
	if out, err := pt.apply(t, false); err != nil {
		t.Fatalf("retire qty: %v\n%s", err, out)
	}
	pt.declare(t, "{"+sku+","+boundAttr("qty", 2, "integer", "integer_01")+","+note+","+eavAttr("stamp", 4, "bigint")+"}")
	for tool, run := range map[string]func() (string, error){
		"apply-schema":    func() (string, error) { return pt.apply(t, false) },
		"apply-promotion": func() (string, error) { return pt.promote(t) },
	} {
		if out, err := run(); err == nil || !strings.Contains(out, "Declare it again EAV-only with apply-schema first") {
			t.Fatalf("%s on a retired EAV-only attribute = %v\n%s", tool, err, out)
		}
	}
	if gen := pt.active(t, promotionSchemaID); gen.Number != 3 {
		t.Fatalf("the refusals recorded generation %d", gen.Number)
	}
	if s := pt.stored(t, row); s.qty != nil || s.records != 1 {
		t.Fatalf("the refusals changed the row: %+v", s)
	}
	if state := pt.fence(t); state.Frozen() {
		t.Fatalf("a refused promotion left the schema frozen: %+v", state)
	}
}
