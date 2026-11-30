package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// TestARecordUnderARetiredBindingIsRefusedOrRepairedOnceDeclaredAgain: a
// retired attribute keeps its main column and its eav_data records, and
// declaring it again is an ordinary apply that moves no value. So a record a
// release before apply-promotion left behind a NULL column of a binding that
// was then retired is still there when the attribute comes back:
//
//   - declared again unrepaired, the row is refused on a read and on an
//     unrelated update, which would otherwise delete the record;
//   - repair-retained judges a retired binding and lists its record, but
//     moves nothing into its column (R2-F2 of round 2): no flush exports a
//     retired attribute, so the row it queued would be published without
//     the value, and declaring the attribute again republishes nothing;
//   - declared again, the repair moves the record and queues the row, and
//     the value reads.
func TestARecordUnderARetiredBindingIsRefusedOrRepairedOnceDeclaredAgain(t *testing.T) {
	pt := newPromotionTargetOn(t, ordersPromoted())
	row := createOrder(t, pt.manager(t), map[string]any{"sku": "a"})
	pt.insertRecord(t, row, 2, nil, 7)
	withoutQty := "{" + boundAttr("sku", 1, "text", "text_01") + "," + boundAttr("note", 3, "text", "text_02") + "}"
	redeclare := func(attrs string, generation int64) {
		t.Helper()
		pt.declare(t, attrs)
		if out, err := pt.apply(t, false); err != nil {
			t.Fatalf("apply-schema: %v\n%s", err, out)
		}
		if gen := pt.active(t, promotionSchemaID); gen.Number != generation {
			t.Fatalf("active generation = %d, want %d", gen.Number, generation)
		}
	}

	// Retired, nothing reads qty: an unrelated update keeps the record.
	redeclare(withoutQty, 2)
	if err := updateOrder(pt.manager(t), row, map[string]any{"sku": "a2"}); err != nil {
		t.Fatalf("an update while qty is retired: %v", err)
	}
	if s := pt.stored(t, row); s.qty != nil || s.records != 1 {
		t.Fatalf("while qty is retired the row stores %+v, want the record kept behind the NULL column", s)
	}

	// Declared again unrepaired: the row is refused, never answered without qty.
	redeclare(ordersPromoted(), 3)
	em := pt.manager(t)
	before := pt.stored(t, row)
	if _, err := em.Get(context.Background(), getRequest(row)); err == nil || !strings.Contains(err.Error(), "repair-retained") {
		t.Fatalf("a read once qty is declared again = %v, want a refusal naming repair-retained", err)
	}
	if err := updateOrder(em, row, map[string]any{"sku": "a3"}); err == nil {
		t.Fatalf("an unrelated update of the row succeeded: it would have deleted the record")
	}
	if s := pt.stored(t, row); s != before {
		t.Fatalf("the refused update changed the row: %+v, was %+v", s, before)
	}

	// Retired again, the repair lists the record and moves nothing.
	redeclare(withoutQty, 4)
	pt.markFlushed(t)
	retired := pt.stored(t, row)
	if out, err := pt.repair(t); err == nil || !strings.Contains(out, "qty is retired") || !strings.Contains(out, "0 record(s) moved") {
		t.Fatalf("repair-retained over a retired binding = %v, want the record listed and nothing moved\n%s", err, out)
	}
	if _, queued := pt.dirtyVersion(t, row); queued || pt.stored(t, row) != retired {
		t.Fatalf("the repair while qty is retired wrote or queued the row: %+v, was %+v", pt.stored(t, row), retired)
	}

	// Declared again, the repair moves the record and queues the row.
	redeclare(ordersPromoted(), 5)
	if out, err := pt.repair(t); err != nil || !strings.Contains(out, "1 record(s) moved") {
		t.Fatalf("repair-retained once qty is declared again = %v, want the record moved\n%s", err, out)
	}
	repaired := pt.stored(t, row)
	if v, queued := pt.dirtyVersion(t, row); repaired.qty == nil || *repaired.qty != 7 || repaired.version <= retired.version || !queued || v != repaired.version {
		t.Fatalf("after the repair the row stores %+v (queued %t at %d), want qty 7 at a later version and the row queued at it", repaired, queued, v)
	}
	em = pt.manager(t)
	if got := getOrder(t, em, row); fmt.Sprint(got["qty"]) != "7" {
		t.Fatalf("after the repair the row reads %v, want qty 7", got)
	}
	if err := updateOrder(em, row, map[string]any{"sku": "a4"}); err != nil {
		t.Fatalf("an unrelated update after the repair: %v", err)
	}
	if got := getOrder(t, em, row); fmt.Sprint(got["qty"]) != "7" || fmt.Sprint(got["sku"]) != "a4" {
		t.Fatalf("after an unrelated update the row reads %v, want qty 7 and sku a4", got)
	}
}
