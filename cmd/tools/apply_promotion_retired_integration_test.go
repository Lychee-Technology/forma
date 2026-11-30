package main

import (
	"fmt"
	"strings"
	"testing"
)

// TestAPromotionOfAnAttributeOnceRetiredRepublishesTheRowsThatHoldIt
// (R1-F3): a flush while qty was retired published its rows without it, and
// declaring qty again EAV-only republishes none of them, so after the
// promotion the column and the OLTP read hold a value the published copy
// lacks. The ledger records the retirement, so the backfill queues every row
// that holds a record of qty at a later version: the dirty set then answers
// it from PostgreSQL until the next flush publishes it with the value. note,
// promoted in the same run, was never retired: the row that holds a record
// of note alone is not queued.
func TestAPromotionOfAnAttributeOnceRetiredRepublishesTheRowsThatHoldIt(t *testing.T) {
	pt := newPromotionTarget(t)
	em := pt.manager(t)
	holds := createOrder(t, em, map[string]any{"sku": "a", "qty": 4, "note": "n"})
	lacks := createOrder(t, em, map[string]any{"sku": "b", "note": "m"})
	pt.markFlushed(t)

	sku, note := boundAttr("sku", 1, "text", "text_01"), eavAttr("note", 3, "text")
	pt.declare(t, "{"+sku+","+note+"}")
	if out, err := pt.apply(t, false); err != nil {
		t.Fatalf("retire qty: %v\n%s", err, out)
	}
	// A write while qty is retired, then a flush: the copy it publishes has
	// no qty, and the record stays in eav_data.
	if err := updateOrder(pt.manager(t), holds, map[string]any{"sku": "a2"}); err != nil {
		t.Fatalf("an update while qty is retired: %v", err)
	}
	pt.markFlushed(t)
	pt.declare(t, ordersEAVOnly())
	if out, err := pt.apply(t, false); err != nil {
		t.Fatalf("declare qty again EAV-only: %v\n%s", err, out)
	}
	if _, ok := pt.dirtyVersion(t, holds); ok {
		t.Fatalf("declaring qty again queued the row; the case is not exercised")
	}
	before := pt.stored(t, holds)

	pt.declare(t, ordersPromoted())
	out, err := pt.promote(t, func(o *promotionOptions) { o.dryRun = true })
	if err != nil || !strings.Contains(out, "1 row(s) of a once-retired attribute to queue") {
		t.Fatalf("apply-promotion --dry-run = %v, want one row to queue\n%s", err, out)
	}
	if _, ok := pt.dirtyVersion(t, holds); ok {
		t.Fatalf("the dry run queued the row")
	}
	out, err = pt.promote(t)
	if err != nil || !strings.Contains(out, "queued 1 row(s) of a once-retired attribute") {
		t.Fatalf("apply-promotion = %v, want one row queued\n%s", err, out)
	}
	after := pt.stored(t, holds)
	if after.qty == nil || *after.qty != 4 || after.version <= before.version {
		t.Fatalf("the promoted row stores %+v, want qty 4 in the column at a version past %d", after, before.version)
	}
	if queued, ok := pt.dirtyVersion(t, holds); !ok || queued != after.version {
		t.Fatalf("the promoted row is queued at %d (%t), want its new version %d", queued, ok, after.version)
	}
	if _, ok := pt.dirtyVersion(t, lacks); ok {
		t.Fatalf("a row with no record of qty was queued")
	}
	if got := getOrder(t, pt.manager(t), holds); fmt.Sprint(got["qty"]) != "4" || got["sku"] != "a2" {
		t.Fatalf("after the promotion the row reads %v", got)
	}
}
