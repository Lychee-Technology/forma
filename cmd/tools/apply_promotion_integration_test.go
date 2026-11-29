package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lychee-technology/forma/internal/schemaledger"
)

// TestApplyPromotionMovesEveryValueAndRecordsTheGeneration is the procedure
// end to end (#742): apply-schema refuses the binding, apply-promotion fills
// the columns and records it, the promoted declaration reads what the
// EAV-only one read, and the old process is refused its writes.
func TestApplyPromotionMovesEveryValueAndRecordsTheGeneration(t *testing.T) {
	pt := newPromotionTarget(t)
	before := pt.manager(t)
	full := createOrder(t, before, map[string]any{"sku": "a", "qty": 7, "note": "seven"})
	partial := createOrder(t, before, map[string]any{"sku": "b", "qty": 8})
	bare := createOrder(t, before, map[string]any{"sku": "c"})
	versions := map[string]int64{"full": pt.stored(t, full).version, "partial": pt.stored(t, partial).version}

	pt.declare(t, ordersPromoted())
	out, err := pt.apply(t, false)
	if err == nil || !strings.Contains(out, "apply-promotion") || !strings.Contains(out, "needs apply-promotion") {
		t.Fatalf("apply-schema = %v, want the promotion refused and apply-promotion named\n%s", err, out)
	}
	if gen := pt.active(t, promotionSchemaID); gen.Number != 1 {
		t.Fatalf("a refused apply recorded generation %d", gen.Number)
	}

	out, err = pt.promote(t)
	if err != nil {
		t.Fatalf("apply-promotion: %v\n%s", err, out)
	}
	if !strings.Contains(out, "moved 3 value(s)") || !strings.Contains(out, "Recorded generation 2") {
		t.Fatalf("apply-promotion reported:\n%s", out)
	}
	if state := pt.fence(t); state.Frozen() || state.Generation != 2 || state.Floor != 2 {
		t.Fatalf("fence after the promotion = %+v, want generation 2, floor 2, not frozen", state)
	}
	if s := pt.stored(t, full); s.qty == nil || *s.qty != 7 || s.note == nil || *s.note != "seven" || s.records != 2 || s.version != versions["full"] {
		t.Fatalf("full row stores %+v, want both columns filled, both records kept and the version unchanged", s)
	}
	if s := pt.stored(t, partial); s.qty == nil || *s.qty != 8 || s.note != nil || s.version != versions["partial"] {
		t.Fatalf("partial row stores %+v", s)
	}
	if s := pt.stored(t, bare); s.qty != nil || s.note != nil {
		t.Fatalf("bare row stores %+v", s)
	}

	after := pt.manager(t)
	if got := getOrder(t, after, full); fmt.Sprint(got["qty"]) != "7" || got["note"] != "seven" {
		t.Fatalf("the promoted declaration reads %v", got)
	}
	// The process still on the EAV-only declaration is refused its writes.
	err = updateOrder(before, full, map[string]any{"qty": 9})
	if !errors.Is(err, schemaledger.ErrWriterSuperseded) {
		t.Fatalf("a write from the old declaration = %v, want ErrWriterSuperseded", err)
	}
	// A write under the promoted declaration stores the column and drops
	// the retained records of the row.
	if err := updateOrder(after, full, map[string]any{"qty": 9}); err != nil {
		t.Fatalf("update under the promoted declaration: %v", err)
	}
	if s := pt.stored(t, full); s.qty == nil || *s.qty != 9 || s.records != 0 {
		t.Fatalf("after the update the row stores %+v", s)
	}
}
