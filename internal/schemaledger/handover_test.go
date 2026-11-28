package schemaledger

import (
	"testing"

	"github.com/lychee-technology/forma"
)

func handoverOf(t *testing.T, plan Plan) ColumnHandover {
	t.Helper()
	if refusals := plan.Refusals(); len(refusals) != 0 {
		t.Fatalf("a handover is not refused by the plan itself, got %v", refusals)
	}
	if len(plan.Handovers) != 1 {
		t.Fatalf("handovers = %+v, want one", plan.Handovers)
	}
	return plan.Handovers[0]
}

// TestPlanApplyListsAColumnAReAddedAttributeLeft is the review's sequence
// (#741, R1-F1): retired x is re-added on its column, and a later apply
// moves x off it while y takes it. Neither generation binds the column
// twice, so the plan allows it, but y would read x's stored values: the
// plan lists the handover, which apply-schema verifies.
func TestPlanApplyListsAColumnAReAddedAttributeLeft(t *testing.T) {
	active := gen(2, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")))
	readded := PlanApply(active, decl("h2", bound(1, "x", forma.ValueTypeInteger, "integer_01")))
	if refusals := readded.Refusals(); len(refusals) != 0 || len(readded.Handovers) != 0 {
		t.Fatalf("re-adding x on its column takes nothing, got refusals %v, handovers %+v", refusals, readded.Handovers)
	}

	next := Generation{SchemaID: 9, Number: 3, Hash: "h2", Entries: readded.Entries}
	plan := PlanApply(next, decl("h3", bound(1, "x", forma.ValueTypeInteger, "integer_02"), bound(2, "y", forma.ValueTypeInteger, "integer_01")))
	h := handoverOf(t, plan)
	if h.Column != "integer_01" || h.Taker.AttrID != 2 || len(h.Former) != 1 || h.Former[0].AttrID != 1 {
		t.Fatalf("handover = %+v, want y taking integer_01 from x", h)
	}
	mustMention(t, h.String(), "attribute y (id 2, integer) takes main column integer_01", "attribute x (id 1)")
}

// TestPlanApplyListsAColumnAnEarlierGenerationBound: x moves off integer_01
// in one apply and y takes it in the next. The active generation no longer
// binds integer_01, so only the ledger's bindings of earlier generations
// show that x's values may still be there.
func TestPlanApplyListsAColumnAnEarlierGenerationBound(t *testing.T) {
	active := gen(4, "h3", bound(1, "x", forma.ValueTypeInteger, "integer_02"))
	next := decl("h4", bound(1, "x", forma.ValueTypeInteger, "integer_02"), bound(2, "y", forma.ValueTypeInteger, "integer_01"))
	if plan := PlanApply(active, next); len(plan.Handovers) != 0 {
		t.Fatalf("without the ledger's bindings the active generation alone shows no former owner, got %+v", plan.Handovers)
	}

	active.Bindings = []Entry{{AttrID: 1, Name: "x", Column: "integer_01"}, {AttrID: 1, Name: "x", Column: "integer_02"}}
	h := handoverOf(t, PlanApply(active, next))
	if h.Column != "integer_01" || h.Taker.Name != "y" || len(h.Former) != 1 || h.Former[0].Name != "x" {
		t.Fatalf("handover = %+v, want y taking integer_01 from x", h)
	}
}

// TestPlanApplyTakesNothingFromNoOtherAttribute: a column no other
// attribute held, an entry keeping its column and an entry returning to a
// column only it held are no handover; a column bound twice is a conflict,
// refused, not a handover.
func TestPlanApplyTakesNothingFromNoOtherAttribute(t *testing.T) {
	active := gen(4, "h3", bound(1, "x", forma.ValueTypeInteger, "integer_02"), bound(3, "z", forma.ValueTypeText, "text_01"))
	active.Bindings = []Entry{{AttrID: 1, Name: "x", Column: "integer_01"}, {AttrID: 1, Name: "x", Column: "integer_02"},
		{AttrID: 3, Name: "z", Column: "text_01"}}
	for name, d := range map[string]Declaration{
		"free column":     decl("h4", bound(1, "x", forma.ValueTypeInteger, "integer_02"), bound(2, "y", forma.ValueTypeInteger, "integer_03")),
		"kept column":     decl("h4", bound(1, "x", forma.ValueTypeInteger, "integer_02"), eav(3, "z", forma.ValueTypeText)),
		"own past column": decl("h4", bound(1, "x", forma.ValueTypeInteger, "integer_01"), bound(3, "z", forma.ValueTypeText, "text_01")),
	} {
		t.Run(name, func(t *testing.T) {
			plan := PlanApply(active, d)
			if refusals := plan.Refusals(); len(refusals) != 0 || len(plan.Handovers) != 0 {
				t.Fatalf("refusals %v, handovers %+v, want neither", refusals, plan.Handovers)
			}
		})
	}

	plan := PlanApply(active, decl("h4", bound(1, "x", forma.ValueTypeInteger, "integer_02"), bound(2, "y", forma.ValueTypeInteger, "integer_02")))
	if len(plan.Refusals()) != 1 || len(plan.Handovers) != 0 {
		t.Fatalf("a column bound twice is a conflict alone, got refusals %v, handovers %+v", plan.Refusals(), plan.Handovers)
	}
}
