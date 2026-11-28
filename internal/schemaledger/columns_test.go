package schemaledger

import (
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
)

func retired(e Entry) Entry {
	e.Retired = true
	return e
}

func mustMention(t *testing.T, got string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(got, part) {
			t.Fatalf("%q does not mention %q", got, part)
		}
	}
}

// TestPlanApplyRefusesANewAttributeOnAHandDeletedEntrysColumn is #741's
// example: x's entry is hand-deleted from the attributes file and y takes
// its column. The ledger carries x forward, so the plan sees both.
func TestPlanApplyRefusesANewAttributeOnAHandDeletedEntrysColumn(t *testing.T) {
	active := gen(1, "h1", bound(1, "x", forma.ValueTypeInteger, "integer_01"))
	plan := PlanApply(active, decl("h2", bound(2, "y", forma.ValueTypeInteger, "integer_01")))
	refusals := plan.Refusals()
	if len(refusals) != 1 {
		t.Fatalf("refusals = %v, want the integer_01 conflict alone", refusals)
	}
	mustMention(t, refusals[0], "schema orders (id 9)", "main column integer_01", "retired attribute x (id 1, integer)",
		"attribute y (id 2, integer)", "does not release it", "bind y to a column no entry holds")
	if len(plan.Repairs) != 0 {
		t.Fatalf("a new conflict repairs nothing, got %+v", plan.Repairs)
	}
}

// TestPlanApplyAllowsAColumnNoEntryHolds: an addition beside a retired
// entry, on another column, is still allowed.
func TestPlanApplyAllowsAColumnNoEntryHolds(t *testing.T) {
	active := gen(1, "h1", bound(1, "x", forma.ValueTypeInteger, "integer_01"))
	plan := PlanApply(active, decl("h2", bound(2, "y", forma.ValueTypeInteger, "integer_02")))
	if refusals := plan.Refusals(); len(refusals) != 0 {
		t.Fatalf("an addition on a free column must be allowed, got %v", refusals)
	}
	// Declaring the retired entry keeps it on its column, also allowed.
	plan = PlanApply(active, decl("h3", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")),
		bound(2, "y", forma.ValueTypeInteger, "integer_02")))
	if refusals := plan.Refusals(); len(refusals) != 0 {
		t.Fatalf("keeping the retired binding must be allowed, got %v", refusals)
	}
}

// TestPlanApplyRefusesAGenerationThatAlreadyCollides: a generation recorded
// before #741 can hold the pair. Every apply refuses it, even one of the
// active generation's own files, and the reason gives the repair.
func TestPlanApplyRefusesAGenerationThatAlreadyCollides(t *testing.T) {
	active := gen(3, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")),
		bound(2, "y", forma.ValueTypeInteger, "integer_01"))
	same := PlanApply(active, decl("h1", bound(2, "y", forma.ValueTypeInteger, "integer_01")))
	if !same.Unchanged() || len(same.Refusals()) != 1 {
		t.Fatalf("the active generation's own files must plan nothing and be refused, got %+v", same)
	}
	mustMention(t, same.Refusals()[0], "schema orders (id 9)", "active generation 3 already records", "integer_01",
		"retired attribute x (id 1, integer)", "attribute y (id 2, integer)", "holds no value of the schema")

	edited := PlanApply(active, decl("h2", bound(2, "y", forma.ValueTypeInteger, "integer_01"), eav(3, "z", forma.ValueTypeText)))
	if refusals := edited.Refusals(); len(refusals) != 1 || !strings.Contains(refusals[0], "active generation 3 already records") {
		t.Fatalf("an unrelated edit of a colliding schema must be refused, got %v", refusals)
	}
	if len(edited.Repairs) != 0 {
		t.Fatalf("a plan that keeps the conflict repairs nothing, got %+v", edited.Repairs)
	}
}

// TestPlanApplyListsAVerifiedRepair: moving the declared attribute off the
// shared column removes the conflict. The plan allows it and lists the
// repair, which apply-schema verifies against the stored values.
func TestPlanApplyListsAVerifiedRepair(t *testing.T) {
	active := gen(3, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")),
		bound(2, "y", forma.ValueTypeInteger, "integer_01"))
	plan := PlanApply(active, decl("h2", bound(2, "y", forma.ValueTypeInteger, "integer_02")))
	if refusals := plan.Refusals(); len(refusals) != 0 {
		t.Fatalf("a repair must be allowed by the plan, got %v", refusals)
	}
	if len(plan.Repairs) != 1 || plan.Repairs[0].Column != "integer_01" || len(plan.Repairs[0].Entries) != 2 {
		t.Fatalf("repairs = %+v, want the integer_01 conflict of x and y", plan.Repairs)
	}
	if !plan.Entries[0].Retired || plan.Entries[0].Column != "integer_01" {
		t.Fatalf("x must stay retired on integer_01, got %+v", plan.Entries[0])
	}

	// Moving onto another held column is a new conflict, not a repair.
	held := gen(3, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")),
		bound(2, "y", forma.ValueTypeInteger, "integer_01"), bound(3, "w", forma.ValueTypeInteger, "integer_02"))
	plan = PlanApply(held, decl("h2", bound(2, "y", forma.ValueTypeInteger, "integer_02"), bound(3, "w", forma.ValueTypeInteger, "integer_02")))
	if refusals := plan.Refusals(); len(refusals) != 1 || !strings.Contains(refusals[0], "main column integer_02") {
		t.Fatalf("refusals = %v, want the integer_02 conflict", refusals)
	}
}

// TestPlanApplyRefusesARepairThatKeepsNoOriginalOwner (#741, R3-F1): the
// repair restores the staying attribute's saved values into the shared
// column, so it must keep exactly one of the conflicting entries there.
// Moving both off and binding a new attribute there would hand it those
// values; moving both off and leaving the column unbound leaves them with
// no owner. Both are refused, and neither is listed as a repair.
func TestPlanApplyRefusesARepairThatKeepsNoOriginalOwner(t *testing.T) {
	active := gen(3, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")),
		bound(2, "y", forma.ValueTypeInteger, "integer_01"))
	for name, tc := range map[string]struct {
		decl    Declaration
		mention string
	}{
		"replaced by a new attribute": {
			decl: decl("h2", retired(bound(1, "x", forma.ValueTypeInteger, "integer_03")),
				bound(2, "y", forma.ValueTypeInteger, "integer_02"), bound(3, "z", forma.ValueTypeInteger, "integer_01")),
			mention: "binds attribute z (id 3) there instead",
		},
		"left unbound": {
			decl: decl("h2", retired(bound(1, "x", forma.ValueTypeInteger, "integer_03")),
				bound(2, "y", forma.ValueTypeInteger, "integer_02")),
			mention: "leaves it unbound",
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan := PlanApply(active, tc.decl)
			refusals := plan.Refusals()
			if len(refusals) != 1 {
				t.Fatalf("refusals = %v, want the integer_01 repair alone", refusals)
			}
			mustMention(t, refusals[0], "schema orders (id 9)", "active generation 3 records", "main column integer_01",
				"retired attribute x (id 1, integer) and attribute y (id 2, integer)", "moves every one of them off integer_01",
				tc.mention, "keeps exactly one of the conflicting attributes on integer_01")
			if len(plan.Repairs) != 0 {
				t.Fatalf("a plan that keeps no original owner repairs nothing, got %+v", plan.Repairs)
			}
		})
	}

	// Keeping either one of them is the repair, whichever stays.
	for name, d := range map[string]Declaration{
		"x stays": decl("h2", bound(2, "y", forma.ValueTypeInteger, "integer_02")),
		"y stays": decl("h2", retired(bound(1, "x", forma.ValueTypeInteger, "integer_03")),
			bound(2, "y", forma.ValueTypeInteger, "integer_01")),
	} {
		t.Run(name, func(t *testing.T) {
			plan := PlanApply(active, d)
			if refusals := plan.Refusals(); len(refusals) != 0 || len(plan.Repairs) != 1 {
				t.Fatalf("keeping one original owner is a repair, got refusals %v, repairs %+v", refusals, plan.Repairs)
			}
		})
	}
}

// TestPlanApplyKeepsARetiredEntryOnItsColumn: rebinding a retired entry
// would release values it still owns, so it is refused, whether it stays
// retired or is re-added. Inside a repair it may move.
func TestPlanApplyKeepsARetiredEntryOnItsColumn(t *testing.T) {
	active := gen(2, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")))
	for name, next := range map[string]Entry{
		"retired":  retired(bound(1, "x", forma.ValueTypeInteger, "integer_02")),
		"re-added": bound(1, "x", forma.ValueTypeInteger, "integer_02"),
		"eav-only": eav(1, "x", forma.ValueTypeInteger),
	} {
		t.Run(name, func(t *testing.T) {
			plan := PlanApply(active, decl("h2", next, bound(2, "y", forma.ValueTypeInteger, "integer_01")))
			refusals := plan.Refusals()
			if len(refusals) != 1 {
				t.Fatalf("refusals = %v, want the move of x alone", refusals)
			}
			mustMention(t, refusals[0], "x (id 1)", "retired attribute x on integer_01", "keeps its column")
		})
	}

	both := gen(2, "h1", retired(bound(1, "x", forma.ValueTypeInteger, "integer_01")),
		retired(bound(2, "y", forma.ValueTypeInteger, "integer_01")))
	plan := PlanApply(both, decl("h2", retired(bound(2, "y", forma.ValueTypeInteger, "integer_02"))))
	if refusals := plan.Refusals(); len(refusals) != 0 || len(plan.Repairs) != 1 {
		t.Fatalf("moving one retired entry off a recorded conflict is a repair, got refusals %v, repairs %+v", refusals, plan.Repairs)
	}
}

func TestConflictRefusalsNamesEveryColumn(t *testing.T) {
	g := gen(4, "h", bound(1, "a", forma.ValueTypeInteger, "integer_01"), retired(bound(2, "b", forma.ValueTypeInteger, "integer_01")),
		retired(bound(3, "c", forma.ValueTypeText, "text_01")), bound(4, "d", forma.ValueTypeText, "text_01"),
		bound(5, "e", forma.ValueTypeText, "text_02"), eav(6, "f", forma.ValueTypeText))
	refusals := ConflictRefusals("orders", g)
	if len(refusals) != 2 {
		t.Fatalf("refusals = %v, want integer_01 and text_01", refusals)
	}
	mustMention(t, refusals[0], "schema orders (id 9): active generation 4", "integer_01", "attribute a (id 1, integer) and retired attribute b (id 2, integer)")
	mustMention(t, refusals[1], "text_01", "retired attribute c (id 3, text) and attribute d (id 4, text)")
	if got := ConflictRefusals("orders", gen(4, "h", bound(1, "a", forma.ValueTypeInteger, "integer_01"))); len(got) != 0 {
		t.Fatalf("a generation with one entry per column must pass, got %v", got)
	}
}
