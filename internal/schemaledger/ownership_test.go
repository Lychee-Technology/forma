package schemaledger

import (
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
)

const (
	col1 forma.MainColumn = "integer_01"
	col2 forma.MainColumn = "integer_02"
	col3 forma.MainColumn = "integer_03"
)

func onColumn(id int16, name string, col forma.MainColumn) Entry {
	return bound(id, name, forma.ValueTypeInteger, col)
}

func retiredOn(id int16, name string, col forma.MainColumn) Entry {
	e := onColumn(id, name, col)
	e.Retired = true
	return e
}

func retiredEAV(id int16, name string) Entry {
	e := eav(id, name, forma.ValueTypeInteger)
	e.Retired = true
	return e
}

func holder(id int16, name string, since int64) Holder {
	return Holder{AttrID: id, Name: name, Since: since}
}

// requireRefusal asserts that the plan refuses exactly one binding and that
// its line holds every want.
func requireRefusal(t *testing.T, plan Plan, wants ...string) {
	t.Helper()
	refusals := plan.Refusals()
	if len(refusals) != 1 {
		t.Fatalf("plan refuses %d binding(s), want 1: %v", len(refusals), refusals)
	}
	for _, want := range wants {
		if !strings.Contains(refusals[0], want) {
			t.Fatalf("refusal lacks %q:\n%s", want, refusals[0])
		}
	}
}

func requireAllowed(t *testing.T, plan Plan) {
	t.Helper()
	if refusals := plan.Refusals(); len(refusals) != 0 {
		t.Fatalf("plan must be allowed, got refusals %v", refusals)
	}
}

// TestPlanApplyRefusesTheColumnOfAnEntryTheDeclarationDropped is the issue's
// example: x's entry is hand-deleted from the attributes file and y takes
// its column. The ledger carries x forward, so the column is still x's.
func TestPlanApplyRefusesTheColumnOfAnEntryTheDeclarationDropped(t *testing.T) {
	active := gen(1, "h1", onColumn(1, "x", col1))
	plan := PlanApply(active, Holders{col1: {holder(1, "x", 1)}}, decl("h2", onColumn(2, "y", col1)))

	requireRefusal(t, plan, "schema orders (id 9)", "attribute y (id 2)", "main column integer_01",
		"x (id 1, retired, not in the attributes file, recorded on it since generation 1)", "never handed to another attribute",
		"removing or editing an entry does not release", "Bind y to a main column no other attribute has held, or leave it EAV-only")
	if len(plan.Entries) != 2 || !plan.Entries[0].Retired || plan.Entries[0].Column != col1 {
		t.Fatalf("the plan must carry x as retired on its column, got %+v", plan.Entries)
	}
	if len(plan.Repairs) != 0 {
		t.Fatalf("a refused plan repairs nothing, got %+v", plan.Repairs)
	}

	// The same holds when x was already retired, and when the ledger's
	// history is not passed: the active generation alone shows the holder.
	retired := gen(2, "h1", retiredOn(1, "x", col1))
	requireRefusal(t, PlanApply(retired, nil, decl("h2", onColumn(2, "y", col1))), "x (id 1, retired, not in the attributes file, recorded on it since generation 2)")
}

func TestPlanApplyAllowsABindingToAColumnNoOtherAttributeHeld(t *testing.T) {
	active := gen(2, "h1", retiredOn(1, "x", col1))
	held := Holders{col1: {holder(1, "x", 1)}}

	plan := PlanApply(active, held, decl("h2", onColumn(2, "y", col2)))
	requireAllowed(t, plan)
	if len(plan.Entries) != 2 || len(plan.Warnings()) != 0 {
		t.Fatalf("an addition on a free column records x and y with no warning, got %+v %v", plan.Entries, plan.Warnings())
	}

	// An attribute may return to a column only it has held, and re-adding a
	// retired attribute on its own column takes nothing from anyone.
	moved := gen(3, "h1", onColumn(1, "x", col2))
	requireAllowed(t, PlanApply(moved, Holders{col1: {holder(1, "x", 1)}, col2: {holder(1, "x", 3)}}, decl("h2", onColumn(1, "x", col1))))
	requireAllowed(t, PlanApply(active, held, decl("h2", onColumn(1, "x", col1))))
}

// TestPlanApplyRefusesAColumnAnyGenerationRecordedForAnother: ownership is
// not released by what an entry looks like now. Each case reaches the same
// result, y reading x's stored values, by a different route.
func TestPlanApplyRefusesAColumnAnyGenerationRecordedForAnother(t *testing.T) {
	xHeld := Holders{col1: {holder(1, "x", 1)}}
	cases := []struct {
		name   string
		active Generation
		held   Holders
		decl   Declaration
		want   string
	}{
		{
			// Retired x was re-added, then moved in an earlier apply.
			name:   "the holder moved away in an earlier generation",
			active: gen(4, "h1", onColumn(1, "x", col2)),
			held:   Holders{col1: {holder(1, "x", 1)}, col2: {holder(1, "x", 4)}},
			decl:   decl("h2", onColumn(1, "x", col2), onColumn(2, "y", col1)),
			want:   "x (id 1, recorded on it since generation 1)",
		},
		{
			name:   "the holder moves away in the same apply",
			active: gen(3, "h1", onColumn(1, "x", col1)),
			held:   xHeld,
			decl:   decl("h2", onColumn(1, "x", col2), onColumn(2, "y", col1)),
			want:   "x (id 1, recorded on it since generation 1)",
		},
		{
			name:   "the retired entry is edited to EAV-only",
			active: gen(2, "h1", retiredOn(1, "x", col1)),
			held:   xHeld,
			decl:   decl("h2", retiredEAV(1, "x"), onColumn(2, "y", col1)),
			want:   "x (id 1, retired, recorded on it since generation 1)",
		},
		{
			name:   "the retired entry is edited to another column",
			active: gen(2, "h1", retiredOn(1, "x", col1)),
			held:   xHeld,
			decl:   decl("h2", retiredOn(1, "x", col3), onColumn(2, "y", col1)),
			want:   "x (id 1, retired, recorded on it since generation 1)",
		},
		{
			name:   "an EAV-only attribute is promoted onto it",
			active: gen(2, "h1", retiredOn(1, "x", col1), eav(2, "y", forma.ValueTypeInteger)),
			held:   xHeld,
			decl:   decl("h2", retiredOn(1, "x", col1), onColumn(2, "y", col1)),
			want:   "x (id 1, retired, recorded on it since generation 1)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireRefusal(t, PlanApply(tc.active, tc.held, tc.decl), "attribute y (id 2)", "main column integer_01", tc.want)
		})
	}
}

// TestPlanApplyRefusesASwap: two attributes exchanging columns hand each
// column to the other, so both bindings are refused.
func TestPlanApplyRefusesASwap(t *testing.T) {
	active := gen(1, "h1", onColumn(1, "x", col1), onColumn(2, "y", col2))
	plan := PlanApply(active, nil, decl("h2", onColumn(1, "x", col2), onColumn(2, "y", col1)))
	refusals := plan.Refusals()
	if len(refusals) != 2 || !strings.Contains(refusals[0], "main column integer_02") || !strings.Contains(refusals[1], "main column integer_01") {
		t.Fatalf("a swap must refuse both bindings, got %v", refusals)
	}
}
