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

// recordedConflict is a generation from before the check: x was removed by
// hand in generation 3 and y took its column.
func recordedConflict() (Generation, Holders) {
	active := gen(3, "h1", retiredOn(1, "x", col1), onColumn(2, "y", col1), onColumn(3, "z", col3))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}, col3: {holder(3, "z", 1)}}
	return active, held
}

func requireRefusals(t *testing.T, plan Plan, attributes []string, wants ...string) {
	t.Helper()
	refusals := plan.Refusals()
	if len(refusals) != len(attributes) {
		t.Fatalf("plan refuses %d binding(s), want %d: %v", len(refusals), len(attributes), refusals)
	}
	for i, attribute := range attributes {
		for _, want := range append([]string{attribute}, wants...) {
			if !strings.Contains(refusals[i], want) {
				t.Fatalf("refusal %d lacks %q:\n%s", i, want, refusals[i])
			}
		}
	}
}

// TestPlanApplyRefusesAConflictTheActiveGenerationRecords: an existing
// collision blocks every apply that leaves an entry on the column, the
// unchanged declaration included, and names each entry that must leave.
func TestPlanApplyRefusesAConflictTheActiveGenerationRecords(t *testing.T) {
	active, held := recordedConflict()
	both := []string{"attribute x (id 1)", "attribute y (id 2)"}
	wants := []string{"schema orders (id 9)", "active generation 3 records main column integer_01 for more than one attribute",
		"x (id 1, retired, not in the attributes file, recorded on it since generation 1)", "y (id 2, recorded on it since generation 3)",
		"no attribute keeps or takes the column", "on a main column no other attribute has held, or EAV-only", "moves and deletes no stored value"}

	same := PlanApply(active, held, decl("h1", onColumn(2, "y", col1), onColumn(3, "z", col3)))
	if !same.Unchanged() {
		t.Fatalf("the active hash plans no generation, got %+v", same)
	}
	requireRefusals(t, same, both, wants...)
	if !strings.Contains(same.Refusals()[0], "The attributes file has no entry for x: restore it there as retired, with id 1 and type integer, without this column_binding") {
		t.Fatalf("the refusal must say how to declare the hand-deleted entry:\n%s", same.Refusals()[0])
	}

	edited := PlanApply(active, held, decl("h2", onColumn(2, "y", col1), onColumn(3, "z", col3), eav(4, "w", forma.ValueTypeText)))
	requireRefusals(t, edited, both, wants...)
}

// TestPlanApplyRefusesARepairThatLeavesAnEntryOnTheColumn: the column
// holds values of both entries, so whichever stays, or takes it, would read
// the other's. Each case leaves one entry there by a different route.
func TestPlanApplyRefusesARepairThatLeavesAnEntryOnTheColumn(t *testing.T) {
	active, held := recordedConflict()
	z := onColumn(3, "z", col3)
	cases := []struct {
		name    string
		decl    Declaration
		refused string
	}{
		{"the later entry leaves and the first stays retired", decl("h2", onColumn(2, "y", col2), z), "attribute x (id 1)"},
		{"the later entry leaves and the first is re-added on it", decl("h2", onColumn(1, "x", col1), onColumn(2, "y", col2), z), "attribute x (id 1)"},
		{"the retired entry is edited away and the later stays", decl("h2", retiredEAV(1, "x"), onColumn(2, "y", col1), z), "attribute y (id 2)"},
		{"the first entry is re-added elsewhere and the later stays", decl("h2", onColumn(1, "x", col2), onColumn(2, "y", col1), z), "attribute y (id 2)"},
		{"both leave and a new attribute takes the column", decl("h2", retiredEAV(1, "x"), onColumn(2, "y", col2), z, onColumn(4, "w", col1)), "attribute w (id 4)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := PlanApply(active, held, tc.decl)
			requireRefusal(t, plan, tc.refused, "main column integer_01", "no attribute keeps or takes the column")
			if len(plan.Repairs) != 0 {
				t.Fatalf("a column an entry is still bound to is not repaired, got %+v", plan.Repairs)
			}
		})
	}

	// Leaving the column for one another attribute holds is refused as any
	// new binding is, so the apply records nothing.
	taken := PlanApply(active, held, decl("h2", retiredEAV(1, "x"), onColumn(2, "y", col3), eav(3, "z", forma.ValueTypeInteger)))
	requireRefusal(t, taken, "attribute y (id 2)", "main column integer_03", "z (id 3, recorded on it since generation 1)")
}

// TestPlanApplyRecordsAVerifiedRepair: every entry leaves the column, the
// plan states what stays where, and no attribute can be bound to the column
// afterwards, the two that held it included.
func TestPlanApplyRecordsAVerifiedRepair(t *testing.T) {
	active, held := recordedConflict()
	z := onColumn(3, "z", col3)
	plan := PlanApply(active, held, decl("h2", retiredEAV(1, "x"), onColumn(2, "y", col2), z))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 1 || plan.Repairs[0].Column != col1 || len(plan.Repairs[0].Left) != 2 ||
		plan.Repairs[0].Left[0].AttrID != 1 || plan.Repairs[0].Left[1].AttrID != 2 {
		t.Fatalf("repairs = %+v, want integer_01 left by x and y", plan.Repairs)
	}
	if x := plan.Entries[0]; x.AttrID != 1 || !x.Retired || x.Column != "" {
		t.Fatalf("x must stay retired, off the column, got %+v", x)
	}
	warnings := plan.Warnings()
	if len(warnings) != 1 {
		t.Fatalf("a repair is reported once, got %v", warnings)
	}
	for _, want := range []string{"schema orders (id 9)", "repairs main column integer_01", "generation 3 recorded for more than one attribute",
		"x (id 1) is now EAV-only", "y (id 2) is now bound to integer_02", "No stored value is moved or deleted",
		"no attribute reads the column again or can be bound to it", "until it is restarted"} {
		if !strings.Contains(warnings[0], want) {
			t.Fatalf("repair warning lacks %q:\n%s", want, warnings[0])
		}
	}

	repaired := Generation{SchemaID: 9, Number: 4, Hash: "h2", Entries: plan.Entries}
	held[col2] = []Holder{holder(2, "y", 4)}
	next := PlanApply(repaired, held, decl("h3", retiredEAV(1, "x"), onColumn(2, "y", col2), z, eav(4, "w", forma.ValueTypeText)))
	requireAllowed(t, next)
	if len(next.Repairs) != 0 || len(next.Warnings()) != 0 {
		t.Fatalf("a repaired schema reports no repair, got %+v", next.Repairs)
	}
	returns := []struct {
		name    string
		decl    Declaration
		refused string
		other   string
	}{
		{"the first entry is re-added on it", decl("h3", onColumn(1, "x", col1), onColumn(2, "y", col2), z), "attribute x (id 1)", "y (id 2, recorded on it since generation 3)"},
		{"the later entry returns", decl("h3", retiredEAV(1, "x"), onColumn(2, "y", col1), z), "attribute y (id 2)", "x (id 1, retired, recorded on it since generation 1)"},
		{"a new attribute takes it", decl("h3", retiredEAV(1, "x"), onColumn(2, "y", col2), z, onColumn(4, "w", col1)), "attribute w (id 4)", "x (id 1, retired, recorded on it since generation 1)"},
	}
	for _, tc := range returns {
		t.Run(tc.name, func(t *testing.T) {
			requireRefusal(t, PlanApply(repaired, held, tc.decl), tc.refused, "main column integer_01", tc.other)
		})
	}
}

// TestPlanApplyRepairsTwoRetiredEntries: both entries of the conflict may
// have been hand-deleted since, so only the ledger still holds them. The
// refusal says how to declare each again, and declaring them without the
// column is the repair.
func TestPlanApplyRepairsTwoRetiredEntries(t *testing.T) {
	active := gen(4, "h1", retiredOn(1, "x", col1), retiredOn(2, "y", col1))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}}

	missing := PlanApply(active, held, decl("h2", eav(3, "z", forma.ValueTypeText)))
	requireRefusals(t, missing, []string{"attribute x (id 1)", "attribute y (id 2)"}, "restore it there as retired", "without this column_binding")

	plan := PlanApply(active, held, decl("h2", retiredEAV(1, "x"), retiredEAV(2, "y"), eav(3, "z", forma.ValueTypeText)))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 1 || len(plan.Repairs[0].Left) != 2 {
		t.Fatalf("repairs = %+v, want integer_01 left by both entries", plan.Repairs)
	}
}

// TestPlanApplyDoesNotRefuseAHandoverAnEarlierGenerationCompleted: y alone
// holds a column x held before the check existed. The active generation
// records no conflict and the plan binds nothing new, so it is left alone;
// moving y would only take its own values out of reach.
func TestPlanApplyDoesNotRefuseAHandoverAnEarlierGenerationCompleted(t *testing.T) {
	active := gen(3, "h1", onColumn(1, "x", col2), onColumn(2, "y", col1))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}, col2: {holder(1, "x", 2)}}
	plan := PlanApply(active, held, decl("h2", onColumn(1, "x", col2), onColumn(2, "y", col1), eav(3, "z", forma.ValueTypeText)))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 0 {
		t.Fatalf("no conflict is recorded, so nothing is repaired: %+v", plan.Repairs)
	}
	// x cannot return: the column has held y's values since.
	requireRefusal(t, PlanApply(active, held, decl("h2", onColumn(1, "x", col1), eav(2, "y", forma.ValueTypeInteger))), "attribute x (id 1)", "y (id 2, recorded on it since generation 3)")
}

// TestPlanApplyLeavesSystemColumnAliasesAlone: a binding to a system column
// is a read-only alias of a value the writer sets itself. The column holds
// no attribute's values, so a new alias takes nothing from an earlier one
// and two aliases are no conflict.
func TestPlanApplyLeavesSystemColumnAliasesAlone(t *testing.T) {
	const created forma.MainColumn = "ltbase_created_at"
	alias := func(id int16, name string) Entry { return bound(id, name, forma.ValueTypeBigInt, created) }
	retiredAlias := alias(1, "created")
	retiredAlias.Retired = true

	renamed := PlanApply(gen(1, "h1", alias(1, "created")), Holders{created: {holder(1, "created", 1)}}, decl("h2", alias(2, "created_on")))
	requireAllowed(t, renamed)

	shared := gen(2, "h1", retiredAlias, alias(2, "created_on"))
	plan := PlanApply(shared, nil, decl("h1", alias(2, "created_on")))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 0 || len(columnConflictProblems(shared)) != 0 {
		t.Fatalf("two aliases of a system column are no conflict, got %+v and %v", plan.Repairs, columnConflictProblems(shared))
	}
}

func TestColumnConflictProblemsNamesEveryEntryOfEverySharedColumn(t *testing.T) {
	clean := gen(2, "h", onColumn(1, "x", col1), onColumn(2, "y", col2), eav(3, "a", forma.ValueTypeText), eav(4, "b", forma.ValueTypeText))
	if problems := columnConflictProblems(clean); len(problems) != 0 {
		t.Fatalf("one entry per column and EAV-only entries are no conflict, got %v", problems)
	}
	shared := gen(5, "h", retiredOn(1, "x", col1), onColumn(2, "y", col1), onColumn(3, "p", col3), onColumn(4, "q", col3))
	problems := columnConflictProblems(shared)
	if len(problems) != 2 {
		t.Fatalf("problems = %v, want one per shared column", problems)
	}
	for _, want := range []string{"active generation 5 records main column integer_01 for x (id 1, retired) and y (id 2)"} {
		if !strings.Contains(problems[0], want) {
			t.Fatalf("problem lacks %q:\n%s", want, problems[0])
		}
	}
	if !strings.Contains(problems[1], "integer_03 for p (id 3) and q (id 4)") {
		t.Fatalf("second problem must name integer_03 and both entries:\n%s", problems[1])
	}
}
