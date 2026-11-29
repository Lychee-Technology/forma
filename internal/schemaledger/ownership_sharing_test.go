package schemaledger

import (
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
)

// The two histories a release before #741 could record, in which a main
// column held values of two attributes. Each attribute on such a column
// shares it, and may only be retired.

// recordedConflict: x was removed by hand in generation 3 and y took its
// column, so the generation records both on it.
func recordedConflict() (Generation, Holders) {
	active := gen(3, "h1", retiredOn(1, "x", col1), onColumn(2, "y", col1), onColumn(3, "z", col3))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}, col3: {holder(3, "z", 1)}}
	return active, held
}

// completedHandover: x moved off integer_01 in generation 3 and the same
// apply bound y to it, so y alone holds it now and reads what x left there.
func completedHandover() (Generation, Holders) {
	active := gen(3, "h1", onColumn(1, "x", col2), onColumn(2, "y", col1), onColumn(3, "z", col3))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}, col2: {holder(1, "x", 3)}, col3: {holder(3, "z", 1)}}
	return active, held
}

func requireRefusals(t *testing.T, plan Plan, attributes []string, wants ...string) {
	t.Helper()
	refusals := plan.Refusals()
	if len(refusals) != len(attributes) {
		t.Fatalf("plan refuses %d entries, want %d: %v", len(refusals), len(attributes), refusals)
	}
	for i, attribute := range attributes {
		for _, want := range append([]string{attribute}, wants...) {
			if !strings.Contains(refusals[i], want) {
				t.Fatalf("refusal %d lacks %q:\n%s", i, want, refusals[i])
			}
		}
	}
	if len(plan.Repairs) != 0 {
		t.Fatalf("a refused plan repairs nothing, got %+v", plan.Repairs)
	}
}

const sharedCol1 = "the ledger has recorded main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 3)"

// TestPlanApplyRefusesASharerTheActiveGenerationRecordsActive: an existing
// collision blocks every apply that keeps a sharer active, the unchanged
// declaration included, whether the two share the column now or one took it
// after the other left. Retired x of the recorded conflict is refused
// nothing; it already runs as nothing.
func TestPlanApplyRefusesASharerTheActiveGenerationRecordsActive(t *testing.T) {
	wants := []string{"schema orders (id 9)", sharedCol1, "nothing shows which stored value is whose", "never active again",
		"and every other attribute recorded on the column likewise", "moves and deletes no stored value", "write them after the repair through the API"}

	conflict, held := recordedConflict()
	same := PlanApply(conflict, held, decl("h1", onColumn(2, "y", col1), onColumn(3, "z", col3)))
	if !same.Unchanged() {
		t.Fatalf("the active hash plans no generation, got %+v", same)
	}
	requireRefusals(t, same, []string{"attribute y (id 2)"}, append(wants, "declare y retired, with id 2 and type integer")...)
	edited := PlanApply(conflict, held, decl("h2", onColumn(2, "y", col1), onColumn(3, "z", col3), eav(4, "w", forma.ValueTypeText)))
	requireRefusals(t, edited, []string{"attribute y (id 2)"}, wants...)

	handover, held := completedHandover()
	both := []string{"attribute x (id 1)", "attribute y (id 2)"}
	same = PlanApply(handover, held, decl("h1", onColumn(1, "x", col2), onColumn(2, "y", col1), onColumn(3, "z", col3)))
	requireRefusals(t, same, both, wants...)
	edited = PlanApply(handover, held, decl("h2", onColumn(1, "x", col2), onColumn(2, "y", col1), onColumn(3, "z", col3), eav(4, "w", forma.ValueTypeText)))
	requireRefusals(t, edited, both, wants...)
	if !strings.Contains(same.Refusals()[0], "declare x retired, with id 1 and type integer") {
		t.Fatalf("x, which left the column, is a sharer too:\n%s", same.Refusals()[0])
	}
}

// TestPlanApplyRefusesARepairThatKeepsASharerActive: wherever a sharer is
// stored now, its parquet copies under its name and the column may hold the
// other's values, so moving it is no repair. Each case keeps one sharer
// active by a different route, or lets another attribute take the column or
// a sharer's name.
func TestPlanApplyRefusesARepairThatKeepsASharerActive(t *testing.T) {
	active, held := recordedConflict()
	z := onColumn(3, "z", col3)
	yRetired := retiredOn(2, "y", col1)
	cases := []struct {
		name    string
		decl    Declaration
		refused string
		want    string
	}{
		{"the later sharer moves to a column no one held", decl("h2", onColumn(2, "y", col2), z), "attribute y (id 2)", "never active again"},
		{"the later sharer moves to EAV-only", decl("h2", eav(2, "y", forma.ValueTypeInteger), z), "attribute y (id 2)", "never active again"},
		{"the first sharer is re-added elsewhere", decl("h2", onColumn(1, "x", col2), yRetired, z), "attribute x (id 1)", "never active again"},
		{"a new attribute takes the column", decl("h2", yRetired, z, onColumn(4, "w", col1)), "attribute w (id 4)", "main column integer_01 holds the stored values"},
		{"a new attribute takes a sharer's name", decl("h2", yRetired, z, eav(4, "Y", forma.ValueTypeInteger)), "attribute Y (id 4)",
			"objects flushed under y may hold values another attribute wrote"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireRefusals(t, PlanApply(active, held, tc.decl), []string{tc.refused}, tc.want)
		})
	}

	handover, held := completedHandover()
	onlyY := PlanApply(handover, held, decl("h2", onColumn(1, "x", col2), yRetired, z))
	requireRefusals(t, onlyY, []string{"attribute x (id 1)"}, sharedCol1)
}

// TestPlanApplyRecordsAVerifiedRepair: every sharer is retired, the plan
// states what stays where, and afterwards no sharer is active again, no
// attribute is bound to the column and none takes a sharer's name.
func TestPlanApplyRecordsAVerifiedRepair(t *testing.T) {
	active, held := recordedConflict()
	z := onColumn(3, "z", col3)
	plan := PlanApply(active, held, decl("h2", retiredOn(2, "y", col1), z))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 1 || plan.Repairs[0].Column != col1 || len(plan.Repairs[0].Holders) != 2 {
		t.Fatalf("repairs = %+v, want integer_01 with x and y", plan.Repairs)
	}
	if x, y := plan.Entries[0], plan.Entries[1]; !x.Retired || !y.Retired {
		t.Fatalf("x and y must both be recorded retired, got %+v and %+v", x, y)
	}
	warnings := plan.Warnings()
	if len(warnings) != 1 {
		t.Fatalf("a repair is reported once, got %v", warnings)
	}
	for _, want := range []string{"schema orders (id 9)", "repairs main column integer_01, which the ledger has recorded for x (id 1, recorded on it since generation 1) and y",
		"all of them are now retired, none can be declared active again", "No stored value is moved or deleted",
		"parquet objects flushed under their names", "from generation 4 on no attribute reads any of them",
		"started on generation 3 or earlier keeps reading and writing x (id 1) and y (id 2)", "until it is restarted"} {
		if !strings.Contains(warnings[0], want) {
			t.Fatalf("repair warning lacks %q:\n%s", want, warnings[0])
		}
	}

	repaired := Generation{SchemaID: 9, Number: 4, Hash: "h2", Entries: plan.Entries}
	next := PlanApply(repaired, held, decl("h3", retiredOn(2, "y", col1), z, onColumn(4, "w", col2)))
	requireAllowed(t, next)
	if len(next.Repairs) != 0 || len(next.Warnings()) != 0 {
		t.Fatalf("a repaired schema reports no repair, got %+v", next.Repairs)
	}
	returns := []struct {
		name    string
		decl    Declaration
		refused string
	}{
		{"the first sharer is re-added", decl("h3", onColumn(1, "x", col1), retiredOn(2, "y", col1), z), "attribute x (id 1)"},
		{"the later sharer returns elsewhere", decl("h3", onColumn(2, "y", col2), z), "attribute y (id 2)"},
		{"a new attribute takes the column", decl("h3", retiredOn(2, "y", col1), z, onColumn(4, "w", col1)), "attribute w (id 4)"},
		{"a new attribute takes the first sharer's name", decl("h3", retiredOn(2, "y", col1), z, eav(4, "x", forma.ValueTypeInteger)), "attribute x (id 4)"},
	}
	for _, tc := range returns {
		t.Run(tc.name, func(t *testing.T) {
			requireRefusals(t, PlanApply(repaired, held, tc.decl), []string{tc.refused}, "main column integer_01")
		})
	}
}

// TestPlanApplyRepairsACompletedHandover: y alone holds the column x held
// before it; retiring both is the repair, and x may keep its other column
// as retired.
func TestPlanApplyRepairsACompletedHandover(t *testing.T) {
	active, held := completedHandover()
	plan := PlanApply(active, held, decl("h2", retiredOn(1, "x", col2), retiredOn(2, "y", col1), onColumn(3, "z", col3)))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 1 || plan.Repairs[0].Column != col1 {
		t.Fatalf("repairs = %+v, want integer_01", plan.Repairs)
	}
	// Removing the entries from the file retires them as well.
	requireAllowed(t, PlanApply(active, held, decl("h2", onColumn(3, "z", col3))))
}

// TestPlanApplyLeavesRetiredSharersAlone: both entries of a conflict were
// retired, or hand-deleted, before the check existed. No process reads or
// writes a retired attribute, so nothing is refused and nothing repaired,
// and neither may return.
func TestPlanApplyLeavesRetiredSharersAlone(t *testing.T) {
	active := gen(4, "h1", retiredOn(1, "x", col1), retiredOn(2, "y", col1))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}}

	plan := PlanApply(active, held, decl("h2", eav(3, "z", forma.ValueTypeText)))
	requireAllowed(t, plan)
	if len(plan.Repairs) != 0 {
		t.Fatalf("no sharer is active, so nothing is repaired: %+v", plan.Repairs)
	}
	requireRefusal(t, PlanApply(active, held, decl("h2", eav(2, "y", forma.ValueTypeInteger))), "attribute y (id 2)", "never active again")
}

// TestPlanApplyLeavesSystemColumnAliasesAlone: a binding to a system column
// is a read-only alias of a value the writer sets itself. The column holds
// no attribute's values, so a new alias takes nothing from an earlier one
// and two aliases share nothing.
func TestPlanApplyLeavesSystemColumnAliasesAlone(t *testing.T) {
	const created forma.MainColumn = "ltbase_created_at"
	alias := func(id int16, name string) Entry { return bound(id, name, forma.ValueTypeBigInt, created) }
	retiredAlias := alias(1, "created")
	retiredAlias.Retired = true

	renamed := PlanApply(gen(1, "h1", alias(1, "created")), Holders{created: {holder(1, "created", 1)}}, decl("h2", alias(2, "created_on")))
	requireAllowed(t, renamed)

	shared := gen(2, "h1", retiredAlias, alias(2, "created_on"))
	held := Holders{created: {holder(1, "created", 1), holder(2, "created_on", 2)}}
	plan := PlanApply(shared, held, decl("h1", alias(2, "created_on")))
	requireAllowed(t, plan)
	if problems := sharingProblems(shared, held, decl("h1", alias(1, "created"))); len(plan.Repairs) != 0 || len(problems) != 0 {
		t.Fatalf("two aliases of a system column share nothing, got %+v and %v", plan.Repairs, problems)
	}
}

// TestSharingProblemsNamesEveryActiveSharer: the gate refuses a sharer the
// active generation holds as active, and one a declaration holds as active
// though the generation retired it, since the gate otherwise admits a
// differing retired flag.
func TestSharingProblemsNamesEveryActiveSharer(t *testing.T) {
	clean := gen(2, "h", onColumn(1, "x", col1), onColumn(2, "y", col2), eav(3, "a", forma.ValueTypeText))
	if problems := sharingProblems(clean, Holders{col1: {holder(1, "x", 1)}}, decl("h", onColumn(1, "x", col1))); len(problems) != 0 {
		t.Fatalf("one attribute per column shares nothing, got %v", problems)
	}

	active, held := completedHandover()
	problems := sharingProblems(active, held, decl("h1", onColumn(3, "z", col3)))
	if len(problems) != 2 || !strings.Contains(problems[0], "active generation 3 records x (id 1) as active, and "+sharedCol1) ||
		!strings.Contains(problems[1], "active generation 3 records y (id 2) as active") {
		t.Fatalf("problems = %v, want x and y named, whatever the declaration holds", problems)
	}

	repaired := gen(4, "h2", retiredOn(1, "x", col2), retiredOn(2, "y", col1), onColumn(3, "z", col3))
	if problems := sharingProblems(repaired, held, decl("h2", retiredOn(2, "y", col1), onColumn(3, "z", col3))); len(problems) != 0 {
		t.Fatalf("the repaired declaration starts, got %v", problems)
	}
	stale := sharingProblems(repaired, held, decl("h1", onColumn(2, "y", col1), onColumn(3, "z", col3)))
	if len(stale) != 1 || !strings.Contains(stale[0], "the declaration holds y (id 2) as active, and "+sharedCol1) {
		t.Fatalf("a process that still declares y active must be refused, got %v", stale)
	}
}
