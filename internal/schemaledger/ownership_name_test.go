package schemaledger

import (
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
)

// Parquet objects store an attribute under its name, so the objects flushed
// under a sharer's name may hold another attribute's values. An attribute
// under that name, folded as DuckDB resolves it, would serve them, so it
// may only be retired too. A release before the check could record one: it
// retired the sharers x and y, x's entry was hand-deleted, and it recorded
// a new attribute under x's name.

// recordedNameReuse: generation 5 records X (id 3), which DuckDB resolves to
// x's parquet column, as active, beside retired x and y.
func recordedNameReuse(name string) (Generation, Holders) {
	active := gen(5, "h1", retiredOn(1, "x", col1), retiredOn(2, "y", col1), eav(3, name, forma.ValueTypeInteger), onColumn(4, "z", col3))
	held := Holders{col1: {holder(1, "x", 1), holder(2, "y", 3)}, col3: {holder(4, "z", 1)}}
	return active, held
}

// TestSharingProblemsNamesAnAttributeUnderASharersName: the gate refuses a
// recorded attribute under a sharer's parquet name, whether its name is the
// sharer's folded or as written, and a declaration that holds it as active
// though the generation retired it. The repaired generation starts.
func TestSharingProblemsNamesAnAttributeUnderASharersName(t *testing.T) {
	for _, name := range []string{"X", "x"} {
		t.Run(name, func(t *testing.T) {
			active, held := recordedNameReuse(name)
			reuse := eav(3, name, forma.ValueTypeInteger)
			for label, d := range map[string]Declaration{
				"the generation's":    decl("h1", reuse, onColumn(4, "z", col3)),
				"one that lacks it":   decl("h0", onColumn(4, "z", col3)),
				"one that retires it": decl("h2", retiredEAV(3, name), onColumn(4, "z", col3)),
			} {
				problems := sharingProblems(active, held, d)
				if len(problems) != 1 || !strings.Contains(problems[0], "active generation 5 records "+name+" (id 3) as active under the parquet name of x (id 1)") ||
					!strings.Contains(problems[0], "may hold values another attribute wrote, and "+sharedCol1) {
					t.Fatalf("the declaration %s: problems = %v, want %s named, whatever is declared", label, problems, name)
				}
			}

			repaired := gen(6, "h2", retiredOn(1, "x", col1), retiredOn(2, "y", col1), retiredEAV(3, name), onColumn(4, "z", col3))
			if problems := sharingProblems(repaired, held, decl("h2", retiredEAV(3, name), onColumn(4, "z", col3))); len(problems) != 0 {
				t.Fatalf("the repaired declaration starts, got %v", problems)
			}
			stale := sharingProblems(repaired, held, decl("h1", reuse, onColumn(4, "z", col3)))
			if len(stale) != 1 || !strings.Contains(stale[0], "the declaration holds "+name+" (id 3) as active under the parquet name of x (id 1)") {
				t.Fatalf("a process that still declares %s active must be refused, got %v", name, stale)
			}
		})
	}

	// A name that only resembles a sharer's is no reuse.
	active, held := recordedNameReuse("xx")
	if problems := sharingProblems(active, held, decl("h1", eav(3, "xx", forma.ValueTypeInteger))); len(problems) != 0 {
		t.Fatalf("xx is stored apart from x, got %v", problems)
	}
}

// TestPlanApplyRefusesAnAttributeRecordedUnderASharersName: every apply
// that keeps X active is refused, the unchanged declaration included, and
// the refusal says to retire X, whose name an apply cannot change.
func TestPlanApplyRefusesAnAttributeRecordedUnderASharersName(t *testing.T) {
	active, held := recordedNameReuse("X")
	z := onColumn(4, "z", col3)
	wants := []string{"schema orders (id 9)", "attribute X (id 3)", sharedCol1, "objects flushed under x may hold values another attribute wrote",
		"active generation 5 already records X under that name", "declare X retired, with id 3 and type integer", "moves and deletes no stored value"}

	same := PlanApply(active, held, decl("h1", eav(3, "X", forma.ValueTypeInteger), z))
	if !same.Unchanged() {
		t.Fatalf("the active hash plans no generation, got %+v", same)
	}
	requireRefusal(t, same, wants...)
	edited := PlanApply(active, held, decl("h2", eav(3, "X", forma.ValueTypeInteger), z, eav(5, "w", forma.ValueTypeText)))
	requireRefusal(t, edited, wants...)
	if len(edited.Renamed) != 0 {
		t.Fatalf("a refused plan repairs nothing, got %+v", edited.Renamed)
	}
}

// TestPlanApplyRetiresAnAttributeUnderASharersName: retiring X is the
// repair, reported as one warning, and afterwards neither X nor a new
// attribute under its name is active again.
func TestPlanApplyRetiresAnAttributeUnderASharersName(t *testing.T) {
	active, held := recordedNameReuse("X")
	z := onColumn(4, "z", col3)
	for label, d := range map[string]Declaration{
		"X retired":                 decl("h2", retiredEAV(3, "X"), z),
		"X removed from the file":   decl("h2", z),
		"X retired, w added beside": decl("h2", retiredEAV(3, "X"), z, eav(5, "w", forma.ValueTypeText)),
	} {
		plan := PlanApply(active, held, d)
		requireAllowed(t, plan)
		if len(plan.Renamed) != 1 || plan.Renamed[0].Entry.AttrID != 3 || plan.Renamed[0].Sharer.AttrID != 1 || plan.Renamed[0].Column != col1 {
			t.Fatalf("%s: renamed = %+v, want X under x's name on integer_01", label, plan.Renamed)
		}
		if len(plan.Repairs) != 0 {
			t.Fatalf("%s: x and y were retired already, so no column is repaired: %+v", label, plan.Repairs)
		}
		warnings := plan.Warnings()
		if len(warnings) != 1 {
			t.Fatalf("%s: the repair is reported once, got %v", label, warnings)
		}
		for _, want := range []string{"schema orders (id 9)", "retires X (id 3), whose parquet name is that of x (id 1)", "shared main column integer_01",
			"X can never be declared active again", "No stored value is moved or deleted",
			"from generation 6 on no attribute reads X's values or the parquet objects flushed under x", "started on generation 5 or earlier"} {
			if !strings.Contains(warnings[0], want) {
				t.Fatalf("%s: warning lacks %q:\n%s", label, want, warnings[0])
			}
		}
	}

	plan := PlanApply(active, held, decl("h2", retiredEAV(3, "X"), z))
	repaired := Generation{SchemaID: 9, Number: 6, Hash: "h2", Entries: plan.Entries}
	if next := PlanApply(repaired, held, decl("h3", retiredEAV(3, "X"), z, eav(5, "w", forma.ValueTypeText))); len(next.Renamed) != 0 || len(next.Refusals()) != 0 {
		t.Fatalf("a repaired schema is refused and repairs nothing, got %v and %+v", next.Refusals(), next.Renamed)
	}
	for label, d := range map[string]Declaration{
		"X returns":               decl("h3", eav(3, "X", forma.ValueTypeInteger), z),
		"a new attribute takes X": decl("h3", retiredEAV(3, "X"), z, eav(5, "X", forma.ValueTypeText)),
		"a new attribute takes x": decl("h3", retiredEAV(3, "X"), z, eav(5, "x", forma.ValueTypeText)),
	} {
		refusal := PlanApply(repaired, held, d)
		requireRefusal(t, refusal, "objects flushed under x may hold values another attribute wrote")
		if !strings.Contains(refusal.Refusals()[0], "under a name no attribute recorded on a shared column has used") {
			t.Fatalf("%s: a refused name names the remediation:\n%s", label, refusal.Refusals()[0])
		}
	}
}
