package schemaledger

import (
	"fmt"
	"strings"

	"github.com/lychee-technology/forma"
)

// Plan is apply-schema's judgement of one schema's declaration against its
// active generation.
type Plan struct {
	SchemaName string
	SchemaID   int16
	// From is the active generation the plan was judged against.
	From int64
	// Hash and Entries make up the generation the plan would record: the
	// declaration's entries plus each entry of the active generation the
	// declaration no longer holds, kept as retired with its recorded type.
	Hash    string
	Entries []Entry
	// Changes lists every attribute whose entry differs from the active
	// generation, additions and removals included, ordered by id.
	Changes []Change
	// Conflicts refuse the generation as a whole, one line each: every main
	// column more than one of its entries is bound to (#741).
	Conflicts []string
	// Repairs are the conflicts of the active generation the plan resolves.
	// The ledger cannot tell whose a value stored in such a column is, so
	// the caller records the plan only once each column holds no value of
	// the schema.
	Repairs []ColumnConflict
	// Handovers are the main columns an entry of the plan takes that
	// another attribute held in a recorded generation. The values that
	// attribute left there would read as the taker's, so the caller records
	// the plan only once each column holds no value of the schema.
	Handovers []ColumnHandover
}

// Unchanged reports a declaration identical to the active generation's
// files: there is nothing to record.
func (p Plan) Unchanged() bool { return len(p.Changes) == 0 && p.Hash == "" }

// Refusals answers every refused change, then every column conflict, one
// line each.
func (p Plan) Refusals() []string { return append(p.reasons(Refused), p.Conflicts...) }

// Warnings answers every allowed change that comes with a warning.
func (p Plan) Warnings() []string { return p.reasons(AllowedWithWarning) }

func (p Plan) reasons(v Verdict) []string {
	var out []string
	for _, c := range p.Changes {
		if c.Verdict == v {
			out = append(out, fmt.Sprintf("schema %s (id %d) attribute %s (id %d): %s to %s: %s",
				p.SchemaName, p.SchemaID, c.New.Name, c.New.AttrID, c.Old.describe(), c.New.describe(), c.Reason))
		}
	}
	return out
}

// PlanApply judges decl against the schema's active generation. A
// declaration whose content hash is the active generation's plans nothing.
// Otherwise every attribute both hold is judged by Judge; an attribute only
// the declaration holds is an addition, and one only the active generation
// holds is carried into the new generation as retired.
//
// The generation the plan would record is then judged as a whole (#741):
// every main column more than one of its entries is bound to is refused,
// whether the plan introduces the conflict or the active generation already
// records it, and so is moving a retired entry off its column, which would
// release values it still owns. An active generation that records a
// conflict is refused even by a declaration with its hash. The one way out
// is a plan that binds all but one of the conflicting entries elsewhere and
// keeps the last on the column, which no other entry may take: it lists the
// conflict in Repairs, which the caller verifies against the
// stored data before recording. Taking a main column another attribute
// held in a recorded generation, even one it has since left, is listed in
// Handovers, which the caller verifies the same way.
func PlanApply(active Generation, decl Declaration) Plan {
	plan := Plan{SchemaName: decl.SchemaName, SchemaID: decl.SchemaID, From: active.Number}
	if decl.Hash == active.Hash {
		plan.Conflicts = ConflictRefusals(decl.SchemaName, active)
		return plan
	}
	plan.Hash = decl.Hash
	recorded := ColumnConflicts(active.Entries)
	plan.Entries, plan.Changes = planEntries(active, decl, conflictedColumns(recorded))
	plan.judgeColumns(recorded)
	plan.judgeHandovers(active)
	sortEntries(plan.Entries)
	sortChanges(plan.Changes)
	return plan
}

// planEntries answers the entries the plan would record and every change
// from the active generation. conflicted holds the columns the active
// generation records a conflict on: a retired entry may move off one of
// those, as part of a repair.
func planEntries(active Generation, decl Declaration, conflicted map[forma.MainColumn]bool) ([]Entry, []Change) {
	var entries []Entry
	var changes []Change
	recorded := active.entryByID()
	declared := make(map[int16]bool, len(decl.Entries))
	for _, next := range decl.Entries {
		declared[next.AttrID] = true
		entries = append(entries, next)
		old, ok := recorded[next.AttrID]
		if !ok {
			changes = append(changes, Change{New: next, Verdict: Allowed, Reason: "added"})
			continue
		}
		c := Judge(old, next)
		if c.Verdict == Unchanged && old.Retired != next.Retired {
			c.Verdict = Allowed
		}
		if c.Verdict != Refused && old.Retired && old.Column != "" && next.Column != old.Column && !conflicted[old.Column] {
			c = c.refuse("the ledger records retired attribute %s on %s, which still holds its stored values, and a retired entry "+
				"keeps its column: declare it on %s (once it is re-added there, moving it is a later apply)", old.Name, old.Column, old.Column)
		}
		if c.Verdict != Unchanged {
			changes = append(changes, c)
		}
	}
	for _, old := range active.Entries {
		if declared[old.AttrID] {
			continue
		}
		kept := old
		kept.Retired = true
		entries = append(entries, kept)
		if !old.Retired {
			changes = append(changes, Change{Old: old, New: kept, Verdict: Allowed, Reason: "removed; kept as retired"})
		}
	}
	return entries, changes
}

// judgeColumns refuses every main column more than one entry of the plan is
// bound to, and lists as Repairs each conflict of the active generation the
// plan no longer holds.
func (p *Plan) judgeColumns(recorded []ColumnConflict) {
	proposed := ColumnConflicts(p.Entries)
	held := conflictedColumns(proposed)
	for _, c := range proposed {
		reason := c.newConflictReason()
		for _, r := range recorded {
			if r.sameAttributes(c) {
				reason = c.recordedConflictReason(p.From)
			}
		}
		p.Conflicts = append(p.Conflicts, fmt.Sprintf("schema %s (id %d): %s", p.SchemaName, p.SchemaID, reason))
	}
	for _, r := range recorded {
		if held[r.Column] {
			continue
		}
		// The repair restores the staying attribute's saved values into the
		// column, so it needs exactly one of the conflicting entries to stay
		// there: with none, the values would be restored to no owner, or to
		// an attribute that takes the column and would read them as its own.
		if stayed := r.stayers(p.Entries); len(stayed) != 1 {
			p.Conflicts = append(p.Conflicts, fmt.Sprintf("schema %s (id %d): %s",
				p.SchemaName, p.SchemaID, r.noOwnerStaysReason(p.From, takers(p.Entries, r))))
			continue
		}
		p.Repairs = append(p.Repairs, r)
	}
}

// takers answers every entry of entries bound to the conflict's column that
// is not one of its entries.
func takers(entries []Entry, c ColumnConflict) []Entry {
	var out []Entry
	for _, e := range entries {
		if e.Column == c.Column && !c.holds(e.AttrID) {
			out = append(out, e)
		}
	}
	return out
}

func conflictedColumns(conflicts []ColumnConflict) map[forma.MainColumn]bool {
	cols := make(map[forma.MainColumn]bool, len(conflicts))
	for _, c := range conflicts {
		cols[c.Column] = true
	}
	return cols
}

func sortChanges(changes []Change) {
	for i := 1; i < len(changes); i++ {
		for j := i; j > 0 && changes[j].New.AttrID < changes[j-1].New.AttrID; j-- {
			changes[j], changes[j-1] = changes[j-1], changes[j]
		}
	}
}

// Describe renders the plan for apply-schema's report, one line per change.
func (p Plan) Describe() []string {
	lines := make([]string, 0, len(p.Changes))
	for _, c := range p.Changes {
		var what string
		switch {
		case c.Reason == "added":
			what = "added as " + c.New.describe()
		case strings.HasPrefix(c.Reason, "removed"):
			what = "removed; its entry is kept as retired " + c.Old.describe()
		case c.Old.sameType(c.New) && c.Old.sameBinding(c.New):
			what = fmt.Sprintf("retired flag %t to %t", c.Old.Retired, c.New.Retired)
		default:
			what = fmt.Sprintf("%s to %s", c.Old.describe(), c.New.describe())
		}
		lines = append(lines, fmt.Sprintf("attribute %s (id %d): %s [%s]", c.New.Name, c.New.AttrID, what, c.Verdict))
	}
	return lines
}

// String names the verdict in reports.
func (v Verdict) String() string {
	switch v {
	case Unchanged:
		return "unchanged"
	case Allowed:
		return "allowed"
	case AllowedWithWarning:
		return "allowed with warning"
	case Refused:
		return "refused"
	}
	return fmt.Sprintf("verdict(%d)", int(v))
}
