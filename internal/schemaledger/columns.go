package schemaledger

import (
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
)

// ColumnConflict is a main column that more than one entry of a generation
// is bound to (#741). A retired attribute still owns the values stored in
// its column, so a generation that also binds another attribute there lets
// two processes, one from before the removal and one on the new
// declaration, write two attributes into one column. The attributes file's
// own guard (#342) refuses such a pair at load, but it cannot see an entry
// that was hand-deleted from the file; the ledger carries that entry
// forward, so it can.
type ColumnConflict struct {
	Column forma.MainColumn
	// Entries are every entry bound to Column, ordered by id.
	Entries []Entry
}

// ColumnConflicts answers every main column that more than one of entries
// is bound to, ordered by column. Retired entries count like declared ones:
// every entry of a generation owns its column.
func ColumnConflicts(entries []Entry) []ColumnConflict {
	byColumn := make(map[forma.MainColumn][]Entry)
	for _, e := range entries {
		if e.Column != "" {
			byColumn[e.Column] = append(byColumn[e.Column], e)
		}
	}
	var conflicts []ColumnConflict
	for col, bound := range byColumn {
		if len(bound) < 2 {
			continue
		}
		sortEntries(bound)
		conflicts = append(conflicts, ColumnConflict{Column: col, Entries: bound})
	}
	sort.Slice(conflicts, func(i, j int) bool { return conflicts[i].Column < conflicts[j].Column })
	return conflicts
}

// sameAttributes reports two conflicts on one column between the same
// attribute ids.
func (c ColumnConflict) sameAttributes(o ColumnConflict) bool {
	if c.Column != o.Column || len(c.Entries) != len(o.Entries) {
		return false
	}
	for i := range c.Entries {
		if c.Entries[i].AttrID != o.Entries[i].AttrID {
			return false
		}
	}
	return true
}

// owners names every entry bound to the column, with its id, type and
// whether it is retired.
func (c ColumnConflict) owners() string {
	names := make([]string, 0, len(c.Entries))
	for _, e := range c.Entries {
		label := "attribute"
		if e.Retired {
			label = "retired attribute"
		}
		names = append(names, fmt.Sprintf("%s %s (id %d, %s)", label, e.Name, e.AttrID, e.typeLabel()))
	}
	return strings.Join(names, " and ")
}

// String names the column and every entry bound to it.
func (c ColumnConflict) String() string {
	return fmt.Sprintf("main column %s is bound to %s", c.Column, c.owners())
}

// newConflictReason explains a conflict a plan would introduce.
func (c ColumnConflict) newConflictReason() string {
	return fmt.Sprintf("%s; a retired attribute still owns the values stored in its column, and deleting its entry from the "+
		"attributes file does not release it, since the ledger keeps the entry. Keep the binding retired and bind %s to a column no entry holds",
		c, strings.Join(c.declaredNames(), " and "))
}

// recordedConflictReason explains a conflict an active generation already
// holds, with the one repair the ledger accepts. The repair keeps the
// values of every attribute, the one that stays on the column included: the
// operator saves them, the tool verifies the column is empty, and the
// staying attribute's values are restored afterwards.
func (c ColumnConflict) recordedConflictReason(generation int64) string {
	return fmt.Sprintf("active generation %d already records that %s, so the values stored in %s cannot be attributed to "+
		"either attribute. Repair it by hand, losing no value: stop every writer of the schema; decide which attribute each "+
		"value belongs to; copy the values of each attribute you move off the column to its new column, a column no attribute "+
		"has held, and save those of the one that stays into a holding table keyed by row id; clear %s for the schema (a manual "+
		"migration, #730); apply a declaration that binds all but one of them elsewhere, which apply-schema records only once "+
		"%s holds no value of the schema; then restore the saved values into %s before any writer starts "+
		"(docs/schema-consistency-migration.md, Removing an attribute)", generation, c, c.Column, c.Column, c.Column, c.Column)
}

// declaredNames names the entries of the conflict that are not retired, or
// every entry when all are.
func (c ColumnConflict) declaredNames() []string {
	var names []string
	for _, e := range c.Entries {
		if !e.Retired {
			names = append(names, e.Name)
		}
	}
	if len(names) == 0 {
		for _, e := range c.Entries {
			names = append(names, e.Name)
		}
	}
	return names
}

// ConflictRefusals answers, one line each, why gen cannot serve: every main
// column more than one of its entries is bound to. The data-plane gate and
// apply-schema refuse such a generation.
func ConflictRefusals(schemaName string, gen Generation) []string {
	var out []string
	for _, c := range ColumnConflicts(gen.Entries) {
		out = append(out, fmt.Sprintf("schema %s (id %d): %s", schemaName, gen.SchemaID, c.recordedConflictReason(gen.Number)))
	}
	return out
}
