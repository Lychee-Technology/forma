package schemaledger

import (
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
)

// A main column's stored values carry no attribute: whichever attribute is
// bound to the column reads all of them. So the ledger never hands a column
// from one attribute to another (#741):
//
//   - an attribute is bound to a column it does not already hold only when no
//     generation of the schema ever recorded another attribute on it;
//   - a column the active generation already records for more than one entry
//     holds values no entry can claim, so every one of them must leave it.
//
// Both are judged from recorded entries alone, never from stored values, and
// neither is released by removing or editing another attribute's entry: the
// ledger carries a removed entry forward, and Holders keeps every binding
// any generation recorded.
//
// The rule covers the columns an attribute's values are written to. A
// binding to a system column (model.IsSystemColumn) is a read-only alias of
// a value the writer sets itself, so such a column holds no attribute's
// values and any number of entries may alias it.

// ownable reports a column an attribute's values are stored in.
func ownable(column forma.MainColumn) bool {
	return column != "" && !model.IsSystemColumn(string(column))
}

// Holder is one attribute a schema's ledger has recorded on a main column.
type Holder struct {
	AttrID int16
	Name   string
	// Since is the first generation that recorded the attribute there.
	Since int64
}

// Holders answers, per main column, every attribute any recorded generation
// of one schema bound to it.
type Holders map[forma.MainColumn][]Holder

// including answers h with every binding gen records, ordered by Since and
// then by id. A binding h lacks counts from gen itself.
func (h Holders) including(gen Generation) Holders {
	all := make(Holders, len(h))
	known := make(map[forma.MainColumn]map[int16]bool, len(h))
	add := func(column forma.MainColumn, holder Holder) {
		if known[column] == nil {
			known[column] = make(map[int16]bool)
		}
		if known[column][holder.AttrID] {
			return
		}
		known[column][holder.AttrID] = true
		all[column] = append(all[column], holder)
	}
	for column, holders := range h {
		for _, holder := range holders {
			add(column, holder)
		}
	}
	for _, e := range gen.Entries {
		if ownable(e.Column) {
			add(e.Column, Holder{AttrID: e.AttrID, Name: e.Name, Since: gen.Number})
		}
	}
	for _, holders := range all {
		sort.Slice(holders, func(i, j int) bool {
			if holders[i].Since != holders[j].Since {
				return holders[i].Since < holders[j].Since
			}
			return holders[i].AttrID < holders[j].AttrID
		})
	}
	return all
}

// sharedColumns answers each main column the generation records for more
// than one entry, with those entries by id. System columns are not counted.
func (g Generation) sharedColumns() map[forma.MainColumn][]Entry {
	on := entriesByColumn(g.Entries)
	for column, entries := range on {
		if len(entries) < 2 {
			delete(on, column)
		}
	}
	return on
}

func entriesByColumn(entries []Entry) map[forma.MainColumn][]Entry {
	on := make(map[forma.MainColumn][]Entry)
	for _, e := range entries {
		if ownable(e.Column) {
			on[e.Column] = append(on[e.Column], e)
		}
	}
	for _, sharing := range on {
		sortEntries(sharing)
	}
	return on
}

func sortedColumns[V any](m map[forma.MainColumn]V) []forma.MainColumn {
	columns := make([]forma.MainColumn, 0, len(m))
	for column := range m {
		columns = append(columns, column)
	}
	sort.Slice(columns, func(i, j int) bool { return columns[i] < columns[j] })
	return columns
}

// ColumnRefusal is one binding the ownership rule refuses.
type ColumnRefusal struct {
	Column forma.MainColumn
	// Entry is the attribute that may not hold Column.
	Entry Entry
	// Reason names every attribute the column has held, and the
	// remediation.
	Reason string
}

// ColumnRepair is one main column the active generation records for more
// than one entry and the plan binds to none.
type ColumnRepair struct {
	Column forma.MainColumn
	// Left is each entry the active generation recorded on Column, as the
	// plan records it.
	Left []Entry
}

// columnJudge holds what judging one plan's main columns needs.
type columnJudge struct {
	active   Generation
	held     Holders
	shared   map[forma.MainColumn][]Entry
	recorded map[int16]Entry
	planned  map[int16]Entry
	proposed map[forma.MainColumn][]Entry
	declared map[int16]bool
}

// judgeColumns applies the ownership rule to proposed, the entries a plan
// would record. declared names the entries the declaration holds; any other
// was carried forward from active.
func judgeColumns(active Generation, held Holders, proposed []Entry, declared map[int16]bool) ([]ColumnRefusal, []ColumnRepair) {
	j := columnJudge{
		active:   active,
		held:     held.including(active),
		shared:   active.sharedColumns(),
		recorded: active.entryByID(),
		planned:  Generation{Entries: proposed}.entryByID(),
		proposed: entriesByColumn(proposed),
		declared: declared,
	}
	var refusals []ColumnRefusal
	for _, e := range proposed {
		if !ownable(e.Column) {
			continue
		}
		if reason := j.refusal(e); reason != "" {
			refusals = append(refusals, ColumnRefusal{Column: e.Column, Entry: e, Reason: reason})
		}
	}
	var repairs []ColumnRepair
	for _, column := range sortedColumns(j.shared) {
		if len(j.proposed[column]) > 0 {
			continue
		}
		repair := ColumnRepair{Column: column}
		for _, e := range j.shared[column] {
			repair.Left = append(repair.Left, j.planned[e.AttrID])
		}
		repairs = append(repairs, repair)
	}
	return refusals, repairs
}

// refusal answers why e may not hold its column, and nothing when it may.
func (j columnJudge) refusal(e Entry) string {
	if len(j.shared[e.Column]) > 0 {
		return j.sharedRefusal(e)
	}
	if old, ok := j.recorded[e.AttrID]; ok && old.Column == e.Column {
		return ""
	}
	others := j.otherHolders(e)
	if len(others) == 0 {
		return ""
	}
	return fmt.Sprintf("main column %[1]s holds the stored values of %[2]s, and %[3]s would read them as its own; "+
		"a main column is never handed to another attribute, and removing or editing an entry does not release the column it was recorded on. "+
		"Bind %[3]s to a main column no other attribute has held, or leave it EAV-only",
		e.Column, strings.Join(others, " and "), e.Name)
}

// otherHolders describes every attribute but e that the ledger has recorded
// on e's column, or that the plan binds to it too.
func (j columnJudge) otherHolders(e Entry) []string {
	var others []string
	seen := map[int16]bool{e.AttrID: true}
	for _, holder := range j.held[e.Column] {
		if !seen[holder.AttrID] {
			seen[holder.AttrID] = true
			others = append(others, "attribute "+j.describeHolder(holder))
		}
	}
	for _, other := range j.proposed[e.Column] {
		if !seen[other.AttrID] {
			seen[other.AttrID] = true
			others = append(others, fmt.Sprintf("attribute %s (id %d), which this declaration binds to it too", other.Name, other.AttrID))
		}
	}
	return others
}

// sharedRefusal refuses any entry on a column the active generation already
// records for more than one: whichever stayed, or took it, would read
// values another attribute wrote.
func (j columnJudge) sharedRefusal(e Entry) string {
	names := make([]string, 0, len(j.held[e.Column]))
	for _, holder := range j.held[e.Column] {
		names = append(names, j.describeHolder(holder))
	}
	reason := fmt.Sprintf("active generation %d records main column %s for more than one attribute, and the ledger has recorded on it %s; "+
		"nothing shows which stored value is whose, so no attribute keeps or takes the column. "+
		"Repair: declare %s on a main column no other attribute has held, or EAV-only, and every other entry likewise, and apply; "+
		"that moves and deletes no stored value",
		j.active.Number, e.Column, strings.Join(names, " and "), e.Name)
	if !j.declared[e.AttrID] {
		reason += fmt.Sprintf(". The attributes file has no entry for %s: restore it there as retired, with id %d and type %s, without this column_binding",
			e.Name, e.AttrID, e.typeLabel())
	}
	return reason
}

// describeHolder names a recorded holder and what the plan makes of it.
func (j columnJudge) describeHolder(h Holder) string {
	state := ""
	if e, ok := j.planned[h.AttrID]; ok && e.Retired {
		state = ", retired"
	}
	if _, ok := j.planned[h.AttrID]; ok && !j.declared[h.AttrID] {
		state += ", not in the attributes file"
	}
	return fmt.Sprintf("%s (id %d%s, recorded on it since generation %d)", h.Name, h.AttrID, state, h.Since)
}

// warning states what a repair leaves in the column, for the apply's report
// and the generation's record.
func (r ColumnRepair) warning(from int64) string {
	left := make([]string, 0, len(r.Left))
	for _, e := range r.Left {
		left = append(left, fmt.Sprintf("%s (id %d) is now %s", e.Name, e.AttrID, e.storageLabel()))
	}
	return fmt.Sprintf("repairs main column %[1]s, which generation %[2]d recorded for more than one attribute: %[3]s. "+
		"No stored value is moved or deleted: every value in %[1]s stays there, and since nothing shows which attribute wrote it, "+
		"no attribute reads the column again or can be bound to it, and none of them reads those values from its new storage. "+
		"A process that started on generation %[2]d keeps writing to %[1]s under its own declaration until it is restarted",
		r.Column, from, strings.Join(left, " and "))
}

// columnConflictProblems answers, for the gate, each main column gen
// records for more than one entry.
func columnConflictProblems(gen Generation) []string {
	shared := gen.sharedColumns()
	var problems []string
	for _, column := range sortedColumns(shared) {
		names := make([]string, 0, len(shared[column]))
		for _, e := range shared[column] {
			state := ""
			if e.Retired {
				state = ", retired"
			}
			names = append(names, fmt.Sprintf("%s (id %d%s)", e.Name, e.AttrID, state))
		}
		problems = append(problems, fmt.Sprintf("active generation %d records main column %s for %s, and the column's stored values "+
			"cannot belong to more than one attribute", gen.Number, column, strings.Join(names, " and ")))
	}
	return problems
}
