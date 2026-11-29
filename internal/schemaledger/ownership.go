package schemaledger

import (
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/sqlgen"
)

// A main column's stored values carry no attribute: whichever attribute is
// bound to the column reads all of them. So the ledger never hands a column
// from one attribute to another (#741):
//
//   - an attribute is bound to a column it does not already hold only when no
//     generation of the schema ever recorded another attribute on it;
//   - an attribute recorded on a column the ledger has also recorded for a
//     different attribute, at the same time or one after the other (which only
//     a release before #741 could record), shares that column. Each one may
//     have read the other's values from the column and, through a flush,
//     written them into parquet under its own name, and so may a process that
//     kept running across the apply that bound them. Nothing shows which value
//     is whose, so a sharer may only be retired: a retired attribute is never
//     read, written, flushed or projected, so none of those values is served
//     under any attribute, in any tier. No other attribute may take a
//     sharer's name, folded as DuckDB resolves it, since parquet stores an
//     attribute under its name; one that a release before #741 recorded
//     under it may only be retired too.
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

func (h Holder) label() string {
	return fmt.Sprintf("%s (id %d, recorded on it since generation %d)", h.Name, h.AttrID, h.Since)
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
		if !ownable(column) {
			return
		}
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
		add(e.Column, Holder{AttrID: e.AttrID, Name: e.Name, Since: gen.Number})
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

// shared answers each main column h records for more than one attribute,
// with all of them.
func (h Holders) shared() map[forma.MainColumn][]Holder {
	shared := make(map[forma.MainColumn][]Holder)
	for column, holders := range h {
		if len(holders) > 1 {
			shared[column] = holders
		}
	}
	return shared
}

// sharers answers, per attribute id, each shared column it is recorded on.
func sharers(shared map[forma.MainColumn][]Holder) map[int16][]forma.MainColumn {
	by := make(map[int16][]forma.MainColumn)
	for _, column := range sortedColumns(shared) {
		for _, holder := range shared[column] {
			by[holder.AttrID] = append(by[holder.AttrID], column)
		}
	}
	return by
}

// parquetKey is the column the lakehouse stores an attribute under, folded
// as DuckDB resolves it.
func parquetKey(name string) string {
	return sqlgen.DuckDBFoldIdentifier(sqlgen.ParquetAttrColumn(name))
}

// sharedNames answers, per folded parquet name, the first attribute that
// shares a main column under it.
func sharedNames(shared map[forma.MainColumn][]Holder) map[string]Holder {
	names := make(map[string]Holder)
	for _, column := range sortedColumns(shared) {
		for _, holder := range shared[column] {
			if _, ok := names[parquetKey(holder.Name)]; !ok {
				names[parquetKey(holder.Name)] = holder
			}
		}
	}
	return names
}

// takesSharedName answers the attribute that shares a main column and whose
// folded parquet name e, an active entry of a different attribute, has:
// a federated read of e would serve the parquet objects flushed under that
// name, and with them values another attribute wrote. It holds for an entry
// a release before this check recorded, whose name no apply can change.
func takesSharedName(names map[string]Holder, e Entry) (Holder, bool) {
	if e.Retired {
		return Holder{}, false
	}
	holder, ok := names[parquetKey(e.Name)]
	return holder, ok && holder.AttrID != e.AttrID
}

func sortedColumns[V any](m map[forma.MainColumn]V) []forma.MainColumn {
	columns := make([]forma.MainColumn, 0, len(m))
	for column := range m {
		columns = append(columns, column)
	}
	sort.Slice(columns, func(i, j int) bool { return columns[i] < columns[j] })
	return columns
}

// ColumnRefusal is one entry the ownership rule refuses.
type ColumnRefusal struct {
	// Column is the main column the refusal is about.
	Column forma.MainColumn
	// Entry is the refused entry, as the plan would record it.
	Entry Entry
	// Reason names every attribute involved, and the remediation.
	Reason string
}

// ColumnRepair is one shared main column whose holders the active
// generation records as active, at least one of them, and the plan records
// all as retired.
type ColumnRepair struct {
	Column forma.MainColumn
	// Holders is every attribute the ledger has recorded on Column.
	Holders []Holder
}

// NameRepair is one attribute the active generation records as active
// under the folded parquet name of a different attribute that shares a main
// column, and the plan records as retired.
type NameRepair struct {
	Entry Entry
	// Sharer is the attribute whose name Entry has, and Column the shared
	// column the ledger records it on.
	Sharer Holder
	Column forma.MainColumn
}

// columnJudge holds what judging one plan's main columns needs.
type columnJudge struct {
	active   Generation
	held     Holders
	shared   map[forma.MainColumn][]Holder
	sharers  map[int16][]forma.MainColumn
	names    map[string]Holder
	recorded map[int16]Entry
	planned  map[int16]Entry
	proposed map[forma.MainColumn][]Entry
	declared map[int16]bool
}

func newColumnJudge(active Generation, held Holders, proposed []Entry, declared map[int16]bool) columnJudge {
	all := held.including(active)
	shared := all.shared()
	return columnJudge{
		active:   active,
		held:     all,
		shared:   shared,
		sharers:  sharers(shared),
		names:    sharedNames(shared),
		recorded: active.entryByID(),
		planned:  Generation{Entries: proposed}.entryByID(),
		proposed: entriesByColumn(proposed),
		declared: declared,
	}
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

// judgeColumns applies the ownership rule to proposed, the entries a plan
// would record. declared names the entries the declaration holds; any other
// was carried forward from active.
// It answers the refusals, or, when there is none, the repairs the plan
// makes.
func judgeColumns(active Generation, held Holders, proposed []Entry, declared map[int16]bool) ([]ColumnRefusal, []ColumnRepair, []NameRepair) {
	j := newColumnJudge(active, held, proposed, declared)
	var refusals []ColumnRefusal
	for _, e := range proposed {
		if refusal, ok := j.refusal(e); ok {
			refusals = append(refusals, refusal)
		}
	}
	if len(refusals) > 0 {
		return refusals, nil, nil
	}
	var repairs []ColumnRepair
	for _, column := range sortedColumns(j.shared) {
		if j.activeHolder(column) {
			repairs = append(repairs, ColumnRepair{Column: column, Holders: j.shared[column]})
		}
	}
	var renamed []NameRepair
	for _, e := range active.Entries {
		if sharer, ok := takesSharedName(j.names, e); ok {
			renamed = append(renamed, NameRepair{Entry: e, Sharer: sharer, Column: j.sharers[sharer.AttrID][0]})
		}
	}
	return nil, repairs, renamed
}

// activeHolder reports a holder of column the active generation records as
// active.
func (j columnJudge) activeHolder(column forma.MainColumn) bool {
	for _, holder := range j.shared[column] {
		if e, ok := j.recorded[holder.AttrID]; ok && !e.Retired {
			return true
		}
	}
	return false
}

// refusal answers why e may not be recorded as the plan has it.
func (j columnJudge) refusal(e Entry) (ColumnRefusal, bool) {
	if columns := j.sharers[e.AttrID]; len(columns) > 0 && !e.Retired {
		return ColumnRefusal{Column: columns[0], Entry: e, Reason: j.sharerRefusal(e, columns)}, true
	}
	if holder, ok := takesSharedName(j.names, e); ok {
		column := j.sharers[holder.AttrID][0]
		return ColumnRefusal{Column: column, Entry: e, Reason: j.nameRefusal(e, holder, column)}, true
	}
	if !ownable(e.Column) {
		return ColumnRefusal{}, false
	}
	old, recorded := j.recorded[e.AttrID]
	if recorded && old.Column == e.Column {
		return ColumnRefusal{}, false
	}
	if since, ok := j.heldBefore(e); ok && recorded && old.Column == "" {
		reason := fmt.Sprintf("%[1]s was recorded on main column %[2]s since generation %[3]d and is EAV-only now, so %[2]s may still "+
			"hold values it wrote there, which nothing reads; a promotion fills a column from eav_data and could not tell them from its own. "+
			"Promote %[1]s to a main column no attribute has held", e.Name, e.Column, since)
		return ColumnRefusal{Column: e.Column, Entry: e, Reason: reason}, true
	}
	others := j.otherHolders(e)
	if len(others) == 0 {
		return ColumnRefusal{}, false
	}
	reason := fmt.Sprintf("main column %[1]s holds the stored values of %[2]s, and %[3]s would read them as its own; "+
		"a main column is never handed to another attribute, and removing or editing an entry does not release the column it was recorded on. "+
		"Bind %[3]s to a main column no other attribute has held, or leave it EAV-only",
		e.Column, strings.Join(others, " and "), e.Name)
	return ColumnRefusal{Column: e.Column, Entry: e, Reason: reason}, true
}

// heldBefore answers the first generation that recorded e's attribute on
// e's column, when one did.
func (j columnJudge) heldBefore(e Entry) (int64, bool) {
	for _, holder := range j.held[e.Column] {
		if holder.AttrID == e.AttrID {
			return holder.Since, true
		}
	}
	return 0, false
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
