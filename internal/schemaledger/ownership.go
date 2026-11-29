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
//     sharer's name, since parquet stores an attribute under its name.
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
	j := columnJudge{
		active:   active,
		held:     all,
		shared:   shared,
		sharers:  sharers(shared),
		names:    make(map[string]Holder),
		recorded: active.entryByID(),
		planned:  Generation{Entries: proposed}.entryByID(),
		proposed: entriesByColumn(proposed),
		declared: declared,
	}
	for _, column := range sortedColumns(shared) {
		for _, holder := range shared[column] {
			if _, ok := j.names[parquetKey(holder.Name)]; !ok {
				j.names[parquetKey(holder.Name)] = holder
			}
		}
	}
	return j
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
func judgeColumns(active Generation, held Holders, proposed []Entry, declared map[int16]bool) ([]ColumnRefusal, []ColumnRepair) {
	j := newColumnJudge(active, held, proposed, declared)
	var refusals []ColumnRefusal
	for _, e := range proposed {
		if refusal, ok := j.refusal(e); ok {
			refusals = append(refusals, refusal)
		}
	}
	if len(refusals) > 0 {
		return refusals, nil
	}
	var repairs []ColumnRepair
	for _, column := range sortedColumns(j.shared) {
		if j.activeHolder(column) {
			repairs = append(repairs, ColumnRepair{Column: column, Holders: j.shared[column]})
		}
	}
	return nil, repairs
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
	if holder, ok := j.names[parquetKey(e.Name)]; ok && holder.AttrID != e.AttrID && !e.Retired {
		column := j.sharers[holder.AttrID][0]
		return ColumnRefusal{Column: column, Entry: e, Reason: j.nameRefusal(e, holder, column)}, true
	}
	if !ownable(e.Column) {
		return ColumnRefusal{}, false
	}
	if old, ok := j.recorded[e.AttrID]; ok && old.Column == e.Column {
		return ColumnRefusal{}, false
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
