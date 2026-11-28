package schemaledger

import (
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
)

// ColumnHandover is a main column an entry of a plan takes, by an addition
// or a binding change, that a recorded generation bound to another
// attribute (#741). An attribute that leaves a column, live or in a repair,
// leaves the values it stored there, and nothing records whose a stored
// value is: once the entry takes the column, they would read as its own. So
// the plan does not refuse the handover by itself, but apply-schema records
// it only once the column holds no value of the schema, which the operator
// reaches by moving the former owner's values to where it stores them now.
type ColumnHandover struct {
	Column forma.MainColumn
	// Taker is the plan's entry that takes Column.
	Taker Entry
	// Former are the other attributes a recorded generation bound to
	// Column, ordered by id.
	Former []Entry
}

// String names the column, the entry taking it and its former owners.
func (h ColumnHandover) String() string {
	names := make([]string, 0, len(h.Former))
	for _, e := range h.Former {
		names = append(names, fmt.Sprintf("%s (id %d)", e.Name, e.AttrID))
	}
	return fmt.Sprintf("attribute %s (id %d, %s) takes main column %s, which the ledger records as bound to %s in an earlier generation",
		h.Taker.Name, h.Taker.AttrID, h.Taker.typeLabel(), h.Column, "attribute "+strings.Join(names, " and attribute "))
}

// judgeHandovers lists every main column an entry of the plan takes that
// another attribute held in a recorded generation: active's entries and
// its Bindings. A column the plan binds twice is refused as a conflict
// instead, and an entry that keeps its column takes nothing.
func (p *Plan) judgeHandovers(active Generation) {
	prior := active.entryByID()
	history := append(append([]Entry(nil), active.Bindings...), active.Entries...)
	conflicted := conflictedColumns(ColumnConflicts(p.Entries))
	for _, e := range p.Entries {
		if e.Column == "" || conflicted[e.Column] {
			continue
		}
		if old, ok := prior[e.AttrID]; ok && old.Column == e.Column {
			continue
		}
		if former := formerOwners(history, e); len(former) > 0 {
			p.Handovers = append(p.Handovers, ColumnHandover{Column: e.Column, Taker: e, Former: former})
		}
	}
}

// formerOwners answers every attribute other than taker that history binds
// to taker's column, one entry per id, ordered by id.
func formerOwners(history []Entry, taker Entry) []Entry {
	byID := make(map[int16]Entry)
	for _, e := range history {
		if e.Column == taker.Column && e.AttrID != taker.AttrID {
			byID[e.AttrID] = e
		}
	}
	former := make([]Entry, 0, len(byID))
	for _, e := range byID {
		former = append(former, e)
	}
	sort.Slice(former, func(i, j int) bool { return former[i].AttrID < former[j].AttrID })
	return former
}
