package schemaledger

import (
	"fmt"
	"strings"

	"github.com/lychee-technology/forma"
)

// The diagnostics of the ownership rule (ownership.go): what apply-schema
// refuses and reports, and what the gate refuses.

// sharingLabel names every attribute the ledger has recorded on a shared
// column.
func sharingLabel(column forma.MainColumn, holders []Holder) string {
	return fmt.Sprintf("the ledger has recorded main column %s for %s", column, holdersLabel(holders))
}

func holdersLabel(holders []Holder) string {
	names := make([]string, 0, len(holders))
	for _, holder := range holders {
		names = append(names, holder.label())
	}
	return strings.Join(names, " and ")
}

// sharedColumnsLabel names each shared column of an attribute.
func sharedColumnsLabel(shared map[forma.MainColumn][]Holder, columns []forma.MainColumn) string {
	labels := make([]string, 0, len(columns))
	for _, column := range columns {
		labels = append(labels, sharingLabel(column, shared[column]))
	}
	return strings.Join(labels, ", and ")
}

// sharerRefusal refuses an attribute that shares a column as anything but
// retired.
func (j columnJudge) sharerRefusal(e Entry, columns []forma.MainColumn) string {
	return fmt.Sprintf("%s; nothing shows which stored value is whose, and %s may have read and flushed another attribute's values, "+
		"from the column and from parquet objects that hold them under its name, so it is never active again. "+
		"Repair: declare %s retired, with id %d and type %s, and every other attribute recorded on the column likewise, and apply; "+
		"that moves and deletes no stored value, and no attribute reads any of them afterwards. "+
		"To keep values whose owner you know, read them with SQL and write them after the repair through the API to a new attribute, "+
		"under a new name and id, on a main column no other attribute has held or EAV-only",
		sharedColumnsLabel(j.shared, columns), e.Name, e.Name, e.AttrID, e.typeLabel())
}

// nameRefusal refuses a new attribute under the parquet name of one that
// shares a column.
func (j columnJudge) nameRefusal(e Entry, holder Holder, column forma.MainColumn) string {
	return fmt.Sprintf("parquet objects store an attribute under its name, and %s; objects flushed under %s may hold values "+
		"another attribute wrote, and %s (id %d) would read them as its own. Declare %s under a name no attribute recorded on a shared column has used",
		sharingLabel(column, j.shared[column]), holder.Name, e.Name, e.AttrID, e.Name)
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

// warning states what a repair leaves in place, for the apply's report and
// the generation's record.
func (r ColumnRepair) warning(from int64) string {
	names := make([]string, 0, len(r.Holders))
	for _, holder := range r.Holders {
		names = append(names, fmt.Sprintf("%s (id %d)", holder.Name, holder.AttrID))
	}
	return fmt.Sprintf("repairs main column %[1]s, which the ledger has recorded for %[2]s: all of them are now retired, none can be declared active again, "+
		"and no other attribute can be bound to %[1]s or take their names. No stored value is moved or deleted: the values in %[1]s, "+
		"in their other storage and in parquet objects flushed under their names stay where they are, and from generation %[3]d on "+
		"no attribute reads any of them, since a retired attribute is never read, written, flushed or projected. "+
		"A process that started on generation %[4]d or earlier keeps reading and writing %[5]s under its own declaration until it is restarted, "+
		"and nothing it writes to them is read afterwards",
		r.Column, holdersLabel(r.Holders), from+1, from, strings.Join(names, " and "))
}

// sharingProblems answers, for the gate, each attribute that shares a main
// column and that gen or decl holds as active. held is every binding the
// schema's ledger has recorded.
func sharingProblems(gen Generation, held Holders, decl Declaration) []string {
	shared := held.including(gen).shared()
	if len(shared) == 0 {
		return nil
	}
	by := sharers(shared)
	var problems []string
	activeInGen := make(map[int16]bool)
	for _, e := range gen.Entries {
		if columns := by[e.AttrID]; len(columns) > 0 && !e.Retired {
			activeInGen[e.AttrID] = true
			problems = append(problems, fmt.Sprintf("active generation %d records %s (id %d) as active, and %s",
				gen.Number, e.Name, e.AttrID, sharedColumnsLabel(shared, columns)))
		}
	}
	for _, e := range decl.Entries {
		if columns := by[e.AttrID]; len(columns) > 0 && !e.Retired && !activeInGen[e.AttrID] {
			problems = append(problems, fmt.Sprintf("the declaration holds %s (id %d) as active, and %s",
				e.Name, e.AttrID, sharedColumnsLabel(shared, columns)))
		}
	}
	return problems
}
