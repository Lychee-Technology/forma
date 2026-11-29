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

// nameRefusal refuses an active attribute under the parquet name of a
// different one that shares a column. An attribute the active generation
// already records under that name cannot be renamed, so it may only be
// retired.
func (j columnJudge) nameRefusal(e Entry, holder Holder, column forma.MainColumn) string {
	hazard := fmt.Sprintf("parquet objects store an attribute under its name, and %s; objects flushed under %s may hold values "+
		"another attribute wrote, and %s (id %d) would read them as its own",
		sharingLabel(column, j.shared[column]), holder.Name, e.Name, e.AttrID)
	if old, ok := j.recorded[e.AttrID]; !ok || old.Retired {
		return hazard + fmt.Sprintf(". Declare %s under a name no attribute recorded on a shared column has used", e.Name)
	}
	return hazard + fmt.Sprintf("; active generation %d already records %s under that name, and an attribute id keeps its name. "+
		"Repair: declare %s retired, with id %d and type %s, and apply; that moves and deletes no stored value, and no attribute reads "+
		"%s's values or the objects flushed under %s afterwards. To keep %s's own values, read them with SQL and write them after the repair "+
		"through the API to a new attribute, under a new id and a name no attribute recorded on a shared column has used",
		j.active.Number, e.Name, e.Name, e.AttrID, e.typeLabel(), e.Name, holder.Name, e.Name)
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

// warning states what retiring an attribute under a sharer's parquet name
// leaves in place, for the apply's report and the generation's record.
func (r NameRepair) warning(from int64) string {
	return fmt.Sprintf("retires %[1]s (id %[2]d), whose parquet name is that of %[3]s (id %[4]d), which the ledger has recorded on shared main column %[5]s: "+
		"%[1]s can never be declared active again, and no other attribute can take that name. No stored value is moved or deleted, "+
		"and from generation %[6]d on no attribute reads %[1]s's values or the parquet objects flushed under %[3]s. "+
		"A process that started on generation %[7]d or earlier keeps reading and writing %[1]s under its own declaration until it is restarted",
		r.Entry.Name, r.Entry.AttrID, r.Sharer.Name, r.Sharer.AttrID, r.Column, from+1, from)
}

// sharingProblems answers, for the gate, each attribute that gen or decl
// holds as active and that shares a main column, or has the folded parquet
// name of a different attribute that does. held is every binding the
// schema's ledger has recorded.
func sharingProblems(gen Generation, held Holders, decl Declaration) []string {
	shared := held.including(gen).shared()
	if len(shared) == 0 {
		return nil
	}
	by, names := sharers(shared), sharedNames(shared)
	problem := func(e Entry) (string, bool) {
		if columns := by[e.AttrID]; len(columns) > 0 && !e.Retired {
			return fmt.Sprintf("%s (id %d) as active, and %s", e.Name, e.AttrID, sharedColumnsLabel(shared, columns)), true
		}
		if holder, ok := takesSharedName(names, e); ok {
			column := by[holder.AttrID][0]
			return fmt.Sprintf("%s (id %d) as active under the parquet name of %s (id %d), objects flushed under which may hold "+
				"values another attribute wrote, and %s", e.Name, e.AttrID, holder.Name, holder.AttrID, sharingLabel(column, shared[column])), true
		}
		return "", false
	}
	var problems []string
	activeInGen := make(map[int16]bool)
	for _, e := range gen.Entries {
		if p, ok := problem(e); ok {
			activeInGen[e.AttrID] = true
			problems = append(problems, fmt.Sprintf("active generation %d records %s", gen.Number, p))
		}
	}
	for _, e := range decl.Entries {
		if p, ok := problem(e); ok && !activeInGen[e.AttrID] {
			problems = append(problems, "the declaration holds "+p)
		}
	}
	return problems
}
