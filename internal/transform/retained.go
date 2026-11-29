package transform

import (
	"fmt"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
)

// A retained record is an eav_data record under the id of an attribute that
// is bound to a main column: the attribute was EAV-only when the record was
// written. Every route reads a bound attribute from its column alone (the
// CDC export, the PostgreSQL route's filters and sort keys, the unique keys),
// so the whole-row read does too (#742):
//
//   - when the column holds a value, that value is the attribute's and the
//     record is ignored. That is the state apply-promotion leaves: it fills
//     the column from the record before it records the binding, and keeps
//     the record for the processes still on the old declaration;
//   - when the column is NULL, or is a system column, which no write
//     reaches, the row is refused. The record is the only copy of a value no
//     route reads: it comes from a binding recorded without a backfill (a
//     release before #742) or from direct SQL. Answering the attribute as
//     absent would hide the value, and the next update of the row would
//     delete it; answering the record would bring back the fallback the
//     other routes never had. repair-retained moves such a record into its
//     column.
//
// The refusal is a read-path consistency error, operator-visible and never a
// 4xx, and it holds for an update's merge base too: an update writes nothing
// over a row it cannot read.

// boundSlot is one column-bound attribute of the row being read.
type boundSlot struct {
	name   string
	column forma.MainColumn
	// holds says the column holds a value on this row. A system column
	// never counts: its value is the store's own.
	holds bool
}

// boundSlots is the row's column-bound attributes by attribute id.
type boundSlots map[int16]boundSlot

func (b boundSlots) note(name string, meta forma.AttributeMetadata, holds bool) {
	if meta.Retired {
		return
	}
	column := meta.ColumnBinding.ColumnName
	b[meta.AttributeID] = boundSlot{name: name, column: column, holds: holds && !isSystemManagedColumn(column)}
}

// unboundRecords answers the row's eav_data records less the retained ones,
// or the refusal of a retained record whose column does not hold a value. A
// record that carries no value is no copy of anything and is ignored.
func (b boundSlots) unboundRecords(record *model.PersistentRecord) ([]model.EAVRecord, error) {
	if len(b) == 0 || len(record.OtherAttributes) == 0 {
		return record.OtherAttributes, nil
	}
	unbound := make([]model.EAVRecord, 0, len(record.OtherAttributes))
	for _, stored := range record.OtherAttributes {
		slot, retained := b[stored.AttrID]
		if !retained {
			unbound = append(unbound, stored)
			continue
		}
		if slot.holds || !hasStoredValue(stored) {
			continue
		}
		return nil, RetainedRecordError(record.SchemaID, record.RowID.String(), slot.name, stored.AttrID, slot.column)
	}
	return unbound, nil
}

// RetainedRecordError is the refusal of a row whose retained record is the
// only copy of its value. The whole-row read and validate-schema-consistency
// name the row the same way.
func RetainedRecordError(schemaID int16, rowID, attrName string, attrID int16, column forma.MainColumn) error {
	if isSystemManagedColumn(column) {
		return fmt.Errorf("row %s of schema %d holds an eav_data record of attribute %s (id %d), which now aliases system column %s: "+
			"the record is from before that binding and no write can move it into a system column, so no route reads it. "+
			"Declare the attribute EAV-only again to read it, or delete the record with repair-retained --discard-aliased (#742)",
			rowID, schemaID, attrName, attrID, column)
	}
	return fmt.Errorf("row %s of schema %d holds an eav_data record of attribute %s (id %d), which is bound to main column %s, "+
		"and that column is NULL: the record is from before the binding and was never backfilled, so no route reads it. "+
		"Run repair-retained to move it into the column (#742)",
		rowID, schemaID, attrName, attrID, column)
}

// HoldsValue reports whether an eav_data record carries a value. A record
// with every value column NULL decodes to nothing under every value type.
func HoldsValue(record model.EAVRecord) bool { return hasStoredValue(record) }
