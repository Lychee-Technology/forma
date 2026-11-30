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
//   - when the column holds the record's own image (PromotionImage), the
//     record is a mirror and is ignored. That is the state apply-promotion
//     leaves: it fills the column from the record before it records the
//     binding, and keeps the record for the processes still on the old
//     declaration;
//   - when the column is NULL, or is a system column, which no write
//     reaches, the row is refused. The record is the only copy of a value no
//     route reads: it comes from a binding recorded without a backfill (a
//     release before #742) or from direct SQL. Answering the attribute as
//     absent would hide the value, and the next update of the row would
//     delete it; answering the record would bring back the fallback the
//     other routes never had. repair-retained moves such a record into its
//     column;
//   - when the column holds a value the record differs from, or the record
//     has no image to compare, the row is refused too. The record is the only
//     copy of its value, and an update of the row replaces its eav_data
//     records, so answering the column would let an unrelated update delete
//     it unread. repair-retained resolves the conflict only on the operator's
//     explicit choice (--keep-column or --keep-record).
//
// The refusal is a read-path consistency error, operator-visible and never a
// 4xx, and it holds for an update's merge base too: an update writes nothing
// over a row it cannot read.

// boundSlot is one column-bound attribute of the row being read.
type boundSlot struct {
	name string
	meta forma.AttributeMetadata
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
	b[meta.AttributeID] = boundSlot{name: name, meta: meta, holds: holds && !isSystemManagedColumn(column)}
}

// unboundRecords answers the row's eav_data records less the retained ones,
// or the refusal of a retained record its column does not hold: a NULL
// column, a system column, or a column holding another value. A record that
// carries no value is no copy of anything and is ignored.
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
		if !hasStoredValue(stored) {
			continue
		}
		if err := slot.mirrors(record, stored); err != nil {
			return nil, err
		}
	}
	return unbound, nil
}

// mirrors answers nil when the slot's column holds exactly stored's image,
// and the refusal of the row otherwise.
func (s boundSlot) mirrors(record *model.PersistentRecord, stored model.EAVRecord) error {
	binding := s.meta.ColumnBinding
	if !s.holds {
		return RetainedRecordError(record.SchemaID, record.RowID.String(), s.name, stored.AttrID, binding.ColumnName)
	}
	column, _ := ColumnValue(record, binding)
	image, err := PromotionImage(stored, s.meta)
	if err != nil {
		return RetainedConflictError(record.SchemaID, record.RowID.String(), s.name, stored.AttrID, binding.ColumnName,
			fmt.Sprintf("holds %v, and the record has no image to compare with it (%v)", column, err))
	}
	if column != image {
		return RetainedConflictError(record.SchemaID, record.RowID.String(), s.name, stored.AttrID, binding.ColumnName,
			fmt.Sprintf("holds %v and the record holds %v", column, image))
	}
	return nil
}

// RetainedConflictError is the refusal of a row whose retained record
// differs from the value its column holds, or cannot be compared with it:
// the record is the only copy of its value, so the row is neither answered
// nor updated until the operator resolves the conflict.
func RetainedConflictError(schemaID int16, rowID, attrName string, attrID int16, column forma.MainColumn, detail string) error {
	return fmt.Errorf("row %s of schema %d holds an eav_data record of attribute %s (id %d), which is bound to main column %s, "+
		"and the column %s: the record is the only copy of its value, and an update of the row would delete it. "+
		"Run repair-retained with --keep-column or --keep-record to resolve it (#742)",
		rowID, schemaID, attrName, attrID, column, detail)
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
