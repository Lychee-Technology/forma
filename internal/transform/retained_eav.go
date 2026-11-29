package transform

import (
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
)

// unboundRecords answers the eav_data records of a row that a whole-row
// read decodes: every record except those of a column-bound attribute.
//
// A column-bound attribute's value is its column (#742). An eav_data record
// under its id is one the attribute kept from before an EAV-to-bound
// promotion, or one a process still on the EAV-only declaration wrote after
// it. The CDC export projects the column alone, and so do the PostgreSQL
// route's filters and sort keys and the unique-key path
// (StoredAttributeValue), so a read that decoded the record would answer a
// value no other route answers. Every read, the update's merge base
// included, therefore leaves it out, and an update's eav_data replace,
// whose delete covers every known attribute id, removes it.
// backfill-promotion copies each such record into the column before the
// promotion activates and removes it afterwards; validate-schema-consistency
// reports one the column does not hold.
func unboundRecords(cache forma.SchemaAttributeCache, records []model.EAVRecord) []model.EAVRecord {
	bound := make(map[int16]bool)
	for _, meta := range cache {
		if meta.ColumnBinding != nil {
			bound[meta.AttributeID] = true
		}
	}
	if len(bound) == 0 {
		return records
	}
	kept := make([]model.EAVRecord, 0, len(records))
	for _, record := range records {
		if !bound[record.AttrID] {
			kept = append(kept, record)
		}
	}
	return kept
}
