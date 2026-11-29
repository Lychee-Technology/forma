package transform

import (
	"fmt"
	"reflect"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
)

// PromotionImage answers what meta's main column must hold for the value an
// eav_data record keeps for the attribute: the image a write of that value
// stores there. meta is the attribute as bound; the record is read as the
// EAV-only attribute it was written for (#742).
//
// The move is lossless by the read's own measure. The record is decoded by
// the EAV-only read, so a value that read refuses (#729) is refused here. The
// value is stored by the write funnel's own fit check and column store, so a
// column that cannot hold it refuses it as a write would. The stored image is
// then decoded by the bound read, and the two answers must be equal: what a
// caller read before the promotion is what every route reads after it.
//
// It answers an error, and no image, for a record no single column value
// stands for: an array element, a record with no value, or a binding to a
// system column, which no write reaches.
func PromotionImage(record model.EAVRecord, meta forma.AttributeMetadata) (any, error) {
	binding := meta.ColumnBinding
	switch {
	case binding == nil:
		return nil, fmt.Errorf("attribute id %d is not bound to a main column", meta.AttributeID)
	case isSystemManagedColumn(binding.ColumnName):
		return nil, fmt.Errorf("%s is a system column, which holds the store's own value", binding.ColumnName)
	case record.ArrayIndices != "":
		return nil, fmt.Errorf("the record is an array element (at %s), and a main column holds one value", record.ArrayIndices)
	case !hasStoredValue(record):
		return nil, fmt.Errorf("the record holds no value")
	}
	// The slots a main-column read sets are no part of an eav_data record.
	record.BoundColumn = ""
	before, err := decodeEAVRecord(record, meta.ValueType)
	if err != nil {
		return nil, fmt.Errorf("the EAV-only read refuses the record: %w", err)
	}
	if err := checkStorageFit(&record, meta); err != nil {
		return nil, fmt.Errorf("main column %s cannot hold the value: %w", binding.ColumnName, err)
	}
	scratch := &model.PersistentRecord{
		SchemaID: record.SchemaID, RowID: record.RowID,
		TextItems: map[string]string{}, Int16Items: map[string]int16{}, Int32Items: map[string]int32{},
		Int64Items: map[string]int64{}, UUIDItems: map[string]uuid.UUID{}, Float64Items: map[string]float64{},
	}
	if err := (&persistentRecordTransformer{}).storeInMainColumn(scratch, record, meta.ValueType, binding); err != nil {
		return nil, fmt.Errorf("store the value: %w", err)
	}
	image, ok := ColumnValue(scratch, binding)
	if !ok {
		return nil, fmt.Errorf("storing the value wrote nothing to main column %s", binding.ColumnName)
	}
	after, err := StoredAttributeValue(scratch, meta)
	if err != nil {
		return nil, fmt.Errorf("the bound read refuses the stored image: %w", err)
	}
	if !reflect.DeepEqual(before, after) {
		return nil, fmt.Errorf("main column %s would read %v (%T) where eav_data reads %v (%T)", binding.ColumnName, after, after, before, before)
	}
	return image, nil
}

// ColumnValue answers what binding's main column holds on record, as the
// column's own Go type, and false when the column is NULL. A system column
// answers false: its value is not an attribute's.
func ColumnValue(record *model.PersistentRecord, binding *forma.MainColumnBinding) (any, bool) {
	if record == nil || binding == nil || isSystemManagedColumn(binding.ColumnName) {
		return nil, false
	}
	column := string(binding.ColumnName)
	switch binding.ColumnType() {
	case forma.MainColumnTypeText:
		v, ok := record.TextItems[column]
		return v, ok
	case forma.MainColumnTypeSmallint:
		v, ok := record.Int16Items[column]
		return v, ok
	case forma.MainColumnTypeInteger:
		v, ok := record.Int32Items[column]
		return v, ok
	case forma.MainColumnTypeBigint:
		v, ok := record.Int64Items[column]
		return v, ok
	case forma.MainColumnTypeDouble:
		v, ok := record.Float64Items[column]
		return v, ok
	case forma.MainColumnTypeUUID:
		v, ok := record.UUIDItems[column]
		return v, ok
	}
	return nil, false
}
