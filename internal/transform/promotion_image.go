package transform

import (
	"fmt"
	"math/big"
	"reflect"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
)

// PromotionImage answers the image an EAV-to-bound promotion (#742) stores
// in bound's main column for record, the attribute's one eav_data record on
// a row, so that the column read answers exactly the value the EAV read of
// the record answered.
//
// The record is decoded as the EAV-only declaration's read decodes it, so
// a value that read refuses (an integer image outside its width, a date
// that is not whole epoch milliseconds, #729) is refused here. The image is
// then the one the write path stores for that value under bound: the
// storage-fit check and the main-column store are the write's own
// (checkStorageFit, storeInMainColumn). Last the image is read back through
// the column read, and an image that reads as another value is refused, so
// the promotion converts nothing: lossless or not at all.
//
// The image is an int16, int32, int64, float64, string or uuid.UUID, by the
// column's type (MainColumnImage).
func PromotionImage(record model.EAVRecord, bound forma.AttributeMetadata) (any, error) {
	binding := bound.ColumnBinding
	switch {
	case binding == nil:
		return nil, fmt.Errorf("attribute %s (id %d) is not bound to a main column", bound.AttributeName, bound.AttributeID)
	case isSystemManagedColumn(binding.ColumnName):
		return nil, fmt.Errorf("attribute %s (id %d) aliases system column %s, which holds no attribute value",
			bound.AttributeName, bound.AttributeID, binding.ColumnName)
	case bound.ValueType == forma.ValueTypeList:
		return nil, fmt.Errorf("attribute %s (id %d) is a list, whose elements no main column holds", bound.AttributeName, bound.AttributeID)
	case record.ArrayIndices != "":
		return nil, fmt.Errorf("the record is an array element (array_indices %q), not the scalar value one column holds", record.ArrayIndices)
	}
	unbound := bound
	unbound.ColumnBinding = nil
	want, err := StoredAttributeValue(&model.PersistentRecord{SchemaID: record.SchemaID, RowID: record.RowID,
		OtherAttributes: []model.EAVRecord{record}}, unbound)
	if err != nil {
		return nil, fmt.Errorf("the EAV read refuses the record: %w", err)
	}
	if want == nil {
		return nil, fmt.Errorf("the record holds no value")
	}
	if err := checkTokenIsImage(record); err != nil {
		return nil, err
	}

	// The write path's own record: the stored float64 image is the value
	// (the D1 read above held it to the declared type), and nothing read
	// alongside it is write input.
	attr := record
	attr.ValueNumericRaw, attr.BoundColumn, attr.ValueInt64 = "", "", nil
	if err := checkStorageFit(&attr, bound); err != nil {
		return nil, fmt.Errorf("main column %s cannot hold the value: %w", binding.ColumnName, err)
	}
	stored := emptyPersistentRecord(record.SchemaID, record.RowID)
	if err := (&persistentRecordTransformer{}).storeInMainColumn(stored, attr, bound.ValueType, binding); err != nil {
		return nil, err
	}
	image, ok := MainColumnImage(stored, binding)
	if !ok {
		return nil, fmt.Errorf("the write stored no value in main column %s", binding.ColumnName)
	}
	got, err := StoredAttributeValue(stored, bound)
	if err != nil {
		return nil, fmt.Errorf("the column read refuses the image %v it would store in %s: %w", image, binding.ColumnName, err)
	}
	if !reflect.DeepEqual(want, got) {
		return nil, fmt.Errorf("main column %s would read as %v (%T), not the stored %v (%T)", binding.ColumnName, got, got, want, want)
	}
	return image, nil
}

// checkTokenIsImage refuses a value_numeric token that names another
// number than its float64 image (9007199254740993 reads as
// 9007199254740992): every read answers the image, so the column would
// store it, and the stored token would be lost. A token the write path
// stored is the shortest decimal of its image, so only a value written
// around the API fails this.
func checkTokenIsImage(record model.EAVRecord) error {
	if record.ValueNumericRaw == "" || record.ValueNumeric == nil {
		return nil
	}
	token, ok := new(big.Rat).SetString(record.ValueNumericRaw)
	if !ok {
		return nil
	}
	shortest := strconv.FormatFloat(*record.ValueNumeric, 'g', -1, 64)
	image, ok := new(big.Rat).SetString(shortest)
	if !ok || token.Cmp(image) != 0 {
		return fmt.Errorf("value_numeric %s is not the float64 image %s every read answers for it, so storing the image would lose it",
			record.ValueNumericRaw, shortest)
	}
	return nil
}

// MainColumnImage answers the image record holds in binding's column, typed
// by the column: an int16, int32, int64, float64, string or uuid.UUID. It
// answers false when the record holds none.
func MainColumnImage(record *model.PersistentRecord, binding *forma.MainColumnBinding) (any, bool) {
	column := string(binding.ColumnName)
	var image any
	var ok bool
	switch binding.ColumnType() {
	case forma.MainColumnTypeText:
		image, ok = record.TextItems[column]
	case forma.MainColumnTypeSmallint:
		image, ok = record.Int16Items[column]
	case forma.MainColumnTypeInteger:
		image, ok = record.Int32Items[column]
	case forma.MainColumnTypeBigint:
		image, ok = record.Int64Items[column]
	case forma.MainColumnTypeDouble:
		image, ok = record.Float64Items[column]
	case forma.MainColumnTypeUUID:
		image, ok = record.UUIDItems[column]
	}
	return image, ok
}

// WithMainColumnImage answers a record of schemaID's row rowID that holds
// image in binding's column and nothing else, so StoredAttributeValue reads
// a stored image as every read does. A nil image is a NULL column. An image
// whose Go type is not the column's is refused.
func WithMainColumnImage(schemaID int16, rowID uuid.UUID, binding *forma.MainColumnBinding, image any) (*model.PersistentRecord, error) {
	record := emptyPersistentRecord(schemaID, rowID)
	if image == nil {
		return record, nil
	}
	column := string(binding.ColumnName)
	var ok bool
	switch v := image.(type) {
	case string:
		ok = binding.ColumnType() == forma.MainColumnTypeText
		record.TextItems[column] = v
	case int16:
		ok = binding.ColumnType() == forma.MainColumnTypeSmallint
		record.Int16Items[column] = v
	case int32:
		ok = binding.ColumnType() == forma.MainColumnTypeInteger
		record.Int32Items[column] = v
	case int64:
		ok = binding.ColumnType() == forma.MainColumnTypeBigint
		record.Int64Items[column] = v
	case float64:
		ok = binding.ColumnType() == forma.MainColumnTypeDouble
		record.Float64Items[column] = v
	case uuid.UUID:
		ok = binding.ColumnType() == forma.MainColumnTypeUUID
		record.UUIDItems[column] = v
	default:
		ok = false
	}
	if !ok {
		return nil, fmt.Errorf("a %T image does not fit main column %s (%s)", image, binding.ColumnName, binding.ColumnType())
	}
	return record, nil
}

func emptyPersistentRecord(schemaID int16, rowID uuid.UUID) *model.PersistentRecord {
	return &model.PersistentRecord{
		SchemaID:     schemaID,
		RowID:        rowID,
		TextItems:    make(map[string]string),
		Int16Items:   make(map[string]int16),
		Int32Items:   make(map[string]int32),
		Int64Items:   make(map[string]int64),
		UUIDItems:    make(map[string]uuid.UUID),
		Float64Items: make(map[string]float64),
		UpdatedAt:    time.Now().UnixMilli(),
	}
}
