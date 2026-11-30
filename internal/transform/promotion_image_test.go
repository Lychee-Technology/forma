package transform

import (
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/stretchr/testify/require"
)

func promoted(valueType forma.ValueType, column forma.MainColumn, encoding forma.MainColumnEncoding) forma.AttributeMetadata {
	return forma.AttributeMetadata{AttributeName: "a", AttributeID: 1, ValueType: valueType,
		ColumnBinding: &forma.MainColumnBinding{ColumnName: column, Encoding: encoding}}
}

// eavNumeric is a record as the whole-row read loads it: the float64 image
// and the exact token PostgreSQL sent.
func eavNumeric(value float64, token string) model.EAVRecord {
	return model.EAVRecord{SchemaID: 9, RowID: uuid.Nil, AttrID: 1, ValueNumeric: &value, ValueNumericRaw: token}
}

func eavText(value string) model.EAVRecord {
	return model.EAVRecord{SchemaID: 9, RowID: uuid.Nil, AttrID: 1, ValueText: &value}
}

// TestPromotionImageIsWhatAWriteOfTheValueStores pins the column image of
// an eav_data record for every type and encoding a binding allows: the image
// the write funnel stores, in the column's own Go type, which the bound read
// then decodes to the value the EAV-only read answered.
func TestPromotionImageIsWhatAWriteOfTheValueStores(t *testing.T) {
	const def = forma.MainColumnEncodingDefault
	id := uuid.MustParse("0b5f2e84-0000-4000-8000-000000000742")
	cases := []struct {
		name   string
		meta   forma.AttributeMetadata
		record model.EAVRecord
		want   any
	}{
		{"text", promoted(forma.ValueTypeText, "text_01", def), eavText("abc"), "abc"},
		{"uuid", promoted(forma.ValueTypeUUID, "uuid_01", def), eavText(id.String()), id},
		{"smallint", promoted(forma.ValueTypeSmallInt, "smallint_01", def), eavNumeric(7, "7"), int16(7)},
		{"integer", promoted(forma.ValueTypeInteger, "integer_01", def), eavNumeric(-7, "-7"), int32(-7)},
		{"integer in a wider column", promoted(forma.ValueTypeInteger, "bigint_01", def), eavNumeric(7, "7.000"), int64(7)},
		{"bigint", promoted(forma.ValueTypeBigInt, "bigint_01", def), eavNumeric(1<<53, "9007199254740992"), int64(1 << 53)},
		{"bigint in a double column", promoted(forma.ValueTypeBigInt, "double_01", def), eavNumeric(-12, "-12"), float64(-12)},
		{"numeric", promoted(forma.ValueTypeNumeric, "double_01", def), eavNumeric(1.5, "1.5"), 1.5},
		{"bool as smallint", promoted(forma.ValueTypeBool, "smallint_01", forma.MainColumnEncodingBoolInt), eavNumeric(1, "1"), int16(1)},
		{"bool as text", promoted(forma.ValueTypeBool, "text_01", forma.MainColumnEncodingBoolText), eavNumeric(0, "0"), "0"},
		{"datetime as unix_ms", promoted(forma.ValueTypeDateTime, "bigint_01", forma.MainColumnEncodingUnixMs),
			eavNumeric(1704067200123, "1704067200123"), int64(1704067200123)},
		{"datetime as rfc3339", promoted(forma.ValueTypeDateTime, "text_01", forma.MainColumnEncodingRFC3339),
			eavNumeric(1704067200123, "1704067200123"), "2024-01-01T00:00:00.123Z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			image, err := PromotionImage(tc.record, tc.meta)
			require.NoError(t, err)
			require.Equal(t, tc.want, image)

			// The image is what ColumnValue answers for a row that holds it.
			row := &model.PersistentRecord{SchemaID: 9, TextItems: map[string]string{}, Int16Items: map[string]int16{},
				Int32Items: map[string]int32{}, Int64Items: map[string]int64{}, Float64Items: map[string]float64{}, UUIDItems: map[string]uuid.UUID{}}
			_, held := ColumnValue(row, tc.meta.ColumnBinding)
			require.False(t, held, "an empty row holds nothing in the column")
		})
	}
}

// TestPromotionImageRefusesWhatNoColumnValueStandsFor: a record the
// EAV-only read refuses, one the column cannot hold, and one that is no
// single value have no image, so the promotion that needs it is refused
// rather than recorded over a converted value.
func TestPromotionImageRefusesWhatNoColumnValueStandsFor(t *testing.T) {
	const def = forma.MainColumnEncodingDefault
	element := eavNumeric(7, "7")
	element.ArrayIndices = "0"
	cases := []struct {
		name   string
		meta   forma.AttributeMetadata
		record model.EAVRecord
		want   string
	}{
		{"a fraction under integer", promoted(forma.ValueTypeInteger, "integer_01", def), eavNumeric(1.5, "1.5"), "the EAV-only read refuses the record"},
		{"past the declared range", promoted(forma.ValueTypeSmallInt, "smallint_01", def), eavNumeric(40000, "40000"), "the EAV-only read refuses the record"},
		{"a fraction under bigint", promoted(forma.ValueTypeBigInt, "bigint_01", def), eavNumeric(2.5, "2.5"), "the EAV-only read refuses the record"},
		{"an array element", promoted(forma.ValueTypeInteger, "integer_01", def), element, "array element"},
		{"no value", promoted(forma.ValueTypeText, "text_01", def), model.EAVRecord{AttrID: 1}, "holds no value"},
		{"a system column", promoted(forma.ValueTypeBigInt, forma.MainColumnCreatedAt, def), eavNumeric(7, "7"), "system column"},
		{"no binding", forma.AttributeMetadata{AttributeID: 1, ValueType: forma.ValueTypeText}, eavText("abc"), "not bound"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			image, err := PromotionImage(tc.record, tc.meta)
			require.Error(t, err)
			require.Nil(t, image)
			require.Contains(t, err.Error(), tc.want)
		})
	}
}
