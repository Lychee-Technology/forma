package transform

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
)

func promotionMeta(vt forma.ValueType, column forma.MainColumn, encoding forma.MainColumnEncoding) forma.AttributeMetadata {
	return forma.AttributeMetadata{AttributeName: "a", AttributeID: 7, ValueType: vt,
		ColumnBinding: &forma.MainColumnBinding{ColumnName: column, Encoding: encoding}}
}

func promoNumeric(v float64, raw string) model.EAVRecord {
	return model.EAVRecord{SchemaID: 9, RowID: uuid.MustParse("00000000-0000-0000-0000-000000000742"), AttrID: 7,
		ValueNumeric: &v, ValueNumericRaw: raw}
}

func promoText(v string) model.EAVRecord {
	return model.EAVRecord{SchemaID: 9, RowID: uuid.MustParse("00000000-0000-0000-0000-000000000742"), AttrID: 7, ValueText: &v}
}

// TestPromotionImageIsTheWritesImageOfTheEAVValue: each value type the
// promotion moves lands as the image the write path stores for it, and the
// column read answers the value the EAV read did (#742).
func TestPromotionImageIsTheWritesImageOfTheEAVValue(t *testing.T) {
	id := uuid.MustParse("6f1c2d4e-1111-4222-8333-944455556666")
	cases := []struct {
		name   string
		meta   forma.AttributeMetadata
		record model.EAVRecord
		want   any
	}{
		{"text", promotionMeta(forma.ValueTypeText, forma.MainColumnText01, ""), promoText("st-0001"), "st-0001"},
		{"smallint in a smallint column", promotionMeta(forma.ValueTypeSmallInt, forma.MainColumnSmallint01, ""), promoNumeric(-7, "-7"), int16(-7)},
		{"smallint in an integer column", promotionMeta(forma.ValueTypeSmallInt, forma.MainColumnInteger01, ""), promoNumeric(300, "300"), int32(300)},
		{"integer", promotionMeta(forma.ValueTypeInteger, forma.MainColumnInteger01, forma.MainColumnEncodingDefault), promoNumeric(40000, "40000"), int32(40000)},
		{"bigint at 2^53", promotionMeta(forma.ValueTypeBigInt, forma.MainColumnBigint01, ""), promoNumeric(9007199254740992, "9007199254740992"), int64(9007199254740992)},
		{"bigint in a double column", promotionMeta(forma.ValueTypeBigInt, forma.MainColumnDouble01, ""), promoNumeric(-12, "-12"), float64(-12)},
		{"numeric", promotionMeta(forma.ValueTypeNumeric, forma.MainColumnDouble01, ""), promoNumeric(1001.5, "1001.50"), 1001.5},
		{"numeric 0.1", promotionMeta(forma.ValueTypeNumeric, forma.MainColumnDouble01, ""), promoNumeric(0.1, "0.1"), 0.1},
		{"bool as smallint", promotionMeta(forma.ValueTypeBool, forma.MainColumnSmallint01, forma.MainColumnEncodingBoolInt), promoNumeric(1, "1"), int16(1)},
		{"bool as text", promotionMeta(forma.ValueTypeBool, forma.MainColumnText01, forma.MainColumnEncodingBoolText), promoNumeric(0, "0"), "0"},
		{"date as unix_ms", promotionMeta(forma.ValueTypeDate, forma.MainColumnBigint01, forma.MainColumnEncodingUnixMs), promoNumeric(1704067200123, "1704067200123"), int64(1704067200123)},
		{"datetime as rfc3339", promotionMeta(forma.ValueTypeDateTime, forma.MainColumnText02, forma.MainColumnEncodingRFC3339), promoNumeric(1704067200123, "1704067200123"), "2024-01-01T00:00:00.123Z"},
		{"uuid", promotionMeta(forma.ValueTypeUUID, forma.MainColumnUUID01, ""), promoText(id.String()), id},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PromotionImage(tc.record, tc.meta)
			if err != nil {
				t.Fatalf("PromotionImage: %v", err)
			}
			if got != tc.want {
				t.Fatalf("image = %v (%T), want %v (%T)", got, got, tc.want, tc.want)
			}
		})
	}
}

// TestPromotionImageRefusesWhatItCannotMoveLosslessly: a value the EAV read
// refuses, one the column cannot hold, an array element and an empty record
// are never converted.
func TestPromotionImageRefusesWhatItCannotMoveLosslessly(t *testing.T) {
	element := promoText("x")
	element.ArrayIndices = "0"
	cases := []struct {
		name   string
		meta   forma.AttributeMetadata
		record model.EAVRecord
		want   string
	}{
		{"an integer with a fraction", promotionMeta(forma.ValueTypeInteger, forma.MainColumnInteger01, ""), promoNumeric(1001.5, "1001.5"), "the EAV read refuses"},
		{"an integer past its width", promotionMeta(forma.ValueTypeInteger, forma.MainColumnInteger01, ""), promoNumeric(4294967296, "4294967296"), "the EAV read refuses"},
		{"a bigint past 2^53", promotionMeta(forma.ValueTypeBigInt, forma.MainColumnBigint01, ""), promoNumeric(9007199254740992, "9007199254740993"), "is not the float64 image"},
		{"a numeric with more digits than its image", promotionMeta(forma.ValueTypeNumeric, forma.MainColumnDouble01, ""), promoNumeric(0.1, "0.10000000000000001"), "is not the float64 image"},
		{"text in value_numeric", promotionMeta(forma.ValueTypeText, forma.MainColumnText01, ""), promoNumeric(3, "3"), "refuses"},
		{"an array element", promotionMeta(forma.ValueTypeText, forma.MainColumnText01, ""), element, "array element"},
		{"an empty record", promotionMeta(forma.ValueTypeText, forma.MainColumnText01, ""), model.EAVRecord{AttrID: 7}, "holds no value"},
		{"a system column alias", promotionMeta(forma.ValueTypeBigInt, forma.MainColumnCreatedAt, ""), promoNumeric(1, "1"), "system column"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PromotionImage(tc.record, tc.meta)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("PromotionImage = %v, %v; want an error containing %q", got, err, tc.want)
			}
		})
	}
}

// TestWithMainColumnImageRoundTripsTheImage: a stored image reads through
// StoredAttributeValue as the column read decodes it, and an image of
// another Go type than the column's is refused.
func TestWithMainColumnImageRoundTripsTheImage(t *testing.T) {
	meta := promotionMeta(forma.ValueTypeInteger, forma.MainColumnInteger01, "")
	record, err := WithMainColumnImage(9, uuid.New(), meta.ColumnBinding, int32(12))
	if err != nil {
		t.Fatalf("WithMainColumnImage: %v", err)
	}
	if image, ok := MainColumnImage(record, meta.ColumnBinding); !ok || image != int32(12) {
		t.Fatalf("MainColumnImage = %v, %t", image, ok)
	}
	if _, err := WithMainColumnImage(9, uuid.New(), meta.ColumnBinding, int64(12)); err == nil {
		t.Fatal("an int64 image must not fit an integer column")
	}
	empty, err := WithMainColumnImage(9, uuid.New(), meta.ColumnBinding, nil)
	if err != nil {
		t.Fatalf("WithMainColumnImage(nil): %v", err)
	}
	if v, err := StoredAttributeValue(empty, meta); err != nil || v != nil {
		t.Fatalf("a NULL column reads %v, %v", v, err)
	}
}

// TestWholeRowReadIgnoresARetainedRecordOfABoundAttribute: the whole-row
// read and the update's merge base read a column-bound attribute from its
// column alone, so an eav_data record under its id (kept from before an
// EAV-to-bound promotion, or written by a process still on the EAV-only
// declaration) answers nothing, whether the column is NULL or holds another
// value (#742). An EAV-only attribute's record still reads.
func TestWholeRowReadIgnoresARetainedRecordOfABoundAttribute(t *testing.T) {
	registry := &stubSchemaRegistry{schemaID: 100, schemaName: "promoted", cache: forma.SchemaAttributeCache{
		"status": {AttributeName: "status", AttributeID: 1, ValueType: forma.ValueTypeText,
			ColumnBinding: &forma.MainColumnBinding{ColumnName: forma.MainColumnText02, Encoding: forma.MainColumnEncodingDefault}},
		"note": {AttributeName: "note", AttributeID: 2, ValueType: forma.ValueTypeText},
	}}
	transformer := NewPersistentRecordTransformer(registry).(*persistentRecordTransformer)
	retained, note := "retained", "kept"
	for _, column := range []string{"", "from the column"} {
		record := &model.PersistentRecord{SchemaID: 100, RowID: uuid.New(), TextItems: map[string]string{},
			OtherAttributes: []model.EAVRecord{
				{SchemaID: 100, AttrID: 1, ValueText: &retained},
				{SchemaID: 100, AttrID: 2, ValueText: &note},
			}}
		if column != "" {
			record.TextItems[string(forma.MainColumnText02)] = column
		}
		doc, err := transformer.fromPersistentRecord(context.Background(), record, false)
		if err != nil {
			t.Fatalf("column %q: %v", column, err)
		}
		status, ok := doc["status"]
		switch {
		case column == "" && ok:
			t.Fatalf("a NULL column read the retained record as %v", status)
		case column != "" && status != column:
			t.Fatalf("status = %v, want the column's %q", status, column)
		case doc["note"] != note:
			t.Fatalf("the EAV-only attribute read %v, want %q", doc["note"], note)
		}
		held, err := transformer.fromPersistentRecord(context.Background(), record, true)
		if err != nil {
			t.Fatalf("merge base, column %q: %v", column, err)
		}
		if _, ok := held["status"]; ok != (column != "") {
			t.Fatalf("merge base with column %q holds status %v", column, held["status"])
		}
	}
}
