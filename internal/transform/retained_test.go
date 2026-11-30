package transform

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/stretchr/testify/require"
)

// retainedRegistry declares one attribute of each kind the retained-record
// rule tells apart: amount is bound to a main column, made aliases a system
// column, and label is EAV-only.
func retainedRegistry() *stubSchemaRegistry {
	return &stubSchemaRegistry{
		schemaID:   742,
		schemaName: "retained",
		cache: forma.SchemaAttributeCache{
			"amount": {AttributeID: 1, ValueType: forma.ValueTypeBigInt,
				ColumnBinding: &forma.MainColumnBinding{ColumnName: forma.MainColumnBigint01, Encoding: forma.MainColumnEncodingDefault}},
			"label": {AttributeID: 2, ValueType: forma.ValueTypeText},
			"made": {AttributeID: 3, ValueType: forma.ValueTypeBigInt,
				ColumnBinding: &forma.MainColumnBinding{ColumnName: forma.MainColumnCreatedAt, Encoding: forma.MainColumnEncodingDefault}},
		},
	}
}

func retainedNumeric(row uuid.UUID, attrID int16, value float64) model.EAVRecord {
	return model.EAVRecord{SchemaID: 742, RowID: row, AttrID: attrID, ValueNumeric: &value}
}

// TestABoundAttributeReadsItsColumnAlone: a record eav_data kept under a
// bound attribute is ignored when the column holds the record's own image,
// so the column is what every route answers (#742). Before, the record won
// on the OLTP read while the CDC export and the filters read the column.
func TestABoundAttributeReadsItsColumnAlone(t *testing.T) {
	tr := NewPersistentRecordTransformer(retainedRegistry())
	row := uuid.New()
	label := "kept"
	record := &model.PersistentRecord{SchemaID: 742, RowID: row, CreatedAt: 5, UpdatedAt: 5,
		Int64Items: map[string]int64{"bigint_01": 42},
		OtherAttributes: []model.EAVRecord{
			retainedNumeric(row, 1, 42),
			{SchemaID: 742, RowID: row, AttrID: 2, ValueText: &label},
		}}
	doc, err := tr.FromPersistentRecord(context.Background(), record)
	require.NoError(t, err)
	require.EqualValues(t, 42, doc["amount"], "the column's value, which the record mirrors")
	require.Equal(t, "kept", doc["label"], "an EAV-only attribute's record is its value")
}

// TestARetainedRecordThatConflictsWithItsColumnRefusesTheRow: a record whose
// value differs from the column's, or that has no image to compare, is the
// only copy of its value. Answering the column would let an unrelated
// update, which replaces the row's eav_data records, delete it unread, so
// the read and an update's merge base both refuse the row (R1-F4).
func TestARetainedRecordThatConflictsWithItsColumnRefusesTheRow(t *testing.T) {
	tr := NewPersistentRecordTransformer(retainedRegistry()).(*persistentRecordTransformer)
	row := uuid.New()
	element := retainedNumeric(row, 1, 42)
	element.ArrayIndices = "0"
	cases := map[string]struct {
		record model.EAVRecord
		wants  []string
	}{
		"a different value": {retainedNumeric(row, 1, 7), []string{"holds 42 and the record holds 7"}},
		"no image":          {element, []string{"holds 42, and the record has no image to compare", "array element"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			record := &model.PersistentRecord{SchemaID: 742, RowID: row, CreatedAt: 5, UpdatedAt: 5,
				Int64Items: map[string]int64{"bigint_01": 42}, OtherAttributes: []model.EAVRecord{tc.record}}
			for _, hold := range []bool{false, true} {
				_, err := tr.fromPersistentRecord(context.Background(), record, hold)
				require.Error(t, err, "hold=%t", hold)
				for _, want := range append(tc.wants, "attribute amount (id 1)", "main column bigint_01", "--keep-column", "--keep-record", row.String(), "#742") {
					require.Contains(t, err.Error(), want, "hold=%t", hold)
				}
				require.False(t, strings.Contains(err.Error(), "invalid input"), "a read-path consistency error, never a 4xx")
			}
		})
	}
}

// TestARetainedRecordItsColumnDoesNotHoldRefusesTheRow: behind a NULL
// column, or under a system-column alias, the record is the only copy of a
// value no route reads. The read refuses the row rather than answer the
// attribute as absent, and so does an update's merge base, so no update
// deletes the record unread.
func TestARetainedRecordItsColumnDoesNotHoldRefusesTheRow(t *testing.T) {
	tr := NewPersistentRecordTransformer(retainedRegistry()).(*persistentRecordTransformer)
	row := uuid.New()
	cases := map[string]struct {
		record model.EAVRecord
		wants  []string
	}{
		"behind a NULL column":        {retainedNumeric(row, 1, 7), []string{"attribute amount (id 1)", "main column bigint_01", "is NULL", "repair-retained"}},
		"under a system-column alias": {retainedNumeric(row, 3, 7), []string{"attribute made (id 3)", "aliases system column ltbase_created_at", "--discard-aliased"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			record := &model.PersistentRecord{SchemaID: 742, RowID: row, CreatedAt: 5, UpdatedAt: 5, OtherAttributes: []model.EAVRecord{tc.record}}
			for _, hold := range []bool{false, true} {
				_, err := tr.fromPersistentRecord(context.Background(), record, hold)
				require.Error(t, err, "hold=%t", hold)
				for _, want := range append(tc.wants, row.String(), "#742") {
					require.Contains(t, err.Error(), want, "hold=%t", hold)
				}
				require.False(t, strings.Contains(err.Error(), "invalid input"), "a read-path consistency error, never a 4xx")
			}
		})
	}
}

// TestARecordWithNoValueIsNoRetainedCopy: a record with every value column
// NULL decodes to nothing under any type, so it hides nothing and refuses
// nothing.
func TestARecordWithNoValueIsNoRetainedCopy(t *testing.T) {
	tr := NewPersistentRecordTransformer(retainedRegistry())
	row := uuid.New()
	record := &model.PersistentRecord{SchemaID: 742, RowID: row, CreatedAt: 5, UpdatedAt: 5,
		OtherAttributes: []model.EAVRecord{{SchemaID: 742, RowID: row, AttrID: 1}}}
	doc, err := tr.FromPersistentRecord(context.Background(), record)
	require.NoError(t, err)
	require.NotContains(t, doc, "amount")
}
