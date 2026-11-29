package eavpromote

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

func statusTarget() Target {
	return Target{SchemaName: "orders", SchemaID: 100, Meta: forma.AttributeMetadata{AttributeName: "status", AttributeID: 3,
		ValueType: forma.ValueTypeText, ColumnBinding: &forma.MainColumnBinding{ColumnName: forma.MainColumnText02, Encoding: forma.MainColumnEncodingDefault}}}
}

func text(v string) model.EAVRecord { return model.EAVRecord{SchemaID: 100, AttrID: 3, ValueText: &v} }

// TestJudgeNamesHowTheColumnStandsToTheRecord covers every kind.
func TestJudgeNamesHowTheColumnStandsToTheRecord(t *testing.T) {
	element := text("x")
	element.ArrayIndices = "0"
	cases := []struct {
		name string
		row  Row
		want Kind
	}{
		{"neither", Row{}, Mirrored},
		{"the column holds the image", Row{Column: "open", Records: []model.EAVRecord{text("open")}}, Mirrored},
		{"the column is NULL", Row{Records: []model.EAVRecord{text("open")}}, Missing},
		{"the column holds another value", Row{Column: "closed", Records: []model.EAVRecord{text("open")}}, Differs},
		{"the column holds a value with no record", Row{Column: "closed"}, Stray},
		{"two records", Row{Records: []model.EAVRecord{text("a"), text("b")}}, Unconvertible},
		{"an array element", Row{Records: []model.EAVRecord{element}}, Unconvertible},
		{"a numeric record of a text attribute", Row{Records: []model.EAVRecord{{AttrID: 3, ValueNumeric: new(float64), ValueNumericRaw: "0"}}}, Unconvertible},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.row.RowID = uuid.New()
			v := Judge(statusTarget(), tc.row)
			if v.Kind != tc.want {
				t.Fatalf("kind = %s (%s), want %s", v.Kind, v.Reason, tc.want)
			}
			if v.Kind == Unconvertible && v.Reason == "" {
				t.Fatal("an unconvertible row must say why")
			}
			if !strings.Contains(v.Describe(), tc.row.RowID.String()) {
				t.Fatalf("Describe() does not name the row: %s", v.Describe())
			}
		})
	}
}

func entry(id int16, name string, vt forma.ValueType, column forma.MainColumn) schemaledger.Entry {
	e := schemaledger.Entry{AttrID: id, Name: name, ValueType: vt, Column: column}
	if column != "" {
		e.Encoding = forma.MainColumnEncodingDefault
	}
	return e
}

// TestPendingAnswersEachEAVOnlyAttributeThePlanBinds: a promotion is an
// entry the active generation records EAV-only, retired or not, and the
// plan binds to a value column under the same type. A list, a system-column
// alias, an attribute already bound, a retirement and an addition are not.
func TestPendingAnswersEachEAVOnlyAttributeThePlanBinds(t *testing.T) {
	retired := entry(5, "old", forma.ValueTypeInteger, "")
	retired.Retired = true
	active := schemaledger.Generation{SchemaID: 100, Number: 3, Entries: []schemaledger.Entry{
		entry(1, "name", forma.ValueTypeText, forma.MainColumnText01),
		entry(2, "status", forma.ValueTypeText, ""),
		entry(3, "tags", forma.ValueTypeList, ""),
		entry(4, "made", forma.ValueTypeBigInt, ""),
		retired,
		entry(6, "gone", forma.ValueTypeText, ""),
	}}
	gone := entry(6, "gone", forma.ValueTypeText, forma.MainColumnText04)
	gone.Retired = true
	plan := schemaledger.Plan{SchemaName: "orders", SchemaID: 100, From: 3, Entries: []schemaledger.Entry{
		entry(1, "name", forma.ValueTypeText, forma.MainColumnText01),
		entry(2, "status", forma.ValueTypeText, forma.MainColumnText02),
		entry(3, "tags", forma.ValueTypeList, forma.MainColumnText03),
		entry(4, "made", forma.ValueTypeBigInt, forma.MainColumnCreatedAt),
		entry(5, "old", forma.ValueTypeInteger, forma.MainColumnInteger01),
		gone,
		entry(7, "added", forma.ValueTypeText, forma.MainColumnText05),
	}}
	var got []string
	for _, target := range Pending(plan, active) {
		got = append(got, target.String())
		// Only the retired attribute's rows lack it in parquet (R2-F3).
		if target.Republish != (target.Meta.AttributeName == "old") {
			t.Fatalf("%s: Republish = %t", target, target.Republish)
		}
	}
	want := []string{
		"schema orders (id 100) attribute status (id 2) column text_02",
		"schema orders (id 100) attribute old (id 5) column integer_01",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("Pending =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// A retired bound entry is judged too, since a later generation can
	// declare it again (R2-F4), unless another attribute ever held its
	// column.
	gen := schemaledger.Generation{SchemaID: 100, Entries: plan.Entries}
	bound := func(held schemaledger.Holders) string {
		var names []string
		for _, target := range Bound("orders", gen, held) {
			names = append(names, target.Meta.AttributeName)
		}
		return strings.Join(names, ",")
	}
	if got := bound(nil); got != "name,status,old,gone,added" {
		t.Fatalf("Bound = %s", got)
	}
	shared := schemaledger.Holders{forma.MainColumnText04: {{AttrID: 6, Name: "gone", Since: 1}, {AttrID: 9, Name: "later", Since: 2}}}
	if got := bound(shared); got != "name,status,old,added" {
		t.Fatalf("Bound with text_04 shared = %s, want gone left out", got)
	}
}

// TestStatementsRefuseAColumnThatHoldsNoAttributeValue: the column name is
// spliced into SQL, so one entity_main does not have, or a system column,
// is refused before any statement is built.
func TestStatementsRefuseAColumnThatHoldsNoAttributeValue(t *testing.T) {
	tables := Tables{EntityMain: "entity_main", EAV: "eav_data"}
	for _, column := range []forma.MainColumn{"text_02; DROP TABLE x", forma.MainColumnUpdatedAt} {
		target := statusTarget()
		target.Meta.ColumnBinding = &forma.MainColumnBinding{ColumnName: column}
		if _, _, err := BuildRowsQuery(tables, target, nil); err == nil {
			t.Fatalf("column %q must be refused", column)
		}
	}
}

func TestOptionsRefuseABatchOverTheDSQLRowLimit(t *testing.T) {
	for _, batch := range []int{-1, MaxBatchSize + 1} {
		if _, err := (Options{Batch: batch}).batch(); err == nil {
			t.Fatalf("batch %d must be refused", batch)
		}
	}
	if n, err := (Options{}).batch(); err != nil || n != BatchSize {
		t.Fatalf("default batch = %d, %v", n, err)
	}
}

// TestBackfillRefusesToWriteWithoutAFreeze: a backfill that writes holds
// the freeze it runs under on every page (R4-F1), so one given none, or
// half of one, refuses before it reads a row; a dry run writes nothing and
// needs none.
func TestBackfillRefusesToWriteWithoutAFreeze(t *testing.T) {
	tables := Tables{EntityMain: "entity_main", EAV: "eav_data", ChangeLog: "change_log"}
	for _, freeze := range []Freeze{{}, {Registry: "schema_registry"}, {Seq: 1}} {
		_, err := Backfill(t.Context(), nil, tables, statusTarget(), Options{Engine: forma.EnginePostgreSQL, Freeze: freeze})
		if err == nil || !strings.Contains(err.Error(), "only under the schema's write fence") {
			t.Fatalf("a backfill under %+v = %v, want a refusal naming the write fence", freeze, err)
		}
	}
}
