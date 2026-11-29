package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemameta"
	"github.com/pashagolub/pgxmock/v4"
)

// censusOrderSchema declares, under schema order (id 100 in directory mode):
// a top-level scalar, a list, an array of objects two levels deep, an
// object-or-array union, a union nested in another, a nullable array of
// objects, and a scalar entry the document declares an array (a pre-#204
// attributes entry).
const censusOrderSchema = `{"type":"object","properties":{
 "name":{"type":"string"},
 "tags":{"type":"array","items":{"type":"string"}},
 "labels":{"type":"array","items":{"type":"string"}},
 "items":{"type":"array","items":{"type":"object","properties":{
   "sku":{"type":"string"},
   "parts":{"type":"array","items":{"type":"object","properties":{"code":{"type":"string"}}}}}}},
 "variants":{"type":["object","array"],"items":{"type":"object","properties":{"code":{"type":"string"}}}},
 "groups":{"type":["object","array"],"items":{"type":"object","properties":{
   "members":{"type":["object","array"],"items":{"type":"object","properties":{"id":{"type":"string"}}}}}}},
 "addresses":{"type":["array","null"],"items":{"type":"object","properties":{"city":{"type":"string"}}}}}}`

const censusOrderAttributes = `{
 "name":{"attributeID":1,"valueType":"text"},
 "tags":{"attributeID":2,"valueType":"list","items_type":"text"},
 "labels":{"attributeID":3,"valueType":"text"},
 "items.sku":{"attributeID":4,"valueType":"text"},
 "items.parts.code":{"attributeID":5,"valueType":"text"},
 "variants.code":{"attributeID":6,"valueType":"text"},
 "addresses.city":{"attributeID":7,"valueType":"text"},
 "gone":{"attributeID":8,"valueType":"text","retired":true},
 "groups.members.id":{"attributeID":9,"valueType":"text"}}`

// censusVisitSchema (id 101) puts contact behind another file's $ref, so the
// registry derives no ancestry for the schema (#705).
const censusVisitSchema = `{"type":"object","properties":{
 "note":{"type":"string"},
 "contact":{"$ref":"contact.json"}}}`

const censusVisitAttributes = `{
 "note":{"attributeID":1,"valueType":"text"},
 "contact.name":{"attributeID":2,"valueType":"text"}}`

func censusRegistry(t *testing.T) forma.SchemaRegistry {
	t.Helper()
	dir := t.TempDir()
	writeSchemaConsistencyArtifacts(t, dir, "order", censusOrderSchema, censusOrderAttributes)
	writeSchemaConsistencyArtifacts(t, dir, "visit", censusVisitSchema, censusVisitAttributes)
	registry, err := schemameta.NewFileSchemaRegistryFromDirectory(dir)
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	return censusHashedRegistry{SchemaRegistry: registry, hashes: map[int16]string{100: censusOrderHash, 101: censusVisitHash}}
}

// TestClassifyCensusAttributes pins the depth each scalar's metadata allows
// and what the census cannot know: a dotted attribute of an underived
// schema, and the allowed depth under an ancestor that may be an object.
func TestClassifyCensusAttributes(t *testing.T) {
	index, err := classifyCensusAttributes(censusRegistry(t))
	if err != nil {
		t.Fatalf("classify: %v", err)
	}
	tests := []struct {
		schemaID      int16
		attrID        int16
		allowed       int
		unions        []string
		documentArray bool
	}{
		{100, 1, 0, nil, false},                                  // name
		{100, 3, 0, nil, true},                                   // labels: the document says array
		{100, 4, 1, nil, false},                                  // items.sku
		{100, 5, 2, nil, false},                                  // items.parts.code
		{100, 6, 1, []string{"variants"}, false},                 // variants.code under a union
		{100, 7, 1, nil, false},                                  // addresses.city: ["array","null"] has no object branch
		{100, 9, 2, []string{"groups", "groups.members"}, false}, // groups.members.id under two unions
		{101, 1, 0, nil, false},                                  // note: top-level, though visit is underived
		{101, 2, -1, nil, false},                                 // contact.name: unknown
	}
	for _, tt := range tests {
		attr, ok := index.scalars[tt.schemaID][tt.attrID]
		if !ok {
			t.Fatalf("schema %d attr %d not classified", tt.schemaID, tt.attrID)
		}
		if attr.allowed != tt.allowed || !slices.Equal(attr.unionAncestors, tt.unions) || attr.documentArray != tt.documentArray {
			t.Errorf("%s.%s: allowed=%d unions=%q documentArray=%v, want %d %q %v",
				attr.schema, attr.name, attr.allowed, attr.unionAncestors, attr.documentArray, tt.allowed, tt.unions, tt.documentArray)
		}
	}
	if _, ok := index.lists[100][2]; !ok {
		t.Errorf("tags must be indexed as a list attribute")
	}
	if _, ok := index.scalars[100][8]; ok {
		t.Errorf("a retired attribute must stay outside the census")
	}
	if strings.Join(index.underived, ",") != "visit" {
		t.Errorf("underived schemas = %v, want [visit]", index.underived)
	}
	if reason := index.scalars[101][2].reason(); !strings.Contains(reason, "does not resolve contact.name") {
		t.Errorf("unknown reason must name the unresolved attribute, got %q", reason)
	}
	underived, union := index.unresolvedCounts()
	if index.scalarCount != 9 || len(index.unresolved) != 3 || underived != 1 || union != 2 || index.listCount != 1 {
		t.Errorf("counts scalar=%d unresolved=%d (underived=%d union=%d) list=%d, want 9 3 (1 2) 1",
			index.scalarCount, len(index.unresolved), underived, union, index.listCount)
	}
	var unresolved []string
	for _, attr := range index.unresolved {
		unresolved = append(unresolved, attr.schema+"."+attr.name)
	}
	if want := "order.groups.members.id,order.variants.code,visit.contact.name"; strings.Join(unresolved, ",") != want {
		t.Errorf("unresolved attributes = %v, want %s", unresolved, want)
	}
}

// TestCensusReportCountsUnionAncestryAsUnresolved: in a schema whose only
// unresolved ancestry is a union (R2-F2), the summary counts the attribute
// under the union as unresolved, as the list below it names it, not as one
// with every depth known.
func TestCensusReportCountsUnionAncestryAsUnresolved(t *testing.T) {
	dir := t.TempDir()
	writeSchemaConsistencyArtifacts(t, dir, "kit",
		`{"type":"object","properties":{"name":{"type":"string"},"variants":{"type":["object","array"],"items":{"type":"object","properties":{"code":{"type":"string"}}}}}}`,
		`{"name":{"attributeID":1,"valueType":"text"},"variants.code":{"attributeID":2,"valueType":"text"}}`)
	registry, err := schemameta.NewFileSchemaRegistryFromDirectory(dir)
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	index, err := classifyCensusAttributes(registry)
	if err != nil {
		t.Fatalf("classify: %v", err)
	}
	var out strings.Builder
	printCensusReport(&out, censusOpts(), index, censusResult{})
	for _, want := range []string{
		"Schemas: 1 (array ancestry derived for 1)",
		"Attributes: 2 scalar (1 with every index depth known, 1 unresolved: 0 with underived ancestry, 1 under a union ancestor)",
		"Attributes whose ancestry the metadata cannot resolve (listed whether or not they hold records): 1",
		"attribute=variants.code attr_id=2 storage=eav allowed_depth=1 unknown_depths=1",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("report missing %q\n%s", want, out.String())
		}
	}
}

func TestCensusAttrClassify(t *testing.T) {
	plain := censusAttr{allowed: 1}
	union := censusAttr{allowed: 1, unionAncestors: []string{"variants"}}
	// Two unions: a legitimate record holds 0, 1 or 2 indices, so an
	// element under the scalar may sit at 1 or 2 as well.
	twoUnions := censusAttr{allowed: 2, unionAncestors: []string{"groups", "groups.members"}}
	// A plain array over a union: legitimate at 1 or 2.
	plainOverUnion := censusAttr{allowed: 2, unionAncestors: []string{"items.options"}}
	unknown := censusAttr{allowed: -1}
	tests := []struct {
		name  string
		attr  censusAttr
		depth int
		want  censusVerdict
	}{
		{"within the ancestry", plain, 1, verdictAllowed},
		{"one index past it", plain, 2, verdictAnomaly},
		{"fewer indices than ancestors is not this census'", censusAttr{allowed: 2}, 1, verdictAllowed},
		{"union at the allowed depth", union, 1, verdictUnknown},
		{"union past it", union, 2, verdictAnomaly},
		{"two unions, both in their object branch", twoUnions, 1, verdictUnknown},
		{"two unions at the allowed depth", twoUnions, 2, verdictUnknown},
		{"two unions past it", twoUnions, 3, verdictAnomaly},
		{"plain over a union below its range", plainOverUnion, 1, verdictAllowed},
		{"plain over a union at the allowed depth", plainOverUnion, 2, verdictUnknown},
		{"plain over a union past it", plainOverUnion, 3, verdictAnomaly},
		{"underived ancestry", unknown, 1, verdictUnknown},
		{"top-level scalar element", censusAttr{allowed: 0}, 1, verdictAnomaly},
	}
	for _, tt := range tests {
		if got := tt.attr.classify(tt.depth); got != tt.want {
			t.Errorf("%s: classify(%d) = %d, want %d", tt.name, tt.depth, got, tt.want)
		}
	}
	for attr, want := range map[*censusAttr]string{&union: "1", &twoUnions: "1-2", &plainOverUnion: "2", &unknown: "all"} {
		if got := attr.unknownDepths(); got != want {
			t.Errorf("unknownDepths(%+v) = %q, want %q", *attr, got, want)
		}
	}
}

var censusTxOptions = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

func censusDepthRows() *pgxmock.Rows {
	return pgxmock.NewRows([]string{"schema_id", "attr_id", "depth", "record_count"})
}

func expectCensusFinding(mock pgxmock.PgxPoolIface, schemaID, attrID int16, depths []int32, rows int64, examples ...censusExample) {
	mock.ExpectQuery(`SELECT COUNT\(DISTINCT e\.row_id\) FROM "eav_dev" AS e WHERE e\.schema_id = \$1`).
		WithArgs(schemaID, attrID, depths).
		WillReturnRows(pgxmock.NewRows([]string{"count"}).AddRow(rows))
	out := pgxmock.NewRows([]string{"row_id", "array_indices", "column"})
	for _, ex := range examples {
		out.AddRow(ex.rowID, ex.arrayIndices, ex.column)
	}
	mock.ExpectQuery(`SELECT e\.row_id, e\.array_indices`).
		WithArgs(schemaID, attrID, depths, 2).
		WillReturnRows(out)
}

func censusOpts() scalarShapeCensusOptions {
	return scalarShapeCensusOptions{schemaTable: "schema_registry", eavTable: "eav_dev", schemaDir: "schemas", examples: 2, target: "localhost:5432/forma"}
}

// TestRunScalarShapeCensusReportsAnomaliesAndUnknowns drives the census
// over one depth histogram holding every kind of group: allowed nested
// records, elements under scalars (verified), records the metadata cannot
// place (unknown), list elements and records outside the census. Only the
// verified and unknown groups are read further, in one read-only
// transaction, and the run exits 2.
func TestRunScalarShapeCensusReportsAnomaliesAndUnknowns(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatalf("mock pool: %v", err)
	}
	defer mock.Close()
	row := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.ExpectBeginTx(censusTxOptions)
	expectCensusActiveDeclarations(mock)
	mock.ExpectQuery(`SELECT e\.schema_id, e\.attr_id, \(length\(e\.array_indices\) - length\(replace\(e\.array_indices, ',', ''\)\) \+ 1\) AS depth, COUNT\(\*\) AS record_count FROM "eav_dev" AS e WHERE e\.array_indices <> ''`).
		WillReturnRows(censusDepthRows().
			AddRow(int16(100), int16(1), int32(1), int64(3)).  // name: ["a"] stored at "0"
			AddRow(int16(100), int16(1), int32(2), int64(1)).  // name: [["a"]]
			AddRow(int16(100), int16(2), int32(1), int64(40)). // tags: list elements
			AddRow(int16(100), int16(4), int32(1), int64(50)). // items.sku: allowed
			AddRow(int16(100), int16(5), int32(2), int64(20)). // items.parts.code: allowed
			AddRow(int16(100), int16(5), int32(3), int64(2)).  // items.parts.code: element
			AddRow(int16(100), int16(6), int32(1), int64(4)).  // variants.code: union, unknown
			AddRow(int16(100), int16(8), int32(1), int64(6)).  // retired
			AddRow(int16(100), int16(9), int32(1), int64(2)).  // groups.members.id: both unions objects, unknown
			AddRow(int16(100), int16(9), int32(2), int64(3)).  // groups.members.id: unknown
			AddRow(int16(100), int16(9), int32(3), int64(1)).  // groups.members.id: past both arrays
			AddRow(int16(101), int16(2), int32(1), int64(5)).  // contact.name: underived
			AddRow(int16(300), int16(1), int32(1), int64(7)))  // unregistered schema
	// Findings are read in schema, then attribute name, then verdict order.
	expectCensusFinding(mock, 100, 9, []int32{3}, 1)
	expectCensusFinding(mock, 100, 9, []int32{1, 2}, 2)
	expectCensusFinding(mock, 100, 5, []int32{3}, 1, censusExample{row, "0,1,0", "value_text"})
	expectCensusFinding(mock, 100, 1, []int32{1, 2}, 2, censusExample{row, "0", "value_text"}, censusExample{row, "0,0", "value_text"})
	expectCensusFinding(mock, 100, 6, []int32{1}, 4)
	expectCensusFinding(mock, 101, 2, []int32{1}, 3)
	mock.ExpectRollback()

	var out strings.Builder
	err = runScalarShapeCensus(context.Background(), mock, censusRegistry(t), censusOpts(), &out)
	var findings *censusFindingsError
	if !errors.As(err, &findings) || findings.ExitCode() != 2 || findings.anomalies != 7 || findings.unknown != 14 {
		t.Fatalf("want a findings error with 7 anomalies and 14 unknown records, got %v", err)
	}
	got := out.String()
	for _, want := range []string{
		"Scope: database localhost:5432/forma, EAV table eav_dev, schema registry table schema_registry, schema directory schemas",
		"Schemas: 2 (array ancestry derived for 1; not derived for 1: visit)",
		"Attributes: 9 scalar (6 with every index depth known, 3 unresolved: 1 with underived ancestry, 2 under a union ancestor); 1 list attribute(s) not censused",
		"Attributes whose ancestry the metadata cannot resolve (listed whether or not they hold records): 3",
		"- schema=order schema_id=100 attribute=groups.members.id attr_id=9 storage=eav allowed_depth=2 unknown_depths=1-2",
		"144 examined: 70 at a depth their attribute allows, 7 verified anomalous, 14 unknown, 40 under list attributes, 13 outside the census",
		"Verified anomalies: 7 record(s) under 3 attribute(s)",
		"- schema=order schema_id=100 attribute=groups.members.id attr_id=9 storage=eav allowed_depth=2 records=1 rows=1 depths=3:1",
		"- schema=order schema_id=100 attribute=items.parts.code attr_id=5 storage=eav allowed_depth=2 records=2 rows=1 depths=3:2",
		"- schema=order schema_id=100 attribute=name attr_id=1 storage=eav allowed_depth=0 records=4 rows=2 depths=1:3,2:1",
		`    example: row_id=00000000-0000-0000-0000-000000000001 array_indices="0,0" value_in=value_text`,
		"Unknown (the metadata cannot resolve the attribute's ancestry; not counted as anomalies): 14 record(s) under 3 attribute(s)",
		"- schema=order schema_id=100 attribute=groups.members.id attr_id=9 storage=eav allowed_depth=2 records=5 rows=2 depths=1:2,2:3",
		"    reason: ancestor(s) groups, groups.members: an array of objects whose declared type is not plain \"array\" (a union, #923) stores one index fewer in its object branch, so a record at depth 1-2 may be",
		"- schema=order schema_id=100 attribute=variants.code attr_id=6 storage=eav allowed_depth=1 records=4 rows=4 depths=1:4",
		"    reason: ancestor(s) variants: an array of objects whose declared type is not plain \"array\"",
		"- schema=visit schema_id=101 attribute=contact.name attr_id=2 storage=eav allowed_depth=unknown records=5 rows=3 depths=1:5",
		"    reason: the registry did not derive schema visit's array ancestry: its document does not resolve contact.name",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report missing %q\n%s", want, got)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestRunScalarShapeCensusCleanRunExitsZero: records at the depths their
// ancestry allows are no finding, and the report still states its scope and
// names every attribute whose ancestry is unresolved, though none of them
// holds a record.
func TestRunScalarShapeCensusCleanRunExitsZero(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatalf("mock pool: %v", err)
	}
	defer mock.Close()
	mock.ExpectBeginTx(censusTxOptions)
	expectCensusActiveDeclarations(mock)
	mock.ExpectQuery(`AS depth, COUNT\(\*\) AS record_count FROM "eav_dev"`).
		WillReturnRows(censusDepthRows().AddRow(int16(100), int16(4), int32(1), int64(5)))
	mock.ExpectRollback()

	var out strings.Builder
	if err := runScalarShapeCensus(context.Background(), mock, censusRegistry(t), censusOpts(), &out); err != nil {
		t.Fatalf("clean census: %v", err)
	}
	for _, want := range []string{
		"Attributes whose ancestry the metadata cannot resolve (listed whether or not they hold records): 3",
		"- schema=order schema_id=100 attribute=groups.members.id attr_id=9 storage=eav allowed_depth=2 unknown_depths=1-2",
		"- schema=order schema_id=100 attribute=variants.code attr_id=6 storage=eav allowed_depth=1 unknown_depths=1",
		"- schema=visit schema_id=101 attribute=contact.name attr_id=2 storage=eav allowed_depth=unknown unknown_depths=all",
		"    reason: the registry did not derive schema visit's array ancestry: its document does not resolve contact.name",
		"5 examined: 5 at a depth their attribute allows", "Verified anomalies: none", "not counted as anomalies): none",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("report missing %q\n%s", want, out.String())
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestRunScalarShapeCensusFailureIsNotZero: a census that cannot read the
// table reports that it did not run, never an empty result.
func TestRunScalarShapeCensusFailureIsNotZero(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatalf("mock pool: %v", err)
	}
	defer mock.Close()
	mock.ExpectBeginTx(censusTxOptions)
	expectCensusActiveDeclarations(mock)
	mock.ExpectQuery(`AS depth`).WillReturnError(errors.New(`relation "eav_dev" does not exist`))
	mock.ExpectRollback()

	var out strings.Builder
	err = runScalarShapeCensus(context.Background(), mock, censusRegistry(t), censusOpts(), &out)
	if err == nil || !strings.Contains(err.Error(), "census not performed: read eav_dev on localhost:5432/forma") {
		t.Fatalf("want a census-not-performed error, got %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("a failed census must print no report, got %q", out.String())
	}
}

// TestRunCensusScalarShapesUnreachableDatabase: an environment the census
// cannot reach is named as not censused, with a non-zero exit.
func TestRunCensusScalarShapesUnreachableDatabase(t *testing.T) {
	stubToolPostgresPool(t, errors.New("failed to ping database: connection refused"))
	var out strings.Builder
	err := runCensusScalarShapesOut(context.Background(), []string{"-schema-dir", t.TempDir(), "-db-host", "db.example", "-db-port", "6543", "-db-name", "prod"}, &out)
	if err == nil || !strings.Contains(err.Error(), "census not performed: connect to db.example:6543/prod: failed to ping database") {
		t.Fatalf("want a census-not-performed error naming the target, got %v", err)
	}
}

func TestRunCensusScalarShapesFlagErrors(t *testing.T) {
	var out strings.Builder
	if err := runCensusScalarShapesOut(context.Background(), nil, &out); err == nil || err.Error() != "--schema-dir is required" {
		t.Fatalf("want --schema-dir required, got %v", err)
	}
	if err := runCensusScalarShapesOut(context.Background(), []string{"-schema-dir", "x", "-examples", "-1"}, &out); err == nil || !strings.Contains(err.Error(), "--examples must not be negative") {
		t.Fatalf("want negative --examples refused, got %v", err)
	}
}
