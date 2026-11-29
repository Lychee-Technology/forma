package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemameta"
	"github.com/lychee-technology/forma/internal/transform"
)

// TestCensusScalarShapesAgainstPostgres runs the whole command against a
// real database (#922). Records the writer stores today for a document with
// nested arrays of objects are no finding, however deep their indices: the
// census reads depth against ArrayAncestors, not against a non-empty
// array_indices. The records report-only validation let through before
// #696 (["a"] under a top-level scalar, stored at "0", and an element under
// a scalar inside an array of objects) are verified anomalies, counted and
// named by schema and attribute, with examples that carry no value.
func TestCensusScalarShapesAgainstPostgres(t *testing.T) {
	tg := newInitDBTarget(t)
	writeSchemaConsistencyArtifacts(t, tg.opts.schemaDir, "order", censusOrderSchema, censusOrderAttributes)
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db: %v\n%s", err, out)
	}
	ctx := context.Background()
	registry, err := schemameta.NewFileSchemaRegistryContext(ctx, tg.pool, tg.opts.schemaTable, tg.opts.schemaDir)
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	schemaID, _, err := registry.GetSchemaAttributeCacheByName("order")
	if err != nil {
		t.Fatalf("schema order: %v", err)
	}

	written := uuid.New()
	tg.insertWritten(t, registry, schemaID, written, map[string]any{
		"name": "n", "tags": []any{"x", "y"},
		"items": []any{
			map[string]any{"sku": "a", "parts": []any{map[string]any{"code": "p0"}, map[string]any{"code": "p1"}}},
			map[string]any{"sku": "b", "parts": []any{map[string]any{"code": "p2"}}},
		},
		"addresses": []any{map[string]any{"city": "c"}},
	})
	stray := uuid.New()
	insert := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text) VALUES ($1, $2, $3, $4, $5)", quoteIdentifier(tg.opts.eavTable))
	for _, rec := range []struct {
		attr    int16
		indices string
	}{{1, "0"}, {1, "1"}, {4, "0,0"}} {
		if _, err := tg.pool.Exec(ctx, insert, schemaID, stray, rec.attr, rec.indices, "secret-value"); err != nil {
			t.Fatalf("insert stray record: %v", err)
		}
	}

	var out strings.Builder
	opts := scalarShapeCensusOptions{schemaTable: tg.opts.schemaTable, eavTable: tg.opts.eavTable, schemaDir: tg.opts.schemaDir, examples: 1, target: "test"}
	err = censusScalarShapes(ctx, opts, forma.DatabaseConfig{}, &out)
	var findings *censusFindingsError
	if !errors.As(err, &findings) || findings.anomalies != 3 || findings.unknown != 0 {
		t.Fatalf("want 3 verified anomalies and no unknown record, got %v\n%s", err, out.String())
	}
	got := out.String()
	for _, want := range []string{
		// The written document's six records past depth 0 are all allowed,
		// two indices deep included; its two tags are list elements.
		"11 examined: 6 at a depth their attribute allows, 3 verified anomalous, 0 unknown, 2 under list attributes, 0 outside",
		"Verified anomalies: 3 record(s) under 2 attribute(s)",
		fmt.Sprintf("- schema=order schema_id=%d attribute=items.sku attr_id=4 storage=eav allowed_depth=1 records=1 rows=1 depths=2:1", schemaID),
		fmt.Sprintf("- schema=order schema_id=%d attribute=name attr_id=1 storage=eav allowed_depth=0 records=2 rows=1 depths=1:2", schemaID),
		fmt.Sprintf(`    example: row_id=%s array_indices="0" value_in=value_text`, stray),
		"not counted as anomalies): none",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report missing %q\n%s", want, got)
		}
	}
	if strings.Contains(got, "secret-value") || strings.Contains(got, written.String()) {
		t.Errorf("the report must hold no value and no record the writer stores today:\n%s", got)
	}
}

// TestCensusScalarShapesRefusesAnOlderDirectory: apply-schema records a
// generation that adds a scalar, an update stores ["a"] under it, and the
// census is pointed at the directory holding the generation before (R2-F1).
// The data plane's gate admits that older declaration, which would leave the
// record outside the census with exit 0; the census refuses instead, naming
// the attribute. On the active directory it reports the record.
func TestCensusScalarShapesRefusesAnOlderDirectory(t *testing.T) {
	tg := newInitDBTarget(t)
	writeSchemaConsistencyArtifacts(t, tg.opts.schemaDir, "order", censusOrderSchema, censusOrderAttributes)
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db: %v\n%s", err, out)
	}
	older := tg.opts.schemaDir
	active := t.TempDir()
	addedSchema := strings.Replace(censusOrderSchema, `"name":{"type":"string"},`, `"name":{"type":"string"},"color":{"type":"string"},`, 1)
	addedAttributes := strings.Replace(censusOrderAttributes, `"name":{"attributeID":1,"valueType":"text"},`,
		`"name":{"attributeID":1,"valueType":"text"},"color":{"attributeID":10,"valueType":"text"},`, 1)
	writeSchemaConsistencyArtifacts(t, active, "order", addedSchema, addedAttributes)
	ctx := context.Background()
	var applied strings.Builder
	if err := applySchemas(ctx, tg.pool, ledgerToolOptions{schemaTable: tg.opts.schemaTable, schemaDir: active, entityMain: tg.opts.entityMain}, &applied); err != nil {
		t.Fatalf("apply-schema: %v\n%s", err, applied.String())
	}
	// The data plane still starts on the older directory.
	registry, err := schemameta.NewFileSchemaRegistryContext(ctx, tg.pool, tg.opts.schemaTable, older)
	if err != nil {
		t.Fatalf("the gate must admit the older declaration: %v", err)
	}
	schemaID, _, err := registry.GetSchemaAttributeCacheByName("order")
	if err != nil {
		t.Fatalf("schema order: %v", err)
	}
	insert := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text) VALUES ($1, $2, 10, '0', 'secret-value')", quoteIdentifier(tg.opts.eavTable))
	if _, err := tg.pool.Exec(ctx, insert, schemaID, uuid.New()); err != nil {
		t.Fatalf("insert stray record: %v", err)
	}

	opts := scalarShapeCensusOptions{schemaTable: tg.opts.schemaTable, eavTable: tg.opts.eavTable, schemaDir: older, target: "test"}
	var out strings.Builder
	err = censusScalarShapes(ctx, opts, forma.DatabaseConfig{}, &out)
	var findings *censusFindingsError
	if err == nil || errors.As(err, &findings) || !strings.Contains(err.Error(), "census not performed") ||
		!strings.Contains(err.Error(), "the directory does not declare as active color (id 10)") {
		t.Fatalf("want the older directory refused naming color, got %v\n%s", err, out.String())
	}
	if out.Len() != 0 {
		t.Errorf("a refused census must print no report, got %q", out.String())
	}

	opts.schemaDir = active
	out.Reset()
	err = censusScalarShapes(ctx, opts, forma.DatabaseConfig{}, &out)
	if !errors.As(err, &findings) || findings.anomalies != 1 || findings.unknown != 0 {
		t.Fatalf("want the record under color reported on the active directory, got %v\n%s", err, out.String())
	}
	if want := "attribute=color attr_id=10 storage=eav allowed_depth=0 records=1 rows=1 depths=1:1"; !strings.Contains(out.String(), want) {
		t.Errorf("report missing %q\n%s", want, out.String())
	}
}

// TestCensusScalarShapesRefusesASchemaRegisteredAfterLoading: the registry
// loads, then init-db registers a new schema and an update stores ["a"] under
// its scalar, all before the census snapshot begins (R3-F1). The census
// classifies only the schemas the registry loaded, so it would count that
// record outside the census and exit 0; it refuses instead, naming the new
// schema. A census that loads the registry again reports the record.
func TestCensusScalarShapesRefusesASchemaRegisteredAfterLoading(t *testing.T) {
	tg := newInitDBTarget(t)
	writeSchemaConsistencyArtifacts(t, tg.opts.schemaDir, "order", censusOrderSchema, censusOrderAttributes)
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db: %v\n%s", err, out)
	}
	ctx := context.Background()
	registry, err := schemameta.NewFileSchemaRegistryContext(ctx, tg.pool, tg.opts.schemaTable, tg.opts.schemaDir)
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}

	writeSchemaConsistencyArtifacts(t, tg.opts.schemaDir, "invoice",
		`{"type":"object","properties":{"number":{"type":"string"}}}`, `{"number":{"attributeID":1,"valueType":"text"}}`)
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db registering invoice: %v\n%s", err, out)
	}
	var invoiceID int16
	if err := tg.pool.QueryRow(ctx, fmt.Sprintf("SELECT schema_id FROM %s WHERE schema_name = 'invoice'", quoteIdentifier(tg.opts.schemaTable))).Scan(&invoiceID); err != nil {
		t.Fatalf("schema invoice: %v", err)
	}
	insert := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text) VALUES ($1, $2, 1, '0', 'secret-value')", quoteIdentifier(tg.opts.eavTable))
	if _, err := tg.pool.Exec(ctx, insert, invoiceID, uuid.New()); err != nil {
		t.Fatalf("insert stray record: %v", err)
	}

	opts := scalarShapeCensusOptions{schemaTable: tg.opts.schemaTable, eavTable: tg.opts.eavTable, schemaDir: tg.opts.schemaDir, target: "test"}
	var out strings.Builder
	err = runScalarShapeCensus(ctx, tg.pool, registry, opts, &out)
	var findings *censusFindingsError
	want := fmt.Sprintf("schema invoice (id %d) is registered, but the registry loaded before the census snapshot does not hold it", invoiceID)
	if err == nil || errors.As(err, &findings) || !strings.Contains(err.Error(), "census not performed: verify the schemas registered on test") ||
		!strings.Contains(err.Error(), want) {
		t.Fatalf("want the census refused naming invoice, got %v\n%s", err, out.String())
	}
	if out.Len() != 0 {
		t.Errorf("a refused census must print no report, got %q", out.String())
	}

	out.Reset()
	err = censusScalarShapes(ctx, opts, forma.DatabaseConfig{}, &out)
	if !errors.As(err, &findings) || findings.anomalies != 1 || findings.unknown != 0 {
		t.Fatalf("want the record under invoice reported once the registry loads it, got %v\n%s", err, out.String())
	}
	if want := fmt.Sprintf("- schema=invoice schema_id=%d attribute=number attr_id=1 storage=eav allowed_depth=0 records=1 rows=1 depths=1:1", invoiceID); !strings.Contains(out.String(), want) {
		t.Errorf("report missing %q\n%s", want, out.String())
	}
}

// insertWritten stores doc's records as the writer derives them.
func (tg *initDBTarget) insertWritten(t *testing.T, registry forma.SchemaRegistry, schemaID int16, rowID uuid.UUID, doc map[string]any) {
	t.Helper()
	ctx := context.Background()
	attrs, err := transform.NewTransformer(registry).ToAttributes(ctx, schemaID, rowID, doc)
	if err != nil {
		t.Fatalf("transform document: %v", err)
	}
	records, err := transform.NewAttributeConverter(registry).ToEAVRecords(attrs, rowID)
	if err != nil {
		t.Fatalf("convert records: %v", err)
	}
	insert := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, array_indices, value_text, value_numeric) VALUES ($1, $2, $3, $4, $5, $6)", quoteIdentifier(tg.opts.eavTable))
	deep := false
	for _, r := range records {
		deep = deep || strings.Count(r.ArrayIndices, ",") > 0
		if _, err := tg.pool.Exec(ctx, insert, r.SchemaID, r.RowID, r.AttrID, r.ArrayIndices, r.ValueText, r.ValueNumeric); err != nil {
			t.Fatalf("insert written record: %v", err)
		}
	}
	if !deep {
		t.Fatalf("the written document must store records two indices deep, got %+v", records)
	}
}

// TestCensusScalarShapesMissingEAVTable: a database that answers but lacks
// the table is not censused, and says so.
func TestCensusScalarShapesMissingEAVTable(t *testing.T) {
	tg := newInitDBTarget(t)
	if err := os.WriteFile(filepath.Join(tg.opts.schemaDir, "note.json"), []byte(`{"type":"object","properties":{"text":{"type":"string"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tg.opts.schemaDir, "note_attributes.json"), []byte(`{"text":{"attributeID":1,"valueType":"text"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db: %v\n%s", err, out)
	}
	opts := scalarShapeCensusOptions{schemaTable: tg.opts.schemaTable, eavTable: tg.opts.eavTable + "_absent", schemaDir: tg.opts.schemaDir, target: "test"}
	var out strings.Builder
	err := censusScalarShapes(context.Background(), opts, forma.DatabaseConfig{}, &out)
	if err == nil || !strings.Contains(err.Error(), "census not performed: read "+opts.eavTable) {
		t.Fatalf("want census not performed, got %v", err)
	}
}
