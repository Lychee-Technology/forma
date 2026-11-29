package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/federated"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/widthaudit"
)

// forgetLedger puts the target back in the state of a deployment upgraded to
// the ledger: its schemas are registered, the ledger exists, and no schema
// has a generation.
func (lt *ledgerTarget) forgetLedger(t *testing.T) {
	t.Helper()
	tables := schemaledger.TablesFor(lt.opts.schemaTable)
	for _, stmt := range []string{
		"DELETE FROM " + tables.Attribute,
		"DELETE FROM " + tables.Generation,
		"DELETE FROM " + promotionstate.Table(lt.opts.schemaTable),
		fmt.Sprintf("UPDATE %s SET %s = NULL", tables.Registry, schemaledger.PointerColumn),
	} {
		if _, err := lt.pool.Exec(context.Background(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
}

func (lt *ledgerTarget) baseline(t *testing.T, parquet *parquetTier) (string, error) {
	t.Helper()
	var out bytes.Buffer
	opts := baselineOptions{
		ledgerToolOptions: ledgerToolOptions{schemaTable: lt.opts.schemaTable, schemaDir: lt.opts.schemaDir},
		tables:            widthaudit.Tables{EAV: lt.opts.eavTable, EntityMain: lt.opts.entityMain, ChangeLog: lt.opts.changeLog},
		parquet:           parquet,
	}
	err := baselineSchemas(context.Background(), lt.pool, opts, &out)
	return out.String(), err
}

// staticObjects is a parquet tier's object set that nothing changes.
func staticObjects(paths ...string) func(context.Context, int16) ([]string, error) {
	return func(context.Context, int16) ([]string, error) { return paths, nil }
}

func (lt *ledgerTarget) pointer(t *testing.T, schemaID int16) (int64, bool) {
	t.Helper()
	n, ok, err := schemaledger.ReadPointer(context.Background(), lt.pool, lt.opts.schemaTable, schemaID)
	if err != nil {
		t.Fatalf("read pointer: %v", err)
	}
	return n, ok
}

const eavIntegerAttrs = `{"qty":{"attributeID":1,"valueType":"integer"}}`

func TestBaselineSchemaSeedsACleanSchema(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": eavIntegerAttrs})
	lt.forgetLedger(t)
	insert := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, value_numeric) VALUES (100, gen_random_uuid(), 1, 1001)", quoteIdentifier(lt.opts.eavTable))
	if _, err := lt.pool.Exec(context.Background(), insert); err != nil {
		t.Fatalf("seed a row: %v", err)
	}

	out, err := lt.baseline(t, nil)
	if err != nil || !strings.Contains(out, "Recorded generation 1 of schema orders") {
		t.Fatalf("baseline = %v\n%s", err, out)
	}
	if n, ok := lt.pointer(t, 100); !ok || n != 1 {
		t.Fatalf("pointer = %d (%t), want generation 1", n, ok)
	}
	if s := lt.state(t); s.VerifiedGeneration != 1 {
		t.Fatalf("a clean schema must be recorded verified (#742): %+v", s)
	}
	out, err = lt.baseline(t, nil)
	if err != nil || !strings.Contains(out, "nothing to baseline") {
		t.Fatalf("a second baseline must leave the active generation alone: %v\n%s", err, out)
	}
}

func TestBaselineSchemaRefusesAPostgresValueOutsideTheDeclaration(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": eavIntegerAttrs})
	lt.forgetLedger(t)
	insert := fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, value_numeric) VALUES (100, gen_random_uuid(), 1, 1001.5)", quoteIdentifier(lt.opts.eavTable))
	if _, err := lt.pool.Exec(context.Background(), insert); err != nil {
		t.Fatalf("seed a row: %v", err)
	}
	out, err := lt.baseline(t, nil)
	if err == nil || !strings.Contains(out, "attribute qty (id 1) declared integer") || !strings.Contains(out, "1001.5") {
		t.Fatalf("baseline = %v, want the 1001.5 row refused\n%s", err, out)
	}
	if _, ok := lt.pointer(t, 100); ok {
		t.Fatal("a refused baseline recorded a generation")
	}
}

// TestBaselineSchemaRefusesANonFiniteNumericInPostgres: numeric storage
// admits only finite float64 values, and the integer-width census has no
// numeric target, so each storage shape a numeric can hold NaN, an infinity
// or a magnitude past float64 in is audited on its own.
func TestBaselineSchemaRefusesANonFiniteNumericInPostgres(t *testing.T) {
	const eavNumeric = `{"price":{"attributeID":1,"valueType":"numeric"}}`
	eav := func(value string) string {
		return fmt.Sprintf("INSERT INTO %%[1]s (schema_id, row_id, attr_id, value_numeric) VALUES (100, gen_random_uuid(), 1, %s)", value)
	}
	cases := []struct {
		name, attrs, insert, stored, where string
	}{
		{"EAV NaN", eavNumeric, eav("'NaN'"), "holds NaN", "in eav_data"},
		{"EAV infinity", eavNumeric, eav("'-Infinity'"), "holds -Infinity", "in eav_data"},
		{"EAV magnitude past float64", eavNumeric, eav("1e400"), "holds 1" + strings.Repeat("0", 400), "in eav_data"},
		{"list element infinity", `{"price":{"attributeID":1,"valueType":"list","items_type":"numeric"}}`,
			"INSERT INTO %[1]s (schema_id, row_id, attr_id, array_indices, value_numeric) VALUES (100, gen_random_uuid(), 1, '0', 'Infinity')",
			"holds Infinity", "in eav_data element 0"},
		{"double column NaN", "{" + boundAttr("price", 1, "numeric", "double_01") + "}",
			"INSERT INTO %[2]s (ltbase_schema_id, ltbase_row_id, ltbase_created_at, ltbase_updated_at, double_01) VALUES (100, gen_random_uuid(), 1, 1, 'NaN')",
			"holds NaN", "in column double_01"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lt := newLedgerTarget(t, map[string]string{"orders": tc.attrs})
			lt.forgetLedger(t)
			insert := fmt.Sprintf(tc.insert, quoteIdentifier(lt.opts.eavTable), quoteIdentifier(lt.opts.entityMain))
			if _, err := lt.pool.Exec(context.Background(), insert); err != nil {
				t.Fatalf("seed a row: %v", err)
			}
			out, err := lt.baseline(t, nil)
			if err == nil || !strings.Contains(out, "attribute price (id 1) declared numeric") ||
				!strings.Contains(out, tc.stored+" "+tc.where) {
				t.Fatalf("baseline = %v, want the row refused (%s %s)\n%s", err, tc.stored, tc.where, out)
			}
			if _, ok := lt.pointer(t, 100); ok {
				t.Fatal("a refused baseline recorded a generation")
			}
		})
	}
}

// TestBaselineSchemaAdmitsFiniteNumericEdges: the largest finite magnitudes
// are inside numeric's domain on both storage shapes.
func TestBaselineSchemaAdmitsFiniteNumericEdges(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": `{"price":{"attributeID":1,"valueType":"numeric"},` +
		boundAttr("cost", 2, "numeric", "double_01") + "}"})
	lt.forgetLedger(t)
	for _, stmt := range []string{
		fmt.Sprintf("INSERT INTO %s (schema_id, row_id, attr_id, value_numeric) VALUES (100, gen_random_uuid(), 1, -1.7976931348623157e308)",
			quoteIdentifier(lt.opts.eavTable)),
		fmt.Sprintf("INSERT INTO %s (ltbase_schema_id, ltbase_row_id, ltbase_created_at, ltbase_updated_at, double_01) "+
			"VALUES (100, gen_random_uuid(), 1, 1, 1.7976931348623157e308)", quoteIdentifier(lt.opts.entityMain)),
	} {
		if _, err := lt.pool.Exec(context.Background(), stmt); err != nil {
			t.Fatalf("seed a row: %v", err)
		}
	}
	out, err := lt.baseline(t, nil)
	if err != nil || !strings.Contains(out, "Recorded generation 1 of schema orders") {
		t.Fatalf("baseline = %v\n%s", err, out)
	}
}

// TestBaselineSchemaRefusesAParquetValueTheFooterHides is the acceptance
// case: PostgreSQL is clean, and a live DOUBLE object, the export type of an
// EAV-only integer, still holds 1001.5.
func TestBaselineSchemaRefusesAParquetValueTheFooterHides(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": eavIntegerAttrs})
	lt.forgetLedger(t)
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = duck.Close() })
	object := filepath.Join(t.TempDir(), "delta.parquet")
	copyStmt := fmt.Sprintf("COPY (SELECT gen_random_uuid() AS row_id, CAST(100 AS BIGINT) AS changed_at, CAST(0 AS BIGINT) AS deleted_at, "+
		"CAST(50 AS BIGINT) AS ltbase_created_at, CAST(1001.5 AS DOUBLE) AS qty) TO '%s' (FORMAT PARQUET)", object)
	if _, err := duck.Exec(copyStmt); err != nil {
		t.Fatalf("write object: %v", err)
	}
	tier := &parquetTier{
		objects: staticObjects(object),
		audit: func(ctx context.Context, _ int16, paths []string, cache forma.SchemaAttributeCache) ([]federated.DomainFinding, error) {
			return federated.AuditParquetDomain(ctx, duck, paths, cache)
		},
	}

	out, err := lt.baseline(t, tier)
	if err == nil || !strings.Contains(out, "object "+object) || !strings.Contains(out, "1001.5") {
		t.Fatalf("baseline = %v, want the object refused\n%s", err, out)
	}
	if _, ok := lt.pointer(t, 100); ok {
		t.Fatal("a refused baseline recorded a generation")
	}
}

// TestBaselineSchemaRecordsARetainedRecordUnverified (#742): a deployment
// that promoted an attribute before the ledger can hold a record of it
// behind a NULL column, which its release read and this one does not. The
// baseline records the generation, since the record is within the declared
// type, but not as verified, so no process of this release starts on it
// until a repair moves the record.
func TestBaselineSchemaRecordsARetainedRecordUnverified(t *testing.T) {
	attrs := attrsFile(boundAttr("name", 1, "text", "text_01"), boundAttr("status", 3, "text", "text_02"))
	lt := newLedgerTarget(t, map[string]string{"orders": attrs})
	lt.forgetLedger(t)
	row := lt.seedMain(t, 100, map[string]any{"text_01": "a"})
	lt.seedRecord(t, row, 3, strp("kept from before the ledger"), nil)

	out, err := lt.baseline(t, nil)
	if err != nil {
		t.Fatalf("baseline = %v\n%s", err, out)
	}
	requireContains(t, "baseline", out, "attribute status (id 3) column text_02: 1 eav_data record(s) its column does not hold",
		"Recorded generation 1 of schema orders", "it is not verified", "backfill-promotion --cleanup --adopt-retained")
	if s := lt.state(t); s.VerifiedGeneration != 0 {
		t.Fatalf("orders was recorded verified: %+v", s)
	}
	if err := lt.startOn(t, boundAttr("name", 1, "text", "text_01"), boundAttr("status", 3, "text", "text_02")); !errors.Is(err, schemaledger.ErrUnverified) {
		t.Fatalf("start before the repair = %v, want ErrUnverified", err)
	}
	if out, err := lt.cleanup(t, false, true); err != nil {
		t.Fatalf("repair: %v\n%s", err, out)
	}
	if got := lt.column(t, row, "text_02"); got != "kept from before the ledger" {
		t.Fatalf("text_02 = %q after the repair", got)
	}
	if err := lt.startOn(t, boundAttr("name", 1, "text", "text_01"), boundAttr("status", 3, "text", "text_02")); err != nil {
		t.Fatalf("start after the repair: %v", err)
	}
}

// TestBaselineSchemaRecordsNothingWhenASchemaIsSeededDuringItsAudit: the
// audit holds no transaction, so another run can seed a schema after it was
// audited. The compare-and-set is what keeps that run's generation, and the
// refusal records nothing for any schema.
func TestBaselineSchemaRecordsNothingWhenASchemaIsSeededDuringItsAudit(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"alpha": eavIntegerAttrs, "beta": eavIntegerAttrs})
	lt.forgetLedger(t)
	const alpha, beta = int16(100), int16(101)
	audit := func(ctx context.Context, schemaID int16, _ []string, _ forma.SchemaAttributeCache) ([]federated.DomainFinding, error) {
		if schemaID != beta {
			return nil, nil
		}
		tx, err := lt.pool.Begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("begin the concurrent seed: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		rec := schemaledger.Record{SchemaID: alpha, Hash: "concurrent", RecordedBy: "concurrent"}
		if err := schemaledger.Write(ctx, tx, lt.opts.schemaTable, rec); err != nil {
			return nil, fmt.Errorf("seed alpha concurrently: %w", err)
		}
		return nil, tx.Commit(ctx)
	}

	out, err := lt.baseline(t, &parquetTier{objects: staticObjects(), audit: audit})
	if !errors.Is(err, schemaledger.ErrGenerationConflict) {
		t.Fatalf("baseline = %v, want ErrGenerationConflict\n%s", err, out)
	}
	if gen := lt.active(t, alpha); gen.Number != 1 || gen.Hash != "concurrent" {
		t.Fatalf("alpha's active generation = %d (%s), want the concurrent run's generation 1", gen.Number, gen.Hash)
	}
	if _, ok := lt.pointer(t, beta); ok {
		t.Fatal("a baseline that lost the compare-and-set recorded beta")
	}
}
