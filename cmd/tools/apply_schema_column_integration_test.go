package main

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

func retiredBoundAttr(name string, id int, valueType, column string) string {
	return fmt.Sprintf(`"%s":{"attributeID":%d,"valueType":"%s","retired":true,"column_binding":{"col_name":"%s"}}`, name, id, valueType, column)
}

// TestApplySchemaRefusesAColumnAHandDeletedEntryOwns is #741's example end
// to end: x's entry is hand-deleted and y takes integer_01. The ledger still
// holds x, so apply-schema refuses and generation 1 stays active.
func TestApplySchemaRefusesAColumnAHandDeletedEntryOwns(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": "{" + boundAttr("x", 1, "integer", "integer_01") + "}"})
	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_01")+"}")

	out, err := lt.apply(t, false)
	if err == nil {
		t.Fatalf("apply onto a retired entry's column must fail\n%s", out)
	}
	for _, want := range []string{"schema orders (id 100)", "main column integer_01", "retired attribute x (id 1, integer)",
		"attribute y (id 2, integer)", "bind y to a column no entry holds"} {
		if !strings.Contains(out, want) {
			t.Fatalf("refusal output lacks %q:\n%s", want, out)
		}
	}
	if gen := lt.active(t, 100); gen.Number != 1 {
		t.Fatalf("schema moved to generation %d although the apply was refused", gen.Number)
	}

	// A declaration that keeps the retired entry is refused as before, by
	// the attributes file's own guard (#342).
	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+retiredBoundAttr("x", 1, "integer", "integer_01")+","+
		boundAttr("y", 2, "integer", "integer_01")+"}")
	if out, err := lt.apply(t, false); err == nil || !strings.Contains(err.Error(), "reuses main column integer_01") {
		t.Fatalf("apply with the retired entry kept = %v, want the #342 refusal\n%s", err, out)
	}

	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_02")+"}")
	if out, err := lt.apply(t, false); err != nil || !strings.Contains(out, "Recorded generation 2 of schema orders") {
		t.Fatalf("an addition on a free column = %v\n%s", err, out)
	}
}

// TestApplySchemaRepairsARecordedConflictOnlyOnceTheColumnIsEmpty: a
// generation recorded before #741 binds x and y to integer_01. Apply
// refuses every declaration that keeps the pair, and records the one that
// moves y off the column only once integer_01 holds no value of the schema.
func TestApplySchemaRepairsARecordedConflictOnlyOnceTheColumnIsEmpty(t *testing.T) {
	ctx := context.Background()
	lt := newLedgerTarget(t, map[string]string{"orders": "{" + boundAttr("x", 1, "integer", "integer_01") + "}"})
	x := schemaledger.Entry{AttrID: 1, Name: "x", ValueType: forma.ValueTypeInteger, Column: "integer_01",
		Encoding: forma.MainColumnEncodingDefault, Retired: true}
	y := schemaledger.Entry{AttrID: 2, Name: "y", ValueType: forma.ValueTypeInteger, Column: "integer_01",
		Encoding: forma.MainColumnEncodingDefault}
	tx, err := lt.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	rec := schemaledger.Record{SchemaID: 100, From: 1, Hash: "pre-741", Entries: []schemaledger.Entry{x, y}, RecordedBy: "test"}
	if err := schemaledger.Write(ctx, tx, lt.opts.schemaTable, rec); err != nil {
		t.Fatalf("record the colliding generation: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	insert := fmt.Sprintf("INSERT INTO %s (ltbase_schema_id, ltbase_row_id, ltbase_created_at, ltbase_updated_at, integer_01) "+
		"VALUES (100, gen_random_uuid(), 1, 1, 7)", quoteIdentifier(lt.opts.entityMain))
	if _, err := lt.pool.Exec(ctx, insert); err != nil {
		t.Fatalf("seed a row: %v", err)
	}

	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_01")+"}")
	if out, err := lt.apply(t, false); err == nil || !strings.Contains(out, "active generation 2 already records") {
		t.Fatalf("apply keeping the recorded conflict = %v, want it refused\n%s", err, out)
	}

	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_02")+"}")
	out, err := lt.apply(t, false)
	if err == nil {
		t.Fatalf("a repair while integer_01 holds a value must fail\n%s", out)
	}
	for _, want := range []string{"repairs the conflict of generation 2", "1 row(s)", "integer_01", "#730"} {
		if !strings.Contains(out, want) {
			t.Fatalf("refusal output lacks %q:\n%s", want, out)
		}
	}
	if gen := lt.active(t, 100); gen.Number != 2 {
		t.Fatalf("schema moved to generation %d although the repair was refused", gen.Number)
	}

	clearColumn := fmt.Sprintf("UPDATE %s SET integer_01 = NULL WHERE ltbase_schema_id = 100", quoteIdentifier(lt.opts.entityMain))
	if _, err := lt.pool.Exec(ctx, clearColumn); err != nil {
		t.Fatalf("clear the column: %v", err)
	}
	out, err = lt.apply(t, false)
	if err != nil || !strings.Contains(out, "Recorded generation 3 of schema orders") {
		t.Fatalf("the verified repair = %v\n%s", err, out)
	}
	gen := lt.active(t, 100)
	if len(gen.Entries) != 2 || !gen.Entries[0].Retired || gen.Entries[0].Column != "integer_01" || gen.Entries[1].Column != "integer_02" {
		t.Fatalf("active = %+v, want x retired on integer_01 and y on integer_02", gen)
	}
}
