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

// rowA and rowB are the rows the repair test seeds: rowA holds x's value
// in integer_01 and rowB holds y's.
const (
	rowA = "00000000-0000-0000-0000-00000000000a"
	rowB = "00000000-0000-0000-0000-00000000000b"
)

// mainValues answers integer_01 and integer_02 of row id in schema 100.
func (lt *ledgerTarget) mainValues(t *testing.T, id string) (*int32, *int32) {
	t.Helper()
	var one, two *int32
	query := fmt.Sprintf("SELECT integer_01, integer_02 FROM %s WHERE ltbase_schema_id = 100 AND ltbase_row_id = $1",
		quoteIdentifier(lt.opts.entityMain))
	if err := lt.pool.QueryRow(context.Background(), query, id).Scan(&one, &two); err != nil {
		t.Fatalf("read row %s: %v", id, err)
	}
	return one, two
}

func (lt *ledgerTarget) execf(t *testing.T, format string, args ...any) {
	t.Helper()
	stmt := fmt.Sprintf(format, args...)
	if _, err := lt.pool.Exec(context.Background(), stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

func wantValue(t *testing.T, what string, got *int32, want int32) {
	t.Helper()
	if want == 0 && got != nil || want != 0 && (got == nil || *got != want) {
		t.Fatalf("%s = %v, want %d (0 meaning NULL)", what, got, want)
	}
}

// TestApplySchemaRepairsARecordedConflictOnlyOnceTheColumnIsEmpty: a
// generation recorded before #741 binds x and y to integer_01. Apply
// refuses every declaration that keeps the pair, and records the one that
// moves y off the column only once integer_01 holds no value of the schema.
// The documented repair loses no value (R1-F2): y's value is copied to its
// new column, x's, the attribute that stays, is saved into a holding table
// and restored once the repair is recorded.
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
	main := quoteIdentifier(lt.opts.entityMain)
	lt.execf(t, "INSERT INTO %s (ltbase_schema_id, ltbase_row_id, ltbase_created_at, ltbase_updated_at, integer_01) "+
		"VALUES (100, '%s', 1, 1, 7), (100, '%s', 1, 1, 8)", main, rowA, rowB)

	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_01")+"}")
	if out, err := lt.apply(t, false); err == nil || !strings.Contains(out, "active generation 2 already records") ||
		!strings.Contains(out, "restore the saved values into integer_01") {
		t.Fatalf("apply keeping the recorded conflict = %v, want it refused with the non-destructive repair\n%s", err, out)
	}

	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_02")+"}")
	out, err := lt.apply(t, false)
	if err == nil {
		t.Fatalf("a repair while integer_01 holds a value must fail\n%s", out)
	}
	for _, want := range []string{"repairs the conflict of generation 2", "2 row(s)", "integer_01", "#730",
		"save those of the attribute that stays", "restore the saved values into integer_01"} {
		if !strings.Contains(out, want) {
			t.Fatalf("refusal output lacks %q:\n%s", want, out)
		}
	}
	if gen := lt.active(t, 100); gen.Number != 2 {
		t.Fatalf("schema moved to generation %d although the repair was refused", gen.Number)
	}

	// The repair, as docs/schema-consistency-migration.md gives it: rowB's
	// value is y's, so it is copied to y's new column; rowA's is x's, the
	// attribute that stays, so it is saved; then the column is cleared.
	hold := quoteIdentifier(lt.opts.entityMain + "_hold_741")
	t.Cleanup(func() { _, _ = lt.pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+hold) })
	lt.execf(t, "UPDATE %s SET integer_02 = integer_01 WHERE ltbase_schema_id = 100 AND ltbase_row_id = '%s'", main, rowB)
	lt.execf(t, "CREATE TABLE %s AS SELECT ltbase_row_id, integer_01 FROM %s WHERE ltbase_schema_id = 100 AND ltbase_row_id = '%s'",
		hold, main, rowA)
	lt.execf(t, "UPDATE %s SET integer_01 = NULL WHERE ltbase_schema_id = 100", main)

	// A repair keeps exactly one original owner on integer_01 (R3-F1): x's
	// saved values are restored there afterwards. Moving x off too is
	// refused, with z taking the column or with it left unbound, even from
	// stopped writers and an empty column.
	both := retiredBoundAttr("x", 1, "integer", "integer_03") + "," + boundAttr("y", 2, "integer", "integer_02")
	for _, attrs := range []string{both + "," + boundAttr("z", 3, "integer", "integer_01"), both} {
		writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+attrs+"}")
		if out, err := lt.applyStopped(t, false, "orders"); err == nil || !strings.Contains(out, "keeps exactly one of the conflicting attributes") {
			t.Fatalf("a repair that keeps no original owner = %v, want it refused\n%s", err, out)
		}
		if gen := lt.active(t, 100); gen.Number != 2 {
			t.Fatalf("schema moved to generation %d although the repair kept no original owner", gen.Number)
		}
	}
	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("y", 2, "integer", "integer_02")+"}")
	if out, err := lt.apply(t, false); err == nil || !strings.Contains(out, "--writers-stopped orders") {
		t.Fatalf("the repair without stopped writers = %v, want it refused although integer_01 is empty\n%s", err, out)
	}
	out, err = lt.applyStopped(t, false, "orders")
	if err != nil || !strings.Contains(out, "Recorded generation 3 of schema orders") ||
		!strings.Contains(out, "restore the saved values of the attribute that stays before any writer starts") {
		t.Fatalf("the verified repair = %v\n%s", err, out)
	}
	gen := lt.active(t, 100)
	if len(gen.Entries) != 2 || !gen.Entries[0].Retired || gen.Entries[0].Column != "integer_01" || gen.Entries[1].Column != "integer_02" {
		t.Fatalf("active = %+v, want x retired on integer_01 and y on integer_02", gen)
	}

	// Restore the staying attribute's values: every value survives, each on
	// the column its attribute is bound to.
	lt.execf(t, "UPDATE %s AS m SET integer_01 = h.integer_01 FROM %s AS h WHERE m.ltbase_schema_id = 100 AND m.ltbase_row_id = h.ltbase_row_id",
		main, hold)
	a1, a2 := lt.mainValues(t, rowA)
	wantValue(t, "x's value in integer_01 of rowA", a1, 7)
	wantValue(t, "integer_02 of rowA", a2, 0)
	b1, b2 := lt.mainValues(t, rowB)
	wantValue(t, "integer_01 of rowB", b1, 0)
	wantValue(t, "y's value in integer_02 of rowB", b2, 8)
	if out, err := lt.apply(t, false); err != nil || !strings.Contains(out, "nothing to apply") {
		t.Fatalf("an apply after the restore = %v, want nothing to apply\n%s", err, out)
	}
}

// TestApplySchemaVerifiesAColumnAReAddedAttributeLeft is the review's
// sequence (#741, R1-F1): retired x is re-added on integer_01, then moved to
// integer_02 while y takes integer_01. No generation binds the column twice,
// but x's value is still in it, so apply refuses until it is moved, whether
// x leaves in the same apply or in an earlier one.
func TestApplySchemaVerifiesAColumnAReAddedAttributeLeft(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": "{" + boundAttr("x", 1, "integer", "integer_01") + "}"})
	main := quoteIdentifier(lt.opts.entityMain)
	lt.execf(t, "INSERT INTO %s (ltbase_schema_id, ltbase_row_id, ltbase_created_at, ltbase_updated_at, integer_01) "+
		"VALUES (100, '%s', 1, 1, 5)", main, rowA)
	for i, attrs := range []string{retiredBoundAttr("x", 1, "integer", "integer_01"), boundAttr("x", 1, "integer", "integer_01")} {
		writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+attrs+"}")
		if out, err := lt.apply(t, false); err != nil || !strings.Contains(out, fmt.Sprintf("Recorded generation %d", i+2)) {
			t.Fatalf("retire then re-add x, step %d = %v\n%s", i+1, err, out)
		}
	}

	moveAndTake := "{" + boundAttr("x", 1, "integer", "integer_02") + "," + boundAttr("y", 2, "integer", "integer_01") + "}"
	refused := func(from int64) {
		t.Helper()
		writeLedgerSchema(t, lt.opts.schemaDir, "orders", moveAndTake)
		out, err := lt.apply(t, false)
		if err == nil {
			t.Fatalf("y taking integer_01 while it holds x's value must fail\n%s", out)
		}
		for _, want := range []string{"schema orders (id 100)", "attribute y (id 2, integer) takes main column integer_01",
			"attribute x (id 1)", "1 row(s)", "would read as y's", "#730"} {
			if !strings.Contains(out, want) {
				t.Fatalf("refusal output lacks %q:\n%s", want, out)
			}
		}
		if gen := lt.active(t, 100); gen.Number != from {
			t.Fatalf("schema moved to generation %d although the apply was refused", gen.Number)
		}
	}
	refused(3)

	// x leaves first, in an apply of its own; the ledger's earlier
	// generations still show integer_01 as x's.
	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("x", 1, "integer", "integer_02")+"}")
	if out, err := lt.apply(t, false); err != nil || !strings.Contains(out, "Recorded generation 4") {
		t.Fatalf("moving x alone = %v\n%s", err, out)
	}
	refused(4)

	lt.execf(t, "UPDATE %s SET integer_02 = integer_01, integer_01 = NULL WHERE ltbase_schema_id = 100", main)
	if out, err := lt.applyStopped(t, false, "orders"); err != nil || !strings.Contains(out, "Recorded generation 5") {
		t.Fatalf("y taking the emptied integer_01 = %v\n%s", err, out)
	}
	one, two := lt.mainValues(t, rowA)
	wantValue(t, "integer_01 of rowA", one, 0)
	wantValue(t, "x's value in integer_02 of rowA", two, 5)
}

// TestApplySchemaRecordsAHandoverOnlyFromStoppedWriters is the review's
// running-writer case (#741, R2-F1): x moves to integer_02 and y takes
// integer_01, which holds nothing yet, while a process on generation 1 is
// still running and stores x's value in integer_01 in a transaction of its
// own. The count is zero while that write is uncommitted, and a writer could
// as well store it after the apply. So apply refuses the handover until the
// operator states every writer of the schema is stopped, then still counts
// the value the writer left, and records only once it is moved.
func TestApplySchemaRecordsAHandoverOnlyFromStoppedWriters(t *testing.T) {
	ctx := context.Background()
	lt := newLedgerTarget(t, map[string]string{"orders": "{" + boundAttr("x", 1, "integer", "integer_01") + "}"})
	writeLedgerSchema(t, lt.opts.schemaDir, "orders", "{"+boundAttr("x", 1, "integer", "integer_02")+","+
		boundAttr("y", 2, "integer", "integer_01")+"}")
	main := quoteIdentifier(lt.opts.entityMain)

	writer, err := lt.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the old writer: %v", err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err := writer.Exec(ctx, fmt.Sprintf("INSERT INTO %s (ltbase_schema_id, ltbase_row_id, ltbase_created_at, "+
		"ltbase_updated_at, integer_01) VALUES (100, '%s', 1, 1, 9)", main, rowA)); err != nil {
		t.Fatalf("the old writer stores x's value: %v", err)
	}
	for _, dryRun := range []bool{true, false} {
		out, err := lt.apply(t, dryRun)
		if err == nil {
			t.Fatalf("a handover with a writer still running must fail (dry run %t)\n%s", dryRun, out)
		}
		for _, want := range []string{"attribute y (id 2, integer) takes main column integer_01", "whatever the count",
			"already running", "after this apply is recorded", "--writers-stopped orders"} {
			if !strings.Contains(out, want) {
				t.Fatalf("refusal output lacks %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, "row(s)") {
			t.Fatalf("the uncommitted value was counted, so this test no longer shows a zero count refused:\n%s", out)
		}
	}
	if gen := lt.active(t, 100); gen.Number != 1 {
		t.Fatalf("schema moved to generation %d while a writer was running", gen.Number)
	}

	// The writer's value lands; the operator then stops it and says so, and
	// the count still holds the handover until the value is moved.
	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("commit the old writer: %v", err)
	}
	if out, err := lt.applyStopped(t, false, "orders"); err == nil || !strings.Contains(out, "1 row(s)") ||
		strings.Contains(out, "--writers-stopped orders") {
		t.Fatalf("an acknowledged handover onto x's value = %v, want the count refusal alone\n%s", err, out)
	}
	lt.execf(t, "UPDATE %s SET integer_02 = integer_01, integer_01 = NULL WHERE ltbase_schema_id = 100", main)
	out, err := lt.applyStopped(t, false, "orders")
	if err != nil || !strings.Contains(out, "Recorded generation 2 of schema orders") ||
		!strings.Contains(out, "generation 2 moves main column integer_01 to another attribute; start the writers only on the declaration this apply recorded") {
		t.Fatalf("the acknowledged handover of the emptied column = %v\n%s", err, out)
	}
	one, two := lt.mainValues(t, rowA)
	wantValue(t, "integer_01 of rowA", one, 0)
	wantValue(t, "x's value in integer_02 of rowA", two, 9)
}
