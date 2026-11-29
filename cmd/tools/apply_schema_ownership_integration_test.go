package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

func attrsFile(entries ...string) string { return "{" + strings.Join(entries, ",") + "}" }

func retiredAttr(name string, id int, valueType, column string) string {
	binding := ""
	if column != "" {
		binding = fmt.Sprintf(`,"column_binding":{"col_name":"%s"}`, column)
	}
	return fmt.Sprintf(`"%s":{"attributeID":%d,"valueType":"%s"%s,"retired":true}`, name, id, valueType, binding)
}

func eavAttr(name string, id int, valueType string) string {
	return fmt.Sprintf(`"%s":{"attributeID":%d,"valueType":"%s"}`, name, id, valueType)
}

func (lt *ledgerTarget) declare(t *testing.T, entries ...string) {
	t.Helper()
	writeLedgerSchema(t, lt.opts.schemaDir, "orders", attrsFile(entries...))
}

func (lt *ledgerTarget) requireRefused(t *testing.T, generation int64, wants ...string) {
	t.Helper()
	out, err := lt.apply(t, false)
	if err == nil {
		t.Fatalf("apply must be refused\n%s", out)
	}
	for _, want := range wants {
		if !strings.Contains(out+err.Error(), want) {
			t.Fatalf("refusal lacks %q:\n%s\n%v", want, out, err)
		}
	}
	if n, _ := lt.pointer(t, 100); n != generation {
		t.Fatalf("a refused apply moved the active pointer to %d, want %d", n, generation)
	}
}

func (lt *ledgerTarget) requireRecorded(t *testing.T, generation int64) string {
	t.Helper()
	out, err := lt.apply(t, false)
	if err != nil || !strings.Contains(out, fmt.Sprintf("Recorded generation %d of schema orders", generation)) {
		t.Fatalf("apply = %v, want generation %d recorded\n%s", err, generation, out)
	}
	return out
}

// startOn loads schemaDir as the server, the Lambda entrypoint and the CDC
// tools do, through the generation gate.
func (lt *ledgerTarget) startOn(t *testing.T, entries ...string) error {
	t.Helper()
	dir := t.TempDir()
	writeLedgerSchema(t, dir, "orders", attrsFile(entries...))
	_, err := schemameta.NewFileSchemaRegistryContext(context.Background(), lt.pool, lt.opts.schemaTable, dir)
	return err
}

// TestApplySchemaRefusesTheColumnOfAHandDeletedEntry is the issue's example
// end to end, with the two declarations around it: keeping the retired
// entry is refused at load by the #342 guard as before, and binding the new
// attribute to a free column is recorded.
func TestApplySchemaRefusesTheColumnOfAHandDeletedEntry(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("x", 1, "integer", "integer_01"))})

	lt.declare(t, boundAttr("y", 2, "integer", "integer_01"))
	if out, err := lt.apply(t, true); err == nil || !strings.Contains(out, "main column integer_01") {
		t.Fatalf("a dry run must refuse it too: %v\n%s", err, out)
	}
	lt.requireRefused(t, 1, "schema orders (id 100)", "attribute y (id 2)", "main column integer_01",
		"x (id 1, retired, not in the attributes file, recorded on it since generation 1)",
		"Bind y to a main column no other attribute has held, or leave it EAV-only", "no generation was recorded")

	lt.declare(t, retiredAttr("x", 1, "integer", "integer_01"), boundAttr("y", 2, "integer", "integer_01"))
	lt.requireRefused(t, 1, "reuses main column integer_01", "retired attribute x")

	lt.declare(t, boundAttr("y", 2, "integer", "integer_02"))
	lt.requireRecorded(t, 2)
	gen := lt.active(t, 100)
	if len(gen.Entries) != 2 || !gen.Entries[0].Retired || gen.Entries[0].Column != "integer_01" || gen.Entries[1].Column != "integer_02" {
		t.Fatalf("active = %+v, want x kept retired on integer_01 and y on integer_02", gen.Entries)
	}
}

// TestApplySchemaKeepsAColumnThroughAReAddAndAMove: retiring x, re-adding
// it and moving it leaves no entry on integer_01 in the active generation,
// and the column still holds x's values. The ledger's earlier generations
// remember that, so y cannot take it; x itself can return.
func TestApplySchemaKeepsAColumnThroughAReAddAndAMove(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("x", 1, "integer", "integer_01"))})
	row := lt.seedMain(t, 100, map[string]any{"integer_01": 7})

	lt.declare(t, retiredAttr("x", 1, "integer", "integer_01"))
	lt.requireRecorded(t, 2)
	lt.declare(t, boundAttr("x", 1, "integer", "integer_01"))
	lt.requireRecorded(t, 3)
	lt.declare(t, boundAttr("x", 1, "integer", "integer_02"))
	lt.requireRecorded(t, 4)

	lt.declare(t, boundAttr("x", 1, "integer", "integer_02"), boundAttr("y", 2, "integer", "integer_01"))
	lt.requireRefused(t, 4, "attribute y (id 2)", "main column integer_01", "x (id 1, recorded on it since generation 1)")
	lt.declare(t, retiredAttr("x", 1, "integer", ""), boundAttr("y", 2, "integer", "integer_01"))
	lt.requireRefused(t, 4, "attribute y (id 2)", "x (id 1, retired, recorded on it since generation 1)")

	lt.declare(t, boundAttr("x", 1, "integer", "integer_01"))
	lt.requireRecorded(t, 5)
	lt.requireMainRow(t, row, 7, nil)
}

// requireMainRow asserts the row's integer_01 and integer_02 as stored.
func (lt *ledgerTarget) requireMainRow(t *testing.T, row uuid.UUID, first, second any) {
	t.Helper()
	var got1, got2 *int32
	query := fmt.Sprintf("SELECT integer_01, integer_02 FROM %s WHERE ltbase_row_id = $1", quoteIdentifier(lt.opts.entityMain))
	if err := lt.pool.QueryRow(context.Background(), query, row).Scan(&got1, &got2); err != nil {
		t.Fatalf("read row %s: %v", row, err)
	}
	show := func(v *int32) any {
		if v == nil {
			return nil
		}
		return int(*v)
	}
	if show(got1) != first || show(got2) != second {
		t.Fatalf("row %s holds integer_01=%v integer_02=%v, want %v and %v", row, show(got1), show(got2), first, second)
	}
}

// recordAsEarlierRelease records the attributes file it writes as generation
// 2, as a release from before the check did, with extra entries carried
// beside the file's. The file is left as that apply saw it.
func (lt *ledgerTarget) recordAsEarlierRelease(t *testing.T, carried []schemaledger.Entry, entries ...string) {
	t.Helper()
	lt.recordAsEarlierReleaseFrom(t, 1, carried, entries...)
}

// recordAsEarlierReleaseFrom is recordAsEarlierRelease on top of generation
// from.
func (lt *ledgerTarget) recordAsEarlierReleaseFrom(t *testing.T, from int64, carried []schemaledger.Entry, entries ...string) {
	t.Helper()
	ctx := context.Background()
	lt.declare(t, entries...)
	decl, _, err := schemameta.ReadDeclaration(lt.opts.schemaDir, "orders", 100)
	if err != nil {
		t.Fatalf("read the declaration: %v", err)
	}
	tx, err := lt.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rec := schemaledger.Record{SchemaID: 100, From: from, Hash: decl.Hash, Entries: append(carried, decl.Entries...), RecordedBy: "apply-schema"}
	if err := schemaledger.Write(ctx, tx, lt.opts.schemaTable, rec); err != nil {
		t.Fatalf("record generation %d as an earlier release did: %v", from+1, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// recordConflict records the issue's example as an earlier release did: x
// carried forward as retired on integer_01 after its entry was hand-deleted,
// and y on the same column.
func (lt *ledgerTarget) recordConflict(t *testing.T) {
	t.Helper()
	x := lt.active(t, 100).Entries[0]
	x.Retired = true
	lt.recordAsEarlierRelease(t, []schemaledger.Entry{x}, boundAttr("y", 2, "integer", "integer_01"))
}

func (lt *ledgerTarget) requireStartRefused(t *testing.T, name string, wants []string, entries ...string) {
	t.Helper()
	err := lt.startOn(t, entries...)
	if !errors.Is(err, schemaledger.ErrColumnConflict) {
		t.Fatalf("a process declaring %s must not start, got %v", name, err)
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal of a process declaring %s lacks %q:\n%v", name, want, err)
		}
	}
}

func (lt *ledgerTarget) requireRepairWarning(t *testing.T, generation int64, out string, wants ...string) {
	t.Helper()
	for _, want := range append([]string{"WARNING:", "repairs main column integer_01", "all of them are now retired", "No stored value is moved or deleted"}, wants...) {
		if !strings.Contains(out, want) {
			t.Fatalf("the repair's report lacks %q:\n%s", want, out)
		}
	}
	var warnings string
	query := fmt.Sprintf("SELECT warnings FROM %s WHERE schema_id = 100 AND generation = $1", schemaledger.TablesFor(lt.opts.schemaTable).Generation)
	if err := lt.pool.QueryRow(context.Background(), query, generation).Scan(&warnings); err != nil || !strings.Contains(warnings, "repairs main column integer_01") {
		t.Fatalf("generation %d must store the repair's warning, got %q (%v)", generation, warnings, err)
	}
}

const sharedInteger01 = "the ledger has recorded main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2)"

// TestApplySchemaRetiresTheSharersOfARecordedConflict takes a conflict an
// earlier release recorded through refusal at apply and at load, the repairs
// that are refused, the one that is recorded, and what the stored rows hold
// afterwards: one value x wrote before the conflict and one y wrote during
// it, both in integer_01.
func TestApplySchemaRetiresTheSharersOfARecordedConflict(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("x", 1, "integer", "integer_01"))})
	xRow := lt.seedMain(t, 100, map[string]any{"integer_01": 7})
	lt.recordConflict(t)
	yRow := lt.seedMain(t, 100, map[string]any{"integer_01": 42})
	x, y := boundAttr("x", 1, "integer", "integer_01"), boundAttr("y", 2, "integer", "integer_01")
	yRetired := retiredAttr("y", 2, "integer", "integer_01")

	// The files the conflicting generation was recorded from are refused,
	// and no process starts on it: neither the one that still declares x
	// nor the one that declares y.
	lt.requireRefused(t, 2, "generation 2 is the declaration, and it holds an attribute that shares a main column",
		"attribute y (id 2)", sharedInteger01, "never active again", "declare y retired, with id 2 and type integer")
	for name, entry := range map[string]string{"x": x, "y": y} {
		lt.requireStartRefused(t, name, []string{"active generation 2 records y (id 2) as active", sharedInteger01, "only runs retired"}, entry)
	}

	// Moving y keeps its parquet copies, which may hold x's values, readable
	// under its name; a re-added x reads y's; and nothing may take the
	// column or a sharer's name.
	for _, tc := range []struct {
		entries []string
		want    string
	}{
		{[]string{boundAttr("y", 2, "integer", "integer_02")}, "attribute y (id 2)"},
		{[]string{eavAttr("y", 2, "integer")}, "attribute y (id 2)"},
		{[]string{boundAttr("x", 1, "integer", "integer_02"), yRetired}, "attribute x (id 1)"},
		{[]string{retiredAttr("y", 2, "integer", ""), boundAttr("w", 3, "integer", "integer_01")}, "attribute w (id 3)"},
		{[]string{yRetired, eavAttr("x", 3, "integer")}, "objects flushed under x may hold values another attribute wrote"},
	} {
		lt.declare(t, tc.entries...)
		lt.requireRefused(t, 2, tc.want, "main column integer_01")
	}

	// The repair: y is retired, and x, which the file no longer holds, is
	// carried as retired.
	lt.declare(t, yRetired)
	if out, err := lt.apply(t, true); err != nil || !strings.Contains(out, "repairs main column integer_01") || !strings.Contains(out, "Dry run") {
		t.Fatalf("a dry run must report the repair and record nothing: %v\n%s", err, out)
	}
	lt.requireRepairWarning(t, 3, lt.requireRecorded(t, 3), "x (id 1) and y (id 2) under its own declaration until it is restarted")
	gen := lt.active(t, 100)
	if len(gen.Entries) != 2 || !gen.Entries[0].Retired || !gen.Entries[1].Retired {
		t.Fatalf("active = %+v, want x and y retired", gen.Entries)
	}
	lt.requireMainRow(t, xRow, 7, nil)
	lt.requireMainRow(t, yRow, 42, nil)

	// The repaired declaration starts; neither earlier one does, though the
	// gate otherwise admits a process whose retired flag differs.
	if err := lt.startOn(t, yRetired); err != nil {
		t.Fatalf("the repaired declaration must start: %v", err)
	}
	for name, entry := range map[string]string{"x": x, "y": y} {
		lt.requireStartRefused(t, name, []string{"the declaration holds " + name, "as active", sharedInteger01}, entry)
	}

	// Nor does a later apply bring either back, or let another attribute
	// take the column; a new attribute elsewhere is recorded.
	for _, entries := range [][]string{{x}, {boundAttr("y", 2, "integer", "integer_02")}, {retiredAttr("y", 2, "integer", ""), boundAttr("w", 3, "integer", "integer_01")}} {
		lt.declare(t, entries...)
		lt.requireRefused(t, 3, "main column integer_01")
	}
	lt.declare(t, yRetired, boundAttr("w", 3, "integer", "integer_02"))
	lt.requireRecorded(t, 4)
	lt.requireMainRow(t, xRow, 7, nil)
	lt.requireMainRow(t, yRow, 42, nil)
}

// TestApplySchemaRetiresBothSidesOfACompletedHandover: an earlier release
// moved x off integer_01 and bound y to it in one apply. The active
// generation records the column for y alone, yet y reads the 7 x left in
// it, and a process still declaring x across that apply flushed y's values
// as x's. Both are refused at apply and at load until both are retired.
func TestApplySchemaRetiresBothSidesOfACompletedHandover(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("x", 1, "integer", "integer_01"))})
	row := lt.seedMain(t, 100, map[string]any{"integer_01": 7})
	xMoved, y := boundAttr("x", 1, "integer", "integer_02"), boundAttr("y", 2, "integer", "integer_01")
	lt.recordAsEarlierRelease(t, nil, xMoved, y)
	both := []string{"active generation 2 records x (id 1) as active", "active generation 2 records y (id 2) as active", sharedInteger01}

	lt.requireRefused(t, 2, "attribute x (id 1)", "attribute y (id 2)", sharedInteger01, "never active again")
	lt.requireStartRefused(t, "the recorded files", both, xMoved, y)
	lt.requireStartRefused(t, "neither", both, eavAttr("note", 3, "text"))

	xRetired, yRetired := retiredAttr("x", 1, "integer", "integer_02"), retiredAttr("y", 2, "integer", "integer_01")
	lt.declare(t, xMoved, yRetired)
	lt.requireRefused(t, 2, "attribute x (id 1)", sharedInteger01)

	lt.declare(t, xRetired, yRetired)
	lt.requireRepairWarning(t, 3, lt.requireRecorded(t, 3))
	if err := lt.startOn(t, xRetired, yRetired); err != nil {
		t.Fatalf("the repaired declaration must start: %v", err)
	}
	lt.requireStartRefused(t, "the files of the handover", []string{"the declaration holds x (id 1) as active", "the declaration holds y (id 2) as active"}, xMoved, y)
	lt.requireMainRow(t, row, 7, nil)
}

// TestApplySchemaRetiresAnAttributeRecordedUnderASharersName: the sharers
// of a recorded conflict were retired, and an earlier release then recorded
// X, EAV-only under a new id, whose name folds to x's parquet column. X
// reads nothing from integer_01, yet its federated reads serve the objects
// flushed under x. Both the generation's files and a declaration from before
// X are refused at load, every apply that keeps X active is refused, and
// retiring X is the repair.
func TestApplySchemaRetiresAnAttributeRecordedUnderASharersName(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("x", 1, "integer", "integer_01"))})
	lt.recordConflict(t)
	yRetired := retiredAttr("y", 2, "integer", "integer_01")
	lt.declare(t, yRetired)
	lt.requireRepairWarning(t, 3, lt.requireRecorded(t, 3))
	x := lt.active(t, 100).Entries[0]
	reuse := eavAttr("X", 3, "integer")
	lt.recordAsEarlierReleaseFrom(t, 3, []schemaledger.Entry{x}, yRetired, reuse)

	wants := []string{"active generation 4 records X (id 3) as active under the parquet name of x (id 1)", sharedInteger01, "only runs retired"}
	lt.requireStartRefused(t, "the recorded files", wants, yRetired, reuse)
	lt.requireStartRefused(t, "the files from before X", wants, yRetired)
	lt.requireRefused(t, 4, "generation 4 is the declaration, and it holds an attribute that shares a main column", "attribute X (id 3)",
		"objects flushed under x may hold values another attribute wrote", "declare X retired, with id 3 and type integer")
	lt.declare(t, yRetired, reuse, eavAttr("w", 4, "text"))
	lt.requireRefused(t, 4, "attribute X (id 3)", "declare X retired")

	xRetired := retiredAttr("X", 3, "integer", "")
	lt.declare(t, yRetired, xRetired)
	out := lt.requireRecorded(t, 5)
	for _, want := range []string{"WARNING:", "retires X (id 3), whose parquet name is that of x (id 1)", "No stored value is moved or deleted"} {
		if !strings.Contains(out, want) {
			t.Fatalf("the repair's report lacks %q:\n%s", want, out)
		}
	}
	var warnings string
	query := fmt.Sprintf("SELECT warnings FROM %s WHERE schema_id = 100 AND generation = 5", schemaledger.TablesFor(lt.opts.schemaTable).Generation)
	if err := lt.pool.QueryRow(context.Background(), query).Scan(&warnings); err != nil || !strings.Contains(warnings, "retires X (id 3)") {
		t.Fatalf("generation 5 must store the repair's warning, got %q (%v)", warnings, err)
	}
	if err := lt.startOn(t, yRetired, xRetired); err != nil {
		t.Fatalf("the repaired declaration must start: %v", err)
	}
	lt.requireStartRefused(t, "X active", []string{"the declaration holds X (id 3) as active under the parquet name of x (id 1)"}, yRetired, reuse)
	// With X's entry in the file the #342 guard refuses another attribute
	// under its folded name; with it hand-deleted, the ledger does.
	lt.declare(t, yRetired, eavAttr("x", 4, "text"))
	lt.requireRefused(t, 5, "attribute x (id 4)", "objects flushed under x")
}
