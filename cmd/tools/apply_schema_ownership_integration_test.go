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

// recordConflict records generation 2 as a release from before the check
// did for the issue's example: x carried forward as retired on integer_01,
// and y on the same column. The attributes file is left as that apply saw
// it, with x's entry hand-deleted.
func (lt *ledgerTarget) recordConflict(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	lt.declare(t, boundAttr("y", 2, "integer", "integer_01"))
	decl, _, err := schemameta.ReadDeclaration(lt.opts.schemaDir, "orders", 100)
	if err != nil {
		t.Fatalf("read the declaration: %v", err)
	}
	x := lt.active(t, 100).Entries[0]
	x.Retired = true
	tx, err := lt.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rec := schemaledger.Record{SchemaID: 100, From: 1, Hash: decl.Hash, Entries: append([]schemaledger.Entry{x}, decl.Entries...), RecordedBy: "apply-schema"}
	if err := schemaledger.Write(ctx, tx, lt.opts.schemaTable, rec); err != nil {
		t.Fatalf("record the conflicting generation: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestApplySchemaRepairsARecordedColumnConflict takes a conflict an earlier
// release recorded through refusal at apply and at load, the repairs that
// are refused, the one that is recorded, and what the stored rows hold
// afterwards: one value x wrote before the conflict and one y wrote during
// it, both in integer_01.
func TestApplySchemaRepairsARecordedColumnConflict(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(boundAttr("x", 1, "integer", "integer_01"))})
	xRow := lt.seedMain(t, 100, map[string]any{"integer_01": 7})
	lt.recordConflict(t)
	yRow := lt.seedMain(t, 100, map[string]any{"integer_01": 42})
	x, y := boundAttr("x", 1, "integer", "integer_01"), boundAttr("y", 2, "integer", "integer_01")
	xOff, yMoved := retiredAttr("x", 1, "integer", ""), boundAttr("y", 2, "integer", "integer_02")

	// The files the conflicting generation was recorded from are refused,
	// and no process starts on it: neither the one that still declares x
	// nor the one that declares y.
	lt.requireRefused(t, 2, "generation 2 is the declaration, and it holds a main-column conflict", "attribute x (id 1)", "attribute y (id 2)",
		"active generation 2 records main column integer_01 for more than one attribute", "no attribute keeps or takes the column",
		"The attributes file has no entry for x: restore it there as retired, with id 1 and type integer, without this column_binding")
	for name, entry := range map[string]string{"x": x, "y": y} {
		err := lt.startOn(t, entry)
		if !errors.Is(err, schemaledger.ErrColumnConflict) || !strings.Contains(err.Error(), "x (id 1, retired) and y (id 2)") {
			t.Fatalf("a process declaring %s must not start on the conflicting generation, got %v", name, err)
		}
	}

	// No entry stays on the column, whichever it is, and no third
	// attribute takes it.
	lt.declare(t, yMoved)
	lt.requireRefused(t, 2, "attribute x (id 1)", "no attribute keeps or takes the column")
	lt.declare(t, x, yMoved)
	lt.requireRefused(t, 2, "attribute x (id 1)", "no attribute keeps or takes the column")
	lt.declare(t, xOff, y)
	lt.requireRefused(t, 2, "attribute y (id 2)", "no attribute keeps or takes the column")
	lt.declare(t, xOff, yMoved, boundAttr("w", 3, "integer", "integer_01"))
	lt.requireRefused(t, 2, "attribute w (id 3)", "no attribute keeps or takes the column")

	// The repair: x's entry is restored as retired without the column and
	// y is bound elsewhere.
	lt.declare(t, xOff, yMoved)
	if out, err := lt.apply(t, true); err != nil || !strings.Contains(out, "repairs main column integer_01") || !strings.Contains(out, "Dry run") {
		t.Fatalf("a dry run must report the repair and record nothing: %v\n%s", err, out)
	}
	out := lt.requireRecorded(t, 3)
	for _, want := range []string{"WARNING:", "repairs main column integer_01", "x (id 1) is now EAV-only", "y (id 2) is now bound to integer_02",
		"No stored value is moved or deleted", "no attribute reads the column again or can be bound to it"} {
		if !strings.Contains(out, want) {
			t.Fatalf("the repair's report lacks %q:\n%s", want, out)
		}
	}
	var warnings string
	query := fmt.Sprintf("SELECT warnings FROM %s WHERE schema_id = 100 AND generation = 3", schemaledger.TablesFor(lt.opts.schemaTable).Generation)
	if err := lt.pool.QueryRow(context.Background(), query).Scan(&warnings); err != nil || !strings.Contains(warnings, "repairs main column integer_01") {
		t.Fatalf("generation 3 must store the repair's warning, got %q (%v)", warnings, err)
	}
	gen := lt.active(t, 100)
	if len(gen.Entries) != 2 || !gen.Entries[0].Retired || gen.Entries[0].Column != "" || gen.Entries[1].Column != "integer_02" {
		t.Fatalf("active = %+v, want x retired off the column and y on integer_02", gen.Entries)
	}
	// The repair changed the ledger only: each stored value is where it was.
	lt.requireMainRow(t, xRow, 7, nil)
	lt.requireMainRow(t, yRow, 42, nil)

	// The repaired declaration starts. No process that reads integer_01
	// does: not the one from before the removal, which would read the value
	// y wrote as x's, and not the one that still binds y there.
	if err := lt.startOn(t, xOff, yMoved); err != nil {
		t.Fatalf("the repaired declaration must start: %v", err)
	}
	for name, entry := range map[string]string{"x": x, "y": y} {
		if err := lt.startOn(t, entry); !errors.Is(err, schemaledger.ErrNotActive) || errors.Is(err, schemaledger.ErrColumnConflict) {
			t.Fatalf("a process that binds %s to integer_01 must be refused as not active, got %v", name, err)
		}
	}
	// Nor does a later apply bind anything to it: x re-added there would
	// read y's 42, y returning would read x's 7.
	lt.declare(t, x, yMoved)
	lt.requireRefused(t, 3, "attribute x (id 1)", "main column integer_01 holds the stored values", "y (id 2, recorded on it since generation 2)")
	lt.declare(t, xOff, y)
	lt.requireRefused(t, 3, "attribute y (id 2)", "main column integer_01 holds the stored values", "x (id 1, retired, recorded on it since generation 1)")

	lt.declare(t, xOff, yMoved)
	if out, err := lt.apply(t, false); err != nil || !strings.Contains(out, "nothing to apply") {
		t.Fatalf("a second apply of the repaired files = %v\n%s", err, out)
	}
	lt.requireMainRow(t, xRow, 7, nil)
	lt.requireMainRow(t, yRow, 42, nil)
}
