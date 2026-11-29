package schemaledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
)

// TestReadHoldersAnswersEveryBindingAnyGenerationRecorded: the answer does
// not depend on what the active generation still shows. x has left
// integer_01 and its retired entry no longer names the column, yet the
// ledger still answers that x held it, and since when.
func TestReadHoldersAnswersEveryBindingAnyGenerationRecorded(t *testing.T) {
	pool, registry := ledgerFixture(t)
	ctx := context.Background()
	if held, err := ReadHolders(ctx, pool, registry, 9); err != nil || len(held) != 0 {
		t.Fatalf("a schema with no generation holds no column, got %v (%v)", held, err)
	}
	generations := [][]Entry{
		{onColumn(1, "x", col1), eav(2, "note", forma.ValueTypeText)},
		{onColumn(1, "x", col1), eav(2, "note", forma.ValueTypeText), onColumn(3, "z", col3)},
		{onColumn(1, "x", col2), eav(2, "note", forma.ValueTypeText), onColumn(3, "z", col3)},
		{retiredEAV(1, "x"), eav(2, "note", forma.ValueTypeText), onColumn(3, "z", col3)},
	}
	for i, entries := range generations {
		if err := writeCommitted(t, pool, registry, record(int64(i), "h", entries...)); err != nil {
			t.Fatalf("Write generation %d: %v", i+1, err)
		}
	}
	held, err := ReadHolders(ctx, pool, registry, 9)
	if err != nil {
		t.Fatalf("ReadHolders: %v", err)
	}
	want := Holders{col1: {holder(1, "x", 1)}, col2: {holder(1, "x", 3)}, col3: {holder(3, "z", 2)}}
	if len(held) != len(want) {
		t.Fatalf("ReadHolders = %v, want %v", held, want)
	}
	for column, holders := range want {
		if len(held[column]) != 1 || held[column][0] != holders[0] {
			t.Fatalf("column %s is held by %v, want %v", column, held[column], holders)
		}
	}
	// Another schema's bindings are not answered.
	if other, err := ReadHolders(ctx, pool, registry, 10); err != nil || len(other) != 0 {
		t.Fatalf("schema 10 recorded nothing, got %v (%v)", other, err)
	}
}

// requireGateRefusesSharing asserts that the gate refuses d with
// ErrColumnConflict alone, naming every want.
func requireGateRefusesSharing(t *testing.T, pool *pgxpool.Pool, registry, name string, d Declaration, wants ...string) {
	t.Helper()
	_, err := Gate(context.Background(), pool, registry, []Declaration{d})
	if !errors.Is(err, ErrColumnConflict) || errors.Is(err, ErrNotActive) {
		t.Fatalf("Gate for the declaration %s = %v, want ErrColumnConflict alone", name, err)
	}
	for _, want := range append([]string{"schema orders (id 9)", "only runs retired", "Run apply-schema"}, wants...) {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("Gate error for the declaration %s lacks %q:\n%v", name, want, err)
		}
	}
}

func writeGenerations(t *testing.T, pool *pgxpool.Pool, registry string, generations ...[]Entry) {
	t.Helper()
	for i, entries := range generations {
		if err := writeCommitted(t, pool, registry, record(int64(i), fmt.Sprintf("h%d", i+1), entries...)); err != nil {
			t.Fatalf("Write generation %d: %v", i+1, err)
		}
	}
}

// TestGateRefusesAnActiveSharerOfAColumn: a generation an earlier release
// recorded holds x and y on one column. Each process's own declaration is
// contained in it, the one from before the removal and the one after, and
// both would read and write the column, so neither starts. Once both are
// retired, the repaired declaration starts and neither earlier one does,
// though the gate admits a differing retired flag otherwise.
func TestGateRefusesAnActiveSharerOfAColumn(t *testing.T) {
	pool, registry := ledgerFixture(t)
	ctx := context.Background()
	writeGenerations(t, pool, registry, []Entry{onColumn(1, "x", col1)}, []Entry{retiredOn(1, "x", col1), onColumn(2, "y", col1)})
	before := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(1, "x", col1)}}
	after := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(2, "y", col1)}}
	for name, d := range map[string]Declaration{"from before the removal": before, "from after the removal": after} {
		if problems := Contained(d, Generation{Number: 2, Entries: []Entry{retiredOn(1, "x", col1), onColumn(2, "y", col1)}}); len(problems) != 0 {
			t.Fatalf("the declaration %s is contained in the generation, got %v", name, problems)
		}
		requireGateRefusesSharing(t, pool, registry, name, d, "active generation 2 records y (id 2) as active",
			"main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2)")
	}
	if n, _, err := ReadPointer(ctx, pool, registry, 9); err != nil || n != 2 {
		t.Fatalf("the gate only reads: generation 2 must stay active, got %d (%v)", n, err)
	}
	stale := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(2, "y", col2)}}
	if _, err := Gate(ctx, pool, registry, []Declaration{stale}); !errors.Is(err, ErrColumnConflict) || !errors.Is(err, ErrNotActive) {
		t.Fatalf("Gate = %v, want both ErrColumnConflict and ErrNotActive", err)
	}

	// The repair retires both.
	if err := writeCommitted(t, pool, registry, record(2, "h3", retiredOn(1, "x", col1), retiredOn(2, "y", col1))); err != nil {
		t.Fatalf("Write generation 3: %v", err)
	}
	repaired := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{retiredOn(2, "y", col1)}}
	if loaded, err := Gate(ctx, pool, registry, []Declaration{repaired}); err != nil || loaded[9] != 3 {
		t.Fatalf("Gate after the repair = %v (%v), want schema 9 on generation 3", loaded, err)
	}
	requireGateRefusesSharing(t, pool, registry, "from before the removal, after the repair", before, "the declaration holds x (id 1) as active")
	requireGateRefusesSharing(t, pool, registry, "from after the removal, after the repair", after, "the declaration holds y (id 2) as active")
}

// TestGateRefusesTheSoleHolderOfAColumnAnotherHeld: x left integer_01 and
// y took it in the same apply of an earlier release. The active generation
// records the column for y alone, but y reads what x left there, and a
// process still declaring x across that apply flushed y's values as x's. So
// neither starts, whatever is declared, until both are retired.
func TestGateRefusesTheSoleHolderOfAColumnAnotherHeld(t *testing.T) {
	pool, registry := ledgerFixture(t)
	ctx := context.Background()
	writeGenerations(t, pool, registry,
		[]Entry{onColumn(1, "x", col1), eav(3, "note", forma.ValueTypeText)},
		[]Entry{onColumn(1, "x", col2), onColumn(2, "y", col1), eav(3, "note", forma.ValueTypeText)})
	current := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(1, "x", col2), onColumn(2, "y", col1), eav(3, "note", forma.ValueTypeText)}}
	older := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{eav(3, "note", forma.ValueTypeText)}}
	for name, d := range map[string]Declaration{"the generation records": current, "that lacks both": older} {
		requireGateRefusesSharing(t, pool, registry, name, d, "active generation 2 records x (id 1) as active",
			"active generation 2 records y (id 2) as active",
			"main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2)")
	}

	if err := writeCommitted(t, pool, registry, record(2, "h3", retiredOn(1, "x", col2), retiredOn(2, "y", col1), eav(3, "note", forma.ValueTypeText))); err != nil {
		t.Fatalf("Write generation 3: %v", err)
	}
	if loaded, err := Gate(ctx, pool, registry, []Declaration{older}); err != nil || loaded[9] != 3 {
		t.Fatalf("Gate after the repair = %v (%v), want schema 9 on generation 3", loaded, err)
	}
	requireGateRefusesSharing(t, pool, registry, "from before the repair", current, "the declaration holds x (id 1) as active", "the declaration holds y (id 2) as active")
}

// TestGateRefusesAnAttributeUnderASharersName: an earlier release retired
// x and y, which shared integer_01, x's entry was hand-deleted and it
// recorded X under a new id. DuckDB resolves X to the parquet column x was
// flushed under, so no process starts while X is active, whatever it
// declares, and retiring X is the repair.
func TestGateRefusesAnAttributeUnderASharersName(t *testing.T) {
	pool, registry := ledgerFixture(t)
	ctx := context.Background()
	z := onColumn(4, "z", col3)
	writeGenerations(t, pool, registry,
		[]Entry{onColumn(1, "x", col1), z},
		[]Entry{retiredOn(1, "x", col1), onColumn(2, "y", col1), z},
		[]Entry{retiredOn(1, "x", col1), retiredOn(2, "y", col1), z},
		[]Entry{retiredOn(1, "x", col1), retiredOn(2, "y", col1), eav(3, "X", forma.ValueTypeInteger), z})
	current := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{retiredOn(2, "y", col1), eav(3, "X", forma.ValueTypeInteger), z}}
	older := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{retiredOn(2, "y", col1), z}}
	for name, d := range map[string]Declaration{"the generation records": current, "that lacks X": older} {
		if problems := Contained(d, Generation{Number: 4, Entries: []Entry{retiredOn(1, "x", col1), retiredOn(2, "y", col1), eav(3, "X", forma.ValueTypeInteger), z}}); len(problems) != 0 {
			t.Fatalf("the declaration %s is contained in the generation, got %v", name, problems)
		}
		requireGateRefusesSharing(t, pool, registry, name, d, "active generation 4 records X (id 3) as active under the parquet name of x (id 1)",
			"main column integer_01 for x (id 1, recorded on it since generation 1) and y (id 2, recorded on it since generation 2)")
	}
	if n, _, err := ReadPointer(ctx, pool, registry, 9); err != nil || n != 4 {
		t.Fatalf("the gate only reads: generation 4 must stay active, got %d (%v)", n, err)
	}

	if err := writeCommitted(t, pool, registry, record(4, "h5", retiredOn(1, "x", col1), retiredOn(2, "y", col1), retiredEAV(3, "X"), z)); err != nil {
		t.Fatalf("Write generation 5: %v", err)
	}
	repaired := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{retiredOn(2, "y", col1), retiredEAV(3, "X"), z}}
	if loaded, err := Gate(ctx, pool, registry, []Declaration{repaired}); err != nil || loaded[9] != 5 {
		t.Fatalf("Gate after the repair = %v (%v), want schema 9 on generation 5", loaded, err)
	}
	if loaded, err := Gate(ctx, pool, registry, []Declaration{older}); err != nil || loaded[9] != 5 {
		t.Fatalf("a declaration that lacks X starts after the repair, got %v (%v)", loaded, err)
	}
	requireGateRefusesSharing(t, pool, registry, "from before the repair", current, "the declaration holds X (id 3) as active under the parquet name of x (id 1)")
}
