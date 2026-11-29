package schemaledger

import (
	"context"
	"errors"
	"strings"
	"testing"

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

// TestGateRefusesAnActiveGenerationThatSharesAColumn: a generation an
// earlier release recorded holds x and y on one column. Each process's own
// declaration is contained in it, the one from before the removal and the
// one after, and both would write the column, so neither starts.
func TestGateRefusesAnActiveGenerationThatSharesAColumn(t *testing.T) {
	pool, registry := ledgerFixture(t)
	ctx := context.Background()
	if err := writeCommitted(t, pool, registry, record(0, "h1", onColumn(1, "x", col1))); err != nil {
		t.Fatalf("Write generation 1: %v", err)
	}
	if err := writeCommitted(t, pool, registry, record(1, "h2", retiredOn(1, "x", col1), onColumn(2, "y", col1))); err != nil {
		t.Fatalf("Write generation 2: %v", err)
	}
	before := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(1, "x", col1)}}
	after := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(2, "y", col1)}}
	for name, d := range map[string]Declaration{"before the removal": before, "after the removal": after} {
		if problems := Contained(d, Generation{Number: 2, Entries: []Entry{retiredOn(1, "x", col1), onColumn(2, "y", col1)}}); len(problems) != 0 {
			t.Fatalf("the declaration from %s is contained in the generation, got %v", name, problems)
		}
		_, err := Gate(ctx, pool, registry, []Declaration{d})
		if !errors.Is(err, ErrColumnConflict) || errors.Is(err, ErrNotActive) {
			t.Fatalf("Gate for the declaration from %s = %v, want ErrColumnConflict alone", name, err)
		}
		for _, want := range []string{"schema orders (id 9)", "active generation 2 records main column integer_01",
			"x (id 1, retired) and y (id 2)", "run apply-schema"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("Gate error lacks %q:\n%v", want, err)
			}
		}
	}
	if n, _, err := ReadPointer(ctx, pool, registry, 9); err != nil || n != 2 {
		t.Fatalf("the gate only reads: generation 2 must stay active, got %d (%v)", n, err)
	}

	// A declaration that is also not the active generation reports both.
	stale := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{onColumn(2, "y", col2)}}
	if _, err := Gate(ctx, pool, registry, []Declaration{stale}); !errors.Is(err, ErrColumnConflict) || !errors.Is(err, ErrNotActive) {
		t.Fatalf("Gate = %v, want both ErrColumnConflict and ErrNotActive", err)
	}

	// Once the conflict is repaired, the gate admits again.
	if err := writeCommitted(t, pool, registry, record(2, "h3", retiredEAV(1, "x"), onColumn(2, "y", col2))); err != nil {
		t.Fatalf("Write generation 3: %v", err)
	}
	if loaded, err := Gate(ctx, pool, registry, []Declaration{stale}); err != nil || loaded[9] != 3 {
		t.Fatalf("Gate after the repair = %v (%v), want schema 9 on generation 3", loaded, err)
	}
	// Neither declaration that wrote the column starts again.
	for name, d := range map[string]Declaration{"before the removal": before, "after the removal": after} {
		if _, err := Gate(ctx, pool, registry, []Declaration{d}); !errors.Is(err, ErrNotActive) || errors.Is(err, ErrColumnConflict) {
			t.Fatalf("Gate for the declaration from %s after the repair = %v, want ErrNotActive alone", name, err)
		}
	}
}
