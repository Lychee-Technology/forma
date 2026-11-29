package schemaledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/promotionstate"
)

// TestGateRefusesAnUnverifiedGeneration (#742): a generation that binds an
// attribute and carries no verification mark, as a deployment that recorded
// it before #742 has, starts no process, since this release no longer reads
// a retained eav_data record a column does not hold. The mark of an earlier
// generation does not admit a later one, and a generation that binds nothing
// needs none.
func TestGateRefusesAnUnverifiedGeneration(t *testing.T) {
	pool, registry := ledgerFixture(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, fmt.Sprintf("INSERT INTO %s (schema_name, schema_id) VALUES ('notes', 11)", registry)); err != nil {
		t.Fatalf("register a second schema: %v", err)
	}
	unverified := func(rec Record) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := Write(ctx, tx, registry, rec); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
	orders := Declaration{SchemaName: "orders", SchemaID: 9, Entries: []Entry{bound(1, "a", forma.ValueTypeInteger, "integer_1")}}
	notes := Declaration{SchemaName: "notes", SchemaID: 11, Entries: []Entry{eav(1, "x", forma.ValueTypeText)}}
	unverified(record(0, "h1", orders.Entries...))
	unverified(Record{SchemaID: 11, Hash: "n1", Entries: notes.Entries, RecordedBy: "test"})

	_, err := Gate(ctx, pool, registry, []Declaration{orders, notes})
	if !errors.Is(err, ErrUnverified) {
		t.Fatalf("Gate = %v, want ErrUnverified", err)
	}
	for _, want := range []string{"schema orders (id 9)", "backfill-promotion --cleanup"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("Gate error %q does not mention %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "schema notes") {
		t.Fatalf("Gate error %q refuses notes, whose generation binds nothing", err)
	}
	if loaded, err := Gate(ctx, pool, registry, []Declaration{notes}); err != nil || loaded[11] != 1 {
		t.Fatalf("Gate on notes = %v (%v), want generation 1: it binds nothing", loaded, err)
	}

	mark := func(generation int64) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := promotionstate.MarkVerified(ctx, tx, registry, 9, generation); err != nil {
			t.Fatalf("MarkVerified: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
	mark(1)
	if loaded, err := Gate(ctx, pool, registry, []Declaration{orders}); err != nil || loaded[9] != 1 {
		t.Fatalf("Gate after the mark = %v (%v), want generation 1", loaded, err)
	}
	next := Declaration{SchemaName: "orders", SchemaID: 9, Entries: append(orders.Entries, bound(2, "b", forma.ValueTypeText, "text_01"))}
	unverified(record(1, "h2", next.Entries...))
	if _, err := Gate(ctx, pool, registry, []Declaration{next}); !errors.Is(err, ErrUnverified) || !strings.Contains(err.Error(), "generation 1 is the last one verified") {
		t.Fatalf("Gate on an unmarked generation 2 = %v, want ErrUnverified naming generation 1", err)
	}
}
