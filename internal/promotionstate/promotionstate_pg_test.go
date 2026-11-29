package promotionstate

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/testdb"
)

func stateFixture(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Connect(t, ctx)
	registry := fmt.Sprintf("promotion_registry_%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+Table(registry)) })
	for range 2 { // idempotent, as init-db reruns it
		if _, err := pool.Exec(ctx, Statement(registry)); err != nil {
			t.Fatalf("create the state table: %v", err)
		}
	}
	return pool, registry
}

func commit(t *testing.T, pool *pgxpool.Pool, write func(ctx context.Context, tx Execer) error) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := write(ctx, tx); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestFreezeDrainsOnAuroraDSQLAndKeepsItsTime (#742): on Aurora DSQL a
// write whose snapshot predates the freeze can still commit, so a freeze is
// drained only once DSQL's transaction limit has passed; a re-run keeps the
// time of the first freeze, so it does not restart the wait. On PostgreSQL
// the fence lock waits for those writes, so a freeze is drained at once.
func TestFreezeDrainsOnAuroraDSQLAndKeepsItsTime(t *testing.T) {
	pool, registry := stateFixture(t)
	ctx := context.Background()
	if err := Drained(ctx, pool, registry, 7); !errors.Is(err, ErrNotFrozen) || !strings.Contains(err.Error(), "not frozen") {
		t.Fatalf("Drained on a schema never frozen = %v, want ErrNotFrozen", err)
	}
	if err := Freeze(ctx, pool, forma.EngineAuroraDSQL, registry, 7); err != nil {
		t.Fatalf("Freeze: %v", err)
	}
	first, err := Read(ctx, pool, registry, 7)
	if err != nil || !first.Frozen() || first.DrainMillis != DSQLDrain.Milliseconds() {
		t.Fatalf("state after a DSQL freeze = %+v (%v)", first, err)
	}
	left, frozen, err := Remaining(ctx, pool, registry, 7)
	if err != nil || !frozen || left <= 5*time.Minute {
		t.Fatalf("Remaining = %s, %v (%v), want more than five minutes", left, frozen, err)
	}
	if err := Drained(ctx, pool, registry, 7); !errors.Is(err, ErrNotFrozen) || !strings.Contains(err.Error(), "frozen too recently") {
		t.Fatalf("Drained right after a DSQL freeze = %v, want ErrNotFrozen naming the wait", err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := Freeze(ctx, pool, forma.EnginePostgreSQL, registry, 7); err != nil {
		t.Fatalf("re-Freeze: %v", err)
	}
	if again, _ := Read(ctx, pool, registry, 7); again.FrozenAt != first.FrozenAt || again.DrainMillis != first.DrainMillis {
		t.Fatalf("a re-run moved the freeze: %+v, was %+v", again, first)
	}

	if err := Freeze(ctx, pool, forma.EnginePostgreSQL, registry, 8); err != nil {
		t.Fatalf("Freeze on PostgreSQL: %v", err)
	}
	if err := Drained(ctx, pool, registry, 8); err != nil {
		t.Fatalf("a PostgreSQL freeze must be drained at once: %v", err)
	}
	if err := WaitDrained(ctx, pool, registry, 8); err != nil {
		t.Fatalf("WaitDrained: %v", err)
	}
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err := WaitDrained(short, pool, registry, 7); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitDrained on an undrained DSQL freeze = %v, want the context's deadline", err)
	}
}

// TestActivateLowersTheFenceAndRaisesTheFloor: the apply lowers the fence
// and raises the writer floor in one write, a later activation never lowers
// the floor, and Release lowers the fence alone. The verification mark is
// independent of both.
func TestActivateLowersTheFenceAndRaisesTheFloor(t *testing.T) {
	pool, registry := stateFixture(t)
	ctx := context.Background()
	if err := Freeze(ctx, pool, forma.EnginePostgreSQL, registry, 7); err != nil {
		t.Fatalf("Freeze: %v", err)
	}
	commit(t, pool, func(ctx context.Context, tx Execer) error { return MarkVerified(ctx, tx, registry, 7, 3) })
	commit(t, pool, func(ctx context.Context, tx Execer) error { return Activate(ctx, tx, registry, 7, 4) })
	if s, _ := Read(ctx, pool, registry, 7); s.Frozen() || s.WriterFloor != 4 || s.VerifiedGeneration != 3 {
		t.Fatalf("after the activation: %+v", s)
	}
	commit(t, pool, func(ctx context.Context, tx Execer) error { return Activate(ctx, tx, registry, 7, 2) })
	if s, _ := Read(ctx, pool, registry, 7); s.WriterFloor != 4 {
		t.Fatalf("an activation lowered the floor: %+v", s)
	}
	if err := Freeze(ctx, pool, forma.EnginePostgreSQL, registry, 7); err != nil {
		t.Fatalf("Freeze: %v", err)
	}
	commit(t, pool, func(ctx context.Context, tx Execer) error { return Release(ctx, tx, registry, 7) })
	if s, _ := Read(ctx, pool, registry, 7); s.Frozen() || s.WriterFloor != 4 || s.VerifiedGeneration != 3 {
		t.Fatalf("after the release: %+v", s)
	}
	all, err := ReadAll(ctx, pool, registry)
	if err != nil || len(all) != 1 || all[7].WriterFloor != 4 {
		t.Fatalf("ReadAll = %v (%v)", all, err)
	}
	missing := registry + "_missing"
	if _, err := ReadAll(ctx, pool, missing); err == nil || !strings.Contains(err.Error(), "run init-db") {
		t.Fatalf("ReadAll of a table that does not exist = %v, want the upgrade step", err)
	}
}
