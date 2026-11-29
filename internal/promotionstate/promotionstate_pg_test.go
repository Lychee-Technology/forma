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

func freeze(t *testing.T, pool *pgxpool.Pool, engine forma.DatabaseEngine, registry string, schemaID int16) int64 {
	t.Helper()
	seq, err := Freeze(context.Background(), pool, engine, registry, schemaID)
	if err != nil {
		t.Fatalf("Freeze schema %d: %v", schemaID, err)
	}
	return seq
}

// TestFreezeDrainsOnAuroraDSQLAndKeepsItsTime (#742): on Aurora DSQL a
// write whose snapshot predates the freeze can still commit, so a freeze is
// drained only once DSQL's transaction limit has passed; a re-run keeps the
// time of the first freeze and its sequence number, so it does not restart
// the wait. On PostgreSQL the fence lock waits for those writes, so a freeze
// is drained at once.
func TestFreezeDrainsOnAuroraDSQLAndKeepsItsTime(t *testing.T) {
	pool, registry := stateFixture(t)
	ctx := context.Background()
	if _, err := Armed(ctx, pool, registry, 7, "a"); !errors.Is(err, ErrNotFrozen) || !strings.Contains(err.Error(), "not frozen") {
		t.Fatalf("Armed on a schema never frozen = %v, want ErrNotFrozen", err)
	}
	seq := freeze(t, pool, forma.EngineAuroraDSQL, registry, 7)
	first, err := Read(ctx, pool, registry, 7)
	if err != nil || !first.Frozen() || first.DrainMillis != DSQLDrain.Milliseconds() || first.FreezeSeq != seq || seq != 1 {
		t.Fatalf("state after a DSQL freeze = %+v, seq %d (%v)", first, seq, err)
	}
	left, frozen, err := Remaining(ctx, pool, registry, 7)
	if err != nil || !frozen || left <= 5*time.Minute {
		t.Fatalf("Remaining = %s, %v (%v), want more than five minutes", left, frozen, err)
	}
	if _, err := Armed(ctx, pool, registry, 7, "a"); !errors.Is(err, ErrNotFrozen) || !strings.Contains(err.Error(), "frozen too recently") {
		t.Fatalf("Armed right after a DSQL freeze = %v, want ErrNotFrozen naming the wait", err)
	}
	time.Sleep(5 * time.Millisecond)
	if again := freeze(t, pool, forma.EnginePostgreSQL, registry, 7); again != seq {
		t.Fatalf("a re-run of a raised fence answered freeze %d, want %d", again, seq)
	}
	if again, _ := Read(ctx, pool, registry, 7); again.FrozenAt != first.FrozenAt || again.DrainMillis != first.DrainMillis {
		t.Fatalf("a re-run moved the freeze: %+v, was %+v", again, first)
	}

	seq8 := freeze(t, pool, forma.EnginePostgreSQL, registry, 8)
	if _, err := Armed(ctx, pool, registry, 8, "a"); !errors.Is(err, ErrNotFrozen) || !strings.Contains(err.Error(), "no backfill pass") {
		t.Fatalf("Armed before a backfill pass = %v, want ErrNotFrozen naming the pass", err)
	}
	commit(t, pool, func(ctx context.Context, tx Execer) error { return MarkBackfilled(ctx, tx, registry, 8, seq8, "a") })
	if got, err := Armed(ctx, pool, registry, 8, "a"); err != nil || got != seq8 {
		t.Fatalf("a drained PostgreSQL freeze with a pass = %d, %v; want freeze %d", got, err, seq8)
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
	seq := freeze(t, pool, forma.EnginePostgreSQL, registry, 7)
	commit(t, pool, func(ctx context.Context, tx Execer) error { return MarkVerified(ctx, tx, registry, 7, 3) })
	commit(t, pool, func(ctx context.Context, tx Execer) error { return Activate(ctx, tx, registry, 7, 4, seq) })
	if s, _ := Read(ctx, pool, registry, 7); s.Frozen() || s.WriterFloor != 4 || s.VerifiedGeneration != 3 {
		t.Fatalf("after the activation: %+v", s)
	}
	seq = freeze(t, pool, forma.EnginePostgreSQL, registry, 7)
	commit(t, pool, func(ctx context.Context, tx Execer) error { return Activate(ctx, tx, registry, 7, 2, seq) })
	if s, _ := Read(ctx, pool, registry, 7); s.WriterFloor != 4 {
		t.Fatalf("an activation lowered the floor: %+v", s)
	}
	freeze(t, pool, forma.EnginePostgreSQL, registry, 7)
	commit(t, pool, func(ctx context.Context, tx Execer) error {
		released, err := Release(ctx, tx, registry, 7)
		if err == nil && !released {
			err = errors.New("Release of a raised fence reported none")
		}
		return err
	})
	if s, _ := Read(ctx, pool, registry, 7); s.Frozen() || s.WriterFloor != 4 || s.VerifiedGeneration != 3 {
		t.Fatalf("after the release: %+v", s)
	}
	commit(t, pool, func(ctx context.Context, tx Execer) error {
		released, err := Release(ctx, tx, registry, 7)
		if err == nil && released {
			err = errors.New("Release of a lowered fence reported one")
		}
		return err
	})
	all, err := ReadAll(ctx, pool, registry)
	if err != nil || len(all) != 1 || all[7].WriterFloor != 4 {
		t.Fatalf("ReadAll = %v (%v)", all, err)
	}
	missing := registry + "_missing"
	if _, err := ReadAll(ctx, pool, missing); err == nil || !strings.Contains(err.Error(), "run init-db") {
		t.Fatalf("ReadAll of a table that does not exist = %v, want the upgrade step", err)
	}
}

// TestActivateAndMarkBackfilledRequireTheFreezeTheyWereJudgedUnder
// (R2-F2): a pass and an activation each name the freeze they were judged
// under, and neither writes once that freeze is gone: lowered by a Release,
// or lowered and raised again, which starts a new freeze no pass has
// completed under.
func TestActivateAndMarkBackfilledRequireTheFreezeTheyWereJudgedUnder(t *testing.T) {
	pool, registry := stateFixture(t)
	ctx := context.Background()
	judged := freeze(t, pool, forma.EnginePostgreSQL, registry, 7)
	commit(t, pool, func(ctx context.Context, tx Execer) error { return MarkBackfilled(ctx, tx, registry, 7, judged, "a") })
	commit(t, pool, func(ctx context.Context, tx Execer) error { _, err := Release(ctx, tx, registry, 7); return err })
	refused := func(name string, write func(ctx context.Context, tx Execer) error) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := write(ctx, tx); !errors.Is(err, ErrNotFrozen) {
			t.Fatalf("%s = %v, want ErrNotFrozen", name, err)
		}
	}
	refused("Activate after a Release", func(ctx context.Context, tx Execer) error { return Activate(ctx, tx, registry, 7, 2, judged) })
	refused("MarkBackfilled after a Release", func(ctx context.Context, tx Execer) error { return MarkBackfilled(ctx, tx, registry, 7, judged, "a") })
	again := freeze(t, pool, forma.EnginePostgreSQL, registry, 7)
	if again != judged+1 {
		t.Fatalf("a freeze after a release answered freeze %d, want %d", again, judged+1)
	}
	refused("Activate under a later freeze", func(ctx context.Context, tx Execer) error { return Activate(ctx, tx, registry, 7, 2, judged) })
	if _, err := Armed(ctx, pool, registry, 7, "a"); !errors.Is(err, ErrNotFrozen) {
		t.Fatalf("Armed under a freeze no pass completed under = %v, want ErrNotFrozen", err)
	}
	if s, _ := Read(ctx, pool, registry, 7); !s.Frozen() || s.WriterFloor != 0 || s.BackfilledSeq != judged {
		t.Fatalf("a refused step wrote the state: %+v", s)
	}
}

// TestArmedRequiresThePassOverThePromotionsItActivates (R3-F2): a pass
// records the promotions it covered, and an activation is armed only by a
// pass over exactly the ones it activates. A pass over another declaration
// of the schema under the same freeze queued no row of a promotion it did
// not cover, so it arms neither a larger nor a smaller set; a later pass
// under the freeze replaces the record.
func TestArmedRequiresThePassOverThePromotionsItActivates(t *testing.T) {
	pool, registry := stateFixture(t)
	ctx := context.Background()
	seq := freeze(t, pool, forma.EnginePostgreSQL, registry, 7)
	commit(t, pool, func(ctx context.Context, tx Execer) error { return MarkBackfilled(ctx, tx, registry, 7, seq, "A") })
	for _, other := range []string{"A,B", "B", ""} {
		if _, err := Armed(ctx, pool, registry, 7, other); !errors.Is(err, ErrNotFrozen) || !strings.Contains(err.Error(), "covered the promotions [A]") {
			t.Fatalf("Armed for [%s] after a pass over [A] = %v, want ErrNotFrozen naming the pass", other, err)
		}
	}
	if got, err := Armed(ctx, pool, registry, 7, "A"); err != nil || got != seq {
		t.Fatalf("Armed for the promotions the pass covered = %d, %v; want freeze %d", got, err, seq)
	}
	commit(t, pool, func(ctx context.Context, tx Execer) error { return MarkBackfilled(ctx, tx, registry, 7, seq, "A,B") })
	if got, err := Armed(ctx, pool, registry, 7, "A,B"); err != nil || got != seq {
		t.Fatalf("Armed after a pass over [A,B] = %d, %v; want freeze %d", got, err, seq)
	}
	if _, err := Armed(ctx, pool, registry, 7, "A"); !errors.Is(err, ErrNotFrozen) {
		t.Fatalf("Armed for [A] after a later pass over [A,B] = %v, want ErrNotFrozen", err)
	}
}
