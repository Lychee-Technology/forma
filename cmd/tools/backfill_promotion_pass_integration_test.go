package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
)

// pausedPass is the pool a backfill pass runs on, with the test in control
// of one of its pages: the page's Begin, or with atCommit its Commit, waits
// until the test resumes it, once it has signalled that it got there.
type pausedPass struct {
	*pgxpool.Pool
	page     int
	atCommit bool
	begins   int
	reached  chan struct{}
	resume   chan struct{}
	resumed  sync.Once
}

// newPausedPass answers a pass paused at page; a test that fails before
// it resumes the page resumes it when it ends, so the pass's connection is
// returned before the pool closes.
func newPausedPass(t *testing.T, pool *pgxpool.Pool, page int, atCommit bool) *pausedPass {
	p := &pausedPass{Pool: pool, page: page, atCommit: atCommit, reached: make(chan struct{}), resume: make(chan struct{})}
	t.Cleanup(p.release)
	return p
}

func (p *pausedPass) release() { p.resumed.Do(func() { close(p.resume) }) }

func (p *pausedPass) Begin(ctx context.Context) (pgx.Tx, error) {
	p.begins++
	if p.begins == p.page && !p.atCommit {
		p.pause()
	}
	tx, err := p.Pool.Begin(ctx)
	if err != nil || p.begins != p.page || !p.atCommit {
		return tx, err
	}
	return pausedCommit{Tx: tx, pass: p}, nil
}

func (p *pausedPass) pause() {
	close(p.reached)
	<-p.resume
}

type pausedCommit struct {
	pgx.Tx
	pass *pausedPass
}

func (tx pausedCommit) Commit(ctx context.Context) error {
	tx.pass.pause()
	return tx.Tx.Commit(ctx)
}

// waitReached waits, bounded, until the pass's paused page got there.
func (p *pausedPass) waitReached(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case <-p.reached:
	case err := <-done:
		t.Fatalf("the pass ended before its paused page: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the pass never reached its paused page")
	}
}

// passFixture seeds three rows of schema orders, each with a status record,
// declares the promotion, and answers the rows in row-id order and the
// status promotion: a pass over it with a batch of one writes one page per
// row.
func passFixture(t *testing.T, lt *ledgerTarget) ([]uuid.UUID, eavpromote.Target) {
	t.Helper()
	var rows []uuid.UUID
	for _, status := range []string{"a", "b", "c"} {
		row := lt.seedMain(t, 100, nil)
		lt.seedRecord(t, row, 3, strp(status), nil)
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	lt.declare(t, promotionAfter...)
	targets, err := pendingPromotions(context.Background(), lt.pool, lt.promotionOpts(false), io.Discard)
	if err != nil {
		t.Fatalf("pending promotions: %v", err)
	}
	for _, target := range targets {
		if target.Meta.AttributeID == 3 {
			return rows, target
		}
	}
	t.Fatalf("pending promotions %v name no status", targets)
	return nil, eavpromote.Target{}
}

// startPass runs one backfill pass of target, a page per row, on pass under
// freeze seq, with engine's row lock.
func (lt *ledgerTarget) startPass(pass *pausedPass, target eavpromote.Target, engine forma.DatabaseEngine, seq int64) <-chan error {
	done := make(chan error, 1)
	opts := lt.promotionOpts(false)
	go func() {
		_, err := eavpromote.Backfill(context.Background(), pass, opts.promotionTables(), target, eavpromote.Options{Batch: 1, Engine: engine,
			Freeze: eavpromote.Freeze{Registry: opts.schemaTable, Seq: seq}})
		done <- err
	}()
	return done
}

// resumePass resumes the paused page and answers how the pass ended.
func resumePass(pass *pausedPass, done <-chan error) error {
	pass.release()
	return <-done
}

func requireStoppedPass(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, promotionstate.ErrNotFrozen) {
		t.Fatalf("a pass whose freeze ended before its next page = %v, want ErrNotFrozen", err)
	}
}

var passEngines = []forma.DatabaseEngine{forma.EnginePostgreSQL, forma.EngineAuroraDSQL}

// TestABackfillPassStopsOnceAnActivationLowersItsFreeze is the second pass
// across an activation (R4-F1). One pass completes and arms the apply; a
// second pass starts under the same freeze and is between its pages when
// the apply activates the binding. A writer on the new generation then
// stores a row's value in the bound column and deletes its record, as an
// update of a bound attribute does. The second pass's next page holds the
// freeze it started under, finds it lowered and writes nothing, so it
// never clears that value as a stray one. The row lock form of either
// engine takes the same hold first.
func TestABackfillPassStopsOnceAnActivationLowersItsFreeze(t *testing.T) {
	for _, engine := range passEngines {
		t.Run(string(engine), func(t *testing.T) {
			lt := newPromotionTarget(t)
			ctx := context.Background()
			rows, target := passFixture(t, lt)
			if out, err := lt.backfill(t, false); err != nil {
				t.Fatalf("the first pass: %v\n%s", err, out)
			}

			pass := newPausedPass(t, lt.pool, 2, false)
			done := lt.startPass(pass, target, engine, lt.state(t).FreezeSeq)
			pass.waitReached(t, done)
			lt.requireRecorded(t, 2)

			write, err := lt.beginWrite(t, 2, rows[1])
			if err != nil {
				t.Fatalf("a write on the new generation after the activation must pass the fence: %v", err)
			}
			lt.exec1Tx(t, write, fmt.Sprintf("UPDATE %s SET text_02 = 'written after' WHERE ltbase_row_id = $1",
				quoteIdentifier(lt.opts.entityMain)), rows[1])
			lt.exec1Tx(t, write, fmt.Sprintf("DELETE FROM %s WHERE row_id = $1 AND attr_id = 3", quoteIdentifier(lt.opts.eavTable)), rows[1])
			if err := write.Commit(ctx); err != nil {
				t.Fatalf("commit the write: %v", err)
			}

			err = resumePass(pass, done)
			if got := lt.column(t, rows[1], "text_02"); got != "written after" {
				t.Fatalf("text_02 = %q after the pass, want the value written after the activation (the pass answered %v)", got, err)
			}
			requireStoppedPass(t, err)
		})
	}
}

// TestABackfillPassStopsOnceAReleaseLowersItsFreeze: a --release while a
// pass is between its pages, and a writer on the EAV-only declaration then
// changing a record the pass has not reached. Whether the fence stays down
// or a freeze raises it again, the pass's next page finds the freeze it
// started under gone and writes nothing; the next pass, under the new
// freeze, mirrors the write and arms the apply.
func TestABackfillPassStopsOnceAReleaseLowersItsFreeze(t *testing.T) {
	for _, engine := range passEngines {
		for _, refreeze := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/refreeze=%t", engine, refreeze), func(t *testing.T) {
				lt := newPromotionTarget(t)
				ctx := context.Background()
				rows, target := passFixture(t, lt)
				seq, err := promotionstate.Freeze(ctx, lt.pool, forma.EnginePostgreSQL, lt.opts.schemaTable, 100)
				if err != nil {
					t.Fatalf("freeze: %v", err)
				}

				pass := newPausedPass(t, lt.pool, 2, false)
				done := lt.startPass(pass, target, engine, seq)
				pass.waitReached(t, done)
				var out bytes.Buffer
				if err := releasePromotions(ctx, lt.pool, lt.promotionOpts(false), &out); err != nil {
					t.Fatalf("release during the pass: %v\n%s", err, out.String())
				}
				write, err := lt.beginWrite(t, 1, rows[1])
				if err != nil {
					t.Fatalf("a write after the release must pass the fence: %v", err)
				}
				lt.exec1Tx(t, write, fmt.Sprintf("UPDATE %s SET value_text = 'changed' WHERE row_id = $1 AND attr_id = 3",
					quoteIdentifier(lt.opts.eavTable)), rows[1])
				if err := write.Commit(ctx); err != nil {
					t.Fatalf("commit the write: %v", err)
				}
				if refreeze {
					if _, err := promotionstate.Freeze(ctx, lt.pool, forma.EnginePostgreSQL, lt.opts.schemaTable, 100); err != nil {
						t.Fatalf("freeze again: %v", err)
					}
				}

				err = resumePass(pass, done)
				if got := lt.column(t, rows[1], "text_02"); got != "NULL" {
					t.Fatalf("text_02 = %q: a page of the released pass wrote (the pass answered %v)", got, err)
				}
				requireStoppedPass(t, err)
				if out, err := lt.backfill(t, false); err != nil {
					t.Fatalf("the next pass: %v\n%s", err, out)
				}
				if got := lt.column(t, rows[1], "text_02"); got != "changed" {
					t.Fatalf("text_02 = %q after the next pass, want the write's value", got)
				}
				lt.requireRecorded(t, 2)
			})
		}
	}
}

// TestAnActivationWaitsForTheBackfillPageInFlight: on PostgreSQL a page
// holds its freeze until it commits, and the apply takes the same state
// row before it judges a row, so an apply that starts while a page is
// uncommitted waits for it, then judges what it wrote and activates.
func TestAnActivationWaitsForTheBackfillPageInFlight(t *testing.T) {
	lt := newPromotionTarget(t)
	ctx := context.Background()
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("open"), nil)
	lt.declare(t, promotionAfter...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("the first pass: %v\n%s", err, out)
	}
	targets, err := pendingPromotions(ctx, lt.pool, lt.promotionOpts(false), io.Discard)
	if err != nil || len(targets) != 2 {
		t.Fatalf("pending promotions = %v, %v", targets, err)
	}

	pass := newPausedPass(t, lt.pool, 1, true)
	done := lt.startPass(pass, targets[1], forma.EnginePostgreSQL, lt.state(t).FreezeSeq)
	pass.waitReached(t, done)
	applied := make(chan error, 1)
	go func() {
		_, err := lt.apply(t, false)
		applied <- err
	}()
	lt.waitForLockWait(t, "freeze_seq = freeze_seq")
	select {
	case err := <-applied:
		t.Fatalf("the apply must wait for the page in flight, it ended: %v", err)
	default:
	}
	if err := resumePass(pass, done); err != nil {
		t.Fatalf("the pass in flight: %v", err)
	}
	if err := <-applied; err != nil {
		t.Fatalf("the apply after the page: %v", err)
	}
	if s := lt.state(t); s.Frozen() || s.WriterFloor != 2 || lt.active(t, 100).Number != 2 {
		t.Fatalf("after the page and the apply: %+v, generation %d", s, lt.active(t, 100).Number)
	}
}
