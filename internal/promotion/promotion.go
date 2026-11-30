// Package promotion binds an EAV-only attribute to a main column without
// losing a stored value (#742).
//
// Every route but one reads a column-bound attribute from its column alone:
// the CDC export, the PostgreSQL route's filters and sort keys, the unique
// keys. So a binding is recorded only once the column holds what eav_data
// holds, and never while a writer could still store the attribute in
// eav_data. Apply does that for one schema in one run:
//
//  1. freeze: no writer writes the schema, and apply-schema records nothing
//     for it (schemaledger, fence.go);
//  2. drain: wait until no write that began before the freeze can commit;
//  3. backfill: make each promoted column hold exactly the image of its
//     attribute's eav_data record on every row, a page of rows a
//     transaction (internal.BackfillPromotionPage);
//  4. activate: record the generation, lower the freeze and raise the
//     schema's writer floor, in one statement.
//
// The run owns one freeze from start to finish, so it has no hand-off to
// lose. Every page and the activation name the same freeze number, and each
// commits only while that freeze is the one in force: a page of a run whose
// freeze was aborted or taken over writes nothing, and a generation is never
// recorded over rows another step could have changed. A pass that refused
// nothing is therefore the verification the activation needs. Every row was
// read under its write lock and found mirrored, or written and read back,
// by a transaction that could not have committed had the freeze ended.
//
// Any failure after the freeze lowers it again: the previous generation
// stays active, its eav_data records are untouched, and what a page already
// wrote sits in columns nothing reads. The backfill never deletes a record
// and never changes a row's version: before activation no value any process
// reads has changed, and at activation the column holds the value every
// published copy of the row was exported from.
//
// Repair is the other half: the records a binding left behind (repair.go).
package promotion

import (
	"context"
	"fmt"
	"io"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// Options is what a promotion or a repair acts on.
type Options struct {
	// Registry is the schema registry table.
	Registry string
	// Tables names the entity tables. A repair needs ChangeLog too.
	Tables model.StorageTables
	// Engine is the engine every writer of the database runs: it decides
	// how a page locks rows and how a freeze excludes writers.
	Engine forma.DatabaseEngine
	// PageSize is how many rows one transaction judges, at most
	// internal.MaxRetainedPageRows.
	PageSize int
	// Out receives the run's report.
	Out io.Writer
	// DrainMillis is how old a freeze must be before it excludes every
	// writer. Resolve sets it from the engine; only a test that emulates
	// Aurora DSQL on PostgreSQL sets another value.
	DrainMillis int64
	// AfterPage, when set, runs after each page commits. Tests interleave
	// other work with a run through it.
	AfterPage func()
	// BeforeFreezeCommit, when set, runs inside the freeze's transaction
	// after its statement and before its commit: a test delays the commit
	// through it, and admits a writer in the meantime.
	BeforeFreezeCommit func()
}

// Resolve validates o and sets the engine's drain.
func (o *Options) Resolve() error {
	if err := o.Engine.Validate(); err != nil {
		return fmt.Errorf("validate the database engine: %w", err)
	}
	switch {
	case o.Registry == "":
		return fmt.Errorf("the schema registry table is required")
	case o.Tables.EntityMain == "" || o.Tables.EAVData == "":
		return fmt.Errorf("the entity main and EAV table names are required")
	case o.PageSize < 1 || o.PageSize > internal.MaxRetainedPageRows:
		return fmt.Errorf("page size %d is outside 1..%d", o.PageSize, internal.MaxRetainedPageRows)
	}
	if !o.advisoryLocks() && o.DrainMillis == 0 {
		o.DrainMillis = schemaledger.DSQLDrainMillis
	}
	return nil
}

// advisoryLocks says the engine excludes writers from a freeze by lock
// rather than by the freeze's age.
func (o Options) advisoryLocks() bool { return o.Engine.Resolved() == forma.EnginePostgreSQL }

// repository is the repository a run writes rows through: the engine's own
// row locks, and no promotion fence, since the run is what the fence makes
// room for.
func (o Options) repository(pool *pgxpool.Pool, opts ...internal.RepoOption) (*internal.DBPersistentRecordRepository, error) {
	locking, err := internal.WithDatabaseEngine(o.Engine)
	if err != nil {
		return nil, fmt.Errorf("select the row locking of the database engine: %w", err)
	}
	return internal.NewDBPersistentRecordRepository(pool, nil, append([]internal.RepoOption{locking}, opts...)...), nil
}

// TargetOf is a ledger entry as the attribute it binds.
func TargetOf(e schemaledger.Entry) internal.RetainedTarget {
	return internal.RetainedTarget{Name: e.Name, Meta: forma.AttributeMetadata{
		AttributeName: e.Name,
		AttributeID:   e.AttrID,
		ValueType:     e.ValueType,
		ColumnBinding: &forma.MainColumnBinding{ColumnName: e.Column, Encoding: e.Encoding},
	}}
}

// maxPageAttempts bounds how often a page is sent again after the database
// aborted it for a concurrent write (40001), which on Aurora DSQL is how a
// row lock is lost.
const maxPageAttempts = 5

// MaxListed bounds the records a pass lists; it counts every one.
const MaxListed = 50

// Totals is what a pass over a schema's rows did.
type Totals struct {
	Rows, Filled, Cleared, Mirrored, Deleted, Requeued int
	// Refused counts the records the pass left as found, and Listed names
	// the first MaxListed of them.
	Refused int
	Listed  []internal.RetainedRefusal
	// Pending names the first MaxListed records a census found a repair
	// would move.
	Pending []internal.RetainedRefusal
}

func (t *Totals) add(page internal.RetainedPage) {
	t.Rows += page.Rows
	t.Filled += page.Filled
	t.Cleared += page.Cleared
	t.Mirrored += page.Mirrored
	t.Deleted += page.Deleted
	t.Requeued += page.Requeued
	t.Refused += len(page.Refused)
	t.Listed = appendUpTo(t.Listed, page.Refused)
	t.Pending = appendUpTo(t.Pending, page.Pending)
}

func appendUpTo(listed, more []internal.RetainedRefusal) []internal.RetainedRefusal {
	room := max(MaxListed-len(listed), 0)
	return append(listed, more[:min(room, len(more))]...)
}

// PrintRefusals lists the refused records t names, and how many more it
// counted.
func (t Totals) PrintRefusals(out io.Writer) {
	for _, r := range t.Listed {
		fmt.Fprintf(out, "  %s\n", r)
	}
	if more := t.Refused - len(t.Listed); more > 0 {
		fmt.Fprintf(out, "  ... and %d more\n", more)
	}
}

// pageFunc runs one page starting after a row id.
type pageFunc func(ctx context.Context, after uuid.UUID) (internal.RetainedPage, error)

// passOver runs page over a schema's rows in row-id order. A page the
// database aborted for a concurrent write is sent again.
func passOver(ctx context.Context, pageSize int, afterPage func(), page pageFunc) (Totals, error) {
	var totals Totals
	after := uuid.Nil
	for {
		result, err := retryPage(ctx, after, page)
		if err != nil {
			return totals, err
		}
		totals.add(result)
		if afterPage != nil {
			afterPage()
		}
		if result.Rows < pageSize {
			return totals, nil
		}
		after = result.Last
	}
}

func retryPage(ctx context.Context, after uuid.UUID, page pageFunc) (internal.RetainedPage, error) {
	for attempt := 1; ; attempt++ {
		result, err := page(ctx, after)
		if err == nil || !forma.IsRetryable(err) || attempt == maxPageAttempts {
			return result, err
		}
	}
}

// inTx runs body in one transaction of pool and commits it.
func inTx[T any](ctx context.Context, pool *pgxpool.Pool, body func(tx schemaledger.Execer) (T, error)) (T, error) {
	var zero T
	tx, err := pool.Begin(ctx)
	if err != nil {
		return zero, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	result, err := body(tx)
	if err != nil {
		return zero, err
	}
	if err := tx.Commit(ctx); err != nil {
		return zero, fmt.Errorf("commit: %w", err)
	}
	return result, nil
}
