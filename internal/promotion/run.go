package promotion

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma/internal"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// Plan judges decl against its schema's active generation and answers the
// plan when promotions are all it changes. Any other change is
// apply-schema's: it is judged against stored data this package does not
// read (#842), and an apply is safe to send again without a freeze in
// between. A promotion the ledger rules refuse is refused here too
// (schemaledger.Judge, ownership.go).
func Plan(ctx context.Context, q schemaledger.Querier, registry string, decl schemaledger.Declaration) (schemaledger.Plan, error) {
	active, ok, err := schemaledger.ReadActive(ctx, q, registry, decl.SchemaID)
	if err != nil {
		return schemaledger.Plan{}, fmt.Errorf("read the active generation of schema %s: %w", decl.SchemaName, err)
	}
	if !ok {
		return schemaledger.Plan{}, fmt.Errorf("schema %s (id %d) has no active generation; run baseline-schema first", decl.SchemaName, decl.SchemaID)
	}
	held, err := schemaledger.ReadHolders(ctx, q, registry, decl.SchemaID)
	if err != nil {
		return schemaledger.Plan{}, fmt.Errorf("read the recorded column bindings of schema %s: %w", decl.SchemaName, err)
	}
	return schemaledger.PlanApply(active, held, decl), nil
}

// Promotable answers why plan is not one Apply records, and nil when it is.
func Promotable(plan schemaledger.Plan) error {
	if refusals := plan.RefusalsBesidePromotions(); len(refusals) > 0 {
		return fmt.Errorf("refused %d change(s) of schema %s; nothing was frozen or recorded", len(refusals), plan.SchemaName)
	}
	promotions := plan.Promotions()
	switch {
	case len(promotions) == 0:
		return fmt.Errorf("the declaration of schema %s promotes no attribute; apply-schema records every other change", plan.SchemaName)
	case len(promotions) != len(plan.Changes):
		return fmt.Errorf("the declaration of schema %s changes %d attribute(s) besides the %d it promotes; "+
			"record those with apply-schema first, then promote", plan.SchemaName, len(plan.Changes)-len(promotions), len(promotions))
	}
	return nil
}

// run is one promotion of one schema.
type run struct {
	pool    *pgxpool.Pool
	repo    *internal.DBPersistentRecordRepository
	opts    Options
	plan    schemaledger.Plan
	targets []internal.RetainedTarget
}

func newRun(ctx context.Context, pool *pgxpool.Pool, opts Options, plan schemaledger.Plan) (*run, error) {
	if err := opts.Resolve(); err != nil {
		return nil, err
	}
	if err := Promotable(plan); err != nil {
		return nil, err
	}
	repo, err := opts.repository(pool)
	if err != nil {
		return nil, err
	}
	r := &run{pool: pool, repo: repo, opts: opts, plan: plan}
	attrIDs := make([]int16, 0, len(plan.Promotions()))
	for _, c := range plan.Promotions() {
		attrIDs = append(attrIDs, c.New.AttrID)
	}
	// A flush while an attribute was retired published its rows without it,
	// and declaring it again republished none of them: the backfill queues
	// the rows that hold it (internal.RetainedTarget.Republish).
	retired, err := schemaledger.EverRetired(ctx, pool, opts.Registry, plan.SchemaID, attrIDs)
	if err != nil {
		return nil, fmt.Errorf("read which promoted attributes of schema %s were once retired: %w", plan.SchemaName, err)
	}
	for _, c := range plan.Promotions() {
		target := TargetOf(c.New)
		target.Republish = retired[c.New.AttrID]
		r.targets = append(r.targets, target)
	}
	return r, nil
}

func (r *run) request(after uuid.UUID, hold func(ctx context.Context, tx pgx.Tx) error) internal.RetainedPageRequest {
	return internal.RetainedPageRequest{SchemaID: r.plan.SchemaID, After: after, Limit: r.opts.PageSize, Targets: r.targets, Hold: hold}
}

// DryRun judges every row of plan's schema without freezing or writing, and
// answers an error when a record has no lossless image. Writers are
// running, so the counts are a preview, not a verdict.
func DryRun(ctx context.Context, pool *pgxpool.Pool, opts Options, plan schemaledger.Plan) error {
	r, err := newRun(ctx, pool, opts, plan)
	if err != nil {
		return err
	}
	totals, err := passOver(ctx, opts.PageSize, nil, func(ctx context.Context, after uuid.UUID) (internal.RetainedPage, error) {
		return internal.PromotionCensusPage(ctx, pool, opts.Tables, r.request(after, nil))
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(opts.Out, "Dry run over %d row(s): %d value(s) to move, %d already in their column, %d column value(s) with no record to clear, "+
		"%d row(s) of a once-retired attribute to queue for the next flush.\n",
		totals.Rows, totals.Filled, totals.Mirrored, totals.Cleared, totals.Requeued)
	if totals.Refused > 0 {
		fmt.Fprintf(opts.Out, "%d record(s) have no lossless image in their column:\n", totals.Refused)
		totals.PrintRefusals(opts.Out)
		return fmt.Errorf("%d record(s) cannot be promoted as stored; repair them through the API, then run again", totals.Refused)
	}
	fmt.Fprintln(opts.Out, "Dry run: nothing was frozen, written or recorded.")
	return nil
}

// Apply promotes plan's schema: freeze, drain, backfill, activate. Any
// failure after the freeze lowers it again, so the schema is never left
// frozen by a run that is still able to say so; a run that died leaves the
// freeze to Abort or to the next run, which takes it over.
func Apply(ctx context.Context, pool *pgxpool.Pool, opts Options, plan schemaledger.Plan) error {
	r, err := newRun(ctx, pool, opts, plan)
	if err != nil {
		return err
	}
	pending, err := inTx(ctx, pool, func(tx schemaledger.Execer) (schemaledger.PendingFreeze, error) {
		pending, err := schemaledger.BeginFreeze(ctx, tx, opts.Registry, plan.SchemaID, plan.From, opts.advisoryLocks())
		if err == nil && opts.BeforeFreezeCommit != nil {
			opts.BeforeFreezeCommit()
		}
		return pending, err
	})
	if err != nil {
		return fmt.Errorf("freeze schema %s: %w", plan.SchemaName, err)
	}
	fmt.Fprintf(opts.Out, "Froze the writes of schema %s (id %d) under generation %d (freeze %d).\n",
		plan.SchemaName, plan.SchemaID, plan.From, pending.Seq)
	// The drain starts in a transaction begun after the freeze committed,
	// so it is measured from no earlier than the moment writers could see
	// the freeze (schemaledger.PendingFreeze.StartDrain).
	freeze, err := inTx(ctx, pool, func(tx schemaledger.Execer) (schemaledger.Freeze, error) {
		return pending.StartDrain(ctx, tx, opts.Registry)
	})
	if err != nil {
		err = fmt.Errorf("start the drain of schema %s: %w", plan.SchemaName, err)
		return errors.Join(err, r.lower(ctx, pending, pending.Seq))
	}
	if err := r.backfillAndActivate(ctx, freeze); err != nil {
		return errors.Join(err, r.lower(ctx, freeze, freeze.Seq))
	}
	return nil
}

// releaser is a freeze this run can lower: a pending one or one whose
// drain started.
type releaser interface {
	Release(ctx context.Context, tx schemaledger.Execer, registry string) (bool, error)
}

func (r *run) backfillAndActivate(ctx context.Context, freeze schemaledger.Freeze) error {
	if err := r.drain(ctx, freeze); err != nil {
		return err
	}
	hold := func(ctx context.Context, tx pgx.Tx) error {
		return freeze.Hold(ctx, tx, r.opts.Registry, r.opts.DrainMillis)
	}
	totals, err := passOver(ctx, r.opts.PageSize, r.opts.AfterPage, func(ctx context.Context, after uuid.UUID) (internal.RetainedPage, error) {
		return r.repo.BackfillPromotionPage(ctx, r.opts.Tables, r.request(after, hold))
	})
	if err != nil {
		return fmt.Errorf("backfill schema %s: %w", r.plan.SchemaName, err)
	}
	fmt.Fprintf(r.opts.Out, "Backfilled %d row(s): moved %d value(s), found %d already in their column, cleared %d column value(s) with no record, "+
		"queued %d row(s) of a once-retired attribute for the next flush.\n",
		totals.Rows, totals.Filled, totals.Mirrored, totals.Cleared, totals.Requeued)
	if totals.Refused > 0 {
		fmt.Fprintf(r.opts.Out, "%d record(s) have no lossless image in their column:\n", totals.Refused)
		totals.PrintRefusals(r.opts.Out)
		return fmt.Errorf("%d record(s) of schema %s cannot be promoted as stored, so no generation was recorded; "+
			"repair them through the API, then run again", totals.Refused, r.plan.SchemaName)
	}
	return r.activate(ctx, freeze)
}

// drain waits until the freeze is old enough to exclude every writer: at
// once on PostgreSQL, where the freeze waited for them, and after Aurora
// DSQL's transaction limit there.
func (r *run) drain(ctx context.Context, freeze schemaledger.Freeze) error {
	for first := true; ; first = false {
		remaining, err := freeze.DrainRemaining(ctx, r.pool, r.opts.DrainMillis)
		if err != nil {
			return fmt.Errorf("wait for the writes in flight on schema %s: %w", r.plan.SchemaName, err)
		}
		if remaining == 0 {
			return nil
		}
		if first {
			fmt.Fprintf(r.opts.Out, "Waiting %s until no write that began before the freeze can still commit.\n",
				(time.Duration(remaining) * time.Millisecond).Round(time.Second))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for the writes in flight on schema %s: %w", r.plan.SchemaName, ctx.Err())
		case <-time.After(time.Duration(remaining) * time.Millisecond):
		}
	}
}

// activate records the plan as the next generation, lowers the freeze and
// raises the schema's writer floor, in one statement that names the freeze.
func (r *run) activate(ctx context.Context, freeze schemaledger.Freeze) error {
	rec := schemaledger.Record{SchemaID: r.plan.SchemaID, From: r.plan.From, Hash: r.plan.Hash, Entries: r.plan.Entries,
		RecordedBy: "apply-promotion", Warnings: r.plan.Warnings(), Activates: &freeze, DrainMillis: r.opts.DrainMillis}
	_, err := inTx(ctx, r.pool, func(tx schemaledger.Execer) (struct{}, error) {
		return struct{}{}, schemaledger.Write(ctx, tx, r.opts.Registry, rec)
	})
	if err != nil {
		return fmt.Errorf("record generation %d of schema %s: %w", rec.Number(), r.plan.SchemaName, err)
	}
	fmt.Fprintf(r.opts.Out, "Recorded generation %d of schema %s and lowered the freeze. Roll the data plane onto the promoted "+
		"declaration: a process still on generation %d or earlier is refused every write of the schema.\n",
		rec.Number(), r.plan.SchemaName, r.plan.From)
	return nil
}

// lower lowers the run's own freeze after a failure. It uses its own
// deadline, so a cancelled run still lowers it.
func (r *run) lower(ctx context.Context, freeze releaser, seq int64) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	lowered, err := inTx(ctx, r.pool, func(tx schemaledger.Execer) (bool, error) {
		return freeze.Release(ctx, tx, r.opts.Registry)
	})
	switch {
	case err != nil:
		return fmt.Errorf("schema %s is still frozen: lowering freeze %d failed, run apply-promotion --abort: %w", r.plan.SchemaName, seq, err)
	case lowered:
		fmt.Fprintf(r.opts.Out, "Lowered the freeze of schema %s: generation %d is still active, its eav_data records are untouched, "+
			"and its writers write again.\n", r.plan.SchemaName, r.plan.From)
	default:
		fmt.Fprintf(r.opts.Out, "Freeze %d of schema %s was no longer in force (another run took it over, lowered it, or recorded a "+
			"generation), so this run lowered nothing.\n", seq, r.plan.SchemaName)
	}
	return nil
}

// Abort lowers whatever freeze schemaID is under and reports whether there
// was one: the remedy for a freeze a run that died left behind. A run still
// backfilling under it writes nothing more.
func Abort(ctx context.Context, pool *pgxpool.Pool, registry string, schemaID int16) (bool, error) {
	return inTx(ctx, pool, func(tx schemaledger.Execer) (bool, error) {
		return schemaledger.ReleaseAny(ctx, tx, registry, schemaID)
	})
}
