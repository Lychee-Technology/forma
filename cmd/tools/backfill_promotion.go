package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lychee-technology/forma"

	"github.com/lychee-technology/forma/internal/bootstrap"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// promotionOptions is backfill-promotion's run beside the ledger options.
type promotionOptions struct {
	cleanup bool
	release bool
	engine  string
	run     eavpromote.Options
}

// runBackfillPromotion moves an EAV-to-bound promotion's values into the
// main column before apply-schema activates it, and with --cleanup removes
// them from eav_data once the new release runs (#742,
// docs/schema-evolution.md "EAV-to-bound promotion").
func runBackfillPromotion(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("backfill-promotion", flag.ContinueOnError)
	flags.SetOutput(os.Stdout)
	flags.Usage = func() {
		fmt.Println("Usage: forma-tools backfill-promotion --schema-dir <dir> [--schema <name>] [--dry-run] [options]")
		fmt.Println("       forma-tools backfill-promotion --release [--schema <name>] [options]")
		fmt.Println("       forma-tools backfill-promotion --cleanup [--adopt-retained] [--schema <name>] [--dry-run] [options]")
		fmt.Println("")
		fmt.Println("Without --cleanup: for each schema whose declaration in --schema-dir binds to a main column an attribute the")
		fmt.Println("active generation records EAV-only, fences the schema's writers: every write of the schema is refused from")
		fmt.Println("then on, and the run waits until each write that began before the fence has ended (on Aurora DSQL, its")
		fmt.Println("five-minute transaction limit). It then makes the column mirror the attribute's eav_data record on every row:")
		fmt.Println("the record's image is written where the column is NULL or holds another value, and the column is cleared where")
		fmt.Println("the row has no record. The records stay, and every row written is queued for the next flush. A record the")
		fmt.Println("column cannot hold losslessly is listed and left. It exits non-zero while any row does not mirror. The fence")
		fmt.Println("stays up until apply-schema activates the binding, which refuses unless the fence is up and every row mirrors,")
		fmt.Println("or until --release lowers it without activating anything.")
		fmt.Println("")
		fmt.Println("With --cleanup: for each attribute the active generation binds, deletes each eav_data record its column holds and")
		fmt.Println("lists each one it does not, which no read serves. A run that keeps none marks the active generation verified,")
		fmt.Println("which every data-plane process requires of a generation that binds an attribute. --adopt-retained also writes a")
		fmt.Println("record's image into a NULL column first, queuing the row for the next flush: for a promotion recorded before this")
		fmt.Println("tool existed, whose release read that record.")
		fmt.Println("")
		fmt.Println("Options:")
		flags.PrintDefaults()
	}
	var opts ledgerToolOptions
	var promo promotionOptions
	pg, portErr := registerLedgerFlags(flags, &opts)
	registerEntityMainFlag(flags, &opts, "Entity main table holding the promoted columns")
	registerEAVTableFlag(flags, &opts, "EAV data table holding the promoted attributes' records")
	registerPromotionChangeLogFlag(flags, &opts)
	flags.StringVar(&promo.engine, "db-engine", bootstrap.Env("DB_ENGINE", string(forma.EnginePostgreSQL)),
		fmt.Sprintf("database engine: %q or %q; it decides how the fence waits for writers and which row lock a page takes",
			forma.EnginePostgreSQL, forma.EngineAuroraDSQL))
	flags.BoolVar(&promo.cleanup, "cleanup", false, "Delete the eav_data records of bound attributes that their column holds, and list the others")
	flags.BoolVar(&promo.release, "release", false, "Lower the write fence of the selected schemas without activating any promotion")
	flags.BoolVar(&promo.run.Adopt, "adopt-retained", false, "With --cleanup, write a record's image into a NULL column before deleting the record")
	flags.IntVar(&promo.run.Batch, "batch-size", eavpromote.BatchSize, fmt.Sprintf("Rows each transaction judges and writes; at most %d, under Aurora DSQL's row limit", eavpromote.MaxBatchSize))
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse flags: %w", err)
	}
	if portErr != nil {
		return fmt.Errorf("resolve --db-port default: %w", portErr)
	}
	promo.run.DryRun = opts.dryRun
	engine := forma.DatabaseEngine(promo.engine)
	if err := engine.Validate(); err != nil {
		return fmt.Errorf("validate --db-engine: %w", err)
	}
	promo.run.Engine = engine.Resolved()
	if err := promo.validate(opts); err != nil {
		return err
	}
	pool, err := buildToolPostgresPool(ctx, pg.databaseConfig("DB_PASSWORD", toolPostgresPoolSettings{
		maxConnections: 2,
		timeout:        30 * time.Second,
	}))
	if err != nil {
		return fmt.Errorf("create connection pool: %w", err)
	}
	defer pool.Close()
	switch {
	case promo.release:
		return releasePromotions(ctx, pool, opts, os.Stdout)
	case promo.cleanup:
		return cleanupPromotions(ctx, pool, opts, promo.run, os.Stdout)
	}
	return backfillPromotions(ctx, pool, opts, promo.run, os.Stdout)
}

func (p promotionOptions) validate(opts ledgerToolOptions) error {
	switch {
	case p.release && (p.cleanup || p.run.Adopt || p.run.DryRun):
		return errors.New("--release takes none of --cleanup, --adopt-retained and --dry-run")
	case p.release:
		return nil
	case p.run.Adopt && !p.cleanup:
		return errors.New("--adopt-retained only applies with --cleanup")
	case !p.cleanup && opts.schemaDir == "":
		return errors.New("--schema-dir is required: the backfill moves the attributes its declaration binds")
	case opts.entityMain == "" || opts.eavTable == "":
		return errors.New("--entity-main-table and --eav-table are required")
	}
	return nil
}

// registerEAVTableFlag registers --eav-table with the default the other
// tools use.
func registerEAVTableFlag(flags *flag.FlagSet, opts *ledgerToolOptions, usage string) {
	flags.StringVar(&opts.eavTable, "eav-table", bootstrap.Env("EAV_TABLE", "eav_dev"), usage)
}

// registerPromotionChangeLogFlag registers --change-log-table with the
// default baseline-schema uses.
func registerPromotionChangeLogFlag(flags *flag.FlagSet, opts *ledgerToolOptions) {
	flags.StringVar(&opts.changeLog, "change-log-table", bootstrap.EnvAllowEmpty("CHANGE_LOG_TABLE", "change_log_dev"),
		"Change log table every row the run writes is queued for the next flush in")
}

func (opts ledgerToolOptions) promotionTables() eavpromote.Tables {
	return eavpromote.Tables{EntityMain: opts.entityMain, EAV: opts.eavTable, ChangeLog: opts.changeLog}
}

// backfillPromotions backfills every pending promotion of the selected
// schemas, then verifies each, and answers an error while any row does not
// mirror: on a dry run whenever one does not.
func backfillPromotions(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, run eavpromote.Options, out io.Writer) error {
	targets, err := pendingPromotions(ctx, pool, opts, out)
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		fmt.Fprintln(out, "No declaration binds an attribute its active generation records EAV-only; nothing to backfill.")
		return nil
	}
	var seqs map[int16]int64
	if !run.DryRun {
		if seqs, err = fencePromotions(ctx, pool, opts, run.Engine, targets, out); err != nil {
			return err
		}
	}
	var left int64
	unmirrored := make(map[int16]int64)
	for _, t := range targets {
		pass := run
		pass.Freeze = eavpromote.Freeze{Registry: opts.schemaTable, Seq: seqs[t.SchemaID]}
		report, err := eavpromote.Backfill(ctx, pool, opts.promotionTables(), t, pass)
		if err != nil {
			return fmt.Errorf("backfill %s: %w", t, err)
		}
		fmt.Fprintf(out, "%s: %s\n", t, report.Summary())
		if !run.DryRun {
			fmt.Fprintf(out, "  wrote %d image(s) into a NULL column, overwrote %d other value(s), cleared %d stray value(s)\n",
				report.Written[eavpromote.Missing], report.Written[eavpromote.Differs], report.Cleared)
			if report.Requeued > 0 {
				fmt.Fprintf(out, "  queued %d mirrored row(s) for the next flush: the attribute was retired, so their published copy lacks it\n",
					report.Requeued)
			}
			if report, err = eavpromote.Verify(ctx, pool, opts.promotionTables(), t); err != nil {
				return fmt.Errorf("verify %s: %w", t, err)
			}
		}
		printListed(out, report)
		if n := report.Unmirrored(); n > 0 {
			fmt.Fprintf(out, "  %d row(s) do not mirror the record: %s\n", n, report.Summary())
			left += n
			unmirrored[t.SchemaID] += n
		}
	}
	if err := recordPasses(ctx, pool, opts, targets, seqs, unmirrored); err != nil {
		return err
	}
	if left > 0 {
		return promotionLeft(left, run.DryRun)
	}
	fmt.Fprintln(out, "Every row mirrors its record: run apply-schema with this declaration, which activates the binding and lowers "+
		"the fence, then start the new release.")
	return nil
}

// recordPasses records the pass complete under each schema's freeze whose
// targets all mirror, naming the schema's targets it covered
// (markBackfilled). A dry run froze nothing and records nothing.
func recordPasses(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, targets []eavpromote.Target,
	seqs map[int16]int64, unmirrored map[int16]int64) error {
	covered := make(map[int16][]eavpromote.Target)
	for _, t := range targets {
		covered[t.SchemaID] = append(covered[t.SchemaID], t)
	}
	done := make(map[int16]bool)
	for _, t := range targets {
		seq, fenced := seqs[t.SchemaID]
		if !fenced || done[t.SchemaID] || unmirrored[t.SchemaID] > 0 {
			continue
		}
		done[t.SchemaID] = true
		if err := markBackfilled(ctx, pool, opts, t, seq, covered[t.SchemaID]); err != nil {
			return err
		}
	}
	return nil
}

// promotionLeft phrases the non-zero exit of a backfill.
func promotionLeft(left int64, dryRun bool) error {
	if dryRun {
		return fmt.Errorf("dry run: %d row(s) do not mirror their record; nothing was changed", left)
	}
	return fmt.Errorf("%d row(s) do not mirror their record, and the schema's writers stay fenced: repair each record listed as "+
		"one the column cannot hold (docs/schema-evolution.md, \"EAV-to-bound promotion\") and run backfill-promotion again, "+
		"or lower the fence with backfill-promotion --release", left)
}

// pendingPromotions answers the promotions each selected schema's
// declaration would activate (eavpromote.Pending). It refuses a declaration
// apply-schema refuses: a binding the ownership rule refuses names a column
// another attribute holds or held, whose values a backfill must not touch.
func pendingPromotions(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, out io.Writer) ([]eavpromote.Target, error) {
	schemas, err := selectRegisteredSchemas(ctx, pool, opts)
	if err != nil {
		return nil, err
	}
	var targets []eavpromote.Target
	for _, s := range schemas {
		decl, _, err := schemameta.ReadDeclaration(opts.schemaDir, s.name, s.id)
		if err != nil {
			return nil, fmt.Errorf("read the declaration of schema %s: %w", s.name, err)
		}
		active, ok, err := schemaledger.ReadActive(ctx, pool, opts.schemaTable, s.id)
		if err != nil {
			return nil, fmt.Errorf("read the active generation of schema %s: %w", s.name, err)
		}
		if !ok {
			fmt.Fprintf(out, "Schema %s (id %d) has no active generation; skipped (run baseline-schema first)\n", s.name, s.id)
			continue
		}
		held, err := schemaledger.ReadHolders(ctx, pool, opts.schemaTable, s.id)
		if err != nil {
			return nil, fmt.Errorf("read the recorded column bindings of schema %s: %w", s.name, err)
		}
		plan := schemaledger.PlanApply(active, held, decl)
		if refusals := plan.Refusals(); len(refusals) > 0 {
			return nil, fmt.Errorf("apply-schema refuses the declaration of schema %s, so nothing was backfilled:\n  %s",
				s.name, strings.Join(refusals, "\n  "))
		}
		targets = append(targets, eavpromote.Pending(plan, active)...)
	}
	return targets, nil
}

// cleanupPromotions cleans up every attribute the selected schemas' active
// generations bind, and answers an error while a record the column does
// not hold is kept. A schema whose cleanup keeps none is marked verified at
// the generation it judged (markVerified).
func cleanupPromotions(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, run eavpromote.Options, out io.Writer) error {
	schemas, err := selectRegisteredSchemas(ctx, pool, opts)
	if err != nil {
		return err
	}
	var kept int64
	for _, s := range schemas {
		active, ok, err := schemaledger.ReadActive(ctx, pool, opts.schemaTable, s.id)
		if err != nil {
			return fmt.Errorf("read the active generation of schema %s: %w", s.name, err)
		}
		if !ok {
			fmt.Fprintf(out, "Schema %s (id %d) has no active generation; skipped (run baseline-schema first)\n", s.name, s.id)
			continue
		}
		n, err := cleanupSchema(ctx, pool, opts, run, s.name, active, out)
		if err != nil {
			return err
		}
		kept += n
		if n == 0 && !run.DryRun {
			if err := markVerified(ctx, pool, opts, s, active, out); err != nil {
				return err
			}
		}
	}
	if kept > 0 {
		return fmt.Errorf("%d retained record(s) the column does not hold were kept, and no read serves them: decide each row's value "+
			"and write it through the API (an update or an Unset replaces the record), then run backfill-promotion --cleanup again; "+
			"until a run keeps none, the generation stays unverified and no data-plane process of this release starts on it", kept)
	}
	fmt.Fprintln(out, "No retained record is left that its column does not hold.")
	return nil
}

// cleanupSchema cleans up one schema's bound attributes and counts the
// records it keeps, those of an attribute bound to a system column
// included: no backfill can move one into the column (eavpromote.Aliased).
func cleanupSchema(ctx context.Context, pool *pgxpool.Pool, opts ledgerToolOptions, run eavpromote.Options,
	name string, active schemaledger.Generation, out io.Writer) (int64, error) {
	held, err := schemaledger.ReadHolders(ctx, pool, opts.schemaTable, active.SchemaID)
	if err != nil {
		return 0, fmt.Errorf("read the recorded column bindings of schema %s: %w", name, err)
	}
	var kept int64
	for _, t := range eavpromote.Bound(name, active, held) {
		report, err := eavpromote.Cleanup(ctx, pool, opts.promotionTables(), t, run)
		if err != nil {
			return 0, fmt.Errorf("clean up %s: %w", t, err)
		}
		if len(report.Judged) == 0 {
			continue
		}
		fmt.Fprintf(out, "%s: %s\n", t, report.Summary())
		if !run.DryRun {
			fmt.Fprintf(out, "  deleted the record(s) of %d row(s), adopted %d into a NULL column\n", report.Deleted, report.Written[eavpromote.Missing])
		}
		printListed(out, report)
		kept += report.Kept()
	}
	for _, t := range eavpromote.Aliased(name, active, held) {
		report, err := eavpromote.AliasRecords(ctx, pool, opts.promotionTables(), t)
		if err != nil {
			return 0, err
		}
		if report.Rows == 0 {
			continue
		}
		fmt.Fprintln(out, report)
		for _, id := range report.Listed {
			fmt.Fprintf(out, "  row %s\n", id)
		}
		kept += report.Rows
	}
	return kept, nil
}

func printListed(out io.Writer, report eavpromote.Report) {
	for _, k := range eavpromote.Kinds {
		listed := report.Listed[k]
		for _, v := range listed {
			fmt.Fprintf(out, "  %s\n", v.Describe())
		}
		if n := report.Judged[k]; n > int64(len(listed)) && len(listed) > 0 {
			fmt.Fprintf(out, "  ... and %d more row(s): %s\n", n-int64(len(listed)), k)
		}
	}
}
