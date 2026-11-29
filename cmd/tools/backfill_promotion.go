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

	"github.com/lychee-technology/forma/internal/bootstrap"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// promotionOptions is backfill-promotion's run beside the ledger options.
type promotionOptions struct {
	cleanup bool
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
		fmt.Println("       forma-tools backfill-promotion --cleanup [--adopt-retained] [--schema <name>] [--dry-run] [options]")
		fmt.Println("")
		fmt.Println("Without --cleanup: for each attribute the declaration in --schema-dir binds to a main column and the active")
		fmt.Println("generation records EAV-only, makes the column mirror the attribute's eav_data record on every row of the schema:")
		fmt.Println("the record's image is written where the column is NULL or holds another value, and the column is cleared where")
		fmt.Println("the row has no record. The records stay. A record the column cannot hold losslessly is listed and left. It exits")
		fmt.Println("non-zero while any row does not mirror, and apply-schema refuses the binding until every row does.")
		fmt.Println("Stop every writer of the schema first, and start only the new release after apply-schema: the tool cannot detect")
		fmt.Println("a running writer, and an old-release write after the backfill holds the apply back until it is backfilled too.")
		fmt.Println("")
		fmt.Println("With --cleanup: for each attribute the active generation binds, deletes each eav_data record its column holds and")
		fmt.Println("lists each one it does not, which no read serves. Run it once no process of a release on the EAV-only declaration")
		fmt.Println("runs. --adopt-retained also writes a record's image into a NULL column first: only for a promotion recorded before")
		fmt.Println("this tool existed, with every writer stopped.")
		fmt.Println("")
		fmt.Println("Options:")
		flags.PrintDefaults()
	}
	var opts ledgerToolOptions
	var promo promotionOptions
	pg, portErr := registerLedgerFlags(flags, &opts)
	registerEntityMainFlag(flags, &opts, "Entity main table holding the promoted columns")
	registerEAVTableFlag(flags, &opts, "EAV data table holding the promoted attributes' records")
	flags.BoolVar(&promo.cleanup, "cleanup", false, "Delete the eav_data records of bound attributes that their column holds, and list the others")
	flags.BoolVar(&promo.run.Adopt, "adopt-retained", false, "With --cleanup, write a record's image into a NULL column before deleting the record (stop every writer first)")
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
	if promo.cleanup {
		return cleanupPromotions(ctx, pool, opts, promo.run, os.Stdout)
	}
	return backfillPromotions(ctx, pool, opts, promo.run, os.Stdout)
}

func (p promotionOptions) validate(opts ledgerToolOptions) error {
	switch {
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

func (opts ledgerToolOptions) promotionTables() eavpromote.Tables {
	return eavpromote.Tables{EntityMain: opts.entityMain, EAV: opts.eavTable}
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
	var left int64
	for _, t := range targets {
		report, err := eavpromote.Backfill(ctx, pool, opts.promotionTables(), t, run)
		if err != nil {
			return fmt.Errorf("backfill %s: %w", t, err)
		}
		fmt.Fprintf(out, "%s: %s\n", t, report.Summary())
		if !run.DryRun {
			fmt.Fprintf(out, "  wrote %d image(s) into a NULL column, overwrote %d other value(s), cleared %d stray value(s)\n",
				report.Written[eavpromote.Missing], report.Written[eavpromote.Differs], report.Cleared)
			if report, err = eavpromote.Verify(ctx, pool, opts.promotionTables(), t); err != nil {
				return fmt.Errorf("verify %s: %w", t, err)
			}
		}
		printListed(out, report)
		if n := report.Unmirrored(); n > 0 {
			fmt.Fprintf(out, "  %d row(s) do not mirror the record: %s\n", n, report.Summary())
			left += n
		}
	}
	if left > 0 {
		return promotionLeft(left, run.DryRun)
	}
	fmt.Fprintln(out, "Every row mirrors its record: run apply-schema with this declaration, then start the new release.")
	return nil
}

// promotionLeft phrases the non-zero exit of a backfill.
func promotionLeft(left int64, dryRun bool) error {
	if dryRun {
		return fmt.Errorf("dry run: %d row(s) do not mirror their record; nothing was changed", left)
	}
	return fmt.Errorf("%d row(s) do not mirror their record: repair each record listed as one the column cannot hold "+
		"(docs/schema-evolution.md, \"EAV-to-bound promotion\"), stop any writer still running, and run backfill-promotion again", left)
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
// not hold is kept.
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
		for _, t := range eavpromote.Bound(s.name, active) {
			report, err := eavpromote.Cleanup(ctx, pool, opts.promotionTables(), t, run)
			if err != nil {
				return fmt.Errorf("clean up %s: %w", t, err)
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
	}
	if kept > 0 {
		return fmt.Errorf("%d retained record(s) the column does not hold were kept, and no read serves them: decide each row's value "+
			"and write it through the API (an update or an Unset replaces the record), then run backfill-promotion --cleanup again", kept)
	}
	fmt.Fprintln(out, "No retained record is left that its column does not hold.")
	return nil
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

// unbackfilledPromotions refuses each EAV-to-bound promotion of plan while
// a row of the schema does not mirror the attribute's eav_data record in
// the column (#742). It judges through backfill-promotion's own verdicts,
// in the transaction the apply records its generation in, so the apply
// refuses exactly while the backfill has work left. Without it the binding
// would activate over a NULL column on every row written before it, and
// every route would read those rows without the attribute. A binding the
// ownership rule refuses is not judged: its column belongs to another
// attribute, and the refusal already names it.
func unbackfilledPromotions(ctx context.Context, q eavpromote.Querier, opts ledgerToolOptions,
	active schemaledger.Generation, plan schemaledger.Plan) ([]string, error) {
	owned := make(map[int16]bool, len(plan.Columns))
	for _, c := range plan.Columns {
		owned[c.Entry.AttrID] = true
	}
	var refusals []string
	for _, t := range eavpromote.Pending(plan, active) {
		if owned[t.Meta.AttributeID] {
			continue
		}
		if opts.entityMain == "" || opts.eavTable == "" {
			return nil, fmt.Errorf("%s is an EAV-to-bound promotion, which apply-schema verifies against the stored data: "+
				"--entity-main-table and --eav-table are required", t)
		}
		report, err := eavpromote.Verify(ctx, q, opts.promotionTables(), t)
		if err != nil {
			return nil, fmt.Errorf("verify the backfill of %s: %w", t, err)
		}
		if n := report.Unmirrored(); n > 0 {
			refusals = append(refusals, fmt.Sprintf("%s: the EAV-to-bound promotion is refused while %d row(s) of %s do not mirror "+
				"the attribute's eav_data record in the column (%s); stop every writer of the schema, run forma-tools backfill-promotion "+
				"with this declaration and repair the rows it lists, then apply again", t, n, opts.entityMain, report.Summary()))
		}
	}
	return refusals, nil
}
