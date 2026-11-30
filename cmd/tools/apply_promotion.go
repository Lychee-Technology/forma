package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal"
	"github.com/lychee-technology/forma/internal/bootstrap"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotion"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// promotionOptions is what apply-promotion and repair-retained act on.
type promotionOptions struct {
	ledgerToolOptions
	eavTable  string
	changeLog string
	engine    forma.DatabaseEngine
	pageSize  int
	// abort lowers a freeze an interrupted apply-promotion left.
	abort bool
	// drainMillis, afterPage and beforeFreezeCommit are promotion.Options'
	// test seams.
	drainMillis        int64
	afterPage          func()
	beforeFreezeCommit func()
}

func (o promotionOptions) run(out io.Writer) promotion.Options {
	return promotion.Options{
		Registry: o.schemaTable,
		Tables:   model.StorageTables{EntityMain: o.entityMain, EAVData: o.eavTable, ChangeLog: o.changeLog},
		Engine:   o.engine, PageSize: o.pageSize, Out: out, DrainMillis: o.drainMillis, AfterPage: o.afterPage,
		BeforeFreezeCommit: o.beforeFreezeCommit,
	}
}

func registerPromotionFlags(flags *flag.FlagSet, opts *promotionOptions) (*postgresFlags, *string, error) {
	pg, portErr := registerLedgerFlags(flags, &opts.ledgerToolOptions)
	registerEntityMainFlag(flags, &opts.ledgerToolOptions, "Entity main table whose columns are filled")
	flags.StringVar(&opts.eavTable, "eav-table", bootstrap.Env("EAV_TABLE", "eav_dev"), "EAV data table name")
	flags.StringVar(&opts.changeLog, "change-log-table", bootstrap.Env("CHANGE_LOG_TABLE", "change_log_dev"),
		"Change log table a row is queued in for the next flush")
	flags.IntVar(&opts.pageSize, "page-size", internal.MaxRetainedPageRows,
		fmt.Sprintf("Rows each transaction judges, at most %d (a page stays under Aurora DSQL's row limit a transaction)", internal.MaxRetainedPageRows))
	engine := flags.String("db-engine", bootstrap.Env("DB_ENGINE", string(forma.EnginePostgreSQL)),
		fmt.Sprintf("database engine every writer of the database runs: %q or %q", forma.EnginePostgreSQL, forma.EngineAuroraDSQL))
	return pg, engine, portErr
}

// resolve validates the options both tools share.
func (o *promotionOptions) resolve(engine string) error {
	o.engine = forma.DatabaseEngine(engine)
	if o.schema == "" {
		return errors.New("--schema is required: the tool acts on one schema a run")
	}
	run := o.run(io.Discard)
	return run.Resolve()
}

// runApplyPromotion records a declaration whose only changes bind EAV-only
// attributes to main columns, after moving their stored values (#742).
func runApplyPromotion(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("apply-promotion", flag.ContinueOnError)
	flags.SetOutput(os.Stdout)
	flags.Usage = func() {
		fmt.Println("Usage: forma-tools apply-promotion --schema-dir <dir> --schema <name> [--dry-run | --abort] [options]")
		fmt.Println("")
		fmt.Println("Records a declaration that binds EAV-only attributes of one schema to main columns, which apply-schema")
		fmt.Println("refuses: their stored values are in eav_data, and a bound attribute is read from its column alone.")
		fmt.Println("The run freezes the schema's writes, waits until no write that began before the freeze can still commit,")
		fmt.Println("makes each column hold exactly what eav_data holds for its attribute on every row, and then records the")
		fmt.Println("generation and lowers the freeze in one transaction. The eav_data records stay; repair-retained")
		fmt.Println("--delete-mirrored removes them once every process runs the promoted declaration.")
		fmt.Println("")
		fmt.Println("A record with no lossless image in its column is listed, nothing is recorded, and the freeze is lowered:")
		fmt.Println("the previous generation stays active and its data is as it was. Until the generation is recorded, reads")
		fmt.Println("are unaffected and writes of the schema are refused. A process still on the old declaration is refused")
		fmt.Println("every write of the schema afterwards: roll the data plane onto the new files as after apply-schema.")
		fmt.Println("A unique key over a promoted attribute was built from eav_data: the promoted declaration does not start")
		fmt.Println("until build-unique-keys has built it again from the column, so run that right after the promotion.")
		fmt.Println("--abort lowers a freeze an interrupted run left. --dry-run reports what a run would move, and freezes nothing.")
		fmt.Println("")
		fmt.Println("Options:")
		flags.PrintDefaults()
	}
	var opts promotionOptions
	pg, engine, portErr := registerPromotionFlags(flags, &opts)
	flags.BoolVar(&opts.abort, "abort", false, "Lower the schema's freeze without recording anything, and exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse flags: %w", err)
	}
	if portErr != nil {
		return fmt.Errorf("resolve --db-port default: %w", portErr)
	}
	if err := opts.resolve(*engine); err != nil {
		return err
	}
	if opts.schemaDir == "" && !opts.abort {
		return errors.New("--schema-dir is required")
	}
	pool, err := buildToolPostgresPool(ctx, pg.databaseConfig("DB_PASSWORD", toolPostgresPoolSettings{
		maxConnections: 2,
		timeout:        30 * time.Second,
	}))
	if err != nil {
		return fmt.Errorf("create connection pool: %w", err)
	}
	defer pool.Close()
	return applyPromotion(ctx, pool, opts, os.Stdout)
}

// applyPromotion is apply-promotion on one schema (internal/promotion).
func applyPromotion(ctx context.Context, pool *pgxpool.Pool, opts promotionOptions, out io.Writer) error {
	schemas, err := selectRegisteredSchemas(ctx, pool, opts.ledgerToolOptions)
	if err != nil {
		return err
	}
	schema := schemas[0]
	if opts.abort {
		return abortPromotion(ctx, pool, opts, schema, out)
	}
	decl, _, err := schemameta.ReadDeclaration(opts.schemaDir, schema.name, schema.id)
	if err != nil {
		return fmt.Errorf("read the declaration of schema %s: %w", schema.name, err)
	}
	plan, err := promotion.Plan(ctx, pool, opts.schemaTable, decl)
	if err != nil {
		return err
	}
	printApplyPlans(out, []schemaledger.Plan{plan})
	if refusals := plan.RefusalsBesidePromotions(); len(refusals) > 0 {
		fmt.Fprintln(out, "Refused:")
		for _, r := range refusals {
			fmt.Fprintf(out, "  %s\n", r)
		}
	}
	if opts.dryRun {
		return promotion.DryRun(ctx, pool, opts.run(out), plan)
	}
	return promotion.Apply(ctx, pool, opts.run(out), plan)
}

// abortPromotion lowers whatever freeze the schema is under.
func abortPromotion(ctx context.Context, pool *pgxpool.Pool, opts promotionOptions, schema registeredSchema, out io.Writer) error {
	lowered, err := promotion.Abort(ctx, pool, opts.schemaTable, schema.id)
	if err != nil {
		return fmt.Errorf("lower the freeze of schema %s: %w", schema.name, err)
	}
	if !lowered {
		fmt.Fprintf(out, "Schema %s (id %d) is not frozen; nothing to lower.\n", schema.name, schema.id)
		return nil
	}
	fmt.Fprintf(out, "Lowered the freeze of schema %s (id %d): its active generation is unchanged and its writers write again. "+
		"A run that was still backfilling writes nothing more.\n", schema.name, schema.id)
	return nil
}
