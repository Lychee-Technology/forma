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
	"github.com/lychee-technology/forma/internal/promotion"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// retainedRepairOptions is what repair-retained acts on.
type retainedRepairOptions struct {
	promotionOptions
	deleteMirrored bool
	discardAliased bool
	keepColumn     bool
	keepRecord     bool
}

// runRepairRetained moves or removes the eav_data records a schema keeps
// under attributes its active generation binds to a main column (#742).
func runRepairRetained(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("repair-retained", flag.ContinueOnError)
	flags.SetOutput(os.Stdout)
	flags.Usage = func() {
		fmt.Println("Usage: forma-tools repair-retained --schema-dir <dir> --schema <name> [--dry-run] [--delete-mirrored] " +
			"[--keep-column | --keep-record] [options]")
		fmt.Println("")
		fmt.Println("Judges every eav_data record one schema keeps under an attribute its active generation binds to a main")
		fmt.Println("column. Every route reads such an attribute from its column alone, and a read refuses a row whose record")
		fmt.Println("its column does not hold, so:")
		fmt.Println("  - a record behind a NULL column is moved into it, losslessly or not at all, and the row is queued for")
		fmt.Println("    the next CDC flush: a release before apply-promotion recorded such a binding without a backfill;")
		fmt.Println("  - a record its column already holds is counted, and deleted with --delete-mirrored. Pass that only")
		fmt.Println("    once every process runs a declaration that binds the attribute: an older one reads the record;")
		fmt.Println("  - a record whose value differs from its column's, or that has no image to compare with it, is a")
		fmt.Println("    conflict: it is listed and left, the row stays refused, and no update can delete the record. Resolve")
		fmt.Println("    it with --keep-column, which deletes the record, or --keep-record, which moves its value into the")
		fmt.Println("    column and queues the row;")
		fmt.Println("  - a record behind a NULL column with no lossless image is listed and left;")
		fmt.Println("  - a record under a system-column alias is listed and left, or deleted with --discard-aliased;")
		fmt.Println("  - a record of a retired attribute is never moved: no flush exports the attribute, and declaring it")
		fmt.Println("    again republishes nothing. Declare it again with apply-schema first, then run this tool.")
		fmt.Println("It exits non-zero while it lists a record. Writers keep running: each page takes its rows' write locks.")
		fmt.Println("Run it with the schema directory the data plane runs, so the unique keys it maintains are the ones enforced.")
		fmt.Println("")
		fmt.Println("Options:")
		flags.PrintDefaults()
	}
	var opts retainedRepairOptions
	pg, engine, portErr := registerPromotionFlags(flags, &opts.promotionOptions)
	flags.BoolVar(&opts.deleteMirrored, "delete-mirrored", false, "Delete each record its column already holds")
	flags.BoolVar(&opts.discardAliased, "discard-aliased", false, "Delete each record under a system-column alias; its value is lost")
	flags.BoolVar(&opts.keepColumn, "keep-column", false, "Resolve each conflict for the column: delete the record; its value is lost")
	flags.BoolVar(&opts.keepRecord, "keep-record", false, "Resolve each conflict for the record: move its value into the column and queue the row")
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
	if opts.schemaDir == "" || opts.changeLog == "" {
		return errors.New("--schema-dir and --change-log-table are required")
	}
	if opts.keepColumn && opts.keepRecord {
		return errors.New("--keep-column and --keep-record are exclusive: a conflict keeps one of the two values")
	}
	pool, err := buildToolPostgresPool(ctx, pg.databaseConfig("DB_PASSWORD", toolPostgresPoolSettings{
		maxConnections: 2,
		timeout:        30 * time.Second,
	}))
	if err != nil {
		return fmt.Errorf("create connection pool: %w", err)
	}
	defer pool.Close()
	return repairRetained(ctx, pool, opts, os.Stdout)
}

// repairRetained is repair-retained on one schema (internal/promotion).
func repairRetained(ctx context.Context, pool *pgxpool.Pool, opts retainedRepairOptions, out io.Writer) error {
	schemas, err := selectRegisteredSchemas(ctx, pool, opts.ledgerToolOptions)
	if err != nil {
		return err
	}
	schema := schemas[0]
	repair := promotion.RepairOptions{
		Options: opts.run(out), DeleteMirrored: opts.deleteMirrored, DiscardAliased: opts.discardAliased, DryRun: opts.dryRun,
		KeepColumn: opts.keepColumn, KeepRecord: opts.keepRecord,
	}
	if !opts.dryRun {
		// The gated registry of --schema-dir: the declaration the data plane
		// runs, whose unique keys a moved value takes.
		repair.Registered, err = schemameta.NewFileSchemaRegistryContext(ctx, pool, opts.schemaTable, opts.schemaDir)
		if err != nil {
			return fmt.Errorf("load the active declaration from --schema-dir: %w", err)
		}
	}
	_, err = promotion.Repair(ctx, pool, repair, schema.name, schema.id)
	return err
}
