package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/bootstrap"
)

// census-scalar-shapes counts the EAV records that hold an array element
// under a scalar attribute (#922). Before #696/#924 report-only update
// validation let ["a"] through to an EAV scalar, which stored it as an element
// record at array_indices "0" and read it back as ["a"]. The census is
// read-only: it classifies the stored records against the registry's
// attribute metadata and changes nothing; repair is out of its scope.

// censusDefaultExamples is how many sanitized example records the census
// prints for each attribute it reports.
const censusDefaultExamples = 5

// scalarShapeCensusOptions is what the census reads and how much it prints.
type scalarShapeCensusOptions struct {
	schemaTable string
	eavTable    string
	schemaDir   string
	examples    int
	// target names the database for the report's scope line: host, port and
	// database, never a credential.
	target string
}

// censusFindingsError reports that the census ran and found records to
// report, verified or unknown; runToolMain maps it to exit code 2, as
// manifest-reconcile does, so a script tells "found" (2) from "failed" (1).
type censusFindingsError struct {
	anomalies int64
	unknown   int64
}

func (e *censusFindingsError) Error() string {
	return fmt.Sprintf("scalar-shape census found %d verified anomalous record(s) and %d unknown record(s)", e.anomalies, e.unknown)
}

func (e *censusFindingsError) ExitCode() int { return 2 }

// censusDB is the surface the census needs: a read-only transaction.
// *pgxpool.Pool and pgxmock satisfy it.
type censusDB interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

func runCensusScalarShapes(ctx context.Context, args []string) error {
	return runCensusScalarShapesOut(ctx, args, os.Stdout)
}

func runCensusScalarShapesOut(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("census-scalar-shapes", flag.ContinueOnError)
	flags.SetOutput(out)
	flags.Usage = func() {
		fmt.Fprintln(out, "Usage: forma-tools census-scalar-shapes --schema-dir <dir> [options]")
		fmt.Fprintln(out, "")
		fmt.Fprintln(out, "Read-only census of EAV records holding an array element under a scalar attribute (#922).")
		fmt.Fprintln(out, "Exit status: 0 nothing found, 2 verified or unknown records reported, 1 the census did not run.")
		fmt.Fprintln(out, "")
		fmt.Fprintln(out, "Options:")
		flags.PrintDefaults()
	}

	// DB_PORT is --db-port's default, so a set but unparsable value is
	// refused even when the flag would override it (#600), after
	// flags.Parse so --help still prints usage.
	portDefault, portErr := bootstrap.EnvInt("DB_PORT", 5432)
	var pg postgresFlags
	pg.register(flags, postgresFlagOptions{
		hostFlag: "db-host", portFlag: "db-port", userFlag: "db-user",
		passwordFlag: "db-password", databaseFlag: "db-name", sslModeFlag: "db-ssl-mode",
		hostDefault:     bootstrap.Env("DB_HOST", "localhost"),
		portDefault:     portDefault,
		userDefault:     bootstrap.Env("DB_USER", "postgres"),
		passwordDefault: bootstrap.Env("DB_PASSWORD", "postgres"),
		databaseDefault: bootstrap.Env("DB_NAME", "forma"),
		sslModeDefault:  bootstrap.Env("DB_SSL_MODE", "disable"),
		hostUsage:       "database host", portUsage: "database port", userUsage: "database user",
		passwordUsage: "database password", databaseUsage: "database name", sslModeUsage: "database sslmode",
	})
	var opts scalarShapeCensusOptions
	flags.StringVar(&opts.schemaTable, "schema-table", bootstrap.Env("SCHEMA_TABLE", "schema_registry"), "schema registry table name")
	flags.StringVar(&opts.eavTable, "eav-table", bootstrap.Env("EAV_TABLE", "eav_dev"), "EAV data table name")
	flags.StringVar(&opts.schemaDir, "schema-dir", bootstrap.Env("SCHEMA_DIR", ""), "Directory containing the JSON schema files (required)")
	flags.IntVar(&opts.examples, "examples", censusDefaultExamples, "sanitized example records to print per reported attribute (0 for none)")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse flags: %w", err)
	}
	if portErr != nil {
		return fmt.Errorf("resolve --db-port default: %w", portErr)
	}
	if opts.schemaDir == "" {
		return fmt.Errorf("--schema-dir is required")
	}
	if opts.examples < 0 {
		return fmt.Errorf("--examples must not be negative, got %d", opts.examples)
	}
	opts.target = fmt.Sprintf("%s:%d/%s", pg.host, pg.port, pg.database)
	return censusScalarShapes(ctx, opts, pg.databaseConfig("DB_PASSWORD", toolPostgresPoolSettings{
		maxConnections: 2,
		timeout:        30 * time.Second,
	}), out)
}

// censusScalarShapes connects, loads the registry the data plane loads
// (the generation gate included) and runs the census. Every failure to
// reach the database or load the metadata is an error naming the target, so
// an environment the census could not read is never reported as holding no
// anomalies.
func censusScalarShapes(ctx context.Context, opts scalarShapeCensusOptions, dbConfig forma.DatabaseConfig, out io.Writer) error {
	pool, err := buildToolPostgresPool(ctx, dbConfig)
	if err != nil {
		return fmt.Errorf("census not performed: connect to %s: %w", opts.target, err)
	}
	defer pool.Close()

	registry, err := buildToolSchemaRegistry(ctx, pool, opts.schemaTable, opts.schemaDir)
	if err != nil {
		return fmt.Errorf("census not performed: load schemas of %s from %s: %w", opts.target, opts.schemaDir, err)
	}
	return runScalarShapeCensus(ctx, pool, registry, opts, out)
}

// runScalarShapeCensus classifies the registry's attributes, then, in one
// read-only repeatable-read transaction, verifies that the schemas registered
// are exactly the ones the registry loaded and that every declaration it
// classified is its schema's active generation, and reads the EAV table, so
// the checks, every count and every example come from the same snapshot,
// and prints the report. It answers a censusFindingsError when it reports any
// verified or unknown record.
func runScalarShapeCensus(ctx context.Context, db censusDB, registry forma.SchemaRegistry, opts scalarShapeCensusOptions, out io.Writer) error {
	index, err := classifyCensusAttributes(registry)
	if err != nil {
		return fmt.Errorf("census not performed: classify attributes: %w", err)
	}
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("census not performed: begin read-only transaction on %s: %w", opts.target, err)
	}
	// The transaction only reads; rolling it back ends it either way.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if err := verifyRegisteredSchemas(ctx, tx, registry, opts.schemaTable, index.schemas); err != nil {
		return fmt.Errorf("census not performed: verify the schemas registered on %s against the registry loaded from %s: %w", opts.target, opts.schemaDir, err)
	}
	if err := verifyActiveDeclarations(ctx, tx, registry, opts.schemaTable, index.schemas); err != nil {
		return fmt.Errorf("census not performed: verify schema directory %s against the active generations on %s: %w", opts.schemaDir, opts.target, err)
	}
	reader := censusReader{q: tx, eavTable: opts.eavTable, examples: opts.examples}
	result, err := reader.read(ctx, index)
	if err != nil {
		return fmt.Errorf("census not performed: read %s on %s: %w", opts.eavTable, opts.target, err)
	}
	printCensusReport(out, opts, index, result)
	if result.anomalies.records == 0 && result.unknown.records == 0 {
		return nil
	}
	return &censusFindingsError{anomalies: result.anomalies.records, unknown: result.unknown.records}
}
