package production

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
	forma "github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/cdc"
	fedengine "github.com/lychee-technology/forma/internal/federated"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger/ledgertest"
	"github.com/lychee-technology/forma/internal/schemameta"
	"go.uber.org/zap"
)

// Env is one test's isolated slice of the shared cluster: its own Postgres
// database (standard production table names), S3 prefix, and in-memory
// DuckDB client.
type Env struct {
	T       *testing.T
	Cluster *Cluster

	RunID  string
	Seed   int64
	DBName string

	Pool     *pgxpool.Pool
	Tables   model.StorageTables
	Registry forma.SchemaRegistry
	// RegistryEpochs are the publication epochs read before Registry loaded
	// (loadRegistry); CDC runs and factory-built managers are given them.
	RegistryEpochs map[int16]int64
	Metadata       *schemameta.MetadataCache
	Duck           *fedengine.DuckDBClient
	DuckCfg        forma.DuckDBConfig
	S3Prefix       string
	CDC            cdc.CDCConfig

	// PublicationReaderWrap, when set before the Env's first query, decorates
	// the Protocol V2 publication reader the engine is built with — the seam
	// for observing or pausing a pass between its record read and its
	// generation's resolution. Same mutate-before-first-use pattern; nil
	// leaves the reader untouched.
	PublicationReaderWrap func(fedengine.PublicationReader) fedengine.PublicationReader
	// PublicationS3Wrap, when set before the Env's first query, decorates the
	// S3 client used by the Protocol V2 publication reader (manifest GetObject
	// and object-existence HeadObject probes). Same mutate-before-first-use
	// pattern; nil leaves the client untouched.
	PublicationS3Wrap func(PublicationS3Client) PublicationS3Client
	// HotLegReaderWrap, when set before the Env's first query, decorates the
	// pgx hot leg's reader of the hot keys and the page's hot rows — the seam
	// for running a writer inside a pgx pass, after its snapshot is taken and
	// before DuckDB scans (#856). Same mutate-before-first-use pattern.
	HotLegReaderWrap func(fedengine.HotLegReader) fedengine.HotLegReader

	logger *zap.Logger
	opts   envOptions

	// duckS3Access/duckS3Secret override the S3 credentials of the DuckDB
	// httpfs session only (ReopenDuckDBWithS3Creds); empty means the cluster
	// credentials. The Go S3 client and CDC config are never affected.
	duckS3Access string
	duckS3Secret string

	manager forma.EntityManager
	// routedManagers memoizes RoutedEntityManager's managers by strategy.
	routedManagers map[forma.RoutingStrategy]forma.EntityManager
	engine         *fedengine.DBFederatedQueryEngine
	breaker        *fedengine.CircuitBreaker
	events         []*Event
	eventSeq       int
	queryN         int
	queries        []*QueryResult
	lastDiff       *Diff
	rng            *rand.Rand
	genOrdinal     int
	provisionErr   error
	// inits is the report of each schema's latest real cdc-init (RunInit),
	// whose handoff the onboarding helpers of handoff.go check.
	inits map[int16]cdc.SchemaInit
	// epochPins are the publication epochs the Env's engines are built with
	// (publicationReader), loaded once per modeled process.
	epochPins map[int16]int64

	// postgresManager memoizes PostgresEntityManager's manager.
	postgresManager forma.EntityManager
}

// EnvOption customizes NewEnv.
type EnvOption func(*envOptions)

type envOptions struct {
	seed            *int64
	schemaDir       string
	minRecords      int
	maxAgeMs        int64
	duckMemoryMB    int
	duckThreads     int
	duckMaxConns    int
	breakerFailures int
	breakerCooldown time.Duration
	routing         forma.RoutingStrategy
	metricEmitter   forma.MetricEmitter
}

// WithSeed pins the per-test seed instead of deriving it from the cluster
// seed and test name.
func WithSeed(seed int64) EnvOption {
	return func(o *envOptions) { o.seed = &seed }
}

// WithSchemaDir loads fixture schemas from a custom directory instead of the
// bundled schemas/ fixtures.
func WithSchemaDir(dir string) EnvOption {
	return func(o *envOptions) { o.schemaDir = dir }
}

// WithFlushThresholds overrides the CDC flush thresholds (for #179). The
// default is MinRecords=1 so RunFlush always flushes.
func WithFlushThresholds(minRecords int, maxAgeMs int64) EnvOption {
	return func(o *envOptions) {
		o.minRecords = minRecords
		o.maxAgeMs = maxAgeMs
	}
}

// WithDuckMemoryMB overrides the per-test DuckDB memory limit (default 1024,
// lowered so parallel CI runs survive).
func WithDuckMemoryMB(mb int) EnvOption {
	return func(o *envOptions) { o.duckMemoryMB = mb }
}

// WithDuckThreads overrides the per-test DuckDB thread count (default 2,
// lowered so parallel CI runs survive). A measurement that must reflect a
// deployment sets the factory default, 4 (forma.DefaultConfig).
func WithDuckThreads(n int) EnvOption {
	return func(o *envOptions) { o.duckThreads = n }
}

// WithDuckMaxConnections overrides the per-test DuckDB connection pool size
// (default 2). Since #245 every pooled connection self-configures via the
// driver's per-connection init hook, so this is purely a pool-sizing knob —
// no pinning is needed for concurrent DuckDB queries.
func WithDuckMaxConnections(n int) EnvOption {
	return func(o *envOptions) { o.duckMaxConns = n }
}

// WithBreaker enables a circuit breaker on the federated engine (for #185).
func WithBreaker(maxFailures int, cooldown time.Duration) EnvOption {
	return func(o *envOptions) {
		o.breakerFailures = maxFailures
		o.breakerCooldown = cooldown
	}
}

// WithMetricEmitter hands the federated engine an embedder telemetry emitter
// (#423), so a scenario can assert what the engine emits (#634). Unset, the
// engine emits nothing, as in a factory build without Config.Metrics.Emitter.
func WithMetricEmitter(emitter forma.MetricEmitter) EnvOption {
	return func(o *envOptions) { o.metricEmitter = emitter }
}

// WithRoutingStrategy sets the engine routing strategy.
func WithRoutingStrategy(strategy forma.RoutingStrategy) EnvOption {
	return func(o *envOptions) { o.routing = strategy }
}

// NewEnv provisions a per-test environment on the shared cluster and
// registers cleanup. Cleanup registration order matters (LIFO): resource
// teardown is registered first so the artifact dump (registered second, in
// registerArtifactDump) runs while the database still exists.
func NewEnv(t *testing.T, c *Cluster, opts ...EnvOption) *Env {
	t.Helper()
	ctx := context.Background()

	options := envOptions{minRecords: 1, maxAgeMs: 3600000, duckMemoryMB: 1024, duckThreads: 2, duckMaxConns: 2}
	for _, opt := range opts {
		opt(&options)
	}

	e := &Env{
		T:       t,
		Cluster: c,
		RunID:   c.RunID + "/" + sanitizeName(t.Name()),
		Seed:    deriveSeed(c.Seed, t.Name(), options.seed),
		opts:    options,
		logger:  newEnvLogger(),
		Tables: model.StorageTables{
			EntityMain:     "entity_main",
			EAVData:        "eav_data",
			ChangeLog:      "change_log",
			SchemaRegistry: "schema_registry",
		},
	}

	seq := c.envSeq.Add(1)
	e.DBName = fmt.Sprintf("e2e_%d", seq)
	e.S3Prefix = fmt.Sprintf("e2e/%s/env%d", c.RunID, seq)

	// Cleanups are registered BEFORE provisioning so a provisioning failure
	// still produces run-specific diagnostic artifacts (the dump steps
	// tolerate unprovisioned resources). t.Cleanup runs even after Fatalf.
	t.Cleanup(func() { e.teardown(context.Background()) })
	e.registerArtifactDump()

	if err := e.provision(ctx); err != nil {
		e.provisionErr = err
		t.Fatalf("provision production env: %v (diagnostics under %s)", err, e.ArtifactsDir())
	}

	t.Logf("production env %s: db=%s prefix=s3://%s/%s seed=%d", e.RunID, e.DBName, c.Bucket, e.S3Prefix, e.Seed)
	return e
}

// initializePublicationRecords writes the UNPUBLISHED publication record of
// each of refs in one transaction, as init-db's registration does
// (cmd/tools/init_db_records.go). Writing a record is a transition only
// init-db may make in production (internal/publication's owners guard scans
// every non-test file), so the harness's test files install it
// (publication_records_test.go); a build without them fails provisioning.
var initializePublicationRecords = func(context.Context, *pgxpool.Pool, string, []SchemaRef) error {
	return errors.New("no publication record initializer is installed (publication_records_test.go)")
}

// provision creates the database, tables, fixture schemas, metadata caches,
// DuckDB client, and CDC config.
func (e *Env) provision(ctx context.Context) error {
	c := e.Cluster
	if _, err := c.Base.PGDB.ExecContext(ctx, "CREATE DATABASE "+e.DBName); err != nil {
		return fmt.Errorf("create database %s: %w", e.DBName, err)
	}

	pool, err := pgxpool.New(ctx, e.PGDSN())
	if err != nil {
		return fmt.Errorf("connect test database: %w", err)
	}
	e.Pool = pool

	if err := applyProductionDDL(ctx, pool); err != nil {
		return err
	}

	schemaDir := e.schemaDir()
	if err := RegisterSchemas(ctx, pool, DefaultSchemaFixtures()...); err != nil {
		return err
	}
	// init-db writes each schema's publication record in the registry
	// transaction; a new schema starts UNPUBLISHED and reads hot-only
	// (docs/publication-protocol-v2.md, "Lifecycle of the row").
	if err := initializePublicationRecords(ctx, pool, e.Tables.EntityMain, DefaultSchemaFixtures()); err != nil {
		return fmt.Errorf("initialize the fixtures' publication records: %w", err)
	}
	// init-db records generation 1 of each schema it registers (#733).
	if err := ledgertest.Seed(ctx, pool, e.Tables.SchemaRegistry, schemaDir); err != nil {
		return fmt.Errorf("record the fixtures' generation: %w", err)
	}

	registry, epochs, err := e.loadRegistry(ctx, pool, schemaDir)
	if err != nil {
		return fmt.Errorf("build schema registry: %w", err)
	}
	e.setRegistry(registry, epochs)
	if err := applyDeclaredIndexes(ctx, pool, e.Tables.EntityMain, registry); err != nil {
		return fmt.Errorf("provision database %s: %w", e.DBName, err)
	}

	metadata, err := schemameta.NewMetadataLoader(pool, e.Tables.SchemaRegistry, schemaDir).LoadMetadata(ctx)
	if err != nil {
		return fmt.Errorf("load schema metadata: %w", err)
	}
	e.Metadata = metadata

	if err := e.startDuckDB(); err != nil {
		return err
	}

	e.CDC = e.buildCDCConfig()
	return nil
}

func (e *Env) startDuckDB() error {
	c := e.Cluster
	access, secret := c.S3AccessKey, c.S3SecretKey
	if e.duckS3Access != "" {
		access = e.duckS3Access
	}
	if e.duckS3Secret != "" {
		secret = e.duckS3Secret
	}
	e.DuckCfg = forma.DuckDBConfig{
		Enabled:        true,
		DBPath:         ":memory:",
		MemoryLimitMB:  e.opts.duckMemoryMB,
		EnableS3:       true,
		EnableParquet:  true,
		S3Endpoint:     c.S3Endpoint,
		S3AccessKey:    access,
		S3SecretKey:    secret,
		S3Region:       c.S3Region,
		MaxConnections: e.opts.duckMaxConns,
		MaxParallelism: e.opts.duckThreads,
		QueryTimeout:   60 * time.Second,
		// The publication reader fetches manifests from, and DuckDB reads
		// the objects they list in, the cluster bucket.
		S3Bucket: c.Bucket,
	}
	e.DuckCfg.Routing.Strategy = e.opts.routing
	duck, err := fedengine.NewDuckDBClientContext(context.Background(), e.DuckCfg)
	if err != nil {
		return fmt.Errorf("start duckdb client: %w", err)
	}
	e.Duck = duck
	return nil
}

func (e *Env) buildCDCConfig() cdc.CDCConfig {
	c := e.Cluster
	pgPort, _ := strconv.Atoi(c.PGPort)
	cfg := cdc.CDCConfig{
		ChangeLogTable:    e.Tables.ChangeLog,
		EntityMainTable:   e.Tables.EntityMain,
		EAVDataTable:      e.Tables.EAVData,
		MinRecords:        e.opts.minRecords,
		MaxAgeMs:          e.opts.maxAgeMs,
		BatchSize:         10000,
		PGHost:            c.PGHost,
		PGPort:            pgPort,
		PGUser:            c.PGUser,
		PGPassword:        c.PGPassword,
		PGDB:              e.DBName,
		PGSSLMode:         c.PGSSLMode,
		DuckThreads:       2,
		DuckMemLimit:      "1GB",
		QueryTimeout:      2 * time.Minute,
		S3Bucket:          c.Bucket,
		S3Prefix:          e.S3Prefix,
		S3Endpoint:        c.S3Endpoint,
		S3Region:          c.S3Region,
		S3UsePath:         true,
		S3AccessKeyID:     c.S3AccessKey,
		S3SecretAccessKey: c.S3SecretKey,
		// The epochs read before e.Registry loaded (loadRegistry): every run
		// is given the registry they belong to.
		RegistryEpochs: e.RegistryEpochs,
		// The table cdc-flush and cdc-init name: a run's marks check the
		// promotion state beside it, whatever registry the run is given
		// (#742, R3-F1).
		SchemaRegistryTable: e.Tables.SchemaRegistry,
	}
	return cfg
}

// PGDSN returns the DSN of this Env's dedicated database.
func (e *Env) PGDSN() string {
	c := e.Cluster
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		c.PGUser, c.PGPassword, c.PGHost, c.PGPort, e.DBName, c.PGSSLMode)
}

// redactedPGDSN is the DSN with the password masked; on-disk artifacts must
// not expose externally supplied credentials (PRODUCTION_E2E_EXTERNAL_*).
func (e *Env) redactedPGDSN() string {
	c := e.Cluster
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		c.PGUser, redactedPassword, c.PGHost, c.PGPort, e.DBName, c.PGSSLMode)
}

const redactedPassword = "REDACTED"

// ParquetURI renders a bucket-relative object key as the s3:// URI DuckDB
// reads. The key is used verbatim, leading slash included: a manifest lists
// the object key byte for byte, and under an empty data prefix that key starts
// with "/" (manifestv2.Layout). Trimming the slash would name a sibling key
// the writer never produced.
func (e *Env) ParquetURI(key string) string {
	return fmt.Sprintf("s3://%s/%s", e.Cluster.Bucket, key)
}

// teardown releases per-test resources: DuckDB, the connection pool, the
// database (WITH FORCE, after pools are closed), and the S3 prefix. Under
// KEEP_E2E_ENV=1 everything is kept and connection info is printed.
func (e *Env) teardown(ctx context.Context) {
	if KeepEnv() {
		fmt.Printf("KEEP_E2E_ENV=1: keeping env %s\n  pg dsn:    %s\n  s3 prefix: s3://%s/%s\n",
			e.RunID, e.PGDSN(), e.Cluster.Bucket, e.S3Prefix)
		return
	}
	if e.Duck != nil {
		_ = e.Duck.Close()
		e.Duck = nil
	}
	if e.Pool != nil {
		e.Pool.Close()
		e.Pool = nil
	}
	if e.Cluster.Base.PGDB != nil {
		if _, err := e.Cluster.Base.PGDB.ExecContext(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", e.DBName)); err != nil {
			e.T.Logf("drop database %s: %v", e.DBName, err)
		}
	}
	e.deleteS3Prefix(ctx)
}

// deleteS3Prefix removes every object under the Env's S3 prefix.
func (e *Env) deleteS3Prefix(ctx context.Context) {
	keys, err := e.listS3Keys(ctx)
	if err != nil {
		e.T.Logf("list s3 prefix %s: %v", e.S3Prefix, err)
		return
	}
	for _, key := range keys {
		if _, err := e.Cluster.S3.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(e.Cluster.Bucket),
			Key:    aws.String(key),
		}); err != nil {
			e.T.Logf("delete s3 object %s: %v", key, err)
		}
	}
}

// listS3Keys returns all object keys under the Env's S3 prefix through the
// shared paginator, so a truncated page without a token fails the listing
// instead of passing as its end (#521).
func (e *Env) listS3Keys(ctx context.Context) ([]string, error) {
	keys, err := cdc.ListObjectKeys(ctx, e.Cluster.S3, e.Cluster.Bucket, e.S3Prefix+"/")
	if err != nil {
		return nil, fmt.Errorf("list env s3 keys: %w", err)
	}
	return keys, nil
}

func deriveSeed(clusterSeed int64, testName string, override *int64) int64 {
	if override != nil {
		return *override
	}
	h := fnv.New64a()
	fmt.Fprintf(h, "%d/%s", clusterSeed, testName)
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

func sanitizeName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		default:
			return '-'
		}
	}, name)
}

func newEnvLogger() *zap.Logger {
	if os.Getenv("E2E_VERBOSE") == "1" {
		logger, err := zap.NewDevelopment()
		if err == nil {
			return logger
		}
	}
	return zap.NewNop()
}
