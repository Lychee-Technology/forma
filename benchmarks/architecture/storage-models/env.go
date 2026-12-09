package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresImage pins the server by digest. It is PostgreSQL 16.16.
const PostgresImage = "postgres@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a"

// SchemaName is the one logical schema every database holds.
const SchemaName = "ent"

// serverSettings are the non-default server parameters of every run.
// synchronous_commit is set per run: see protocol.md on the host's fsync rate.
var serverSettings = []string{
	"shared_buffers=2GB", "max_wal_size=16GB", "checkpoint_timeout=30min", "work_mem=16MB",
	"maintenance_work_mem=1GB", "max_connections=100", "shared_preload_libraries=pg_stat_statements",
	"track_io_timing=on", "max_parallel_maintenance_workers=4", "full_page_writes=off",
	"pg_stat_statements.track_utility=off", "pg_stat_statements.max=10000",
}

// Env is one disposable PostgreSQL container and the tools to prepare it.
type Env struct {
	Container  string
	Port       int
	SyncCommit string // "on" or "off"
	Tools      string // path of the forma-tools binary built from the pinned commit
	Pool       *pgxpool.Pool
}

func run(ctx context.Context, name string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// DSN is the connection string of the container's database.
func (e *Env) DSN() string {
	return fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/postgres?sslmode=disable", e.Port)
}

// Start removes any container of the same name, starts a fresh server and
// opens the pool. Every repetition starts from an empty data directory.
func (e *Env) Start(ctx context.Context) error {
	_, _ = run(ctx, "docker", "rm", "-f", "-v", e.Container)
	args := []string{"run", "-d", "--name", e.Container, "--shm-size=2g", "-e", "POSTGRES_PASSWORD=postgres",
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", e.Port), PostgresImage}
	for _, s := range append(serverSettings, "synchronous_commit="+e.SyncCommit) {
		args = append(args, "-c", s)
	}
	if _, err := run(ctx, "docker", args...); err != nil {
		return err
	}
	return e.connect(ctx)
}

func (e *Env) connect(ctx context.Context) error {
	cfg, err := pgxpool.ParseConfig(e.DSN())
	if err != nil {
		return fmt.Errorf("parse DSN: %w", err)
	}
	cfg.MaxConns = 64
	deadline := time.Now().Add(2 * time.Minute)
	for {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				// The image restarts the server once after initdb; make sure it stays up.
				time.Sleep(2 * time.Second)
				if err = pool.Ping(ctx); err == nil {
					e.Pool = pool
					_, err = pool.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
					if err != nil {
						return fmt.Errorf("create pg_stat_statements: %w", err)
					}
					return nil
				}
			}
			pool.Close()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("server in container %s did not accept connections: %w", e.Container, err)
		}
		time.Sleep(time.Second)
	}
}

// Restart restarts the server, emptying shared_buffers. The host page cache
// and the ZFS ARC below the container are outside this harness's control.
func (e *Env) Restart(ctx context.Context) error {
	e.Pool.Close()
	if _, err := run(ctx, "docker", "restart", e.Container); err != nil {
		return err
	}
	return e.connect(ctx)
}

// Stop removes the container and its data volume.
func (e *Env) Stop(ctx context.Context) {
	if e.Pool != nil {
		e.Pool.Close()
	}
	_, _ = run(ctx, "docker", "rm", "-f", "-v", e.Container)
}

func jsonType(a *AttrSpec) map[string]any {
	switch a.Kind {
	case KInt:
		return map[string]any{"type": "integer"}
	case KNum:
		return map[string]any{"type": "number"}
	case KBool:
		return map[string]any{"type": "boolean"}
	case KTime:
		return map[string]any{"type": "string", "format": "date-time"}
	case KUUID:
		return map[string]any{"type": "string", "format": "uuid"}
	}
	return map[string]any{"type": "string"}
}

func valueType(a *AttrSpec) string {
	if a.VT != "" {
		return a.VT
	}
	return a.Kind.String()
}

// WriteSchemaFiles writes the Forma schema and attribute files of p into dir.
func WriteSchemaFiles(dir string, p *Profile) error {
	props, attrs := map[string]any{}, map[string]any{}
	for i := range p.Attrs {
		a := &p.Attrs[i]
		switch a.Shape {
		case Scalar:
			props[a.Name] = jsonType(a)
			meta := map[string]any{"attributeID": a.ID, "valueType": valueType(a)}
			if a.Bound != "" {
				binding := map[string]any{"col_name": a.Bound}
				if a.Kind == KBool {
					binding["encoding"] = "bool_smallint"
				}
				meta["column_binding"] = binding
			}
			attrs[a.Name] = meta
		case List:
			props[a.Name] = map[string]any{"type": "array", "items": jsonType(a)}
			attrs[a.Name] = map[string]any{"attributeID": a.ID, "valueType": "list", "items_type": a.Kind.String()}
		case ObjList:
			fields := map[string]any{}
			for f := range a.Fields {
				fields[a.Fields[f].Name] = jsonType(&a.Fields[f])
				attrs[a.Name+"."+a.Fields[f].Name] = map[string]any{"attributeID": a.Fields[f].ID, "valueType": valueType(&a.Fields[f])}
			}
			props[a.Name] = map[string]any{"type": "array", "items": map[string]any{"type": "object", "properties": fields}}
		}
	}
	schema := map[string]any{
		"$schema": "https://json-schema.org/draft/2020-12/schema", "title": "Storage model spike entity",
		"type": "object", "properties": props,
		"x-forma-indexes": []any{
			map[string]any{"name": "due", "attributes": []string{"status", "due_at"}},
			map[string]any{"name": "tenant_amount", "attributes": []string{"tenant", "amount"}},
		},
		"x-forma-unique-keys": []any{map[string]any{"id": 1, "name": "tenant_ext_key", "attributes": []string{"tenant", "ext_key"}}},
	}
	for name, doc := range map[string]any{SchemaName + ".json": schema, SchemaName + "_attributes.json": attrs} {
		raw, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			return fmt.Errorf("encode %s: %w", name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
			return fmt.Errorf("write %s: %w", name, err)
		}
	}
	return nil
}

// SchemaDir writes p's schema files to a fresh temporary directory.
func SchemaDir(p *Profile) (string, error) {
	dir, err := os.MkdirTemp("", "storage-models-schema-")
	if err != nil {
		return "", fmt.Errorf("create schema directory: %w", err)
	}
	return dir, WriteSchemaFiles(dir, p)
}

// InitDB runs Forma's init-db against the container with p's schema files.
func (e *Env) InitDB(ctx context.Context, p *Profile) error {
	dir, err := SchemaDir(p)
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	_, err = run(ctx, e.Tools, "init-db", "--db-host", "127.0.0.1", "--db-port", strconv.Itoa(e.Port),
		"--db-name", "postgres", "--db-user", "postgres", "--db-password", "postgres", "--db-ssl-mode", "disable",
		"--schema-table", "schema_registry", "--eav-table", tEAV, "--entity-main-table", tMain,
		"--change-log-table", tLog, "--schema-dir", dir)
	return err
}
