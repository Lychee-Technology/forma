package production

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotion"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemaledger/ledgertest"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// EvolveSchema swaps the Env's live schema metadata to the generation
// authored in newSchemaDir, modelling a production restart under updated
// metadata (#189). It rebuilds the registry (the write/flush path — parquet
// column shapes derive from it at export time) and the metadata cache (the
// read/oracle path) from newSchemaDir, then drops the memoized engine and
// EntityManager so their next use re-binds the new caches; the plan cache is
// discarded with the engine, matching a cold restart. The indexes the new
// generation declares are built first, as init-db would before that restart
// (#647). The circuit breaker is deliberately kept (mirroring Engine's
// ReopenDuckDB contract). Already written parquet and manifest state is
// untouched — a later flush under the new schema therefore produces a
// differently-shaped parquet generation, which is exactly the
// cross-generation state schema-evolution tests need.
//
// The new declaration is recorded as the next generation first, as an
// operator would record it before the restart (#733): a schema whose
// declaration only binds EAV-only attributes to main columns through
// apply-promotion, which backfills the columns under a freeze (#742), and
// every other schema through apply-schema. A change the D2 rules refuse fails
// here, and so does a declaration that promotes and changes something else
// at once, as both tools refuse it.
func (e *Env) EvolveSchema(ctx context.Context, newSchemaDir string) error {
	return e.evolveSchema(ctx, newSchemaDir, e.applyDeclarations)
}

// ForceEvolveSchema is EvolveSchema without the D2 rules. It models a
// deployment whose declaration changed before the generation gate existed,
// which is how the Phase 1 guard's tests (#732) read an object written under
// numeric through a bigint declaration.
func (e *Env) ForceEvolveSchema(ctx context.Context, newSchemaDir string) error {
	return e.evolveSchema(ctx, newSchemaDir, ledgertest.Force)
}

type recordFn func(ctx context.Context, pool *pgxpool.Pool, registry, schemaDir string) error

func (e *Env) evolveSchema(ctx context.Context, newSchemaDir string, record recordFn) error {
	if err := record(ctx, e.Pool, e.Tables.SchemaRegistry, newSchemaDir); err != nil {
		return fmt.Errorf("record the declaration in %s: %w", newSchemaDir, err)
	}
	registry, epochs, err := e.loadRegistry(ctx, e.Pool, newSchemaDir)
	if err != nil {
		return fmt.Errorf("evolve schema registry from %s: %w", newSchemaDir, err)
	}
	metadata, err := schemameta.NewMetadataLoader(e.Pool, e.Tables.SchemaRegistry, newSchemaDir).LoadMetadata(ctx)
	if err != nil {
		return fmt.Errorf("evolve schema metadata from %s: %w", newSchemaDir, err)
	}
	// A restart under new metadata follows an init-db run over the new
	// directory, which builds whatever indexes the new generation declares.
	if err := applyDeclaredIndexes(ctx, e.Pool, e.Tables.EntityMain, registry); err != nil {
		return fmt.Errorf("evolve schema from %s: %w", newSchemaDir, err)
	}

	e.setRegistry(registry, epochs)
	e.Metadata = metadata
	e.opts.schemaDir = newSchemaDir
	e.engine, e.epochPins = nil, nil
	e.manager = nil
	e.routedManagers = nil
	e.postgresManager = nil
	return nil
}

// applyDeclarations records schemaDir as an operator does: apply-promotion
// for each registered schema whose declaration differs from its active
// generation by promotions alone, then apply-schema for the rest. A promoted
// schema is unchanged by then, so apply-schema records nothing for it.
func (e *Env) applyDeclarations(ctx context.Context, pool *pgxpool.Pool, registry, schemaDir string) error {
	rows, err := pool.Query(ctx, fmt.Sprintf("SELECT schema_name, schema_id FROM %s ORDER BY schema_id", schemaledger.TablesFor(registry).Registry))
	if err != nil {
		return fmt.Errorf("read the schemas registered in %s: %w", registry, err)
	}
	type registered struct {
		name string
		id   int16
	}
	var schemas []registered
	for rows.Next() {
		var s registered
		if err := rows.Scan(&s.name, &s.id); err != nil {
			rows.Close()
			return fmt.Errorf("scan the schemas registered in %s: %w", registry, err)
		}
		schemas = append(schemas, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the schemas registered in %s: %w", registry, err)
	}
	for _, s := range schemas {
		if err := e.promoteSchema(ctx, pool, registry, schemaDir, s.name, s.id); err != nil {
			return err
		}
	}
	return ledgertest.Apply(ctx, pool, registry, schemaDir)
}

// promoteSchema runs apply-promotion on one schema when its declaration in
// schemaDir is one apply-promotion records, and nothing otherwise.
func (e *Env) promoteSchema(ctx context.Context, pool *pgxpool.Pool, registry, schemaDir, name string, id int16) error {
	decl, _, err := schemameta.ReadDeclaration(schemaDir, name, id)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the declaration of schema %s: %w", name, err)
	}
	// A schema with no generation is ledgertest.Apply's to seed.
	if _, baselined, err := schemaledger.ReadPointer(ctx, pool, registry, id); err != nil || !baselined {
		return err
	}
	plan, err := promotion.Plan(ctx, pool, registry, decl)
	if err != nil {
		return err
	}
	if promotion.Promotable(plan) != nil {
		return nil
	}
	var report strings.Builder
	if err := promotion.Apply(ctx, pool, e.PromotionOptions(&report), plan); err != nil {
		return fmt.Errorf("apply-promotion of schema %s: %w\n%s", name, err, report.String())
	}
	e.T.Logf("apply-promotion of schema %s:\n%s", name, report.String())
	return nil
}

// PromotionOptions is the Env's deployment as apply-promotion and
// repair-retained address it: its tables, the PostgreSQL engine its writers
// run, and a small page so a fixture spans several transactions.
func (e *Env) PromotionOptions(out *strings.Builder) promotion.Options {
	return promotion.Options{
		Registry: e.Tables.SchemaRegistry,
		Tables:   model.StorageTables{EntityMain: e.Tables.EntityMain, EAVData: e.Tables.EAVData, ChangeLog: e.Tables.ChangeLog},
		Engine:   forma.EnginePostgreSQL,
		PageSize: min(4, internal.MaxRetainedPageRows),
		Out:      out,
	}
}
