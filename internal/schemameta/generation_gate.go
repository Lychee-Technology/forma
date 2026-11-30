package schemameta

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// trackedRegistry is a registry the generation gate admitted (#733). It
// knows the generation each schema started on, so cdc-flush and cdc-init
// can tell when apply-schema records a new one mid-run
// (schemaledger.RequireUnchanged).
type trackedRegistry struct {
	*fileSchemaRegistry
	generations map[int16]int64
	// omitted is what each schema's declaration lacks of the active
	// attributes of the generation it started on (schemaledger.Omitted):
	// cdc-flush and cdc-init export nothing of such a schema.
	omitted map[int16][]string
	// hashes is the content hash of each schema's declaration as loaded,
	// over the bytes the registry parsed (schemaledger.ContentHash).
	hashes map[int16]string
}

// gateRegistry admits a loaded registry only when every schema it declares
// is the schema's active generation: a file edit or a restart cannot
// activate a declaration apply-schema did not record.
func gateRegistry(ctx context.Context, r *fileSchemaRegistry, decls []schemaledger.Declaration) (forma.SchemaRegistry, error) {
	admitted, err := schemaledger.Admit(ctx, r.pool, r.schemaTable, decls)
	if err != nil {
		return nil, fmt.Errorf("schema directory %s: %w", r.schemaDir, err)
	}
	hashes := make(map[int16]string, len(decls))
	for _, decl := range decls {
		hashes[decl.SchemaID] = decl.Hash
	}
	loaded := make(map[int16]int64, len(admitted))
	omitted := make(map[int16][]string, len(admitted))
	for id, a := range admitted {
		loaded[id], omitted[id] = a.Generation, a.Omitted
	}
	return &trackedRegistry{fileSchemaRegistry: r, generations: loaded, omitted: omitted, hashes: hashes}, nil
}

// OmittedAttributes implements schemaledger.Tracker.
func (r *trackedRegistry) OmittedAttributes(schemaID int16) []string {
	return r.omitted[schemaID]
}

// LoadedContentHash answers the content hash of the declaration the
// registry loaded for schemaID. The gate admits a declaration that lacks
// attributes the active generation added, and judges no schema document;
// a reader that must classify against the active declaration itself, such
// as census-scalar-shapes (#922), compares this hash with the active
// generation's.
func (r *trackedRegistry) LoadedContentHash(schemaID int16) (string, bool) {
	h, ok := r.hashes[schemaID]
	return h, ok
}

// LoadedGeneration implements schemaledger.Tracker.
func (r *trackedRegistry) LoadedGeneration(schemaID int16) (int64, bool) {
	n, ok := r.generations[schemaID]
	return n, ok
}

// ActiveGeneration implements schemaledger.Tracker.
func (r *trackedRegistry) ActiveGeneration(ctx context.Context, schemaID int16) (int64, bool, error) {
	n, ok, err := schemaledger.ReadPointer(ctx, r.pool, r.schemaTable, schemaID)
	if err != nil {
		return 0, false, fmt.Errorf("read the active generation of schema id %d: %w", schemaID, err)
	}
	return n, ok, nil
}

// NewControlPlaneSchemaRegistryContext is NewFileSchemaRegistryContext
// without the generation gate, for the control-plane tools that load a
// declaration the ledger does not hold yet, or report on one: init-db's
// declared-index and unique-key steps, and validate-schema-consistency. A
// guard test confines its callers; the data plane never uses it.
func NewControlPlaneSchemaRegistryContext(ctx context.Context, pool *pgxpool.Pool, schemaTable, schemaDir string) (forma.SchemaRegistry, error) {
	registry := newFileSchemaRegistry(pool, schemaTable, schemaDir)
	if _, err := registry.loadSchemasFromDB(ctx); err != nil {
		return nil, err
	}
	return registry, nil
}
