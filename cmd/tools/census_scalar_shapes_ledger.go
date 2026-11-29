package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// censusLoadedDeclarations is what the census needs of its registry beyond
// forma.SchemaRegistry: the content hash of each declaration it loaded. The
// generation-gated file registry answers it.
type censusLoadedDeclarations interface {
	LoadedContentHash(schemaID int16) (string, bool)
}

// errCensusNoLoadedHashes reports a registry that cannot say which
// declaration it loaded, so the census cannot prove it is the active one.
var errCensusNoLoadedHashes = errors.New("the schema registry does not record the content hash of the declarations it loaded")

// verifyActiveDeclarations refuses unless every registered schema's
// declaration the registry loaded is its active generation, byte for byte:
// its content hash, over the JSON Schema file and the attributes file, is
// the one the ledger records for the active generation, read in the
// census' own snapshot. The generation gate is not enough here. It admits a
// declaration older than the active generation, lacking the attributes
// apply-schema added since, and it judges no schema document. Records of
// such an attribute would be counted outside the census, and ancestry read
// from an older or newer document than the active one may place depths
// wrongly, so a census on that directory would read as complete when it is
// not (#922).
func verifyActiveDeclarations(ctx context.Context, q schemaledger.Querier, registry forma.SchemaRegistry, schemaTable string, schemas []string) error {
	loaded, ok := registry.(censusLoadedDeclarations)
	if !ok {
		return errCensusNoLoadedHashes
	}
	var problems []string
	for _, name := range schemas {
		problem, err := activeDeclarationProblem(ctx, q, registry, loaded, schemaTable, name)
		if err != nil {
			return err
		}
		if problem != "" {
			problems = append(problems, problem)
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s; run the census on the declarations apply-schema recorded last",
			strings.Join(problems, "; "))
	}
	return nil
}

// activeDeclarationProblem answers why schema name's loaded declaration is
// not its active generation, and "" when it is.
func activeDeclarationProblem(ctx context.Context, q schemaledger.Querier, registry forma.SchemaRegistry,
	loaded censusLoadedDeclarations, schemaTable, name string) (string, error) {
	schemaID, cache, err := registry.GetSchemaAttributeCacheByName(name)
	if err != nil {
		return "", fmt.Errorf("load attributes of schema %s: %w", name, err)
	}
	label := fmt.Sprintf("schema %s (id %d)", name, schemaID)
	hash, ok := loaded.LoadedContentHash(schemaID)
	if !ok {
		return "", fmt.Errorf("%s: %w", label, errCensusNoLoadedHashes)
	}
	gen, ok, err := schemaledger.ReadActive(ctx, q, schemaTable, schemaID)
	if err != nil {
		return "", fmt.Errorf("read the active generation of %s: %w", label, err)
	}
	if !ok {
		return label + " has no active generation (no baseline)", nil
	}
	if gen.Hash == hash {
		return "", nil
	}
	problem := fmt.Sprintf("%s: the schema directory's declaration is not active generation %d (its content hash differs)", label, gen.Number)
	if missing := undeclaredActiveAttributes(gen, cache); len(missing) > 0 {
		problem += "; the directory does not declare as active " + strings.Join(missing, ", ") +
			", which the active generation does, so their records would be counted outside the census"
	}
	return problem, nil
}

// undeclaredActiveAttributes names the attributes gen holds as active that
// cache, the declaration's active attributes, does not hold under the same
// id.
func undeclaredActiveAttributes(gen schemaledger.Generation, cache forma.SchemaAttributeCache) []string {
	declared := make(map[int16]bool, len(cache))
	for _, meta := range cache {
		declared[meta.AttributeID] = true
	}
	var missing []string
	for _, e := range gen.Entries {
		if !e.Retired && !declared[e.AttrID] {
			missing = append(missing, fmt.Sprintf("%s (id %d)", e.Name, e.AttrID))
		}
	}
	return missing
}
