package factory

import (
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// writeFenceOf answers the EAV-to-bound promotion's write fence (#742) of
// the process. The generation each schema was loaded at is the one the
// factory's own generation gate admitted (meta), whatever registry the
// caller supplied: a caller's registry need not know its generations, and
// one that cannot say them must still be fenced. A schema the gate did not
// admit has no loaded generation, so a promotion's writer floor refuses its
// writes (promotionstate.Fence).
func writeFenceOf(cfg *forma.Config, meta *schemameta.MetadataCache) *promotionstate.Fence {
	return promotionstate.NewFence(cfg.Database.Engine, cfg.Database.TableNames.SchemaRegistry, meta.LoadedGeneration)
}

// requireAdmittedRegistry refuses a registry that serves a schema the
// factory's generation gate did not admit, or a declaration of one that
// the admitted generation does not contain (schemaledger.Contained), or
// that, as a schemaledger.Tracker, says it loaded another generation. The
// registry decides what a write stores: an EAV-only declaration of an
// attribute the admitted generation binds would write eav_data records
// that every route reads past, while the fence admits the write as one of
// the admitted generation. The gate admits only the schema directory's
// declarations, so a caller-supplied registry is held to them here.
func requireAdmittedRegistry(registry forma.SchemaRegistry, meta *schemameta.MetadataCache) error {
	tracker, _ := registry.(schemaledger.Tracker)
	names := append([]string(nil), registry.ListSchemas()...)
	sort.Strings(names)
	var problems []string
	for _, name := range names {
		id, cache, err := registry.GetSchemaAttributeCacheByName(name)
		if err != nil {
			return fmt.Errorf("read schema %s from the registry: %w", name, err)
		}
		label := fmt.Sprintf("schema %s (id %d)", name, id)
		gen, ok := meta.AdmittedGeneration(id)
		if !ok {
			problems = append(problems, label+": the generation gate admitted no declaration of it from the schema directory")
			continue
		}
		if tracker != nil {
			if loaded, ok := tracker.LoadedGeneration(id); !ok || loaded != gen.Number {
				problems = append(problems, fmt.Sprintf("%s: the registry loaded generation %d (known: %t), but the gate admitted generation %d",
					label, loaded, ok, gen.Number))
				continue
			}
		}
		decl := schemaledger.Declaration{SchemaName: name, SchemaID: id, Entries: schemaledger.EntriesOf(cache)}
		if found := schemaledger.Contained(decl, gen); len(found) > 0 {
			problems = append(problems, label+": "+strings.Join(found, "; "))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w: the registry must serve the generations the gate admitted:\n  %s",
			schemaledger.ErrNotActive, strings.Join(problems, "\n  "))
	}
	return nil
}
