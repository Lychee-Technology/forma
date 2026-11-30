package factory

import (
	"fmt"
	"sort"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// requireGatedStorage refuses a schema registry that stores an attribute
// differently from the declaration the generation gate admitted (#742).
//
// The factory gates the declaration in Entity.SchemaDirectory, and the
// repository's promotion fence admits a write by the generation that gate
// answered. But the manager converts a document with the configured
// registry, which a caller may supply and which never went through the gate:
// one that still declares a promoted attribute EAV-only would store its
// values in eav_data, where no route reads them, under a generation the
// fence admits. So every attribute the registry declares, for a schema the
// gate admitted, must be in the gated declaration under the same id, type
// and binding. A schema the gate did not admit needs no check here: the
// fence knows no generation for it and refuses each write of it.
func requireGatedStorage(registry forma.SchemaRegistry, gated *schemameta.MetadataCache) error {
	names := registry.ListSchemas()
	sort.Strings(names)
	for _, name := range names {
		schemaID, declared, err := registry.GetSchemaAttributeCacheByName(name)
		if err != nil {
			return fmt.Errorf("read the attributes of schema %s: %w", name, err)
		}
		admitted, ok := gated.GetSchemaCacheByID(schemaID)
		if !ok {
			continue
		}
		if gatedName, _ := gated.GetSchemaName(schemaID); gatedName != name {
			return fmt.Errorf("schema id %d is %s in the registry and %s in the gated declaration", schemaID, name, gatedName)
		}
		if err := sameStorage(name, declared, admitted); err != nil {
			return err
		}
	}
	return nil
}

// sameStorage compares each active attribute of declared with admitted's.
func sameStorage(schema string, declared, admitted forma.SchemaAttributeCache) error {
	attrs := make([]string, 0, len(declared))
	for attr := range declared {
		attrs = append(attrs, attr)
	}
	sort.Strings(attrs)
	for _, attr := range attrs {
		meta := declared[attr]
		if meta.Retired {
			continue
		}
		gated, ok := admitted[attr]
		if !ok {
			return fmt.Errorf("schema %s attribute %s (id %d) is declared by the registry and not by the gated declaration, "+
				"so no generation says where it is stored", schema, attr, meta.AttributeID)
		}
		meta.AttributeName, gated.AttributeName = attr, attr
		want, got := schemaledger.EntryOf(gated), schemaledger.EntryOf(meta)
		if got != want {
			return fmt.Errorf("schema %s attribute %s: the registry declares %s, and the gated declaration %s; "+
				"a write through the registry would store it where the active generation does not read it",
				schema, attr, describeEntry(got), describeEntry(want))
		}
	}
	return nil
}

// describeEntry names what decides where an attribute is stored.
func describeEntry(e schemaledger.Entry) string {
	valueType := string(e.ValueType)
	if e.ItemsType != "" {
		valueType = fmt.Sprintf("list<%s>", e.ItemsType)
	}
	if e.Column == "" {
		return fmt.Sprintf("id %d %s EAV-only", e.AttrID, valueType)
	}
	return fmt.Sprintf("id %d %s bound to %s (%s)", e.AttrID, valueType, e.Column, e.Encoding)
}
