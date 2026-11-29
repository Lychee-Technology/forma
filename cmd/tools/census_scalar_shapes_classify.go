package main

import (
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
)

// censusVerdict is what the census makes of a record at one index depth.
type censusVerdict int

const (
	// verdictAllowed: the attribute's ancestry allows the depth.
	verdictAllowed censusVerdict = iota
	// verdictAnomaly: the depth exceeds what the attribute's ArrayAncestors
	// allow, so the record is an element of an array stored under the scalar.
	verdictAnomaly
	// verdictUnknown: the metadata cannot say whether the depth is allowed.
	verdictUnknown
)

// censusAttr is one active scalar attribute and the index depth its
// metadata allows.
type censusAttr struct {
	schema   string
	schemaID int16
	name     string
	attrID   int16
	storage  string
	// allowed is the number of indices the attribute's ancestry allows: one
	// per declared array of objects. It is -1 when the registry did not
	// derive the ancestry and the attribute is not top-level, so no depth is
	// known (unknownReason says why).
	allowed       int
	unknownReason string
	// unionAncestor names an ancestor the ancestry counts as an array of
	// objects whose declared type is not plain "array" (an object-or-array
	// union the parser dropped, #923). A record in its object branch carries
	// one index fewer, so a record at exactly the allowed depth may be an
	// element under the scalar or a value in the array branch: unknown.
	unionAncestor string
	// documentArray is set when the schema document declares the attribute
	// itself an array: its attributes entry says scalar while the document
	// says array, as a pre-#204 attributes file does.
	documentArray bool
}

// classify answers the verdict for a record of the attribute at depth
// indices, depth > 0.
func (a censusAttr) classify(depth int) censusVerdict {
	switch {
	case a.allowed < 0:
		return verdictUnknown
	case depth > a.allowed:
		return verdictAnomaly
	case depth == a.allowed && a.unionAncestor != "":
		return verdictUnknown
	default:
		return verdictAllowed
	}
}

// reason explains an unknown verdict for the report.
func (a censusAttr) reason() string {
	if a.allowed < 0 {
		return a.unknownReason
	}
	return fmt.Sprintf("ancestor %s is an array of objects whose declared type is not plain \"array\" (a union, #923): a record at depth %d may be an element under the scalar in its object branch or a value in its array branch",
		a.unionAncestor, a.allowed)
}

// censusIndex is the census' view of the registry.
type censusIndex struct {
	// scalars maps schema id → attribute id → the attribute.
	scalars map[int16]map[int16]censusAttr
	// lists maps schema id → the ids of its active list attributes, whose
	// elements are not this census' concern.
	lists map[int16]map[int16]struct{}
	// schemas is every registered schema name, sorted.
	schemas []string
	// underived names the schemas whose ancestry the registry did not derive.
	underived                          []string
	scalarCount, knownCount, listCount int
}

// classifyCensusAttributes reads, for every registered schema, the active
// attributes and the depth each scalar's ArrayAncestors allows. Retired
// attributes are not in the active cache: the read never reads their rows.
func classifyCensusAttributes(registry forma.SchemaRegistry) (censusIndex, error) {
	index := censusIndex{
		scalars: make(map[int16]map[int16]censusAttr),
		lists:   make(map[int16]map[int16]struct{}),
		schemas: append([]string(nil), registry.ListSchemas()...),
	}
	sort.Strings(index.schemas)
	for _, schemaName := range index.schemas {
		schemaID, cache, err := registry.GetSchemaAttributeCacheByName(schemaName)
		if err != nil {
			return censusIndex{}, fmt.Errorf("load attributes of schema %s: %w", schemaName, err)
		}
		// A schema registered without a document has no properties to read;
		// its ancestry is then not derived either.
		var doc censusDocument
		if _, schema, err := registry.GetSchemaByName(schemaName); err == nil {
			doc = newCensusDocument(schema)
		}
		index.addSchema(schemaName, schemaID, cache, doc)
	}
	return index, nil
}

func (index *censusIndex) addSchema(schemaName string, schemaID int16, cache forma.SchemaAttributeCache, doc censusDocument) {
	reason, derived := underivedReason(schemaName, cache, doc.properties)
	if !derived {
		index.underived = append(index.underived, schemaName)
	}
	index.scalars[schemaID] = make(map[int16]censusAttr)
	index.lists[schemaID] = make(map[int16]struct{})
	for name, meta := range cache {
		if meta.ValueType == forma.ValueTypeList {
			index.lists[schemaID][meta.AttributeID] = struct{}{}
			index.listCount++
			continue
		}
		attr := censusAttr{
			schema: schemaName, schemaID: schemaID, name: name, attrID: meta.AttributeID,
			storage: censusStorage(meta), documentArray: doc.declaresArrayAt(name),
		}
		switch {
		case meta.ArrayAncestors != nil:
			attr.allowed = len(meta.ArrayAncestors)
			attr.unionAncestor = doc.unionAncestorOf(meta.ArrayAncestors)
		case !strings.Contains(name, "."):
			// A top-level attribute has no ancestor, derived or not: the
			// write path's own rule (scalarShapePlaced) reads it so.
			attr.allowed = 0
		default:
			attr.allowed, attr.unknownReason = -1, reason
		}
		index.scalarCount++
		if attr.allowed >= 0 {
			index.knownCount++
		}
		index.scalars[schemaID][meta.AttributeID] = attr
	}
}

// underivedReason reports whether the registry derived the schema's
// ancestry and, when it did not, why, naming the attributes the registry
// marked unresolved (#937).
func underivedReason(schemaName string, cache forma.SchemaAttributeCache, properties map[string]*forma.PropertySchema) (string, bool) {
	var unresolved []string
	derived := false
	for name, meta := range cache {
		if meta.ArrayAncestors != nil {
			derived = true
		}
		if meta.ArrayAncestryUnresolved {
			unresolved = append(unresolved, name)
		}
	}
	if derived || len(cache) == 0 {
		return "", true
	}
	if properties == nil {
		return fmt.Sprintf("schema %s has no schema document, so the registry did not derive its array ancestry", schemaName), false
	}
	sort.Strings(unresolved)
	if len(unresolved) == 0 {
		return fmt.Sprintf("the registry did not derive schema %s's array ancestry", schemaName), false
	}
	return fmt.Sprintf("the registry did not derive schema %s's array ancestry: its document does not resolve %s",
		schemaName, strings.Join(unresolved, ", ")), false
}

// censusStorage names where the attribute's scalar value lives.
func censusStorage(meta forma.AttributeMetadata) string {
	if meta.ColumnBinding == nil {
		return "eav"
	}
	return "main:" + string(meta.ColumnBinding.ColumnName)
}
