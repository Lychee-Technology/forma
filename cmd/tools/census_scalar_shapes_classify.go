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
	// unionAncestors names, outermost first, every ancestor the ancestry
	// counts as an array of objects whose declared type is not plain "array"
	// (an object-or-array union the parser dropped, #923). Each one in its
	// object branch stores one index fewer, so a legitimate record holds
	// between allowed-len(unionAncestors) and allowed indices, and a record
	// at any depth of that range other than its lowest may be an element
	// under the scalar or a legitimate value: unknown.
	unionAncestors []string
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
		// Past the depth every ancestor in its array branch allows.
		return verdictAnomaly
	case depth > a.minDepth():
		// A legitimate depth when enough unions take their array branch,
		// and an element under the scalar when enough take their object one.
		return verdictUnknown
	default:
		return verdictAllowed
	}
}

// minDepth is the fewest indices a legitimate record holds: every union
// ancestor in its object branch.
func (a censusAttr) minDepth() int {
	return a.allowed - len(a.unionAncestors)
}

// unresolved reports whether the metadata cannot place some depth of the
// attribute: its ancestry is not derived, or it has a union ancestor.
func (a censusAttr) unresolved() bool {
	return a.allowed < 0 || len(a.unionAncestors) > 0
}

// unknownDepths renders the depths classify answers unknown for: "all"
// when the ancestry is not derived, "lo-hi" or a single depth otherwise.
func (a censusAttr) unknownDepths() string {
	if a.allowed < 0 {
		return "all"
	}
	if lo := a.minDepth() + 1; lo < a.allowed {
		return fmt.Sprintf("%d-%d", lo, a.allowed)
	}
	return fmt.Sprint(a.allowed)
}

// reason explains an unknown verdict for the report.
func (a censusAttr) reason() string {
	if a.allowed < 0 {
		return a.unknownReason
	}
	return fmt.Sprintf("ancestor(s) %s: an array of objects whose declared type is not plain \"array\" (a union, #923) stores one index fewer in its object branch, so a record at depth %s may be an element under the scalar or a value at a depth its ancestry allows",
		strings.Join(a.unionAncestors, ", "), a.unknownDepths())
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
	underived []string
	// unresolved is every scalar attribute with a depth the metadata cannot
	// place, whether or not any record is stored at it, in schema then
	// attribute name order.
	unresolved             []censusAttr
	scalarCount, listCount int
}

// unresolvedCounts splits the unresolved attributes: those whose ancestry
// the registry did not derive, and those with a depth only a union ancestor
// leaves unknown. The scalars not counted in either have every depth placed.
func (index censusIndex) unresolvedCounts() (underived, union int) {
	for _, a := range index.unresolved {
		if a.allowed < 0 {
			underived++
		} else {
			union++
		}
	}
	return underived, union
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
	sort.Slice(index.unresolved, func(i, j int) bool {
		a, b := index.unresolved[i], index.unresolved[j]
		if a.schema != b.schema {
			return a.schema < b.schema
		}
		return a.name < b.name
	})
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
			attr.unionAncestors = doc.unionAncestorsOf(meta.ArrayAncestors)
		case !strings.Contains(name, "."):
			// A top-level attribute has no ancestor, derived or not: the
			// write path's own rule (scalarShapePlaced) reads it so.
			attr.allowed = 0
		default:
			attr.allowed, attr.unknownReason = -1, reason
		}
		index.scalarCount++
		if attr.unresolved() {
			index.unresolved = append(index.unresolved, attr)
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
