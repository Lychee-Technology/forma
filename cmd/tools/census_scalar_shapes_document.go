package main

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/lychee-technology/forma"
)

// censusDocument is a schema document as the census reads it: the parsed
// properties, and the raw document for the one thing the parser drops, a
// "type" given as a list (#923).
type censusDocument struct {
	properties map[string]*forma.PropertySchema
	raw        map[string]any
}

// newCensusDocument reads schema. A raw document that does not parse
// leaves raw nil, which reads every ancestor type the parser dropped as a
// possible union.
func newCensusDocument(schema forma.JSONSchema) censusDocument {
	doc := censusDocument{properties: schema.Properties}
	_ = json.Unmarshal([]byte(schema.Schema), &doc.raw)
	return doc
}

// unionAncestorsOf returns every one of ancestors that may be an object as
// well as an array, in their order, and nil when none may. The registry
// counts an ancestor an array of objects when it has items
// (arrayAncestorsOf), whatever its type, so one declared with no type, or
// with a list of types that includes "object", stores the object branch's
// records one index short. ["array", "null"] has no object branch. Where
// the raw document does not say (a $ref the census does not follow), the
// ancestor may be a union.
func (d censusDocument) unionAncestorsOf(ancestors []string) []string {
	var unions []string
	for _, ancestor := range ancestors {
		if prop := propertyAt(ancestor, d.properties); prop != nil && prop.Type == "array" {
			continue
		}
		types, ok := d.rawTypesAt(ancestor)
		if !ok || len(types) == 0 || slices.Contains(types, "object") {
			unions = append(unions, ancestor)
		}
	}
	return unions
}

// rawTypesAt returns the "type" the raw document declares at a dotted
// attribute path, as a list, stepping into an array's items as propertyAt
// does. It answers false when the path crosses a $ref or is not declared.
func (d censusDocument) rawTypesAt(name string) ([]string, bool) {
	node := d.raw
	for i, segment := range strings.Split(name, ".") {
		if i > 0 {
			if items, ok := node["items"].(map[string]any); ok {
				node = items
			}
		}
		if _, ref := node["$ref"]; ref {
			return nil, false
		}
		properties, _ := node["properties"].(map[string]any)
		next, ok := properties[segment].(map[string]any)
		if !ok {
			return nil, false
		}
		node = next
	}
	if _, ref := node["$ref"]; ref {
		return nil, false
	}
	switch t := node["type"].(type) {
	case string:
		return []string{t}, true
	case []any:
		types := make([]string, 0, len(t))
		for _, v := range t {
			if s, ok := v.(string); ok {
				types = append(types, s)
			}
		}
		return types, true
	default:
		return nil, true
	}
}

// declaresArrayAt reports whether the document declares name itself an
// array.
func (d censusDocument) declaresArrayAt(name string) bool {
	prop := propertyAt(name, d.properties)
	return prop != nil && (prop.Type == "array" || prop.Items != nil)
}

// propertyAt walks a dotted attribute path through the parsed document,
// stepping into an array's items as the registry does (an array index is
// not part of an attribute's name), and returns nil when a segment is not
// declared.
func propertyAt(name string, properties map[string]*forma.PropertySchema) *forma.PropertySchema {
	var prop *forma.PropertySchema
	for i, segment := range strings.Split(name, ".") {
		if i > 0 {
			if prop.Items != nil {
				prop = prop.Items
			}
			properties = prop.Properties
		}
		prop = properties[segment]
		if prop == nil {
			return nil
		}
	}
	return prop
}
