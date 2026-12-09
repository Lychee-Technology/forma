// Command storage-models is the disposable harness of the #956 architecture
// spike. It compares physical storage models for Forma entities and is not
// referenced by any production package.
package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Kind is the logical value type of a scalar.
type Kind int

// The logical scalar types the spike covers. They map onto Forma's text,
// bigint, numeric, bool, datetime and uuid value types.
const (
	KText Kind = iota
	KInt
	KNum
	KBool
	KTime
	KUUID
)

func (k Kind) String() string {
	return [...]string{"text", "bigint", "numeric", "bool", "datetime", "uuid"}[k]
}

// Val is one logical scalar. Text and uuid use S; bigint, bool (0/1) and
// datetime (epoch milliseconds) use I; numeric uses F.
type Val struct {
	K Kind
	S string
	I int64
	F float64
}

func (v Val) String() string {
	switch v.K {
	case KText, KUUID:
		return v.K.String() + ":" + strconv.Quote(v.S)
	case KNum:
		return "numeric:" + strconv.FormatFloat(v.F, 'g', -1, 64)
	default:
		return v.K.String() + ":" + strconv.FormatInt(v.I, 10)
	}
}

// Shape is how an attribute nests.
type Shape int

// Attribute shapes: a scalar, a list of scalars, or an array of flat objects.
const (
	Scalar Shape = iota
	List
	ObjList
)

// AttrValue is the logical value of one attribute. A present empty list has
// Shape List and no elements; it is distinct from an absent attribute.
type AttrValue struct {
	Shape Shape
	Sc    Val
	List  []Val
	Objs  []map[string]Val
}

// Entity is one logical entity: identity plus the attributes that are present.
type Entity struct {
	ID    string
	Attrs map[string]AttrValue
}

// Clone copies the entity deeply enough for the oracle to mutate the copy.
func (e Entity) Clone() Entity {
	out := Entity{ID: e.ID, Attrs: make(map[string]AttrValue, len(e.Attrs))}
	for k, v := range e.Attrs {
		c := AttrValue{Shape: v.Shape, Sc: v.Sc}
		if v.List != nil {
			c.List = append([]Val{}, v.List...)
		}
		for _, o := range v.Objs {
			m := make(map[string]Val, len(o))
			for fk, fv := range o {
				m[fk] = fv
			}
			c.Objs = append(c.Objs, m)
		}
		out.Attrs[k] = c
	}
	return out
}

// Canonical renders the entity as sorted "path=value" lines. Two entities are
// logically equal exactly when their canonical forms are equal.
func (e Entity) Canonical() string {
	lines := make([]string, 0, len(e.Attrs))
	for name, v := range e.Attrs {
		switch v.Shape {
		case Scalar:
			lines = append(lines, name+"="+v.Sc.String())
		case List:
			if len(v.List) == 0 {
				lines = append(lines, name+"[]=empty")
			}
			for i, el := range v.List {
				lines = append(lines, fmt.Sprintf("%s[%d]=%s", name, i, el))
			}
		case ObjList:
			for i, o := range v.Objs {
				for f, fv := range o {
					lines = append(lines, fmt.Sprintf("%s[%d].%s=%s", name, i, f, fv))
				}
			}
		}
	}
	sort.Strings(lines)
	return e.ID + "\n" + strings.Join(lines, "\n")
}

// AttrSpec declares one logical attribute and, for the hybrid and projection
// models, the entity_main column it is bound to.
type AttrSpec struct {
	Name   string
	ID     int16
	Kind   Kind
	Shape  Shape
	Bound  string // entity_main column, "" when unbound
	Always bool   // populated on every entity
	Card   int64  // value cardinality for generated text and integers
	VT     string // Forma valueType override (integer, smallint)
	Fields []AttrSpec
}

// Profile is one logical schema together with its binding choice.
type Profile struct {
	Name    string
	Attrs   []AttrSpec
	ByName  map[string]*AttrSpec
	Density float64
	Zipf    bool
}

// SchemaID is the id init-db gives the first registered schema.
const SchemaID int16 = 100

type coreAttr struct {
	name string
	kind Kind
	col  string
	card int64
	vt   string // Forma valueType when it is narrower than the kind's default
}

// coreAttrs are always populated. The first `bound` of them carry a column
// binding; the rest stay logical attributes stored wherever unbound values go.
var coreAttrs = []coreAttr{
	{"tenant", KText, "text_01", 100, ""},
	{"status", KText, "text_02", 5, ""},
	{"due_at", KTime, "bigint_01", 0, ""},
	{"amount", KNum, "double_01", 0, ""},
	{"ext_key", KText, "text_03", 0, ""},
	{"owner", KUUID, "uuid_01", 0, ""},
	{"priority", KInt, "integer_01", 10, "integer"},
	{"active", KBool, "smallint_01", 0, ""},
	{"region", KText, "text_04", 20, ""},
	{"seq", KInt, "bigint_02", 0, ""},
	{"score", KNum, "double_02", 0, ""},
	{"grade", KInt, "smallint_02", 6, "smallint"},
}

// ProfileSpec is the set of knobs the matrix varies.
type ProfileSpec struct {
	Attrs   int     `json:"attrs"`
	Bound   int     `json:"bound"`
	Density float64 `json:"density"`
	Arrays  bool    `json:"arrays"`
	Zipf    bool    `json:"zipf"`
}

func (s ProfileSpec) String() string {
	return fmt.Sprintf("a%d-b%d-d%02.0f-arr%t-zipf%t", s.Attrs, s.Bound, s.Density*100, s.Arrays, s.Zipf)
}

// NewProfile builds the logical schema for a spec. Attribute ids are stable
// for a given spec, so every candidate stores the same ids.
func NewProfile(s ProfileSpec) (*Profile, error) {
	if s.Attrs < len(coreAttrs)+2 || s.Bound < 4 || s.Bound > len(coreAttrs) {
		return nil, fmt.Errorf("profile %s: need attrs >= %d and 4 <= bound <= %d", s, len(coreAttrs)+2, len(coreAttrs))
	}
	p := &Profile{Name: s.String(), Density: s.Density, Zipf: s.Zipf}
	id := int16(1)
	add := func(a AttrSpec) {
		a.ID = id
		id++
		for i := range a.Fields {
			a.Fields[i].ID = id
			id++
		}
		p.Attrs = append(p.Attrs, a)
	}
	for i, c := range coreAttrs {
		a := AttrSpec{Name: c.name, Kind: c.kind, Always: true, Card: c.card, VT: c.vt}
		if i < s.Bound {
			a.Bound = c.col
		}
		add(a)
	}
	rest := s.Attrs - len(coreAttrs)
	if s.Arrays {
		rest -= 2
		add(AttrSpec{Name: "tags", Kind: KText, Shape: List, Always: true, Card: 50})
		add(AttrSpec{Name: "items", Shape: ObjList, Always: true, Fields: []AttrSpec{
			{Name: "sku", Kind: KText, Card: 500}, {Name: "qty", Kind: KInt, Card: 100},
		}})
	}
	kinds := []Kind{KText, KInt, KNum, KTime, KBool, KUUID}
	for i := 0; i < rest; i++ {
		add(AttrSpec{Name: fmt.Sprintf("x%03d", i), Kind: kinds[i%len(kinds)], Always: i < 2, Card: map[bool]int64{true: 1000, false: 10000}[i%len(kinds) == 0]})
	}
	p.ByName = make(map[string]*AttrSpec, len(p.Attrs))
	for i := range p.Attrs {
		p.ByName[p.Attrs[i].Name] = &p.Attrs[i]
	}
	return p, nil
}

// BoundAttrs returns the attributes that carry a column binding, in schema order.
func (p *Profile) BoundAttrs() []*AttrSpec {
	var out []*AttrSpec
	for i := range p.Attrs {
		if p.Attrs[i].Bound != "" {
			out = append(out, &p.Attrs[i])
		}
	}
	return out
}
