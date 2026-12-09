package main

import (
	"encoding/hex"
	"errors"
	"sort"
	"strings"
)

// The outcome classes every store and the oracle must agree on.
var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
)

// Filter is one AND-ed predicate on a scalar attribute.
type Filter struct {
	Attr string
	Op   string // eq, gte, lte
	V    Val
}

// Query is the logical query every store must answer: AND-ed filters, one
// sort attribute with row id as tie-break, and a page size.
type Query struct {
	Name    string
	Filters []Filter
	Sort    string // "" sorts by row id only
	Desc    bool
	Limit   int
}

// QueryResult is the ordered page of row ids and the total match count.
type QueryResult struct {
	IDs   []string
	Total int
}

// Oracle is the independent logical model. It holds no storage layout: the
// base dataset is recomputed from the generator and writes are kept as an
// overlay of whole logical entities. It shares no code with any candidate.
type Oracle struct {
	g    Gen
	n    int
	over map[string]*Entity // nil entry: deleted
	uk   map[string]string  // unique key -> id, for overlay entities
}

// NewOracle models a dataset of n generated entities.
func NewOracle(g Gen, n int) *Oracle {
	return &Oracle{g: g, n: n, over: map[string]*Entity{}, uk: map[string]string{}}
}

func (o *Oracle) baseIndex(id string) (int, bool) {
	raw, err := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	if err != nil || len(raw) != 16 {
		return 0, false
	}
	ms := int64(raw[0])<<40 | int64(raw[1])<<32 | int64(raw[2])<<24 | int64(raw[3])<<16 | int64(raw[4])<<8 | int64(raw[5])
	i := int(ms - baseMillis)
	if i < 0 || i >= o.n || o.g.ID(i) != id {
		return 0, false
	}
	return i, true
}

// Get returns the logical entity, or ErrNotFound.
func (o *Oracle) Get(id string) (Entity, error) {
	if e, ok := o.over[id]; ok {
		if e == nil {
			return Entity{}, ErrNotFound
		}
		return e.Clone(), nil
	}
	if i, ok := o.baseIndex(id); ok {
		return o.g.Entity(i), nil
	}
	return Entity{}, ErrNotFound
}

func uniqueKeyOf(e Entity) (string, bool) {
	t, ok1 := e.Attrs["tenant"]
	k, ok2 := e.Attrs["ext_key"]
	if !ok1 || !ok2 {
		return "", false
	}
	return t.Sc.S + "\x00" + k.Sc.S, true
}

func (o *Oracle) keyHolder(key string) (string, bool) {
	if id, ok := o.uk[key]; ok {
		return id, true
	}
	parts := strings.SplitN(key, "\x00", 2)
	if len(parts) != 2 || len(parts[1]) != 13 || parts[1][0] != 'k' {
		return "", false
	}
	i := 0
	for _, c := range parts[1][1:] {
		if c < '0' || c > '9' {
			return "", false
		}
		i = i*10 + int(c-'0')
	}
	if i >= o.n {
		return "", false
	}
	id := o.g.ID(i)
	if _, touched := o.over[id]; touched {
		return "", false
	}
	if bk, ok := uniqueKeyOf(o.g.Entity(i)); ok && bk == key {
		return id, true
	}
	return "", false
}

// put installs e as the overlay state of its id, moving its unique key.
func (o *Oracle) put(e *Entity, old *Entity) {
	if old != nil {
		if k, ok := uniqueKeyOf(*old); ok && o.uk[k] == old.ID {
			delete(o.uk, k)
		}
	}
	id := ""
	if e != nil {
		id = e.ID
		if k, ok := uniqueKeyOf(*e); ok {
			o.uk[k] = e.ID
		}
	} else {
		id = old.ID
	}
	o.over[id] = e
}

// Create adds an entity. It conflicts on a live id or a held unique key.
func (o *Oracle) Create(e Entity) error {
	if _, err := o.Get(e.ID); err == nil {
		return ErrConflict
	}
	if k, ok := uniqueKeyOf(e); ok {
		if _, held := o.keyHolder(k); held {
			return ErrConflict
		}
	}
	c := e.Clone()
	o.put(&c, nil)
	return nil
}

// Update replaces the attributes in set and removes those in unset.
func (o *Oracle) Update(id string, set map[string]AttrValue, unset []string) error {
	cur, err := o.Get(id)
	if err != nil {
		return err
	}
	next := cur.Clone()
	for k, v := range set {
		next.Attrs[k] = v
	}
	for _, k := range unset {
		delete(next.Attrs, k)
	}
	next = next.Clone()
	nk, has := uniqueKeyOf(next)
	if ok, _ := uniqueKeyOf(cur); has && ok != nk {
		if holder, held := o.keyHolder(nk); held && holder != id {
			return ErrConflict
		}
	}
	o.put(&next, &cur)
	return nil
}

// Delete removes an entity.
func (o *Oracle) Delete(id string) error {
	cur, err := o.Get(id)
	if err != nil {
		return err
	}
	o.put(nil, &cur)
	return nil
}

// BatchCreate is atomic: either every entity is created or none is.
func (o *Oracle) BatchCreate(es []Entity) error {
	snapOver, snapUK := make(map[string]*Entity, len(o.over)), make(map[string]string, len(o.uk))
	for k, v := range o.over {
		snapOver[k] = v
	}
	for k, v := range o.uk {
		snapUK[k] = v
	}
	for _, e := range es {
		if err := o.Create(e); err != nil {
			o.over, o.uk = snapOver, snapUK
			return err
		}
	}
	return nil
}

func compareVal(a, b Val) int {
	switch a.K {
	case KText, KUUID:
		return strings.Compare(a.S, b.S)
	case KNum:
		switch {
		case a.F < b.F:
			return -1
		case a.F > b.F:
			return 1
		}
		return 0
	default:
		switch {
		case a.I < b.I:
			return -1
		case a.I > b.I:
			return 1
		}
		return 0
	}
}

func matches(v Val, f Filter) bool {
	c := compareVal(v, f.V)
	switch f.Op {
	case "eq":
		return c == 0
	case "gte":
		return c >= 0
	default:
		return c <= 0
	}
}

type hit struct {
	id   string
	key  Val
	null bool
}

// Query evaluates q over every live entity. Base entities are tested by
// generating only the attributes the query names.
func (o *Oracle) Query(q Query) QueryResult {
	var hits []hit
	test := func(id string, attr func(string) (AttrValue, bool)) {
		for _, f := range q.Filters {
			v, ok := attr(f.Attr)
			if !ok || !matches(v.Sc, f) {
				return
			}
		}
		h := hit{id: id}
		if q.Sort != "" {
			v, ok := attr(q.Sort)
			h.key, h.null = v.Sc, !ok
		}
		hits = append(hits, h)
	}
	for i := 0; i < o.n; i++ {
		id := o.g.ID(i)
		if _, touched := o.over[id]; touched {
			continue
		}
		test(id, func(name string) (AttrValue, bool) { return o.g.Attr(i, o.g.P.ByName[name]) })
	}
	for id, e := range o.over {
		if e != nil {
			test(id, func(name string) (AttrValue, bool) { v, ok := e.Attrs[name]; return v, ok })
		}
	}
	sort.Slice(hits, func(a, b int) bool {
		x, y := hits[a], hits[b]
		if q.Sort != "" && x.null != y.null {
			return !x.null // absent sort keys sort last in both directions
		}
		if c := compareVal(x.key, y.key); q.Sort != "" && c != 0 {
			return (c < 0) != q.Desc
		}
		return x.id < y.id
	})
	res := QueryResult{Total: len(hits)}
	for i := 0; i < len(hits) && i < q.Limit; i++ {
		res.IDs = append(res.IDs, hits[i].id)
	}
	return res
}

// Live calls fn for every live entity in row-id order of the base dataset,
// followed by created entities in id order. It is the export oracle.
func (o *Oracle) Live(fn func(Entity)) {
	var extra []string
	for id, e := range o.over {
		if _, base := o.baseIndex(id); !base && e != nil {
			extra = append(extra, id)
		}
	}
	sort.Strings(extra)
	for i := 0; i < o.n; i++ {
		if e, err := o.Get(o.g.ID(i)); err == nil {
			fn(e)
		}
	}
	for _, id := range extra {
		fn(o.over[id].Clone())
	}
}
