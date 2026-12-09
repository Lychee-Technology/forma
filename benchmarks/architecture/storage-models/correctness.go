package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
)

// Check is one oracle comparison. Status is PASS, MISMATCH (the store's
// logical state or outcome differs from the oracle: silent divergence),
// REFUSED (the store returned an error the contract does not predict, and
// wrote nothing the oracle did not), UNSUPPORTED or ERROR.
type Check struct {
	Candidate string `json:"candidate"`
	Scenario  string `json:"scenario"`
	Status    string `json:"status"`
	Detail    string `json:"detail,omitempty"`
}

type checker struct {
	ctx    context.Context
	s      Store
	o      *Oracle
	g      Gen
	n      int
	next   int // next unused entity index for created entities
	checks []Check
}

func (c *checker) record(scenario, status, detail string) {
	if len(detail) > 600 {
		detail = detail[:600] + "..."
	}
	c.checks = append(c.checks, Check{Candidate: c.s.Name(), Scenario: scenario, Status: status, Detail: detail})
}

func class(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrUnsupported):
		return "unsupported"
	}
	return "error"
}

// same compares the store's view of ids with the oracle's.
func (c *checker) same(ids ...string) string {
	for _, id := range ids {
		want, werr := c.o.Get(id)
		got, gerr := c.s.Get(c.ctx, id)
		if class(werr) != class(gerr) {
			return fmt.Sprintf("row %s: oracle %s, store %s (%v)", id, class(werr), class(gerr), gerr)
		}
		if werr == nil && want.Canonical() != got.Canonical() {
			return fmt.Sprintf("row %s: %s", id, lineDiff(want.Canonical(), got.Canonical()))
		}
	}
	return ""
}

// lineDiff lists the canonical lines only one side has.
func lineDiff(want, got string) string {
	w, g := map[string]bool{}, map[string]bool{}
	for _, l := range strings.Split(want, "\n") {
		w[l] = true
	}
	for _, l := range strings.Split(got, "\n") {
		g[l] = true
	}
	var out []string
	for l := range w {
		if !g[l] {
			out = append(out, "oracle "+l)
		}
	}
	for l := range g {
		if !w[l] {
			out = append(out, "store "+l)
		}
	}
	sort.Strings(out)
	return strings.Join(out, "; ")
}

// do applies one write to the store and then to the oracle and compares the
// outcome class and the resulting state of ids. A store error outside the
// contract is recorded as REFUSED and the oracle is left untouched, so later
// scenarios still start from agreeing states.
func (c *checker) do(scenario string, onStore, onOracle func() error, ids ...string) {
	serr := onStore()
	switch class(serr) {
	case "unsupported":
		c.record(scenario, "UNSUPPORTED", "")
		return
	case "error":
		status := "REFUSED"
		if diff := c.same(ids...); diff != "" {
			status = "MISMATCH"
		}
		c.record(scenario, status, serr.Error())
		return
	}
	oerr := onOracle()
	if class(serr) != class(oerr) {
		c.record(scenario, "MISMATCH", fmt.Sprintf("oracle outcome %s, store outcome %s", class(oerr), class(serr)))
		return
	}
	if diff := c.same(ids...); diff != "" {
		c.record(scenario, "MISMATCH", diff)
		return
	}
	c.record(scenario, "PASS", "")
}

func (c *checker) fresh() Entity {
	e := c.g.Entity(c.next)
	c.next++
	return e
}

func (c *checker) create(scenario string, e Entity) {
	c.do(scenario, func() error { return c.s.Create(c.ctx, e) }, func() error { return c.o.Create(e) }, e.ID)
}

func (c *checker) update(scenario, id string, set map[string]AttrValue, unset ...string) {
	c.do(scenario, func() error { return c.s.Update(c.ctx, id, set, unset) }, func() error { return c.o.Update(id, set, unset) }, id)
}

func sc(k Kind, s string, i int64, f float64) AttrValue {
	return AttrValue{Shape: Scalar, Sc: Val{K: k, S: s, I: i, F: f}}
}

func (c *checker) crud() {
	a, b := c.fresh(), c.fresh()
	c.create("create", a)
	c.create("create: second entity", b)
	c.create("create: duplicate row id is a conflict", a)
	dup := c.fresh()
	dup.Attrs["tenant"], dup.Attrs["ext_key"] = a.Attrs["tenant"], a.Attrs["ext_key"]
	c.create("create: taken unique key is a conflict", dup)

	c.update("update: bound scalar", a.ID, map[string]AttrValue{"status": sc(KText, "hold", 0, 0), "amount": sc(KNum, "", 0, 12.5)})
	c.update("update: unbound scalar", a.ID, map[string]AttrValue{"x000": sc(KText, "changed", 0, 0), "x001": sc(KInt, "", 42, 0)})
	c.update("update: omitted attributes are kept", a.ID, map[string]AttrValue{"priority": sc(KInt, "", 3, 0)})
	c.update("unset: bound attribute", a.ID, nil, "owner")
	c.update("unset: unbound attribute", a.ID, nil, "x000")
	c.update("unset: attribute that is already absent", a.ID, nil, "x000")
	c.update("update: set an attribute that was unset", a.ID, map[string]AttrValue{"x000": sc(KText, "back", 0, 0)})
	c.update("update: missing row is not found", c.g.ID(c.n+900000), map[string]AttrValue{"status": sc(KText, "open", 0, 0)})
	c.update("update: move unique key onto a taken value is a conflict", b.ID, map[string]AttrValue{"tenant": a.Attrs["tenant"], "ext_key": a.Attrs["ext_key"]})
	c.update("update: move unique key onto a free value", b.ID, map[string]AttrValue{"ext_key": sc(KText, "k-moved", 0, 0)})

	del := func(scenario, id string) {
		c.do(scenario, func() error { return c.s.Delete(c.ctx, id) }, func() error { return c.o.Delete(id) }, id)
	}
	del("delete", a.ID)
	del("delete: missing row is not found", a.ID)
	c.create("create: row id and unique key are reusable after delete", a)
	del("delete: loaded row", c.g.ID(7))
	c.update("update: loaded row", c.g.ID(8), map[string]AttrValue{"status": sc(KText, "dead", 0, 0), "x001": sc(KInt, "", 7, 0)})
}

func (c *checker) shapes() {
	e := c.fresh()
	c.create("create: for shape scenarios", e)
	list := func(vals ...string) AttrValue {
		v := AttrValue{Shape: List, List: []Val{}}
		for _, s := range vals {
			v.List = append(v.List, Val{K: KText, S: s})
		}
		return v
	}
	c.update("list: replace with three elements", e.ID, map[string]AttrValue{"tags": list("a", "b", "c")})
	c.update("list: replace with fewer elements", e.ID, map[string]AttrValue{"tags": list("z")})
	c.update("list: present empty list is kept distinct from absent", e.ID, map[string]AttrValue{"tags": list()})
	c.update("list: unset", e.ID, nil, "tags")
	obj := func(sku string, qty int64) map[string]Val {
		return map[string]Val{"sku": {K: KText, S: sku}, "qty": {K: KInt, I: qty}}
	}
	c.update("object array: replace", e.ID, map[string]AttrValue{"items": {Shape: ObjList, Objs: []map[string]Val{obj("s1", 1), obj("s2", 2)}}})
	c.update("object array: element with a missing field", e.ID, map[string]AttrValue{"items": {Shape: ObjList, Objs: []map[string]Val{obj("s1", 1), {"sku": {K: KText, S: "only-sku"}}}}})
	c.update("object array: unset", e.ID, nil, "items")
}

func (c *checker) exactness() {
	e := c.fresh()
	c.create("create: for exactness scenarios", e)
	one := func(scenario, attr string, v AttrValue) {
		c.update(scenario, e.ID, map[string]AttrValue{attr: v})
	}
	one("bigint in a bound bigint column: MaxInt64", "seq", sc(KInt, "", math.MaxInt64, 0))
	one("bigint in a bound bigint column: MinInt64", "seq", sc(KInt, "", math.MinInt64, 0))
	one("bigint unbound: 2^53", "x001", sc(KInt, "", 1<<53, 0))
	one("bigint unbound: 2^53+1", "x001", sc(KInt, "", 1<<53+1, 0))
	one("bigint unbound: MaxInt64", "x001", sc(KInt, "", math.MaxInt64, 0))
	one("bigint unbound: negative", "x001", sc(KInt, "", -1234567890123, 0))
	one("numeric bound: 0.1", "amount", sc(KNum, "", 0, 0.1))
	one("numeric bound: 1e-300", "amount", sc(KNum, "", 0, 1e-300))
	one("numeric unbound: 0.1", "x002", sc(KNum, "", 0, 0.1))
	one("numeric unbound: 123456789.123456789", "x002", sc(KNum, "", 0, 123456789.123456789))
	one("numeric unbound: 1e-7", "x002", sc(KNum, "", 0, 1e-7))
	one("numeric unbound: 1.7976931348623157e308", "x002", sc(KNum, "", 0, math.MaxFloat64))
	one("datetime bound: 9999-12-31T23:59:59.999Z", "due_at", sc(KTime, "", 253402300799999, 0))
	one("datetime bound: before 1970", "due_at", sc(KTime, "", -86400001, 0))
	one("datetime unbound: 9999-12-31T23:59:59.999Z", "x003", sc(KTime, "", 253402300799999, 0))
	one("datetime unbound: before 1970", "x003", sc(KTime, "", -86400001, 0))
	one("bool unbound: false", "x004", sc(KBool, "", 0, 0))
	one("bool bound: false", "active", sc(KBool, "", 0, 0))
	one("text: empty string", "x000", sc(KText, "", 0, 0))
	one("text: unicode, quotes and backslash", "x000", sc(KText, "日本語 \"q\" \\ 'a' \n\t", 0, 0))
	one("text bound: unicode", "region", sc(KText, "Åland 🌍", 0, 0))
}

// atomicity checks all-or-nothing batches and concurrent writers on one row.
func (c *checker) atomicity() {
	var batch []Entity
	var ids []string
	for i := 0; i < 5; i++ {
		batch = append(batch, c.fresh())
	}
	c.do("atomic batch: all created", func() error { return c.s.BatchCreate(c.ctx, batch[:2]) }, func() error { return c.o.BatchCreate(batch[:2]) }, batch[0].ID, batch[1].ID)
	bad := []Entity{batch[2], batch[3], batch[4]}
	bad[2].Attrs["tenant"], bad[2].Attrs["ext_key"] = batch[0].Attrs["tenant"], batch[0].Attrs["ext_key"]
	for _, e := range bad {
		ids = append(ids, e.ID)
	}
	c.do("atomic batch: a conflict on the last entity creates none", func() error { return c.s.BatchCreate(c.ctx, bad) }, func() error { return c.o.BatchCreate(bad) }, ids...)

	e := c.fresh()
	c.create("create: for concurrency scenario", e)
	attrs := []string{"status", "region", "x000", "x001", "priority", "amount", "x002", "active"}
	var wg sync.WaitGroup
	errs := make([]error, len(attrs))
	final := map[string]AttrValue{}
	for w, attr := range attrs {
		a := c.g.P.ByName[attr]
		last := AttrValue{Shape: Scalar, Sc: c.g.scalar(100000+w, a, 19)}
		final[attr] = last
		wg.Add(1)
		go func(w int, attr string) {
			defer wg.Done()
			for k := 0; k < 20; k++ {
				v := AttrValue{Shape: Scalar, Sc: c.g.scalar(100000+w, a, uint64(k))}
				if err := c.s.Update(c.ctx, e.ID, map[string]AttrValue{attr: v}, nil); err != nil {
					errs[w] = err
					return
				}
			}
		}(w, attr)
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		c.record("concurrent writers on different attributes of one row", "ERROR", err.Error())
		return
	}
	_ = c.o.Update(e.ID, final, nil)
	if diff := c.same(e.ID); diff != "" {
		c.record("concurrent writers on different attributes of one row", "MISMATCH", "lost update: "+diff)
		return
	}
	c.record("concurrent writers on different attributes of one row", "PASS", "8 writers x 20 updates, no update lost")
}

// queries compares every benchmark query with the oracle on the mutated state.
func (c *checker) queries() {
	for _, q := range benchQueries(c.g, 3) {
		want := c.o.Query(q)
		got, err := c.s.Query(c.ctx, q)
		switch {
		case errors.Is(err, ErrUnsupported):
			c.record("query: "+q.Name, "UNSUPPORTED", "")
		case err != nil:
			c.record("query: "+q.Name, "ERROR", err.Error())
		case want.Total != got.Total || fmt.Sprint(want.IDs) != fmt.Sprint(got.IDs):
			c.record("query: "+q.Name, "MISMATCH", fmt.Sprintf("want total %d ids %v\ngot total %d ids %v", want.Total, want.IDs, got.Total, got.IDs))
		default:
			c.record("query: "+q.Name, "PASS", fmt.Sprintf("%d matches", want.Total))
		}
	}
}

// export compares the full export with the oracle's live set.
func (c *checker) export(scenario string) {
	want := map[string]string{}
	c.o.Live(func(e Entity) { want[e.ID] = e.Canonical() })
	got := map[string]string{}
	err := c.s.Export(c.ctx, func(e Entity) error { got[e.ID] = e.Canonical(); return nil })
	if errors.Is(err, ErrUnsupported) {
		c.record(scenario, "UNSUPPORTED", "export is not measured at this layer")
		return
	}
	if err != nil {
		c.record(scenario, "ERROR", err.Error())
		return
	}
	var diffs []string
	for id, w := range want {
		if got[id] != w {
			diffs = append(diffs, id)
		}
	}
	for id := range got {
		if _, ok := want[id]; !ok {
			diffs = append(diffs, id+" (extra)")
		}
	}
	sort.Strings(diffs)
	if len(diffs) > 0 {
		c.record(scenario, "MISMATCH", fmt.Sprintf("%d of %d entities differ, first %s", len(diffs), len(want), diffs[0]))
		return
	}
	c.record(scenario, "PASS", fmt.Sprintf("%d entities identical", len(want)))
}

// RunCorrectness drives every scenario against a loaded store.
func RunCorrectness(ctx context.Context, s Store, g Gen, n int) []Check {
	c := &checker{ctx: ctx, s: s, o: NewOracle(g, n), g: g, n: n, next: n}
	var sample []string
	for i := 0; i < n; i += max(1, n/200) {
		sample = append(sample, g.ID(i))
	}
	if diff := c.same(sample...); diff != "" {
		c.record("load: sampled point reads", "MISMATCH", diff)
	} else {
		c.record("load: sampled point reads", "PASS", fmt.Sprintf("%d rows", len(sample)))
	}
	c.export("load: full export parity")
	c.crud()
	c.shapes()
	c.exactness()
	c.atomicity()
	c.queries()
	c.export("after writes: full export parity")
	c.projection()
	return c.checks
}
