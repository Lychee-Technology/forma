package main

import (
	"errors"
	"fmt"
)

func (c *checker) expect(scenario string, ok bool, detail string) {
	if ok {
		c.record(scenario, "PASS", detail)
		return
	}
	c.record(scenario, "MISMATCH", detail)
}

func (c *checker) queryAgrees(q Query) (bool, string) {
	want := c.o.Query(q)
	got, err := c.s.Query(c.ctx, q)
	if err != nil {
		return false, err.Error()
	}
	return want.Total == got.Total && fmt.Sprint(want.IDs) == fmt.Sprint(got.IDs),
		fmt.Sprintf("oracle total %d, store total %d", want.Total, got.Total)
}

// projection exercises binding changes and disagreement between the two
// copies of a value: promotion, writes after promotion, demotion, then an
// injected disagreement, its detection and the rebuild.
func (c *checker) projection() {
	p, ok := c.s.(Projector)
	if !ok || c.s.Name() == "A-prod" {
		c.record("projection: binding change and drift scenarios", "UNSUPPORTED",
			"a binding change at this layer goes through apply-schema, which refuses EAV-to-bound promotion until #742 lands")
		return
	}
	sample := []string{c.g.ID(20), c.g.ID(21), c.g.ID(22)}
	byX001 := Query{Name: "filter and sort on the promoted attribute", Filters: []Filter{{Attr: "x001", Op: "gte", V: Val{K: KInt, I: 5000}}}, Sort: "x001", Limit: 20}

	n, err := p.Drift(c.ctx)
	c.expect("projection: no disagreement before any binding change", err == nil && n == 0, fmt.Sprintf("%d disagreeing values, err %v", n, err))

	rows, err := p.Promote(c.ctx, "x001", "bigint_03")
	if err != nil {
		c.record("projection: promote an unbound attribute", "ERROR", err.Error())
		return
	}
	c.expect("projection: promote keeps every sampled row", c.same(sample...) == "", fmt.Sprintf("%d rows written; %s", rows, c.same(sample...)))
	agree, detail := c.queryAgrees(byX001)
	c.expect("projection: query on the promoted attribute", agree, detail)
	c.update("projection: write to the promoted attribute", sample[0], map[string]AttrValue{"x001": sc(KInt, "", 9999, 0)})
	c.update("projection: unset the promoted attribute", sample[1], nil, "x001")
	n, err = p.Drift(c.ctx)
	c.expect("projection: no disagreement after promotion and writes", err == nil && n == 0, fmt.Sprintf("%d disagreeing values, err %v", n, err))

	rows, err = p.Demote(c.ctx, "x001")
	if err != nil {
		c.record("projection: demote the attribute", "ERROR", err.Error())
		return
	}
	c.expect("projection: demote keeps every sampled row", c.same(sample...) == "", fmt.Sprintf("%d rows written; %s", rows, c.same(sample...)))
	agree, detail = c.queryAgrees(byX001)
	c.expect("projection: query on the demoted attribute", agree, detail)

	victim := c.g.ID(30)
	stale := Query{Name: "status = stale", Filters: []Filter{{Attr: "status", Op: "eq", V: Val{K: KText, S: "stale"}}}, Limit: 20}
	if err := p.Corrupt(c.ctx, victim); errors.Is(err, ErrUnsupported) {
		c.record("drift: inject a disagreeing second copy", "UNSUPPORTED", "this candidate keeps one copy of each value")
		return
	} else if err != nil {
		c.record("drift: inject a disagreeing second copy", "ERROR", err.Error())
		return
	}
	n, err = p.Drift(c.ctx)
	c.expect("drift: the candidate's own check detects it", err == nil && n == 1, fmt.Sprintf("%d disagreeing values, err %v", n, err))
	c.expect("drift: point read returns the authoritative value", c.same(victim) == "", c.same(victim))
	agree, detail = c.queryAgrees(stale)
	c.expect("drift: indexed query is not affected", agree, detail)
	rows, err = p.Rebuild(c.ctx)
	if errors.Is(err, ErrUnsupported) {
		c.record("drift: rebuild from the authority", "UNSUPPORTED", "the bound column is the only authoritative copy; there is nothing to rebuild it from")
		return
	}
	n, derr := p.Drift(c.ctx)
	agree, detail = c.queryAgrees(stale)
	c.expect("drift: rebuild from the authority removes it", err == nil && derr == nil && n == 0 && agree && c.same(victim) == "",
		fmt.Sprintf("%d rows rewritten, %d disagreeing values left, %s", rows, n, detail))
}
