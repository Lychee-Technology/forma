package main

import "fmt"

// benchQueries is the fixed query set. variant picks the parameter values, so
// repeated executions do not all hit the same rows.
//
// "due" and "tenant_amount" are declared indexes in every contract-complete
// candidate. x000 and x001 are never bound and never declared: the hybrid and
// canonical EAV models still reach them through eav_data's generic value
// indexes, the document models through a scan (C, C-expr) or GIN (J).
func benchQueries(g Gen, variant int) []Query {
	v := uint64(variant)
	x000 := g.P.ByName["x000"]
	return []Query{
		{Name: "indexed-eq-range-sort", Limit: 20, Sort: "due_at", Filters: []Filter{
			{Attr: "status", Op: "eq", V: Val{K: KText, S: statuses[v%5]}},
			{Attr: "due_at", Op: "gte", V: Val{K: KTime, I: baseMillis + int64(v%60)*86400000}},
		}},
		{Name: "indexed-eq-sort-desc", Limit: 20, Sort: "amount", Desc: true, Filters: []Filter{
			{Attr: "tenant", Op: "eq", V: Val{K: KText, S: fmt.Sprintf("t%03d", mix(v)%100)}},
		}},
		{Name: "unindexed-two-attributes", Limit: 20, Filters: []Filter{
			{Attr: "x000", Op: "eq", V: Val{K: KText, S: fmt.Sprintf("x000-%06d", mix(v+1)%uint64(x000.Card))}},
			{Attr: "x001", Op: "gte", V: Val{K: KInt, I: 5000}},
		}},
		{Name: "mixed-bound-and-unbound", Limit: 20, Sort: "due_at", Filters: []Filter{
			{Attr: "status", Op: "eq", V: Val{K: KText, S: statuses[v%5]}},
			{Attr: "x000", Op: "eq", V: Val{K: KText, S: fmt.Sprintf("x000-%06d", mix(v+2)%uint64(x000.Card))}},
		}},
		{Name: "unindexed-range-sort", Limit: 20, Sort: "x001", Desc: true, Filters: []Filter{
			{Attr: "x001", Op: "gte", V: Val{K: KInt, I: 9900 + int64(v%50)}},
		}},
	}
}
