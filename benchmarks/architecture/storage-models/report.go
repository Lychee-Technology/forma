package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// stat is the median and range of one metric over a group's repetitions.
type stat struct {
	Med, Min, Max float64
	N             int
}

func newStat(vals []float64) stat {
	if len(vals) == 0 {
		return stat{}
	}
	sort.Float64s(vals)
	return stat{Med: vals[len(vals)/2], Min: vals[0], Max: vals[len(vals)-1], N: len(vals)}
}

// spread is the range of the repetitions as a fraction of the median.
func (s stat) spread() float64 {
	if s.Med == 0 {
		return 0
	}
	return (s.Max - s.Min) / s.Med
}

// group is every repetition of every candidate for one profile and scale.
type group struct {
	Key   string
	Spec  ProfileSpec
	N     int
	Sync  string
	Cells map[string][]Cell // by candidate
}

func loadCells(dir string) ([]*group, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "cells", "*.json"))
	if err != nil {
		return nil, fmt.Errorf("list cell files: %w", err)
	}
	byKey := map[string]*group{}
	for _, p := range paths {
		raw, err := os.ReadFile(filepath.Clean(p))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", p, err)
		}
		var c Cell
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, fmt.Errorf("decode %s: %w", p, err)
		}
		key := fmt.Sprintf("n%09d %s sync-%s", c.N, c.Spec, c.SyncCommit)
		g, ok := byKey[key]
		if !ok {
			g = &group{Key: key, Spec: c.Spec, N: c.N, Sync: c.SyncCommit, Cells: map[string][]Cell{}}
			byKey[key] = g
		}
		g.Cells[c.Candidate] = append(g.Cells[c.Candidate], c)
	}
	out := make([]*group, 0, len(byKey))
	for _, g := range byKey {
		out = append(out, g)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Key < out[b].Key })
	return out, nil
}

// metric collects one value per repetition of a candidate's workload.
func (g *group) metric(cand, workload string, pick func(Work) float64) (stat, string) {
	var vals []float64
	status := ""
	for _, c := range g.Cells[cand] {
		w, ok := c.Workloads[workload]
		switch {
		case c.Failure != "":
			status = "FAILED"
		case !ok:
			status = "—"
		case w.Status != "OK":
			status = w.Status
		default:
			vals = append(vals, pick(w))
		}
	}
	if len(vals) > 0 {
		status = ""
	}
	return newStat(vals), status
}

func candidatesOf(g *group) []string {
	var out []string
	for _, c := range Candidates {
		if len(g.Cells[c]) > 0 {
			out = append(out, c)
		}
	}
	return out
}

func table(sb *strings.Builder, title string, head []string, rows [][]string) {
	fmt.Fprintf(sb, "\n**%s**\n\n| %s |\n|%s\n", title, strings.Join(head, " | "), strings.Repeat("---|", len(head)))
	for _, r := range rows {
		fmt.Fprintf(sb, "| %s |\n", strings.Join(r, " | "))
	}
}

func num(v float64) string {
	switch {
	case v >= 100:
		return fmt.Sprintf("%.0f", v)
	case v >= 10:
		return fmt.Sprintf("%.1f", v)
	}
	return fmt.Sprintf("%.2f", v)
}

var latencyWorkloads = []string{"point-get", "query:indexed-eq-range-sort", "query:indexed-eq-sort-desc",
	"query:mixed-bound-and-unbound", "query:unindexed-two-attributes", "query:unindexed-range-sort",
	"create", "batch-create-50", "update-1-bound", "update-1-unbound", "update-5-mixed", "update-20",
	"unset-1-unbound", "delete", "cold:point-get", "cold:query:indexed-eq-range-sort", "cold:query:unindexed-two-attributes",
	"concurrent-16:point-get", "concurrent-16:update-5-mixed", "concurrent-16:query:indexed-eq-range-sort"}

var writeWorkloads = []string{"create", "batch-create-50", "update-1-bound", "update-1-unbound", "update-5-mixed",
	"update-20", "unset-1-unbound", "delete"}

func (g *group) latencyTable(sb *strings.Builder) {
	cands := candidatesOf(g)
	var rows [][]string
	for _, w := range latencyWorkloads {
		row := []string{w}
		for _, c := range cands {
			p50, status := g.metric(c, w, func(x Work) float64 { return x.Latency.P50ms })
			p95, _ := g.metric(c, w, func(x Work) float64 { return x.Latency.P95ms })
			p99, _ := g.metric(c, w, func(x Work) float64 { return x.Latency.P99ms })
			if status != "" {
				row = append(row, status)
				continue
			}
			row = append(row, fmt.Sprintf("%s / %s / %s (±%.0f%%)", num(p50.Med), num(p95.Med), num(p99.Med), p95.spread()*100))
		}
		rows = append(rows, row)
	}
	table(sb, "Latency in ms: median over repetitions of p50 / p95 / p99, and the spread of p95 across repetitions",
		append([]string{"workload"}, cands...), rows)
}

func (g *group) serverTable(sb *strings.Builder) {
	cands := candidatesOf(g)
	var rows [][]string
	for _, w := range append(append([]string{"point-get", "query:indexed-eq-range-sort", "query:unindexed-two-attributes"}, writeWorkloads...), "export") {
		row := []string{w}
		for _, c := range cands {
			get := func(pick func(*Server) float64) (stat, string) {
				return g.metric(c, w, func(x Work) float64 {
					if x.Server == nil {
						return 0
					}
					return pick(x.Server)
				})
			}
			st, status := get(func(s *Server) float64 { return s.Statements })
			mr, _ := get(func(s *Server) float64 { return s.ModifiedRows })
			wal, _ := get(func(s *Server) float64 { return s.WALBytes })
			hit, _ := get(func(s *Server) float64 { return s.BlocksHit + s.BlocksRead })
			dirty, _ := get(func(s *Server) float64 { return s.BlocksDirty })
			cpu, _ := get(func(s *Server) float64 { return s.CPUMs })
			if status != "" {
				row = append(row, status)
				continue
			}
			row = append(row, fmt.Sprintf("%s / %s / %.0f / %s / %s / %s", num(st.Med), num(mr.Med), wal.Med, num(hit.Med), num(dirty.Med), num(cpu.Med)))
		}
		rows = append(rows, row)
	}
	table(sb, "Server cost per operation: statements / rows modified / WAL bytes / shared blocks touched / blocks dirtied / container CPU ms",
		append([]string{"workload"}, cands...), rows)
}

func (g *group) throughputTable(sb *strings.Builder) {
	cands := candidatesOf(g)
	var rows [][]string
	for _, w := range []string{"point-get", "create", "update-5-mixed", "concurrent-16:all", "export", "promote", "rebuild", "demote"} {
		row := []string{w}
		for _, c := range cands {
			ops, status := g.metric(c, w, func(x Work) float64 { return x.Latency.OpsPerSec })
			secs, _ := g.metric(c, w, func(x Work) float64 { return x.Latency.Seconds })
			switch {
			case status != "":
				row = append(row, status)
			case w == "export" || w == "promote" || w == "rebuild" || w == "demote":
				row = append(row, fmt.Sprintf("%s s (%s–%s)", num(secs.Med), num(secs.Min), num(secs.Max)))
			default:
				row = append(row, fmt.Sprintf("%.0f ops/s (%.0f–%.0f)", ops.Med, ops.Min, ops.Max))
			}
		}
		rows = append(rows, row)
	}
	table(sb, "Throughput (ops/s) and whole-dataset operations (seconds): median and range over repetitions",
		append([]string{"workload"}, cands...), rows)
}

func (g *group) sizeTable(sb *strings.Builder) {
	cands := candidatesOf(g)
	var rows [][]string
	mib := func(b int64) string { return fmt.Sprintf("%.1f", float64(b)/(1<<20)) }
	for _, c := range cands {
		cell := g.Cells[c][0]
		var heap, toast, idx, total, eavRows int64
		mem := int64(0)
		for _, t := range cell.Sizes {
			heap, toast, idx, total = heap+t.HeapBytes, toast+t.ToastBytes, idx+t.IndexBytes, total+t.TotalBytes
			if t.Table == tEAV {
				eavRows = t.Rows
			}
		}
		for _, rep := range g.Cells[c] {
			mem = max(mem, rep.MemoryPeak)
		}
		mis := 0
		for _, rep := range g.Cells[c] {
			mis += rep.Verification.Mismatches
		}
		rows = append(rows, []string{c, mib(total), mib(heap), mib(toast), mib(idx), fmt.Sprint(eavRows),
			fmt.Sprintf("%.0f", float64(total)/float64(max(cell.N, 1))), mib(mem), fmt.Sprintf("%d", len(g.Cells[c])), fmt.Sprint(mis)})
	}
	table(sb, "Storage after load (MiB), peak container memory, repetitions and oracle mismatches",
		[]string{"candidate", "total", "heap", "TOAST", "indexes", "eav_data rows", "bytes per entity", "peak memory", "repetitions", "oracle mismatches"}, rows)
}

func (g *group) gateTable(sb *strings.Builder) {
	if len(g.Cells["A-slice"]) == 0 {
		return
	}
	var cands []string
	for _, c := range candidatesOf(g) {
		if c != "A-slice" && c != "A-prod" {
			cands = append(cands, c)
		}
	}
	var rows [][]string
	for _, w := range append([]string{"point-get", "query:indexed-eq-range-sort", "query:indexed-eq-sort-desc", "query:unindexed-two-attributes"}, writeWorkloads...) {
		base, status := g.metric("A-slice", w, func(x Work) float64 { return x.Latency.P95ms })
		if status != "" || base.Med == 0 {
			continue
		}
		row := []string{w, num(base.Med)}
		for _, c := range cands {
			v, st := g.metric(c, w, func(x Work) float64 { return x.Latency.P95ms })
			if st != "" {
				row = append(row, st)
				continue
			}
			delta := (v.Med - base.Med) / base.Med
			mark := ""
			noise := max(base.spread(), v.spread())
			switch {
			case delta > 0.15 && delta > noise:
				mark = " ✗"
			case delta < -0.25 && -delta > noise:
				mark = " ✓"
			}
			row = append(row, fmt.Sprintf("%+.0f%%%s", delta*100, mark))
		}
		rows = append(rows, row)
	}
	table(sb, "p95 latency relative to A-slice (✓ better by more than 25%, ✗ worse by more than 15%, both beyond repetition spread)",
		append([]string{"workload", "A-slice p95 ms"}, cands...), rows)
}

func correctnessTable(sb *strings.Builder, dir string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "correctness.json"))
	if err != nil {
		return fmt.Errorf("read correctness results: %w", err)
	}
	var checks []Check
	if err := json.Unmarshal(raw, &checks); err != nil {
		return fmt.Errorf("decode correctness results: %w", err)
	}
	counts := map[string]map[string]int{}
	var notable [][]string
	for _, c := range checks {
		if counts[c.Candidate] == nil {
			counts[c.Candidate] = map[string]int{}
		}
		counts[c.Candidate][c.Status]++
		if c.Status != "PASS" {
			notable = append(notable, []string{c.Candidate, c.Scenario, c.Status, strings.ReplaceAll(c.Detail, "|", "\\|")})
		}
	}
	var rows [][]string
	for _, c := range Candidates {
		m := counts[c]
		rows = append(rows, []string{c, fmt.Sprint(m["PASS"]), fmt.Sprint(m["MISMATCH"]), fmt.Sprint(m["REFUSED"]), fmt.Sprint(m["UNSUPPORTED"]), fmt.Sprint(m["ERROR"])})
	}
	table(sb, "Oracle scenarios per candidate", []string{"candidate", "PASS", "MISMATCH", "REFUSED", "UNSUPPORTED", "ERROR"}, rows)
	table(sb, "Every scenario that did not pass", []string{"candidate", "scenario", "status", "detail"}, notable)
	return nil
}

func runReport(_ context.Context, args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	dir := fs.String("out", "benchmarks/architecture/storage-models/results", "results directory")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	groups, err := loadCells(*dir)
	if err != nil {
		return err
	}
	var sb strings.Builder
	sb.WriteString("# Measured results\n\nGenerated by `storage-models report` from `results/cells/*.json` and `results/correctness.json`. " +
		"Method, settings and their caveats are in `protocol.md`.\n\n## Oracle correctness\n")
	if err := correctnessTable(&sb, *dir); err != nil {
		return err
	}
	for _, g := range groups {
		fmt.Fprintf(&sb, "\n## %d entities, %d attributes, %d bound, density %.1f, arrays %t, skew %t, synchronous_commit=%s\n",
			g.N, g.Spec.Attrs, g.Spec.Bound, g.Spec.Density, g.Spec.Arrays, g.Spec.Zipf, g.Sync)
		for _, cells := range g.Cells {
			for _, c := range cells {
				if c.Failure != "" {
					fmt.Fprintf(&sb, "\n- %s repetition %d did not run: %s\n", c.Candidate, c.Rep, c.Failure)
				}
			}
		}
		g.sizeTable(&sb)
		g.latencyTable(&sb)
		g.gateTable(&sb)
		g.serverTable(&sb)
		g.throughputTable(&sb)
	}
	path := filepath.Join(filepath.Dir(*dir), "matrix.md")
	if err := os.WriteFile(path, []byte(sb.String()), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	fmt.Println("wrote", path)
	return nil
}
