package main

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Latency summarises one workload's per-operation wall-clock latencies.
type Latency struct {
	Ops       int     `json:"ops"`
	Seconds   float64 `json:"seconds"`
	OpsPerSec float64 `json:"ops_per_sec"`
	P50ms     float64 `json:"p50_ms"`
	P95ms     float64 `json:"p95_ms"`
	P99ms     float64 `json:"p99_ms"`
	MaxMs     float64 `json:"max_ms"`
}

func summarize(samples []time.Duration, wall time.Duration) Latency {
	if len(samples) == 0 {
		return Latency{}
	}
	sort.Slice(samples, func(a, b int) bool { return samples[a] < samples[b] })
	q := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(samples)))) - 1
		return float64(samples[max(i, 0)].Microseconds()) / 1000
	}
	return Latency{Ops: len(samples), Seconds: wall.Seconds(), OpsPerSec: float64(len(samples)) / wall.Seconds(),
		P50ms: q(0.50), P95ms: q(0.95), P99ms: q(0.99), MaxMs: q(1)}
}

// Server is what the database did during one single-client workload, per
// operation. Statements and ModifiedRows come from pg_stat_statements, so
// they are exact counts and comparable between a slice and the real path.
type Server struct {
	Statements   float64            `json:"statements_per_op"`
	ModifiedRows float64            `json:"modified_rows_per_op"`
	RowsByTable  map[string]float64 `json:"modified_rows_by_table_per_op"`
	WALBytes     float64            `json:"wal_bytes_per_op"`
	WALFPI       float64            `json:"wal_full_page_images_per_op"`
	ExecMs       float64            `json:"server_exec_ms_per_op"`
	CPUMs        float64            `json:"container_cpu_ms_per_op"`
	BlocksHit    float64            `json:"shared_blocks_hit_per_op"`
	BlocksRead   float64            `json:"shared_blocks_read_per_op"`
	BlocksDirty  float64            `json:"shared_blocks_dirtied_per_op"`
	// SQL is the normalized text of every statement the workload sent, as
	// pg_stat_statements recorded it. It is kept for repetition 1 only.
	SQL []Statement `json:"sql,omitempty"`
}

// Statement is one normalized statement of a workload.
type Statement struct {
	Query      string  `json:"query"`
	CallsPerOp float64 `json:"calls_per_op"`
	RowsPerOp  float64 `json:"rows_per_op"`
	ExecMs     float64 `json:"exec_ms_per_op"`
}

type probe struct {
	env *Env
	lsn string
	cpu int64
}

func (e *Env) cpuMicros(ctx context.Context) int64 {
	out, err := run(ctx, "docker", "exec", e.Container, "cat", "/sys/fs/cgroup/cpu.stat")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(out, "\n") {
		if f := strings.Fields(line); len(f) == 2 && f[0] == "usage_usec" {
			n, _ := strconv.ParseInt(f[1], 10, 64)
			return n
		}
	}
	return 0
}

// MemoryPeak is the container's peak memory in bytes since it started.
func (e *Env) MemoryPeak(ctx context.Context) int64 {
	out, err := run(ctx, "docker", "exec", e.Container, "cat", "/sys/fs/cgroup/memory.peak")
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	return n
}

// begin resets pg_stat_statements and records the WAL position and CPU time.
func (e *Env) begin(ctx context.Context) (*probe, error) {
	p := &probe{env: e, cpu: e.cpuMicros(ctx)}
	if _, err := e.Pool.Exec(ctx, "SELECT pg_stat_statements_reset()"); err != nil {
		return nil, fmt.Errorf("reset pg_stat_statements: %w", err)
	}
	if err := e.Pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&p.lsn); err != nil {
		return nil, fmt.Errorf("start server probe: %w", err)
	}
	return p, nil
}

var (
	dmlRe   = regexp.MustCompile(`(?i)^\s*(INSERT INTO|UPDATE|DELETE FROM)\s+"?([a-z_0-9]+)"?`)
	noiseRe = regexp.MustCompile(`(?i)^\s*(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|SELECT pg_stat_statements_reset|SET |SHOW )`)
)

// end reads what the server did since begin, divided by ops.
func (p *probe) end(ctx context.Context, ops int) (Server, error) {
	s := Server{RowsByTable: map[string]float64{}}
	n := float64(max(ops, 1))
	var wal float64
	if err := p.env.Pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::float8", p.lsn).Scan(&wal); err != nil {
		return s, fmt.Errorf("read WAL volume: %w", err)
	}
	s.WALBytes = wal / n
	s.CPUMs = float64(p.env.cpuMicros(ctx)-p.cpu) / 1000 / n
	rows, err := p.env.Pool.Query(ctx, `SELECT query, calls, rows, wal_fpi, total_exec_time, shared_blks_hit, shared_blks_read, shared_blks_dirtied
FROM pg_stat_statements ORDER BY total_exec_time DESC`)
	if err != nil {
		return s, fmt.Errorf("read pg_stat_statements: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var q string
		var calls, affected, fpi, hit, read, dirtied int64
		var ms float64
		if err := rows.Scan(&q, &calls, &affected, &fpi, &ms, &hit, &read, &dirtied); err != nil {
			return s, fmt.Errorf("scan pg_stat_statements: %w", err)
		}
		if noiseRe.MatchString(q) || strings.Contains(q, "pg_stat_statements") || strings.Contains(q, "pg_current_wal") {
			continue
		}
		s.Statements += float64(calls) / n
		s.ExecMs += ms / n
		s.WALFPI += float64(fpi) / n
		s.BlocksHit += float64(hit) / n
		s.BlocksRead += float64(read) / n
		s.BlocksDirty += float64(dirtied) / n
		s.SQL = append(s.SQL, Statement{Query: q, CallsPerOp: float64(calls) / n, RowsPerOp: float64(affected) / n, ExecMs: ms / n})
		if m := dmlRe.FindStringSubmatch(q); m != nil {
			s.ModifiedRows += float64(affected) / n
			s.RowsByTable[m[2]] += float64(affected) / n
		}
	}
	return s, rows.Err()
}

// TableSize is the physical footprint of one table.
type TableSize struct {
	Table      string `json:"table"`
	Rows       int64  `json:"rows"`
	HeapBytes  int64  `json:"heap_bytes"`
	ToastBytes int64  `json:"toast_bytes"`
	IndexBytes int64  `json:"index_bytes"`
	TotalBytes int64  `json:"total_bytes"`
}

// Sizes reports every user table's footprint. Rows are exact counts.
func (e *Env) Sizes(ctx context.Context) ([]TableSize, error) {
	rows, err := e.Pool.Query(ctx, `SELECT c.relname, pg_relation_size(c.oid),
	COALESCE(pg_total_relation_size(NULLIF(c.reltoastrelid, 0)), 0), pg_indexes_size(c.oid), pg_total_relation_size(c.oid)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("read table sizes: %w", err)
	}
	var out []TableSize
	for rows.Next() {
		var t TableSize
		if err := rows.Scan(&t.Table, &t.HeapBytes, &t.ToastBytes, &t.IndexBytes, &t.TotalBytes); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan table size: %w", err)
		}
		out = append(out, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read table sizes: %w", err)
	}
	var kept []TableSize
	for _, t := range out {
		if err := e.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM "+t.Table).Scan(&t.Rows); err != nil {
			return nil, fmt.Errorf("count rows of %s: %w", t.Table, err)
		}
		if t.Rows > 0 {
			kept = append(kept, t)
		}
	}
	return kept, nil
}
