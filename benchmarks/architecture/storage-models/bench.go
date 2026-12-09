package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Work is the result of one workload inside a cell.
type Work struct {
	Status  string  `json:"status"` // OK, UNSUPPORTED or ERROR
	Detail  string  `json:"detail,omitempty"`
	Latency Latency `json:"latency"`
	Server  *Server `json:"server,omitempty"`
}

// Verification is the oracle check that closes a cell.
type Verification struct {
	PointReads     int      `json:"point_reads"`
	Queries        int      `json:"queries"`
	ExportEntities int      `json:"export_entities"`
	Mismatches     int      `json:"mismatches"`
	Details        []string `json:"details,omitempty"`
}

// Cell is everything measured for one (candidate, profile, scale,
// durability, repetition) combination, from an empty server.
type Cell struct {
	Candidate    string          `json:"candidate"`
	Spec         ProfileSpec     `json:"spec"`
	N            int             `json:"entities"`
	Rep          int             `json:"repetition"`
	SyncCommit   string          `json:"synchronous_commit"`
	Seed         uint64          `json:"seed"`
	StartedAt    string          `json:"started_at"`
	LoadSeconds  float64         `json:"load_seconds"`
	Sizes        []TableSize     `json:"sizes"`
	Workloads    map[string]Work `json:"workloads"`
	Verification Verification    `json:"verification"`
	MemoryPeak   int64           `json:"container_memory_peak_bytes"`
	Failure      string          `json:"failure,omitempty"`
}

type cellRun struct {
	ctx  context.Context
	env  *Env
	s    Store
	g    Gen
	o    *Oracle
	n    int
	cell *Cell
	mu   sync.Mutex // guards o during the concurrent workload
}

// target spreads operation k of a workload over the first 90% of the loaded
// rows. The last 10% is reserved for deletes, so no workload updates a row
// another one removed.
func (r *cellRun) target(salt uint64, k int) int {
	return int(r.g.pick(mix(salt<<20^uint64(k)), int64(r.n*9/10)))
}

// measure runs op up to count times or until budget is spent, one client,
// and records client latency and what the server did per operation.
func (r *cellRun) measure(name string, count int, budget time.Duration, probed bool, op func(k int) error) {
	var p *probe
	var err error
	if probed {
		if p, err = r.env.begin(r.ctx); err != nil {
			r.cell.Workloads[name] = Work{Status: "ERROR", Detail: err.Error()}
			return
		}
	}
	samples := make([]time.Duration, 0, count)
	start := time.Now()
	for k := 0; k < count && (k < 5 || time.Since(start) < budget); k++ {
		t := time.Now()
		if err = op(k); err != nil {
			break
		}
		samples = append(samples, time.Since(t))
	}
	w := Work{Status: "OK", Latency: summarize(samples, time.Since(start))}
	switch {
	case errors.Is(err, ErrUnsupported):
		w.Status = "UNSUPPORTED"
	case err != nil:
		w.Status, w.Detail = "ERROR", err.Error()
	case probed:
		srv, perr := p.end(r.ctx, len(samples))
		if perr != nil {
			w.Status, w.Detail = "ERROR", perr.Error()
		}
		if r.cell.Rep != 1 {
			srv.SQL = nil
		}
		w.Server = &srv
	}
	r.cell.Workloads[name] = w
}

func (r *cellRun) reads(prefix string, gets, queries int) {
	r.measure(prefix+"point-get", gets, 20*time.Second, prefix == "", func(k int) error {
		_, err := r.s.Get(r.ctx, r.g.ID(r.target(1, k)))
		return err
	})
	for qi, q := range benchQueries(r.g, 0) {
		r.measure(prefix+"query:"+q.Name, queries, 20*time.Second, prefix == "", func(k int) error {
			_, err := r.s.Query(r.ctx, benchQueries(r.g, k)[qi])
			return err
		})
	}
}

// update applies the same write to the store and, on success, to the oracle.
func (r *cellRun) update(idx int, attrs []string, salt uint64, unset ...string) error {
	set := map[string]AttrValue{}
	for _, name := range attrs {
		if a, ok := r.g.P.ByName[name]; ok && a.Shape == Scalar {
			set[name] = AttrValue{Shape: Scalar, Sc: r.g.scalar(idx, a, salt)}
		}
	}
	id := r.g.ID(idx)
	if err := r.s.Update(r.ctx, id, set, unset); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.o.Update(id, set, unset)
}

// wideAttrs are the attributes of the 20-attribute update, where the profile
// has them. None of them is part of the unique key.
var wideAttrs = []string{"status", "due_at", "amount", "priority", "active", "region", "score", "grade",
	"x000", "x001", "x002", "x003", "x004", "x005", "x006", "x007", "x008", "x009", "x010", "x011"}

func (r *cellRun) writes() {
	w := func(name string, count int, op func(k int) error) { r.measure(name, count, 60*time.Second, true, op) }
	w("update-1-bound", 500, func(k int) error { return r.update(r.target(2, k), []string{"status"}, 31) })
	w("update-1-unbound", 500, func(k int) error { return r.update(r.target(3, k), []string{"x000"}, 32) })
	w("update-5-mixed", 500, func(k int) error {
		return r.update(r.target(4, k), []string{"status", "amount", "x000", "x001", "x002"}, 33)
	})
	w("update-20", 300, func(k int) error { return r.update(r.target(5, k), wideAttrs, 34) })
	w("unset-1-unbound", 300, func(k int) error { return r.update(r.target(6, k), nil, 0, "x001") })
	w("create", 500, func(k int) error {
		e := r.g.Entity(r.n + k)
		if err := r.s.Create(r.ctx, e); err != nil {
			return err
		}
		return r.o.Create(e)
	})
	w("batch-create-50", 20, func(k int) error {
		batch := make([]Entity, 50)
		for i := range batch {
			batch[i] = r.g.Entity(r.n + 100000 + k*50 + i)
		}
		if err := r.s.BatchCreate(r.ctx, batch); err != nil {
			return err
		}
		return r.o.BatchCreate(batch)
	})
	w("delete", 300, func(k int) error {
		id := r.g.ID(r.n - 1 - k)
		if err := r.s.Delete(r.ctx, id); err != nil {
			return err
		}
		return r.o.Delete(id)
	})
}

// concurrent runs 16 clients for 20 seconds on a 70% point read, 20%
// five-attribute update, 10% indexed query mix. Every update writes values
// that depend only on the row, so the final state does not depend on the
// interleaving and the oracle can still be compared.
func (r *cellRun) concurrent() {
	const clients, dur = 16, 20 * time.Second
	kinds := []string{"point-get", "update-5-mixed", "query:indexed-eq-range-sort"}
	samples := make([][][]time.Duration, clients)
	var failures atomic.Int64
	var firstErr atomic.Value
	var wg sync.WaitGroup
	start := time.Now()
	for c := 0; c < clients; c++ {
		samples[c] = make([][]time.Duration, len(kinds))
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for k := 0; time.Since(start) < dur; k++ {
				idx, kind := r.target(uint64(100+c), k), 0
				t := time.Now()
				var err error
				switch k % 10 {
				case 7, 8:
					kind, err = 1, r.update(idx, []string{"status", "amount", "x000", "x001", "x002"}, 77)
				case 9:
					kind = 2
					_, err = r.s.Query(r.ctx, benchQueries(r.g, c*1000+k)[0])
				default:
					_, err = r.s.Get(r.ctx, r.g.ID(idx))
				}
				if err != nil {
					failures.Add(1)
					firstErr.CompareAndSwap(nil, err.Error())
					continue
				}
				samples[c][kind] = append(samples[c][kind], time.Since(t))
			}
		}(c)
	}
	wg.Wait()
	wall := time.Since(start)
	total := 0
	for ki, kind := range kinds {
		var all []time.Duration
		for c := range samples {
			all = append(all, samples[c][ki]...)
		}
		total += len(all)
		r.cell.Workloads["concurrent-16:"+kind] = Work{Status: "OK", Latency: summarize(all, wall)}
	}
	w := Work{Status: "OK", Latency: Latency{Ops: total, Seconds: wall.Seconds(), OpsPerSec: float64(total) / wall.Seconds()},
		Detail: fmt.Sprintf("%d failed operations (aborts or errors)", failures.Load())}
	if msg, ok := firstErr.Load().(string); ok {
		w.Status, w.Detail = "ERROR", w.Detail+": "+msg
	}
	r.cell.Workloads["concurrent-16:all"] = w
}

// projection measures a binding change in both directions and the rebuild.
func (r *cellRun) projection() {
	p, ok := r.s.(Projector)
	if !ok || r.s.Name() == "A-prod" {
		for _, name := range []string{"promote", "demote", "rebuild"} {
			r.cell.Workloads[name] = Work{Status: "UNSUPPORTED"}
		}
		return
	}
	step := func(name string, fn func() (int64, error)) {
		var rows int64
		r.measure(name, 1, time.Hour, true, func(int) error {
			var err error
			rows, err = fn()
			return err
		})
		w := r.cell.Workloads[name]
		w.Detail = fmt.Sprintf("%d rows written by the candidate's statements; %s", rows, w.Detail)
		r.cell.Workloads[name] = w
	}
	step("promote", func() (int64, error) { return p.Promote(r.ctx, "x001", "bigint_03") })
	step("rebuild", func() (int64, error) { return p.Rebuild(r.ctx) })
	step("demote", func() (int64, error) { return p.Demote(r.ctx, "x001") })
}

func (r *cellRun) mismatch(format string, args ...any) {
	v := &r.cell.Verification
	v.Mismatches++
	if len(v.Details) < 10 {
		v.Details = append(v.Details, fmt.Sprintf(format, args...))
	}
}

// export streams the whole dataset into the Parquet sink, then streams it a
// second time, unmeasured, to compare every exported entity with the oracle.
func (r *cellRun) export() {
	sink, err := newParquetSink(r.ctx, r.g.P)
	if err != nil {
		r.cell.Workloads["export"] = Work{Status: "ERROR", Detail: err.Error()}
		return
	}
	var bytes int64
	r.measure("export", 1, time.Hour, true, func(int) error {
		if err := r.s.Export(r.ctx, sink.add); err != nil {
			return err
		}
		var err error
		bytes, err = sink.finish(r.ctx)
		return err
	})
	w := r.cell.Workloads["export"]
	if w.Status != "OK" {
		return
	}
	w.Detail = fmt.Sprintf("%d entities, %.0f entities/s, Parquet file %d bytes", sink.rows, float64(sink.rows)/w.Latency.Seconds, bytes)
	r.cell.Workloads["export"] = w
	seen := 0
	err = r.s.Export(r.ctx, func(e Entity) error {
		seen++
		want, werr := r.o.Get(e.ID)
		if werr != nil || want.Canonical() != e.Canonical() {
			r.mismatch("export row %s: %s", e.ID, lineDiff(want.Canonical(), e.Canonical()))
		}
		return nil
	})
	if err != nil {
		r.mismatch("export verification pass failed: %v", err)
	}
	live := 0
	r.o.Live(func(Entity) { live++ })
	if live != seen {
		r.mismatch("export returned %d entities, the oracle has %d live", seen, live)
	}
	r.cell.Verification.ExportEntities = seen
}

// verify compares point reads of touched and untouched rows and every query
// with the oracle.
func (r *cellRun) verify() {
	ids := make([]string, 0, len(r.o.over)+500)
	for id := range r.o.over {
		ids = append(ids, id)
	}
	for k := 0; k < 500; k++ {
		ids = append(ids, r.g.ID(r.target(9, k)))
	}
	for _, id := range ids {
		want, werr := r.o.Get(id)
		got, gerr := r.s.Get(r.ctx, id)
		if class(werr) != class(gerr) {
			r.mismatch("row %s: oracle %s, store %s (%v)", id, class(werr), class(gerr), gerr)
		} else if werr == nil && want.Canonical() != got.Canonical() {
			r.mismatch("row %s: %s", id, lineDiff(want.Canonical(), got.Canonical()))
		}
	}
	r.cell.Verification.PointReads = len(ids)
	for v := 0; v < 3; v++ {
		for _, q := range benchQueries(r.g, v) {
			want := r.o.Query(q)
			got, err := r.s.Query(r.ctx, q)
			if err != nil || want.Total != got.Total || fmt.Sprint(want.IDs) != fmt.Sprint(got.IDs) {
				r.mismatch("query %s variant %d: oracle total %d, store total %d, err %v", q.Name, v, want.Total, got.Total, err)
			}
			r.cell.Verification.Queries++
		}
	}
}

// RunCell measures one cell from an empty server.
func RunCell(ctx context.Context, env *Env, name string, spec ProfileSpec, n, rep int) Cell {
	cell := Cell{Candidate: name, Spec: spec, N: n, Rep: rep, SyncCommit: env.SyncCommit, Seed: DefaultSeed,
		StartedAt: time.Now().UTC().Format(time.RFC3339), Workloads: map[string]Work{}}
	defer env.Stop(ctx)
	t := time.Now()
	s, g, err := prepare(ctx, env, name, spec, n)
	if err != nil {
		cell.Failure = err.Error()
		return cell
	}
	cell.LoadSeconds = time.Since(t).Seconds()
	r := &cellRun{ctx: ctx, env: env, s: s, g: g, o: NewOracle(g, n), n: n, cell: &cell}
	if cell.Sizes, err = env.Sizes(ctx); err != nil {
		cell.Failure = err.Error()
		return cell
	}
	if err := env.Restart(ctx); err != nil {
		cell.Failure = err.Error()
		return cell
	}
	if err := rebind(ctx, s, env); err != nil {
		cell.Failure = err.Error()
		return cell
	}
	r.reads("cold:", 200, 5)
	r.reads("", 2000, 100)
	if env.SyncCommit == "on" {
		r.measure("create", 200, 60*time.Second, true, func(k int) error { return s.Create(ctx, g.Entity(n+k)) })
		r.measure("update-1-bound", 200, 60*time.Second, true, func(k int) error { return r.update(r.target(2, k), []string{"status"}, 31) })
		return cell
	}
	r.writes()
	r.concurrent()
	r.verify()
	r.export()
	r.projection()
	cell.MemoryPeak = env.MemoryPeak(ctx)
	return cell
}

// rebind points a store at the pool opened after a server restart.
func rebind(ctx context.Context, s Store, env *Env) error {
	switch st := s.(type) {
	case *eavStore:
		st.pool = env.Pool
	case *docStore:
		st.pool = env.Pool
	case *prodStore:
		st.pool = env.Pool
		return st.Open(ctx)
	}
	return nil
}
