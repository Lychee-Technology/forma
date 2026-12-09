package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Candidates lists every store in the order the report uses.
var Candidates = []string{"A-prod", "A-slice", "B", "C", "C-expr", "J"}

// DefaultSeed is the dataset seed of every published run.
const DefaultSeed = 956

// NewStore builds a candidate over env with its own copy of the profile, so
// a binding change in one store never leaks into another.
func NewStore(name string, env *Env, spec ProfileSpec) (Store, *Profile, error) {
	p, err := NewProfile(spec)
	if err != nil {
		return nil, nil, err
	}
	b := newBase(env.Pool, p)
	switch name {
	case "A-slice":
		return &eavStore{base: b, env: env}, p, nil
	case "A-prod":
		return &prodStore{eavStore: &eavStore{base: b, env: env}}, p, nil
	case "B":
		return &eavStore{base: b, env: env, canonical: true}, p, nil
	case "C":
		return &docStore{base: b, env: env, mode: modeC}, p, nil
	case "C-expr":
		return &docStore{base: b, env: env, mode: modeCExpr}, p, nil
	case "J":
		return &docStore{base: b, env: env, mode: modeJ}, p, nil
	}
	return nil, nil, fmt.Errorf("unknown candidate %q, expected one of %s", name, strings.Join(Candidates, ", "))
}

// prepare starts a fresh server and returns a set-up, loaded store.
func prepare(ctx context.Context, env *Env, name string, spec ProfileSpec, n int) (Store, Gen, error) {
	if err := env.Start(ctx); err != nil {
		return nil, Gen{}, err
	}
	s, p, err := NewStore(name, env, spec)
	if err != nil {
		return nil, Gen{}, err
	}
	g := Gen{Seed: DefaultSeed, P: p}
	if err := s.Setup(ctx); err != nil {
		return nil, g, fmt.Errorf("set up %s: %w", name, err)
	}
	if err := s.Load(ctx, g, n); err != nil {
		return nil, g, fmt.Errorf("load %s: %w", name, err)
	}
	if ps, ok := s.(*prodStore); ok {
		if err := ps.Open(ctx); err != nil {
			return nil, g, err
		}
	}
	return s, g, nil
}

func writeJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("create directory of %s: %w", path, err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

type common struct {
	tools      string
	out        string
	candidates string
	port       int
}

func (c *common) bind(fs *flag.FlagSet) {
	fs.StringVar(&c.tools, "tools", "build/forma-tools", "path of the forma-tools binary built from the pinned commit")
	fs.StringVar(&c.out, "out", "benchmarks/architecture/storage-models/results", "output directory")
	fs.StringVar(&c.candidates, "candidates", strings.Join(Candidates, ","), "comma-separated candidates")
	fs.IntVar(&c.port, "port", 15456, "host port of the PostgreSQL container")
}

func (c *common) env(sync string) *Env {
	return &Env{Container: "forma-spike-956", Port: c.port, SyncCommit: sync, Tools: c.tools}
}

// correctnessSpec binds all twelve core attributes and includes arrays, so
// bound and unbound forms of every type are exercised.
var correctnessSpec = ProfileSpec{Attrs: 30, Bound: 12, Density: 0.5, Arrays: true}

func runCorrectness(ctx context.Context, args []string) error {
	var c common
	fs := flag.NewFlagSet("correctness", flag.ExitOnError)
	c.bind(fs)
	n := fs.Int("n", 2000, "entities loaded before the scenarios run")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	var all []Check
	for _, name := range strings.Split(c.candidates, ",") {
		env := c.env("off")
		s, g, err := prepare(ctx, env, name, correctnessSpec, *n)
		if err != nil {
			env.Stop(ctx)
			return err
		}
		checks := RunCorrectness(ctx, s, g, *n)
		env.Stop(ctx)
		counts := map[string]int{}
		for _, ch := range checks {
			counts[ch.Status]++
		}
		fmt.Printf("%-8s %v\n", name, counts)
		all = append(all, checks...)
	}
	return writeJSON(filepath.Join(c.out, "correctness.json"), all)
}

func ints(csv string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(csv, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			return nil, fmt.Errorf("parse integer list %q: %w", csv, err)
		}
		out = append(out, n)
	}
	return out, nil
}

// bytesPerValue is a deliberately high estimate of the disk one stored
// attribute value needs, WAL included. It only guards against starting a
// cell that cannot fit.
const bytesPerValue = 600

func diskFree(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, fmt.Errorf("stat filesystem %s: %w", path, err)
	}
	return int64(st.Bavail) * st.Bsize, nil
}

func runBench(ctx context.Context, args []string) error {
	var c common
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	c.bind(fs)
	nList := fs.String("n", "100000", "comma-separated entity counts")
	attrList := fs.String("attrs", "50", "comma-separated logical attribute counts")
	reps := fs.Int("reps", 3, "independent repetitions per cell")
	spec := ProfileSpec{}
	fs.IntVar(&spec.Bound, "bound", 8, "attributes that carry a column binding (4 to 12)")
	fs.Float64Var(&spec.Density, "density", 0.5, "probability that an optional attribute is populated")
	fs.BoolVar(&spec.Arrays, "arrays", false, "include a list and an array of objects")
	fs.BoolVar(&spec.Zipf, "zipf", false, "skew generated values and operation targets")
	syncMode := fs.String("sync", "off", "synchronous_commit: off or on")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	ns, err := ints(*nList)
	if err != nil {
		return err
	}
	attrs, err := ints(*attrList)
	if err != nil {
		return err
	}
	for _, n := range ns {
		for _, a := range attrs {
			for rep := 1; rep <= *reps; rep++ {
				for _, name := range strings.Split(c.candidates, ",") {
					spec.Attrs = a
					if err := benchCell(ctx, &c, name, spec, n, rep, *syncMode); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// benchCell runs one cell unless its result file already exists, so an
// interrupted matrix resumes where it stopped.
func benchCell(ctx context.Context, c *common, name string, spec ProfileSpec, n, rep int, syncMode string) error {
	path := filepath.Join(c.out, "cells", fmt.Sprintf("%s__%s__n%d__sync-%s__r%d.json", name, spec, n, syncMode, rep))
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	free, err := diskFree("/")
	if err != nil {
		return err
	}
	need := int64(n) * int64(spec.Attrs) * bytesPerValue
	if need > free {
		return writeJSON(path, Cell{Candidate: name, Spec: spec, N: n, Rep: rep, SyncCommit: syncMode,
			Failure: fmt.Sprintf("SKIPPED(disk): estimated %d bytes needed, %d free", need, free)})
	}
	start := time.Now()
	cell := RunCell(ctx, c.env(syncMode), name, spec, n, rep)
	fmt.Printf("%s %-8s %s n=%d r%d sync=%s load=%.0fs total=%.0fs mismatches=%d %s\n", time.Now().UTC().Format("15:04:05"),
		name, spec, n, rep, syncMode, cell.LoadSeconds, time.Since(start).Seconds(), cell.Verification.Mismatches, cell.Failure)
	return writeJSON(path, cell)
}

// runPrepare sets up and loads one candidate and leaves the container
// running, for inspecting plans by hand.
func runPrepare(ctx context.Context, args []string) error {
	var c common
	fs := flag.NewFlagSet("prepare", flag.ExitOnError)
	c.bind(fs)
	n := fs.Int("n", 100000, "entities to load")
	attrs := fs.Int("attrs", 50, "logical attributes")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	env := c.env("off")
	_, _, err := prepare(ctx, env, c.candidates, ProfileSpec{Attrs: *attrs, Bound: 8, Density: 0.5}, *n)
	if err != nil {
		return err
	}
	fmt.Printf("%s loaded with %d entities: docker exec -it %s psql -U postgres\n", c.candidates, *n, env.Container)
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: storage-models <correctness|bench|report> [flags]")
		os.Exit(2)
	}
	ctx := context.Background()
	var err error
	switch os.Args[1] {
	case "correctness":
		err = runCorrectness(ctx, os.Args[2:])
	case "bench":
		err = runBench(ctx, os.Args[2:])
	case "report":
		err = runReport(ctx, os.Args[2:])
	case "prepare":
		err = runPrepare(ctx, os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
