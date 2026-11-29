package cdc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
	internalcdc "github.com/lychee-technology/forma/internal/cdc"
	"github.com/lychee-technology/forma/internal/cdcv2"
	"github.com/lychee-technology/forma/internal/publication"
	"go.uber.org/zap"
)

func TestRunOnceRequiresSchemaRegistry(t *testing.T) {
	_, err := RunOnce(context.Background(), Config{}, nil, false, zap.NewNop(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "schema registry is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRunnerRunOnceRequiresSchemaRegistry(t *testing.T) {
	runner := NewRunner(zap.NewNop())
	_, err := runner.RunOnce(context.Background(), Config{}, nil, false, nil)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "schema registry is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// emptyRegistry satisfies the registry precondition; the configuration
// refusals come before any schema is looked up.
type emptyRegistry struct{}

func (emptyRegistry) GetSchemaAttributeCacheByName(string) (int16, forma.SchemaAttributeCache, error) {
	return 0, nil, errors.New("no schemas")
}

func (emptyRegistry) GetSchemaAttributeCacheByID(int16) (string, forma.SchemaAttributeCache, error) {
	return "", nil, errors.New("no schemas")
}

func (emptyRegistry) GetSchemaByName(string) (int16, forma.JSONSchema, error) {
	return 0, forma.JSONSchema{}, errors.New("no schemas")
}

func (emptyRegistry) GetSchemaByID(int16) (string, forma.JSONSchema, error) {
	return "", forma.JSONSchema{}, errors.New("no schemas")
}

func (emptyRegistry) ListSchemas() []string { return nil }

// A caller outside the module's internal packages must be able to tell a
// configuration the V2 writer cannot run from an operational failure with
// errors.Is, through both public entry points. A PostgreSQL flush marks its
// whole batch in one statement, so a batch above cdcv2.MaxMarkEntries is
// refused before any AWS, Postgres or DuckDB setup; on Aurora DSQL the same
// batch publishes in generations and passes the check.
func TestRunOnceRefusesABatchAPostgreSQLMarkCannotBind(t *testing.T) {
	entrypoints := map[string]func(Config) error{
		"RunOnce": func(cfg Config) error {
			_, err := RunOnce(context.Background(), cfg, nil, false, zap.NewNop(), emptyRegistry{})
			return err
		},
		"FlushRunner.RunOnce": func(cfg Config) error {
			runner := NewFlushRunner(zap.NewNop())
			defer func() { _ = runner.Close() }()
			_, err := runner.RunOnce(context.Background(), cfg, nil, false, emptyRegistry{})
			return err
		},
	}
	for entry, run := range entrypoints {
		t.Run(entry, func(t *testing.T) {
			err := run(Config{BatchSize: cdcv2.MaxMarkEntries + 1})
			if !errors.Is(err, ErrBatchSizeTooLarge) {
				t.Fatalf("errors.Is(%v, ErrBatchSizeTooLarge) = false", err)
			}
		})
	}
	if err := (Config{BatchSize: cdcv2.MaxMarkEntries + 1, Engine: forma.EngineAuroraDSQL}).ValidateFlush(); err != nil {
		t.Fatalf("a DSQL batch publishes in generations of at most %d entries, so any size runs: %v", cdcv2.DSQLGenerationLimit, err)
	}
}

// A caller-supplied registry that is not the generation gate's names no
// schema registry table, so a run that names none either cannot find the
// EAV-to-bound promotion state its marks must check. Both public entry
// points refuse it with a sentinel a caller can match, before any setup
// (R3-F1), rather than flush without the fence.
func TestRunOnceRefusesARunThatCannotFindItsPromotionFence(t *testing.T) {
	cfg := Config{RegistryEpochs: map[int16]int64{}, PGHost: "unreachable.invalid", PGPort: 1}
	entrypoints := map[string]func() error{
		"RunOnce": func() error {
			_, err := RunOnce(context.Background(), cfg, nil, false, zap.NewNop(), emptyRegistry{})
			return err
		},
		"FlushRunner.RunOnce": func() error {
			runner := NewFlushRunner(zap.NewNop())
			defer func() { _ = runner.Close() }()
			_, err := runner.RunOnce(context.Background(), cfg, nil, false, emptyRegistry{})
			return err
		},
	}
	for entry, run := range entrypoints {
		t.Run(entry, func(t *testing.T) {
			if err := run(); !errors.Is(err, ErrSchemaRegistryTableRequired) {
				t.Fatalf("errors.Is(%v, ErrSchemaRegistryTableRequired) = false", err)
			}
		})
	}
	if ErrSchemaRegistryTableRequired != internalcdc.ErrSchemaRegistryTableRequired {
		t.Fatal("cdc.ErrSchemaRegistryTableRequired must be the value internal/cdc returns")
	}
}

// The writer's refusals are the publication package's sentinels, so a
// scheduler on the public API matches them by value: AWAITING_INIT calls for
// a cdc-init, a missing record for init-db.
func TestPublicationSentinelsAreTheWriterValues(t *testing.T) {
	pairs := map[string][2]error{
		"no record":     {ErrNoPublicationRecord, publication.ErrNoRecord},
		"awaiting init": {ErrAwaitingInit, publication.ErrAwaitingInit},
		"dropped":       {ErrSchemaDropped, publication.ErrDropped},
		"unresolved":    {ErrPublicationUnresolved, cdcv2.ErrUnresolved},
		"batch size":    {ErrBatchSizeTooLarge, internalcdc.ErrBatchSizeTooLarge},
	}
	for name, p := range pairs {
		if p[0] != p[1] {
			t.Fatalf("%s: the public sentinel must be the value the writer returns", name)
		}
	}
}

// #768: a lost schema lock reaches RunOnce's error, so a scheduler on the
// public API must be able to tell it (retry later) from a configuration or
// data error with errors.Is. The real path needs a database whose lease
// lapses mid-flush, so this builds the error the way the flush path does: a
// held context cancelled with the loss as its cause (the lease renewal loop),
// named by WithLockLoss over the cut-short work (processSchema), then wrapped
// per schema and joined (processSchemas). internal/cdc's
// TestProcessSchemas_ReturnsALostLock drives that path itself.
func TestErrSchemaLockLostMatchesTheFlushPathError(t *testing.T) {
	if ErrSchemaLockLost != internalcdc.ErrSchemaLockLost {
		t.Fatal("cdc.ErrSchemaLockLost must be the value internal/cdc returns")
	}
	held, cancel := context.WithCancelCause(context.Background())
	cancel(fmt.Errorf("%w: schema 7's lease was not renewed within 45s", internalcdc.ErrSchemaLockLost))
	work := fmt.Errorf("execute flush: %w", held.Err())
	err := errors.Join(
		fmt.Errorf("schema 7: %w", internalcdc.WithLockLoss(held, work)),
		fmt.Errorf("schema 8: %w", errors.New("unrelated failure")),
	)
	if !errors.Is(err, ErrSchemaLockLost) {
		t.Fatalf("errors.Is(%v, cdc.ErrSchemaLockLost) = false", err)
	}
	if errors.Is(errors.New("schema lock lost"), ErrSchemaLockLost) {
		t.Fatal("matching must be by value, not by message")
	}
}

// #768: a schema whose attribute metadata cache cannot be resolved fails the
// flush pre-flight, and both RunOnce paths return that error. The real path
// needs AWS and PostgreSQL before it reaches the pre-flight, so this builds
// the error the way the flush path does: the registry lookup failure wrapped
// by resolveRequiredAttrCache, or its empty-cache refusal, then wrapped by
// processSchemas' pre-flight frame. internal/cdc's
// TestProcessSchemas_AbortsWhenSchemaCacheUnavailable drives that path itself.
func TestErrSchemaAttrCacheUnavailableMatchesTheFlushPathError(t *testing.T) {
	if ErrSchemaAttrCacheUnavailable != internalcdc.ErrSchemaAttrCacheUnavailable {
		t.Fatal("cdc.ErrSchemaAttrCacheUnavailable must be the value internal/cdc returns")
	}
	lookupErr := errors.New("schema unavailable")
	cases := map[string]error{
		"registry lookup failed": fmt.Errorf("resolve attribute cache for schema %d: %w: %w",
			7, internalcdc.ErrSchemaAttrCacheUnavailable, lookupErr),
		"empty cache": fmt.Errorf("schema %d has an empty attribute metadata cache: %w",
			7, internalcdc.ErrSchemaAttrCacheUnavailable),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			err := fmt.Errorf("cdc flush pre-flight: %w", cause)
			if !errors.Is(err, ErrSchemaAttrCacheUnavailable) {
				t.Fatalf("errors.Is(%v, cdc.ErrSchemaAttrCacheUnavailable) = false", err)
			}
			if errors.Is(err, ErrSchemaLockLost) {
				t.Fatal("an attribute cache failure must not match the lost-lock sentinel")
			}
		})
	}
	// The sentinel alone does not say whether a retry can help: a registry
	// lookup failure keeps the registry's own error reachable, so a caller
	// can recognise a transient one, while missing metadata carries no such
	// cause (R2-F1).
	if !errors.Is(fmt.Errorf("cdc flush pre-flight: %w", cases["registry lookup failed"]), lookupErr) {
		t.Fatal("a registry lookup failure must keep the registry's error reachable")
	}
	if errors.Is(cases["empty cache"], lookupErr) {
		t.Fatal("an empty cache must not carry a registry lookup error")
	}
	if errors.Is(errors.New("schema attribute metadata cache unavailable"), ErrSchemaAttrCacheUnavailable) {
		t.Fatal("matching must be by value, not by message")
	}
}
