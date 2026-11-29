package cdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// registryTabler is a registry that names the schema registry table its
// generation ledger lives beside, as the gated file registry does.
type registryTabler interface {
	SchemaRegistryTable() string
}

// ErrSchemaRegistryTableRequired refuses a CDC run that cannot name the
// schema registry table its schemas' promotion state lives beside
// (CDCConfig.SchemaRegistryTable), before any I/O. Every transaction of a
// run that marks change_log entries flushed checks that state first
// (#742), and a run that cannot find it cannot tell whether a promotion
// is being backfilled: it would consume the entries the backfill queued
// under the declaration the promotion replaces.
var ErrSchemaRegistryTableRequired = errors.New("CDCConfig.SchemaRegistryTable is required: the run's marks check the EAV-to-bound " +
	"promotion state that lives beside the schema registry table")

// fenceTable answers the schema registry table whose promotion state the
// run's marks check: cfg's, or else the one the run's registry was gated
// against. It refuses a run that names neither, and one whose registry was
// gated against another table than cfg names.
func fenceTable(cfg CDCConfig, registry forma.SchemaRegistry) (string, error) {
	table := cfg.SchemaRegistryTable
	if r, ok := registry.(registryTabler); ok {
		gated := r.SchemaRegistryTable()
		switch {
		case table == "":
			table = gated
		case gated != "" && gated != table:
			return "", fmt.Errorf("CDCConfig.SchemaRegistryTable names %s, but the run's registry was gated against %s: %w",
				table, gated, ErrSchemaRegistryTableRequired)
		}
	}
	if table == "" {
		return "", fmt.Errorf("name it, or give the run a registry gated against it: %w", ErrSchemaRegistryTableRequired)
	}
	return table, nil
}

// promotionFence answers the check every transaction of the run that marks
// change_log entries makes first (cdcv2.Config.Fence, #742). While an
// EAV-to-bound promotion of the schema is backfilled the marks are refused,
// so the rows the backfill queued stay dirty until the promoted declaration
// is active and are exported under it. Once a promotion activated a
// generation after the one the run loaded, they are refused too, so a run
// that kept going across the apply never consumes them.
//
// It never answers a run without a fence: a run that cannot name the state
// table is refused (fenceTable), and a state table that does not exist
// fails each check. The generation the run loaded is the registry's
// (schemaledger.Tracker). A registry that cannot say it is refused once a
// promotion raised the schema's writer floor, so a caller-supplied registry
// flushes a schema only while no promotion of it has activated or is being
// backfilled (R3-F1).
func promotionFence(cfg CDCConfig, registry forma.SchemaRegistry) (func(context.Context, *sql.Tx, int16) error, error) {
	table, err := fenceTable(cfg, registry)
	if err != nil {
		return nil, err
	}
	var loaded func(int16) (int64, bool)
	if tracker, ok := registry.(schemaledger.Tracker); ok {
		loaded = tracker.LoadedGeneration
	}
	fence := promotionstate.NewFence(cfg.Engine, table, loaded)
	return func(ctx context.Context, tx *sql.Tx, schemaID int16) error {
		return fence.CheckSQL(ctx, tx, schemaID)
	}, nil
}

// fenced answers why schemaID's promotion fence refuses the run's marks
// now, and "" when it admits them. It reads before a flush exports
// anything, so a frozen schema stages no object. The publication
// transaction checks again (cdcv2.Config.Fence): this read only spares the
// work.
func (c *schemaFlushContext) fenced(ctx context.Context, schemaID int16) (string, error) {
	if c.fence == nil {
		return "", fmt.Errorf("read the promotion fence of schema %d: %w", schemaID, ErrSchemaRegistryTableRequired)
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", fmt.Errorf("read the promotion fence of schema %d: %w", schemaID, err)
	}
	defer func() { _ = tx.Rollback() }()
	refusal := c.fence(ctx, tx, schemaID)
	if errors.Is(refusal, promotionstate.ErrWritesFrozen) || errors.Is(refusal, promotionstate.ErrStaleGeneration) {
		return refusal.Error(), nil
	}
	if refusal != nil {
		return "", fmt.Errorf("read the promotion fence of schema %d: %w", schemaID, refusal)
	}
	return "", nil
}
