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

// errFenceTableRequired refuses a run on a gated registry whose promotion
// state table it cannot name.
var errFenceTableRequired = errors.New("CDCConfig.SchemaRegistryTable is required: the run's registry was admitted by the generation gate, " +
	"so its schemas have a promotion state the run's marks must check")

// promotionFence answers the check every transaction of the run that marks
// change_log entries makes first (cdcv2.Config.Fence, #742). While an
// EAV-to-bound promotion of the schema is backfilled the marks are refused,
// so the rows the backfill queued stay dirty until the promoted declaration
// is active and are exported under it. Once a promotion activated a
// generation after the one the run loaded, they are refused too, so a run
// that kept going across the apply never consumes them. The generation the
// run loaded is the registry's (schemaledger.Tracker). A registry that
// cannot say it is refused once a promotion raised the schema's floor. A
// run whose registry has no ledger, and that names no registry table, has
// no promotion to check and gets nil.
func promotionFence(cfg CDCConfig, registry forma.SchemaRegistry) (func(context.Context, *sql.Tx, int16) error, error) {
	table := cfg.SchemaRegistryTable
	if table == "" {
		if r, ok := registry.(registryTabler); ok {
			table = r.SchemaRegistryTable()
		}
	}
	tracker, tracked := registry.(schemaledger.Tracker)
	if table == "" {
		if tracked {
			return nil, errFenceTableRequired
		}
		return nil, nil
	}
	var loaded func(int16) (int64, bool)
	if tracked {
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
		return "", nil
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
