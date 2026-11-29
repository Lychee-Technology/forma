package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// unbackfilledPromotions refuses each EAV-to-bound promotion of plan unless
// the schema's writers are fenced and drained (promotionstate) and every
// row of the schema mirrors the attribute's eav_data record in the column
// (#742). It judges through backfill-promotion's own verdicts, in the
// transaction the apply records its generation in, so the apply refuses
// exactly while the backfill has work left, and the fence guarantees no
// write lands between that judgement and the activation. Without it the
// binding would activate over a NULL column on every row written before
// it, and every route would read those rows without the attribute. A
// binding the ownership rule refuses is not judged: its column belongs to
// another attribute, and the refusal already names it.
func unbackfilledPromotions(ctx context.Context, q eavpromote.Querier, opts ledgerToolOptions,
	active schemaledger.Generation, plan schemaledger.Plan) ([]string, error) {
	owned := make(map[int16]bool, len(plan.Columns))
	for _, c := range plan.Columns {
		owned[c.Entry.AttrID] = true
	}
	var refusals []string
	fenced := false
	for _, t := range eavpromote.Pending(plan, active) {
		if owned[t.Meta.AttributeID] {
			continue
		}
		if opts.entityMain == "" || opts.eavTable == "" {
			return nil, fmt.Errorf("%s is an EAV-to-bound promotion, which apply-schema verifies against the stored data: "+
				"--entity-main-table and --eav-table are required", t)
		}
		if !fenced {
			err := promotionstate.Drained(ctx, q, opts.schemaTable, plan.SchemaID)
			if errors.Is(err, promotionstate.ErrNotFrozen) {
				return append(refusals, fmt.Sprintf("schema %s (id %d): an EAV-to-bound promotion is refused unless the schema's writers "+
					"are fenced: %v; run forma-tools backfill-promotion with this declaration, which fences them and backfills, "+
					"then apply again", plan.SchemaName, plan.SchemaID, err)), nil
			}
			if err != nil {
				return nil, fmt.Errorf("read the write fence of schema %s: %w", plan.SchemaName, err)
			}
			fenced = true
		}
		report, err := eavpromote.Verify(ctx, q, opts.promotionTables(), t)
		if err != nil {
			return nil, fmt.Errorf("verify the backfill of %s: %w", t, err)
		}
		if n := report.Unmirrored(); n > 0 {
			refusals = append(refusals, fmt.Sprintf("%s: the EAV-to-bound promotion is refused while %d row(s) of %s do not mirror "+
				"the attribute's eav_data record in the column (%s); run forma-tools backfill-promotion with this declaration "+
				"and repair the rows it lists, then apply again", t, n, opts.entityMain, report.Summary()))
		}
	}
	return refusals, nil
}

// promotionStateBefore is what recordPromotionState needs to know of a
// schema before its new generation is recorded.
type promotionStateBefore struct {
	active   schemaledger.Generation
	state    promotionstate.State
	promotes bool
}

// readPromotionState reads plan's schema's active generation and promotion
// state in the apply's transaction, before the generation moves.
func readPromotionState(ctx context.Context, tx pgx.Tx, schemaTable string, plan schemaledger.Plan) (promotionStateBefore, error) {
	active, _, err := schemaledger.ReadActive(ctx, tx, schemaTable, plan.SchemaID)
	if err != nil {
		return promotionStateBefore{}, fmt.Errorf("read the active generation of schema %s: %w", plan.SchemaName, err)
	}
	state, err := promotionstate.Read(ctx, tx, schemaTable, plan.SchemaID)
	if err != nil {
		return promotionStateBefore{}, fmt.Errorf("read the promotion state of schema %s: %w", plan.SchemaName, err)
	}
	return promotionStateBefore{active: active, state: state, promotes: len(eavpromote.Pending(plan, active)) > 0}, nil
}

// recordPromotionState writes, in the transaction that records generation,
// what the generation changes in its schema's promotion state. A promotion
// lowers the write fence and raises the writer floor to generation, so a
// process that loaded an earlier one refuses to write. A generation recorded
// from a verified one is verified too: every promotion it activates was
// verified in this transaction (unbackfilledPromotions), and it binds no
// other attribute that could hold a retained record.
func recordPromotionState(ctx context.Context, tx pgx.Tx, schemaTable string, plan schemaledger.Plan,
	before promotionStateBefore, generation int64) error {
	if before.promotes {
		if err := promotionstate.Activate(ctx, tx, schemaTable, plan.SchemaID, generation); err != nil {
			return err
		}
	}
	if !schemaledger.Verified(before.active, before.state) {
		return nil
	}
	return promotionstate.MarkVerified(ctx, tx, schemaTable, plan.SchemaID, generation)
}
