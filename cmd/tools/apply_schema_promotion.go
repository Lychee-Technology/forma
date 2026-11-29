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
// the schema's writers are fenced and drained, a backfill pass completed
// under that very freeze (promotionstate.Armed), and every row of the
// schema mirrors the attribute's eav_data record in the column (#742). It
// requires that pass to have covered exactly the promotions this plan
// activates (eavpromote.PassKey): a pass over another declaration never
// queued the rows of a promotion it did not cover, so a retired attribute
// whose rows an earlier, released pass queued and an old-generation flush
// then consumed would activate with its published rows lacking it (R3-F2).
// It judges through backfill-promotion's own verdicts, in the transaction the
// apply records its generation in, so the apply refuses exactly while the
// backfill has work left. It records in armed the freeze it judged under:
// the activation commits only while that freeze is still in force
// (promotionstate.Activate), so a --release, or a release and a freeze
// again, that commits during the apply makes it roll back rather than
// activate over a row a writer changed after it was judged. Armed writes
// the schema's state row in the apply's transaction before any row is
// judged, as every backfill page does (promotionstate.Hold): a page still
// writing commits before the judgement reads, and a later page finds the
// fence the activation lowered and writes nothing (R4-F1). Without the
// backfill the binding would activate over a NULL column on every row
// written before it, and every route would read those rows without the
// attribute. A
// binding the ownership rule refuses is not judged: its column belongs to
// another attribute, and the refusal already names it.
func unbackfilledPromotions(ctx context.Context, q pgx.Tx, opts ledgerToolOptions,
	active schemaledger.Generation, plan schemaledger.Plan, armed map[int16]int64) ([]string, error) {
	owned := make(map[int16]bool, len(plan.Columns))
	for _, c := range plan.Columns {
		owned[c.Entry.AttrID] = true
	}
	var refusals []string
	fenced := false
	pending := eavpromote.Pending(plan, active)
	for _, t := range pending {
		if owned[t.Meta.AttributeID] {
			continue
		}
		if opts.entityMain == "" || opts.eavTable == "" {
			return nil, fmt.Errorf("%s is an EAV-to-bound promotion, which apply-schema verifies against the stored data: "+
				"--entity-main-table and --eav-table are required", t)
		}
		if !fenced {
			seq, err := promotionstate.Armed(ctx, q, opts.schemaTable, plan.SchemaID, eavpromote.PassKey(pending))
			if errors.Is(err, promotionstate.ErrNotFrozen) {
				return append(refusals, fmt.Sprintf("schema %s (id %d): an EAV-to-bound promotion is refused unless the schema's writers "+
					"are fenced and a backfill pass completed under that fence: %v; run forma-tools backfill-promotion with this "+
					"declaration, which fences them and backfills, then apply again", plan.SchemaName, plan.SchemaID, err)), nil
			}
			if err != nil {
				return nil, fmt.Errorf("read the write fence of schema %s: %w", plan.SchemaName, err)
			}
			armed[plan.SchemaID] = seq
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
	held     schemaledger.Holders
	state    promotionstate.State
	promotes bool
	// armed is the freeze the promotion's rows were judged under.
	armed int64
}

// readPromotionState reads plan's schema's active generation and promotion
// state in the apply's transaction, before the generation moves.
func readPromotionState(ctx context.Context, tx pgx.Tx, schemaTable string, plan schemaledger.Plan,
	armed map[int16]int64) (promotionStateBefore, error) {
	active, _, err := schemaledger.ReadActive(ctx, tx, schemaTable, plan.SchemaID)
	if err != nil {
		return promotionStateBefore{}, fmt.Errorf("read the active generation of schema %s: %w", plan.SchemaName, err)
	}
	state, err := promotionstate.Read(ctx, tx, schemaTable, plan.SchemaID)
	if err != nil {
		return promotionStateBefore{}, fmt.Errorf("read the promotion state of schema %s: %w", plan.SchemaName, err)
	}
	held, err := schemaledger.ReadHolders(ctx, tx, schemaTable, plan.SchemaID)
	if err != nil {
		return promotionStateBefore{}, fmt.Errorf("read the recorded column bindings of schema %s: %w", plan.SchemaName, err)
	}
	before := promotionStateBefore{active: active, held: held, state: state, promotes: len(eavpromote.Pending(plan, active)) > 0, armed: armed[plan.SchemaID]}
	if before.promotes && before.armed == 0 {
		return before, fmt.Errorf("schema %s: an EAV-to-bound promotion was not judged under a write fence in this apply", plan.SchemaName)
	}
	return before, nil
}

// recordPromotionState writes, in the transaction that records generation,
// what the generation changes in its schema's promotion state. A promotion
// lowers the write fence and raises the writer floor to generation, so a
// process that loaded an earlier one refuses to write, provided the freeze
// its rows were judged under is still in force; otherwise the apply fails
// and rolls back. A generation recorded
// from a verified one is verified too: every promotion it activates was
// verified in this transaction (unbackfilledPromotions), and every other
// entry it binds, one it declares again after a retirement included, was in
// the verified generation's scope (schemaledger.VerificationScope).
func recordPromotionState(ctx context.Context, tx pgx.Tx, schemaTable string, plan schemaledger.Plan,
	before promotionStateBefore, generation int64) error {
	if before.promotes {
		if err := promotionstate.Activate(ctx, tx, schemaTable, plan.SchemaID, generation, before.armed); err != nil {
			return err
		}
	}
	if !schemaledger.Verified(before.active, before.held, before.state) {
		return nil
	}
	return promotionstate.MarkVerified(ctx, tx, schemaTable, plan.SchemaID, generation)
}
