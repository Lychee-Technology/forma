package promotion

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// RepairOptions is what a repair of a schema's retained records acts on.
type RepairOptions struct {
	Options
	// DeleteMirrored deletes each record its column already holds.
	DeleteMirrored bool
	// DiscardAliased deletes each record under a system-column alias.
	DiscardAliased bool
	// KeepColumn and KeepRecord resolve each record that conflicts with its
	// column, for the column (the record is deleted) or for the record (its
	// value is moved into the column). At most one is set.
	KeepColumn, KeepRecord bool
	// DryRun judges every record and writes nothing.
	DryRun bool
	// Registered is the schema registry the data plane runs, gated: the
	// repair maintains the unique keys it declares.
	Registered forma.SchemaRegistry
}

// BoundTargets answers every attribute gen binds to a main column, retired
// ones included: a retired attribute keeps its column and its records, and
// declaring it again reads the column. A retired one is judged and listed,
// and its records may be deleted, but no value is moved into its column
// (internal.RetainedTarget.Retired).
func BoundTargets(gen schemaledger.Generation) []internal.RetainedTarget {
	var targets []internal.RetainedTarget
	for _, e := range gen.Entries {
		if e.Column != "" {
			target := TargetOf(e)
			target.Retired = e.Retired
			targets = append(targets, target)
		}
	}
	return targets
}

// Repair judges the eav_data records a schema keeps under the attributes
// its active generation binds to a main column, and moves, deletes or
// reports each (internal.RepairRetainedPage). Writers keep running: each
// page takes its rows' write locks, and commits only while the generation
// it judged against is still active and the schema is not frozen, since an
// apply that unbinds an attribute makes its records the attribute's value
// again. It answers the totals, and with them an error while a record was
// left as found.
func Repair(ctx context.Context, pool *pgxpool.Pool, opts RepairOptions, schemaName string, schemaID int16) (Totals, error) {
	if err := opts.Resolve(); err != nil {
		return Totals{}, err
	}
	if opts.KeepColumn && opts.KeepRecord {
		return Totals{}, fmt.Errorf("keep the column or keep the record of a conflict, not both")
	}
	active, ok, err := schemaledger.ReadActive(ctx, pool, opts.Registry, schemaID)
	if err != nil {
		return Totals{}, fmt.Errorf("read the active generation of schema %s: %w", schemaName, err)
	}
	if !ok {
		return Totals{}, fmt.Errorf("schema %s (id %d) has no active generation; run baseline-schema first", schemaName, schemaID)
	}
	targets := BoundTargets(active)
	if len(targets) == 0 {
		fmt.Fprintf(opts.Out, "Generation %d of schema %s binds no attribute to a main column; nothing to judge.\n", active.Number, schemaName)
		return Totals{}, nil
	}
	page, err := opts.repairPage(pool, schemaID, active.Number, targets)
	if err != nil {
		return Totals{}, err
	}
	totals, err := passOver(ctx, opts.PageSize, opts.AfterPage, page)
	if err != nil {
		return totals, fmt.Errorf("repair the retained records of schema %s: %w", schemaName, err)
	}
	return totals, opts.report(schemaName, active.Number, totals)
}

// repairPage answers the page a repair runs: the census on a dry run, and
// otherwise the write, held to the generation the targets were read from.
func (o RepairOptions) repairPage(pool *pgxpool.Pool, schemaID int16, generation int64, targets []internal.RetainedTarget) (pageFunc, error) {
	request := func(after uuid.UUID, hold func(ctx context.Context, tx pgx.Tx) error) internal.RetainedRepairRequest {
		return internal.RetainedRepairRequest{
			RetainedPageRequest: internal.RetainedPageRequest{SchemaID: schemaID, After: after, Limit: o.PageSize, Targets: targets, Hold: hold},
			DeleteMirrored:      o.DeleteMirrored, DiscardAliased: o.DiscardAliased,
			KeepColumn: o.KeepColumn, KeepRecord: o.KeepRecord,
		}
	}
	if o.DryRun {
		return func(ctx context.Context, after uuid.UUID) (internal.RetainedPage, error) {
			return internal.RetainedCensusPage(ctx, pool, o.Tables, request(after, nil))
		}, nil
	}
	if o.Registered == nil {
		return nil, fmt.Errorf("a repair needs the schema registry the data plane runs, for the unique keys a moved value takes")
	}
	// A moved value takes its key entry as a write of it would, and a value
	// another row holds refuses the move.
	keys, err := internal.NewUniqueKeyCatalog(internal.SnapshotSchemaDocuments(o.Registered))
	if err != nil {
		return nil, fmt.Errorf("resolve the unique keys of the schema registry: %w", err)
	}
	repo, err := o.repository(pool, internal.WithUniqueKeyCatalog(keys))
	if err != nil {
		return nil, err
	}
	hold := func(ctx context.Context, tx pgx.Tx) error {
		return schemaledger.HoldGeneration(ctx, tx, o.Registry, schemaID, generation)
	}
	return func(ctx context.Context, after uuid.UUID) (internal.RetainedPage, error) {
		return repo.RepairRetainedPage(ctx, o.Tables, request(after, hold))
	}, nil
}

func (o RepairOptions) report(schemaName string, generation int64, totals Totals) error {
	verb := "Judged"
	if o.DryRun {
		verb = "Dry run over"
	}
	fmt.Fprintf(o.Out, "%s %d row(s) of schema %s that hold a record, under generation %d: %d record(s) moved into a NULL column and "+
		"queued for the next flush, %d already held by their column, %d deleted.\n",
		verb, totals.Rows, schemaName, generation, totals.Filled, totals.Mirrored, totals.Deleted)
	if o.DryRun {
		fmt.Fprintln(o.Out, "Dry run: nothing was written; the counts are what a run would do.")
	}
	if totals.Refused == 0 {
		return nil
	}
	fmt.Fprintf(o.Out, "%d record(s) were left as found:\n", totals.Refused)
	totals.PrintRefusals(o.Out)
	return fmt.Errorf("%d retained record(s) of schema %s need a decision; see the list above", totals.Refused, schemaName)
}

// Census judges every retained record a schema keeps under targets, as a
// repair would, and writes nothing: validate-schema-consistency reports
// from it. Pending names the records a repair would move and Listed the
// ones it would leave.
func Census(ctx context.Context, q internal.RetainedQuerier, tables model.StorageTables, schemaID int16, targets []internal.RetainedTarget) (Totals, error) {
	return passOver(ctx, internal.MaxRetainedPageRows, nil, func(ctx context.Context, after uuid.UUID) (internal.RetainedPage, error) {
		return internal.RetainedCensusPage(ctx, q, tables, internal.RetainedRepairRequest{RetainedPageRequest: internal.RetainedPageRequest{
			SchemaID: schemaID, After: after, Limit: internal.MaxRetainedPageRows, Targets: targets,
		}})
	})
}
