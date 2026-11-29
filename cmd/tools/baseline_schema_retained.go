package main

import (
	"context"
	"fmt"
	"io"

	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// retainedForBaseline counts the eav_data records of decl's bound
// attributes that their column does not hold (#742), as backfill-promotion
// --cleanup judges them, and lists them. A deployment that promoted an
// attribute before the ledger existed can hold one, which the release that
// wrote it read and this release does not. A schema with none is recorded
// verified, so the generation gate admits it; one with any is recorded
// unverified, and no data-plane process of this release starts on it until
// a cleanup repairs it.
func retainedForBaseline(ctx context.Context, q eavpromote.Querier, opts baselineOptions, decl schemaledger.Declaration, out io.Writer) (int64, error) {
	gen := schemaledger.Generation{SchemaID: decl.SchemaID, Entries: decl.Entries}
	if !schemaledger.Binds(gen, nil) {
		return 0, nil
	}
	tables := eavpromote.Tables{EntityMain: opts.tables.EntityMain, EAV: opts.tables.EAV}
	var kept int64
	// A baseline records the schema's first generation: no earlier binding
	// is recorded, so gen's own entries are every holder there is.
	for _, t := range eavpromote.Bound(decl.SchemaName, gen, nil) {
		report, err := eavpromote.Retained(ctx, q, tables, t)
		if err != nil {
			return 0, fmt.Errorf("judge the retained eav_data records of %s: %w", t, err)
		}
		if n := report.Kept(); n > 0 {
			fmt.Fprintf(out, "Schema %s (id %d): %s: %d eav_data record(s) its column does not hold (%s)\n",
				decl.SchemaName, decl.SchemaID, t, n, report.Summary())
			kept += n
		}
	}
	for _, t := range eavpromote.Aliased(decl.SchemaName, gen, nil) {
		report, err := eavpromote.AliasRecords(ctx, q, tables, t)
		if err != nil {
			return 0, err
		}
		if report.Rows > 0 {
			fmt.Fprintf(out, "Schema %s (id %d): %s\n", decl.SchemaName, decl.SchemaID, report)
			kept += report.Rows
		}
	}
	return kept, nil
}
