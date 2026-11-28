package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/sqlutil"
)

// unverifiedColumnRepairs refuses each repair of plan whose column still
// holds a value of the schema (#741). The active generation binds the
// column to more than one attribute, so nothing records whose a stored value
// is: moving an attribute off the column while it holds values would leave
// them to whichever entry stays, a silent reassignment, or lose them. The
// operator saves every attribute's values and clears the column by hand
// first, and restores the staying attribute's values once the repair is
// recorded; this tool deletes nothing.
func unverifiedColumnRepairs(ctx context.Context, q schemaledger.Querier, entityMain string, plan schemaledger.Plan) ([]string, error) {
	if len(plan.Repairs) == 0 {
		return nil, nil
	}
	if entityMain == "" {
		return nil, fmt.Errorf("schema %s repairs a main-column conflict, which apply-schema verifies against the stored values: "+
			"--entity-main-table is required", plan.SchemaName)
	}
	var refusals []string
	for _, r := range plan.Repairs {
		n, err := countColumnValues(ctx, q, entityMain, plan.SchemaID, r.Column)
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", plan.SchemaName, err)
		}
		if n > 0 {
			refusals = append(refusals, fmt.Sprintf("schema %s (id %d): the repair of active generation %d, where %s, is refused while "+
				"%d row(s) of %s still hold a value in %s: nothing records which attribute each belongs to. Stop every writer of the "+
				"schema, copy the values of each attribute bound elsewhere to its new column, save those of the attribute that stays "+
				"on %s into a holding table keyed by row id, and clear %s for the schema (a manual migration, #730); then apply again, "+
				"and restore the saved values into %s before any writer starts", plan.SchemaName, plan.SchemaID, plan.From, r, n,
				entityMain, r.Column, r.Column, r.Column, r.Column))
		}
	}
	return refusals, nil
}

// unverifiedColumnHandovers refuses each handover of plan whose column still
// holds a value of the schema (#741). Another attribute held the column in
// a recorded generation and may have left its values there; nothing records
// whose a stored value is, so the taker would read them as its own. The
// operator moves them to where their attribute stores them now and clears
// the column first; this tool deletes nothing.
func unverifiedColumnHandovers(ctx context.Context, q schemaledger.Querier, entityMain string, plan schemaledger.Plan) ([]string, error) {
	if len(plan.Handovers) == 0 {
		return nil, nil
	}
	if entityMain == "" {
		return nil, fmt.Errorf("schema %s binds an attribute to a main column another attribute held, which apply-schema verifies "+
			"against the stored values: --entity-main-table is required", plan.SchemaName)
	}
	var refusals []string
	for _, h := range plan.Handovers {
		n, err := countColumnValues(ctx, q, entityMain, plan.SchemaID, h.Column)
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", plan.SchemaName, err)
		}
		if n > 0 {
			refusals = append(refusals, fmt.Sprintf("schema %s (id %d): %s, and %d row(s) of %s still hold a value in %s: nothing "+
				"records which attribute each belongs to, so they would read as %s's. Stop every writer of the schema, move each value "+
				"to where the attribute it belongs to stores it now and clear %s for the schema (a manual migration, #730), or bind %s "+
				"to a column no attribute has held; then apply again", plan.SchemaName, plan.SchemaID, h, n, entityMain, h.Column,
				h.Taker.Name, h.Column, h.Taker.Name))
		}
	}
	return refusals, nil
}

// countColumnValues counts the schema's rows of entityMain whose column
// holds a value.
func countColumnValues(ctx context.Context, q schemaledger.Querier, entityMain string, schemaID int16, column forma.MainColumn) (int64, error) {
	// The column name comes from the ledger and is spliced into SQL.
	if !model.IsMainTableColumn(string(column)) {
		return 0, fmt.Errorf("the ledger records main column %q, which entity_main does not have", column)
	}
	query := fmt.Sprintf("SELECT count(*) FROM %s WHERE ltbase_schema_id = $1 AND %s IS NOT NULL",
		sqlutil.SanitizeIdentifier(entityMain), sqlutil.SanitizeIdentifier(string(column)))
	rows, err := q.Query(ctx, query, schemaID)
	if err != nil {
		return 0, fmt.Errorf("count the values of main column %s in %s: %w", column, entityMain, err)
	}
	n, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, fmt.Errorf("count the values of main column %s in %s: %w", column, entityMain, err)
	}
	return n, nil
}
