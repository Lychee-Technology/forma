package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/sqlutil"
)

// unverifiedColumnRepairs refuses each repair of plan whose column still
// holds a value of the schema (#741). The active generation binds the
// column to more than one attribute, so nothing records whose a stored value
// is: moving an attribute off the column while it holds values would leave
// them to whichever entry stays, a silent reassignment, or lose them. The
// operator moves and clears them by hand first; this tool deletes nothing.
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
		n, err := countColumnValues(ctx, q, entityMain, plan.SchemaID, r)
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", plan.SchemaName, err)
		}
		if n > 0 {
			refusals = append(refusals, fmt.Sprintf("schema %s (id %d): the repair of active generation %d, where %s, is refused while "+
				"%d row(s) of %s still hold a value in %s: nothing records which attribute each belongs to. Stop every writer of the "+
				"schema, move the values that belong to each attribute bound elsewhere to its new column and clear %s for the schema "+
				"(a manual migration, #730), then apply again", plan.SchemaName, plan.SchemaID, plan.From, r, n, entityMain, r.Column, r.Column))
		}
	}
	return refusals, nil
}

// countColumnValues counts the schema's rows of entityMain whose conflicting
// column holds a value.
func countColumnValues(ctx context.Context, q schemaledger.Querier, entityMain string, schemaID int16, r schemaledger.ColumnConflict) (int64, error) {
	// The column name comes from the ledger and is spliced into SQL.
	if !model.IsMainTableColumn(string(r.Column)) {
		return 0, fmt.Errorf("the ledger records main column %q, which entity_main does not have", r.Column)
	}
	query := fmt.Sprintf("SELECT count(*) FROM %s WHERE ltbase_schema_id = $1 AND %s IS NOT NULL",
		sqlutil.SanitizeIdentifier(entityMain), sqlutil.SanitizeIdentifier(string(r.Column)))
	rows, err := q.Query(ctx, query, schemaID)
	if err != nil {
		return 0, fmt.Errorf("count the values of main column %s in %s: %w", r.Column, entityMain, err)
	}
	n, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, fmt.Errorf("count the values of main column %s in %s: %w", r.Column, entityMain, err)
	}
	return n, nil
}
