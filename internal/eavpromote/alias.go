package eavpromote

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/sqlutil"
)

// Aliased answers each attribute of gen's verification scope bound to a
// system column, retired ones included as Bound includes them (R2-F4), in
// attribute-id order. The writer never stores an eav_data record
// under such an attribute's id, so one there was kept from a generation
// that recorded the attribute EAV-only. apply-schema refuses that promotion
// now (schemaledger.Judge, #742), since a system column holds the row's own
// stamps and no backfill can move a value into it; a ledger that recorded
// it earlier still binds the attribute, and its records are values no
// route serves.
func Aliased(schemaName string, gen schemaledger.Generation, held schemaledger.Holders) []Target {
	var targets []Target
	for _, e := range schemaledger.VerificationScope(gen, held) {
		if !model.IsSystemColumn(string(e.Column)) {
			continue
		}
		targets = append(targets, targetOf(schemaName, gen.SchemaID, e))
	}
	return targets
}

// IsAliased reports an attribute bound to a system column.
func IsAliased(meta forma.AttributeMetadata) bool {
	return meta.ColumnBinding != nil && model.IsSystemColumn(string(meta.ColumnBinding.ColumnName))
}

// AliasReport is what AliasRecords found for one target.
type AliasReport struct {
	Target Target
	// Rows counts the rows with a record of the attribute.
	Rows int64
	// Listed holds the first ListLimit of them.
	Listed []uuid.UUID
}

// AliasRecords counts the rows of the schema holding an eav_data record of
// an attribute bound to a system column, and lists the first ListLimit.
func AliasRecords(ctx context.Context, q Querier, tables Tables, t Target) (AliasReport, error) {
	report := AliasReport{Target: t}
	if err := tables.validate(); err != nil {
		return report, err
	}
	eav := sqlutil.SanitizeIdentifier(tables.EAV)
	rows, err := q.Query(ctx, fmt.Sprintf(`SELECT COUNT(DISTINCT row_id) FROM %s WHERE schema_id = $1 AND attr_id = $2`, eav),
		t.SchemaID, t.Meta.AttributeID)
	if err != nil {
		return report, fmt.Errorf("count the records of %s: %w", t, err)
	}
	if report.Rows, err = pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64]); err != nil {
		return report, fmt.Errorf("count the records of %s: %w", t, err)
	}
	if report.Rows == 0 {
		return report, nil
	}
	rows, err = q.Query(ctx, fmt.Sprintf(`SELECT DISTINCT row_id FROM %s WHERE schema_id = $1 AND attr_id = $2 ORDER BY row_id LIMIT $3`, eav),
		t.SchemaID, t.Meta.AttributeID, ListLimit)
	if err != nil {
		return report, fmt.Errorf("list the records of %s: %w", t, err)
	}
	if report.Listed, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID]); err != nil {
		return report, fmt.Errorf("list the records of %s: %w", t, err)
	}
	return report, nil
}

// String names a target bound to a system column, which Target.String
// names the same way.
func (r AliasReport) String() string {
	return fmt.Sprintf("%s: %d row(s) hold an eav_data record of an attribute bound to a system column, which no route serves "+
		"and no backfill can move into the column", r.Target, r.Rows)
}
