package schemaledger

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// EverRetired answers which of attrIDs some recorded generation of schemaID
// records retired (#742). A flush while an attribute was retired published
// its rows without it, and declaring it again republishes none of them, so
// those copies lack a value its eav_data records still hold: a promotion of
// such an attribute republishes every row that holds one. History starts at
// the schema's baseline, as for ReadHolders.
func EverRetired(ctx context.Context, q Querier, registry string, schemaID int16, attrIDs []int16) (map[int16]bool, error) {
	retired := make(map[int16]bool, len(attrIDs))
	if len(attrIDs) == 0 {
		return retired, nil
	}
	t := TablesFor(registry)
	query := fmt.Sprintf(`SELECT DISTINCT attr_id FROM %s WHERE schema_id = $1 AND retired AND attr_id = ANY($2) ORDER BY attr_id`, t.Attribute)
	rows, err := q.Query(ctx, query, schemaID, attrIDs)
	if err != nil {
		return nil, wrapReadError(err, registry)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int16])
	if err != nil {
		return nil, wrapReadError(err, registry)
	}
	for _, id := range ids {
		retired[id] = true
	}
	return retired, nil
}
