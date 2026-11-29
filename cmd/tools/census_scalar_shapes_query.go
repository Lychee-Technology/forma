package main

import (
	"context"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// censusDepthSQL is the number of indices a stored array_indices holds: the
// writer joins one index per array it crosses with commas (joinIndices), and
// ” holds none. The census only reads rows with a non-empty array_indices.
const censusDepthSQL = "(length(e.array_indices) - length(replace(e.array_indices, ',', '')) + 1)"

// censusQuerier is the read surface of the census' transaction.
type censusQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// censusReader reads the EAV table for the census.
type censusReader struct {
	q        censusQuerier
	eavTable string
	examples int
}

// censusTally counts records and the attributes they fall under. It holds
// no entity-row total: one row can hold records under several attributes,
// so the per-attribute row counts do not add up to one.
type censusTally struct {
	records    int64
	attributes int
}

// censusExample is one sanitized record: its key and which value column
// holds something, never the value itself.
type censusExample struct {
	rowID        uuid.UUID
	arrayIndices string
	column       string
}

// censusFinding is one attribute's records of one verdict.
type censusFinding struct {
	attr    censusAttr
	verdict censusVerdict
	// depths maps index depth → records at it.
	depths   map[int]int64
	records  int64
	rows     int64
	examples []censusExample
}

// censusResult is what the census read.
type censusResult struct {
	// examined counts every record with a non-empty array_indices; the rest
	// split it.
	examined, allowed, underLists, outside int64
	anomalies, unknown                     censusTally
	findings                               []*censusFinding
}

// read runs the depth census over every record with a non-empty
// array_indices, classifies each (schema, attribute, depth) group, then
// counts the entity rows and reads the examples of each attribute it
// reports.
func (r censusReader) read(ctx context.Context, index censusIndex) (censusResult, error) {
	var result censusResult
	byKey := make(map[[3]int64]*censusFinding)
	err := r.scanDepths(ctx, func(schemaID, attrID int16, depth int, records int64) {
		result.examined += records
		if _, ok := index.lists[schemaID][attrID]; ok {
			result.underLists += records
			return
		}
		attr, ok := index.scalars[schemaID][attrID]
		if !ok {
			// An unregistered schema, a retired attribute or an unknown
			// attr_id: the read never reads it, and validate-schema-consistency
			// reports it.
			result.outside += records
			return
		}
		verdict := attr.classify(depth)
		if verdict == verdictAllowed {
			result.allowed += records
			return
		}
		key := [3]int64{int64(schemaID), int64(attrID), int64(verdict)}
		finding := byKey[key]
		if finding == nil {
			finding = &censusFinding{attr: attr, verdict: verdict, depths: make(map[int]int64)}
			byKey[key] = finding
			result.findings = append(result.findings, finding)
		}
		finding.depths[depth] += records
		finding.records += records
	})
	if err != nil {
		return censusResult{}, err
	}
	sortCensusFindings(result.findings)
	for _, finding := range result.findings {
		if err := r.readFinding(ctx, finding); err != nil {
			return censusResult{}, err
		}
		tally := &result.anomalies
		if finding.verdict == verdictUnknown {
			tally = &result.unknown
		}
		tally.records += finding.records
		tally.attributes++
	}
	return result, nil
}

func (r censusReader) scanDepths(ctx context.Context, visit func(schemaID, attrID int16, depth int, records int64)) error {
	query := fmt.Sprintf(`
SELECT e.schema_id, e.attr_id, %[2]s AS depth, COUNT(*) AS record_count
FROM %[1]s AS e
WHERE e.array_indices <> ''
GROUP BY e.schema_id, e.attr_id, depth
ORDER BY e.schema_id, e.attr_id, depth`, quoteIdentifier(r.eavTable), censusDepthSQL)
	rows, err := r.q.Query(ctx, query)
	if err != nil {
		return fmt.Errorf("query array index depths: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var schemaID, attrID int16
		var depth int32
		var records int64
		if err := rows.Scan(&schemaID, &attrID, &depth, &records); err != nil {
			return fmt.Errorf("scan array index depths: %w", err)
		}
		visit(schemaID, attrID, int(depth), records)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate array index depths: %w", err)
	}
	return nil
}

// readFinding counts the entity rows holding the finding's records and
// reads up to r.examples of them, in key order so a rerun on unchanged data
// prints the same ones.
func (r censusReader) readFinding(ctx context.Context, finding *censusFinding) error {
	depths := finding.depthList()
	attr := finding.attr
	filter := fmt.Sprintf("e.schema_id = $1 AND e.attr_id = $2 AND e.array_indices <> '' AND %s = ANY($3::int[])", censusDepthSQL)
	table := quoteIdentifier(r.eavTable)

	countSQL := fmt.Sprintf("SELECT COUNT(DISTINCT e.row_id) FROM %s AS e WHERE %s", table, filter)
	rows, err := r.q.Query(ctx, countSQL, attr.schemaID, attr.attrID, depths)
	if err != nil {
		return fmt.Errorf("count rows of schema %s attribute %s: %w", attr.schema, attr.name, err)
	}
	finding.rows, err = pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("count rows of schema %s attribute %s: %w", attr.schema, attr.name, err)
	}
	if r.examples == 0 {
		return nil
	}

	exampleSQL := fmt.Sprintf(`SELECT e.row_id, e.array_indices,
  CASE WHEN e.value_text IS NOT NULL THEN 'value_text' WHEN e.value_numeric IS NOT NULL THEN 'value_numeric' ELSE 'none' END
FROM %s AS e WHERE %s
ORDER BY e.row_id, e.array_indices
LIMIT $4`, table, filter)
	rows, err = r.q.Query(ctx, exampleSQL, attr.schemaID, attr.attrID, depths, r.examples)
	if err != nil {
		return fmt.Errorf("read examples of schema %s attribute %s: %w", attr.schema, attr.name, err)
	}
	finding.examples, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (censusExample, error) {
		var ex censusExample
		err := row.Scan(&ex.rowID, &ex.arrayIndices, &ex.column)
		return ex, err
	})
	if err != nil {
		return fmt.Errorf("read examples of schema %s attribute %s: %w", attr.schema, attr.name, err)
	}
	return nil
}

// depthList returns the finding's depths, ascending.
func (f *censusFinding) depthList() []int32 {
	depths := make([]int32, 0, len(f.depths))
	for depth := range f.depths {
		depths = append(depths, int32(depth))
	}
	sort.Slice(depths, func(i, j int) bool { return depths[i] < depths[j] })
	return depths
}

// sortCensusFindings orders findings by schema, then attribute name.
func sortCensusFindings(findings []*censusFinding) {
	sort.Slice(findings, func(i, j int) bool {
		a, b := findings[i].attr, findings[j].attr
		if a.schema != b.schema {
			return a.schema < b.schema
		}
		if a.name != b.name {
			return a.name < b.name
		}
		return findings[i].verdict < findings[j].verdict
	})
}
