package eavpromote

import (
	"fmt"

	"github.com/google/uuid"

	"github.com/lychee-technology/forma/internal/sqlutil"
)

// Statement builders. Every one names the target's schema in $1, so no
// statement reads or writes another schema's rows of the shared tables.

// BuildCandidatesQuery renders one page of the rows a run judges, in row-id
// order, at most limit of them, after the row id the previous page ended on
// (none for the first page): every row of the schema with an eav_data
// record of the attribute and, unless recordsOnly, every row whose column
// holds a value. A records-only page (a cleanup's) is read from eav_data,
// since it is about the records; a record whose entity_main row is gone is
// read by nothing and is not a candidate.
func BuildCandidatesQuery(tables Tables, t Target, recordsOnly bool, limit int, after *uuid.UUID) (string, []any, error) {
	col, err := t.column()
	if err != nil {
		return "", nil, err
	}
	main, eav := sqlutil.SanitizeIdentifier(tables.EntityMain), sqlutil.SanitizeIdentifier(tables.EAV)
	args := []any{t.SchemaID, t.Meta.AttributeID, limit}
	if recordsOnly {
		cursor := ""
		if after != nil {
			cursor = " AND e.row_id > $4"
			args = append(args, *after)
		}
		query := fmt.Sprintf(`SELECT DISTINCT e.row_id FROM %[2]s AS e
JOIN %[1]s AS m ON m.ltbase_schema_id = e.schema_id AND m.ltbase_row_id = e.row_id
WHERE e.schema_id = $1 AND e.attr_id = $2%[3]s
ORDER BY e.row_id LIMIT $3`, main, eav, cursor)
		return query, args, nil
	}
	cursor := ""
	if after != nil {
		cursor = " AND m.ltbase_row_id > $4"
		args = append(args, *after)
	}
	query := fmt.Sprintf(`SELECT m.ltbase_row_id FROM %[1]s AS m
WHERE m.ltbase_schema_id = $1%[3]s
  AND (m.%[4]s IS NOT NULL OR EXISTS (SELECT 1 FROM %[2]s AS e WHERE e.schema_id = $1 AND e.row_id = m.ltbase_row_id AND e.attr_id = $2))
ORDER BY m.ltbase_row_id LIMIT $3`, main, eav, cursor, col)
	return query, args, nil
}

// BuildLockStatement renders the row lock a writing page takes before it
// reads: the entity_main rows, as every writer locks a row before it
// changes the row's eav_data (FOR UPDATE on PostgreSQL; on Aurora DSQL the
// rows join the transaction's conflict set). Reading after the lock, a page
// judges what a concurrent writer committed, so it never writes back a
// value an update or an Unset replaced.
func BuildLockStatement(tables Tables, t Target, rowIDs []uuid.UUID) (string, []any) {
	query := fmt.Sprintf(`SELECT ltbase_row_id FROM %s
WHERE ltbase_schema_id = $1 AND ltbase_row_id IN (SELECT u.r FROM unnest($2::uuid[]) AS u(r))
ORDER BY ltbase_row_id FOR UPDATE`, sqlutil.SanitizeIdentifier(tables.EntityMain))
	return query, []any{t.SchemaID, rowIDs}
}

// BuildRowsQuery renders the read of the listed rows: each row's column and
// each eav_data record of the attribute on it, one result row per record
// (one with NULL record columns when there is none). value_numeric is read
// as its text, the exact token the whole-row read hands the decode.
func BuildRowsQuery(tables Tables, t Target, rowIDs []uuid.UUID) (string, []any, error) {
	col, err := t.column()
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf(`SELECT m.ltbase_row_id, m.%[3]s, e.array_indices, e.value_text, e.value_numeric::text
FROM %[1]s AS m
LEFT JOIN %[2]s AS e ON e.schema_id = m.ltbase_schema_id AND e.row_id = m.ltbase_row_id AND e.attr_id = $2
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id IN (SELECT u.r FROM unnest($3::uuid[]) AS u(r))
ORDER BY m.ltbase_row_id, e.array_indices`, sqlutil.SanitizeIdentifier(tables.EntityMain), sqlutil.SanitizeIdentifier(tables.EAV), col)
	return query, []any{t.SchemaID, t.Meta.AttributeID, rowIDs}, nil
}

// BuildSetStatement renders the write of each listed row's image into the
// column. images is a slice of the column's Go type (imagesOf).
func BuildSetStatement(tables Tables, t Target, rowIDs []uuid.UUID, images any) (string, []any, error) {
	col, err := t.column()
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf(`UPDATE %[1]s AS m SET %[2]s = u.v
FROM unnest($2::uuid[], $3::%[3]s[]) AS u(r, v)
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id = u.r`, sqlutil.SanitizeIdentifier(tables.EntityMain), col, t.sqlType())
	return query, []any{t.SchemaID, rowIDs, images}, nil
}

// BuildClearStatement renders the clear of the column on each listed row.
func BuildClearStatement(tables Tables, t Target, rowIDs []uuid.UUID) (string, []any, error) {
	col, err := t.column()
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf(`UPDATE %[1]s SET %[2]s = NULL
WHERE ltbase_schema_id = $1 AND ltbase_row_id IN (SELECT u.r FROM unnest($2::uuid[]) AS u(r))`, sqlutil.SanitizeIdentifier(tables.EntityMain), col)
	return query, []any{t.SchemaID, rowIDs}, nil
}

// BuildDeleteStatement renders the delete of the attribute's eav_data
// records on each listed row.
func BuildDeleteStatement(tables Tables, t Target, rowIDs []uuid.UUID) (string, []any) {
	query := fmt.Sprintf(`DELETE FROM %s AS e USING unnest($3::uuid[]) AS u(r)
WHERE e.schema_id = $1 AND e.attr_id = $2 AND e.row_id = u.r`, sqlutil.SanitizeIdentifier(tables.EAV))
	return query, []any{t.SchemaID, t.Meta.AttributeID, rowIDs}
}
