package eavpromote

import (
	"fmt"

	"github.com/google/uuid"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/rowguard"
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
// reads: the lock every writer of a row takes before it reads or changes
// the row (internal's rowLocking). On PostgreSQL that is the row's
// transaction advisory lock (rowguard.VersionLockKey), taken in row-id
// order as the batch writers take theirs, so the page waits for a writer
// that holds one and the writer waits for the page. On Aurora DSQL it is a
// write of each row's guard row, so of a page and a writer of one of its
// rows the one that commits second fails with 40001. Reading after the
// lock, a page judges what a concurrent writer committed, so it never
// writes back a value an update or an Unset replaced, and a writer never
// merges over a page's write. rowIDs are in row-id order.
func BuildLockStatement(tables Tables, t Target, engine forma.DatabaseEngine, rowIDs []uuid.UUID) (string, []any) {
	if engine.Resolved() == forma.EngineAuroraDSQL {
		query := fmt.Sprintf(`INSERT INTO %s AS g (ltbase_schema_id, ltbase_row_id, generation)
SELECT $1, u.r, 1 FROM unnest($2::uuid[]) AS u(r)
ON CONFLICT (ltbase_schema_id, ltbase_row_id) DO UPDATE SET generation = g.generation + 1`,
			sqlutil.SanitizeIdentifier(rowguard.Table(tables.EntityMain)))
		return query, []any{t.SchemaID, rowIDs}
	}
	keys := make([]int64, len(rowIDs))
	for i, id := range rowIDs {
		keys[i] = rowguard.VersionLockKey(t.SchemaID, id)
	}
	return `SELECT pg_advisory_xact_lock(u.k) FROM unnest($1::bigint[]) WITH ORDINALITY AS u(k, n) ORDER BY u.n`, []any{keys}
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

// stampColumns is what a column write returns for its change_log entry.
const stampColumns = `m.ltbase_row_id, m.ltbase_updated_at, m.ltbase_deleted_at`

// BuildSetStatement renders the write of each listed row's image into the
// column. images is a slice of the column's Go type (imagesOf). The write
// advances the row's version as an update does (GREATEST($4,
// ltbase_updated_at + 1), #274) and returns it, so BuildStampStatement
// queues the row for the next flush at that version.
func BuildSetStatement(tables Tables, t Target, rowIDs []uuid.UUID, images any, nowMillis int64) (string, []any, error) {
	col, err := t.column()
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf(`UPDATE %[1]s AS m SET %[2]s = u.v, ltbase_updated_at = GREATEST($4, m.ltbase_updated_at + 1)
FROM unnest($2::uuid[], $3::%[3]s[]) AS u(r, v)
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id = u.r
RETURNING %[4]s`, sqlutil.SanitizeIdentifier(tables.EntityMain), col, t.sqlType(), stampColumns)
	return query, []any{t.SchemaID, rowIDs, images, nowMillis}, nil
}

// BuildClearStatement renders the clear of the column on each listed row,
// with the version advance BuildSetStatement makes.
func BuildClearStatement(tables Tables, t Target, rowIDs []uuid.UUID, nowMillis int64) (string, []any, error) {
	col, err := t.column()
	if err != nil {
		return "", nil, err
	}
	query := fmt.Sprintf(`UPDATE %[1]s AS m SET %[2]s = NULL, ltbase_updated_at = GREATEST($3, m.ltbase_updated_at + 1)
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id IN (SELECT u.r FROM unnest($2::uuid[]) AS u(r))
RETURNING %[3]s`, sqlutil.SanitizeIdentifier(tables.EntityMain), col, stampColumns)
	return query, []any{t.SchemaID, rowIDs, nowMillis}, nil
}

// BuildTouchStatement renders the version advance of each listed row with
// nothing else changed, returning the version as BuildSetStatement does: a
// backfill queues a mirrored row of a Republish target this way, since its
// published copy was exported while the attribute was retired and lacks it.
func BuildTouchStatement(tables Tables, t Target, rowIDs []uuid.UUID, nowMillis int64) (string, []any) {
	query := fmt.Sprintf(`UPDATE %[1]s AS m SET ltbase_updated_at = GREATEST($3, m.ltbase_updated_at + 1)
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id IN (SELECT u.r FROM unnest($2::uuid[]) AS u(r))
RETURNING %[2]s`, sqlutil.SanitizeIdentifier(tables.EntityMain), stampColumns)
	return query, []any{t.SchemaID, rowIDs, nowMillis}
}

// BuildStampStatement renders the change_log entry of each row a page
// wrote, at the version its write returned: the slot-0 upsert every writer
// makes (internal's upsertChangeLog), so the next flush exports the row
// again (#742). The parquet copy of a row cannot be assumed to hold the
// value the page wrote: a promotion recorded before this tool, or an
// attribute retired while its rows were flushed, exported the row without
// it. deletedAt is nil for a live row.
func BuildStampStatement(tables Tables, t Target, rowIDs []uuid.UUID, versions []int64, deletedAt []*int64) (string, []any) {
	query := fmt.Sprintf(`INSERT INTO %s (schema_id, row_id, flushed_at, changed_at, deleted_at)
SELECT $1, u.r, 0, u.v, u.d FROM unnest($2::uuid[], $3::bigint[], $4::bigint[]) AS u(r, v, d)
ON CONFLICT (schema_id, row_id, flushed_at) DO UPDATE SET changed_at = EXCLUDED.changed_at, deleted_at = EXCLUDED.deleted_at`,
		sqlutil.SanitizeIdentifier(tables.ChangeLog))
	return query, []any{t.SchemaID, rowIDs, versions, deletedAt}
}

// BuildDeleteStatement renders the delete of the attribute's eav_data
// records on each listed row.
func BuildDeleteStatement(tables Tables, t Target, rowIDs []uuid.UUID) (string, []any) {
	query := fmt.Sprintf(`DELETE FROM %s AS e USING unnest($3::uuid[]) AS u(r)
WHERE e.schema_id = $1 AND e.attr_id = $2 AND e.row_id = u.r`, sqlutil.SanitizeIdentifier(tables.EAV))
	return query, []any{t.SchemaID, t.Meta.AttributeID, rowIDs}
}
