package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

var sqlOps = map[string]string{"eq": "=", "gte": ">=", "lte": "<="}

// pageSQL assembles Forma's paged query: an anchor of matching row ids, one
// sort key per anchored row with a COUNT(*) OVER() total, then the page. tail
// is the candidate's hydration of the page; it may use CTE "ordered"
// (row_id, k0, total).
func pageSQL(anchor, key string, desc bool, limit int, tail string) string {
	if key == "" {
		key = "NULL::int"
	}
	dir := "ASC"
	if desc {
		dir = "DESC NULLS LAST"
	}
	return `WITH anchor AS (` + anchor + `),
keys AS (SELECT a.row_id, ` + key + ` AS k0, COUNT(*) OVER() AS total FROM anchor a),
ordered AS (SELECT row_id, k0, total FROM keys ORDER BY k0 ` + dir + `, row_id LIMIT ` + strconv.Itoa(limit) + `)` +
		tail + ` ORDER BY o.k0 ` + dir + `, o.row_id`
}

// mainAnchor anchors on entity_main, and unions in the rows with an unflushed
// change_log entry that satisfy the same condition, as Forma's template does.
func mainAnchor(cond string) string {
	return `SELECT m.ltbase_row_id AS row_id FROM ` + tMain + ` m WHERE m.ltbase_schema_id = $1 AND (` + cond + `)
UNION SELECT cl.row_id FROM ` + tLog + ` cl WHERE cl.schema_id = $1 AND cl.flushed_at = 0 AND EXISTS (
	SELECT 1 FROM ` + tMain + ` m WHERE m.ltbase_schema_id = cl.schema_id AND m.ltbase_row_id = cl.row_id AND (` + cond + `))`
}

func (s *eavStore) valueCol(k Kind) string {
	switch {
	case k == KText || k == KUUID:
		return "value_text"
	case !s.canonical:
		return "value_numeric"
	case k == KNum:
		return "value_double"
	}
	return "value_bigint"
}

func (s *eavStore) eavArg(v Val) any {
	switch {
	case v.K == KText || v.K == KUUID:
		return v.S
	case v.K == KNum:
		return v.F
	case s.canonical:
		return v.I
	}
	return float64(v.I)
}

// eavLeaf renders "<alias>.attr_id = $a AND <alias>.<value col> <op> $v".
func (s *eavStore) eavLeaf(alias string, f Filter, args *[]any) string {
	a := s.p.ByName[f.Attr]
	*args = append(*args, a.ID, s.eavArg(f.V))
	return fmt.Sprintf("%s.attr_id = $%d AND %s.%s %s $%d", alias, len(*args)-1, alias, s.valueCol(a.Kind), sqlOps[f.Op], len(*args))
}

// anchor picks entity_main when any filter is on a bound attribute and
// eav_data otherwise, the choice Forma's hasMainTableCondition makes.
func (s *eavStore) anchor(q Query, args *[]any) string {
	onMain := len(q.Filters) == 0
	for _, f := range q.Filters {
		onMain = onMain || s.p.ByName[f.Attr].Bound != ""
	}
	if !onMain {
		conds := []string{s.eavLeaf("t", q.Filters[0], args)}
		for _, f := range q.Filters[1:] {
			conds = append(conds, "EXISTS (SELECT 1 FROM "+tEAV+" x WHERE x.schema_id = t.schema_id AND x.row_id = t.row_id AND "+s.eavLeaf("x", f, args)+")")
		}
		cond := strings.Join(conds, " AND ")
		return `SELECT DISTINCT t.row_id FROM ` + tEAV + ` t WHERE t.schema_id = $1 AND (` + cond + `)
UNION SELECT cl.row_id FROM ` + tLog + ` cl WHERE cl.schema_id = $1 AND cl.flushed_at = 0 AND EXISTS (
	SELECT 1 FROM ` + tEAV + ` t WHERE t.schema_id = cl.schema_id AND t.row_id = cl.row_id AND (` + cond + `))`
	}
	conds := []string{"TRUE"}
	for _, f := range q.Filters {
		a := s.p.ByName[f.Attr]
		if a.Bound != "" {
			*args = append(*args, colArg(f.V))
			conds = append(conds, fmt.Sprintf(`m.%q %s $%d`, a.Bound, sqlOps[f.Op], len(*args)))
			continue
		}
		conds = append(conds, "EXISTS (SELECT 1 FROM "+tEAV+" x WHERE x.schema_id = m.ltbase_schema_id AND x.row_id = m.ltbase_row_id AND "+s.eavLeaf("x", f, args)+")")
	}
	return mainAnchor(strings.Join(conds, " AND "))
}

func (s *eavStore) sortKey(attr string) string {
	if attr == "" {
		return ""
	}
	a := s.p.ByName[attr]
	if a.Bound != "" {
		return fmt.Sprintf(`(SELECT m.%q FROM %s m WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id = a.row_id LIMIT 1)`, a.Bound, tMain)
	}
	return fmt.Sprintf(`(SELECT d.%s FROM %s d WHERE d.schema_id = $1 AND d.row_id = a.row_id AND d.attr_id = %d ORDER BY d.array_indices NULLS FIRST LIMIT 1)`,
		s.valueCol(a.Kind), tEAV, a.ID)
}

// Query runs Forma's paged query shape and hydrates the page.
func (s *eavStore) Query(ctx context.Context, q Query) (QueryResult, error) {
	args := []any{SchemaID}
	anchor := s.anchor(q, &args)
	tail := `, eav_aggregated AS (
	SELECT e.row_id, JSON_AGG(JSON_BUILD_OBJECT('attr_id', e.attr_id, 'array_indices', e.array_indices, ` + s.valueCols() + `)
		ORDER BY e.attr_id, e.array_indices)::TEXT AS attributes_json
	FROM ordered o INNER JOIN ` + tEAV + ` e ON e.schema_id = $1 AND e.row_id = o.row_id GROUP BY e.row_id)
SELECT ` + prefixed("m.", mainColumns) + `, COALESCE(e.attributes_json, '[]'), o.total
FROM ordered o INNER JOIN ` + tMain + ` m ON m.ltbase_schema_id = $1 AND m.ltbase_row_id = o.row_id
LEFT JOIN eav_aggregated e ON e.row_id = o.row_id`
	rows, err := s.pool.Query(ctx, pageSQL(anchor, s.sortKey(q.Sort), q.Desc, q.Limit, tail), args...)
	if err != nil {
		return QueryResult{}, fmt.Errorf("query %s: %w", q.Name, err)
	}
	defer rows.Close()
	var res QueryResult
	for rows.Next() {
		main, extra, err := scanMain(rows)
		if err != nil {
			return res, err
		}
		id := formatUUID(main["ltbase_row_id"].([16]byte))
		if _, err := s.decode(id, main, extra[0].(string)); err != nil {
			return res, err
		}
		res.IDs, res.Total = append(res.IDs, id), int(extra[1].(int64))
	}
	if err := rows.Err(); err != nil {
		return res, fmt.Errorf("query %s: %w", q.Name, err)
	}
	return res, nil
}

// Export streams every live entity from two ordered scans, entity_main and
// eav_data, merged by row id. It is the read side of a columnar export:
// A-slice asks eav_data only for unbound attributes, B for all of them.
func (s *eavStore) Export(ctx context.Context, fn func(Entity) error) error {
	var ids []int16
	for id, a := range s.byID {
		owner := a
		if p, ok := s.par[id]; ok {
			owner = p
		}
		if s.inEAV(owner) {
			ids = append(ids, id)
		}
	}
	cols := "value_text, value_numeric, NULL::bigint, NULL::float8"
	if s.canonical {
		cols = "value_text, NULL::float8, value_bigint, value_double"
	}
	eav, err := s.pool.Query(ctx, "SELECT row_id, attr_id, array_indices, "+cols+" FROM "+tEAV+
		" WHERE schema_id = $1 AND attr_id = ANY($2) ORDER BY row_id, attr_id, array_indices", SchemaID, ids)
	if err != nil {
		return fmt.Errorf("export scan of eav_data: %w", err)
	}
	defer eav.Close()
	main, err := s.pool.Query(ctx, "SELECT "+strings.Join(mainColumns, ", ")+" FROM "+tMain+" WHERE ltbase_schema_id = $1 ORDER BY ltbase_row_id", SchemaID)
	if err != nil {
		return fmt.Errorf("export scan of entity_main: %w", err)
	}
	defer main.Close()

	var pendID [16]byte
	var pend eavRow
	havePend := false
	next := func() error {
		havePend = eav.Next()
		if !havePend {
			return eav.Err()
		}
		pend = eavRow{}
		return eav.Scan(&pendID, &pend.Attr, &pend.Idx, &pend.Text, &pend.Num, &pend.Big, &pend.Dbl)
	}
	if err := next(); err != nil {
		return fmt.Errorf("export scan of eav_data: %w", err)
	}
	for main.Next() {
		m, _, err := scanMain(main)
		if err != nil {
			return err
		}
		rid := m["ltbase_row_id"].([16]byte)
		e, err := s.decode(formatUUID(rid), m, "[]")
		if err != nil {
			return err
		}
		var mine []eavRow
		for havePend && pendID == rid {
			mine = append(mine, pend)
			if err := next(); err != nil {
				return fmt.Errorf("export scan of eav_data: %w", err)
			}
		}
		if err := s.addRows(e.Attrs, mine); err != nil {
			return err
		}
		if err := fn(e); err != nil {
			return err
		}
	}
	return main.Err()
}

func columnType(col string) string {
	switch col[:strings.LastIndex(col, "_")] {
	case "double":
		return "double precision"
	default:
		return col[:strings.LastIndex(col, "_")]
	}
}

// eavValueExpr reads attribute a from eav_data alias e as its column type.
func (s *eavStore) eavValueExpr(a *AttrSpec, col string) string {
	return "e." + s.valueCol(a.Kind) + "::" + columnType(col)
}

// Promote binds attr to column and fills the column from eav_data. In the
// hybrid model the column becomes the authority, so the eav_data rows are
// deleted afterwards; in B they stay, and the column is only a projection.
func (s *eavStore) Promote(ctx context.Context, attr, column string) (int64, error) {
	a := s.p.ByName[attr]
	var total int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s m SET %q = %s FROM %s e
WHERE m.ltbase_schema_id = $1 AND e.schema_id = $1 AND e.row_id = m.ltbase_row_id AND e.attr_id = $2`,
			tMain, column, s.eavValueExpr(a, column), tEAV), SchemaID, a.ID)
		if err != nil {
			return fmt.Errorf("fill column %s from attribute %s: %w", column, attr, err)
		}
		total = tag.RowsAffected()
		if s.canonical {
			return nil
		}
		tag, err = tx.Exec(ctx, "DELETE FROM "+tEAV+" WHERE schema_id = $1 AND attr_id = $2", SchemaID, a.ID)
		if err != nil {
			return fmt.Errorf("delete promoted eav_data rows of attribute %s: %w", attr, err)
		}
		total += tag.RowsAffected()
		return nil
	})
	if err == nil {
		a.Bound = column
	}
	return total, err
}

// Demote unbinds attr. The hybrid model must first copy the column values
// into eav_data; B only clears the column, since eav_data already holds them.
func (s *eavStore) Demote(ctx context.Context, attr string) (int64, error) {
	a := s.p.ByName[attr]
	col := a.Bound
	var total int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if !s.canonical {
			cast := "::numeric"
			if a.Kind == KText || a.Kind == KUUID {
				cast = "::text"
			}
			tag, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (schema_id, row_id, attr_id, array_indices, %s)
SELECT ltbase_schema_id, ltbase_row_id, $2, '', %q%s FROM %s WHERE ltbase_schema_id = $1 AND %q IS NOT NULL`,
				tEAV, s.valueCol(a.Kind), col, cast, tMain, col), SchemaID, a.ID)
			if err != nil {
				return fmt.Errorf("copy column %s into eav_data for attribute %s: %w", col, attr, err)
			}
			total = tag.RowsAffected()
		}
		tag, err := tx.Exec(ctx, fmt.Sprintf("UPDATE %s SET %q = NULL WHERE ltbase_schema_id = $1 AND %q IS NOT NULL", tMain, col, col), SchemaID)
		if err != nil {
			return fmt.Errorf("clear column %s of attribute %s: %w", col, attr, err)
		}
		total += tag.RowsAffected()
		return nil
	})
	if err == nil {
		a.Bound = ""
	}
	return total, err
}

// Drift counts disagreement between the two tables. For B it is rows whose
// projected column differs from the eav_data value. For the hybrid model it
// is dual presence: eav_data rows that exist for a bound attribute.
func (s *eavStore) Drift(ctx context.Context) (int64, error) {
	var total int64
	for _, a := range s.p.BoundAttrs() {
		q := "SELECT COUNT(*) FROM " + tEAV + " WHERE schema_id = $1 AND attr_id = $2"
		if s.canonical {
			q = fmt.Sprintf(`SELECT COUNT(*) FROM %s m LEFT JOIN %s e ON e.schema_id = m.ltbase_schema_id AND e.row_id = m.ltbase_row_id AND e.attr_id = $2
WHERE m.ltbase_schema_id = $1 AND m.%q IS DISTINCT FROM %s`, tMain, tEAV, a.Bound, s.eavValueExpr(a, a.Bound))
		}
		var n int64
		if err := s.pool.QueryRow(ctx, q, SchemaID, a.ID).Scan(&n); err != nil {
			return 0, fmt.Errorf("count drift of attribute %s: %w", a.Name, err)
		}
		total += n
	}
	return total, nil
}

// Rebuild recomputes every projected column from eav_data. The hybrid model
// has no second copy to rebuild a bound column from.
func (s *eavStore) Rebuild(ctx context.Context) (int64, error) {
	if !s.canonical {
		return 0, ErrUnsupported
	}
	var total int64
	for _, a := range s.p.BoundAttrs() {
		src := fmt.Sprintf("(SELECT %s FROM %s e WHERE e.schema_id = m.ltbase_schema_id AND e.row_id = m.ltbase_row_id AND e.attr_id = %d)",
			s.eavValueExpr(a, a.Bound), tEAV, a.ID)
		tag, err := s.pool.Exec(ctx, fmt.Sprintf("UPDATE %s m SET %q = %s WHERE m.ltbase_schema_id = $1 AND m.%q IS DISTINCT FROM %s",
			tMain, a.Bound, src, a.Bound, src), SchemaID)
		if err != nil {
			return total, fmt.Errorf("rebuild column %s of attribute %s: %w", a.Bound, a.Name, err)
		}
		total += tag.RowsAffected()
	}
	return total, nil
}

// Corrupt creates the disagreement each model can have. The hybrid model gets
// a retained eav_data row for the bound attribute (the dual presence of
// #742); B gets a projected column that differs from eav_data.
func (s *eavStore) Corrupt(ctx context.Context, id string) error {
	a := s.p.ByName["status"]
	q := "INSERT INTO " + tEAV + " (schema_id, row_id, attr_id, array_indices, value_text) VALUES ($1, $2, $3, '', 'stale')"
	args := []any{SchemaID, id, a.ID}
	if s.canonical {
		q, args = fmt.Sprintf("UPDATE %s SET %q = 'stale' WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2", tMain, a.Bound), args[:2]
	}
	if _, err := s.pool.Exec(ctx, q, args...); err != nil {
		return fmt.Errorf("inject disagreement on row %s: %w", id, err)
	}
	return nil
}
