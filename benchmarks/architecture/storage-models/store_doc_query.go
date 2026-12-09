package main

import (
	"context"
	"fmt"
	"strings"
)

// leaf renders one filter. C reads a bound attribute from its typed column
// and anything else from the document; C-expr and J always read the document.
func (s *docStore) leaf(f Filter, args *[]any) string {
	a := s.p.ByName[f.Attr]
	if s.mode == modeC && a.Bound != "" {
		*args = append(*args, colArg(f.V))
		return fmt.Sprintf("m.%q %s $%d", a.Bound, sqlOps[f.Op], len(*args))
	}
	*args = append(*args, jsonScalar(f.V))
	return fmt.Sprintf("%s %s $%d", docExpr("m", a), sqlOps[f.Op], len(*args))
}

func (s *docStore) sortKey(attr string) string {
	if attr == "" {
		return ""
	}
	a := s.p.ByName[attr]
	expr := docExpr("m", a)
	if s.mode == modeC && a.Bound != "" {
		expr = fmt.Sprintf("m.%q", a.Bound)
	}
	return fmt.Sprintf("(SELECT %s FROM %s m WHERE %s AND m.%s = a.row_id LIMIT 1)", expr, s.table(), s.scope("m"), s.idCol())
}

// queryPlain is J's direct form: one scan, the sort and the count in place.
// An equality on an attribute with no expression index is written as a
// containment test so the GIN index can serve it.
func (s *docStore) queryPlain(q Query, args *[]any) string {
	conds := []string{"TRUE"}
	indexed := map[string]bool{"status": true, "due_at": true, "tenant": true, "amount": true, "ext_key": true}
	for _, f := range q.Filters {
		if f.Op == "eq" && !indexed[f.Attr] {
			patch, _ := encodeDoc(Entity{Attrs: map[string]AttrValue{f.Attr: {Shape: Scalar, Sc: f.V}}})
			*args = append(*args, patch)
			conds = append(conds, fmt.Sprintf("m.doc @> $%d::jsonb", len(*args)))
			continue
		}
		conds = append(conds, s.leaf(f, args))
	}
	order := "m.id"
	if q.Sort != "" {
		dir := "ASC"
		if q.Desc {
			dir = "DESC NULLS LAST"
		}
		order = docExpr("m", s.p.ByName[q.Sort]) + " " + dir + ", m.id"
	}
	return fmt.Sprintf("SELECT m.id, m.doc::text, COUNT(*) OVER() FROM j_entity m WHERE $1::smallint IS NOT NULL AND %s ORDER BY %s LIMIT %d",
		strings.Join(conds, " AND "), order, q.Limit)
}

// Query answers the logical query and hydrates the page from the documents.
func (s *docStore) Query(ctx context.Context, q Query) (QueryResult, error) {
	args := []any{SchemaID}
	var sql string
	if s.mode == modeJ {
		sql = s.queryPlain(q, &args)
	} else {
		conds := []string{"TRUE"}
		for _, f := range q.Filters {
			conds = append(conds, s.leaf(f, &args))
		}
		sql = pageSQL(mainAnchor(strings.Join(conds, " AND ")), s.sortKey(q.Sort), q.Desc, q.Limit,
			` SELECT m.ltbase_row_id, m.doc::text, o.total FROM ordered o INNER JOIN `+tMain+
				` m ON m.ltbase_schema_id = $1 AND m.ltbase_row_id = o.row_id`)
	}
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return QueryResult{}, fmt.Errorf("query %s: %w", q.Name, err)
	}
	defer rows.Close()
	var res QueryResult
	for rows.Next() {
		var id [16]byte
		var doc string
		var total int64
		if err := rows.Scan(&id, &doc, &total); err != nil {
			return res, fmt.Errorf("scan query %s: %w", q.Name, err)
		}
		if _, err := s.decodeDoc(formatUUID(id), doc); err != nil {
			return res, err
		}
		res.IDs, res.Total = append(res.IDs, formatUUID(id)), int(total)
	}
	if err := rows.Err(); err != nil {
		return res, fmt.Errorf("query %s: %w", q.Name, err)
	}
	return res, nil
}

// Export streams every live entity from one ordered scan of the documents.
func (s *docStore) Export(ctx context.Context, fn func(Entity) error) error {
	rows, err := s.pool.Query(ctx, "SELECT m."+s.idCol()+", m.doc::text FROM "+s.table()+" m WHERE "+s.scope("m")+" ORDER BY 1", SchemaID)
	if err != nil {
		return fmt.Errorf("export scan of %s: %w", s.table(), err)
	}
	defer rows.Close()
	for rows.Next() {
		var id [16]byte
		var doc string
		if err := rows.Scan(&id, &doc); err != nil {
			return fmt.Errorf("scan export row: %w", err)
		}
		e, err := s.decodeDoc(formatUUID(id), doc)
		if err != nil {
			return err
		}
		if err := fn(e); err != nil {
			return err
		}
	}
	return rows.Err()
}

// colExpr reads attribute a from the document as its column type.
func colExpr(a *AttrSpec, col string) string {
	return fmt.Sprintf("(doc->>'%s')::%s", a.Name, columnType(col))
}

func (s *docStore) boolAware(a *AttrSpec, col string) string {
	if a.Kind == KBool {
		return fmt.Sprintf("((doc->>'%s')::boolean)::int::smallint", a.Name)
	}
	return colExpr(a, col)
}

// Promote gives attr an index-serving home. C fills a typed column from the
// document; C-expr and J build an expression index and move no data.
func (s *docStore) Promote(ctx context.Context, attr, column string) (int64, error) {
	a := s.p.ByName[attr]
	if s.mode != modeC {
		_, err := s.pool.Exec(ctx, fmt.Sprintf("CREATE INDEX doc_px_%s_idx ON %s (%s)", attr, s.table(), docExpr(s.table(), a)))
		if err != nil {
			return 0, fmt.Errorf("build expression index on attribute %s: %w", attr, err)
		}
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, fmt.Sprintf("UPDATE %s SET %q = %s WHERE ltbase_schema_id = $1 AND doc ? $2", tMain, column, s.boolAware(a, column)), SchemaID, attr)
	if err != nil {
		return 0, fmt.Errorf("fill column %s from attribute %s: %w", column, attr, err)
	}
	a.Bound = column
	return tag.RowsAffected(), nil
}

// Demote takes the index-serving home away: C clears the column, C-expr and
// J drop the expression index.
func (s *docStore) Demote(ctx context.Context, attr string) (int64, error) {
	a := s.p.ByName[attr]
	if s.mode != modeC {
		if _, err := s.pool.Exec(ctx, fmt.Sprintf("DROP INDEX doc_px_%s_idx", attr)); err != nil {
			return 0, fmt.Errorf("drop expression index on attribute %s: %w", attr, err)
		}
		return 0, nil
	}
	col := a.Bound
	tag, err := s.pool.Exec(ctx, fmt.Sprintf("UPDATE %s SET %q = NULL WHERE ltbase_schema_id = $1 AND %q IS NOT NULL", tMain, col, col), SchemaID)
	if err != nil {
		return 0, fmt.Errorf("clear column %s of attribute %s: %w", col, attr, err)
	}
	a.Bound = ""
	return tag.RowsAffected(), nil
}

// Drift counts rows whose typed column differs from the document. C-expr and
// J have no second copy, so they cannot drift.
func (s *docStore) Drift(ctx context.Context) (int64, error) {
	if s.mode != modeC {
		return 0, nil
	}
	var total int64
	for _, a := range s.p.BoundAttrs() {
		var n int64
		err := s.pool.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE ltbase_schema_id = $1 AND %q IS DISTINCT FROM %s",
			tMain, a.Bound, s.boolAware(a, a.Bound)), SchemaID).Scan(&n)
		if err != nil {
			return 0, fmt.Errorf("count drift of attribute %s: %w", a.Name, err)
		}
		total += n
	}
	return total, nil
}

// Rebuild recomputes every typed column from the documents.
func (s *docStore) Rebuild(ctx context.Context) (int64, error) {
	if s.mode != modeC {
		return 0, ErrUnsupported
	}
	var total int64
	for _, a := range s.p.BoundAttrs() {
		src := s.boolAware(a, a.Bound)
		tag, err := s.pool.Exec(ctx, fmt.Sprintf("UPDATE %s SET %q = %s WHERE ltbase_schema_id = $1 AND %q IS DISTINCT FROM %s",
			tMain, a.Bound, src, a.Bound, src), SchemaID)
		if err != nil {
			return total, fmt.Errorf("rebuild column %s of attribute %s: %w", a.Bound, a.Name, err)
		}
		total += tag.RowsAffected()
	}
	return total, nil
}

// Corrupt makes C's typed column disagree with the document. C-expr and J
// hold one copy, so there is nothing to make disagree.
func (s *docStore) Corrupt(ctx context.Context, id string) error {
	if s.mode != modeC {
		return ErrUnsupported
	}
	_, err := s.pool.Exec(ctx, fmt.Sprintf("UPDATE %s SET %q = 'stale' WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2",
		tMain, s.p.ByName["status"].Bound), SchemaID, id)
	if err != nil {
		return fmt.Errorf("inject disagreement on row %s: %w", id, err)
	}
	return nil
}

// Load bulk-loads the documents, with typed columns for C.
func (s *docStore) Load(ctx context.Context, g Gen, n int) error {
	docOf := func(e Entity) []any {
		doc, _ := encodeDoc(e)
		return []any{doc}
	}
	switch s.mode {
	case modeJ:
		return bulkLoad(ctx, s.pool, n, []tableLoad{{table: "j_entity", cols: []string{"id", "doc"}, rows: func(i int) [][]any {
			e := g.Entity(i)
			return [][]any{{pgUUID(e.ID), docOf(e)[0]}}
		}}})
	case modeCExpr:
		unbound := Gen{Seed: g.Seed, P: &Profile{Attrs: nil, ByName: g.P.ByName, Density: g.P.Density, Zipf: g.P.Zipf}}
		main := mainLoad(unbound, []string{"doc"}, nil)
		main.rows = func(i int) [][]any {
			e := g.Entity(i)
			return [][]any{{SchemaID, pgUUID(e.ID), loadedStamp, loadedStamp, docOf(e)[0]}}
		}
		return bulkLoad(ctx, s.pool, n, append(contractLoads(g)[:1], main))
	}
	return bulkLoad(ctx, s.pool, n, append(contractLoads(g), mainLoad(g, []string{"doc"}, docOf)))
}
