package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// eavStore implements two candidates over the same tables.
//
// A-slice (canonical == false) is the current hybrid model written as plain
// SQL: a bound attribute lives only in its entity_main column, every other
// value only in eav_data (value_text, value_numeric as a float64 image), and
// an update deletes and reinserts all of the row's EAV rows.
//
// B (canonical == true) keeps every business value in a typed eav_data
// (value_text, value_bigint, value_double). The entity_main columns are a
// projection written in the same transaction, and an update touches only the
// attributes that changed.
type eavStore struct {
	base
	canonical bool
	env       *Env
}

func (s *eavStore) Name() string {
	if s.canonical {
		return "B"
	}
	return "A-slice"
}

// mainColumns is the projection Forma's whole-row read selects.
var mainColumns = strings.Fields(`ltbase_schema_id ltbase_row_id ltbase_created_at ltbase_updated_at ltbase_deleted_at
ltbase_created_by ltbase_deleted_by ltbase_updated_by text_01 text_02 text_03 text_04 text_05 text_06 text_07 text_08
text_09 text_10 smallint_01 smallint_02 smallint_03 integer_01 integer_02 integer_03 bigint_01 bigint_02 bigint_03
double_01 double_02 double_03 uuid_01 uuid_02`)

const typedEAVDDL = `CREATE TABLE eav_data (
	schema_id      SMALLINT NOT NULL,
	row_id         UUID NOT NULL,
	attr_id        SMALLINT NOT NULL,
	array_indices  TEXT COLLATE "C" NOT NULL DEFAULT '',
	value_text     TEXT COLLATE "C",
	value_bigint   BIGINT,
	value_double   DOUBLE PRECISION,
	PRIMARY KEY (schema_id, row_id, attr_id, array_indices)
)`

// Setup runs Forma's own init-db, so entity_main, change_log, the unique-key
// tables and every default and declared index are the production DDL. B then
// swaps eav_data for its typed form with one value index per value column.
func (s *eavStore) Setup(ctx context.Context) error {
	if err := s.env.InitDB(ctx, s.p); err != nil {
		return err
	}
	if !s.canonical {
		return nil
	}
	return execAll(ctx, s.pool, "DROP TABLE eav_data", typedEAVDDL,
		"CREATE INDEX eav_data_text_idx ON eav_data (schema_id, attr_id, value_text, row_id) WHERE value_text IS NOT NULL",
		"CREATE INDEX eav_data_bigint_idx ON eav_data (schema_id, attr_id, value_bigint, row_id) WHERE value_bigint IS NOT NULL",
		"CREATE INDEX eav_data_double_idx ON eav_data (schema_id, attr_id, value_double, row_id) WHERE value_double IS NOT NULL")
}

// inEAV reports whether attribute a has eav_data rows in this model.
func (s *eavStore) inEAV(a *AttrSpec) bool { return s.canonical || a.Bound == "" }

type eavRow struct {
	Attr int16    `json:"attr_id"`
	Idx  string   `json:"array_indices"`
	Text *string  `json:"value_text"`
	Num  *float64 `json:"value_numeric"`
	Big  *int64   `json:"value_bigint"`
	Dbl  *float64 `json:"value_double"`
}

// cell stores one scalar in the value column its kind uses. A-slice narrows
// every non-text value to float64, as Forma's storeInEAV does.
func (s *eavStore) cell(attr int16, idx string, v Val) eavRow {
	r := eavRow{Attr: attr, Idx: idx}
	switch {
	case v.K == KText || v.K == KUUID:
		r.Text = &v.S
	case !s.canonical && v.K == KNum:
		r.Num = &v.F
	case !s.canonical:
		f := float64(v.I)
		r.Num = &f
	case v.K == KNum:
		r.Dbl = &v.F
	default:
		r.Big = &v.I
	}
	return r
}

// rowsOf flattens the attributes of e that keep(a) selects into eav_data rows.
func (s *eavStore) rowsOf(e Entity, keep func(*AttrSpec) bool) []eavRow {
	var out []eavRow
	for i := range s.p.Attrs {
		a := &s.p.Attrs[i]
		v, ok := e.Attrs[a.Name]
		if !ok || !keep(a) {
			continue
		}
		switch a.Shape {
		case Scalar:
			out = append(out, s.cell(a.ID, "", v.Sc))
		case List:
			if len(v.List) == 0 {
				out = append(out, eavRow{Attr: a.ID}) // empty-list marker row
			}
			for k, el := range v.List {
				out = append(out, s.cell(a.ID, strconv.Itoa(k), el))
			}
		case ObjList:
			for k, o := range v.Objs {
				for f := range a.Fields {
					if fv, ok := o[a.Fields[f].Name]; ok {
						out = append(out, s.cell(a.Fields[f].ID, strconv.Itoa(k), fv))
					}
				}
			}
		}
	}
	return out
}

func (s *eavStore) scalarOf(k Kind, r eavRow) Val {
	switch {
	case r.Text != nil:
		return Val{K: k, S: *r.Text}
	case r.Num != nil && k == KNum:
		return Val{K: k, F: *r.Num}
	case r.Num != nil:
		return Val{K: k, I: int64(*r.Num)}
	case r.Dbl != nil:
		return Val{K: k, F: *r.Dbl}
	case r.Big != nil:
		return Val{K: k, I: *r.Big}
	}
	return Val{K: k}
}

// addRows folds eav_data rows (ordered by attr_id, array_indices) into attrs.
func (s *eavStore) addRows(attrs map[string]AttrValue, rows []eavRow) error {
	for _, r := range rows {
		spec, ok := s.byID[r.Attr]
		if !ok {
			return fmt.Errorf("eav_data row has unknown attr_id %d", r.Attr)
		}
		if owner, isField := s.par[r.Attr]; isField {
			k, err := strconv.Atoi(r.Idx)
			if err != nil {
				return fmt.Errorf("attribute %s.%s has array_indices %q, expected an element index", owner.Name, spec.Name, r.Idx)
			}
			v := attrs[owner.Name]
			v.Shape = ObjList
			for len(v.Objs) <= k {
				v.Objs = append(v.Objs, map[string]Val{})
			}
			v.Objs[k][spec.Name] = s.scalarOf(spec.Kind, r)
			attrs[owner.Name] = v
			continue
		}
		if spec.Shape == List {
			v, seen := attrs[spec.Name]
			if !seen {
				v = AttrValue{Shape: List, List: []Val{}}
			}
			if r.Idx != "" {
				v.List = append(v.List, s.scalarOf(spec.Kind, r))
			}
			attrs[spec.Name] = v
			continue
		}
		attrs[spec.Name] = AttrValue{Shape: Scalar, Sc: s.scalarOf(spec.Kind, r)}
	}
	return nil
}

// decode rebuilds the logical entity from a whole-row read. A-slice takes
// bound attributes from entity_main and the rest from eav_data; B takes every
// attribute from eav_data and never reads a projected column.
func (s *eavStore) decode(id string, main map[string]any, attrsJSON string) (Entity, error) {
	e := Entity{ID: id, Attrs: map[string]AttrValue{}}
	if !s.canonical {
		for _, a := range s.p.BoundAttrs() {
			raw := main[a.Bound]
			if raw == nil {
				continue
			}
			v, err := valFromColumn(a.Kind, raw)
			if err != nil {
				return e, fmt.Errorf("attribute %s in column %s: %w", a.Name, a.Bound, err)
			}
			e.Attrs[a.Name] = AttrValue{Shape: Scalar, Sc: v}
		}
	}
	var rows []eavRow
	if err := json.Unmarshal([]byte(attrsJSON), &rows); err != nil {
		return e, fmt.Errorf("decode aggregated eav_data rows of row %s: %w", id, err)
	}
	return e, s.addRows(e.Attrs, rows)
}

func (s *eavStore) valueCols() string {
	if s.canonical {
		return "'value_text', e.value_text, 'value_bigint', e.value_bigint, 'value_double', e.value_double"
	}
	return "'value_text', e.value_text, 'value_numeric', e.value_numeric"
}

func prefixed(prefix string, cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = prefix + c
	}
	return strings.Join(out, ", ")
}

// rowSelect is Forma's single-statement whole-row read.
func (s *eavStore) rowSelect() string {
	return `SELECT ` + prefixed("m.", mainColumns) + `, COALESCE(a.attributes_json, '[]') AS attributes_json
FROM ` + tMain + ` m
LEFT JOIN LATERAL (
	SELECT JSON_AGG(JSON_BUILD_OBJECT('attr_id', e.attr_id, 'array_indices', e.array_indices, ` + s.valueCols() + `)
		ORDER BY e.attr_id, e.array_indices)::TEXT AS attributes_json
	FROM ` + tEAV + ` e
	WHERE e.schema_id = m.ltbase_schema_id AND e.row_id = m.ltbase_row_id
) a ON TRUE
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id = $2`
}

// scanMain reads one row of mainColumns followed by extra trailing columns.
func scanMain(rows pgx.Rows) (map[string]any, []any, error) {
	vals, err := rows.Values()
	if err != nil {
		return nil, nil, fmt.Errorf("scan entity_main row: %w", err)
	}
	m := make(map[string]any, len(mainColumns))
	for i, c := range mainColumns {
		m[c] = vals[i]
	}
	return m, vals[len(mainColumns):], nil
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (s *eavStore) read(ctx context.Context, q querier, id string) (Entity, error) {
	rows, err := q.Query(ctx, s.rowSelect(), SchemaID, id)
	if err != nil {
		return Entity{}, fmt.Errorf("read row %s: %w", id, err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return Entity{}, fmt.Errorf("read row %s: %w", id, err)
		}
		return Entity{}, ErrNotFound
	}
	main, extra, err := scanMain(rows)
	if err != nil {
		return Entity{}, err
	}
	return s.decode(id, main, extra[0].(string))
}

// Get reads one entity.
func (s *eavStore) Get(ctx context.Context, id string) (Entity, error) {
	return s.read(ctx, s.pool, id)
}

func (s *eavStore) insertEAV(ctx context.Context, tx pgx.Tx, id string, rows []eavRow) error {
	width, cols := 6, "schema_id, row_id, attr_id, array_indices, value_text, value_numeric"
	if s.canonical {
		width, cols = 7, "schema_id, row_id, attr_id, array_indices, value_text, value_bigint, value_double"
	}
	for start := 0; start < len(rows); start += 500 {
		chunk := rows[start:min(start+500, len(rows))]
		var sb strings.Builder
		args := make([]any, 0, len(chunk)*width)
		sb.WriteString("INSERT INTO " + tEAV + " (" + cols + ") VALUES ")
		for i, r := range chunk {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(")
			for k := 0; k < width; k++ {
				if k > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString("$" + strconv.Itoa(i*width+k+1))
			}
			sb.WriteString(")")
			args = append(args, SchemaID, id, r.Attr, r.Idx, r.Text)
			if s.canonical {
				args = append(args, r.Big, r.Dbl)
			} else {
				args = append(args, r.Num)
			}
		}
		if _, err := tx.Exec(ctx, sb.String(), args...); err != nil {
			return fmt.Errorf("insert eav_data rows of row %s: %w", id, err)
		}
	}
	return nil
}

func (s *eavStore) createInTx(ctx context.Context, tx pgx.Tx, e Entity, reserve bool) error {
	version, err := nextVersion(ctx, tx, e.ID)
	if err != nil {
		return err
	}
	if reserve {
		if err := reserveKeys(ctx, tx, []Entity{e}); err != nil {
			return err
		}
	}
	cols := []string{"ltbase_schema_id", "ltbase_row_id", "ltbase_created_at", "ltbase_updated_at"}
	args := []any{SchemaID, e.ID, version, version}
	for _, a := range s.p.BoundAttrs() {
		if v, ok := e.Attrs[a.Name]; ok {
			cols, args = append(cols, a.Bound), append(args, colArg(v.Sc))
		}
	}
	ph := make([]string, len(cols))
	for i := range ph {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	tag, err := tx.Exec(ctx, "INSERT INTO "+tMain+" ("+strings.Join(cols, ", ")+") VALUES ("+strings.Join(ph, ", ")+
		") ON CONFLICT (ltbase_schema_id, ltbase_row_id) DO NOTHING", args...)
	if err != nil {
		return fmt.Errorf("insert entity_main row %s: %w", e.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	if err := s.insertEAV(ctx, tx, e.ID, s.rowsOf(e, s.inEAV)); err != nil {
		return err
	}
	return upsertChangeLog(ctx, tx, e.ID, version, nil)
}

// reserveBatch reserves the unique keys of a whole batch in one statement.
func (s *eavStore) reserveBatch(ctx context.Context, tx pgx.Tx, es []Entity) error {
	return reserveKeys(ctx, tx, es)
}

// Create writes one entity in one transaction.
func (s *eavStore) Create(ctx context.Context, e Entity) error {
	return s.inTx(ctx, []string{e.ID}, func(tx pgx.Tx) error { return s.createInTx(ctx, tx, e, true) })
}

// BatchCreate writes all entities in one transaction, per record as Forma does.
func (s *eavStore) BatchCreate(ctx context.Context, es []Entity) error {
	ids := make([]string, len(es))
	for i, e := range es {
		ids[i] = e.ID
	}
	return s.inTx(ctx, ids, func(tx pgx.Tx) error {
		if err := s.reserveBatch(ctx, tx, es); err != nil {
			return err
		}
		for _, e := range es {
			if err := s.createInTx(ctx, tx, e, false); err != nil {
				return err
			}
		}
		return nil
	})
}

// Update merges set and unset into the stored entity.
func (s *eavStore) Update(ctx context.Context, id string, set map[string]AttrValue, unset []string) error {
	return s.inTx(ctx, []string{id}, func(tx pgx.Tx) error {
		cur, err := s.read(ctx, tx, id)
		if err != nil {
			return err
		}
		held, err := heldKey(ctx, tx, id)
		if err != nil {
			return err
		}
		next := applyUpdate(cur, set, unset)
		if err := moveKey(ctx, tx, held, next); err != nil {
			return err
		}
		changed := map[string]bool{}
		for k := range set {
			changed[k] = true
		}
		for _, k := range unset {
			changed[k] = true
		}
		version, err := s.updateMain(ctx, tx, next, changed)
		if err != nil {
			return err
		}
		if err := s.replaceEAV(ctx, tx, next, changed); err != nil {
			return err
		}
		return upsertChangeLog(ctx, tx, id, version, nil)
	})
}

// updateMain writes entity_main. A-slice assigns every populated bound column
// and clears the unset ones; B assigns only the projected columns that changed.
func (s *eavStore) updateMain(ctx context.Context, tx pgx.Tx, next Entity, changed map[string]bool) (int64, error) {
	sets, args := []string{"ltbase_updated_at = GREATEST($1, ltbase_updated_at + 1)"}, []any{nowMillis()}
	for _, a := range s.p.BoundAttrs() {
		v, present := next.Attrs[a.Name]
		switch {
		case s.canonical && !changed[a.Name]:
		case present:
			args = append(args, colArg(v.Sc))
			sets = append(sets, a.Bound+" = $"+strconv.Itoa(len(args)))
		case changed[a.Name]:
			sets = append(sets, a.Bound+" = NULL")
		}
	}
	args = append(args, SchemaID, next.ID)
	var version int64
	err := tx.QueryRow(ctx, fmt.Sprintf("UPDATE %s SET %s WHERE ltbase_schema_id = $%d AND ltbase_row_id = $%d RETURNING ltbase_updated_at",
		tMain, strings.Join(sets, ", "), len(args)-1, len(args)), args...).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("update entity_main row %s: %w", next.ID, err)
	}
	return version, nil
}

// replaceEAV rewrites eav_data. A-slice deletes the rows of every known
// attribute and reinserts the whole unbound set; B does it for changed
// attributes only.
func (s *eavStore) replaceEAV(ctx context.Context, tx pgx.Tx, next Entity, changed map[string]bool) error {
	var ids []int16
	for i := range s.p.Attrs {
		a := &s.p.Attrs[i]
		if s.canonical && !changed[a.Name] {
			continue
		}
		ids = append(ids, a.ID)
		for f := range a.Fields {
			ids = append(ids, a.Fields[f].ID)
		}
	}
	if _, err := tx.Exec(ctx, "DELETE FROM "+tEAV+" WHERE schema_id = $1 AND row_id = $2 AND attr_id = ANY($3)", SchemaID, next.ID, ids); err != nil {
		return fmt.Errorf("delete eav_data rows of row %s: %w", next.ID, err)
	}
	return s.insertEAV(ctx, tx, next.ID, s.rowsOf(next, func(a *AttrSpec) bool {
		return s.inEAV(a) && (!s.canonical || changed[a.Name])
	}))
}

// Delete removes the entity physically and leaves a change_log tombstone.
func (s *eavStore) Delete(ctx context.Context, id string) error {
	return s.inTx(ctx, []string{id}, func(tx pgx.Tx) error {
		var prev int64
		err := tx.QueryRow(ctx, "DELETE FROM "+tMain+" WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2 RETURNING ltbase_updated_at", SchemaID, id).Scan(&prev)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("delete entity_main row %s: %w", id, err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM "+tEAV+" WHERE schema_id = $1 AND row_id = $2", SchemaID, id); err != nil {
			return fmt.Errorf("delete eav_data rows of row %s: %w", id, err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM "+tUnique+" WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2", SchemaID, id); err != nil {
			return fmt.Errorf("delete unique keys of row %s: %w", id, err)
		}
		stamp := max(nowMillis(), prev+1)
		return upsertChangeLog(ctx, tx, id, stamp, &stamp)
	})
}
