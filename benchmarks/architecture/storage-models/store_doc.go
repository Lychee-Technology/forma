package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// docMode selects one of the three document candidates.
type docMode int

const (
	// modeC keeps a JSONB document per entity in entity_main as the authority
	// and maintains the typed entity_main columns in the write transaction.
	modeC docMode = iota
	// modeCExpr keeps the same document and Forma's change_log, but indexes
	// through native expression indexes instead of typed columns.
	modeCExpr
	// modeJ is the plain PostgreSQL reference: one table, no change_log, no
	// row lock, no unique-key table. It does not carry Forma's contract.
	modeJ
)

type docStore struct {
	base
	mode docMode
	env  *Env
}

func (s *docStore) Name() string { return [...]string{"C", "C-expr", "J"}[s.mode] }

func (s *docStore) table() string {
	if s.mode == modeJ {
		return "j_entity"
	}
	return tMain
}

// idCol and scope are the row-id column and the schema predicate of the table.
func (s *docStore) idCol() string {
	if s.mode == modeJ {
		return "id"
	}
	return "ltbase_row_id"
}

func (s *docStore) scope(alias string) string {
	if s.mode == modeJ {
		return "$1::smallint IS NOT NULL"
	}
	return alias + ".ltbase_schema_id = $1"
}

// docExpr is the typed expression that reads scalar attribute a from the
// document. Expression indexes are declared over exactly these expressions.
func docExpr(alias string, a *AttrSpec) string {
	ref := fmt.Sprintf("(%s.doc->>'%s')", alias, a.Name)
	switch a.Kind {
	case KInt, KTime:
		return "(" + ref + "::bigint)"
	case KNum:
		return "(" + ref + "::float8)"
	case KBool:
		return "(" + ref + "::boolean)"
	}
	return ref
}

// Setup creates the candidate's tables. C and C-expr start from Forma's
// init-db so change_log and the unique-key table are the production DDL.
func (s *docStore) Setup(ctx context.Context) error {
	p := s.p
	idx := func(prefix, unique string) []string {
		ex := func(n string) string { return docExpr(s.table(), p.ByName[n]) }
		return []string{
			"CREATE INDEX doc_due_idx ON " + s.table() + " (" + prefix + ex("status") + ", " + ex("due_at") + ", " + s.idCol() + ")",
			"CREATE INDEX doc_tenant_amount_idx ON " + s.table() + " (" + prefix + ex("tenant") + ", " + ex("amount") + ", " + s.idCol() + ")",
			"CREATE UNIQUE INDEX doc_unique_idx ON " + s.table() + " (" + prefix + ex("tenant") + ", " + ex("ext_key") + ")" + unique,
		}
	}
	if s.mode == modeJ {
		return execAll(ctx, s.pool, append([]string{"CREATE TABLE j_entity (id UUID PRIMARY KEY, doc JSONB NOT NULL)",
			"CREATE INDEX doc_gin_idx ON j_entity USING GIN (doc jsonb_path_ops)"}, idx("", "")...)...)
	}
	if err := s.env.InitDB(ctx, p); err != nil {
		return err
	}
	if s.mode == modeC {
		return execAll(ctx, s.pool, "DROP TABLE "+tEAV, "ALTER TABLE "+tMain+" ADD COLUMN doc JSONB NOT NULL DEFAULT '{}'")
	}
	return execAll(ctx, s.pool, append([]string{"DROP TABLE " + tEAV, "DROP TABLE " + tMain, "DROP TABLE " + tUnique,
		`CREATE TABLE ` + tMain + ` (
	ltbase_schema_id SMALLINT NOT NULL, ltbase_row_id UUID NOT NULL,
	ltbase_created_at BIGINT NOT NULL, ltbase_updated_at BIGINT NOT NULL, ltbase_deleted_at BIGINT,
	doc JSONB NOT NULL, PRIMARY KEY (ltbase_schema_id, ltbase_row_id))`}, idx("ltbase_schema_id, ", "")...)...)
}

func jsonScalar(v Val) any {
	switch v.K {
	case KText, KUUID:
		return v.S
	case KNum:
		return v.F
	case KBool:
		return v.I != 0
	}
	return v.I
}

// encodeDoc renders the logical entity as its JSON document. Integers and
// datetimes are JSON integers, which JSONB stores exactly.
func encodeDoc(e Entity) (string, error) {
	doc := make(map[string]any, len(e.Attrs))
	for name, v := range e.Attrs {
		switch v.Shape {
		case Scalar:
			doc[name] = jsonScalar(v.Sc)
		case List:
			list := make([]any, len(v.List))
			for i, el := range v.List {
				list[i] = jsonScalar(el)
			}
			doc[name] = list
		case ObjList:
			objs := make([]any, len(v.Objs))
			for i, o := range v.Objs {
				m := make(map[string]any, len(o))
				for f, fv := range o {
					m[f] = jsonScalar(fv)
				}
				objs[i] = m
			}
			doc[name] = objs
		}
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", fmt.Errorf("encode document of row %s: %w", e.ID, err)
	}
	return string(raw), nil
}

func scalarFromJSON(k Kind, raw any) (Val, error) {
	switch x := raw.(type) {
	case string:
		return Val{K: k, S: x}, nil
	case bool:
		if x {
			return Val{K: k, I: 1}, nil
		}
		return Val{K: k}, nil
	case json.Number:
		if k == KNum {
			f, err := x.Float64()
			return Val{K: k, F: f}, err
		}
		i, err := x.Int64()
		return Val{K: k, I: i}, err
	}
	return Val{}, fmt.Errorf("JSON value of type %T is not a %s", raw, k)
}

// decodeDoc rebuilds the logical entity from its document alone.
func (s *docStore) decodeDoc(id, doc string) (Entity, error) {
	e := Entity{ID: id, Attrs: map[string]AttrValue{}}
	dec := json.NewDecoder(bytes.NewReader([]byte(doc)))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return e, fmt.Errorf("decode document of row %s: %w", id, err)
	}
	for name, raw := range m {
		a, ok := s.p.ByName[name]
		if !ok {
			return e, fmt.Errorf("document of row %s has unknown attribute %q", id, name)
		}
		v := AttrValue{Shape: a.Shape}
		var err error
		switch a.Shape {
		case Scalar:
			v.Sc, err = scalarFromJSON(a.Kind, raw)
		case List:
			v.List = []Val{}
			for _, el := range raw.([]any) {
				var sv Val
				if sv, err = scalarFromJSON(a.Kind, el); err != nil {
					break
				}
				v.List = append(v.List, sv)
			}
		case ObjList:
			for _, el := range raw.([]any) {
				o := map[string]Val{}
				for f := range a.Fields {
					fr, present := el.(map[string]any)[a.Fields[f].Name]
					if !present {
						continue
					}
					if o[a.Fields[f].Name], err = scalarFromJSON(a.Fields[f].Kind, fr); err != nil {
						break
					}
				}
				v.Objs = append(v.Objs, o)
			}
		}
		if err != nil {
			return e, fmt.Errorf("attribute %s of row %s: %w", name, id, err)
		}
		e.Attrs[name] = v
	}
	return e, nil
}

func (s *docStore) read(ctx context.Context, q querier, id string) (Entity, error) {
	rows, err := q.Query(ctx, "SELECT m.doc::text FROM "+s.table()+" m WHERE "+s.scope("m")+" AND m."+s.idCol()+" = $2", SchemaID, id)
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
	var doc string
	if err := rows.Scan(&doc); err != nil {
		return Entity{}, fmt.Errorf("scan row %s: %w", id, err)
	}
	return s.decodeDoc(id, doc)
}

// Get reads one entity from its document.
func (s *docStore) Get(ctx context.Context, id string) (Entity, error) {
	return s.read(ctx, s.pool, id)
}

func (s *docStore) createInTx(ctx context.Context, tx pgx.Tx, e Entity, reserve bool) error {
	doc, err := encodeDoc(e)
	if err != nil {
		return err
	}
	version, err := nextVersion(ctx, tx, e.ID)
	if err != nil {
		return err
	}
	cols := []string{"ltbase_schema_id", "ltbase_row_id", "ltbase_created_at", "ltbase_updated_at", "doc"}
	args := []any{SchemaID, e.ID, version, version, doc}
	if s.mode == modeC {
		if reserve {
			if err := reserveKeys(ctx, tx, []Entity{e}); err != nil {
				return err
			}
		}
		for _, a := range s.p.BoundAttrs() {
			if v, ok := e.Attrs[a.Name]; ok {
				cols, args = append(cols, a.Bound), append(args, colArg(v.Sc))
			}
		}
	}
	ph := make([]string, len(cols))
	for i := range ph {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	// A savepoint keeps the transaction usable when the native unique index refuses the row.
	sp, err := tx.Begin(ctx)
	if err != nil {
		return fmt.Errorf("open savepoint for row %s: %w", e.ID, err)
	}
	tag, err := sp.Exec(ctx, "INSERT INTO "+tMain+" ("+strings.Join(cols, ", ")+") VALUES ("+strings.Join(ph, ", ")+
		") ON CONFLICT (ltbase_schema_id, ltbase_row_id) DO NOTHING", args...)
	if isUniqueViolation(err) {
		_ = sp.Rollback(ctx)
		return ErrConflict
	}
	if err != nil {
		return fmt.Errorf("insert entity_main row %s: %w", e.ID, err)
	}
	if err := sp.Commit(ctx); err != nil {
		return fmt.Errorf("release savepoint for row %s: %w", e.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return upsertChangeLog(ctx, tx, e.ID, version, nil)
}

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *docStore) createPlain(ctx context.Context, q execer, e Entity) error {
	doc, err := encodeDoc(e)
	if err != nil {
		return err
	}
	if _, err := q.Exec(ctx, "INSERT INTO j_entity (id, doc) VALUES ($1, $2)", e.ID, doc); err != nil {
		if isUniqueViolation(err) {
			return ErrConflict
		}
		return fmt.Errorf("insert j_entity row %s: %w", e.ID, err)
	}
	return nil
}

// reserveBatch reserves the unique keys of a whole batch in one statement.
// C-expr has no key table: its unique expression index decides per row.
func (s *docStore) reserveBatch(ctx context.Context, tx pgx.Tx, es []Entity) error {
	if s.mode != modeC {
		return nil
	}
	return reserveKeys(ctx, tx, es)
}

// Create writes one entity.
func (s *docStore) Create(ctx context.Context, e Entity) error {
	if s.mode == modeJ {
		return s.createPlain(ctx, s.pool, e)
	}
	return s.inTx(ctx, []string{e.ID}, func(tx pgx.Tx) error { return s.createInTx(ctx, tx, e, true) })
}

// BatchCreate writes all entities in one transaction.
func (s *docStore) BatchCreate(ctx context.Context, es []Entity) error {
	if s.mode == modeJ {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			for _, e := range es {
				if err := s.createPlain(ctx, tx, e); err != nil {
					return err
				}
			}
			return nil
		})
	}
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

// updatePlain is J's single-statement server-side merge.
func (s *docStore) updatePlain(ctx context.Context, id string, set map[string]AttrValue, unset []string) error {
	patch, err := encodeDoc(Entity{ID: id, Attrs: set})
	if err != nil {
		return err
	}
	if unset == nil {
		unset = []string{}
	}
	tag, err := s.pool.Exec(ctx, "UPDATE j_entity SET doc = (doc || $2::jsonb) - $3::text[] WHERE id = $1", id, patch, unset)
	switch {
	case isUniqueViolation(err):
		return ErrConflict
	case err != nil:
		return fmt.Errorf("update j_entity row %s: %w", id, err)
	case tag.RowsAffected() == 0:
		return ErrNotFound
	}
	return nil
}

// Update merges set and unset into the document and rewrites it whole. C also
// assigns the typed columns of the attributes that changed.
func (s *docStore) Update(ctx context.Context, id string, set map[string]AttrValue, unset []string) error {
	if s.mode == modeJ {
		return s.updatePlain(ctx, id, set, unset)
	}
	return s.inTx(ctx, []string{id}, func(tx pgx.Tx) error {
		cur, err := s.read(ctx, tx, id)
		if err != nil {
			return err
		}
		next := applyUpdate(cur, set, unset)
		doc, err := encodeDoc(next)
		if err != nil {
			return err
		}
		sets, args := []string{"ltbase_updated_at = GREATEST($1, ltbase_updated_at + 1)", "doc = $2"}, []any{nowMillis(), doc}
		if s.mode == modeC {
			held, err := heldKey(ctx, tx, id)
			if err != nil {
				return err
			}
			if err := moveKey(ctx, tx, held, next); err != nil {
				return err
			}
			for _, a := range s.p.BoundAttrs() {
				_, wasSet := set[a.Name]
				if v, present := next.Attrs[a.Name]; present && wasSet {
					args = append(args, colArg(v.Sc))
					sets = append(sets, a.Bound+" = $"+strconv.Itoa(len(args)))
				} else if !present {
					sets = append(sets, a.Bound+" = NULL")
				}
			}
		}
		args = append(args, SchemaID, id)
		var version int64
		err = tx.QueryRow(ctx, fmt.Sprintf("UPDATE %s SET %s WHERE ltbase_schema_id = $%d AND ltbase_row_id = $%d RETURNING ltbase_updated_at",
			tMain, strings.Join(sets, ", "), len(args)-1, len(args)), args...).Scan(&version)
		if isUniqueViolation(err) {
			return ErrConflict
		}
		if err != nil {
			return fmt.Errorf("update entity_main row %s: %w", id, err)
		}
		return upsertChangeLog(ctx, tx, id, version, nil)
	})
}

// Delete removes the entity; C and C-expr leave a change_log tombstone.
func (s *docStore) Delete(ctx context.Context, id string) error {
	if s.mode == modeJ {
		tag, err := s.pool.Exec(ctx, "DELETE FROM j_entity WHERE id = $1", id)
		if err != nil {
			return fmt.Errorf("delete j_entity row %s: %w", id, err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	}
	return s.inTx(ctx, []string{id}, func(tx pgx.Tx) error {
		var prev int64
		err := tx.QueryRow(ctx, "DELETE FROM "+tMain+" WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2 RETURNING ltbase_updated_at", SchemaID, id).Scan(&prev)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("delete entity_main row %s: %w", id, err)
		}
		if s.mode == modeC {
			if _, err := tx.Exec(ctx, "DELETE FROM "+tUnique+" WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2", SchemaID, id); err != nil {
				return fmt.Errorf("delete unique keys of row %s: %w", id, err)
			}
		}
		stamp := max(nowMillis(), prev+1)
		return upsertChangeLog(ctx, tx, id, stamp, &stamp)
	})
}
