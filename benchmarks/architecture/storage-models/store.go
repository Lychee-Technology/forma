package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrUnsupported marks an operation a candidate does not implement. The
// matrix reports it as UNSUPPORTED; it is never approximated.
var ErrUnsupported = errors.New("unsupported")

// Store is one candidate storage model behind the logical entity contract.
type Store interface {
	Name() string
	// Setup creates the candidate's tables and indexes in an empty database.
	Setup(ctx context.Context) error
	// Load bulk-loads the n generated entities as already-flushed rows.
	Load(ctx context.Context, g Gen, n int) error
	Create(ctx context.Context, e Entity) error
	Get(ctx context.Context, id string) (Entity, error)
	Update(ctx context.Context, id string, set map[string]AttrValue, unset []string) error
	Delete(ctx context.Context, id string) error
	BatchCreate(ctx context.Context, es []Entity) error
	// Query returns the page and hydrates its entities, as Forma's query does.
	Query(ctx context.Context, q Query) (QueryResult, error)
	// Export streams every live entity for a columnar writer.
	Export(ctx context.Context, fn func(Entity) error) error
}

// Projector is implemented by candidates whose typed columns are a projection
// of another authority, and by the hybrid model for its binding changes.
type Projector interface {
	// Promote gives attr a column and fills it for every stored entity.
	Promote(ctx context.Context, attr, column string) (rows int64, err error)
	// Demote takes the column away from attr and clears it.
	Demote(ctx context.Context, attr string) (rows int64, err error)
	// Drift counts rows whose typed columns disagree with the authority.
	Drift(ctx context.Context) (int64, error)
	// Rebuild recomputes every projected column from the authority.
	Rebuild(ctx context.Context) (rows int64, err error)
	// Corrupt writes a disagreeing value for bound attribute "status" of one
	// row into the copy that is not the authority, bypassing the write path.
	Corrupt(ctx context.Context, id string) error
}

// Names of the tables every contract-complete candidate uses.
const (
	tMain   = "entity_main"
	tEAV    = "eav_data"
	tLog    = "change_log"
	tUnique = "entity_main_unique_key"
)

func nowMillis() int64 { return time.Now().UnixMilli() }

func uuidBytes(id string) ([16]byte, error) {
	var b [16]byte
	raw, err := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	if err != nil || len(raw) != 16 {
		return b, fmt.Errorf("row id %q is not a uuid", id)
	}
	copy(b[:], raw)
	return b, nil
}

// lockKey reproduces Forma's per-row advisory lock key: FNV-1a 64 over the
// big-endian schema id followed by the row id bytes.
func lockKey(id string) (int64, error) {
	b, err := uuidBytes(id)
	if err != nil {
		return 0, err
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte{byte(SchemaID >> 8), byte(SchemaID)})
	_, _ = h.Write(b[:])
	return int64(h.Sum64()), nil
}

// uniqueKeyValue encodes the (tenant, ext_key) key the way Forma's unique-key
// table does: each component as "<len>:<text>".
func uniqueKeyValue(e Entity) (string, bool) {
	t, ok1 := e.Attrs["tenant"]
	k, ok2 := e.Attrs["ext_key"]
	if !ok1 || !ok2 {
		return "", false
	}
	return strconv.Itoa(len(t.Sc.S)) + ":" + t.Sc.S + strconv.Itoa(len(k.Sc.S)) + ":" + k.Sc.S, true
}

// colArg converts a logical scalar to the parameter its entity_main column
// takes. Booleans use Forma's bool_smallint encoding.
func colArg(v Val) any {
	switch v.K {
	case KText, KUUID:
		return v.S
	case KNum:
		return v.F
	default:
		return v.I
	}
}

// valFromColumn converts a scanned entity_main column back to a scalar.
func valFromColumn(k Kind, raw any) (Val, error) {
	switch x := raw.(type) {
	case string:
		return Val{K: k, S: x}, nil
	case [16]byte:
		return Val{K: k, S: formatUUID(x)}, nil
	case int16:
		return Val{K: k, I: int64(x)}, nil
	case int32:
		return Val{K: k, I: int64(x)}, nil
	case int64:
		return Val{K: k, I: x}, nil
	case float64:
		return Val{K: k, F: x}, nil
	}
	return Val{}, fmt.Errorf("column value of type %T is not a %s", raw, k)
}

// base holds what every PostgreSQL-backed slice shares.
type base struct {
	pool *pgxpool.Pool
	p    *Profile
	byID map[int16]*AttrSpec // attribute id -> spec (fields included)
	par  map[int16]*AttrSpec // field attribute id -> owning ObjList spec
}

func newBase(pool *pgxpool.Pool, p *Profile) base {
	b := base{pool: pool, p: p, byID: map[int16]*AttrSpec{}, par: map[int16]*AttrSpec{}}
	for i := range p.Attrs {
		a := &p.Attrs[i]
		b.byID[a.ID] = a
		for f := range a.Fields {
			b.byID[a.Fields[f].ID] = &a.Fields[f]
			b.par[a.Fields[f].ID] = a
		}
	}
	return b
}

// inTx runs fn in a READ COMMITTED transaction holding the row locks of ids,
// the transaction shape of Forma's PostgreSQL write path.
func (b base) inTx(ctx context.Context, ids []string, fn func(pgx.Tx) error) error {
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin write transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, id := range ids {
		key, err := lockKey(id)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", key); err != nil {
			return fmt.Errorf("lock row %s: %w", id, err)
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit write transaction: %w", err)
	}
	return nil
}

// nextVersion reads the row's last change stamp, as Forma's create path does.
func nextVersion(ctx context.Context, tx pgx.Tx, id string) (int64, error) {
	var prev int64
	err := tx.QueryRow(ctx, "SELECT COALESCE(MAX(changed_at), 0) FROM "+tLog+" WHERE schema_id = $1 AND row_id = $2", SchemaID, id).Scan(&prev)
	if err != nil {
		return 0, fmt.Errorf("read change stamp of row %s: %w", id, err)
	}
	now := nowMillis()
	if prev >= now {
		now = prev + 1
	}
	return now, nil
}

func upsertChangeLog(ctx context.Context, tx pgx.Tx, id string, changed int64, deleted *int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO `+tLog+` (schema_id, row_id, flushed_at, changed_at, deleted_at)
VALUES ($1, $2, 0, $3, $4)
ON CONFLICT (schema_id, row_id, flushed_at)
DO UPDATE SET changed_at = EXCLUDED.changed_at, deleted_at = EXCLUDED.deleted_at`, SchemaID, id, changed, deleted)
	if err != nil {
		return fmt.Errorf("write change_log entry of row %s: %w", id, err)
	}
	return nil
}

// reserveKeys inserts unique-key entries for es and reports ErrConflict when
// another row holds one. It is Forma's unnest reservation statement.
func reserveKeys(ctx context.Context, tx pgx.Tx, es []Entity) error {
	var vals, ids []string
	for _, e := range es {
		if v, ok := uniqueKeyValue(e); ok {
			vals, ids = append(vals, v), append(ids, e.ID)
		}
	}
	if len(vals) == 0 {
		return nil
	}
	tag, err := tx.Exec(ctx, `INSERT INTO `+tUnique+` (ltbase_schema_id, key_id, key_value, ltbase_row_id)
SELECT $1::smallint, 1::smallint, u.v, u.r FROM unnest($2::text[], $3::uuid[]) WITH ORDINALITY AS u(v, r, n)
ORDER BY u.n
ON CONFLICT (ltbase_schema_id, key_id, key_value) DO NOTHING`, SchemaID, vals, ids)
	if err != nil {
		return fmt.Errorf("reserve unique key (tenant, ext_key): %w", err)
	}
	if int(tag.RowsAffected()) != len(vals) {
		return ErrConflict
	}
	return nil
}

func heldKey(ctx context.Context, tx pgx.Tx, id string) (string, error) {
	rows, err := tx.Query(ctx, "SELECT key_id, key_value FROM "+tUnique+" WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2", SchemaID, id)
	if err != nil {
		return "", fmt.Errorf("read unique keys held by row %s: %w", id, err)
	}
	defer rows.Close()
	held := ""
	for rows.Next() {
		var kid int16
		if err := rows.Scan(&kid, &held); err != nil {
			return "", fmt.Errorf("scan unique key of row %s: %w", id, err)
		}
	}
	return held, rows.Err()
}

// moveKey applies the unique-key change of an update from old to next.
func moveKey(ctx context.Context, tx pgx.Tx, old string, next Entity) error {
	nv, has := uniqueKeyValue(next)
	if has && nv == old {
		return nil
	}
	if has {
		if err := reserveKeys(ctx, tx, []Entity{next}); err != nil {
			return err
		}
	}
	if old == "" {
		return nil
	}
	_, err := tx.Exec(ctx, "DELETE FROM "+tUnique+" WHERE ltbase_schema_id = $1 AND key_id = 1 AND key_value = $2 AND ltbase_row_id = $3", SchemaID, old, next.ID)
	if err != nil {
		return fmt.Errorf("release unique key of row %s: %w", next.ID, err)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}

// applyUpdate computes the merged entity an update produces.
func applyUpdate(cur Entity, set map[string]AttrValue, unset []string) Entity {
	next := cur.Clone()
	for k, v := range set {
		next.Attrs[k] = v
	}
	for _, k := range unset {
		delete(next.Attrs, k)
	}
	return next
}

func execAll(ctx context.Context, pool *pgxpool.Pool, stmts ...string) error {
	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			return fmt.Errorf("run DDL %q: %w", strings.SplitN(strings.TrimSpace(s), "\n", 2)[0], err)
		}
	}
	return nil
}
