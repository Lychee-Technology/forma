package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// loadShards is the number of concurrent COPY streams per table.
const loadShards = 4

func pgUUID(id string) pgtype.UUID {
	b, err := uuidBytes(id)
	return pgtype.UUID{Bytes: b, Valid: err == nil}
}

// tableLoad describes one table's bulk load: rows(i) yields the rows entity i
// contributes, in column order cols.
type tableLoad struct {
	table string
	cols  []string
	rows  func(i int) [][]any
}

// copyShard streams the rows of entities [from, to) into one COPY.
func copyShard(ctx context.Context, pool *pgxpool.Pool, t tableLoad, from, to int) error {
	var buf [][]any
	i := from
	src := pgx.CopyFromFunc(func() ([]any, error) {
		for len(buf) == 0 {
			if i >= to {
				return nil, nil
			}
			buf = t.rows(i)
			i++
		}
		row := buf[0]
		buf = buf[1:]
		return row, nil
	})
	if _, err := pool.CopyFrom(ctx, pgx.Identifier{t.table}, t.cols, src); err != nil {
		return fmt.Errorf("bulk load %s entities [%d,%d): %w", t.table, from, to, err)
	}
	return nil
}

// secondaryIndexes returns the definitions of every index on the tables that
// does not back a constraint.
func secondaryIndexes(ctx context.Context, pool *pgxpool.Pool, tables []string) (names, defs []string, err error) {
	rows, err := pool.Query(ctx, `SELECT i.indexname, i.indexdef FROM pg_indexes i
WHERE i.schemaname = 'public' AND i.tablename = ANY($1)
  AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conname = i.indexname) ORDER BY i.indexname`, tables)
	if err != nil {
		return nil, nil, fmt.Errorf("list secondary indexes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var n, d string
		if err := rows.Scan(&n, &d); err != nil {
			return nil, nil, fmt.Errorf("scan secondary index: %w", err)
		}
		names, defs = append(names, n), append(defs, d)
	}
	return names, defs, rows.Err()
}

// bulkLoad loads n entities into the given tables. Secondary indexes are
// dropped first and recreated from their own definitions afterwards, so the
// loaded database has exactly the indexes Setup created. This is a loading
// shortcut applied identically to every candidate; index build cost is not a
// reported metric.
func bulkLoad(ctx context.Context, pool *pgxpool.Pool, n int, loads []tableLoad) error {
	tables := make([]string, len(loads))
	for i, l := range loads {
		tables[i] = l.table
	}
	names, defs, err := secondaryIndexes(ctx, pool, tables)
	if err != nil {
		return err
	}
	for _, name := range names {
		if _, err := pool.Exec(ctx, "DROP INDEX "+pgx.Identifier{name}.Sanitize()); err != nil {
			return fmt.Errorf("drop index %s before load: %w", name, err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(loads)*loadShards)
	sem := make(chan struct{}, 2*loadShards)
	for _, l := range loads {
		for s := 0; s < loadShards; s++ {
			wg.Add(1)
			go func(l tableLoad, from, to int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				if err := copyShard(ctx, pool, l, from, to); err != nil {
					errs <- err
				}
			}(l, n*s/loadShards, n*(s+1)/loadShards)
		}
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return err
	}
	for i, def := range defs {
		if _, err := pool.Exec(ctx, def); err != nil {
			return fmt.Errorf("recreate index %s after load: %w", names[i], err)
		}
	}
	_, err = pool.Exec(ctx, "VACUUM (ANALYZE)")
	if err != nil {
		return fmt.Errorf("vacuum analyze after load: %w", err)
	}
	if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
		return fmt.Errorf("checkpoint after load: %w", err)
	}
	return nil
}

// loadedStamp is the created/updated/flushed stamp of bulk-loaded rows. A
// non-zero flushed_at makes them already-published rows, the steady state in
// which only recent writes are unflushed.
const loadedStamp = baseMillis

// contractLoads are the change_log and unique-key loads every
// contract-complete candidate shares.
func contractLoads(g Gen) []tableLoad {
	return []tableLoad{
		{table: tLog, cols: []string{"schema_id", "row_id", "flushed_at", "changed_at"}, rows: func(i int) [][]any {
			return [][]any{{SchemaID, pgUUID(g.ID(i)), loadedStamp, loadedStamp}}
		}},
		{table: tUnique, cols: []string{"ltbase_schema_id", "key_id", "key_value", "ltbase_row_id"}, rows: func(i int) [][]any {
			e := Entity{Attrs: map[string]AttrValue{}}
			for _, name := range []string{"tenant", "ext_key"} {
				e.Attrs[name], _ = g.Attr(i, g.P.ByName[name])
			}
			v, _ := uniqueKeyValue(e)
			return [][]any{{SchemaID, int16(1), v, pgUUID(g.ID(i))}}
		}},
	}
}

// mainLoad loads entity_main with the columns of bound attributes, plus the
// extra columns extra(e) supplies.
func mainLoad(g Gen, extraCols []string, extra func(Entity) []any) tableLoad {
	bound := g.P.BoundAttrs()
	cols := []string{"ltbase_schema_id", "ltbase_row_id", "ltbase_created_at", "ltbase_updated_at"}
	for _, a := range bound {
		cols = append(cols, a.Bound)
	}
	return tableLoad{table: tMain, cols: append(cols, extraCols...), rows: func(i int) [][]any {
		e := g.Entity(i)
		row := []any{SchemaID, pgUUID(e.ID), loadedStamp, loadedStamp}
		for _, a := range bound {
			v, ok := e.Attrs[a.Name]
			switch {
			case !ok:
				row = append(row, nil)
			case a.Kind == KUUID:
				row = append(row, pgUUID(v.Sc.S))
			default:
				row = append(row, colArg(v.Sc))
			}
		}
		if extra != nil {
			row = append(row, extra(e)...)
		}
		return [][]any{row}
	}}
}

// Load bulk-loads the hybrid or canonical EAV layout.
func (s *eavStore) Load(ctx context.Context, g Gen, n int) error {
	cols := []string{"schema_id", "row_id", "attr_id", "array_indices", "value_text", "value_numeric"}
	if s.canonical {
		cols = []string{"schema_id", "row_id", "attr_id", "array_indices", "value_text", "value_bigint", "value_double"}
	}
	eav := tableLoad{table: tEAV, cols: cols, rows: func(i int) [][]any {
		e := g.Entity(i)
		id := pgUUID(e.ID)
		rows := s.rowsOf(e, s.inEAV)
		out := make([][]any, len(rows))
		for k, r := range rows {
			out[k] = []any{SchemaID, id, r.Attr, r.Idx, r.Text}
			if s.canonical {
				out[k] = append(out[k], r.Big, r.Dbl)
			} else {
				out[k] = append(out[k], r.Num)
			}
		}
		return out
	}}
	return bulkLoad(ctx, s.pool, n, append(contractLoads(g), mainLoad(g, nil, nil), eav))
}
