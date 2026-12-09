package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/duckdb/duckdb-go/v2"
)

// parquetSink is the columnar writer every candidate's export feeds: a
// DuckDB appender with one typed column per scalar attribute, then a Parquet
// COPY. Lists are written as JSON text and arrays of objects are left out,
// which Forma's CDC export also skips. The sink is identical for every
// candidate, so differences in export time come from the PostgreSQL read.
type parquetSink struct {
	db    *sql.DB
	conn  driver.Conn
	app   *duckdb.Appender
	attrs []*AttrSpec
	dir   string
	rows  int64
}

func newParquetSink(ctx context.Context, p *Profile) (*parquetSink, error) {
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return nil, fmt.Errorf("open DuckDB: %w", err)
	}
	s := &parquetSink{db: sql.OpenDB(connector)}
	cols := []string{"row_id VARCHAR"}
	for i := range p.Attrs {
		a := &p.Attrs[i]
		if a.Shape == ObjList {
			continue
		}
		typ := map[Kind]string{KText: "VARCHAR", KUUID: "VARCHAR", KInt: "BIGINT", KTime: "BIGINT", KNum: "DOUBLE", KBool: "BOOLEAN"}[a.Kind]
		if a.Shape == List {
			typ = "VARCHAR"
		}
		cols = append(cols, fmt.Sprintf("%q %s", a.Name, typ))
		s.attrs = append(s.attrs, a)
	}
	if _, err := s.db.ExecContext(ctx, "CREATE TABLE export ("+strings.Join(cols, ", ")+")"); err != nil {
		return nil, fmt.Errorf("create DuckDB export table: %w", err)
	}
	if s.conn, err = connector.Connect(ctx); err != nil {
		return nil, fmt.Errorf("connect DuckDB appender: %w", err)
	}
	if s.app, err = duckdb.NewAppender(s.conn, "", "main", "export"); err != nil {
		return nil, fmt.Errorf("open DuckDB appender: %w", err)
	}
	if s.dir, err = os.MkdirTemp("", "storage-models-export-"); err != nil {
		return nil, fmt.Errorf("create export directory: %w", err)
	}
	return s, nil
}

func (s *parquetSink) add(e Entity) error {
	row := make([]driver.Value, 0, len(s.attrs)+1)
	row = append(row, e.ID)
	for _, a := range s.attrs {
		v, ok := e.Attrs[a.Name]
		switch {
		case !ok:
			row = append(row, nil)
		case a.Shape == List:
			list := make([]any, len(v.List))
			for i, el := range v.List {
				list[i] = jsonScalar(el)
			}
			raw, _ := json.Marshal(list)
			row = append(row, string(raw))
		default:
			row = append(row, jsonScalar(v.Sc))
		}
	}
	s.rows++
	if err := s.app.AppendRow(row...); err != nil {
		return fmt.Errorf("append export row %s: %w", e.ID, err)
	}
	return nil
}

// finish writes the Parquet file and returns its size in bytes.
func (s *parquetSink) finish(ctx context.Context) (int64, error) {
	defer func() {
		_ = s.conn.Close()
		_ = s.db.Close()
		_ = os.RemoveAll(s.dir)
	}()
	if err := s.app.Close(); err != nil {
		return 0, fmt.Errorf("flush DuckDB appender: %w", err)
	}
	path := filepath.Join(s.dir, "export.parquet")
	if _, err := s.db.ExecContext(ctx, "COPY export TO '"+path+"' (FORMAT PARQUET)"); err != nil {
		return 0, fmt.Errorf("write Parquet file: %w", err)
	}
	st, err := os.Stat(path)
	if err != nil {
		return 0, fmt.Errorf("stat Parquet file: %w", err)
	}
	return st.Size(), nil
}
