package eavpromote

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotionstate"
)

// Options configures a run.
type Options struct {
	// Batch is the rows one page judges and writes, 1 to MaxBatchSize.
	Batch int
	// DryRun judges every row and writes nothing.
	DryRun bool
	// Adopt, for a cleanup, writes the record's image into a NULL column
	// before it deletes the record, instead of listing the row. It is for a
	// promotion recorded before #742, whose rows read the record while the
	// column was NULL (docs/schema-evolution.md, "Upgrading past a
	// promotion").
	Adopt bool
	// Engine selects the row lock a page takes: the one every writer of
	// the database takes (BuildLockStatement).
	Engine forma.DatabaseEngine
	// Now is the clock a page's version advance reads, time.Now when nil.
	Now func() time.Time
	// Freeze is the write fence a backfill that writes runs under, which
	// it refuses to run without. Every page holds it in its own
	// transaction before it takes a row lock (promotionstate.Hold), so a
	// page commits only while that very freeze is in force: once an
	// activation or a release lowers it, or a freeze after a release
	// replaces it, the pass stops before its next page writes (R4-F1).
	Freeze Freeze
}

// Freeze names the write fence a backfill runs under.
type Freeze struct {
	// Registry is the schema registry table the promotion state is named
	// after (promotionstate.Table).
	Registry string
	// Seq is the FreezeSeq promotionstate.Freeze answered.
	Seq int64
}

func (o Options) nowMillis() int64 {
	if o.Now == nil {
		return time.Now().UnixMilli()
	}
	return o.Now().UnixMilli()
}

func (o Options) batch() (int, error) {
	if o.Batch == 0 {
		return BatchSize, nil
	}
	if o.Batch < 1 || o.Batch > MaxBatchSize {
		return 0, fmt.Errorf("batch size %d is outside 1 to %d (a row is four changes under Aurora DSQL's 3,000-row transaction limit)", o.Batch, MaxBatchSize)
	}
	return o.Batch, nil
}

// Backfill makes the target's column mirror its eav_data records on every
// row of the schema: a Missing or Differs row gets the record's image, a
// Stray row's column is cleared, and an Unconvertible row is left as it is
// and listed. It deletes no record. The report counts each row as judged
// before its page wrote; a dry run writes nothing, so its report is the one
// Verify answers.
func Backfill(ctx context.Context, db DB, tables Tables, t Target, opts Options) (Report, error) {
	return run(ctx, db, tables, t, opts, false)
}

// Cleanup deletes each eav_data record of the target the column holds
// (Mirrored), and lists every other: Missing (unless opts.Adopt writes its
// image first), Differs and Unconvertible. Run it on an attribute the active
// generation binds, once no process of a release on the EAV-only
// declaration runs.
func Cleanup(ctx context.Context, db DB, tables Tables, t Target, opts Options) (Report, error) {
	return run(ctx, db, tables, t, opts, true)
}

// Verify judges every row Backfill would, writing nothing, on q, which may
// be the transaction an apply records its generation in.
func Verify(ctx context.Context, q Querier, tables Tables, t Target) (Report, error) {
	return judgeAll(ctx, q, tables, t, false)
}

// Retained judges every row with a record of the target as Cleanup would,
// writing nothing: the diagnosis validate-schema-consistency reports.
func Retained(ctx context.Context, q Querier, tables Tables, t Target) (Report, error) {
	return judgeAll(ctx, q, tables, t, true)
}

func judgeAll(ctx context.Context, q Querier, tables Tables, t Target, cleanup bool) (Report, error) {
	report := newReport(t, cleanup, false)
	err := walk(ctx, q, tables, t, BatchSize, cleanup, func(ids []uuid.UUID) error {
		rows, err := readRows(ctx, q, tables, t, ids)
		if err != nil {
			return err
		}
		for _, r := range rows {
			report.judged(Judge(t, r))
		}
		return nil
	})
	return report, err
}

func run(ctx context.Context, db DB, tables Tables, t Target, opts Options, cleanup bool) (Report, error) {
	batch, err := opts.batch()
	if err != nil {
		return Report{}, err
	}
	if !opts.DryRun && tables.ChangeLog == "" {
		return Report{}, fmt.Errorf("%s: the change log table is required: every row a run writes is queued for the next flush", t)
	}
	if opts.DryRun && !cleanup {
		return Verify(ctx, db, tables, t)
	}
	if !cleanup && (opts.Freeze.Registry == "" || opts.Freeze.Seq == 0) {
		return Report{}, fmt.Errorf("%s: a backfill writes only under the schema's write fence, and none was given: "+
			"freeze the schema first (promotionstate.Freeze)", t)
	}
	report := newReport(t, cleanup, opts.Adopt)
	err = walk(ctx, db, tables, t, batch, cleanup, func(ids []uuid.UUID) error {
		if opts.DryRun {
			rows, err := readRows(ctx, db, tables, t, ids)
			if err != nil {
				return err
			}
			for _, r := range rows {
				report.judged(Judge(t, r))
			}
			return nil
		}
		return writePage(ctx, db, tables, t, ids, opts, &report)
	})
	return report, err
}

// walk pages through the candidates in row-id order, batch at a time.
func walk(ctx context.Context, q Querier, tables Tables, t Target, batch int, recordsOnly bool, page func([]uuid.UUID) error) error {
	if err := tables.validate(); err != nil {
		return err
	}
	var after *uuid.UUID
	for {
		query, args, err := BuildCandidatesQuery(tables, t, recordsOnly, batch, after)
		if err != nil {
			return err
		}
		rows, err := q.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("read the rows of %s: %w", t, err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return fmt.Errorf("read the rows of %s: %w", t, err)
		}
		if len(ids) == 0 {
			return nil
		}
		if err := page(ids); err != nil {
			return err
		}
		if len(ids) < batch {
			return nil
		}
		after = &ids[len(ids)-1]
	}
}

// writePage judges and writes one page in its own transaction: a
// backfill's page first holds the freeze its pass runs under
// (promotionstate.Hold), then it takes the rows' write locks, reads them,
// and writes what the page's verdicts call for, queuing each row it changes
// for the next flush.
func writePage(ctx context.Context, db DB, tables Tables, t Target, ids []uuid.UUID, opts Options, report *Report) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin a page of %s: %w", t, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if !report.cleanup {
		if err := promotionstate.Hold(ctx, tx, opts.Freeze.Registry, t.SchemaID, opts.Freeze.Seq); err != nil {
			return fmt.Errorf("a page of %s: %w", t, err)
		}
	}
	lock, args := BuildLockStatement(tables, t, opts.Engine, ids)
	if _, err := tx.Exec(ctx, lock, args...); err != nil {
		return fmt.Errorf("lock a page of %s: %w", t, err)
	}
	rows, err := readRows(ctx, tx, tables, t, ids)
	if err != nil {
		return err
	}
	var w pageWrites
	for _, r := range rows {
		v := Judge(t, r)
		report.judged(v)
		w.add(v, report.cleanup, opts.Adopt, t.Republish)
	}
	if err := w.apply(ctx, tx, tables, t, opts.nowMillis()); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit a page of %s: %w", t, err)
	}
	report.wrote(w)
	return nil
}

// pageWrites is what one page writes.
type pageWrites struct {
	setIDs    []uuid.UUID
	setImages []any
	set       map[Kind]int64
	clearIDs  []uuid.UUID
	touchIDs  []uuid.UUID
	deleteIDs []uuid.UUID
}

// add records what verdict v calls for. A backfill writes the image of a
// Missing or Differs row and clears a Stray one. A cleanup deletes the
// record of a Mirrored row, and with adopt writes a Missing row's image
// and deletes its record too; it never writes a Differs row, whose column
// is the attribute's value. A backfill of a Republish target also queues a
// Mirrored row that holds a record, whose published copy lacks the value.
func (w *pageWrites) add(v Verdict, cleanup, adopt, republish bool) {
	if w.set == nil {
		w.set = make(map[Kind]int64)
	}
	switch {
	case !cleanup && (v.Kind == Missing || v.Kind == Differs):
		w.setIDs, w.setImages = append(w.setIDs, v.Row.RowID), append(w.setImages, v.Image)
		w.set[v.Kind]++
	case !cleanup && v.Kind == Stray:
		w.clearIDs = append(w.clearIDs, v.Row.RowID)
	case !cleanup && republish && v.Kind == Mirrored && len(v.Row.Records) > 0:
		w.touchIDs = append(w.touchIDs, v.Row.RowID)
	case cleanup && v.Kind == Mirrored && len(v.Row.Records) > 0:
		w.deleteIDs = append(w.deleteIDs, v.Row.RowID)
	case cleanup && adopt && v.Kind == Missing:
		w.setIDs, w.setImages = append(w.setIDs, v.Row.RowID), append(w.setImages, v.Image)
		w.set[v.Kind]++
		w.deleteIDs = append(w.deleteIDs, v.Row.RowID)
	}
}

func (w pageWrites) apply(ctx context.Context, tx execer, tables Tables, t Target, nowMillis int64) error {
	var stamps stampSet
	if len(w.setIDs) > 0 {
		images, err := imagesOf(t, w.setImages)
		if err != nil {
			return err
		}
		query, args, err := BuildSetStatement(tables, t, w.setIDs, images, nowMillis)
		if err != nil {
			return err
		}
		if err := stamps.collect(ctx, tx, query, args); err != nil {
			return fmt.Errorf("write %d image(s) of %s: %w", len(w.setIDs), t, err)
		}
	}
	if len(w.clearIDs) > 0 {
		query, args, err := BuildClearStatement(tables, t, w.clearIDs, nowMillis)
		if err != nil {
			return err
		}
		if err := stamps.collect(ctx, tx, query, args); err != nil {
			return fmt.Errorf("clear %d stray value(s) of %s: %w", len(w.clearIDs), t, err)
		}
	}
	if len(w.touchIDs) > 0 {
		query, args := BuildTouchStatement(tables, t, w.touchIDs, nowMillis)
		if err := stamps.collect(ctx, tx, query, args); err != nil {
			return fmt.Errorf("queue %d mirrored row(s) of %s for republishing: %w", len(w.touchIDs), t, err)
		}
	}
	if len(stamps.ids) > 0 {
		query, args := BuildStampStatement(tables, t, stamps.ids, stamps.versions, stamps.deletedAt)
		if _, err := tx.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("queue %d row(s) of %s for the next flush: %w", len(stamps.ids), t, err)
		}
	}
	if len(w.deleteIDs) > 0 {
		query, args := BuildDeleteStatement(tables, t, w.deleteIDs)
		if _, err := tx.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("delete %d record(s) of %s: %w", len(w.deleteIDs), t, err)
		}
	}
	return nil
}

// stampSet is the version each written row's write returned.
type stampSet struct {
	ids       []uuid.UUID
	versions  []int64
	deletedAt []*int64
}

// collect runs a column write and keeps the version it returned per row.
func (s *stampSet) collect(ctx context.Context, tx execer, query string, args []any) error {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var version int64
		var deletedAt *int64
		if err := rows.Scan(&id, &version, &deletedAt); err != nil {
			return err
		}
		s.ids, s.versions, s.deletedAt = append(s.ids, id), append(s.versions, version), append(s.deletedAt, deletedAt)
	}
	return rows.Err()
}

// imagesOf answers images as a slice of the column's Go type, the array
// BuildSetStatement casts.
func imagesOf(t Target, images []any) (any, error) {
	switch t.Meta.ColumnBinding.ColumnType() {
	case forma.MainColumnTypeSmallint:
		return typedImages[int16](t, images)
	case forma.MainColumnTypeInteger:
		return typedImages[int32](t, images)
	case forma.MainColumnTypeBigint:
		return typedImages[int64](t, images)
	case forma.MainColumnTypeDouble:
		return typedImages[float64](t, images)
	case forma.MainColumnTypeUUID:
		return typedImages[uuid.UUID](t, images)
	}
	return typedImages[string](t, images)
}

func typedImages[T any](t Target, images []any) ([]T, error) {
	out := make([]T, len(images))
	for i, image := range images {
		v, ok := image.(T)
		if !ok {
			return nil, fmt.Errorf("%s: image %v is a %T, not the column's %T", t, image, image, v)
		}
		out[i] = v
	}
	return out, nil
}

// readRows reads the listed rows (BuildRowsQuery), grouped by row.
func readRows(ctx context.Context, q Querier, tables Tables, t Target, ids []uuid.UUID) ([]Row, error) {
	query, args, err := BuildRowsQuery(tables, t, ids)
	if err != nil {
		return nil, err
	}
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read the rows of %s: %w", t, err)
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		var id uuid.UUID
		column, value := columnDest(t)
		var indices, text, numeric *string
		if err := rows.Scan(&id, column, &indices, &text, &numeric); err != nil {
			return nil, fmt.Errorf("read the rows of %s: %w", t, err)
		}
		if len(out) == 0 || out[len(out)-1].RowID != id {
			out = append(out, Row{RowID: id, Column: value()})
		}
		if indices == nil {
			continue
		}
		record, err := recordOf(t, id, *indices, text, numeric)
		if err != nil {
			return nil, err
		}
		last := &out[len(out)-1]
		last.Records = append(last.Records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the rows of %s: %w", t, err)
	}
	return out, nil
}

// columnDest answers a scan destination of the column's type and the image
// it scanned, nil for NULL.
func columnDest(t Target) (any, func() any) {
	switch t.Meta.ColumnBinding.ColumnType() {
	case forma.MainColumnTypeSmallint:
		return nullable[int16]()
	case forma.MainColumnTypeInteger:
		return nullable[int32]()
	case forma.MainColumnTypeBigint:
		return nullable[int64]()
	case forma.MainColumnTypeDouble:
		return nullable[float64]()
	case forma.MainColumnTypeUUID:
		return nullable[uuid.UUID]()
	}
	return nullable[string]()
}

func nullable[T any]() (any, func() any) {
	var p *T
	return &p, func() any {
		if p == nil {
			return nil
		}
		return *p
	}
}

// recordOf rebuilds an eav_data record as the whole-row read does: through
// model.ParseEAVAttribute, with value_numeric's exact token.
func recordOf(t Target, rowID uuid.UUID, indices string, text, numeric *string) (model.EAVRecord, error) {
	obj := map[string]any{
		"schema_id":     float64(t.SchemaID),
		"attr_id":       float64(t.Meta.AttributeID),
		"row_id":        rowID.String(),
		"array_indices": indices,
	}
	if text != nil {
		obj["value_text"] = *text
	}
	if numeric != nil {
		obj["value_numeric"] = numericToken(*numeric)
	}
	record, err := model.ParseEAVAttribute(obj)
	if err != nil {
		return model.EAVRecord{}, fmt.Errorf("read the record of %s on row %s: %w", t, rowID, err)
	}
	return record, nil
}

// numericToken answers a NUMERIC's text as the JSON aggregation of the
// whole-row read renders it: a number token, or the string of a
// non-finite value.
func numericToken(text string) any {
	switch text {
	case "NaN", "Infinity", "-Infinity":
		return text
	}
	return json.Number(text)
}
