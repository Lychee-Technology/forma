package internal

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma/internal/model"
)

// MaxRetainedPageRows bounds a page of retained-record work. A page is one
// transaction, and on Aurora DSQL a transaction changes at most 3,000 rows:
// a repaired row is its guard row, its main row, its change_log entry and
// its unique-key entries.
const MaxRetainedPageRows = 500

// RetainedPageRequest is one page of retained-record work on a schema: the
// rows after After in row-id order, Limit at most.
type RetainedPageRequest struct {
	SchemaID int16
	After    uuid.UUID
	Limit    int
	Targets  []RetainedTarget
	// Hold is sent first on the page's transaction and makes it commit only
	// under the ledger state the caller judged the targets against: a
	// promotion's freeze (schemaledger.Freeze.Hold) or the active generation
	// (schemaledger.HoldGeneration). A page that writes must have one.
	Hold func(ctx context.Context, tx pgx.Tx) error
}

// RetainedQuerier reads the rows a census judges: a pool, a connection or a
// transaction.
type RetainedQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (req RetainedPageRequest) validate() error {
	switch {
	case req.Limit < 1 || req.Limit > MaxRetainedPageRows:
		return fmt.Errorf("page limit %d is outside 1..%d", req.Limit, MaxRetainedPageRows)
	case len(req.Targets) == 0:
		return fmt.Errorf("a page needs at least one target attribute")
	}
	for _, target := range req.Targets {
		if target.Meta.ColumnBinding == nil {
			return fmt.Errorf("target %s is not bound to a main column", target.Name)
		}
	}
	return nil
}

// RetainedPage is what one page did. Rows is how many rows it read and Last
// the last of them: fewer rows than the limit means the schema is done.
type RetainedPage struct {
	Rows int
	Last uuid.UUID
	// Filled counts column values written from a record, Cleared column
	// values set NULL for want of one (a promotion only), Mirrored records
	// their column already held, Deleted records removed (a repair only).
	// Requeued counts the rows a promotion queued for the next flush because
	// a target it holds a record of was once retired (RetainedTarget.Republish).
	Filled, Cleared, Mirrored, Deleted, Requeued int
	Refused                                      []RetainedRefusal
	// Pending lists, in a census of a repair, each record a run would move
	// into its NULL column: validate-schema-consistency reports them by row.
	Pending []RetainedRefusal
}

// retainedPage runs one page: Hold, then the page's row ids, their write
// locks, and the rows as a whole-row read reads them, handed to body. The
// rows are read after their locks are held, so on PostgreSQL the page judges
// what the previous writer of each row committed; on Aurora DSQL a write the
// page did not see fails the page's commit. That is what keeps a record a
// concurrent Unset or update removed from being written back into the
// column.
func (r *DBPersistentRecordRepository) retainedPage(
	ctx context.Context, tables model.StorageTables, req RetainedPageRequest, rowIDs pageRowSelector,
	body func(tx pgx.Tx, records []*model.PersistentRecord) error,
) (int, uuid.UUID, error) {
	if err := validateTables(tables); err != nil {
		return 0, req.After, fmt.Errorf("validate tables for a retained-record page: %w", err)
	}
	if err := req.validate(); err != nil {
		return 0, req.After, err
	}
	if req.Hold == nil {
		return 0, req.After, fmt.Errorf("a page that writes must hold the ledger state it was planned under")
	}
	rows, last := 0, req.After
	err := r.inWriteTx(ctx, r.locks.writeTxOptions(true), func(tx pgx.Tx) error {
		if err := req.Hold(ctx, tx); err != nil {
			return fmt.Errorf("hold the ledger state of schema id %d: %w", req.SchemaID, err)
		}
		ids, err := rowIDs(ctx, tx, tables, req)
		if err != nil || len(ids) == 0 {
			return err
		}
		rows, last = len(ids), ids[len(ids)-1]
		keys := make([]model.PersistentRecordKey, len(ids))
		for i, id := range ids {
			keys[i] = model.PersistentRecordKey{SchemaID: req.SchemaID, RowID: id}
		}
		if err := r.locks.lockRows(ctx, tx, tables, keys); err != nil {
			return fmt.Errorf("lock %d rows of schema id %d: %w", len(keys), req.SchemaID, err)
		}
		records, err := readWholeRows(ctx, tx, tables, req.SchemaID, ids)
		if err != nil {
			return err
		}
		return body(tx, records)
	})
	if err != nil {
		return 0, req.After, err
	}
	return rows, last, nil
}

// censusPage is a page that judges and writes nothing: the same rows, read
// the same way, with no transaction, lock or hold. Writers may be running,
// so what it answers is a report, never a verdict a write relies on.
func censusPage(
	ctx context.Context, q RetainedQuerier, tables model.StorageTables, req RetainedPageRequest, rowIDs pageRowSelector,
	judge func(records []*model.PersistentRecord),
) (int, uuid.UUID, error) {
	if err := validateTables(tables); err != nil {
		return 0, req.After, fmt.Errorf("validate tables for a retained-record census: %w", err)
	}
	if err := req.validate(); err != nil {
		return 0, req.After, err
	}
	ids, err := rowIDs(ctx, q, tables, req)
	if err != nil || len(ids) == 0 {
		return 0, req.After, err
	}
	records, err := readWholeRows(ctx, q, tables, req.SchemaID, ids)
	if err != nil {
		return 0, req.After, err
	}
	judge(records)
	return len(ids), ids[len(ids)-1], nil
}

// pageRowSelector answers a page's row ids: the rows after req.After in
// row-id order, req.Limit at most.
type pageRowSelector func(ctx context.Context, q RetainedQuerier, tables model.StorageTables, req RetainedPageRequest) ([]uuid.UUID, error)

// everyRow selects every row of the schema: a promotion also judges the
// rows that hold no record, whose column must then be NULL. Soft-deleted
// rows are included: they keep their values.
func everyRow(ctx context.Context, q RetainedQuerier, tables model.StorageTables, req RetainedPageRequest) ([]uuid.UUID, error) {
	query := fmt.Sprintf(`SELECT ltbase_row_id FROM %s WHERE ltbase_schema_id = $1 AND ltbase_row_id > $2 ORDER BY ltbase_row_id LIMIT $3`,
		sanitizeIdentifier(tables.EntityMain))
	return collectRowIDs(ctx, q, req, query, req.SchemaID, req.After, req.Limit)
}

// recordHolders selects the rows that hold an eav_data record under a
// target: a repair has nothing to judge on any other row.
func recordHolders(ctx context.Context, q RetainedQuerier, tables model.StorageTables, req RetainedPageRequest) ([]uuid.UUID, error) {
	attrIDs := make([]int16, len(req.Targets))
	for i, target := range req.Targets {
		attrIDs[i] = target.Meta.AttributeID
	}
	query := fmt.Sprintf(`SELECT row_id FROM %s WHERE schema_id = $1 AND row_id > $2 AND attr_id = ANY($3) GROUP BY row_id ORDER BY row_id LIMIT $4`,
		sanitizeIdentifier(tables.EAVData))
	return collectRowIDs(ctx, q, req, query, req.SchemaID, req.After, attrIDs, req.Limit)
}

func collectRowIDs(ctx context.Context, q RetainedQuerier, req RetainedPageRequest, query string, args ...any) ([]uuid.UUID, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select the rows of schema id %d after %s: %w", req.SchemaID, req.After, err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("read the rows of schema id %d after %s: %w", req.SchemaID, req.After, err)
	}
	return ids, nil
}

// readWholeRows reads the rows of ids that exist, each as a whole-row read
// reads it, in row-id order. A row deleted before its lock was taken is
// simply absent.
func readWholeRows(ctx context.Context, q RetainedQuerier, tables model.StorageTables, schemaID int16, ids []uuid.UUID) ([]*model.PersistentRecord, error) {
	query := rowSelectWithAttributes(tables.EntityMain, tables.EAVData) + `
WHERE m.ltbase_schema_id = $1 AND m.ltbase_row_id = ANY($2)
ORDER BY m.ltbase_row_id`
	rows, err := q.Query(ctx, query, schemaID, ids)
	if err != nil {
		return nil, fmt.Errorf("read %d rows of schema id %d: %w", len(ids), schemaID, err)
	}
	defer rows.Close()
	records := make([]*model.PersistentRecord, 0, len(ids))
	for rows.Next() {
		record, err := scanRowWithAttributes(rows)
		if err != nil {
			return nil, fmt.Errorf("read rows of schema id %d: %w", schemaID, err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read rows of schema id %d: %w", schemaID, err)
	}
	return records, nil
}

// BackfillPromotionPage makes the main column of every target hold exactly
// what eav_data holds for it on one page of rows, before the targets'
// binding is recorded (judgePromotion). It changes no value any process
// reads: the targets are EAV-only in every running declaration, so a row's
// version and its change_log entry stay as they are, and its records stay in
// eav_data. Each row the page writes is read back in the same transaction
// and must then judge as mirrored, or the page fails and writes nothing.
//
// The exception is a row holding a value record of a target the ledger once
// recorded retired (RetainedTarget.Republish): a flush while it was retired
// published the row without the attribute, and no later write need have
// published it again. Its version advances and it is queued in change_log,
// so the dirty set hides that copy from the federated read until the next
// flush publishes the row with the value. A flush before the activation runs
// on the EAV-only declaration, or is stopped (#733, the CDC generation
// fence), and exports the attribute from eav_data; one after it exports the
// column, which holds the same value.
func (r *DBPersistentRecordRepository) BackfillPromotionPage(ctx context.Context, tables model.StorageTables, req RetainedPageRequest) (RetainedPage, error) {
	if republishes(req.Targets) && tables.ChangeLog == "" {
		return RetainedPage{}, fmt.Errorf("backfill a promotion page of schema id %d: change log table name is required: "+
			"a target was once retired, and the rows holding it are queued for the next flush", req.SchemaID)
	}
	var page RetainedPage
	rows, last, err := r.retainedPage(ctx, tables, req, everyRow, func(tx pgx.Tx, records []*model.PersistentRecord) error {
		page = RetainedPage{}
		var written []uuid.UUID
		now := r.nowMillis()
		for _, record := range records {
			change := page.judgePromotionRow(record, req.Targets)
			if change.empty() {
				continue
			}
			version, err := change.write(ctx, tx, tables.EntityMain, record, now)
			if err != nil {
				return err
			}
			if change.republish {
				if err := r.upsertChangeLog(ctx, tx, tables.ChangeLog, record.SchemaID, record.RowID, version, record.DeletedAt); err != nil {
					return fmt.Errorf("queue row %s for the next flush: %w", record.RowID, err)
				}
			}
			written = append(written, record.RowID)
		}
		return verifyMirrored(ctx, tx, tables, req, written)
	})
	if err != nil {
		return RetainedPage{}, fmt.Errorf("backfill a promotion page of schema id %d after row %s: %w", req.SchemaID, req.After, err)
	}
	page.Rows, page.Last = rows, last
	return page, nil
}

func republishes(targets []RetainedTarget) bool {
	for _, target := range targets {
		if target.Republish {
			return true
		}
	}
	return false
}

// PromotionCensusPage answers what BackfillPromotionPage would do to one
// page of rows, and writes nothing: apply-promotion --dry-run.
func PromotionCensusPage(ctx context.Context, q RetainedQuerier, tables model.StorageTables, req RetainedPageRequest) (RetainedPage, error) {
	var page RetainedPage
	rows, last, err := censusPage(ctx, q, tables, req, everyRow, func(records []*model.PersistentRecord) {
		for _, record := range records {
			page.judgePromotionRow(record, req.Targets)
		}
	})
	if err != nil {
		return RetainedPage{}, fmt.Errorf("judge a promotion page of schema id %d after row %s: %w", req.SchemaID, req.After, err)
	}
	page.Rows, page.Last = rows, last
	return page, nil
}

// judgePromotionRow judges every target on record, counts the verdicts and
// answers the column assignments they ask for.
func (p *RetainedPage) judgePromotionRow(record *model.PersistentRecord, targets []RetainedTarget) columnChange {
	change := columnChange{}
	for _, target := range targets {
		j := judgePromotion(record, target)
		p.count(record.RowID, target, j)
		change.note(target, j)
		if target.Republish && len(retainedOf(record, target)) > 0 {
			change.republish = true
		}
	}
	if change.republish {
		p.Requeued++
	}
	return change
}

func (p *RetainedPage) count(rowID uuid.UUID, target RetainedTarget, j retainedJudgement) {
	switch j.verdict {
	case retainedMirrored:
		p.Mirrored++
	case retainedFill:
		p.Filled++
	case retainedClear:
		p.Cleared++
	case retainedRefused, retainedConflict:
		p.Refused = append(p.Refused, RetainedRefusal{RowID: rowID, Target: target.Name, Reason: j.reason})
	}
}

// verifyMirrored reads the rows a promotion page wrote back and judges them
// again: each target must now be mirrored or absent.
func verifyMirrored(ctx context.Context, tx pgx.Tx, tables model.StorageTables, req RetainedPageRequest, written []uuid.UUID) error {
	if len(written) == 0 {
		return nil
	}
	records, err := readWholeRows(ctx, tx, tables, req.SchemaID, written)
	if err != nil {
		return fmt.Errorf("read back the rows the page wrote: %w", err)
	}
	if len(records) != len(written) {
		return fmt.Errorf("read back %d of the %d rows the page wrote", len(records), len(written))
	}
	for _, record := range records {
		for _, target := range req.Targets {
			if j := judgePromotion(record, target); j.verdict != retainedMirrored && j.verdict != retainedNone {
				return fmt.Errorf("row %s attribute %s: main column %s does not read back as the record's image after the write",
					record.RowID, target.Name, target.Meta.ColumnBinding.ColumnName)
			}
		}
	}
	return nil
}

// columnChange is the main-column assignments a page makes to one row, and
// whether it queues the row for the next flush.
type columnChange struct {
	columns   []string
	values    []any
	republish bool
}

func (c *columnChange) note(target RetainedTarget, j retainedJudgement) {
	switch j.verdict {
	case retainedFill:
		c.columns = append(c.columns, string(target.Meta.ColumnBinding.ColumnName))
		c.values = append(c.values, j.image)
	case retainedClear:
		c.columns = append(c.columns, string(target.Meta.ColumnBinding.ColumnName))
		c.values = append(c.values, nil)
	}
}

func (c *columnChange) empty() bool { return len(c.columns) == 0 && !c.republish }

// write assigns the columns and answers the row's version. The version
// stays, unless the row is republished: it then advances past the row's
// previous one to now at least, as an update's does.
func (c *columnChange) write(ctx context.Context, tx pgx.Tx, entityMain string, record *model.PersistentRecord, now int64) (int64, error) {
	assignments := make([]string, 0, len(c.columns)+1)
	for i, column := range c.columns {
		if !model.IsMainTableColumn(column) || model.IsSystemColumn(column) {
			return 0, fmt.Errorf("row %s: %q is not a writable entity_main column", record.RowID, column)
		}
		if slices.Index(c.columns, column) != i {
			return 0, fmt.Errorf("row %s: two targets name main column %s", record.RowID, column)
		}
		assignments = append(assignments, fmt.Sprintf("%s = $%d", column, i+1))
	}
	args := slices.Clone(c.values)
	if c.republish {
		args = append(args, now)
		assignments = append(assignments, fmt.Sprintf("ltbase_updated_at = GREATEST($%d, ltbase_updated_at + 1)", len(args)))
	}
	n := len(args)
	statement := fmt.Sprintf("UPDATE %s SET %s WHERE ltbase_schema_id = $%d AND ltbase_row_id = $%d RETURNING ltbase_updated_at",
		sanitizeIdentifier(entityMain), strings.Join(assignments, ", "), n+1, n+2)
	var version int64
	err := tx.QueryRow(ctx, statement, append(args, record.SchemaID, record.RowID)...).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("write main columns of row %s: the row is gone", record.RowID)
	}
	if err != nil {
		return 0, fmt.Errorf("write main columns %s of row %s: %w", strings.Join(c.columns, ", "), record.RowID, err)
	}
	return version, nil
}
