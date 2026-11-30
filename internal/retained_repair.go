package internal

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/transform"
)

// RetainedRepairRequest is one page of repair-retained's work on a schema
// whose targets are bound in its active generation.
type RetainedRepairRequest struct {
	RetainedPageRequest
	// DeleteMirrored deletes a record once its column holds its value. Such
	// a record is dead to every process on the active declaration, and is
	// what a process still on an EAV-only declaration of the attribute
	// reads, so it is deleted only when the operator says none is left.
	DeleteMirrored bool
	// DiscardAliased deletes a record under a system-column alias, which
	// has no column to move into: the value is lost, by the operator's
	// explicit choice.
	DiscardAliased bool
	// KeepColumn resolves a conflict (a record whose value differs from the
	// value its column holds, or that has no image to compare) for the
	// column: the record is deleted and its value is lost, by the operator's
	// explicit choice.
	KeepColumn bool
	// KeepRecord resolves a conflict for the record: its image is written
	// into the column as a repair writes a NULL column, so the row's version
	// advances and it is queued for the next flush. A record with no image
	// stays listed.
	KeepRecord bool
}

// RepairRetainedPage judges the retained records of one page of rows
// against bindings that are already active (judgeRepair):
//
//   - a record whose column is NULL is moved into it. The row is written as
//     an update writes it: its version advances, its unique-key entries are
//     brought in line with the value it now reads, and it is queued in
//     change_log, because the copy a flush published was exported from the
//     NULL column;
//   - a record its column already holds is counted, and deleted when asked;
//   - a record that conflicts with its column is resolved as the operator
//     asked (KeepColumn, KeepRecord), and otherwise left and reported;
//   - any other record is left and reported.
//
// Deleting a record changes nothing any process on the active declaration
// reads, so it leaves the row's version alone.
func (r *DBPersistentRecordRepository) RepairRetainedPage(ctx context.Context, tables model.StorageTables, req RetainedRepairRequest) (RetainedPage, error) {
	if req.KeepColumn && req.KeepRecord {
		return RetainedPage{}, fmt.Errorf("repair retained records of schema id %d: keep the column or keep the record, not both", req.SchemaID)
	}
	if tables.ChangeLog == "" {
		return RetainedPage{}, fmt.Errorf("repair retained records of schema id %d: change log table name is required: "+
			"a repaired row is queued for the next flush", req.SchemaID)
	}
	var page RetainedPage
	rows, last, err := r.retainedPage(ctx, tables, req.RetainedPageRequest, recordHolders, func(tx pgx.Tx, records []*model.PersistentRecord) error {
		page = RetainedPage{}
		for _, record := range records {
			plan, err := page.judgeRepairRow(record, req)
			if err != nil {
				return fmt.Errorf("judge row %s: %w", record.RowID, err)
			}
			if err := r.repairRow(ctx, tx, tables, record, plan); err != nil {
				return fmt.Errorf("repair row %s: %w", record.RowID, err)
			}
			page.Deleted += len(plan.dead)
		}
		return nil
	})
	if err != nil {
		return RetainedPage{}, fmt.Errorf("repair a page of schema id %d after row %s: %w", req.SchemaID, req.After, err)
	}
	page.Rows, page.Last = rows, last
	return page, nil
}

// RetainedCensusPage answers what RepairRetainedPage would do to one page
// of rows, and writes nothing. Each record a repair would move is listed in
// Pending and each it would leave in Refused: repair-retained --dry-run and
// validate-schema-consistency report from it.
func RetainedCensusPage(ctx context.Context, q RetainedQuerier, tables model.StorageTables, req RetainedRepairRequest) (RetainedPage, error) {
	var page RetainedPage
	var judgeErr error
	rows, last, err := censusPage(ctx, q, tables, req.RetainedPageRequest, recordHolders, func(records []*model.PersistentRecord) {
		for _, record := range records {
			plan, err := page.judgeRepairRow(record, req)
			if err != nil && judgeErr == nil {
				judgeErr = fmt.Errorf("judge row %s: %w", record.RowID, err)
			}
			page.Deleted += len(plan.dead)
			page.Pending = append(page.Pending, plan.pending...)
		}
	})
	if err == nil {
		err = judgeErr
	}
	if err != nil {
		return RetainedPage{}, fmt.Errorf("judge the retained records of schema id %d after row %s: %w", req.SchemaID, req.After, err)
	}
	page.Rows, page.Last = rows, last
	return page, nil
}

// repairPlan is what a repair does to one row.
type repairPlan struct {
	// adopted is the row with the columns the repair fills, nil when it
	// fills none.
	adopted *model.PersistentRecord
	// dead is the attributes whose records the repair deletes.
	dead []int16
	// pending names each record the repair moves.
	pending []RetainedRefusal
}

// judgeRepairRow judges every target on record, counts the verdicts and
// answers what carrying them out takes.
func (p *RetainedPage) judgeRepairRow(record *model.PersistentRecord, req RetainedRepairRequest) (repairPlan, error) {
	var plan repairPlan
	for _, target := range req.Targets {
		j := retiredHoldsNoMove(resolveConflict(judgeRepair(record, target), req), target)
		binding := target.Meta.ColumnBinding
		switch {
		case j.verdict == retainedRefused && model.IsSystemColumn(string(binding.ColumnName)) && req.DiscardAliased,
			j.verdict == retainedConflict && req.KeepColumn:
			plan.dead = append(plan.dead, target.Meta.AttributeID)
			continue
		case j.verdict == retainedFill:
			if plan.adopted == nil {
				plan.adopted = &model.PersistentRecord{
					SchemaID: record.SchemaID, RowID: record.RowID, CreatedAt: record.CreatedAt, DeletedAt: record.DeletedAt,
					OtherAttributes: record.OtherAttributes,
				}
			}
			if err := setColumn(plan.adopted, binding, j.image); err != nil {
				return repairPlan{}, err
			}
			column, holds := transform.ColumnValue(record, binding)
			reason := fmt.Sprintf("main column %s is NULL and the record holds %v", binding.ColumnName, j.image)
			if holds {
				reason = fmt.Sprintf("main column %s holds %v and the record holds %v, kept by --keep-record", binding.ColumnName, column, j.image)
			}
			plan.pending = append(plan.pending, RetainedRefusal{RowID: record.RowID, Target: target.Name, Reason: reason})
			if req.DeleteMirrored {
				plan.dead = append(plan.dead, target.Meta.AttributeID)
			}
		case j.verdict == retainedMirrored && req.DeleteMirrored:
			plan.dead = append(plan.dead, target.Meta.AttributeID)
		}
		p.count(record.RowID, target, j)
	}
	return plan, nil
}

// resolveConflict turns a conflict the operator resolved for the record
// into the write of its image. A conflict resolved for the column stays a
// conflict here; judgeRepairRow deletes its record.
func resolveConflict(j retainedJudgement, req RetainedRepairRequest) retainedJudgement {
	if j.verdict == retainedConflict && req.KeepRecord && j.image != nil {
		return retainedJudgement{verdict: retainedFill, image: j.image}
	}
	return j
}

// retiredHoldsNoMove leaves, and lists, a record a repair would move into
// the column of a retired attribute (RetainedTarget.Retired). Its value
// reaches a published copy only through a flush that exports the
// attribute, which no flush does while it is retired; once it is declared
// again the row is refused until a repair moves the record, queues it and a
// flush on that declaration publishes it.
func retiredHoldsNoMove(j retainedJudgement, target RetainedTarget) retainedJudgement {
	if !target.Retired || j.verdict != retainedFill {
		return j
	}
	return refuseRetained("%s is retired, so no flush exports it: a value moved into main column %s now would reach no published "+
		"copy, and declaring the attribute again republishes nothing. Declare it again with apply-schema, then run repair-retained",
		target.Name, target.Meta.ColumnBinding.ColumnName)
}

// repairRow carries plan out on record's row.
func (r *DBPersistentRecordRepository) repairRow(ctx context.Context, tx pgx.Tx, tables model.StorageTables, record *model.PersistentRecord, plan repairPlan) error {
	if plan.adopted != nil {
		if err := r.adoptColumns(ctx, tx, tables, plan.adopted, record); err != nil {
			return err
		}
	}
	return deleteRecordsOf(ctx, tx, tables.EAVData, record, plan.dead)
}

// adoptColumns stores adopted, the row with the columns a repair fills, as
// an update of the row stores it: unique keys reserved before the write,
// the version advanced past the row's previous one, and the row queued for
// the next flush at that version.
func (r *DBPersistentRecordRepository) adoptColumns(ctx context.Context, tx pgx.Tx, tables model.StorageTables, adopted, stored *model.PersistentRecord) error {
	claim, err := r.prepareUpdate(ctx, tx, tables, adopted, stored)
	if err != nil {
		return fmt.Errorf("prepare the row: %w", err)
	}
	if _, err := r.reserveUniqueKeys(ctx, tx, tables, claim); err != nil {
		return fmt.Errorf("reserve the unique keys the moved value takes: %w", err)
	}
	if err := r.updateMainRow(ctx, tx, tables.EntityMain, adopted); err != nil {
		return fmt.Errorf("write the main row: %w", err)
	}
	if err := r.applyUniqueKeys(ctx, tx, tables, claim); err != nil {
		return fmt.Errorf("write the unique keys: %w", err)
	}
	if err := r.upsertChangeLog(ctx, tx, tables.ChangeLog, adopted.SchemaID, adopted.RowID, adopted.UpdatedAt, adopted.DeletedAt); err != nil {
		return fmt.Errorf("queue the row for the next flush: %w", err)
	}
	return nil
}

// deleteRecordsOf deletes the row's eav_data records under attrIDs.
func deleteRecordsOf(ctx context.Context, tx pgx.Tx, eavTable string, record *model.PersistentRecord, attrIDs []int16) error {
	if len(attrIDs) == 0 {
		return nil
	}
	statement := fmt.Sprintf("DELETE FROM %s WHERE schema_id = $1 AND row_id = $2 AND attr_id = ANY($3)", sanitizeIdentifier(eavTable))
	if _, err := tx.Exec(ctx, statement, record.SchemaID, record.RowID, attrIDs); err != nil {
		return fmt.Errorf("delete the retained records of attributes %v: %w", attrIDs, err)
	}
	return nil
}
