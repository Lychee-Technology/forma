// Package eavpromote moves an EAV-to-bound promotion's values into the main
// column, and removes them from eav_data once the column is authoritative
// (#742).
//
// An EAV-to-bound promotion binds an EAV-only attribute to a main column
// under the same type. The values written before it sit in eav_data, and
// once the binding is active every route reads the column alone: the
// whole-row read and the update's merge base (transform.unboundRecords),
// the PostgreSQL route's filters and sort keys, the unique-key path and the
// CDC export. A promotion therefore converts its data before it activates,
// or the attribute reads NULL on every row written before it.
//
// The procedure, per schema:
//
//  1. Freeze (promotionstate). backfill-promotion raises the schema's write
//     fence and waits until every write that began before it has ended:
//     from then on every write of the schema is refused, so no writer, on
//     either declaration, changes a row between the backfill and the
//     activation.
//  2. Backfill. For each attribute the declaration binds and the active
//     generation records EAV-only (Pending), make the column mirror the
//     attribute's eav_data record on every row of the schema: write the
//     record's image where the column differs (NULL or not), and clear the
//     column where the row has no record. Until activation no attribute is
//     bound to the column (apply-schema never hands a column from one
//     attribute to another, #741), so the record is the value and whatever
//     the column held belongs to nobody; once the binding activates, every
//     value in the column reads as the attribute. The eav_data records stay,
//     so a process still on the old declaration keeps reading them. Each
//     page writes only while the freeze its pass started under is in force
//     (Options.Freeze): a pass still running when the fence is lowered
//     stops, so it never judges against a column a writer has since owned.
//  3. apply-schema records the binding only when the schema is frozen and
//     drained, a backfill pass completed under that freeze, and Verify finds
//     every row mirrored, in the transaction that records the generation,
//     and in that transaction lowers the fence and raises the writer floor
//     to the new generation, provided the freeze is still in force: a
//     process that loaded an earlier one refuses to write from then on. A
//     record the promotion cannot move losslessly
//     (transform.PromotionImage), or more than one record on a row, holds
//     the apply back until it is repaired.
//  4. Cleanup, once no process of the old declaration runs. For each
//     attribute the active generation binds, retired ones it can declare
//     again included (Bound), delete each eav_data record the column holds,
//     and list each one it does not. A cleanup that keeps none marks the
//     active generation verified, which the generation gate requires of a
//     generation that binds an attribute (#742).
//
// Every row a run writes is queued for the next flush (BuildStampStatement):
// its version advances and change_log gets an entry, so the published
// parquet copy is replaced by one exported from the column.
package eavpromote

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/sqlutil"
)

// BatchSize bounds the rows one transaction judges and writes, under Aurora
// DSQL's 3,000-row transaction limit (#692): a row's guard row, its column
// update (which advances its version), its change_log entry and its
// record's delete are four row changes, and a backfill page also writes the
// schema's promotion state row (promotionstate.Hold).
const BatchSize = 500

// MaxBatchSize is the largest batch a run accepts: four row changes per row,
// and the state row, stay under DSQL's 3,000.
const MaxBatchSize = 749

// Tables names the tables a promotion reads and writes. ChangeLog is needed
// only by a run that writes.
type Tables struct {
	EntityMain string
	EAV        string
	ChangeLog  string
}

func (t Tables) validate() error {
	if t.EntityMain == "" || t.EAV == "" {
		return fmt.Errorf("the entity main table and the EAV table are both required, got %q and %q", t.EntityMain, t.EAV)
	}
	return nil
}

// Querier reads.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// DB reads, and begins the transactions a run writes in.
type DB interface {
	Querier
	Begin(ctx context.Context) (pgx.Tx, error)
}

// execer is the transaction a page writes in.
type execer interface {
	Querier
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Target is one attribute whose eav_data records are judged against its
// bound column.
type Target struct {
	SchemaName string
	SchemaID   int16
	// Meta is the attribute as the binding declares it: id, name, type and
	// column binding.
	Meta forma.AttributeMetadata
	// Republish marks a promotion of an attribute the active generation
	// records retired. A retired attribute is not exported, so the
	// published copy of every row that holds a record of it lacks the
	// value, even where the column already mirrors it. Every backfill pass
	// therefore queues each such row for the next flush, mirrored or not,
	// and the promotion's write fence keeps those entries dirty until the
	// binding is active (cdcv2.Config.Fence), so the flush that consumes
	// them exports the column (R2-F3).
	Republish bool
}

// String names the target as every report and refusal does.
func (t Target) String() string {
	return fmt.Sprintf("schema %s (id %d) attribute %s (id %d) column %s", t.SchemaName, t.SchemaID,
		t.Meta.AttributeName, t.Meta.AttributeID, t.Meta.ColumnBinding.ColumnName)
}

// column answers the target's column as an identifier, refusing one that is
// not a value column of entity_main: the name comes from a declaration or
// the ledger and is spliced into SQL.
func (t Target) column() (string, error) {
	b := t.Meta.ColumnBinding
	if b == nil || !model.IsMainTableColumn(string(b.ColumnName)) || model.IsSystemColumn(string(b.ColumnName)) {
		return "", fmt.Errorf("%s attribute %s (id %d): %v is not a value column of entity_main",
			t.SchemaName, t.Meta.AttributeName, t.Meta.AttributeID, b)
	}
	return sqlutil.SanitizeIdentifier(string(b.ColumnName)), nil
}

// sqlType is the type an array of the column's images is cast to.
func (t Target) sqlType() string {
	switch t.Meta.ColumnBinding.ColumnType() {
	case forma.MainColumnTypeSmallint:
		return "smallint"
	case forma.MainColumnTypeInteger:
		return "integer"
	case forma.MainColumnTypeBigint:
		return "bigint"
	case forma.MainColumnTypeDouble:
		return "double precision"
	case forma.MainColumnTypeUUID:
		return "uuid"
	}
	return "text"
}

// promotable reports an entry a promotion can move into a column: a scalar
// bound to a column that holds attribute values, not a system column alias.
func promotable(e schemaledger.Entry) bool {
	return e.Column != "" && e.ValueType != forma.ValueTypeList &&
		model.IsMainTableColumn(string(e.Column)) && !model.IsSystemColumn(string(e.Column))
}

func targetOf(schemaName string, schemaID int16, e schemaledger.Entry) Target {
	return Target{SchemaName: schemaName, SchemaID: schemaID, Meta: forma.AttributeMetadata{
		AttributeName: e.Name,
		AttributeID:   e.AttrID,
		ValueType:     e.ValueType,
		ColumnBinding: &forma.MainColumnBinding{ColumnName: e.Column, Encoding: e.Encoding},
	}}
}

// Pending answers the promotions plan would activate: each attribute the
// active generation the plan was judged against records EAV-only, retired
// or not, and the plan records bound to a value column under the same type,
// in attribute-id order. A retired attribute's eav_data rows are preserved
// (#294), so declaring it again bound promotes them too.
func Pending(plan schemaledger.Plan, active schemaledger.Generation) []Target {
	recorded := make(map[int16]schemaledger.Entry, len(active.Entries))
	for _, e := range active.Entries {
		recorded[e.AttrID] = e
	}
	var targets []Target
	for _, next := range plan.Entries {
		old, ok := recorded[next.AttrID]
		if !ok || old.Column != "" || next.Retired || !promotable(next) {
			continue
		}
		if old.ValueType != next.ValueType || old.Name != next.Name {
			continue
		}
		t := targetOf(plan.SchemaName, plan.SchemaID, next)
		t.Republish = old.Retired
		targets = append(targets, t)
	}
	return targets
}

// PassKey names the promotions a backfill pass covered, for the record it
// completes under (promotionstate.MarkBackfilled), and the ones an
// activation would activate, for the check that a pass covered exactly
// them (promotionstate.Armed): both derive it from Pending, so the keys
// match only when the pass judged, wrote and queued every row of each
// promotion the apply activates, under the binding and type it activates,
// and of no other (R3-F2). A retired attribute's promotion is marked: its
// pass queues every row holding a record, mirrored or not (Republish).
// Targets are named in attribute-id order, whatever order they come in.
func PassKey(targets []Target) string {
	sorted := slices.Clone(targets)
	slices.SortFunc(sorted, func(a, b Target) int {
		return cmp.Or(cmp.Compare(a.SchemaID, b.SchemaID), cmp.Compare(a.Meta.AttributeID, b.Meta.AttributeID))
	})
	parts := make([]string, len(sorted))
	for i, t := range sorted {
		var column, encoding string
		if b := t.Meta.ColumnBinding; b != nil {
			column, encoding = string(b.ColumnName), string(b.Encoding)
		}
		parts[i] = fmt.Sprintf("%d:%q:%s:%s:%s", t.Meta.AttributeID, t.Meta.AttributeName, t.Meta.ValueType, column, encoding)
		if t.Republish {
			parts[i] += ":republish"
		}
	}
	return strings.Join(parts, ",")
}

// Bound answers each attribute of gen's verification scope bound to a value
// column (schemaledger.VerificationScope, retired ones included), in
// attribute-id order: the targets of a cleanup, and of the judgement that
// marks a generation verified. held is every binding the schema's ledger
// recorded; nil for a schema with no earlier generation.
func Bound(schemaName string, gen schemaledger.Generation, held schemaledger.Holders) []Target {
	var targets []Target
	for _, e := range schemaledger.VerificationScope(gen, held) {
		if promotable(e) {
			targets = append(targets, targetOf(schemaName, gen.SchemaID, e))
		}
	}
	return targets
}
