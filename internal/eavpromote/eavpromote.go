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
// The procedure, with every writer of the schema stopped from step 1 until
// the new release starts:
//
//  1. Backfill. For each attribute the declaration binds and the active
//     generation records EAV-only (Pending), make the column mirror the
//     attribute's eav_data record on every row of the schema: write the
//     record's image where the column differs (NULL or not), and clear the
//     column where the row has no record. Until activation no attribute is
//     bound to the column (apply-schema never hands a column from one
//     attribute to another, #741), so the record is the value and whatever
//     the column held belongs to nobody; once the binding activates, every
//     value in the column reads as the attribute. The eav_data records stay,
//     so a process still on the old declaration keeps reading them.
//  2. apply-schema records the binding only when Verify finds every row
//     mirrored, in the transaction that records the generation. A record the
//     promotion cannot move losslessly (transform.PromotionImage), or more
//     than one record on a row, holds the apply back until it is repaired.
//  3. Start the new release. The generation gate refuses a process on the
//     EAV-only declaration from then on, and a CDC run that started before
//     the apply stops before it stages an object (schemaledger.RequireUnchanged).
//  4. Cleanup, once no process of the old release runs. For each attribute
//     the active generation binds (Bound), delete each eav_data record the
//     column holds, and list each one it does not: a record a process still
//     on the EAV-only declaration wrote after the apply, which no route
//     serves.
//
// No step stamps change_log. The backfill writes the value the row already
// had, the parquet copy of a flushed row holds it already (exported from the
// record, under the attribute's name), and an unflushed row exports the
// column once the binding is active.
package eavpromote

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/sqlutil"
)

// BatchSize bounds the rows one transaction judges and writes, under Aurora
// DSQL's 3,000-row transaction limit (#692): a row's column update and its
// record's delete are two row changes.
const BatchSize = 1000

// MaxBatchSize is the largest batch a run accepts: two row changes per row
// stay under DSQL's 3,000.
const MaxBatchSize = 1499

// Tables names the two tables a promotion reads and writes.
type Tables struct {
	EntityMain string
	EAV        string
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
		targets = append(targets, targetOf(plan.SchemaName, plan.SchemaID, next))
	}
	return targets
}

// Bound answers each active attribute gen records bound to a value column,
// in attribute-id order: the targets of a cleanup.
func Bound(schemaName string, gen schemaledger.Generation) []Target {
	var targets []Target
	for _, e := range gen.Entries {
		if e.Retired || !promotable(e) {
			continue
		}
		targets = append(targets, targetOf(schemaName, gen.SchemaID, e))
	}
	return targets
}
