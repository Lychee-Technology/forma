package schemaledger

import (
	"fmt"

	"github.com/lychee-technology/forma/internal/sqlutil"
)

// PointerColumn is the schema registry column that names each schema's
// active generation. NULL means the schema has no baseline: no data-plane
// process starts on it until baseline-schema records one.
const PointerColumn = "active_generation"

// The promotion fence is three more columns on the schema registry row
// (#742), so every step of an EAV-to-bound promotion and every apply is one
// conditional write of the row that names the schema's active generation:
//
//   - FrozenAtColumn is set, in epoch milliseconds on the database clock,
//     while apply-promotion backfills the schema: no writer writes it, and
//     apply-schema records nothing for it;
//   - FreezeSeqColumn counts the schema's freezes, and each run that freezes
//     or takes a freeze over gets the next number, so a step of an earlier
//     run no longer matches the row;
//   - WriterFloorColumn is the generation the last promotion activated: a
//     process that loaded an earlier one stores the attribute in eav_data,
//     where no route reads it any more, so its writes are refused.
//
// All three are NULL on a schema no promotion has touched.
const (
	FrozenAtColumn    = "frozen_at"
	FreezeSeqColumn   = "freeze_seq"
	WriterFloorColumn = "writer_floor"
)

// Table suffixes name the two ledger tables after the schema registry table,
// so a deployment that names its registry table names them too.
const (
	GenerationTableSuffix = "_generation"
	AttributeTableSuffix  = "_generation_attr"
)

// Tables names the schema registry table and the two ledger tables, each
// sanitized for a statement.
type Tables struct {
	Registry, Generation, Attribute string
}

// TablesFor names the ledger tables of registry, a schema registry table as
// configured (a schema-qualified name keeps its qualifier).
func TablesFor(registry string) Tables {
	return Tables{
		Registry:   sqlutil.SanitizeIdentifier(registry),
		Generation: sqlutil.SanitizeIdentifier(sqlutil.SuffixedIdentifier(registry, GenerationTableSuffix)),
		Attribute:  sqlutil.SanitizeIdentifier(sqlutil.SuffixedIdentifier(registry, AttributeTableSuffix)),
	}
}

// The ledger keeps plain rows: no JSONB, arrays, foreign keys or sequences,
// none of which Aurora DSQL supports. recorded_at is epoch milliseconds on
// the database clock. warnings is the apply's warnings, one per line, and
// empty when there were none.
const (
	pointerDDL = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS ` + PointerColumn + ` BIGINT`

	// fenceColumnDDL adds one fence column. Each is nullable with no default,
	// the one ADD COLUMN form Aurora DSQL documents.
	fenceColumnDDL = `ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s BIGINT`

	generationDDL = `CREATE TABLE IF NOT EXISTS %s (
		schema_id    SMALLINT NOT NULL,
		generation   BIGINT   NOT NULL,
		content_hash TEXT COLLATE "C" NOT NULL,
		recorded_by  TEXT COLLATE "C" NOT NULL,
		recorded_at  BIGINT   NOT NULL,
		warnings     TEXT COLLATE "C" NOT NULL DEFAULT '',
		PRIMARY KEY (schema_id, generation)
	)`

	attributeDDL = `CREATE TABLE IF NOT EXISTS %s (
		schema_id   SMALLINT NOT NULL,
		generation  BIGINT   NOT NULL,
		attr_id     SMALLINT NOT NULL,
		attr_name   TEXT COLLATE "C" NOT NULL,
		value_type  TEXT COLLATE "C" NOT NULL,
		items_type  TEXT COLLATE "C" NOT NULL DEFAULT '',
		column_name TEXT COLLATE "C" NOT NULL DEFAULT '',
		encoding    TEXT COLLATE "C" NOT NULL DEFAULT '',
		retired     BOOLEAN  NOT NULL DEFAULT FALSE,
		PRIMARY KEY (schema_id, generation, attr_id)
	)`
)

// FenceColumns lists the promotion fence's columns in the order
// FenceStatements adds them.
var FenceColumns = []string{FrozenAtColumn, FreezeSeqColumn, WriterFloorColumn}

// Statements answers the ledger's DDL for a schema registry table that
// already exists: the pointer column and the fence columns, which an upgrade
// adds to an existing registry, and the two ledger tables. It is the one
// source init-db and the e2e harnesses create the ledger from. Each is one
// statement with no secondary index.
func Statements(registry string) []string {
	t := TablesFor(registry)
	stmts := []string{fmt.Sprintf(pointerDDL, t.Registry)}
	stmts = append(stmts, FenceStatements(registry)...)
	return append(stmts,
		fmt.Sprintf(generationDDL, t.Generation),
		fmt.Sprintf(attributeDDL, t.Attribute),
	)
}

// FenceStatements answers the DDL of the promotion fence alone, one
// statement per column of FenceColumns.
func FenceStatements(registry string) []string {
	t := TablesFor(registry)
	stmts := make([]string, 0, len(FenceColumns))
	for _, column := range FenceColumns {
		stmts = append(stmts, fmt.Sprintf(fenceColumnDDL, t.Registry, column))
	}
	return stmts
}
