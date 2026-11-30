package cdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// ErrGenerationUnverifiable refuses a schema a CDC run cannot show it
// exports under the declaration the schema's rows are written under: the
// run's schema registry tracks no generation, and either the run cannot
// read the schema's promotion fence (CDCConfig.SchemaRegistryTable is empty)
// or an EAV-to-bound promotion has bound one of its attributes (#742). A
// registry loaded before that promotion would export a row written after it
// from eav_data, where the attribute no longer is, and mark it flushed;
// one loaded after it cannot say so. Nothing of the schema is staged,
// published or marked. Flush it through a registry the generation gate
// admitted (factory.NewFileSchemaRegistryContext).
var ErrGenerationUnverifiable = errors.New("the CDC run cannot verify the generation its schema registry loaded")

// ErrDeclarationIncomplete refuses a schema whose gated registry loaded a
// declaration that omits an attribute the schema's active generation holds
// active (schemaledger.RequireExportable, #742).
var ErrDeclarationIncomplete = schemaledger.ErrDeclarationIncomplete

// sqlstateUndefinedColumn is PostgreSQL's undefined_column, which a
// registry the promotion fence's DDL has not reached answers.
const sqlstateUndefinedColumn = "42703"

// generationFence is a run's check that a schema's declaration is still the
// one its rows are written under, sent before a run starts on a schema and
// after each object's export, before the object is staged:
//
//   - a registry the generation gate admitted (schemaledger.Tracker) must
//     still be on the schema's active generation (#733), and its
//     declaration must hold every attribute that generation holds active
//     (schemaledger.RequireExportable, #742). The generation alone proves
//     neither: the gate admits a declaration older than an addition, a
//     re-declaration or a promotion on the generation it is contained in,
//     and a flush through it would publish a row written since without the
//     attribute and mark it flushed;
//   - any other registry knows no generation, so it may export a schema
//     only while no EAV-to-bound promotion has ever bound an attribute of
//     it, and none is backfilling it: the schema's writer floor and freeze,
//     on its registry row, are both unset. A backfill queues the rows of an
//     attribute that was once retired (internal.RetainedTarget.Republish),
//     and a registry loaded while it was retired would export them without
//     it.
//     Once it is set, no such registry can show it loaded the promoted
//     declaration rather than one from before it, so the schema is refused
//     for good, and without the registry table the run cannot read the
//     floor at all, so it refuses every schema. Other generation changes are
//     not fenced for such a registry, as before (#733).
type generationFence struct {
	db       *sql.DB
	table    string
	registry any
}

func newGenerationFence(db *sql.DB, cfg CDCConfig, registry any) generationFence {
	return generationFence{db: db, table: cfg.SchemaRegistryTable, registry: registry}
}

func (f generationFence) require(ctx context.Context, schemaID int16) error {
	if _, tracked := f.registry.(schemaledger.Tracker); tracked {
		return schemaledger.RequireExportable(ctx, f.registry, schemaID)
	}
	if f.table == "" {
		return fmt.Errorf("schema %d: the run's schema registry tracks no generation and CDCConfig.SchemaRegistryTable is empty, "+
			"so the run cannot tell whether an EAV-to-bound promotion has bound one of its attributes; name the schema registry "+
			"table, or flush through a registry the generation gate admitted (factory.NewFileSchemaRegistryContext): %w",
			schemaID, ErrGenerationUnverifiable)
	}
	if f.db == nil {
		return fmt.Errorf("schema %d: the run has no database to read the promotion fence from: %w", schemaID, ErrGenerationUnverifiable)
	}
	floor, frozen, err := readPromotionFence(ctx, f.db, f.table, schemaID)
	if err != nil {
		return err
	}
	if frozen {
		return fmt.Errorf("schema %d: apply-promotion is backfilling it, and the run's schema registry tracks no generation, so it "+
			"cannot show it loaded the declaration the backfill runs under; flush the schema through a registry the generation "+
			"gate admitted (factory.NewFileSchemaRegistryContext): %w", schemaID, ErrGenerationUnverifiable)
	}
	if floor > 0 {
		return fmt.Errorf("schema %d: an EAV-to-bound promotion activated generation %d, and the run's schema registry tracks no "+
			"generation, so it cannot show it loaded that declaration or a later one; flush the schema through a registry the "+
			"generation gate admitted (factory.NewFileSchemaRegistryContext): %w", schemaID, floor, ErrGenerationUnverifiable)
	}
	return nil
}

// readPromotionFence reads schemaID's writer floor from the schema registry
// table, 0 when no promotion has set it, and whether a promotion freeze is
// in force. A schema the table does not register is refused: nothing says
// which declaration its rows follow.
func readPromotionFence(ctx context.Context, db *sql.DB, registry string, schemaID int16) (int64, bool, error) {
	t := schemaledger.TablesFor(registry)
	query := fmt.Sprintf("SELECT COALESCE(%s, 0), %s IS NOT NULL FROM %s WHERE schema_id = $1",
		schemaledger.WriterFloorColumn, schemaledger.FrozenAtColumn, t.Registry)
	var floor int64
	var frozen bool
	err := db.QueryRowContext(ctx, query, schemaID).Scan(&floor, &frozen)
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, false, fmt.Errorf("schema %d is not registered in schema registry table %s, so its promotion fence cannot be read: %w",
			schemaID, registry, ErrGenerationUnverifiable)
	case errors.As(err, &pgErr) && pgErr.Code == sqlstateUndefinedColumn:
		return 0, false, fmt.Errorf("schema registry table %s has no promotion fence; run init-db, which adds it: %w", registry, err)
	case err != nil:
		return 0, false, fmt.Errorf("read the promotion fence of schema %d in schema registry table %s: %w", schemaID, registry, err)
	}
	return floor, frozen, nil
}
