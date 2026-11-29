package factory

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/promotionstate"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemaledger/ledgertest"
	"github.com/lychee-technology/forma/internal/testdb"
	"github.com/stretchr/testify/require"
)

// TestPromotionFenceHoldsAManagerOnACallerRegistry_Integration (R2-F1): a
// manager built over a caller-supplied registry that is not a
// schemaledger.Tracker is fenced like any other. Its generations are the
// ones the factory's own gate admitted. A write in flight holds a freeze
// back, and every write is refused while the schema is frozen. Once a
// promotion activates generation 2, a manager that loaded generation 1 is
// refused. A new manager whose caller registry still serves the EAV-only
// declaration is refused at construction: its writes would store eav_data
// records that every route reads past.
func TestPromotionFenceHoldsAManagerOnACallerRegistry_Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pool := testdb.Connect(t, ctx)
	registryTable, entityMain, eav := createTempTables(t, ctx, pool)
	_, err := pool.Exec(ctx, fmt.Sprintf("INSERT INTO %s (schema_name, schema_id) VALUES ($1, $2)", registryTable), "test", int16(1))
	require.NoError(t, err)
	dir := t.TempDir()
	writeAttributesFile(t, dir, "test", map[string]any{"id": map[string]any{"attributeID": float64(1), "valueType": "text"}})
	writeSchemaFile(t, dir, "test", map[string]any{"type": "object", "properties": map[string]any{"id": map[string]any{"type": "string"}}})
	seedLedger(t, ctx, pool, registryTable, dir)

	registry := newMockSchemaRegistry()
	_, isTracker := any(registry).(schemaledger.Tracker)
	require.False(t, isTracker, "the test needs a registry that cannot say what generation it loaded")
	config := forma.DefaultConfig(registry)
	config.Database.TableNames = forma.TableNames{SchemaRegistry: registryTable, EAVData: eav, EntityMain: entityMain}
	config.Entity.SchemaDirectory = dir
	em, err := NewEntityManagerWithConfig(config, pool)
	require.NoError(t, err)
	t.Cleanup(func() { _ = em.Close() })
	txr, err := NewTransactor(em)
	require.NoError(t, err)
	create := func(ctx context.Context, w interface {
		Create(context.Context, *forma.EntityOperation) (*forma.DataRecord, error)
	}, value string) error {
		_, err := w.Create(ctx, &forma.EntityOperation{EntityIdentifier: forma.EntityIdentifier{SchemaName: "test"}, Data: map[string]any{"id": value}})
		return err
	}

	// A write in flight when the backfill fences the schema holds the
	// freeze back until it commits.
	entered, finish, written := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var release sync.Once
	finished := func() { release.Do(func() { close(finish) }) }
	t.Cleanup(finished) // runs before the manager closes, so a failed check never leaves the write hanging
	go func() {
		written <- txr.InTx(ctx, func(ctx context.Context, tx forma.Tx) error {
			err := create(ctx, tx, "in flight")
			close(entered)
			<-finish
			return err
		})
	}()
	<-entered
	frozen := make(chan error, 1)
	var seq int64
	go func() {
		var err error
		seq, err = promotionstate.Freeze(ctx, pool, forma.EnginePostgreSQL, registryTable, 1)
		frozen <- err
	}()
	select {
	case err := <-frozen:
		t.Fatalf("the freeze must wait for the write in flight, it ended: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	finished()
	require.NoError(t, <-written)
	require.NoError(t, <-frozen)
	require.ErrorIs(t, create(ctx, em, "while frozen"), promotionstate.ErrWritesFrozen)

	// The promotion activates generation 2, which binds the attribute.
	writeAttributesFile(t, dir, "test", map[string]any{"id": map[string]any{"attributeID": float64(1), "valueType": "text",
		"column_binding": map[string]any{"col_name": "text_01"}}})
	require.NoError(t, ledgertest.Apply(ctx, pool, registryTable, dir))
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, promotionstate.Activate(ctx, tx, registryTable, 1, 2, seq))
	require.NoError(t, tx.Commit(ctx))
	require.ErrorIs(t, create(ctx, em, "after the activation"), promotionstate.ErrStaleGeneration)

	_, err = NewEntityManagerWithConfig(config, pool)
	require.ErrorIs(t, err, schemaledger.ErrNotActive, "a caller registry on the EAV-only declaration must not start on generation 2")
	require.ErrorContains(t, err, "attribute id (id 1) is declared as")
}
