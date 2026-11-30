package cdc

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// trackingRegistry is a gated registry that started on generation 1 of
// schema 7; apply moves the active generation, as apply-schema would.
type trackingRegistry struct {
	forma.SchemaRegistry
	active  int64
	omitted []string
}

func (r *trackingRegistry) GetSchemaAttributeCacheByID(int16) (string, forma.SchemaAttributeCache, error) {
	return "orders", derivedAncestry(forma.SchemaAttributeCache{
		"qty": {AttributeName: "qty", AttributeID: 1, ValueType: forma.ValueTypeSmallInt},
	}), nil
}

func (r *trackingRegistry) LoadedGeneration(schemaID int16) (int64, bool) { return 1, schemaID == 7 }

func (r *trackingRegistry) ActiveGeneration(context.Context, int16) (int64, bool, error) {
	return r.active, true, nil
}

func (r *trackingRegistry) OmittedAttributes(int16) []string { return r.omitted }

func (r *trackingRegistry) apply() { r.active++ }

var _ schemaledger.Tracker = (*trackingRegistry)(nil)

// TestRunPreflightRefusesASupersededGeneration: a long-lived process whose
// registry started on generation 1 does not start a run once another
// generation is active.
func TestRunPreflightRefusesASupersededGeneration(t *testing.T) {
	ctx := context.Background()
	registry := &trackingRegistry{active: 1}
	fence := newGenerationFence(nil, CDCConfig{}, registry)
	_, err := resolveRunAttrCache(ctx, fence, registry, 7)
	require.NoError(t, err)

	registry.apply()
	_, err = resolveRunAttrCache(ctx, fence, registry, 7)
	require.ErrorIs(t, err, schemaledger.ErrGenerationChanged)

	runCtx := &initRunContext{schemaRegistry: registry, logger: zap.NewNop()}
	_, err = processInitSchemas(ctx, runCtx, []int64{7})
	require.ErrorIs(t, err, schemaledger.ErrGenerationChanged)
	flushCtx := &schemaFlushContext{schemaRegistry: registry, logger: zap.NewNop(),
		processSchemaFn: func(context.Context, int16) error { return errors.New("must not run") }}
	_, err = flushCtx.processSchemas(ctx, []int64{7})
	require.ErrorIs(t, err, schemaledger.ErrGenerationChanged)
}

// TestARegistryThatTracksNoGenerationIsFencedByTheWriterFloor (R1-F2): a
// registry the generation gate did not admit cannot say which declaration it
// loaded, so a run through it reads each schema's promotion fence and
// refuses a schema an EAV-to-bound promotion has bound or is backfilling,
// before any side effect and again before an export is staged. Without the registry table it cannot
// read the floor, and refuses every schema.
func TestARegistryThatTracksNoGenerationIsFencedByTheWriterFloor(t *testing.T) {
	ctx := context.Background()
	untracked := struct{ forma.SchemaRegistry }{&trackingRegistry{active: 1}}
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	floorQuery := regexp.QuoteMeta(`SELECT COALESCE(writer_floor, 0), frozen_at IS NOT NULL FROM "schema_registry" WHERE schema_id = $1`)
	fenceRow := func(floor int64, frozen bool) *sqlmock.Rows {
		return sqlmock.NewRows([]string{"floor", "frozen"}).AddRow(floor, frozen)
	}

	_, err = resolveRunAttrCache(ctx, newGenerationFence(db, CDCConfig{}, untracked), untracked, 7)
	require.ErrorIs(t, err, ErrGenerationUnverifiable, "no registry table: the floor cannot be read")

	fence := newGenerationFence(db, CDCConfig{SchemaRegistryTable: "schema_registry"}, untracked)
	mock.ExpectQuery(floorQuery).WithArgs(int16(7)).WillReturnRows(fenceRow(0, false))
	_, err = resolveRunAttrCache(ctx, fence, untracked, 7)
	require.NoError(t, err, "a schema no promotion has bound")

	mock.ExpectQuery(floorQuery).WithArgs(int16(7)).WillReturnRows(fenceRow(0, true))
	_, err = resolveRunAttrCache(ctx, fence, untracked, 7)
	require.ErrorIs(t, err, ErrGenerationUnverifiable, "a schema a promotion is backfilling")
	require.ErrorContains(t, err, "apply-promotion is backfilling it")

	mock.ExpectQuery(floorQuery).WithArgs(int16(7)).WillReturnRows(fenceRow(3, false))
	_, err = resolveRunAttrCache(ctx, fence, untracked, 7)
	require.ErrorIs(t, err, ErrGenerationUnverifiable, "a promoted schema")
	require.ErrorContains(t, err, "activated generation 3")

	mock.ExpectQuery(floorQuery).WithArgs(int16(7)).WillReturnRows(sqlmock.NewRows([]string{"floor", "frozen"}))
	_, err = resolveRunAttrCache(ctx, fence, untracked, 7)
	require.ErrorIs(t, err, ErrGenerationUnverifiable, "a schema the registry table does not register")

	require.NoError(t, mock.ExpectationsWereMet())
}

// TestARunRefusesAGatedDeclarationThatOmitsAnActiveAttribute (R2-F1 of
// #742's round 2): a registry the gate admitted on the active generation
// whose declaration lacks an attribute that generation holds active, such
// as one loaded from before the attribute was added and then promoted,
// starts no run: init and flush refuse the schema before any side effect.
func TestARunRefusesAGatedDeclarationThatOmitsAnActiveAttribute(t *testing.T) {
	ctx := context.Background()
	registry := &trackingRegistry{active: 1, omitted: []string{"attribute qty (id 2, integer in main column integer_01) is active in generation 1 and not declared"}}
	fence := newGenerationFence(nil, CDCConfig{}, registry)
	_, err := resolveRunAttrCache(ctx, fence, registry, 7)
	require.ErrorIs(t, err, ErrDeclarationIncomplete)
	require.ErrorContains(t, err, "qty")

	runCtx := &initRunContext{schemaRegistry: registry, logger: zap.NewNop()}
	_, err = processInitSchemas(ctx, runCtx, []int64{7})
	require.ErrorIs(t, err, ErrDeclarationIncomplete)
	flushCtx := &schemaFlushContext{schemaRegistry: registry, logger: zap.NewNop(),
		processSchemaFn: func(context.Context, int16) error { return errors.New("must not run") }}
	_, err = flushCtx.processSchemas(ctx, []int64{7})
	require.ErrorIs(t, err, ErrDeclarationIncomplete)
}
