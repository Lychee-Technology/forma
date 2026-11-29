package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/factory"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// promotionTarget is an init-db target with one schema, orders (id 100),
// whose attributes a test promotes: sku is bound to text_01 from the start,
// qty (integer) and note (text) are EAV-only.
type promotionTarget struct {
	*ledgerTarget
}

const (
	promotionSchema   = "orders"
	promotionSchemaID = int16(100)
)

// ordersEAVOnly is the declaration the target starts on.
func ordersEAVOnly() string {
	return "{" + boundAttr("sku", 1, "text", "text_01") + "," + eavAttr("qty", 2, "integer") + "," + eavAttr("note", 3, "text") + "}"
}

// ordersPromoted binds qty and note to main columns no attribute has held.
func ordersPromoted() string {
	return "{" + boundAttr("sku", 1, "text", "text_01") + "," + boundAttr("qty", 2, "integer", "integer_01") + "," +
		boundAttr("note", 3, "text", "text_02") + "}"
}

const ordersDocument = `{"type":"object","properties":{"sku":{"type":"string"},"qty":{"type":"integer"},"note":{"type":"string"}}}`

func newPromotionTarget(t *testing.T) *promotionTarget {
	t.Helper()
	return newPromotionTargetOn(t, ordersEAVOnly())
}

// newPromotionTargetOn starts the target on attrs as generation 1.
func newPromotionTargetOn(t *testing.T, attrs string) *promotionTarget {
	t.Helper()
	tg := newInitDBTarget(t)
	writeOrders(t, tg.opts.schemaDir, attrs)
	if out, err := tg.run(t); err != nil {
		t.Fatalf("init-db: %v\n%s", err, out)
	}
	return &promotionTarget{&ledgerTarget{tg}}
}

func writeOrders(t *testing.T, dir, attrs string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, promotionSchema+".json"), []byte(ordersDocument), 0o644); err != nil {
		t.Fatalf("write schema: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, promotionSchema+"_attributes.json"), []byte(attrs), 0o644); err != nil {
		t.Fatalf("write attributes: %v", err)
	}
}

// declare writes attrs as the schema directory's declaration of orders.
func (pt *promotionTarget) declare(t *testing.T, attrs string) {
	t.Helper()
	writeOrders(t, pt.opts.schemaDir, attrs)
}

// manager starts a data-plane process on the schema directory as it is now:
// the factory's own manager, with the generation gate and the write fence.
func (pt *promotionTarget) manager(t *testing.T) forma.EntityManager {
	t.Helper()
	em, err := pt.startManager(pt.opts.schemaDir)
	if err != nil {
		t.Fatalf("start a manager: %v", err)
	}
	t.Cleanup(func() { _ = em.Close() })
	return em
}

func (pt *promotionTarget) startManager(schemaDir string) (forma.EntityManager, error) {
	registry, err := factory.NewFileSchemaRegistry(pt.pool, pt.opts.schemaTable, schemaDir)
	if err != nil {
		return nil, fmt.Errorf("load the registry: %w", err)
	}
	return pt.managerWith(registry, schemaDir, forma.EnginePostgreSQL)
}

// managerWith starts a data-plane process whose manager converts documents
// with registry while the factory gates schemaDir.
func (pt *promotionTarget) managerWith(registry forma.SchemaRegistry, schemaDir string, engine forma.DatabaseEngine) (forma.EntityManager, error) {
	config := forma.DefaultConfig(registry)
	config.Database.Engine = engine
	config.Database.TableNames = forma.TableNames{
		SchemaRegistry: pt.opts.schemaTable, EAVData: pt.opts.eavTable, EntityMain: pt.opts.entityMain, ChangeLog: pt.opts.changeLog,
	}
	config.Entity.SchemaDirectory = schemaDir
	return factory.NewEntityManagerWithConfig(config, pt.pool)
}

func (pt *promotionTarget) promotionOptions() promotionOptions {
	return promotionOptions{
		ledgerToolOptions: ledgerToolOptions{
			schemaTable: pt.opts.schemaTable, schemaDir: pt.opts.schemaDir, schema: promotionSchema, entityMain: pt.opts.entityMain,
		},
		eavTable: pt.opts.eavTable, changeLog: pt.opts.changeLog, engine: forma.EnginePostgreSQL, pageSize: 2,
	}
}

// promote runs apply-promotion on the schema directory's declaration.
func (pt *promotionTarget) promote(t *testing.T, edit ...func(*promotionOptions)) (string, error) {
	t.Helper()
	opts := pt.promotionOptions()
	for _, e := range edit {
		e(&opts)
	}
	var out bytes.Buffer
	err := applyPromotion(context.Background(), pt.pool, opts, &out)
	return out.String(), err
}

// repair runs repair-retained on the schema.
func (pt *promotionTarget) repair(t *testing.T, edit ...func(*retainedRepairOptions)) (string, error) {
	t.Helper()
	opts := retainedRepairOptions{promotionOptions: pt.promotionOptions()}
	for _, e := range edit {
		e(&opts)
	}
	var out bytes.Buffer
	err := repairRetained(context.Background(), pt.pool, opts, &out)
	return out.String(), err
}

func (pt *promotionTarget) fence(t *testing.T) schemaledger.FenceState {
	t.Helper()
	state, err := schemaledger.ReadFence(context.Background(), pt.pool, pt.opts.schemaTable, promotionSchemaID)
	if err != nil {
		t.Fatalf("read the fence: %v", err)
	}
	return state
}

func createOrder(t *testing.T, em forma.EntityManager, data map[string]any) uuid.UUID {
	t.Helper()
	created, err := em.Create(context.Background(), &forma.EntityOperation{
		EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema}, Data: data,
	})
	if err != nil {
		t.Fatalf("create %v: %v", data, err)
	}
	return created.RowID
}

func updateOrder(em forma.EntityManager, rowID uuid.UUID, updates map[string]any, ops ...forma.UpdateOp) error {
	_, err := em.Update(context.Background(), &forma.EntityOperation{
		EntityIdentifier: forma.EntityIdentifier{SchemaName: promotionSchema, RowID: rowID}, Updates: updates, UpdateOps: ops,
	})
	return err
}

func getOrder(t *testing.T, em forma.EntityManager, rowID uuid.UUID) map[string]any {
	t.Helper()
	got, err := em.Get(context.Background(), &forma.QueryRequest{SchemaName: promotionSchema, RowID: &rowID})
	if err != nil {
		t.Fatalf("get %s: %v", rowID, err)
	}
	return got.Attributes
}

// stored answers what the row's promoted columns and eav_data hold: the
// integer_01 and text_02 columns, and how many records attributes 2 and 3
// keep.
type storedOrder struct {
	qty     *int32
	note    *string
	records int
	version int64
}

func (pt *promotionTarget) stored(t *testing.T, rowID uuid.UUID) storedOrder {
	t.Helper()
	var s storedOrder
	ctx := context.Background()
	err := pt.pool.QueryRow(ctx, fmt.Sprintf("SELECT integer_01, text_02, ltbase_updated_at FROM %s WHERE ltbase_schema_id = $1 AND ltbase_row_id = $2",
		quoteIdentifier(pt.opts.entityMain)), promotionSchemaID, rowID).Scan(&s.qty, &s.note, &s.version)
	if err != nil {
		t.Fatalf("read main row %s: %v", rowID, err)
	}
	err = pt.pool.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE schema_id = $1 AND row_id = $2 AND attr_id IN (2, 3)",
		quoteIdentifier(pt.opts.eavTable)), promotionSchemaID, rowID).Scan(&s.records)
	if err != nil {
		t.Fatalf("count the records of %s: %v", rowID, err)
	}
	return s
}

func getRequest(rowID uuid.UUID) *forma.QueryRequest {
	return &forma.QueryRequest{SchemaName: promotionSchema, RowID: &rowID}
}
