//go:build e2e

package production

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/lychee-technology/forma/internal/schemaledger/ledgertest"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// #741 on the PostgreSQL + DuckDB harness: a main column an earlier release
// let two attributes share holds values of both, in entity_main and, under
// each attribute's name, in the parquet objects flushed while they shared
// it. Only retiring every attribute recorded on the column keeps all of
// them from being served under the wrong attribute, in every tier, with the
// writers of the earlier generations still running.

const sharingProps = `{
    "name": { "type": "string" },
    "value": { "type": "number" },
    "qty": { "type": "number" },
    "units": { "type": "number" },
    "count": { "type": "number" }
  }`

// sharingDir declares e2e_simple with name and value, plus entries.
func sharingDir(t *testing.T, entries ...string) string {
	t.Helper()
	return sharingDirWith(t, sharingProps, entries...)
}

func sharingDirWith(t *testing.T, props string, entries ...string) string {
	t.Helper()
	attrs := append([]string{
		`"name": { "attributeID": 1, "valueType": "text", "column_binding": { "col_name": "text_01" } }`,
		`"value": { "attributeID": 2, "valueType": "numeric" }`,
	}, entries...)
	return writeSimpleSchemaDir(t, props, "{\n  "+strings.Join(attrs, ",\n  ")+"\n}\n")
}

func integerAttr(name string, id int, column string, retired bool) string {
	binding := ""
	if column != "" {
		binding = fmt.Sprintf(`, "column_binding": { "col_name": "%s" }`, column)
	}
	if retired {
		binding += `, "retired": true`
	}
	return fmt.Sprintf(`"%s": { "attributeID": %d, "valueType": "integer"%s }`, name, id, binding)
}

// runAsEarlierRelease points the Env at dir the way a process of a release
// from before #741 started on it: through no generation gate, which such a
// release had for D2 only. What it writes and flushes is what that process
// wrote and flushed. No publication record moves in this test, so the
// registry keeps the epochs the Env loaded its own at.
func runAsEarlierRelease(ctx context.Context, t *testing.T, env *Env, dir string) {
	t.Helper()
	registry, err := schemameta.NewControlPlaneSchemaRegistryContext(ctx, env.Pool, env.Tables.SchemaRegistry, dir)
	if err != nil {
		t.Fatalf("load %s as an earlier release did: %v", dir, err)
	}
	metadata, err := schemameta.NewMetadataLoader(env.Pool, env.Tables.SchemaRegistry, dir).ControlPlane().LoadMetadata(ctx)
	if err != nil {
		t.Fatalf("load the metadata of %s as an earlier release did: %v", dir, err)
	}
	env.setRegistry(registry, env.RegistryEpochs)
	env.Metadata = metadata
	env.opts.schemaDir = dir
	env.engine, env.epochPins = nil, nil
	env.manager, env.routedManagers, env.postgresManager = nil, nil, nil
}

// writeThrough applies events through manager, a process that keeps
// running on the declaration it started with, and waits for the clock to
// pass them so the next flush covers them.
func writeThrough(ctx context.Context, t *testing.T, env *Env, manager forma.EntityManager, events ...*Event) {
	t.Helper()
	for _, ev := range events {
		if err := applyEvent(ctx, manager, ev); err != nil {
			t.Fatalf("write through a running process: %v", err)
		}
		if err := env.readBackTimestamps(ctx, ev); err != nil {
			t.Fatalf("read back the write's timestamps: %v", err)
		}
		waitClockPastMillis(ev.ChangedAt)
	}
}

// readBothRoutes answers each row's attributes on the OLTP route and on the
// federated route, which reads every flushed row from parquet.
func readBothRoutes(ctx context.Context, t *testing.T, env *Env, schema SchemaRef, rows []uuid.UUID) (oltp, federated map[uuid.UUID]map[string]any) {
	t.Helper()
	oltp, federated = map[uuid.UUID]map[string]any{}, map[uuid.UUID]map[string]any{}
	for _, id := range rows {
		got, err := env.EntityManager().Get(ctx, &forma.QueryRequest{SchemaName: schema.Name, RowID: &id})
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		oltp[id] = got.Attributes
	}
	page, err := env.DuckDBRoutedEntityManager().Query(ctx, &forma.QueryRequest{SchemaName: schema.Name, Page: 1, ItemsPerPage: 100})
	if err != nil {
		t.Fatalf("federated query: %v", err)
	}
	for _, rec := range page.Data {
		federated[rec.RowID] = rec.Attributes
	}
	for _, id := range rows {
		if federated[id] == nil {
			t.Fatalf("the federated query did not return row %s", id)
		}
	}
	return oltp, federated
}

func requireIntegerMain(ctx context.Context, t *testing.T, env *Env, rows map[uuid.UUID]int) {
	t.Helper()
	for id, want := range rows {
		var got int
		query := fmt.Sprintf("SELECT integer_01 FROM %s WHERE ltbase_row_id = $1", env.Tables.EntityMain)
		if err := env.Pool.QueryRow(ctx, query, id).Scan(&got); err != nil || got != want {
			t.Fatalf("row %s holds integer_01 = %d (%v), want %d: no stored value is moved or deleted", id, got, err, want)
		}
	}
}

func requireStartRefused(ctx context.Context, t *testing.T, env *Env, dir, want string) {
	t.Helper()
	_, err := schemameta.NewFileSchemaRegistryContext(ctx, env.Pool, env.Tables.SchemaRegistry, dir)
	if !errors.Is(err, schemaledger.ErrColumnConflict) || !strings.Contains(err.Error(), want) {
		t.Fatalf("a process on %s must not start, got %v", dir, err)
	}
}

// TestColumnSharingIsRetiredAcrossTiers: qty held integer_01; an earlier
// release recorded units on it after qty's entry was hand-deleted. Before
// the repair the hazard is real in both tiers: units reads qty's 7 from the
// column, and a flush under units puts it in parquet under units' name. The
// repair retires both, with the generation-1 writer still running before
// and after it, and afterwards no route serves any of the values under any
// attribute, while every value stays where it was stored.
func TestColumnSharingIsRetiredAcrossTiers(t *testing.T) {
	ctx := context.Background()
	v1 := sharingDir(t, integerAttr("qty", 3, "integer_01", false))
	v2 := sharingDir(t, integerAttr("units", 4, "integer_01", false))
	env := NewEnv(t, SharedCluster(t), WithSchemaDir(v1))
	simple := DefaultSchemaFixtures()[0]

	a := CreateEvent(simple, map[string]any{"name": "a", "value": float64(1), "qty": 7})
	mustApplyEvents(ctx, t, env, "qty writes 7", a)
	mustFlush(ctx, t, env)
	qtyWriter := env.EntityManager()

	// The earlier release records the pair and starts a process on it.
	if err := ledgertest.Force(ctx, env.Pool, env.Tables.SchemaRegistry, v2); err != nil {
		t.Fatalf("record generation 2 as an earlier release did: %v", err)
	}
	runAsEarlierRelease(ctx, t, env, v2)
	b := CreateEvent(simple, map[string]any{"name": "b", "value": float64(2), "units": 42})
	mustApplyEvents(ctx, t, env, "units writes 42", b, UpdateEvent(simple, a.RowID, map[string]any{"name": "a2"}))
	c := CreateEvent(simple, map[string]any{"name": "c", "value": float64(3), "qty": 5})
	writeThrough(ctx, t, env, qtyWriter, c)
	conflictObject := requireSoleParquet(t, "flush under units", mustFlush(ctx, t, env).NewObjects)
	requireParquetCols(t, "flushed during the conflict", describeParquetCols(ctx, t, env, conflictObject), map[string]string{"units": "INTEGER"})
	rows := []uuid.UUID{a.RowID, b.RowID, c.RowID}
	_, federated := readBothRoutes(ctx, t, env, simple, rows)
	if fmt.Sprint(federated[a.RowID]["units"]) != "7" || fmt.Sprint(federated[c.RowID]["units"]) != "5" {
		t.Fatalf("the earlier release serves qty's values as units from parquet, the hazard this test removes; got %v and %v",
			federated[a.RowID], federated[c.RowID])
	}

	// This release refuses to start on the pair, and to record any
	// declaration that keeps either attribute active.
	requireStartRefused(ctx, t, env, v2, "records units (id 4) as active")
	requireStartRefused(ctx, t, env, v1, "records units (id 4) as active")
	for _, dir := range []string{v2, sharingDir(t, integerAttr("units", 4, "integer_02", false))} {
		if err := ledgertest.Apply(ctx, env.Pool, env.Tables.SchemaRegistry, dir); err == nil || !strings.Contains(err.Error(), "never active again") {
			t.Fatalf("an apply that keeps units active must be refused, got %v", err)
		}
	}

	// The repair, with both earlier processes still running.
	unitsWriter := env.EntityManager()
	repaired := sharingDir(t, integerAttr("qty", 3, "integer_01", true), integerAttr("units", 4, "", true), integerAttr("count", 5, "integer_02", false))
	if err := env.EvolveSchema(ctx, repaired); err != nil {
		t.Fatalf("the repair must be recorded and start: %v", err)
	}
	d := CreateEvent(simple, map[string]any{"name": "d", "value": float64(4), "qty": 99})
	writeThrough(ctx, t, env, qtyWriter, d, UpdateEvent(simple, c.RowID, map[string]any{"qty": 6}))
	writeThrough(ctx, t, env, unitsWriter, UpdateEvent(simple, b.RowID, map[string]any{"units": 43}))
	mustFlush(ctx, t, env)

	rows = append(rows, d.RowID)
	oltp, federated := readBothRoutes(ctx, t, env, simple, rows)
	for _, id := range rows {
		for route, attrs := range map[string]map[string]any{"OLTP": oltp[id], "federated": federated[id]} {
			for _, attr := range []string{"qty", "units", "count"} {
				if v, ok := attrs[attr]; ok && v != nil {
					t.Fatalf("the %s route serves %s = %v for row %s after the repair: %v", route, attr, v, id, attrs)
				}
			}
		}
	}
	requireIntegerMain(ctx, t, env, map[uuid.UUID]int{a.RowID: 7, b.RowID: 43, c.RowID: 6, d.RowID: 99})
	requireParquetCols(t, "flushed during the conflict, not rewritten", describeParquetCols(ctx, t, env, conflictObject), map[string]string{"units": "INTEGER"})

	// Neither earlier declaration starts again.
	requireStartRefused(ctx, t, env, v1, "the declaration holds qty (id 3) as active")
	requireStartRefused(ctx, t, env, v2, "the declaration holds units (id 4) as active")
}
