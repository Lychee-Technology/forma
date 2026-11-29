//go:build e2e

package production

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma/internal/schemaledger/ledgertest"
)

// #741, R2-F1: parquet objects store an attribute under its name, and
// DuckDB resolves a name case-insensitively. An earlier release retired the
// two attributes that shared integer_01, then recorded a new attribute
// whose name folds to one of theirs. Its federated reads serve the objects
// flushed under that name, which hold the other attribute's values, so this
// release refuses to start on it, and retiring it is the repair.

const nameReuseProps = `{
    "name": { "type": "string" },
    "value": { "type": "number" },
    "qty": { "type": "number" },
    "units": { "type": "number" },
    "Units": { "type": "number" },
    "count": { "type": "number" }
  }`

// TestNameOfASharerIsRetiredAcrossTiers: qty held integer_01, units took
// it, and a flush under units put qty's 7 into parquet as units. The
// earlier release then retired both and, with units' entry hand-deleted,
// recorded Units (id 6) EAV-only. Before the repair the federated route
// serves 7 as Units. This release refuses to start on that generation and to
// record any declaration that keeps Units active; once Units is retired, no
// route serves any of the values, and every value stays where it was stored.
func TestNameOfASharerIsRetiredAcrossTiers(t *testing.T) {
	ctx := context.Background()
	dir := func(entries ...string) string { return sharingDirWith(t, nameReuseProps, entries...) }
	v1 := dir(integerAttr("qty", 3, "integer_01", false))
	env := NewEnv(t, SharedCluster(t), WithSchemaDir(v1))
	simple := DefaultSchemaFixtures()[0]

	a := CreateEvent(simple, map[string]any{"name": "a", "value": float64(1), "qty": 7})
	mustApplyEvents(ctx, t, env, "qty writes 7", a)
	mustFlush(ctx, t, env)

	// The earlier release: units takes the column and flushes qty's 7 and
	// its own 42 under its name, then both are retired, units' entry is
	// hand-deleted and Units is recorded.
	v2 := dir(integerAttr("units", 4, "integer_01", false))
	if err := ledgertest.Force(ctx, env.Pool, env.Tables.SchemaRegistry, v2); err != nil {
		t.Fatalf("record generation 2 as an earlier release did: %v", err)
	}
	runAsEarlierRelease(ctx, t, env, v2)
	b := CreateEvent(simple, map[string]any{"name": "b", "value": float64(2), "units": 42})
	mustApplyEvents(ctx, t, env, "units writes 42", b, UpdateEvent(simple, a.RowID, map[string]any{"name": "a2"}))
	conflictObject := requireSoleParquet(t, "flush under units", mustFlush(ctx, t, env).NewObjects)
	retiredPair := dir(integerAttr("units", 4, "integer_01", true))
	v4 := dir(`"Units": { "attributeID": 6, "valueType": "integer" }`)
	for _, d := range []string{retiredPair, v4} {
		if err := ledgertest.Force(ctx, env.Pool, env.Tables.SchemaRegistry, d); err != nil {
			t.Fatalf("record %s as an earlier release did: %v", d, err)
		}
	}
	runAsEarlierRelease(ctx, t, env, v4)
	c := CreateEvent(simple, map[string]any{"name": "c", "value": float64(3), "Units": 11})
	mustApplyEvents(ctx, t, env, "Units writes 11", c)
	mustFlush(ctx, t, env)
	rows := []uuid.UUID{a.RowID, b.RowID, c.RowID}
	_, federated := readBothRoutes(ctx, t, env, simple, rows)
	if fmt.Sprint(federated[a.RowID]["Units"]) != "7" || fmt.Sprint(federated[b.RowID]["Units"]) != "42" {
		t.Fatalf("the earlier release serves the objects flushed under units as Units, the hazard this test removes; got %v and %v",
			federated[a.RowID], federated[b.RowID])
	}

	// This release refuses to start on it, and to record any declaration
	// that keeps Units active.
	requireStartRefused(ctx, t, env, v4, "records Units (id 6) as active under the parquet name of units (id 4)")
	requireStartRefused(ctx, t, env, retiredPair, "records Units (id 6) as active under the parquet name of units (id 4)")
	if err := ledgertest.Apply(ctx, env.Pool, env.Tables.SchemaRegistry, v4); err == nil || !strings.Contains(err.Error(), "declare Units retired") {
		t.Fatalf("an apply that keeps Units active must be refused, got %v", err)
	}

	// The repair, with the earlier process still running.
	unitsWriter := env.EntityManager()
	repaired := dir(`"Units": { "attributeID": 6, "valueType": "integer", "retired": true }`, integerAttr("count", 5, "integer_02", false))
	if err := env.EvolveSchema(ctx, repaired); err != nil {
		t.Fatalf("the repair must be recorded and start: %v", err)
	}
	writeThrough(ctx, t, env, unitsWriter, UpdateEvent(simple, c.RowID, map[string]any{"Units": 12}))
	mustFlush(ctx, t, env)

	oltp, federated := readBothRoutes(ctx, t, env, simple, rows)
	for _, id := range rows {
		for route, attrs := range map[string]map[string]any{"OLTP": oltp[id], "federated": federated[id]} {
			for _, attr := range []string{"qty", "units", "Units", "count"} {
				if v, ok := attrs[attr]; ok && v != nil {
					t.Fatalf("the %s route serves %s = %v for row %s after the repair: %v", route, attr, v, id, attrs)
				}
			}
		}
	}
	requireIntegerMain(ctx, t, env, map[uuid.UUID]int{a.RowID: 7, b.RowID: 42})
	requireParquetCols(t, "flushed during the conflict, not rewritten", describeParquetCols(ctx, t, env, conflictObject), map[string]string{"units": "INTEGER"})
	requireStartRefused(ctx, t, env, v4, "the declaration holds Units (id 6) as active under the parquet name of units (id 4)")
}
