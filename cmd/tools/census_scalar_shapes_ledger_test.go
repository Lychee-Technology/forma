package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
	"github.com/pashagolub/pgxmock/v4"
)

// The content hashes censusRegistry reports for the declarations it loaded.
const (
	censusOrderHash = "hash-order-loaded"
	censusVisitHash = "hash-visit-loaded"
)

// censusHashedRegistry is a directory registry that answers the content
// hash of each declaration, as the generation-gated registry does.
type censusHashedRegistry struct {
	forma.SchemaRegistry
	hashes map[int16]string
}

func (r censusHashedRegistry) LoadedContentHash(schemaID int16) (string, bool) {
	h, ok := r.hashes[schemaID]
	return h, ok
}

// expectCensusActive expects schemaledger.ReadActive's queries for
// schemaID and answers them with generation number, its hash and entries.
func expectCensusActive(mock pgxmock.PgxPoolIface, schemaID int16, number int64, hash string, entries ...schemaledger.Entry) {
	mock.ExpectQuery(`SELECT active_generation FROM "schema_registry" WHERE schema_id = \$1`).
		WithArgs(schemaID).
		WillReturnRows(pgxmock.NewRows([]string{"active_generation"}).AddRow(&number))
	mock.ExpectQuery(`SELECT content_hash FROM "schema_registry_generation" WHERE schema_id = \$1 AND generation = \$2`).
		WithArgs(schemaID, number).
		WillReturnRows(pgxmock.NewRows([]string{"content_hash"}).AddRow(hash))
	rows := pgxmock.NewRows([]string{"attr_id", "attr_name", "value_type", "items_type", "column_name", "encoding", "retired"})
	for _, e := range entries {
		rows.AddRow(e.AttrID, e.Name, string(e.ValueType), string(e.ItemsType), string(e.Column), string(e.Encoding), e.Retired)
	}
	mock.ExpectQuery(`FROM "schema_registry_generation_attr" WHERE schema_id = \$1 AND generation = \$2`).
		WithArgs(schemaID, number).
		WillReturnRows(rows)
}

// expectCensusRegistered answers the census' read of the schema registry
// table with schemas, name and id pairs in id order.
func expectCensusRegistered(mock pgxmock.PgxPoolIface, schemas ...censusRegisteredSchema) {
	rows := pgxmock.NewRows([]string{"schema_name", "schema_id"})
	for _, s := range schemas {
		rows.AddRow(s.name, s.id)
	}
	mock.ExpectQuery(`SELECT schema_name, schema_id FROM "schema_registry" ORDER BY schema_id`).WillReturnRows(rows)
}

// censusRegistrySchemas is what the schema registry table lists for
// censusRegistry.
var censusRegistrySchemas = []censusRegisteredSchema{{name: "order", id: 100}, {name: "visit", id: 101}}

// expectCensusActiveDeclarations answers that the schema registry table
// lists exactly censusRegistry's schemas and that both of its declarations
// are their schema's active generation, in schema name order.
func expectCensusActiveDeclarations(mock pgxmock.PgxPoolIface) {
	expectCensusRegistered(mock, censusRegistrySchemas...)
	expectCensusActive(mock, 100, 1, censusOrderHash)
	expectCensusActive(mock, 101, 1, censusVisitHash)
}

func runCensusExpectingRefusal(t *testing.T, registry forma.SchemaRegistry, expect func(pgxmock.PgxPoolIface)) error {
	t.Helper()
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatalf("mock pool: %v", err)
	}
	defer mock.Close()
	mock.ExpectBeginTx(censusTxOptions)
	expectCensusRegistered(mock, censusRegistrySchemas...)
	expect(mock)
	mock.ExpectRollback()

	var out strings.Builder
	err = runScalarShapeCensus(context.Background(), mock, registry, censusOpts(), &out)
	var findings *censusFindingsError
	if err == nil || errors.As(err, &findings) {
		t.Fatalf("want the census not performed, got %v\n%s", err, out.String())
	}
	if !strings.Contains(err.Error(), "census not performed: verify schema directory schemas against the active generations on localhost:5432/forma") {
		t.Errorf("the refusal must name the directory and the target, got %v", err)
	}
	if out.Len() != 0 {
		t.Errorf("a refused census must print no report, got %q", out.String())
	}
	// The EAV table is never read: no depth query was expected.
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
	return err
}

// TestRunScalarShapeCensusRefusesAnOlderDeclaration: the generation gate
// admits a declaration older than the active generation, lacking a scalar
// apply-schema added since (R2-F1). Records of that scalar would be counted
// outside the census and the run would exit 0, so the census refuses
// before it reads the EAV table, naming the active attribute the directory
// lacks and not the one the generation keeps retired.
func TestRunScalarShapeCensusRefusesAnOlderDeclaration(t *testing.T) {
	err := runCensusExpectingRefusal(t, censusRegistry(t), func(mock pgxmock.PgxPoolIface) {
		expectCensusActive(mock, 100, 2, "hash-order-active",
			schemaledger.Entry{AttrID: 1, Name: "name", ValueType: forma.ValueTypeText},
			schemaledger.Entry{AttrID: 8, Name: "gone", ValueType: forma.ValueTypeText, Retired: true},
			schemaledger.Entry{AttrID: 10, Name: "color", ValueType: forma.ValueTypeText})
		expectCensusActive(mock, 101, 1, censusVisitHash)
	})
	want := "schema order (id 100): the schema directory's declaration is not active generation 2 (its content hash differs); " +
		"the directory does not declare as active color (id 10), which the active generation does, so their records would be counted outside the census"
	if !strings.Contains(err.Error(), want) {
		t.Errorf("refusal missing %q, got %v", want, err)
	}
	if strings.Contains(err.Error(), "gone") || strings.Contains(err.Error(), "schema visit") {
		t.Errorf("only the active attribute the directory lacks is a problem, got %v", err)
	}
}

// TestRunScalarShapeCensusRefusesADocumentNotActive: a declaration holding
// every active attribute can still differ from the active generation in its
// schema document, which the gate does not judge and from which the census
// reads ancestry and unions; a schema without a baseline is refused too.
// Every problem is named.
func TestRunScalarShapeCensusRefusesADocumentNotActive(t *testing.T) {
	err := runCensusExpectingRefusal(t, censusRegistry(t), func(mock pgxmock.PgxPoolIface) {
		expectCensusActive(mock, 100, 3, "hash-order-active",
			schemaledger.Entry{AttrID: 1, Name: "name", ValueType: forma.ValueTypeText})
		mock.ExpectQuery(`SELECT active_generation FROM "schema_registry"`).WithArgs(int16(101)).
			WillReturnRows(pgxmock.NewRows([]string{"active_generation"}).AddRow((*int64)(nil)))
	})
	for _, want := range []string{
		"schema order (id 100): the schema directory's declaration is not active generation 3 (its content hash differs); schema visit",
		"schema visit (id 101) has no active generation (no baseline); run the census on the declarations apply-schema recorded last",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal missing %q, got %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "does not declare as active") {
		t.Errorf("no active attribute is missing here, got %v", err)
	}
}

// TestRunScalarShapeCensusNeedsLoadedHashes: a registry that cannot say
// which declaration it loaded cannot be proven active, so the census does
// not run on it.
func TestRunScalarShapeCensusNeedsLoadedHashes(t *testing.T) {
	plain := censusRegistry(t).(censusHashedRegistry).SchemaRegistry
	err := runCensusExpectingRefusal(t, plain, func(pgxmock.PgxPoolIface) {})
	if !errors.Is(err, errCensusNoLoadedHashes) {
		t.Errorf("want errCensusNoLoadedHashes, got %v", err)
	}
}

// TestRunScalarShapeCensusRefusesASchemaSetThatChanged: the registry loads
// before the census snapshot begins, so a schema registered in between can
// already hold indexed records under a scalar (R3-F1). The census classifies
// only the schemas the registry loaded and would count those records outside
// it, exiting 0; it refuses instead, before it reads the EAV table, naming
// the schema registered since, one unregistered since and one renumbered.
func TestRunScalarShapeCensusRefusesASchemaSetThatChanged(t *testing.T) {
	for _, tc := range []struct {
		name       string
		registered []censusRegisteredSchema
		want       []string
	}{{
		name:       "registered since",
		registered: append(append([]censusRegisteredSchema(nil), censusRegistrySchemas...), censusRegisteredSchema{name: "invoice", id: 102}),
		want: []string{"the registered schemas changed after the registry loaded: schema invoice (id 102) is registered, " +
			"but the registry loaded before the census snapshot does not hold it, so its records would be counted outside the census; run the census again"},
	}, {
		name:       "unregistered and renumbered since",
		registered: []censusRegisteredSchema{{name: "order", id: 103}},
		want: []string{
			"schema order is registered as id 103, but the registry loaded it as id 100",
			"schema visit (id 101), which the registry loaded, is no longer registered",
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			mock, err := pgxmock.NewPool()
			if err != nil {
				t.Fatalf("mock pool: %v", err)
			}
			defer mock.Close()
			mock.ExpectBeginTx(censusTxOptions)
			expectCensusRegistered(mock, tc.registered...)
			mock.ExpectRollback()

			var out strings.Builder
			err = runScalarShapeCensus(context.Background(), mock, censusRegistry(t), censusOpts(), &out)
			var findings *censusFindingsError
			if err == nil || errors.As(err, &findings) {
				t.Fatalf("want the census not performed, got %v\n%s", err, out.String())
			}
			want := append([]string{"census not performed: verify the schemas registered on localhost:5432/forma against the registry loaded from schemas: "}, tc.want...)
			for _, w := range want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("refusal missing %q, got %v", w, err)
				}
			}
			if out.Len() != 0 {
				t.Errorf("a refused census must print no report, got %q", out.String())
			}
			// Neither the ledger nor the EAV table is read.
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}
