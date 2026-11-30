package schemaledger

import (
	"context"
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/dsqllint/corpus"
	"github.com/pashagolub/pgxmock/v4"
)

// TestDSQLCorpusPromotionFence exports the promotion fence's statements
// (#742, fence.go) for the DSQL lint gate (#740), as the aurora-dsql engine
// sends them: no advisory lock, and each control-plane step one conditional
// write of the schema's registry row. They are in the order one promotion
// sends them (the ledger read of which promoted attributes were once
// retired among them), then the steps of an abort, a repair page and an ordinary
// apply, which names the freeze too.
func TestDSQLCorpusPromotionFence(t *testing.T) {
	ctx := context.Background()
	var rec corpus.Recorder
	mock, err := pgxmock.NewConn(pgxmock.QueryMatcherOption(pgxmock.QueryMatcherFunc(rec.MatchPgx)))
	if err != nil {
		t.Fatalf("create mock conn: %v", err)
	}
	t.Cleanup(func() { _ = mock.Close(ctx) })
	const registry, schemaID, generation = "schema_registry", int16(100), int64(4)
	fenceRow := func() *pgxmock.Rows {
		return pgxmock.NewRows([]string{"active_generation", "frozen_at", "freeze_seq", "writer_floor"}).AddRow(generation, int64(0), int64(0), int64(0))
	}
	updated := pgxmock.NewResult("UPDATE", 1)

	mock.ExpectQuery("").WithArgs(schemaID).WillReturnRows(fenceRow())
	mock.ExpectQuery("").WithArgs(schemaID, []int16{1}).WillReturnRows(pgxmock.NewRows([]string{"attr_id"}).AddRow(int16(1)))
	mock.ExpectQuery("").WithArgs(schemaID, generation).WillReturnRows(pgxmock.NewRows([]string{"freeze_seq"}).AddRow(int64(1)))
	mock.ExpectQuery("").WithArgs(schemaID, generation, int64(1)).WillReturnRows(pgxmock.NewRows([]string{"freeze_seq", "frozen_at"}).AddRow(int64(2), int64(1000)))
	mock.ExpectQuery("").WillReturnRows(pgxmock.NewRows([]string{"now"}).AddRow(int64(1000 + DSQLDrainMillis)))
	mock.ExpectExec("").WithArgs(schemaID, generation, int64(2), int64(DSQLDrainMillis)).WillReturnResult(updated)
	mock.ExpectExec("").WithArgs(schemaID, generation+1, generation, int64(2), int64(DSQLDrainMillis)).WillReturnResult(updated)
	mock.ExpectExec("").WithArgs(schemaID, generation+1, "hash", "apply-promotion", "").WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectExec("").WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(),
		pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg()).WillReturnResult(pgxmock.NewResult("INSERT", 1))
	mock.ExpectExec("").WithArgs(schemaID, int64(2)).WillReturnResult(updated)
	mock.ExpectExec("").WithArgs(schemaID).WillReturnResult(updated)
	mock.ExpectExec("").WithArgs(schemaID, generation).WillReturnResult(updated)
	mock.ExpectExec("").WithArgs(schemaID, generation+1, generation).WillReturnResult(updated)
	mock.ExpectExec("").WithArgs(schemaID, generation+1, "hash", "apply-schema", "").WillReturnResult(pgxmock.NewResult("INSERT", 1))

	if err := AdmitWriter(ctx, mock, registry, schemaID, generation, true, false); err != nil {
		t.Fatalf("AdmitWriter: %v", err)
	}
	if retired, err := EverRetired(ctx, mock, registry, schemaID, []int16{1}); err != nil || !retired[1] {
		t.Fatalf("EverRetired = %v, %v", retired, err)
	}
	pending, err := BeginFreeze(ctx, mock, registry, schemaID, generation, false)
	if err != nil {
		t.Fatalf("BeginFreeze: %v", err)
	}
	freeze, err := pending.StartDrain(ctx, mock, registry)
	if err != nil {
		t.Fatalf("StartDrain: %v", err)
	}
	if remaining, err := freeze.DrainRemaining(ctx, mock, DSQLDrainMillis); err != nil || remaining != 0 {
		t.Fatalf("DrainRemaining = %d, %v", remaining, err)
	}
	if err := freeze.Hold(ctx, mock, registry, DSQLDrainMillis); err != nil {
		t.Fatalf("Hold: %v", err)
	}
	entry := Entry{AttrID: 1, Name: "qty", ValueType: forma.ValueTypeInteger, Column: "integer_01", Encoding: forma.MainColumnEncodingDefault}
	promoted := Record{SchemaID: schemaID, From: generation, Hash: "hash", Entries: []Entry{entry}, RecordedBy: "apply-promotion",
		Activates: &freeze, DrainMillis: DSQLDrainMillis}
	if err := Write(ctx, mock, registry, promoted); err != nil {
		t.Fatalf("Write, a promotion: %v", err)
	}
	if lowered, err := freeze.Release(ctx, mock, registry); err != nil || !lowered {
		t.Fatalf("Release = %t, %v", lowered, err)
	}
	if lowered, err := ReleaseAny(ctx, mock, registry, schemaID); err != nil || !lowered {
		t.Fatalf("ReleaseAny = %t, %v", lowered, err)
	}
	if err := HoldGeneration(ctx, mock, registry, schemaID, generation); err != nil {
		t.Fatalf("HoldGeneration: %v", err)
	}
	if err := Write(ctx, mock, registry, Record{SchemaID: schemaID, From: generation, Hash: "hash", RecordedBy: "apply-schema"}); err != nil {
		t.Fatalf("Write, an apply: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("the fence sent other statements than recorded: %v", err)
	}

	statements := make([]corpus.Statement, 0, len(FenceColumns)+14)
	for _, ddl := range FenceStatements(registry) {
		statements = append(statements, corpus.Rendered("internal/schemaledger/ddl.go:fenceColumnDDL", ddl))
	}
	statements = append(statements, rec.Take(t,
		"internal/schemaledger/fence.go:ReadFence",
		"internal/schemaledger/retired.go:EverRetired",
		"internal/schemaledger/fence.go:BeginFreeze",
		"internal/schemaledger/fence.go:PendingFreeze.StartDrain",
		"internal/schemaledger/fence.go:Freeze.DrainRemaining",
		"internal/schemaledger/fence.go:Freeze.Hold",
		"internal/schemaledger/store.go:activatePointer",
		"internal/schemaledger/store.go:Write",
		"internal/schemaledger/store.go:insertEntries",
		"internal/schemaledger/fence.go:release",
		"internal/schemaledger/fence.go:release",
		"internal/schemaledger/fence.go:HoldGeneration",
		"internal/schemaledger/store.go:movePointer",
		"internal/schemaledger/store.go:Write",
	)...)
	corpus.Export(t, corpus.Unit{Name: "internal-schemaledger-promotion-fence", Engine: forma.EngineAuroraDSQL, Statements: statements})
}
