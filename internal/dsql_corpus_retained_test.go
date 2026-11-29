package internal

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/dsqllint/corpus"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/pashagolub/pgxmock/v4"
)

// TestDSQLCorpusRetainedRecordPages exports the statements of a
// retained-record page that no other write sends (#742, retained_page.go)
// for the DSQL lint gate (#740): the two row selections, a promotion's
// main-column assignment, and a repair's delete of the records a column
// holds. A page's row locks, its whole-row read and a repair's update of the
// row are the write path's own, exported with it.
func TestDSQLCorpusRetainedRecordPages(t *testing.T) {
	ctx := context.Background()
	var rec corpus.Recorder
	mock, err := pgxmock.NewConn(pgxmock.QueryMatcherOption(pgxmock.QueryMatcherFunc(rec.MatchPgx)))
	if err != nil {
		t.Fatalf("create mock conn: %v", err)
	}
	t.Cleanup(func() { _ = mock.Close(ctx) })
	target := RetainedTarget{Name: "qty", Meta: forma.AttributeMetadata{
		AttributeName: "qty", AttributeID: 2, ValueType: forma.ValueTypeInteger,
		ColumnBinding: &forma.MainColumnBinding{ColumnName: forma.MainColumn("integer_01")},
	}}
	req := RetainedPageRequest{SchemaID: corpusSchemaID, After: uuid.Nil, Limit: MaxRetainedPageRows, Targets: []RetainedTarget{target}}
	rowIDs := func() *pgxmock.Rows { return pgxmock.NewRows([]string{"row_id"}).AddRow(corpusRowA) }

	mock.ExpectBegin()
	mock.ExpectQuery("").WithArgs(anyArgs(3)...).WillReturnRows(rowIDs())
	mock.ExpectQuery("").WithArgs(anyArgs(4)...).WillReturnRows(rowIDs())
	mock.ExpectExec("").WithArgs(anyArgs(3)...).WillReturnResult(pgxmock.NewResult("UPDATE", 1))
	mock.ExpectExec("").WithArgs(anyArgs(3)...).WillReturnResult(pgxmock.NewResult("DELETE", 1))
	tx, err := mock.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := everyRow(ctx, tx, corpusTables, req); err != nil {
		t.Fatalf("everyRow: %v", err)
	}
	if _, err := recordHolders(ctx, tx, corpusTables, req); err != nil {
		t.Fatalf("recordHolders: %v", err)
	}
	row := &model.PersistentRecord{SchemaID: corpusSchemaID, RowID: corpusRowA}
	change := columnChange{}
	change.note(target, retainedJudgement{verdict: retainedFill, image: int32(7)})
	if err := change.write(ctx, tx, corpusTables.EntityMain, row); err != nil {
		t.Fatalf("columnChange.write: %v", err)
	}
	if err := deleteRecordsOf(ctx, tx, corpusTables.EAVData, row, []int16{target.Meta.AttributeID}); err != nil {
		t.Fatalf("deleteRecordsOf: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("the page sent other statements than recorded: %v", err)
	}
	corpus.Export(t, corpus.Unit{Name: "internal-retained-record-pages", Engine: forma.EngineAuroraDSQL, Statements: rec.Take(t,
		"internal/retained_page.go:everyRow",
		"internal/retained_page.go:recordHolders",
		"internal/retained_page.go:columnChange.write",
		"internal/retained_repair.go:deleteRecordsOf",
	)})
}
