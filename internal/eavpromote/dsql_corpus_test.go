package eavpromote

import (
	"testing"

	"github.com/google/uuid"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/dsqllint/corpus"
)

// TestDSQLCorpus exports the promotion's statements for the DSQL lint gate
// (#740): a page of candidates with and without the cursor, the guard-row
// lock, the read of a page, and the five writes.
func TestDSQLCorpus(t *testing.T) {
	tables := Tables{EntityMain: "entity_main", EAV: "eav_data", ChangeLog: "change_log"}
	target := statusTarget()
	ids := []uuid.UUID{uuid.Nil}
	const file = "internal/eavpromote/sql.go:"
	builders := []struct {
		label string
		build func() (string, []any, error)
	}{
		{file + "BuildCandidatesQuery", func() (string, []any, error) { return BuildCandidatesQuery(tables, target, false, BatchSize, nil) }},
		{file + "BuildCandidatesQuery", func() (string, []any, error) {
			return BuildCandidatesQuery(tables, target, true, BatchSize, &uuid.Nil)
		}},
		{file + "BuildLockStatement", func() (string, []any, error) {
			query, args := BuildLockStatement(tables, target, forma.EngineAuroraDSQL, ids)
			return query, args, nil
		}},
		{file + "BuildRowsQuery", func() (string, []any, error) { return BuildRowsQuery(tables, target, ids) }},
		{file + "BuildSetStatement", func() (string, []any, error) { return BuildSetStatement(tables, target, ids, []string{"open"}, 1) }},
		{file + "BuildClearStatement", func() (string, []any, error) { return BuildClearStatement(tables, target, ids, 1) }},
		{file + "BuildStampStatement", func() (string, []any, error) {
			query, args := BuildStampStatement(tables, target, ids, []int64{1}, []*int64{nil})
			return query, args, nil
		}},
		{file + "BuildTouchStatement", func() (string, []any, error) {
			query, args := BuildTouchStatement(tables, target, ids, 1)
			return query, args, nil
		}},
		{file + "BuildDeleteStatement", func() (string, []any, error) {
			query, args := BuildDeleteStatement(tables, target, ids)
			return query, args, nil
		}},
	}
	var statements []corpus.Statement
	for _, b := range builders {
		query, _, err := b.build()
		if err != nil {
			t.Fatalf("%s: %v", b.label, err)
		}
		statements = append(statements, corpus.Rendered(b.label, query))
	}
	corpus.Export(t, corpus.Unit{Name: "internal-eavpromote", Engine: forma.EngineAuroraDSQL, Statements: statements})
}
