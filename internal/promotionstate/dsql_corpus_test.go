package promotionstate

import (
	"testing"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/dsqllint/corpus"
	"github.com/lychee-technology/forma/internal/textcollation"
)

// TestDSQLCorpus exports the statements the promotion state runs on Aurora
// DSQL for the lint gate (#740): the table's DDL in the DSQL form init-db
// renders, without its COLLATE clauses (textcollation.ForEngine), every
// write's state read, and the control plane's freeze, drain, page hold,
// judgement lock, backfill pass, release, activation and mark. The two
// advisory locks are PostgreSQL's only and are not issued on DSQL.
func TestDSQLCorpus(t *testing.T) {
	const registry = "schema_registry"
	const file = "internal/promotionstate/"
	statements := []corpus.Statement{
		corpus.Rendered(file+"promotionstate.go:ddl", textcollation.ForEngine(forma.EngineAuroraDSQL, Statement(registry))),
		corpus.Rendered(file+"promotionstate.go:readSQL", readSQL(registry)),
		corpus.Rendered(file+"fence.go:checkSQL", checkSQL(registry)),
		corpus.Rendered(file+"protocol.go:freezeSQL", freezeSQL(registry)),
		corpus.Rendered(file+"protocol.go:remainingSQL", remainingSQL(registry)),
		corpus.Rendered(file+"protocol.go:backfilledSQL", backfilledSQL(registry)),
		corpus.Rendered(file+"protocol.go:holdSQL", holdSQL(registry)),
		corpus.Rendered(file+"protocol.go:lockSQL", lockSQL(registry)),
		corpus.Rendered(file+"protocol.go:releaseSQL", releaseSQL(registry)),
		corpus.Rendered(file+"protocol.go:activateSQL", activateSQL(registry)),
		corpus.Rendered(file+"protocol.go:markSQL", markSQL(registry)),
	}
	corpus.Export(t, corpus.Unit{Name: "internal-promotionstate", Engine: forma.EngineAuroraDSQL, Statements: statements})
}
