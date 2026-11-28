package main

import (
	"flag"
	"io"
	"strings"
	"testing"

	"github.com/lychee-technology/forma/internal/schemaledger"
)

func quiescencePlan() schemaledger.Plan {
	y := schemaledger.Entry{AttrID: 2, Name: "y", Column: "integer_01"}
	x := schemaledger.Entry{AttrID: 1, Name: "x", Column: "integer_01"}
	return schemaledger.Plan{SchemaName: "orders", SchemaID: 100, From: 3, Hash: "h",
		Handovers: []schemaledger.ColumnHandover{{Column: "integer_01", Taker: y, Former: []schemaledger.Entry{x}}}}
}

// TestUnacknowledgedColumnMovesRefusesWithoutStoppedWriters: a handover is
// refused by itself, before any count, unless the operator names the schema
// in --writers-stopped (#741, R2-F1). An empty column proves nothing about a
// writer still running on the former owner's declaration.
func TestUnacknowledgedColumnMovesRefusesWithoutStoppedWriters(t *testing.T) {
	plan := quiescencePlan()
	got := unacknowledgedColumnMoves(plan, nil)
	if len(got) != 1 {
		t.Fatalf("refusals = %q, want one", got)
	}
	for _, want := range []string{"schema orders (id 100)", "main column integer_01", "whatever the count",
		"already running", "after this apply is recorded", "--writers-stopped orders"} {
		if !strings.Contains(got[0], want) {
			t.Fatalf("refusal lacks %q: %s", want, got[0])
		}
	}
	if got := unacknowledgedColumnMoves(plan, map[string]bool{"other": true}); len(got) != 1 {
		t.Fatalf("another schema's acknowledgement admitted orders: %q", got)
	}
	if got := unacknowledgedColumnMoves(plan, map[string]bool{"orders": true}); len(got) != 0 {
		t.Fatalf("acknowledged handover refused: %q", got)
	}
	if got := unacknowledgedColumnMoves(schemaledger.Plan{SchemaName: "orders", Hash: "h"}, nil); len(got) != 0 {
		t.Fatalf("a plan moving no column needs no acknowledgement: %q", got)
	}

	repair := schemaledger.Plan{SchemaName: "orders", SchemaID: 100, From: 2, Hash: "h",
		Repairs: []schemaledger.ColumnConflict{{Column: "integer_01"}}}
	if got := unacknowledgedColumnMoves(repair, nil); len(got) != 1 || !strings.Contains(got[0], "integer_01") {
		t.Fatalf("repair refusals = %q, want one naming integer_01", got)
	}
}

func TestColumnMoveRestartsNamesTheRecordedDeclaration(t *testing.T) {
	repair := schemaledger.Plan{SchemaName: "orders", SchemaID: 100, From: 2, Hash: "h",
		Repairs: []schemaledger.ColumnConflict{{Column: "integer_01"}}}
	got := columnMoveRestarts([]schemaledger.Plan{quiescencePlan(), repair, {SchemaName: "unchanged"}})
	if len(got) != 2 {
		t.Fatalf("restarts = %q, want one per plan that moves a column", got)
	}
	if !strings.Contains(got[0], "generation 4 moves main column integer_01") ||
		!strings.Contains(got[0], "only on the declaration this apply recorded") || strings.Contains(got[0], "restore") {
		t.Fatalf("handover restart = %s", got[0])
	}
	if !strings.Contains(got[1], "restore the saved values of the attribute that stays before any writer starts") {
		t.Fatalf("repair restart = %s", got[1])
	}
}

func TestWritersStoppedFlagCollectsSchemas(t *testing.T) {
	var opts ledgerToolOptions
	flags := flag.NewFlagSet("apply-schema", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	registerWritersStoppedFlag(flags, &opts)
	if err := flags.Parse([]string{"--writers-stopped", "orders, contact", "--writers-stopped=items"}); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(opts.writersStopped) != 3 || !opts.writersStopped["orders"] || !opts.writersStopped["contact"] || !opts.writersStopped["items"] {
		t.Fatalf("writersStopped = %v", opts.writersStopped)
	}
	if err := flags.Parse([]string{"--writers-stopped", "orders,"}); err == nil {
		t.Fatal("an empty schema name must be refused")
	}
}
