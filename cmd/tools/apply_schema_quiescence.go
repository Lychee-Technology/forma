package main

import (
	"flag"
	"fmt"
	"sort"
	"strings"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/schemaledger"
)

// registerWritersStoppedFlag registers --writers-stopped, the operator's
// acknowledgement that every writer of the named schemas is stopped (#741).
// It is repeatable and takes a comma-separated list.
func registerWritersStoppedFlag(flags *flag.FlagSet, opts *ledgerToolOptions) {
	flags.Func("writers-stopped", "Schema(s), comma-separated or repeated, whose every writer you have stopped: required for a "+
		"declaration that repairs a main-column conflict or binds an attribute to a main column another one held", func(v string) error {
		for _, name := range strings.Split(v, ",") {
			name = strings.TrimSpace(name)
			if name == "" {
				return fmt.Errorf("--writers-stopped names an empty schema")
			}
			if opts.writersStopped == nil {
				opts.writersStopped = make(map[string]bool)
			}
			opts.writersStopped[name] = true
		}
		return nil
	})
}

// movedColumns answers every main column plan moves from one attribute to
// another, by a repair or a handover, ordered and once each.
func movedColumns(plan schemaledger.Plan) []string {
	seen := make(map[forma.MainColumn]bool)
	for _, r := range plan.Repairs {
		seen[r.Column] = true
	}
	for _, h := range plan.Handovers {
		seen[h.Column] = true
	}
	columns := make([]string, 0, len(seen))
	for c := range seen {
		columns = append(columns, string(c))
	}
	sort.Strings(columns)
	return columns
}

// unacknowledgedColumnMoves refuses a plan that moves a main column from one
// attribute to another unless the operator named its schema in
// --writers-stopped (#741, R2-F1). Counting the column's values proves only
// that it held none when counted: a writer already running keeps the
// declaration it started on, since the generation gate checks a process only
// at start-up, and it can store a former owner's value in the column at any
// moment, before or after the apply is recorded. Nothing records whose that
// value is, so it would read as the new owner's. No query can rule such a
// writer out, so apply-schema requires the operator's word that none runs,
// even when the count is zero.
func unacknowledgedColumnMoves(plan schemaledger.Plan, writersStopped map[string]bool) []string {
	columns := movedColumns(plan)
	if len(columns) == 0 || writersStopped[plan.SchemaName] {
		return nil
	}
	return []string{fmt.Sprintf("schema %s (id %d): this apply moves main column %s from one attribute to another, which "+
		"apply-schema records only once every writer of the schema is stopped, whatever the count of stored values: a process "+
		"already running keeps the declaration it started on (the generation gate checks it only at start-up) and can store "+
		"a former owner's value there at any time, before or after this apply is recorded, where it would read as the new "+
		"owner's. Stop every process that writes schema %s and keep them stopped until the apply is recorded; then apply again "+
		"with --writers-stopped %s", plan.SchemaName, plan.SchemaID, strings.Join(columns, ", "), plan.SchemaName, plan.SchemaName)}
}

// columnMoveRestarts answers, for each recorded plan that moved a main
// column, how its stopped writers may start again: only on the declaration
// the apply recorded, which the generation gate admits, and after a repair
// only once the staying attribute's saved values are back.
func columnMoveRestarts(plans []schemaledger.Plan) []string {
	var out []string
	for _, plan := range plans {
		columns := movedColumns(plan)
		if plan.Unchanged() || len(columns) == 0 {
			continue
		}
		line := fmt.Sprintf("Schema %s: generation %d moves main column %s to another attribute; ", plan.SchemaName,
			plan.From+1, strings.Join(columns, ", "))
		if len(plan.Repairs) > 0 {
			line += "restore the saved values of the attribute that stays before any writer starts, and "
		}
		out = append(out, line+"start the writers only on the declaration this apply recorded")
	}
	return out
}
