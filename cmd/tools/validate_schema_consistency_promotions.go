package main

import (
	"context"
	"fmt"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/eavpromote"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// boundTargets answers, per schema id and attribute id, each scalar
// attribute the declaration binds to a main column, a system column alias
// included (eavpromote.Aliased).
func boundTargets(cache *schemameta.MetadataCache) map[int16]map[int16]eavpromote.Target {
	out := make(map[int16]map[int16]eavpromote.Target)
	for _, schemaName := range cache.ListSchemas() {
		schemaID, ok := cache.GetSchemaID(schemaName)
		if !ok {
			continue
		}
		schemaCache, ok := cache.GetSchemaCache(schemaName)
		if !ok {
			continue
		}
		for name, meta := range schemaCache {
			b := meta.ColumnBinding
			if b == nil || meta.ValueType == forma.ValueTypeList || !model.IsMainTableColumn(string(b.ColumnName)) {
				continue
			}
			if meta.AttributeName == "" {
				meta.AttributeName = name
			}
			if out[schemaID] == nil {
				out[schemaID] = make(map[int16]eavpromote.Target)
			}
			out[schemaID][meta.AttributeID] = eavpromote.Target{SchemaName: schemaName, SchemaID: schemaID, Meta: meta}
		}
	}
	return out
}

// Retained-record categories (#742). Every route reads a column-bound
// attribute from its column alone, so an eav_data record under its id is
// served by none: one its column holds is only left to remove, and any
// other is a value the tiers do not agree with, from an EAV-to-bound
// promotion not yet backfilled, or written after the promotion by a process
// still on the EAV-only declaration.
const (
	retainedHeldCategory = "eav_data records of column-bound attributes that their column holds, kept from an EAV-to-bound promotion " +
		"(backfill-promotion --cleanup removes them)"
	retainedLostCategory = "eav_data records of column-bound attributes that their column does not hold, from an EAV-to-bound promotion " +
		"not yet backfilled or written after it by a process on the EAV-only declaration; once the binding is active no route serves them " +
		"(backfill-promotion, docs/schema-evolution.md \"EAV-to-bound promotion\")"
	retainedAliasCategory = "eav_data records of attributes bound to a system column, kept from a generation that recorded the attribute " +
		"EAV-only; the system column holds the row's own value, so no route serves them and no backfill can move them, and apply-schema " +
		"now refuses that binding (docs/schema-evolution.md \"EAV-to-bound promotion\")"
)

// checkRetainedRecords judges each column-bound attribute that has eav_data
// records as backfill-promotion --cleanup would: a record the column holds
// is informational, and every other one fails, listed by row.
func (v schemaConsistencyValidator) checkRetainedRecords(ctx context.Context, targets []eavpromote.Target) ([]validationIssue, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	if v.widths.entityMainTable == "" {
		return nil, fmt.Errorf("retained eav_data records of column-bound attributes: no entity main table is configured (--entity-main-table); "+
			"%s has records to judge against its column", targets[0])
	}
	tables := eavpromote.Tables{EntityMain: v.widths.entityMainTable, EAV: v.eavTable}
	var issues []validationIssue
	for _, t := range targets {
		if eavpromote.IsAliased(t.Meta) {
			aliasIssues, err := v.checkAliasRecords(ctx, tables, t)
			if err != nil {
				return nil, err
			}
			issues = append(issues, aliasIssues...)
			continue
		}
		report, err := eavpromote.Retained(ctx, v.pool, tables, t)
		if err != nil {
			return nil, fmt.Errorf("judge the retained eav_data records of %s: %w", t, err)
		}
		label := fmt.Sprintf("schema=%s schema_id=%d attr_id=%d attribute=%s column=%s", t.SchemaName, t.SchemaID,
			t.Meta.AttributeID, t.Meta.AttributeName, t.Meta.ColumnBinding.ColumnName)
		if n := report.Judged[eavpromote.Mirrored]; n > 0 {
			issues = append(issues, validationIssue{category: retainedHeldCategory + " in " + v.eavTable,
				details: fmt.Sprintf("%s rows=%d", label, n), severity: severityInfo})
		}
		for _, k := range eavpromote.Kinds {
			listed := report.Listed[k]
			for _, verdict := range listed {
				issues = append(issues, validationIssue{category: retainedLostCategory + " in " + v.eavTable,
					details: label + " " + verdict.Describe()})
			}
			if more := report.Judged[k] - int64(len(listed)); more > 0 && len(listed) > 0 {
				issues = append(issues, validationIssue{category: retainedLostCategory + " in " + v.eavTable,
					details: fmt.Sprintf("%s and %d more row(s): %s", label, more, k)})
			}
		}
	}
	return issues, nil
}

// checkAliasRecords reports, by row, every eav_data record of an attribute
// bound to a system column: each is a failure (eavpromote.Aliased).
func (v schemaConsistencyValidator) checkAliasRecords(ctx context.Context, tables eavpromote.Tables, t eavpromote.Target) ([]validationIssue, error) {
	report, err := eavpromote.AliasRecords(ctx, v.pool, tables, t)
	if err != nil {
		return nil, fmt.Errorf("judge the retained eav_data records of %s: %w", t, err)
	}
	label := fmt.Sprintf("schema=%s schema_id=%d attr_id=%d attribute=%s column=%s", t.SchemaName, t.SchemaID,
		t.Meta.AttributeID, t.Meta.AttributeName, t.Meta.ColumnBinding.ColumnName)
	var issues []validationIssue
	for _, id := range report.Listed {
		issues = append(issues, validationIssue{category: retainedAliasCategory + " in " + v.eavTable, details: fmt.Sprintf("%s row %s", label, id)})
	}
	if more := report.Rows - int64(len(report.Listed)); more > 0 {
		issues = append(issues, validationIssue{category: retainedAliasCategory + " in " + v.eavTable,
			details: fmt.Sprintf("%s and %d more row(s)", label, more)})
	}
	return issues, nil
}
