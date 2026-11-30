package main

import (
	"context"
	"fmt"
	"sort"

	"github.com/lychee-technology/forma/internal"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/promotion"
	"github.com/lychee-technology/forma/internal/schemameta"
)

// Categories of checkRetainedRecords. Both name the promotion.
const (
	retainedUnheldCategory   = "eav_data records kept from before an EAV-to-bound promotion that the attribute's main column does not hold"
	retainedMirroredCategory = "eav_data records kept from before an EAV-to-bound promotion that the attribute's main column already holds"
)

// checkRetainedRecords reports the eav_data records each schema keeps under
// an attribute its declaration binds to a main column (#742), judged as
// repair-retained judges them (internal.RepairRetainedPage, dry run).
//
// Every route reads such an attribute from its column alone. A record the
// column does not hold is therefore a value no route answers, and each is a
// failure, listed by row with what the column holds instead:
//
//   - behind a NULL column, the whole-row read refuses the row, and with it
//     every update of the row, while the copy a flush published holds NULL.
//     repair-retained moves the record into the column and queues the row;
//   - beside a different column value, every route answers the column, and
//     the record is a write a process on a declaration from before the
//     binding made, or an edit by direct SQL. The next update of the row
//     deletes it;
//   - under a system-column alias, or with no lossless image, it cannot be
//     moved at all.
//
// A record its column already holds is what apply-promotion leaves behind
// for the processes still on the old declaration. It is informational, one
// line a schema: repair-retained --delete-mirrored removes such records once
// no such process is left.
//
// held is the attributes eav_data holds any record under, from the attr_id
// census: only a bound attribute among them has rows to judge, so a schema
// with no retained record costs no query.
func (v schemaConsistencyValidator) checkRetainedRecords(ctx context.Context, cache *schemameta.MetadataCache, held map[recordHolder]bool) ([]validationIssue, error) {
	tables := model.StorageTables{EntityMain: v.widths.entityMainTable, EAVData: v.eavTable}
	var issues []validationIssue
	for _, schemaName := range cache.ListSchemas() {
		schemaID, _ := cache.GetSchemaID(schemaName)
		var targets []internal.RetainedTarget
		for _, target := range boundTargets(cache, schemaName) {
			if held[recordHolder{schemaID, target.Meta.AttributeID}] {
				targets = append(targets, target)
			}
		}
		if len(targets) == 0 {
			continue
		}
		totals, err := promotion.Census(ctx, v.pool, tables, schemaID, targets)
		if err != nil {
			return nil, fmt.Errorf("retained-record census of schema %s: %w", schemaName, err)
		}
		where := fmt.Sprintf("schema=%s schema_id=%d", schemaName, schemaID)
		for _, r := range append(totals.Pending, totals.Listed...) {
			issues = append(issues, validationIssue{category: retainedUnheldCategory + ", in " + v.eavTable, severity: severityError,
				details: fmt.Sprintf("%s attribute=%s row_id=%s: %s", where, r.Target, r.RowID, r.Reason)})
		}
		if more := totals.Filled + totals.Refused - len(totals.Pending) - len(totals.Listed); more > 0 {
			issues = append(issues, validationIssue{category: retainedUnheldCategory + ", in " + v.eavTable, severity: severityError,
				details: fmt.Sprintf("%s: %d more record(s) not listed; repair-retained --dry-run counts a schema's", where, more)})
		}
		if totals.Mirrored > 0 {
			issues = append(issues, validationIssue{category: retainedMirroredCategory + ", in " + v.eavTable, severity: severityInfo,
				details: fmt.Sprintf("%s records=%d; repair-retained --delete-mirrored removes them once every process runs the binding",
					where, totals.Mirrored)})
		}
	}
	return issues, nil
}

// boundTargets answers the attributes schemaName's declaration binds to a
// main column, in attribute-id order.
func boundTargets(cache *schemameta.MetadataCache, schemaName string) []internal.RetainedTarget {
	declared, _ := cache.GetSchemaCache(schemaName)
	var targets []internal.RetainedTarget
	for name, meta := range declared {
		if meta.ColumnBinding == nil || meta.Retired {
			continue
		}
		if meta.AttributeName == "" {
			meta.AttributeName = name
		}
		targets = append(targets, internal.RetainedTarget{Name: name, Meta: meta})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Meta.AttributeID < targets[j].Meta.AttributeID })
	return targets
}
