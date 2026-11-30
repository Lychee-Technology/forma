package internal

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/transform"
)

// A retained record is an eav_data record under the id of an attribute bound
// to a main column (transform/retained.go, #742). Two control-plane tools
// move them, one page of rows a transaction (retained_page.go), and both
// judge a row with the functions below:
//
//   - apply-promotion, before the binding is recorded. The attribute is
//     still EAV-only for every process, so the record is its value and
//     nothing reads the column yet: the column is made to hold exactly the
//     record's image (judgePromotion).
//   - repair-retained, on a binding that is already active. Every route
//     reads the column, so a column that holds a value is never overwritten:
//     the record is moved only into a NULL column (judgeRepair).

// RetainedTarget is one bound attribute whose retained records a page
// judges. Meta is the attribute as bound; both tools build it from the
// generation ledger, never from a declaration file.
type RetainedTarget struct {
	Name string
	Meta forma.AttributeMetadata
	// Republish says the ledger records the attribute retired in an earlier
	// generation (schemaledger.EverRetired): a flush while it was retired
	// published its rows without it, so the backfill queues every row that
	// holds a value record of it for the next flush (a promotion only).
	Republish bool
	// Retired says the active generation records the attribute retired (a
	// repair only). No flush exports a retired attribute, and declaring it
	// again is an ordinary apply that republishes nothing, so a repair
	// moves no value into its column: the queued row would be published
	// without it, and the column would answer a value its clean copy lacks
	// once the attribute is declared again (#742).
	Retired bool
}

// RetainedRefusal is one record a page left as it found it.
type RetainedRefusal struct {
	RowID  uuid.UUID
	Target string
	Reason string
}

func (r RetainedRefusal) String() string {
	return fmt.Sprintf("row %s attribute %s: %s", r.RowID, r.Target, r.Reason)
}

// retainedVerdict is what a page does about one target on one row.
type retainedVerdict int

const (
	// retainedNone: no record, and nothing in the column to account for.
	retainedNone retainedVerdict = iota
	// retainedMirrored: the column already holds the record's image.
	retainedMirrored
	// retainedFill: write the record's image into the column.
	retainedFill
	// retainedClear: set NULL a column value the row has no record of.
	retainedClear
	// retainedRefused: leave the row alone and report it.
	retainedRefused
	// retainedConflict: the column holds a value the record differs from, or
	// the record has no image to compare with it (a repair only). The row is
	// left and reported unless the operator resolved the conflict explicitly
	// (RetainedRepairRequest.KeepColumn, KeepRecord).
	retainedConflict
)

// retainedJudgement is a verdict with what carrying it out needs.
type retainedJudgement struct {
	verdict retainedVerdict
	// image is what retainedFill writes, and the record's image of a
	// retainedConflict (nil when it has none).
	image any
	// reason explains retainedRefused.
	reason string
}

func refuseRetained(format string, args ...any) retainedJudgement {
	return retainedJudgement{verdict: retainedRefused, reason: fmt.Sprintf(format, args...)}
}

// retainedOf answers the row's records of target that carry a value. A
// record with every value column NULL is no copy of anything: the EAV-only
// read answers it as absent.
func retainedOf(record *model.PersistentRecord, target RetainedTarget) []model.EAVRecord {
	var held []model.EAVRecord
	for _, stored := range record.OtherAttributes {
		if stored.AttrID == target.Meta.AttributeID && transform.HoldsValue(stored) {
			held = append(held, stored)
		}
	}
	return held
}

// imageOf answers the column image of the row's one record of target, or
// why it has none.
func imageOf(held []model.EAVRecord, target RetainedTarget) (any, string) {
	if len(held) != 1 {
		return nil, fmt.Sprintf("eav_data holds %d records of it, and a main column holds one value", len(held))
	}
	image, err := transform.PromotionImage(held[0], target.Meta)
	if err != nil {
		return nil, err.Error()
	}
	return image, ""
}

// judgePromotion judges target on a row before its binding is recorded.
// The record wins: a column that differs is overwritten, and a column value
// with no record is cleared. The only values such a column can hold are an
// interrupted earlier run's, which a write under the EAV-only declaration
// has since outdated: the ledger refuses to promote onto a column any
// attribute has held (schemaledger, ownership.go). A record with no lossless
// image is refused, and so is its promotion.
func judgePromotion(record *model.PersistentRecord, target RetainedTarget) retainedJudgement {
	column, holds := transform.ColumnValue(record, target.Meta.ColumnBinding)
	held := retainedOf(record, target)
	if len(held) == 0 {
		if holds {
			return retainedJudgement{verdict: retainedClear}
		}
		return retainedJudgement{verdict: retainedNone}
	}
	image, reason := imageOf(held, target)
	if reason != "" {
		return refuseRetained("%s", reason)
	}
	if holds && column == image {
		return retainedJudgement{verdict: retainedMirrored}
	}
	return retainedJudgement{verdict: retainedFill, image: image}
}

// judgeRepair judges target on a row whose binding is active. The column
// wins by default: a record is moved only into a NULL column, and one whose
// value differs from the column's is a conflict, since every route already
// answers the column and nothing says the record is the newer of the two.
// The read refuses such a row (transform/retained.go), so the record stays
// until the operator resolves the conflict. A record under a system-column
// alias has no column to move into.
func judgeRepair(record *model.PersistentRecord, target RetainedTarget) retainedJudgement {
	held := retainedOf(record, target)
	if len(held) == 0 {
		return retainedJudgement{verdict: retainedNone}
	}
	binding := target.Meta.ColumnBinding
	if model.IsSystemColumn(string(binding.ColumnName)) {
		return refuseRetained("it aliases system column %s, which no write reaches; declare it EAV-only again to read the record, "+
			"or delete the record with --discard-aliased", binding.ColumnName)
	}
	image, reason := imageOf(held, target)
	column, holds := transform.ColumnValue(record, binding)
	switch {
	case reason != "" && holds:
		return retainedJudgement{verdict: retainedConflict, reason: fmt.Sprintf("main column %s holds %v and the record has no image "+
			"to compare (%s); --keep-column deletes the record", binding.ColumnName, column, reason)}
	case reason != "":
		return refuseRetained("%s", reason)
	case !holds:
		return retainedJudgement{verdict: retainedFill, image: image}
	case column == image:
		return retainedJudgement{verdict: retainedMirrored}
	}
	return retainedJudgement{verdict: retainedConflict, image: image, reason: fmt.Sprintf("main column %s holds %v and the record holds %v; "+
		"every route refuses the row until --keep-column deletes the record or --keep-record moves its value into the column",
		binding.ColumnName, column, image)}
}

// setColumn sets binding's column to image on record, in the map of the
// column's type.
func setColumn(record *model.PersistentRecord, binding *forma.MainColumnBinding, image any) error {
	column := string(binding.ColumnName)
	switch v := image.(type) {
	case string:
		if record.TextItems == nil {
			record.TextItems = map[string]string{}
		}
		record.TextItems[column] = v
	case int16:
		if record.Int16Items == nil {
			record.Int16Items = map[string]int16{}
		}
		record.Int16Items[column] = v
	case int32:
		if record.Int32Items == nil {
			record.Int32Items = map[string]int32{}
		}
		record.Int32Items[column] = v
	case int64:
		if record.Int64Items == nil {
			record.Int64Items = map[string]int64{}
		}
		record.Int64Items[column] = v
	case float64:
		if record.Float64Items == nil {
			record.Float64Items = map[string]float64{}
		}
		record.Float64Items[column] = v
	case uuid.UUID:
		if record.UUIDItems == nil {
			record.UUIDItems = map[string]uuid.UUID{}
		}
		record.UUIDItems[column] = v
	default:
		return fmt.Errorf("main column %s: unsupported image %v (%T)", column, image, image)
	}
	return nil
}
