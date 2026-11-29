package eavpromote

import (
	"fmt"

	"github.com/google/uuid"

	"github.com/lychee-technology/forma/internal/model"
	"github.com/lychee-technology/forma/internal/transform"
)

// Kind is how one row's column stands to the attribute's eav_data record.
type Kind int

const (
	// Mirrored: the column holds the record's image, or the row has neither.
	Mirrored Kind = iota
	// Missing: the row has a record and the column is NULL.
	Missing
	// Differs: the row has a record and the column holds another image.
	Differs
	// Stray: the column holds a value and the row has no record.
	Stray
	// Unconvertible: the row's records hold no value one column can take
	// losslessly (transform.PromotionImage), or there is more than one.
	Unconvertible
)

// String names the kind in reports.
func (k Kind) String() string {
	switch k {
	case Mirrored:
		return "mirrored"
	case Missing:
		return "column NULL beside a record"
	case Differs:
		return "column holds another value than the record"
	case Stray:
		return "column holds a value the row has no record of"
	case Unconvertible:
		return "record the column cannot hold losslessly"
	}
	return fmt.Sprintf("kind(%d)", int(k))
}

// Row is what one entity_main row stores for a target: its column's image
// (nil for NULL) and the attribute's eav_data records on it.
type Row struct {
	RowID   uuid.UUID
	Column  any
	Records []model.EAVRecord
}

// Verdict is Judge's answer for one row.
type Verdict struct {
	Row  Row
	Kind Kind
	// Image is the column image of the row's record, for every kind but
	// Stray and Unconvertible.
	Image any
	// Reason says why a row is Unconvertible.
	Reason string
}

// Judge compares a row's column with the image of its one scalar record.
// The image is transform.PromotionImage's, the write path's own image of
// the value the EAV read answers, checked to read back as that value.
// Images compare exactly, so a column holding another image of the same
// value (an rfc3339 image with an offset) is Differs, not Mirrored.
func Judge(t Target, r Row) Verdict {
	v := Verdict{Row: r}
	switch {
	case len(r.Records) == 0 && r.Column == nil:
		v.Kind = Mirrored
		return v
	case len(r.Records) == 0:
		v.Kind = Stray
		return v
	case len(r.Records) > 1:
		v.Kind, v.Reason = Unconvertible, fmt.Sprintf("the row has %d records of the attribute, not one value", len(r.Records))
		return v
	}
	image, err := transform.PromotionImage(r.Records[0], t.Meta)
	if err != nil {
		v.Kind, v.Reason = Unconvertible, err.Error()
		return v
	}
	v.Image = image
	switch {
	case r.Column == nil:
		v.Kind = Missing
	case r.Column == image:
		v.Kind = Mirrored
	default:
		v.Kind = Differs
	}
	return v
}

// Describe renders a verdict's row for a listing.
func (v Verdict) Describe() string {
	s := fmt.Sprintf("row %s: %s", v.Row.RowID, v.Kind)
	if v.Row.Column != nil {
		s += fmt.Sprintf("; column holds %v", v.Row.Column)
	}
	if len(v.Row.Records) == 1 {
		s += "; record holds " + describeRecord(v.Row.Records[0])
	}
	if v.Image != nil && v.Kind != Mirrored {
		s += fmt.Sprintf("; its image is %v", v.Image)
	}
	if v.Reason != "" {
		s += "; " + v.Reason
	}
	return s
}

func describeRecord(r model.EAVRecord) string {
	switch {
	case r.ArrayIndices != "":
		return fmt.Sprintf("array element %q", r.ArrayIndices)
	case r.ValueText != nil && r.ValueNumericRaw != "":
		return fmt.Sprintf("value_text %q and value_numeric %s", *r.ValueText, r.ValueNumericRaw)
	case r.ValueText != nil:
		return fmt.Sprintf("value_text %q", *r.ValueText)
	case r.ValueNumericRaw != "":
		return "value_numeric " + r.ValueNumericRaw
	}
	return "no value"
}
