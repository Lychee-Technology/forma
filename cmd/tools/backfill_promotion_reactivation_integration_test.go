package main

import (
	"errors"
	"testing"

	"github.com/lychee-technology/forma/internal/schemaledger"
)

// TestUpgradeRepairCoversARetiredBoundAttributeBeforeItIsDeclaredAgain
// (R2-F4): an earlier release promoted status with no backfill, which left
// a record behind its NULL column, then retired it. Declaring it again
// with the same binding is no promotion, and the apply carries the
// verification mark of the generation it starts from. So the repair that
// verifies the upgraded generation must judge the retired attribute's
// records too. It keeps and lists the record until --adopt-retained moves it
// into the column, and only then marks the generation. The apply that
// declares status again carries a mark that covers it, and the column holds
// the value the earlier release read.
func TestUpgradeRepairCoversARetiredBoundAttributeBeforeItIsDeclaredAgain(t *testing.T) {
	lt := newPromotionTarget(t)
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("legacy"), nil)
	lt.recordAsEarlierRelease(t, nil, promotionAfter...)
	retired := []string{boundAttr("name", 1, "text", "text_01"), boundAttr("qty", 2, "integer", "integer_01"),
		retiredAttr("status", 3, "text", "text_02")}
	lt.recordAsEarlierReleaseFrom(t, 2, nil, retired...)

	out, err := lt.cleanup(t, false, false)
	if err == nil {
		t.Fatalf("the repair must keep the retired attribute's record behind its NULL column\n%s", out)
	}
	requireContains(t, "repair", out, "attribute status (id 3) column text_02")
	if s := lt.state(t); s.VerifiedGeneration == 3 {
		t.Fatalf("a repair that skipped the retired attribute's record verified generation 3: %+v", s)
	}
	if err := lt.startOn(t, retired...); !errors.Is(err, schemaledger.ErrUnverified) {
		t.Fatalf("start before the retired attribute is repaired = %v, want ErrUnverified", err)
	}

	out, err = lt.cleanup(t, false, true)
	if err != nil {
		t.Fatalf("repair with --adopt-retained: %v\n%s", err, out)
	}
	requireContains(t, "repair", out, "generation 3 is verified")
	if got := lt.column(t, row, "text_02"); got != "legacy" {
		t.Fatalf("text_02 = %q after the repair, want the record's value", got)
	}
	if n := len(lt.records(t, 3)); n != 0 {
		t.Fatalf("the repair left %d record(s) of status", n)
	}

	lt.declare(t, promotionAfter...)
	lt.requireRecorded(t, 4)
	if s := lt.state(t); s.VerifiedGeneration != 4 || s.Frozen() {
		t.Fatalf("declaring status again must carry the verified mark and fence nothing: %+v", s)
	}
	if err := lt.startOn(t, promotionAfter...); err != nil {
		t.Fatalf("start on the declaration that declares status again: %v", err)
	}
	if got := lt.column(t, row, "text_02"); got != "legacy" {
		t.Fatalf("text_02 = %q after status is declared again", got)
	}
}
