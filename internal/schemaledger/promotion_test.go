package schemaledger

import (
	"strings"
	"testing"

	"github.com/lychee-technology/forma"
)

// TestPlanApplyNamesAPromotionAndRefusesIt: an EAV-to-bound promotion is a
// change apply-schema never records, and the plan says which tool does.
// Promotions answers it for apply-promotion; RefusalsBesidePromotions is
// empty when the promotion is all that keeps the plan from applying.
func TestPlanApplyNamesAPromotionAndRefusesIt(t *testing.T) {
	active := gen(1, "h1", eav(1, "qty", forma.ValueTypeInteger), eav(2, "note", forma.ValueTypeText))
	plan := PlanApply(active, nil, decl("h2", onColumn(1, "qty", "integer_01"), eav(2, "note", forma.ValueTypeText)))

	refusals := plan.Refusals()
	if len(refusals) != 1 || !strings.Contains(refusals[0], "qty (id 1)") || !strings.Contains(refusals[0], "apply-promotion") {
		t.Fatalf("Refusals = %v, want the promotion of qty, naming apply-promotion", refusals)
	}
	if beside := plan.RefusalsBesidePromotions(); len(beside) != 0 {
		t.Fatalf("RefusalsBesidePromotions = %v, want none", beside)
	}
	promotions := plan.Promotions()
	if len(promotions) != 1 || promotions[0].Old.Column != "" || promotions[0].New.Column != "integer_01" {
		t.Fatalf("Promotions = %+v", promotions)
	}
	if lines := plan.Describe(); len(lines) != 1 || !strings.Contains(lines[0], "[needs apply-promotion]") {
		t.Fatalf("Describe = %v", lines)
	}
}

// TestPlanApplyRefusesAPromotionOntoAColumnTheAttributeLeft: a column an
// attribute held before it became EAV-only may still hold the values it
// wrote there. A backfill fills a column from eav_data and clears what has
// no record, so it could not keep them; the promotion takes a column no
// attribute has held.
func TestPlanApplyRefusesAPromotionOntoAColumnTheAttributeLeft(t *testing.T) {
	const column = forma.MainColumn("integer_01")
	active := gen(3, "h3", eav(1, "qty", forma.ValueTypeInteger))
	held := Holders{column: {holder(1, "qty", 1)}}

	back := PlanApply(active, held, decl("h4", onColumn(1, "qty", column)))
	requireRefusal(t, back, "qty (id 1)", "was recorded on main column integer_01 since generation 1", "no attribute has held")
	if len(back.RefusalsBesidePromotions()) != 1 {
		t.Fatalf("the ownership refusal must stand beside the promotion: %v", back.RefusalsBesidePromotions())
	}

	fresh := PlanApply(active, held, decl("h4", onColumn(1, "qty", "integer_02")))
	if beside := fresh.RefusalsBesidePromotions(); len(beside) != 0 || len(fresh.Promotions()) != 1 {
		t.Fatalf("a promotion onto a column nothing held: refusals %v, promotions %d", beside, len(fresh.Promotions()))
	}
}

// TestAdmitOrdersTheFenceRefusals: a frozen schema refuses every writer, an
// unknown generation is never admitted, and the floor admits its own
// generation.
func TestAdmitOrdersTheFenceRefusals(t *testing.T) {
	cases := []struct {
		name   string
		state  FenceState
		loaded int64
		known  bool
		want   error
	}{
		{"no promotion ever", FenceState{Generation: 4}, 1, true, nil},
		{"no promotion ever, unknown generation", FenceState{Generation: 4}, 0, false, ErrWriterSuperseded},
		{"frozen", FenceState{Generation: 4, FrozenAt: 10, FreezeSeq: 1}, 4, true, ErrWritesFrozen},
		{"frozen, unknown generation", FenceState{Generation: 4, FrozenAt: 10}, 0, false, ErrWritesFrozen},
		{"below the floor", FenceState{Generation: 6, Floor: 5}, 4, true, ErrWriterSuperseded},
		{"at the floor", FenceState{Generation: 6, Floor: 5}, 5, true, nil},
		{"above the floor", FenceState{Generation: 6, Floor: 5}, 6, true, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.state.Admit(9, tc.loaded, tc.known)
			if tc.want == nil && err != nil || tc.want != nil && !strings.Contains(errString(err), tc.want.Error()) {
				t.Fatalf("Admit = %v, want %v", err, tc.want)
			}
		})
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
