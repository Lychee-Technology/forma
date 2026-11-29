package schemaledger

import (
	"errors"
	"fmt"

	"github.com/lychee-technology/forma/internal/promotionstate"
)

// ErrUnverified reports a schema whose active generation binds an attribute
// to a main column but is not verified to hold no eav_data record the
// column does not hold (#742). Every route reads a bound attribute from its
// column alone, so such a record is a value that a release of this change
// would hide, and that an unrelated update would delete; no data-plane
// process starts on it. A deployment upgraded from a release that read
// such a record verifies once, with backfill-promotion --cleanup (and
// --adopt-retained for a value behind a NULL column); apply-schema carries
// the mark from one generation to the next.
var ErrUnverified = errors.New("the active generation is not verified free of retained eav_data records")

// Binds reports a generation that binds an active attribute to a main
// column: the generations an eav_data record can be retained under.
func Binds(gen Generation) bool {
	for _, e := range gen.Entries {
		if !e.Retired && e.Column != "" {
			return true
		}
	}
	return false
}

// Verified reports gen verified: it binds nothing, or state marks it.
func Verified(gen Generation, state promotionstate.State) bool {
	return !Binds(gen) || state.VerifiedGeneration == gen.Number
}

// unverifiedProblem phrases the gate's refusal of an unverified schema.
func unverifiedProblem(label string, gen Generation, state promotionstate.State) string {
	recorded := "no generation is verified"
	if state.VerifiedGeneration != 0 {
		recorded = fmt.Sprintf("generation %d is the last one verified", state.VerifiedGeneration)
	}
	return fmt.Sprintf("%s: active generation %d binds attributes to main columns, and %s free of eav_data records a column does "+
		"not hold, which this release no longer reads; keep the release that recorded it running and run forma-tools "+
		"backfill-promotion --cleanup (with --adopt-retained when it lists a record behind a NULL column), which marks it "+
		"(docs/schema-evolution.md, \"Upgrading past a promotion\")", label, gen.Number, recorded)
}
