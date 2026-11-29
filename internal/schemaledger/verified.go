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

// VerificationScope answers the entries of gen whose eav_data records a
// verification judges against their column: every entry bound to a main
// column, retired ones included (R2-F4). A later generation can declare a
// retired entry again with the same binding, which apply-schema records
// with no promotion and under the verification mark of the generation it
// starts from. From then on every route reads that column alone, so a
// record the retired entry kept behind it must be judged before the mark is
// written, not only while the attribute is active. A retired entry the
// ownership rule lets only stay retired (ownership.go) is left out: an
// attribute that shares a main column, in gen or anywhere in held, or that
// has the folded name of one that does. Its column may hold another
// attribute's values, which its records must not be judged against, and no
// generation declares it active again (#741). A system column holds no
// attribute's values, so a retired alias of one is always in scope.
func VerificationScope(gen Generation, held Holders) []Entry {
	shared := held.including(gen).shared()
	bySharer, names := sharers(shared), sharedNames(shared)
	onlyRetired := func(e Entry) bool {
		if len(bySharer[e.AttrID]) > 0 {
			return true
		}
		holder, ok := names[parquetKey(e.Name)]
		return ok && holder.AttrID != e.AttrID
	}
	var scope []Entry
	for _, e := range gen.Entries {
		if e.Column == "" || (e.Retired && onlyRetired(e)) {
			continue
		}
		scope = append(scope, e)
	}
	return scope
}

// Binds reports a generation an eav_data record can be retained under: one
// whose VerificationScope is not empty.
func Binds(gen Generation, held Holders) bool {
	return len(VerificationScope(gen, held)) > 0
}

// Verified reports gen verified: it binds nothing, or state marks it.
func Verified(gen Generation, held Holders, state promotionstate.State) bool {
	return !Binds(gen, held) || state.VerifiedGeneration == gen.Number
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
