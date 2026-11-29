package schemaledger

import (
	"slices"
	"testing"

	"github.com/lychee-technology/forma"
)

// TestVerificationScopeHoldsEveryEntryALaterGenerationCanDeclareAgain
// (R2-F4): a verification judges every bound entry, retired ones included,
// since declaring one again needs no promotion and carries the mark. It
// leaves out a retired entry the ownership rule keeps retired forever: one
// that shares a column (here x and y on integer_01, recorded one after the
// other) or has a sharer's name. A retired system-column alias stays in.
func TestVerificationScopeHoldsEveryEntryALaterGenerationCanDeclareAgain(t *testing.T) {
	bound := func(id int16, name string, column forma.MainColumn, retired bool) Entry {
		return Entry{AttrID: id, Name: name, ValueType: forma.ValueTypeInteger, Column: column, Encoding: "default", Retired: retired}
	}
	gen := Generation{SchemaID: 1, Number: 4, Entries: []Entry{
		bound(1, "x", forma.MainColumnInteger02, true),
		bound(2, "y", forma.MainColumnInteger01, true),
		bound(3, "kept", forma.MainColumnInteger03, true),
		bound(4, "stamp", forma.MainColumnCreatedAt, true),
		bound(5, "live", forma.MainColumnBigint01, false),
		{AttrID: 6, Name: "free", ValueType: forma.ValueTypeText},
		bound(7, "X", forma.MainColumnBigint02, true),
	}}
	held := Holders{forma.MainColumnInteger01: {{AttrID: 1, Name: "x", Since: 1}, {AttrID: 2, Name: "y", Since: 2}}}
	var got []string
	for _, e := range VerificationScope(gen, held) {
		got = append(got, e.Name)
	}
	if want := []string{"kept", "stamp", "live"}; !slices.Equal(got, want) {
		t.Fatalf("VerificationScope = %v, want %v", got, want)
	}
	if !Binds(Generation{Entries: []Entry{bound(3, "kept", forma.MainColumnInteger03, true)}}, nil) {
		t.Fatal("a generation whose only binding is retired can still hold a retained record")
	}
	if Binds(Generation{Entries: []Entry{gen.Entries[0], gen.Entries[1]}}, held) {
		t.Fatal("a generation whose only bindings are retired sharers binds nothing a later generation can declare again")
	}
}
