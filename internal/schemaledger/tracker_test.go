package schemaledger

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lychee-technology/forma/internal/sizeguard"
)

type fakeTracker struct {
	loaded, active int64
	baselined      bool
	omitted        []string
}

func (f fakeTracker) OmittedAttributes(int16) []string { return f.omitted }

func (f fakeTracker) LoadedGeneration(int16) (int64, bool) { return f.loaded, f.loaded != 0 }

func (f fakeTracker) ActiveGeneration(context.Context, int16) (int64, bool, error) {
	return f.active, f.baselined, nil
}

func TestRequireUnchanged(t *testing.T) {
	ctx := context.Background()
	if err := RequireUnchanged(ctx, fakeTracker{loaded: 3, active: 3, baselined: true}, 9); err != nil {
		t.Fatalf("an unchanged generation must pass, got %v", err)
	}
	if err := RequireUnchanged(ctx, fakeTracker{loaded: 3, active: 4, baselined: true}, 9); !errors.Is(err, ErrGenerationChanged) {
		t.Fatalf("a moved generation = %v, want ErrGenerationChanged", err)
	}
	if err := RequireUnchanged(ctx, fakeTracker{loaded: 3}, 9); !errors.Is(err, ErrGenerationChanged) {
		t.Fatalf("a cleared pointer = %v, want ErrGenerationChanged", err)
	}
	if err := RequireUnchanged(ctx, fakeTracker{active: 3, baselined: true}, 9); err == nil {
		t.Fatal("a schema the gate never admitted must not pass")
	}
	if err := RequireUnchanged(ctx, struct{}{}, 9); err != nil {
		t.Fatalf("a registry without a ledger has nothing to check, got %v", err)
	}
}

// TestRequireExportableRefusesAnIncompleteDeclaration (R2-F1 of #742's
// round 2): a declaration on the active generation that omits one of its
// active attributes is not exportable, though RequireUnchanged passes.
func TestRequireExportableRefusesAnIncompleteDeclaration(t *testing.T) {
	ctx := context.Background()
	complete := fakeTracker{loaded: 3, active: 3, baselined: true}
	if err := RequireExportable(ctx, complete, 9); err != nil {
		t.Fatalf("a complete declaration on the active generation must pass, got %v", err)
	}
	incomplete := complete
	incomplete.omitted = []string{"attribute qty (id 2) is active in generation 3 and not declared"}
	if err := RequireUnchanged(ctx, incomplete, 9); err != nil {
		t.Fatalf("RequireUnchanged judges the generation only, got %v", err)
	}
	err := RequireExportable(ctx, incomplete, 9)
	if !errors.Is(err, ErrDeclarationIncomplete) || !strings.Contains(err.Error(), "qty") {
		t.Fatalf("an incomplete declaration = %v, want ErrDeclarationIncomplete naming qty", err)
	}
	moved := incomplete
	moved.active = 4
	if err := RequireExportable(ctx, moved, 9); !errors.Is(err, ErrGenerationChanged) {
		t.Fatalf("a moved generation = %v, want ErrGenerationChanged first", err)
	}
	if err := RequireExportable(ctx, struct{}{}, 9); err != nil {
		t.Fatalf("a registry without a ledger is the caller's to check, got %v", err)
	}
}

// TestOmittedNamesEveryActiveAttributeTheDeclarationDoesNotHoldActive: an
// attribute the generation holds active is omitted when the declaration
// lacks it or holds it retired; one the generation retires never is.
func TestOmittedNamesEveryActiveAttributeTheDeclarationDoesNotHoldActive(t *testing.T) {
	gen := Generation{SchemaID: 9, Number: 3, Entries: []Entry{
		{AttrID: 1, Name: "sku", ValueType: "text", Column: "text_01", Encoding: "default"},
		{AttrID: 2, Name: "qty", ValueType: "integer", Column: "integer_01", Encoding: "default"},
		{AttrID: 3, Name: "note", ValueType: "text"},
		{AttrID: 4, Name: "old", ValueType: "text", Retired: true},
	}}
	complete := Declaration{SchemaID: 9, Entries: gen.Entries[:3]}
	if got := Omitted(complete, gen); len(got) != 0 {
		t.Fatalf("a declaration of every active attribute omits %v, want nothing", got)
	}
	stale := Declaration{SchemaID: 9, Entries: []Entry{gen.Entries[0], {AttrID: 3, Name: "note", ValueType: "text", Retired: true}}}
	got := strings.Join(Omitted(stale, gen), "\n")
	if !strings.Contains(got, "qty (id 2") || !strings.Contains(got, "not declared") ||
		!strings.Contains(got, "note (id 3") || !strings.Contains(got, "declared retired") || strings.Contains(got, "old") {
		t.Fatalf("a declaration lacking qty and retiring note omits:\n%s", got)
	}
	if problems := Contained(stale, gen); len(problems) != 0 {
		t.Fatalf("the gate must still admit the stale declaration, got %v", problems)
	}
}

// TestPackageFilesStayWithinFileSizeLimit keeps every file in the package,
// sources and tests alike, under the 500-line cap from coding-standard.md.
func TestPackageFilesStayWithinFileSizeLimit(t *testing.T) {
	sizeguard.Check(t, sizeguard.IncludeTests)
}
