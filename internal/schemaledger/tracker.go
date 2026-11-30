package schemaledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrGenerationChanged reports a schema whose active generation moved while
// a process ran on the one it started with.
var ErrGenerationChanged = errors.New("the active generation changed during the run")

// Tracker is implemented by a schema registry the gate admitted: it knows
// the generation each schema started on and can read the active one again.
type Tracker interface {
	// LoadedGeneration answers the generation schemaID started on.
	LoadedGeneration(schemaID int16) (int64, bool)
	// ActiveGeneration reads schemaID's active generation again.
	ActiveGeneration(ctx context.Context, schemaID int16) (int64, bool, error)
	// OmittedAttributes names each attribute the generation schemaID
	// started on holds active that the loaded declaration does not hold
	// active (Omitted), as the gate found it.
	OmittedAttributes(schemaID int16) []string
}

// ErrDeclarationIncomplete refuses an export through a declaration that
// does not hold every attribute its schema's active generation holds active
// (Omitted, #742). The generation it runs on is no proof that it carries
// the attribute: the gate admits a declaration older than an addition, a
// re-declaration or a promotion, and labels it with the generation it is
// contained in.
var ErrDeclarationIncomplete = errors.New("the declaration does not hold every active attribute of its generation")

// RequireExportable is RequireUnchanged, and refuses, with
// ErrDeclarationIncomplete, a registry whose declaration of schemaID omits
// an attribute the generation it started on holds active. cdc-flush and
// cdc-init call it before a run's first export of the schema and before
// each export is staged: a flush through such a declaration would publish
// each row without the attribute and mark it flushed. The generation is the
// one RequireUnchanged has just found still active, and a generation's
// entries never change, so what the gate found is still what it holds. A
// registry that is not a Tracker is checked by the caller.
func RequireExportable(ctx context.Context, registry any, schemaID int16) error {
	if err := RequireUnchanged(ctx, registry, schemaID); err != nil {
		return err
	}
	tracker, ok := registry.(Tracker)
	if !ok {
		return nil
	}
	if omitted := tracker.OmittedAttributes(schemaID); len(omitted) > 0 {
		return fmt.Errorf("schema id %d: %s; a flush through this declaration would publish its rows without them and mark "+
			"them flushed. Run the CDC process on the declaration apply-schema or apply-promotion recorded: %w",
			schemaID, strings.Join(omitted, "; "), ErrDeclarationIncomplete)
	}
	return nil
}

// RequireUnchanged answers ErrGenerationChanged when schemaID's active
// generation is no longer the one registry started on. cdc-flush and cdc-init
// call it after a batch's export and before the batch leaves _tmp: the export
// wrote stored values through the run's own declared types, and a generation
// recorded meanwhile can admit values those types cannot hold (1001.5 exports
// as SMALLINT 1002 under smallint after smallint to numeric). A registry that
// is not a Tracker (directory mode, or a caller's own) has no ledger, so
// nothing is checked.
func RequireUnchanged(ctx context.Context, registry any, schemaID int16) error {
	tracker, ok := registry.(Tracker)
	if !ok {
		return nil
	}
	loaded, ok := tracker.LoadedGeneration(schemaID)
	if !ok {
		return fmt.Errorf("schema id %d was not admitted by the generation gate at start", schemaID)
	}
	current, ok, err := tracker.ActiveGeneration(ctx, schemaID)
	if err != nil {
		return fmt.Errorf("failed to re-read the active generation of schema id %d: %w", schemaID, err)
	}
	if !ok {
		return fmt.Errorf("schema id %d started on generation %d but now has no active generation: %w",
			schemaID, loaded, ErrGenerationChanged)
	}
	if current != loaded {
		return fmt.Errorf("schema id %d started on generation %d but generation %d is now active; "+
			"restart on the new declaration: %w", schemaID, loaded, current, ErrGenerationChanged)
	}
	return nil
}
