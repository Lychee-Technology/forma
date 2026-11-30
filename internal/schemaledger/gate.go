package schemaledger

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lychee-technology/forma"
)

// ErrNotActive reports a process whose declaration the ledger does not
// hold as active: it refuses to start.
var ErrNotActive = errors.New("the declaration is not the active generation")

// ErrColumnConflict reports an attribute that shares a main column (#741):
// the ledger has recorded the column for it and for a different attribute,
// at the same time or one after the other, or an attribute has the folded
// parquet name of a different attribute that does. No process starts while
// the active generation records such an attribute as active, whatever it
// declares, nor on a declaration that holds one as active, until
// apply-schema records a generation that retires every one of them.
var ErrColumnConflict = errors.New("an attribute shares a main column with another attribute")

// Contained answers why decl cannot run against the active generation, and
// nothing when it can. Every attribute decl holds, retired ones included,
// must be in the active generation under the same id with the same name,
// valueType, items_type and binding. Lacking an attribute the generation
// holds is allowed, since that is a process older than an addition; so is a
// differing retired flag, since a removal is not a type change.
func Contained(decl Declaration, active Generation) []string {
	recorded := active.entryByID()
	var problems []string
	for _, e := range decl.Entries {
		old, ok := recorded[e.AttrID]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("attribute %s (id %d) is declared but not in active generation %d",
				e.Name, e.AttrID, active.Number))
		case old.Name != e.Name:
			problems = append(problems, fmt.Sprintf("attribute id %d is declared as %s but active generation %d records it as %s",
				e.AttrID, e.Name, active.Number, old.Name))
		case !old.sameType(e) || !old.sameBinding(e):
			problems = append(problems, fmt.Sprintf("attribute %s (id %d) is declared as %s but active generation %d records %s",
				e.Name, e.AttrID, e.describe(), active.Number, old.describe()))
		}
	}
	return problems
}

// Omitted names each attribute active holds active that decl does not:
// one it lacks, or holds retired. Contained has already judged every
// attribute decl does hold, so a declaration Contained admits and Omitted
// finds nothing in holds exactly the active attributes of active, each with
// its recorded type and storage.
//
// A writer may run on such a declaration: it writes nothing of the
// attribute, and every value the attribute has stays where the active
// generation stores it. An exporter may not (#742): a flush through it
// publishes each row it exports without the attribute and marks the row
// flushed, so the copy lacks a value OLTP still answers, whether the
// attribute is new, declared again after a retirement, or bound by an
// EAV-to-bound promotion and written to its column since.
func Omitted(decl Declaration, active Generation) []string {
	declared := make(map[int16]Entry, len(decl.Entries))
	for _, e := range decl.Entries {
		declared[e.AttrID] = e
	}
	var omitted []string
	for _, e := range active.Entries {
		if e.Retired {
			continue
		}
		d, ok := declared[e.AttrID]
		switch {
		case !ok:
			omitted = append(omitted, fmt.Sprintf("attribute %s (id %d, %s) is active in generation %d and not declared",
				e.Name, e.AttrID, e.describe(), active.Number))
		case d.Retired:
			omitted = append(omitted, fmt.Sprintf("attribute %s (id %d, %s) is active in generation %d and declared retired",
				e.Name, e.AttrID, e.describe(), active.Number))
		}
	}
	return omitted
}

// Gate checks each declaration a data-plane process loaded against its
// schema's active generation, read for every schema in one query, and
// answers the generation each schema runs on. It refuses, naming every
// failing schema, when a schema has no baseline, when Contained finds a
// problem, or when the active generation or the declaration holds as active
// an attribute that shares a main column, or one under the folded parquet
// name of a different attribute that does (ownership.go). That is judged
// against every binding the schema's ledger has recorded, read for every
// schema in a second query: a declaration cannot show it, since the entry
// it lacks may be the other one, and nor can the active generation, since
// the other one may have left the column in an earlier generation.
func Gate(ctx context.Context, q Querier, registry string, decls []Declaration) (map[int16]int64, error) {
	admitted, err := Admit(ctx, q, registry, decls)
	if err != nil {
		return nil, err
	}
	loaded := make(map[int16]int64, len(admitted))
	for id, a := range admitted {
		loaded[id] = a.Generation
	}
	return loaded, nil
}

// Admission is what the gate admitted a schema's declaration on.
type Admission struct {
	// Generation is the active generation the declaration runs on.
	Generation int64
	// Omitted names each attribute Generation holds active that the
	// declaration does not hold active (Omitted). Gate admits such a
	// declaration, a process older than an addition or a re-declaration;
	// an exporter refuses it (#742).
	Omitted []string
}

// Admit is Gate, answering with each admitted schema what its declaration
// omits of the generation it runs on.
func Admit(ctx context.Context, q Querier, registry string, decls []Declaration) (map[int16]Admission, error) {
	active, err := readAllActive(ctx, q, registry)
	if err != nil {
		return nil, err
	}
	held, err := readAllHolders(ctx, q, registry)
	if err != nil {
		return nil, err
	}
	loaded := make(map[int16]Admission, len(decls))
	var refusals, conflicts []string
	for _, decl := range sortedDeclarations(decls) {
		gen, ok := active[decl.SchemaID]
		label := fmt.Sprintf("schema %s (id %d)", decl.SchemaName, decl.SchemaID)
		if !ok {
			refusals = append(refusals, label+": has no active generation (no baseline); run baseline-schema")
			continue
		}
		shared := sharingProblems(gen, held[decl.SchemaID], decl)
		if len(shared) > 0 {
			conflicts = append(conflicts, label+": "+strings.Join(shared, "; ")+
				"; such an attribute may read values another attribute wrote, and only runs retired. Run apply-schema, "+
				"which names every attribute to retire, apply that repair, and start every process on the repaired declaration")
		}
		problems := Contained(decl, gen)
		if len(problems) > 0 {
			refusals = append(refusals, label+": "+strings.Join(problems, "; ")+
				"; deploy the declaration apply-schema recorded, or apply this one first")
		}
		if len(shared) == 0 && len(problems) == 0 {
			loaded[decl.SchemaID] = Admission{Generation: gen.Number, Omitted: Omitted(decl, gen)}
		}
	}
	if err := gateError(refusals, conflicts); err != nil {
		return nil, fmt.Errorf("schema registry table %s: %w", registry, err)
	}
	return loaded, nil
}

// gateError answers the gate's refusal, one sentinel per kind found.
func gateError(refusals, conflicts []string) error {
	var kinds []error
	if len(refusals) > 0 {
		kinds = append(kinds, fmt.Errorf("%w:\n  %s", ErrNotActive, strings.Join(refusals, "\n  ")))
	}
	if len(conflicts) > 0 {
		kinds = append(kinds, fmt.Errorf("%w:\n  %s", ErrColumnConflict, strings.Join(conflicts, "\n  ")))
	}
	return errors.Join(kinds...)
}

func sortedDeclarations(decls []Declaration) []Declaration {
	out := append([]Declaration(nil), decls...)
	sort.Slice(out, func(i, j int) bool { return out[i].SchemaID < out[j].SchemaID })
	return out
}

// readAllActive reads every baselined schema's active generation. A schema
// with no baseline is absent from the answer.
func readAllActive(ctx context.Context, q Querier, registry string) (map[int16]Generation, error) {
	t := TablesFor(registry)
	query := fmt.Sprintf(`SELECT r.schema_id, r.%[1]s, a.attr_id, a.attr_name, a.value_type, a.items_type, a.column_name, a.encoding, a.retired
		FROM %[2]s r LEFT JOIN %[3]s a ON a.schema_id = r.schema_id AND a.generation = r.%[1]s
		WHERE r.%[1]s IS NOT NULL ORDER BY r.schema_id, a.attr_id`, PointerColumn, t.Registry, t.Attribute)
	rows, err := q.Query(ctx, query)
	if err != nil {
		return nil, wrapReadError(err, registry)
	}
	defer rows.Close()
	active := make(map[int16]Generation)
	for rows.Next() {
		schemaID, number, entry, err := scanActiveRow(rows)
		if err != nil {
			return nil, wrapReadError(err, registry)
		}
		gen := active[schemaID]
		gen.SchemaID, gen.Number = schemaID, number
		if entry != nil {
			gen.Entries = append(gen.Entries, *entry)
		}
		active[schemaID] = gen
	}
	if err := rows.Err(); err != nil {
		return nil, wrapReadError(err, registry)
	}
	return active, nil
}

func scanActiveRow(rows pgx.Rows) (int16, int64, *Entry, error) {
	var schemaID int16
	var number int64
	var attrID *int16
	var name, valueType, itemsType, column, encoding *string
	var retired *bool
	if err := rows.Scan(&schemaID, &number, &attrID, &name, &valueType, &itemsType, &column, &encoding, &retired); err != nil {
		return 0, 0, nil, fmt.Errorf("failed to scan active generation row: %w", err)
	}
	if attrID == nil {
		return schemaID, number, nil, nil
	}
	return schemaID, number, &Entry{
		AttrID:    *attrID,
		Name:      *name,
		ValueType: forma.ValueType(*valueType),
		ItemsType: forma.ValueType(*itemsType),
		Column:    forma.MainColumn(*column),
		Encoding:  forma.MainColumnEncoding(*encoding),
		Retired:   *retired,
	}, nil
}
