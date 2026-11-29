package main

import (
	"fmt"
	"io"
	"strings"
)

// printCensusReport prints the census: its scope, then the verified
// anomalies, then the unknown records, each attribute with its counts and
// sanitized examples. Values are never printed: an example is the record's
// key and the column that holds its value.
func printCensusReport(out io.Writer, opts scalarShapeCensusOptions, index censusIndex, result censusResult) {
	fmt.Fprintln(out, "Scalar-shape census (#922), read-only")
	fmt.Fprintf(out, "Scope: database %s, EAV table %s, schema registry table %s, schema directory %s\n",
		opts.target, opts.eavTable, opts.schemaTable, opts.schemaDir)
	derived := len(index.schemas) - len(index.underived)
	fmt.Fprintf(out, "Schemas: %d (array ancestry derived for %d", len(index.schemas), derived)
	if len(index.underived) > 0 {
		fmt.Fprintf(out, "; not derived for %d: %s", len(index.underived), strings.Join(index.underived, ", "))
	}
	fmt.Fprintln(out, ")")
	fmt.Fprintf(out, "Attributes: %d scalar (%d with a known index depth, %d unknown); %d list attribute(s) not censused\n",
		index.scalarCount, index.knownCount, index.scalarCount-index.knownCount, index.listCount)
	fmt.Fprintf(out, "EAV records with array indices: %d examined: %d at a depth their attribute allows, %d verified anomalous, %d unknown, %d under list attributes, %d outside the census (unregistered schema, retired or unknown attribute)\n",
		result.examined, result.allowed, result.anomalies.records, result.unknown.records, result.underLists, result.outside)

	fmt.Fprintf(out, "Verified anomalies: %s\n", tallyLine(result.anomalies))
	printCensusFindings(out, result.findings, verdictAnomaly)
	fmt.Fprintf(out, "Unknown (the metadata cannot resolve the attribute's ancestry; not counted as anomalies): %s\n", tallyLine(result.unknown))
	printCensusFindings(out, result.findings, verdictUnknown)
}

func tallyLine(t censusTally) string {
	if t.records == 0 {
		return "none"
	}
	return fmt.Sprintf("%d record(s) under %d attribute(s)", t.records, t.attributes)
}

func printCensusFindings(out io.Writer, findings []*censusFinding, verdict censusVerdict) {
	for _, f := range findings {
		if f.verdict != verdict {
			continue
		}
		a := f.attr
		allowed := "unknown"
		if a.allowed >= 0 {
			allowed = fmt.Sprint(a.allowed)
		}
		fmt.Fprintf(out, "- schema=%s schema_id=%d attribute=%s attr_id=%d storage=%s allowed_depth=%s records=%d rows=%d depths=%s\n",
			a.schema, a.schemaID, a.name, a.attrID, a.storage, allowed, f.records, f.rows, depthHistogram(f))
		if verdict == verdictUnknown {
			fmt.Fprintf(out, "    reason: %s\n", a.reason())
		}
		if a.documentArray {
			fmt.Fprintln(out, "    note: the schema document declares this attribute an array while its attributes entry is a scalar, as an entry written before #204 is: the records may be the list the document declares rather than elements stored by an update")
		}
		for _, ex := range f.examples {
			fmt.Fprintf(out, "    example: row_id=%s array_indices=%q value_in=%s\n", ex.rowID, ex.arrayIndices, ex.column)
		}
	}
}

// depthHistogram renders depth:records pairs, ascending.
func depthHistogram(f *censusFinding) string {
	depths := f.depthList()
	parts := make([]string, len(depths))
	for i, depth := range depths {
		parts[i] = fmt.Sprintf("%d:%d", depth, f.depths[int(depth)])
	}
	return strings.Join(parts, ",")
}
