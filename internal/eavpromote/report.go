package eavpromote

import "fmt"

// ListLimit bounds the rows a report lists per kind; the counts are whole.
const ListLimit = 20

// Report is what a run judged and wrote for one target.
type Report struct {
	Target  Target
	cleanup bool
	adopt   bool
	// Judged counts the rows by kind, as each page judged them before it
	// wrote.
	Judged map[Kind]int64
	// Listed holds, per kind a run lists, the first ListLimit verdicts.
	Listed map[Kind][]Verdict
	// Written counts the images a run wrote into the column, by the kind
	// that called for them; Cleared the stray values it cleared; Deleted
	// the rows whose records it deleted.
	Written map[Kind]int64
	Cleared int64
	Deleted int64
	// Requeued counts the mirrored rows of a Republish target a backfill
	// queued for the next flush without writing the column.
	Requeued int64
}

func newReport(t Target, cleanup, adopt bool) Report {
	return Report{Target: t, cleanup: cleanup, adopt: cleanup && adopt, Judged: map[Kind]int64{}, Listed: map[Kind][]Verdict{}, Written: map[Kind]int64{}}
}

// listed reports the kinds a run lists by row: for a backfill or Verify,
// every kind a row needs changed for but Missing, the ordinary case; for a
// cleanup every record the column does not hold and it does not adopt.
func (r Report) listed(k Kind) bool {
	if r.cleanup {
		return (k == Missing && !r.adopt) || k == Differs || k == Unconvertible
	}
	return k == Differs || k == Stray || k == Unconvertible
}

func (r *Report) judged(v Verdict) {
	r.Judged[v.Kind]++
	if r.listed(v.Kind) && len(r.Listed[v.Kind]) < ListLimit {
		r.Listed[v.Kind] = append(r.Listed[v.Kind], v)
	}
}

func (r *Report) wrote(w pageWrites) {
	for k, n := range w.set {
		r.Written[k] += n
	}
	r.Cleared += int64(len(w.clearIDs))
	r.Deleted += int64(len(w.deleteIDs))
	r.Requeued += int64(len(w.touchIDs))
}

// Unmirrored counts the rows Verify found whose column does not mirror the
// record: what holds an apply of the promotion back.
func (r Report) Unmirrored() int64 {
	return r.Judged[Missing] + r.Judged[Differs] + r.Judged[Stray] + r.Judged[Unconvertible]
}

// Kept counts the records a cleanup leaves in eav_data because the column
// does not hold them: adopted ones are not kept.
func (r Report) Kept() int64 {
	kept := r.Judged[Differs] + r.Judged[Unconvertible]
	if !r.adopt {
		kept += r.Judged[Missing]
	}
	return kept
}

// Kinds lists the kinds in report order.
var Kinds = []Kind{Mirrored, Missing, Differs, Stray, Unconvertible}

// Summary renders the counts on one line.
func (r Report) Summary() string {
	s := ""
	for _, k := range Kinds {
		if n := r.Judged[k]; n > 0 {
			if s != "" {
				s += ", "
			}
			s += fmt.Sprintf("%d %s", n, k)
		}
	}
	if s == "" {
		return "no rows"
	}
	return s
}
