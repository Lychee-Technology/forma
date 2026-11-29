package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// The coverage test's declarations of schema orders: status starts retired
// and EAV-only, and its records are kept (#294).
var (
	coverageRetired = []string{boundAttr("name", 1, "text", "text_01"), eavAttr("qty", 2, "integer"),
		retiredAttr("status", 3, "text", "")}
	// coverageStatusOnly promotes the retired status alone.
	coverageStatusOnly = []string{boundAttr("name", 1, "text", "text_01"), eavAttr("qty", 2, "integer"),
		boundAttr("status", 3, "text", "text_02")}
	// coverageQtyOnly promotes qty alone, status still retired.
	coverageQtyOnly = []string{boundAttr("name", 1, "text", "text_01"), boundAttr("qty", 2, "integer", "integer_01"),
		retiredAttr("status", 3, "text", "")}
)

// release lowers schema orders' fence without activating anything.
func (lt *ledgerTarget) release(t *testing.T) {
	t.Helper()
	var out bytes.Buffer
	if err := releasePromotions(context.Background(), lt.pool, lt.promotionOpts(false), &out); err != nil {
		t.Fatalf("release: %v\n%s", err, out.String())
	}
}

// flushQueued marks every queued entry of schema orders flushed, as a flush
// on the generation that still retires status does once the fence is down:
// its export omits status, so the published copies of those rows lack it.
func (lt *ledgerTarget) flushQueued(t *testing.T) {
	t.Helper()
	if _, err := lt.pool.Exec(context.Background(), fmt.Sprintf("UPDATE %s SET flushed_at = 1 WHERE schema_id = 100 AND flushed_at = 0",
		quoteIdentifier(lt.opts.changeLog))); err != nil {
		t.Fatalf("flush the queued entries: %v", err)
	}
}

// TestApplyRequiresThePassToCoverEveryPromotionItActivates (R3-F2): a
// backfill pass of the retired status queued its row, was released, and a
// flush on the declaration that still retires status consumed the entry:
// the row's published copy lacks status while its column mirrors the
// record. A pass over a declaration promoting qty alone then completes
// under a new freeze, and queues nothing of status. An apply of a
// declaration promoting both finds every row mirrored, but the pass that
// armed its freeze did not cover status, so it is refused. A pass over the
// declaration it applies queues the status row again (Republish), and only
// then does the apply activate both.
func TestApplyRequiresThePassToCoverEveryPromotionItActivates(t *testing.T) {
	lt := newLedgerTarget(t, map[string]string{"orders": attrsFile(coverageRetired...)})
	row := lt.seedMain(t, 100, nil)
	lt.seedRecord(t, row, 3, strp("open"), nil)
	lt.seedRecord(t, row, 2, nil, strp("5"))

	lt.declare(t, coverageStatusOnly...)
	if out, err := lt.backfill(t, false); err != nil {
		t.Fatalf("backfill of status: %v\n%s", err, out)
	}
	lt.requireQueued(t, []uuid.UUID{row}, nil)
	lt.release(t)
	lt.flushQueued(t)
	if got := lt.column(t, row, "text_02"); got != "open" || len(lt.queued(t)) != 0 {
		t.Fatalf("the released pass must leave the column mirrored and its entry consumed: text_02 = %q, queued %v", got, lt.queued(t))
	}

	lt.declare(t, coverageQtyOnly...)
	out, err := lt.backfill(t, false)
	if err != nil {
		t.Fatalf("backfill of qty: %v\n%s", err, out)
	}
	if strings.Contains(out, "attribute status") {
		t.Fatalf("a pass over the declaration promoting qty judged status:\n%s", out)
	}
	if got := lt.column(t, row, "integer_01"); got != "5" {
		t.Fatalf("integer_01 = %q after the backfill of qty", got)
	}
	passed := lt.state(t)

	lt.declare(t, promotionAfter...)
	lt.requireRefused(t, 1, "covered the promotions", "not the ones this declaration activates", "backfill-promotion")
	if s := lt.state(t); !s.Frozen() || s.FreezeSeq != passed.FreezeSeq || s.WriterFloor != 0 {
		t.Fatalf("a refused apply changed the promotion state: %+v, was %+v", s, passed)
	}

	if out, err := lt.backfill(t, false); err != nil || !strings.Contains(out, "queued 1 mirrored row(s)") {
		t.Fatalf("backfill of the declaration the apply activates = %v, want the status row queued again\n%s", err, out)
	}
	lt.requireQueued(t, []uuid.UUID{row}, nil)
	lt.requireRecorded(t, 2)
	if s := lt.state(t); s.Frozen() || s.WriterFloor != 2 {
		t.Fatalf("after the apply the fence is down and the floor is generation 2: %+v", s)
	}
	lt.requireQueued(t, []uuid.UUID{row}, nil)
}
