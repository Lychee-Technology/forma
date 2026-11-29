package cdcv2

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/lychee-technology/forma"
	"github.com/lychee-technology/forma/internal/manifestv2"
	"github.com/lychee-technology/forma/internal/publication"
)

// TestClassify pins what each failure of a publication transaction calls
// for. Only a COMMIT the server did not answer goes to Resolve: every other
// failure rolled the transaction back, or was the server's refusal.
func TestClassify(t *testing.T) {
	w := &Writer{}
	conflict := &pgconn.PgError{Code: "40001"}
	refusedConflict := &pgconn.PgError{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "40001"}
	refused := &pgconn.PgError{Code: "23505"}
	endedConflict := &pgconn.PgError{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "40001"}
	ended := &pgconn.PgError{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "57P01"}
	panicked := &pgconn.PgError{Severity: "PANIC", Code: "XX000"} // a server before 9.6 sends no unlocalized severity
	live, cancelled := context.Background(), canceled()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want verdict
	}{
		{"a commit the server refused with 40001", live, &commitError{conflict}, resend},
		{"a commit the server refused with an ERROR 40001", live, &commitError{fmt.Errorf("commit: %w", refusedConflict)}, resend},
		{"a commit whose session ended with 40001", live, &commitError{endedConflict}, resolve},
		{"a commit whose session ended otherwise", live, &commitError{fmt.Errorf("commit: %w", ended)}, resolve},
		{"a commit whose server panicked", live, &commitError{panicked}, resolve},
		{"a commit the server refused otherwise", live, &commitError{fmt.Errorf("commit: %w", refused)}, fail},
		{"a commit without an answer", live, &commitError{errors.New("connection reset")}, resolve},
		{"a commit past T_pub", live, &commitError{context.DeadlineExceeded}, resolve},
		{"a failpoint's lost commit", live, fmt.Errorf("failpoint commit: %w", ErrCommitAnswerLost), resolve},
		{"an expired staging", live, fmt.Errorf("publish: %w", publication.ErrStagingExpired), abandon},
		{"a moved record", live, fmt.Errorf("publish: %w", publication.ErrRecordMoved), rebase},
		{"a 40001 before commit", live, fmt.Errorf("mark: %w", conflict), resend},
		{"T_pub before commit", live, fmt.Errorf("publish: %w", context.DeadlineExceeded), resend},
		{"the caller's own deadline", cancelled, fmt.Errorf("publish: %w", context.DeadlineExceeded), fail},
		{"any other fault", live, errors.New("disk full"), fail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, w.classify(tc.ctx, tc.err))
		})
	}
}

func canceled() context.Context {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	cancel()
	return ctx
}

// TestNewChecksAndDefaults: a writer needs its database, store, cache and
// entity_main, and a zero field takes its default. The change log is
// checked by the writers that mark (TestAWriterWithoutAChangeLogOnlyCompacts).
func TestNewChecksAndDefaults(t *testing.T) {
	st := &manifestv2.FSStore{Dir: t.TempDir()}
	cache, err := manifestv2.NewCache(st, 1)
	require.NoError(t, err)
	db := &sql.DB{}
	full := Config{DB: db, Store: st, Cache: cache, EntityMain: "entity_main", ChangeLog: "change_log"}
	for _, broken := range []func(*Config){
		func(c *Config) { c.DB = nil },
		func(c *Config) { c.Store = nil },
		func(c *Config) { c.Cache = nil },
		func(c *Config) { c.EntityMain = "" },
	} {
		cfg := full
		broken(&cfg)
		_, err := New(cfg)
		require.Error(t, err)
	}
	w, err := New(full)
	require.NoError(t, err)
	require.Equal(t, DefaultPublishTimeout, w.cfg.PublishTimeout)
	require.Equal(t, DefaultStagingBudget, w.cfg.StagingBudget)
	require.Equal(t, DefaultAttempts, w.cfg.Attempts)
	require.Equal(t, DefaultBatchSize, w.cfg.BatchSize)
	require.Equal(t, DefaultBatchSize, w.generationLimit(), "a PostgreSQL generation is the whole batch")
	require.Equal(t, publication.TablesFor("entity_main"), w.tables)

	full.Engine = forma.EngineAuroraDSQL
	w, err = New(full)
	require.NoError(t, err)
	require.Equal(t, DSQLGenerationLimit, w.generationLimit())
	full.BatchSize = 300
	w, err = New(full)
	require.NoError(t, err)
	require.Equal(t, 300, w.generationLimit(), "a smaller batch is one generation on DSQL too")
}

// TestCommittedIsWhatPublishWouldAnswer: the record a Committed outcome
// stands for carries the expectation's epoch and the staged generation.
func TestCommittedIsWhatPublishWouldAnswer(t *testing.T) {
	next := publication.Next{Kind: publication.KindFlush, Token: uuid.New(), ManifestKey: "k", ManifestSHA256: "d", Lineage: uuid.New()}
	cur := publication.Record{SchemaID: 7, Epoch: 2, State: publication.Published, Generation: 4, Lineage: next.Lineage, Token: uuid.New(), UpdatedAt: 9}
	require.Equal(t, publication.Record{
		SchemaID: 7, Epoch: 2, State: publication.Published, Generation: 5, ParentGeneration: 4,
		ManifestKey: "k", ManifestSHA256: "d", Lineage: next.Lineage, Token: next.Token,
	}, committed(cur, next))
	cur.State, cur.Lineage = publication.Unpublished, uuid.Nil
	require.Zero(t, committed(cur, next).ParentGeneration, "an epoch's first generation has parent 0")
}

// TestNewBoundsAPostgreSQLBatchToOneMark: a PostgreSQL flush generation is
// the whole batch, marked in one statement of two bind parameters plus two
// per entry, so New refuses a batch past MaxMarkEntries before anything is
// staged. A DSQL batch is marked in generations of DSQLGenerationLimit.
func TestNewBoundsAPostgreSQLBatchToOneMark(t *testing.T) {
	st := &manifestv2.FSStore{Dir: t.TempDir()}
	cache, err := manifestv2.NewCache(st, 1)
	require.NoError(t, err)
	cfg := Config{DB: &sql.DB{}, Store: st, Cache: cache, EntityMain: "entity_main", ChangeLog: "change_log", BatchSize: MaxMarkEntries}
	_, err = New(cfg)
	require.NoError(t, err)
	cfg.BatchSize = MaxMarkEntries + 1
	_, err = New(cfg)
	require.ErrorContains(t, err, "BatchSize 32767 must be at most 32766")
	cfg.Engine = forma.EngineAuroraDSQL
	_, err = New(cfg)
	require.NoError(t, err)

	entries := make([]Entry, MaxMarkEntries+1)
	_, args := listedValues(entries[:MaxMarkEntries], 1, schemaID)
	require.Len(t, args, 65534, "the largest mark fits PostgreSQL's 65,535 bind parameters")
	_, args = listedValues(entries, 1, schemaID)
	require.Greater(t, len(args), 65535, "one entry more does not")
}

// TestMarkedRange pins what a flush reports it marked. After an answered
// COMMIT, its transaction's count; after Resolve found the staging committed,
// the counts of the transactions whose COMMIT went without an answer, one of
// which committed, never the count of a resend that failed.
func TestMarkedRange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		p      pub
		lo, hi int
	}{
		{"an answered commit", pub{marked: 3, unanswered: []int{2}}, 3, 3},
		{"one lost answer, then a failed resend", pub{resolved: true, marked: 0, unanswered: []int{2}}, 2, 2},
		{"two lost answers that marked alike", pub{resolved: true, marked: 2, unanswered: []int{2, 2}}, 2, 2},
		{"two lost answers that marked differently", pub{resolved: true, marked: 0, unanswered: []int{2, 1}}, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lo, hi := tc.p.markedRange()
			require.Equal(t, [2]int{tc.lo, tc.hi}, [2]int{lo, hi})
		})
	}
}

// TestAWriterWithoutAChangeLogOnlyCompacts: a compaction marks nothing, so
// its writer needs no change log, and the writers that mark refuse to run
// without one before any statement.
func TestAWriterWithoutAChangeLogOnlyCompacts(t *testing.T) {
	store := &manifestv2.FSStore{Dir: t.TempDir()}
	cache, err := manifestv2.NewCache(store, 4)
	require.NoError(t, err)
	db, err := sql.Open("pgx", "postgres://nobody@127.0.0.1:1/none")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	_, err = New(Config{DB: db, Store: store, Cache: cache, ChangeLog: "change_log"})
	require.ErrorContains(t, err, "entity_main")
	w, err := New(Config{DB: db, Store: store, Cache: cache, EntityMain: "entity_main"})
	require.NoError(t, err)
	_, err = w.Flush(context.Background(), 1, 0, nil)
	require.ErrorContains(t, err, "change_log")
	_, err = w.Init(context.Background(), 1, 0, nil)
	require.ErrorContains(t, err, "change_log")
	_, err = w.ResumeInit(context.Background(), &UnresolvedError{Kind: publication.KindInit})
	require.ErrorContains(t, err, "change_log")
}

// TestAWriterWithoutAFenceMarksNothing: every transaction that marks
// change_log entries checks the EAV-to-bound promotion fence first
// (Config.Fence, #742), so a writer configured without one refuses to
// flush, init or resume an init before any statement, rather than consume
// entries a promotion's backfill queued unchecked (R3-F1).
func TestAWriterWithoutAFenceMarksNothing(t *testing.T) {
	store := &manifestv2.FSStore{Dir: t.TempDir()}
	cache, err := manifestv2.NewCache(store, 4)
	require.NoError(t, err)
	db, err := sql.Open("pgx", "postgres://nobody@127.0.0.1:1/none")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	w, err := New(Config{DB: db, Store: store, Cache: cache, EntityMain: "entity_main", ChangeLog: "change_log"})
	require.NoError(t, err)
	_, err = w.Flush(context.Background(), 1, 0, nil)
	require.ErrorIs(t, err, ErrNoFence)
	_, err = w.Init(context.Background(), 1, 0, nil)
	require.ErrorIs(t, err, ErrNoFence)
	_, err = w.ResumeInit(context.Background(), &UnresolvedError{Kind: publication.KindInit})
	require.ErrorIs(t, err, ErrNoFence)
	n, err := w.mark(context.Background(), nil, 1, []Entry{{}}, 1)
	require.ErrorIs(t, err, ErrNoFence)
	require.Zero(t, n)
}
