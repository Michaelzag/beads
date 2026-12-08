package eventledger_test

import (
	"context"
	"database/sql"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/steveyegge/beads/internal/storage/eventledger"
)

// fixture is one disposable database with a pinned writer session.
type fixture struct {
	t    *testing.T
	ctx  context.Context
	h    *harness
	name string
	db   *sql.DB
	main *sql.Conn
}

const eventsDDL = `CREATE TABLE events (
  id CHAR(36) NOT NULL PRIMARY KEY,
  issue_id VARCHAR(255) NOT NULL,
  event_type VARCHAR(32) NOT NULL,
  actor VARCHAR(255) NOT NULL,
  old_value LONGTEXT NULL,
  new_value LONGTEXT NULL,
  comment TEXT NULL,
  created_at DATETIME NOT NULL
)`

const provenanceDDL = `ALTER TABLE events
  ADD COLUMN repository_id BIGINT NULL,
  ADD COLUMN project_id VARCHAR(36) NULL,
  ADD COLUMN provenance_version INT NULL,
  ADD COLUMN provenance_signature VARBINARY(64) NULL,
  ADD COLUMN provenance_issue_id VARCHAR(255) NULL`

// newFixture creates a database whose events table has the native Beads
// column shapes before migration 0052 (no provenance columns).
func (h *harness) newFixture(t *testing.T, name string) *fixture {
	t.Helper()
	if _, err := h.admin.ExecContext(h.ctx, "CREATE DATABASE `"+name+"`"); err != nil {
		t.Fatal(err)
	}
	f := h.attach(t, name)
	f.exec(eventsDDL)
	f.commit("schema: events")
	return f
}

func (h *harness) attach(t *testing.T, name string) *fixture {
	t.Helper()
	f := &fixture{t: t, ctx: h.ctx, h: h, name: name}
	f.connect()
	return f
}

func (f *fixture) connect() {
	f.t.Helper()
	f.db = f.h.open(f.t, f.name)
	conn, err := f.db.Conn(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	f.main = conn
	f.t.Cleanup(func() { _ = conn.Close() })
}

func (f *fixture) disconnect() {
	_ = f.main.Close()
	_ = f.db.Close()
}

func (f *fixture) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.main.ExecContext(f.ctx, q, args...); err != nil {
		f.t.Fatalf("%s: %v", q, err)
	}
}

func (f *fixture) commit(msg string) string {
	f.t.Helper()
	var hash string
	if err := f.main.QueryRowContext(f.ctx, "CALL DOLT_COMMIT('-Am', ?)", msg).Scan(&hash); err != nil {
		f.t.Fatalf("commit %q: %v", msg, err)
	}
	return hash
}

func (f *fixture) resetMain(to string) {
	f.t.Helper()
	f.exec("CALL DOLT_RESET('--hard', ?)", to)
}

// event inserts one uncommitted native-shaped event and returns its UUID.
func (f *fixture) event(typ string) string {
	f.t.Helper()
	id := uuid.NewString()
	f.insert(id, typ, time.Now().UTC().Truncate(time.Second))
	return id
}

func (f *fixture) insert(id, typ string, created time.Time) {
	f.t.Helper()
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, old_value, new_value, comment, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		id, "fx-"+id[:4], typ, "fixture-actor", "old "+id[:8], "new "+id[:8], nil, created)
}

func (f *fixture) head(ref string) string {
	f.t.Helper()
	var h string
	if err := f.db.QueryRowContext(f.ctx, "SELECT DOLT_HASHOF(?)", ref).Scan(&h); err != nil {
		f.t.Fatal(err)
	}
	return h
}

func (f *fixture) reflogHas(commit string) bool {
	f.t.Helper()
	var n int
	if err := f.db.QueryRowContext(f.ctx, "SELECT COUNT(*) FROM dolt_reflog() WHERE commit_hash = ?", commit).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n > 0
}

func (f *fixture) commitExists(commit string) bool {
	f.t.Helper()
	var n int
	if err := f.db.QueryRowContext(f.ctx, "SELECT COUNT(*) FROM dolt_commits WHERE commit_hash = ?", commit).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n > 0
}

func (f *fixture) init() eventledger.Status {
	f.t.Helper()
	st, err := eventledger.Init(f.ctx, f.db, f.name)
	if err != nil {
		f.t.Fatalf("init: %v", err)
	}
	return st
}

func (f *fixture) catchUp(opts eventledger.Options) eventledger.Result {
	f.t.Helper()
	res, err := eventledger.CatchUp(f.ctx, f.db, f.name, opts)
	if err != nil {
		f.t.Fatalf("catch-up: %v", err)
	}
	if res.PlanPending {
		f.t.Fatalf("unbounded catch-up left the plan pending: %+v", res)
	}
	return res
}

func (f *fixture) status() eventledger.Status {
	f.t.Helper()
	st, err := eventledger.ReadStatus(f.ctx, f.db, f.name)
	if err != nil {
		f.t.Fatalf("status: %v", err)
	}
	return st
}

type entry struct {
	Seq           int64
	EntryID, Kind string
	Ordinal       sql.NullInt64
	Commit, Event sql.NullString
	PriorSeq      sql.NullInt64
	Note          sql.NullString
}

func (f *fixture) entries() []entry {
	f.t.Helper()
	rows, err := f.db.QueryContext(f.ctx, "SELECT seq, entry_id, kind, ordinal, commit_hash, event_id, prior_seq, note FROM ledger_events "+ledgerAsOf+" ORDER BY seq")
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []entry
	for rows.Next() {
		var e entry
		if err := rows.Scan(&e.Seq, &e.EntryID, &e.Kind, &e.Ordinal, &e.Commit, &e.Event, &e.PriorSeq, &e.Note); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return out
}

type publication struct {
	Ordinal       int64
	Commit        string
	Parent        sql.NullString
	FirstSeq      sql.NullInt64
	ThroughSeq    int64
	LegacyID      sql.NullString
	LegacyOrdinal sql.NullInt64
}

func (f *fixture) publications() []publication {
	f.t.Helper()
	rows, err := f.db.QueryContext(f.ctx, "SELECT ordinal, commit_hash, parent_hash, first_seq, through_seq, legacy_prefix_id, legacy_ordinal FROM ledger_publications "+ledgerAsOf+" ORDER BY ordinal")
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []publication
	for rows.Next() {
		var p publication
		if err := rows.Scan(&p.Ordinal, &p.Commit, &p.Parent, &p.FirstSeq, &p.ThroughSeq, &p.LegacyID, &p.LegacyOrdinal); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, p)
	}
	return out
}

func (f *fixture) publication(commit string) publication {
	f.t.Helper()
	for _, p := range f.publications() {
		if p.Commit == commit {
			return p
		}
	}
	f.t.Fatalf("commit %s has no publication", commit)
	return publication{}
}

// want is one expected ledger entry: a native (commit, UUID) pair or a
// notice of the given kind.
type want struct{ kind, commit, event string }

func ev(commit string, ids ...string) []want {
	ids = slices.Clone(ids)
	slices.Sort(ids)
	out := make([]want, len(ids))
	for i, id := range ids {
		out[i] = want{"event", commit, id}
	}
	return out
}

var (
	gap  = []want{{kind: "gap"}}
	disc = []want{{kind: "discontinuity"}}
)

func seqOf(parts ...[]want) []want { return slices.Concat(parts...) }

// expectAfter asserts the exact entries with seq > after.
func (f *fixture) expectAfter(after int64, expected []want) {
	f.t.Helper()
	var got []want
	for _, e := range f.entries() {
		if e.Seq > after {
			got = append(got, want{e.Kind, e.Commit.String, e.Event.String})
		}
	}
	if !reflect.DeepEqual(got, expected) {
		f.t.Fatalf("ledger entries after seq %d:\n got  %v\n want %v", after, got, expected)
	}
}
