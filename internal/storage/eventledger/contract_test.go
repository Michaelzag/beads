package eventledger_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/dolt"
	"github.com/steveyegge/beads/internal/storage/eventledger"
	"github.com/steveyegge/beads/internal/types"
)

// The contract fixture is pinned to a disposable local
// dolthub/dolt-sql-server:1.86.5 container and is run only by
// scripts/test-event-ledger.sh, which runs this test binary inside that
// container with DOLT_REFLOG_RECORD_LIMIT set. Ordinary test runs skip it.
// Once opted in, every unmet precondition is fatal.
const (
	contractEnv  = "BEADS_TEST_EVENT_LEDGER"
	contractDolt = "1.86.5"
	ledgerAsOf   = "AS OF '" + eventledger.Branch + "'"
)

var nativeTypeSQL = "('updated','status_changed','reopened','closed','label_added','label_removed','dependency_added','dependency_removed')"

func TestCommittedPublicationLedgerContract(t *testing.T) {
	if os.Getenv(contractEnv) == "" {
		t.Skip("explicitly pinned Docker fixture: run scripts/test-event-ledger.sh")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatalf("event ledger fixture must run inside its disposable Docker container: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	h := &harness{ctx: ctx}
	h.admin = h.open(t, "")
	for deadline := time.Now().Add(60 * time.Second); ; {
		err := h.admin.PingContext(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disposable Dolt server not reachable on 127.0.0.1:3306: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	var version string
	if err := h.admin.QueryRowContext(ctx, "SELECT DOLT_VERSION()").Scan(&version); err != nil || version != contractDolt {
		t.Fatalf("fixture is pinned to Dolt %s, server reports %q (%v)", contractDolt, version, err)
	}

	t.Run("ordinary_committed_additions", h.ordinary)
	t.Run("managed_writer_and_notification", h.managed)
	t.Run("retention_loss_and_retained_intermediate", h.retention)
	t.Run("durable_multibatch_interruption", h.multibatch)
	t.Run("controlled_gc", h.gc)
	t.Run("supported_restore", h.restore)
}

type harness struct {
	ctx   context.Context
	admin *sql.DB
}

func dsn(database string) string {
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "tcp", "127.0.0.1:3306", database
	cfg.ParseTime = true
	return cfg.FormatDSN()
}

func (h *harness) open(t *testing.T, database string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn(database))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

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

// invariants checks the read-facing contract on the committed head.
func (f *fixture) invariants() {
	f.t.Helper()
	st := f.status()
	es := f.entries()
	ids := map[string]bool{st.ZeroEntryID: true}
	pairs := map[string]bool{}
	hasGap := false
	for i, e := range es {
		if e.Seq != int64(i+1) {
			f.t.Fatalf("sequence not contiguous at %d: seq %d", i+1, e.Seq)
		}
		if ids[e.EntryID] || uuid.Validate(e.EntryID) != nil {
			f.t.Fatalf("seq %d: entry id %q reused or invalid", e.Seq, e.EntryID)
		}
		ids[e.EntryID] = true
		switch e.Kind {
		case "event":
			if !e.Commit.Valid || !e.Event.Valid || !e.Ordinal.Valid || e.Note.Valid {
				f.t.Fatalf("seq %d: native entry without publication/UUID: %+v", e.Seq, e)
			}
			key := e.Commit.String + "/" + e.Event.String
			if pairs[key] {
				f.t.Fatalf("seq %d: duplicate publication pair %s", e.Seq, key)
			}
			pairs[key] = true
		case "gap", "discontinuity":
			hasGap = hasGap || e.Kind == "gap"
			if e.Commit.Valid || e.Event.Valid || e.Ordinal.Valid || e.PriorSeq.Valid || !e.Note.Valid || e.Note.String == "" {
				f.t.Fatalf("seq %d: notice carries native identity or no reason: %+v", e.Seq, e)
			}
		default:
			f.t.Fatalf("seq %d: unknown kind %q", e.Seq, e.Kind)
		}
	}
	lastEntry := st.ZeroEntryID
	if len(es) > 0 {
		lastEntry = es[len(es)-1].EntryID
	}
	if st.LastSeq != int64(len(es)) || st.LastEntryID != lastEntry || st.HistoryGap != hasGap {
		f.t.Fatalf("checkpoint %+v does not match %d entries (gap %v)", st, len(es), hasGap)
	}
	if st.PlanItems != 0 || st.CaptureBoundary == "" || st.ThroughCommit == "" {
		f.t.Fatalf("checkpoint not at a completed boundary: %+v", st)
	}
	pubs := f.publications()
	var prevThrough int64
	runStart := map[string]publication{}
	runTip := map[string]publication{}
	for i, p := range pubs {
		if p.Ordinal != int64(i+1) || p.ThroughSeq < prevThrough {
			f.t.Fatalf("publication %d out of order: %+v", i+1, p)
		}
		prevThrough = p.ThroughSeq
		if p.FirstSeq.Valid {
			for s := p.FirstSeq.Int64; s <= p.ThroughSeq; s++ {
				e := es[s-1]
				if e.Kind != "event" || e.Commit.String != p.Commit || e.Ordinal.Int64 != p.Ordinal {
					f.t.Fatalf("publication %s range contains foreign entry %+v", p.Commit, e)
				}
			}
		}
		if p.LegacyID.Valid {
			id := p.LegacyID.String
			if start, ok := runStart[id]; !ok {
				runStart[id] = p
			} else if p.Ordinal-start.Ordinal != p.LegacyOrdinal.Int64-start.LegacyOrdinal.Int64 || p.Parent.String != runTip[id].Commit {
				f.t.Fatalf("certified run %s broken at %+v", id, p)
			}
			runTip[id] = p
		}
	}
	var natives int
	for _, e := range es {
		if e.Kind == "event" {
			natives++
		}
	}
	var covered int64
	for _, p := range pubs {
		if p.FirstSeq.Valid {
			covered += p.ThroughSeq - p.FirstSeq.Int64 + 1
		}
	}
	if covered != int64(natives) {
		f.t.Fatalf("publications cover %d native entries, ledger holds %d", covered, natives)
	}
	f.ledgerClean()
}

// ledgerClean asserts no uncommitted ledger work is left behind.
func (f *fixture) ledgerClean() {
	f.t.Helper()
	conn, err := f.db.Conn(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	if _, err := conn.ExecContext(f.ctx, "USE `"+f.name+"/"+eventledger.Branch+"`"); err != nil {
		f.t.Fatal(err)
	}
	var n int
	if err := conn.QueryRowContext(f.ctx, "SELECT COUNT(*) FROM dolt_status").Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	if n != 0 {
		f.t.Fatalf("ledger branch has %d uncommitted tables", n)
	}
}

type payload struct {
	IssueID, EventType, Actor sql.NullString
	Old, New, Comment         sql.NullString
	CreatedAt                 sql.NullTime
	RepositoryID              sql.NullInt64
	ProjectID                 sql.NullString
	Version                   sql.NullInt64
	Signature                 []byte
	ProvenanceIssueID         sql.NullString
}

func scanPayload(row *sql.Row) (payload, error) {
	var p payload
	err := row.Scan(&p.IssueID, &p.EventType, &p.Actor, &p.Old, &p.New, &p.Comment, &p.CreatedAt,
		&p.RepositoryID, &p.ProjectID, &p.Version, &p.Signature, &p.ProvenanceIssueID)
	return p, err
}

// payloads asserts every native entry is byte-identical, NULLs included, to
// the original row in its publication commit.
func (f *fixture) payloads() {
	f.t.Helper()
	const base = "issue_id, event_type, actor, old_value, new_value, comment, created_at"
	const prov = "repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id"
	for _, e := range f.entries() {
		if e.Kind != "event" {
			continue
		}
		c := e.Commit.String
		rows, err := f.db.QueryContext(f.ctx, "SELECT * FROM events AS OF '"+c+"' LIMIT 0")
		if err != nil {
			f.t.Fatal(err)
		}
		cols, _ := rows.Columns()
		_ = rows.Close()
		srcCols := base + ", NULL, NULL, NULL, NULL, NULL"
		if slices.Contains(cols, "provenance_signature") {
			srcCols = base + ", " + prov
		}
		src, err := scanPayload(f.db.QueryRowContext(f.ctx, "SELECT "+srcCols+" FROM events AS OF '"+c+"' WHERE id = ?", e.Event.String))
		if err != nil {
			f.t.Fatalf("source row %s@%s: %v", e.Event.String, c, err)
		}
		got, err := scanPayload(f.db.QueryRowContext(f.ctx, "SELECT "+base+", "+prov+" FROM ledger_events "+ledgerAsOf+" WHERE seq = ?", e.Seq))
		if err != nil {
			f.t.Fatal(err)
		}
		if !reflect.DeepEqual(src, got) {
			f.t.Fatalf("seq %d payload differs from its publication:\n ledger %+v\n source %+v", e.Seq, got, src)
		}
	}
}

// oracle independently derives the expected native entries of the
// first-parent chain ending at head, oldest publication first: rows of a
// native type present at a commit and absent at its first parent, by UUID.
func (f *fixture) oracle(head string) []want {
	f.t.Helper()
	rows, err := f.db.QueryContext(f.ctx, "SELECT commit_hash, parents FROM dolt_log('"+head+"', '--parents')")
	if err != nil {
		f.t.Fatal(err)
	}
	parent := map[string]string{}
	for rows.Next() {
		var c, ps string
		if err := rows.Scan(&c, &ps); err != nil {
			f.t.Fatal(err)
		}
		first, _, _ := strings.Cut(ps, ",")
		parent[c] = strings.TrimSpace(first)
	}
	_ = rows.Close()
	var chain []string
	for c := head; c != ""; c = parent[c] {
		chain = append(chain, c)
	}
	slices.Reverse(chain)
	hasEvents := func(c string) bool {
		r, err := f.db.QueryContext(f.ctx, "SHOW TABLES AS OF '"+c+"' LIKE 'events'")
		if err != nil {
			f.t.Fatal(err)
		}
		defer r.Close()
		return r.Next()
	}
	var out []want
	for _, c := range chain {
		if !hasEvents(c) {
			continue
		}
		q := "SELECT id FROM events AS OF '" + c + "' WHERE event_type IN " + nativeTypeSQL
		if p := parent[c]; p != "" && hasEvents(p) {
			q += " AND id NOT IN (SELECT id FROM events AS OF '" + p + "')"
		}
		r, err := f.db.QueryContext(f.ctx, q+" ORDER BY id")
		if err != nil {
			f.t.Fatal(err)
		}
		var ids []string
		for r.Next() {
			var id string
			_ = r.Scan(&id)
			ids = append(ids, id)
		}
		_ = r.Close()
		out = append(out, ev(c, ids...)...)
	}
	return out
}

func natives(es []entry) []want {
	var out []want
	for _, e := range es {
		if e.Kind == "event" {
			out = append(out, want{"event", e.Commit.String, e.Event.String})
		}
	}
	return out
}

// ordinary: non-bd committed additions, including a pre-provenance schema,
// describe renders a one-column diagnostic query for failure messages.
func (f *fixture) describe(q string) string {
	rows, err := f.db.QueryContext(f.ctx, q)
	if err != nil {
		return err.Error()
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s sql.NullString
		_ = rows.Scan(&s)
		out = append(out, s.String)
	}
	return "[" + strings.Join(out, " ") + "]"
}

// verbatim provenance bytes and NULLs, late timestamps, a merge, a deleted
// and re-added UUID, non-native types and uncommitted rows.
func (h *harness) ordinary(t *testing.T) {
	f := h.newFixture(t, "ledger_ordinary")
	schema := f.head("main")
	st := f.init()
	if uuid.Validate(st.LedgerID) != nil || uuid.Validate(st.ZeroEntryID) != nil || st.Format != eventledger.Format ||
		st.LastSeq != 0 || st.LastEntryID != st.ZeroEntryID || st.CaptureBoundary != "" || st.HistoryGap {
		t.Fatalf("fresh ledger status %+v", st)
	}
	if again := f.init(); again.LedgerID != st.LedgerID || again.ZeroEntryID != st.ZeroEntryID {
		t.Fatalf("re-init changed identity: %+v -> %+v", st, again)
	}
	res := f.catchUp(eventledger.Options{})
	if !res.Gap || !res.Captured {
		t.Fatalf("initial capture must record its unprovable pre-initialization interval: %+v", res)
	}
	f.expectAfter(0, gap)
	if note := f.entries()[0].Note.String; !strings.HasPrefix(note, "ledger initialized: coverage of main before") {
		t.Fatalf("leading gap reason %q", note)
	}
	if p := f.publication(schema); !p.LegacyID.Valid || p.LegacyOrdinal.Int64 != 1 || p.FirstSeq.Valid || p.ThroughSeq != 1 {
		t.Fatalf("schema publication %+v", p)
	}

	e1, e2 := f.event("updated"), f.event("closed")
	f.event("created") // not a native feed type
	c2 := f.commit("non-bd: two native additions")
	f.exec(provenanceDDL)
	c3 := f.commit("schema: provenance columns")
	e3, e4 := uuid.NewString(), uuid.NewString()
	sig := make([]byte, 64)
	for i := range sig {
		sig[i] = byte(255 - i*4)
	}
	sig[0], sig[63] = 0, 0
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, old_value, new_value, comment, created_at,
		repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id)
		VALUES (?, 'fx-1', 'label_added', 'signed-actor', NULL, 'repo:alpha', NULL, '2026-12-08 10:11:12', 9000000001, ?, 1, ?, 'fx-original')`,
		e3, uuid.NewString(), sig)
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, old_value, new_value, comment, created_at) VALUES (?, 'fx-2', 'status_changed', 'a', NULL, '', '', '2026-12-08 10:11:12')`, e4)
	c4 := f.commit("non-bd: attributed and nullable additions")
	e5 := uuid.NewString()
	f.insert(e5, "reopened", time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC))
	c5 := f.commit("non-bd: late timestamp")
	f.exec("CALL DOLT_CHECKOUT('-b', 'side')")
	e6 := f.event("dependency_added")
	f.commit("side: addition published only at the merge")
	f.exec("CALL DOLT_CHECKOUT('main')")
	e7 := f.event("label_removed")
	c6 := f.commit("main: addition before merge")
	var m1, ff, conflicts, msg string
	if err := f.main.QueryRowContext(f.ctx, "CALL DOLT_MERGE('side', '--no-ff', '-m', 'merge side')").Scan(&m1, &ff, &conflicts, &msg); err != nil {
		t.Fatal(err)
	}
	f.exec("DELETE FROM events WHERE id = ?", e1)
	c7 := f.commit("non-bd: delete")
	f.insert(e1, "updated", time.Now().UTC().Truncate(time.Second))
	c8 := f.commit("non-bd: re-add the same UUID")
	e8 := f.event("closed") // uncommitted

	f.catchUp(eventledger.Options{BatchSize: 3})
	f.expectAfter(0, seqOf(gap, ev(c2, e1, e2), ev(c4, e3, e4), ev(c5, e5), ev(c6, e7), ev(m1, e6), ev(c8, e1)))
	es := f.entries()
	first, readd := es[1], es[len(es)-1]
	if first.Event.String != e1 {
		first = es[2]
	}
	if first.PriorSeq.Valid || !readd.PriorSeq.Valid || readd.PriorSeq.Int64 != first.Seq {
		t.Fatalf("re-added UUID prior_seq: first %+v readd %+v", first, readd)
	}
	for _, c := range []string{c3, c7} {
		if p := f.publication(c); p.FirstSeq.Valid {
			t.Fatalf("publication %s without additions has a range: %+v", c, p)
		}
	}
	if got := f.oracle(f.head("main")); !reflect.DeepEqual(got, natives(f.entries())) {
		t.Fatalf("ledger natives differ from the first-parent oracle:\n got %v\n want %v", natives(f.entries()), got)
	}
	pubs := f.publications()
	for _, p := range pubs {
		if !p.LegacyID.Valid || p.LegacyID.String != pubs[0].LegacyID.String || p.LegacyOrdinal.Int64 != p.Ordinal-1 {
			t.Fatalf("publication not in the certified root run: %+v", p)
		}
	}
	f.invariants()
	f.payloads()

	before := f.status()
	if res := f.catchUp(eventledger.Options{}); res.Captured || f.status().Head != before.Head {
		t.Fatalf("quiet catch-up wrote to the ledger: %+v", res)
	}
	c9 := f.commit("non-bd: commit the previously uncommitted row")
	f.catchUp(eventledger.Options{})
	f.expectAfter(before.LastSeq, ev(c9, e8))
	f.invariants()

	// A merge publishes side commits' additions at the merge. When main then
	// moves onto the unpublished side head, that first-parent path is a new
	// publication of the same UUIDs (prior_seq linked), after a
	// discontinuity; a descendant of it continues without one.
	f.exec("CALL DOLT_CHECKOUT('-b', 'side2')")
	x := f.event("updated")
	s2a := f.commit("side2: a")
	y := f.event("closed")
	s2b := f.commit("side2: b")
	f.exec("CALL DOLT_CHECKOUT('main')")
	z := f.event("updated")
	c10 := f.commit("main: before second merge")
	var m2 string
	if err := f.main.QueryRowContext(f.ctx, "CALL DOLT_MERGE('side2', '--no-ff', '-m', 'merge side2')").Scan(&m2, &ff, &conflicts, &msg); err != nil {
		t.Fatal(err)
	}
	mark := f.status().LastSeq
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, seqOf(ev(c10, z), ev(m2, x, y)))
	mark = f.status().LastSeq
	f.resetMain(s2b)
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, seqOf(disc, ev(s2a, x), ev(s2b, y)))
	for _, e := range f.entries()[mark:] {
		if e.Kind == "event" && !e.PriorSeq.Valid {
			t.Fatalf("republished side addition without prior_seq: %+v", e)
		}
	}
	mark = f.status().LastSeq
	w := f.event("reopened")
	c11 := f.commit("main: descendant of the side head")
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, ev(c11, w))
	f.invariants()
	f.payloads()
}

// managed: bd's own writer, the post-publication notification, and its
// non-blocking behavior while uninitialized, backfilling or locked.
func (h *harness) managed(t *testing.T) {
	name := "ledger_managed"
	store, err := dolt.New(h.ctx, &dolt.Config{
		Path: t.TempDir(), Database: name, ServerHost: "127.0.0.1", ServerPort: 3306, ServerUser: "root",
		CreateIfMissing: true, CommitterName: "Ledger Fixture", CommitterEmail: "fixture@example.invalid", MaxOpenConns: 2,
	})
	if err != nil {
		t.Fatalf("open managed store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.SetConfig(h.ctx, "issue_prefix", "lf"); err != nil {
		t.Fatal(err)
	}
	f := h.attach(t, name)
	// write publishes through bd's own managed paths: a transactional create
	// and the store's label and update operations.
	write := func(id string, create bool) {
		t.Helper()
		if create {
			if err := store.RunInTransaction(h.ctx, "bd: create "+id, func(tx storage.Transaction) error {
				return tx.CreateIssue(h.ctx, &types.Issue{ID: id, Title: id, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask}, "managed-actor")
			}); err != nil {
				t.Fatalf("managed create %s: %v", id, err)
			}
		}
		suffix := uuid.NewString()[:8]
		if err := store.AddLabel(h.ctx, id, "fixture-"+suffix, "managed-actor"); err != nil {
			t.Fatalf("managed label %s: %v", id, err)
		}
		if err := store.UpdateIssue(h.ctx, id, map[string]interface{}{"title": id + " " + suffix}, "managed-actor"); err != nil {
			t.Fatalf("managed update %s: %v", id, err)
		}
	}
	notify := func(wantSkip string) eventledger.Result {
		t.Helper()
		res, err := store.NotifyEventLedger(h.ctx)
		if err != nil || res.Skipped != wantSkip {
			t.Fatalf("notify = %+v, %v; want skipped %q", res, err, wantSkip)
		}
		return res
	}

	write("lf-1", true)
	notify("ledger not initialized")
	if _, err := store.InitEventLedger(h.ctx); err != nil {
		t.Fatal(err)
	}
	notify("initial capture not complete")
	if res, err := store.CatchUpEventLedger(h.ctx, eventledger.Options{}); err != nil || !res.Gap {
		t.Fatalf("initial managed capture: %+v %v", res, err)
	}
	if len(natives(f.entries())) == 0 {
		t.Fatalf("managed write produced no native ledger entries; main events %s; working events %s; oracle %v",
			f.describe("SELECT CONCAT(event_type, ':', COUNT(*)) FROM events AS OF 'main' GROUP BY event_type"),
			f.describe("SELECT CONCAT(event_type, ':', COUNT(*)) FROM events GROUP BY event_type"),
			f.oracle(f.head("main")))
	}

	write("lf-2", true)
	if res := notify(""); res.Batches != 1 || res.PlanPending || res.Events == 0 {
		t.Fatalf("post-publication notification did not capture the write: %+v", res)
	}
	if _, err := store.GetIssue(h.ctx, "lf-2"); err != nil {
		t.Fatalf("store unusable after notification: %v", err)
	}

	// A writer outside bd publishes with plain SQL; only the ledger's own
	// capture (here triggered by a later notification) sees it.
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, old_value, new_value, comment, created_at) VALUES (?, 'lf-1', 'closed', 'sql-actor', NULL, 'external', NULL, UTC_TIMESTAMP())`, uuid.NewString())
	f.commit("non-bd writer")
	if res := notify(""); res.Events != 1 {
		t.Fatalf("notification after a non-bd publication: %+v", res)
	}

	locker, err := f.db.Conn(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got int
	if err := locker.QueryRowContext(h.ctx, "SELECT GET_LOCK(?, 0)", eventledger.LockName(name)).Scan(&got); err != nil || got != 1 {
		t.Fatalf("hold indexer lock: %d %v", got, err)
	}
	write("lf-1", false) // a managed write is never blocked by the indexer
	notify("indexer busy")
	if _, err := locker.ExecContext(h.ctx, "SELECT RELEASE_LOCK(?)", eventledger.LockName(name)); err != nil {
		t.Fatal(err)
	}
	_ = locker.Close()
	if _, err := store.CatchUpEventLedger(h.ctx, eventledger.Options{}); err != nil {
		t.Fatal(err)
	}
	if got, w := natives(f.entries()), f.oracle(f.head("main")); !reflect.DeepEqual(got, w) {
		t.Fatalf("managed ledger differs from the first-parent oracle:\n got %v\n want %v", got, w)
	}
	f.invariants()
	f.payloads()
}

// retention: an evicted boundary is a durable sticky gap followed by every
// recoverable first-parent addition; retained intermediate states are
// recovered with a discontinuity notice and no false gap.
func (h *harness) retention(t *testing.T) {
	f := h.newFixture(t, "ledger_retention")
	f.init()
	f.catchUp(eventledger.Options{})
	a := f.event("updated")
	p1 := f.commit("p1")
	f.catchUp(eventledger.Options{})
	f.expectAfter(0, seqOf(gap, ev(p1, a)))
	boundary := f.status().CaptureBoundary

	b := f.event("closed")
	p2 := f.commit("p2")
	c := f.event("closed")
	p3 := f.commit("p3: later reset away")
	f.resetMain(p2)
	d := f.event("reopened")
	p4 := f.commit("p4")

	churn, err := f.db.Conn(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := churn.ExecContext(h.ctx, "CALL DOLT_CHECKOUT('-b', 'churn')"); err != nil {
		t.Fatal(err)
	}
	n := 0
	for f.reflogHas(boundary) || f.reflogHas(p3) {
		for range 100 {
			if _, err := churn.ExecContext(h.ctx, "CALL DOLT_COMMIT('--allow-empty', '-m', 'churn')"); err != nil {
				t.Fatal(err)
			}
		}
		if n += 100; n > 30000 {
			t.Fatalf("reflog still retains the boundary after %d churn commits; DOLT_REFLOG_RECORD_LIMIT not applied", n)
		}
	}
	_ = churn.Close()
	e := f.event("label_added")
	p5 := f.commit("p5")

	before := f.status().LastSeq
	if res := f.catchUp(eventledger.Options{}); !res.Gap {
		t.Fatalf("evicted boundary did not record a gap: %+v", res)
	}
	f.expectAfter(before, seqOf(gap, ev(p2, b), ev(p4, d), ev(p5, e)))
	for _, en := range f.entries() {
		if en.Event.String == c {
			t.Fatalf("unrecoverable reset-away addition %s appeared: %+v", c, en)
		}
	}
	if p := f.publication(p2); p.LegacyID.Valid {
		t.Fatalf("publication after a gap is certified: %+v", p)
	}

	g := f.event("updated")
	p6 := f.commit("p6")
	f.catchUp(eventledger.Options{})
	hh := f.event("updated")
	p7 := f.commit("p7: retained intermediate state")
	f.resetMain(p6)
	i := f.event("closed")
	p8 := f.commit("p8")
	mid := f.status().LastSeq
	if res := f.catchUp(eventledger.Options{}); res.Gap {
		t.Fatalf("retained interval recorded a gap: %+v", res)
	}
	f.expectAfter(mid, seqOf(ev(p7, hh), disc, ev(p8, i)))
	_ = g
	if st := f.status(); !st.HistoryGap {
		t.Fatalf("history gap not sticky: %+v", st)
	}
	f.invariants()
	f.payloads()
}

// multibatch: a capture plan interrupted before its plan commit, between
// batch commits, after a batch commit and with stray uncommitted ledger work
// resumes the same plan to the same entries, notices included.
func (h *harness) multibatch(t *testing.T) {
	f := h.newFixture(t, "ledger_multibatch")
	f.init()
	e1, e2 := f.event("updated"), f.event("closed")
	c2 := f.commit("c2")
	e3 := f.event("updated")
	c3 := f.commit("c3")
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, created_at) VALUES ('legacy-1', 'fx-legacy', 'updated', 'a', '2020-01-01 00:00:00')`)
	e4 := f.event("closed")
	c4 := f.commit("c4: one native row without a UUID")
	e5 := f.event("reopened")
	c5 := f.commit("c5")
	f.resetMain(c3)
	e6 := f.event("label_added")
	c6 := f.commit("c6")
	e7 := f.event("label_removed")
	c7 := f.commit("c7")
	e8 := f.event("closed")
	c8 := f.commit("c8")
	expected := seqOf(gap, ev(c2, e1, e2), ev(c3, e3), gap, ev(c4, e4), ev(c5, e5), disc, ev(c6, e6), ev(c7, e7), ev(c8, e8))
	opts := eventledger.Options{BatchSize: 2}
	crash := errors.New("injected crash")
	run := func(point string, at int) {
		t.Helper()
		calls := 0
		restore := eventledger.SetFault(func(p string) error {
			if p == point {
				if calls++; calls == at {
					return crash
				}
			}
			return nil
		})
		defer restore()
		if _, err := eventledger.CatchUp(h.ctx, f.db, f.name, opts); !errors.Is(err, crash) {
			t.Fatalf("expected injected crash at %s #%d, got %v", point, at, err)
		}
	}

	run("before-plan-commit", 1)
	if st := f.status(); st.PlanItems != 0 || st.CaptureBoundary != "" || st.LastSeq != 0 {
		t.Fatalf("interrupted planning left state: %+v", st)
	}
	run("before-commit", 3)
	st := f.status()
	if st.PlanItems != 11 || st.PlanPos != 4 || st.LastSeq != 3 || st.ThroughCommit != c2 || st.CaptureBoundary != "" {
		t.Fatalf("after two committed batches: %+v", st)
	}
	var planBoundary string
	if err := f.db.QueryRowContext(h.ctx, "SELECT plan_boundary FROM ledger_capture "+ledgerAsOf+" WHERE id = 1").Scan(&planBoundary); err != nil {
		t.Fatal(err)
	}
	prefix := f.entries()
	if prefix[len(prefix)-1].EntryID != st.LastEntryID {
		t.Fatalf("checkpoint entry %s is not the committed last entry", st.LastEntryID)
	}

	stray, err := f.db.Conn(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stray.ExecContext(h.ctx, "USE `"+f.name+"/"+eventledger.Branch+"`"); err != nil {
		t.Fatal(err)
	}
	if _, err := stray.ExecContext(h.ctx, "INSERT INTO ledger_events (seq, entry_id, kind, note) VALUES (4, ?, 'gap', 'stray uncommitted work')", uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	_ = stray.Raw(func(any) error { return driver.ErrBadConn })
	_ = stray.Close()
	if got := f.status(); got.LastSeq != 3 {
		t.Fatalf("uncommitted ledger work visible in the committed head: %+v", got)
	}
	run("after-commit", 1)
	if st := f.status(); st.PlanPos != 6 || st.PlanItems != 11 {
		t.Fatalf("after a batch committed before the crash: %+v", st)
	}

	f.catchUp(opts)
	f.expectAfter(0, expected)
	final := f.entries()
	for i, e := range prefix {
		if final[i] != e {
			t.Fatalf("committed entry changed on recovery: %+v -> %+v", e, final[i])
		}
	}
	if st := f.status(); st.CaptureBoundary != planBoundary || !st.HistoryGap {
		t.Fatalf("recovery did not finish the same plan: boundary %s, want %s (%+v)", st.CaptureBoundary, planBoundary, st)
	}
	if p := f.publication(c4); p.LegacyID.Valid {
		t.Fatalf("publication with a gap notice is certified: %+v", p)
	}
	if p := f.publication(c3); !p.LegacyID.Valid {
		t.Fatalf("publication before any notice is not certified: %+v", p)
	}
	f.invariants()
	f.payloads()
}

// gc: a controlled single-session DOLT_GC keeps the committed ledger, a plan
// item whose source commit was collected becomes an explicit gap, and the
// boundary that GC made unprovable is a durable gap before new additions.
func (h *harness) gc(t *testing.T) {
	f := h.newFixture(t, "ledger_gc")
	f.init()
	a := f.event("updated")
	p1 := f.commit("p1")
	f.catchUp(eventledger.Options{})
	b := f.event("closed")
	p2 := f.commit("p2")
	f.event("closed")
	p3 := f.commit("p3: reset away before GC")
	f.resetMain(p2)
	d := f.event("updated")
	p4 := f.commit("p4")
	restore := eventledger.SetFault(func(p string) error {
		if p == "before-commit" {
			return errors.New("stop before applying")
		}
		return nil
	})
	if _, err := eventledger.CatchUp(h.ctx, f.db, f.name, eventledger.Options{}); err == nil {
		t.Fatal("expected the planned capture to stop")
	}
	restore()
	planned := f.status()
	if planned.PlanItems != 4 || planned.PlanPos != 0 {
		t.Fatalf("expected a committed, unapplied 4-item plan: %+v", planned)
	}
	prefix := f.entries()
	ledgerHead, mainHead := planned.Head, f.head("main")

	f.disconnect()
	gcDB, err := sql.Open("mysql", dsn(f.name))
	if err != nil {
		t.Fatal(err)
	}
	gcConn, err := gcDB.Conn(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gcConn.ExecContext(h.ctx, "CALL DOLT_GC()"); err != nil {
		t.Fatalf("DOLT_GC: %v", err)
	}
	_ = gcConn.Close()
	_ = gcDB.Close()
	f.connect()

	if f.head(eventledger.Branch) != ledgerHead || f.head("main") != mainHead {
		t.Fatal("GC moved a committed branch head")
	}
	if !reflect.DeepEqual(f.entries(), prefix) {
		t.Fatal("GC changed committed ledger entries")
	}
	if f.commitExists(p3) {
		t.Fatalf("precondition: GC retained unreachable commit %s", p3)
	}

	// One run finishes the interrupted plan (its collected commit becomes a
	// gap) and then captures the next interval, whose boundary GC made
	// unprovable: a second, durable gap.
	if res := f.catchUp(eventledger.Options{}); !res.Gap || !res.Captured {
		t.Fatalf("resume after GC: %+v", res)
	}
	f.expectAfter(0, seqOf(gap, ev(p1, a), ev(p2, b), gap, disc, ev(p4, d), gap))
	es := f.entries()
	if !strings.Contains(es[3].Note.String, "contents are unavailable") || !strings.Contains(es[len(es)-1].Note.String, "no longer provably retained") {
		t.Fatalf("gap reasons: %q / %q", es[3].Note.String, es[len(es)-1].Note.String)
	}

	e := f.event("label_added")
	p5 := f.commit("p5 after GC")
	before := f.status().LastSeq
	if res := f.catchUp(eventledger.Options{}); res.Gap {
		t.Fatalf("retained interval after GC recorded a gap: %+v", res)
	}
	f.expectAfter(before, ev(p5, e))
	f.invariants()
	f.payloads()
}

// restore: the supported all-ref backup/restore keeps the ledger identity
// and committed prefix exactly; the restored database's unprovable boundary
// is a gap, and its regrown suffix has new immutable entry identities.
func (h *harness) restore(t *testing.T) {
	f := h.newFixture(t, "ledger_restore")
	f.init()
	a := f.event("updated")
	p1 := f.commit("p1")
	f.catchUp(eventledger.Options{})
	url := fmt.Sprintf("file:///tmp/ledger-backup-%d", time.Now().UnixNano())
	f.exec("CALL DOLT_BACKUP('add', 'ledger_bk', ?)", url)
	f.exec("CALL DOLT_BACKUP('sync', 'ledger_bk')")
	atBackup, backupEntries := f.status(), f.entries()

	f.event("closed")
	f.commit("p2 after backup")
	f.catchUp(eventledger.Options{})
	original := f.entries()

	f.exec("CALL DOLT_BACKUP('restore', ?, 'ledger_restored')", url)
	r := h.attach(t, "ledger_restored")
	rs := r.status()
	if rs.LedgerID != atBackup.LedgerID || rs.ZeroEntryID != atBackup.ZeroEntryID || rs.LastSeq != atBackup.LastSeq ||
		rs.LastEntryID != atBackup.LastEntryID || rs.CaptureBoundary != atBackup.CaptureBoundary {
		t.Fatalf("restored checkpoint %+v, backup %+v", rs, atBackup)
	}
	if !reflect.DeepEqual(r.entries(), backupEntries) {
		t.Fatal("restored committed ledger prefix differs from the backup")
	}
	r.ledgerClean()

	c := r.event("reopened")
	q2 := r.commit("q2 on restored database")
	if res := r.catchUp(eventledger.Options{}); !res.Gap {
		t.Fatalf("restored database's unprovable boundary did not record a gap: %+v", res)
	}
	after := r.entries()[atBackup.LastSeq:]
	if after[0].Kind != "gap" || !reflect.DeepEqual(natives(after), ev(q2, c)) {
		t.Fatalf("restored suffix: %+v", after)
	}
	if original[atBackup.LastSeq].EntryID == after[0].EntryID {
		t.Fatal("regrown suffix reused an immutable entry identity")
	}
	if !reflect.DeepEqual(natives(r.entries()[:atBackup.LastSeq]), ev(p1, a)) {
		t.Fatal("restored prefix lost the original publication")
	}
	r.invariants()
	r.payloads()
}
