package eventledger_test

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/storage/dolt"
	"github.com/steveyegge/beads/internal/storage/eventledger"
	"github.com/steveyegge/beads/internal/types"
)

// onLedger renders a one-column query run on a session switched to the
// ledger branch revision; the session is discarded afterwards.
func (f *fixture) onLedger(q string) string {
	f.t.Helper()
	conn, err := f.db.Conn(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }()
	if _, err := conn.ExecContext(f.ctx, "USE `"+f.name+"/"+eventledger.Branch+"`"); err != nil {
		f.t.Fatal(err)
	}
	rows, err := conn.QueryContext(f.ctx, q)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, vals[0].String)
	}
	return "[" + strings.Join(out, " ") + "]"
}

// shallowBeadsSchema: a shallow clone of a real migrated Beads database. The
// ledger branch starts at the clone's oldest commit, which already holds the
// Beads tables, views and foreign keys; init must clear that inherited
// schema on the ledger branch only, leaving main's catalog and data intact,
// then capture with explicit coverage gaps and every recoverable addition.
func (h *harness) shallowBeadsSchema(t *testing.T) {
	name := "ledger_beads_src"
	store, err := dolt.New(h.ctx, &dolt.Config{
		Path: t.TempDir(), Database: name, ServerHost: "127.0.0.1", ServerPort: 3306, ServerUser: "root",
		CreateIfMissing: true, CommitterName: "Ledger Fixture", CommitterEmail: "fixture@example.invalid", MaxOpenConns: 2,
	})
	if err != nil {
		t.Fatalf("open managed store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.SetConfig(h.ctx, "issue_prefix", "sb"); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		id := fmt.Sprintf("sb-%d", i+1)
		if err := store.CreateIssue(h.ctx, &types.Issue{ID: id, Title: id, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask}, "shallow-actor"); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if err := store.AddLabel(h.ctx, id, "fixture", "shallow-actor"); err != nil {
			t.Fatalf("label %s: %v", id, err)
		}
	}
	if err := store.AddDependency(h.ctx, &types.Dependency{IssueID: "sb-2", DependsOnID: "sb-1", Type: types.DepBlocks}, "shallow-actor"); err != nil {
		t.Fatalf("dependency: %v", err)
	}
	if err := store.UpdateIssue(h.ctx, "sb-3", map[string]interface{}{"title": "sb-3 renamed"}, "shallow-actor"); err != nil {
		t.Fatalf("update: %v", err)
	}
	if err := store.CloseIssue(h.ctx, "sb-2", "fixture: done", "shallow-actor", ""); err != nil {
		t.Fatalf("close: %v", err)
	}
	src := h.attach(t, name)
	url := fmt.Sprintf("file:///tmp/ledger-beads-shallow-%d", time.Now().UnixNano())
	src.exec("CALL DOLT_REMOTE('add', 'origin', ?)", url)
	src.exec("CALL DOLT_PUSH('origin', 'main')")
	src.exec("CALL DOLT_CLONE('--depth', '2', ?, 'ledger_beads_shallow')", url)

	f := h.attach(t, "ledger_beads_shallow")
	head := f.head("main")
	parent := strings.Trim(f.describe("SELECT parents FROM dolt_log('"+head+"', '--parents') LIMIT 1"), "[]")
	grand := strings.Trim(f.describe("SELECT parents FROM dolt_log('"+parent+"', '--parents') LIMIT 1"), "[]")
	if !f.commitExists(parent) || f.commitExists(grand) {
		t.Fatalf("precondition: shallow clone should hold %s but not its parent %s", parent, grand)
	}
	if fks := f.describe("SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = DATABASE() AND REFERENCED_TABLE_NAME IS NOT NULL"); fks == "[0]" {
		t.Fatal("precondition: the Beads schema has no foreign keys")
	}
	mainTables := f.describe("SHOW TABLES AS OF '" + parent + "'")
	if !strings.Contains(mainTables, "issues") || !strings.Contains(mainTables, "events") {
		t.Fatalf("precondition: the clone's oldest commit lacks the Beads tables: %s", mainTables)
	}
	sourceDigest := func() string {
		return f.describe("SELECT CONCAT(DOLT_HASHOF('main'), '/', (SELECT COUNT(*) FROM issues), '/', (SELECT COUNT(*) FROM events), '/', (SELECT COUNT(*) FROM labels), '/', (SELECT COUNT(*) FROM dependencies), '/', (SELECT COUNT(*) FROM dolt_status))")
	}
	before := sourceDigest()

	f.init()
	// SHOW TABLES AS OF lists views from the session's own schema, so the
	// ledger catalog is read on a session switched to the ledger revision;
	// ledgerClean (in invariants) proves that equals the committed head.
	// Views and triggers live in dolt_schemas, read as of the ledger head.
	ledgerTables := strings.Fields(strings.Trim(f.onLedger("SHOW FULL TABLES"), "[]"))
	slices.Sort(ledgerTables)
	want := []string{"ledger_capture", "ledger_checkpoint", "ledger_events", "ledger_meta", "ledger_observation", "ledger_plan", "ledger_publications"}
	if !reflect.DeepEqual(ledgerTables, want) {
		t.Fatalf("ledger branch catalog %v, want only %v", ledgerTables, want)
	}
	if n := f.describe("SELECT COUNT(*) FROM dolt_schemas " + ledgerAsOf); n != "[0]" {
		t.Fatalf("ledger branch kept %s inherited views or triggers", n)
	}
	if n := f.describe("SELECT COUNT(*) FROM dolt_schemas"); n == "[0]" {
		t.Fatal("main lost its views or triggers")
	}
	if res := f.catchUp(eventledger.Options{}); !res.Gap {
		t.Fatalf("shallow capture: %+v", res)
	}
	if after := sourceDigest(); after != before {
		t.Fatalf("source changed by ledger init/capture: %s -> %s", before, after)
	}
	added := strings.Fields(strings.Trim(f.describe("SELECT to_id FROM DOLT_DIFF('"+parent+"', '"+head+"', 'events') WHERE diff_type = 'added' AND to_event_type IN "+nativeTypeSQL+" ORDER BY to_id"), "[]"))
	if len(added) == 0 {
		t.Fatal("precondition: the head publication added no native events")
	}
	f.expectAfter(0, seqOf(gap, gap, ev(head, added...)))
	if note := f.entries()[1].Note.String; !strings.Contains(note, "contents are unavailable") {
		t.Fatalf("missing-history gap reason %q", note)
	}

	mark := f.status().LastSeq
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, created_at) VALUES (UUID(), 'sb-1', 'closed', 'clone-actor', UTC_TIMESTAMP())`)
	next := f.commit("clone: closed sb-1")
	f.catchUp(eventledger.Options{})
	later := strings.Fields(strings.Trim(f.describe("SELECT to_id FROM DOLT_DIFF('"+head+"', '"+next+"', 'events') WHERE diff_type = 'added'"), "[]"))
	f.expectAfter(mark, ev(next, later...))
	f.invariants()
	f.payloads()
}
