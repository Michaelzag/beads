package eventledger_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/dolt"
	"github.com/steveyegge/beads/internal/storage/eventledger"
	"github.com/steveyegge/beads/internal/types"
)

// ordinary: non-bd committed additions, including a pre-provenance schema,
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

	// A notification never observes the source or plans: with no plan
	// pending it does nothing; the follower captures.
	write("lf-2", true)
	notify("no pending capture plan")
	// A follower interrupted after committing its plan leaves durable work
	// that the next write's notification may apply, one bounded batch.
	f.interrupt(eventledger.Options{}, "before-commit", 1)
	if res := notify(""); res.Batches != 1 || res.PlanPending || res.Events == 0 || res.Captured {
		t.Fatalf("post-publication notification did not apply the pending plan: %+v", res)
	}
	if _, err := store.GetIssue(h.ctx, "lf-2"); err != nil {
		t.Fatalf("store unusable after notification: %v", err)
	}

	// A writer outside bd publishes with plain SQL; the follower captures it.
	f.exec(`INSERT INTO events (id, issue_id, event_type, actor, old_value, new_value, comment, created_at) VALUES (?, 'lf-1', 'closed', 'sql-actor', NULL, 'external', NULL, UTC_TIMESTAMP())`, uuid.NewString())
	f.commit("non-bd writer")
	notify("no pending capture plan")
	if res, err := store.CatchUpEventLedger(h.ctx, eventledger.Options{}); err != nil || res.Events != 1 {
		t.Fatalf("follower after a non-bd publication: %+v %v", res, err)
	}

	write("lf-1", false)
	f.interrupt(eventledger.Options{}, "before-commit", 1)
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

	// A notification commits at most its event budget, even inside one large
	// publication; the follower completes it.
	for range 450 {
		f.exec(`INSERT INTO events (id, issue_id, event_type, actor, created_at) VALUES (?, 'lf-1', 'updated', 'sql-actor', UTC_TIMESTAMP())`, uuid.NewString())
	}
	big := f.commit("non-bd: one large publication")
	before := f.status()
	f.interrupt(eventledger.Options{}, "before-commit", 1)
	for _, want := range []int{200, 200} {
		res := notify("")
		st := f.status()
		if res.Events != want || !res.PlanPending || !st.PublicationInProgress || st.ThroughCommit != before.ThroughCommit {
			t.Fatalf("bounded notification: %+v; status %+v", res, st)
		}
	}
	if res, err := store.CatchUpEventLedger(h.ctx, eventledger.Options{}); err != nil || res.Events != 50 || res.PlanPending {
		t.Fatalf("follower completing the large publication: %+v %v", res, err)
	}
	if p := f.publication(big); p.FirstSeq.Int64 != before.LastSeq+1 || p.ThroughSeq != before.LastSeq+450 {
		t.Fatalf("large publication record %+v (before seq %d)", p, before.LastSeq)
	}
	if got, w := natives(f.entries()), f.oracle(f.head("main")); !reflect.DeepEqual(got, w) {
		t.Fatalf("managed ledger differs from the first-parent oracle:\n got %v\n want %v", got, w)
	}
	f.invariants()
	f.payloads()
}
