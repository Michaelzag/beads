package eventledger_test

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/steveyegge/beads/internal/storage/eventledger"
)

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
	// After recovering p5, the same retained stretch shows main moving back
	// to p4: a genuine move, noticed even though p4 is published by then.
	f.resetMain(p4)

	before := f.status().LastSeq
	// The churn left no proven ledger row to anchor on: the pass commits its
	// observation together with a marker before reading again. Interrupted
	// there, it leaves no public trace, and the next run resumes exactly that
	// observation.
	f.interrupt(eventledger.Options{}, "after-observation", 1)
	if n := f.describe("SELECT COUNT(*) FROM ledger_observation " + ledgerAsOf); n == "[0]" {
		t.Fatal("observation was not committed with its marker")
	}
	if st := f.status(); st.LastSeq != before || st.PlanItems != 0 {
		t.Fatalf("an unanchored observation changed public state: %+v", st)
	}
	if res := f.catchUp(eventledger.Options{}); !res.Gap {
		t.Fatalf("evicted boundary did not record a gap: %+v", res)
	}
	// Within the retained stretch, p2 and p4 then p5 are new publications
	// and the move back to p4 is a discontinuity. The observation is joined
	// to a second, marker-anchored snapshot whose overlap with it cannot be
	// proven: a second explicit gap, after which repeated states are silent.
	f.expectAfter(before, seqOf(gap, ev(p2, b), ev(p4, d), ev(p5, e), disc, gap))
	if st := f.status(); st.ThroughCommit != p4 {
		t.Fatalf("indexed state %s, want %s", st.ThroughCommit, p4)
	}
	if n := f.describe("SELECT COUNT(*) FROM ledger_observation " + ledgerAsOf); n != "[0]" {
		t.Fatalf("anchored observation not cleared with its plan: %s", n)
	}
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
