package eventledger_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/storage/eventledger"
	"github.com/steveyegge/beads/internal/storage/versioncontrolops"
)

// interrupt runs one follower catch-up that stops with an injected crash at
// the at-th occurrence of point.
func (f *fixture) interrupt(opts eventledger.Options, point string, at int) {
	f.t.Helper()
	crash := errors.New("injected crash")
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
	if _, err := eventledger.CatchUp(f.ctx, f.db, f.name, opts); !errors.Is(err, crash) {
		f.t.Fatalf("expected injected crash at %s #%d, got %v", point, at, err)
	}
}

// divergence: a discontinuity toward unpublished commits never names them as
// indexed before their additions are committed, and main returning by first
// parent to an already published commit is an advance, not a notice.
func (h *harness) divergence(t *testing.T) {
	f := h.newFixture(t, "ledger_divergence")
	f.init()
	f.event("updated")
	pa := f.commit("pa")
	f.event("closed")
	pb := f.commit("pb")
	f.catchUp(eventledger.Options{})
	mark := f.status().LastSeq

	f.resetMain(pa)
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, disc)
	f.resetMain(pb)
	if res := f.catchUp(eventledger.Options{}); res.Notices != 0 || f.status().ThroughCommit != pb {
		t.Fatalf("first-parent return to published %s: %+v, through %s", pb, res, f.status().ThroughCommit)
	}
	f.expectAfter(mark, disc)

	// main jumps from pb straight onto a divergent, unpublished chain.
	f.exec("CALL DOLT_CHECKOUT('-b', 'diverge', ?)", pa)
	y1 := f.event("updated")
	q1 := f.commit("q1 diverges")
	y2 := f.event("closed")
	q2 := f.commit("q2")
	f.exec("CALL DOLT_CHECKOUT('main')")
	f.resetMain(q2)
	mark = f.status().LastSeq
	f.interrupt(eventledger.Options{BatchSize: 1}, "before-commit", 2)
	if st := f.status(); st.ThroughCommit != pb || st.LastSeq != mark+1 {
		t.Fatalf("after only the discontinuity committed: %+v (want through %s)", st, pb)
	}
	f.interrupt(eventledger.Options{BatchSize: 1}, "before-commit", 2)
	if st := f.status(); st.ThroughCommit != q1 {
		t.Fatalf("after the first divergent publication: through %s, want %s", st.ThroughCommit, q1)
	}
	f.catchUp(eventledger.Options{BatchSize: 1})
	f.expectAfter(mark, seqOf(disc, ev(q1, y1), ev(q2, y2)))
	if f.status().ThroughCommit != q2 {
		t.Fatalf("through %s, want %s", f.status().ThroughCommit, q2)
	}
	f.invariants()
	f.payloads()
}

// largePublication: one publication larger than the batch budget spans
// batches with its progress committed in each; an interruption resumes it
// without replay or loss, and only the final chunk records the publication.
func (h *harness) largePublication(t *testing.T) {
	f := h.newFixture(t, "ledger_large")
	f.init()
	f.catchUp(eventledger.Options{})
	var ids []string
	for range 23 {
		ids = append(ids, f.event("updated"))
	}
	big := f.commit("one large publication")
	restore := eventledger.SetFollowerBatchEvents(5)
	defer restore()
	mark := f.status().LastSeq
	before := f.status().ThroughCommit
	f.interrupt(eventledger.Options{}, "before-commit", 3)
	st := f.status()
	if !st.PublicationInProgress || st.LastSeq != mark+10 || st.ThroughCommit != before {
		t.Fatalf("after two chunks: %+v", st)
	}
	for _, p := range f.publications() {
		if p.Commit == big {
			t.Fatalf("incomplete publication recorded: %+v", p)
		}
	}
	prefix := f.entries()
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, ev(big, ids...))
	for i, e := range prefix {
		if f.entries()[i] != e {
			t.Fatalf("committed chunk changed on resume: %+v", e)
		}
	}
	p := f.publication(big)
	if !p.FirstSeq.Valid || p.FirstSeq.Int64 != mark+1 || p.ThroughSeq != mark+23 || !p.LegacyID.Valid {
		t.Fatalf("large publication record %+v", p)
	}
	if st := f.status(); st.PublicationInProgress || st.ThroughCommit != big {
		t.Fatalf("completed publication state %+v", st)
	}
	f.invariants()
	f.payloads()
}

// missingHistory: in a shallow clone, the first-parent walk reaches a commit
// whose object is absent. The publication above it is an explicit gap, and
// every recoverable later publication is kept.
func (h *harness) missingHistory(t *testing.T) {
	src := h.newFixture(t, "ledger_shallow_src")
	var cs []string
	for i := range 3 {
		src.event("updated")
		cs = append(cs, src.commit(fmt.Sprintf("c%d", i+1)))
	}
	e4 := src.event("closed")
	c4 := src.commit("c4")
	url := fmt.Sprintf("file:///tmp/ledger-shallow-%d", time.Now().UnixNano())
	src.exec("CALL DOLT_REMOTE('add', 'origin', ?)", url)
	src.exec("CALL DOLT_PUSH('origin', 'main')")
	src.exec("CALL DOLT_CLONE('--depth', '2', ?, 'ledger_shallow')", url)
	f := h.attach(t, "ledger_shallow")
	if !f.commitExists(cs[2]) || f.commitExists(cs[1]) {
		t.Fatalf("precondition: shallow clone should hold c3 but not its parent c2")
	}
	f.init()
	if res := f.catchUp(eventledger.Options{}); !res.Gap {
		t.Fatalf("shallow capture: %+v", res)
	}
	f.expectAfter(0, seqOf(gap, gap, ev(c4, e4)))
	if note := f.entries()[1].Note.String; !strings.Contains(note, "contents are unavailable") {
		t.Fatalf("missing-history gap reason %q", note)
	}
	mark := f.status().LastSeq
	e5 := f.event("reopened")
	c5 := f.commit("c5 in the clone")
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, ev(c5, e5))
	f.invariants()
	f.payloads()
}

// maintenanceSnapshot: a flatten publishes the whole events table at a
// commit whose first parent has none, reached by a discontinuity. Rows the
// prior main state already held are carried over, never republished as
// native entries; a ledger first initialized after a flatten and GC has no
// prior state, so the snapshot is an explicit gap with no native baseline.
func (h *harness) maintenanceSnapshot(t *testing.T) {
	f := h.newFixture(t, "ledger_flatten")
	f.init()
	a := f.event("updated")
	p1 := f.commit("p1")
	f.catchUp(eventledger.Options{})
	f.expectAfter(0, seqOf(gap, ev(p1, a)))
	if err := versioncontrolops.Flatten(f.ctx, f.main); err != nil {
		t.Fatalf("flatten: %v", err)
	}
	flat := f.head("main")
	mark := f.status().LastSeq
	if res := f.catchUp(eventledger.Options{}); res.Gap {
		t.Fatalf("flatten of a fully captured state recorded a gap: %+v", res)
	}
	f.expectAfter(mark, disc)
	if p := f.publication(flat); p.FirstSeq.Valid || p.LegacyID.Valid {
		t.Fatalf("flatten snapshot publication %+v", p)
	}
	mark = f.status().LastSeq
	b := f.event("closed")
	p2 := f.commit("p2 after flatten")
	f.catchUp(eventledger.Options{})
	f.expectAfter(mark, ev(p2, b))
	f.invariants()
	f.payloads()

	g := h.newFixture(t, "ledger_flatten_initial")
	g.event("updated")
	g.commit("q1")
	g.event("closed")
	g.commit("q2")
	if err := versioncontrolops.Flatten(g.ctx, g.main); err != nil {
		t.Fatalf("flatten: %v", err)
	}
	g.gcAlone()
	g.init()
	g.catchUp(eventledger.Options{})
	if got := natives(g.entries()); len(got) != 0 {
		t.Fatalf("snapshot rows published as native baseline: %v", got)
	}
	g.expectAfter(0, seqOf(gap, gap))
	if note := g.entries()[1].Note.String; !strings.Contains(note, "no provable original publication") {
		t.Fatalf("snapshot gap reason %q", note)
	}
	c := g.event("label_added")
	q3 := g.commit("q3 after flatten")
	g.catchUp(eventledger.Options{})
	g.expectAfter(2, ev(q3, c))
	g.invariants()
	g.payloads()
}

// introduction: an events table that appears already populated is an
// ordinary publication when main reached it by a first-parent advance from
// the indexed state, and when it is a merge; its rows are native additions.
func (h *harness) introduction(t *testing.T) {
	plain := func(name string) *fixture {
		if _, err := h.admin.ExecContext(h.ctx, "CREATE DATABASE `"+name+"`"); err != nil {
			t.Fatal(err)
		}
		f := h.attach(t, name)
		f.exec("CREATE TABLE notes (id INT PRIMARY KEY)")
		f.commit("schema: notes only")
		return f
	}
	f := plain("ledger_introduce")
	f.init()
	f.catchUp(eventledger.Options{})
	mark := f.status().LastSeq
	f.exec(eventsDDL)
	a, b := f.event("updated"), f.event("closed")
	intro := f.commit("ordinary: events table introduced with rows")
	if res := f.catchUp(eventledger.Options{}); res.Gap {
		t.Fatalf("ordinary introduction recorded a gap: %+v", res)
	}
	f.expectAfter(mark, ev(intro, a, b))
	if p := f.publication(intro); !p.LegacyID.Valid {
		t.Fatalf("ordinary introduction not certified: %+v", p)
	}
	f.invariants()
	f.payloads()

	// main jumps (a discontinuity) onto a merge whose first parent has no
	// events table: the merge still publishes the side branch's additions.
	g := plain("ledger_introduce_merge")
	g.init()
	g.catchUp(eventledger.Options{})
	base := g.head("main")
	g.exec("CALL DOLT_CHECKOUT('-b', 'side', ?)", base)
	g.exec(eventsDDL)
	x := g.event("label_added")
	g.commit("side: events table with a row")
	y := g.event("dependency_added")
	g.commit("side: another row")
	g.exec("CALL DOLT_CHECKOUT('-b', 'integ', ?)", base)
	g.exec("INSERT INTO notes VALUES (1)")
	g.commit("integ: notes")
	var merge, ff, conflicts, msg string
	if err := g.main.QueryRowContext(g.ctx, "CALL DOLT_MERGE('side', '--no-ff', '-m', 'merge side')").Scan(&merge, &ff, &conflicts, &msg); err != nil {
		t.Fatal(err)
	}
	g.exec("CALL DOLT_CHECKOUT('main')")
	g.exec("INSERT INTO notes VALUES (2)")
	g.commit("main: diverging notes")
	g.catchUp(eventledger.Options{})
	mark = g.status().LastSeq
	g.resetMain(merge)
	if res := g.catchUp(eventledger.Options{}); res.Gap {
		t.Fatalf("merge introduction recorded a gap: %+v", res)
	}
	g.expectAfter(mark, seqOf(disc, ev(merge, x, y)))
	g.invariants()
	g.payloads()
}

// gcAlone runs DOLT_GC on a single session with every fixture session closed.
func (f *fixture) gcAlone() {
	f.t.Helper()
	f.disconnect()
	db := f.h.open(f.t, f.name)
	conn, err := db.Conn(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	if _, err := conn.ExecContext(f.ctx, "CALL DOLT_GC()"); err != nil {
		f.t.Fatalf("DOLT_GC: %v", err)
	}
	_ = conn.Close()
	_ = db.Close()
	f.connect()
}
