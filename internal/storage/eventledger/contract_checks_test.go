package eventledger_test

import (
	"database/sql"
	"database/sql/driver"
	"reflect"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/steveyegge/beads/internal/storage/eventledger"
)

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
