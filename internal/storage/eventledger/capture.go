package eventledger

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// reflogRow is one DOLT_REFLOG() row: a ref moved to commit.
type reflogRow struct {
	Ref, Commit string
}

// window is the ordered main observation for one capture interval.
type window struct {
	// Heads are the states main moved to inside the interval, oldest first.
	Heads []string
	// Lost: the previous completed boundary is not provably retained, so main
	// transitions in the interval since it may be missing.
	Lost bool
	// Initial: there is no previous boundary; Heads starts at the oldest
	// retained main state.
	Initial bool
}

var (
	errMarkerUncertified = errors.New("capture marker has no retained predecessor")
	errNoChange          = errors.New("no main transition since the completed boundary")
)

// analyzeWindow selects, from one reflog snapshot (most recent first, as
// DOLT_REFLOG emits it), the main transitions between the completed boundary
// marker and the new marker.
//
// DOLT_REFLOG derives rows from a finite FIFO ring of root records and emits
// the first retained record's refs as ordinary rows, so a row alone does not
// prove a transition was observed. A marker row is a proven transition only
// if an earlier, distinct row for the ledger ref is also retained; then every
// later record is retained too. An unproven or ambiguous boundary is loss.
//
// marker is empty when only checking for change: the window then runs to the
// end of the snapshot and errNoChange reports a proven quiet interval.
func analyzeWindow(newestFirst []reflogRow, boundary, marker string) (window, error) {
	rows := slices.Clone(newestFirst)
	slices.Reverse(rows)
	end := len(rows)
	if marker != "" {
		end = -1
		for i, r := range rows {
			if r.Ref != ledgerRef {
				continue
			}
			if end >= 0 {
				return window{}, fmt.Errorf("event ledger: ledger branch moved after capture marker %s by another writer", marker)
			}
			if r.Commit != marker {
				continue
			}
			end = i
		}
		if end < 0 {
			return window{}, fmt.Errorf("event ledger: capture marker %s absent from the source reflog", marker)
		}
		if !hasLedgerRowBefore(rows, end) {
			return window{}, errMarkerUncertified
		}
	}
	w := window{Initial: boundary == ""}
	start := 0
	if boundary != "" {
		at, count := -1, 0
		for i := range end {
			if rows[i].Ref == ledgerRef && rows[i].Commit == boundary {
				at, count = i, count+1
			}
		}
		if count == 1 && hasLedgerRowBefore(rows, at) {
			start = at + 1
		} else {
			w.Lost = true
		}
	}
	for _, r := range rows[start:end] {
		if r.Ref == sourceRef {
			w.Heads = append(w.Heads, r.Commit)
		}
	}
	if marker == "" && !w.Initial && !w.Lost && len(w.Heads) == 0 {
		return w, errNoChange
	}
	if (w.Initial || w.Lost) && len(w.Heads) == 0 && marker != "" {
		return window{}, fmt.Errorf("event ledger: no retained %s state in the source reflog", SourceBranch)
	}
	return w, nil
}

func hasLedgerRowBefore(rows []reflogRow, i int) bool {
	return slices.ContainsFunc(rows[:i], func(r reflogRow) bool { return r.Ref == ledgerRef })
}

func readReflog(ctx context.Context, q querier) ([]reflogRow, error) {
	rows, err := q.QueryContext(ctx, "SELECT ref, commit_hash FROM dolt_reflog()")
	if err != nil {
		return nil, fmt.Errorf("event ledger: read source reflog: %w", err)
	}
	defer rows.Close()
	var out []reflogRow
	for rows.Next() {
		var r reflogRow
		if err := rows.Scan(&r.Ref, &r.Commit); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// planItem is one durable step of a capture plan.
type planItem struct {
	Pos    int64
	Kind   string // kindPublication, kindGap or kindDiscontinuity
	Commit string // publication commit, or the head main moved to
	Parent string // publication first parent; empty for a root commit
	Note   string
}

// planner turns an observation window into an exact ordered plan.
type planner struct {
	ctx     context.Context
	q       querier
	through string
	anyPub  bool // the ledger already holds publications
	planned map[string]bool
	items   []planItem
}

func (p *planner) add(kind, commit, parent, note string) {
	p.items = append(p.items, planItem{Pos: int64(len(p.items) + 1), Kind: kind, Commit: commit, Parent: parent, Note: boundedNote(note)})
}

func (p *planner) known(c string) (bool, error) {
	if p.planned[c] {
		return true, nil
	}
	if !p.anyPub {
		return false, nil
	}
	var n int
	if err := p.q.QueryRowContext(p.ctx, "SELECT COUNT(*) FROM ledger_publications WHERE commit_hash = ?", c).Scan(&n); err != nil {
		return false, fmt.Errorf("event ledger: publication lookup: %w", err)
	}
	return n > 0, nil
}

// buildPlan records, for each observed main state in order, a discontinuity
// notice when main did not advance by first parent from the previous state,
// and every not yet published commit on the first-parent path to it, oldest
// first. A lost or unprovable interval is an explicit gap before the
// recoverable suffix.
func buildPlan(ctx context.Context, q querier, through string, anyPub bool, w window, prevBoundary string) ([]planItem, error) {
	p := &planner{ctx: ctx, q: q, through: through, anyPub: anyPub, planned: map[string]bool{}}
	if w.Lost {
		p.add(kindGap, "", "", fmt.Sprintf("capture boundary %s is no longer provably retained in the source reflog; %s transitions after indexed commit %s may be missing", prevBoundary, SourceBranch, through))
	}
	if w.Initial {
		// The reflog is a truncatable ring, and no supported source state
		// proves that the oldest retained record is the database's
		// inception, even when it shows main at a root commit. Coverage
		// before it is therefore unprovable; the recoverable first-parent
		// publications follow the gap.
		p.add(kindGap, "", "", fmt.Sprintf("ledger initialized: coverage of %s before its oldest retained reflog state %s is unprovable; its recoverable first-parent publications follow", SourceBranch, w.Heads[0]))
	}
	for _, head := range w.Heads {
		if err := p.observe(head); err != nil {
			return nil, err
		}
	}
	return p.items, nil
}

func (p *planner) observe(head string) error {
	if err := validHash(head); err != nil {
		return err
	}
	if head == p.through {
		return nil
	}
	known, err := p.known(head)
	if err != nil {
		return err
	}
	if known {
		p.add(kindDiscontinuity, head, "", fmt.Sprintf("%s moved from %s to already published %s", SourceBranch, orNone(p.through), head))
		p.through = head
		return nil
	}
	firstParent, err := p.ancestry(head)
	if err != nil {
		return err
	}
	// The range excludes everything reachable from the through commit,
	// including side-branch commits that a merge published only as part of
	// the merge. Outside the range the walk follows first parents one commit
	// at a time, so it always stops at a commit this ledger published (or a
	// root), never at a merely reachable one.
	parentOf := func(c string) (string, error) {
		if parent, ok := firstParent[c]; ok {
			return parent, nil
		}
		parents, err := commitParents(p.ctx, p.q, c)
		if err != nil {
			return "", err
		}
		first := ""
		if len(parents) > 0 {
			first = parents[0]
		}
		firstParent[c] = first
		return first, nil
	}
	var chain []string
	fork := ""
	for c := head; ; {
		chain = append(chain, c)
		parent, err := parentOf(c)
		if err != nil {
			return err
		}
		if parent == "" {
			break
		}
		if k, err := p.known(parent); err != nil {
			return err
		} else if k {
			fork = parent
			break
		}
		c = parent
	}
	if p.through != "" && fork != p.through {
		p.add(kindDiscontinuity, head, "", fmt.Sprintf("%s moved from %s to %s, which does not descend from it by first parent (fork point %s)", SourceBranch, p.through, head, orNone(fork)))
	}
	slices.Reverse(chain)
	for _, c := range chain {
		p.add(kindPublication, c, firstParent[c], "")
		p.planned[c] = true
	}
	p.through = head
	return nil
}

// ancestry maps every commit reachable from head but not from the current
// through commit to its first parent ("" for a root). A through commit whose
// object is gone (reset away, then collected) bounds nothing; the walk then
// stops at the nearest already published commit instead.
func (p *planner) ancestry(head string) (map[string]string, error) {
	spec := head
	if p.through != "" {
		spec = p.through + ".." + head
	}
	out, err := logParents(p.ctx, p.q, spec)
	if err == nil || p.through == "" {
		return out, err
	}
	exists, probeErr := commitExists(p.ctx, p.q, p.through)
	if probeErr != nil || exists {
		return nil, err
	}
	return logParents(p.ctx, p.q, head)
}

func logParents(ctx context.Context, q querier, spec string) (map[string]string, error) {
	rows, err := q.QueryContext(ctx, "SELECT commit_hash, parents FROM dolt_log('"+spec+"', '--parents')")
	if err != nil {
		return nil, fmt.Errorf("event ledger: read history %s: %w", spec, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var h, parents string
		if err := rows.Scan(&h, &parents); err != nil {
			return nil, err
		}
		first := ""
		if ps := splitParents(parents); len(ps) > 0 {
			first = ps[0]
		}
		out[h] = first
	}
	return out, rows.Err()
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}
