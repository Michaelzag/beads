package eventledger

import (
	"context"
	"fmt"
	"slices"
)

// reflogRow is one DOLT_REFLOG() row: a ref moved to commit.
type reflogRow struct {
	Ref, Commit string
}

// step is one ordered observation: main moved to Head, or coverage at this
// point is unprovable (Gap holds the reason). A Reobserved head comes from a
// stretch of the journal that may overlap an earlier observation, so it may
// repeat a transition already recorded.
type step struct {
	Head, Gap  string
	Reobserved bool
}

// position is a capture boundary inside the journal: a ledger-branch commit
// whose transition is proven in a snapshot, and the main rows after it that
// are already captured (Count of them, Last being the newest).
type position struct {
	Anchor string
	Count  int64
	Last   string
}

// oldestFirst reverses a DOLT_REFLOG snapshot, which is emitted most recent
// first.
func oldestFirst(newestFirst []reflogRow) []reflogRow {
	rows := slices.Clone(newestFirst)
	slices.Reverse(rows)
	return rows
}

// certifiedAt returns the position of commit's only ledger-ref row when that
// row is a proven transition.
//
// DOLT_REFLOG derives rows from a finite FIFO ring of root records and emits
// the first retained record's refs as ordinary rows, so a row alone does not
// prove a transition was observed. A ledger row is a proven transition only if
// it occurs once and an earlier, distinct ledger row is also retained; every
// later record is then retained too.
func certifiedAt(rows []reflogRow, commit string) (int, bool) {
	at, count := -1, 0
	for i, r := range rows {
		if r.Ref == ledgerRef && r.Commit == commit {
			at, count = i, count+1
		}
	}
	if count != 1 || !slices.ContainsFunc(rows[:at], func(r reflogRow) bool { return r.Ref == ledgerRef }) {
		return -1, false
	}
	return at, true
}

func mainHeads(rows []reflogRow) []step {
	var out []step
	for _, r := range rows {
		if r.Ref == sourceRef {
			out = append(out, step{Head: r.Commit})
		}
	}
	return out
}

// anchorAt is the position after every main row following ledger row i.
func anchorAt(rows []reflogRow, i int) position {
	p := position{Anchor: rows[i].Commit}
	for _, s := range mainHeads(rows[i+1:]) {
		p.Count, p.Last = p.Count+1, s.Head
	}
	return p
}

// checkLedgerHead refuses a snapshot in which the ledger branch moved after
// head, the ledger head this indexer holds under its lock.
func checkLedgerHead(rows []reflogRow, head string) error {
	last := -1
	for i, r := range rows {
		if r.Ref == ledgerRef {
			last = i
		}
	}
	if last >= 0 && rows[last].Commit != head {
		return fmt.Errorf("event ledger: ledger branch moved to %s by another writer", rows[last].Commit)
	}
	return nil
}

// continueFrom reads the main transitions after a certified boundary from
// one snapshot. ok is false when the boundary is no longer provable: its
// anchor is not a proven transition, or the captured rows after it differ.
// next is the newest provable position covering the whole snapshot.
func continueFrom(rows []reflogRow, from position) (steps []step, next position, ok bool) {
	at, ok := certifiedAt(rows, from.Anchor)
	if !ok {
		return nil, position{}, false
	}
	mains := mainHeads(rows[at+1:])
	if int64(len(mains)) < from.Count || (from.Count > 0 && mains[from.Count-1].Head != from.Last) {
		return nil, position{}, false
	}
	next = anchorAt(rows, at)
	if k, ok := newestCertified(rows); ok && k > at {
		next = anchorAt(rows, k)
	}
	return mains[from.Count:], next, true
}

// newestCertified returns the newest ledger row that is a proven transition:
// every record after it is retained in this snapshot.
func newestCertified(rows []reflogRow) (int, bool) {
	for j := len(rows) - 1; j >= 0; j-- {
		if rows[j].Ref == ledgerRef {
			if k, ok := certifiedAt(rows, rows[j].Commit); ok && k == j {
				return j, true
			}
		}
	}
	return -1, false
}

// headsSplit returns every main head in order. Heads before split may repeat
// an earlier observation when prior is set; heads after a proven anchor at
// split happened after it and are positively new.
func headsSplit(rows []reflogRow, split int, prior bool) []step {
	var out []step
	for i, r := range rows {
		if r.Ref == sourceRef {
			out = append(out, step{Head: r.Commit, Reobserved: prior && i < split})
		}
	}
	return out
}

func hasLedgerRow(rows []reflogRow, commit string) bool {
	return slices.ContainsFunc(rows, func(r reflogRow) bool { return r.Ref == ledgerRef && r.Commit == commit })
}

// joinMarkerSnapshot joins a committed observation to the snapshot read after
// its marker. Their overlap is unprovable, so a gap separates them, and the
// snapshot's rows before its anchor are re-observations. With a proven
// anchor it returns the plan's steps and the next position; otherwise
// anchored is false and steps is the observation to keep, the snapshot's
// heads included.
func joinMarkerSnapshot(observed []step, rows2 []reflogRow, marker string) (steps []step, next position, anchored bool, err error) {
	steps = append(slices.Clone(observed), step{Gap: fmt.Sprintf("source reflog may have evicted %s transitions between two capture observations", SourceBranch)})
	if hasLedgerRow(rows2, marker) {
		if err := checkLedgerHead(rows2, marker); err != nil {
			return nil, position{}, false, err
		}
		if k, ok := newestCertified(rows2); ok {
			return append(steps, headsSplit(rows2, k, true)...), anchorAt(rows2, k), true, nil
		}
	}
	return append(steps, headsSplit(rows2, len(rows2), true)...), position{}, false, nil
}

func readReflog(ctx context.Context, q querier) ([]reflogRow, error) {
	rows, err := q.QueryContext(ctx, "SELECT ref, commit_hash FROM dolt_reflog()")
	if err != nil {
		return nil, fmt.Errorf("event ledger: source reflog unavailable: %w", err)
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
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("event ledger: source reflog unavailable: %w", err)
	}
	return oldestFirst(out), nil
}
