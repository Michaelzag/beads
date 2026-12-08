package eventledger

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// reflogRow is one DOLT_REFLOG() row: a ref moved to commit, at a recorded
// time (second granularity; used only to compare two snapshots).
type reflogRow struct {
	Ref, Commit, At string
}

// step is one ordered observation: main moved to Head, or coverage at this
// point is unprovable (Gap holds the reason). Reobserved heads follow an
// unprovable overlap between two snapshots and may repeat earlier ones.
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

var (
	errMarkerUncertified = errors.New("capture marker has no retained predecessor")
	errMarkerAbsent      = errors.New("capture marker absent from the source reflog")
)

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
	for j := len(rows) - 1; j > at; j-- {
		if rows[j].Ref == ledgerRef {
			if k, ok := certifiedAt(rows, rows[j].Commit); ok && k == j {
				next = anchorAt(rows, j)
			}
			break
		}
	}
	return mains[from.Count:], next, true
}

// markerEnd locates the new marker and checks its transition is proven. A
// marker the journal did not record at all is an unavailable observation,
// not a foreign write.
func markerEnd(rows []reflogRow, marker string) (int, error) {
	if !slices.ContainsFunc(rows, func(r reflogRow) bool { return r.Ref == ledgerRef && r.Commit == marker }) {
		return -1, errMarkerAbsent
	}
	if err := checkLedgerHead(rows, marker); err != nil {
		return -1, err
	}
	if at, ok := certifiedAt(rows, marker); ok {
		return at, nil
	}
	return -1, errMarkerUncertified
}

// recoverFrom builds the steps for an interval whose start is not provable
// (initial capture, or the boundary was lost): an explicit gap, then every
// retained main transition in order. first is the snapshot that found the
// boundary unprovable; head was the ledger head when it was read, before the
// marker. rows2 is the marker snapshot.
//
// first's transitions are kept even if the ring evicted them before rows2.
// The two are proven contiguous when rows2 contains first's newest rows,
// timestamps included, as one contiguous block before the marker: at least
// two rows, or all of first. Only first's oldest rows (the ones a full ring
// evicts first) may be missing from rows2; rows2 then continues exactly
// after first. They are also contiguous when head is a proven transition in
// rows2 and first's rows after head are a prefix of rows2's. Otherwise the
// overlap is unprovable: a gap separates them, and rows2's heads are
// re-observations, not proven new moves.
func recoverFrom(first []reflogRow, head string, rows2 []reflogRow, marker, reason string) ([]step, position, error) {
	end, err := markerEnd(rows2, marker)
	if err != nil {
		return nil, position{}, err
	}
	steps := []step{{Gap: reason}}
	if len(first) == 0 {
		return append(steps, mainHeads(rows2)...), anchorAt(rows2, end), nil
	}
	if after, ok := tailMatch(first, rows2[:end]); ok {
		steps = append(steps, mainHeads(first)...)
		steps = append(steps, mainHeads(rows2[after:])...)
		return steps, anchorAt(rows2, end), nil
	}
	h1 := -1
	for i, r := range first {
		if r.Ref == ledgerRef && r.Commit == head {
			h1 = i
		}
	}
	if h2, ok := certifiedAt(rows2, head); ok && h1 >= 0 {
		after1, after2 := mainHeads(first[h1+1:]), mainHeads(rows2[h2+1:])
		if len(after1) <= len(after2) && slices.Equal(after1, after2[:len(after1)]) {
			steps = append(steps, mainHeads(first[:h1])...)
			steps = append(steps, after2...)
			return steps, anchorAt(rows2, end), nil
		}
	}
	steps = append(steps, mainHeads(first)...)
	steps = append(steps, step{Gap: fmt.Sprintf("source reflog may have evicted %s transitions between two capture observations", SourceBranch)})
	for _, s := range mainHeads(rows2) {
		s.Reobserved = true
		steps = append(steps, s)
	}
	return steps, anchorAt(rows2, end), nil
}

// tailMatch finds first's newest rows as the longest contiguous block of
// rows and returns the index just after it. The block must hold at least two
// rows, or all of first.
func tailMatch(first, rows []reflogRow) (int, bool) {
	last := len(first) - 1
	best, bestLen := -1, 0
	for p, r := range rows {
		if r != first[last] {
			continue
		}
		n := 1
		for n <= last && n <= p && rows[p-n] == first[last-n] {
			n++
		}
		if n > bestLen {
			best, bestLen = p, n
		}
	}
	if best < 0 || bestLen < min(2, len(first)) {
		return -1, false
	}
	return best + 1, true
}

func readReflog(ctx context.Context, q querier) ([]reflogRow, error) {
	rows, err := q.QueryContext(ctx, "SELECT ref, COALESCE(CAST(ref_timestamp AS CHAR), ''), commit_hash FROM dolt_reflog()")
	if err != nil {
		return nil, fmt.Errorf("event ledger: source reflog unavailable: %w", err)
	}
	defer rows.Close()
	var out []reflogRow
	for rows.Next() {
		var r reflogRow
		if err := rows.Scan(&r.Ref, &r.At, &r.Commit); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("event ledger: source reflog unavailable: %w", err)
	}
	return oldestFirst(out), nil
}
