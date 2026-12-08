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

// step is one ordered observation: main moved to Head, or coverage at this
// point is unprovable (Gap holds the reason).
type step struct {
	Head, Gap string
}

// window is the ordered main observation for one capture interval.
type window struct {
	Steps []step
	// Certified: the previous completed boundary is provably retained, so
	// every main transition since it is in Steps.
	Certified bool
}

func (w window) heads() []string {
	var out []string
	for _, s := range w.Steps {
		if s.Head != "" {
			out = append(out, s.Head)
		}
	}
	return out
}

var (
	errMarkerUncertified = errors.New("capture marker has no retained predecessor")
	errMarkerAbsent      = errors.New("capture marker absent from the source reflog")
	errNoChange          = errors.New("no main transition since the completed boundary")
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
func certifiedAt(rows []reflogRow, commit string, end int) (int, bool) {
	at, count := -1, 0
	for i := range end {
		if rows[i].Ref == ledgerRef && rows[i].Commit == commit {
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

// markerEnd locates the new marker, the end of the capture interval.
func markerEnd(rows []reflogRow, marker string) (int, error) {
	end := -1
	for i, r := range rows {
		if r.Ref != ledgerRef {
			continue
		}
		if end >= 0 {
			return -1, fmt.Errorf("event ledger: ledger branch moved after capture marker %s by another writer", marker)
		}
		if r.Commit == marker {
			end = i
		}
	}
	if end < 0 {
		return -1, errMarkerAbsent
	}
	if _, ok := certifiedAt(rows, marker, end+1); !ok {
		return -1, errMarkerUncertified
	}
	return end, nil
}

// analyzeWindow selects, from one snapshot, the main transitions between the
// completed boundary and the new marker. marker is empty when only checking
// for change: the window then runs to the end of the snapshot and
// errNoChange reports a proven quiet interval.
func analyzeWindow(newestFirst []reflogRow, boundary, marker string) (window, error) {
	rows := oldestFirst(newestFirst)
	end := len(rows)
	if marker != "" {
		var err error
		if end, err = markerEnd(rows, marker); err != nil {
			return window{}, err
		}
	}
	w := window{}
	start := 0
	switch {
	case boundary == "":
		heads := mainHeads(rows[:end])
		if len(heads) == 0 {
			return window{}, fmt.Errorf("event ledger: no retained %s state in the source reflog", SourceBranch)
		}
		// The reflog is a truncatable ring, and no supported source state
		// proves that its oldest record is the database's inception, even
		// when it shows main at a root commit.
		w.Steps = append(w.Steps, step{Gap: fmt.Sprintf("ledger initialized: coverage of %s before its oldest retained reflog state %s is unprovable; its recoverable first-parent publications follow", SourceBranch, heads[0].Head)})
	default:
		if at, ok := certifiedAt(rows, boundary, end); ok {
			start, w.Certified = at+1, true
		} else {
			w.Steps = append(w.Steps, step{Gap: fmt.Sprintf("capture boundary %s is no longer provably retained in the source reflog; %s transitions since it may be missing", boundary, SourceBranch)})
		}
	}
	w.Steps = append(w.Steps, mainHeads(rows[start:end])...)
	if marker == "" && w.Certified && len(w.Steps) == 0 {
		return w, errNoChange
	}
	return w, nil
}

// reconcile combines a certified observation taken before the marker (prior
// window w1 from snapshot r1) with the marker snapshot r2, so transitions the
// first observation proved are kept even if the ring evicted them since.
//
// anchor is the ledger head when r1 was read: no ledger commit happens
// between it and the marker. If anchor is a proven transition in r2, main
// rows after it in r2 continue r1 exactly (r1's rows after the anchor are a
// prefix of them). Otherwise the overlap is unprovable and is a gap.
func reconcile(w1 window, r1 []reflogRow, r2 []reflogRow, boundary, marker, anchor string) (window, error) {
	w2, err := analyzeWindow(r2, boundary, marker)
	if err != nil || w2.Certified || !w1.Certified {
		return w2, err
	}
	rows1, rows2 := oldestFirst(r1), oldestFirst(r2)
	end2, err := markerEnd(rows2, marker)
	if err != nil {
		return window{}, err
	}
	start1, _ := certifiedAt(rows1, boundary, len(rows1))
	w := window{Certified: true}
	if a1, ok1 := certifiedAt(rows1, anchor, len(rows1)); ok1 && a1 > start1 {
		if a2, ok2 := certifiedAt(rows2, anchor, end2); ok2 {
			w.Steps = append(mainHeads(rows1[start1+1:a1]), mainHeads(rows2[a2+1:end2])...)
			return w, nil
		}
	}
	w.Steps = mainHeads(rows1[start1+1:])
	w.Steps = append(w.Steps, step{Gap: fmt.Sprintf("source reflog evicted transitions between two capture observations (ledger head %s); %s transitions between them may be missing", anchor, SourceBranch)})
	w.Steps = append(w.Steps, mainHeads(rows2[:end2])...)
	return w, nil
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
