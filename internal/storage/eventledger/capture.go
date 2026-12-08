package eventledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

const planInsertChunk = 500

// observation is a certified window read before the capture marker; capture
// keeps every transition it proved.
type observation struct {
	w    window
	rows []reflogRow
}

// quietCheck proves, from one reflog snapshot, that main has not moved since
// the completed boundary, so no marker or plan commit is needed. A certified
// non-quiet snapshot is returned for capture to keep. An unreadable snapshot
// is not an error here: capture classifies it.
func quietCheck(ctx context.Context, q querier, st state) (bool, *observation, error) {
	if st.boundary == "" {
		return false, nil, nil
	}
	rows, err := readReflog(ctx, q)
	if err != nil {
		return false, nil, nil
	}
	w, err := analyzeWindow(rows, st.boundary, "")
	if errors.Is(err, errNoChange) {
		head, err := sourceHead(ctx, q)
		if err != nil {
			return false, nil, err
		}
		if head == st.through {
			return true, nil, nil
		}
		return false, &observation{w: w, rows: rows}, nil
	}
	if err != nil || !w.Certified {
		return false, nil, err
	}
	return false, &observation{w: w, rows: rows}, nil
}

func sourceHead(ctx context.Context, q querier) (string, error) {
	var head string
	if err := q.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", SourceBranch).Scan(&head); err != nil {
		return "", fmt.Errorf("event ledger: read %s head: %w", SourceBranch, err)
	}
	return head, validHash(head)
}

// capture commits a fresh unique marker on the ledger branch, reads one
// ordered reflog snapshot, and commits the exact plan for the interval
// between the completed boundary and that marker before any of it is applied.
//
// If the marker's own transition is not provable, a second marker follows
// immediately: its predecessor is the first. If the journal does not retain
// even that, or cannot be read while the source itself is readable, the
// observation coverage is unprovable: the plan is an explicit gap and main's
// current first-parent history, and the completed boundary is not advanced.
// A source that cannot be read at all is an error, never loss.
func capture(ctx context.Context, conn *sql.Conn, st *state, prior *observation) error {
	anchor, err := branchHead(ctx, conn)
	if err != nil {
		return err
	}
	lastGap, err := lastEntryIsGap(ctx, conn, st.lastSeq)
	if err != nil {
		return err
	}
	var marker string
	var w window
	for attempt := 0; ; attempt++ {
		if marker, err = commitMarker(ctx, conn); err != nil {
			return err
		}
		rows, readErr := readReflog(ctx, conn)
		if readErr != nil {
			if _, err := sourceHead(ctx, conn); err != nil {
				return readErr
			}
			return fallback(ctx, conn, st, marker, lastGap, fmt.Sprintf("source reflog unreadable (%v)", readErr))
		}
		if prior != nil {
			w, err = reconcile(prior.w, prior.rows, rows, st.boundary, marker, anchor)
		} else {
			w, err = analyzeWindow(rows, st.boundary, marker)
		}
		if !errors.Is(err, errMarkerUncertified) && !errors.Is(err, errMarkerAbsent) {
			break
		}
		if attempt == 1 {
			return fallback(ctx, conn, st, marker, lastGap, "source reflog does not retain two consecutive capture markers")
		}
	}
	if err != nil {
		return err
	}
	items, err := buildPlan(ctx, conn, st.through, st.lastOrdinal > 0, lastGap, w)
	if err != nil {
		return err
	}
	return persistPlan(ctx, conn, st, marker, true, items)
}

func fallback(ctx context.Context, conn *sql.Conn, st *state, marker string, lastGap bool, reason string) error {
	head, err := sourceHead(ctx, conn)
	if err != nil {
		return err
	}
	w := window{Steps: []step{
		{Gap: fmt.Sprintf("%s; coverage of %s since capture boundary %s is unprovable", reason, SourceBranch, orNone(st.boundary))},
		{Head: head},
	}}
	items, err := buildPlan(ctx, conn, st.through, st.lastOrdinal > 0, lastGap, w)
	if err != nil {
		return err
	}
	return persistPlan(ctx, conn, st, marker, false, items)
}

func branchHead(ctx context.Context, q querier) (string, error) {
	var head string
	if err := q.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", Branch).Scan(&head); err != nil {
		return "", fmt.Errorf("event ledger: read ledger head: %w", err)
	}
	return head, nil
}

func lastEntryIsGap(ctx context.Context, q querier, lastSeq int64) (bool, error) {
	if lastSeq == 0 {
		return false, nil
	}
	var kind string
	if err := q.QueryRowContext(ctx, "SELECT kind FROM ledger_events WHERE seq = ?", lastSeq).Scan(&kind); err != nil {
		return false, fmt.Errorf("event ledger: read last entry: %w", err)
	}
	return kind == kindGap, nil
}

func commitMarker(ctx context.Context, conn *sql.Conn) (string, error) {
	if _, err := conn.ExecContext(ctx, "UPDATE ledger_capture SET marker_id = ? WHERE id = 1", uuid.NewString()); err != nil {
		return "", fmt.Errorf("event ledger: write capture marker: %w", err)
	}
	return commit(ctx, conn, "event ledger: capture marker")
}

// persistPlan commits the exact plan. Only a certified marker becomes the
// public completed boundary, immediately for an empty plan or with the
// plan's final batch.
func persistPlan(ctx context.Context, conn *sql.Conn, st *state, marker string, verified bool, items []planItem) error {
	if len(items) == 0 && !verified {
		return nil
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_plan"); err != nil {
		return fmt.Errorf("event ledger: clear plan: %w", err)
	}
	msg := fmt.Sprintf("event ledger: capture boundary %s, no new publications", marker)
	if len(items) == 0 {
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_checkpoint SET capture_boundary = ? WHERE id = 1", marker); err != nil {
			return fmt.Errorf("event ledger: advance boundary: %w", err)
		}
	} else {
		for start := 0; start < len(items); start += planInsertChunk {
			chunk := items[start:min(start+planInsertChunk, len(items))]
			q := "INSERT INTO ledger_plan (pos, kind, commit_hash, parent_hash, note) VALUES "
			args := make([]any, 0, 5*len(chunk))
			for i, it := range chunk {
				if i > 0 {
					q += ", "
				}
				q += "(?, ?, ?, ?, ?)"
				args = append(args, it.Pos, it.Kind, nullString(it.Commit), nullString(it.Parent), nullString(it.Note))
			}
			if _, err := tx.ExecContext(ctx, q, args...); err != nil {
				return fmt.Errorf("event ledger: write plan: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_capture SET plan_boundary = ?, plan_verified = ?, plan_items = ?, plan_pos = 0 WHERE id = 1", marker, verified, len(items)); err != nil {
			return fmt.Errorf("event ledger: record plan: %w", err)
		}
		msg = fmt.Sprintf("event ledger: capture plan for marker %s (%d items, certified %v)", marker, len(items), verified)
	}
	if err := injectFault("before-plan-commit"); err != nil {
		return err
	}
	if _, err := commit(ctx, tx, msg); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("event ledger: commit plan: %w", err)
	}
	if len(items) == 0 {
		st.boundary = marker
	} else {
		st.planBoundary, st.planVerified, st.planItems, st.planPos = marker, verified, int64(len(items)), 0
	}
	return nil
}
