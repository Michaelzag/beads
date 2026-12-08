package eventledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

const planInsertChunk = 500

// ErrObservationUnavailable reports that no ordered source observation could
// establish where capture stands: the reflog could not be read, or its
// journal did not retain the capture marker's transition. Nothing was
// consumed; the ledger only lags until a later observation succeeds.
var ErrObservationUnavailable = errors.New("event ledger: source observation unavailable")

// capture reads one ordered reflog snapshot and, when main moved since the
// captured position, commits the exact plan for the new transitions before
// any of it is applied. It reports false when nothing moved.
//
// From a provable position, the same snapshot yields the new transitions and
// the next position: no marker commit is needed. When the position is not
// provable (initial capture, or the journal no longer retains it), a fresh
// marker is committed and a second snapshot gives an anchored position; the
// plan is then an explicit gap and every retained transition of both
// snapshots. A snapshot that cannot be read, or a marker whose transition the
// journal does not retain, consumes nothing.
func capture(ctx context.Context, conn *sql.Conn, st *state) (bool, error) {
	head, err := branchHead(ctx, conn)
	if err != nil {
		return false, err
	}
	first, err := readReflog(ctx, conn)
	if err != nil {
		return false, fmt.Errorf("%w: %v", ErrObservationUnavailable, err)
	}
	if err := checkLedgerHead(first, head); err != nil {
		return false, err
	}
	var steps []step
	var next position
	ok := false
	if st.boundary != "" {
		steps, next, ok = continueFrom(first, position{st.boundary, st.boundaryCount, st.boundaryLast})
		if ok && len(steps) == 0 {
			return false, nil
		}
	}
	if !ok {
		reason := fmt.Sprintf("capture boundary %s is no longer provably retained in the source reflog; %s transitions since it may be missing", st.boundary, SourceBranch)
		if st.boundary == "" {
			// No supported source state proves the oldest retained record is
			// the database's inception, even when it shows a root commit.
			reason = fmt.Sprintf("ledger initialized: coverage of %s before its oldest retained reflog state is unprovable; its recoverable first-parent publications follow", SourceBranch)
		}
		marker, err := commitMarker(ctx, conn)
		if err != nil {
			return false, err
		}
		rows2, err := readReflog(ctx, conn)
		if err != nil {
			return false, fmt.Errorf("%w: %v", ErrObservationUnavailable, err)
		}
		steps, next, err = recoverFrom(first, head, rows2, marker, reason)
		if errors.Is(err, errMarkerUncertified) || errors.Is(err, errMarkerAbsent) {
			return false, fmt.Errorf("%w: %v", ErrObservationUnavailable, err)
		}
		if err != nil {
			return false, err
		}
	}
	items, err := buildPlan(ctx, conn, st.through, st.lastOrdinal > 0, steps)
	if err != nil {
		return false, err
	}
	return true, persistPlan(ctx, conn, st, next, items)
}

func branchHead(ctx context.Context, q querier) (string, error) {
	var head string
	if err := q.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", Branch).Scan(&head); err != nil {
		return "", fmt.Errorf("event ledger: read ledger head: %w", err)
	}
	return head, nil
}

func commitMarker(ctx context.Context, conn *sql.Conn) (string, error) {
	if _, err := conn.ExecContext(ctx, "UPDATE ledger_capture SET marker_id = ? WHERE id = 1", uuid.NewString()); err != nil {
		return "", fmt.Errorf("event ledger: write capture marker: %w", err)
	}
	return commit(ctx, conn, "event ledger: capture marker")
}

// persistPlan commits the exact plan and the position it ends at. The
// position becomes the public capture boundary with the plan's final batch,
// or at once for an empty plan.
func persistPlan(ctx context.Context, conn *sql.Conn, st *state, next position, items []planItem) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_plan"); err != nil {
		return fmt.Errorf("event ledger: clear plan: %w", err)
	}
	msg := fmt.Sprintf("event ledger: capture boundary %s+%d, no new publications", next.Anchor, next.Count)
	if len(items) == 0 {
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_checkpoint SET capture_boundary = ? WHERE id = 1", next.Anchor); err != nil {
			return fmt.Errorf("event ledger: advance boundary: %w", err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_capture SET boundary_count = ?, boundary_last = ? WHERE id = 1", next.Count, nullString(next.Last)); err != nil {
			return fmt.Errorf("event ledger: advance boundary: %w", err)
		}
	} else {
		for start := 0; start < len(items); start += planInsertChunk {
			chunk := items[start:min(start+planInsertChunk, len(items))]
			q := "INSERT INTO ledger_plan (pos, kind, commit_hash, parent_hash, basis, ordinary, note) VALUES "
			args := make([]any, 0, 7*len(chunk))
			for i, it := range chunk {
				if i > 0 {
					q += ", "
				}
				q += "(?, ?, ?, ?, ?, ?, ?)"
				args = append(args, it.Pos, it.Kind, nullString(it.Commit), nullString(it.Parent), nullString(it.Basis), it.Ordinary, nullString(it.Note))
			}
			if _, err := tx.ExecContext(ctx, q, args...); err != nil {
				return fmt.Errorf("event ledger: write plan: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_capture SET plan_boundary = ?, plan_count = ?, plan_last = ?, plan_items = ?, plan_pos = 0 WHERE id = 1",
			next.Anchor, next.Count, nullString(next.Last), len(items)); err != nil {
			return fmt.Errorf("event ledger: record plan: %w", err)
		}
		msg = fmt.Sprintf("event ledger: capture plan to %s+%d (%d items)", next.Anchor, next.Count, len(items))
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
		st.boundary, st.boundaryCount, st.boundaryLast = next.Anchor, next.Count, next.Last
	} else {
		st.planBoundary, st.planCount, st.planLast, st.planItems, st.planPos = next.Anchor, next.Count, next.Last, int64(len(items)), 0
	}
	return nil
}
