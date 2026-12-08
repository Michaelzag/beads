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
// establish where capture stands: the reflog could not be read, or it holds
// no proven ledger transition to anchor on. Nothing is planned; observations
// already made stay committed for the next attempt.
var ErrObservationUnavailable = errors.New("event ledger: source observation unavailable")

// capture reads one ordered reflog snapshot and, when main moved since the
// captured position, commits the exact plan for the new transitions before
// any of it is applied. It reports false when nothing moved.
//
// The single rule: a snapshot's transitions are planned only up to a proven
// anchor, a ledger row that is a proven transition in that same snapshot.
// From the completed position, if still proven, the new rows follow it. When
// it is not (initial capture, or the ring no longer retains it), the plan is
// an explicit gap and every retained transition, anchored on the newest
// proven ledger row of the snapshot. If the snapshot has none, its observed
// steps are committed durably together with a marker, and a second snapshot
// is anchored on that marker. Rows before an anchor may repeat an earlier
// observation; rows after it are positively new. Without any proven anchor
// the observation is kept for the next attempt and nothing is planned.
func capture(ctx context.Context, conn *sql.Conn, st *state) (bool, error) {
	head, err := branchHead(ctx, conn)
	if err != nil {
		return false, err
	}
	pending, err := loadObservation(ctx, conn)
	if err != nil {
		return false, err
	}
	rows, err := readReflog(ctx, conn)
	if err != nil {
		return false, fmt.Errorf("%w: %v", ErrObservationUnavailable, err)
	}
	if err := checkLedgerHead(rows, head); err != nil {
		return false, err
	}
	if len(pending) == 0 && st.boundary != "" {
		steps, next, ok := continueFrom(rows, position{st.boundary, st.boundaryCount, st.boundaryLast})
		if ok {
			if len(steps) == 0 {
				return false, nil
			}
			return true, planSteps(ctx, conn, st, steps, next)
		}
	}
	// Coverage since the last completed position (or ever, on initial
	// capture) is unprovable; earlier committed observations stay first.
	prior := st.boundary != "" || len(pending) > 0
	steps := pending
	switch {
	case len(pending) > 0:
		steps = append(steps, step{Gap: fmt.Sprintf("source reflog may have evicted %s transitions between two capture observations", SourceBranch)})
	case st.boundary == "":
		// No supported source state proves the oldest retained record is the
		// database's inception, even when it shows a root commit.
		steps = append(steps, step{Gap: fmt.Sprintf("ledger initialized: coverage of %s before its oldest retained reflog state is unprovable; its recoverable first-parent publications follow", SourceBranch)})
	default:
		steps = append(steps, step{Gap: fmt.Sprintf("capture boundary %s is no longer provably retained in the source reflog; %s transitions since it may be missing", st.boundary, SourceBranch)})
	}
	if k, ok := newestCertified(rows); ok {
		return true, planSteps(ctx, conn, st, append(steps, headsSplit(rows, k, prior)...), anchorAt(rows, k))
	}
	observed := append(steps, headsSplit(rows, len(rows), prior)...)
	marker, err := commitObservation(ctx, conn, observed)
	if err != nil {
		return false, err
	}
	if err := injectFault("after-observation"); err != nil {
		return false, err
	}
	rows2, err := readReflog(ctx, conn)
	if err != nil {
		return false, fmt.Errorf("%w: %v", ErrObservationUnavailable, err)
	}
	if !hasLedgerRow(rows2, marker) {
		return false, fmt.Errorf("%w: capture marker %s absent from the source reflog", ErrObservationUnavailable, marker)
	}
	if err := checkLedgerHead(rows2, marker); err != nil {
		return false, err
	}
	k, ok := newestCertified(rows2)
	if !ok {
		return false, fmt.Errorf("%w: no proven ledger transition retained after capture marker %s", ErrObservationUnavailable, marker)
	}
	observed = append(observed, step{Gap: fmt.Sprintf("source reflog may have evicted %s transitions between two capture observations", SourceBranch)})
	return true, planSteps(ctx, conn, st, append(observed, headsSplit(rows2, k, true)...), anchorAt(rows2, k))
}

func planSteps(ctx context.Context, conn *sql.Conn, st *state, steps []step, next position) error {
	items, err := buildPlan(ctx, conn, st.through, st.lastOrdinal > 0, steps)
	if err != nil {
		return err
	}
	return persistPlan(ctx, conn, st, next, items)
}

func branchHead(ctx context.Context, q querier) (string, error) {
	var head string
	if err := q.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", Branch).Scan(&head); err != nil {
		return "", fmt.Errorf("event ledger: read ledger head: %w", err)
	}
	return head, nil
}

func loadObservation(ctx context.Context, q querier) ([]step, error) {
	rows, err := q.QueryContext(ctx, "SELECT head, gap, reobserved FROM ledger_observation ORDER BY pos")
	if err != nil {
		return nil, fmt.Errorf("event ledger: read pending observation: %w", err)
	}
	defer rows.Close()
	var out []step
	for rows.Next() {
		var h, g sql.NullString
		var s step
		if err := rows.Scan(&h, &g, &s.Reobserved); err != nil {
			return nil, err
		}
		s.Head, s.Gap = h.String, g.String
		out = append(out, s)
	}
	return out, rows.Err()
}

// commitObservation records the observed steps and a fresh marker in one
// ledger commit, before any later read can depend on retention it changes.
func commitObservation(ctx context.Context, conn *sql.Conn, steps []step) (string, error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_observation"); err != nil {
		return "", fmt.Errorf("event ledger: clear observation: %w", err)
	}
	for i, s := range steps {
		if _, err := tx.ExecContext(ctx, "INSERT INTO ledger_observation (pos, head, gap, reobserved) VALUES (?, ?, ?, ?)",
			i+1, nullString(s.Head), nullString(boundedNote(s.Gap)), s.Reobserved); err != nil {
			return "", fmt.Errorf("event ledger: record observation: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE ledger_capture SET marker_id = ? WHERE id = 1", uuid.NewString()); err != nil {
		return "", fmt.Errorf("event ledger: write capture marker: %w", err)
	}
	marker, err := commit(ctx, tx, "event ledger: capture observation and marker")
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("event ledger: commit observation: %w", err)
	}
	return marker, nil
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
	for _, table := range []string{"ledger_plan", "ledger_observation"} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table); err != nil {
			return fmt.Errorf("event ledger: clear %s: %w", table, err)
		}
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
