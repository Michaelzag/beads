package issueops

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/steveyegge/beads/internal/types"
)

// CloseResult holds the result of a CloseIssueInTx call.
type CloseResult struct {
	IsWisp          bool
	custodyMismatch bool
}

// CloseIssueInTx closes an issue within a transaction, setting status to closed
// and recording the close event. Routes to the correct table (issues/wisps)
// automatically. The caller is responsible for Dolt versioning if needed.
func CloseIssueInTx(ctx context.Context, tx *sql.Tx, id string, reason, actor, session string) (*CloseResult, error) {
	return closeIssueInTx(ctx, tx, id, reason, actor, session, true, "")
}

func CloseIssueWithoutEventInTx(ctx context.Context, tx *sql.Tx, id string, reason, actor, session string) (*CloseResult, error) {
	return closeIssueInTx(ctx, tx, id, reason, actor, session, false, "")
}

//nolint:gosec // G201: table names come from WispTableRouting (hardcoded constants)
func closeIssueInTx(ctx context.Context, tx *sql.Tx, id string, reason, actor, session string, recordEvent bool, expectedAssignee string) (*CloseResult, error) {
	isWisp := IsActiveWispInTx(ctx, tx, id)
	if expectedAssignee != "" && isWisp {
		return &CloseResult{IsWisp: true}, nil
	}
	issueTable, _, eventTable, _ := WispTableRouting(isWisp)

	// Use the stored spelling for the exact guard key even if SQL collation
	// permits ordinary close to look the issue up under another spelling.
	var exactID string
	if err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT id FROM %s WHERE id = ?`, issueTable), id).Scan(&exactID); err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("issue not found: %s", id)
		}
		return nil, fmt.Errorf("failed to check issue existence: %w", err)
	}

	var affectedIssues, affectedWisps []string
	var aerr error
	if isWisp {
		affectedIssues, affectedWisps, aerr = AffectedByStatusChangeForWispInTx(ctx, tx, exactID)
	} else {
		affectedIssues, affectedWisps, aerr = AffectedByStatusChangeInTx(ctx, tx, exactID)
	}
	if aerr != nil {
		return nil, fmt.Errorf("affected by close for %s: %w", id, aerr)
	}
	guardIDs, err := statusCloseGuardIDsInTx(ctx, tx, exactID, affectedIssues, affectedWisps)
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()

	query := fmt.Sprintf(`
		UPDATE %s SET status = ?, closed_at = ?, updated_at = ?, close_reason = ?, closed_by_session = ?
		WHERE id = ?
	`, issueTable)
	args := []any{types.StatusClosed, now, now, reason, session, id}
	if expectedAssignee != "" {
		// The exact assignee must still match at the write, without SQL
		// collation coercions or a NULL/empty fallback. The guard nonce
		// below also makes concurrent tracker custody writers contend at
		// Dolt publication, even if the UPDATE read an earlier snapshot.
		query += " AND CAST(id AS BINARY) = CAST(? AS BINARY) AND CAST(assignee AS BINARY) = CAST(? AS BINARY) AND CAST(status AS BINARY) <> CAST(? AS BINARY)"
		args = append(args, id, expectedAssignee, types.StatusClosed)
	}
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to close issue: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("failed to get rows affected: %w", err)
	}
	if expectedAssignee != "" && rows == 0 {
		return &CloseResult{custodyMismatch: true}, nil
	}
	if rows == 0 {
		var status string
		qerr := tx.QueryRowContext(ctx,
			fmt.Sprintf(`SELECT status FROM %s WHERE id = ?`, issueTable), id,
		).Scan(&status)
		if qerr == sql.ErrNoRows {
			return nil, fmt.Errorf("issue not found: %s", id)
		}
		if qerr != nil {
			return nil, fmt.Errorf("failed to check issue existence: %w", qerr)
		}
		if types.Status(status) == types.StatusClosed {
			return &CloseResult{IsWisp: isWisp}, nil
		}
		return nil, fmt.Errorf("failed to close issue: %s", id)
	}

	if err := BumpCloseGuardsInTx(ctx, tx, guardIDs...); err != nil {
		return nil, err
	}

	if recordEvent {
		if err := RecordEventInTable(ctx, tx, eventTable, id, types.EventClosed, actor, reason); err != nil {
			return nil, fmt.Errorf("failed to record event: %w", err)
		}
	}

	if err := RecomputeIsBlockedInTx(ctx, tx, affectedIssues, affectedWisps); err != nil {
		return nil, fmt.Errorf("recompute is_blocked after close for %s: %w", id, err)
	}

	return &CloseResult{IsWisp: isWisp}, nil
}
