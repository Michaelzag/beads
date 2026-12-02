package issueops

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
)

// ClaimResult holds the result of a ClaimIssueInTx call.
type ClaimResult struct {
	OldIssue *types.Issue
	IsWisp   bool
	Changed  bool
	// PublicationTables is set for a performed assigned claim only. The
	// backend must stage exactly these tables, which were checked before writing.
	PublicationTables []string
}

// ClaimIssueInTx atomically claims an issue using compare-and-swap semantics.
// It sets the assignee to actor and status to "in_progress" only if the issue
// is currently open and unassigned or already assigned to the same actor.
// Returns storage.ErrAlreadyClaimed if already claimed by a different user.
// Idempotent: re-claiming an in_progress issue by the same actor is a no-op
// success (supports agent retry workflows).
// Routes to the correct table (issues/wisps) automatically.
// The caller is responsible for Dolt versioning (DOLT_ADD/COMMIT) if needed.
func ClaimIssueInTx(ctx context.Context, tx *sql.Tx, id string, actor string) (*ClaimResult, error) {
	return claimIssueInTx(ctx, tx, id, actor, false)
}

// ClaimAssignedIssueInTx claims an exact ID only when already assigned to the actor.
// Unlike ClaimIssueInTx, it never changes the assignee.
func ClaimAssignedIssueInTx(ctx context.Context, tx *sql.Tx, id string, actor string) (*ClaimResult, error) {
	if actor == "" {
		return nil, fmt.Errorf("%w: claiming an assigned issue requires a nonempty actor", storage.ErrNotClaimable)
	}
	return claimIssueInTx(ctx, tx, id, actor, true)
}

//nolint:gosec // G201: SQL fragments are hardcoded and table names come from WispTableRouting.
func claimIssueInTx(ctx context.Context, tx *sql.Tx, id string, actor string, assignedOnly bool) (*ClaimResult, error) {
	isWisp := IsActiveWispInTx(ctx, tx, id)
	issueTable, labelTable, eventTable, _ := WispTableRouting(isWisp)

	// Read old issue inside the transaction for event recording.
	var oldIssue *types.Issue
	var err error
	if assignedOnly {
		if err := rejectCrossTableIDInTx(ctx, tx, id, isWisp); err != nil {
			return nil, err
		}
		oldIssue, err = getIssueFromTableInTx(ctx, tx, issueTable, labelTable, id)
	} else {
		oldIssue, err = GetIssueInTx(ctx, tx, id)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get issue for claim: %w", err)
	}
	if assignedOnly && oldIssue.ID != id {
		return nil, fmt.Errorf("%w: no issue with exact ID %q", storage.ErrNotFound, id)
	}
	var publicationTables []string
	if assignedOnly {
		// Refuse or replay without a write when this snapshot proves no
		// claim can occur. Keep the exact-ID and actor CAS on the write path.
		switch {
		case oldIssue.Assignee == "":
			return nil, fmt.Errorf("%w: issue is unassigned", storage.ErrNotClaimable)
		case oldIssue.Assignee != actor:
			return nil, fmt.Errorf("%w by %s", storage.ErrAlreadyClaimed, oldIssue.Assignee)
		case oldIssue.Status == types.StatusInProgress:
			return &ClaimResult{OldIssue: oldIssue, IsWisp: isWisp}, nil
		case oldIssue.Status != types.StatusOpen:
			return nil, fmt.Errorf("%w: status %s", storage.ErrNotClaimable, oldIssue.Status)
		}
		publicationTables = []string{"issues", "events", "metadata"}
		if isWisp {
			// Wisp tables are ignored; close guards update tracked metadata.
			publicationTables = []string{"metadata"}
		}
		if err := RequireCleanSeatPublicationInTx(ctx, tx, publicationTables...); err != nil {
			return nil, err
		}
	}

	// Capture graph readers before the CAS, but only use the result if the
	// CAS succeeds. Replays and failed claims must not write a guard.
	var affectedIssues, affectedWisps, guardIDs []string
	var guardErr error
	if isWisp {
		affectedIssues, affectedWisps, guardErr = AffectedByStatusChangeForWispInTx(ctx, tx, oldIssue.ID)
	} else {
		affectedIssues, affectedWisps, guardErr = AffectedByStatusChangeInTx(ctx, tx, oldIssue.ID)
	}
	if guardErr == nil {
		guardIDs, guardErr = statusCloseGuardIDsInTx(ctx, tx, oldIssue.ID, affectedIssues, affectedWisps)
	}

	now := time.Now().UTC()

	// Conditional UPDATE: only succeeds while the issue is still claimable.
	// Also set started_at on first transition to in_progress (GH#2796); preserve
	// any existing value so re-claims don't overwrite the original start time.
	set := "assignee = ?, status = 'in_progress', updated_at = ?"
	args := make([]any, 0, 5)
	where := "id = ? AND status = 'open' AND (assignee = '' OR assignee IS NULL OR assignee = ?)"
	if assignedOnly {
		set = "status = 'in_progress', updated_at = ?"
		args = append(args, now)
		// SQL's default collation can equate distinct actor or ID spellings.
		where = "id = ? AND status = 'open' AND CAST(id AS BINARY) = CAST(? AS BINARY) AND CAST(assignee AS BINARY) = CAST(? AS BINARY)"
	} else {
		args = append(args, actor, now)
	}
	if oldIssue.StartedAt == nil {
		set += ", started_at = ?"
		args = append(args, now)
	}
	args = append(args, id)
	if assignedOnly {
		args = append(args, id)
	}
	args = append(args, actor)
	result, err := tx.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET %s WHERE %s", issueTable, set, where), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to claim issue: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		// Query current state inside the same transaction for consistency.
		var currentAssignee sql.NullString
		var currentStatus types.Status
		err := tx.QueryRowContext(ctx, fmt.Sprintf(
			`SELECT assignee, status FROM %s WHERE id = ?`, issueTable), id).Scan(&currentAssignee, &currentStatus)
		if err != nil {
			return nil, fmt.Errorf("failed to get current claim state: %w", err)
		}
		assignee := ""
		if currentAssignee.Valid {
			assignee = currentAssignee.String
		}
		// Idempotent: if already claimed in_progress by the same actor, treat as success.
		// This supports agent retry workflows where claim may be called multiple
		// times after transient failures (GH#8).
		if assignee == actor && currentStatus == types.StatusInProgress {
			return &ClaimResult{OldIssue: oldIssue, IsWisp: isWisp}, nil
		}
		if assignee != "" && assignee != actor {
			return nil, fmt.Errorf("%w by %s", storage.ErrAlreadyClaimed, assignee)
		}
		if assignedOnly && assignee == "" {
			return nil, fmt.Errorf("%w: issue is unassigned", storage.ErrNotClaimable)
		}
		return nil, fmt.Errorf("%w: status %s", storage.ErrNotClaimable, currentStatus)
	}

	if guardErr != nil {
		return nil, fmt.Errorf("affected by claim for %s: %w", id, guardErr)
	}
	if err := BumpCloseGuardsInTx(ctx, tx, guardIDs...); err != nil {
		return nil, err
	}

	// Record the claim event.
	oldData, _ := json.Marshal(oldIssue)
	newUpdates := map[string]interface{}{
		"assignee": actor,
		"status":   "in_progress",
	}
	newData, _ := json.Marshal(newUpdates)

	if err := RecordFullEventInTable(ctx, tx, eventTable, id, "claimed", actor, string(oldData), string(newData)); err != nil {
		return nil, fmt.Errorf("failed to record claim event: %w", err)
	}

	return &ClaimResult{OldIssue: oldIssue, IsWisp: isWisp, Changed: true, PublicationTables: publicationTables}, nil
}

// ClaimReadyIssueInTx claims the first currently ready issue matching filter in
// the same transaction that computes readiness. It returns nil when no matching
// ready issue can be claimed.
func ClaimReadyIssueInTx(
	ctx context.Context,
	tx *sql.Tx,
	filter types.WorkFilter,
	actor string,
) (*types.Issue, error) {
	claimFilter := filter
	claimFilter.Status = types.StatusOpen
	claimFilter.Unassigned = true
	claimFilter.Assignee = nil
	claimFilter.Limit = 0

	readyIssues, err := GetReadyWorkInTx(ctx, tx, claimFilter)
	if err != nil {
		return nil, err
	}
	for _, issue := range readyIssues {
		if _, err := ClaimIssueInTx(ctx, tx, issue.ID, actor); err != nil {
			if errors.Is(err, storage.ErrAlreadyClaimed) || errors.Is(err, storage.ErrNotClaimable) {
				continue
			}
			return nil, err
		}
		claimed, err := GetIssueInTx(ctx, tx, issue.ID)
		if err != nil {
			return nil, fmt.Errorf("get claimed issue: %w", err)
		}
		return claimed, nil
	}
	return nil, nil
}
