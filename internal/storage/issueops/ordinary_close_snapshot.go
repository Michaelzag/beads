package issueops

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/steveyegge/beads/internal/storage"
)

// OrdinaryCloseSnapshot is tracker data only; it proves no delivery verdict.
type OrdinaryCloseSnapshot struct {
	WorkItemID string   `json:"work_item_id"`
	RepoLabels []string `json:"repo_labels"`
	SeatCloseView
}

// ReadOrdinaryCloseSnapshotInTx reads one exact versioned work item and its
// labels from the same working snapshot. A missing table is a read failure,
// not an absent work item. Unversioned wisps are not ordinary close targets.
func ReadOrdinaryCloseSnapshotInTx(ctx context.Context, tx *sql.Tx, id string) (OrdinaryCloseSnapshot, error) {
	var storedID, acceptance string
	err := tx.QueryRowContext(ctx, `SELECT id, acceptance_criteria FROM issues
		WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)`, id, id).Scan(&storedID, &acceptance)
	if err == sql.ErrNoRows {
		return OrdinaryCloseSnapshot{}, storage.ErrNotFound
	}
	if err != nil {
		return OrdinaryCloseSnapshot{}, fmt.Errorf("read ordinary close issue: %w", err)
	}
	if storedID != id {
		return OrdinaryCloseSnapshot{}, fmt.Errorf("stored work item ID did not match exactly")
	}

	labels, err := GetLabelsInTx(ctx, tx, "labels", storedID)
	if err != nil {
		return OrdinaryCloseSnapshot{}, err
	}
	repoLabels, view := closeSnapshotDigests(acceptance, labels)
	return OrdinaryCloseSnapshot{WorkItemID: storedID, RepoLabels: repoLabels, SeatCloseView: view}, nil
}
