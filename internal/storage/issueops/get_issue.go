package issueops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
)

// GetIssueInTx retrieves a single issue by ID within an existing transaction,
// including its labels. Automatically routes to the wisps/wisp_labels tables
// if the ID is an active wisp. Returns storage.ErrNotFound (wrapped) if the
// issue does not exist in either table.
func GetIssueInTx(ctx context.Context, tx *sql.Tx, id string) (*types.Issue, error) {
	issue, err := getIssueFromTableInTx(ctx, tx, "issues", "labels", id)
	if err == nil {
		return issue, nil
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return nil, err
	}

	issue, err = getIssueFromTableInTx(ctx, tx, "wisps", "wisp_labels", id)
	if err == nil {
		return issue, nil
	}
	if errors.Is(err, storage.ErrNotFound) {
		return nil, fmt.Errorf("%w: issue %s", storage.ErrNotFound, id)
	}
	return nil, err
}

func getIssueFromTableInTx(ctx context.Context, tx *sql.Tx, issueTable, labelTable, id string) (*types.Issue, error) {
	issue, _, err := getIssueRowFromTableInTx(ctx, tx, issueTable, labelTable, id, false)
	return issue, err
}

// getIssueRowFromTableInTx reads one issue and its labels. withLineage also
// reads the row's holder lineage in the same SELECT; only issues have one.
func getIssueRowFromTableInTx(ctx context.Context, tx *sql.Tx, issueTable, labelTable, id string, withLineage bool) (*types.Issue, string, error) {
	columns := IssueSelectColumns
	var lineage sql.NullString
	var extra []any
	if withLineage {
		columns += ", " + holderLineageColumn
		extra = append(extra, &lineage)
	}
	//nolint:gosec // G201: issueTable is a hardcoded literal supplied by GetIssueInTx ("issues" or "wisps")
	row := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT %s FROM %s WHERE id = ?`, columns, issueTable), id)
	issue, err := ScanIssueWithExtraFrom(row, extra...)
	if err == sql.ErrNoRows || isTableNotExistError(err) {
		return nil, "", storage.ErrNotFound
	}
	if err != nil {
		return nil, "", fmt.Errorf("get issue: %w", err)
	}

	// Fetch labels in the same transaction to avoid MaxOpenConns=1 deadlock.
	labels, err := GetLabelsInTx(ctx, tx, labelTable, id)
	if err != nil {
		return nil, "", fmt.Errorf("get issue labels: %w", err)
	}
	issue.Labels = labels

	return issue, lineage.String, nil
}
