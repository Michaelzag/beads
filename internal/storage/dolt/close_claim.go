package dolt

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
)

// CloseClaim closes the expected claim or returns its committed receipt.
// Assigned close execution holds the database's schema migration lock from
// before its clean-root snapshot through publication; lookups and the
// handoff modes keep their existing transactions.
func (s *DoltStore) CloseClaim(ctx context.Context, intent storage.CloseClaimIntent, actor string, mode storage.CloseClaimMode, checkGate func(*types.Issue) error) (storage.CloseClaimReceipt, error) {
	var result issueops.CloseClaimResult
	publish := func(tx *sql.Tx) (bool, error) {
		var err error
		result, err = issueops.CloseClaimInTx(ctx, tx, intent, actor, mode, checkGate)
		if err != nil || !result.Recorded {
			return false, err
		}

		tables := []string{"metadata"}
		if result.Receipt.Outcome == storage.CloseClaimClosed {
			tables = append(tables, "issues", "events")
		}
		for _, table := range tables {
			if _, err := tx.ExecContext(ctx, "CALL DOLT_ADD(?)", table); err != nil {
				return false, fmt.Errorf("dolt add %s: %w", table, err)
			}
		}
		if _, err := tx.ExecContext(ctx, "CALL DOLT_COMMIT('-m', ?, '--author', ?)",
			fmt.Sprintf("bd: close claim %s", intent.WorkItemID), s.commitAuthorString()); err != nil {
			return false, fmt.Errorf("dolt commit close claim: %w", err)
		}
		return true, nil
	}
	var err error
	switch {
	case mode == storage.CloseAssignedExecute:
		err = s.withSeatPublicationTx(ctx, publish)
	case mode.IsLookup():
		err = s.withReadTx(ctx, func(tx *sql.Tx) error {
			_, err := publish(tx)
			return err
		})
	default:
		err = s.withRetryTx(ctx, func(tx *sql.Tx) error {
			_, err := publish(tx)
			return err
		})
	}
	if err != nil {
		return storage.CloseClaimReceipt{}, err
	}
	return result.Receipt, nil
}
