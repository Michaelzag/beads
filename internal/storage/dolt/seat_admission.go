package dolt

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
)

// ApplySeatAdmission publishes an admitted operation with its exact receipt.
func (s *DoltStore) ApplySeatAdmission(ctx context.Context, intent issueops.SeatOperationIntent, conditions issueops.SeatCloseConditions, checkGate func(*types.Issue) error) (issueops.SeatOperationReadResult, error) {
	if s.closed.Load() {
		return issueops.SeatOperationReadResult{}, ErrStoreClosed
	}
	var result issueops.SeatOperationApplyResult
	err := s.withSeatPublicationTx(ctx, func(tx *sql.Tx) (bool, error) {
		var err error
		result, err = issueops.ApplySeatOperationInTx(ctx, tx, intent, conditions, checkGate)
		if err != nil || len(result.PublicationTables) == 0 {
			return false, err
		}
		if err := s.doltAddAndCommitInTx(ctx, tx, result.PublicationTables, "bd: apply seat admission"); err != nil {
			return false, err
		}
		return true, nil
	})
	if err != nil {
		return issueops.SeatOperationReadResult{}, err
	}
	if len(result.PublicationTables) == 0 {
		return result.ReadResult, nil
	}
	// The staged receipt is not authority, even when DOLT_COMMIT returned
	// successfully. Reconcile the exact request after the SQL commit succeeds.
	committed, err := s.ReadSeatAdmission(ctx, intent)
	if err != nil {
		return issueops.SeatOperationReadResult{}, err
	}
	if committed.Status != issueops.SeatOperationSettled || committed.Receipt == nil {
		return issueops.SeatOperationReadResult{}, fmt.Errorf("%w: published admission has no committed receipt", issueops.ErrSeatOperationUnavailable)
	}
	return committed, nil
}

// ReadSeatAdmission reconciles only committed receipt and fence data in the
// tracker namespace selected by the server and named by the exact intent.
func (s *DoltStore) ReadSeatAdmission(ctx context.Context, intent issueops.SeatOperationIntent) (issueops.SeatOperationReadResult, error) {
	var result issueops.SeatOperationReadResult
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		result, err = issueops.ReadSeatOperationInTx(ctx, tx, intent)
		return err
	})
	return result, err
}

// ReadSeatCloseView reads both close digests from one tracker transaction,
// without touching the issue, seat fence, or receipt.
func (s *DoltStore) ReadSeatCloseView(ctx context.Context, intent issueops.SeatOperationIntent) (issueops.SeatCloseView, error) {
	var view issueops.SeatCloseView
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		view, err = issueops.ReadSeatCloseViewInTx(ctx, tx, intent)
		return err
	})
	return view, err
}

// ReadSeatReceiptHistory reports one acquired claim receipt's history facts
// from a single read transaction pinned to the served branch's HEAD in this
// store's tracker namespace.
func (s *DoltStore) ReadSeatReceiptHistory(ctx context.Context, workItemID, receiptID string) (issueops.SeatReceiptHistory, error) {
	var history issueops.SeatReceiptHistory
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		history, err = issueops.ReadSeatReceiptHistoryInTx(ctx, tx, s.database, workItemID, receiptID)
		return err
	})
	return history, err
}

// AdvanceSeatFence publishes an adjacent epoch transition for a protected move.
func (s *DoltStore) AdvanceSeatFence(ctx context.Context, seatID string, expectedEpoch, nextEpoch int64, moveID string) (issueops.SeatFence, error) {
	return s.publishSeatFence(ctx, issueops.SeatFence{SeatID: seatID, Epoch: nextEpoch, MoveID: moveID}, expectedEpoch, false)
}

// ProvisionSeatFence initializes or catches up the fence for a protected
// provisioning reservation. The expected epoch comes from committed state.
func (s *DoltStore) ProvisionSeatFence(ctx context.Context, seatID string, targetEpoch int64, provisioningID string) (issueops.SeatFence, error) {
	return s.publishSeatFence(ctx, issueops.SeatFence{SeatID: seatID, Epoch: targetEpoch, MoveID: provisioningID}, 0, true)
}

func (s *DoltStore) publishSeatFence(ctx context.Context, want issueops.SeatFence, expectedEpoch int64, provision bool) (issueops.SeatFence, error) {
	if s.closed.Load() {
		return issueops.SeatFence{}, ErrStoreClosed
	}
	var replay issueops.SeatFence
	err := s.withSeatPublicationTx(ctx, func(tx *sql.Tx) (bool, error) {
		hash, err := s.seatFenceHeadInTx(ctx, tx)
		if err != nil {
			return false, err
		}
		current, found, err := issueops.LookupSeatFenceAtCommitInTx(ctx, tx, want.SeatID, hash)
		if err != nil {
			return false, err
		}
		matches := found && current == want
		if provision && found {
			expectedEpoch = current.Epoch
			if matches {
				// Replay uses the original transition, not its resulting epoch.
				expectedEpoch, err = issueops.ReadSeatFenceProvisionReplayEpochAtCommitInTx(ctx, tx, current, hash)
				if err != nil {
					return false, err
				}
			}
		}
		tables := []string{"metadata"}
		if !matches {
			if err := issueops.RequireCleanSeatPublicationInTx(ctx, tx, tables...); err != nil {
				return false, err
			}
		}
		var changed bool
		if provision {
			changed, err = issueops.ProvisionSeatFenceInTx(ctx, tx, want.SeatID, expectedEpoch, want.Epoch, want.MoveID)
		} else {
			changed, err = issueops.AdvanceSeatFenceInTx(ctx, tx, want.SeatID, expectedEpoch, want.Epoch, want.MoveID)
		}
		if err != nil {
			return false, err
		}
		if !changed {
			if !matches {
				return false, fmt.Errorf("%w: replay did not match the committed fence", issueops.ErrSeatFenceUnavailable)
			}
			replay = current
			return false, nil
		}
		if matches {
			// No write may publish without the footprint check above.
			return false, fmt.Errorf("%w: committed fence changed during replay", issueops.ErrSeatFenceUnavailable)
		}
		if err := s.doltAddAndCommitInTx(ctx, tx, tables, "bd: publish seat fence"); err != nil {
			return false, err
		}
		return true, nil
	})
	if err != nil {
		return issueops.SeatFence{}, err
	}
	if replay.SeatID != "" {
		return replay, nil
	}
	committed, err := s.ReadSeatFence(ctx, want.SeatID)
	if err != nil {
		return issueops.SeatFence{}, err
	}
	if committed != want {
		return issueops.SeatFence{}, fmt.Errorf("%w: committed fence did not match the requested operation", issueops.ErrSeatFenceUnavailable)
	}
	return committed, nil
}

// ReadSeatFence reads the exact registered seat's fence at an immutable HEAD.
func (s *DoltStore) ReadSeatFence(ctx context.Context, seatID string) (issueops.SeatFence, error) {
	var fence issueops.SeatFence
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		hash, err := s.seatFenceHeadInTx(ctx, tx)
		if err != nil {
			return err
		}
		fence, err = issueops.ReadSeatFenceAtCommitInTx(ctx, tx, seatID, hash)
		return err
	})
	return fence, err
}

// ReadProvisionedSeatFence returns the original committed provision tuple even
// when a newer operation has replaced the seat's current fence.
func (s *DoltStore) ReadProvisionedSeatFence(ctx context.Context, seatID, provisioningID string) (issueops.SeatFence, error) {
	var fence issueops.SeatFence
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		hash, err := s.seatFenceHeadInTx(ctx, tx)
		if err != nil {
			return err
		}
		fence, err = issueops.ReadProvisionedSeatFenceAtCommitInTx(ctx, tx, seatID, provisioningID, hash)
		return err
	})
	return fence, err
}

func (s *DoltStore) seatFenceHeadInTx(ctx context.Context, tx *sql.Tx) (string, error) {
	var namespace, hash string
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE(), DOLT_HASHOF('HEAD')").Scan(&namespace, &hash); err != nil {
		return "", fmt.Errorf("%w: resolve tracker HEAD: %w", issueops.ErrSeatFenceUnavailable, err)
	}
	if namespace == "" || namespace != s.database {
		return "", fmt.Errorf("%w: tracker namespace did not match", issueops.ErrSeatFenceUnavailable)
	}
	return hash, nil
}
