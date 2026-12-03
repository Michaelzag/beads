package dolt

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/steveyegge/beads/internal/storage/issueops"
)

// ReadOrdinaryCloseSnapshot reads the current working snapshot without staging
// or publishing anything. It is only supported by the guarded remote store.
func (s *DoltStore) ReadOrdinaryCloseSnapshot(ctx context.Context, id string) (issueops.OrdinaryCloseSnapshot, error) {
	if s.closed.Load() {
		return issueops.OrdinaryCloseSnapshot{}, ErrStoreClosed
	}
	if !s.serverMode || !s.readOnly {
		return issueops.OrdinaryCloseSnapshot{}, fmt.Errorf("ordinary close snapshot requires a read-only Dolt server store")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return issueops.OrdinaryCloseSnapshot{}, fmt.Errorf("begin ordinary close snapshot: %w", err)
	}
	view, readErr := issueops.ReadOrdinaryCloseSnapshotInTx(ctx, tx, id)
	if err := tx.Rollback(); err != nil {
		return issueops.OrdinaryCloseSnapshot{}, fmt.Errorf("end ordinary close snapshot: %w", err)
	}
	return view, readErr
}
