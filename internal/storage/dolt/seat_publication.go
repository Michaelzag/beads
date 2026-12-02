package dolt

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/steveyegge/beads/internal/storage/schema"
)

// withSeatPublicationTx serializes a seat write with schema migration on
// the selected database. The callback stages and publishes on tx and reports
// whether to commit it; false without an error rolls back a no-op.
func (s *DoltStore) withSeatPublicationTx(ctx context.Context, fn func(tx *sql.Tx) (bool, error)) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("pin seat publication connection: %w", err)
	}
	defer conn.Close()

	var database string
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil {
		return fmt.Errorf("read seat publication database: %w", err)
	}
	lockName := schema.MigrationLockName(database)
	if err := schema.AcquireMigrationLock(ctx, conn, lockName); err != nil {
		return fmt.Errorf("lock seat publication: %w", err)
	}
	defer func() {
		// ReleaseMigrationLock discards the connection on failure. Do not
		// turn a published result into a retry solely because of cleanup.
		_ = schema.ReleaseMigrationLock(conn, lockName)
	}()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin seat publication transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	commit, err := fn(tx)
	if err != nil || !commit {
		return err
	}
	return wrapTransactionError("commit seat publication", tx.Commit())
}
