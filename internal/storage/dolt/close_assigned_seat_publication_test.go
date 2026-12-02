package dolt

import (
	"testing"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

// An assigned close execution holds the database's schema migration lock from
// before its clean-root snapshot through publication. While another session
// holds that lock it writes nothing; exact receipt lookups are not gated.
func TestCloseAssignedWaitsForMigrationLock(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const id = "test-assigned-migration-fenced"
	createCloseTestIssue(t, ctx, store, id)
	require.NoError(t, store.UpdateIssue(ctx, id, map[string]interface{}{"assignee": closeAssignedTestActor}, closeTestActor))
	intent := closeAssignedTestIntent(id, 300)
	receiptKey := "_close_assigned_v1:" + intent.OperationID
	before := readTrackerState(ctx, t, store, id)

	holder, err := store.db.Conn(ctx)
	require.NoError(t, err)
	defer holder.Close()
	var database string
	require.NoError(t, holder.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database))
	lockName := schema.MigrationLockName(database)
	require.NoError(t, schema.AcquireMigrationLock(ctx, holder, lockName))
	held := true
	defer func() {
		if held {
			_ = schema.ReleaseMigrationLock(holder, lockName)
		}
	}()

	// Hold the lock through the closer's entire lock wait (the server's
	// GET_LOCK timeout), without a goroutine or sleep.
	got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
	require.ErrorIs(t, err, schema.ErrMigrationLockUnavailable)
	require.Equal(t, storage.CloseClaimReceipt{}, got)
	require.Equal(t, before, readTrackerState(ctx, t, store, id))
	var receipts int
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metadata WHERE `key` = ?", receiptKey).Scan(&receipts))
	require.Zero(t, receipts)

	lookup, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil)
	require.NoError(t, err)
	require.Equal(t, storage.CloseClaimMissing, lookup.Outcome)

	held = false
	require.NoError(t, schema.ReleaseMigrationLock(holder, lockName))
	closed, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
	require.NoError(t, err)
	require.Equal(t, storage.CloseClaimClosed, closed.Outcome)
	head, err := store.GetCurrentCommit(ctx)
	require.NoError(t, err)
	require.NotEqual(t, before.head, head)
	var status types.Status
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT status FROM issues AS OF 'HEAD' WHERE id = ?", id).Scan(&status))
	require.Equal(t, types.StatusClosed, status)
	var events int
	require.NoError(t, store.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = ?", id, types.EventClosed).Scan(&events))
	require.Equal(t, 1, events)
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metadata AS OF 'HEAD' WHERE `key` = ?", receiptKey).Scan(&receipts))
	require.Equal(t, 1, receipts)

	// The committed receipt stays readable while a migration holds the lock.
	require.NoError(t, schema.AcquireMigrationLock(ctx, holder, lockName))
	held = true
	lookup, err = store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil)
	require.NoError(t, err)
	require.Equal(t, closed, lookup)
}
