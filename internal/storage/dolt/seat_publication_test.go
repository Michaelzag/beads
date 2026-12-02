package dolt

import (
	"testing"

	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestClaimAssignedIssueWaitsForMigrationLock(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const id, seat = "test-migration-fenced-claim", "seat-A"
	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: id, Title: id, Assignee: seat, Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))
	headBefore, err := store.GetCurrentCommit(ctx)
	require.NoError(t, err)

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

	// Hold the lock through the claimant's entire lock wait. This uses the
	// server's timeout rather than racing against a goroutine or a sleep.
	changed, err := store.ClaimAssignedIssue(ctx, id, seat)
	require.ErrorIs(t, err, schema.ErrMigrationLockUnavailable)
	require.False(t, changed)
	head, err := store.GetCurrentCommit(ctx)
	require.NoError(t, err)
	require.Equal(t, headBefore, head)
	issue, err := store.GetIssue(ctx, id)
	require.NoError(t, err)
	require.Equal(t, types.StatusOpen, issue.Status)
	require.Equal(t, seat, issue.Assignee)
	require.Nil(t, issue.StartedAt)
	var events int
	require.NoError(t, store.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM events WHERE issue_id = ? AND event_type = 'claimed'", id).Scan(&events))
	require.Zero(t, events)

	held = false
	require.NoError(t, schema.ReleaseMigrationLock(holder, lockName))
	changed, err = store.ClaimAssignedIssue(ctx, id, seat)
	require.NoError(t, err)
	require.True(t, changed)
	head, err = store.GetCurrentCommit(ctx)
	require.NoError(t, err)
	require.NotEqual(t, headBefore, head)
	var status types.Status
	require.NoError(t, store.db.QueryRowContext(ctx,
		"SELECT status FROM issues AS OF 'HEAD' WHERE id = ?", id).Scan(&status))
	require.Equal(t, types.StatusInProgress, status)
	require.NoError(t, store.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = 'claimed' AND actor = ?", id, seat).Scan(&events))
	require.Equal(t, 1, events)
}
