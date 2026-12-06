package dolt

import (
	"testing"

	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestMissingPeerPullCommitsPendingIssue(t *testing.T) {
	s, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	require.NoError(t, s.CreateIssue(ctx, &types.Issue{
		ID: "test-missing-peer", Title: "before", Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "test"))
	_, err := s.db.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'fixture setup')")
	require.NoError(t, err)
	_, err = s.db.ExecContext(ctx, "UPDATE issues SET title = 'pending' WHERE id = 'test-missing-peer'")
	require.NoError(t, err)
	conflicts, err := s.PullFrom(ctx, "missing-peer")
	require.EqualError(t, err, "failed to get peer credentials: not found: federation peer missing-peer")
	require.Empty(t, conflicts)
	var headTitle, workingTitle, message string
	require.NoError(t, s.db.QueryRowContext(ctx, "SELECT title FROM issues AS OF 'HEAD' WHERE id = 'test-missing-peer'").Scan(&headTitle))
	require.NoError(t, s.db.QueryRowContext(ctx, "SELECT title FROM issues WHERE id = 'test-missing-peer'").Scan(&workingTitle))
	require.NoError(t, s.db.QueryRowContext(ctx, "SELECT message FROM dolt_log LIMIT 1").Scan(&message))
	require.Equal(t, "pending", headTitle)
	require.Equal(t, headTitle, workingTitle)
	require.Equal(t, "auto-commit before pull", message)
	var dirty int
	require.NoError(t, s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues'").Scan(&dirty))
	require.Zero(t, dirty)
	t.Logf("error=%v; HEAD=%q; working=%q; commit=%q; dirty issues=%d", err, headTitle, workingTitle, message, dirty)
}
