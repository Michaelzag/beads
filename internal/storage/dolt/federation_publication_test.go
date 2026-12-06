package dolt

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestFilteredPushOneConnectionPublication(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	s := &DoltStore{db: db, branch: "main"}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	mock.ExpectExec(`CALL DOLT_BRANCH\('-Df', \?\)`).WithArgs(federationStagingBranch).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_BRANCH\(\?, \?\)`).WithArgs(federationStagingBranch, "main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_CHECKOUT\(\?\)`).WithArgs(federationStagingBranch).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT id FROM issues WHERE issue_type = \?`).WithArgs("message").WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectCommit()
	mock.ExpectExec(`CALL DOLT_CHECKOUT\(\?\)`).WithArgs("main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_PUSH\(\?, \?\)`).WithArgs("peer", federationStagingBranch+":main").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_BRANCH\('-Df', \?\)`).WithArgs(federationStagingBranch).WillReturnResult(sqlmock.NewResult(0, 0))

	require.NoError(t, s.publishFilteredBranch(ctx, []string{"message"}, func(refspec string) error {
		require.Equal(t, federationStagingBranch+":main", refspec)
		_, err := db.ExecContext(ctx, "CALL DOLT_PUSH(?, ?)", "peer", refspec)
		return err
	}))
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestFilteredPushStagedMainIsolation uses real Dolt working sets. A main
// edit staged before the temporary branch is created must not be committed
// by the filter, nor may a main edit staged during the transfer change the
// committed ref being pushed. The push callback inspects that exact ref.
func TestFilteredPushStagedMainIsolation(t *testing.T) {
	s, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	require.NoError(t, s.CreateIssue(ctx, &types.Issue{
		ID: "test-filter-public", Title: "public", Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "test"))
	require.NoError(t, s.CreateIssue(ctx, &types.Issue{
		ID: "test-filter-private", Title: "private", Status: types.StatusOpen, IssueType: types.TypeBug,
	}, "test"))
	head, err := s.GetCurrentCommit(ctx)
	require.NoError(t, err)
	// A unique, server-local file remote gives us an actual transfer and
	// tracking ref to inspect, without external services or credentials.
	require.NoError(t, s.AddRemote(ctx, "filtered-proof", "file:///tmp/beads-filter-proof-"+s.database))
	defer s.RemoveRemote(ctx, "filtered-proof")

	stageMain := func(title string) {
		conn, err := s.db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "CALL DOLT_CHECKOUT('main')")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "UPDATE issues SET title = ? WHERE id = 'test-filter-public'", title)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "CALL DOLT_ADD('issues')")
		require.NoError(t, err)
	}
	stageMain("staged before filtering")
	checkHead := func(ref string) {
		var title string
		require.NoError(t, s.db.QueryRowContext(ctx,
			"SELECT title FROM issues AS OF '"+ref+"' WHERE id = 'test-filter-public'").Scan(&title))
		require.Equal(t, "public", title)
	}
	require.NoError(t, s.publishFilteredBranch(ctx, []string{"bug"}, func(refspec string) error {
		require.Equal(t, federationStagingBranch+":main", refspec)
		stageMain("staged during transfer")
		checkHead(federationStagingBranch)
		checkHead("main")
		_, err := s.db.ExecContext(ctx, "CALL DOLT_PUSH(?, ?)", "filtered-proof", refspec)
		require.NoError(t, err)
		_, err = s.db.ExecContext(ctx, "CALL DOLT_FETCH(?, ?)", "filtered-proof", "main")
		require.NoError(t, err)
		checkHead("filtered-proof/main")
		var privateCount int
		require.NoError(t, s.db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM issues AS OF '"+federationStagingBranch+"' WHERE id = 'test-filter-private'").Scan(&privateCount))
		require.Zero(t, privateCount, "filter commit must actually remove the private row")
		return nil
	}))
	after, err := s.GetCurrentCommit(ctx)
	require.NoError(t, err)
	require.Equal(t, head, after, "filter must not advance main HEAD")
	checkHead("main")
	var staged int
	require.NoError(t, s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues' AND staged").Scan(&staged))
	require.Equal(t, 1, staged)
}

// The SQL peer route previously used DOLT_PULL(peer), which follows the
// configured upstream branch even if its name differs from the local branch.
func TestPeerPullUsesTrackedBranch(t *testing.T) {
	s, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	require.NoError(t, s.CreateIssue(ctx, &types.Issue{
		ID: "test-peer-pull", Title: "before", Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "test"))
	require.NoError(t, s.AddFederationPeer(ctx, &storage.FederationPeer{
		Name: "peer-proof", RemoteURL: "file:///tmp/beads-peer-proof-" + s.database,
	}))
	// The base DOLT_PULL refuses dirty config. Commit setup before branching
	// so this test isolates upstream selection rather than cleanliness.
	_, err := s.CommitExplicit(ctx, "fixture setup")
	require.NoError(t, err)
	_, err = s.db.ExecContext(ctx, "CALL DOLT_PUSH('-u', 'peer-proof', 'main:upstream')")
	require.NoError(t, err)

	// Simulate a peer publishing a new commit to the upstream branch.
	conn, err := s.db.Conn(ctx)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CALL DOLT_CHECKOUT('-b', 'peer-update')")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "UPDATE issues SET title = 'after' WHERE id = 'test-peer-pull'")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'peer update')")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CALL DOLT_PUSH('peer-proof', 'peer-update:upstream')")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CALL DOLT_CHECKOUT('main')")
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	conflicts, err := s.PullFrom(ctx, "peer-proof")
	require.NoError(t, err)
	require.Empty(t, conflicts)
	var title string
	require.NoError(t, s.db.QueryRowContext(ctx, "SELECT title FROM issues WHERE id = 'test-peer-pull'").Scan(&title))
	require.Equal(t, "after", title)
}
