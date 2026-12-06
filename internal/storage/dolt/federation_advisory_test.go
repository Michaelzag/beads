package dolt

import (
	"testing"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

// The advisory timestamp writes are intentionally outside the publication
// fence. Compare the full peer operations and the subsequent issue commit
// against the base implementation using this same fixture.
func TestFederationAdvisoryPublication(t *testing.T) {
	for _, mode := range []string{"pull", "sync"} {
		t.Run(mode, func(t *testing.T) {
			s, cleanup := setupConcurrentTestStore(t)
			defer cleanup()
			ctx, cancel := testContext(t)
			defer cancel()
			require.NoError(t, s.AddFederationPeer(ctx, &storage.FederationPeer{Name: "advisory-proof", RemoteURL: "file:///tmp/beads-advisory-" + s.database}))
			exec := func(q string) {
				t.Helper()
				_, err := s.db.ExecContext(ctx, q)
				require.NoError(t, err)
			}
			exec("CALL DOLT_COMMIT('-Am', 'fixture')")
			exec("CALL DOLT_PUSH('-u', 'advisory-proof', 'main:main')")
			conn, err := s.db.Conn(ctx)
			require.NoError(t, err)
			for _, q := range []string{"CALL DOLT_CHECKOUT('-b', 'remote-advisory')", "INSERT INTO config (`key`,value) VALUES ('remote.merge','remote')", "CALL DOLT_COMMIT('-Am','remote change')", "CALL DOLT_PUSH('advisory-proof','remote-advisory:main')", "CALL DOLT_CHECKOUT('main')"} {
				_, err := conn.ExecContext(ctx, q)
				require.NoError(t, err)
			}
			require.NoError(t, conn.Close())
			exec("INSERT INTO config (`key`,value) VALUES ('kv.local-before','local')")
			exec("CALL DOLT_COMMIT('-Am','local divergence')")
			want := []string{"federation_peers"}
			if mode == "sync" {
				_, err := s.Sync(ctx, "advisory-proof", "")
				require.NoError(t, err)
				want = append(want, "metadata")
			} else {
				_, err := s.PullFrom(ctx, "advisory-proof")
				require.NoError(t, err)
			}
			status := func() []string {
				t.Helper()
				rows, err := s.db.QueryContext(ctx, "SELECT table_name FROM dolt_status ORDER BY table_name")
				require.NoError(t, err)
				defer rows.Close()
				var dirty []string
				for rows.Next() {
					var table string
					require.NoError(t, rows.Scan(&table))
					dirty = append(dirty, table)
				}
				require.NoError(t, rows.Err())
				return dirty
			}
			require.Equal(t, want, status())
			var n int
			require.NoError(t, s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM DOLT_DIFF('HEAD','WORKING','federation_peers') WHERE to_name='advisory-proof' AND to_last_sync IS NOT NULL AND from_last_sync IS NULL").Scan(&n))
			require.Equal(t, 1, n)
			if mode == "sync" {
				require.NoError(t, s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM DOLT_DIFF('HEAD','WORKING','metadata') WHERE to_key='last_sync_advisory-proof'").Scan(&n))
				require.Equal(t, 1, n)
				require.NoError(t, s.CreateIssue(ctx, &types.Issue{ID: "test-advisory", Title: "after sync", Status: types.StatusOpen, IssueType: types.TypeTask}, "test"))
				t.Logf("after managed create: dirty=%v", status())
				require.NoError(t, s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM federation_peers AS OF 'HEAD' WHERE name='advisory-proof' AND last_sync IS NOT NULL").Scan(&n))
				t.Logf("peer timestamp committed=%d", n)
				require.NoError(t, s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metadata AS OF 'HEAD' WHERE `key`='last_sync_advisory-proof'").Scan(&n))
				t.Logf("metadata timestamp committed=%d", n)
			}
		})
	}
}
