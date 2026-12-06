package dolt

import (
	"fmt"
	"testing"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/stretchr/testify/require"
)

// Each shared-branch commit must contain only its own operation's changes,
// including when a remote merge and a local config publication overlap.
func TestServerManagedMergePublicationFence(t *testing.T) {
	for _, mode := range []string{"pull", "sync", "peer-pull", "peer-sync"} {
		t.Run(mode, func(t *testing.T) {
			s, cleanup := setupConcurrentTestStore(t)
			defer cleanup()
			ctx, cancel := testContext(t)
			defer cancel()
			// Register the peer before making the baseline commit so the pull's
			// pre-transfer commit cannot publish setup changes.
			require.NoError(t, s.AddFederationPeer(ctx, &storage.FederationPeer{
				Name: "merge-proof", RemoteURL: "file:///tmp/beads-merge-proof-" + s.database,
			}))
			defer s.RemoveRemote(ctx, "merge-proof")
			_, err := s.CommitExplicit(ctx, "fixture")
			require.NoError(t, err)
			_, err = s.db.ExecContext(ctx, "CALL DOLT_PUSH('-u', 'merge-proof', 'main:main')")
			require.NoError(t, err)
			conn, err := s.db.Conn(ctx)
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CALL DOLT_CHECKOUT('-b', 'remote-update')")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO config (`key`, value) VALUES ('remote.merge', 'remote')")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'remote change')")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CALL DOLT_PUSH('merge-proof', 'remote-update:main')")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CALL DOLT_CHECKOUT('main')")
			require.NoError(t, err)
			require.NoError(t, conn.Close())
			value := "local"
			require.NoError(t, s.PublishConfig(ctx, "kv.local-before", &value, "local divergence"))
			before, err := s.GetCurrentCommit(ctx)
			require.NoError(t, err)

			start := make(chan struct{})
			kvErr, mergeErr := make(chan error, 1), make(chan error, 1)
			go func() {
				<-start
				kvErr <- s.PublishConfig(ctx, "kv.concurrent", &value, "kv concurrent")
			}()
			go func() {
				<-start
				switch mode {
				case "sync":
					// Exercise Sync's local merge independently of peer advisory
					// timestamp writes, which intentionally remain unpublished.
					_, err := s.db.ExecContext(ctx, "CALL DOLT_FETCH('merge-proof')")
					if err == nil {
						err = s.syncMerge(ctx, "merge-proof", "", &SyncResult{})
					}
					mergeErr <- err
				case "peer-pull":
					_, err := s.PullFrom(ctx, "merge-proof")
					mergeErr <- err
				case "peer-sync":
					_, err := s.Sync(ctx, "merge-proof", "")
					mergeErr <- err
				default:
					mergeErr <- s.PullRemote(ctx, "merge-proof")
				}
			}()
			close(start)
			ke, me := <-kvErr, <-mergeErr
			require.NoError(t, ke)
			require.NoError(t, me)

			// Walk only the first-parent path, since the other parent of a merge
			// already contains the incoming peer change.
			head, err := s.GetCurrentCommit(ctx)
			require.NoError(t, err)
			seen := map[string]bool{}
			for head != before {
				var parent, message string
				require.NoError(t, s.db.QueryRowContext(ctx, "SELECT a.parent_hash, l.message FROM dolt_commit_ancestors a JOIN dolt_log l ON a.commit_hash=l.commit_hash WHERE a.commit_hash=? AND a.parent_index=0", head).Scan(&parent, &message))
				want := "remote.merge"
				if message == "kv concurrent" {
					want = "kv.concurrent"
				}
				rows, err := s.db.QueryContext(ctx, fmt.Sprintf("SELECT to_key FROM DOLT_DIFF('%s', '%s', 'config')", parent, head))
				require.NoError(t, err)
				var keys []string
				for rows.Next() {
					var key string
					require.NoError(t, rows.Scan(&key))
					keys = append(keys, key)
				}
				require.NoError(t, rows.Err())
				require.NoError(t, rows.Close())
				require.Equal(t, []string{want}, keys, message)
				require.False(t, seen[want])
				seen[want] = true
				head = parent
			}
			require.Len(t, seen, 2)
			wantDirty := []string{}
			if mode == "peer-pull" {
				wantDirty = []string{"federation_peers"}
			} else if mode == "peer-sync" {
				wantDirty = []string{"federation_peers", "metadata"}
			}
			rows, err := s.db.QueryContext(ctx, "SELECT table_name FROM dolt_status ORDER BY table_name")
			require.NoError(t, err)
			dirty := []string{}
			for rows.Next() {
				var table string
				require.NoError(t, rows.Scan(&table))
				dirty = append(dirty, table)
			}
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
			require.Equal(t, wantDirty, dirty)
			if mode == "peer-sync" {
				// Sync's advisory rows intentionally stay outside publication.
				var key string
				require.NoError(t, s.db.QueryRowContext(ctx, "SELECT to_key FROM DOLT_DIFF('HEAD','WORKING','metadata')").Scan(&key))
				require.Equal(t, "last_sync_merge-proof", key)
			}
		})
	}
}
