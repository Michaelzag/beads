//go:build cgo

package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/steveyegge/beads/internal/storage/embeddeddolt"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestEmbeddedClaimAssignedPublication(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded Dolt CLI tests")
	}
	t.Parallel()

	const database, seat = "claimpub", "seat-A"
	bd := buildEmbeddedBD(t)
	dir, beadsDir, _ := bdInit(t, bd, "--prefix", database)
	claimed := bdCreate(t, bd, dir, "claim clean", "--assignee", seat)
	target := bdCreate(t, bd, dir, "target", "--assignee", seat)
	unrelated := bdCreate(t, bd, dir, "unrelated")
	ctx := t.Context()
	withSQL := func(fn func(*sql.DB)) {
		t.Helper()
		db, cleanup, err := embeddeddolt.OpenSQL(ctx, filepath.Join(beadsDir, "embeddeddolt"), database, "main")
		require.NoError(t, err)
		defer func() { require.NoError(t, cleanup()) }()
		fn(db)
	}
	claim := func(id string) ([]byte, error) {
		return bdRunWithFlockRetry(t, bd, dir, "claim-assigned", id, "--actor", seat, "--dolt-auto-commit", "on")
	}

	out, err := claim(claimed.ID)
	require.NoError(t, err, "%s", out)
	var head string
	withSQL(func(db *sql.DB) {
		var status types.Status
		require.NoError(t, db.QueryRowContext(ctx, "SELECT status FROM issues AS OF 'HEAD' WHERE id = ?", claimed.ID).Scan(&status))
		require.Equal(t, types.StatusInProgress, status)
		var events int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = 'claimed'", claimed.ID).Scan(&events))
		require.Equal(t, 1, events)
		require.NoError(t, db.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&head))
		_, err := db.ExecContext(ctx, "UPDATE issues SET title = 'pending' WHERE id = ?", unrelated.ID)
		require.NoError(t, err)
	})

	for _, staged := range []bool{false, true} {
		if staged {
			withSQL(func(db *sql.DB) {
				_, err := db.ExecContext(ctx, "CALL DOLT_ADD('issues')")
				require.NoError(t, err)
			})
		}
		out, err := claim(target.ID)
		require.Error(t, err, "staged=%v: %s", staged, out)
		require.Contains(t, string(out), "requires a clean Dolt working set")
		out, err = claim(claimed.ID)
		require.NoError(t, err, "staged=%v: %s", staged, out)

		withSQL(func(db *sql.DB) {
			var gotHead, title string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&gotHead))
			require.Equal(t, head, gotHead)
			require.NoError(t, db.QueryRowContext(ctx, "SELECT title FROM issues AS OF 'HEAD' WHERE id = ?", unrelated.ID).Scan(&title))
			require.Equal(t, "unrelated", title)
			require.NoError(t, db.QueryRowContext(ctx, "SELECT title FROM issues WHERE id = ?", unrelated.ID).Scan(&title))
			require.Equal(t, "pending", title)
			var isStaged bool
			require.NoError(t, db.QueryRowContext(ctx, "SELECT staged FROM dolt_status WHERE table_name = 'issues'").Scan(&isStaged))
			require.Equal(t, staged, isStaged)
			var status types.Status
			require.NoError(t, db.QueryRowContext(ctx, "SELECT status FROM issues WHERE id = ?", target.ID).Scan(&status))
			require.Equal(t, types.StatusOpen, status)
			var events int
			require.NoError(t, db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM events WHERE issue_id = ? AND event_type = 'claimed'", target.ID).Scan(&events))
			require.Zero(t, events)
		})
	}
}
