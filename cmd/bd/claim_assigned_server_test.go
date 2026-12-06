//go:build cgo

package main

import (
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestServerClaimAssignedPreservesFreshInitPrefix(t *testing.T) {
	port := os.Getenv("BEADS_TEST_CLAIM_DOLT_PORT")
	if port == "" && testDoltServerPort != 0 {
		port = strconv.Itoa(testDoltServerPort)
	}
	if port == "" {
		t.Skip("set BEADS_TEST_CLAIM_DOLT_PORT to a disposable Dolt server")
	}

	ctx := t.Context()
	bd, dir := buildEmbeddedBD(t), t.TempDir()
	initGitRepoAt(t, dir)
	run := func(args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(ctx, bd, args...)
		cmd.Dir, cmd.Env = dir, bdEnv(dir)
		out, stderr, err := runCommandBuffers(t, cmd)
		require.NoErrorf(t, err, "bd %v: %s\n%s", args, out.String(), stderr.String())
		return out.Bytes()
	}

	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "tcp", "127.0.0.1:"+port
	admin, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	database := fmt.Sprintf("claim_pub_test_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(ctx, "CREATE DATABASE `"+database+"`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec("DROP DATABASE IF EXISTS `" + database + "`")
		if err != nil {
			t.Error(err)
		}
	})

	const prefix, seat = "claim", "seat-A"
	run("init", "--quiet", "--skip-hooks", "--skip-agents", "--non-interactive", "--server", "--external",
		"--server-host", "127.0.0.1", "--server-port", port, "--prefix", prefix, "--database", database)
	cfg.DBName = database
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	var value string
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT value FROM config AS OF 'HEAD' WHERE `key` = 'issue_prefix'").Scan(&value))
	require.Equal(t, prefix, value, "init must publish its own issue prefix")
	var dirty int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name='config'").Scan(&dirty))
	require.Zero(t, dirty, "fresh init must not leave config dirty")

	// Preserve the original issue-write isolation regression with an explicit
	// unrelated dirty config row instead of relying on init's old dirty state.
	_, err = db.ExecContext(ctx, "INSERT INTO config (`key`, value) VALUES ('unrelated', 'external')")
	require.NoError(t, err)
	assertWorkingPrefix := func() {
		t.Helper()
		var staged, working int
		require.NoError(t, db.QueryRowContext(ctx, `
			SELECT COUNT(CASE WHEN staged THEN 1 END), COUNT(CASE WHEN NOT staged THEN 1 END)
			FROM dolt_status WHERE table_name = 'config'`).Scan(&staged, &working))
		require.Zero(t, staged, "config must not be staged")
		require.Equal(t, 1, working, "unrelated config must remain modified only in WORKING")
		require.NoError(t, db.QueryRowContext(ctx, "SELECT value FROM config WHERE `key` = 'issue_prefix'").Scan(&value))
		require.Equal(t, prefix, value, "WORKING issue_prefix changed")
		require.NoError(t, db.QueryRowContext(ctx, "SELECT value FROM config WHERE `key` = 'unrelated'").Scan(&value))
		require.Equal(t, "external", value)
		require.ErrorIs(t, db.QueryRowContext(ctx,
			"SELECT value FROM config AS OF 'HEAD' WHERE `key` = 'unrelated'").Scan(&value), sql.ErrNoRows,
			"unrelated config must not be published to HEAD")
	}
	assertWorkingPrefix()
	issue := parseIssueJSON(t, run("create", "Assigned issue", "--assignee", seat, "--json"))
	require.NotEmpty(t, issue.ID)
	assertWorkingPrefix()

	var before, after string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&before))
	run("claim-assigned", issue.ID, "--actor", seat, "--dolt-auto-commit", "on")
	require.NoError(t, db.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&after))
	require.NotEqual(t, before, after, "claim must publish")
	var status types.Status
	var assignee string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT status, assignee FROM issues AS OF 'HEAD' WHERE id = ?", issue.ID).Scan(&status, &assignee))
	require.Equal(t, types.StatusInProgress, status)
	require.Equal(t, seat, assignee)
	var events int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = 'claimed' AND actor = ?", issue.ID, seat).Scan(&events))
	require.Equal(t, 1, events)
	assertWorkingPrefix()
}
