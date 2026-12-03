//go:build cgo

package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestServerOrdinaryCloseSnapshot(t *testing.T) {
	port := os.Getenv("BEADS_TEST_ORDINARY_CLOSE_DOLT_PORT")
	if port == "" && testDoltServerPort != 0 {
		port = strconv.Itoa(testDoltServerPort)
	}
	if port == "" {
		t.Skip("set BEADS_TEST_ORDINARY_CLOSE_DOLT_PORT to a disposable Dolt server")
	}
	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)
	require.True(t, portNum > 0 && portNum <= 65535 && portNum != 3306 && portNum != 3307,
		"refusing to run against a default SQL port or invalid port")

	ctx := t.Context()
	bd, dir := buildEmbeddedBD(t), t.TempDir()
	initGitRepoAt(t, dir)
	invoke := func(actor string, args ...string) (string, string, error) {
		t.Helper()
		cmd := exec.CommandContext(ctx, bd, args...)
		cmd.Dir = dir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "TMPDIR=" + dir, "GIT_CONFIG_NOSYSTEM=1",
			"BEADS_DOLT_SERVER_MODE=1", "BEADS_DOLT_SERVER_HOST=127.0.0.1",
			"BEADS_DOLT_SERVER_PORT=" + port, "BEADS_DOLT_SERVER_USER=root", "BEADS_DOLT_AUTO_START=0",
			"BD_BACKUP_ENABLED=false", "BD_GIT_HOOK=1",
		}
		if args[0] == "ordinary-close-snapshot" {
			cmd.Env = append(cmd.Env, "BD_JSON_ENVELOPE=1", "BD_DOLT_AUTO_COMMIT=batch")
		}
		if actor != "" {
			cmd.Env = append(cmd.Env, "BEADS_ACTOR="+actor)
		}
		out, stderr, err := runCommandBuffers(t, cmd)
		return out.String(), stderr.String(), err
	}
	run := func(args ...string) []byte {
		t.Helper()
		out, stderr, err := invoke("snapshot-fixture", args...)
		require.NoErrorf(t, err, "bd %v: %s\n%s", args, out, stderr)
		return []byte(out)
	}

	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "tcp", "127.0.0.1:"+port
	admin, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	database := fmt.Sprintf("ordinary_close_test_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(ctx, "CREATE DATABASE `"+database+"`")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec("DROP DATABASE IF EXISTS `" + database + "`")
		if err != nil {
			t.Error(err)
		}
	})
	run("init", "--quiet", "--skip-hooks", "--skip-agents", "--non-interactive", "--server", "--external",
		"--server-host", "127.0.0.1", "--server-port", port, "--prefix", "ordinary", "--database", database)
	issue := parseIssueJSON(t, run("create", "Ordinary close input", "--json", "--dolt-auto-commit", "on"))
	require.NotEmpty(t, issue.ID)

	cfg.DBName = database
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	const rawAcceptance = "  Café\r\nDo NOT normalize this.\n\t"
	_, err = db.ExecContext(ctx, "UPDATE issues SET acceptance_criteria = ? WHERE id = ?", rawAcceptance, issue.ID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO labels (issue_id, label) VALUES (?, 'repo:Zed'), (?, 'Repo:ignore'), (?, 'repo:alpha'), (?, 'ignored')",
		issue.ID, issue.ID, issue.ID, issue.ID)
	require.NoError(t, err)
	var dirtyLabels int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'labels' AND NOT staged").Scan(&dirtyLabels))
	require.Equal(t, 1, dirtyLabels, "fixture must contain preexisting uncommitted label changes")

	roots := func() [3]string {
		t.Helper()
		var hashes [3]string
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT DOLT_HASHOF('HEAD'), DOLT_HASHOF_DB('STAGED'), DOLT_HASHOF_DB('WORKING')").Scan(&hashes[0], &hashes[1], &hashes[2]))
		for _, hash := range hashes {
			require.NotEmpty(t, hash)
		}
		return hashes
	}
	before := roots()
	require.NotEqual(t, before[1], before[2])

	rows, err := db.QueryContext(ctx, "SELECT label FROM labels WHERE issue_id = ? ORDER BY label", issue.ID)
	require.NoError(t, err)
	var literalLabels []string
	for rows.Next() {
		var label string
		require.NoError(t, rows.Scan(&label))
		if strings.HasPrefix(label, "repo:") {
			literalLabels = append(literalLabels, label)
		}
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.ElementsMatch(t, []string{"repo:Zed", "repo:alpha"}, literalLabels)

	const actor = "atlas:ordinary-close-verdict"
	out, stderr, err := invoke(actor, "ordinary-close-snapshot", issue.ID, "--readonly", "--json")
	require.NoErrorf(t, err, "stdout=%s stderr=%s", out, stderr)
	digest := func(value string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(value))) }
	want, err := json.Marshal(map[string]any{
		"work_item_id": issue.ID, "repo_labels": literalLabels,
		"expected_acceptance_digest": digest(rawAcceptance), "expected_repo_labels_digest": digest("repo:Zed\nrepo:alpha"),
	})
	require.NoError(t, err)
	require.JSONEq(t, string(want), out)

	assertExit := func(code int, actor string, args ...string) {
		t.Helper()
		out, stderr, err := invoke(actor, args...)
		var exit *exec.ExitError
		require.ErrorAsf(t, err, &exit, "args=%v stdout=%s stderr=%s", args, out, stderr)
		require.Equalf(t, code, exit.ExitCode(), "args=%v stderr=%s", args, stderr)
		require.Empty(t, out)
	}
	for _, id := range []string{issue.ID + "-missing", issue.ID[:len(issue.ID)-1], strings.ToUpper(issue.ID)} {
		require.NotEqual(t, issue.ID, id)
		assertExit(3, actor, "ordinary-close-snapshot", id, "--readonly", "--json")
	}
	assertExit(1, "", "ordinary-close-snapshot", issue.ID, "--readonly", "--json")
	assertExit(1, strings.ToUpper(actor), "ordinary-close-snapshot", issue.ID, "--readonly", "--json")
	assertExit(1, actor, "ordinary-close-snapshot", issue.ID, "--readonly", "--json", "--actor="+actor)
	assertExit(1, actor, "ordinary-close-snapshot", issue.ID, "--readonly", "--json", "--profile")
	assertExit(1, actor, "ordinary-close-snapshot", issue.ID, "--json")
	require.Equal(t, before, roots(), "snapshot commands must not change HEAD, STAGED, or WORKING")
}
