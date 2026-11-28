//go:build cgo

package main

import (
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
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestCreateFinding(t *testing.T) {
	port := os.Getenv("BEADS_TEST_FINDING_DOLT_PORT")
	if port == "" && testDoltServerPort != 0 {
		port = strconv.Itoa(testDoltServerPort)
	}
	if port == "" && os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_FINDING_DOLT_PORT to a disposable Dolt server or enable embedded tests")
	}
	binary, dir := buildEmbeddedBD(t), t.TempDir()
	initGitRepoAt(t, dir)
	run := func(args ...string) (string, string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), binary, args...)
		cmd.Dir, cmd.Env = dir, bdEnv(dir)
		out, stderr, err := runCommandBuffers(t, cmd)
		return out.String(), stderr.String(), err
	}
	mustRun := func(args ...string) string {
		t.Helper()
		out, stderr, err := run(args...)
		require.NoErrorf(t, err, "bd %v: %s\n%s", args, out, stderr)
		return out
	}
	initArgs := []string{"init", "--quiet", "--skip-hooks", "--skip-agents", "--non-interactive", "--prefix", "find"}
	if port != "" {
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr = "root", "tcp", "127.0.0.1:"+port
		admin, err := sql.Open("mysql", cfg.FormatDSN())
		require.NoError(t, err)
		database := fmt.Sprintf("finding_test_%d", time.Now().UnixNano())
		t.Cleanup(func() {
			_, err := admin.Exec("DROP DATABASE IF EXISTS `" + database + "`")
			if err != nil {
				t.Error(err)
			}
			_ = admin.Close()
		})
		_, err = admin.ExecContext(t.Context(), "CREATE DATABASE `"+database+"`")
		require.NoError(t, err)
		var version string
		require.NoError(t, admin.QueryRowContext(t.Context(), "SELECT DOLT_VERSION()").Scan(&version))
		t.Logf("Dolt server version: %s", version)
		initArgs = append(initArgs, "--server", "--external", "--server-host", "127.0.0.1", "--server-port", port, "--database", database)
	}
	mustRun(initArgs...)
	help := mustRun("create", "--help")
	require.Contains(t, help, "--discovered-from")
	require.Contains(t, help, "non-blocking provenance")
	require.Contains(t, help, "hierarchical child")

	create := func(title string, args ...string) string {
		t.Helper()
		out := mustRun(append([]string{"create", title, "--json"}, args...)...)
		var issue types.Issue
		require.NoError(t, json.Unmarshal([]byte(out), &issue))
		require.NotEmpty(t, issue.ID, out)
		return issue.ID
	}
	ids := func(args ...string) []string {
		t.Helper()
		out := mustRun(append(args, "--json")...)
		var rows []struct{ ID string }
		require.NoErrorf(t, json.Unmarshal([]byte(out), &rows), "%s", out)
		ret := make([]string, 0, len(rows))
		for _, row := range rows {
			ret = append(ret, row.ID)
		}
		return ret
	}
	source := create("Investigation", "--type", "epic", "--labels", "source-label")
	child := create("Delivery child", "--parent", source)
	require.True(t, strings.HasPrefix(child, source+"."))
	children := func() []string { return ids("list", "--parent", source) }
	reverse := func() []string { return ids("dep", "list", source, "--direction", "up", "--type", "discovered-from") }
	require.Equal(t, []string{child}, children())
	blocker := create("Existing blocker")
	blockedTarget := create("Downstream issue")
	named := create("Named finding", "--discovered-from", source)
	generic := create("Generic finding", "--deps", "discovered-from:"+source+",blocked-by:"+blocker, "--deps", "blocks:"+blockedTarget)
	for _, id := range []string{named, generic} {
		require.Regexp(t, `^find-[^.]+$`, id)
		require.Equal(t, []string{source}, ids("dep", "list", id, "--direction", "down", "--type", "discovered-from"))
	}
	require.ElementsMatch(t, []string{named, generic}, reverse())
	require.Equal(t, []string{child}, children())
	require.Equal(t, []string{blocker}, ids("dep", "list", generic, "--direction", "down", "--type", "blocks"))
	require.Equal(t, []string{generic}, ids("dep", "list", blockedTarget, "--direction", "down", "--type", "blocks"))
	require.NotContains(t, ids("ready"), generic)
	require.Contains(t, ids("ready"), named)

	for _, tc := range []struct {
		id   string
		args []string
		want string
	}{
		{"find-missingnamed", []string{"--discovered-from", "find-nosuchissue"}, "find-nosuchissue"},
		{"find-missinggeneric", []string{"--deps", "discovered-from:find-nosuchissue"}, "find-nosuchissue"},
		{"forced-missing", []string{"--force", "--deps", "discovered-from:" + source + ",discovered-from:find-nosuchissue"}, "find-nosuchissue"},
		{"find-mixedfailure", []string{"--deps", "discovered-from:" + source + ",blocked-by:" + blocker, "--deps", "blocks:" + blocker}, "cycle"},
	} {
		out, stderr, err := run(append([]string{"create", tc.id, "--id", tc.id, "--json"}, tc.args...)...)
		require.Error(t, err, "%s\n%s", out, stderr)
		require.Contains(t, strings.ToLower(out+stderr), tc.want)
		require.NotContains(t, ids("list"), tc.id, "rollback left the issue")
	}
	require.ElementsMatch(t, []string{named, generic}, reverse())
	require.Equal(t, []string{child}, children())

	// External targets need not have a local row. Both forms must preserve
	// the entire colon-bearing target, and cross-rig links remain supported.
	for _, ref := range []string{"external:github:123", "elsewhere-123"} {
		for _, args := range [][]string{{"--discovered-from", ref}, {"--deps", "discovered-from:" + ref}} {
			id := create("External finding", args...)
			out := mustRun("dep", "list", id, named, "--direction", "down", "--type", "discovered-from", "--json")
			require.Contains(t, out, ref)
		}
	}
}
