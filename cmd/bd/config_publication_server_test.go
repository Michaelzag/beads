//go:build cgo

package main

import (
	"database/sql"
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

func TestServerManagedPublicationFence(t *testing.T) {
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
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, bd, args...)
		cmd.Dir, cmd.Env = dir, bdEnv(dir)
		return cmd
	}
	run := func(args ...string) {
		t.Helper()
		out, err := command(args...).CombinedOutput()
		require.NoErrorf(t, err, "bd %v: %s", args, out)
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "tcp", "127.0.0.1:"+port
	admin, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	database := fmt.Sprintf("publication_test_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(ctx, "CREATE DATABASE `"+database+"`")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = admin.Exec("DROP DATABASE IF EXISTS `" + database + "`") })
	run("init", "--quiet", "--skip-hooks", "--skip-agents", "--non-interactive", "--server", "--external",
		"--server-host", "127.0.0.1", "--server-port", port, "--prefix", "pub", "--database", database)
	cfg.DBName = database
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Start both processes before waiting on either. Each pair's commits are
	// verified independently; final working-set cleanliness alone cannot
	// detect merging two writers' staged roots into a single commit.
	pair := func(a, b []string) {
		t.Helper()
		first, second := command(a...), command(b...)
		var out1, out2 strings.Builder
		first.Stdout, first.Stderr = &out1, &out1
		second.Stdout, second.Stderr = &out2, &out2
		require.NoError(t, first.Start())
		require.NoError(t, second.Start())
		err1, err2 := first.Wait(), second.Wait()
		require.NoErrorf(t, err1, "bd %v: %s", a, out1.String())
		require.NoErrorf(t, err2, "bd %v: %s", b, out2.String())
	}
	pair([]string{"kv", "set", "a", "v"}, []string{"kv", "set", "b", "v"})
	pair([]string{"kv", "set", "c", "v"}, []string{"create", "issue one", "--id", "pub-one"})
	pair([]string{"create", "issue two", "--id", "pub-two"}, []string{"create", "issue three", "--id", "pub-three"})
	pair([]string{"kv", "set", "d", "v"}, []string{"vc", "commit", "-m", "explicit clean"})

	// An operator may explicitly publish an existing dirty config row. A
	// concurrent KV writer either runs after it, or refuses the dirty row
	// without touching its own key and can be retried after publication.
	_, err = db.ExecContext(ctx, "INSERT INTO config (`key`, value) VALUES ('operator.pending', 'v')")
	require.NoError(t, err)
	first, second := command("vc", "commit", "-m", "explicit pending"), command("kv", "set", "e", "v")
	var out1, out2 strings.Builder
	first.Stdout, first.Stderr = &out1, &out1
	second.Stdout, second.Stderr = &out2, &out2
	require.NoError(t, first.Start())
	require.NoError(t, second.Start())
	require.NoErrorf(t, first.Wait(), "explicit pending: %s", out1.String())
	if err := second.Wait(); err != nil {
		require.Contains(t, out2.String(), "pre-existing uncommitted config changes")
		run("kv", "set", "e", "v")
	}

	checkDiff := func(table, column string, expected map[string]string) {
		t.Helper()
		// table and column are fixed test constants.
		query := fmt.Sprintf("SELECT diff.to_commit, diff.%s, log.message FROM dolt_diff_%s diff JOIN dolt_log log ON diff.to_commit=log.commit_hash WHERE diff.diff_type='added'", column, table)
		rows, err := db.QueryContext(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		seen := make(map[string]string)
		for rows.Next() {
			var hash, key, message string
			require.NoError(t, rows.Scan(&hash, &key, &message))
			if want, ok := expected[key]; ok {
				require.Equal(t, want, message, "unexpected publication of %s by %s", key, hash)
				require.NotContains(t, seen, hash, "two operations published in the same %s commit", table)
				seen[hash] = key
			} else if strings.HasPrefix(message, "bd: kv set ") || strings.HasPrefix(message, "bd: create ") || strings.HasPrefix(message, "explicit ") {
				t.Fatalf("unexpected %s row %q in commit %s (%s)", table, key, hash, message)
			}
		}
		require.NoError(t, rows.Err())
		require.Len(t, seen, len(expected))
	}
	checkDiff("config", "to_key", map[string]string{
		"kv.a": "bd: kv set a", "kv.b": "bd: kv set b", "kv.c": "bd: kv set c", "kv.d": "bd: kv set d",
		"kv.e": "bd: kv set e", "operator.pending": "explicit pending",
	})
	checkDiff("issues", "to_id", map[string]string{
		"pub-one": "bd: create pub-one", "pub-two": "bd: create pub-two", "pub-three": "bd: create pub-three",
	})
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_log WHERE message='explicit clean'").Scan(&n))
	require.Zero(t, n, "explicit no-op must not create a commit")
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status").Scan(&n))
	require.Zero(t, n)
}
