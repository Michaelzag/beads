package dolt

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Pull now fetches before merging regardless of upstream tracking config.
// A missing remote must fail during fetch, before the merge.
func TestPullWithAutoResolve_BranchTrackingFallback(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()

	ctx, cancel := testContext(t)
	defer cancel()

	err := store.PullRemote(ctx, "missing")
	if err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("expected missing remote error, got %v", err)
	}
}

func TestPullWithAutoResolve_BranchTrackingFallbackSuccess(t *testing.T) {
	remoteDir := filepath.Join(t.TempDir(), "remote")
	if err := os.MkdirAll(remoteDir, 0o755); err != nil {
		t.Fatalf("mkdir remote: %v", err)
	}
	runDoltCmdForBranchTracking(t, remoteDir, "init")
	runDoltSQLForBranchTracking(t, remoteDir, `
		CREATE TABLE branch_tracking_marker (id INT PRIMARY KEY, value TEXT);
		INSERT INTO branch_tracking_marker VALUES (1, 'from remote');
		CALL DOLT_ADD('.');
		CALL DOLT_COMMIT('-Am', 'init: branch tracking marker');
	`)

	store, cleanup := setupTestStore(t)
	defer cleanup()

	ctx, cancel := testContext(t)
	defer cancel()

	remoteURL := "file://" + remoteDir
	if _, err := store.db.ExecContext(ctx, "CALL DOLT_REMOTE('add', 'origin', ?)", remoteURL); err != nil {
		t.Fatalf("add remote via DOLT_REMOTE: %v", err)
	}
	store.remote = "origin"
	store.branch = "main"

	if err := store.PullRemote(ctx, "origin"); err != nil {
		t.Fatalf("fetch followed by merge without tracking config: %v", err)
	}

	var got string
	if err := store.db.QueryRowContext(ctx, "SELECT value FROM branch_tracking_marker WHERE id = 1").Scan(&got); err != nil {
		t.Fatalf("query pulled marker: %v", err)
	}
	if got != "from remote" {
		t.Fatalf("pulled marker value = %q, want %q", got, "from remote")
	}
}

func runDoltCmdForBranchTracking(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("dolt", args...)
	cmd.Dir = dir
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dolt %v failed in %s: %v\n%s", args, dir, err, output)
	}
}

func runDoltSQLForBranchTracking(t *testing.T, dir, query string) {
	t.Helper()
	cmd := exec.Command("dolt", "sql", "-q", query)
	cmd.Dir = dir
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dolt sql failed in %s: %v\nQuery: %.200s...\n%s", dir, err, query, output)
	}
}
