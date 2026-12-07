package dolt

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

// holderLineageContract tracks the lineages one store has shown, so every
// rotation must produce a lineage never seen before.
type holderLineageContract struct {
	t     *testing.T
	ctx   context.Context
	store *DoltStore
	seen  map[string]string
}

func newHolderLineageContract(t *testing.T, ctx context.Context, store *DoltStore) *holderLineageContract {
	return &holderLineageContract{t: t, ctx: ctx, store: store, seen: map[string]string{}}
}

// shown is the lineage bd show reports, checked against the batch read and
// the row itself.
func (c *holderLineageContract) shown(id string) string {
	c.t.Helper()
	snap, err := c.store.GetGuardedIssue(c.ctx, id)
	require.NoError(c.t, err)
	details, err := c.store.GetShowDetails(c.ctx, []string{id})
	require.NoError(c.t, err)
	require.Equal(c.t, snap.HolderLineage, details[id].HolderLineage, "single and batch show of %s", id)
	require.Equal(c.t, holderLineageTestRead(c.t, c.ctx, c.store.db, "", id), snap.HolderLineage, "show of %s", id)
	return snap.HolderLineage
}

func (c *holderLineageContract) rotated(id, step string) string {
	c.t.Helper()
	got := c.shown(id)
	if prior, ok := c.seen[got]; ok {
		c.t.Fatalf("%s reused the lineage from %s", step, prior)
	}
	c.seen[got] = step
	return got
}

func (c *holderLineageContract) unchanged(id, step string, write func() error) {
	c.t.Helper()
	want := c.shown(id)
	require.NoError(c.t, write(), step)
	require.Equal(c.t, want, c.shown(id), "%s replaced the holder lineage", step)
}

func (c *holderLineageContract) update(id string, updates map[string]interface{}) func() error {
	return func() error { return c.store.UpdateIssue(c.ctx, id, updates, "operator") }
}

// importIssue writes issue as bd import does.
func (c *holderLineageContract) importIssue(issue *types.Issue, conflictSkip bool) func() error {
	return func() error {
		return c.store.CreateIssuesWithFullOptions(c.ctx, []*types.Issue{issue}, "operator", storage.BatchCreateOptions{
			OrphanHandling: storage.OrphanAllow, ConflictSkip: conflictSkip, SkipDependencyValidationErrors: true,
		})
	}
}

func (c *holderLineageContract) issue(id string) *types.Issue {
	c.t.Helper()
	issue, err := c.store.GetIssue(c.ctx, id)
	require.NoError(c.t, err)
	return issue
}

// TestHolderLineageSupportedWritePaths drives the supported bd write paths
// and checks the ffc-cnyfqm.1 contract: every assignee change, including away
// and back, gives a lineage never seen before; nothing else changes it.
// bd treats a NULL and an empty assignee alike as unassigned, so moving
// between them is not an assignee change.
func TestHolderLineageSupportedWritePaths(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := newHolderLineageContract(t, ctx, store)

	const held, free, other = "test-paths-held", "test-paths-free", "test-paths-other"
	for _, issue := range []*types.Issue{
		{ID: held, Title: held, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: "alice"},
		{ID: free, Title: free, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask},
		{ID: other, Title: other, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask},
	} {
		require.NoError(t, store.CreateIssue(ctx, issue, "operator"))
		c.rotated(issue.ID, "create "+issue.ID)
	}

	// A->B and A->B->A each rotate.
	created := c.shown(held)
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "bob"})())
	away := c.rotated(held, "alice->bob")
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "alice"})())
	back := c.rotated(held, "bob->alice")
	require.NotEqual(t, created, back)
	require.NotEqual(t, away, back)

	// Non-assignee edits keep it.
	c.unchanged(held, "same assignee", c.update(held, map[string]interface{}{"assignee": "alice"}))
	c.unchanged(held, "title", c.update(held, map[string]interface{}{"title": "renamed"}))
	c.unchanged(held, "notes and priority", c.update(held, map[string]interface{}{"notes": "progress", "priority": 1}))
	c.unchanged(held, "acceptance", c.update(held, map[string]interface{}{"acceptance_criteria": "done when green"}))
	c.unchanged(held, "status", c.update(held, map[string]interface{}{"status": string(types.StatusInProgress)}))
	c.unchanged(held, "label", func() error { return store.AddLabel(ctx, held, "repo:alpha", "operator") })
	c.unchanged(held, "dependency", func() error {
		return store.AddDependency(ctx, &types.Dependency{IssueID: held, DependsOnID: other, Type: types.DepBlocks}, "operator")
	})
	c.unchanged(held, "comment", func() error { return store.AddComment(ctx, held, "operator", "a note") })
	c.unchanged(held, "close", func() error { return store.CloseIssue(ctx, held, "done", "operator", "session-1") })
	c.unchanged(held, "reopen", func() error { return store.ReopenIssue(ctx, held, "again", "operator") })
	c.unchanged(held, "compaction", func() error { return store.ApplyCompaction(ctx, held, 1, 100, 10, "") })

	// Rename carries the lineage with the row.
	lineage := c.shown(held)
	const renamed = held + "-renamed"
	require.NoError(t, store.UpdateIssueID(ctx, held, renamed, c.issue(held), "operator"))
	require.Equal(t, lineage, c.shown(renamed), "rename replaced the holder lineage")
	require.NoError(t, store.UpdateIssueID(ctx, renamed, held, c.issue(renamed), "operator"))
	require.Equal(t, lineage, c.shown(held), "rename back replaced the holder lineage")

	// Writing an unassigned value to an unassigned issue keeps it, whichever
	// of NULL (create) or empty (release) the row stores.
	c.unchanged(free, "unassign a NULL assignee with empty", c.update(free, map[string]interface{}{"assignee": ""}))
	c.unchanged(free, "unassign a NULL assignee with nil", c.update(free, map[string]interface{}{"assignee": nil}))
	const attempt = "zagcode-attempt-222222222222222222222222"
	require.NoError(t, store.ClaimIssue(ctx, free, attempt))
	c.rotated(free, "claim")
	c.unchanged(free, "re-claim by the holder", func() error { return store.ClaimIssue(ctx, free, attempt) })
	require.NoError(t, store.ReleaseClaim(ctx, free, attempt, "tracker-release:"+strings.Repeat("b", 64), "operator"))
	c.rotated(free, "release")
	c.unchanged(free, "unassign an empty assignee with nil", c.update(free, map[string]interface{}{"assignee": nil}))
	c.unchanged(free, "unassign an empty assignee with empty", c.update(free, map[string]interface{}{"assignee": ""}))

	// bd import upserts: only a changed assignee rotates.
	c.unchanged(held, "import unchanged", c.importIssue(c.issue(held), false))
	c.unchanged(free, "import unassigned over a released issue", c.importIssue(c.issue(free), false))
	reassigned := c.issue(held)
	reassigned.Assignee = "carol"
	c.unchanged(held, "import with conflict skip", c.importIssue(reassigned, true))
	require.NoError(t, c.importIssue(reassigned, false)())
	c.rotated(held, "import carol")
	reassigned = c.issue(held)
	reassigned.Assignee = "alice"
	require.NoError(t, c.importIssue(reassigned, false)())
	c.rotated(held, "import alice again")
	reassigned = c.issue(free)
	reassigned.Assignee = "dave"
	require.NoError(t, c.importIssue(reassigned, false)())
	c.rotated(free, "import assigns a released issue")

	// Merge brings a branch's reassignment and keeps an untouched row's lineage.
	commit := func(msg string) {
		t.Helper()
		if err := store.Commit(ctx, msg); err != nil && !isDoltNothingToCommit(err) {
			t.Fatalf("commit %q: %v", msg, err)
		}
	}
	commit("test: before branch")
	base, err := store.CurrentBranch(ctx)
	require.NoError(t, err)
	branch := base + "-lineage-merge"
	require.NoError(t, store.Branch(ctx, branch))
	require.NoError(t, store.Checkout(ctx, branch))
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "erin"})())
	onBranch := c.rotated(held, "assign erin on a branch")
	commit("test: branch reassignment")
	require.NoError(t, store.Checkout(ctx, base))
	require.NotEqual(t, onBranch, c.shown(held), "the branch reassignment leaked before the merge")
	otherLineage := c.shown(other)
	conflicts, err := store.Merge(ctx, branch)
	require.NoError(t, err)
	require.Empty(t, conflicts)
	require.Equal(t, onBranch, c.shown(held), "merge did not bring the branch's lineage")
	require.Equal(t, "erin", c.issue(held).Assignee)
	require.Equal(t, otherLineage, c.shown(other), "merge replaced an untouched lineage")
}

// TestHolderLineageAcrossPullSyncAndHistoryRewrites checks the version-control
// paths: bd dolt pull and federation sync bring the peer's lineage with the
// peer's assignee; a sync where both sides reassigned refuses and leaves the
// local assignee and lineage together; flatten and compact rewrite history
// without changing any lineage.
func TestHolderLineageAcrossPullSyncAndHistoryRewrites(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := newHolderLineageContract(t, ctx, store)
	head := func() string {
		t.Helper()
		var hash string
		require.NoError(t, store.db.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&hash))
		return hash
	}
	vc := func(query string, args ...any) {
		t.Helper()
		_, err := store.db.ExecContext(ctx, query, args...)
		require.NoError(t, err, query)
	}

	const held, local = "test-pull-held", "test-pull-local"
	for _, issue := range []*types.Issue{
		{ID: held, Title: held, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: "alice"},
		{ID: local, Title: local, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask},
	} {
		require.NoError(t, store.CreateIssue(ctx, issue, "operator"))
		c.rotated(issue.ID, "create "+issue.ID)
	}
	const peer = "lineage-peer"
	url := "file:///tmp/beads-lineage-peer-" + store.database
	require.NoError(t, store.AddFederationPeer(ctx, &storage.FederationPeer{Name: peer, RemoteURL: url}))
	require.NoError(t, store.AddRemote(ctx, "origin", url))
	_, err := store.CommitExplicit(ctx, "fixture setup")
	require.NoError(t, err)

	// The peer reassigns through bd and publishes; this store then returns to
	// the shared base and edits another issue, so the pull is a real merge.
	base := head()
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "bob"})())
	peerLineage := c.rotated(held, "peer assigns bob")
	vc("CALL DOLT_PUSH('-u', 'origin', 'main')")
	vc("CALL DOLT_RESET('--hard', ?)", base)
	baseLineage := c.shown(held)
	require.NotEqual(t, peerLineage, baseLineage)
	localLineage := c.shown(local)
	require.NoError(t, c.update(local, map[string]interface{}{"title": "local edit"})())
	require.NoError(t, store.Pull(ctx))
	require.Equal(t, peerLineage, c.shown(held), "pull did not bring the peer's lineage")
	require.Equal(t, "bob", c.issue(held).Assignee)
	require.Equal(t, localLineage, c.shown(local), "pull replaced an untouched lineage")
	require.Equal(t, "local edit", c.issue(local).Title)

	// Federation sync merges a peer's reassignment the same way.
	vc("CALL DOLT_PUSH('" + peer + "', 'main')")
	base = head()
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "carol"})())
	theirs := c.rotated(held, "peer assigns carol")
	vc("CALL DOLT_PUSH('" + peer + "', 'main')")
	vc("CALL DOLT_RESET('--hard', ?)", base)
	require.Equal(t, peerLineage, c.shown(held))
	_, err = store.Sync(ctx, peer, "")
	require.NoError(t, err)
	require.Equal(t, theirs, c.shown(held), "sync did not bring the peer's lineage")
	require.Equal(t, "carol", c.issue(held).Assignee)

	// Both sides reassign the same issue: the sync refuses, and the local
	// row keeps its own assignee with its own lineage.
	base = head()
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "erin"})())
	c.rotated(held, "peer assigns erin")
	vc("CALL DOLT_PUSH('" + peer + "', 'main')")
	vc("CALL DOLT_RESET('--hard', ?)", base)
	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "frank"})())
	mine := c.rotated(held, "local assigns frank")
	_, err = store.Sync(ctx, peer, "theirs")
	require.Error(t, err, "a sync of concurrent reassignments did not refuse")
	require.Equal(t, mine, c.shown(held), "a refused sync changed the lineage")
	require.Equal(t, "frank", c.issue(held).Assignee)

	// History rewrites keep every lineage.
	lineages := func() map[string]string {
		t.Helper()
		return map[string]string{held: c.shown(held), local: c.shown(local)}
	}
	for i, title := range []string{"one", "two", "three", "four"} {
		require.NoError(t, c.update(local, map[string]interface{}{"notes": title})())
		if i == 1 {
			require.NoError(t, c.update(held, map[string]interface{}{"notes": title})())
		}
	}
	before := lineages()
	rows, err := store.db.QueryContext(ctx, "SELECT commit_hash FROM dolt_log")
	require.NoError(t, err)
	var log []string
	for rows.Next() {
		var hash string
		require.NoError(t, rows.Scan(&hash))
		log = append(log, hash)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Greater(t, len(log), 4)
	// Squash everything but the three newest commits, then replay those.
	recent := []string{log[2], log[1], log[0]}
	require.NoError(t, store.Compact(ctx, log[len(log)-1], log[3], len(log)-3, recent))
	require.Equal(t, before, lineages(), "compact changed a lineage")
	require.NoError(t, store.Flatten(ctx))
	require.Equal(t, before, lineages(), "flatten changed a lineage")
}

// TestHolderLineageBackupRestore checks bd backup restore: the restore
// replaces the database with the backup, so every row comes back with the
// assignee and lineage it had together at backup time, and a reassignment
// made after the backup is undone with its lineage. Restore writes no lineage
// of its own. The backup directory must be one the Dolt server sees at the
// same path, so the test runs only when BEADS_TEST_SHARED_BACKUP_DIR names one.
func TestHolderLineageBackupRestore(t *testing.T) {
	shared := os.Getenv("BEADS_TEST_SHARED_BACKUP_DIR")
	if shared == "" {
		t.Skip("BEADS_TEST_SHARED_BACKUP_DIR does not name a directory shared with the Dolt server")
	}
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := newHolderLineageContract(t, ctx, store)

	const held = "test-restore-held"
	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: held, Title: held, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: "alice",
	}, "operator"))
	backedUp := c.rotated(held, "create")
	_, err := store.CommitExplicit(ctx, "fixture setup")
	if err != nil && !isDoltNothingToCommit(err) {
		t.Fatal(err)
	}
	dir := filepath.Join(shared, store.database)
	require.NoError(t, os.MkdirAll(dir, 0o777))
	require.NoError(t, store.BackupDatabase(ctx, dir))

	require.NoError(t, c.update(held, map[string]interface{}{"assignee": "bob"})())
	c.rotated(held, "assign bob after the backup")
	require.NoError(t, store.RestoreDatabase(ctx, dir, true))
	require.Equal(t, backedUp, c.shown(held), "restore did not bring back the backed-up lineage")
	require.Equal(t, "alice", c.issue(held).Assignee)
}
