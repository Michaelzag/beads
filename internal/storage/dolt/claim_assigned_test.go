package dolt

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestClaimAssignedIssue(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const actor = "seat-A"
	const id = "test-claim-assigned"
	if err := store.CreateIssue(ctx, &types.Issue{
		ID: id, Title: id, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: actor,
	}, actor); err != nil {
		t.Fatalf("create issue: %v", err)
	}
	get := func(t *testing.T) *types.Issue {
		t.Helper()
		issue, err := store.GetIssue(ctx, id)
		if err != nil {
			t.Fatalf("get issue: %v", err)
		}
		return issue
	}
	assertRefused := func(t *testing.T, target, actor string, wantErr error) {
		t.Helper()
		before := get(t)
		changed, err := store.ClaimAssignedIssue(ctx, target, actor)
		if changed || !errors.Is(err, wantErr) {
			t.Fatalf("strict claim %q as %q = (%v, %v), want (false, %v)", target, actor, changed, err, wantErr)
		}
		after := get(t)
		if after.Status != before.Status || after.Assignee != before.Assignee ||
			!after.UpdatedAt.Equal(before.UpdatedAt) || after.StartedAt != nil {
			t.Fatalf("refused claim changed issue: before %+v; after %+v", before, after)
		}
	}
	claimEventCount := func(t *testing.T) int {
		t.Helper()
		var n int
		if err := store.db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = 'claimed' AND actor = ?",
			id, actor).Scan(&n); err != nil {
			t.Fatalf("count committed claim events: %v", err)
		}
		return n
	}

	// An outer read has seen the seat assigned. Deterministically unassign
	// before invoking the claim, without needing goroutines or sleeps.
	if issue := get(t); issue.Assignee != actor || issue.Status != types.StatusOpen {
		t.Fatalf("outer read did not see an open issue assigned to the seat: %+v", issue)
	}
	for _, tc := range []struct {
		name     string
		assignee any
		want     sql.NullString
	}{
		{name: "after unassignment to NULL", assignee: nil, want: sql.NullString{}},
		{name: "after unassignment to empty", assignee: "", want: sql.NullString{String: "", Valid: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := store.db.ExecContext(ctx, "UPDATE issues SET assignee = ? WHERE id = ?", tc.assignee, id); err != nil {
				t.Fatalf("unassign issue: %v", err)
			}
			assertRefused(t, id, actor, storage.ErrNotClaimable)
			var got sql.NullString
			if err := store.db.QueryRowContext(ctx, "SELECT assignee FROM issues WHERE id = ?", id).Scan(&got); err != nil || got != tc.want {
				t.Fatalf("assignee after refusal = (%+v, %v), want (%+v, nil)", got, err, tc.want)
			}
		})
	}
	assertRefused(t, id, "", storage.ErrNotClaimable)

	if err := store.UpdateIssue(ctx, id, map[string]interface{}{"assignee": actor}, actor); err != nil {
		t.Fatalf("reassign issue: %v", err)
	}
	assertRefused(t, id, "seat-B", storage.ErrAlreadyClaimed)
	assertRefused(t, id, "seat-a", storage.ErrAlreadyClaimed)
	assertRefused(t, "test-claim-assigne", actor, storage.ErrNotFound)
	assertRefused(t, strings.ToUpper(id), actor, storage.ErrNotFound)
	if got := claimEventCount(t); got != 0 {
		t.Fatalf("refused claims wrote %d committed claim events, want 0", got)
	}

	if changed, err := store.ClaimAssignedIssue(ctx, id, actor); err != nil || !changed {
		t.Fatalf("assigned claim = (%v, %v), want (true, nil)", changed, err)
	}
	claimed := get(t)
	if claimed.Status != types.StatusInProgress || claimed.Assignee != actor || claimed.StartedAt == nil {
		t.Fatalf("assigned claim did not start the issue without changing its assignee: %+v", claimed)
	}
	if changed, err := store.ClaimAssignedIssue(ctx, id, actor); err != nil || changed {
		t.Fatalf("same actor replay = (%v, %v), want (false, nil)", changed, err)
	}
	if changed, err := store.ClaimAssignedIssue(ctx, id, "seat-a"); changed || !errors.Is(err, storage.ErrAlreadyClaimed) {
		t.Fatalf("case-variant replay = (%v, %v), want (false, ErrAlreadyClaimed)", changed, err)
	}
	if got := get(t); got.Status != claimed.Status || got.Assignee != claimed.Assignee ||
		got.StartedAt == nil || !got.StartedAt.Equal(*claimed.StartedAt) || !got.UpdatedAt.Equal(claimed.UpdatedAt) {
		t.Fatalf("replays changed the claimed issue: %+v", got)
	}
	if got := claimEventCount(t); got != 1 {
		t.Fatalf("committed claim events after replays = %d, want 1", got)
	}

	if err := store.ReopenIssue(ctx, id, "", actor); err != nil {
		t.Fatalf("reopen issue: %v", err)
	}
	if err := store.UpdateIssue(ctx, id, map[string]interface{}{"assignee": ""}, actor); err != nil {
		t.Fatalf("clear assignee: %v", err)
	}
	if err := store.ClaimIssue(ctx, id, actor); err != nil {
		t.Fatalf("legacy claim of unassigned issue: %v", err)
	}
	if got := get(t); got.Status != types.StatusInProgress || got.Assignee != actor ||
		got.StartedAt == nil || !got.StartedAt.Equal(*claimed.StartedAt) {
		t.Fatalf("legacy claim did not set assignee and status while preserving start time: %+v", got)
	}
}

func TestClaimAssignedIssuePublicationFootprint(t *testing.T) {
	for _, tc := range []struct {
		name, table, edit, working string
		staged                     bool
	}{
		{
			name: "unrelated issues row already staged", table: "issues", staged: true,
			edit: "UPDATE issues SET title = 'pending' WHERE id = ?", working: "pending",
		},
		{
			name: "unrelated issues row working only", table: "issues",
			edit: "UPDATE issues SET title = 'pending' WHERE id = ?", working: "pending",
		},
		{
			name: "unrelated table already staged", table: "labels", staged: true,
			edit: "INSERT INTO labels (issue_id, label) VALUES (?, 'pending')", working: "original",
		},
		{
			name: "unrelated table working only", table: "labels",
			edit: "INSERT INTO labels (issue_id, label) VALUES (?, 'pending')", working: "original",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, cleanup := setupTestStore(t)
			defer cleanup()
			ctx, cancel := testContext(t)
			defer cancel()

			const targetID, otherID, replayID, seat = "test-target", "test-unrelated", "test-replay", "seat-A"
			for _, id := range []string{targetID, otherID, replayID} {
				require.NoError(t, store.CreateIssue(ctx, &types.Issue{
					ID: id, Title: "original", Assignee: seat, Status: types.StatusOpen, IssueType: types.TypeTask,
				}, "operator"))
			}
			changed, err := store.ClaimAssignedIssue(ctx, replayID, seat)
			require.NoError(t, err)
			require.True(t, changed, "clean claim must publish")
			headBefore, err := store.GetCurrentCommit(ctx)
			require.NoError(t, err)
			before, err := store.GetIssue(ctx, targetID)
			require.NoError(t, err)

			_, err = store.db.ExecContext(ctx, tc.edit, otherID)
			require.NoError(t, err)
			if tc.staged {
				_, err = store.db.ExecContext(ctx, "CALL DOLT_ADD(?)", tc.table)
				require.NoError(t, err)
			}

			changed, err = store.ClaimAssignedIssue(ctx, targetID, seat)
			wantRefusal := tc.staged || tc.table == "issues"
			if wantRefusal {
				require.False(t, changed)
				var dirty *issueops.DirtySeatPublicationError
				require.ErrorAs(t, err, &dirty)
				require.Equal(t, tc.table, dirty.Table)
			} else {
				require.NoError(t, err)
				require.True(t, changed, "unstaged edits outside the publication tables must not block the claim")
			}
			headAfterClaim, err := store.GetCurrentCommit(ctx)
			require.NoError(t, err)
			if wantRefusal {
				require.Equal(t, headBefore, headAfterClaim)
			} else {
				require.NotEqual(t, headBefore, headAfterClaim)
			}

			changed, err = store.ClaimAssignedIssue(ctx, replayID, seat)
			require.NoError(t, err)
			require.False(t, changed, "dirty-root replay must not publish")

			headAfter, err := store.GetCurrentCommit(ctx)
			require.NoError(t, err)
			require.Equal(t, headAfterClaim, headAfter)
			var title string
			require.NoError(t, store.db.QueryRowContext(ctx,
				"SELECT title FROM issues AS OF 'HEAD' WHERE id = ?", otherID).Scan(&title))
			require.Equal(t, "original", title, "unrelated HEAD title")
			require.NoError(t, store.db.QueryRowContext(ctx,
				"SELECT title FROM issues WHERE id = ?", otherID).Scan(&title))
			require.Equal(t, tc.working, title, "unrelated WORKING title")
			if tc.table == "labels" {
				var count int
				require.NoError(t, store.db.QueryRowContext(ctx,
					"SELECT COUNT(*) FROM labels AS OF 'HEAD' WHERE issue_id = ? AND label = 'pending'", otherID).Scan(&count))
				require.Zero(t, count)
				require.NoError(t, store.db.QueryRowContext(ctx,
					"SELECT COUNT(*) FROM labels WHERE issue_id = ? AND label = 'pending'", otherID).Scan(&count))
				require.Equal(t, 1, count, "unrelated WORKING label")
			}
			var staged, working int
			require.NoError(t, store.db.QueryRowContext(ctx, `
				SELECT COUNT(CASE WHEN staged THEN 1 END), COUNT(CASE WHEN NOT staged THEN 1 END)
				FROM dolt_status WHERE table_name = ?`, tc.table).Scan(&staged, &working))
			if tc.staged {
				require.Equal(t, 1, staged)
				require.Zero(t, working)
			} else {
				require.Zero(t, staged)
				require.Equal(t, 1, working)
			}

			after, err := store.GetIssue(ctx, targetID)
			require.NoError(t, err)
			if wantRefusal {
				require.Equal(t, before, after, "target issue mutated")
			} else {
				require.Equal(t, types.StatusInProgress, after.Status)
			}
			var events int
			require.NoError(t, store.db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM events WHERE issue_id = ? AND event_type = 'claimed'", targetID).Scan(&events))
			if wantRefusal {
				require.Zero(t, events, "refusal left a WORKING claim event")
			} else {
				require.Equal(t, 1, events)
			}
		})
	}
}

// TestClaimAssignedIssuePublicationOverlapsManagedCommit pauses a real seat
// claim after its transaction-local clean-root check and private claim writes,
// publishes an unrelated managed edit from a second connection, then resumes
// the seat with claimIssue's own publication step. The seat may refuse; if it
// publishes, its commit must follow the foreign commit and contain only the
// claim. The sequence below mirrors DoltStore.claimIssue, which has no pause
// point of its own.
func TestClaimAssignedIssuePublicationOverlapsManagedCommit(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const targetID, otherID, seat = "test-overlap-target", "test-overlap-unrelated", "seat-A"
	const writerTitle = "writer edit"
	publication := []string{"issues", "events", "metadata"}
	targetGuard := storage.CloseGuardKey(targetID)
	commitHash := regexp.MustCompile(`^[0-9a-v]{32}$`)

	type issueSnap struct {
		title, assignee string
		status          types.Status
		started         bool
	}
	// rev "" reads WORKING (or the querier's transaction); otherwise a commit hash.
	asOf := func(rev string) string {
		if rev == "" {
			return ""
		}
		require.Regexp(t, commitHash, rev)
		return fmt.Sprintf(" AS OF '%s'", rev)
	}
	count := func(q issueops.SQLQuerier, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, q.QueryRowContext(ctx, query, args...).Scan(&n), query)
		return n
	}
	issueAt := func(q issueops.SQLQuerier, rev, id string) issueSnap {
		t.Helper()
		var s issueSnap
		//nolint:gosec // G201: rev is a checked commit hash; AS OF takes a literal.
		require.NoError(t, q.QueryRowContext(ctx, fmt.Sprintf(
			"SELECT title, COALESCE(assignee, ''), status, started_at IS NOT NULL FROM issues%s WHERE id = ?", asOf(rev)),
			id).Scan(&s.title, &s.assignee, &s.status, &s.started))
		return s
	}
	claimedEvents := func(q issueops.SQLQuerier, rev string) int {
		t.Helper()
		//nolint:gosec // G201: rev is a checked commit hash; AS OF takes a literal.
		return count(q, fmt.Sprintf(
			"SELECT COUNT(*) FROM events%s WHERE issue_id = ? AND event_type = 'claimed'", asOf(rev)), targetID)
	}
	guardAt := func(rev string) string {
		t.Helper()
		var value string
		//nolint:gosec // G201: rev is a checked commit hash; AS OF takes a literal.
		require.NoError(t, store.db.QueryRowContext(ctx, fmt.Sprintf(
			"SELECT COALESCE(MAX(value), '') FROM metadata%s WHERE `key` = ?", asOf(rev)), targetGuard).Scan(&value))
		return value
	}
	diffCount := func(from, to, table, where string, args ...any) int {
		t.Helper()
		require.Regexp(t, commitHash, from)
		require.Regexp(t, commitHash, to)
		//nolint:gosec // G201: hashes are checked and tables are constants; dolt_diff takes literals.
		return count(store.db, fmt.Sprintf(
			"SELECT COUNT(*) FROM dolt_diff('%s', '%s', '%s') WHERE %s", from, to, table, where), args...)
	}
	head := func() string {
		t.Helper()
		hash, err := store.GetCurrentCommit(ctx)
		require.NoError(t, err)
		require.Regexp(t, commitHash, hash)
		return hash
	}
	parents := func(hash string) []string {
		t.Helper()
		rows, err := store.db.QueryContext(ctx,
			"SELECT parent_hash FROM dolt_commit_ancestors WHERE commit_hash = ? ORDER BY parent_index", hash)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var parent string
			require.NoError(t, rows.Scan(&parent))
			out = append(out, parent)
		}
		require.NoError(t, rows.Err())
		return out
	}
	message := func(hash string) string {
		t.Helper()
		var msg string
		require.NoError(t, store.db.QueryRowContext(ctx,
			"SELECT message FROM dolt_log WHERE commit_hash = ?", hash).Scan(&msg))
		return msg
	}
	cleanPublication := func(q issueops.SQLQuerier) int {
		t.Helper()
		return count(q, "SELECT COUNT(*) FROM dolt_status WHERE staged OR table_name IN ('issues', 'events', 'metadata')")
	}

	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: targetID, Title: "original", Assignee: seat, Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))
	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: otherID, Title: "original", Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))

	// Snapshot 0: committed baseline with a genuinely clean publication footprint.
	h0 := head()
	require.Zero(t, cleanPublication(store.db), "baseline must have nothing staged and no pending publication-table changes")
	baseTarget := issueSnap{title: "original", assignee: seat, status: types.StatusOpen}
	require.Equal(t, baseTarget, issueAt(store.db, h0, targetID))
	require.Equal(t, "original", issueAt(store.db, h0, otherID).title)
	require.Zero(t, claimedEvents(store.db, h0))
	guard0 := guardAt(h0)

	// Seat: the production claim in its own transaction, paused before DOLT_ADD.
	seatTx, err := store.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = seatTx.Rollback() }()
	result, err := issueops.ClaimAssignedIssueInTx(ctx, seatTx, targetID, seat)
	require.NoError(t, err)
	require.True(t, result.Changed)
	// Only a claim that passed RequireCleanSeatPublicationInTx carries these.
	require.Equal(t, publication, result.PublicationTables)
	require.Equal(t, types.StatusInProgress, issueAt(seatTx, "", targetID).status, "seat staged its claim privately")
	require.Equal(t, 1, claimedEvents(seatTx, ""))
	require.Zero(t, count(seatTx, "SELECT COUNT(*) FROM dolt_status WHERE staged"), "seat must pause before DOLT_ADD")
	require.Equal(t, h0, head(), "paused seat must not have published")
	require.Equal(t, baseTarget, issueAt(store.db, "", targetID), "paused seat claim leaked to WORKING")
	require.Zero(t, claimedEvents(store.db, ""))

	// Snapshot 1: a managed writer on the second connection publishes its own edit.
	require.NoError(t, store.UpdateIssue(ctx, otherID, map[string]interface{}{"title": writerTitle}, "operator"))
	hw := head()
	require.NotEqual(t, h0, hw, "managed writer must publish its own commit")
	require.Equal(t, []string{h0}, parents(hw))
	require.Equal(t, "bd: update "+otherID, message(hw))
	require.Equal(t, 1, diffCount(h0, hw, "issues",
		"to_id = ? AND diff_type = 'modified' AND from_title = 'original' AND to_title = ?", otherID, writerTitle))
	require.Zero(t, diffCount(h0, hw, "issues", "COALESCE(to_id, from_id) <> ?", otherID), "writer published another issue row")
	require.Zero(t, diffCount(h0, hw, "events", "COALESCE(to_issue_id, from_issue_id) <> ?", otherID), "writer published another issue's event")
	require.Zero(t, diffCount(h0, hw, "metadata", "COALESCE(to_key, from_key) = ?", targetGuard), "writer published the seat's guard")
	require.Equal(t, baseTarget, issueAt(store.db, hw, targetID))
	require.Equal(t, writerTitle, issueAt(store.db, hw, otherID).title)
	require.Zero(t, cleanPublication(store.db), "writer left publication changes pending")
	// The seat still holds its stale private snapshot: a blind publication
	// of it would revert the writer's edit.
	var seatHead string
	require.NoError(t, seatTx.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&seatHead))
	require.Equal(t, h0, seatHead, "seat transaction must still be based on the baseline commit")
	require.Equal(t, "original", issueAt(seatTx, "", otherID).title)

	// Resume the seat with claimIssue's publication step and table list.
	seatErr := store.doltAddAndCommitInTx(ctx, seatTx, result.PublicationTables, fmt.Sprintf("bd: claim %s", targetID))
	if seatErr == nil {
		seatErr = seatTx.Commit()
	}
	_ = seatTx.Rollback()

	// Snapshot 2: final HEAD.
	hf := head()
	t.Logf("snapshots: baseline=%s writer=%s final=%s seat error=%v", h0, hw, hf, seatErr)
	for _, rev := range []string{"", hf} {
		require.Equal(t, writerTitle, issueAt(store.db, rev, otherID).title, "writer edit lost at %q", rev)
	}
	require.Zero(t, cleanPublication(store.db), "seat left publication changes pending")

	if seatErr != nil {
		require.Equal(t, hw, hf, "refused seat must not publish")
		for _, rev := range []string{"", hf} {
			require.Equal(t, baseTarget, issueAt(store.db, rev, targetID), "refused seat changed the target at %q", rev)
			require.Zero(t, claimedEvents(store.db, rev), "refused seat left a claim event at %q", rev)
		}
		require.Equal(t, guard0, guardAt(""), "refused seat bumped the target guard")
		return
	}

	require.Equal(t, []string{hw}, parents(hf), "seat commit must follow the writer's commit")
	require.Equal(t, "bd: claim "+targetID, message(hf))
	require.Zero(t, count(store.db,
		"SELECT COUNT(*) FROM dolt_diff WHERE commit_hash = ? AND table_name NOT IN ('issues', 'events', 'metadata')", hf),
		"seat commit touched a table outside its publication footprint")
	require.Zero(t, diffCount(hw, hf, "issues", "COALESCE(to_id, from_id) <> ?", targetID), "seat commit carried another issue row")
	require.Equal(t, 1, diffCount(hw, hf, "issues",
		"to_id = ? AND diff_type = 'modified' AND from_status = 'open' AND to_status = 'in_progress'", targetID))
	require.Zero(t, diffCount(hw, hf, "events", "COALESCE(to_issue_id, from_issue_id) <> ?", targetID), "seat commit carried another issue's event")
	require.Equal(t, 1, diffCount(hw, hf, "events",
		"to_issue_id = ? AND diff_type = 'added' AND to_event_type = 'claimed'", targetID))
	require.Zero(t, diffCount(hw, hf, "metadata", "COALESCE(to_key, from_key) <> ?", targetGuard), "seat commit carried foreign metadata")
	require.Equal(t, issueSnap{title: "original", assignee: seat, status: types.StatusInProgress, started: true}, issueAt(store.db, hf, targetID))
	require.Equal(t, 1, claimedEvents(store.db, hf))
}

func TestClaimAssignedIssueLosesToConcurrentUnassignment(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const id, seat = "test-assigned-claim-race", "deskui"
	if err := store.CreateIssue(ctx, &types.Issue{ID: id, Title: id, Assignee: seat, Status: types.StatusOpen, IssueType: types.TypeTask}, "operator"); err != nil {
		t.Fatal(err)
	}
	runCloseTestOverlap(t, ctx, store, id, func(tx *sql.Tx) []string {
		if _, err := issueops.UpdateIssueInTx(ctx, tx, id, map[string]interface{}{"assignee": ""}, "operator"); err != nil {
			t.Fatalf("stage unassignment: %v", err)
		}
		return []string{"issues", "events", "metadata"}
	}, func(tx *sql.Tx) []string {
		if _, err := issueops.ClaimAssignedIssueInTx(ctx, tx, id, seat); err != nil {
			t.Fatalf("stage claim from assigned snapshot: %v", err)
		}
		return []string{"issues", "events", "metadata"}
	})

	if issue, err := store.GetIssue(ctx, id); err != nil || issue.Status != types.StatusOpen || issue.Assignee != "" || issue.StartedAt != nil {
		t.Fatalf("claim published after unassignment: %+v (%v)", issue, err)
	}
	var n int
	if err := store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = 'claimed'", id).Scan(&n); err != nil || n != 0 {
		t.Fatalf("committed claim events = %d (%v), want zero", n, err)
	}
}
