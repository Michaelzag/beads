package dolt

import (
	"database/sql"
	"errors"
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
