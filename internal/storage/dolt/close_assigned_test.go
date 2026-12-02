package dolt

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
)

const closeAssignedTestActor = "operator-cafe"

func closeAssignedTestIntent(id string, n int) storage.CloseClaimIntent {
	intent := closeTestIntent(id, n)
	intent.ExpectedAssignee = ""
	intent.OperationID = fmt.Sprintf("seat-close:%064x", n)
	intent.CloseReason = "Verified the completed work and tests."
	return intent
}

func TestCloseAssignedTrackerPolicy(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	for n, tc := range []struct {
		name     string
		link     types.DependencyType
		template bool
		pinned   bool
		gate     bool
		noHolder bool
		want     storage.CloseClaimRefusalReason
	}{
		{name: "template", template: true, want: storage.CloseClaimClosurePolicyRefused},
		{name: "pinned", pinned: true, want: storage.CloseClaimClosurePolicyRefused},
		{name: "blocker", link: types.DepBlocks, want: storage.CloseClaimBlocked},
		{name: "epic-child", link: types.DepParentChild, want: storage.CloseClaimClosurePolicyRefused},
		{name: "gate", gate: true, want: storage.CloseClaimClosurePolicyRefused},
		{name: "null-assignee", noHolder: true, want: storage.CloseClaimCustodyMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "test-assigned-" + tc.name
			intent := closeAssignedTestIntent(id, n+1)
			item := &types.Issue{ID: id, Title: id, AcceptanceCriteria: closeTestAcceptance,
				Assignee: closeAssignedTestActor, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask,
				IsTemplate: tc.template, Pinned: tc.pinned, Labels: []string{"repo:beta", "repo:Alpha"}}
			if tc.link == types.DepParentChild {
				item.IssueType = types.TypeEpic
			}
			if tc.pinned {
				item.Status = types.StatusPinned
			}
			if tc.gate {
				item.IssueType = types.TypeGate
			}
			if tc.noHolder {
				item.Assignee = ""
			}
			if err := store.CreateIssue(ctx, item, closeAssignedTestActor); err != nil {
				t.Fatalf("create issue: %v", err)
			}
			if tc.noHolder {
				var assignee sql.NullString
				if err := store.db.QueryRowContext(ctx, "SELECT assignee FROM issues WHERE id = ?", id).Scan(&assignee); err != nil || assignee.Valid {
					t.Fatalf("expected NULL assignee, got %+v (%v)", assignee, err)
				}
			}
			if tc.link != "" {
				related := id + "-related"
				createCloseTestIssue(t, ctx, store, related)
				dep := &types.Dependency{IssueID: id, DependsOnID: related, Type: tc.link}
				if tc.link == types.DepParentChild {
					dep.IssueID, dep.DependsOnID = related, id
				}
				if err := store.AddDependency(ctx, dep, closeAssignedTestActor); err != nil {
					t.Fatalf("link policy fixture: %v", err)
				}
			}
			gateChecked := false
			checkGate := func(issue *types.Issue) error {
				gateChecked = issue.ID == id && issue.Assignee == closeAssignedTestActor
				return issueops.ErrCloseClaimGateUnsatisfied
			}
			want := storage.CloseClaimReceipt{Outcome: storage.CloseClaimRefused, CloseClaimIntent: intent, Reason: tc.want}
			want.ExpectedAssignee = closeAssignedTestActor
			got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, checkGate)
			if err != nil || got != want || gateChecked != tc.gate {
				t.Fatalf("assigned close: got %+v (%v), want %+v; gate check %v", got, err, want, gateChecked)
			}
			stored, err := store.GetIssue(ctx, id)
			if err != nil || stored.Status != item.Status || stored.CloseReason != "" || stored.Assignee != item.Assignee {
				t.Fatalf("policy refusal changed issue: %+v (%v)", stored, err)
			}
			var count int
			if err := store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metadata AS OF 'HEAD' WHERE `key` = ?", "_close_assigned_v1:"+intent.OperationID).Scan(&count); err != nil || count != 1 {
				t.Fatalf("committed assigned receipt count = %d (%v)", count, err)
			}
			handoff := closeTestIntent(id, n+1)
			if got, err := store.CloseClaim(ctx, handoff, closeAssignedTestActor, storage.CloseClaimLookup, nil); err != nil || got.Outcome != storage.CloseClaimMissing {
				t.Fatalf("assigned close leaked into handoff namespace: %+v (%v)", got, err)
			}
		})
	}
}

func TestCloseAssignedConcurrentCustodyWrite(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	for n, newAssignee := range []string{"", "successor", "Operator-cafe"} {
		t.Run(fmt.Sprintf("assignee=%q", newAssignee), func(t *testing.T) {
			ctx, cancel := testContext(t)
			defer cancel()
			id := fmt.Sprintf("test-assigned-race-%d", n)
			intent := closeAssignedTestIntent(id, n)
			createCloseTestIssue(t, ctx, store, id)
			if err := store.UpdateIssue(ctx, id, map[string]interface{}{"assignee": closeAssignedTestActor}, closeTestActor); err != nil {
				t.Fatalf("set initial assignee: %v", err)
			}
			runCloseTestOverlap(t, ctx, store, id, func(tx *sql.Tx) []string {
				if _, err := issueops.UpdateIssueInTx(ctx, tx, id, map[string]interface{}{"assignee": newAssignee}, closeTestActor); err != nil {
					t.Fatalf("stage custody mutation: %v", err)
				}
				return []string{"issues", "events", "metadata"}
			}, func(tx *sql.Tx) []string {
				got, err := issueops.CloseClaimInTx(ctx, tx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
				if err != nil || !got.Recorded || got.Receipt.Outcome != storage.CloseClaimClosed {
					t.Fatalf("stage assigned close: %+v (%v)", got, err)
				}
				return []string{"issues", "events", "metadata"}
			})
			if got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil); err != nil || got.Outcome != storage.CloseClaimMissing {
				t.Fatalf("losing close receipt survived: %+v (%v)", got, err)
			}
			if got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil); err != nil || got.Outcome != storage.CloseClaimRefused || got.Reason != storage.CloseClaimCustodyMismatch {
				t.Fatalf("retry did not record custody refusal: %+v (%v)", got, err)
			}
			stored, err := store.GetIssue(ctx, id)
			if err != nil || stored.Status != types.StatusInProgress || stored.CloseReason != "" || stored.Assignee != newAssignee {
				t.Fatalf("losing close changed issue: %+v (%v)", stored, err)
			}
			var events int
			if err := store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events AS OF 'HEAD' WHERE issue_id = ? AND event_type = ?", id, types.EventClosed).Scan(&events); err != nil || events != 0 {
				t.Fatalf("losing close events = %d (%v), want zero", events, err)
			}
		})
	}
}
