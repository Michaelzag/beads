package dolt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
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
			// setupConcurrentTestStore's SetConfig(issue_prefix) leaves config
			// unstaged, which an assigned close never publishes; nothing it
			// would publish may be pending before the custody race starts.
			requireCleanCloseAssignedTracker(t, ctx, store)
			runCloseTestOverlap(t, ctx, store, id, func(tx *sql.Tx) []string {
				if _, err := issueops.UpdateIssueInTx(ctx, tx, id, map[string]interface{}{"assignee": newAssignee}, closeTestActor); err != nil {
					t.Fatalf("stage custody mutation: %v", err)
				}
				return []string{"issues", "events", "metadata"}
			}, func(tx *sql.Tx) []string {
				// A recorded close here proves the dirty-root check passed; the
				// overlap helper then requires this candidate's commit to fail
				// with a serialization conflict against the custody write.
				got, err := issueops.CloseClaimInTx(ctx, tx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
				if err != nil || !got.Recorded || got.Receipt.Outcome != storage.CloseClaimClosed {
					t.Fatalf("stage assigned close: %+v (%v)", got, err)
				}
				return []string{"issues", "events", "metadata"}
			})
			if got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil); err != nil || got.Outcome != storage.CloseClaimMissing {
				t.Fatalf("losing close receipt survived: %+v (%v)", got, err)
			}
			// The winner published everything it wrote, so the retry below is
			// judged on custody, not rejected early as a dirty tracker.
			requireCleanCloseAssignedTracker(t, ctx, store)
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

func TestCloseAssignedConcurrentManagedPublication(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const (
		id        = "test-assigned-publication"
		unrelated = "test-assigned-publication-unrelated"
		edit      = "Acceptance criteria from the managed writer"
	)
	intent := closeAssignedTestIntent(id, 300)
	receiptKey := "_close_assigned_v1:" + intent.OperationID
	item := &types.Issue{ID: id, Title: id, AcceptanceCriteria: closeTestAcceptance,
		Assignee: closeAssignedTestActor, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask,
		Labels: []string{"repo:beta", "repo:Alpha"}}
	if err := store.CreateIssue(ctx, item, closeAssignedTestActor); err != nil {
		t.Fatalf("create assigned issue: %v", err)
	}
	createCloseTestIssue(t, ctx, store, unrelated)
	requireCleanCloseAssignedTracker(t, ctx, store)
	before := readTrackerState(ctx, t, store, id)

	type delta struct{ table, key, change string }
	checkPublication := func(parent string, want ...delta) string {
		t.Helper()
		var head, actualParent string
		if err := store.db.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD'), DOLT_HASHOF('HEAD~1')").Scan(&head, &actualParent); err != nil {
			t.Fatalf("read HEAD and its parent: %v", err)
		}
		if head == parent || actualParent != parent {
			t.Fatalf("HEAD %s has parent %s, want a new commit directly after %s", head, actualParent, parent)
		}
		rows, err := store.db.QueryContext(ctx, `
			SELECT 'issues', COALESCE(to_id, from_id), diff_type
			FROM dolt_diff('HEAD~1', 'HEAD', 'issues')
			UNION ALL
			SELECT 'events', COALESCE(to_issue_id, from_issue_id), CONCAT(diff_type, ':', COALESCE(to_event_type, from_event_type))
			FROM dolt_diff('HEAD~1', 'HEAD', 'events')
			UNION ALL
			SELECT 'metadata', COALESCE(to_key, from_key), diff_type
			FROM dolt_diff('HEAD~1', 'HEAD', 'metadata')
			UNION ALL
			SELECT 'config', '', diff_type FROM dolt_diff('HEAD~1', 'HEAD', 'config')
			ORDER BY 1, 2, 3`)
		if err != nil {
			t.Fatalf("diff commit %s against %s: %v", head, actualParent, err)
		}
		defer func() { _ = rows.Close() }()
		var got []delta
		for rows.Next() {
			var d delta
			if err := rows.Scan(&d.table, &d.key, &d.change); err != nil {
				t.Fatalf("scan commit diff: %v", err)
			}
			got = append(got, d)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read commit diff: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("commit %s diff against parent %s = %+v, want %+v", head, actualParent, got, want)
		}
		return head
	}

	seat, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin seat transaction: %v", err)
	}
	defer func() { _ = seat.Rollback() }()
	wantReceipt := storage.CloseClaimReceipt{Outcome: storage.CloseClaimClosed, CloseClaimIntent: intent}
	wantReceipt.ExpectedAssignee = closeAssignedTestActor
	candidate, err := issueops.CloseClaimInTx(ctx, seat, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
	if err != nil || !candidate.Recorded || candidate.Receipt != wantReceipt {
		t.Fatalf("seat did not record a private close after the clean-root check: %+v (%v)", candidate, err)
	}

	// The seat still pins its transaction connection and has not staged
	// anything. Publish the unrelated change on the other connection through
	// the managed transaction path, including its real history publication.
	if err := store.RunInTransaction(ctx, "test: publish unrelated issue update", func(tx storage.Transaction) error {
		return tx.UpdateIssue(ctx, unrelated, map[string]interface{}{"acceptance_criteria": edit}, closeTestActor)
	}); err != nil {
		t.Fatalf("commit managed update: %v", err)
	}
	writerHead := checkPublication(before.head,
		delta{"issues", unrelated, "modified"},
		delta{"metadata", storage.CloseGuardKey(unrelated), "modified"})
	var acceptance string
	if err := store.db.QueryRowContext(ctx, "SELECT acceptance_criteria FROM issues AS OF 'HEAD' WHERE id = ?", unrelated).Scan(&acceptance); err != nil || acceptance != edit {
		t.Fatalf("managed commit %s has acceptance criteria %q (%v), want %q", writerHead, acceptance, err, edit)
	}

	// CloseClaim stages these same named tables inside the seat's transaction
	// before publishing the Dolt commit and completing the SQL transaction.
	err = store.doltAddAndCommitInTx(ctx, seat, []string{"metadata", "issues", "events"}, "bd: close claim "+id)
	if err == nil {
		err = seat.Commit()
	}
	if err != nil {
		if !isSerializationError(err) && !errors.Is(err, issueops.ErrCloseAssignedUnavailable) {
			t.Fatalf("publish seat close: %v", err)
		}
		_ = seat.Rollback()
		before.head = writerHead
		if after := readTrackerState(ctx, t, store, id); !reflect.DeepEqual(after, before) {
			t.Fatalf("refused close changed the target, its events, guard, or the writer's HEAD: before = %+v, after = %+v", before, after)
		}
		var receipts int
		if err := store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metadata WHERE `key` = ?", receiptKey).Scan(&receipts); err != nil || receipts != 0 {
			t.Fatalf("refused close left %d working receipts (%v), want zero", receipts, err)
		}
		if receipt, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil); err != nil || receipt.Outcome != storage.CloseClaimMissing {
			t.Fatalf("refused close has a committed receipt: %+v (%v)", receipt, err)
		}
		requireCleanCloseAssignedTracker(t, ctx, store)
		t.Logf("seat publication refused (%v); HEAD remains the managed commit %s", err, writerHead)
		return
	}

	seatHead := checkPublication(writerHead,
		delta{"events", id, "added:" + string(types.EventClosed)},
		delta{"issues", id, "modified"},
		delta{"metadata", receiptKey, "added"},
		delta{"metadata", storage.CloseGuardKey(id), "modified"})
	var status, reason, session string
	if err := store.db.QueryRowContext(ctx, "SELECT status, close_reason, closed_by_session FROM issues AS OF 'HEAD' WHERE id = ?", id).Scan(&status, &reason, &session); err != nil ||
		status != string(types.StatusClosed) || reason != intent.CloseReason || session != intent.OperationID {
		t.Fatalf("seat commit %s did not close the assigned issue: status=%q reason=%q session=%q (%v)", seatHead, status, reason, session, err)
	}
	if receipt, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil); err != nil || receipt != wantReceipt {
		t.Fatalf("committed assigned close receipt: %+v (%v), want %+v", receipt, err, wantReceipt)
	}
	t.Logf("seat commit %s contains only the assigned close after managed commit %s", seatHead, writerHead)
}

// closeAssignedTrackerDirt lists what the assigned-close pre-write check
// refuses: any staged table, or unstaged changes in issues, events or
// metadata, the tables an assigned close stages.
func closeAssignedTrackerDirt(t *testing.T, ctx context.Context, store *DoltStore) []string {
	t.Helper()
	rows, err := store.db.QueryContext(ctx, `
		SELECT s.table_name, s.staged, s.status FROM dolt_status s
		WHERE s.staged = TRUE OR s.table_name IN ('issues', 'events', 'metadata')
		ORDER BY s.table_name, s.staged`)
	if err != nil {
		t.Fatalf("read dolt_status: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var dirt []string
	for rows.Next() {
		var table, status string
		var staged bool
		if err := rows.Scan(&table, &staged, &status); err != nil {
			t.Fatalf("scan dolt_status: %v", err)
		}
		dirt = append(dirt, fmt.Sprintf("%s staged=%v %s", table, staged, status))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate dolt_status: %v", err)
	}
	return dirt
}

func requireCleanCloseAssignedTracker(t *testing.T, ctx context.Context, store *DoltStore) {
	t.Helper()
	if dirt := closeAssignedTrackerDirt(t, ctx, store); len(dirt) != 0 {
		t.Fatalf("tracker is not clean for an assigned close: %v", dirt)
	}
}

// An assigned close refusal must not rotate the work item's guard token: a
// caller who is not (or no longer) able to close must not invalidate the
// holder's guarded writes. The refusal still commits its own receipt.
func TestCloseAssignedRefusalKeepsGuardToken(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	for n, tc := range []struct {
		name     string
		assignee string
		blocked  bool
		want     storage.CloseClaimRefusalReason
	}{
		{name: "wrong-assignee", assignee: "successor", want: storage.CloseClaimCustodyMismatch},
		{name: "blocked", assignee: closeAssignedTestActor, blocked: true, want: storage.CloseClaimBlocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "test-assigned-guard-" + tc.name
			intent := closeAssignedTestIntent(id, 100+n)
			createCloseTestIssue(t, ctx, store, id)
			if err := store.UpdateIssue(ctx, id, map[string]interface{}{"assignee": tc.assignee}, closeTestActor); err != nil {
				t.Fatalf("set assignee: %v", err)
			}
			if tc.blocked {
				blocker := id + "-blocker"
				createCloseTestIssue(t, ctx, store, blocker)
				if err := store.AddDependency(ctx, &types.Dependency{IssueID: id, DependsOnID: blocker, Type: types.DepBlocks}, closeTestActor); err != nil {
					t.Fatalf("add blocker: %v", err)
				}
			}
			before := readTrackerState(ctx, t, store, id)
			if before.guard == "" {
				t.Fatal("fixture has no guard token")
			}

			want := storage.CloseClaimReceipt{Outcome: storage.CloseClaimRefused, CloseClaimIntent: intent, Reason: tc.want}
			want.ExpectedAssignee = closeAssignedTestActor
			got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
			if err != nil || got != want {
				t.Fatalf("assigned close: got %+v (%v), want %+v", got, err, want)
			}
			after := readTrackerState(ctx, t, store, id)
			if after.guard != before.guard {
				t.Fatalf("refusal rotated guard token %q -> %q", before.guard, after.guard)
			}
			if after.head == before.head {
				t.Fatal("refusal receipt was not committed")
			}
			if !reflect.DeepEqual(after.issue, before.issue) || !reflect.DeepEqual(after.events, before.events) {
				t.Fatalf("refusal changed the issue: before = %+v, after = %+v", before, after)
			}
			for _, mode := range []storage.CloseClaimMode{storage.CloseAssignedExecute, storage.CloseAssignedLookup} {
				if replay, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, mode, nil); err != nil || replay != want {
					t.Fatalf("refusal replay (mode %d): got %+v (%v), want %+v", mode, replay, err, want)
				}
			}
			if token := guardToken(ctx, t, store, id); token != before.guard {
				t.Fatalf("refusal replay rotated guard token %q -> %q", before.guard, token)
			}

			if err := store.UpdateIssueConditional(ctx, id, map[string]interface{}{"notes": "guarded write after refused close"}, closeTestActor,
				storage.UpdatePrecondition{Status: strPtr(string(before.issue.Status)), Guard: strPtr(before.guard)}); err != nil {
				t.Fatalf("guarded update with the pre-refusal token: %v", err)
			}
			if replay, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil); err != nil || replay != want {
				t.Fatalf("refusal replay after guarded update: got %+v (%v), want %+v", replay, err, want)
			}
		})
	}
}

// An assigned close must not publish changes other writers left staged or
// uncommitted: it fails unavailable before writing, leaves their changes in
// place, and still serves committed receipts. Retrying once the tracker is
// clean closes normally.
func TestCloseAssignedRefusesDirtyWorkingSet(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	assign := func(t *testing.T, id string) {
		t.Helper()
		createCloseTestIssue(t, ctx, store, id)
		if err := store.UpdateIssue(ctx, id, map[string]interface{}{"assignee": closeAssignedTestActor}, closeTestActor); err != nil {
			t.Fatalf("assign %s: %v", id, err)
		}
	}
	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		if err := store.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return n
	}
	workingSet := func(t *testing.T) []string {
		t.Helper()
		rows, err := store.db.QueryContext(ctx, "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged")
		if err != nil {
			t.Fatalf("read dolt_status: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var entries []string
		for rows.Next() {
			var table, status string
			var staged bool
			if err := rows.Scan(&table, &staged, &status); err != nil {
				t.Fatalf("scan dolt_status: %v", err)
			}
			entries = append(entries, fmt.Sprintf("%s staged=%v %s", table, staged, status))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate dolt_status: %v", err)
		}
		return entries
	}

	const unrelated = "test-assigned-dirt-unrelated"
	createCloseTestIssue(t, ctx, store, unrelated)
	const replayed = "test-assigned-dirt-replayed"
	assign(t, replayed)
	replayIntent := closeAssignedTestIntent(replayed, 200)
	committed, err := store.CloseClaim(ctx, replayIntent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
	if err != nil || committed.Outcome != storage.CloseClaimClosed {
		t.Fatalf("committed receipt fixture: %+v (%v)", committed, err)
	}

	for n, tc := range []struct {
		name string
		dirt func(t *testing.T, value string)
		kept func(t *testing.T, value string) bool
	}{
		{
			name: "staged-issues",
			dirt: func(t *testing.T, value string) {
				exec(t, "UPDATE issues SET notes = ? WHERE id = ?", value, unrelated)
				exec(t, "CALL DOLT_ADD('issues')")
			},
			kept: func(t *testing.T, value string) bool {
				return count(t, "SELECT COUNT(*) FROM issues WHERE id = ? AND notes = ?", unrelated, value) == 1
			},
		},
		{
			name: "working-issues",
			dirt: func(t *testing.T, value string) {
				exec(t, "UPDATE issues SET notes = ? WHERE id = ?", value, unrelated)
			},
			kept: func(t *testing.T, value string) bool {
				return count(t, "SELECT COUNT(*) FROM issues WHERE id = ? AND notes = ?", unrelated, value) == 1
			},
		},
		{
			name: "working-metadata",
			dirt: func(t *testing.T, value string) {
				exec(t, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", "test_close_assigned_dirt", value)
			},
			kept: func(t *testing.T, value string) bool {
				return count(t, "SELECT COUNT(*) FROM metadata WHERE `key` = ? AND value = ?", "test_close_assigned_dirt", value) == 1
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "test-assigned-dirt-" + tc.name
			assign(t, id)
			intent := closeAssignedTestIntent(id, 210+n)
			receiptKey := "_close_assigned_v1:" + intent.OperationID
			value := "uncommitted " + tc.name
			before := readTrackerState(ctx, t, store, id)
			clean := workingSet(t)
			tc.dirt(t, value)
			dirt := workingSet(t)
			if reflect.DeepEqual(dirt, clean) {
				t.Fatalf("fixture left no uncommitted change: %v", dirt)
			}

			if got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil); !errors.Is(err, issueops.ErrCloseAssignedUnavailable) {
				t.Fatalf("assigned close over a dirty tracker: got %+v (%v), want unavailable", got, err)
			}
			if after := readTrackerState(ctx, t, store, id); !reflect.DeepEqual(before, after) {
				t.Fatalf("unavailable close wrote: before = %+v, after = %+v", before, after)
			}
			if got := workingSet(t); !reflect.DeepEqual(got, dirt) {
				t.Fatalf("unavailable close changed the working set: %v -> %v", dirt, got)
			}
			if !tc.kept(t, value) {
				t.Fatal("unavailable close lost the pre-existing change")
			}
			if receipts := count(t, "SELECT COUNT(*) FROM metadata WHERE `key` = ?", receiptKey); receipts != 0 {
				t.Fatalf("unavailable close wrote %d receipt(s)", receipts)
			}
			if got, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedLookup, nil); err != nil || got.Outcome != storage.CloseClaimMissing {
				t.Fatalf("lookup over a dirty tracker: %+v (%v)", got, err)
			}
			for _, mode := range []storage.CloseClaimMode{storage.CloseAssignedExecute, storage.CloseAssignedLookup} {
				if got, err := store.CloseClaim(ctx, replayIntent, closeAssignedTestActor, mode, nil); err != nil || got != committed {
					t.Fatalf("committed receipt over a dirty tracker (mode %d): got %+v (%v), want %+v", mode, got, err, committed)
				}
			}
			if after := readTrackerState(ctx, t, store, id); after.head != before.head {
				t.Fatalf("receipt reads moved HEAD %s -> %s", before.head, after.head)
			}
			if got := workingSet(t); !reflect.DeepEqual(got, dirt) {
				t.Fatalf("receipt reads changed the working set: %v -> %v", dirt, got)
			}

			// The other writer publishes its own change; the retry then closes.
			exec(t, "CALL DOLT_ADD('-A')")
			exec(t, "CALL DOLT_COMMIT('-m', 'test: publish unrelated change')")
			closed, err := store.CloseClaim(ctx, intent, closeAssignedTestActor, storage.CloseAssignedExecute, nil)
			if err != nil || closed.Outcome != storage.CloseClaimClosed {
				t.Fatalf("clean retry: %+v (%v)", closed, err)
			}
			if stored, err := store.GetIssue(ctx, id); err != nil || stored.Status != types.StatusClosed {
				t.Fatalf("clean retry did not close: %+v (%v)", stored, err)
			}
			if receipts := count(t, "SELECT COUNT(*) FROM metadata AS OF 'HEAD' WHERE `key` = ?", receiptKey); receipts != 1 {
				t.Fatalf("clean retry committed %d receipt(s)", receipts)
			}
		})
	}
}
