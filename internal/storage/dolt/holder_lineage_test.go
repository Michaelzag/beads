package dolt

import (
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

var holderLineageTestPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// holderLineageTestRead reads an issue's lineage at rev ("" for the working
// set) and requires a canonical UUID.
func holderLineageTestRead(t *testing.T, ctx context.Context, q issueops.SQLQuerier, rev, id string) string {
	t.Helper()
	from := "issues"
	if rev != "" {
		from += " AS OF '" + rev + "'"
	}
	var lineage sql.NullString
	require.NoError(t, q.QueryRowContext(ctx, "SELECT holder_lineage FROM "+from+" WHERE id = ?", id).Scan(&lineage))
	require.Regexp(t, holderLineageTestPattern, lineage.String, "holder lineage of %s at %q", id, rev)
	return lineage.String
}

// TestHolderLineageFollowsAssignee drives every issue write path the CLI uses,
// plus direct SQL, and checks that only an assignee change replaces the lineage.
func TestHolderLineageFollowsAssignee(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	const actor = "operator"
	lineage := func(id string) string {
		t.Helper()
		return holderLineageTestRead(t, ctx, store.db, "", id)
	}
	// The guarded show read reports the same lineage as the row.
	shown := func(id string) string {
		t.Helper()
		snap, err := store.GetGuardedIssue(ctx, id)
		require.NoError(t, err)
		details, err := store.GetShowDetails(ctx, []string{id})
		require.NoError(t, err)
		require.Equal(t, snap.HolderLineage, details[id].HolderLineage, "single and batch show of %s", id)
		require.Equal(t, lineage(id), snap.HolderLineage, "show of %s", id)
		return snap.HolderLineage
	}
	seen := map[string]string{}
	rotated := func(id, step string) string {
		t.Helper()
		got := shown(id)
		if prior, ok := seen[got]; ok {
			t.Fatalf("%s reused the lineage from %s", step, prior)
		}
		seen[got] = step
		return got
	}

	const held, free = "test-lineage-held", "test-lineage-free"
	for _, issue := range []*types.Issue{
		{ID: held, Title: held, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: "alice"},
		{ID: free, Title: free, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask},
	} {
		require.NoError(t, store.CreateIssue(ctx, issue, actor))
	}
	current := rotated(held, "create held")
	rotated(free, "create free")

	unchanged := func(step string, write func() error) {
		t.Helper()
		require.NoError(t, write(), step)
		require.Equal(t, current, shown(held), "%s replaced the holder lineage", step)
	}
	unchanged("same assignee", func() error { return store.UpdateIssue(ctx, held, map[string]interface{}{"assignee": "alice"}, actor) })
	unchanged("title", func() error { return store.UpdateIssue(ctx, held, map[string]interface{}{"title": "renamed"}, actor) })
	unchanged("notes and priority", func() error {
		return store.UpdateIssue(ctx, held, map[string]interface{}{"notes": "progress", "priority": 1}, actor)
	})
	unchanged("acceptance", func() error {
		return store.UpdateIssue(ctx, held, map[string]interface{}{"acceptance_criteria": "done when green"}, actor)
	})
	unchanged("status", func() error {
		return store.UpdateIssue(ctx, held, map[string]interface{}{"status": string(types.StatusInProgress)}, actor)
	})
	unchanged("label", func() error { return store.AddLabel(ctx, held, "repo:alpha", actor) })
	unchanged("dependency", func() error {
		return store.AddDependency(ctx, &types.Dependency{IssueID: held, DependsOnID: free, Type: types.DepBlocks}, actor)
	})
	unchanged("close", func() error { return store.CloseIssue(ctx, held, "done", actor, "session-1") })
	unchanged("reopen", func() error { return store.ReopenIssue(ctx, held, "again", actor) })
	unchanged("direct SQL title", func() error {
		_, err := store.db.ExecContext(ctx, "UPDATE issues SET title = 'raw title' WHERE id = ?", held)
		return err
	})
	unchanged("caller-supplied lineage", func() error {
		_, err := store.db.ExecContext(ctx, "UPDATE issues SET holder_lineage = ? WHERE id = ?", "00000000-0000-4000-8000-000000000000", held)
		return err
	})

	// Away and back to the same slug yields a third, distinct lineage.
	require.NoError(t, store.UpdateIssue(ctx, held, map[string]interface{}{"assignee": "bob"}, actor))
	away := rotated(held, "assign bob")
	require.NotEqual(t, current, away)
	require.NoError(t, store.UpdateIssue(ctx, held, map[string]interface{}{"assignee": "alice"}, actor))
	back := rotated(held, "assign alice again")
	require.NotEqual(t, current, back)
	require.NotEqual(t, away, back)

	// The comparison is bytewise, like the claim's assignee check.
	require.NoError(t, store.UpdateIssue(ctx, held, map[string]interface{}{"assignee": "Alice"}, actor))
	rotated(held, "case-only change")
	require.NoError(t, store.UpdateIssue(ctx, held, map[string]interface{}{"assignee": ""}, actor))
	rotated(held, "unassign")

	// Unrestricted claim assigns; release unassigns.
	const attempt = "zagcode-attempt-111111111111111111111111"
	require.NoError(t, store.ClaimIssue(ctx, free, attempt))
	rotated(free, "claim")
	require.NoError(t, store.ReleaseClaim(ctx, free, attempt, "tracker-release:"+strings.Repeat("a", 64), actor))
	rotated(free, "release")

	// Direct SQL assignee changes rotate too; inserts never keep a caller's lineage.
	_, err := store.db.ExecContext(ctx, "UPDATE issues SET assignee = 'dave' WHERE id = ?", free)
	require.NoError(t, err)
	current = rotated(free, "direct SQL assign")
	const forged = "00000000-0000-4000-8000-000000000001"
	_, err = store.db.ExecContext(ctx, "INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, assignee, holder_lineage)"+
		" VALUES ('test-lineage-raw', 'raw', '', '', '', '', 'erin', ?)", forged)
	require.NoError(t, err)
	require.NotEqual(t, forged, rotated("test-lineage-raw", "direct SQL insert"))

	// The upsert used by import and create keeps the lineage only when the
	// assignee is unchanged: Dolt fires no UPDATE trigger on that path.
	upsert := func(assignee string) {
		t.Helper()
		tx, err := store.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		now := time.Now().UTC()
		require.NoError(t, issueops.InsertIssueIntoTable(ctx, tx, "issues", &types.Issue{
			ID: free, Title: "imported " + assignee, Status: types.StatusOpen, Priority: 2,
			IssueType: types.TypeTask, Assignee: assignee, CreatedAt: now, UpdatedAt: now,
		}))
		require.NoError(t, tx.Commit())
	}
	upsert("dave")
	require.Equal(t, current, shown(free), "same-assignee upsert replaced the holder lineage")
	upsert("erin")
	rotated(free, "upsert erin")
	upsert("dave")
	rotated(free, "upsert dave again")
}

// TestHolderLineageMigrationBackfill re-applies migrations 0050 and 0051 to
// rows without a lineage. They get distinct lineages without touching
// updated_at, and both triggers come back. A row the update trigger finds
// without a lineage gets one.
func TestHolderLineageMigrationBackfill(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	ids := []string{"test-backfill-a", "test-backfill-b"}
	for _, id := range ids {
		require.NoError(t, store.CreateIssue(ctx, &types.Issue{
			ID: id, Title: id, Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: "alice",
		}, "operator"))
	}
	updatedAt := func(id string) string {
		t.Helper()
		var at string
		require.NoError(t, store.db.QueryRowContext(ctx, "SELECT CAST(updated_at AS CHAR) FROM issues WHERE id = ?", id).Scan(&at))
		return at
	}
	before := map[string]string{}
	for _, id := range ids {
		before[id] = updatedAt(id)
	}

	// Return the committed state to before migrations 0050 and 0051.
	for _, stmt := range []string{
		"DROP TRIGGER issues_holder_lineage_insert",
		"DROP TRIGGER issues_holder_lineage_update",
		"UPDATE issues SET holder_lineage = NULL, updated_at = updated_at",
	} {
		_, err := store.db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	_, err := store.db.ExecContext(ctx, "DELETE FROM schema_migrations WHERE version >= ?", 50)
	require.NoError(t, err)
	_, err = store.db.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'test: before holder lineage')")
	require.NoError(t, err)
	require.Equal(t, 49, mustSchemaVersion(t, ctx, store.db))

	_, err = initSchemaOnDB(ctx, store.db)
	require.NoError(t, err)
	require.Equal(t, schema.LatestVersion(), mustSchemaVersion(t, ctx, store.db))
	head := seatFenceTestHead(t, ctx, store)
	lineages := map[string]bool{}
	for _, id := range ids {
		lineages[holderLineageTestRead(t, ctx, store.db, head, id)] = true
		require.Equal(t, before[id], updatedAt(id), "backfill changed updated_at of %s", id)
	}
	require.Len(t, lineages, len(ids), "backfill reused a lineage")
	var triggers int
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.TRIGGERS AS t"+
		" WHERE t.TRIGGER_SCHEMA = DATABASE() AND t.EVENT_OBJECT_TABLE = 'issues'"+
		" AND t.TRIGGER_NAME IN ('issues_holder_lineage_insert', 'issues_holder_lineage_update')").Scan(&triggers))
	require.Equal(t, 2, triggers)

	// A raw upsert bypasses the triggers and can clear a lineage. The next
	// update of the row restores one, even with the assignee unchanged.
	_, err = store.db.ExecContext(ctx, "INSERT INTO issues (id, title, description, design, acceptance_criteria, notes)"+
		" VALUES (?, '', '', '', '', '') ON DUPLICATE KEY UPDATE holder_lineage = NULL", ids[0])
	require.NoError(t, err)
	var cleared sql.NullString
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT holder_lineage FROM issues WHERE id = ?", ids[0]).Scan(&cleared))
	require.False(t, cleared.Valid)
	require.NoError(t, store.UpdateIssue(ctx, ids[0], map[string]interface{}{"notes": "heal"}, "operator"))
	require.False(t, lineages[holderLineageTestRead(t, ctx, store.db, "", ids[0])])
}

func mustSchemaVersion(t *testing.T, ctx context.Context, db *sql.DB) int {
	t.Helper()
	version, err := schema.CurrentVersion(ctx, db)
	require.NoError(t, err)
	return version
}

// TestSeatClaimReceiptRecordsHolderLineage proves the acquired receipt holds
// the exact lineage committed with the claim, replays unchanged after the
// assignment goes away and back, and that a fresh claim records the new one.
func TestSeatClaimReceiptRecordsHolderLineage(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	intent := seatOperationTestIntent(t, ctx, store)
	_, err := store.ProvisionSeatFence(ctx, intent.SeatID, intent.Epoch, "provision")
	require.NoError(t, err)
	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: intent.WorkItemID, Title: "Assigned test issue", Assignee: intent.Assignee,
		Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))
	shown := func() string {
		t.Helper()
		snap, err := store.GetGuardedIssue(ctx, intent.WorkItemID)
		require.NoError(t, err)
		return snap.HolderLineage
	}
	created := shown()

	settled, err := store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.NotNil(t, settled.Receipt)
	require.Equal(t, issueops.SeatOperationAcquired, settled.Receipt.Disposition)
	claimHead := seatFenceTestHead(t, ctx, store)
	require.Equal(t, holderLineageTestRead(t, ctx, store.db, claimHead, intent.WorkItemID), settled.Receipt.HolderLineage)
	require.Equal(t, created, settled.Receipt.HolderLineage, "the claim itself does not change the assignee")
	require.Equal(t, settled.Receipt.HolderLineage, shown())

	replay, err := store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, settled, replay)
	require.Equal(t, claimHead, seatFenceTestHead(t, ctx, store))

	// Away and back: the issue is again held by the same slug and still in
	// progress, but its lineage no longer matches the original receipt.
	require.NoError(t, store.UpdateIssue(ctx, intent.WorkItemID, map[string]interface{}{"assignee": "seat-red"}, "operator"))
	require.NoError(t, store.UpdateIssue(ctx, intent.WorkItemID, map[string]interface{}{"assignee": intent.Assignee}, "operator"))
	back := shown()
	require.NotEqual(t, settled.Receipt.HolderLineage, back)
	issue, err := store.GetIssue(ctx, intent.WorkItemID)
	require.NoError(t, err)
	require.Equal(t, types.StatusInProgress, issue.Status)
	require.Equal(t, intent.Assignee, issue.Assignee)

	// Replay still returns the original committed receipt, unchanged.
	afterBack := seatFenceTestHead(t, ctx, store)
	replay, err = store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, settled, replay)
	read, err := store.ReadSeatAdmission(ctx, intent)
	require.NoError(t, err)
	require.Equal(t, settled, read)
	require.Equal(t, afterBack, seatFenceTestHead(t, ctx, store))

	// A fresh claim of the in-progress item writes no issue change and records
	// the lineage it now sees.
	fresh := intent
	fresh.RequestID, fresh.BodySHA256 = "request-2", strings.Repeat("c", 64)
	reclaimed, err := store.ApplySeatAdmission(ctx, fresh, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled, Receipt: &issueops.SeatOperationReceipt{
		SeatOperationIntent: fresh, Disposition: issueops.SeatOperationAcquired, HolderLineage: back,
	}}, reclaimed)
	require.Equal(t, back, shown())

	// Only an acquired receipt carries a lineage.
	refused := intent
	refused.RequestID, refused.Assignee = "request-3", "seat-red"
	nonAcquired, err := store.ApplySeatAdmission(ctx, refused, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled, Receipt: &issueops.SeatOperationReceipt{
		SeatOperationIntent: refused, Disposition: issueops.SeatOperationNonAcquired, Reason: issueops.SeatOperationAlreadyClaimed,
	}}, nonAcquired)

	// A row without a lineage cannot back a receipt. Claiming the in-progress
	// item heals it: the claim mints a fresh lineage in its own transaction,
	// records it with the reason, and no earlier receipt can match it.
	_, err = store.db.ExecContext(ctx, "INSERT INTO issues (id, title, description, design, acceptance_criteria, notes)"+
		" VALUES (?, '', '', '', '', '') ON DUPLICATE KEY UPDATE holder_lineage = NULL", intent.WorkItemID)
	require.NoError(t, err)
	_, err = store.db.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'test: clear holder lineage')")
	require.NoError(t, err)
	cleared := seatFenceTestHead(t, ctx, store)
	unlinked := intent
	unlinked.RequestID, unlinked.BodySHA256 = "request-4", strings.Repeat("d", 64)
	healed, err := store.ApplySeatAdmission(ctx, unlinked, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.NotNil(t, healed.Receipt)
	require.Equal(t, issueops.SeatOperationAcquired, healed.Receipt.Disposition)
	require.Equal(t, issueops.SeatHolderLineageHealMissing, healed.Receipt.HolderLineageHeal)
	healHead := seatFenceTestHead(t, ctx, store)
	require.NotEqual(t, cleared, healHead)
	require.Equal(t, holderLineageTestRead(t, ctx, store.db, healHead, intent.WorkItemID), healed.Receipt.HolderLineage)
	require.Equal(t, healed.Receipt.HolderLineage, shown())
	for _, earlier := range []string{created, back} {
		require.NotEqual(t, earlier, healed.Receipt.HolderLineage)
	}
	issue, err = store.GetIssue(ctx, intent.WorkItemID)
	require.NoError(t, err)
	require.Equal(t, types.StatusInProgress, issue.Status)
	require.Equal(t, intent.Assignee, issue.Assignee)
	read, err = store.ReadSeatAdmission(ctx, unlinked)
	require.NoError(t, err)
	require.Equal(t, healed, read)
	replay, err = store.ApplySeatAdmission(ctx, unlinked, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, healed, replay)
	require.Equal(t, healHead, seatFenceTestHead(t, ctx, store))

	// The heal sets a new custody baseline only. Receipt history shows the
	// healed receipt as continuous with the issue and marks it healed; every
	// receipt taken before the heal is judged changed against the healed issue.
	continuous := func(h issueops.SeatReceiptHistory) bool {
		return h.ReceiptCommitIsAncestor && h.IssueChangedSinceReceipt != nil && !*h.IssueChangedSinceReceipt &&
			h.Receipt.HolderLineage == h.Issue.HolderLineage && h.Receipt.AssigneeSlug == h.Issue.Assignee
	}
	baseline, err := store.ReadSeatReceiptHistory(ctx, intent.WorkItemID, seatReceiptHistoryTestID(t, unlinked))
	require.NoError(t, err)
	require.Equal(t, issueops.SeatHolderLineageHealMissing, baseline.Receipt.HolderLineageHeal)
	require.Equal(t, healed.Receipt.HolderLineage, baseline.Issue.HolderLineage)
	require.True(t, continuous(baseline), "healed receipt history = %+v", baseline)
	wire, err := json.Marshal(baseline.Receipt)
	require.NoError(t, err)
	require.Contains(t, string(wire), `"holder_lineage_heal":"missing"`)
	for _, before := range []issueops.SeatOperationIntent{intent, fresh} {
		history, err := store.ReadSeatReceiptHistory(ctx, intent.WorkItemID, seatReceiptHistoryTestID(t, before))
		require.NoError(t, err)
		require.Empty(t, history.Receipt.HolderLineageHeal)
		require.NotEqual(t, history.Receipt.HolderLineage, history.Issue.HolderLineage)
		require.False(t, continuous(history), "receipt %s from before the heal judged continuous: %+v", before.RequestID, history)
		wire, err := json.Marshal(history.Receipt)
		require.NoError(t, err)
		require.NotContains(t, string(wire), "holder_lineage_heal")
	}
}
