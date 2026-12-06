package dolt

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

type seatReceiptHistoryFixture struct {
	t     *testing.T
	ctx   context.Context
	store *DoltStore
	base  issueops.SeatOperationIntent
}

// newSeatReceiptHistoryFixture opens a store on its own database, so its
// main branch and branch list belong to this test alone.
func newSeatReceiptHistoryFixture(t *testing.T) *seatReceiptHistoryFixture {
	t.Helper()
	store, cleanup := setupConcurrentTestStore(t)
	t.Cleanup(cleanup)
	ctx, cancel := testContext(t)
	t.Cleanup(cancel)
	base := seatOperationTestIntent(t, ctx, store)
	_, err := store.ProvisionSeatFence(ctx, base.SeatID, base.Epoch, "provision")
	require.NoError(t, err)
	return &seatReceiptHistoryFixture{t: t, ctx: ctx, store: store, base: base}
}

func seatReceiptHistoryTestID(t *testing.T, intent issueops.SeatOperationIntent) string {
	t.Helper()
	coords, err := json.Marshal([3]string{intent.ProjectKey, intent.SeatID, intent.RequestID})
	require.NoError(t, err)
	return fmt.Sprintf("_seat_operation_receipt_v1:%x", sha256.Sum256(coords))
}

func (f *seatReceiptHistoryFixture) head() string {
	f.t.Helper()
	return seatFenceTestHead(f.t, f.ctx, f.store)
}

func (f *seatReceiptHistoryFixture) exec(stmt string, args ...any) {
	f.t.Helper()
	_, err := f.store.db.ExecContext(f.ctx, stmt, args...)
	require.NoError(f.t, err, stmt)
}

func (f *seatReceiptHistoryFixture) commit(message string) string {
	f.t.Helper()
	f.exec("CALL DOLT_COMMIT('-Am', ?)", message)
	return f.head()
}

// create commits an open issue assigned to the fixture's seat slug.
func (f *seatReceiptHistoryFixture) create(id, assignee string) {
	f.t.Helper()
	require.NoError(f.t, f.store.CreateIssue(f.ctx, &types.Issue{
		ID: id, Title: id, Assignee: assignee, Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))
}

func (f *seatReceiptHistoryFixture) intent(id string) issueops.SeatOperationIntent {
	intent := f.base
	intent.WorkItemID, intent.RequestID = id, "request-"+id
	return intent
}

// claim publishes the fixture's acquired seat claim of id and returns its
// receipt ID, the claim commit, and the receipt.
func (f *seatReceiptHistoryFixture) claim(id string) (string, string, issueops.SeatOperationReceipt) {
	f.t.Helper()
	return f.apply(f.intent(id), issueops.SeatOperationAcquired)
}

func (f *seatReceiptHistoryFixture) apply(intent issueops.SeatOperationIntent, want issueops.SeatOperationDisposition) (string, string, issueops.SeatOperationReceipt) {
	f.t.Helper()
	settled, err := f.store.ApplySeatAdmission(f.ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(f.t, err)
	require.NotNil(f.t, settled.Receipt)
	require.Equal(f.t, want, settled.Receipt.Disposition)
	return seatReceiptHistoryTestID(f.t, intent), f.head(), *settled.Receipt
}

// upsertAssignee changes only the assignee through the duplicate-key path,
// where no trigger rotates the lineage.
func (f *seatReceiptHistoryFixture) upsertAssignee(id, assignee string) {
	f.t.Helper()
	f.exec("INSERT INTO issues (id, title, description, design, acceptance_criteria, notes) VALUES (?, '', '', '', '', '')"+
		" ON DUPLICATE KEY UPDATE assignee = ?", id, assignee)
}

func (f *seatReceiptHistoryFixture) rowAt(rev, id string) issueops.SeatReceiptHistoryIssue {
	f.t.Helper()
	from := "issues"
	if rev != "" {
		from += " AS OF '" + rev + "'"
	}
	var row issueops.SeatReceiptHistoryIssue
	var assignee, lineage sql.NullString
	require.NoError(f.t, f.store.db.QueryRowContext(f.ctx, "SELECT status, assignee, holder_lineage FROM "+from+" WHERE id = ?", id).
		Scan(&row.Status, &assignee, &lineage))
	row.Assignee, row.HolderLineage = assignee.String, lineage.String
	return row
}

// requireReceiptRowAtHead proves a net comparison would see no change.
func (f *seatReceiptHistoryFixture) requireReceiptRowAtHead(id string, receipt issueops.SeatOperationReceipt) {
	f.t.Helper()
	row := f.rowAt(f.head(), id)
	require.Equal(f.t, receipt.Assignee, row.Assignee, "assignee of %s at HEAD", id)
	require.Equal(f.t, receipt.HolderLineage, row.HolderLineage, "holder lineage of %s at HEAD", id)
}

func (f *seatReceiptHistoryFixture) read(id, receiptID string) (issueops.SeatReceiptHistory, error) {
	return f.store.ReadSeatReceiptHistory(f.ctx, id, receiptID)
}

func (f *seatReceiptHistoryFixture) requireAvailable(id, receiptID string, receipt issueops.SeatOperationReceipt, introducing string, changed bool) issueops.SeatReceiptHistory {
	f.t.Helper()
	got, err := f.read(id, receiptID)
	require.NoError(f.t, err, "read history of %s", id)
	head := f.head()
	require.Equal(f.t, issueops.SeatReceiptHistory{
		TrackerNamespace: f.base.TrackerNamespace, Branch: "main", Head: head,
		Issue: f.rowAt(head, id),
		Receipt: issueops.SeatReceiptHistoryReceipt{
			ID:          receiptID,
			Disposition: issueops.SeatOperationAcquired, AssigneeSlug: receipt.Assignee, HolderLineage: receipt.HolderLineage,
			FoundIn: issueops.SeatReceiptAtHead, IntroducingCommit: &introducing,
		},
		ReceiptCommitIsAncestor: true, IssueChangedSinceReceipt: &changed,
	}, got, "history of %s", id)
	return got
}

func (f *seatReceiptHistoryFixture) requireUnavailable(id, receiptID string, reason issueops.SeatReceiptHistoryReason) {
	f.t.Helper()
	got, err := f.read(id, receiptID)
	var unavailable *issueops.SeatReceiptHistoryError
	require.ErrorAs(f.t, err, &unavailable, "history of %s", id)
	require.Equal(f.t, reason, unavailable.Reason, "history of %s: %v", id, err)
	require.ErrorIs(f.t, err, issueops.ErrSeatOperationUnavailable)
	require.Equal(f.t, issueops.SeatReceiptHistory{}, got, "an unavailable read reports no facts")
}

// plant commits a canonical receipt for intent without running the claim.
func (f *seatReceiptHistoryFixture) plant(receipt issueops.SeatOperationReceipt) string {
	f.t.Helper()
	value, err := json.Marshal(receipt)
	require.NoError(f.t, err)
	receiptID := seatReceiptHistoryTestID(f.t, receipt.SeatOperationIntent)
	f.exec("INSERT INTO metadata (`key`, value) VALUES (?, ?)", receiptID, string(value))
	f.commit("test: plant receipt")
	return receiptID
}

// TestSeatReceiptHistoryCommittedChanges covers acceptance cases 1-5 and 7:
// only a receipt-time assignee and lineage at every commit from the claim
// onward, and in the working set, leaves the issue unchanged.
func TestSeatReceiptHistoryCommittedChanges(t *testing.T) {
	f := newSeatReceiptHistoryFixture(t)
	slug := f.base.Assignee

	// 1. A fresh claim, followed by commits that keep the assignment.
	const fresh = "test-fresh"
	f.create(fresh, slug)
	freshID, freshHead, freshReceipt := f.claim(fresh)
	f.requireAvailable(fresh, freshID, freshReceipt, freshHead, false)
	require.NoError(t, f.store.UpdateIssue(f.ctx, fresh, map[string]interface{}{"notes": "progress", "title": "renamed"}, "operator"))
	f.create("test-unrelated", "seat-red")
	got := f.requireAvailable(fresh, freshID, freshReceipt, freshHead, false)
	require.Equal(t, types.StatusInProgress, types.Status(got.Issue.Status))
	require.Equal(t, freshReceipt.HolderLineage, got.Issue.HolderLineage)

	// 2. Away and back through bd: the lineage rotates.
	const viaStore = "test-away-store"
	f.create(viaStore, slug)
	storeID, storeHead, storeReceipt := f.claim(viaStore)
	require.NoError(t, f.store.UpdateIssue(f.ctx, viaStore, map[string]interface{}{"assignee": "seat-red"}, "operator"))
	require.NoError(t, f.store.UpdateIssue(f.ctx, viaStore, map[string]interface{}{"assignee": slug}, "operator"))
	got = f.requireAvailable(viaStore, storeID, storeReceipt, storeHead, true)
	require.Equal(t, slug, got.Issue.Assignee)
	require.NotEqual(t, storeReceipt.HolderLineage, got.Issue.HolderLineage)

	// 3. Away and back by raw upsert in two commits: no trigger fires, so
	// HEAD's row equals the receipt-time row. Only the history shows it.
	const viaUpsert = "test-away-upsert"
	f.create(viaUpsert, slug)
	upsertID, upsertHead, upsertReceipt := f.claim(viaUpsert)
	f.upsertAssignee(viaUpsert, "seat-red")
	f.commit("test: raw upsert away")
	f.upsertAssignee(viaUpsert, slug)
	f.commit("test: raw upsert back")
	f.requireReceiptRowAtHead(viaUpsert, upsertReceipt)
	f.requireAvailable(viaUpsert, upsertID, upsertReceipt, upsertHead, true)

	// 4. DOLT_REVERT of the away commit restores the receipt-time row.
	const viaRevert = "test-away-revert"
	f.create(viaRevert, slug)
	revertID, revertHead, revertReceipt := f.claim(viaRevert)
	require.NoError(t, f.store.UpdateIssue(f.ctx, viaRevert, map[string]interface{}{"assignee": "seat-red"}, "operator"))
	f.exec("CALL DOLT_REVERT(?)", f.head())
	f.requireReceiptRowAtHead(viaRevert, revertReceipt)
	f.requireAvailable(viaRevert, revertID, revertReceipt, revertHead, true)

	// 5. Checking issues out from the claim commit, then committing, also
	// restores it.
	const viaCheckout = "test-away-checkout"
	f.create(viaCheckout, slug)
	checkoutID, checkoutHead, checkoutReceipt := f.claim(viaCheckout)
	require.NoError(t, f.store.UpdateIssue(f.ctx, viaCheckout, map[string]interface{}{"assignee": "seat-red"}, "operator"))
	f.exec("CALL DOLT_CHECKOUT(?, 'issues')", checkoutHead)
	f.commit("test: restore issues from the claim commit")
	f.requireReceiptRowAtHead(viaCheckout, checkoutReceipt)
	f.requireAvailable(viaCheckout, checkoutID, checkoutReceipt, checkoutHead, true)

	// 7. An uncommitted working-set change, even one that keeps the lineage,
	// changes the issue; committed HEAD is untouched.
	const working = "test-working-set"
	f.create(working, slug)
	workingID, workingHead, workingReceipt := f.claim(working)
	f.upsertAssignee(working, "seat-red")
	got = f.requireAvailable(working, workingID, workingReceipt, workingHead, true)
	require.Equal(t, slug, got.Issue.Assignee, "the issue facts are HEAD's")
	f.exec("CALL DOLT_RESET('--hard')")
	f.requireAvailable(working, workingID, workingReceipt, workingHead, false)
	f.exec("UPDATE issues SET notes = 'uncommitted notes' WHERE id = ?", working)
	f.requireAvailable(working, workingID, workingReceipt, workingHead, true)
	f.exec("CALL DOLT_RESET('--hard')")
	f.requireAvailable(working, workingID, workingReceipt, workingHead, false)
	f.exec("UPDATE issues SET notes = 'uncommitted notes' WHERE id = 'test-unrelated'")
	f.requireAvailable(working, workingID, workingReceipt, workingHead, false)
	f.exec("CALL DOLT_RESET('--hard')")

	// A side branch cut before the claim went away and back; merging it after
	// the claim counts, though HEAD's row and the merge's first parent agree.
	const merged = "test-merged-side"
	f.create(merged, slug)
	f.exec("CALL DOLT_BRANCH('side-merged')")
	mergedID, mergedHead, mergedReceipt := f.claim(merged)
	conn, err := f.store.db.Conn(f.ctx)
	require.NoError(t, err)
	for _, stmt := range []string{
		"CALL DOLT_CHECKOUT('side-merged')",
		"INSERT INTO issues (id, title, description, design, acceptance_criteria, notes) VALUES ('" + merged + "', '', '', '', '', '') ON DUPLICATE KEY UPDATE assignee = 'seat-red'",
		"CALL DOLT_COMMIT('-Am', 'test: side away')",
		"INSERT INTO issues (id, title, description, design, acceptance_criteria, notes) VALUES ('" + merged + "', '', '', '', '', '') ON DUPLICATE KEY UPDATE assignee = '" + slug + "'",
		"CALL DOLT_COMMIT('-Am', 'test: side back')",
		"CALL DOLT_CHECKOUT('main')",
		"CALL DOLT_MERGE('side-merged', '--no-ff', '-m', 'test: merge side')",
	} {
		_, err := conn.ExecContext(f.ctx, stmt)
		require.NoError(t, err, stmt)
	}
	require.NoError(t, conn.Close())
	f.requireReceiptRowAtHead(merged, mergedReceipt)
	f.requireAvailable(merged, mergedID, mergedReceipt, mergedHead, true)

	// Deleting the receipt, going away and back, and re-inserting the same
	// receipt: the introducing commit is still the original claim.
	const reinserted = "test-reinserted"
	f.create(reinserted, slug)
	reinsertedID, reinsertedHead, reinsertedReceipt := f.claim(reinserted)
	var value string
	require.NoError(t, f.store.db.QueryRowContext(f.ctx, "SELECT value FROM metadata AS OF 'HEAD' WHERE `key` = ?", reinsertedID).Scan(&value))
	f.exec("DELETE FROM metadata WHERE `key` = ?", reinsertedID)
	f.commit("test: delete receipt")
	f.upsertAssignee(reinserted, "seat-red")
	f.commit("test: raw upsert away")
	f.upsertAssignee(reinserted, slug)
	f.commit("test: raw upsert back")
	f.exec("INSERT INTO metadata (`key`, value) VALUES (?, ?)", reinsertedID, value)
	f.commit("test: re-insert receipt")
	f.requireReceiptRowAtHead(reinserted, reinsertedReceipt)
	f.requireAvailable(reinserted, reinsertedID, reinsertedReceipt, reinsertedHead, true)

	// A receipt whose committed value changed is not the receipt it was.
	const rewritten = "test-rewritten"
	f.create(rewritten, slug)
	rewrittenID, _, rewrittenReceipt := f.claim(rewritten)
	rewrittenReceipt.DeviceID = "device-2"
	forged, err := json.Marshal(rewrittenReceipt)
	require.NoError(t, err)
	f.exec("UPDATE metadata SET value = ? WHERE `key` = ?", string(forged), rewrittenID)
	f.commit("test: rewrite receipt")
	f.requireUnavailable(rewritten, rewrittenID, issueops.SeatReceiptHistoryReceiptInvalid)
}

// TestSeatReceiptHistoryPinsOneHead reads inside a transaction that began
// before a concurrent away commit: every fact comes from the earlier HEAD.
func TestSeatReceiptHistoryPinsOneHead(t *testing.T) {
	f := newSeatReceiptHistoryFixture(t)
	const id = "test-pinned"
	f.create(id, f.base.Assignee)
	receiptID, claimHead, _ := f.claim(id)

	tx, err := f.store.db.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	var one int
	require.NoError(t, tx.QueryRowContext(f.ctx, "SELECT 1").Scan(&one))
	require.NoError(t, f.store.UpdateIssue(f.ctx, id, map[string]interface{}{"assignee": "seat-red"}, "operator"))
	require.NotEqual(t, claimHead, f.head())

	pinned, err := issueops.ReadSeatReceiptHistoryInTx(f.ctx, tx, f.base.TrackerNamespace, id, receiptID)
	require.NoError(t, err)
	require.Equal(t, claimHead, pinned.Head)
	require.Equal(t, f.base.Assignee, pinned.Issue.Assignee)
	require.True(t, pinned.ReceiptCommitIsAncestor)
	require.NotNil(t, pinned.IssueChangedSinceReceipt)
	require.False(t, *pinned.IssueChangedSinceReceipt)
	require.NoError(t, tx.Rollback())

	current, err := f.read(id, receiptID)
	require.NoError(t, err)
	require.Equal(t, f.head(), current.Head)
	require.Equal(t, "seat-red", current.Issue.Assignee)
	require.True(t, *current.IssueChangedSinceReceipt)
}

// TestSeatReceiptHistoryOffHead covers acceptance case 6: a receipt that HEAD
// does not hold is never an ancestor, even with a matching assignee and lineage.
func TestSeatReceiptHistoryOffHead(t *testing.T) {
	f := newSeatReceiptHistoryFixture(t)
	slug := f.base.Assignee
	const held = "test-off-head"
	f.create(held, slug)
	beforeClaim := f.head()
	receiptID, claimHead, receipt := f.claim(held)

	// Keep the claim on another branch and move main back before it.
	f.exec("CALL DOLT_BRANCH('claimed')")
	f.exec("CALL DOLT_RESET('--hard', ?)", beforeClaim)
	require.Equal(t, beforeClaim, f.head())
	f.requireReceiptRowAtHead(held, receipt)
	got, err := f.read(held, receiptID)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatReceiptHistory{
		TrackerNamespace: f.base.TrackerNamespace, Branch: "main", Head: beforeClaim,
		Issue: issueops.SeatReceiptHistoryIssue{Status: string(types.StatusOpen), Assignee: slug, HolderLineage: receipt.HolderLineage},
		Receipt: issueops.SeatReceiptHistoryReceipt{
			ID:          receiptID,
			Disposition: issueops.SeatOperationAcquired, AssigneeSlug: slug, HolderLineage: receipt.HolderLineage,
			FoundIn: issueops.SeatReceiptOnBranch, FoundOnBranch: "claimed",
		},
	}, got)

	// With the same named branch selected explicitly, its claim is in HEAD.
	conn, err := f.store.db.Conn(f.ctx)
	require.NoError(t, err)
	defer conn.Close()
	branchDB := f.base.TrackerNamespace + "/claimed"
	_, err = conn.ExecContext(f.ctx, "USE `"+branchDB+"`")
	require.NoError(t, err)
	tx, err := conn.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	got, err = issueops.ReadSeatReceiptHistoryInTx(f.ctx, tx, branchDB, held, receiptID)
	require.NoError(t, err)
	require.Equal(t, f.base.TrackerNamespace, got.TrackerNamespace)
	require.Equal(t, "claimed", got.Branch)
	require.Equal(t, claimHead, got.Head)
	require.True(t, got.ReceiptCommitIsAncestor)
	require.Equal(t, &claimHead, got.Receipt.IntroducingCommit)
	require.NotNil(t, got.IssueChangedSinceReceipt)
	require.False(t, *got.IssueChangedSinceReceipt)
	require.NoError(t, tx.Rollback())

	// A receipt only in the working set is not committed history either.
	staged := f.intent(held)
	staged.RequestID = "request-working-set"
	value, err := json.Marshal(issueops.SeatOperationReceipt{
		SeatOperationIntent: staged, Disposition: issueops.SeatOperationAcquired, HolderLineage: receipt.HolderLineage,
	})
	require.NoError(t, err)
	stagedID := seatReceiptHistoryTestID(t, staged)
	f.exec("INSERT INTO metadata (`key`, value) VALUES (?, ?)", stagedID, string(value))
	got, err = f.read(held, stagedID)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatReceiptInWorkingSet, got.Receipt.FoundIn)
	require.Empty(t, got.Receipt.FoundOnBranch)
	require.Nil(t, got.Receipt.IntroducingCommit)
	require.False(t, got.ReceiptCommitIsAncestor)
	require.Nil(t, got.IssueChangedSinceReceipt)
	f.exec("CALL DOLT_RESET('--hard')")

	// A checkout of the other branch's metadata exposes the receipt in the
	// working tree, but does not place its introducing commit in main's log.
	f.exec("CALL DOLT_CHECKOUT('claimed', 'metadata')")
	got, err = f.read(held, receiptID)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatReceiptInWorkingSet, got.Receipt.FoundIn)
	require.False(t, got.ReceiptCommitIsAncestor)
	require.Nil(t, got.Receipt.IntroducingCommit)
	require.Nil(t, got.IssueChangedSinceReceipt)
	require.Equal(t, beforeClaim, got.Head)
	f.exec("CALL DOLT_RESET('--hard')")
}

func TestSeatReceiptHistoryRemovedReceipt(t *testing.T) {
	f := newSeatReceiptHistoryFixture(t)
	const held = "test-removed-receipt"
	f.create(held, f.base.Assignee)
	beforeClaim := f.head()
	receiptID, claimHead, _ := f.claim(held)

	// The receipt remains in an older revision of main, but disappears
	// from HEAD after an older metadata revision is checked out.
	f.exec("CALL DOLT_CHECKOUT(?, 'metadata')", beforeClaim)
	f.commit("test: restore metadata from before the claim")
	f.requireUnavailable(held, receiptID, issueops.SeatReceiptHistoryReceiptMissing)
	f.exec("CALL DOLT_CHECKOUT(?, 'metadata')", claimHead)
	f.requireUnavailable(held, receiptID, issueops.SeatReceiptHistoryReceiptMissing)
}

// TestSeatReceiptHistoryUnavailable covers acceptance case 8 and the other
// refusals: none reports a fact.
func TestSeatReceiptHistoryUnavailable(t *testing.T) {
	f := newSeatReceiptHistoryFixture(t)
	slug := f.base.Assignee
	const held, other = "test-held", "test-other"
	f.create(held, slug)
	f.create(other, "seat-red")
	heldID, _, heldReceipt := f.claim(held)

	f.requireUnavailable(held, "_seat_operation_receipt_v1:"+strings.Repeat("0", 64), issueops.SeatReceiptHistoryReceiptMissing)
	f.requireUnavailable(other, heldID, issueops.SeatReceiptHistoryReceiptInvalid)

	// The claim of an item another slug holds settles non_acquired.
	refusedID, _, _ := f.apply(f.intent(other), issueops.SeatOperationNonAcquired)
	f.requireUnavailable(other, refusedID, issueops.SeatReceiptHistoryReceiptNotAcquired)

	closeIntent := f.intent(held)
	closeIntent.RequestID, closeIntent.Operation = "request-close", issueops.SeatOperationClose
	closeIntent.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditPassed}
	closeID := f.plant(issueops.SeatOperationReceipt{SeatOperationIntent: closeIntent, Disposition: issueops.SeatOperationClosed})
	f.requireUnavailable(held, closeID, issueops.SeatReceiptHistoryReceiptNotAcquired)

	legacy := f.intent(held)
	legacy.RequestID = "request-legacy"
	legacyID := f.plant(issueops.SeatOperationReceipt{SeatOperationIntent: legacy, Disposition: issueops.SeatOperationAcquired})
	f.requireUnavailable(held, legacyID, issueops.SeatReceiptHistoryReceiptLineageMissing)

	ghost := f.intent("test-ghost")
	ghostID := f.plant(issueops.SeatOperationReceipt{SeatOperationIntent: ghost, Disposition: issueops.SeatOperationAcquired, HolderLineage: heldReceipt.HolderLineage})
	f.requireUnavailable("test-ghost", ghostID, issueops.SeatReceiptHistoryIssueMissing)

	// A raw upsert can clear the issue's lineage.
	f.exec("INSERT INTO issues (id, title, description, design, acceptance_criteria, notes) VALUES (?, '', '', '', '', '')"+
		" ON DUPLICATE KEY UPDATE holder_lineage = NULL", held)
	f.commit("test: clear holder lineage")
	f.requireUnavailable(held, heldID, issueops.SeatReceiptHistoryIssueLineageMissing)

	// The pin requires the expected namespace.
	tx := beginSeatFenceTestTx(t, f.ctx, f.store)
	_, err := issueops.ReadSeatReceiptHistoryInTx(f.ctx, tx, f.base.TrackerNamespace+"_other", held, heldID)
	var unavailable *issueops.SeatReceiptHistoryError
	require.ErrorAs(t, err, &unavailable)
	require.Equal(t, issueops.SeatReceiptHistoryHeadNotPinned, unavailable.Reason)
	require.NoError(t, tx.Rollback())

	// Even a valid commit hash cannot stand in for a served branch.
	conn, err := f.store.db.Conn(f.ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(f.ctx, "USE `"+f.base.TrackerNamespace+"/"+f.head()+"`")
	require.NoError(t, err)
	detached, err := conn.BeginTx(f.ctx, nil)
	require.NoError(t, err)
	defer detached.Rollback()
	got, err := issueops.ReadSeatReceiptHistoryInTx(f.ctx, detached, f.base.TrackerNamespace, held, heldID)
	require.ErrorAs(t, err, &unavailable)
	require.Equal(t, issueops.SeatReceiptHistoryHeadNotPinned, unavailable.Reason)
	require.Equal(t, issueops.SeatReceiptHistory{}, got)
	require.NoError(t, detached.Rollback())

	// Malformed coordinates are refused before any read.
	for _, coords := range [][2]string{
		{held, heldID[:len(heldID)-1] + "G"},
		{held, strings.ToUpper(heldID)},
		{held, strings.TrimPrefix(heldID, "_seat_operation_receipt_v1:")},
		{"", heldID},
		{"bad id", heldID},
	} {
		_, err := f.read(coords[0], coords[1])
		require.ErrorIs(t, err, issueops.ErrSeatOperationInvalid, "coordinates %q", coords)
		require.False(t, errors.As(err, &unavailable), "coordinates %q", coords)
	}

	f.exec("RENAME TABLE metadata TO broken_metadata")
	f.commit("test: make receipt query fail")
	f.requireUnavailable(held, heldID, issueops.SeatReceiptHistoryQueryFailed)
}
