package dolt

import (
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/types"
	"github.com/stretchr/testify/require"
)

func TestSeatAdmissionCommittedClaim(t *testing.T) {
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
	const otherItemID = "test-other-item"
	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: otherItemID, Title: "Unrelated test issue", Assignee: "seat-red",
		Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))

	unknown, err := store.ReadSeatAdmission(ctx, intent)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatOperationReadResult{Status: issueops.SeatOperationUnknown}, unknown)

	before := seatFenceTestHead(t, ctx, store)
	settled, err := store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	claimHead := seatFenceTestHead(t, ctx, store)
	require.Equal(t, issueops.SeatOperationReadResult{
		Status: issueops.SeatOperationSettled,
		Receipt: &issueops.SeatOperationReceipt{
			SeatOperationIntent: intent,
			Disposition:         issueops.SeatOperationAcquired,
			HolderLineage:       holderLineageTestRead(t, ctx, store.db, claimHead, intent.WorkItemID),
		},
	}, settled)
	require.NotEqual(t, before, claimHead)
	var status types.Status
	require.NoError(t, store.db.QueryRowContext(ctx,
		"SELECT status FROM issues AS OF 'HEAD' WHERE id = ?", intent.WorkItemID).Scan(&status))
	require.Equal(t, types.StatusInProgress, status)

	committed, err := store.ReadSeatAdmission(ctx, intent)
	require.NoError(t, err)
	require.Equal(t, settled, committed)
	replay, err := store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, settled, replay)
	require.Equal(t, claimHead, seatFenceTestHead(t, ctx, store))
	wrongSlug := intent
	wrongSlug.Assignee = "seat-red"
	_, err = store.ApplySeatAdmission(ctx, wrongSlug, issueops.SeatCloseConditions{}, nil)
	require.ErrorIs(t, err, issueops.ErrSeatOperationConflict)
	_, err = store.ReadSeatAdmission(ctx, wrongSlug)
	require.ErrorIs(t, err, issueops.ErrSeatOperationConflict)
	require.Equal(t, claimHead, seatFenceTestHead(t, ctx, store))

	_, err = store.AdvanceSeatFence(ctx, intent.SeatID, 1, 2, "move")
	require.NoError(t, err)
	moveHead := seatFenceTestHead(t, ctx, store)
	replay, err = store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, settled, replay) // Exact committed receipt wins over the newer fence.

	unseen := intent
	unseen.RequestID = "unseen"
	fenced, err := store.ApplySeatAdmission(ctx, unseen, issueops.SeatCloseConditions{}, nil)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatOperationReadResult{
		Status: issueops.SeatOperationFencedNotApplied, ObservedEpoch: 2, MoveID: "move",
	}, fenced)

	conflict := intent
	conflict.BodySHA256 = strings.Repeat("b", 64)
	_, err = store.ApplySeatAdmission(ctx, conflict, issueops.SeatCloseConditions{}, nil)
	require.ErrorIs(t, err, issueops.ErrSeatOperationConflict)
	_, err = store.ReadSeatAdmission(ctx, wrongSlug)
	require.ErrorIs(t, err, issueops.ErrSeatOperationConflict)
	_, err = store.ApplySeatAdmission(ctx, wrongSlug, issueops.SeatCloseConditions{}, nil)
	require.ErrorIs(t, err, issueops.ErrSeatOperationConflict)
	wrongNamespace := intent
	wrongNamespace.TrackerNamespace += "_other"
	_, err = store.ReadSeatAdmission(ctx, wrongNamespace)
	require.ErrorIs(t, err, issueops.ErrSeatOperationUnavailable)
	_, err = store.ApplySeatAdmission(ctx, wrongNamespace, issueops.SeatCloseConditions{}, nil)
	require.ErrorIs(t, err, issueops.ErrSeatOperationUnavailable)
	require.Equal(t, moveHead, seatFenceTestHead(t, ctx, store))
	claimedIssue, err := store.GetIssue(ctx, intent.WorkItemID)
	require.NoError(t, err)
	require.Equal(t, types.StatusInProgress, claimedIssue.Status)
	require.Equal(t, intent.Assignee, claimedIssue.Assignee)
	otherIssue, err := store.GetIssue(ctx, otherItemID)
	require.NoError(t, err)
	require.Equal(t, types.StatusOpen, otherIssue.Status)
	require.Equal(t, "seat-red", otherIssue.Assignee)
}

func TestSeatAdmissionFencePublication(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	const seatID = "registered-seat"
	_, err := store.ReadSeatFence(ctx, seatID)
	require.ErrorIs(t, err, issueops.ErrSeatFenceUnavailable)

	before := seatFenceTestHead(t, ctx, store)
	first, err := store.ProvisionSeatFence(ctx, seatID, 4, "initialize")
	require.NoError(t, err)
	require.Equal(t, issueops.SeatFence{SeatID: seatID, Epoch: 4, MoveID: "initialize"}, first)
	initHead := seatFenceTestHead(t, ctx, store)
	require.NotEqual(t, before, initHead)
	assertSeatFenceTestCommit(t, ctx, store, initHead, first)
	replay, err := store.ProvisionSeatFence(ctx, seatID, 4, "initialize")
	require.NoError(t, err)
	require.Equal(t, first, replay)
	require.Equal(t, initHead, seatFenceTestHead(t, ctx, store))

	moved, err := store.AdvanceSeatFence(ctx, seatID, 4, 5, "move")
	require.NoError(t, err)
	require.Equal(t, issueops.SeatFence{SeatID: seatID, Epoch: 5, MoveID: "move"}, moved)
	moveHead := seatFenceTestHead(t, ctx, store)
	require.NotEqual(t, initHead, moveHead)
	assertSeatFenceTestCommit(t, ctx, store, moveHead, moved)
	replay, err = store.AdvanceSeatFence(ctx, seatID, 4, 5, "move")
	require.NoError(t, err)
	require.Equal(t, moved, replay)
	_, err = store.ProvisionSeatFence(ctx, seatID, 5, "move")
	require.ErrorIs(t, err, issueops.ErrSeatFenceUnavailable) // Same ID and target, wrong kind.
	_, err = store.ProvisionSeatFence(ctx, seatID, 4, "initialize")
	require.ErrorIs(t, err, issueops.ErrSeatFenceEpochMismatch)
	require.Equal(t, moveHead, seatFenceTestHead(t, ctx, store))

	caughtUp, err := store.ProvisionSeatFence(ctx, seatID, 10, "catch-up")
	require.NoError(t, err)
	require.Equal(t, issueops.SeatFence{SeatID: seatID, Epoch: 10, MoveID: "catch-up"}, caughtUp)
	provisionHead := seatFenceTestHead(t, ctx, store)
	require.NotEqual(t, moveHead, provisionHead)
	assertSeatFenceTestCommit(t, ctx, store, provisionHead, caughtUp)
	replay, err = store.ProvisionSeatFence(ctx, seatID, 10, "catch-up")
	require.NoError(t, err)
	require.Equal(t, caughtUp, replay)

	// A working-only fence change is never authority for a read or transition.
	tx := beginSeatFenceTestTx(t, ctx, store)
	require.NoError(t, issueops.TouchSeatFenceInTx(ctx, tx, seatID, 10))
	require.NoError(t, tx.Commit())
	committed, err := store.ReadSeatFence(ctx, seatID)
	require.NoError(t, err)
	require.Equal(t, caughtUp, committed)
	_, err = store.ProvisionSeatFence(ctx, seatID, 11, "blocked-provision")
	var dirty *issueops.DirtySeatPublicationError
	require.ErrorAs(t, err, &dirty)
	require.Equal(t, "metadata", dirty.Table)
	_, err = store.AdvanceSeatFence(ctx, seatID, 10, 11, "blocked-move")
	require.ErrorAs(t, err, &dirty)
	require.Equal(t, provisionHead, seatFenceTestHead(t, ctx, store))
}

func TestSeatAdmissionMigrationLockPreventsPublication(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	intent := seatOperationTestIntent(t, ctx, store)
	fence, err := store.ProvisionSeatFence(ctx, intent.SeatID, intent.Epoch, "initialize")
	require.NoError(t, err)
	require.NoError(t, store.CreateIssue(ctx, &types.Issue{
		ID: intent.WorkItemID, Title: "Assigned test issue", Assignee: intent.Assignee,
		Status: types.StatusOpen, IssueType: types.TypeTask,
	}, "operator"))
	before := seatFenceTestHead(t, ctx, store)

	holder, err := store.db.Conn(ctx)
	require.NoError(t, err)
	defer holder.Close()
	lockName := schema.MigrationLockName(intent.TrackerNamespace)
	require.NoError(t, schema.AcquireMigrationLock(ctx, holder, lockName))
	defer func() { require.NoError(t, schema.ReleaseMigrationLock(holder, lockName)) }()

	// Hold the lock through each server-side timeout, with no sleep or race.
	admission, err := store.ApplySeatAdmission(ctx, intent, issueops.SeatCloseConditions{}, nil)
	require.ErrorIs(t, err, schema.ErrMigrationLockUnavailable)
	require.Empty(t, admission)
	advanced, err := store.AdvanceSeatFence(ctx, intent.SeatID, 1, 2, "blocked-move")
	require.ErrorIs(t, err, schema.ErrMigrationLockUnavailable)
	require.Empty(t, advanced)
	provisioned, err := store.ProvisionSeatFence(ctx, intent.SeatID, 3, "blocked-provision")
	require.ErrorIs(t, err, schema.ErrMigrationLockUnavailable)
	require.Empty(t, provisioned)

	require.Equal(t, before, seatFenceTestHead(t, ctx, store))
	readFence, err := store.ReadSeatFence(ctx, intent.SeatID)
	require.NoError(t, err)
	require.Equal(t, fence, readFence)
	readAdmission, err := store.ReadSeatAdmission(ctx, intent)
	require.NoError(t, err)
	require.Equal(t, issueops.SeatOperationReadResult{Status: issueops.SeatOperationUnknown}, readAdmission)
	issue, err := store.GetIssue(ctx, intent.WorkItemID)
	require.NoError(t, err)
	require.Equal(t, types.StatusOpen, issue.Status)
}
