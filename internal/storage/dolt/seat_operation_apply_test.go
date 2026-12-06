package dolt

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
)

var seatApplyTestEffectTables = []string{"issues", "events", "metadata"}

// seatApplyTestIntent creates the work item and provisions the seat fence at
// epoch 1. A close carries digests of the empty acceptance and label set.
func seatApplyTestIntent(t *testing.T, ctx context.Context, store *DoltStore, op issueops.SeatOperation, requestID, holder string, status types.Status) (issueops.SeatOperationIntent, issueops.SeatCloseConditions) {
	t.Helper()
	intent := seatOperationTestIntent(t, ctx, store)
	intent.Operation, intent.RequestID = op, requestID
	intent.SeatID += "-" + requestID
	intent.WorkItemID = "test-" + requestID
	var conditions issueops.SeatCloseConditions
	if op == issueops.SeatOperationClose {
		intent.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditPassed}
		empty := fmt.Sprintf("sha256:%x", sha256.Sum256(nil))
		conditions = issueops.SeatCloseConditions{
			CloseReason:              "Verified the assigned work end to end.",
			ExpectedAcceptanceDigest: empty,
			ExpectedRepoLabelsDigest: empty,
		}
	}
	item := &types.Issue{ID: intent.WorkItemID, Title: requestID, Status: status, IssueType: types.TypeTask, Assignee: holder}
	if err := store.CreateIssue(ctx, item, "operator"); err != nil {
		t.Fatalf("create %s: %v", intent.WorkItemID, err)
	}
	tx := beginSeatFenceTestTx(t, ctx, store)
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, intent.SeatID, 0, 1, "provision"); err != nil || !advanced {
		t.Fatalf("provision: advanced=%t, err=%v", advanced, err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish provisioning: %v", err)
	}
	return intent, conditions
}

func applySeatTestOperation(t *testing.T, ctx context.Context, tx *sql.Tx, intent issueops.SeatOperationIntent, conditions issueops.SeatCloseConditions,
	disposition issueops.SeatOperationDisposition, reason issueops.SeatOperationRefusalReason, tables []string) {
	t.Helper()
	got, err := issueops.ApplySeatOperationInTx(ctx, tx, intent, conditions, nil)
	if err != nil {
		t.Fatalf("apply %s: %v", intent.RequestID, err)
	}
	want := issueops.SeatOperationReceipt{SeatOperationIntent: intent, Disposition: disposition, Reason: reason}
	if disposition == issueops.SeatOperationAcquired {
		// The receipt records the lineage this transaction sees after the claim.
		want.HolderLineage = holderLineageTestRead(t, ctx, tx, "", intent.WorkItemID)
	}
	if got.ReadResult.Status != issueops.SeatOperationSettled || got.ReadResult.Receipt == nil || *got.ReadResult.Receipt != want ||
		got.ReadResult.ObservedEpoch != 0 || got.ReadResult.MoveID != "" || !slices.Equal(got.PublicationTables, tables) {
		t.Fatalf("apply %s: got %+v (receipt %+v), want staged %+v with tables %q", intent.RequestID, got, got.ReadResult.Receipt, want, tables)
	}
}

func stageSeatApplyTestTables(t *testing.T, ctx context.Context, tx *sql.Tx, tables []string) {
	t.Helper()
	for _, table := range tables {
		if _, err := tx.ExecContext(ctx, "CALL DOLT_ADD(?)", table); err != nil {
			t.Fatalf("stage %s: %v", table, err)
		}
	}
}

// seatApplyTestFootprint counts anything a seat publication would carry.
func seatApplyTestFootprint(t *testing.T, ctx context.Context, q issueops.SQLQuerier) int {
	t.Helper()
	var n int
	if err := q.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM dolt_status WHERE staged OR table_name IN ('issues', 'events', 'metadata')").Scan(&n); err != nil {
		t.Fatalf("read publication footprint: %v", err)
	}
	return n
}

// assertSeatApplyTestNoWrite applies a settled or fenced intent and requires
// the committed readback with no publication and an untouched working set.
func assertSeatApplyTestNoWrite(t *testing.T, ctx context.Context, store *DoltStore, intent issueops.SeatOperationIntent, conditions issueops.SeatCloseConditions, want issueops.SeatOperationReadResult) {
	t.Helper()
	tx := beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	got, err := issueops.ApplySeatOperationInTx(ctx, tx, intent, conditions, nil)
	if err != nil {
		t.Fatalf("re-apply %s: %v", intent.RequestID, err)
	}
	if len(got.PublicationTables) != 0 || (got.ReadResult.Receipt == nil) != (want.Receipt == nil) ||
		(want.Receipt != nil && *got.ReadResult.Receipt != *want.Receipt) {
		t.Fatalf("re-apply %s: got %+v (receipt %+v), want readback %+v", intent.RequestID, got, got.ReadResult.Receipt, want)
	}
	got.ReadResult.Receipt, want.Receipt = nil, nil
	if got.ReadResult != want {
		t.Fatalf("re-apply %s: got %+v, want %+v", intent.RequestID, got.ReadResult, want)
	}
	if n := seatApplyTestFootprint(t, ctx, tx); n != 0 {
		t.Fatalf("re-apply %s wrote %d publication changes", intent.RequestID, n)
	}
}

func seatApplyTestIssue(t *testing.T, ctx context.Context, q issueops.SQLQuerier, rev, id string) (types.Status, string) {
	t.Helper()
	from := "issues"
	if rev != "" {
		from += " AS OF '" + rev + "'"
	}
	var status types.Status
	var assignee sql.NullString
	if err := q.QueryRowContext(ctx, "SELECT status, assignee FROM "+from+" WHERE id = ?", id).Scan(&status, &assignee); err != nil {
		t.Fatalf("read %s at %q: %v", id, rev, err)
	}
	return status, assignee.String
}

func TestApplySeatOperationLosesToMove(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()

	for _, tc := range []struct {
		op          issueops.SeatOperation
		status      types.Status
		disposition issueops.SeatOperationDisposition
	}{
		{issueops.SeatOperationClaim, types.StatusOpen, issueops.SeatOperationAcquired},
		{issueops.SeatOperationClose, types.StatusInProgress, issueops.SeatOperationClosed},
	} {
		t.Run(string(tc.op), func(t *testing.T) {
			ctx, cancel := testContext(t)
			defer cancel()
			intent, conditions := seatApplyTestIntent(t, ctx, store, tc.op, "apply-move-"+string(tc.op), "seat-blue", tc.status)
			if n := seatApplyTestFootprint(t, ctx, store.db); n != 0 {
				t.Fatalf("baseline has %d publication changes", n)
			}

			// The seat applies and stages its whole publication, then pauses.
			seat := beginSeatFenceTestTx(t, ctx, store)
			applySeatTestOperation(t, ctx, seat, intent, conditions, tc.disposition, "", seatApplyTestEffectTables)
			if status, _ := seatApplyTestIssue(t, ctx, seat, "", intent.WorkItemID); status == tc.status {
				t.Fatalf("seat transaction did not stage its %s", tc.op)
			}
			stageSeatApplyTestTables(t, ctx, seat, seatApplyTestEffectTables)

			// The move stages its fence advance and publishes first.
			move := beginSeatFenceTestTx(t, ctx, store)
			if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, move, intent.SeatID, 1, 2, "move-to-b"); err != nil || !advanced {
				t.Fatalf("move to B: advanced=%t, err=%v", advanced, err)
			}
			stageSeatFenceTestMetadata(t, ctx, move)
			if err := commitSeatFenceTestTx(ctx, move); err != nil {
				t.Fatalf("publish B's move: %v", err)
			}
			moveHead := seatFenceTestHead(t, ctx, store)

			if err := commitSeatFenceTestTx(ctx, seat); !isSerializationError(err) {
				t.Fatalf("publish seat after move: got %v, want serialization conflict", err)
			}
			_ = seat.Rollback()
			if head := seatFenceTestHead(t, ctx, store); head != moveHead {
				t.Fatalf("seat advanced HEAD: %s, want the move %s", head, moveHead)
			}
			for _, rev := range []string{"", moveHead} {
				if status, assignee := seatApplyTestIssue(t, ctx, store.db, rev, intent.WorkItemID); status != tc.status || assignee != intent.Assignee {
					t.Fatalf("seat changed the target at %q: status=%s assignee=%q", rev, status, assignee)
				}
			}

			read := beginSeatFenceTestTx(t, ctx, store)
			fenced := issueops.SeatOperationReadResult{Status: issueops.SeatOperationFencedNotApplied, ObservedEpoch: 2, MoveID: "move-to-b"}
			assertSeatOperationTestRead(t, ctx, read, intent, fenced, nil)
			_ = read.Rollback()
			// A retry after the move reads back the fence and writes nothing.
			assertSeatApplyTestNoWrite(t, ctx, store, intent, conditions, fenced)
		})
	}
}

func TestApplySeatOperationExactReplayAndWrongAssignee(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()

	publish := func(t *testing.T, apply func(*sql.Tx), tables []string) {
		t.Helper()
		tx := beginSeatFenceTestTx(t, ctx, store)
		apply(tx)
		stageSeatApplyTestTables(t, ctx, tx, tables)
		if err := commitSeatFenceTestTx(ctx, tx); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	t.Run("exact replay", func(t *testing.T) {
		intent, _ := seatApplyTestIntent(t, ctx, store, issueops.SeatOperationClaim, "apply-replay", "seat-blue", types.StatusOpen)
		publish(t, func(tx *sql.Tx) {
			applySeatTestOperation(t, ctx, tx, intent, issueops.SeatCloseConditions{}, issueops.SeatOperationAcquired, "", seatApplyTestEffectTables)
		}, seatApplyTestEffectTables)
		head := seatFenceTestHead(t, ctx, store)
		settled := issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled,
			Receipt: &issueops.SeatOperationReceipt{SeatOperationIntent: intent, Disposition: issueops.SeatOperationAcquired,
				HolderLineage: holderLineageTestRead(t, ctx, store.db, head, intent.WorkItemID)}}
		assertSeatApplyTestNoWrite(t, ctx, store, intent, issueops.SeatCloseConditions{}, settled)
		if got := seatFenceTestHead(t, ctx, store); got != head {
			t.Fatalf("replay advanced HEAD: %s, want %s", got, head)
		}
		if status, assignee := seatApplyTestIssue(t, ctx, store.db, head, intent.WorkItemID); status != types.StatusInProgress || assignee != intent.Assignee {
			t.Fatalf("claim at HEAD: status=%s assignee=%q", status, assignee)
		}

		other := intent
		other.BodySHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("other body")))
		otherSlug := intent
		otherSlug.Assignee = "seat-red"
		for _, conflict := range []issueops.SeatOperationIntent{other, otherSlug} {
			tx := beginSeatFenceTestTx(t, ctx, store)
			if _, err := issueops.ApplySeatOperationInTx(ctx, tx, conflict, issueops.SeatCloseConditions{}, nil); !errors.Is(err, issueops.ErrSeatOperationConflict) {
				_ = tx.Rollback()
				t.Fatalf("apply another intent under the same request: got %v, want conflict", err)
			}
			if n := seatApplyTestFootprint(t, ctx, tx); n != 0 {
				_ = tx.Rollback()
				t.Fatalf("conflicting apply wrote %d publication changes", n)
			}
			_ = tx.Rollback()
		}
	})

	for _, tc := range []struct {
		op          issueops.SeatOperation
		status      types.Status
		disposition issueops.SeatOperationDisposition
		reason      issueops.SeatOperationRefusalReason
	}{
		{issueops.SeatOperationClaim, types.StatusOpen, issueops.SeatOperationNonAcquired, issueops.SeatOperationAlreadyClaimed},
		{issueops.SeatOperationClose, types.StatusInProgress, issueops.SeatOperationRefused, issueops.SeatOperationCustodyMismatch},
	} {
		t.Run("wrong assignee "+string(tc.op), func(t *testing.T) {
			intent, conditions := seatApplyTestIntent(t, ctx, store, tc.op, "apply-red-"+string(tc.op), "seat-red", tc.status)
			publish(t, func(tx *sql.Tx) {
				applySeatTestOperation(t, ctx, tx, intent, conditions, tc.disposition, tc.reason, []string{"metadata"})
				if status, assignee := seatApplyTestIssue(t, ctx, tx, "", intent.WorkItemID); status != tc.status || assignee != "seat-red" {
					t.Fatalf("refusal changed the target: status=%s assignee=%q", status, assignee)
				}
			}, []string{"metadata"})
			head := seatFenceTestHead(t, ctx, store)
			if status, assignee := seatApplyTestIssue(t, ctx, store.db, head, intent.WorkItemID); status != tc.status || assignee != "seat-red" {
				t.Fatalf("refusal published a target change: status=%s assignee=%q", status, assignee)
			}
			settled := issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled,
				Receipt: &issueops.SeatOperationReceipt{SeatOperationIntent: intent, Disposition: tc.disposition, Reason: tc.reason}}
			assertSeatApplyTestNoWrite(t, ctx, store, intent, conditions, settled)
		})
	}
}
