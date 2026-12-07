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
)

// seatOperationTestLineage stands in for an issue's holder lineage where a
// test writes an acquired receipt directly.
const seatOperationTestLineage = "5f0c2b1e-7d4a-4c3b-9e8f-0a1b2c3d4e5f"

func seatOperationTestIntent(t *testing.T, ctx context.Context, store *DoltStore) issueops.SeatOperationIntent {
	t.Helper()
	var namespace string
	if err := store.db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&namespace); err != nil {
		t.Fatalf("read test namespace: %v", err)
	}
	return issueops.SeatOperationIntent{
		ProjectKey: "atlas", SeatID: "registered-seat-1", RequestID: "request-1",
		TrackerNamespace: namespace, DeviceID: "device-1", Epoch: 1,
		RuntimeBindingID: "binding-1", SessionID: "session-1", Generation: 7,
		Operation: issueops.SeatOperationClaim, WorkItemID: "test-1",
		BodySHA256: strings.Repeat("a", 64), Assignee: "seat-blue",
	}
}

func assertSeatOperationTestRead(t *testing.T, ctx context.Context, tx *sql.Tx, intent issueops.SeatOperationIntent, want issueops.SeatOperationReadResult, wantErr error) {
	t.Helper()
	got, err := issueops.ReadSeatOperationInTx(ctx, tx, intent)
	if !errors.Is(err, wantErr) {
		t.Fatalf("read %s: got error %v, want %v", intent.RequestID, err, wantErr)
	}
	if (got.Receipt == nil) != (want.Receipt == nil) || (got.Receipt != nil && *got.Receipt != *want.Receipt) {
		t.Fatalf("read %s: got receipt %+v, want %+v", intent.RequestID, got.Receipt, want.Receipt)
	}
	got.Receipt, want.Receipt = nil, nil
	if got != want {
		t.Fatalf("read %s: got %+v, want %+v", intent.RequestID, got, want)
	}
}

func TestSeatOperationReceiptCommittedLifecycle(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	claim := seatOperationTestIntent(t, ctx, store)
	closeIntent := claim
	closeIntent.Operation, closeIntent.RequestID = issueops.SeatOperationClose, "close-1"
	closeIntent.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditSkipped, Rationale: "  exact signed rationale  "}
	claimReceipt := issueops.SeatOperationReceipt{SeatOperationIntent: claim, Disposition: issueops.SeatOperationAcquired, HolderLineage: seatOperationTestLineage}
	closeReceipt := issueops.SeatOperationReceipt{SeatOperationIntent: closeIntent, Disposition: issueops.SeatOperationRefused, Reason: issueops.SeatOperationCustodyMismatch}
	unknown := issueops.SeatOperationReadResult{Status: issueops.SeatOperationUnknown}
	claimSettled := issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled, Receipt: &claimReceipt}
	closeSettled := issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled, Receipt: &closeReceipt}

	tx := beginSeatFenceTestTx(t, ctx, store)
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, claim.SeatID, 0, 1, "provision"); err != nil || !advanced {
		t.Fatalf("provision: advanced=%t, err=%v", advanced, err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish provisioning: %v", err)
	}

	tx = beginSeatFenceTestTx(t, ctx, store)
	assertSeatOperationTestRead(t, ctx, tx, claim, unknown, nil)
	assertSeatOperationTestRead(t, ctx, tx, closeIntent, unknown, nil)
	if err := issueops.TouchSeatFenceInTx(ctx, tx, claim.SeatID, 1); err != nil {
		t.Fatalf("touch claim epoch: %v", err)
	}
	if err := issueops.RecordSeatOperationInTx(ctx, tx, claimReceipt); err != nil {
		t.Fatalf("record claim: %v", err)
	}
	assertSeatOperationTestRead(t, ctx, tx, claim, unknown, nil)
	stageSeatFenceTestMetadata(t, ctx, tx)
	// SQL commit leaves the edit staged but does not advance the Dolt branch.
	if err := tx.Commit(); err != nil {
		t.Fatalf("retain unpublished receipt: %v", err)
	}

	tx = beginSeatFenceTestTx(t, ctx, store)
	assertSeatOperationTestRead(t, ctx, tx, claim, unknown, nil)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish claim receipt: %v", err)
	}

	tx = beginSeatFenceTestTx(t, ctx, store)
	assertSeatOperationTestRead(t, ctx, tx, claim, claimSettled, nil)
	claimCoords, err := json.Marshal([3]string{claim.ProjectKey, claim.SeatID, claim.RequestID})
	if err != nil {
		t.Fatal(err)
	}
	var storedClaim string
	if err := tx.QueryRowContext(ctx, "SELECT value FROM metadata AS OF 'HEAD' WHERE `key` = ?",
		fmt.Sprintf("_seat_operation_receipt_v1:%x", sha256.Sum256(claimCoords))).Scan(&storedClaim); err != nil {
		t.Fatalf("read raw committed claim receipt: %v", err)
	}
	if !strings.Contains(storedClaim, `"assignee_slug":"seat-blue"`) || strings.Contains(storedClaim, `"assignee":`) || strings.Contains(storedClaim, `"delivery_audit"`) ||
		!strings.HasSuffix(storedClaim, `"disposition":"acquired","holder_lineage":"`+seatOperationTestLineage+`"}`) {
		t.Fatalf("unexpected raw claim receipt JSON: %s", storedClaim)
	}
	if err := issueops.TouchSeatFenceInTx(ctx, tx, closeIntent.SeatID, 1); err != nil {
		t.Fatalf("touch close epoch: %v", err)
	}
	if err := issueops.RecordSeatOperationInTx(ctx, tx, closeReceipt); err != nil {
		t.Fatalf("record close refusal: %v", err)
	}
	assertSeatOperationTestRead(t, ctx, tx, closeIntent, unknown, nil)
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish close receipt: %v", err)
	}

	tx = beginSeatFenceTestTx(t, ctx, store)
	assertSeatOperationTestRead(t, ctx, tx, closeIntent, closeSettled, nil)
	otherBody := claim
	otherBody.BodySHA256 = strings.Repeat("b", 64)
	assertSeatOperationTestRead(t, ctx, tx, otherBody, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationConflict)
	otherAudit := closeIntent
	otherAudit.DeliveryAudit.Rationale = strings.TrimSpace(otherAudit.DeliveryAudit.Rationale)
	assertSeatOperationTestRead(t, ctx, tx, otherAudit, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationConflict)
	otherAssignee := claim
	otherAssignee.Assignee = "seat-red"
	assertSeatOperationTestRead(t, ctx, tx, otherAssignee, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationConflict)
	otherNamespace := claim
	otherNamespace.TrackerNamespace = "other_tracker"
	assertSeatOperationTestRead(t, ctx, tx, otherNamespace, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
	replacement := issueops.SeatOperationReceipt{SeatOperationIntent: otherBody, Disposition: issueops.SeatOperationNonAcquired, Reason: issueops.SeatOperationAlreadyClaimed}
	if err := issueops.RecordSeatOperationInTx(ctx, tx, replacement); !errors.Is(err, issueops.ErrSeatOperationUnavailable) {
		t.Fatalf("rewrite existing receipt: got %v, want unavailable", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	missingClaim, missingClose := claim, closeIntent
	missingClaim.RequestID, missingClose.RequestID = "missing-claim", "missing-close"
	tx = beginSeatFenceTestTx(t, ctx, store)
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, claim.SeatID, 1, 2, "move-to-b"); err != nil || !advanced {
		t.Fatalf("advance: advanced=%t, err=%v", advanced, err)
	}
	assertSeatOperationTestRead(t, ctx, tx, missingClaim, unknown, nil)
	assertSeatOperationTestRead(t, ctx, tx, missingClose, unknown, nil)
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish move: %v", err)
	}

	tx = beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	fenced := issueops.SeatOperationReadResult{Status: issueops.SeatOperationFencedNotApplied, ObservedEpoch: 2, MoveID: "move-to-b"}
	assertSeatOperationTestRead(t, ctx, tx, missingClaim, fenced, nil)
	assertSeatOperationTestRead(t, ctx, tx, missingClose, fenced, nil)
	missingClaim.Epoch = 2
	assertSeatOperationTestRead(t, ctx, tx, missingClaim, unknown, nil)
	assertSeatOperationTestRead(t, ctx, tx, claim, claimSettled, nil)
	assertSeatOperationTestRead(t, ctx, tx, closeIntent, closeSettled, nil)
	assertSeatOperationTestRead(t, ctx, tx, otherBody, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationConflict)
	assertSeatOperationTestRead(t, ctx, tx, otherAssignee, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationConflict)
	otherNamespace.RequestID = "missing-claim"
	assertSeatOperationTestRead(t, ctx, tx, otherNamespace, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
}

func TestSeatOperationReceiptRejectsInvalidShape(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	intent := seatOperationTestIntent(t, ctx, store)
	intent.Operation = issueops.SeatOperationClose
	intent.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditPassed}
	valid := issueops.SeatOperationReceipt{SeatOperationIntent: intent, Disposition: issueops.SeatOperationClosed}

	tx := beginSeatFenceTestTx(t, ctx, store)
	for _, tc := range []struct {
		name   string
		change func(*issueops.SeatOperationReceipt)
	}{
		{"passed with rationale", func(r *issueops.SeatOperationReceipt) { r.DeliveryAudit.Rationale = "unexpected" }},
		{"skipped with blank rationale", func(r *issueops.SeatOperationReceipt) {
			r.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditSkipped, Rationale: "  "}
		}},
		{"skipped with oversized rationale", func(r *issueops.SeatOperationReceipt) {
			r.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditSkipped, Rationale: strings.Repeat("x", 1025)}
		}},
		{"close without audit", func(r *issueops.SeatOperationReceipt) { r.DeliveryAudit = issueops.SeatDeliveryAudit{} }},
		{"claim with audit", func(r *issueops.SeatOperationReceipt) {
			r.Operation, r.Disposition, r.HolderLineage = issueops.SeatOperationClaim, issueops.SeatOperationAcquired, seatOperationTestLineage
		}},
		{"claim disposition on close", func(r *issueops.SeatOperationReceipt) {
			r.Disposition, r.HolderLineage = issueops.SeatOperationAcquired, seatOperationTestLineage
		}},
		{"success with reason", func(r *issueops.SeatOperationReceipt) { r.Reason = issueops.SeatOperationCustodyMismatch }},
		{"refusal without reason", func(r *issueops.SeatOperationReceipt) { r.Disposition = issueops.SeatOperationRefused }},
		{"free-form refusal", func(r *issueops.SeatOperationReceipt) {
			r.Disposition, r.Reason = issueops.SeatOperationRefused, "free-form"
		}},
		{"empty assignee_slug", func(r *issueops.SeatOperationReceipt) { r.Assignee = "" }},
		{"padded assignee_slug", func(r *issueops.SeatOperationReceipt) { r.Assignee = " seat-blue " }},
		{"lineage on close", func(r *issueops.SeatOperationReceipt) { r.HolderLineage = seatOperationTestLineage }},
		{"acquired without lineage", func(r *issueops.SeatOperationReceipt) { seatOperationTestAcquired(r, "") }},
		{"malformed lineage", func(r *issueops.SeatOperationReceipt) { seatOperationTestAcquired(r, "not-a-holder-lineage") }},
		{"uppercase lineage", func(r *issueops.SeatOperationReceipt) {
			seatOperationTestAcquired(r, strings.ToUpper(seatOperationTestLineage))
		}},
		{"lineage on non-acquired claim", func(r *issueops.SeatOperationReceipt) {
			seatOperationTestAcquired(r, seatOperationTestLineage)
			r.Disposition, r.Reason = issueops.SeatOperationNonAcquired, issueops.SeatOperationAlreadyClaimed
		}},
		{"heal on close", func(r *issueops.SeatOperationReceipt) { r.HolderLineageHeal = issueops.SeatHolderLineageHealMissing }},
		{"heal without lineage", func(r *issueops.SeatOperationReceipt) {
			seatOperationTestAcquired(r, "")
			r.HolderLineageHeal = issueops.SeatHolderLineageHealMissing
		}},
		{"unknown heal", func(r *issueops.SeatOperationReceipt) {
			seatOperationTestAcquired(r, seatOperationTestLineage)
			r.HolderLineageHeal = "repaired"
		}},
		{"heal on non-acquired claim", func(r *issueops.SeatOperationReceipt) {
			seatOperationTestAcquired(r, "")
			r.Disposition, r.Reason = issueops.SeatOperationNonAcquired, issueops.SeatOperationAlreadyClaimed
			r.HolderLineageHeal = issueops.SeatHolderLineageHealInvalid
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := valid
			tc.change(&r)
			if err := issueops.RecordSeatOperationInTx(ctx, tx, r); !errors.Is(err, issueops.ErrSeatOperationInvalid) {
				t.Fatalf("record invalid receipt: got %v, want invalid", err)
			}
		})
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// A corrupt committed receipt must not fall through to a newer fence.
	coords, err := json.Marshal([3]string{intent.ProjectKey, intent.SeatID, intent.RequestID})
	if err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("_seat_operation_receipt_v1:%x", sha256.Sum256(coords))
	canonical, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := strings.Replace(string(canonical), `"result":"passed"`, `"result":"passed","rationale":""`, 1)
	if corrupt == string(canonical) {
		t.Fatalf("passed audit did not encode as expected: %s", canonical)
	}
	legacyIntent := intent
	legacyIntent.RequestID = "request-legacy-alias"
	legacyValid := issueops.SeatOperationReceipt{SeatOperationIntent: legacyIntent, Disposition: issueops.SeatOperationClosed}
	legacyCoords, err := json.Marshal([3]string{legacyIntent.ProjectKey, legacyIntent.SeatID, legacyIntent.RequestID})
	if err != nil {
		t.Fatal(err)
	}
	legacyKey := fmt.Sprintf("_seat_operation_receipt_v1:%x", sha256.Sum256(legacyCoords))
	legacyCanonical, err := json.Marshal(legacyValid)
	if err != nil {
		t.Fatal(err)
	}
	legacyAlias := strings.Replace(string(legacyCanonical), `"assignee_slug":`, `"assignee":`, 1)
	if legacyAlias == string(legacyCanonical) {
		t.Fatalf("receipt did not encode assignee_slug as expected: %s", legacyCanonical)
	}
	tx = beginSeatFenceTestTx(t, ctx, store)
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, intent.SeatID, 0, 1, "provision"); err != nil || !advanced {
		t.Fatalf("provision: advanced=%t, err=%v", advanced, err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish provisioning: %v", err)
	}
	tx = beginSeatFenceTestTx(t, ctx, store)
	if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, tx, intent.SeatID, 1, 2, "move"); err != nil || !advanced {
		t.Fatalf("advance: advanced=%t, err=%v", advanced, err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?), (?, ?)", key, corrupt, legacyKey, legacyAlias); err != nil {
		t.Fatalf("plant invalid metadata: %v", err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish invalid metadata: %v", err)
	}
	tx = beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	assertSeatOperationTestRead(t, ctx, tx, intent, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
	assertSeatOperationTestRead(t, ctx, tx, legacyIntent, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
}

func TestSeatOperationReceiptRejectsAmbiguousCommittedFence(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	intent := seatOperationTestIntent(t, ctx, store)
	key := fmt.Sprintf("_seat_fence_v1:%x", sha256.Sum256([]byte(intent.SeatID)))
	record := `{"seat_id":"registered-seat-1","epoch":1,"epoch":2,"move_id":"move","write_id":"550e8400-e29b-41d4-a716-446655440000"}`
	tx := beginSeatFenceTestTx(t, ctx, store)
	if _, err := tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", key, record); err != nil {
		t.Fatal(err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatal(err)
	}
	tx = beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	assertSeatOperationTestRead(t, ctx, tx, intent, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
}

func TestSeatOperationReceiptPausedMutationLosesToMove(t *testing.T) {
	store, cleanup := setupConcurrentTestStore(t)
	defer cleanup()

	for _, op := range []issueops.SeatOperation{issueops.SeatOperationClaim, issueops.SeatOperationClose} {
		t.Run(string(op), func(t *testing.T) {
			ctx, cancel := testContext(t)
			defer cancel()
			intent := seatOperationTestIntent(t, ctx, store)
			intent.Operation = op
			intent.SeatID += "-" + string(op)
			intent.WorkItemID = "test-paused-" + string(op)
			item := &types.Issue{
				ID: intent.WorkItemID, Title: "paused seat operation",
				Status: types.StatusOpen, IssueType: types.TypeTask, Assignee: intent.Assignee,
			}
			disposition := issueops.SeatOperationAcquired
			if op == issueops.SeatOperationClose {
				item.Status = types.StatusInProgress
				intent.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditPassed}
				disposition = issueops.SeatOperationClosed
			}
			if err := store.CreateIssue(ctx, item, intent.Assignee); err != nil {
				t.Fatalf("create test issue: %v", err)
			}
			provision := beginSeatFenceTestTx(t, ctx, store)
			if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, provision, intent.SeatID, 0, 1, "provision"); err != nil || !advanced {
				t.Fatalf("provision: advanced=%t, err=%v", advanced, err)
			}
			stageSeatFenceTestMetadata(t, ctx, provision)
			if err := commitSeatFenceTestTx(ctx, provision); err != nil {
				t.Fatalf("publish provisioning: %v", err)
			}

			a := beginSeatFenceTestTx(t, ctx, store)
			b := beginSeatFenceTestTx(t, ctx, store)
			if err := issueops.TouchSeatFenceInTx(ctx, a, intent.SeatID, intent.Epoch); err != nil {
				t.Fatalf("touch A: %v", err)
			}
			switch op {
			case issueops.SeatOperationClaim:
				if _, err := issueops.ClaimIssueInTx(ctx, a, intent.WorkItemID, intent.Assignee); err != nil {
					t.Fatalf("stage A's claim: %v", err)
				}
			case issueops.SeatOperationClose:
				if _, err := issueops.CloseIssueInTx(ctx, a, intent.WorkItemID, "paused ordinary close", intent.Assignee, intent.SessionID); err != nil {
					t.Fatalf("stage A's ordinary close: %v", err)
				}
			}
			receipt := issueops.SeatOperationReceipt{SeatOperationIntent: intent, Disposition: disposition}
			if disposition == issueops.SeatOperationAcquired {
				receipt.HolderLineage = seatOperationTestLineage
			}
			if err := issueops.RecordSeatOperationInTx(ctx, a, receipt); err != nil {
				t.Fatalf("stage A's receipt: %v", err)
			}
			if _, err := a.ExecContext(ctx, "CALL DOLT_ADD('issues', 'events', 'metadata')"); err != nil {
				t.Fatalf("stage A's tables: %v", err)
			}
			unknown := issueops.SeatOperationReadResult{Status: issueops.SeatOperationUnknown}
			assertSeatOperationTestRead(t, ctx, a, intent, unknown, nil)

			if advanced, err := issueops.AdvanceSeatFenceInTx(ctx, b, intent.SeatID, 1, 2, "move-to-b"); err != nil || !advanced {
				t.Fatalf("move to B: advanced=%t, err=%v", advanced, err)
			}
			stageSeatFenceTestMetadata(t, ctx, b)
			if err := commitSeatFenceTestTx(ctx, b); err != nil {
				t.Fatalf("publish B's move: %v", err)
			}
			moveHead := seatFenceTestHead(t, ctx, store)
			if err := commitSeatFenceTestTx(ctx, a); !isSerializationError(err) {
				t.Fatalf("publish A after B: got %v, want serialization conflict", err)
			}
			_ = a.Rollback()
			if head := seatFenceTestHead(t, ctx, store); head != moveHead {
				t.Fatalf("A advanced HEAD: %s, want B's move %s", head, moveHead)
			}
			read := beginSeatFenceTestTx(t, ctx, store)
			defer read.Rollback()
			fenced := issueops.SeatOperationReadResult{Status: issueops.SeatOperationFencedNotApplied, ObservedEpoch: 2, MoveID: "move-to-b"}
			assertSeatOperationTestRead(t, ctx, read, intent, fenced, nil)
			got, err := issueops.GetIssueInTx(ctx, read, intent.WorkItemID)
			if err != nil || got.Status != item.Status || got.Assignee != item.Assignee {
				t.Fatalf("A changed working issue: got %+v (%v), want status=%s assignee=%s", got, err, item.Status, item.Assignee)
			}
		})
	}
}

// seatOperationTestAcquired turns a close receipt into an acquired claim
// receipt with the given lineage.
func seatOperationTestAcquired(r *issueops.SeatOperationReceipt, lineage string) {
	r.Operation, r.DeliveryAudit = issueops.SeatOperationClaim, issueops.SeatDeliveryAudit{}
	r.Disposition, r.Reason, r.HolderLineage = issueops.SeatOperationAcquired, "", lineage
}

// TestSeatOperationReceiptDecodesLegacyAcquired reads an acquired receipt
// committed before receipts carried a holder lineage: it settles with an
// empty lineage. An explicitly empty or misplaced lineage is not our encoding.
func TestSeatOperationReceiptDecodesLegacyAcquired(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()
	ctx, cancel := testContext(t)
	defer cancel()
	legacy := seatOperationTestIntent(t, ctx, store)
	legacy.RequestID = "request-legacy"
	emptyLineage, closedLineage := legacy, legacy
	emptyLineage.RequestID, closedLineage.RequestID = "request-empty-lineage", "request-closed-lineage"
	closedLineage.Operation = issueops.SeatOperationClose
	closedLineage.DeliveryAudit = issueops.SeatDeliveryAudit{Result: issueops.SeatDeliveryAuditPassed}

	legacyReceipt := issueops.SeatOperationReceipt{SeatOperationIntent: legacy, Disposition: issueops.SeatOperationAcquired}
	encode := func(intent issueops.SeatOperationIntent, receipt issueops.SeatOperationReceipt) (string, string) {
		t.Helper()
		coords, err := json.Marshal([3]string{intent.ProjectKey, intent.SeatID, intent.RequestID})
		if err != nil {
			t.Fatal(err)
		}
		value, err := json.Marshal(receipt)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("_seat_operation_receipt_v1:%x", sha256.Sum256(coords)), string(value)
	}
	legacyKey, legacyValue := encode(legacy, legacyReceipt)
	if strings.Contains(legacyValue, "holder_lineage") {
		t.Fatalf("legacy receipt encoded a lineage: %s", legacyValue)
	}
	emptyKey, emptyValue := encode(emptyLineage, issueops.SeatOperationReceipt{SeatOperationIntent: emptyLineage, Disposition: issueops.SeatOperationAcquired})
	emptyValue = strings.TrimSuffix(emptyValue, "}") + `,"holder_lineage":""}`
	closedKey, closedValue := encode(closedLineage, issueops.SeatOperationReceipt{
		SeatOperationIntent: closedLineage, Disposition: issueops.SeatOperationClosed, HolderLineage: seatOperationTestLineage,
	})

	tx := beginSeatFenceTestTx(t, ctx, store)
	if _, err := tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?), (?, ?), (?, ?)",
		legacyKey, legacyValue, emptyKey, emptyValue, closedKey, closedValue); err != nil {
		t.Fatalf("plant committed receipts: %v", err)
	}
	stageSeatFenceTestMetadata(t, ctx, tx)
	if err := commitSeatFenceTestTx(ctx, tx); err != nil {
		t.Fatalf("publish receipts: %v", err)
	}

	tx = beginSeatFenceTestTx(t, ctx, store)
	defer tx.Rollback()
	assertSeatOperationTestRead(t, ctx, tx, legacy, issueops.SeatOperationReadResult{Status: issueops.SeatOperationSettled, Receipt: &legacyReceipt}, nil)
	assertSeatOperationTestRead(t, ctx, tx, emptyLineage, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
	assertSeatOperationTestRead(t, ctx, tx, closedLineage, issueops.SeatOperationReadResult{}, issueops.ErrSeatOperationUnavailable)
}
