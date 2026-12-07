package issueops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
)

// seatEffectTables is the whole footprint a seat claim or close may stage.
// It is checked clean before the first write. A refusal stages metadata only.
var seatEffectTables = []string{"issues", "events", "metadata"}

// SeatCloseConditions carries the compare-and-set inputs of a close apply.
// The signed request body, bound by the intent's body digest, holds them;
// the receipt binds the intent only. They must be zero for a claim.
type SeatCloseConditions struct {
	CloseReason              string `json:"close_reason"`
	ExpectedAcceptanceDigest string `json:"expected_acceptance_digest"`
	ExpectedRepoLabelsDigest string `json:"expected_repo_labels_digest"`
}

// SeatCloseView is a comparable snapshot, not proof of custody or settlement.
type SeatCloseView struct {
	ExpectedAcceptanceDigest string `json:"expected_acceptance_digest"`
	ExpectedRepoLabelsDigest string `json:"expected_repo_labels_digest"`
}

// ReadSeatCloseViewInTx reads the digests used by the close CAS for one exact
// issue. It does not check assignment: the mutation owns that check.
func ReadSeatCloseViewInTx(ctx context.Context, tx *sql.Tx, intent SeatOperationIntent) (SeatCloseView, error) {
	if intent.Operation != SeatOperationClose || !intent.valid() {
		return SeatCloseView{}, ErrSeatOperationInvalid
	}
	var namespace string
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&namespace); err != nil {
		return SeatCloseView{}, fmt.Errorf("%w: resolve tracker namespace: %w", ErrSeatOperationUnavailable, err)
	}
	if namespace != intent.TrackerNamespace {
		return SeatCloseView{}, fmt.Errorf("%w: tracker namespace did not match", ErrSeatOperationUnavailable)
	}
	issue, err := GetIssueInTx(ctx, tx, intent.WorkItemID)
	if err != nil {
		return SeatCloseView{}, fmt.Errorf("%w: read close view: %w", ErrSeatOperationUnavailable, err)
	}
	if issue.ID != intent.WorkItemID {
		return SeatCloseView{}, fmt.Errorf("%w: work item ID did not match exactly", ErrSeatOperationUnavailable)
	}
	_, view := closeSnapshotDigests(issue.AcceptanceCriteria, issue.Labels)
	return view, nil
}

// SeatOperationApplyResult is either a committed readback or a new staged
// publication. Empty PublicationTables means nothing was written and
// ReadResult is settled (an exact committed receipt) or fenced_not_applied (a
// strictly newer committed fence). Nonempty PublicationTables means ReadResult
// carries the staged receipt as settled; it is authority only after the caller
// stages exactly these tables and publishes them in one Dolt commit on the same
// transaction, then a committed read returns it.
type SeatOperationApplyResult struct {
	ReadResult        SeatOperationReadResult
	PublicationTables []string
}

// ApplySeatOperationInTx settles one exact seat claim or close. It first
// reconciles against the committed HEAD without writing. Otherwise it requires
// the exact committed fence for intent.Epoch and a clean publication footprint,
// then runs the assigned claim or assigned ordinary close for intent.Assignee,
// rotates the seat fence nonce and inserts the typed receipt, all in tx. An
// acquiring claim that finds the issue without a valid holder lineage heals it
// in tx and marks the receipt's HolderLineageHeal; if it cannot, it returns an
// error wrapping ErrHolderLineageUnhealable, not ErrSeatOperationUnavailable.
//
// The caller must hold the SQL migration lock for the selected database, roll
// back on any error, and publish only PublicationTables. checkGate is consulted
// only for a gate issue; an error wrapping ErrCloseClaimGateUnsatisfied refuses
// by policy, and any other error (or a nil checkGate) aborts.
func ApplySeatOperationInTx(ctx context.Context, tx *sql.Tx, intent SeatOperationIntent, conditions SeatCloseConditions, checkGate func(*types.Issue) error) (SeatOperationApplyResult, error) {
	if !intent.valid() {
		return SeatOperationApplyResult{}, ErrSeatOperationInvalid
	}
	closeIntent := storage.CloseClaimIntent{
		WorkItemID: intent.WorkItemID, ExpectedAssignee: intent.Assignee,
		ExpectedAcceptanceDigest: conditions.ExpectedAcceptanceDigest, ExpectedRepoLabelsDigest: conditions.ExpectedRepoLabelsDigest,
		// closed_by_session records an ID derived only from the receipt key.
		OperationID: "seat-close:" + strings.TrimPrefix(intent.receiptKey(), seatOperationReceiptPrefix),
		CloseReason: conditions.CloseReason,
	}
	switch intent.Operation {
	case SeatOperationClaim:
		if conditions != (SeatCloseConditions{}) {
			return SeatOperationApplyResult{}, fmt.Errorf("%w: a claim carries no close conditions", ErrSeatOperationInvalid)
		}
	case SeatOperationClose:
		if err := ValidateCloseAssignedIntent(closeIntent, storage.CloseAssignedExecute); err != nil {
			return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationInvalid, err)
		}
	}

	committed, err := ReadSeatOperationInTx(ctx, tx, intent)
	if err != nil {
		return SeatOperationApplyResult{}, err
	}
	if committed.Status != SeatOperationUnknown {
		return SeatOperationApplyResult{ReadResult: committed}, nil
	}

	// No committed receipt and no newer committed fence. The fence must now
	// be exactly the intent's epoch, identical in the working set and HEAD.
	fence, err := readCurrentSeatFenceInTx(ctx, tx, seatFenceKey(intent.SeatID), intent.SeatID)
	if err == sql.ErrNoRows {
		return SeatOperationApplyResult{}, fmt.Errorf("%w: %w: no row for seat %q", ErrSeatOperationUnavailable, ErrSeatFenceUnavailable, intent.SeatID)
	}
	if err != nil {
		return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
	}
	if fence.Epoch != intent.Epoch {
		return SeatOperationApplyResult{}, fmt.Errorf("%w: %w: seat %q has epoch %d, intent has %d",
			ErrSeatOperationUnavailable, ErrSeatFenceEpochMismatch, intent.SeatID, fence.Epoch, intent.Epoch)
	}
	if err := RequireCleanSeatPublicationInTx(ctx, tx, seatEffectTables...); err != nil {
		return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
	}

	// A claim heals a missing or invalid lineage, so classify the lineage
	// before its own update can replace it.
	var lineageBefore sql.NullString
	if intent.Operation == SeatOperationClaim {
		if lineageBefore, err = readRawHolderLineageInTx(ctx, tx, intent.WorkItemID); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return SeatOperationApplyResult{}, fmt.Errorf("%w: read holder lineage of %s: %w", ErrSeatOperationUnavailable, intent.WorkItemID, err)
		}
	}

	// The effect runs before the fence write so its own clean-publication
	// check still observes the unmodified working set.
	receipt := SeatOperationReceipt{SeatOperationIntent: intent}
	var effected bool
	switch intent.Operation {
	case SeatOperationClaim:
		receipt.Disposition, receipt.Reason, effected, err = applySeatClaimInTx(ctx, tx, intent)
	case SeatOperationClose:
		receipt.Disposition, receipt.Reason, effected, err = applySeatCloseInTx(ctx, tx, closeIntent, checkGate)
	}
	if err != nil {
		return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
	}
	if receipt.Disposition == SeatOperationAcquired {
		// Record the lineage this transaction sees after the claim. It stays
		// equal to the issue's only while this assignment is unbroken.
		var reminted bool
		receipt.HolderLineage, receipt.HolderLineageHeal, reminted, err = settleClaimHolderLineage(ctx, tx, intent.WorkItemID, intent.Assignee, lineageBefore)
		switch {
		case errors.Is(err, ErrHolderLineageUnhealable):
			return SeatOperationApplyResult{}, err
		case err != nil:
			return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
		}
		if reminted {
			// The lineage show reports changed, so a guarded writer holding
			// the earlier snapshot must refuse.
			if err := BumpCloseGuardsInTx(ctx, tx, intent.WorkItemID); err != nil {
				return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
			}
			effected = true
		}
		if receipt.HolderLineageHeal != "" {
			fmt.Fprintf(os.Stderr, "warning: seat claim %s healed the %s holder lineage of issue %s with %s; custody before this claim cannot be proven\n",
				intent.receiptKey(), receipt.HolderLineageHeal, intent.WorkItemID, receipt.HolderLineage)
		}
	}

	if err := TouchSeatFenceInTx(ctx, tx, intent.SeatID, intent.Epoch); err != nil {
		return SeatOperationApplyResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
	}
	if err := RecordSeatOperationInTx(ctx, tx, receipt); err != nil {
		return SeatOperationApplyResult{}, err
	}
	tables := []string{"metadata"}
	if effected {
		tables = slices.Clone(seatEffectTables)
	}
	return SeatOperationApplyResult{
		ReadResult:        SeatOperationReadResult{Status: SeatOperationSettled, Receipt: &receipt},
		PublicationTables: tables,
	}, nil
}

// applySeatClaimInTx runs the strict assigned claim. effected reports a staged
// issue change; every refusal returns without having written.
func applySeatClaimInTx(ctx context.Context, tx *sql.Tx, intent SeatOperationIntent) (SeatOperationDisposition, SeatOperationRefusalReason, bool, error) {
	id := intent.WorkItemID
	wisps, err := WispIDSetInTx(ctx, tx, []string{id})
	if err != nil {
		return "", "", false, fmt.Errorf("check seat claim wisp routing: %w", err)
	}
	if len(wisps) != 0 {
		// A wisp row cannot be committed to HEAD with the receipt.
		return SeatOperationNonAcquired, SeatOperationNotClaimable, false, nil
	}

	result, err := ClaimAssignedIssueInTx(ctx, tx, id, intent.Assignee)
	switch {
	case err == nil && result.IsWisp:
		return "", "", false, fmt.Errorf("issue resolved to an unversioned wisp during seat claim")
	case err == nil && !result.Changed:
		// Already in progress for exactly this assignee: custody holds.
		return SeatOperationAcquired, "", false, nil
	case err == nil:
		if !slices.Equal(result.PublicationTables, seatEffectTables) {
			return "", "", false, fmt.Errorf("seat claim staged unexpected tables %q", result.PublicationTables)
		}
		return SeatOperationAcquired, "", true, nil
	case errors.Is(err, storage.ErrNotFound):
		// A missing issues table is a storage failure, not an absent issue.
		exists, existsErr := optionalTableExistsInTx(ctx, tx, "issues")
		if existsErr != nil {
			return "", "", false, fmt.Errorf("check issues table: %w", existsErr)
		}
		if !exists {
			return "", "", false, fmt.Errorf("seat claim requires the issues table")
		}
		return SeatOperationNonAcquired, SeatOperationNotFound, false, nil
	case errors.Is(err, storage.ErrAlreadyClaimed):
		return SeatOperationNonAcquired, SeatOperationAlreadyClaimed, false, nil
	case errors.Is(err, storage.ErrNotClaimable):
		// The claim refuses an empty assignee and an ineligible status with
		// the same sentinel; classify from the exact row in this transaction.
		var assignee sql.NullString
		if err := tx.QueryRowContext(ctx,
			"SELECT assignee FROM issues WHERE CAST(id AS BINARY) = CAST(? AS BINARY)", id).Scan(&assignee); err != nil {
			return "", "", false, fmt.Errorf("classify seat claim refusal: %w", err)
		}
		if assignee.String == "" {
			return SeatOperationNonAcquired, SeatOperationUnassigned, false, nil
		}
		return SeatOperationNonAcquired, SeatOperationNotClaimable, false, nil
	default:
		return "", "", false, err
	}
}

// applySeatCloseInTx runs the assigned ordinary close policy and strict row
// guard directly, without the standalone close-assigned receipt.
func applySeatCloseInTx(ctx context.Context, tx *sql.Tx, intent storage.CloseClaimIntent, checkGate func(*types.Issue) error) (SeatOperationDisposition, SeatOperationRefusalReason, bool, error) {
	refusal, err := checkCloseClaimInTx(ctx, tx, intent, storage.CloseAssignedExecute, checkGate)
	if err != nil {
		return "", "", false, err
	}
	if refusal == "" {
		result, err := closeIssueInTx(ctx, tx, intent.WorkItemID, intent.CloseReason, intent.ExpectedAssignee, intent.OperationID, true, intent.ExpectedAssignee)
		switch {
		case err != nil:
			return "", "", false, err
		case result.IsWisp:
			return "", "", false, fmt.Errorf("issue resolved to an unversioned wisp during seat close")
		case result.custodyMismatch:
			refusal = storage.CloseClaimCustodyMismatch
		default:
			return SeatOperationClosed, "", true, nil
		}
	}
	switch refusal {
	case storage.CloseClaimClosedByOther:
		return SeatOperationRefused, SeatOperationClosedByOther, false, nil
	case storage.CloseClaimCustodyMismatch:
		return SeatOperationRefused, SeatOperationCustodyMismatch, false, nil
	case storage.CloseClaimBlocked:
		return SeatOperationRefused, SeatOperationCloseBlocked, false, nil
	case storage.CloseClaimClosurePolicyRefused:
		return SeatOperationRefused, SeatOperationPolicyRefused, false, nil
	case storage.CloseClaimNotFound:
		return SeatOperationRefused, SeatOperationNotFound, false, nil
	}
	return "", "", false, fmt.Errorf("unrecognized close refusal %q", refusal)
}
