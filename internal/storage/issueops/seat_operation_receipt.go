package issueops

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	seatOperationReceiptPrefix  = "_seat_operation_receipt_v1:"
	seatOperationReceiptMaxSize = 16 * 1024
)

var (
	// ErrSeatOperationInvalid means the input is not a valid intent or receipt.
	ErrSeatOperationInvalid = errors.New("invalid seat operation")
	// ErrSeatOperationConflict means a committed receipt binds this key to another intent.
	ErrSeatOperationConflict = errors.New("seat operation intent conflict")
	// ErrSeatOperationUnavailable provides no evidence of an operation's outcome.
	ErrSeatOperationUnavailable = errors.New("seat operation unavailable")

	seatOperationProjectPattern   = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)
	seatOperationNamespacePattern = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)
	seatOperationRequestPattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	seatOperationWorkItemPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`)
	seatOperationRuntimePattern   = regexp.MustCompile(`^[!-~]{1,256}$`)
	seatOperationSessionPattern   = regexp.MustCompile(`^[!-~]{1,128}$`)
	seatOperationBodyPattern      = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type SeatOperation string

const (
	SeatOperationClaim SeatOperation = "claim"
	SeatOperationClose SeatOperation = "close"
)

type SeatDeliveryAuditResult string

const (
	SeatDeliveryAuditPassed  SeatDeliveryAuditResult = "passed"
	SeatDeliveryAuditSkipped SeatDeliveryAuditResult = "skipped"
)

// SeatDeliveryAudit is present only for a close; only skipped carries a rationale.
type SeatDeliveryAudit struct {
	Result    SeatDeliveryAuditResult `json:"result"`
	Rationale string                  `json:"rationale,omitempty"`
}

// SeatOperationIntent binds the verified admission to the trusted tracker
// assignee. None of its fields are normalized or inferred from tracker state.
type SeatOperationIntent struct {
	ProjectKey       string            `json:"project_key"`
	SeatID           string            `json:"seat_id"`
	RequestID        string            `json:"request_id"`
	TrackerNamespace string            `json:"tracker_namespace"`
	DeviceID         string            `json:"device_id"`
	Epoch            int64             `json:"epoch"`
	RuntimeBindingID string            `json:"runtime_binding_id"`
	SessionID        string            `json:"session_id"`
	Generation       int64             `json:"generation"`
	Operation        SeatOperation     `json:"operation"`
	WorkItemID       string            `json:"work_item_id"`
	BodySHA256       string            `json:"body_sha256"`
	Assignee         string            `json:"assignee_slug"`
	DeliveryAudit    SeatDeliveryAudit `json:"delivery_audit,omitzero"`
}

type SeatOperationDisposition string

const (
	SeatOperationAcquired    SeatOperationDisposition = "acquired"
	SeatOperationNonAcquired SeatOperationDisposition = "non_acquired"
	SeatOperationClosed      SeatOperationDisposition = "closed"
	SeatOperationRefused     SeatOperationDisposition = "refused"
)

type SeatOperationRefusalReason string

const (
	SeatOperationAlreadyClaimed  SeatOperationRefusalReason = "already_claimed"
	SeatOperationNotClaimable    SeatOperationRefusalReason = "not_claimable"
	SeatOperationUnassigned      SeatOperationRefusalReason = "unassigned"
	SeatOperationClosedByOther   SeatOperationRefusalReason = "closed_by_other"
	SeatOperationCustodyMismatch SeatOperationRefusalReason = "custody_mismatch"
	SeatOperationCloseBlocked    SeatOperationRefusalReason = "close_blocked"
	SeatOperationPolicyRefused   SeatOperationRefusalReason = "closure_policy_refused"
	SeatOperationNotFound        SeatOperationRefusalReason = "not_found"
)

// SeatHolderLineageHeal says why an acquiring claim gave the issue a fresh
// holder lineage: the lineage it found was missing or not a canonical UUID.
type SeatHolderLineageHeal string

const (
	SeatHolderLineageHealMissing SeatHolderLineageHeal = "missing"
	SeatHolderLineageHealInvalid SeatHolderLineageHeal = "invalid"
)

// SeatOperationReceipt is a claim or close disposition bound to the full intent.
// Even refusals are authoritative only when read from a Dolt commit.
//
// HolderLineage is the issue's holder lineage that the acquiring claim saw in
// its own transaction. It matches the issue's current lineage only while the
// assignment the claim acquired is unbroken. Every new acquired receipt has
// one; an acquired receipt written before lineages existed decodes without it.
//
// HolderLineageHeal is set only on an acquired receipt whose claim found the
// issue's lineage missing or invalid and healed it in the same transaction.
// The healed lineage is fresh, so no receipt before this one can match it.
type SeatOperationReceipt struct {
	SeatOperationIntent
	Disposition       SeatOperationDisposition   `json:"disposition"`
	Reason            SeatOperationRefusalReason `json:"reason,omitempty"`
	HolderLineage     string                     `json:"holder_lineage,omitempty"`
	HolderLineageHeal SeatHolderLineageHeal      `json:"holder_lineage_heal,omitempty"`
}

type SeatOperationReadStatus string

const (
	SeatOperationSettled          SeatOperationReadStatus = "settled"
	SeatOperationFencedNotApplied SeatOperationReadStatus = "fenced_not_applied"
	SeatOperationUnknown          SeatOperationReadStatus = "unknown"
)

// SeatOperationReadResult carries a receipt on settled or the observed fence
// epoch and move on fenced_not_applied. Unknown carries neither.
type SeatOperationReadResult struct {
	Status        SeatOperationReadStatus `json:"status"`
	Receipt       *SeatOperationReceipt   `json:"receipt,omitempty"`
	ObservedEpoch int64                   `json:"observed_epoch,omitempty"`
	MoveID        string                  `json:"move_id,omitempty"`
}

// RecordSeatOperationInTx inserts one receipt into the caller's transaction.
// The caller must first touch the exact seat fence, then evaluate the mutation
// and its disposition in the same transaction. An acquired receipt must carry
// the holder lineage read after the claim in that transaction. Roll back on any
// error and publish metadata and the mutation atomically before acknowledging
// settlement.
func RecordSeatOperationInTx(ctx context.Context, tx *sql.Tx, receipt SeatOperationReceipt) error {
	if !receipt.SeatOperationIntent.valid() || !receipt.validDisposition() ||
		(receipt.Disposition == SeatOperationAcquired && receipt.HolderLineage == "") {
		return ErrSeatOperationInvalid
	}
	var namespace string
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&namespace); err != nil {
		return fmt.Errorf("%w: read tracker namespace: %w", ErrSeatOperationUnavailable, err)
	}
	if namespace != receipt.TrackerNamespace {
		return fmt.Errorf("%w: tracker namespace did not match", ErrSeatOperationUnavailable)
	}
	value, err := json.Marshal(receipt)
	if err != nil || len(value) > seatOperationReceiptMaxSize {
		return fmt.Errorf("%w: cannot encode bounded receipt", ErrSeatOperationInvalid)
	}
	result, err := tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", receipt.SeatOperationIntent.receiptKey(), string(value))
	if err != nil {
		// A duplicate in the working set is not evidence of a committed conflict.
		return fmt.Errorf("%w: insert seat receipt: %w", ErrSeatOperationUnavailable, err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%w: count seat receipt writes: %w", ErrSeatOperationUnavailable, err)
	}
	if count != 1 {
		return fmt.Errorf("%w: expected one seat receipt insert, got %d", ErrSeatOperationUnavailable, count)
	}
	return nil
}

// ReadSeatOperationInTx reconciles an exact intent using only the immutable
// committed snapshot of the selected tracker namespace. An exact committed
// receipt wins even after a move. Only its absence at that same snapshot can
// give a newer committed fence authority to prove fenced_not_applied.
func ReadSeatOperationInTx(ctx context.Context, tx *sql.Tx, intent SeatOperationIntent) (SeatOperationReadResult, error) {
	if !intent.valid() {
		return SeatOperationReadResult{}, ErrSeatOperationInvalid
	}
	var namespace, hash string
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE(), DOLT_HASHOF('HEAD')").Scan(&namespace, &hash); err != nil {
		return SeatOperationReadResult{}, fmt.Errorf("%w: resolve tracker HEAD: %w", ErrSeatOperationUnavailable, err)
	}
	if namespace != intent.TrackerNamespace || !seatFenceCommitHash.MatchString(hash) {
		return SeatOperationReadResult{}, fmt.Errorf("%w: exact tracker namespace and full commit hash required", ErrSeatOperationUnavailable)
	}

	// nolint:gosec // G201: AS OF requires a literal, and hash is validated above.
	query := "SELECT `key`, value FROM metadata AS OF '" + hash + "' WHERE `key` = ?"
	key := intent.receiptKey()
	var storedKey, value string
	err := tx.QueryRowContext(ctx, query, key).Scan(&storedKey, &value)
	switch {
	case err == nil:
		receipt, err := decodeSeatOperationReceipt(value)
		if storedKey != key || err != nil {
			return SeatOperationReadResult{}, fmt.Errorf("%w: invalid committed seat receipt", ErrSeatOperationUnavailable)
		}
		if receipt.SeatOperationIntent != intent {
			return SeatOperationReadResult{}, ErrSeatOperationConflict
		}
		return SeatOperationReadResult{Status: SeatOperationSettled, Receipt: &receipt}, nil
	case !errors.Is(err, sql.ErrNoRows):
		return SeatOperationReadResult{}, fmt.Errorf("%w: read committed seat receipt: %w", ErrSeatOperationUnavailable, err)
	}

	fence, err := ReadSeatFenceAtCommitInTx(ctx, tx, intent.SeatID, hash)
	if err != nil {
		return SeatOperationReadResult{}, fmt.Errorf("%w: %w", ErrSeatOperationUnavailable, err)
	}
	if fence.Epoch > intent.Epoch {
		return SeatOperationReadResult{Status: SeatOperationFencedNotApplied, ObservedEpoch: fence.Epoch, MoveID: fence.MoveID}, nil
	}
	return SeatOperationReadResult{Status: SeatOperationUnknown}, nil
}

func (intent SeatOperationIntent) receiptKey() string {
	// A JSON array encodes unambiguous boundaries even when an ID contains a delimiter.
	key, _ := json.Marshal([3]string{intent.ProjectKey, intent.SeatID, intent.RequestID})
	return fmt.Sprintf("%s%x", seatOperationReceiptPrefix, sha256.Sum256(key))
}

func (intent SeatOperationIntent) valid() bool {
	if !seatOperationProjectPattern.MatchString(intent.ProjectKey) || !seatOperationNamespacePattern.MatchString(intent.TrackerNamespace) ||
		!seatOperationRequestPattern.MatchString(intent.RequestID) || !seatOperationWorkItemPattern.MatchString(intent.WorkItemID) ||
		!seatOperationRuntimePattern.MatchString(intent.RuntimeBindingID) || !seatOperationSessionPattern.MatchString(intent.SessionID) ||
		!seatOperationBodyPattern.MatchString(intent.BodySHA256) || intent.Epoch <= 0 || intent.Generation <= 0 {
		return false
	}
	for _, id := range [...]string{intent.SeatID, intent.DeviceID, intent.Assignee} {
		if len(id) > 255 || !validSeatFenceID(id) || strings.ContainsFunc(id, unicode.IsControl) {
			return false
		}
	}
	switch intent.Operation {
	case SeatOperationClaim:
		return intent.DeliveryAudit == (SeatDeliveryAudit{})
	case SeatOperationClose:
		switch intent.DeliveryAudit.Result {
		case SeatDeliveryAuditPassed:
			return intent.DeliveryAudit.Rationale == ""
		case SeatDeliveryAuditSkipped:
			rationale := intent.DeliveryAudit.Rationale
			return len(rationale) <= 1024 && strings.TrimSpace(rationale) != "" &&
				!strings.ContainsFunc(rationale, func(r rune) bool { return r == utf8.RuneError || unicode.IsControl(r) })
		}
	}
	return false
}

func (receipt SeatOperationReceipt) validDisposition() bool {
	if receipt.HolderLineage != "" && (receipt.Disposition != SeatOperationAcquired || !validHolderLineage(receipt.HolderLineage)) {
		return false
	}
	switch receipt.HolderLineageHeal {
	case "":
	case SeatHolderLineageHealMissing, SeatHolderLineageHealInvalid:
		if receipt.HolderLineage == "" {
			return false
		}
	default:
		return false
	}
	switch receipt.Disposition {
	case SeatOperationAcquired:
		return receipt.Operation == SeatOperationClaim && receipt.Reason == ""
	case SeatOperationNonAcquired:
		switch receipt.Reason {
		case SeatOperationAlreadyClaimed, SeatOperationNotClaimable, SeatOperationUnassigned, SeatOperationNotFound:
			return receipt.Operation == SeatOperationClaim
		}
	case SeatOperationClosed:
		return receipt.Operation == SeatOperationClose && receipt.Reason == ""
	case SeatOperationRefused:
		switch receipt.Reason {
		case SeatOperationClosedByOther, SeatOperationCustodyMismatch, SeatOperationCloseBlocked, SeatOperationPolicyRefused, SeatOperationNotFound:
			return receipt.Operation == SeatOperationClose
		}
	}
	return false
}

func decodeSeatOperationReceipt(value string) (SeatOperationReceipt, error) {
	var receipt SeatOperationReceipt
	if len(value) > seatOperationReceiptMaxSize || !utf8.ValidString(value) || json.Unmarshal([]byte(value), &receipt) != nil ||
		!receipt.SeatOperationIntent.valid() || !receipt.validDisposition() {
		return SeatOperationReceipt{}, ErrSeatOperationInvalid
	}
	// This loader reads only our own writer's versioned encoding. Round-tripping
	// rejects unknown or duplicate keys, nulls, aliases, and forbidden optional fields.
	canonical, err := json.Marshal(receipt)
	if err != nil || string(canonical) != value {
		return SeatOperationReceipt{}, ErrSeatOperationInvalid
	}
	return receipt, nil
}
