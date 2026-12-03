package issueops

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/types"
	"github.com/steveyegge/beads/internal/validation"
)

const (
	closeClaimReceiptPrefix    = "_close_claim_v1:"
	closeAssignedReceiptPrefix = "_close_assigned_v1:"
)

// ErrCloseClaimGateUnsatisfied means the gate was evaluated and did not pass.
// All other gate-check errors abort without recording a definitive receipt.
var ErrCloseClaimGateUnsatisfied = errors.New("close-claim gate is unsatisfied")

// ErrCloseAssignedUnavailable means the branch already holds a staged change,
// or an unstaged change in a table an assigned close stages, that the close
// commit could publish.
var ErrCloseAssignedUnavailable = errors.New("close-assigned is unavailable: the tracker has staged changes or uncommitted issue, event or metadata changes")

var (
	closeClaimDigestPattern       = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	closeClaimOperationPattern    = regexp.MustCompile(`^tracker-close:[0-9a-f]{64}$`)
	closeAssignedOperationPattern = regexp.MustCompile(`^seat-close:[0-9a-f]{64}$`)
)

type closeClaimRecord struct {
	storage.CloseClaimReceipt
	Actor   string `json:"actor"`
	WriteID string `json:"write_id"`
}

// CloseClaimResult holds a receipt and whether it was newly recorded in the
// transaction. Only a newly recorded closed result changes an issue.
type CloseClaimResult struct {
	Receipt  storage.CloseClaimReceipt
	Recorded bool
}

// ValidateCloseClaimIntent checks the shared CLI and storage input contract.
func ValidateCloseClaimIntent(intent storage.CloseClaimIntent) error {
	if err := validateExactCloseID("close-claim", intent.WorkItemID); err != nil {
		return err
	}
	if intent.ExpectedAssignee == "" || !utf8.ValidString(intent.ExpectedAssignee) {
		return fmt.Errorf("--expected-assignee must be nonempty UTF-8")
	}
	if err := validateCloseDigests(intent); err != nil {
		return err
	}
	if !closeClaimOperationPattern.MatchString(intent.OperationID) {
		return fmt.Errorf("--operation-id must be tracker-close: followed by 64 lowercase hexadecimal digits")
	}
	reasonUUID, ok := strings.CutPrefix(intent.CloseReason, "zagcom-handoff:")
	id, err := uuid.Parse(reasonUUID)
	if !ok || err != nil || id == uuid.Nil || id.String() != reasonUUID {
		return fmt.Errorf("--reason must be zagcom-handoff: followed by a canonical lowercase non-nil UUID")
	}
	return nil
}

// ValidateCloseAssignedIntent accepts a digestless lookup, but never a
// digestless mutation. The process actor is supplied by the CLI separately.
func ValidateCloseAssignedIntent(intent storage.CloseClaimIntent, mode storage.CloseClaimMode) error {
	if err := validateExactCloseID("close-assigned", intent.WorkItemID); err != nil {
		return err
	}
	if !closeAssignedOperationPattern.MatchString(intent.OperationID) {
		return fmt.Errorf("--operation-id must be seat-close: followed by 64 lowercase hexadecimal digits")
	}
	if !utf8.ValidString(intent.CloseReason) || strings.ContainsRune(intent.CloseReason, '\x00') {
		return fmt.Errorf("--reason must be valid UTF-8 without NUL")
	}
	if err := validation.ValidateCloseReason(intent.CloseReason); err != nil {
		return err
	}
	if mode == storage.CloseAssignedLookup && intent.ExpectedAcceptanceDigest == "" && intent.ExpectedRepoLabelsDigest == "" {
		return nil
	}
	return validateCloseDigests(intent)
}

func validateExactCloseID(command, id string) error {
	if id == "" || id != strings.TrimSpace(id) || !utf8.ValidString(id) {
		return fmt.Errorf("%s requires an exact issue ID without surrounding whitespace", command)
	}
	return nil
}

func validateCloseDigests(intent storage.CloseClaimIntent) error {
	if !closeClaimDigestPattern.MatchString(intent.ExpectedAcceptanceDigest) || !closeClaimDigestPattern.MatchString(intent.ExpectedRepoLabelsDigest) {
		return fmt.Errorf("expected digests must be sha256: followed by 64 lowercase hexadecimal digits")
	}
	return nil
}

// CloseClaimInTx checks the committed receipt first. If none exists, a write
// request evaluates and (if eligible) closes the issue in the same transaction
// as the new receipt. The caller must commit before using a new receipt.
func CloseClaimInTx(ctx context.Context, tx *sql.Tx, intent storage.CloseClaimIntent, actor string, mode storage.CloseClaimMode, checkGate func(*types.Issue) error) (CloseClaimResult, error) {
	assigned := mode == storage.CloseAssignedExecute || mode == storage.CloseAssignedLookup
	prefix := closeClaimReceiptPrefix
	digestlessLookup := false
	if assigned {
		if strings.TrimSpace(actor) == "" || !utf8.ValidString(actor) || strings.ContainsRune(actor, '\x00') {
			return CloseClaimResult{}, fmt.Errorf("close-assigned requires a nonblank actor")
		}
		intent.ExpectedAssignee = actor
		if err := ValidateCloseAssignedIntent(intent, mode); err != nil {
			return CloseClaimResult{}, err
		}
		prefix = closeAssignedReceiptPrefix
		digestlessLookup = mode == storage.CloseAssignedLookup && intent.ExpectedAcceptanceDigest == "" && intent.ExpectedRepoLabelsDigest == ""
	} else {
		if err := ValidateCloseClaimIntent(intent); err != nil {
			return CloseClaimResult{}, err
		}
		if actor == "" || !utf8.ValidString(actor) {
			return CloseClaimResult{}, fmt.Errorf("close-claim requires an actor")
		}
	}

	key := prefix + intent.OperationID
	var value string
	err := tx.QueryRowContext(ctx, "SELECT value FROM metadata AS OF 'HEAD' WHERE `key` = ?", key).Scan(&value)
	switch {
	case err == nil:
		var record closeClaimRecord
		if err := json.Unmarshal([]byte(value), &record); err != nil {
			return CloseClaimResult{}, fmt.Errorf("decode close receipt: %w", err)
		}
		boundIntent := intent
		if digestlessLookup {
			boundIntent.ExpectedAcceptanceDigest = record.ExpectedAcceptanceDigest
			boundIntent.ExpectedRepoLabelsDigest = record.ExpectedRepoLabelsDigest
		}
		if record.CloseClaimIntent != boundIntent || record.Actor != actor {
			return CloseClaimResult{}, fmt.Errorf("operation ID is already bound to a different close")
		}
		if record.WriteID == "" || !validCloseClaimReceipt(record.CloseClaimReceipt) ||
			(digestlessLookup && validateCloseDigests(record.CloseClaimIntent) != nil) {
			return CloseClaimResult{}, fmt.Errorf("invalid committed close receipt")
		}
		return CloseClaimResult{Receipt: record.CloseClaimReceipt}, nil
	case !errors.Is(err, sql.ErrNoRows):
		return CloseClaimResult{}, fmt.Errorf("read committed close receipt: %w", err)
	}
	switch mode {
	case storage.CloseClaimExecute, storage.CloseClaimRefuseIfMissing, storage.CloseAssignedExecute:
	case storage.CloseClaimLookup, storage.CloseAssignedLookup:
		return CloseClaimResult{Receipt: storage.CloseClaimReceipt{Outcome: storage.CloseClaimMissing, CloseClaimIntent: intent}}, nil
	default:
		return CloseClaimResult{}, fmt.Errorf("unrecognized close-claim mode")
	}
	if mode == storage.CloseAssignedExecute {
		if err := requireCleanCloseAssignedWorkingSetInTx(ctx, tx); err != nil {
			return CloseClaimResult{}, err
		}
	}

	refusal, err := checkCloseClaimInTx(ctx, tx, intent, mode, checkGate)
	if err != nil {
		return CloseClaimResult{}, err
	}
	receipt := storage.CloseClaimReceipt{Outcome: storage.CloseClaimRefused, CloseClaimIntent: intent, Reason: refusal}
	if refusal == "" {
		var result *CloseResult
		var err error
		if assigned {
			result, err = closeIssueInTx(ctx, tx, intent.WorkItemID, intent.CloseReason, actor, intent.OperationID, true, actor)
		} else {
			result, err = CloseIssueInTx(ctx, tx, intent.WorkItemID, intent.CloseReason, actor, intent.OperationID)
		}
		if err != nil {
			return CloseClaimResult{}, err
		}
		switch {
		case result.IsWisp:
			return CloseClaimResult{}, fmt.Errorf("issue resolved to an unversioned wisp during close")
		case result.custodyMismatch:
			receipt.Reason = storage.CloseClaimCustodyMismatch
		default:
			receipt.Outcome = storage.CloseClaimClosed
		}
	}
	// An assigned close refusal records only its own receipt: rotating the
	// guard would let any actor invalidate the holder's guarded writes.
	if receipt.Outcome == storage.CloseClaimRefused && !assigned {
		if err := BumpCloseGuardsInTx(ctx, tx, intent.WorkItemID); err != nil {
			return CloseClaimResult{}, err
		}
	}

	writeID, err := uuid.NewRandom()
	if err != nil {
		return CloseClaimResult{}, fmt.Errorf("generate close receipt write ID: %w", err)
	}
	encoded, err := json.Marshal(closeClaimRecord{CloseClaimReceipt: receipt, Actor: actor, WriteID: writeID.String()})
	if err != nil {
		return CloseClaimResult{}, fmt.Errorf("encode close receipt: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", key, string(encoded)); err != nil {
		return CloseClaimResult{}, fmt.Errorf("insert close receipt: %w", err)
	}
	return CloseClaimResult{Receipt: receipt, Recorded: true}, nil
}

// requireCleanCloseAssignedWorkingSetInTx runs before an assigned close
// writes anything, so the transaction's dolt_status still shows only changes
// that other writers left in the branch working set. DOLT_COMMIT publishes
// every staged table, and the close adapters DOLT_ADD whole issues, events and
// metadata tables, so any staged change or an unstaged change in those tables
// would be published. Other unstaged tables (such as the config row bd init
// leaves uncommitted) are never staged by the close and stay as they are. It
// never resets or stashes. It does not isolate a writer that stages after
// this check.
func requireCleanCloseAssignedWorkingSetInTx(ctx context.Context, tx *sql.Tx) error {
	var dirty int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM dolt_status s
		WHERE s.staged = TRUE OR s.table_name IN ('issues', 'events', 'metadata')`).Scan(&dirty); err != nil {
		return fmt.Errorf("check close-assigned working set: %w", err)
	}
	if dirty != 0 {
		return ErrCloseAssignedUnavailable
	}
	return nil
}

func validCloseClaimReceipt(receipt storage.CloseClaimReceipt) bool {
	switch receipt.Outcome {
	case storage.CloseClaimClosed:
		return receipt.Reason == ""
	case storage.CloseClaimRefused:
		switch receipt.Reason {
		case storage.CloseClaimClosedByOther, storage.CloseClaimCustodyMismatch, storage.CloseClaimBlocked, storage.CloseClaimClosurePolicyRefused, storage.CloseClaimNotFound:
			return true
		}
	}
	return false
}

func checkCloseClaimInTx(ctx context.Context, tx *sql.Tx, intent storage.CloseClaimIntent, mode storage.CloseClaimMode, checkGate func(*types.Issue) error) (storage.CloseClaimRefusalReason, error) {
	id := intent.WorkItemID
	issue, err := GetIssueInTx(ctx, tx, id)
	if errors.Is(err, storage.ErrNotFound) {
		// GetIssueInTx tolerates missing tables. A missing primary issues
		// table is a storage failure, not a definite absent issue.
		exists, err := optionalTableExistsInTx(ctx, tx, "issues")
		if err != nil {
			return "", fmt.Errorf("check issues table: %w", err)
		}
		if !exists {
			return "", fmt.Errorf("close-claim requires the issues table")
		}
		return storage.CloseClaimNotFound, nil
	}
	if err != nil {
		return "", err
	}
	// SQL collation may have matched a different spelling of the ID.
	if issue.ID != id {
		return storage.CloseClaimNotFound, nil
	}
	if issue.Status == types.StatusClosed {
		return storage.CloseClaimClosedByOther, nil
	}
	if issue.Assignee != intent.ExpectedAssignee || (mode != storage.CloseAssignedExecute && issue.Status != types.StatusInProgress) {
		return storage.CloseClaimCustodyMismatch, nil
	}
	_, view := closeSnapshotDigests(issue.AcceptanceCriteria, issue.Labels)
	if view.ExpectedAcceptanceDigest != intent.ExpectedAcceptanceDigest ||
		view.ExpectedRepoLabelsDigest != intent.ExpectedRepoLabelsDigest {
		return storage.CloseClaimCustodyMismatch, nil
	}
	if mode == storage.CloseClaimRefuseIfMissing {
		return storage.CloseClaimClosurePolicyRefused, nil
	}
	if err := validation.Chain(validation.NotTemplate(), validation.NotPinned(false))(id, issue); err != nil {
		return storage.CloseClaimClosurePolicyRefused, nil
	}
	wisps, err := WispIDSetInTx(ctx, tx, []string{id})
	if err != nil {
		return "", fmt.Errorf("check close-claim wisp routing: %w", err)
	}
	if len(wisps) != 0 {
		// Wisps and their events cannot be committed to HEAD with the receipt.
		return storage.CloseClaimClosurePolicyRefused, nil
	}
	if issue.IssueType == types.TypeEpic {
		children, err := GetDependentsWithMetadataInTx(ctx, tx, id)
		if err != nil {
			return "", fmt.Errorf("check epic children: %w", err)
		}
		for _, child := range children {
			if child.DependencyType == types.DepParentChild && child.Status != types.StatusClosed {
				return storage.CloseClaimClosurePolicyRefused, nil
			}
		}
	}
	if issue.IssueType == "gate" {
		if checkGate == nil {
			return "", fmt.Errorf("close-claim requires a gate policy checker")
		}
		if err := checkGate(issue); err != nil {
			if errors.Is(err, ErrCloseClaimGateUnsatisfied) {
				return storage.CloseClaimClosurePolicyRefused, nil
			}
			return "", fmt.Errorf("check close gate: %w", err)
		}
	}
	blocked, blockers, err := IsBlockedInTx(ctx, tx, id)
	if err != nil {
		return "", fmt.Errorf("check close blockers: %w", err)
	}
	if blocked && len(blockers) > 0 {
		return storage.CloseClaimBlocked, nil
	}
	return "", nil
}

func digestCloseClaimText(value string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(value)))
}

// closeSnapshotDigests returns literal repo labels in their read order and
// hashes them in the bytewise-sorted order required by the close CAS.
func closeSnapshotDigests(acceptance string, labels []string) ([]string, SeatCloseView) {
	repoLabels := []string{}
	for _, label := range labels {
		if strings.HasPrefix(label, "repo:") {
			repoLabels = append(repoLabels, label)
		}
	}
	digestLabels := repoLabels
	if !slices.IsSorted(digestLabels) {
		digestLabels = slices.Clone(repoLabels)
		slices.Sort(digestLabels)
	}
	return repoLabels, SeatCloseView{
		ExpectedAcceptanceDigest: digestCloseClaimText(acceptance),
		ExpectedRepoLabelsDigest: digestCloseClaimText(strings.Join(digestLabels, "\n")),
	}
}
