package issueops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

var seatOperationReceiptIDPattern = regexp.MustCompile(`^` + regexp.QuoteMeta(seatOperationReceiptPrefix) + `[0-9a-f]{64}$`)

// SeatReceiptHistoryReason names why a receipt history read is unavailable.
type SeatReceiptHistoryReason string

const (
	// SeatReceiptHistoryHeadNotPinned: the session is not on a named branch
	// of the expected tracker namespace at a full commit hash.
	SeatReceiptHistoryHeadNotPinned SeatReceiptHistoryReason = "head_not_pinned"
	// SeatReceiptHistoryReceiptMissing: no row with the exact receipt ID at
	// HEAD, in the working set, or at any other local branch head.
	SeatReceiptHistoryReceiptMissing SeatReceiptHistoryReason = "receipt_missing"
	// SeatReceiptHistoryReceiptInvalid: the row is not our canonical receipt
	// for this ID, work item and namespace, or its committed value changed.
	SeatReceiptHistoryReceiptInvalid SeatReceiptHistoryReason = "receipt_invalid"
	// SeatReceiptHistoryReceiptNotAcquired: a non-acquired claim or a close.
	SeatReceiptHistoryReceiptNotAcquired SeatReceiptHistoryReason = "receipt_not_acquired"
	// SeatReceiptHistoryReceiptLineageMissing: an acquired receipt written
	// before receipts carried a holder lineage.
	SeatReceiptHistoryReceiptLineageMissing SeatReceiptHistoryReason = "receipt_lineage_missing"
	// SeatReceiptHistoryIssueMissing: no exact issue row at HEAD.
	SeatReceiptHistoryIssueMissing SeatReceiptHistoryReason = "issue_missing"
	// SeatReceiptHistoryIssueLineageMissing: the issue row at HEAD has no
	// valid holder lineage.
	SeatReceiptHistoryIssueLineageMissing SeatReceiptHistoryReason = "issue_lineage_missing"
	// SeatReceiptHistoryQueryFailed: a read failed or history was inconsistent.
	SeatReceiptHistoryQueryFailed SeatReceiptHistoryReason = "query_failed"
)

// SeatReceiptHistoryError is an unavailable receipt history read. It carries
// no facts: none of a partial read may be reported.
type SeatReceiptHistoryError struct {
	Reason SeatReceiptHistoryReason
	Err    error
}

func (e *SeatReceiptHistoryError) Error() string {
	return fmt.Sprintf("%v: %s: %v", ErrSeatOperationUnavailable, e.Reason, e.Err)
}

func (e *SeatReceiptHistoryError) Unwrap() []error {
	return []error{ErrSeatOperationUnavailable, e.Err}
}

func seatReceiptHistoryUnavailable(reason SeatReceiptHistoryReason, format string, args ...any) error {
	return &SeatReceiptHistoryError{Reason: reason, Err: fmt.Errorf(format, args...)}
}

// SeatReceiptLocation is where a receipt row was found. Only head means a
// commit in the pinned HEAD's history contains it.
type SeatReceiptLocation string

const (
	SeatReceiptAtHead       SeatReceiptLocation = "head"
	SeatReceiptInWorkingSet SeatReceiptLocation = "working_set"
	SeatReceiptOnBranch     SeatReceiptLocation = "branch"
)

// SeatReceiptHistoryIssue is the issue row at the pinned HEAD.
type SeatReceiptHistoryIssue struct {
	Status        string `json:"status"`
	Assignee      string `json:"assignee"`
	HolderLineage string `json:"holder_lineage"`
}

// SeatReceiptHistoryReceipt is the acquired claim receipt. IntroducingCommit
// is the earliest commit in the pinned HEAD's log that contains the receipt
// row; it is nil unless the receipt is at HEAD. HolderLineageHeal is the
// receipt's own heal indication, validated as the receipt is; it is absent
// unless the claim healed the lineage, so the receipt is a new custody
// baseline and says nothing about custody before it.
type SeatReceiptHistoryReceipt struct {
	ID                string                   `json:"id"`
	Disposition       SeatOperationDisposition `json:"disposition"`
	AssigneeSlug      string                   `json:"assignee_slug"`
	HolderLineage     string                   `json:"holder_lineage"`
	HolderLineageHeal SeatHolderLineageHeal    `json:"holder_lineage_heal,omitempty"`
	FoundIn           SeatReceiptLocation      `json:"found_in"`
	FoundOnBranch     string                   `json:"found_on_branch,omitempty"`
	IntroducingCommit *string                  `json:"introducing_commit"`
}

// SeatReceiptHistory reports facts read in one transaction pinned to Head,
// the full commit hash of the served Branch. It decides nothing.
//
// ReceiptCommitIsAncestor is true only when the receipt row is committed at
// Head and its introducing commit is in DOLT_LOG(Head). IssueChangedSinceReceipt
// is set only then: true when any committed issue row from the introducing
// commit onward, including commits merged from side branches that are not
// ancestors of it, is absent or has a different assignee or lineage, or when
// any field of the working issue row differs from HEAD.
type SeatReceiptHistory struct {
	TrackerNamespace         string                    `json:"tracker_namespace"`
	Branch                   string                    `json:"branch"`
	Head                     string                    `json:"head"`
	Issue                    SeatReceiptHistoryIssue   `json:"issue"`
	Receipt                  SeatReceiptHistoryReceipt `json:"receipt"`
	ReceiptCommitIsAncestor  bool                      `json:"receipt_commit_is_ancestor"`
	IssueChangedSinceReceipt *bool                     `json:"issue_changed_since_receipt"`
}

// ValidSeatReceiptHistoryRequest reports whether the coordinates are an exact
// work item ID and a full seat operation receipt ID.
func ValidSeatReceiptHistoryRequest(workItemID, receiptID string) bool {
	return seatOperationWorkItemPattern.MatchString(workItemID) && seatOperationReceiptIDPattern.MatchString(receiptID)
}

type seatReceiptIssueRow struct {
	status            string
	assignee, lineage sql.NullString
}

// ReadSeatReceiptHistoryInTx reads the history facts of one acquired claim
// receipt for one work item. The caller must run it in a single read
// transaction on the tracker namespace. Every failure is a
// *SeatReceiptHistoryError, except ErrSeatOperationInvalid for malformed
// coordinates.
func ReadSeatReceiptHistoryInTx(ctx context.Context, tx *sql.Tx, namespace, workItemID, receiptID string) (SeatReceiptHistory, error) {
	if !ValidSeatReceiptHistoryRequest(workItemID, receiptID) {
		return SeatReceiptHistory{}, ErrSeatOperationInvalid
	}
	var history SeatReceiptHistory
	var database string
	var branch sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE(), active_branch(), DOLT_HASHOF('HEAD')").Scan(&database, &branch, &history.Head); err != nil {
		return SeatReceiptHistory{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "resolve tracker HEAD: %w", err)
	}
	baseNamespace, _, _ := strings.Cut(namespace, "/")
	if baseNamespace == "" || (namespace != baseNamespace && namespace != baseNamespace+"/"+branch.String) ||
		(database != baseNamespace && database != baseNamespace+"/"+branch.String) ||
		branch.String == "" || !seatFenceCommitHash.MatchString(history.Head) {
		return SeatReceiptHistory{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryHeadNotPinned,
			"need a named branch of %q at a full commit hash, got database %q branch %q head %q", namespace, database, branch.String, history.Head)
	}
	history.TrackerNamespace, history.Branch = baseNamespace, branch.String
	head := history.Head

	history.Receipt.ID = receiptID
	value, err := readSeatReceiptValueInTx(ctx, tx, "metadata AS OF '"+head+"'", receiptID)
	history.Receipt.FoundIn = SeatReceiptAtHead
	if errors.Is(err, sql.ErrNoRows) {
		value, history.Receipt.FoundIn, history.Receipt.FoundOnBranch, err = findSeatReceiptOffHeadInTx(ctx, tx, history.Branch, receiptID)
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return SeatReceiptHistory{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptMissing, "no receipt %s at HEAD %s, in the working set, or on another branch", receiptID, head)
	case err != nil:
		return SeatReceiptHistory{}, err
	}
	receipt, err := decodeSeatReceiptHistoryReceipt(value, baseNamespace, workItemID, receiptID)
	if err != nil {
		return SeatReceiptHistory{}, err
	}
	history.Receipt.Disposition, history.Receipt.AssigneeSlug = receipt.Disposition, receipt.Assignee
	history.Receipt.HolderLineage, history.Receipt.HolderLineageHeal = receipt.HolderLineage, receipt.HolderLineageHeal

	issue, err := readSeatReceiptIssueAtHeadInTx(ctx, tx, head, workItemID)
	if err != nil {
		return SeatReceiptHistory{}, err
	}
	history.Issue = SeatReceiptHistoryIssue{Status: issue.status, Assignee: issue.assignee.String, HolderLineage: issue.lineage.String}

	// Pin history to HEAD by revision database, not to the session's moving HEAD.
	qualified := "`" + strings.ReplaceAll(baseNamespace+"/"+head, "`", "``") + "`"
	heights, err := readSeatReceiptLogInTx(ctx, tx, head)
	if err != nil {
		return SeatReceiptHistory{}, err
	}
	introducing, err := readSeatReceiptIntroducingCommitInTx(ctx, tx, qualified, head, receiptID, value, heights, history.Receipt.FoundIn == SeatReceiptAtHead)
	if err != nil {
		return SeatReceiptHistory{}, err
	}
	if history.Receipt.FoundIn != SeatReceiptAtHead {
		if introducing != "" {
			// The historical receipt is reachable, but no longer current at HEAD.
			// Refuse rather than asserting either non-ancestry or current custody.
			return SeatReceiptHistory{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptMissing, "receipt %s is absent at HEAD %s", receiptID, head)
		}
		return history, nil
	}
	if _, ok := heights[introducing]; !ok {
		return SeatReceiptHistory{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "introducing commit %s is not in DOLT_LOG(%s)", introducing, head)
	}
	history.Receipt.IntroducingCommit = &introducing
	history.ReceiptCommitIsAncestor = true
	changed, err := readSeatReceiptIssueChangedInTx(ctx, tx, qualified, head, introducing, workItemID, receipt, heights)
	if err != nil {
		return SeatReceiptHistory{}, err
	}
	history.IssueChangedSinceReceipt = &changed
	return history, nil
}

// readSeatReceiptValueInTx reads the exact receipt row from a metadata table
// expression. Absence is sql.ErrNoRows; every other failure is typed.
func readSeatReceiptValueInTx(ctx context.Context, tx *sql.Tx, from, receiptID string) (string, error) {
	var key, value string
	//nolint:gosec // G202: from is a fixed table name with an optional validated AS OF hash.
	err := tx.QueryRowContext(ctx, "SELECT `key`, value FROM "+from+" WHERE `key` = ?", receiptID).Scan(&key, &value)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", sql.ErrNoRows
	case err != nil:
		return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read receipt from %s: %w", from, err)
	case key != receiptID:
		return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptInvalid, "metadata key did not match the receipt ID exactly")
	}
	return value, nil
}

// findSeatReceiptOffHeadInTx looks for a receipt that HEAD does not hold: in
// the served working set, then at each other local branch head by name.
func findSeatReceiptOffHeadInTx(ctx context.Context, tx *sql.Tx, servedBranch, receiptID string) (string, SeatReceiptLocation, string, error) {
	value, err := readSeatReceiptValueInTx(ctx, tx, "metadata", receiptID)
	if !errors.Is(err, sql.ErrNoRows) {
		return value, SeatReceiptInWorkingSet, "", err
	}
	rows, err := tx.QueryContext(ctx, "SELECT name, hash FROM dolt_branches ORDER BY name")
	if err != nil {
		return "", "", "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "list branches: %w", err)
	}
	defer rows.Close()
	var branches [][2]string
	for rows.Next() {
		var name, hash string
		if err := rows.Scan(&name, &hash); err != nil {
			return "", "", "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "list branches: %w", err)
		}
		branches = append(branches, [2]string{name, hash})
	}
	if err := rows.Err(); err != nil {
		return "", "", "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "list branches: %w", err)
	}
	for _, branch := range branches {
		if branch[0] == servedBranch {
			continue
		}
		if !seatFenceCommitHash.MatchString(branch[1]) {
			return "", "", "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "branch %q has no full commit hash", branch[0])
		}
		value, err := readSeatReceiptValueInTx(ctx, tx, "metadata AS OF '"+branch[1]+"'", receiptID)
		if !errors.Is(err, sql.ErrNoRows) {
			return value, SeatReceiptOnBranch, branch[0], err
		}
	}
	return "", "", "", sql.ErrNoRows
}

// decodeSeatReceiptHistoryReceipt accepts only our canonical acquired claim
// receipt that its own intent keys, for this work item and namespace.
func decodeSeatReceiptHistoryReceipt(value, namespace, workItemID, receiptID string) (SeatOperationReceipt, error) {
	receipt, err := decodeSeatOperationReceipt(value)
	switch {
	case err != nil:
		return SeatOperationReceipt{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptInvalid, "receipt %s does not decode", receiptID)
	case receipt.receiptKey() != receiptID || receipt.WorkItemID != workItemID || receipt.TrackerNamespace != namespace:
		return SeatOperationReceipt{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptInvalid,
			"receipt %s does not bind work item %q in namespace %q", receiptID, workItemID, namespace)
	case receipt.Disposition != SeatOperationAcquired:
		return SeatOperationReceipt{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptNotAcquired,
			"receipt %s is a %s %s", receiptID, receipt.Disposition, receipt.Operation)
	case receipt.HolderLineage == "":
		return SeatOperationReceipt{}, seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptLineageMissing, "receipt %s has no holder lineage", receiptID)
	}
	return receipt, nil
}

func readSeatReceiptIssueAtHeadInTx(ctx context.Context, tx *sql.Tx, head, workItemID string) (seatReceiptIssueRow, error) {
	var row seatReceiptIssueRow
	//nolint:gosec // G202: head is a validated full commit hash; AS OF requires a literal.
	err := tx.QueryRowContext(ctx, "SELECT status, assignee, holder_lineage FROM issues AS OF '"+head+
		"' WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)", workItemID, workItemID).Scan(&row.status, &row.assignee, &row.lineage)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return row, seatReceiptHistoryUnavailable(SeatReceiptHistoryIssueMissing, "no issue %s at HEAD %s", workItemID, head)
	case err != nil:
		return row, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read issue %s at HEAD: %w", workItemID, err)
	case !validHolderLineage(row.lineage.String):
		return row, seatReceiptHistoryUnavailable(SeatReceiptHistoryIssueLineageMissing, "issue %s has no valid holder lineage at HEAD %s", workItemID, head)
	}
	return row, nil
}

// readSeatReceiptLogInTx returns the height of every commit in DOLT_LOG(head).
func readSeatReceiptLogInTx(ctx context.Context, tx *sql.Tx, head string) (map[string]uint64, error) {
	rows, err := tx.QueryContext(ctx, "SELECT commit_hash, commit_order FROM DOLT_LOG(?, '--decorate=no')", head)
	if err != nil {
		return nil, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read DOLT_LOG(%s): %w", head, err)
	}
	defer rows.Close()
	heights := make(map[string]uint64)
	for rows.Next() {
		var hash string
		var height uint64
		if err := rows.Scan(&hash, &height); err != nil {
			return nil, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read DOLT_LOG(%s): %w", head, err)
		}
		heights[hash] = height
	}
	if err := rows.Err(); err != nil {
		return nil, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read DOLT_LOG(%s): %w", head, err)
	}
	if _, ok := heights[head]; !ok {
		return nil, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "DOLT_LOG(%s) does not include HEAD", head)
	}
	return heights, nil
}

// readSeatReceiptIntroducingCommitInTx returns the lowest commit in head's
// history that holds the receipt key. An ancestor is strictly lower than its
// descendant, so that commit has no parent holding the key, and every commit
// holding it, through any deletion and re-insertion or a merge of another
// introduction, is outside its strict ancestry. Every historical value must
// equal head's: receipts are written once.
func readSeatReceiptIntroducingCommitInTx(ctx context.Context, tx *sql.Tx, qualified, head, receiptID, value string, heights map[string]uint64, atHead bool) (string, error) {
	//nolint:gosec // G202: qualified is an escaped SQL identifier.
	rows, err := tx.QueryContext(ctx, "SELECT commit_hash, `key`, CAST(value AS BINARY) = CAST(? AS BINARY) FROM "+qualified+
		".dolt_history_metadata WHERE `key` = ?", value, receiptID)
	if err != nil {
		return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read receipt history: %w", err)
	}
	defer rows.Close()
	var introducing string
	var sawHead bool
	for rows.Next() {
		var commit, key string
		var same bool
		if err := rows.Scan(&commit, &key, &same); err != nil {
			return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read receipt history: %w", err)
		}
		height, ok := heights[commit]
		switch {
		case !ok:
			return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "receipt history commit %s is not in DOLT_LOG(%s)", commit, head)
		case key != receiptID:
			return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptInvalid, "receipt history key did not match exactly at %s", commit)
		case !same:
			return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryReceiptInvalid, "receipt %s was rewritten: its value at %s differs from HEAD", receiptID, commit)
		}
		sawHead = sawHead || commit == head
		if lowest := heights[introducing]; introducing == "" || height < lowest || (height == lowest && commit < introducing) {
			introducing = commit
		}
	}
	if err := rows.Err(); err != nil {
		return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read receipt history: %w", err)
	}
	if atHead != sawHead {
		return "", seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "receipt history disagrees with receipt presence at HEAD %s", head)
	}
	return introducing, nil
}

// readSeatReceiptIssueChangedInTx compares the issue row at the introducing
// commit and at every commit in DOLT_LOG(head --not introducing) with the
// receipt's assignee and lineage, bytewise. A missing row is a change. It
// then checks for any difference between the working set row and HEAD.
func readSeatReceiptIssueChangedInTx(ctx context.Context, tx *sql.Tx, qualified, head, introducing, workItemID string,
	receipt SeatOperationReceipt, heights map[string]uint64) (bool, error) {
	since := map[string]int{introducing: 0}
	rows, err := tx.QueryContext(ctx, "SELECT commit_hash FROM DOLT_LOG(?, '--not', ?, '--decorate=no')", head, introducing)
	if err != nil {
		return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read DOLT_LOG(%s --not %s): %w", head, introducing, err)
	}
	defer rows.Close()
	for rows.Next() {
		var commit string
		if err := rows.Scan(&commit); err != nil {
			return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read DOLT_LOG(%s --not %s): %w", head, introducing, err)
		}
		if _, ok := heights[commit]; !ok {
			return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "commit %s is not in DOLT_LOG(%s)", commit, head)
		}
		since[commit] = 0
	}
	if err := rows.Err(); err != nil {
		return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read DOLT_LOG(%s --not %s): %w", head, introducing, err)
	}
	if _, ok := since[head]; !ok {
		return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "HEAD %s is not after introducing commit %s", head, introducing)
	}

	//nolint:gosec // G202: qualified is an escaped SQL identifier.
	rows, err = tx.QueryContext(ctx, "SELECT commit_hash, assignee, holder_lineage FROM "+qualified+
		".dolt_history_issues WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)", workItemID, workItemID)
	if err != nil {
		return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read issue history: %w", err)
	}
	defer rows.Close()
	changed := false
	for rows.Next() {
		var commit string
		var assignee, lineage sql.NullString
		if err := rows.Scan(&commit, &assignee, &lineage); err != nil {
			return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read issue history: %w", err)
		}
		seen, ok := since[commit]
		if !ok {
			continue
		}
		if seen != 0 {
			return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "issue %s has more than one row at %s", workItemID, commit)
		}
		since[commit] = 1
		if !assignee.Valid || assignee.String != receipt.Assignee || !lineage.Valid || lineage.String != receipt.HolderLineage {
			changed = true
		}
	}
	if err := rows.Err(); err != nil {
		return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read issue history: %w", err)
	}
	for _, seen := range since {
		if seen == 0 {
			changed = true // the row was absent from a commit after the receipt
		}
	}

	var changedInWorkingSet int
	//nolint:gosec // G202: head is a validated full commit hash; DOLT_DIFF requires literal revisions.
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM DOLT_DIFF('"+head+"', 'WORKING', 'issues')"+
		" WHERE CAST(from_id AS BINARY) = CAST(? AS BINARY) OR CAST(to_id AS BINARY) = CAST(? AS BINARY) LIMIT 1",
		workItemID, workItemID).Scan(&changedInWorkingSet)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return changed, nil
	case err != nil:
		return false, seatReceiptHistoryUnavailable(SeatReceiptHistoryQueryFailed, "read working issue %s: %w", workItemID, err)
	}
	return true, nil
}
