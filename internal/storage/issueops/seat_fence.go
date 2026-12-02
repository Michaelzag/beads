package issueops

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	seatFencePrefix          = "_seat_fence_v1:"
	seatFenceOperationPrefix = "_seat_fence_operation_v1:"
	seatFenceWorking         = "SELECT `key`, value FROM metadata WHERE `key` = ?"
	seatFenceHead            = "SELECT `key`, value FROM metadata AS OF 'HEAD' WHERE `key` = ?"

	seatFenceMove      = "move"
	seatFenceProvision = "provision"
)

var (
	// ErrSeatFenceUnavailable means no usable fence could be read or written.
	ErrSeatFenceUnavailable = errors.New("seat fence unavailable")
	// ErrSeatFenceEpochMismatch means the requested epoch transition or operation ID conflicts with the fence.
	ErrSeatFenceEpochMismatch = errors.New("seat fence epoch mismatch")

	// Dolt hashes are full, lowercase, 32-character base32 strings.
	seatFenceCommitHash = regexp.MustCompile(`^[0-9a-v]{32}$`)
)

// SeatFence identifies the epoch and operation for an exact registered seat ID.
// The seat ID is immutable; callers must not substitute a seat slug.
// MoveID retains its existing wire name and holds either a move or a provisioning ID.
type SeatFence struct {
	SeatID string `json:"seat_id"`
	Epoch  int64  `json:"epoch"`
	MoveID string `json:"move_id"`
}

type seatFenceRecord struct {
	SeatFence
	WriteID string `json:"write_id"`
}

type seatFenceOperation struct {
	Kind          string `json:"kind"`
	ExpectedEpoch int64  `json:"expected_epoch"`
	TargetEpoch   int64  `json:"target_epoch"`
}

// AdvanceSeatFenceInTx stages an adjacent advance, or returns false for an exact
// retry of the current committed fence. An expected epoch of 0 permits an
// adjacent initial advance only on a missing fence. The caller must publish
// staged metadata before acknowledging success, and roll back on any error.
func AdvanceSeatFenceInTx(ctx context.Context, tx *sql.Tx, seatID string, expectedEpoch, nextEpoch int64, moveID string) (advanced bool, err error) {
	if !validSeatFenceID(seatID) || !validSeatFenceID(moveID) {
		return false, fmt.Errorf("%w: exact seat and move IDs are required", ErrSeatFenceUnavailable)
	}
	if expectedEpoch < 0 || expectedEpoch == math.MaxInt64 || nextEpoch != expectedEpoch+1 {
		return false, fmt.Errorf("%w: advance must be adjacent, got %d to %d", ErrSeatFenceEpochMismatch, expectedEpoch, nextEpoch)
	}
	return stageSeatFenceOperationInTx(ctx, tx, seatID, moveID, seatFenceOperation{
		Kind: seatFenceMove, ExpectedEpoch: expectedEpoch, TargetEpoch: nextEpoch,
	})
}

// ProvisionSeatFenceInTx stages initialization or catch-up for a disabled
// namespace. Only a protected caller with the exact pg-zagcom provisioning
// reservation for this seat and target epoch may call it. Expected epoch 0
// requires a missing fence; otherwise the target must strictly exceed the
// exact current epoch. An exact retry of the current committed operation
// returns false without writing. The caller must publish the staged metadata
// in the same transaction before acknowledging success, and roll back on any error.
func ProvisionSeatFenceInTx(ctx context.Context, tx *sql.Tx, seatID string, expectedEpoch, targetEpoch int64, provisioningID string) (bool, error) {
	if !validSeatFenceID(seatID) || !validSeatFenceID(provisioningID) {
		return false, fmt.Errorf("%w: exact seat and provisioning IDs are required", ErrSeatFenceUnavailable)
	}
	if expectedEpoch < 0 || targetEpoch <= expectedEpoch {
		return false, fmt.Errorf("%w: provision must increase the epoch, got %d to %d", ErrSeatFenceEpochMismatch, expectedEpoch, targetEpoch)
	}
	return stageSeatFenceOperationInTx(ctx, tx, seatID, provisioningID, seatFenceOperation{
		Kind: seatFenceProvision, ExpectedEpoch: expectedEpoch, TargetEpoch: targetEpoch,
	})
}

func stageSeatFenceOperationInTx(ctx context.Context, tx *sql.Tx, seatID, operationID string, operation seatFenceOperation) (bool, error) {
	key := seatFenceKey(seatID)
	current, err := readCurrentSeatFenceInTx(ctx, tx, key, seatID)
	missing := err == sql.ErrNoRows
	if err != nil && !missing {
		return false, err
	}
	if missing && operation.ExpectedEpoch != 0 {
		return false, fmt.Errorf("%w: no row for seat %q", ErrSeatFenceUnavailable, seatID)
	}
	replay := !missing && current.Epoch == operation.TargetEpoch && current.MoveID == operationID
	if !missing && !replay && current.Epoch != operation.ExpectedEpoch {
		return false, fmt.Errorf("%w: seat %q has epoch %d, expected %d", ErrSeatFenceEpochMismatch, seatID, current.Epoch, operation.ExpectedEpoch)
	}

	// The seat key has fixed width, so distinct seat/operation pairs cannot
	// alias through concatenation. Moves and provisions share the ID namespace:
	// kind is part of the committed binding, not part of the key.
	operationKey := seatFenceOperationKey(key, operationID)
	binding, err := json.Marshal(operation)
	if err != nil {
		return false, fmt.Errorf("%w: encode %s binding: %w", ErrSeatFenceUnavailable, operation.Kind, err)
	}
	prior, err := readSeatFenceValueInTx(ctx, tx, seatFenceHead, operationKey)
	switch {
	case err == nil && replay && prior == string(binding):
		return false, nil
	case replay && (err == nil || err == sql.ErrNoRows):
		return false, fmt.Errorf("%w: missing or invalid binding for current %s", ErrSeatFenceUnavailable, operation.Kind)
	case err == nil:
		return false, fmt.Errorf("%w: %s ID %q was already used for seat %q", ErrSeatFenceEpochMismatch, operation.Kind, operationID, seatID)
	case err != nil && err != sql.ErrNoRows:
		return false, err
	}

	if err := writeSeatFenceInTx(ctx, tx, key, SeatFence{SeatID: seatID, Epoch: operation.TargetEpoch, MoveID: operationID}, missing); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", operationKey, string(binding)); err != nil {
		return false, fmt.Errorf("%w: insert %s binding: %w", ErrSeatFenceUnavailable, operation.Kind, err)
	}
	return true, nil
}

// TouchSeatFenceInTx fences the caller's mutation against a concurrent move.
// It must run in the same transaction as the exact assignment mutation and its
// receipt, with metadata included in the same Dolt commit. The caller must roll
// back the whole transaction on any error.
func TouchSeatFenceInTx(ctx context.Context, tx *sql.Tx, seatID string, expectedEpoch int64) error {
	if !validSeatFenceID(seatID) {
		return fmt.Errorf("%w: an exact seat ID is required", ErrSeatFenceUnavailable)
	}
	if expectedEpoch <= 0 {
		return fmt.Errorf("%w: touch requires a positive epoch, got %d", ErrSeatFenceEpochMismatch, expectedEpoch)
	}

	key := seatFenceKey(seatID)
	current, err := readCurrentSeatFenceInTx(ctx, tx, key, seatID)
	if err == sql.ErrNoRows {
		return fmt.Errorf("%w: no row for seat %q", ErrSeatFenceUnavailable, seatID)
	}
	if err != nil {
		return err
	}
	if current.Epoch != expectedEpoch {
		return fmt.Errorf("%w: seat %q has epoch %d, expected %d", ErrSeatFenceEpochMismatch, seatID, current.Epoch, expectedEpoch)
	}
	return writeSeatFenceInTx(ctx, tx, key, current, false)
}

// ReadSeatFenceAtCommitInTx reads a fence from a full immutable Dolt commit
// hash, not the working set or a moving ref. Use the same hash for any receipt
// lookup that must be interpreted with this fence.
func ReadSeatFenceAtCommitInTx(ctx context.Context, tx *sql.Tx, seatID, commitHash string) (SeatFence, error) {
	fence, found, err := LookupSeatFenceAtCommitInTx(ctx, tx, seatID, commitHash)
	if err != nil {
		return SeatFence{}, err
	}
	if !found {
		return SeatFence{}, fmt.Errorf("%w: no row for seat %q at commit %s", ErrSeatFenceUnavailable, seatID, commitHash)
	}
	return fence, nil
}

// LookupSeatFenceAtCommitInTx reports an absent row separately from a corrupt
// row or a failed read. Only explicit absence permits an expected epoch of 0.
func LookupSeatFenceAtCommitInTx(ctx context.Context, tx *sql.Tx, seatID, commitHash string) (SeatFence, bool, error) {
	if !validSeatFenceID(seatID) || !seatFenceCommitHash.MatchString(commitHash) {
		return SeatFence{}, false, fmt.Errorf("%w: an exact seat ID and full commit hash are required", ErrSeatFenceUnavailable)
	}
	// nolint:gosec // G201: the validated hash is safe as a literal; AS OF requires a literal.
	query := "SELECT `key`, value FROM metadata AS OF '" + commitHash + "' WHERE `key` = ?"
	value, err := readSeatFenceValueInTx(ctx, tx, query, seatFenceKey(seatID))
	if err == sql.ErrNoRows {
		return SeatFence{}, false, nil
	}
	if err != nil {
		return SeatFence{}, false, err
	}
	fence, err := decodeSeatFence(value, seatID)
	return fence, err == nil, err
}

// ReadSeatFenceProvisionReplayEpochAtCommitInTx recovers the original expected
// epoch for a provision retry. The caller must supply the current fence read
// at this same commit, and only call when its ID and epoch match the request.
func ReadSeatFenceProvisionReplayEpochAtCommitInTx(ctx context.Context, tx *sql.Tx, current SeatFence, commitHash string) (int64, error) {
	if current.Epoch <= 0 {
		return 0, fmt.Errorf("%w: exact provision coordinates and full commit hash required", ErrSeatFenceUnavailable)
	}
	binding, err := readSeatFenceProvisionBindingAtCommitInTx(ctx, tx, current.SeatID, current.MoveID, commitHash)
	if err != nil {
		return 0, err
	}
	if binding.TargetEpoch != current.Epoch {
		return 0, fmt.Errorf("%w: invalid binding for current provision", ErrSeatFenceUnavailable)
	}
	return binding.ExpectedEpoch, nil
}

// ReadProvisionedSeatFenceAtCommitInTx reads the exact provision operation
// binding at an immutable commit, independently of the current seat fence.
func ReadProvisionedSeatFenceAtCommitInTx(ctx context.Context, tx *sql.Tx, seatID, provisioningID, commitHash string) (SeatFence, error) {
	binding, err := readSeatFenceProvisionBindingAtCommitInTx(ctx, tx, seatID, provisioningID, commitHash)
	if err != nil {
		return SeatFence{}, err
	}
	return SeatFence{SeatID: seatID, Epoch: binding.TargetEpoch, MoveID: provisioningID}, nil
}

func readSeatFenceProvisionBindingAtCommitInTx(ctx context.Context, tx *sql.Tx, seatID, provisioningID, commitHash string) (seatFenceOperation, error) {
	if !validSeatFenceID(seatID) || !validSeatFenceID(provisioningID) || !seatFenceCommitHash.MatchString(commitHash) {
		return seatFenceOperation{}, fmt.Errorf("%w: exact provision coordinates and full commit hash required", ErrSeatFenceUnavailable)
	}
	// nolint:gosec // G201: the validated hash is safe as a literal; AS OF requires a literal.
	query := "SELECT `key`, value FROM metadata AS OF '" + commitHash + "' WHERE `key` = ?"
	value, err := readSeatFenceValueInTx(ctx, tx, query, seatFenceOperationKey(seatFenceKey(seatID), provisioningID))
	if err == sql.ErrNoRows {
		return seatFenceOperation{}, fmt.Errorf("%w: no provision binding", ErrSeatFenceUnavailable)
	}
	if err != nil {
		return seatFenceOperation{}, err
	}
	var binding seatFenceOperation
	if err := json.Unmarshal([]byte(value), &binding); err != nil {
		return seatFenceOperation{}, fmt.Errorf("%w: decode provision binding: %w", ErrSeatFenceUnavailable, err)
	}
	canonical, err := json.Marshal(binding)
	if err != nil || string(canonical) != value || binding.Kind != seatFenceProvision ||
		binding.ExpectedEpoch < 0 || binding.ExpectedEpoch >= binding.TargetEpoch {
		return seatFenceOperation{}, fmt.Errorf("%w: invalid provision binding", ErrSeatFenceUnavailable)
	}
	return binding, nil
}

func validSeatFenceID(id string) bool {
	return id != "" && id == strings.TrimSpace(id) && utf8.ValidString(id)
}

func seatFenceKey(seatID string) string {
	return fmt.Sprintf("%s%x", seatFencePrefix, sha256.Sum256([]byte(seatID)))
}

func seatFenceOperationKey(key, operationID string) string {
	return fmt.Sprintf("%s%x", seatFenceOperationPrefix, sha256.Sum256([]byte(key+operationID)))
}

// Compare the transaction's working row with its committed row before accepting
// either a mutation or replay. A dirty working row cannot represent authority.
// Only absence from both views allows provisioning.
func readCurrentSeatFenceInTx(ctx context.Context, tx *sql.Tx, key, seatID string) (SeatFence, error) {
	working, err := readSeatFenceValueInTx(ctx, tx, seatFenceWorking, key)
	if err != nil && err != sql.ErrNoRows {
		return SeatFence{}, err
	}
	committed, committedErr := readSeatFenceValueInTx(ctx, tx, seatFenceHead, key)
	if committedErr != nil && committedErr != sql.ErrNoRows {
		return SeatFence{}, committedErr
	}
	if err != committedErr || working != committed {
		return SeatFence{}, fmt.Errorf("%w: working and committed fences differ for seat %q", ErrSeatFenceUnavailable, seatID)
	}
	if committedErr != nil {
		return SeatFence{}, committedErr
	}
	return decodeSeatFence(committed, seatID)
}

func readSeatFenceValueInTx(ctx context.Context, tx *sql.Tx, query, key string) (string, error) {
	var storedKey, value string
	err := tx.QueryRowContext(ctx, query, key).Scan(&storedKey, &value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", sql.ErrNoRows
	}
	if err != nil {
		return "", fmt.Errorf("%w: read fence metadata: %w", ErrSeatFenceUnavailable, err)
	}
	if storedKey != key {
		return "", fmt.Errorf("%w: metadata key did not match exactly", ErrSeatFenceUnavailable)
	}
	return value, nil
}

func decodeSeatFence(value, seatID string) (SeatFence, error) {
	var record seatFenceRecord
	if err := json.Unmarshal([]byte(value), &record); err != nil {
		return SeatFence{}, fmt.Errorf("%w: decode fence: %w", ErrSeatFenceUnavailable, err)
	}
	canonical, err := json.Marshal(record)
	if err != nil || string(canonical) != value {
		return SeatFence{}, fmt.Errorf("%w: noncanonical fence record", ErrSeatFenceUnavailable)
	}
	nonce, err := uuid.Parse(record.WriteID)
	if !utf8.ValidString(value) || record.SeatID != seatID || record.Epoch <= 0 || !validSeatFenceID(record.MoveID) ||
		err != nil || nonce.Version() != 4 || nonce.Variant() != uuid.RFC4122 || record.WriteID != nonce.String() {
		return SeatFence{}, fmt.Errorf("%w: invalid fence record for seat %q", ErrSeatFenceUnavailable, seatID)
	}
	return record.SeatFence, nil
}

func writeSeatFenceInTx(ctx context.Context, tx *sql.Tx, key string, fence SeatFence, insert bool) error {
	// Dolt can merge identical writes; every mutation must write a fresh value
	// even when two operations touch a fence at the same epoch.
	nonce, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("%w: generate fence write ID: %w", ErrSeatFenceUnavailable, err)
	}
	value, err := json.Marshal(seatFenceRecord{SeatFence: fence, WriteID: nonce.String()})
	if err != nil {
		return fmt.Errorf("%w: encode fence: %w", ErrSeatFenceUnavailable, err)
	}
	var result sql.Result
	if insert {
		result, err = tx.ExecContext(ctx, "INSERT INTO metadata (`key`, value) VALUES (?, ?)", key, string(value))
	} else {
		result, err = tx.ExecContext(ctx, "UPDATE metadata SET value = ? WHERE `key` = ?", string(value), key)
	}
	if err != nil {
		return fmt.Errorf("%w: write fence: %w", ErrSeatFenceUnavailable, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("%w: count fence writes: %w", ErrSeatFenceUnavailable, err)
	}
	if affected != 1 {
		return fmt.Errorf("%w: expected one fence write, got %d", ErrSeatFenceUnavailable, affected)
	}
	return nil
}
