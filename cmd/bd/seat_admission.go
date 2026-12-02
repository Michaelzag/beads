package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
)

const (
	// seatFenceActor is the dedicated process identity for every fence
	// command. It never acts for an admission, and no admission actor can
	// move, provision or read a fence.
	seatFenceActor = "atlas:seat-fence"

	// seatWireMaxBytes bounds one stdin request. A receipt is at most 16 KiB.
	seatWireMaxBytes = 64 * 1024
)

var errSeatWire = errors.New("invalid seat wire request")

// seatAdmissionStore is the local store surface for exact seat admissions.
type seatAdmissionStore interface {
	ApplySeatAdmission(ctx context.Context, intent issueops.SeatOperationIntent, conditions issueops.SeatCloseConditions, checkGate func(*types.Issue) error) (issueops.SeatOperationReadResult, error)
	ReadSeatAdmission(ctx context.Context, intent issueops.SeatOperationIntent) (issueops.SeatOperationReadResult, error)
	ReadSeatCloseView(ctx context.Context, intent issueops.SeatOperationIntent) (issueops.SeatCloseView, error)
}

// seatFenceStore is the local store surface for protected fence operations.
type seatFenceStore interface {
	AdvanceSeatFence(ctx context.Context, seatID string, expectedEpoch, nextEpoch int64, moveID string) (issueops.SeatFence, error)
	ReadSeatFence(ctx context.Context, seatID string) (issueops.SeatFence, error)
	ProvisionSeatFence(ctx context.Context, seatID string, targetEpoch int64, provisioningID string) (issueops.SeatFence, error)
	ReadProvisionedSeatFence(ctx context.Context, seatID, provisioningID string) (issueops.SeatFence, error)
}

type seatAdmissionRequest struct {
	intent     issueops.SeatOperationIntent
	conditions issueops.SeatCloseConditions
	keyFile    string // Captured from the invoking environment before workspace setup.
}

type seatAdmissionResponse struct {
	Status      issueops.SeatOperationReadStatus `json:"status"`
	Receipt     *issueops.SeatOperationReceipt   `json:"receipt,omitempty"`
	Observation *seatMissObservation             `json:"observation,omitempty"`
}

type seatFenceRequest struct {
	seatID         string
	expectedEpoch  int64
	nextEpoch      int64
	moveID         string
	provisioningID string
	targetEpoch    int64
}

var (
	// Decoded during argument validation, before any store is opened.
	seatAdmissionInput seatAdmissionRequest
	seatFenceInput     seatFenceRequest

	// Emitted only after a successful store call and root cleanup.
	seatAdmissionOutput seatAdmissionResponse
	seatCloseViewOutput issueops.SeatCloseView
	seatFenceOutput     issueops.SeatFence
)

var seatAdmissionCmd = &cobra.Command{
	Use:          "seat-admission apply|read|close-view",
	GroupID:      "issues",
	Short:        "Apply or read one exact seat-admitted claim or close from stdin",
	Hidden:       true,
	SilenceUsage: true,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 1 || (args[0] != "apply" && args[0] != "read" && args[0] != "close-view") {
			return fmt.Errorf("seat-admission requires exactly one mode: apply, read or close-view")
		}
		processActor, err := seatProcessActor(cmd)
		if err != nil {
			return err
		}
		if processActor == seatFenceActor {
			return fmt.Errorf("seat-admission refuses the %s actor", seatFenceActor)
		}
		raw, err := readSeatWire(cmd.InOrStdin())
		if err != nil {
			return err
		}
		req, err := decodeSeatAdmission(raw, args[0] == "apply")
		if err != nil {
			return err
		}
		if args[0] == "close-view" && req.intent.Operation != issueops.SeatOperationClose {
			return fmt.Errorf("%w: close-view requires a close intent", errSeatWire)
		}
		if req.intent.Assignee != processActor {
			return fmt.Errorf("seat-admission requires BEADS_ACTOR to equal the mapped assignee_slug")
		}
		if args[0] == "read" {
			req.keyFile = os.Getenv(seatObservationKeyEnv)
		}
		seatAdmissionInput = req
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		req := seatAdmissionInput
		if err := requireResolvedSeatActor(req.intent.Assignee); err != nil {
			return err
		}
		apply := args[0] == "apply"
		if apply {
			CheckReadonly("seat-admission apply")
		}
		admissions, ok := seatLocalStore().(seatAdmissionStore)
		if !ok {
			return fmt.Errorf("configured store does not support seat-admission")
		}
		if args[0] == "close-view" {
			view, err := admissions.ReadSeatCloseView(rootCtx, req.intent)
			if err != nil {
				return fmt.Errorf("seat-admission close-view: %w", err)
			}
			seatCloseViewOutput = view
			return nil
		}
		var result issueops.SeatOperationReadResult
		var err error
		if apply {
			result, err = admissions.ApplySeatAdmission(rootCtx, req.intent, req.conditions, checkConditionalCloseGate)
		} else {
			result, err = admissions.ReadSeatAdmission(rootCtx, req.intent)
		}
		if err != nil {
			return fmt.Errorf("seat-admission %s: %w", args[0], err)
		}
		if !validSeatAdmissionResult(req.intent, result) {
			return fmt.Errorf("seat-admission %s: store returned a result that does not match the intent", args[0])
		}
		out := seatAdmissionResponse{Status: result.Status, Receipt: result.Receipt}
		if result.Status == issueops.SeatOperationFencedNotApplied {
			if apply {
				// A mutation response never authorizes a miss. The protected
				// caller must reconcile through the exact read command.
				out.Status = issueops.SeatOperationUnknown
			} else {
				out.Observation, err = sealSeatAdmissionMiss(req.intent, result, req.keyFile)
				if err != nil {
					return err
				}
			}
		}
		seatAdmissionOutput = out
		return nil
	},
	PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
		// Finish root cleanup before emitting the typed result.
		cmd.Root().PersistentPostRun(cmd, args)
		if args[0] == "close-view" {
			outputJSONRaw(seatCloseViewOutput)
			return nil
		}
		outputJSONRaw(seatAdmissionOutput)
		return nil
	},
}

var seatFenceCmd = &cobra.Command{
	Use:          "seat-fence advance|read|provision|provision-read",
	GroupID:      "issues",
	Short:        "Advance, read or provision one seat fence from stdin",
	Hidden:       true,
	SilenceUsage: true,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 1 || (args[0] != "advance" && args[0] != "read" && args[0] != "provision" && args[0] != "provision-read") {
			return fmt.Errorf("seat-fence requires exactly one mode: advance, read, provision or provision-read")
		}
		processActor, err := seatProcessActor(cmd)
		if err != nil {
			return err
		}
		if processActor != seatFenceActor {
			return fmt.Errorf("seat-fence requires BEADS_ACTOR=%s", seatFenceActor)
		}
		raw, err := readSeatWire(cmd.InOrStdin())
		if err != nil {
			return err
		}
		req, err := decodeSeatFence(raw, args[0])
		if err != nil {
			return err
		}
		seatFenceInput = req
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		if err := requireResolvedSeatActor(seatFenceActor); err != nil {
			return err
		}
		mode := args[0]
		mutating := mode == "advance" || mode == "provision"
		if mutating {
			CheckReadonly("seat-fence " + mode)
		}
		fences, ok := seatLocalStore().(seatFenceStore)
		if !ok {
			return fmt.Errorf("configured store does not support seat-fence")
		}
		req := seatFenceInput
		var row, want issueops.SeatFence
		var err error
		switch mode {
		case "advance":
			want = issueops.SeatFence{SeatID: req.seatID, Epoch: req.nextEpoch, MoveID: req.moveID}
			row, err = fences.AdvanceSeatFence(rootCtx, req.seatID, req.expectedEpoch, req.nextEpoch, req.moveID)
		case "provision":
			want = issueops.SeatFence{SeatID: req.seatID, Epoch: req.targetEpoch, MoveID: req.provisioningID}
			row, err = fences.ProvisionSeatFence(rootCtx, req.seatID, req.targetEpoch, req.provisioningID)
		case "provision-read":
			row, err = fences.ReadProvisionedSeatFence(rootCtx, req.seatID, req.provisioningID)
		default:
			row, err = fences.ReadSeatFence(rootCtx, req.seatID)
		}
		if err != nil {
			return fmt.Errorf("seat-fence %s: %w", mode, err)
		}
		if row.SeatID != req.seatID || row.Epoch <= 0 || row.MoveID == "" ||
			(mutating && row != want) || (mode == "provision-read" && row.MoveID != req.provisioningID) {
			return fmt.Errorf("seat-fence %s: store returned a row that does not match the request", mode)
		}
		seatFenceOutput = row
		return nil
	},
	PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
		cmd.Root().PersistentPostRun(cmd, args)
		outputJSONRaw(seatFenceOutput)
		return nil
	},
}

// seatProcessActor returns the literal process BEADS_ACTOR. A --actor flag
// could substitute an inherited identity, so it is refused outright.
func seatProcessActor(cmd *cobra.Command) (string, error) {
	if cmd.Flags().Changed("actor") {
		return "", fmt.Errorf("%s takes its actor from BEADS_ACTOR, not --actor", cmd.Name())
	}
	value := os.Getenv("BEADS_ACTOR")
	if value == "" || !utf8.ValidString(value) {
		return "", fmt.Errorf("%s requires a literal BEADS_ACTOR", cmd.Name())
	}
	return value, nil
}

// requireResolvedSeatActor refuses when startup resolved any identity other
// than the literal BEADS_ACTOR, such as a configured actor override.
func requireResolvedSeatActor(want string) error {
	if os.Getenv("BEADS_ACTOR") != want || getActor() != want {
		return fmt.Errorf("resolved actor does not match the literal BEADS_ACTOR")
	}
	return nil
}

// seatLocalStore returns the unwrapped local store, or nil when the command
// runs against a proxied server or without a store. Callers fail closed.
func seatLocalStore() any {
	if usesProxiedServer() || store == nil {
		return nil
	}
	return storage.UnwrapStore(store)
}

func validSeatAdmissionResult(intent issueops.SeatOperationIntent, result issueops.SeatOperationReadResult) bool {
	switch result.Status {
	case issueops.SeatOperationSettled:
		return result.Receipt != nil && result.Receipt.SeatOperationIntent == intent && result.ObservedEpoch == 0 && result.MoveID == ""
	case issueops.SeatOperationFencedNotApplied:
		return result.Receipt == nil && result.ObservedEpoch > intent.Epoch && result.MoveID != ""
	case issueops.SeatOperationUnknown:
		return result.Receipt == nil && result.ObservedEpoch == 0 && result.MoveID == ""
	}
	return false
}

// readSeatWire reads one bounded, strict UTF-8 request from stdin.
func readSeatWire(r io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, seatWireMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read stdin: %w", errSeatWire, err)
	}
	if len(raw) > seatWireMaxBytes {
		return nil, fmt.Errorf("%w: request exceeds %d bytes", errSeatWire, seatWireMaxBytes)
	}
	if !utf8.Valid(raw) || !validSeatWireUnicodeEscapes(raw) {
		return nil, fmt.Errorf("%w: request is not strict UTF-8", errSeatWire)
	}
	return raw, nil
}

// decodeSeatAdmission decodes the flattened intent. A claim never carries
// delivery_audit or close conditions; a close carries delivery_audit, and
// its apply alone carries all three close conditions.
func decodeSeatAdmission(raw []byte, apply bool) (seatAdmissionRequest, error) {
	var req seatAdmissionRequest
	in := &req.intent
	var audit *json.RawMessage
	var closeReason, acceptanceDigest, labelsDigest *string
	err := decodeSeatWireObject(raw, map[string]any{
		"project_key": &in.ProjectKey, "seat_id": &in.SeatID, "request_id": &in.RequestID,
		"tracker_namespace": &in.TrackerNamespace, "device_id": &in.DeviceID, "epoch": &in.Epoch,
		"runtime_binding_id": &in.RuntimeBindingID, "session_id": &in.SessionID, "generation": &in.Generation,
		"operation": &in.Operation, "work_item_id": &in.WorkItemID, "body_sha256": &in.BodySHA256,
		"assignee_slug": &in.Assignee,
	}, map[string]any{
		"delivery_audit": &audit, "close_reason": &closeReason,
		"expected_acceptance_digest": &acceptanceDigest, "expected_repo_labels_digest": &labelsDigest,
	})
	if err != nil {
		return seatAdmissionRequest{}, err
	}
	if in.Epoch <= 0 || in.Generation <= 0 {
		return seatAdmissionRequest{}, fmt.Errorf("%w: epoch and generation must be positive", errSeatWire)
	}
	conditionCount := 0
	for _, field := range []*string{closeReason, acceptanceDigest, labelsDigest} {
		if field != nil {
			conditionCount++
		}
	}
	switch in.Operation {
	case issueops.SeatOperationClaim:
		if audit != nil || conditionCount != 0 {
			return seatAdmissionRequest{}, fmt.Errorf("%w: a claim carries no delivery_audit or close conditions", errSeatWire)
		}
	case issueops.SeatOperationClose:
		if audit == nil {
			return seatAdmissionRequest{}, fmt.Errorf("%w: a close requires delivery_audit", errSeatWire)
		}
		if in.DeliveryAudit, err = decodeSeatDeliveryAudit(*audit); err != nil {
			return seatAdmissionRequest{}, err
		}
		switch {
		case apply && conditionCount == 3:
			req.conditions = issueops.SeatCloseConditions{
				CloseReason: *closeReason, ExpectedAcceptanceDigest: *acceptanceDigest, ExpectedRepoLabelsDigest: *labelsDigest,
			}
		case apply:
			return seatAdmissionRequest{}, fmt.Errorf("%w: a close apply requires close_reason and both expected digests", errSeatWire)
		case conditionCount != 0:
			return seatAdmissionRequest{}, fmt.Errorf("%w: a read carries no close conditions", errSeatWire)
		}
	default:
		return seatAdmissionRequest{}, fmt.Errorf("%w: operation must be claim or close", errSeatWire)
	}
	return req, nil
}

// decodeSeatDeliveryAudit accepts {"result":"passed"} or
// {"result":"skipped","rationale":"..."} and nothing else.
func decodeSeatDeliveryAudit(raw []byte) (issueops.SeatDeliveryAudit, error) {
	var audit issueops.SeatDeliveryAudit
	var rationale *string
	if err := decodeSeatWireObject(raw, map[string]any{"result": &audit.Result}, map[string]any{"rationale": &rationale}); err != nil {
		return issueops.SeatDeliveryAudit{}, err
	}
	switch {
	case audit.Result == issueops.SeatDeliveryAuditPassed && rationale == nil:
		return audit, nil
	case audit.Result == issueops.SeatDeliveryAuditSkipped && rationale != nil && *rationale != "":
		audit.Rationale = *rationale
		return audit, nil
	}
	return issueops.SeatDeliveryAudit{}, fmt.Errorf("%w: delivery_audit is passed without rationale or skipped with one", errSeatWire)
}

// decodeSeatFence decodes exactly the keys of one fence mode. Advance moves
// one adjacent epoch from an existing fence; only provision initializes.
func decodeSeatFence(raw []byte, mode string) (seatFenceRequest, error) {
	var req seatFenceRequest
	fields := map[string]any{"seat_id": &req.seatID}
	switch mode {
	case "advance":
		fields["expected_epoch"] = &req.expectedEpoch
		fields["next_epoch"] = &req.nextEpoch
		fields["move_id"] = &req.moveID
	case "provision":
		fields["provisioning_id"] = &req.provisioningID
		fields["target_epoch"] = &req.targetEpoch
	case "provision-read":
		fields["provisioning_id"] = &req.provisioningID
	}
	if err := decodeSeatWireObject(raw, fields, nil); err != nil {
		return seatFenceRequest{}, err
	}
	switch {
	case req.seatID == "":
		return seatFenceRequest{}, fmt.Errorf("%w: seat_id is required", errSeatWire)
	case mode == "advance" && (req.expectedEpoch <= 0 || req.nextEpoch != req.expectedEpoch+1 || req.moveID == ""):
		return seatFenceRequest{}, fmt.Errorf("%w: advance requires one adjacent move from a positive epoch", errSeatWire)
	case mode == "provision" && (req.targetEpoch <= 0 || req.provisioningID == ""):
		return seatFenceRequest{}, fmt.Errorf("%w: provision requires a positive target epoch and provisioning_id", errSeatWire)
	case mode == "provision-read" && req.provisioningID == "":
		return seatFenceRequest{}, fmt.Errorf("%w: provision-read requires provisioning_id", errSeatWire)
	}
	return req, nil
}

// decodeSeatWireObject decodes exactly one JSON object. Every required key
// must appear, optional keys may appear, and each appears at most once with a
// non-null value of the destination's type. Unknown keys and trailing data
// are refused.
func decodeSeatWireObject(data []byte, required, optional map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return fmt.Errorf("%w: expected one JSON object", errSeatWire)
	}
	seen := make(map[string]bool, len(required)+len(optional))
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("%w: %w", errSeatWire, err)
		}
		key, _ := tok.(string)
		dst, ok := required[key]
		if !ok {
			dst, ok = optional[key]
		}
		if !ok || seen[key] {
			return fmt.Errorf("%w: unknown or duplicate key %q", errSeatWire, key)
		}
		seen[key] = true
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil || string(value) == "null" {
			return fmt.Errorf("%w: invalid value for %q", errSeatWire, key)
		}
		if err := json.Unmarshal(value, dst); err != nil {
			return fmt.Errorf("%w: invalid value for %q", errSeatWire, key)
		}
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return fmt.Errorf("%w: unterminated object", errSeatWire)
	}
	for key := range required {
		if !seen[key] {
			return fmt.Errorf("%w: missing key %q", errSeatWire, key)
		}
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("%w: trailing data after object", errSeatWire)
	}
	return nil
}

// encoding/json replaces unpaired surrogates with U+FFFD. Refuse them before
// decoding so an invalid escape cannot alias an exact coordinate.
func validSeatWireUnicodeEscapes(data []byte) bool {
	for i := 0; i+1 < len(data); i++ {
		if data[i] != '\\' {
			continue
		}
		i++
		if data[i] != 'u' || i+4 >= len(data) || (data[i+1] != 'd' && data[i+1] != 'D') {
			continue
		}
		high, err := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		if err != nil || high < 0xd800 {
			continue // JSON decoding rejects malformed hexadecimal.
		}
		i += 4
		if high >= 0xdc00 || i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
			return false
		}
		low, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}

func init() {
	rootCmd.AddCommand(seatAdmissionCmd)
	rootCmd.AddCommand(seatFenceCmd)
}
