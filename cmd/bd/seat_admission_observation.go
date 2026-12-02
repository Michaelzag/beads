package main

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/steveyegge/beads/internal/storage/issueops"
)

const seatObservationKeyEnv = "ATLAS_SEAT_OBSERVATION_KEY_FILE"

type seatMissObservation struct {
	PayloadHex   string `json:"payload_hex"`
	SignatureHex string `json:"signature_hex"`
}

// Match the durable admission shape, not the tracker intent wire. In
// particular, claims carry an explicit null audit, and both operations
// include the durable assignee_slug.
type seatMissAdmission struct {
	ProjectKey       string                      `json:"project_key"`
	SeatID           string                      `json:"seat_id"`
	RequestID        string                      `json:"request_id"`
	TrackerNamespace string                      `json:"tracker_namespace"`
	DeviceID         string                      `json:"device_id"`
	Epoch            int64                       `json:"epoch"`
	RuntimeBindingID string                      `json:"runtime_binding_id"`
	SessionID        string                      `json:"session_id"`
	Generation       int64                       `json:"generation"`
	Operation        issueops.SeatOperation      `json:"operation"`
	WorkItemID       string                      `json:"work_item_id"`
	BodySHA256       string                      `json:"body_sha256"`
	DeliveryAudit    *issueops.SeatDeliveryAudit `json:"delivery_audit"`
	Assignee         string                      `json:"assignee_slug"`
}

type seatMissFence struct {
	TrackerNamespace string `json:"tracker_namespace"`
	Epoch            int64  `json:"epoch"`
	MoveID           string `json:"move_id"`
}

// The only caller is the protected seat-admission read path, after validating
// the typed miss returned by the immutable receipt-and-fence lookup.
func sealSeatAdmissionMiss(intent issueops.SeatOperationIntent, result issueops.SeatOperationReadResult, keyFile string) (*seatMissObservation, error) {
	seed, err := readSeatObservationSeed(keyFile)
	if err != nil {
		return nil, err
	}
	var audit *issueops.SeatDeliveryAudit
	if intent.Operation == issueops.SeatOperationClose {
		audit = &intent.DeliveryAudit
	}
	payload, err := json.Marshal(struct {
		Version     int               `json:"version"`
		Admission   seatMissAdmission `json:"admission"`
		Disposition string            `json:"disposition"`
		Fence       seatMissFence     `json:"fence"`
	}{
		Version: 1,
		Admission: seatMissAdmission{
			ProjectKey: intent.ProjectKey, SeatID: intent.SeatID, RequestID: intent.RequestID,
			TrackerNamespace: intent.TrackerNamespace, DeviceID: intent.DeviceID, Epoch: intent.Epoch,
			RuntimeBindingID: intent.RuntimeBindingID, SessionID: intent.SessionID, Generation: intent.Generation,
			Operation: intent.Operation, WorkItemID: intent.WorkItemID, BodySHA256: intent.BodySHA256,
			DeliveryAudit: audit, Assignee: intent.Assignee,
		},
		Disposition: "exact_receipt_absent",
		// ReadSeatAdmission checked this namespace and read the observed
		// epoch and move ID at the same immutable HEAD as the receipt miss.
		Fence: seatMissFence{TrackerNamespace: intent.TrackerNamespace, Epoch: result.ObservedEpoch, MoveID: result.MoveID},
	})
	if err != nil {
		return nil, errors.New("seat-admission read: could not encode observation")
	}
	const domain = "atlas-tracker-miss:v1\x00"
	message := make([]byte, 0, len(domain)+len(payload))
	message = append(message, domain...)
	message = append(message, payload...)
	signature := ed25519.Sign(ed25519.NewKeyFromSeed(seed), message)
	return &seatMissObservation{PayloadHex: hex.EncodeToString(payload), SignatureHex: hex.EncodeToString(signature)}, nil
}

func readSeatObservationSeed(path string) ([]byte, error) {
	const size = ed25519.SeedSize
	// Do not wrap file errors, which could disclose the configured path.
	invalid := errors.New("seat-admission read: " + seatObservationKeyEnv + " must name a readable file containing a 32-byte raw Ed25519 seed")
	if path == "" {
		return nil, invalid
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() || info.Size() != size {
		return nil, invalid
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, invalid
	}
	defer file.Close()
	seed, err := io.ReadAll(io.LimitReader(file, size+1))
	if err != nil || len(seed) != size {
		return nil, invalid
	}
	return seed, nil
}
