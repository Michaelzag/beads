package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/spf13/cobra"
	"github.com/steveyegge/beads/internal/storage/issueops"
)

// seatReceiptHistoryStore is the local store surface for receipt history facts.
type seatReceiptHistoryStore interface {
	ReadSeatReceiptHistory(ctx context.Context, workItemID, receiptID string) (issueops.SeatReceiptHistory, error)
}

type seatReceiptHistoryRequest struct {
	workItemID, receiptID string
}

// seatReceiptHistoryResponse is available with every fact, or unavailable
// with only its reason and the request coordinates.
type seatReceiptHistoryResponse struct {
	Status     string                            `json:"status"`
	Reason     issueops.SeatReceiptHistoryReason `json:"reason,omitempty"`
	WorkItemID string                            `json:"work_item_id"`
	ReceiptID  string                            `json:"receipt_id"`
	*issueops.SeatReceiptHistory
}

func seatReceiptHistoryUnavailableResponse() seatReceiptHistoryResponse {
	return seatReceiptHistoryResponse{
		Status: "unavailable", Reason: issueops.SeatReceiptHistoryQueryFailed,
		WorkItemID: seatReceiptHistoryInput.workItemID, ReceiptID: seatReceiptHistoryInput.receiptID,
	}
}

var (
	// Decoded during argument validation, before any store is opened.
	seatReceiptHistoryInput seatReceiptHistoryRequest

	// Emitted only after root cleanup; an unavailable result exits nonzero.
	seatReceiptHistoryOutput seatReceiptHistoryResponse
	seatReceiptHistoryErr    error
)

var seatReceiptHistoryCmd = &cobra.Command{
	Use:          "seat-receipt-history",
	GroupID:      "issues",
	Short:        "Report the committed history of one acquired seat claim receipt from stdin",
	Hidden:       true,
	SilenceUsage: true,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 0 {
			return fmt.Errorf("seat-receipt-history takes no arguments")
		}
		raw, err := readSeatWire(cmd.InOrStdin())
		if err != nil {
			return err
		}
		req, err := decodeSeatReceiptHistory(raw)
		if err != nil {
			return err
		}
		seatReceiptHistoryInput = req
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		req := seatReceiptHistoryInput
		seatReceiptHistoryErr = nil
		histories, ok := seatLocalStore().(seatReceiptHistoryStore)
		if !ok {
			seatReceiptHistoryOutput = seatReceiptHistoryUnavailableResponse()
			seatReceiptHistoryErr = fmt.Errorf("configured store does not support seat-receipt-history")
			return nil
		}
		out := seatReceiptHistoryResponse{Status: "available", WorkItemID: req.workItemID, ReceiptID: req.receiptID}
		history, err := histories.ReadSeatReceiptHistory(rootCtx, req.workItemID, req.receiptID)
		switch {
		case errors.Is(err, issueops.ErrSeatOperationInvalid):
			return fmt.Errorf("seat-receipt-history: %w", err)
		case err != nil:
			out = seatReceiptHistoryUnavailableResponse()
			var unavailable *issueops.SeatReceiptHistoryError
			if errors.As(err, &unavailable) {
				out.Reason = unavailable.Reason
			}
			seatReceiptHistoryErr = fmt.Errorf("seat-receipt-history: %w", err)
		default:
			out.SeatReceiptHistory = &history
		}
		seatReceiptHistoryOutput = out
		return nil
	},
	PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
		// Finish root cleanup before emitting the typed result.
		cmd.Root().PersistentPostRun(cmd, args)
		outputJSONRaw(seatReceiptHistoryOutput)
		return seatReceiptHistoryErr
	},
}

// decodeSeatReceiptHistory accepts exactly a work item ID and a full seat
// operation receipt ID.
func decodeSeatReceiptHistory(raw []byte) (seatReceiptHistoryRequest, error) {
	var req seatReceiptHistoryRequest
	if err := decodeSeatWireObject(raw, map[string]any{"work_item_id": &req.workItemID, "receipt_id": &req.receiptID}, nil); err != nil {
		return seatReceiptHistoryRequest{}, err
	}
	if !issueops.ValidSeatReceiptHistoryRequest(req.workItemID, req.receiptID) {
		return seatReceiptHistoryRequest{}, fmt.Errorf("%w: work_item_id or receipt_id is malformed", errSeatWire)
	}
	return req, nil
}

func init() {
	rootCmd.AddCommand(seatReceiptHistoryCmd)
}
