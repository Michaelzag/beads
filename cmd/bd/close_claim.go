package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/types"
)

var closeClaimReceipt storage.CloseClaimReceipt

var closeClaimCmd = &cobra.Command{
	Use:          "close-claim ID --expected-assignee HOLDER --expected-acceptance-digest sha256:HEX --expected-repo-labels-digest sha256:HEX --operation-id tracker-close:HEX --reason REASON [--receipt-only | --refuse-if-missing]",
	GroupID:      "issues",
	Short:        "Conditionally close a tracker claim and record its outcome",
	Hidden:       true,
	SilenceUsage: true,
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.ExactArgs(1)(cmd, args); err != nil {
			return err
		}
		return issueops.ValidateCloseClaimIntent(closeClaimIntentFromFlags(cmd, args[0]))
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		receiptOnly, _ := cmd.Flags().GetBool("receipt-only")
		refuseIfMissing, _ := cmd.Flags().GetBool("refuse-if-missing")
		mode := storage.CloseClaimExecute
		if receiptOnly {
			mode = storage.CloseClaimLookup
		} else {
			CheckReadonly("close-claim")
			if refuseIfMissing {
				mode = storage.CloseClaimRefuseIfMissing
			}
		}
		closer, ok := storage.UnwrapStore(store).(storage.CloseClaimStore)
		if !ok {
			return fmt.Errorf("configured store does not support close-claim")
		}

		receipt, err := closer.CloseClaim(rootCtx, closeClaimIntentFromFlags(cmd, args[0]), actor, mode, checkConditionalCloseGate)
		if err != nil {
			return fmt.Errorf("closing claim on %s: %w", args[0], err)
		}
		closeClaimReceipt = receipt
		return nil
	},
	PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
		// The store already committed any new receipt. Finish root cleanup
		// before emitting an outcome, including a refusal or missing lookup.
		cmd.Root().PersistentPostRun(cmd, args)
		return outputConditionalCloseReceipt(cmd, closeClaimReceipt)
	},
}

func isConditionalCloseCommand(name string) bool {
	return name == "close-claim" || name == "close-assigned"
}

// Check the in-transaction issue without allowing workflow discovery to update
// await_id on a separate connection.
func checkConditionalCloseGate(issue *types.Issue) error {
	if !isMachineCheckableGate(issue) {
		return nil
	}
	var resolved bool
	var reason string
	var err error
	switch {
	case strings.HasPrefix(issue.AwaitType, "gh:run"):
		resolved, _, reason, err = checkGHRunWithErrors(issue, false, true)
	case strings.HasPrefix(issue.AwaitType, "gh:pr"):
		resolved, _, reason, err = checkGHPRWithErrors(issue, true)
	case issue.AwaitType == "timer":
		resolved, _, reason, err = checkTimer(issue, time.Now())
	case issue.AwaitType == "bead":
		return fmt.Errorf("cross-rig bead gate %q cannot be checked", issue.AwaitID)
	}
	if err != nil {
		return fmt.Errorf("could not evaluate gate condition: %w", err)
	}
	if !resolved {
		return fmt.Errorf("%w: gate condition not satisfied: %s (use --force to override)", issueops.ErrCloseClaimGateUnsatisfied, reason)
	}
	return nil
}

func outputConditionalCloseReceipt(cmd *cobra.Command, receipt storage.CloseClaimReceipt) error {
	if jsonOutput {
		outputJSONRaw(receipt)
		return nil
	}
	if receipt.Reason != "" {
		_, err := fmt.Fprintf(cmd.OutOrStdout(), "%s: %s (%s)\n", receipt.WorkItemID, receipt.Outcome, receipt.Reason)
		return err
	}
	_, err := fmt.Fprintf(cmd.OutOrStdout(), "%s: %s\n", receipt.WorkItemID, receipt.Outcome)
	return err
}

func closeClaimIntentFromFlags(cmd *cobra.Command, id string) storage.CloseClaimIntent {
	intent := conditionalCloseIntentFromFlags(cmd, id)
	intent.ExpectedAssignee, _ = cmd.Flags().GetString("expected-assignee")
	return intent
}

func conditionalCloseIntentFromFlags(cmd *cobra.Command, id string) storage.CloseClaimIntent {
	acceptance, _ := cmd.Flags().GetString("expected-acceptance-digest")
	repoLabels, _ := cmd.Flags().GetString("expected-repo-labels-digest")
	operationID, _ := cmd.Flags().GetString("operation-id")
	reason, _ := cmd.Flags().GetString("reason")
	return storage.CloseClaimIntent{
		WorkItemID:               id,
		ExpectedAcceptanceDigest: acceptance,
		ExpectedRepoLabelsDigest: repoLabels,
		OperationID:              operationID,
		CloseReason:              reason,
	}
}

func init() {
	closeClaimCmd.Flags().String("expected-assignee", "", "Exact expected assignee (required)")
	closeClaimCmd.Flags().String("expected-acceptance-digest", "", "Digest of the exact expected acceptance text (required)")
	closeClaimCmd.Flags().String("expected-repo-labels-digest", "", "Digest of the exact expected repo labels (required)")
	closeClaimCmd.Flags().String("operation-id", "", "Tracker close operation ID (required)")
	closeClaimCmd.Flags().String("reason", "", "Canonical tracker handoff reason (required)")
	closeClaimCmd.Flags().Bool("receipt-only", false, "Look up a committed close receipt without writing")
	closeClaimCmd.Flags().Bool("refuse-if-missing", false, "Record a terminal policy refusal if no committed receipt exists")
	closeClaimCmd.MarkFlagsMutuallyExclusive("receipt-only", "refuse-if-missing")
	rootCmd.AddCommand(closeClaimCmd)
}
