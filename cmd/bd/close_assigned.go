package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/issueops"
)

var closeAssignedReceipt storage.CloseClaimReceipt

var closeAssignedCmd = &cobra.Command{
	Use:          "close-assigned ID --operation-id seat-close:HEX --reason REASON [--expected-acceptance-digest sha256:HEX --expected-repo-labels-digest sha256:HEX] [--receipt-only]",
	GroupID:      "issues",
	Short:        "Conditionally close an issue assigned to the process actor",
	Hidden:       true,
	SilenceUsage: true,
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.ExactArgs(1)(cmd, args); err != nil {
			return err
		}
		if cmd.Flags().Changed("actor") {
			return fmt.Errorf("close-assigned takes its actor from BEADS_ACTOR, not --actor")
		}
		if strings.TrimSpace(os.Getenv("BEADS_ACTOR")) == "" {
			return fmt.Errorf("close-assigned requires a nonblank BEADS_ACTOR")
		}
		mode := closeAssignedMode(cmd)
		intent := conditionalCloseIntentFromFlags(cmd, args[0])
		if mode == storage.CloseAssignedLookup && intent.ExpectedAcceptanceDigest == "" && intent.ExpectedRepoLabelsDigest == "" &&
			(cmd.Flags().Changed("expected-acceptance-digest") || cmd.Flags().Changed("expected-repo-labels-digest")) {
			return fmt.Errorf("receipt lookup requires two valid digests or both digest flags omitted")
		}
		return issueops.ValidateCloseAssignedIntent(intent, mode)
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		mode := closeAssignedMode(cmd)
		if !mode.IsLookup() {
			CheckReadonly("close-assigned")
		}
		closer, ok := storage.UnwrapStore(store).(storage.CloseClaimStore)
		if !ok {
			return fmt.Errorf("configured store does not support close-assigned")
		}
		receipt, err := closer.CloseClaim(rootCtx, conditionalCloseIntentFromFlags(cmd, args[0]), os.Getenv("BEADS_ACTOR"), mode, checkConditionalCloseGate)
		if err != nil {
			return fmt.Errorf("closing assigned issue %s: %w", args[0], err)
		}
		closeAssignedReceipt = receipt
		return nil
	},
	PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
		cmd.Root().PersistentPostRun(cmd, args)
		return outputConditionalCloseReceipt(cmd, closeAssignedReceipt)
	},
}

func closeAssignedMode(cmd *cobra.Command) storage.CloseClaimMode {
	if lookup, _ := cmd.Flags().GetBool("receipt-only"); lookup {
		return storage.CloseAssignedLookup
	}
	return storage.CloseAssignedExecute
}

func init() {
	closeAssignedCmd.Flags().String("expected-acceptance-digest", "", "Digest of the exact acceptance text (required for mutation)")
	closeAssignedCmd.Flags().String("expected-repo-labels-digest", "", "Digest of the exact repo labels (required for mutation)")
	closeAssignedCmd.Flags().String("operation-id", "", "Seat close operation ID (required)")
	closeAssignedCmd.Flags().String("reason", "", "Close reason (required)")
	closeAssignedCmd.Flags().Bool("receipt-only", false, "Look up a committed close receipt without writing")
	rootCmd.AddCommand(closeAssignedCmd)
}
