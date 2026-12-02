package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/steveyegge/beads/internal/storage"
)

var claimAssignedCmd = &cobra.Command{
	Use:          "claim-assigned <exact-id>",
	GroupID:      "issues",
	Short:        "Claim an issue already assigned to the current actor",
	Hidden:       true,
	SilenceUsage: true,
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.ExactArgs(1)(cmd, args); err != nil {
			return err
		}
		if id := strings.TrimSpace(args[0]); id == "" || id != args[0] {
			return fmt.Errorf("a full issue ID without surrounding whitespace is required")
		}
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		CheckReadonly("claim-assigned")
		if actor == "" {
			return fmt.Errorf("claim-assigned requires a nonempty actor")
		}
		claimer, ok := storage.UnwrapStore(store).(interface {
			ClaimAssignedIssue(ctx context.Context, id, actor string) (bool, error)
		})
		if !ok {
			return fmt.Errorf("configured store does not support claim-assigned")
		}
		changed, err := claimer.ClaimAssignedIssue(rootCtx, args[0], actor)
		if err != nil {
			return fmt.Errorf("claiming %s: %w", args[0], err)
		}
		commandDidWrite.Store(changed)
		return nil
	},
}

func init() {
	rootCmd.AddCommand(claimAssignedCmd)
}
