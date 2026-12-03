package main

import (
	"errors"
	"fmt"
	"os"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/dolt"
	"github.com/steveyegge/beads/internal/storage/issueops"
)

const ordinaryCloseSnapshotActor = "atlas:ordinary-close-verdict"
const ordinaryCloseSnapshotNotFoundExit = 3

func init() {
	var snapshot issueops.OrdinaryCloseSnapshot
	var absent bool
	rootCmd.AddCommand(&cobra.Command{
		Use:          "ordinary-close-snapshot <exact-bead-id> --readonly --json",
		GroupID:      "issues",
		Short:        "Read tracker inputs for an ordinary close audit (exit 3 if the exact ID is absent)",
		Hidden:       true,
		SilenceUsage: true,
		Args: func(cmd *cobra.Command, args []string) error {
			if err := cobra.ExactArgs(1)(cmd, args); err != nil {
				return err
			}
			if args[0] == "" || !utf8.ValidString(args[0]) {
				return fmt.Errorf("ordinary-close-snapshot requires one exact work item ID")
			}
			processActor, err := seatProcessActor(cmd)
			if err != nil {
				return err
			}
			if processActor != ordinaryCloseSnapshotActor {
				return fmt.Errorf("ordinary-close-snapshot requires BEADS_ACTOR=%s", ordinaryCloseSnapshotActor)
			}
			var unsupported string
			cmd.Flags().Visit(func(flag *pflag.Flag) {
				if unsupported == "" && flag.Name != "readonly" && flag.Name != "json" {
					unsupported = flag.Name
				}
			})
			if unsupported != "" {
				return fmt.Errorf("ordinary-close-snapshot does not accept --%s", unsupported)
			}
			if !cmd.Flags().Changed("readonly") || !readonlyMode || !cmd.Flags().Changed("json") || !jsonOutput {
				return fmt.Errorf("ordinary-close-snapshot requires --readonly and --json")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireResolvedSeatActor(ordinaryCloseSnapshotActor); err != nil {
				return err
			}
			tracker, ok := seatLocalStore().(*dolt.DoltStore)
			if !ok {
				return fmt.Errorf("configured store does not support ordinary-close-snapshot")
			}
			var err error
			snapshot, err = tracker.ReadOrdinaryCloseSnapshot(rootCtx, args[0])
			absent = errors.Is(err, storage.ErrNotFound)
			if err != nil && !absent {
				return fmt.Errorf("ordinary-close-snapshot: %w", err)
			}
			return rootCtx.Err()
		},
		PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
			cmd.Root().PersistentPostRun(cmd, args)
			if absent {
				fmt.Fprintln(cmd.ErrOrStderr(), "ordinary-close-snapshot: exact work item ID not found")
				os.Exit(ordinaryCloseSnapshotNotFoundExit)
			}
			outputJSONRaw(snapshot)
			return nil
		},
	})
}
