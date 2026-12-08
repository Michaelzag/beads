package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/steveyegge/beads/internal/debug"
	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/eventledger"
)

// eventLedgerStore is the narrow capability these commands need from the
// active store. Only the Dolt sql-server store provides it.
type eventLedgerStore interface {
	InitEventLedger(context.Context) (eventledger.Status, error)
	EventLedgerStatus(context.Context) (eventledger.Status, error)
	CatchUpEventLedger(context.Context, eventledger.Options) (eventledger.Result, error)
	FollowEventLedger(context.Context, time.Duration, eventledger.Options, func(eventledger.Result, error)) error
}

type eventLedgerNotifier interface {
	NotifyEventLedger(context.Context) (eventledger.Result, error)
}

const eventLedgerNotifyTimeout = 10 * time.Second

var (
	eventLedgerBatchSize int
	eventLedgerInterval  time.Duration
)

var eventLedgerCmd = &cobra.Command{
	Use:     "event-ledger",
	GroupID: "maint",
	Short:   "Maintain the committed source event publication ledger",
	Long: `Maintain the committed event publication ledger on the bd-event-ledger branch.

The ledger records every recoverable native event addition published on main,
in first-parent publication order and UUID order within a publication, with
explicit gap entries wherever coverage cannot be proven. Readers read only
committed ledger snapshots.

  init      create the ledger branch with a fresh identity (idempotent)
  catch-up  finish any pending capture plan and capture main since the last boundary
  follow    run catch-up continuously; the recovery authority for all publications
  status    show the committed ledger checkpoint

After publishing, successful bd writes also apply at most one small,
non-blocking batch of a capture plan the follower has already committed. That
is only an accelerator and never captures by itself: run 'follow' (or
'catch-up') to capture every publication, including writes made outside bd.`,
}

var eventLedgerInitCmd = &cobra.Command{
	Use:   "init",
	Short: "Create the event ledger branch",
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, _ []string) {
		st, err := requireEventLedgerStore().InitEventLedger(rootCtx)
		if err != nil {
			FatalError("event ledger init: %v", err)
		}
		printEventLedgerStatus(st)
	},
}

var eventLedgerStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show the committed event ledger checkpoint",
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, _ []string) {
		st, err := requireEventLedgerStore().EventLedgerStatus(rootCtx)
		if err != nil {
			FatalError("event ledger status: %v", err)
		}
		printEventLedgerStatus(st)
	},
}

var eventLedgerCatchUpCmd = &cobra.Command{
	Use:   "catch-up",
	Short: "Capture main publications into the event ledger",
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, _ []string) {
		res, err := requireEventLedgerStore().CatchUpEventLedger(rootCtx, eventledger.Options{BatchSize: eventLedgerBatchSize})
		if err != nil {
			FatalError("event ledger catch-up: %v", err)
		}
		printEventLedgerResult(res)
	},
}

var eventLedgerFollowCmd = &cobra.Command{
	Use:   "follow",
	Short: "Continuously capture main publications into the event ledger",
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, _ []string) {
		if eventLedgerInterval <= 0 {
			FatalError("event ledger follow: --interval must be positive")
		}
		err := requireEventLedgerStore().FollowEventLedger(rootCtx, eventLedgerInterval, eventledger.Options{BatchSize: eventLedgerBatchSize},
			func(res eventledger.Result, err error) {
				if err != nil {
					fmt.Fprintf(os.Stderr, "event ledger follow: %v\n", err)
					return
				}
				if res.Captured || res.Batches > 0 {
					printEventLedgerResult(res)
				}
			})
		if err != nil && rootCtx.Err() == nil {
			FatalError("event ledger follow: %v", err)
		}
	},
}

func requireEventLedgerStore() eventLedgerStore {
	s, ok := storage.UnwrapStore(getStore()).(eventLedgerStore)
	if !ok {
		FatalError("the event ledger requires a Dolt sql-server store")
	}
	return s
}

func printEventLedgerStatus(st eventledger.Status) {
	if jsonOutput {
		outputJSON(st)
		return
	}
	if !st.Initialized {
		fmt.Println("event ledger: not initialized")
		return
	}
	fmt.Printf("ledger %s (format %d) head %s\n", st.LedgerID, st.Format, st.Head)
	fmt.Printf("  last seq %d entry %s\n", st.LastSeq, st.LastEntryID)
	fmt.Printf("  through %s, capture boundary %s, history gap %v\n", orDash(st.ThroughCommit), orDash(st.CaptureBoundary), st.HistoryGap)
	if st.PlanItems > 0 {
		fmt.Printf("  pending plan %d/%d (certified marker %v, publication in progress %v)\n", st.PlanPos, st.PlanItems, st.PlanVerified, st.PublicationInProgress)
	}
}

func printEventLedgerResult(res eventledger.Result) {
	if jsonOutput {
		outputJSON(res)
		return
	}
	fmt.Printf("event ledger: %d publications, %d events, %d notices in %d batches; seq %d through %s",
		res.Publications, res.Events, res.Notices, res.Batches, res.Status.LastSeq, orDash(res.Status.ThroughCommit))
	if res.Gap {
		fmt.Print("; history gap recorded")
	}
	if res.PlanPending {
		fmt.Print("; plan pending")
	}
	fmt.Println()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// maybeNotifyEventLedger runs after a successful write command's publication
// is complete. It never blocks on the indexer lock or an initial backfill,
// and its failure is never reported as a failed write: the follower
// recovers anything it did not capture.
func maybeNotifyEventLedger(ctx context.Context) {
	n, ok := storage.UnwrapStore(getStore()).(eventLedgerNotifier)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, eventLedgerNotifyTimeout)
	defer cancel()
	res, err := n.NotifyEventLedger(ctx)
	switch {
	case err != nil:
		debug.Logf("event ledger: post-publication catch-up deferred to the follower: %v\n", err)
	case res.Skipped != "":
		debug.Logf("event ledger: post-publication catch-up skipped: %s\n", res.Skipped)
	}
}

func init() {
	for _, c := range []*cobra.Command{eventLedgerCatchUpCmd, eventLedgerFollowCmd} {
		c.Flags().IntVar(&eventLedgerBatchSize, "batch-size", 200, "capture plan items per ledger commit")
	}
	eventLedgerFollowCmd.Flags().DurationVar(&eventLedgerInterval, "interval", 5*time.Second, "pause between catch-up passes")
	eventLedgerCmd.AddCommand(eventLedgerInitCmd, eventLedgerStatusCmd, eventLedgerCatchUpCmd, eventLedgerFollowCmd)
	rootCmd.AddCommand(eventLedgerCmd)
}
