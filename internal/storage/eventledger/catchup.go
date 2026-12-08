package eventledger

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const (
	defaultBatchSize = 200
	followerLockWait = 30 * time.Second
	// notifyBatchSize and notifyBatchEvents bound the work a managed writer
	// does after its own publication: one small batch of an existing plan.
	notifyBatchSize = 50
)

// Options bound a catch-up run.
type Options struct {
	// BatchSize is the number of plan items per ledger commit (default 200).
	BatchSize int
}

// Result reports one catch-up run.
type Result struct {
	// Skipped names why a notification did nothing; empty when it ran.
	Skipped string
	// Captured reports that a new capture interval was planned.
	Captured bool
	Batches  int
	// Publications, Events and Notices count what this run appended; Gap
	// reports that it recorded a history gap.
	Publications, Events, Notices int
	Gap                           bool
	// PlanPending reports durable plan items left for a later run.
	PlanPending bool
	Status      Status
}

// CatchUp is the recovery authority: it finishes any pending capture plan,
// then captures and applies every main publication since the completed
// boundary. It waits for the indexer lock.
func CatchUp(ctx context.Context, db *sql.DB, database string, opts Options) (Result, error) {
	return run(ctx, db, database, opts, false)
}

// Notify is the managed post-publication accelerator. It never waits for the
// indexer lock and never observes the source or plans a capture: it applies
// at most one small, event-bounded batch of a capture plan the follower has
// already committed, and only after the initial capture has completed. Its
// failure never means the writer's publication failed: the follower's
// CatchUp recovers everything it did not do.
func Notify(ctx context.Context, db *sql.DB, database string) (Result, error) {
	return run(ctx, db, database, Options{BatchSize: notifyBatchSize}, true)
}

// Follow runs CatchUp, pausing interval after each run, until ctx ends.
// report receives every run's outcome; a failed run is retried after
// interval rather than ending the follower.
func Follow(ctx context.Context, db *sql.DB, database string, interval time.Duration, opts Options, report func(Result, error)) error {
	for {
		res, err := CatchUp(ctx, db, database, opts)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if report != nil {
			report(res, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

func notifySkip(st Status) string {
	switch {
	case st.CaptureBoundary == "":
		return "initial capture not complete"
	case st.PlanItems == 0:
		return "no pending capture plan"
	}
	return ""
}

func run(ctx context.Context, db *sql.DB, database string, opts Options, notify bool) (Result, error) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
	}
	budget := followerBatchEvents
	if notify {
		budget = notifyBatchEvents
	}
	var res Result
	s, err := openSession(ctx, db, database)
	if err != nil {
		return res, err
	}
	defer s.close()
	exists, err := s.branchExists(ctx)
	if err != nil {
		return res, err
	}
	if !exists {
		if notify {
			res.Skipped = "ledger not initialized"
			return res, nil
		}
		return res, fmt.Errorf("%w: branch %s does not exist", ErrUnavailable, Branch)
	}
	wait := followerLockWait
	if notify {
		committed, err := readStatus(ctx, s.conn)
		if err != nil {
			return res, err
		}
		if res.Skipped = notifySkip(committed); res.Skipped != "" {
			return res, nil
		}
		wait = 0
	}
	locked, err := s.lock(ctx, wait)
	if err != nil {
		return res, err
	}
	if !locked {
		if notify {
			res.Skipped = "indexer busy"
			return res, nil
		}
		return res, fmt.Errorf("event ledger: indexer lock busy")
	}
	// Under the lock, the committed head must be this database's ledger
	// (metadata, format and producer state) before any working set is
	// discarded: a missing, uncertain or foreign branch is never reset.
	committed, err := readStatus(ctx, s.conn)
	if err != nil {
		return res, err
	}
	if notify {
		if res.Skipped = notifySkip(committed); res.Skipped != "" {
			return res, nil
		}
	}
	if err := s.useLedger(ctx); err != nil {
		return res, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	// Only indexer-owned uncommitted work can be in this working set; a
	// crashed batch is discarded and replayed from the committed plan.
	if _, err := s.conn.ExecContext(ctx, "CALL DOLT_RESET('--hard')"); err != nil {
		return res, fmt.Errorf("event ledger: discard uncommitted ledger work: %w", err)
	}
	st, err := loadState(ctx, s.conn)
	if err != nil {
		return res, err
	}
	// A pending plan is finished first; then one fresh interval is captured
	// and applied, so a single run also covers publications made after an
	// interrupted plan's marker. A notification applies one batch only.
	for {
		if st.planBoundary == "" {
			if notify || res.Captured {
				break
			}
			quiet, prior, err := quietCheck(ctx, s.conn, st)
			if err != nil {
				return res, err
			}
			if quiet {
				break
			}
			if err := capture(ctx, s.conn, &st, prior); err != nil {
				return res, err
			}
			res.Captured = true
			continue
		}
		counts, err := applyBatch(ctx, s.conn, &st, opts.BatchSize, budget)
		if err != nil {
			return res, err
		}
		res.Batches++
		res.Publications += counts.Publications
		res.Events += counts.Events
		res.Notices += counts.Notices
		res.Gap = res.Gap || counts.Gap
		if notify {
			break // the follower applies the rest of the durable plan
		}
	}
	res.PlanPending = st.planBoundary != ""
	res.Status, err = readStatus(ctx, s.conn)
	return res, err
}
