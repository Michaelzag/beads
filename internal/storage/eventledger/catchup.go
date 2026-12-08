package eventledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const (
	defaultBatchSize = 200
	followerLockWait = 30 * time.Second
	// notifyBatchSize bounds the work a managed writer does after its own
	// publication: one batch, then the rest is left to the follower.
	notifyBatchSize = 50
	markerAttempts  = 3
	planInsertChunk = 500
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
// indexer lock, does nothing until the initial capture has completed (so an
// initial backfill never runs on a writer's path), and applies at most one
// batch. Its failure never means the writer's publication failed: the
// follower's CatchUp recovers everything it did not do.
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

func run(ctx context.Context, db *sql.DB, database string, opts Options, notify bool) (Result, error) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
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
		if committed.CaptureBoundary == "" {
			res.Skipped = "initial capture not complete"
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
			if res.Captured || (notify && res.Batches > 0) {
				break
			}
			quiet, err := unchanged(ctx, s.conn, st)
			if err != nil {
				return res, err
			}
			if quiet {
				break
			}
			if err := capture(ctx, s.conn, &st); err != nil {
				return res, err
			}
			res.Captured = true
			continue
		}
		counts, err := applyBatch(ctx, s.conn, &st, opts.BatchSize)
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

// unchanged proves, from one reflog snapshot, that main has not moved since
// the completed boundary, so no marker or plan commit is needed.
func unchanged(ctx context.Context, q querier, st state) (bool, error) {
	if st.boundary == "" {
		return false, nil
	}
	rows, err := readReflog(ctx, q)
	if err != nil {
		return false, err
	}
	if _, err := analyzeWindow(rows, st.boundary, ""); !errors.Is(err, errNoChange) {
		return false, nil
	}
	var head string
	if err := q.QueryRowContext(ctx, "SELECT DOLT_HASHOF(?)", SourceBranch).Scan(&head); err != nil {
		return false, fmt.Errorf("event ledger: read %s head: %w", SourceBranch, err)
	}
	return head == st.through, nil
}

// capture commits a fresh unique marker on the ledger branch, reads one
// ordered reflog snapshot, and commits the exact plan for the interval
// between the completed boundary and that marker before any of it is
// applied.
func capture(ctx context.Context, conn *sql.Conn, st *state) error {
	for range markerAttempts {
		if _, err := conn.ExecContext(ctx, "UPDATE ledger_capture SET marker_id = ? WHERE id = 1", uuid.NewString()); err != nil {
			return fmt.Errorf("event ledger: write capture marker: %w", err)
		}
		marker, err := commit(ctx, conn, "event ledger: capture marker")
		if err != nil {
			return err
		}
		rows, err := readReflog(ctx, conn)
		if err != nil {
			return err
		}
		w, err := analyzeWindow(rows, st.boundary, marker)
		if errors.Is(err, errMarkerUncertified) {
			continue
		}
		if err != nil {
			return err
		}
		items, err := buildPlan(ctx, conn, st.through, st.lastOrdinal > 0, w, st.boundary)
		if err != nil {
			return err
		}
		return persistPlan(ctx, conn, st, marker, items)
	}
	return fmt.Errorf("event ledger: capture marker transition not observable after %d attempts", markerAttempts)
}

func persistPlan(ctx context.Context, conn *sql.Conn, st *state, marker string, items []planItem) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_plan"); err != nil {
		return fmt.Errorf("event ledger: clear plan: %w", err)
	}
	msg := fmt.Sprintf("event ledger: capture boundary %s, no new publications", marker)
	if len(items) == 0 {
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_checkpoint SET capture_boundary = ? WHERE id = 1", marker); err != nil {
			return fmt.Errorf("event ledger: advance boundary: %w", err)
		}
	} else {
		for start := 0; start < len(items); start += planInsertChunk {
			chunk := items[start:min(start+planInsertChunk, len(items))]
			q := "INSERT INTO ledger_plan (pos, kind, commit_hash, parent_hash, note) VALUES "
			args := make([]any, 0, 5*len(chunk))
			for i, it := range chunk {
				if i > 0 {
					q += ", "
				}
				q += "(?, ?, ?, ?, ?)"
				args = append(args, it.Pos, it.Kind, nullString(it.Commit), nullString(it.Parent), nullString(it.Note))
			}
			if _, err := tx.ExecContext(ctx, q, args...); err != nil {
				return fmt.Errorf("event ledger: write plan: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_capture SET plan_boundary = ?, plan_items = ?, plan_pos = 0 WHERE id = 1", marker, len(items)); err != nil {
			return fmt.Errorf("event ledger: record plan: %w", err)
		}
		msg = fmt.Sprintf("event ledger: capture plan for boundary %s (%d items)", marker, len(items))
	}
	if err := injectFault("before-plan-commit"); err != nil {
		return err
	}
	if _, err := commit(ctx, tx, msg); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("event ledger: commit plan: %w", err)
	}
	if len(items) == 0 {
		st.boundary = marker
	} else {
		st.planBoundary, st.planItems, st.planPos = marker, int64(len(items)), 0
	}
	return nil
}
