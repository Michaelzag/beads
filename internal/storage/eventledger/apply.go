package eventledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// notifyBatchEvents bounds the native entries a post-publication
// notification commits; followerBatchEvents bounds one follower batch. A
// publication larger than the budget spans batches.
const notifyBatchEvents = 200

var followerBatchEvents = 5000

// fault, set only by tests, interrupts a batch at a named point.
var fault func(point string) error

func injectFault(point string) error {
	if fault == nil {
		return nil
	}
	return fault(point)
}

// state is the indexer's view of the ledger head: public checkpoint plus
// private capture progress.
type state struct {
	through    string
	lastSeq    int64
	lastEntry  string
	historyGap bool
	// The completed capture position: anchor (public capture_boundary) and
	// the main rows after it already captured.
	boundary      string
	boundaryCount int64
	boundaryLast  string
	// The pending plan and the position it ends at.
	planBoundary string
	planCount    int64
	planLast     string
	planItems    int64
	planPos      int64
	// The in-progress publication (plan item planPos+1), if any.
	pubOrdinal  int64
	pubAfter    string
	pubFirstSeq int64
	lastOrdinal int64
	runID       string
	runTip      string
	runDepth    int64
}

func loadState(ctx context.Context, q querier) (state, error) {
	var st state
	var through, boundary, boundaryLast, planBoundary, planLast, pubAfter, runID, runTip sql.NullString
	var planCount, pubOrdinal, pubFirst, runDepth sql.NullInt64
	err := q.QueryRowContext(ctx, `SELECT c.through_commit, c.last_seq, c.last_entry_id, c.capture_boundary, c.history_gap,
  p.boundary_count, p.boundary_last, p.plan_boundary, p.plan_count, p.plan_last, p.plan_items, p.plan_pos,
  p.pub_ordinal, p.pub_after, p.pub_first_seq, p.last_ordinal, p.run_id, p.run_tip, p.run_depth
FROM ledger_checkpoint c, ledger_capture p WHERE c.id = 1 AND p.id = 1`).Scan(
		&through, &st.lastSeq, &st.lastEntry, &boundary, &st.historyGap,
		&st.boundaryCount, &boundaryLast, &planBoundary, &planCount, &planLast, &st.planItems, &st.planPos,
		&pubOrdinal, &pubAfter, &pubFirst, &st.lastOrdinal, &runID, &runTip, &runDepth)
	if err != nil {
		return state{}, fmt.Errorf("%w: read ledger state: %v", ErrUnavailable, err)
	}
	st.through, st.boundary, st.boundaryLast = through.String, boundary.String, boundaryLast.String
	st.planBoundary, st.planCount, st.planLast = planBoundary.String, planCount.Int64, planLast.String
	st.pubOrdinal, st.pubAfter, st.pubFirstSeq = pubOrdinal.Int64, pubAfter.String, pubFirst.Int64
	st.runID, st.runTip, st.runDepth = runID.String, runTip.String, runDepth.Int64
	return st, nil
}

func nullString(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

func nullInt(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: v != 0} }

// batchCounts accumulates what one or more batches appended.
type batchCounts struct {
	Publications, Events, Notices int
	Gap                           bool
}

// itemError identifies the plan item whose source reads failed, so a missing
// commit object can be told apart from a transient failure.
type itemError struct {
	item planItem
	err  error
}

func (e *itemError) Error() string {
	return fmt.Sprintf("plan item %d (%s): %v", e.item.Pos, e.item.Commit, e.err)
}
func (e *itemError) Unwrap() error { return e.err }

// applyBatch commits the next bounded run of plan items, their ledger
// entries, the consumed plan position and the public checkpoint in one
// ledger-branch commit. It commits at most eventBudget native entries; a
// publication that does not fit is continued in later batches. The final
// batch advances the completed capture boundary if the plan's end marker was
// certified.
func applyBatch(ctx context.Context, conn *sql.Conn, st *state, batchSize, eventBudget int) (batchCounts, error) {
	items, err := loadPlan(ctx, conn, st.planPos, batchSize)
	if err != nil {
		return batchCounts{}, err
	}
	unavailable := map[int64]bool{}
	for {
		next, counts, err := tryBatch(ctx, conn, *st, items, unavailable, eventBudget)
		if err == nil {
			*st = next
			return counts, nil
		}
		var ie *itemError
		if !errors.As(err, &ie) || unavailable[ie.item.Pos] {
			return batchCounts{}, err
		}
		missing, probeErr := sourceMissing(ctx, conn, ie.item)
		if probeErr != nil || !missing {
			return batchCounts{}, err
		}
		unavailable[ie.item.Pos] = true
	}
}

func loadPlan(ctx context.Context, q querier, after int64, limit int) ([]planItem, error) {
	rows, err := q.QueryContext(ctx, "SELECT pos, kind, commit_hash, parent_hash, basis, ordinary, note FROM ledger_plan WHERE pos > ? ORDER BY pos LIMIT ?", after, limit)
	if err != nil {
		return nil, fmt.Errorf("event ledger: read capture plan: %w", err)
	}
	defer rows.Close()
	var out []planItem
	for rows.Next() {
		var it planItem
		var c, p, b, n sql.NullString
		if err := rows.Scan(&it.Pos, &it.Kind, &c, &p, &b, &it.Ordinary, &n); err != nil {
			return nil, err
		}
		it.Commit, it.Parent, it.Basis, it.Note = c.String, p.String, b.String, n.String
		out = append(out, it)
	}
	return out, rows.Err()
}

// sourceMissing reports a positively missing commit object. A failed probe
// is an error, never loss.
func sourceMissing(ctx context.Context, q querier, it planItem) (bool, error) {
	for _, h := range []string{it.Commit, it.Parent} {
		if h == "" {
			continue
		}
		ok, err := commitExists(ctx, q, h)
		if err != nil || !ok {
			return !ok && err == nil, err
		}
	}
	return false, nil
}

func tryBatch(ctx context.Context, conn *sql.Conn, st state, items []planItem, unavailable map[int64]bool, eventBudget int) (state, batchCounts, error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return st, batchCounts{}, err
	}
	defer func() { _ = tx.Rollback() }()
	b := &batch{ctx: ctx, tx: tx, st: st, schemas: map[string]schemaInfo{}}
	for _, it := range items {
		if b.counts.Events >= eventBudget {
			break
		}
		done := true
		switch {
		case it.Kind == kindGap:
			err = b.notice(kindGap, it.Note)
		case it.Kind == kindDiscontinuity:
			err = b.notice(kindDiscontinuity, it.Note)
			if it.Commit != "" {
				b.st.through = it.Commit
			}
		case it.Kind == kindAdvance:
			b.st.through = it.Commit
		case it.Kind == kindPublication && unavailable[it.Pos]:
			err = b.unavailable(it)
		case it.Kind == kindPublication:
			done, err = b.publish(it, eventBudget-b.counts.Events)
		default:
			err = fmt.Errorf("event ledger: unknown plan item kind %q", it.Kind)
		}
		if err != nil {
			return st, batchCounts{}, err
		}
		if !done {
			break
		}
		b.st.planPos = it.Pos
	}
	if b.st.lastSeq > st.lastSeq {
		if err := tx.QueryRowContext(ctx, "SELECT entry_id FROM ledger_events WHERE seq = ?", b.st.lastSeq).Scan(&b.st.lastEntry); err != nil {
			return st, batchCounts{}, fmt.Errorf("event ledger: read last entry: %w", err)
		}
	}
	final := b.st.planPos == b.st.planItems
	if final {
		b.st.boundary, b.st.boundaryCount, b.st.boundaryLast = b.st.planBoundary, b.st.planCount, b.st.planLast
		b.st.planBoundary, b.st.planCount, b.st.planLast, b.st.planItems, b.st.planPos = "", 0, "", 0, 0
		if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_plan"); err != nil {
			return st, batchCounts{}, fmt.Errorf("event ledger: clear plan: %w", err)
		}
	}
	if err := writeProgress(ctx, tx, b.st); err != nil {
		return st, batchCounts{}, err
	}
	if err := injectFault("before-commit"); err != nil {
		return st, batchCounts{}, err
	}
	msg := fmt.Sprintf("event ledger: seq %d through %s (plan %d/%d)", b.st.lastSeq, orNone(b.st.through), b.st.planPos, b.st.planItems)
	if final {
		msg = fmt.Sprintf("event ledger: seq %d through %s, capture plan complete", b.st.lastSeq, orNone(b.st.through))
	}
	if _, err := commit(ctx, tx, msg); err != nil {
		return st, batchCounts{}, err
	}
	if err := tx.Commit(); err != nil {
		return st, batchCounts{}, fmt.Errorf("event ledger: commit batch: %w", err)
	}
	if err := injectFault("after-commit"); err != nil {
		return b.st, b.counts, err
	}
	return b.st, b.counts, nil
}

func writeProgress(ctx context.Context, tx *sql.Tx, st state) error {
	if _, err := tx.ExecContext(ctx, `UPDATE ledger_checkpoint SET through_commit = ?, last_seq = ?, last_entry_id = ?, capture_boundary = ?, history_gap = ? WHERE id = 1`,
		nullString(st.through), st.lastSeq, st.lastEntry, nullString(st.boundary), st.historyGap); err != nil {
		return fmt.Errorf("event ledger: write checkpoint: %w", err)
	}
	var depth sql.NullInt64
	if st.runID != "" {
		depth = sql.NullInt64{Int64: st.runDepth, Valid: true}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE ledger_capture SET boundary_count = ?, boundary_last = ?, plan_boundary = ?, plan_count = ?, plan_last = ?, plan_items = ?, plan_pos = ?,
  pub_ordinal = ?, pub_after = ?, pub_first_seq = ?, last_ordinal = ?, run_id = ?, run_tip = ?, run_depth = ? WHERE id = 1`,
		st.boundaryCount, nullString(st.boundaryLast), nullString(st.planBoundary), st.planCount, nullString(st.planLast), st.planItems, st.planPos,
		nullInt(st.pubOrdinal), nullString(st.pubAfter), nullInt(st.pubFirstSeq), st.lastOrdinal,
		nullString(st.runID), nullString(st.runTip), depth); err != nil {
		return fmt.Errorf("event ledger: write capture progress: %w", err)
	}
	return nil
}

// batch appends ledger entries inside one SQL transaction.
type batch struct {
	ctx     context.Context
	tx      *sql.Tx
	st      state
	counts  batchCounts
	schemas map[string]schemaInfo
}

// notice appends a gap or discontinuity entry. Either one ends the certified
// first-parent run: positions after it are not legacy-compatible.
func (b *batch) notice(kind, note string) error {
	b.st.lastSeq++
	if _, err := b.tx.ExecContext(b.ctx, "INSERT INTO ledger_events (seq, entry_id, kind, note) VALUES (?, ?, ?, ?)",
		b.st.lastSeq, uuid.NewString(), kind, boundedNote(note)); err != nil {
		return fmt.Errorf("event ledger: append %s: %w", kind, err)
	}
	if kind == kindGap {
		b.st.historyGap = true
		b.counts.Gap = true
	}
	b.st.runID, b.st.runTip, b.st.runDepth = "", "", 0
	b.counts.Notices++
	return nil
}

// unavailable accounts for a planned publication whose commit contents are
// gone: any part already committed is closed as an uncertified publication,
// then an explicit gap stands for the rest.
func (b *batch) unavailable(it planItem) error {
	if b.st.pubOrdinal != 0 {
		if err := b.complete(it, false); err != nil {
			return err
		}
	}
	if err := b.notice(kindGap, fmt.Sprintf("publication %s: source commit contents are unavailable", it.Commit)); err != nil {
		return err
	}
	b.st.through = it.Commit
	return nil
}
