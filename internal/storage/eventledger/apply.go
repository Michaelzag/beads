package eventledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
)

// maxBatchEvents ends a batch early, after the publication that reaches it.
// A single publication is never split across batches.
const maxBatchEvents = 5000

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
	through      string
	lastSeq      int64
	lastEntry    string
	boundary     string
	historyGap   bool
	planBoundary string
	planItems    int64
	planPos      int64
	lastOrdinal  int64
	runID        string
	runTip       string
	runDepth     int64
}

func loadState(ctx context.Context, q querier) (state, error) {
	var st state
	var through, boundary, planBoundary, runID, runTip sql.NullString
	var runDepth sql.NullInt64
	err := q.QueryRowContext(ctx, `SELECT c.through_commit, c.last_seq, c.last_entry_id, c.capture_boundary, c.history_gap,
  p.plan_boundary, p.plan_items, p.plan_pos, p.last_ordinal, p.run_id, p.run_tip, p.run_depth
FROM ledger_checkpoint c, ledger_capture p WHERE c.id = 1 AND p.id = 1`).Scan(
		&through, &st.lastSeq, &st.lastEntry, &boundary, &st.historyGap,
		&planBoundary, &st.planItems, &st.planPos, &st.lastOrdinal, &runID, &runTip, &runDepth)
	if err != nil {
		return state{}, fmt.Errorf("%w: read ledger state: %v", ErrUnavailable, err)
	}
	st.through, st.boundary, st.planBoundary = through.String, boundary.String, planBoundary.String
	st.runID, st.runTip, st.runDepth = runID.String, runTip.String, runDepth.Int64
	return st, nil
}

func nullString(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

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
// ledger-branch commit. The final batch also advances the completed capture
// boundary.
func applyBatch(ctx context.Context, conn *sql.Conn, st *state, batchSize int) (batchCounts, error) {
	items, err := loadPlan(ctx, conn, st.planPos, batchSize)
	if err != nil {
		return batchCounts{}, err
	}
	unavailable := map[int64]bool{}
	for {
		next, counts, err := tryBatch(ctx, conn, *st, items, unavailable)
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
	rows, err := q.QueryContext(ctx, "SELECT pos, kind, commit_hash, parent_hash, note FROM ledger_plan WHERE pos > ? ORDER BY pos LIMIT ?", after, limit)
	if err != nil {
		return nil, fmt.Errorf("event ledger: read capture plan: %w", err)
	}
	defer rows.Close()
	var out []planItem
	for rows.Next() {
		var it planItem
		var c, p, n sql.NullString
		if err := rows.Scan(&it.Pos, &it.Kind, &c, &p, &n); err != nil {
			return nil, err
		}
		it.Commit, it.Parent, it.Note = c.String, p.String, n.String
		out = append(out, it)
	}
	return out, rows.Err()
}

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

func tryBatch(ctx context.Context, conn *sql.Conn, st state, items []planItem, unavailable map[int64]bool) (state, batchCounts, error) {
	var counts batchCounts
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return st, counts, err
	}
	defer func() { _ = tx.Rollback() }()
	b := &batch{ctx: ctx, tx: tx, st: st, schemas: map[string]schemaInfo{}}
	for _, it := range items {
		switch {
		case it.Kind == kindGap:
			err = b.notice(kindGap, it.Note)
		case it.Kind == kindDiscontinuity:
			err = b.notice(kindDiscontinuity, it.Note)
			b.st.through = it.Commit
		case it.Kind == kindPublication && unavailable[it.Pos]:
			err = b.notice(kindGap, fmt.Sprintf("publication %s: source commit contents are unavailable", it.Commit))
			b.st.through = it.Commit
		case it.Kind == kindPublication:
			err = b.publish(it)
		default:
			err = fmt.Errorf("event ledger: unknown plan item kind %q", it.Kind)
		}
		if err != nil {
			return st, counts, err
		}
		b.st.planPos = it.Pos
		if b.counts.Events >= maxBatchEvents {
			break
		}
	}
	if b.st.lastSeq > st.lastSeq {
		if err := tx.QueryRowContext(ctx, "SELECT entry_id FROM ledger_events WHERE seq = ?", b.st.lastSeq).Scan(&b.st.lastEntry); err != nil {
			return st, counts, fmt.Errorf("event ledger: read last entry: %w", err)
		}
	}
	final := b.st.planPos == b.st.planItems
	if final {
		b.st.boundary = b.st.planBoundary
		b.st.planBoundary, b.st.planItems, b.st.planPos = "", 0, 0
		if _, err := tx.ExecContext(ctx, "DELETE FROM ledger_plan"); err != nil {
			return st, counts, fmt.Errorf("event ledger: clear plan: %w", err)
		}
	}
	if err := writeProgress(ctx, tx, b.st); err != nil {
		return st, counts, err
	}
	if err := injectFault("before-commit"); err != nil {
		return st, counts, err
	}
	msg := fmt.Sprintf("event ledger: seq %d through %s (plan %d/%d)", b.st.lastSeq, orNone(b.st.through), b.st.planPos, b.st.planItems)
	if final {
		msg = fmt.Sprintf("event ledger: seq %d through %s, capture boundary %s complete", b.st.lastSeq, orNone(b.st.through), b.st.boundary)
	}
	if _, err := commit(ctx, tx, msg); err != nil {
		return st, counts, err
	}
	if err := tx.Commit(); err != nil {
		return st, counts, fmt.Errorf("event ledger: commit batch: %w", err)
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
	if _, err := tx.ExecContext(ctx, `UPDATE ledger_capture SET plan_boundary = ?, plan_items = ?, plan_pos = ?, last_ordinal = ?, run_id = ?, run_tip = ?, run_depth = ? WHERE id = 1`,
		nullString(st.planBoundary), st.planItems, st.planPos, st.lastOrdinal, nullString(st.runID), nullString(st.runTip), depth); err != nil {
		return fmt.Errorf("event ledger: write capture progress: %w", err)
	}
	return nil
}

type schemaInfo struct {
	events, provenance bool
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

func (b *batch) schema(hash string) (schemaInfo, error) {
	if info, ok := b.schemas[hash]; ok {
		return info, nil
	}
	tables, err := tablesAsOf(b.ctx, b.tx, hash)
	if err != nil {
		return schemaInfo{}, err
	}
	info := schemaInfo{events: tables["events"]}
	if info.events {
		rows, err := b.tx.QueryContext(b.ctx, "SELECT * FROM events AS OF '"+hash+"' LIMIT 0")
		if err != nil {
			return schemaInfo{}, fmt.Errorf("event ledger: events columns at %s: %w", hash, err)
		}
		cols, err := rows.Columns()
		_ = rows.Close()
		if err != nil {
			return schemaInfo{}, err
		}
		info.provenance = slices.Contains(cols, "provenance_signature")
	}
	b.schemas[hash] = info
	return info, nil
}

// publish appends every native addition of one first-parent publication,
// diffed against its first parent (so a merge publishes side-branch rows at
// the merge), in UUID order, then the publication record. Where the first
// parent has no events table, every row present was added by this commit.
// A later publication of an already published UUID is a distinct entry
// linked by prior_seq; its UUID is never replaced.
func (b *batch) publish(it planItem) error {
	c, parent := it.Commit, it.Parent
	if err := validHash(c); err != nil {
		return err
	}
	if parent != "" {
		if err := validHash(parent); err != nil {
			return err
		}
	}
	fail := func(err error) error { return &itemError{item: it, err: err} }
	child, err := b.schema(c)
	if err != nil {
		return fail(err)
	}
	parentHasEvents := false
	if parent != "" {
		p, err := b.schema(parent)
		if err != nil {
			return fail(err)
		}
		parentHasEvents = p.events
	}
	b.st.lastOrdinal++
	ordinal := b.st.lastOrdinal
	var first sql.NullInt64
	noticed := false
	if child.events {
		pfx, src := "", fmt.Sprintf("events AS OF '%s' AS s WHERE s.event_type IN %s", c, nativeTypeList())
		if parentHasEvents {
			pfx, src = "to_", fmt.Sprintf("DOLT_DIFF('%s', '%s', 'events') AS s WHERE s.diff_type = 'added' AND s.from_id IS NULL AND s.to_event_type IN %s", parent, c, nativeTypeList())
		}
		var invalid int64
		if err := b.tx.QueryRowContext(b.ctx, "SELECT COUNT(*) FROM "+src+" AND NOT (s."+pfx+"id REGEXP '"+uuidPattern+"')").Scan(&invalid); err != nil {
			return fail(fmt.Errorf("count additions at %s: %w", c, err))
		}
		if invalid > 0 {
			if err := b.notice(kindGap, fmt.Sprintf("publication %s: %d native additions have no valid UUID and are not published", c, invalid)); err != nil {
				return err
			}
			noticed = true
		}
		prov := "NULL, NULL, NULL, NULL, NULL"
		if child.provenance {
			cols := make([]string, len(provenanceColumns))
			for i, col := range provenanceColumns {
				cols[i] = "s." + pfx + col
			}
			prov = strings.Join(cols, ", ")
		}
		col := func(name string) string { return "s." + pfx + name }
		res, err := b.tx.ExecContext(b.ctx, `INSERT INTO ledger_events (seq, entry_id, kind, ordinal, commit_hash, event_id, prior_seq,
  issue_id, event_type, actor, old_value, new_value, comment, created_at,
  repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id)
SELECT ? + ROW_NUMBER() OVER (ORDER BY `+col("id")+`), UUID(), 'event', ?, ?, `+col("id")+`,
  (SELECT MAX(l.seq) FROM ledger_events l WHERE l.event_id = `+col("id")+`),
  `+col("issue_id")+`, `+col("event_type")+`, `+col("actor")+`, `+col("old_value")+`, `+col("new_value")+`, `+col("comment")+`, `+col("created_at")+`,
  `+prov+`
FROM `+src+` AND `+col("id")+` REGEXP '`+uuidPattern+`'`, b.st.lastSeq, ordinal, c)
		if err != nil {
			return fail(fmt.Errorf("append additions at %s: %w", c, err))
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n > 0 {
			first = sql.NullInt64{Int64: b.st.lastSeq + 1, Valid: true}
			b.st.lastSeq += n
			b.counts.Events += int(n)
		}
	}
	var legacyID sql.NullString
	var legacyOrdinal sql.NullInt64
	switch {
	case noticed:
		// notice already ended the run
	case parent == "":
		b.st.runID, b.st.runDepth = uuid.NewString(), 0
	case b.st.runID != "" && b.st.runTip == parent:
		b.st.runDepth++
	default:
		b.st.runID = ""
	}
	if !noticed && b.st.runID != "" {
		b.st.runTip = c
		legacyID = sql.NullString{String: b.st.runID, Valid: true}
		legacyOrdinal = sql.NullInt64{Int64: b.st.runDepth, Valid: true}
	} else {
		b.st.runID, b.st.runTip, b.st.runDepth = "", "", 0
	}
	if _, err := b.tx.ExecContext(b.ctx, `INSERT INTO ledger_publications (ordinal, commit_hash, parent_hash, first_seq, through_seq, legacy_prefix_id, legacy_ordinal)
VALUES (?, ?, ?, ?, ?, ?, ?)`, ordinal, c, nullString(parent), first, b.st.lastSeq, legacyID, legacyOrdinal); err != nil {
		return fmt.Errorf("event ledger: record publication %s: %w", c, err)
	}
	b.st.through = c
	b.counts.Publications++
	return nil
}
