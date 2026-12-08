package eventledger

import (
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
)

type schemaInfo struct {
	events, provenance bool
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

// publish appends up to budget native additions of one first-parent
// publication, diffed against its first parent (so a merge publishes
// side-branch rows at the merge), in UUID order. It reports done once every
// addition is accounted for and the publication record is written; until
// then the publication's progress (ordinal, last UUID, first seq) is part of
// the committed capture state, so a large publication spans batches without
// replay or loss.
//
// Where the first parent has no events table, every row present was added
// by this commit. That is proven original publication when main reached the
// commit by an ordinary first-parent advance from the indexed state, or when
// the commit is a merge. Otherwise (initial capture, or after a
// discontinuity such as a flatten or compact squash) rows that were already
// in the prior main state are carried over, not published, and any others
// have no provable original publication: an explicit gap, never a baseline.
// A later publication of an already published UUID is a distinct entry
// linked by prior_seq; its UUID is never replaced.
func (b *batch) publish(it planItem, budget int) (bool, error) {
	c, parent := it.Commit, it.Parent
	if err := validHash(c); err != nil {
		return false, err
	}
	if parent != "" {
		if err := validHash(parent); err != nil {
			return false, err
		}
	}
	fail := func(err error) error { return &itemError{item: it, err: err} }
	child, err := b.schema(c)
	if err != nil {
		return false, fail(err)
	}
	parentHasEvents := false
	if parent != "" {
		p, err := b.schema(parent)
		if err != nil {
			return false, fail(err)
		}
		parentHasEvents = p.events
	}
	if !child.events {
		return true, b.start(it, false) // nothing to add
	}
	pfx, src := "", fmt.Sprintf("events AS OF '%s' AS s WHERE s.event_type IN %s", c, nativeTypeList())
	if parentHasEvents {
		pfx, src = "to_", fmt.Sprintf("DOLT_DIFF('%s', '%s', 'events') AS s WHERE s.diff_type = 'added' AND s.from_id IS NULL AND s.to_event_type IN %s", parent, c, nativeTypeList())
	}
	col := func(name string) string { return "s." + pfx + name }
	if b.st.pubOrdinal == 0 {
		if !parentHasEvents {
			proven := it.Ordinary
			if !proven {
				parents, err := commitParents(b.ctx, b.tx, c)
				if err != nil {
					return false, fail(err)
				}
				proven = len(parents) > 1
			}
			if !proven {
				return true, b.snapshot(it, src)
			}
		}
		var invalid int64
		if err := b.tx.QueryRowContext(b.ctx, "SELECT COUNT(*) FROM "+src+" AND NOT ("+col("id")+" REGEXP '"+uuidPattern+"')").Scan(&invalid); err != nil {
			return false, fail(fmt.Errorf("count additions at %s: %w", c, err))
		}
		noticed := invalid > 0
		if noticed {
			if err := b.notice(kindGap, fmt.Sprintf("publication %s: %d native additions have no valid UUID and are not published", c, invalid)); err != nil {
				return false, err
			}
		}
		b.begin(it, noticed)
	}
	prov := "NULL, NULL, NULL, NULL, NULL"
	if child.provenance {
		cols := make([]string, len(provenanceColumns))
		for i, name := range provenanceColumns {
			cols[i] = col(name)
		}
		prov = strings.Join(cols, ", ")
	}
	res, err := b.tx.ExecContext(b.ctx, `INSERT INTO ledger_events (seq, entry_id, kind, ordinal, commit_hash, event_id, prior_seq,
  issue_id, event_type, actor, old_value, new_value, comment, created_at,
  repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id)
SELECT ? + ROW_NUMBER() OVER (ORDER BY `+col("id")+`), UUID(), 'event', ?, ?, `+col("id")+`,
  (SELECT MAX(l.seq) FROM ledger_events l WHERE l.event_id = `+col("id")+`),
  `+col("issue_id")+`, `+col("event_type")+`, `+col("actor")+`, `+col("old_value")+`, `+col("new_value")+`, `+col("comment")+`, `+col("created_at")+`,
  `+prov+`
FROM `+src+` AND `+col("id")+` REGEXP '`+uuidPattern+`' AND `+col("id")+` > ?
ORDER BY `+col("id")+` LIMIT ?`, b.st.lastSeq, b.st.pubOrdinal, c, b.st.pubAfter, budget)
	if err != nil {
		return false, fail(fmt.Errorf("append additions at %s: %w", c, err))
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n > 0 {
		if b.st.pubFirstSeq == 0 {
			b.st.pubFirstSeq = b.st.lastSeq + 1
		}
		b.st.lastSeq += n
		b.counts.Events += int(n)
		if err := b.tx.QueryRowContext(b.ctx, "SELECT event_id FROM ledger_events WHERE seq = ?", b.st.lastSeq).Scan(&b.st.pubAfter); err != nil {
			return false, fmt.Errorf("event ledger: read publication progress: %w", err)
		}
	}
	if n >= int64(budget) {
		return false, nil // more may remain: continue in the next batch
	}
	return true, b.complete(it, true)
}

// snapshot accounts for an events table that appears populated without a
// proven original publication: rows already present in the prior indexed
// main state are carried over; the rest are an explicit gap. It publishes
// no native rows.
func (b *batch) snapshot(it planItem, src string) error {
	q := "SELECT COUNT(*) FROM " + src
	basis := ""
	if it.Basis != "" && validHash(it.Basis) == nil {
		exists, err := commitExists(b.ctx, b.tx, it.Basis)
		if err != nil {
			return fmt.Errorf("event ledger: probe %s: %w", it.Basis, err)
		}
		if exists {
			info, err := b.schema(it.Basis)
			if err != nil {
				return err
			}
			if info.events {
				basis = it.Basis
				q += " AND s.id NOT IN (SELECT id FROM events AS OF '" + basis + "')"
			}
		}
	}
	var n int64
	if err := b.tx.QueryRowContext(b.ctx, q).Scan(&n); err != nil {
		return &itemError{item: it, err: fmt.Errorf("count rows at %s: %w", it.Commit, err)}
	}
	if n == 0 {
		return b.start(it, false)
	}
	note := fmt.Sprintf("publication %s: events table introduced holding %d native rows with no provable original publication", it.Commit, n)
	if basis != "" {
		note = fmt.Sprintf("publication %s: events table introduced holding %d native rows absent from the prior %s state %s; their original publications are unprovable", it.Commit, n, SourceBranch, basis)
	}
	if err := b.notice(kindGap, note); err != nil {
		return err
	}
	return b.start(it, true)
}

// start begins and immediately completes a publication with no additions.
func (b *batch) start(it planItem, noticed bool) error {
	b.begin(it, noticed)
	return b.complete(it, true)
}

// begin assigns the publication its ordinal and decides its certification:
// it extends the open certified run only if its first parent is the run's
// tip, a root starts a new run, and a notice inside it ends the run.
func (b *batch) begin(it planItem, noticed bool) {
	b.st.lastOrdinal++
	b.st.pubOrdinal, b.st.pubAfter, b.st.pubFirstSeq = b.st.lastOrdinal, "", 0
	switch {
	case noticed:
		b.st.runID = "" // the notice already ended the run
	case it.Parent == "":
		b.st.runID, b.st.runDepth = uuid.NewString(), 0
	case b.st.runID != "" && b.st.runTip == it.Parent:
		b.st.runDepth++
	default:
		b.st.runID = ""
	}
	if b.st.runID != "" {
		b.st.runTip = it.Commit
	} else {
		b.st.runTip, b.st.runDepth = "", 0
	}
}

// complete writes the publication record once all its rows are accounted
// for; only then do through_commit and its certification name it.
func (b *batch) complete(it planItem, certify bool) error {
	var legacyID sql.NullString
	var legacyOrdinal sql.NullInt64
	if certify && b.st.runID != "" && b.st.runTip == it.Commit {
		legacyID = sql.NullString{String: b.st.runID, Valid: true}
		legacyOrdinal = sql.NullInt64{Int64: b.st.runDepth, Valid: true}
	}
	if _, err := b.tx.ExecContext(b.ctx, `INSERT INTO ledger_publications (ordinal, commit_hash, parent_hash, first_seq, through_seq, legacy_prefix_id, legacy_ordinal)
VALUES (?, ?, ?, ?, ?, ?, ?)`, b.st.pubOrdinal, it.Commit, nullString(it.Parent), nullInt(b.st.pubFirstSeq), b.st.lastSeq, legacyID, legacyOrdinal); err != nil {
		return fmt.Errorf("event ledger: record publication %s: %w", it.Commit, err)
	}
	b.st.through = it.Commit
	b.st.pubOrdinal, b.st.pubAfter, b.st.pubFirstSeq = 0, "", 0
	b.counts.Publications++
	return nil
}
