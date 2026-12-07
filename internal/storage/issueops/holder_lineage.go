package issueops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
)

// holderLineageColumn is the issues row's holder lineage. Migration triggers
// (0050, 0051) replace it on every insert and on every update that changes the
// assignee bytewise, and keep it otherwise. Wisps have none: a wisp is never
// seat-claimed.
const holderLineageColumn = "holder_lineage"

// holderLineageUpsert applies the update trigger's rule on the duplicate-key
// path of an issues upsert, where Dolt fires no UPDATE trigger. Upsert
// assignments run left to right, so it must precede the assignee assignment
// to compare the stored assignee with the incoming one. bd stores an
// unassigned issue as NULL or as an empty string; both are the same assignee,
// so the comparison folds NULL to the empty string and is bytewise otherwise.
const holderLineageUpsert = "holder_lineage = IF(holder_lineage IS NOT NULL AND " +
	"CAST(IFNULL(assignee, '') AS BINARY) = CAST(IFNULL(VALUES(assignee), '') AS BINARY), holder_lineage, UUID())"

// HolderLineageUpsertAssignment returns the lineage assignment and a separator
// that must lead an ON DUPLICATE KEY UPDATE list for table, or "" for wisps.
func HolderLineageUpsertAssignment(table string) string {
	if table != "issues" {
		return ""
	}
	return holderLineageUpsert + ",\n\t\t\t"
}

// AssigneeUpdateAssignment returns the SET clause, with one placeholder for
// value, that an UPDATE of table uses to write the assignee. The update
// trigger compares assignees bytewise, so NULL and an empty string differ to
// it, while bd treats both as unassigned. Writing an unassigned value to an
// issue that is already unassigned therefore keeps the stored spelling, and
// with it the holder lineage. Any other write is unchanged.
func AssigneeUpdateAssignment(table string, value any) string {
	if table != "issues" || !unassignedValue(value) {
		return "`assignee` = ?"
	}
	return "`assignee` = IF(assignee IS NULL OR CHAR_LENGTH(assignee) = 0, assignee, ?)"
}

func unassignedValue(value any) bool {
	switch v := value.(type) {
	case nil:
		return true
	case string:
		return v == ""
	case *string:
		return v == nil || *v == ""
	}
	return false
}

var holderLineagePattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func validHolderLineage(lineage string) bool {
	return holderLineagePattern.MatchString(lineage)
}

// ErrHolderLineageUnhealable means an acquiring seat claim found the issue
// without a valid holder lineage and could not mint one in its transaction.
// It is not ErrSeatOperationUnavailable: the claim knows exactly what is wrong.
var ErrHolderLineageUnhealable = errors.New("holder lineage cannot be healed")

// holderLineageDefect classifies a stored lineage: "" when valid, otherwise
// why a claim must heal it.
func holderLineageDefect(lineage sql.NullString) SeatHolderLineageHeal {
	switch {
	case validHolderLineage(lineage.String):
		return ""
	case lineage.String == "":
		return SeatHolderLineageHealMissing
	default:
		return SeatHolderLineageHealInvalid
	}
}

// readRawHolderLineageInTx reads the exact issue's stored lineage as tx sees
// it, without judging it. A missing row is sql.ErrNoRows.
func readRawHolderLineageInTx(ctx context.Context, tx *sql.Tx, id string) (sql.NullString, error) {
	var lineage sql.NullString
	err := tx.QueryRowContext(ctx, "SELECT "+holderLineageColumn+
		" FROM issues WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)", id, id).Scan(&lineage)
	return lineage, err
}

// remintHolderLineageInTx gives the exact issue, held by assignee, a fresh
// lineage by detaching the assignee and attaching it again. Each step changes
// the assignee, so the update trigger (0050) mints a new lineage whatever the
// stored one was; a direct write of the column would be replaced by the
// stored lineage. Both steps run in the caller's transaction, so only the new
// lineage is ever visible. updated_at is kept, as the 0051 backfill keeps it.
func remintHolderLineageInTx(ctx context.Context, tx *sql.Tx, id, assignee string) error {
	const exactID = "id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)"
	for _, step := range []struct {
		query string
		args  []any
	}{
		{"UPDATE issues SET assignee = NULL, updated_at = updated_at WHERE " + exactID +
			" AND CAST(assignee AS BINARY) = CAST(? AS BINARY)", []any{id, id, assignee}},
		{"UPDATE issues SET assignee = ?, updated_at = updated_at WHERE " + exactID +
			" AND assignee IS NULL", []any{assignee, id, id}},
	} {
		result, err := tx.ExecContext(ctx, step.query, step.args...)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("re-mint holder lineage of %s changed %d rows (%v)", id, n, err)
		}
	}
	return nil
}

// settleClaimHolderLineage returns the lineage an acquired receipt records
// for the exact issue the claim found held by assignee. before is the row's
// lineage before the claim wrote anything. A missing or invalid lineage,
// before or after the claim, is healed and reported: the claim's own update
// or a re-mint gives the row a fresh lineage, which no earlier receipt can
// match, so continuity before this claim stays unprovable. reminted reports a
// re-mint staged in the issues table. A read failure is a plain error; any
// failure to end with a valid lineage wraps ErrHolderLineageUnhealable.
func settleClaimHolderLineage(ctx context.Context, tx *sql.Tx, id, assignee string, before sql.NullString) (lineage string, heal SeatHolderLineageHeal, reminted bool, err error) {
	heal = holderLineageDefect(before)
	after, err := readRawHolderLineageInTx(ctx, tx, id)
	if err != nil {
		return "", "", false, fmt.Errorf("read holder lineage of %s: %w", id, err)
	}
	if defect := holderLineageDefect(after); defect != "" {
		if heal == "" {
			heal = defect
		}
		if err := remintHolderLineageInTx(ctx, tx, id, assignee); err != nil {
			return "", "", false, fmt.Errorf("%w: issue %s has a %s holder lineage: %w", ErrHolderLineageUnhealable, id, heal, err)
		}
		if after, err = readRawHolderLineageInTx(ctx, tx, id); err != nil {
			return "", "", false, fmt.Errorf("%w: read re-minted holder lineage of %s: %w", ErrHolderLineageUnhealable, id, err)
		}
		if !validHolderLineage(after.String) {
			return "", "", false, fmt.Errorf("%w: issue %s still has no valid holder lineage after re-minting", ErrHolderLineageUnhealable, id)
		}
		reminted = true
	}
	return after.String, heal, reminted, nil
}
