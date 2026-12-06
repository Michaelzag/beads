package issueops

import (
	"context"
	"database/sql"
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
// to compare the stored assignee with the incoming one.
const holderLineageUpsert = "holder_lineage = IF(holder_lineage IS NOT NULL AND " +
	"CAST(assignee AS BINARY) <=> CAST(VALUES(assignee) AS BINARY), holder_lineage, UUID())"

// HolderLineageUpsertAssignment returns the lineage assignment and a separator
// that must lead an ON DUPLICATE KEY UPDATE list for table, or "" for wisps.
func HolderLineageUpsertAssignment(table string) string {
	if table != "issues" {
		return ""
	}
	return holderLineageUpsert + ",\n\t\t\t"
}

var holderLineagePattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func validHolderLineage(lineage string) bool {
	return holderLineagePattern.MatchString(lineage)
}

// readHolderLineageInTx reads the exact issue's lineage as tx sees it, after
// any write tx has made. A missing or malformed lineage is an error.
func readHolderLineageInTx(ctx context.Context, tx *sql.Tx, id string) (string, error) {
	var lineage sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT "+holderLineageColumn+
		" FROM issues WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)", id, id).Scan(&lineage); err != nil {
		return "", fmt.Errorf("read holder lineage of %s: %w", id, err)
	}
	if !validHolderLineage(lineage.String) {
		return "", fmt.Errorf("issue %s has no valid holder lineage", id)
	}
	return lineage.String, nil
}
