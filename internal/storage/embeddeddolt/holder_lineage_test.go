//go:build cgo

package embeddeddolt_test

import (
	"database/sql"
	"regexp"
	"testing"

	"github.com/steveyegge/beads/internal/types"
)

// TestHolderLineageEmbedded checks that migration 0050's triggers run on the
// embedded engine: only an assignee change, including away and back, or a
// direct SQL assignee update replaces the lineage, which show reports.
func TestHolderLineageEmbedded(t *testing.T) {
	skipUnlessEmbeddedDolt(t)
	te := newTestEnv(t, "hl")
	ctx := t.Context()
	const id = "hl-lineage"
	if err := te.store.CreateIssue(ctx, &types.Issue{
		ID: id, Title: "lineage", Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Assignee: "alice",
	}, "tester"); err != nil {
		t.Fatalf("CreateIssue: %v", err)
	}
	pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	lineage := func() string {
		t.Helper()
		snap, err := te.store.GetGuardedIssue(ctx, id)
		if err != nil {
			t.Fatalf("GetGuardedIssue: %v", err)
		}
		details, err := te.store.GetShowDetails(ctx, []string{id})
		if err != nil {
			t.Fatalf("GetShowDetails: %v", err)
		}
		var row sql.NullString
		te.queryScalar(t, ctx, "SELECT holder_lineage FROM issues WHERE id = ?", []any{id}, &row)
		if !pattern.MatchString(snap.HolderLineage) || details[id].HolderLineage != snap.HolderLineage || row.String != snap.HolderLineage {
			t.Fatalf("holder lineage: guarded %q, batch %q, row %q", snap.HolderLineage, details[id].HolderLineage, row.String)
		}
		return snap.HolderLineage
	}
	update := func(updates map[string]interface{}) string {
		t.Helper()
		if err := te.store.UpdateIssue(ctx, id, updates, "tester"); err != nil {
			t.Fatalf("UpdateIssue(%v): %v", updates, err)
		}
		return lineage()
	}

	first := lineage()
	if got := update(map[string]interface{}{"notes": "progress", "status": string(types.StatusInProgress)}); got != first {
		t.Fatalf("non-assignee update replaced the lineage: %s -> %s", first, got)
	}
	if got := update(map[string]interface{}{"assignee": "alice"}); got != first {
		t.Fatalf("same-assignee update replaced the lineage: %s -> %s", first, got)
	}
	away := update(map[string]interface{}{"assignee": "bob"})
	back := update(map[string]interface{}{"assignee": "alice"})
	if away == first || back == first || back == away {
		t.Fatalf("away and back did not yield three lineages: %s, %s, %s", first, away, back)
	}
	te.exec(t, ctx, "UPDATE issues SET assignee = 'carol' WHERE id = ?", id)
	if got := lineage(); got == back || got == away || got == first {
		t.Fatalf("direct SQL assignee update kept or reused a lineage: %s", got)
	}
}
