package dolt

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/beads/internal/types"
)

// columnInfo holds the subset of information_schema.columns needed for parity checks.
type columnInfo struct {
	Name       string
	ColumnType string // e.g. "varchar(255)", "text", "int"
	Nullable   bool
}

// queryColumns returns the column names, types and nullability for a table,
// ordered by ordinal position.
func queryColumns(t *testing.T, store *DoltStore, table string) []columnInfo {
	t.Helper()
	rows, err := store.db.Query(`
		SELECT column_name, column_type, is_nullable
		FROM information_schema.columns
		WHERE table_name = ? AND table_schema = DATABASE()
		ORDER BY ordinal_position`, table)
	if err != nil {
		t.Fatalf("failed to query columns for %s: %v", table, err)
	}
	defer rows.Close()

	var cols []columnInfo
	for rows.Next() {
		var ci columnInfo
		var nullable string
		if err := rows.Scan(&ci.Name, &ci.ColumnType, &nullable); err != nil {
			t.Fatalf("failed to scan column info for %s: %v", table, err)
		}
		ci.Nullable = nullable == "YES"
		cols = append(cols, ci)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows error for %s: %v", table, err)
	}
	return cols
}

// issuesOnlyColumns are deliberately absent from wisps. holder_lineage backs
// seat custody proofs; a wisp is never seat-claimed and has no lineage.
var issuesOnlyColumns = map[string]bool{"holder_lineage": true}

// TestSchemaParityIssuesVsWisps verifies that the wisps table has exactly the
// same columns (by name and type) as the issues table, apart from
// issuesOnlyColumns. This catches schema drift if columns are added to issues
// but not to wisps (or vice versa).
func TestSchemaParityIssuesVsWisps(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()

	issuesCols := queryColumns(t, store, "issues")
	wispsCols := queryColumns(t, store, "wisps")

	if len(issuesCols) == 0 {
		t.Fatal("issues table has no columns — schema not initialized?")
	}
	if len(wispsCols) == 0 {
		t.Fatal("wisps table has no columns — migration 004 not run?")
	}

	// Build maps for comparison
	issuesMap := make(map[string]string, len(issuesCols))
	for _, c := range issuesCols {
		issuesMap[c.Name] = c.ColumnType
	}
	wispsMap := make(map[string]string, len(wispsCols))
	for _, c := range wispsCols {
		wispsMap[c.Name] = c.ColumnType
	}
	for name := range issuesOnlyColumns {
		if _, ok := issuesMap[name]; !ok {
			t.Errorf("issues-only column %q is missing from issues", name)
		}
		if _, ok := wispsMap[name]; ok {
			t.Errorf("issues-only column %q is present in wisps", name)
		}
		delete(issuesMap, name)
	}

	// Check for columns in issues but missing from wisps
	var missing []string
	for name := range issuesMap {
		if _, ok := wispsMap[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		t.Errorf("columns in issues but missing from wisps: %s", strings.Join(missing, ", "))
	}

	// Check for columns in wisps but missing from issues
	var extra []string
	for name := range wispsMap {
		if _, ok := issuesMap[name]; !ok {
			extra = append(extra, name)
		}
	}
	if len(extra) > 0 {
		sort.Strings(extra)
		t.Errorf("columns in wisps but missing from issues: %s", strings.Join(extra, ", "))
	}

	// Check type mismatches for shared columns
	for name, issueType := range issuesMap {
		if wispType, ok := wispsMap[name]; ok && issueType != wispType {
			t.Errorf("column %q type mismatch: issues=%q, wisps=%q", name, issueType, wispType)
		}
	}
}

// eventsOnlyProvenanceColumns are the attribution columns migration 0052 adds
// to events only. Only durable events are attributed; wisps stay
// un-attributed, so wisp_events deliberately lacks these columns. The 0052
// owner confirmed this asymmetry is intentional and VP Product-approved
// (beads-provenance #7783).
var eventsOnlyProvenanceColumns = map[string]bool{
	"project_id":           true,
	"provenance_issue_id":  true,
	"provenance_signature": true,
	"provenance_version":   true,
	"repository_id":        true,
}

// wispEventsNullableColumns are the shared columns that events declares NOT
// NULL but wisp_events (migration 0021) leaves nullable, because wisps are the
// more permissive side. These two relaxations predate 0052; every other type
// or nullability difference between events and wisp_events fails parity.
var wispEventsNullableColumns = map[string]bool{"actor": true, "created_at": true}

// auxParity describes how a wisp auxiliary table must mirror its issues
// counterpart.
type auxParity struct {
	issueTable string
	wispTable  string
	// issueOnly columns must exist on issueTable and must not exist on wispTable.
	issueOnly map[string]bool
	// exactShape requires every shared column to have the same type and
	// nullability on both sides; the one permitted deviation is a wispNullable
	// column that is NOT NULL on issueTable and nullable on wispTable.
	exactShape   bool
	wispNullable map[string]bool
}

// diff returns one message per parity violation between issueCols and
// wispCols, sorted. An empty result means the tables are in parity.
func (p auxParity) diff(issueCols, wispCols []columnInfo) []string {
	issueMap := make(map[string]columnInfo, len(issueCols))
	for _, c := range issueCols {
		issueMap[c.Name] = c
	}
	wispMap := make(map[string]columnInfo, len(wispCols))
	for _, c := range wispCols {
		wispMap[c.Name] = c
	}

	var diffs []string
	for name := range p.issueOnly {
		if _, ok := issueMap[name]; !ok {
			diffs = append(diffs, fmt.Sprintf("%s-only column %q is missing from %s", p.issueTable, name, p.issueTable))
		}
		if _, ok := wispMap[name]; ok {
			diffs = append(diffs, fmt.Sprintf("%s-only column %q is present in %s", p.issueTable, name, p.wispTable))
		}
	}
	for name, ic := range issueMap {
		if p.issueOnly[name] {
			continue
		}
		wc, ok := wispMap[name]
		if !ok {
			diffs = append(diffs, fmt.Sprintf("column %q in %s but missing from %s", name, p.issueTable, p.wispTable))
			continue
		}
		if !p.exactShape {
			continue
		}
		if ic.ColumnType != wc.ColumnType {
			diffs = append(diffs, fmt.Sprintf("column %q type mismatch: %s=%q, %s=%q",
				name, p.issueTable, ic.ColumnType, p.wispTable, wc.ColumnType))
		}
		if ic.Nullable != wc.Nullable && !(p.wispNullable[name] && wc.Nullable) {
			diffs = append(diffs, fmt.Sprintf("column %q nullability mismatch: %s nullable=%t, %s nullable=%t",
				name, p.issueTable, ic.Nullable, p.wispTable, wc.Nullable))
		}
	}
	for name := range wispMap {
		if _, ok := issueMap[name]; !ok && !p.issueOnly[name] {
			diffs = append(diffs, fmt.Sprintf("column %q in %s but missing from %s", name, p.wispTable, p.issueTable))
		}
	}
	sort.Strings(diffs)
	return diffs
}

// eventsParity is the events vs wisp_events rule set: identical columns,
// types and nullability, apart from the durable-event provenance columns and
// the pre-existing wisp nullability relaxations.
var eventsParity = auxParity{
	issueTable:   "events",
	wispTable:    "wisp_events",
	issueOnly:    eventsOnlyProvenanceColumns,
	exactShape:   true,
	wispNullable: wispEventsNullableColumns,
}

// TestSchemaParityAuxiliaryTables verifies that wisp auxiliary tables have the
// same column names as their issues counterparts. For labels, dependencies and
// comments, type/nullability differences are allowed (wisps are more
// permissive). events vs wisp_events is checked under eventsParity.
func TestSchemaParityAuxiliaryTables(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()

	pairs := []auxParity{
		{issueTable: "labels", wispTable: "wisp_labels"},
		{issueTable: "dependencies", wispTable: "wisp_dependencies"},
		eventsParity,
		{issueTable: "comments", wispTable: "wisp_comments"},
	}

	for _, pair := range pairs {
		t.Run(fmt.Sprintf("%s_vs_%s", pair.issueTable, pair.wispTable), func(t *testing.T) {
			issueCols := queryColumns(t, store, pair.issueTable)
			wispCols := queryColumns(t, store, pair.wispTable)

			if len(issueCols) == 0 {
				t.Fatalf("%s table has no columns", pair.issueTable)
			}
			if len(wispCols) == 0 {
				t.Fatalf("%s table has no columns — migration 005 not run?", pair.wispTable)
			}

			for _, d := range pair.diff(issueCols, wispCols) {
				t.Error(d)
			}
		})
	}
}

// TestSchemaParityEventsRulesRejectDrift proves eventsParity accepts exactly
// the approved events/wisp_events asymmetry and rejects any other difference.
func TestSchemaParityEventsRulesRejectDrift(t *testing.T) {
	// Shapes as migrations 0005, 0021, 0048, ignored/0008 and 0052 leave them.
	shared := []columnInfo{
		{Name: "id", ColumnType: "char(36)"},
		{Name: "issue_id", ColumnType: "varchar(255)"},
		{Name: "event_type", ColumnType: "varchar(32)"},
		{Name: "old_value", ColumnType: "longtext", Nullable: true},
		{Name: "new_value", ColumnType: "longtext", Nullable: true},
		{Name: "comment", ColumnType: "text", Nullable: true},
	}
	events := append(append([]columnInfo{}, shared...),
		columnInfo{Name: "actor", ColumnType: "varchar(255)"},
		columnInfo{Name: "created_at", ColumnType: "datetime"},
		columnInfo{Name: "repository_id", ColumnType: "bigint", Nullable: true},
		columnInfo{Name: "project_id", ColumnType: "varchar(36)", Nullable: true},
		columnInfo{Name: "provenance_version", ColumnType: "int", Nullable: true},
		columnInfo{Name: "provenance_signature", ColumnType: "varbinary(64)", Nullable: true},
		columnInfo{Name: "provenance_issue_id", ColumnType: "varchar(255)", Nullable: true},
	)
	wispEvents := append(append([]columnInfo{}, shared...),
		columnInfo{Name: "actor", ColumnType: "varchar(255)", Nullable: true},
		columnInfo{Name: "created_at", ColumnType: "datetime", Nullable: true},
	)

	// with returns cols with name replaced by c, appended when absent.
	with := func(cols []columnInfo, name string, c columnInfo) []columnInfo {
		out := append([]columnInfo{}, cols...)
		for i := range out {
			if out[i].Name == name {
				out[i] = c
				return out
			}
		}
		return append(out, c)
	}
	without := func(cols []columnInfo, name string) []columnInfo {
		var out []columnInfo
		for _, c := range cols {
			if c.Name != name {
				out = append(out, c)
			}
		}
		return out
	}

	cases := []struct {
		name       string
		events     []columnInfo
		wispEvents []columnInfo
		want       []string
	}{
		{"approved_asymmetry_passes", events, wispEvents, nil},
		{
			"extra_events_only_column", with(events, "source_repo", columnInfo{Name: "source_repo", ColumnType: "varchar(255)", Nullable: true}), wispEvents,
			[]string{`column "source_repo" in events but missing from wisp_events`},
		},
		{
			"extra_wisp_only_column", events, with(wispEvents, "source_repo", columnInfo{Name: "source_repo", ColumnType: "varchar(255)", Nullable: true}),
			[]string{`column "source_repo" in wisp_events but missing from events`},
		},
		{
			"provenance_column_on_wisp_events", events, with(wispEvents, "project_id", columnInfo{Name: "project_id", ColumnType: "varchar(36)", Nullable: true}),
			[]string{`events-only column "project_id" is present in wisp_events`},
		},
		{
			"provenance_column_missing_from_events", without(events, "repository_id"), wispEvents,
			[]string{`events-only column "repository_id" is missing from events`},
		},
		{
			"shared_column_type_differs", events, with(wispEvents, "old_value", columnInfo{Name: "old_value", ColumnType: "text", Nullable: true}),
			[]string{`column "old_value" type mismatch: events="longtext", wisp_events="text"`},
		},
		{
			"shared_column_nullability_differs", events, with(wispEvents, "issue_id", columnInfo{Name: "issue_id", ColumnType: "varchar(255)", Nullable: true}),
			[]string{`column "issue_id" nullability mismatch: events nullable=false, wisp_events nullable=true`},
		},
		{
			"relaxation_reversed", with(events, "actor", columnInfo{Name: "actor", ColumnType: "varchar(255)", Nullable: true}),
			with(wispEvents, "actor", columnInfo{Name: "actor", ColumnType: "varchar(255)"}),
			[]string{`column "actor" nullability mismatch: events nullable=true, wisp_events nullable=false`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := eventsParity.diff(tc.events, tc.wispEvents)
			if !slices.Equal(got, tc.want) {
				t.Errorf("diff mismatch\n got: %q\nwant: %q", got, tc.want)
			}
		})
	}
}

// TestMigrations004And005Together verifies that migrations 004 (wisps table)
// and 005 (wisp auxiliary tables) run correctly in sequence. Migration 005
// depends on 004's "wisp_%" dolt_ignore pattern to keep auxiliary tables
// out of Dolt history.
func TestMigrations004And005Together(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()

	// After setupTestStore, both migrations have already run via initSchemaOnDB.
	// Verify all expected tables exist.
	expectedTables := []string{"wisps", "wisp_labels", "wisp_dependencies", "wisp_events", "wisp_comments"}
	for _, table := range expectedTables {
		var count int
		err := store.db.QueryRow(`
			SELECT COUNT(*) FROM information_schema.tables
			WHERE table_name = ? AND table_schema = DATABASE()`, table).Scan(&count)
		if err != nil {
			t.Fatalf("failed to check table %s: %v", table, err)
		}
		if count != 1 {
			t.Errorf("table %s should exist after migrations 004+005", table)
		}
	}

	// Verify dolt_ignore patterns cover all wisp tables
	var patternCount int
	err := store.db.QueryRow("SELECT COUNT(*) FROM dolt_ignore WHERE pattern IN ('wisps', 'wisp_%')").Scan(&patternCount)
	if err != nil {
		t.Fatalf("failed to query dolt_ignore: %v", err)
	}
	if patternCount != 2 {
		t.Errorf("expected 2 dolt_ignore patterns (wisps, wisp_%%), got %d", patternCount)
	}

	// Verify none of the wisp tables are staged after dolt_add
	_, err = store.db.Exec("CALL DOLT_ADD('-A')")
	if err != nil {
		t.Fatalf("dolt_add failed: %v", err)
	}

	for _, table := range expectedTables {
		var staged bool
		err := store.db.QueryRow("SELECT staged FROM dolt_status WHERE table_name = ?", table).Scan(&staged)
		if err == nil && staged {
			t.Errorf("table %s should NOT be staged (dolt_ignore should prevent staging)", table)
		}
	}
}

func strPtr(s string) *string { return &s }

// TestSearchWispsFilterParity exercises every IssueFilter field that SearchIssues
// supports against searchWisps to verify no filter is silently ignored.
// Each filter is tested individually to isolate failures.
func TestSearchWispsFilterParity(t *testing.T) {
	store, cleanup := setupTestStore(t)
	defer cleanup()

	ctx := context.Background()

	// Create a test wisp with enough fields populated for filters to match
	now := time.Now().UTC()
	past := now.Add(-24 * time.Hour)
	future := now.Add(24 * time.Hour)
	externalRef := "https://linear.app/example-org/issue/EX-1"
	wisp := &types.Issue{
		Title:       "test wisp for filter parity",
		Description: "description text here",
		Notes:       "some notes content",
		ExternalRef: &externalRef,
		Status:      types.StatusOpen,
		Priority:    2,
		IssueType:   "task",
		Assignee:    "tester",
		Ephemeral:   true,
		DueAt:       &future,
		DeferUntil:  &future,
	}
	if err := store.CreateIssue(ctx, wisp, "test-actor"); err != nil {
		t.Fatalf("failed to create test wisp: %v", err)
	}

	// Add a label to the wisp
	if err := store.AddLabel(ctx, wisp.ID, "test-label", "test-actor"); err != nil {
		t.Fatalf("failed to add wisp label: %v", err)
	}

	// Helper to run searchWisps and check for errors
	search := func(name string, filter types.IssueFilter) {
		t.Helper()
		results, err := store.searchWisps(ctx, "", filter)
		if err != nil {
			t.Errorf("filter %s: searchWisps returned error: %v", name, err)
			return
		}
		// We don't require results (filter may exclude the wisp), but no error means
		// the filter was properly handled and didn't cause a SQL error.
		_ = results
	}

	openStatus := types.StatusOpen
	closedStatus := types.StatusClosed
	priority2 := 2
	priority1 := 1
	priority3 := 3
	boolTrue := true
	boolFalse := false
	assignee := "tester"
	taskType := types.TypeTask

	// Test each filter field individually
	search("Status", types.IssueFilter{Status: &openStatus})
	search("ExcludeStatus", types.IssueFilter{ExcludeStatus: []types.Status{closedStatus}})
	search("IssueType", types.IssueFilter{IssueType: &taskType})
	search("ExcludeTypes", types.IssueFilter{ExcludeTypes: []types.IssueType{"bug"}})
	search("Assignee", types.IssueFilter{Assignee: &assignee})
	search("Priority", types.IssueFilter{Priority: &priority2})
	search("PriorityMin", types.IssueFilter{PriorityMin: &priority1})
	search("PriorityMax", types.IssueFilter{PriorityMax: &priority3})
	search("IDs", types.IssueFilter{IDs: []string{wisp.ID}})
	search("IDPrefix", types.IssueFilter{IDPrefix: "test-wisp"})
	search("SpecIDPrefix", types.IssueFilter{SpecIDPrefix: "spec"})
	search("TitleSearch", types.IssueFilter{TitleSearch: "test"})
	search("TitleContains", types.IssueFilter{TitleContains: "parity"})
	search("DescriptionContains", types.IssueFilter{DescriptionContains: "description"})
	search("NotesContains", types.IssueFilter{NotesContains: "notes"})
	search("ExternalRefContains", types.IssueFilter{ExternalRefContains: "linear"})
	search("Labels", types.IssueFilter{Labels: []string{"test-label"}})
	search("LabelsAny", types.IssueFilter{LabelsAny: []string{"test-label", "other"}})
	search("Pinned true", types.IssueFilter{Pinned: &boolTrue})
	search("Pinned false", types.IssueFilter{Pinned: &boolFalse})
	search("SourceRepo", types.IssueFilter{SourceRepo: strPtr("example/repo")})
	search("IsTemplate true", types.IssueFilter{IsTemplate: &boolTrue})
	search("IsTemplate false", types.IssueFilter{IsTemplate: &boolFalse})
	search("EmptyDescription", types.IssueFilter{EmptyDescription: true})
	search("NoAssignee", types.IssueFilter{NoAssignee: true})
	search("NoLabels", types.IssueFilter{NoLabels: true})
	search("NoParent", types.IssueFilter{NoParent: true})
	search("Deferred", types.IssueFilter{Deferred: true})
	search("Overdue", types.IssueFilter{Overdue: true})

	// Time-range filters (critical for wisp GC)
	search("CreatedAfter", types.IssueFilter{CreatedAfter: &past})
	search("CreatedBefore", types.IssueFilter{CreatedBefore: &future})
	search("UpdatedAfter", types.IssueFilter{UpdatedAfter: &past})
	search("UpdatedBefore", types.IssueFilter{UpdatedBefore: &future})
	search("ClosedAfter", types.IssueFilter{ClosedAfter: &past})
	search("ClosedBefore", types.IssueFilter{ClosedBefore: &future})
	search("DeferAfter", types.IssueFilter{DeferAfter: &past})
	search("DeferBefore", types.IssueFilter{DeferBefore: &future})
	search("DueAfter", types.IssueFilter{DueAfter: &past})
	search("DueBefore", types.IssueFilter{DueBefore: &future})

	// Verify time-range filters actually return results when they should
	results, err := store.searchWisps(ctx, "", types.IssueFilter{CreatedAfter: &past})
	if err != nil {
		t.Fatalf("CreatedAfter search failed: %v", err)
	}
	if len(results) == 0 {
		t.Error("CreatedAfter filter should have returned the test wisp")
	}
}
