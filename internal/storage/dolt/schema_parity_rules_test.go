package dolt

import (
	"fmt"
	"slices"
	"sort"
	"testing"
)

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
