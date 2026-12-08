package eventledger

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// rowsOldestFirst builds a reflog snapshot from "ref:commit" pairs written
// oldest first, returning it most recent first as DOLT_REFLOG emits it.
func rowsOldestFirst(pairs ...string) []reflogRow {
	var out []reflogRow
	for _, p := range pairs {
		ref, commit, _ := strings.Cut(p, ":")
		switch ref {
		case "main":
			ref = sourceRef
		case "ledger":
			ref = ledgerRef
		default:
			ref = "refs/heads/" + ref
		}
		out = append(out, reflogRow{Ref: ref, Commit: commit})
	}
	slices.Reverse(out)
	return out
}

func TestAnalyzeWindow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rows      []reflogRow
		boundary  string
		marker    string
		wantHeads []string
		wantLost  bool
		wantInit  bool
		wantErr   error
		errText   string
	}{
		{
			name:      "certified boundary bounds the interval",
			rows:      rowsOldestFirst("main:r", "ledger:L0", "ledger:B", "main:a", "ledger:x", "main:b", "side:s", "ledger:M", "main:late"),
			boundary:  "B",
			marker:    "M",
			wantHeads: []string{"a", "b"},
		},
		{
			name:      "initial capture starts at the oldest retained main state",
			rows:      rowsOldestFirst("main:r", "main:a", "ledger:L0", "ledger:M"),
			marker:    "M",
			wantHeads: []string{"r", "a"},
			wantInit:  true,
		},
		{
			name:      "boundary evicted from the ring is loss",
			rows:      rowsOldestFirst("main:c", "ledger:L5", "main:d", "ledger:M"),
			boundary:  "B",
			marker:    "M",
			wantHeads: []string{"c", "d"},
			wantLost:  true,
		},
		{
			name:      "boundary surviving only as a first-observed state is loss",
			rows:      rowsOldestFirst("ledger:B", "main:c", "ledger:M"),
			boundary:  "B",
			marker:    "M",
			wantHeads: []string{"c"},
			wantLost:  true,
		},
		{
			name:      "boundary observed twice is ambiguous loss",
			rows:      rowsOldestFirst("ledger:L0", "ledger:B", "main:a", "ledger:B", "main:b", "ledger:M"),
			boundary:  "B",
			marker:    "M",
			wantHeads: []string{"a", "b"},
			wantLost:  true,
		},
		{
			name:     "marker without retained predecessor is retried",
			rows:     rowsOldestFirst("main:a", "ledger:M"),
			boundary: "B",
			marker:   "M",
			wantErr:  errMarkerUncertified,
		},
		{
			name:     "another ledger writer after the marker is refused",
			rows:     rowsOldestFirst("ledger:L0", "ledger:M", "ledger:X"),
			boundary: "L0",
			marker:   "M",
			errText:  "another writer",
		},
		{
			name:     "missing marker is refused",
			rows:     rowsOldestFirst("ledger:L0", "main:a"),
			boundary: "L0",
			marker:   "M",
			errText:  "absent",
		},
		{
			name:     "quiet certified interval proves no change",
			rows:     rowsOldestFirst("main:a", "ledger:L0", "ledger:B", "ledger:x"),
			boundary: "B",
			wantErr:  errNoChange,
		},
		{
			name:      "main moved after a certified boundary",
			rows:      rowsOldestFirst("ledger:L0", "ledger:B", "ledger:x", "main:a"),
			boundary:  "B",
			wantHeads: []string{"a"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := analyzeWindow(tc.rows, tc.boundary, tc.marker)
			switch {
			case tc.wantErr != nil:
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			case tc.errText != "":
				if err == nil || !strings.Contains(err.Error(), tc.errText) {
					t.Fatalf("err = %v, want containing %q", err, tc.errText)
				}
				return
			case err != nil:
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(w.Heads, tc.wantHeads) || w.Lost != tc.wantLost || w.Initial != tc.wantInit {
				t.Fatalf("window = %+v, want heads %v lost %v initial %v", w, tc.wantHeads, tc.wantLost, tc.wantInit)
			}
		})
	}
}

func TestLockNameBounded(t *testing.T) {
	if got := LockName("beads/" + Branch); got != "bd_event_ledger:beads" {
		t.Fatalf("revision-qualified name = %q", got)
	}
	if got := LockName(strings.Repeat("x", 80)); len(got) > 64 {
		t.Fatalf("lock name %q exceeds 64 bytes", got)
	}
}
