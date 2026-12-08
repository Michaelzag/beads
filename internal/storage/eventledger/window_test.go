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

// render writes a window's steps as heads and "GAP", space separated.
func render(w window) string {
	var out []string
	for _, s := range w.Steps {
		if s.Gap != "" {
			out = append(out, "GAP")
		} else {
			out = append(out, s.Head)
		}
	}
	return strings.Join(out, " ")
}

func TestAnalyzeWindow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rows      []reflogRow
		boundary  string
		marker    string
		want      string
		certified bool
		wantErr   error
		errText   string
	}{
		{
			name:      "certified boundary bounds the interval",
			rows:      rowsOldestFirst("main:r", "ledger:L0", "ledger:B", "main:a", "ledger:x", "main:b", "side:s", "ledger:M", "main:late"),
			boundary:  "B",
			marker:    "M",
			want:      "a b",
			certified: true,
		},
		{
			name:   "initial capture gaps before the oldest retained main state",
			rows:   rowsOldestFirst("main:r", "main:a", "ledger:L0", "ledger:M"),
			marker: "M",
			want:   "GAP r a",
		},
		{
			name:     "boundary evicted from the ring is loss",
			rows:     rowsOldestFirst("main:c", "ledger:L5", "main:d", "ledger:M"),
			boundary: "B",
			marker:   "M",
			want:     "GAP c d",
		},
		{
			name:     "boundary surviving only as a first-observed state is loss",
			rows:     rowsOldestFirst("ledger:B", "main:c", "ledger:M"),
			boundary: "B",
			marker:   "M",
			want:     "GAP c",
		},
		{
			name:     "boundary observed twice is ambiguous loss",
			rows:     rowsOldestFirst("ledger:L0", "ledger:B", "main:a", "ledger:B", "main:b", "ledger:M"),
			boundary: "B",
			marker:   "M",
			want:     "GAP a b",
		},
		{
			name:     "marker without retained predecessor is uncertified",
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
			name:     "missing marker",
			rows:     rowsOldestFirst("ledger:L0", "main:a"),
			boundary: "L0",
			marker:   "M",
			wantErr:  errMarkerAbsent,
		},
		{
			name:      "quiet certified interval proves no change",
			rows:      rowsOldestFirst("main:a", "ledger:L0", "ledger:B", "ledger:x"),
			boundary:  "B",
			wantErr:   errNoChange,
			certified: true,
		},
		{
			name:      "main moved after a certified boundary",
			rows:      rowsOldestFirst("ledger:L0", "ledger:B", "ledger:x", "main:a"),
			boundary:  "B",
			want:      "a",
			certified: true,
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
			if got := render(w); got != tc.want || w.Certified != tc.certified {
				t.Fatalf("window = %q certified %v, want %q certified %v", got, w.Certified, tc.want, tc.certified)
			}
		})
	}
}

// TestReconcile keeps transitions a certified first observation proved when
// the ring evicts the boundary before the marker snapshot.
func TestReconcile(t *testing.T) {
	r1 := rowsOldestFirst("ledger:L0", "ledger:B", "main:a", "ledger:A", "main:b")
	w1, err := analyzeWindow(r1, "B", "")
	if err != nil || !w1.Certified {
		t.Fatalf("first observation: %+v %v", w1, err)
	}
	for _, tc := range []struct {
		name string
		r2   []reflogRow
		want string
	}{
		{"boundary still retained", rowsOldestFirst("ledger:L0", "ledger:B", "main:a", "ledger:A", "main:b", "main:c", "ledger:M"), "a b c"},
		{"anchor proves the overlap", rowsOldestFirst("main:x", "ledger:L9", "ledger:A", "main:b", "main:c", "ledger:M"), "a b c"},
		{"overlap unprovable", rowsOldestFirst("ledger:A", "main:b", "main:c", "ledger:M"), "a b GAP b c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := reconcile(w1, r1, tc.r2, "B", "M", "A")
			if err != nil {
				t.Fatal(err)
			}
			if got := render(w); got != tc.want {
				t.Fatalf("reconciled = %q, want %q", got, tc.want)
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
