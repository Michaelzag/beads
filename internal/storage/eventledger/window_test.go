package eventledger

import (
	"errors"
	"strings"
	"testing"
)

// snapshot builds oldest-first reflog rows from "ref:commit[@time]" pairs.
func snapshot(pairs ...string) []reflogRow {
	var out []reflogRow
	for _, p := range pairs {
		ref, rest, _ := strings.Cut(p, ":")
		commit, at, _ := strings.Cut(rest, "@")
		switch ref {
		case "main":
			ref = sourceRef
		case "ledger":
			ref = ledgerRef
		default:
			ref = "refs/heads/" + ref
		}
		out = append(out, reflogRow{Ref: ref, Commit: commit, At: at})
	}
	return out
}

// render writes steps as heads ("~" marks a re-observation) and "GAP".
func render(steps []step) string {
	var out []string
	for _, s := range steps {
		switch {
		case s.Gap != "":
			out = append(out, "GAP")
		case s.Reobserved:
			out = append(out, "~"+s.Head)
		default:
			out = append(out, s.Head)
		}
	}
	return strings.Join(out, " ")
}

func TestContinueFrom(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows []reflogRow
		from position
		want string
		next position
		ok   bool
	}{
		{
			name: "new transitions after the captured rows",
			rows: snapshot("ledger:L0", "ledger:A", "main:a", "main:b", "side:s", "ledger:P", "main:c"),
			from: position{"A", 1, "a"},
			want: "b c", next: position{"P", 1, "c"}, ok: true,
		},
		{
			name: "quiet: nothing after the captured rows",
			rows: snapshot("ledger:L0", "ledger:A", "main:a"),
			from: position{"A", 1, "a"},
			want: "", next: position{"A", 1, "a"}, ok: true,
		},
		{
			name: "anchor evicted",
			rows: snapshot("main:x", "ledger:A", "main:a"),
			from: position{"A", 1, "a"},
		},
		{
			name: "anchor observed twice is not provable",
			rows: snapshot("ledger:L0", "ledger:A", "main:a", "ledger:A"),
			from: position{"A", 0, ""},
		},
		{
			name: "captured rows do not match",
			rows: snapshot("ledger:L0", "ledger:A", "main:z"),
			from: position{"A", 1, "a"},
		},
		{
			name: "fewer rows than captured",
			rows: snapshot("ledger:L0", "ledger:A"),
			from: position{"A", 1, "a"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps, next, ok := continueFrom(tc.rows, tc.from)
			if ok != tc.ok {
				t.Fatalf("ok = %v, want %v", ok, tc.ok)
			}
			if !ok {
				return
			}
			if got := render(steps); got != tc.want || next != tc.next {
				t.Fatalf("steps %q next %+v, want %q %+v", got, next, tc.want, tc.next)
			}
		})
	}
}

func TestRecoverFrom(t *testing.T) {
	for _, tc := range []struct {
		name    string
		first   []reflogRow
		head    string
		rows2   []reflogRow
		want    string
		next    position
		wantErr error
		errText string
	}{
		{
			name:  "first observation continued exactly by the marker snapshot",
			first: snapshot("main:x", "ledger:L0", "ledger:H", "main:a"),
			head:  "H",
			rows2: snapshot("ledger:L0", "ledger:H", "main:a", "main:b", "ledger:M", "main:c"),
			want:  "GAP x a b c", next: position{"M", 1, "c"},
		},
		{
			name:  "a full ring evicted only first's oldest record",
			first: snapshot("main:x@1", "ledger:H@1", "main:a@2", "main:b@3"),
			head:  "H",
			rows2: snapshot("ledger:H@2", "main:a@2", "main:b@3", "main:c@4", "ledger:M@5"),
			want:  "GAP x a b c", next: position{"M", 0, ""},
		},
		{
			name:  "nothing evicted between the two reads",
			first: snapshot("main:x", "ledger:H", "main:a"),
			head:  "H",
			rows2: snapshot("main:x", "ledger:H", "main:a", "main:b", "ledger:M", "main:c"),
			want:  "GAP x a b c", next: position{"M", 1, "c"},
		},
		{
			name:  "evicted overlap keeps the first observation and gaps the rest",
			first: snapshot("main:x", "ledger:H", "main:a"),
			head:  "H",
			rows2: snapshot("main:b", "ledger:H", "ledger:M"),
			want:  "GAP x a GAP ~b", next: position{"M", 0, ""},
		},
		{
			name:    "marker without retained predecessor",
			first:   snapshot("ledger:H"),
			head:    "H",
			rows2:   snapshot("main:a", "ledger:M"),
			wantErr: errMarkerUncertified,
		},
		{
			name:    "marker absent",
			first:   snapshot("ledger:H"),
			head:    "H",
			rows2:   snapshot("ledger:H", "main:a"),
			wantErr: errMarkerAbsent,
		},
		{
			name:    "another ledger writer after the marker",
			first:   snapshot("ledger:H"),
			head:    "H",
			rows2:   snapshot("ledger:H", "ledger:M", "ledger:X"),
			errText: "another writer",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps, next, err := recoverFrom(tc.first, tc.head, tc.rows2, "M", "lost")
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
			if got := render(steps); got != tc.want || next != tc.next {
				t.Fatalf("steps %q next %+v, want %q %+v", got, next, tc.want, tc.next)
			}
		})
	}
}

func TestMarkerAbsent(t *testing.T) {
	if _, err := markerEnd(snapshot("main:a"), "M"); !errors.Is(err, errMarkerAbsent) {
		t.Fatalf("err = %v, want %v", err, errMarkerAbsent)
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
