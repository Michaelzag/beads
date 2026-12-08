package eventledger

import (
	"strings"
	"testing"
)

// snapshot builds oldest-first reflog rows from "ref:commit" pairs.
func snapshot(pairs ...string) []reflogRow {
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

// TestAnchorSplit: only a ledger row proven in the same snapshot anchors it;
// rows before the anchor may repeat an earlier observation, rows after it are
// new, and a snapshot that merely looks like a continuation proves nothing.
func TestAnchorSplit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rows   []reflogRow
		prior  bool
		want   string
		anchor position
		ok     bool
	}{
		{
			name:  "rows after the newest proven ledger row are new",
			rows:  snapshot("main:x", "ledger:L0", "main:a", "ledger:K", "main:b", "main:c"),
			prior: true, want: "~x ~a b c", anchor: position{"K", 2, "c"}, ok: true,
		},
		{
			name: "initial observation has nothing to repeat",
			rows: snapshot("main:r", "ledger:L0", "ledger:I", "main:a"),
			want: "r a", anchor: position{"I", 1, "a"}, ok: true,
		},
		{
			name:  "a lone first-listed ledger row proves nothing",
			rows:  snapshot("ledger:H", "main:a", "main:b"),
			prior: true,
		},
		{
			name:  "a repeated ledger row is not a proven transition",
			rows:  snapshot("ledger:H", "main:a", "ledger:H"),
			prior: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, ok := newestCertified(tc.rows)
			if ok != tc.ok {
				t.Fatalf("anchor found = %v, want %v", ok, tc.ok)
			}
			if !ok {
				return
			}
			if got := render(headsSplit(tc.rows, k, tc.prior)); got != tc.want || anchorAt(tc.rows, k) != tc.anchor {
				t.Fatalf("steps %q anchor %+v, want %q %+v", got, anchorAt(tc.rows, k), tc.want, tc.anchor)
			}
		})
	}
}

// TestJoinMarkerSnapshot: a readable marker snapshot is planned only on a
// proven anchor; otherwise every head it observed joins the retained
// observation, behind an explicit gap.
func TestJoinMarkerSnapshot(t *testing.T) {
	observed := []step{{Gap: "lost"}, {Head: "x", Reobserved: true}}
	for _, tc := range []struct {
		name     string
		rows2    []reflogRow
		want     string
		anchored bool
	}{
		{"anchored on the proven marker", snapshot("ledger:H", "main:x", "main:a", "ledger:M", "main:b"), "GAP ~x GAP ~x ~a b", true},
		{"marker absent: retained", snapshot("ledger:H", "main:x", "main:a"), "GAP ~x GAP ~x ~a", false},
		{"marker unproven: retained", snapshot("main:x", "ledger:M", "main:a"), "GAP ~x GAP ~x ~a", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps, _, anchored, err := joinMarkerSnapshot(observed, tc.rows2, "M")
			if err != nil {
				t.Fatal(err)
			}
			if got := render(steps); got != tc.want || anchored != tc.anchored {
				t.Fatalf("steps %q anchored %v, want %q %v", got, anchored, tc.want, tc.anchored)
			}
		})
	}
	if _, _, _, err := joinMarkerSnapshot(observed, snapshot("ledger:H", "ledger:M", "ledger:X"), "M"); err == nil || !strings.Contains(err.Error(), "another writer") {
		t.Fatalf("foreign ledger write after the marker: %v", err)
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
