package protocol

import (
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

var holderLineagePattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// TestProtocol_HolderLineage checks the holder_lineage that bd show --json
// reports across CLI writes and direct SQL: only an assignee change, including
// one away and back to the same assignee, replaces it.
func TestProtocol_HolderLineage(t *testing.T) {
	t.Parallel()
	if testDoltPort == 3307 {
		t.Fatalf("refusing to initialize a test database on port %d", testDoltPort)
	}
	w := newWorkspace(t, "--server", "--external", "--server-host", "127.0.0.1", "--server-port", strconv.Itoa(testDoltPort))
	id := w.create("Holder lineage", "--assignee", "alice")
	peer := w.create("Unassigned peer")

	lineageOf := func(issue map[string]any) string {
		t.Helper()
		lineage, _ := issue["holder_lineage"].(string)
		if !holderLineagePattern.MatchString(lineage) {
			t.Fatalf("show --json holder_lineage of %v = %#v; want a lowercase UUID", issue["id"], issue["holder_lineage"])
		}
		return lineage
	}
	seen := map[string]string{}
	rotated := func(step string) string {
		t.Helper()
		lineage := lineageOf(w.showJSON(id))
		if prior, ok := seen[lineage]; ok {
			t.Fatalf("%s reused the holder lineage from %s", step, prior)
		}
		seen[lineage] = step
		return lineage
	}
	unchanged := func(want string, args ...string) {
		t.Helper()
		w.run(args...)
		if got := lineageOf(w.showJSON(id)); got != want {
			t.Fatalf("bd %v replaced the holder lineage: %s -> %s", args, want, got)
		}
	}

	created := rotated("create")
	if lineageOf(w.showJSON(peer)) == created {
		t.Fatal("two created issues share a holder lineage")
	}
	unchanged(created, "update", id, "--notes", "progress")
	unchanged(created, "update", id, "--status", "in_progress")
	unchanged(created, "update", id, "--assignee", "alice")
	unchanged(created, "label", "add", id, "repo:alpha")
	unchanged(created, "dep", "add", id, peer)
	unchanged(created, "sql", "UPDATE issues SET holder_lineage = '00000000-0000-4000-8000-000000000000' WHERE id = '"+id+"'")

	w.run("assign", id, "bob")
	away := rotated("assign bob")
	w.run("update", id, "--assignee", "alice")
	back := rotated("assign alice again")
	if issue := w.showJSON(id); issue["assignee"] != "alice" || issue["status"] != "in_progress" {
		t.Fatalf("away and back left %v", issue)
	}

	// The batched multi-ID read reports the same lineages as single reads.
	cmd := exec.Command(w.bd, "show", id, peer, "--json")
	cmd.Dir, cmd.Env = w.dir, w.env()
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("bd show %s %s --json: %v", id, peer, err)
	}
	items := parseJSONOutput(t, string(out))
	if got := lineageOf(findByID(items, id)); got != back {
		t.Fatalf("batched show lineage = %s, single show = %s", got, back)
	}
	if got, want := lineageOf(findByID(items, peer)), lineageOf(w.showJSON(peer)); got != want {
		t.Fatalf("batched peer lineage = %s, single show = %s", got, want)
	}

	w.run("sql", "UPDATE issues SET assignee = 'carol' WHERE id = '"+id+"'")
	rotated("direct SQL assign")
	w.run("assign", id, "")
	rotated("unassign")
	if away == created || back == away {
		t.Fatalf("lineages did not change: %s, %s, %s", created, away, back)
	}

	// A wisp has no lineage; promoting it to an issue gives it one.
	wisp := w.create("Ephemeral work", "--ephemeral", "--assignee", "alice")
	if issue := w.showJSON(wisp); issue["holder_lineage"] != nil {
		t.Fatalf("wisp holder_lineage = %#v; want null", issue["holder_lineage"])
	}
	w.run("promote", wisp)
	if lineage := lineageOf(w.showJSON(wisp)); seen[lineage] != "" {
		t.Fatalf("promoted wisp reused the lineage from %s", seen[lineage])
	}
}

// TestProtocol_HolderLineageSupportedPaths drives bd's own write commands
// only: each assignee change, including away and back, gives a lineage never
// seen before, and nothing else replaces it. Writing an unassigned value to an
// unassigned issue is not an assignee change, whether create left it NULL or
// a release left it empty.
func TestProtocol_HolderLineageSupportedPaths(t *testing.T) {
	t.Parallel()
	if testDoltPort == 3307 {
		t.Fatalf("refusing to initialize a test database on port %d", testDoltPort)
	}
	w := newWorkspace(t, "--server", "--external", "--server-host", "127.0.0.1", "--server-port", strconv.Itoa(testDoltPort))
	held := w.create("Held work", "--assignee", "alice")
	free := w.create("Free work")
	seen := map[string]string{}
	lineageOf := func(id string) string {
		t.Helper()
		issue := w.showJSON(id)
		lineage, _ := issue["holder_lineage"].(string)
		if !holderLineagePattern.MatchString(lineage) {
			t.Fatalf("show --json holder_lineage of %s = %#v; want a lowercase UUID", id, issue["holder_lineage"])
		}
		return lineage
	}
	rotated := func(id, step string) string {
		t.Helper()
		lineage := lineageOf(id)
		if prior, ok := seen[lineage]; ok {
			t.Fatalf("%s reused the holder lineage from %s", step, prior)
		}
		seen[lineage] = step
		return lineage
	}
	unchanged := func(id string, args ...string) {
		t.Helper()
		want := lineageOf(id)
		w.run(args...)
		if got := lineageOf(id); got != want {
			t.Fatalf("bd %v replaced the holder lineage of %s: %s -> %s", args, id, want, got)
		}
	}
	rotated(held, "create held")
	rotated(free, "create free")

	w.run("assign", held, "bob")
	rotated(held, "alice->bob")
	w.run("update", held, "--assignee", "alice")
	rotated(held, "bob->alice")

	unchanged(held, "update", held, "--assignee", "alice")
	unchanged(held, "update", held, "--title", "Held work, renamed")
	unchanged(held, "update", held, "--notes", "progress", "--priority", "1")
	unchanged(held, "update", held, "--status", "in_progress")
	unchanged(held, "label", "add", held, "repo:alpha")
	unchanged(held, "comments", "add", held, "a note")
	unchanged(held, "close", held, "--reason", "done")
	unchanged(held, "reopen", held)
	unchanged(held, "dep", "add", held, free)

	unchanged(free, "update", free, "--assignee", "")
	unchanged(free, "assign", free, "")
	holder := "zagcode-attempt-" + strings.Repeat("c", 24)
	w.run("update", free, "--claim", "--actor", holder)
	rotated(free, "claim")
	unchanged(free, "update", free, "--claim", "--actor", holder)
	w.run("release-claim", free, "--expected-assignee", holder, "--operation-id", "tracker-release:"+strings.Repeat("d", 64))
	rotated(free, "release")
	unchanged(free, "update", free, "--assignee", "")
	unchanged(free, "assign", free, "")

	// An export imported back changes no assignee.
	jsonl := filepath.Join(t.TempDir(), "issues.jsonl")
	w.run("export", "-o", jsonl)
	unchanged(held, "import", jsonl)
	unchanged(free, "import", jsonl)
}
