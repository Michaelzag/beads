package protocol

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func TestProtocol_CloseAssignedReceipt(t *testing.T) {
	t.Parallel()
	if testDoltPort == 3307 {
		t.Fatalf("refusing to initialize a test database on port %d", testDoltPort)
	}
	w := newWorkspace(t, "--server", "--external", "--server-host", "127.0.0.1", "--server-port", strconv.Itoa(testDoltPort))
	const (
		holder     = "operator-cafe"
		acceptance = "Confirm the recorded acceptance."
		reason     = "  Checked the completed work: Café.\n"
	)
	digest := func(s string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s))) }
	acceptanceDigest, labelsDigest := digest(acceptance), digest("repo:alpha\nrepo:beta")
	digests := []string{"--expected-acceptance-digest=" + acceptanceDigest, "--expected-repo-labels-digest=" + labelsDigest}
	operation := func(n int) string { return fmt.Sprintf("seat-close:%064x", n) }
	create := func() string {
		return w.create("Ordinary assigned closure", "--acceptance", acceptance, "--labels", "repo:beta,ignored,repo:alpha")
	}
	invoke := func(actor, id, op, closeReason string, flags ...string) (string, error) {
		cmd := exec.Command(w.bd, append([]string{"close-assigned", id, "--json", "--dolt-auto-commit", "on", "--operation-id=" + op, "--reason=" + closeReason}, flags...)...)
		cmd.Dir = w.dir
		cmd.Env = append(w.env(), "BD_JSON_ENVELOPE=1", "BEADS_ACTOR="+actor)
		out, err := cmd.Output()
		if exitErr, ok := err.(*exec.ExitError); ok {
			return string(out), fmt.Errorf("%w: %s", err, exitErr.Stderr)
		}
		return string(out), err
	}
	assertReceipt := func(actor, id, op, outcome, refusal string, flags ...string) map[string]string {
		t.Helper()
		out, err := invoke(actor, id, op, reason, flags...)
		if err != nil {
			t.Fatalf("close assigned: %v", err)
		}
		want := map[string]string{
			"outcome":                     outcome,
			"work_item_id":                id,
			"expected_assignee":           actor,
			"expected_acceptance_digest":  acceptanceDigest,
			"expected_repo_labels_digest": labelsDigest,
			"operation_id":                op,
			"close_reason":                reason,
		}
		if outcome == "missing" {
			want["expected_acceptance_digest"] = ""
			want["expected_repo_labels_digest"] = ""
		}
		if refusal != "" {
			want["reason"] = refusal
		}
		var got map[string]string
		if err := json.Unmarshal([]byte(out), &got); err != nil || !maps.Equal(got, want) {
			t.Fatalf("receipt = %s (%v), want %v", out, err, want)
		}
		return got
	}
	assertConflict := func(actor, id, op, closeReason string, flags ...string) {
		t.Helper()
		out, err := invoke(actor, id, op, closeReason, flags...)
		if err == nil || !strings.Contains(err.Error(), "already bound to a different close") || strings.Contains(out, `"outcome"`) {
			t.Fatalf("conflicting intent must not expose receipt: output %q, error %v", out, err)
		}
	}

	id := create()
	w.run("update", id, "--assignee="+holder)
	if observed := w.showJSON(id); observed["assignee"] != holder || observed["status"] != "open" {
		t.Fatalf("expected an open item externally observed under %s, got %v", holder, observed)
	}
	w.run("update", id, "--assignee=")
	before := w.showJSON(id)
	if before["status"] != "open" || before["assignee"] != nil && before["assignee"] != "" || before["close_reason"] != nil {
		t.Fatalf("expected open unassigned fixture without a close reason, got %v", before)
	}
	assertReceipt(holder, id, operation(1), "missing", "", "--receipt-only", "--readonly")
	refused := assertReceipt(holder, id, operation(1), "refused", "custody_mismatch", digests...)
	after := w.showJSON(id)
	for _, field := range []string{"status", "assignee", "close_reason", "updated_at"} {
		if after[field] != before[field] {
			t.Fatalf("refusal changed %s from %v to %v", field, before[field], after[field])
		}
	}
	w.run("update", id, "--assignee="+holder)
	if replay := assertReceipt(holder, id, operation(1), "refused", "custody_mismatch", digests...); !maps.Equal(replay, refused) {
		t.Fatalf("refusal was not terminal: %v != %v", replay, refused)
	}
	assertReceipt(holder, id, operation(1), "refused", "custody_mismatch", "--receipt-only")
	assertReceipt("different-holder", id, operation(2), "refused", "custody_mismatch", digests...)
	assertReceipt(strings.ToUpper(holder), id, operation(3), "refused", "custody_mismatch", digests...)
	assertReceipt(holder, strings.ToUpper(id), operation(4), "refused", "not_found", digests...)

	for _, invalid := range []struct {
		actor, op, reason string
		flags             []string
	}{
		{holder, operation(5), " \t", digests},
		{holder, operation(5), "closed", digests},
		{holder, operation(5), reason, nil},
		{holder, operation(5), reason, []string{"--receipt-only", digests[0]}},
		{holder, operation(5), reason, []string{"--receipt-only", "--expected-acceptance-digest=", "--expected-repo-labels-digest="}},
		{holder, "tracker-close:" + strings.Repeat("a", 64), reason, digests},
		{"", operation(5), reason, digests},
		{holder, operation(5), reason, append(digests, "--actor="+holder)},
		{holder, operation(5), reason, append(digests, "--expected-assignee="+holder)},
		{holder, operation(5), reason, append(digests, "--force")},
		{holder, operation(5), reason, append(digests, "--seat="+holder)},
	} {
		out, err := invoke(invalid.actor, id, invalid.op, invalid.reason, invalid.flags...)
		if err == nil || strings.Contains(out, `"outcome"`) {
			t.Fatalf("expected invalid command without receipt: %+v got %q (%v)", invalid, out, err)
		}
	}

	claimed := create()
	w.run("update", claimed, "--claim", "--actor", holder)
	if got := w.showJSON(claimed); got["status"] != "in_progress" || got["assignee"] != holder {
		t.Fatalf("claim fixture: %v", got)
	}
	dependent := create()
	w.run("dep", "add", dependent, id)
	for n, item := range []string{id, claimed} {
		op := operation(5 + n)
		assertReceipt(holder, item, op, "closed", "", digests...)
		got := w.showJSON(item)
		if got["status"] != "closed" || got["assignee"] != holder || got["close_reason"] != reason {
			t.Fatalf("close did not preserve exact reason or assignee: %v", got)
		}
		assertReceipt(holder, item, op, "closed", "", digests...)
		w.run("update", item, "--acceptance=Acceptance changed after the committed close.")
		w.run("label", "add", item, "repo:later")
		assertReceipt(holder, item, op, "closed", "", "--receipt-only", "--readonly")
		assertConflict(holder, item, op, reason, "--receipt-only", "--expected-acceptance-digest="+digest("wrong"), digests[1])
		assertConflict(holder, item, op, "Another legitimate close reason.", "--receipt-only")
		assertConflict(holder, item+"x", op, reason, "--receipt-only")
		assertConflict("different-holder", item, op, reason, "--receipt-only")
	}
	if got := w.showJSON(dependent); got["status"] != "open" || got["close_reason"] != nil {
		t.Fatalf("closing a blocker cascaded to its dependent: %v", got)
	}
}
