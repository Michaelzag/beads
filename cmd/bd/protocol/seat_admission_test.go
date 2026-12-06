package protocol

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/doltutil"
)

const seatFenceTestActor = "atlas:seat-fence"

type seatTestRun struct {
	stdout, stderr string
	code           int
}

// runSeatTest runs bd with only the given literal actor and optional seed
// file path in its test environment, capturing stdout separately.
func runSeatTest(t *testing.T, w *workspace, actor, keyFile string, stdin []byte, args ...string) seatTestRun {
	t.Helper()
	cmd := exec.Command(w.bd, args...)
	cmd.Dir = w.dir
	cmd.Env = w.env()
	if actor != "" {
		cmd.Env = append(cmd.Env, "BEADS_ACTOR="+actor)
	}
	if keyFile != "" {
		cmd.Env = append(cmd.Env, "ATLAS_SEAT_OBSERVATION_KEY_FILE="+keyFile)
	}
	cmd.Stdin = bytes.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	run := seatTestRun{}
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("run bd %s: %v", strings.Join(args, " "), err)
		}
		run.code = exitErr.ExitCode()
	}
	run.stdout, run.stderr = stdout.String(), stderr.String()
	return run
}

func seatTestJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// seatTestNormalize round-trips a value so it compares equal to decoded output.
func seatTestNormalize(t *testing.T, v any) any {
	t.Helper()
	var out any
	if err := json.Unmarshal(seatTestJSON(t, v), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func seatTestWith(base map[string]any, overrides map[string]any) map[string]any {
	out := maps.Clone(base)
	for key, value := range overrides {
		if value == nil {
			delete(out, key)
			continue
		}
		out[key] = value
	}
	return out
}

func assertSeatMissObservation(t *testing.T, run seatTestRun, publicKey ed25519.PublicKey, wantPayload map[string]any) {
	t.Helper()
	var out map[string]any
	if run.code != 0 || json.Unmarshal([]byte(run.stdout), &out) != nil || len(out) != 2 || out["status"] != "fenced_not_applied" {
		t.Fatalf("expected sealed fenced_not_applied, got exit %d: stdout=%s stderr=%s", run.code, run.stdout, run.stderr)
	}
	envelope, ok := out["observation"].(map[string]any)
	if !ok || len(envelope) != 2 {
		t.Fatalf("expected exact observation envelope: %s", run.stdout)
	}
	payloadHex, _ := envelope["payload_hex"].(string)
	signatureHex, _ := envelope["signature_hex"].(string)
	payload, payloadErr := hex.DecodeString(payloadHex)
	signature, signatureErr := hex.DecodeString(signatureHex)
	if payloadErr != nil || signatureErr != nil || len(signature) != ed25519.SignatureSize ||
		payloadHex != hex.EncodeToString(payload) || signatureHex != hex.EncodeToString(signature) {
		t.Fatal("expected lowercase payload and 64-byte Ed25519 signature hex")
	}
	if !ed25519.Verify(publicKey, append([]byte("atlas-tracker-miss:v1\x00"), payload...), signature) {
		t.Fatal("observation signature does not authenticate the exact payload bytes")
	}
	var got any
	if err := json.Unmarshal(payload, &got); err != nil || !reflect.DeepEqual(got, seatTestNormalize(t, wantPayload)) {
		t.Fatalf("payload = %s, want %s (decode: %v)", payload, seatTestJSON(t, wantPayload), err)
	}
}

func TestProtocol_SeatAdmission(t *testing.T) {
	t.Parallel()
	if testDoltPort == 3307 {
		t.Fatalf("refusing to initialize a test database on port %d", testDoltPort)
	}
	w := newWorkspace(t, "--server", "--external", "--server-host", "127.0.0.1", "--server-port", strconv.Itoa(testDoltPort))

	var metadata struct {
		DoltDatabase string `json:"dolt_database"`
	}
	raw, err := os.ReadFile(filepath.Join(w.dir, ".beads", "metadata.json"))
	if err != nil || json.Unmarshal(raw, &metadata) != nil || metadata.DoltDatabase == "" {
		t.Fatalf("read tracker namespace from metadata.json: %v: %s", err, raw)
	}
	dsn := doltutil.ServerDSN{Host: "127.0.0.1", Port: testDoltPort, User: "root", Database: metadata.DoltDatabase}
	db, err := sql.Open("mysql", dsn.String())
	if err != nil {
		t.Fatalf("open disposable Dolt witness: %v", err)
	}
	defer db.Close()

	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = byte(i)
	}
	publicKey := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	keyFile := filepath.Join(t.TempDir(), "observation-seed")
	if err := os.WriteFile(keyFile, seed, 0600); err != nil {
		t.Fatal(err)
	}

	const (
		acceptance  = "Settle the exact seat receipt, including UTF-8: Café."
		holder      = "zagcode-seat-holder-aaaaaaaaaaaa"
		otherHolder = "zagcode-seat-holder-bbbbbbbbbbbb"
		seatID      = "registered-seat-0001"
		closeReason = "Implemented the seat close path and verified its committed receipt."
	)
	digest := func(s string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s))) }
	id := w.create("Seat admission test issue", "--acceptance", acceptance,
		"--labels", "repo:beta,ignored,repo:Alpha", "--assignee", holder)
	prefix, _, _ := strings.Cut(id, "-")

	claim := map[string]any{
		"project_key": "atlas", "seat_id": seatID, "request_id": "request-claim-1",
		"tracker_namespace": metadata.DoltDatabase, "device_id": "device-0001", "epoch": 1,
		"runtime_binding_id": "runtime-binding-0001", "session_id": "session-0001", "generation": 1,
		"operation": "claim", "work_item_id": id, "body_sha256": strings.Repeat("a", 64), "assignee_slug": holder,
	}
	closeRead := seatTestWith(claim, map[string]any{
		"request_id": "request-close-1", "operation": "close", "body_sha256": strings.Repeat("b", 64),
		"delivery_audit": map[string]any{"result": "passed"},
	})
	closeApply := seatTestWith(closeRead, map[string]any{
		"close_reason":                closeReason,
		"expected_acceptance_digest":  digest(acceptance),
		"expected_repo_labels_digest": digest("repo:Alpha\nrepo:beta"),
	})

	admissionWithKey := func(keyFile, actor, mode string, stdin []byte, flags ...string) seatTestRun {
		t.Helper()
		return runSeatTest(t, w, actor, keyFile, stdin, append([]string{"seat-admission", mode, "--json"}, flags...)...)
	}
	admission := func(actor, mode string, stdin []byte, flags ...string) seatTestRun {
		t.Helper()
		return admissionWithKey("", actor, mode, stdin, flags...)
	}
	fence := func(actor, mode string, stdin []byte, flags ...string) seatTestRun {
		t.Helper()
		return runSeatTest(t, w, actor, "", stdin, append([]string{"seat-fence", mode, "--json"}, flags...)...)
	}
	assertResult := func(run seatTestRun, want any) {
		t.Helper()
		var got any
		if run.code != 0 {
			t.Fatalf("expected exit 0, got %d: stdout=%s stderr=%s", run.code, run.stdout, run.stderr)
		}
		dec := json.NewDecoder(strings.NewReader(run.stdout))
		if err := dec.Decode(&got); err != nil || dec.More() {
			t.Fatalf("stdout is not exactly one JSON value (%v): %s", err, run.stdout)
		}
		if want = seatTestNormalize(t, want); !reflect.DeepEqual(got, want) {
			t.Fatalf("result = %s, want %s", run.stdout, seatTestJSON(t, want))
		}
	}
	assertRefused := func(name string, run seatTestRun) {
		t.Helper()
		if run.code == 0 || strings.TrimSpace(run.stdout) != "" {
			t.Fatalf("%s: expected a refusal without result output, got exit %d: stdout=%s stderr=%s", name, run.code, run.stdout, run.stderr)
		}
	}
	settled := func(intent map[string]any, disposition string) map[string]any {
		receipt := seatTestWith(intent, map[string]any{
			"disposition": disposition, "close_reason": nil,
			"expected_acceptance_digest": nil, "expected_repo_labels_digest": nil,
		})
		return map[string]any{"status": "settled", "receipt": receipt}
	}
	fenceRow := func(epoch int, op string) map[string]any {
		return map[string]any{"seat_id": seatID, "epoch": epoch, "move_id": op}
	}

	// Protected provisioning initializes the fence; an exact retry replays it.
	provision := seatTestJSON(t, map[string]any{"seat_id": seatID, "provisioning_id": "provision-0001", "target_epoch": 1})
	assertResult(fence(seatFenceTestActor, "provision", provision), fenceRow(1, "provision-0001"))
	assertResult(fence(seatFenceTestActor, "provision", provision), fenceRow(1, "provision-0001"))
	readFence := seatTestJSON(t, map[string]any{"seat_id": seatID})
	assertResult(fence(seatFenceTestActor, "read", readFence), fenceRow(1, "provision-0001"))
	assertResult(fence(seatFenceTestActor, "read", readFence, "--readonly"), fenceRow(1, "provision-0001"))
	provisionRead := map[string]any{"seat_id": seatID, "provisioning_id": "provision-0001"}
	provisionReadJSON := seatTestJSON(t, provisionRead)
	assertResult(fence(seatFenceTestActor, "provision-read", provisionReadJSON), fenceRow(1, "provision-0001"))

	// Early actor refusals run before any store work.
	claimJSON := seatTestJSON(t, claim)
	assertRefused("missing actor", admission("", "apply", claimJSON))
	assertRefused("actor is not the assignee_slug", admission(otherHolder, "apply", claimJSON))
	assertRefused("read actor is not the assignee_slug", admission(otherHolder, "read", claimJSON))
	assertRefused("actor flag override", admission(holder, "apply", claimJSON, "--actor", holder))
	fenceAssignee := seatTestJSON(t, seatTestWith(claim, map[string]any{"assignee_slug": seatFenceTestActor}))
	assertRefused("fence actor admission", admission(seatFenceTestActor, "apply", fenceAssignee))
	assertRefused("fence actor admission read", admission(seatFenceTestActor, "read", fenceAssignee))
	assertRefused("admission actor fence provision", fence(holder, "provision", provision))
	assertRefused("admission actor fence read", fence(holder, "read", readFence))
	assertRefused("missing fence actor", fence("", "read", readFence))
	assertRefused("fence actor flag override", fence(seatFenceTestActor, "read", readFence, "--actor", seatFenceTestActor))
	assertRefused("admission actor provision-read", fence(holder, "provision-read", provisionReadJSON))
	assertRefused("missing provision-read actor", fence("", "provision-read", provisionReadJSON))
	assertRefused("provision-read actor flag override", fence(seatFenceTestActor, "provision-read", provisionReadJSON, "--actor", seatFenceTestActor))

	// Early wire refusals: mode, size, encoding and exact keys.
	assertRefused("unknown admission mode", admission(holder, "apply-close", claimJSON))
	assertRefused("extra admission argument", runSeatTest(t, w, holder, "", claimJSON, "seat-admission", "apply", "read"))
	assertRefused("unknown fence mode", fence(seatFenceTestActor, "move", readFence))
	trimmed := strings.TrimSuffix(string(claimJSON), "}")
	for name, stdin := range map[string][]byte{
		"empty stdin":                nil,
		"trailing object":            append(append([]byte{}, claimJSON...), []byte("{}")...),
		"trailing garbage":           append(append([]byte{}, claimJSON...), []byte(" x")...),
		"duplicate key":              []byte(trimmed + `,"epoch":1}`),
		"unknown key":                []byte(trimmed + `,"extra":"x"}`),
		"null value":                 []byte(strings.Replace(string(claimJSON), `"device_id":"device-0001"`, `"device_id":null`, 1)),
		"string epoch":               []byte(strings.Replace(string(claimJSON), `"epoch":1`, `"epoch":"1"`, 1)),
		"fractional epoch":           []byte(strings.Replace(string(claimJSON), `"epoch":1`, `"epoch":1.5`, 1)),
		"missing key":                seatTestJSON(t, seatTestWith(claim, map[string]any{"session_id": nil})),
		"invalid UTF-8":              []byte(strings.Replace(string(claimJSON), "device-0001", "device-\xff", 1)),
		"unpaired surrogate":         []byte(strings.Replace(string(claimJSON), "device-0001", `device-\ud800`, 1)),
		"oversized":                  append(append([]byte{}, claimJSON...), bytes.Repeat([]byte(" "), 64*1024)...),
		"not an object":              seatTestJSON(t, []any{claim}),
		"legacy assignee alias":      seatTestJSON(t, seatTestWith(claim, map[string]any{"assignee_slug": nil, "assignee": holder})),
		"assignee alias beside slug": seatTestJSON(t, seatTestWith(claim, map[string]any{"assignee": holder})),
		"missing assignee_slug":      seatTestJSON(t, seatTestWith(claim, map[string]any{"assignee_slug": nil})),
		"null assignee_slug":         []byte(strings.Replace(string(claimJSON), fmt.Sprintf(`"assignee_slug":%q`, holder), `"assignee_slug":null`, 1)),
		"claim delivery audit":       seatTestJSON(t, seatTestWith(claim, map[string]any{"delivery_audit": map[string]any{"result": "passed"}})),
		"claim null delivery audit":  []byte(trimmed + `,"delivery_audit":null}`),
		"claim close conditions":     seatTestJSON(t, seatTestWith(claim, map[string]any{"close_reason": closeReason})),
		"close apply incomplete":     seatTestJSON(t, seatTestWith(closeApply, map[string]any{"expected_repo_labels_digest": nil})),
		"close missing audit":        seatTestJSON(t, seatTestWith(closeApply, map[string]any{"delivery_audit": nil})),
		"passed with rationale":      seatTestJSON(t, seatTestWith(closeApply, map[string]any{"delivery_audit": map[string]any{"result": "passed", "rationale": "x"}})),
		"skipped no rationale":       seatTestJSON(t, seatTestWith(closeApply, map[string]any{"delivery_audit": map[string]any{"result": "skipped"}})),
		"unknown operation":          seatTestJSON(t, seatTestWith(claim, map[string]any{"operation": "release"})),
	} {
		assertRefused(name, admission(holder, "apply", stdin))
	}
	assertRefused("close read with conditions", admission(holder, "read", seatTestJSON(t, closeApply)))
	assertRefused("read legacy assignee alias", admission(holder, "read", seatTestJSON(t, seatTestWith(claim, map[string]any{"assignee_slug": nil, "assignee": holder}))))
	for name, stdin := range map[string][]byte{
		"advance from zero":     seatTestJSON(t, map[string]any{"seat_id": seatID, "expected_epoch": 0, "next_epoch": 1, "move_id": "move-zero"}),
		"advance non-adjacent":  seatTestJSON(t, map[string]any{"seat_id": seatID, "expected_epoch": 1, "next_epoch": 3, "move_id": "move-skip"}),
		"advance missing move":  seatTestJSON(t, map[string]any{"seat_id": seatID, "expected_epoch": 1, "next_epoch": 2}),
		"advance unknown key":   seatTestJSON(t, map[string]any{"seat_id": seatID, "expected_epoch": 1, "next_epoch": 2, "move_id": "m", "namespace": "x"}),
		"advance as read shape": readFence,
	} {
		assertRefused(name, fence(seatFenceTestActor, "advance", stdin))
	}
	assertRefused("read with provision keys", fence(seatFenceTestActor, "read", provision))
	assertRefused("provision-read without provisioning_id", fence(seatFenceTestActor, "provision-read", readFence))
	assertRefused("provision-read with target_epoch", fence(seatFenceTestActor, "provision-read", provision))
	for _, field := range []string{"expected_epoch", "next_epoch", "move_id", "key_file"} {
		input := seatTestJSON(t, seatTestWith(provisionRead, map[string]any{field: "extra"}))
		assertRefused("provision-read with "+field, fence(seatFenceTestActor, "provision-read", input))
	}

	// Writes honor read-only mode; lookups stay available.
	assertRefused("readonly apply", admission(holder, "apply", claimJSON, "--readonly"))
	assertRefused("readonly provision", fence(seatFenceTestActor, "provision", provision, "--readonly"))
	assertResult(fence(seatFenceTestActor, "read", readFence), fenceRow(1, "provision-0001"))

	// None of the refusals left a receipt or moved the issue.
	assertResult(admission(holder, "read", claimJSON), map[string]any{"status": "unknown"})
	if issue := w.showJSON(id); issue["status"] != "open" || issue["assignee"] != holder {
		t.Fatalf("issue changed by a refused request: %v", issue)
	}

	// Before the move, the same protected lookup of a never-applied request
	// cannot sign anything. Use a separate issue so any stale write is visible.
	staleID := w.create("Never-applied seat admission", "--assignee", holder)
	otherID := w.create("Unrelated item for mismatched slug retry", "--assignee", otherHolder)
	staleClaim := seatTestWith(claim, map[string]any{
		"request_id": "request-claim-stale", "body_sha256": strings.Repeat("c", 64), "work_item_id": staleID,
	})
	stale := seatTestJSON(t, staleClaim)
	unknown := map[string]any{"status": "unknown"}
	assertResult(admissionWithKey(keyFile, holder, "read", stale, "--readonly"), unknown)

	// Exact claim, then readback of the committed receipt. An acquired
	// receipt holds the holder lineage that show reports for the claimed item.
	lineage, _ := w.showJSON(id)["holder_lineage"].(string)
	if lineage == "" {
		t.Fatalf("show --json reported no holder lineage for %s", id)
	}
	acquired := settled(claim, "acquired")
	acquired["receipt"].(map[string]any)["holder_lineage"] = lineage
	assertResult(admission(holder, "apply", claimJSON), acquired)
	receiptID := func(requestID string) string {
		coords := seatTestJSON(t, [3]string{"atlas", seatID, requestID})
		return fmt.Sprintf("_seat_operation_receipt_v1:%x", sha256.Sum256(coords))
	}
	history := func(key string) seatTestRun {
		input := seatTestJSON(t, map[string]any{"work_item_id": id, "receipt_id": key})
		cmd := exec.Command(w.bd, "seat-receipt-history", "--json", "--readonly")
		cmd.Dir, cmd.Env = w.dir, append(w.env(), "BD_OTEL_STDOUT=true")
		cmd.Stdin = bytes.NewReader(input)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		run := seatTestRun{}
		if err := cmd.Run(); err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatal(err)
			}
			run.code = exitErr.ExitCode()
		}
		run.stdout, run.stderr = stdout.String(), stderr.String()
		return run
	}
	readHead := func() string {
		t.Helper()
		var hash string
		if err := db.QueryRowContext(t.Context(), "SELECT DOLT_HASHOF('HEAD')").Scan(&hash); err != nil {
			t.Fatalf("read tracker HEAD: %v", err)
		}
		return hash
	}
	key, claimHead := receiptID("request-claim-1"), readHead()
	assertHistory := func(changed bool, currentLineage any) {
		t.Helper()
		head := readHead()
		assertResult(history(key), map[string]any{
			"status": "available", "work_item_id": id, "receipt_id": key,
			"tracker_namespace": metadata.DoltDatabase, "branch": "main", "head": head,
			"issue": map[string]any{"status": "in_progress", "assignee": holder, "holder_lineage": currentLineage},
			"receipt": map[string]any{
				"id": key, "disposition": "acquired", "assignee_slug": holder, "holder_lineage": lineage,
				"found_in": "head", "introducing_commit": claimHead,
			},
			"receipt_commit_is_ancestor": true, "issue_changed_since_receipt": changed,
		})
		if after := readHead(); after != head {
			t.Fatalf("history read moved tracker HEAD: %s -> %s", head, after)
		}
	}
	assertUnavailableHistory := func(key, reason string) {
		t.Helper()
		run := history(key)
		var got map[string]any
		want := map[string]any{"status": "unavailable", "reason": reason, "work_item_id": id, "receipt_id": key}
		if err := json.Unmarshal([]byte(run.stdout), &got); err != nil || run.code == 0 || !reflect.DeepEqual(got, want) {
			t.Fatalf("want unavailable history %v: exit %d, stdout=%s stderr=%s (%v)", want, run.code, run.stdout, run.stderr, err)
		}
	}
	assertHistory(false, lineage)
	assertUnavailableHistory(receiptID("not-a-claim"), "receipt_missing")
	assertRefused("malformed receipt history key", history(key[:len(key)-1]+"G"))
	assertResult(admission(holder, "read", claimJSON, "--readonly"), acquired)
	assertResult(admission(holder, "apply", claimJSON), acquired)
	wrongSlugClaim := seatTestJSON(t, seatTestWith(claim, map[string]any{"assignee_slug": otherHolder}))
	assertRefused("apply mismatched assignee_slug after committed claim", admission(otherHolder, "apply", wrongSlugClaim))
	assertRefused("read mismatched assignee_slug after committed claim", admission(otherHolder, "read", wrongSlugClaim, "--readonly"))
	assertRefused("read committed claim with mismatched actor", admission(otherHolder, "read", claimJSON, "--readonly"))
	if issue := w.showJSON(id); issue["status"] != "in_progress" || issue["assignee"] != holder || issue["holder_lineage"] != lineage {
		t.Fatalf("claimed issue = %v", issue)
	}
	if issue := w.showJSON(otherID); issue["status"] != "open" || issue["assignee"] != otherHolder {
		t.Fatalf("unrelated issue changed by mismatched slug retry: %v", issue)
	}

	// Away and back to the same slug: the item is again the holder's and in
	// progress, but its lineage no longer matches. Replay keeps the receipt.
	w.run("update", id, "--assignee", otherHolder)
	w.run("update", id, "--assignee", holder)
	if issue := w.showJSON(id); issue["status"] != "in_progress" || issue["assignee"] != holder ||
		issue["holder_lineage"] == lineage || !holderLineagePattern.MatchString(fmt.Sprint(issue["holder_lineage"])) {
		t.Fatalf("issue after away and back = %v; want a new lineage, not %s", issue, lineage)
	}
	assertHistory(true, w.showJSON(id)["holder_lineage"])
	assertResult(admission(holder, "apply", claimJSON), acquired)
	assertResult(admission(holder, "read", claimJSON, "--readonly"), acquired)

	// An internal view returns only comparable digests, even when the issue
	// is held by another seat. Only the guarded apply can settle a refusal.
	wantView := map[string]any{
		"expected_acceptance_digest":  digest(acceptance),
		"expected_repo_labels_digest": digest("repo:Alpha\nrepo:beta"),
	}
	closeReadJSON := seatTestJSON(t, closeRead)
	assertResult(admission(holder, "close-view", closeReadJSON, "--readonly"), wantView)
	assertRefused("close-view mismatched process actor", admission(otherHolder, "close-view", closeReadJSON))
	assertRefused("close-view actor flag override", admission(holder, "close-view", closeReadJSON, "--actor", holder))
	fenceClose := seatTestWith(closeRead, map[string]any{"assignee_slug": seatFenceTestActor})
	assertRefused("close-view fence actor", admission(seatFenceTestActor, "close-view", seatTestJSON(t, fenceClose)))
	assertRefused("close-view claim", admission(holder, "close-view", claimJSON))
	assertRefused("close-view with effect fields", admission(holder, "close-view", seatTestJSON(t, closeApply)))
	for name, changed := range map[string]map[string]any{
		"missing audit":   {"delivery_audit": nil},
		"wrong namespace": {"tracker_namespace": "not_" + metadata.DoltDatabase},
		"prefix alias":    {"work_item_id": id[:len(id)-1]},
		"case alias":      {"work_item_id": strings.ToUpper(id)},
		"unknown issue":   {"work_item_id": "unknown-issue"},
	} {
		assertRefused("close-view "+name, admission(holder, "close-view", seatTestJSON(t, seatTestWith(closeRead, changed))))
	}
	wrongSeatFields := map[string]any{"assignee_slug": otherHolder, "request_id": "request-close-wrong-seat"}
	wrongSeatClose := seatTestWith(closeRead, wrongSeatFields)
	assertResult(admission(otherHolder, "close-view", seatTestJSON(t, wrongSeatClose), "--readonly"), wantView)
	assertResult(admission(otherHolder, "read", seatTestJSON(t, wrongSeatClose), "--readonly"), unknown)
	wrongSeatRefusal := settled(wrongSeatClose, "refused")
	wrongSeatRefusal["receipt"].(map[string]any)["reason"] = "custody_mismatch"
	assertResult(admission(otherHolder, "apply", seatTestJSON(t, seatTestWith(closeApply, wrongSeatFields))), wrongSeatRefusal)

	// Exact ordinary close, then readback without the effect fields.
	assertResult(admission(holder, "read", seatTestJSON(t, closeRead)), map[string]any{"status": "unknown"})
	assertResult(admission(holder, "apply", seatTestJSON(t, closeApply)), settled(closeRead, "closed"))
	assertResult(admission(holder, "read", seatTestJSON(t, closeRead)), settled(closeRead, "closed"))
	assertUnavailableHistory(receiptID("request-close-1"), "receipt_not_acquired")
	wrongSlugCloseRead := seatTestJSON(t, seatTestWith(closeRead, map[string]any{"assignee_slug": otherHolder}))
	wrongSlugCloseApply := seatTestJSON(t, seatTestWith(closeApply, map[string]any{"assignee_slug": otherHolder}))
	assertRefused("apply mismatched assignee_slug after committed close", admission(otherHolder, "apply", wrongSlugCloseApply))
	assertRefused("read mismatched assignee_slug after committed close", admission(otherHolder, "read", wrongSlugCloseRead, "--readonly"))
	if issue := w.showJSON(id); issue["status"] != "closed" {
		t.Fatalf("closed issue = %v", issue)
	}

	// A newer committed fence makes an exact miss provable, but an exact
	// receipt already committed on another request still wins.
	move := seatTestJSON(t, map[string]any{"seat_id": seatID, "expected_epoch": 1, "next_epoch": 2, "move_id": "move-0001"})
	assertRefused("admission actor advance", fence(holder, "advance", move))
	assertResult(fence(seatFenceTestActor, "advance", move), fenceRow(2, "move-0001"))
	assertResult(fence(seatFenceTestActor, "read", readFence), fenceRow(2, "move-0001"))

	// The historical read returns the original tuple even after a genuine
	// move changed the current epoch and operation, without publishing anything.
	type provisionReadWitness struct {
		head          string
		dirtyMetadata int
	}
	readWitness := func() provisionReadWitness {
		t.Helper()
		var witness provisionReadWitness
		if err := db.QueryRowContext(t.Context(), `SELECT DOLT_HASHOF('HEAD'),
			(SELECT COUNT(*) FROM dolt_status WHERE table_name = 'metadata')`).
			Scan(&witness.head, &witness.dirtyMetadata); err != nil || witness.head == "" {
			t.Fatalf("read Dolt HEAD and metadata status: %+v (%v)", witness, err)
		}
		return witness
	}
	before := readWitness()
	if before.dirtyMetadata != 0 {
		t.Fatalf("expected clean metadata after publishing the move: %+v", before)
	}
	assertResult(fence(seatFenceTestActor, "provision-read", provisionReadJSON, "--readonly"), fenceRow(1, "provision-0001"))
	for _, tc := range []struct{ name, seat, id string }{
		{"wrong seat", seatID + "-other", "provision-0001"},
		{"unknown provision", seatID, "provision-unknown"},
		{"move ID", seatID, "move-0001"},
	} {
		input := seatTestJSON(t, map[string]any{"seat_id": tc.seat, "provisioning_id": tc.id})
		assertRefused(tc.name, fence(seatFenceTestActor, "provision-read", input, "--readonly"))
	}
	assertResult(fence(seatFenceTestActor, "read", readFence, "--readonly"), fenceRow(2, "move-0001"))
	assertResult(admission(holder, "close-view", closeReadJSON, "--readonly"), wantView)
	if after := readWitness(); after != before {
		t.Fatalf("guarded view reads changed Dolt HEAD or metadata: %+v -> %+v", before, after)
	}

	assertResult(admissionWithKey(keyFile, holder, "read", claimJSON, "--readonly"), acquired)
	assertResult(admissionWithKey(keyFile, holder, "read", seatTestJSON(t, closeRead), "--readonly"), settled(closeRead, "closed"))
	assertRefused("post-move read mismatched assignee_slug after committed claim", admissionWithKey(keyFile, otherHolder, "read", wrongSlugClaim, "--readonly"))
	assertRefused("post-move read mismatched assignee_slug after committed close", admissionWithKey(keyFile, otherHolder, "read", wrongSlugCloseRead, "--readonly"))
	assertRefused("post-move read stale with mismatched actor", admissionWithKey(keyFile, otherHolder, "read", stale, "--readonly"))

	assertRefused("missing observation seed", admission(holder, "read", stale, "--readonly"))
	for _, size := range []int{31, 33, 64} {
		badKeyFile := filepath.Join(t.TempDir(), "bad-seed")
		if err := os.WriteFile(badKeyFile, bytes.Repeat([]byte{'a'}, size), 0600); err != nil {
			t.Fatal(err)
		}
		assertRefused("invalid observation seed length", admissionWithKey(badKeyFile, holder, "read", stale, "--readonly"))
	}
	for _, field := range []string{"observation", "payload_hex", "signature_hex", "observed_epoch", "fence", "move_id", "snapshot"} {
		input := seatTestJSON(t, seatTestWith(staleClaim, map[string]any{field: "forged"}))
		assertRefused("caller-supplied "+field, admissionWithKey(keyFile, holder, "read", input, "--readonly"))
	}

	wantMiss := func(intent map[string]any) map[string]any {
		durable := maps.Clone(intent)
		if intent["operation"] == "claim" {
			durable["delivery_audit"] = nil
		}
		return map[string]any{
			"version": 1, "admission": durable, "disposition": "exact_receipt_absent",
			"fence": map[string]any{"tracker_namespace": metadata.DoltDatabase, "epoch": 2, "move_id": "move-0001"},
		}
	}
	assertSeatMissObservation(t, admissionWithKey(keyFile, holder, "read", stale, "--readonly"), publicKey, wantMiss(staleClaim))
	staleClose := seatTestWith(staleClaim, map[string]any{
		"request_id": "request-close-stale", "operation": "close", "body_sha256": strings.Repeat("d", 64),
		"delivery_audit": map[string]any{"result": "skipped", "rationale": "Reviewed «Café» & documented why."},
	})
	assertSeatMissObservation(t, admissionWithKey(keyFile, holder, "read", seatTestJSON(t, staleClose), "--readonly"), publicKey, wantMiss(staleClose))

	// An old apply cannot emit a seal, mutate the issue, or publish a late
	// receipt that would invalidate the exact miss.
	assertResult(admissionWithKey(keyFile, holder, "apply", stale), unknown)
	assertSeatMissObservation(t, admissionWithKey(keyFile, holder, "read", stale, "--readonly"), publicKey, wantMiss(staleClaim))
	if issue := w.showJSON(staleID); issue["status"] != "open" || issue["assignee"] != holder {
		t.Fatalf("old admission changed the issue: %v", issue)
	}
	if issue := w.showJSON(otherID); issue["status"] != "open" || issue["assignee"] != otherHolder {
		t.Fatalf("unrelated issue changed after move: %v", issue)
	}

	// Ordinary init and issue prefix behavior are unaffected.
	prefixResult := runSeatTest(t, w, "", "", nil, "config", "get", "issue_prefix")
	if got := strings.TrimSpace(prefixResult.stdout); prefixResult.code != 0 || got != prefix {
		t.Fatalf("issue_prefix stdout = %q, want %q (exit %d, stderr=%q)", got, prefix, prefixResult.code, prefixResult.stderr)
	}
	if next := w.create("Ordinary issue after seat admissions"); !strings.HasPrefix(next, prefix+"-") {
		t.Fatalf("ordinary create id %q does not use prefix %q", next, prefix)
	}
}
