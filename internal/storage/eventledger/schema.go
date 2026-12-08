// Package eventledger maintains the committed source event publication
// ledger: an append-only record, on the dedicated Dolt branch
// bd-event-ledger, of every recoverable native event addition published on
// main, in first-parent publication order and UUID order within a
// publication, with explicit durable notices wherever coverage cannot be
// established.
//
// Readers only ever read committed ledger snapshots. The source side owns
// every write: initialization, the capture-marker boundary, the durable
// capture plan and its atomic bounded batches. A managed post-publication
// notification is only an accelerator; CatchUp, run by the follower, is the
// recovery authority.
package eventledger

import (
	"fmt"
	"hash/fnv"
	"regexp"
	"strings"

	"github.com/steveyegge/beads/internal/types"
)

const (
	// Branch holds only ledger tables. It never merges into main.
	Branch = "bd-event-ledger"
	// SourceBranch is the branch whose publications are captured.
	SourceBranch = "main"
	// Format is the read-facing schema version recorded in ledger_meta.
	Format = 1

	ledgerRef = "refs/heads/" + Branch
	sourceRef = "refs/heads/" + SourceBranch
	author    = "bd event ledger <event-ledger@beads.invalid>"

	kindGap           = "gap"
	kindDiscontinuity = "discontinuity"
	kindPublication   = "publication" // plan items only
	kindAdvance       = "advance"     // plan items only: main advanced to a published commit

	noteLimit = 512
)

// nativeTypes are the issue event types published on the Atlas bd/events
// feed. Other event types and every update/delete of an existing row are not
// publications on this ledger.
var nativeTypes = []types.EventType{
	types.EventUpdated, types.EventStatusChanged, types.EventReopened, types.EventClosed,
	types.EventLabelAdded, types.EventLabelRemoved, types.EventDependencyAdded, types.EventDependencyRemoved,
}

// nativeTypeList renders nativeTypes as a SQL IN list of literals.
func nativeTypeList() string {
	quoted := make([]string, len(nativeTypes))
	for i, t := range nativeTypes {
		quoted[i] = "'" + string(t) + "'"
	}
	return "(" + strings.Join(quoted, ",") + ")"
}

var provenanceColumns = []string{"repository_id", "project_id", "provenance_version", "provenance_signature", "provenance_issue_id"}

// Commit hashes are inlined into table-function and AS OF arguments, so they
// are validated against Dolt's base32 alphabet first.
var commitHashRE = regexp.MustCompile(`^[0-9a-v]{32}$`)

const uuidPattern = `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`

// readFacingSchema is the shared read contract. Atlas reads these four
// tables from committed ledger snapshots only.
const readFacingSchema = `
CREATE TABLE ledger_meta (
  id TINYINT NOT NULL PRIMARY KEY,
  ledger_id CHAR(36) NOT NULL,
  format INT NOT NULL,
  zero_entry_id CHAR(36) NOT NULL
);
CREATE TABLE ledger_checkpoint (
  id TINYINT NOT NULL PRIMARY KEY,
  through_commit CHAR(32) NULL,
  last_seq BIGINT NOT NULL,
  last_entry_id CHAR(36) NOT NULL,
  capture_boundary CHAR(32) NULL,
  history_gap BOOLEAN NOT NULL
);
CREATE TABLE ledger_events (
  seq BIGINT NOT NULL PRIMARY KEY,
  entry_id CHAR(36) NOT NULL,
  kind VARCHAR(16) NOT NULL,
  ordinal BIGINT NULL,
  commit_hash CHAR(32) NULL,
  event_id CHAR(36) NULL,
  prior_seq BIGINT NULL,
  issue_id VARCHAR(255) NULL,
  event_type VARCHAR(32) NULL,
  actor VARCHAR(255) NULL,
  old_value LONGTEXT NULL,
  new_value LONGTEXT NULL,
  comment TEXT NULL,
  created_at DATETIME NULL,
  repository_id BIGINT NULL,
  project_id VARCHAR(36) NULL,
  provenance_version INT NULL,
  provenance_signature VARBINARY(64) NULL,
  provenance_issue_id VARCHAR(255) NULL,
  note VARCHAR(512) NULL,
  UNIQUE KEY ledger_events_entry (entry_id),
  UNIQUE KEY ledger_events_publication (commit_hash, event_id),
  KEY ledger_events_event (event_id),
  KEY ledger_events_kind (kind, seq)
);
CREATE TABLE ledger_publications (
  ordinal BIGINT NOT NULL PRIMARY KEY,
  commit_hash CHAR(32) NOT NULL,
  parent_hash CHAR(32) NULL,
  first_seq BIGINT NULL,
  through_seq BIGINT NOT NULL,
  legacy_prefix_id CHAR(36) NULL,
  legacy_ordinal BIGINT NULL,
  UNIQUE KEY ledger_publications_commit (commit_hash),
  KEY ledger_publications_legacy (legacy_prefix_id, legacy_ordinal)
)`

// privateSchema is producer-owned capture state. Readers never use it.
//
// ledger_capture holds the last marker written; the completed capture
// position (the public capture_boundary anchor plus the count and newest of
// the main reflog rows after it already captured); the pending plan's end
// position and consumed plan position; the in-progress publication of the
// next plan item (ordinal, last native UUID consumed, first seq) when a large
// publication spans batches; the publication ordinal counter; and the open
// certified first-parent run. ledger_plan is the exact ordered plan; basis is
// the main state a publication's transition came from and ordinary marks an
// observed first-parent advance from that indexed state. ledger_observation
// holds observed steps not yet anchored, committed with their marker.
const privateSchema = `
CREATE TABLE ledger_capture (
  id TINYINT NOT NULL PRIMARY KEY,
  marker_id CHAR(36) NULL,
  boundary_count BIGINT NOT NULL,
  boundary_last CHAR(32) NULL,
  plan_boundary CHAR(32) NULL,
  plan_count BIGINT NOT NULL,
  plan_last CHAR(32) NULL,
  plan_items BIGINT NOT NULL,
  plan_pos BIGINT NOT NULL,
  pub_ordinal BIGINT NULL,
  pub_after CHAR(36) NULL,
  pub_first_seq BIGINT NULL,
  last_ordinal BIGINT NOT NULL,
  run_id CHAR(36) NULL,
  run_tip CHAR(32) NULL,
  run_depth BIGINT NULL
);
CREATE TABLE ledger_plan (
  pos BIGINT NOT NULL PRIMARY KEY,
  kind VARCHAR(16) NOT NULL,
  commit_hash CHAR(32) NULL,
  parent_hash CHAR(32) NULL,
  basis CHAR(32) NULL,
  ordinary BOOLEAN NOT NULL,
  note VARCHAR(512) NULL
);
CREATE TABLE ledger_observation (
  pos BIGINT NOT NULL PRIMARY KEY,
  head CHAR(32) NULL,
  gap VARCHAR(512) NULL,
  reobserved BOOLEAN NOT NULL
)`

// requiredColumns is every table and column the producer reads; a
// committed branch lacking any of them is not this ledger.
var requiredColumns = map[string]string{
	"ledger_meta":         "id, ledger_id, format, zero_entry_id",
	"ledger_checkpoint":   "id, through_commit, last_seq, last_entry_id, capture_boundary, history_gap",
	"ledger_events":       "seq, entry_id, kind, ordinal, commit_hash, event_id, prior_seq, issue_id, event_type, actor, old_value, new_value, comment, created_at, repository_id, project_id, provenance_version, provenance_signature, provenance_issue_id, note",
	"ledger_publications": "ordinal, commit_hash, parent_hash, first_seq, through_seq, legacy_prefix_id, legacy_ordinal",
	"ledger_capture":      "id, marker_id, boundary_count, boundary_last, plan_boundary, plan_count, plan_last, plan_items, plan_pos, pub_ordinal, pub_after, pub_first_seq, last_ordinal, run_id, run_tip, run_depth",
	"ledger_plan":         "pos, kind, commit_hash, parent_hash, basis, ordinary, note",
	"ledger_observation":  "pos, head, gap, reobserved",
}

func statements(schema string) []string {
	var out []string
	for _, stmt := range strings.Split(schema, ";") {
		if s := strings.TrimSpace(stmt); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// LockName is the per-database indexer lock. A managed writer notifies only
// after releasing its publication lock, so the order is always publication
// lock, then ledger lock.
func LockName(database string) string {
	database, _, _ = strings.Cut(database, "/")
	raw := "bd_event_ledger:" + database
	if len(raw) <= 64 {
		return raw
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(database))
	return fmt.Sprintf("bd_event_ledger:%016x", h.Sum64())
}

func boundedNote(s string) string {
	if len(s) <= noteLimit {
		return s
	}
	return s[:noteLimit-3] + "..."
}

func validHash(h string) error {
	if !commitHashRE.MatchString(h) {
		return fmt.Errorf("event ledger: invalid commit hash %q", h)
	}
	return nil
}
