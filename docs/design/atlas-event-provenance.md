# Atlas Event-Time Provenance

> **Status**: Approved design, implemented at the production pin; not deployed
> **Scope**: durable `events` rows written by native Beads writers
> **Approvals**: Product #4323, #5097; Atlas wire agreement #4336/#4367/#4865, #5098/#5101; rename ruling #4815; Dex #4282
> **Base**: production pin `b6e854aa589d125550d0fdd8f1ae70611443be84` (`feat/v1.0.5-conditional-release`)

## Schema

`internal/storage/schema/migrations/0052_add_event_provenance.up.sql` adds five nullable columns to `events`, each added only if absent and each with no default; the down migration drops each only if present:

| column | type | value |
|---|---|---|
| `repository_id` | `BIGINT NULL` | Atlas canonical GitHub repository ID |
| `project_id` | `VARCHAR(36) NULL` | Atlas stable `projects.id` UUID — not the project key, not a `project:` label |
| `provenance_version` | `INT NULL` | `1` |
| `provenance_signature` | `VARBINARY(64) NULL` | Ed25519 signature over the persisted row |
| `provenance_issue_id` | `VARCHAR(255) NULL` | the exact event `issue_id` at insertion — the value signed in the `issue_id` slot |

All five are present together or all five are NULL. The native `id` UUID default, the native `issue_id` column with its foreign key, and existing rows are untouched; nothing is backfilled and no provenance is ever updated after insertion.

## Attribution at insertion

Attribution is resolved inside the same SQL transaction as the issue write, at each event insertion, from transaction-local state:

1. `ATLAS_BD_EVENT_REPO_MAP` (per-invocation, Atlas-supplied) must decode as exactly
   `{"version":1,"project_id":"<uuid>","project_key":"<key>","database":"<server-routed DB>","repositories":[{"label":"repo:<exact spelling>","repository_id":123}]}`.
   The decoder accepts only these fields, once each — unknown fields, duplicate keys and case-variant keys are rejected — plus a canonical non-nil UUID, version `1`, a non-empty project key and database, a present `repositories` list whose entries carry unique `repo:`-prefixed labels (never the bare `repo:`) and positive IDs.
2. `SELECT DATABASE()` in that transaction must equal the map's `database`.
3. The issue's stored labels are read in the same transaction. Exactly one label with the `repo:` prefix must exist, and its exact spelling must appear in the map. Spelling and case are never normalized; two primary labels are ambiguous.
4. The raw 32-byte Ed25519 seed must be readable at the fixed, deployment-owned path `/run/atlas/repo-provenance/signing.seed`. The path is not caller-supplied.

Any unknown, ambiguous, malformed, untrusted or unprovable case leaves all five fields NULL and writes the ordinary native event. There is no client argv/stdin/metadata input, no historical join and no commit-time attribution. Non-durable wisps (`wisp_events`) are never attributed, and `repo:` label add/remove events are never attributed, so an ownership transition is never attached to a guessed previous repository.

The event UUID and creation time come from the same transaction (`SELECT UUID(), DATE_FORMAT(CURRENT_TIMESTAMP,'%Y-%m-%d %H:%i:%s')`); the signed row is inserted in one INSERT together with all five provenance fields, writing the same issue ID string to both native `issue_id` and `provenance_issue_id`. Native payloads, event kinds and transaction semantics are unchanged, no new field is added to the ordinary native event payload, and the unscoped native event feed returns the stored rows unchanged. Historical and pre-mapping rows stay NULL.

## Signature

Signed bytes are the domain `atlas-bd-event-provenance:v1` followed by a NUL byte, then the Go `encoding/json` array

`[database, project_id, repository_id, provenance_version, event_id, issue_id, event_type, actor, old_value, new_value, comment, created_at]`

with `created_at` as `YYYY-MM-DD HH:MM:SS`. The `issue_id` slot holds the issue ID at insertion, which is the value persisted in `provenance_issue_id`; the tuple and its order are otherwise unchanged. NULL and empty string stay distinct (`null` vs `""`); text that is not valid UTF-8 is refused rather than signed in a re-encoded form, leaving the event unattributed. The signature binds the event UUID, the database and the payload, so a replayed externally supplied map proves nothing. The shared SQL principal is not producer proof; only the signature is.

The independent reader holds newline-separated base64 32-byte public verification keys at `/run/atlas/repo-provenance/verification.keys` and rebuilds the signed bytes from the stored row plus the expected database, without writer helpers, taking the `issue_id` slot from `provenance_issue_id` rather than from native `issue_id`. Authority is never evaluated from the stored fields or the map JSON alone. Approved old verifier keys are retained for historical proof.

## Native rename

A native issue rename cascades `events.issue_id` through the foreign key but does not re-emit, rewrite or re-sign anything. Beads may defer Dolt publication, so the cascade can reach an attributed event before its insertion is first committed: the row's first committed addition then already carries the renamed `issue_id`, and no snapshot holds the signed value in that column. `provenance_issue_id` is not part of the foreign key and never cascades, so every committed form of the row still carries the exact signed issue ID, whether the rename lands before or after the insertion's first publication. Verification always uses `provenance_issue_id` and never depends on finding an insertion snapshot. The native `renamed` event is itself a fresh attributed insertion and keeps its own UUID.

The Atlas-scoped reader returns `provenance_issue_id` as the event's original signed issue identity. That is the identity the producer signed at insertion, not a claim about the issue's current identity or name; the current name is whatever native `issues`/`events.issue_id` say now, and the scoped reader makes no current-identity claim. Native `events.issue_id`, its foreign key and the unscoped project event feed keep their existing semantics.

## Local proof

`scripts/test-event-provenance.sh` runs `TestEventProvenanceNativeWritersOnDolt` inside disposable Dolt 1.86.5, first with the fixed seed absent (`missing-key`), then with a disposable 32-byte seed streamed into the container only (`present-key`). The amended five-field fixture passed both modes (2.73 s and 3.29 s). It covers actual schema 0051-to-0052 upgrade, the original eight-column project reader across migration, interleaved repository changes in one commit, missing and ambiguous attribution, native renames before and after first publication, original signed identities and UUIDs, independent signature verification, and rollback without an attributed event.

That is local proof only. The seed, the verification keys, the registry refresh per protected invocation and the deployment-owned `/run/atlas/repo-provenance` custody described in the approved Dex plan are a future rollout: nothing in this change provisions keys, applies the schema to a live database, or grants deployment authority.
