# Atlas Event-Time Provenance

> **Status**: Approved design, implemented at the production pin; not deployed
> **Scope**: durable `events` rows written by native Beads writers
> **Approvals**: Product #4323; Atlas wire agreement #4336/#4367/#4865; rename ruling #4815; Dex #4282
> **Base**: production pin `b6e854aa589d125550d0fdd8f1ae70611443be84` (`feat/v1.0.5-conditional-release`)

## Schema

`internal/storage/schema/migrations/0052_add_event_provenance.up.sql` adds four nullable columns to `events`, each added only if absent and each with no default:

| column | type | value |
|---|---|---|
| `repository_id` | `BIGINT NULL` | Atlas canonical GitHub repository ID |
| `project_id` | `VARCHAR(36) NULL` | Atlas stable `projects.id` UUID — not the project key, not a `project:` label |
| `provenance_version` | `INT NULL` | `1` |
| `provenance_signature` | `VARBINARY(64) NULL` | Ed25519 signature over the persisted row |

All four are present together or all four are NULL. The native `id` UUID default and existing rows are untouched; nothing is backfilled and no provenance is ever updated after insertion.

## Attribution at insertion

Attribution is resolved inside the same SQL transaction as the issue write, at each event insertion, from transaction-local state:

1. `ATLAS_BD_EVENT_REPO_MAP` (per-invocation, Atlas-supplied) must decode as exactly
   `{"version":1,"project_id":"<uuid>","project_key":"<key>","database":"<server-routed DB>","repositories":[{"label":"repo:<exact spelling>","repository_id":123}]}`.
   The decoder accepts only these fields, once each — unknown fields, duplicate keys and case-variant keys are rejected — plus a canonical non-nil UUID, version `1`, a non-empty project key and database, a present `repositories` list whose entries carry unique `repo:`-prefixed labels (never the bare `repo:`) and positive IDs.
2. `SELECT DATABASE()` in that transaction must equal the map's `database`.
3. The issue's stored labels are read in the same transaction. Exactly one label with the `repo:` prefix must exist, and its exact spelling must appear in the map. Spelling and case are never normalized; two primary labels are ambiguous.
4. The raw 32-byte Ed25519 seed must be readable at the fixed, deployment-owned path `/run/atlas/repo-provenance/signing.seed`. The path is not caller-supplied.

Any unknown, ambiguous, malformed, untrusted or unprovable case leaves all four fields NULL and writes the ordinary native event. There is no client argv/stdin/metadata input, no historical join and no commit-time attribution. Non-durable wisps (`wisp_events`) are never attributed, and `repo:` label add/remove events are never attributed, so an ownership transition is never attached to a guessed previous repository.

The event UUID and creation time come from the same transaction (`SELECT UUID(), DATE_FORMAT(CURRENT_TIMESTAMP,'%Y-%m-%d %H:%i:%s')`); the signed row is inserted in one INSERT together with the provenance. Native payloads, event kinds and transaction semantics are unchanged, and the unscoped native event feed returns the stored rows unchanged. Historical and pre-mapping rows stay NULL.

## Signature

Signed bytes are the domain `atlas-bd-event-provenance:v1` followed by a NUL byte, then the Go `encoding/json` array

`[database, project_id, repository_id, provenance_version, event_id, issue_id, event_type, actor, old_value, new_value, comment, created_at]`

with `created_at` as `YYYY-MM-DD HH:MM:SS`. NULL and empty string stay distinct (`null` vs `""`); text that is not valid UTF-8 is refused rather than signed in a re-encoded form, leaving the event unattributed. The signature binds the event UUID, the database and the payload, so a replayed externally supplied map proves nothing. The shared SQL principal is not producer proof; only the signature is.

The independent reader holds newline-separated base64 32-byte public verification keys at `/run/atlas/repo-provenance/verification.keys` and rebuilds the signed bytes from the stored row plus the expected database, without writer helpers. Authority is never evaluated from the stored fields or the map JSON alone. Approved old verifier keys are retained for historical proof.

## Native rename

A native issue rename cascades `events.issue_id` in the current row but does not re-emit, rewrite or re-sign anything: the original committed insertion snapshot (`events AS OF` the insertion commit) is byte-identical after the rename, and the rename commit's diff contains exactly one `modified` row for that cascade and one `added` row for the native `renamed` event. The signature covers `issue_id` at insertion, so the current cascaded row deliberately does not verify; verification uses the insertion snapshot. The native `renamed` event is itself a fresh attributed insertion and keeps its own UUID.

## Local proof

`scripts/test-event-provenance.sh` is the pinned fixture: it runs `TestEventProvenanceNativeWritersOnDolt` inside a disposable `dolthub/dolt-sql-server:1.86.5` container with no network, first with the fixed seed path absent (`missing-key`) and then with a disposable random 32-byte seed streamed into the container only (`present-key`); the seed never reaches the host or the logs. It covers interleaved repository changes in one transaction and one Dolt commit, missing/ambiguous/untrusted/malformed inputs, rollback leaving no attributed row, old rows staying NULL, exact signature verification and tampered-row rejection. Both modes were observed passing by the coordinating seat (2.92 s and 3.71 s in its latest run); no other run is claimed here.

That is local proof only. The seed, the verification keys, the registry refresh per protected invocation and the deployment-owned `/run/atlas/repo-provenance` custody described in the approved Dex plan are a future rollout: nothing in this change provisions keys, applies the schema to a live database, or grants deployment authority.
