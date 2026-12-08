# Committed event publication ledger

`bd event-ledger` maintains an append-only record of every recoverable native event addition published on `main`, kept on the dedicated Dolt branch `bd-event-ledger` in the same database. Atlas's `bd/events` reader reads committed ledger snapshots only and needs no history, diff or reflog queries. Code: `internal/storage/eventledger`.

## Read-facing schema (format 1)

| Table | Contents |
|---|---|
| `ledger_meta` | singleton: `ledger_id` (fresh UUID per initialization), `format`, `zero_entry_id` (anchor of seq 0) |
| `ledger_checkpoint` | singleton: `through_commit` (last fully accounted `main` commit: every addition of it is committed, or it is covered by a gap), `last_seq`, `last_entry_id`, `capture_boundary` (last completed, certified capture marker commit), sticky `history_gap` |
| `ledger_events` | `seq`, immutable `entry_id`, `kind` (`event`, `gap`, `discontinuity`), and for native events the publication `ordinal`/`commit_hash`, original `event_id`, `prior_seq`, and the original payload and provenance columns verbatim. Notices carry only `note`. |
| `ledger_publications` | one row per indexed first-parent `main` commit: `ordinal`, `commit_hash`, `parent_hash`, `first_seq`/`through_seq`, and `legacy_prefix_id`/`legacy_ordinal` for a certified first-parent run from the root commit |

Native entries cover the Atlas feed types (`updated`, `status_changed`, `reopened`, `closed`, `label_added`, `label_removed`, `dependency_added`, `dependency_removed`). Each publication's rows are its additions relative to its first parent, so a merge publishes side-branch rows when they reach `main`. Order is publication order, then UUID order; wall-clock time does not affect it. An earlier publication of the same UUID stays a separate entry and is linked by `prior_seq`. A certified run ends at the first gap or discontinuity.

`ledger_capture` and `ledger_plan` are private producer state.

## Capture

Each capture pass runs under the per-database indexer lock. It first validates the committed ledger (metadata, format, producer state); a missing, uncertain or foreign `bd-event-ledger` branch is refused and never reset. Then it:

1. Commits a unique marker on the ledger branch.
2. Reads one `DOLT_REFLOG()` snapshot.
3. Takes the `main` transitions between the last completed marker and the new one.

A marker counts as a proven boundary only if an earlier distinct ledger-branch row is also retained. The reflog is a finite ring that GC truncates, and its oldest record lists every ref as if it had just moved. If the new marker's own transition is not provable, a second marker follows immediately, with the first as its predecessor. Transitions already proven by the quiet check's earlier snapshot are kept. If the ring evicted the boundary between the two snapshots, the ledger head taken under the lock aligns them, and an overlap it cannot align is a gap.

For each observed `main` state, the pass plans these items:

- a discontinuity notice when `main` did not advance by first parent. Moving back onto a published commit that descends by first parent from the indexed tip is an advance, with no notice;
- every unpublished commit on the first-parent path back to an already published commit, oldest first. This includes side-branch commits that a merge published only as part of the merge, if `main` later moves onto them; their UUIDs get new entries linked by `prior_seq`.

It commits this exact plan before applying any of it.

The pass then applies the plan in bounded batches. Each batch is one ledger commit containing:

- its entries, at most 5,000 native rows;
- the consumed plan position, including progress inside a publication larger than one batch (its ordinal, last UUID and first seq);
- the public checkpoint.

A publication's `ledger_publications` row, its certification and `through_commit` are written only with its last rows. A discontinuity toward commits not yet published leaves `through_commit` unchanged. `capture_boundary` advances only with the final batch of a plan whose marker was certified. After a crash, any uncommitted ledger work is discarded, and the same plan resumes from its committed position.

A gap entry is written when coverage cannot be proven. Consecutive gaps from planning are one gap, because a gap stands for the interval between its neighbors:

- **Unprovable boundary.** The previous boundary is no longer provably retained, for example after ring eviction, GC or restore into a new database. The recoverable first-parent suffix follows the gap.
- **Before initialization.** Every initial capture starts with a gap. The reflog ring can be truncated, and no supported source state proves that its oldest record is the database's inception, so coverage before it is unprovable. The certified first-parent chain from the root follows. `history_gap` means coverage is unprovable, not that data was proven lost.
- **Unprovable observation.** The reflog cannot be read while `main` can, or it does not retain two consecutive markers. The pass records a gap and `main`'s current first-parent history, and keeps the last certified `capture_boundary`. A source that cannot be read at all is an error (lag), never loss.
- **Missing commit.** An observed `main` state, or a planned commit's first parent, is positively absent from `dolt_commits` (for example after GC, or in a shallow clone). Recoverable publications after it are kept.
- **Snapshot.** An events table appears already holding native rows, because its first parent has no events table. This is what a flatten or compact squash produces. No original publication of those rows is provable, so they are never published as native entries.
- **Invalid native IDs.** A publication has native rows without a valid UUID.

A gap sets `history_gap`, which never clears.

## Operation

- `bd event-ledger init` creates the branch with a fresh identity. If the branch is already initialized, it changes nothing.
- `bd event-ledger follow [--interval 5s]` is the source follower. It is the recovery authority and captures every publication, including commits made outside bd.
- `bd event-ledger catch-up` runs one pass.
- `bd event-ledger status` reports the committed checkpoint.

After a successful bd write, the CLI notifies the ledger. The notification never observes the source or plans a capture. It applies at most one batch of 50 items and 200 native rows from a plan the follower has already committed. It skips if the ledger is uninitialized, the initial capture is incomplete, no plan is pending or the indexer lock is held. Its failure is logged at debug level and never fails the write.

Maintenance:

- **Backups.** Main-only SQL dumps omit the ledger branch. A branch-preserving all-ref backup (`DOLT_BACKUP sync`/`restore`) keeps the ledger identity and committed prefix exactly. The restored database's first capture records a gap for the unprovable boundary, and its regrown entries get new `entry_id`s.
- **GC.** Controlled `DOLT_GC` keeps committed ledger rows. The next capture records a gap for the interval.
- **Lost ledger.** If the ledger is lost without an exact restore, it is re-initialized with a fresh identity.

## Verification

`scripts/test-event-ledger.sh` runs `TestCommittedPublicationLedgerContract` inside a disposable `dolthub/dolt-sql-server:1.86.5` container (`--network none`, `DOLT_REFLOG_RECORD_LIMIT=2000`). It covers:

- managed and non-bd committed additions, and post-write notification of a pending plan;
- merges, late timestamps and re-added UUIDs;
- exclusion of uncommitted rows;
- retention loss and retained intermediate states;
- multi-batch interruption and resume, including notices;
- a divergent move interrupted between batches, and a first-parent return to a published commit;
- one publication spanning batches, interrupted and resumed;
- a shallow clone whose history ends at a missing commit;
- flatten snapshots, before and after initialization;
- controlled GC;
- backup and restore.
