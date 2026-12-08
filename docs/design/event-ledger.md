# Committed event publication ledger

`bd event-ledger` maintains an append-only record of every recoverable native event addition published on `main`, kept on the dedicated Dolt branch `bd-event-ledger` in the same database. Atlas's `bd/events` reader reads committed ledger snapshots only and needs no history, diff or reflog queries. Code: `internal/storage/eventledger`.

## Read-facing schema (format 1)

| Table | Contents |
|---|---|
| `ledger_meta` | singleton: `ledger_id` (fresh UUID per initialization), `format`, `zero_entry_id` (anchor of seq 0) |
| `ledger_checkpoint` | singleton: `through_commit` (last indexed `main` state), `last_seq`, `last_entry_id`, `capture_boundary` (last completed capture marker commit), sticky `history_gap` |
| `ledger_events` | `seq`, immutable `entry_id`, `kind` (`event`, `gap`, `discontinuity`), and for native events the publication `ordinal`/`commit_hash`, original `event_id`, `prior_seq`, and the original payload and provenance columns verbatim. Notices carry only `note`. |
| `ledger_publications` | one row per indexed first-parent `main` commit: `ordinal`, `commit_hash`, `parent_hash`, `first_seq`/`through_seq`, and `legacy_prefix_id`/`legacy_ordinal` for a certified first-parent run from the root commit |

Native entries cover the Atlas feed types (`updated`, `status_changed`, `reopened`, `closed`, `label_added`, `label_removed`, `dependency_added`, `dependency_removed`). Each publication's rows are its additions relative to its first parent, so a merge publishes side-branch rows when they reach `main`. Order is publication order, then UUID order; wall-clock time does not affect it. An earlier publication of the same UUID stays a separate entry and is linked by `prior_seq`. A certified run ends at the first gap or discontinuity.

`ledger_capture` and `ledger_plan` are private producer state.

## Capture

Each capture pass:

1. Commits a unique marker on the ledger branch.
2. Reads one `DOLT_REFLOG()` snapshot.
3. Takes the `main` transitions between the last completed marker and the new one.

A marker counts as a proven boundary only if an earlier distinct ledger-branch row is also retained. The reflog is a finite ring that GC truncates, and its oldest record lists every ref as if it had just moved.

For each observed `main` state, the pass plans these items:

- a discontinuity notice when `main` did not advance by first parent;
- every unpublished commit on the first-parent path back to an already published commit, oldest first. This includes side-branch commits that a merge published only as part of the merge, if `main` later moves onto them; their UUIDs get new entries linked by `prior_seq`.

It commits this exact plan before applying any of it.

The pass then applies the plan in bounded batches. Each batch is one ledger commit containing:

- its entries;
- the consumed plan position;
- the public checkpoint.

`capture_boundary` advances only with the final batch. After a crash, any uncommitted ledger work is discarded, and the same plan resumes from its committed position.

A gap entry is written in four situations:

- **Unprovable boundary.** The previous boundary is no longer provably retained, for example after ring eviction, GC or restore into a new database. The recoverable first-parent suffix follows the gap.
- **Before initialization.** Every initial capture starts with a gap. The reflog ring can be truncated, and no supported source state proves that its oldest record is the database's inception, so coverage before it is unprovable. The certified first-parent chain from the root follows. `history_gap` means coverage is unprovable, not that data was proven lost.
- **Missing commit.** A planned commit's objects are gone.
- **Invalid native IDs.** A publication has native rows without a valid UUID.

A gap sets `history_gap`, which never clears.

## Operation

- `bd event-ledger init` creates the branch with a fresh identity. If the branch is already initialized, it changes nothing.
- `bd event-ledger follow [--interval 5s]` is the source follower. It is the recovery authority and captures every publication, including commits made outside bd.
- `bd event-ledger catch-up` runs one pass.
- `bd event-ledger status` reports the committed checkpoint.

After a successful bd write, the CLI attempts one non-blocking catch-up batch. It skips the batch if the ledger is uninitialized, the initial capture is incomplete, or the indexer lock is held. Its failure is logged at debug level and never fails the write.

Maintenance:

- **Backups.** Main-only SQL dumps omit the ledger branch. A branch-preserving all-ref backup (`DOLT_BACKUP sync`/`restore`) keeps the ledger identity and committed prefix exactly. The restored database's first capture records a gap for the unprovable boundary, and its regrown entries get new `entry_id`s.
- **GC.** Controlled `DOLT_GC` keeps committed ledger rows. The next capture records a gap for the interval.
- **Lost ledger.** If the ledger is lost without an exact restore, it is re-initialized with a fresh identity.

## Verification

`scripts/test-event-ledger.sh` runs `TestCommittedPublicationLedgerContract` inside a disposable `dolthub/dolt-sql-server:1.86.5` container (`--network none`, `DOLT_REFLOG_RECORD_LIMIT=2000`). It covers:

- managed and non-bd committed additions;
- merges, late timestamps and re-added UUIDs;
- exclusion of uncommitted rows;
- retention loss and retained intermediate states;
- multi-batch interruption and resume, including notices;
- controlled GC;
- backup and restore.
