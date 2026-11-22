---
adr: "0389"
title: Lock-Free Maintenance Status Reads and Narrowed Maintenance Custody
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0373, ADR-0352]
amends: [ADR-0373]
supersedes: []
requirements: [MIG-018, MIG-024]
packages: [WP-988, WP-989]
obligations:
  - id: status-read-during-online-backup
    package: WP-988
    proof: maintenance_status_reads_answer_during_an_online_backup
    says: While a real daemon's online backup is held at a test barrier inside its artifact build, GetOfflineMaintenanceOperation for that backup returns its current durable phase, and GetContractMigrationOperation for an earlier migration returns Found. Neither returns StorageUnavailable.
  - id: status-read-during-promotion-cutover
    package: WP-988
    proof: migration_status_reads_answer_during_the_promotion_cutover
    says: A real daemon's promotion is held at a test barrier inside its cutover, after it takes maintenance custody and the slot and before startup reconciliation returns. Meanwhile GetContractMigrationOperation on that node returns Found, not StorageUnavailable.
  - id: reads-take-no-slot-lock
    package: WP-988
    proof: maintenance_status_reads_answer_while_the_slot_is_held_and_awaited
    says: With the maintenance slot write lock held and a second writer waiting for it, GetOfflineMaintenanceOperation, GetContractMigrationOperation, and the installation migration receipt reader all complete, and none of them waits for either writer.
  - id: reads-never-go-backward
    package: WP-988
    proof: migration_status_reads_never_go_backward_across_phase_transitions
    says: Status reads polled while an online migration's receipt changes phase each return a whole published receipt. No read reports an earlier phase than a read that completed before it started.
  - id: observation-cache-removed
    package: WP-988
    proof: offline_maintenance_observation_reports_the_published_receipt_not_a_cache
    says: A GetOfflineMaintenanceOperation issued after a receipt transition is published reports the new phase even while the maintenance slot is held. No observation cache remains on MaintenanceController.
  - id: abort-during-backup
    package: WP-989
    proof: abort_during_an_online_backup_is_honoured_or_refused_busy_never_unavailable
    says: While a real daemon's online backup is held inside its artifact build, Pause, Resume, and Abort of an earlier migration return what they return for its terminal state, and Abort of an unknown operation returns not_found. None returns StorageUnavailable.
  - id: start-during-backup-busy
    package: WP-989
    proof: a_second_maintenance_start_during_an_online_backup_is_refused_busy_naming_the_backup
    says: While an online backup is held inside its artifact build, CreateOfflineBackup, StartOfflineStorageScrub, and ApplyContractMigration under new operation IDs each return disposition BUSY, naming holder ONLINE_BACKUP and the backup's operation ID. A repeat of the backup's own start returns ALREADY_ACCEPTED.
  - id: pending-control-busy
    package: WP-989
    proof: abort_that_outlives_the_worker_stop_wait_keeps_the_claim_until_the_receipt_is_terminal
    says: An Abort, late Pause, or late Resume that the online worker has not yet honoured returns busy, naming holder CONTRACT_MIGRATION and that migration's operation ID, instead of StorageUnavailable. The abort is still honoured once the worker observes it.
  - id: demotion-behind-backup
    package: WP-989
    proof: demotion_waits_for_an_online_backup_artifact_and_never_interleaves
    says: On a real primary whose online backup is held inside its artifact build, a switchover's demotion is not applied until the backup's receipt is terminal. The published backup manifest names the pre-demotion lineage and frontier, and the demotion then completes.
  - id: promotion-behind-custody
    package: WP-989
    proof: promotion_cutover_waits_for_custody_held_by_an_online_backup
    boundary_proof: a_follower_refuses_every_maintenance_start_as_follower_mode_until_promoted
    says: Under every explored schedule of a backup holding custody against a promotion acquiring it, the promotion's cutover begins only after the backup releases custody. No slot write is held across the backup's artifact phase. At the public boundary the two never meet. On a real follower, CreateOfflineBackup, RestoreOfflineBackup, RestoreArchivedBackup, RetireOfflineBackup, StartOfflineStorageScrub and ApplyContractMigration each return FollowerMode and write no receipt. After the follower is promoted, CreateOfflineBackup is ACCEPTED.
review_triggers:
  - A read-only status call acquires the maintenance slot, maintenance custody, the online receipt lock, or any lock a maintenance writer holds.
  - A status, control, or start call blocks a BlockingPortDriver worker on anything other than bounded file I/O or a slot hold bounded by one receipt write.
  - A status read can report a receipt that was never published by rename, or a phase earlier than one it already reported on the same node.
  - Maintenance custody is acquired or released at a point other than those decision 6 lists, or the slot write is held across an artifact, scrub, or restore-staging phase.
  - A control or start returns StorageUnavailable for contention, or returns busy for an operation that does not conflict under decision 8.
  - A new public error kind, retry hint, or consistency option is added beyond the MaintenanceBusy response of decision 9.
  - A follower admits any maintenance start, or a maintenance start on a follower writes a receipt before it is refused.
---
# ADR-0389: Lock-Free Maintenance Status Reads and Narrowed Maintenance Custody

## Context

Every maintenance and migration call reaches durable receipts through one lock, the `SharedMaintenanceStorage` slot. It is a `std::sync::RwLock<SourceOfflineStorageSlotV1>` in `crates/riffdb-server/src/maintenance_adapter.rs`. Operator calls take it with `try_read` or `try_write` and return `StorageUnavailable` when the lock is busy. ADR-0373 decision 6 (F-143) chose that so a long holder can never park a `BlockingPortDriver` worker; the pool has 8 threads, 256 operations and a 250 ms admission wait. But online backup, scrub and restore preparation hold the slot write lock for their whole task, which takes time proportional to database size, and the promotion cutover holds it through startup reconciliation. For that whole time, status reads, Pause, Resume, Abort and every start fail with a `StorageUnavailable` that operators cannot tell from an outage. A `std` `RwLock` gives priority to a waiting writer, so a status read fails even while only other readers hold the lock.

The slot does two jobs. It serialises maintenance custody, and it is the only way to reach receipts. Reaching receipts does not need it. Every receipt is published by writing a temporary file, syncing it and renaming it into place: offline receipts through `write_receipt`, online ones through `replace_online_contract_migration_receipt`. Migration artifacts are immutable once accepted. So a reader that opens one file and reads it whole sees either the old receipt or the new one; since 40ab8911c, online receipts are read that way. Custody does not need a long write hold either. A backup's artifact is `create_online_snapshot_backup`, an MVCC snapshot through the operational ports written into the named backup directory. It needs the owner only for path checks, the receipt and the directory name.

### Inventory of slot holders (`main` at 0ae9f8923)

| Holder (file:line) | Lock | Held for | Needs exclusion from |
|---|---|---|---|
| Startup and generation build (daemon.rs 980, 1018, 1798, 1841, 3529, 3853) | write | startup reconciliation, before routes serve | every maintenance mutation |
| Recovery and restore retry (daemon.rs 3070, 3171, 4209, 4362) | write | the recovery attempt, with admission closed | every maintenance mutation |
| Online backup (daemon.rs 2687, 3331, 5077) | write | the whole artifact build, O(database size) | other receipt mutations (the lifecycle claim already prevents them), role changes, loans |
| Online scrub (daemon.rs 2709, 3367, 5109) | write | the whole scrub walk, O(database size) | the same as online backup |
| Online restore preparation (daemon.rs 3436, 5156) | write | staging, archive replay and scrub | the same; the cutover runs on the shutdown path |
| Promotion receipts, phases, self-vote, cutover (daemon_promotion.rs 61, 125, 162, 519, 544, 673, 757) | write | one receipt each; 544 spans the cutover and startup reconciliation (bounded by ADR-0182) | maintenance tasks, loans, other role changes |
| Demotion apply (daemon_demotion.rs 813, 1143); follower switchover repoint (daemon_follower.rs 512) | write | one anchor and one apply | maintenance tasks, loans, other role changes |
| Follower epoch vote (follower_service.rs 189) | write | one promise record | other vote and role-change writers |
| Offline loan (`loan_source_operation`, maintenance_adapter.rs 705) | write, then the owner leaves the slot | the offline operation, with admission closed | everything |
| Offline starts (`lock_start_storage` 2801, scrub and archive adapters) | `try_write` | receipt persistence and trigger send | other starts and custody holders |
| Offline observation (`observe_receipt` 2632) | `try_write` | four receipt reads | nothing; it only reads |
| Migration reads (158, 1078, 1428, 1476) and controls (556, 1528, 1581, 1627, 1689, 1736) | `try_read` (plus the receipt lock for start and controls) | receipt reads, then one transition | other receipt writers, which the receipt lock already excludes |
| Online migration worker (15 sites), prepare reconcile and abort (656, 679, 727), promotion and follower reads | blocking read, off the port pool | one step each | writers |

A multi-database supervisor tick (daemon.rs 2349) used `try_read` and silently skipped granting online execution to a newly provisioned database. That defect needed no part of this record; it is fixed separately in 2bf0d931d.

## Decision

1. **A read-only receipt reader.** `riffdb-storage-redb` gains `MaintenanceReceiptReader`. It is opened together with `RedbMaintenanceStorage::open`, can be cloned freely, and its methods take `&self`. It holds its own path-guarded handles to every receipt, archive, contract-migration and online-migration directory. It reads each receipt or artifact by opening the file once and reading it whole, within the existing size bounds, and it verifies path ownership as the owner does today. It takes no lock and works whether the owner is installed or loaned out.
2. **Status reads use only the reader.** `observe_receipt` (`GetOfflineMaintenanceOperation`), `resolve_contract_migration_lineage`, `observe_contract_migration` (`GetContractMigrationOperation`) and `InstallationMigrationReceiptReader` take no slot, no custody and no receipt lock. Their lifecycle gates are unchanged.
3. **No cache.** This amends ADR-0373 decision 6. The observation cache and the `try_write` in `observe_receipt` are removed. A status call still never parks a pool worker; it now meets that by never contending.
4. **What a read returns.** A status read returns the receipt last renamed into place when the read opened it. It never returns a partly written receipt. On one node it never reports an earlier phase than a read that completed before it began.
5. **Read errors.** Holding or waiting for the slot or custody never causes a status read to fail. `StorageUnavailable` remains for a real I/O failure. If an artifact is missing beside a receipt that names it, the reader re-reads the receipt once. It reports the new receipt if that changed, and `Integrity` if it did not.
6. **Maintenance custody.** Each database gains one exclusive `MaintenanceCustody` claim, separate from the slot. Its holders are:
   - startup and generation build, recovery and restore retry, online backup, online scrub, online restore preparation, and the offline loan, each for exactly the span over which it holds the slot write today;
   - every role change (promotion, demotion, and the follower switchover repoint), from its first durable step through its cutover.

   Role changes, startup and recovery acquire custody by waiting, on a blocking task, never on a port-pool worker. Maintenance tasks acquire it with a non-waiting attempt at start admission and keep it until their task ends. The fixed lock order is custody, then the online receipt lock, then the slot.
7. **The slot is held only for short phases.** Inside custody, the slot write is taken only to mutate the owner: one receipt transition, a reconcile step, a loan or return, a cutover install, a vote or promise record. The promotion cutover's install-and-reconcile is the one hold longer than one receipt write, and no port-pool call ever waits on it. Artifact builds, scrub walks and restore staging and replay run under custody with no slot guard, through a `MaintenanceArtifactHandle` taken from the owner under a short slot hold. The handle owns its path-guarded handles to the named backup and stage directories and uses the operational ports' MVCC snapshot. Custody excludes a loan, so the owner cannot move while a handle exists. Follower epoch votes take the slot only, never custody.
8. **Which calls conflict.**
   - Status reads never conflict.
   - A start conflicts with any custody holder and with any nonterminal lifecycle operation (MIG-007). A repeat of an existing operation ID is answered from its receipt (`ALREADY_ACCEPTED` or `TERMINAL`) before custody is consulted, so it is never busy.
   - Pause, Resume and Abort conflict only with a role change, startup, recovery or an offline loan holding custody. Under a maintenance task's custody they proceed: the lifecycle admits one nonterminal operation, so their target is terminal or absent, and they return what they return today for that state.
   - A control that the online worker has not honoured within its stop wait conflicts with that migration itself. The maintainer ruled on 2026-11-22 that a pending Pause or Abort is busy, not `StorageUnavailable`.
   - A conflicting call never waits. It returns the busy response of decision 9.
9. **The busy response.** `admin.proto` gains `message MaintenanceBusy { MaintenanceHolderKind holder = 1; bytes holder_operation_id = 2; }` and `enum MaintenanceHolderKind` with values `UNSPECIFIED`, `ONLINE_BACKUP`, `ONLINE_SCRUB`, `ONLINE_RESTORE`, `OFFLINE_MAINTENANCE`, `CONTRACT_MIGRATION`, `PROMOTION`, `DEMOTION` and `STARTUP_OR_RECOVERY`.
   - `OfflineMaintenanceStartDisposition` gains `BUSY = 4` and `ContractMigrationStartDisposition` gains `BUSY = 5`. Every start response gains `MaintenanceBusy busy = 3`, and `operation` is left unset when it is busy.
   - The `result` oneofs of the Pause, Resume and Abort responses gain `MaintenanceBusy busy = 3`.
   - The retry hint is the holder and its operation ID, empty only for startup and recovery. The operator polls the matching `Get` call until the holder is terminal, then repeats the request. No duration is estimated.
   - The service port errors gain `Busy(MaintenanceBusyV1)`. The stable Rust operator client returns the new messages. The CLI renders a domain failure, `maintenance_busy`, exit code 1, naming the holder and its operation ID.
   - `PublicErrorKind` is unchanged, so application clients, MCP and the SDKs are unaffected. The maintainer chose this response-level shape over a new error kind on 2026-11-22.
10. **A follower runs no maintenance.** On a follower, the six maintenance starts are refused with the existing typed `FollowerMode` error before any receipt, custody or slot is touched: CreateOfflineBackup, RestoreOfflineBackup, RestoreArchivedBackup, RetireOfflineBackup, StartOfflineStorageScrub and ApplyContractMigration. The refusal holds until a promotion has completed and the promoted graph is routed. All six already behave this way; this was verified on 2026-11-22 by `a_follower_refuses_every_maintenance_start_as_follower_mode_until_promoted` against a real attached follower. `ApplyContractMigration` is refused by `requires_primary` in `crates/riffdb-service/src/follower_admission.rs`. The five offline starts are refused by `spawn_tracked_maintenance_operation` in `crates/riffdb-service/src/service.rs`, which returns the `FollowerMode` from `ServiceExecutors::writer()` before the operation future runs, so before authorization and before any receipt. That test shows no receipt for any of the five after promotion, and that the promoted node then accepts a backup. WP-989 keeps this behaviour and its test; it adds no new check.
11. **Compatibility.** This is a breaking change for operators, allowed before 1.0. Calls that returned `StorageUnavailable` for these conflicts now return a busy response, and an older CLI or operator client receives an unknown enum value or oneof case. A follower's maintenance starts already return `FollowerMode` and do not change. The release notes state the busy change. `docs/contracts/MIGRATIONS.md` (the pending-abort and pause paragraphs) and `docs/backup-restore.md` change. No durable byte changes, so the offline upgrade path is the existing database.

### Why role changes stay serialised behind a backup

A backup's artifact needs four things:
- A1: one MVCC snapshot of the database whose identity, lineage and frontier its receipt records;
- A2: that lineage stays the node's own until `ArtifactPublished` records it;
- A3: exclusive use of its named backup directory;
- A4: an installed owner for its receipt transitions.

A role change needs three:
- R1: no maintenance artifact or receipt in flight that names the lineage it is leaving;
- R2: exclusive owner mutation for its cutover and startup reconciliation;
- R3: no loan.

Today every operation that needs any of A1 to A4 or R1 to R3 holds the slot write for its whole span, so they exclude one another.

Under decision 6 each of those operations holds custody over the same span, or a longer one for role changes, and custody is exclusive. So A-against-R exclusion is unchanged: a demotion or promotion whose custody wait begins mid-artifact starts its cutover only after the backup's last receipt transition and the release of custody, as its slot wait does today. A3 is kept by the lifecycle claim, and A4 and R3 by custody excluding loans. R2 is kept because a role change still takes the slot write for its mutations, which also orders it against votes.

The operations that stop waiting behind a long holder need none of A1 to A4 or R1 to R3:
- status reads mutate nothing;
- votes write only the promise record, which no artifact reads and which role changes order by the slot as today;
- controls under a backup's custody act on a terminal or absent migration, and under a role change's custody they are refused busy.

A promotion never meets a backup on the same node. A promotion runs only on a follower, and decision 10 refuses every maintenance start on a follower until the promotion has completed. That impossibility is itself proven at the public boundary. Custody orders the two anyway, so the guarantee does not depend on it. The single-database supervisor still awaits the online maintenance task before it completes a demotion. Locks are always taken in the order custody, receipt lock, slot, so the narrowing adds no deadlock.

## Options considered

1. **A blocking or timed read on the port pool:** rejected. It parks pool workers for a whole backup, and a timed wait only moves the failure.
2. **A lock-free read path only:** rejected as the whole answer. It fixes reads, but controls and starts would keep failing with `StorageUnavailable` for the length of every backup.
3. **An in-memory observation map updated on every transition:** rejected. It is a second source of truth that every writer must keep current, and it has to be rebuilt from disk at start anyway.
4. **Chosen: the lock-free reader (1 to 5), custody narrowing (6 to 8) and a typed busy response (9).**

## Consequences

- Operators see the live durable phase during long maintenance and promotion. Controls on a terminal migration answer normally during a backup, and real conflicts name their holder.
- Each status read is one bounded, lock-free file read per receipt kind it checks; receipts are at most 16 KiB. No pool worker waits on custody.
- A status read can trail a transition that is still being written by the time one rename takes.
- Two work packages: WP-988 implements decisions 1 to 5, and WP-989 implements decisions 6 to 11 and depends on WP-988.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):**
  - No request gains a field. No caller can wait for custody, skip a gate, read a cache, read unpublished state or bypass the one-operation rule.
  - The typed availability errors operators see become precise. `StorageUnavailable` means a real I/O failure. A conflict becomes a typed, response-level `MaintenanceBusy` naming the holder to poll. Neither carries a path, a credential or an estimated duration.
  - Authorization, `MIG-018` redaction and response bounds are unchanged.
- **Scale:**
  - A status read does constant work, whatever the database size or how long a holder keeps custody.
  - A control or start does constant work plus at most one short slot hold. It never waits for custody, so 256 concurrent operator calls cannot starve the pool during a backup.

## Checks

- Real-daemon tests under `tests/storage_recovery/` for each obligation with a boundary proof, using barrier-file fixtures and no sleeps.
- A real-follower test that every maintenance start returns `FollowerMode` until promotion, the boundary proof for the promotion ordering.
- An explored-schedule test over `MaintenanceCustody` for the promotion ordering, using Shuttle as `riffdb-conflict` already does, as AGENTS.md requires for a concurrency primitive.
- Regenerated `proto` artifacts and compatibility fixtures, and the CLI checkpoint for `maintenance_busy`.
- `./scripts/acceptance --wp WP-988` and `--wp WP-989`, `./scripts/check-generated`, `./scripts/check-adr-obligations` and `./scripts/handbook check`.
