---
adr: "0389"
title: Maintenance Status Reads Never Contend With Maintenance Custody
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0373, ADR-0352]
amends: [ADR-0373]
supersedes: []
requirements: [MIG-018]
packages: [WP-988]
obligations:
  - id: status-read-during-online-backup
    package: WP-988
    proof: maintenance_status_reads_answer_during_an_online_backup
    says: While a real daemon's online backup is held at a test barrier inside its artifact build, GetMaintenanceOperation for that backup returns its current durable phase, and GetContractMigrationOperation for an earlier migration returns Found. Neither returns StorageUnavailable.
  - id: status-read-during-promotion-cutover
    package: WP-988
    proof: migration_status_reads_answer_during_the_promotion_cutover
    says: A real daemon's promotion is held at a test barrier after it takes the maintenance slot for the cutover and before startup reconciliation returns. Meanwhile GetContractMigrationOperation on that node returns Found, not StorageUnavailable.
  - id: reads-take-no-slot-lock
    package: WP-988
    proof: maintenance_status_reads_answer_while_the_slot_is_held_and_awaited
    says: With the maintenance slot write lock held and a second writer waiting for it, GetMaintenanceOperation, GetContractMigrationOperation, and the installation migration receipt reader all complete, and none of them waits for either writer.
  - id: reads-never-go-backward
    package: WP-988
    proof: migration_status_reads_never_go_backward_across_phase_transitions
    says: Status reads polled while an online migration's receipt changes phase each return a whole published receipt. No read reports an earlier phase than a read that completed before it started.
  - id: observation-cache-removed
    package: WP-988
    proof: offline_maintenance_observation_reports_the_published_receipt_not_a_cache
    says: A GetMaintenanceOperation issued after a receipt transition is published reports the new phase even while the maintenance slot is held. No observation cache remains on MaintenanceController.
review_triggers:
  - A read-only maintenance or migration status call acquires the maintenance slot, the online receipt lock, or any other lock a maintenance writer holds.
  - A read-only status call blocks a BlockingPortDriver worker on anything other than bounded file I/O.
  - A status read can report a receipt that was never published by rename, or a phase earlier than one it already reported on the same node.
  - A writer's hold of the maintenance slot changes, or the exclusion between online backup, scrub, restore, promotion, demotion, and offline maintenance changes.
  - A status call gains a new public availability error kind, retry hint, or consistency option.
---
# ADR-0389: Maintenance Status Reads Never Contend With Maintenance Custody

## Context

Every maintenance and migration call reaches durable receipts through one lock, the `SharedMaintenanceStorage` slot. It is a `std::sync::RwLock<SourceOfflineStorageSlotV1>` in `crates/riffdb-server/src/maintenance_adapter.rs`. Read-only operator calls take it with `try_read` or `try_write` and return `StorageUnavailable` when the lock is busy. ADR-0373 decision 6 (F-143) chose that so a long holder can never park a `BlockingPortDriver` worker. The pool has 8 threads, 256 operations and a 250 ms admission wait. The rule was right, but it means `GetMaintenanceOperation`, `GetContractMigrationOperation` and installation receipt reads fail whenever a writer holds the slot or waits for it. A `std` `RwLock` gives priority to a waiting writer, so a reader fails even while only other readers hold the lock. These reads therefore fail for the whole of an online backup, scrub or restore preparation, and for the whole promotion cutover. Between failing fast and the ADR-0373 cache, operators get either an error or a stale phase.

The slot does two jobs. It serialises maintenance custody: online backup, scrub, restore, promotion, demotion, follower votes and offline loans. It is also the only way to read receipts, although reading does not need it. Every receipt is published by writing a temporary file, syncing it and renaming it into place. That holds for offline receipts (`write_receipt`) and online ones (`replace_online_contract_migration_receipt`). Migration artifacts are immutable once accepted. So a reader that opens one file and reads it whole sees either the old receipt or the new one. Since commit 40ab8911c, online receipts are read that way too. The offline observation takes `try_write` only because `OfflineMaintenanceReceiptPersistencePort::read_receipt` takes `&mut self`.

### Inventory of slot holders (`main` at 0ae9f8923)

| Holder | Lock | Held for | Actually needs exclusion from |
|---|---|---|---|
| Startup and generation build: `run_server`, `run_multi_database_server`, `run_ready_generations`, `replace_multi_database_generation` (daemon.rs 980, 1018, 1798, 1841, 3529, 3853) | write | startup reconciliation, before this database's routes serve | every maintenance mutation; no public reader exists yet |
| Recovery and restore retry (daemon.rs 3070, 3171, 4209, 4362) | write | the recovery attempt, with ordinary admission closed | every maintenance mutation |
| Online backup (daemon.rs 2687, 3331, 5077) | write | the whole artifact build, O(database size) | other receipt mutations (the `MaintenanceLifecycle` claim already prevents them) and a role change; the build itself needs only `ordinary_ref` and an MVCC snapshot |
| Online scrub (daemon.rs 2709, 3367, 5109) | write | the whole scrub walk, O(database size) | the same as online backup |
| Online restore preparation (daemon.rs 3436, 5156) | write | staging, archive replay and scrub, O(backup + archive) | the same as online backup; the cutover itself runs on the shutdown path |
| Promotion receipts and phases (daemon_promotion.rs 61, 125, 162, 519, 673) | write | one receipt write each | other promotion-receipt writers |
| Promotion cutover (daemon_promotion.rs 544) | write | `apply_promotion_cutover` plus `reconcile_promoted_redb_startup`, bounded by ADR-0182 | every maintenance mutation and the follower apply path |
| Quorum fence self-vote (daemon_promotion.rs 757), follower epoch vote (follower_service.rs 189), promise advance (daemon_follower.rs 512) | write | one vote record each | other vote writers |
| Demotion anchor (daemon_demotion.rs 813, 1143) | write | one anchor receipt | promotion and vote writers |
| Offline loan (`loan_source_operation`, maintenance_adapter.rs 705) | write, then the owner leaves the slot | the offline operation, with ordinary admission closed | everything |
| Offline start admission (`lock_start_storage` 2801, scrub and archive adapters) | `try_write` | receipt persistence and trigger send | other starts |
| Offline observation (`observe_receipt` 2632) | `try_write` | four receipt reads | nothing; it only reads |
| Migration reads: installation reader 158, start 1078, lineage 1428, observation 1476 | `try_read` | receipt and artifact reads | nothing for 158, 1428 and 1476; start then mutates under the receipt lock |
| Migration controls (556, 1528, 1581, 1627, 1689, 1736) | `try_read` plus the receipt lock | an inspection, then a receipt transition | other receipt writers, which the receipt lock already excludes |
| Online migration worker (online_migration_driver.rs, 15 sites), prepare reconcile and abort (656, 679, 727), promotion and follower reads (daemon_promotion.rs 259, 589; daemon_follower.rs 191, 455) | blocking read | one step each, on a dedicated thread or blocking task, never the port pool | writers |
| Multi-database supervisor tick (daemon.rs 2349) | `try_read` | one flag read | nothing; on contention it silently skips enabling online execution, which is a separate defect |

## Decision

1. **A read-only receipt reader.** `riffdb-storage-redb` gains `MaintenanceReceiptReader`. It is opened together with `RedbMaintenanceStorage::open`, can be cloned freely, and its methods take `&self`. It holds its own path-guarded handles to the receipt, retire, scrub, archive, contract-migration and online-migration directories. It reads each receipt or artifact by opening the file once and reading it whole, within the existing size bounds, and it verifies path ownership exactly as the owner does today. It takes no lock, and it works the same whether the owner is installed in the slot or loaned out.
2. **Status reads use only the reader.** These paths read receipts and artifacts through `MaintenanceReceiptReader`:
   - `observe_receipt` (`GetMaintenanceOperation`);
   - `resolve_contract_migration_lineage` and `observe_contract_migration` (`GetContractMigrationOperation`);
   - `InstallationMigrationReceiptReader`.

   They take neither the maintenance slot nor the online receipt lock. The lifecycle gates they apply today, such as requiring ordinary admission, are unchanged.
3. **No cache.** This record amends ADR-0373 decision 6. The bounded observation cache on `MaintenanceController` and the `try_write` in `observe_receipt` are removed. A status call must still never park a `BlockingPortDriver` worker. It now meets that by never contending at all, not by failing fast or serving a cached phase.
4. **What a read returns.** A status read returns the receipt that was last renamed into place when the read opened the file. It never returns a partly written receipt. On one node, it never reports an earlier phase than a read that completed before it began. A transition that is still being written stays invisible until it is renamed into place.
5. **Errors.** Holding or waiting for the slot never causes a status read to fail. `StorageUnavailable` remains for a real I/O failure reading the receipt directories. A path-ownership or decode failure keeps today's classification. If an artifact is missing beside a receipt that names it, the reader re-reads the receipt once. It reports the new receipt if that changed, and `Integrity` if it did not.
6. **Writers are unchanged.** Every writer in the inventory keeps its lock, its hold and its exclusion. Online backup, scrub and restore preparation still hold the slot for their whole task, so a promotion still waits behind them as it does today. Migration controls and starts keep their `try_read` or `try_write`. They may still return `StorageUnavailable` while a long task holds the slot. Narrowing those holds is deferred (option 2).

## Options considered

1. **A blocking or timed read on the port pool:** rejected. A blocking read can park all 8 pool workers for an entire backup, which ADR-0373 ruled out. A timed wait capped at the request budget still fails under any hold longer than that budget, so it only moves the failure.
2. **Long tasks hold the slot only for short exclusive phases:** deferred, not rejected. The artifact builds would run under an explicit custody claim, and the write lock would be taken only for receipt transitions. Reads would still contend with those short phases and with any waiting writer, so they would also need a bounded wait. The slot would also stop being what queues a promotion behind a backup, which changes custody exclusion and needs its own proof. This is the right follow-up for giving controls and starts a typed busy refusal instead of `StorageUnavailable`. Reads do not need it.
3. **A separate read path that never contends:** chosen. Receipts are already published atomically and artifacts are immutable, so lock-free whole-file reads are correct without any new durable state. It meets all three goals: no failure on contention, no blocked pool worker, and no stale cached data.
4. **An in-memory observation map updated on every transition:** rejected. It adds a second source of truth that every receipt writer, now and in future, must remember to update, and a missed path silently reports a stale phase. It also has to be rebuilt from disk at start, which means doing the read option 3 already does.

## Consequences

- During online backup, scrub, restore preparation and promotion, operators see the live durable phase instead of `StorageUnavailable` or a cached phase. CLI `migrate status` and maintenance status polling no longer need retries to get past contention.
- Each status read costs one bounded, lock-free file open and read for each receipt kind it checks. Receipts are at most 16 KiB, and artifact bounds are unchanged.
- A status read can trail a transition that is mid-write by the time one rename takes. A read today that waits for the writer shows the same thing, only later.
- Deferred: option 2 for controls and starts. The skipped online-execution update in the multi-database supervisor tick (daemon.rs 2349) is an internal defect, to be fixed separately and outside this record.
- No durable byte, protobuf field, CLI output field or error kind changes. The handbook pages `docs/backup-restore.md` and `docs/contracts/MIGRATIONS.md` will state that status reads answer during long maintenance tasks and promotion.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** no request gains a field. No caller can choose to wait, skip a gate, read a cache or read unpublished state, and no new error kind or retry hint appears. The availability error operators see becomes more precise. Today a status read returns a phase or a `StorageUnavailable` that operators cannot tell apart from a real outage. Afterwards it returns the published phase, and `StorageUnavailable` means a real I/O failure. Authorization (the `GetOperation` policy and lineage), redaction (`MIG-018`) and response bounds are unchanged. The reader adds no path, credential or row value to any observation.
- **Scale:** each call does constant work, whatever the database size and however long a writer holds the slot. No status call holds a pool worker longer than bounded file I/O, so 256 concurrent status calls cannot starve the pool during a backup.

## Checks

- Real-daemon tests under `tests/storage_recovery/`, one for each obligation. They use the existing barrier-file test fixtures, with no sleeps, to hold the online backup inside its artifact build and the promotion inside its cutover.
- A test under `crates/riffdb-server/tests/` that holds the slot write lock, queues a second writer behind it, and then drives the three read paths through the service boundary.
- The existing `online_receipt_read_returns_a_whole_receipt_while_it_is_replaced`, extended to cover the offline receipt reader.
- `./scripts/acceptance --wp WP-988`, `./scripts/check-adr-obligations` and `./scripts/handbook check`.
