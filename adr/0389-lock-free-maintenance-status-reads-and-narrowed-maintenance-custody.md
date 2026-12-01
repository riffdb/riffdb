---
adr: "0389"
title: Lock-Free Maintenance Status Reads and Narrowed Maintenance Custody
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840; Amendment 1 accepted in session, 2026-11-27, exact text as it stands at 2b139e763; Amendment 2 accepted in session, 2026-11-27, exact text as it stands at 15c596b54; Amendment 3 accepted in session, 2026-12-01, exact text as it stands at 6f9bec14c'
requires: [ADR-0373, ADR-0352]
amends: [ADR-0373]
supersedes: []
requirements: [MIG-018, MIG-024, MSC-001, MSC-002, MSC-003, MSC-004, MSC-005, MSC-006, MSC-007, MSC-008, MSC-009]
packages: [WP-988, WP-989]
# Only obligations whose proofs exist remain. Each other planned proof is a
# pending requirement MSC-001..MSC-009 owned by the package that was to
# deliver it, worded in
# docs/architecture/MAINTENANCE-OPERATIONS-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the packages by the acceptance commit.
obligations:
  - id: pending-control-busy
    package: WP-989
    proof: abort_that_outlives_the_worker_stop_wait_keeps_the_claim_until_the_receipt_is_terminal
    says: An Abort, late Pause, or late Resume that the online worker has not yet honoured returns busy, naming holder CONTRACT_MIGRATION and that migration's operation ID, instead of StorageUnavailable. The abort is still honoured once the worker observes it.
  - id: follower-runs-no-maintenance
    package: WP-989
    proof: a_follower_refuses_every_maintenance_start_as_follower_mode_until_promoted
    says: At the public boundary a promotion and a maintenance task never meet. On a real follower, CreateOfflineBackup, RestoreOfflineBackup, RestoreArchivedBackup, RetireOfflineBackup, StartOfflineStorageScrub and ApplyContractMigration each return FollowerMode and write no receipt. After the follower is promoted, CreateOfflineBackup is ACCEPTED.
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
12. **Requirements and acceptance.** This record keeps as obligations only the two proofs that already exist: `pending-control-busy`, and `follower-runs-no-maintenance`, the public-boundary half of the promotion ordering. Every other planned proof is a pending requirement owned by the package that builds it: `MSC-001` to `MSC-005` by WP-988 and `MSC-006` to `MSC-009` by WP-989, `MSC-009` being the explored-schedule half of the promotion ordering. Their wording and planned proof names are in `docs/architecture/MAINTENANCE-OPERATIONS-PENDING-REQUIREMENTS.md`, whose ADR-0389 section at the accepted revision is part of this record. The acceptance commit follows that annex's mechanics: it registers `MSC-*` in SPEC Appendix E and adds the identifiers to `SPEC.md` section 4.8 with that wording, to `requirements` here and to each owning package's `requirements`; until then none of them appears in any of those files. A package cannot close without a `req:` tag for each identifier it owns.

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

### Amendment 1: migration status during the promotion cutover (accepted 2026-11-27)

The Context names the slot hold as the reason a status read fails during the
promotion cutover. On a real daemon the route goes first: on draining, the
promotion replaces the database's gRPC route with an initializing route that
has no migration service (`daemon_promotion.rs`, before the follower graph
shuts down), and that route answers every migration status call with
`StorageUnavailable` before it reaches the maintenance coordinator. The
promoted route is installed only after the slot is released. MSC-002 as
accepted would need status served and authorized from a route with no live
store, which this record does not decide. A node changing role answers
"unavailable, retry", as etcd and PostgreSQL answer during a role change.

1. **During a role change.** From the replacement of the follower's route
   until the promoted route is installed, `GetContractMigrationOperation` and
   `GetOfflineMaintenanceOperation` on that node return the existing
   retryable `StorageUnavailable` from routing at once, without taking or
   waiting for custody, the slot or the receipt lock.
2. **After it.** Once the promoted route is installed,
   `GetContractMigrationOperation` for a migration whose receipt the node
   holds returns `Found` through the reader of decision 1.
3. **MSC-002 is replaced whole** by: "While a real daemon's promotion is held
   at a test barrier inside its cutover, after it takes maintenance custody
   and the slot and before startup reconciliation returns,
   `GetContractMigrationOperation` on that node MUST return the retryable
   `StorageUnavailable` without waiting for custody, the slot or the receipt
   lock; after the promotion installs the promoted route, the same call MUST
   return `Found` for a migration completed before the promotion." The
   acceptance commit applies it to `SPEC.md` and to the annex's ADR-0389
   section, keeping the identifier, owner WP-988 and proof name.
4. **Unchanged.** Decisions 1 to 12, both obligations and MSC-001 and MSC-003
   to MSC-009 are unchanged.

### Amendment 2: a start after a terminal status (accepted 2026-11-27)

Decision 4 lets a status read report a terminal receipt as soon as it is
renamed into place. The task that wrote it still holds the slot, and custody,
for its last steps: the directory sync and the lifecycle's `finish_ready`. A
start sent in that window, as a client does after polling to `Succeeded`,
fails with `StorageUnavailable` (WP-988's review found three daemon tests that
do exactly this). A status that says the task finished must mean the next
start is admitted.

1. **A repeat is answered from its receipt.** Decision 8's first bullet (a
   repeat of an existing operation ID answered from its receipt before custody
   or the slot is consulted) applies from WP-988, not only WP-989.
2. **A start waits only for a finished holder.** A start that finds custody or
   the slot held by a task whose own receipt is already terminal on disk waits
   for that holder's release instead of failing. The wait runs on a blocking
   task, never on a port-pool worker, and is bounded by
   `terminal_release_wait_ms` (fixed at 2,000); past it the start returns the
   busy response of decision 9, or `StorageUnavailable` before WP-989.
3. **Holders release promptly.** After renaming its terminal receipt a task
   does no work but the directory sync, the lifecycle transition and the
   release, so the wait is bounded by one receipt write. WP-988 proves this for
   online backup, scrub and restore preparation.
4. **Unchanged.** A start against a holder whose receipt is not terminal never
   waits (decision 8). Status reads take no lock and never wait.
5. **Proof.** `a_start_after_a_terminal_status_is_admitted` (WP-988): after
   each online backup, scrub and restore reports a terminal phase, an
   immediate start of a new operation is admitted and a repeat of the same
   operation is answered from its receipt, with no retry.

### Amendment 3: every slot writer after a terminal status (accepted 2026-12-01)

Amendment 2 decision 2 covers starts only. Other administrative writes that
take the maintenance slot still fail with `StorageUnavailable` in the same
window. WP-958 found one: `AcknowledgePromotionReceiptLoss`
(`maintenance_adapter.rs:1056-1060`) is refused right after an online backup
reports `Succeeded`, because that backup's task still holds the slot for its
last steps. On main, 5 of 20 runs of the retired-promotion follower suite fail
this way. Amendment 2's principle, that a status saying the task finished
means the next request is admitted, applies to every such writer.

1. **Every slot writer waits only for a finished holder.** An administrative
   request that takes the maintenance slot for writing, not only a start,
   waits for the holder's release when it finds the slot held by a task whose
   own receipt is already terminal on disk. The wait uses Amendment 2 decision
   2's blocking task, its `terminal_release_wait_ms` bound and its waiter
   limit. Past the bound, or with every waiter place taken, it returns the
   request's existing retryable refusal.
2. **Unchanged.** A writer that finds a non-terminal holder never waits, and
   status reads take no lock.
3. **Proof.** `a_runtime_acknowledgement_rejoins_the_ledger_without_lowering_readiness`
   passes 20 of 20 module runs on four threads, and a daemon test sends
   `AcknowledgePromotionReceiptLoss` immediately after an online backup
   reports `Succeeded` and is admitted with no retry.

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

- Real-daemon tests under `tests/storage_recovery/` for `MSC-001` to `MSC-008` and `pending-control-busy`, using barrier-file fixtures and no sleeps.
- A real-follower test that every maintenance start returns `FollowerMode` until promotion (`follower-runs-no-maintenance`), the boundary proof for the promotion ordering.
- An explored-schedule test over `MaintenanceCustody` for the promotion ordering (`MSC-009`), using Shuttle as `riffdb-conflict` already does, as AGENTS.md requires for a concurrency primitive.
- Regenerated `proto` artifacts and compatibility fixtures, and the CLI checkpoint for `maintenance_busy`.
- `./scripts/acceptance --wp WP-988` and `--wp WP-989`, `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage` and `./scripts/handbook check`.
