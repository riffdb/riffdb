---
adr: "0352"
title: Resumable Online Catch-Up Contract Migrations And Zero-Error Cutover Gate
status: accepted
tier: guarantee
date: 2026-11-14
accepted: 2026-11-14
acceptance: 'maintainer, in session, 2026-11-14: "i accept, yes, begin implementing right away"'
requires: [ADR-0076, ADR-0077, ADR-0078, ADR-0079, ADR-0168, ADR-0178, ADR-0248, ADR-0335, ADR-0336, ADR-0350, ADR-0351]
amends: [ADR-0076, ADR-0078, ADR-0079]
supersedes: []
requirements: [MIG-007, MIG-015, MIG-020, MIG-021, MIG-022, MIG-023, MIG-024]
packages: [WP-938, WP-939, WP-940]
obligations: []
review_triggers:
  - Online migration staging or delta catch-up consumes primary `Changelog V3` transaction sequences before final `ContractMigrationCutover` or blocks foreground `v1` reads/writes outside `CuttingOver`.
  - A base-snapshot or live-delta transform, unique, relationship, or invariant violation publishes the stage or disrupts live `v1` serving instead of aborting to `FailedClosed`.
  - "`CutoverHoldGate` queues unbounded requests or parks callers beyond its bounded timeout ceiling without returning retryable `StorageUnavailable`."
  - "`riffdb push --migrate` activates a migrated contract without deploying the application's updated `QueryModule`s, `ReactiveModule`s, and role bindings."
---
# ADR-0352: Resumable Online Catch-Up Contract Migrations And Zero-Error Cutover Gate

## Context

Under `ADR-0076` through `ADR-0079`, `ApplyContractMigration` drains and closes the target database generation offline across the entire preflight, backup, `.redb` copy, batched row transformation, projection rebuild, and two full $O(\text{DB})$ startup integrity scans. In addition, `validate_migration_stage_structure` freezes `immutable_history_digest` so any concurrent primary commit invalidates the stage, `migration_stage.rs` writes `ContractMigrationBatch` attributions that advance `NextChangelogTransaction` on the stage `.redb` (which would collide with live primary `Changelog V3` sequences), `apply_migration_batch` scans all of `SECONDARY_INDEXES` per mutated row ($O(M \cdot N_{\text{indexes}})$), and `riffdb push --migrate` exits after `migrate up` without deploying updated `QueryModule`s, `ReactiveModule`s, or roles.

Meanwhile, `ADR-0335` (`locator.riffsnapshot`) and `ADR-0336` (online MVCC `checkpoint_root` snapshot pinning + staged atomic directory swap) already prove non-blocking point-in-time `.redb` staging and `<1s` bounded generation reopen. Combining MVCC snapshot cloning, crash-resumable stage-local backfill, iterative `Changelog V3` delta catch-up, and a bounded in-server `CutoverHoldGate` eliminates offline migration drains while preserving atomic, fail-closed migration semantics.

## Decision

1. **Four-phase online catch-up migration lifecycle (`Snapshotting -> Backfilling -> CatchingUp -> CuttingOver`):**
   - Online execution becomes the default mode of `ApplyContractMigration` (`--offline` remains available under `MIG-007` for low-disk maintenance windows while sibling databases stay online):
     1. **`Snapshotting` (0ms drain):** Acquire a `ReplicationSourceHoldIdV1` on `Changelog V3` at `anchor_seq` and pin an MVCC `checkpoint_root` (`ADR-0336`) while live `v1` reads/writes continue uninterrupted; materialize the protected same-filesystem stage `.redb` at `anchor_seq` with bounded I/O pacing and retain an immutable online snapshot backup `pre-migration-<operation-id>` (`MIG-010`, `MIG-021`).
     2. **`Backfilling` (0ms drain, crash-resumable):** Execute `MigrationCoordinator` in bounded 256-row scan / 64-mutation batches tracked in stage-local `StoredContractMigrationJournalV2` without advancing `NextChangelogTransaction` or emitting stage `Changelog V3` frames. Derive obsolete secondary index keys directly from the predecessor entity schema + source row values (`O(entity_indexes)` instead of scanning `SECONDARY_INDEXES`), build successor secondary/unique/text/vector indexes and projections to `anchor_seq`, and maintain `IncrementalMigrationWitnessV1` plus pre-built `locator.riffsnapshot` (`ADR-0335`) so cutover requires zero $O(\text{DB})$ full-database scan. On server restart during `Backfilling` or `Paused`, reopen `v1` immediately and resume from the last committed `StoredContractMigrationJournalV2` batch if the pinned V3 hold remains intact (`MIG-021`).
     3. **`CatchingUp` (0ms drain, iterative `Changelog V3` replay):** `MigrationDeltaCatchUpApplier` tails committed `ChangelogFrameV3` frames `(stage_seq .. live_seq]` in bounded `<= 64`-commit batches, copying `COMMITS`, `EVENTS`, `EVENT_ROUTES`, `IDEMPOTENCY`, `OUTBOX`, and `PROVENANCE` verbatim while passing each mutated `v1` entity post-image or deletion through `ValidatedMigrationPlan` (applying Gate A/B/C row transforms, `rekey` moves and collision checks, `retire` archiving, schema-driven index updates, unique/relationship/entity/aggregate invariant checks, projection catch-up, and incremental locator/witness updates) until `live_seq - stage_seq <= CUTOVER_MAX_LAG_COMMITS` (`32`). Non-converging write saturation surfaces a structured `CatchUpLagging` status warning without blocking `v1`. Any base or delta constraint/transform violation aborts cleanly to `FailedClosed`, releasing the V3 hold and deleting the stage with zero disruption to live `v1` (`MIG-022`).
     4. **`CuttingOver` (`<500ms` target behind `CutoverHoldGate`):** Activate `CutoverHoldGate` on the target database (parking incoming commands and queries in a FIFO queue bounded at `4,096` waiters and `3s` max hold before returning retryable `StorageUnavailable`), drain in-flight `v1` commits (`IDEMPOTENCY_PENDING` empty; if `v_floor` retires `v1`, verify zero unresolved retired-version `Pending` rows), replay the final `<= 32` frames `(stage_seq .. final_seq]`, write one `ContractMigrationCutover` administration record (`AdministrationSequence + 1`, `CatalogServingWindowV1`, `StoredContractMigrationRecordV2`), atomically swap the stage `.redb` and in-process generation (preserving `HostedMcp` sessions per `ADR-0351`), release the V3 hold, and unpark queued requests into `v2` (`MIG-015`, `MIG-022`).

2. **Follower parallel online migration synchronization (`MIG-023`):**
   - Emit `OnlineMigrationPrepareV1` (carrying `MigrationBundleV1` and `anchor_seq`) on `Changelog V3` when Phase 1 starts and `ContractMigrationCutoverV1` at `final_seq` (plus `OnlineMigrationAbortV1` on abort/failure). Attached followers stage the deterministic `MigrationBundleV1` locally in parallel and atomically swap at `ContractMigrationCutoverV1` without manual follower rebuilds.

3. **Operator controls and unified single-command CLI workflow (`MIG-024`):**
   - Add unary operator controls and CLI subcommands `riffdb migrate status | pause | resume | abort` alongside online-by-default `riffdb migrate up` (`--wait` default streaming live phase/row/lag progress, `--detach` optional, `--offline` opt-in).
   - Unify `riffdb push --migrate` and `riffdb application deploy` so one invocation executes online contract migration through cutover and immediately deploys updated `QueryModule`s, `ReactiveModule`s, and role bindings.

## Options considered

1. **Dual-writing lazy on-read row migration inside the live `.redb`:** Rejected because lazy migration leaves unmigrated historical rows indefinitely, cannot prove global successor unique/relationship/aggregate invariants before activation (`MIG-013`), and tangles rollback with live history.
2. **Keeping full $O(\text{DB})$ `open_redb_startup_with_commit_profile` scans inside the cutover barrier:** Rejected because `IncrementalMigrationWitnessV1` + `locator.riffsnapshot` maintains the exact structural/semantic proof incrementally across backfill and delta batches, keeping `CuttingOver` sub-second regardless of database size.

## Consequences

- Data-transforming Gate A/B/C migrations execute with 0ms offline drain during snapshot, backfill, and delta catch-up, and `<500ms` parked latency (zero caller errors) at final cutover.
- `riffdb push --migrate` becomes a complete one-command schema + query + role deployment workflow.

## Standing design tests

- **Interface safety:** Dedicated `MigrateContract` capability authority (`MIG-006`), exact migration-hash confirmation (`MIG-017`), redaction (`MIG-018`), and fail-closed rejection of any invalid row (`MIG-005`, `MIG-020`) are preserved without skip-row or `--force` flags; MCP and application SDKs gain zero migration authority.
- **Scale:** Stage batches remain bounded (`<= 256` scan rows, `<= 64` mutations/commits), secondary index maintenance is $O(\text{entity\_indexes})$ per mutated row, `CutoverHoldGate` caps waiters at `4,096` / `3s`, and row transforms stay partition-local (`docs/VISION.md`).

## Checks

- `crates/riffdb-storage-redb/tests/online_migration_stage_recovery.rs` proving process-kill (`SIGKILL`) crash/resume across `Snapshotting`, `Backfilling`, `Paused`, and `CuttingOver` under live `v1` writes plus $O(\text{entity\_indexes})$ index maintenance.
- `tests/storage_recovery/online_migration_cutover_matrix.rs` proving continuous `Group`-durability `v1` writes across `CatchingUp` and `CutoverHoldGate` with zero failed requests, clean `FailedClosed` abort on delta constraint violations, and attached follower parallel cutover.
- `crates/riffdb-cli/tests/online_migration_workflow.rs` and `scripts/check-handbook-recipes` proving `migrate up | status | pause | resume | abort`, `--offline`, and unified `push --migrate`.
