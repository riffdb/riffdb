---
adr: "0374"
title: Pass 3 Remediation Guarantees Pre-Release Fixture Baseline And Backlog Deferral
status: accepted
tier: guarantee
date: 2026-11-20
accepted: 2026-11-20
acceptance: 'maintainer, in session, 2026-11-20: "i approve"'
requires: [ADR-0334, ADR-0337, ADR-0350, ADR-0352, ADR-0353, ADR-0369, ADR-0370, ADR-0371, ADR-0373]
amends: [ADR-0334, ADR-0337, ADR-0352, ADR-0353, ADR-0369, ADR-0370]
supersedes: []
requirements: []
packages: []
obligations: []
review_triggers:
  - A fresh consumer empty-prefix `CreateAndLease` permits a non-`BeforeFirst` checkpoint when candidate deliveries are non-empty.
  - Hosted HTTP MCP invokes `authenticate()` on a peer whose unauthenticated credential-guessing bucket is exhausted.
  - Duplicate `request_id` in a multi-command commit group fails innocent peers or stops the commit coordinator.
  - A demoted primary admits a frontier-neutral non-hold/non-fence V3 receipt after `handoff_point`.
  - A non-owner replaces a partition-scoped or row-policy-scoped owner's `retained_authority` on a `BlockedAuthority` saga.
---
# ADR-0374: Pass 3 Remediation Guarantees Pre-Release Fixture Baseline And Backlog Deferral

## Context

Pre-1.0 remediation passes 2 and 3 introduced security, durability, isolation, and recovery fixes alongside regenerated pre-release durable compatibility fixtures. Governance verification identified three items requiring an explicit maintainer decision record: (1) approving the pre-1.0 clean-break regeneration of durable golden fixtures and capability schema hashes, (2) ratifying the normative guarantee/surface behavioral changes landed across the pass-2/pass-3 remediation commits, and (3) explicitly deferring the unchanged Section 4 audit and performance backlog items for separate post-pass-3 prioritization.

## Decision

1. **Pre-1.0 clean-break durable fixture baseline.** Because RiffDB is pre-1.0 (`v0.2.5`) with zero external production deployments and backwards compatibility is not a priority prior to 1.0, the in-place updates to `fixtures/compatibility/journal-frame-v6-saga.hex`, `crates/riffdb-storage-redb/src/historical-evidence-sequence-v1.fixture`, `fixtures/compatibility/journal-frame-v5-source-reclamation.hex`, the capability schema hashes (including `ExecuteSaga` at tag 35 and retired `primary_fence_permission`), and `fixtures/compatibility/native-publication-intent-v1/manifest.json` are accepted as the current pre-1.0 baseline.
2. **Empty-prefix `CreateAndLease` checkpoint advancement (`F-123`).** `evaluate_event_consumer_transition` permits `ConsumerCheckpointV1::After(_)` on `CreateAndLease` if and only if `candidates.is_empty()` and `sparse_resolutions.is_empty()`; any non-empty `CreateAndLease` continues to require `ConsumerCheckpointV1::BeforeFirst`.
3. **Hosted HTTP MCP credential-guessing rate limit.** Hosted HTTP checks `is_unauthenticated_exhausted(peer_ip)` before calling `authenticate()` for callers without a live in-memory `Mcp-Session-Id` so exhausted peers cannot probe capability storage at unlimited rate with arbitrary `Authorization` headers, while established clients carrying an active `Mcp-Session-Id` behind a shared NAT continue reaching authentication.
4. **Duplicate `request_id` group isolation (`F-109`, amending ADR-0370).** Duplicate audit `request_id` returns `StorageErrorKind::RequestConflict` / `CommandExecutionErrorKind::RequestConflict`. Multi-command commit groups hitting `RequestConflict` fall back to 1-by-1 `drive_pending_items` isolation so innocent peers commit normally, the offending command returns non-retryable `ValidationCode::InvalidValue`, and the coordinator remains `Accepting`. Group-commit `LimitExceeded` similarly fails only affected commands without stopping the coordinator.
5. **Quorum gating for `create_capability` and `retire_follower` (`D-09`, amending ADR-0337).** In `Quorum` mode, `create_capability` bypasses quorum wait only during initial lease bootstrap (`is_awaiting_initial_lease()`) or zero-follower `ReplicateChangelog`-only bootstrap, fails closed if replication progress cannot be observed, and verifies quorum reachability and lease validity before committing locally. `retire_follower` fails closed on progress-read errors and enforces primary lease validity and quorum acknowledgement whenever remaining live (non-degraded) followers exceed `required_followers`, bypassing only when retirement leaves at or below quorum to prevent dead-follower cluster deadlock.
6. **Switchover post-handoff receipt attribution proof (amending ADR-0353).** Allowing equal-administration tails (`>=`) during lossless switchover requires `verify_post_handoff_receipts_hold_or_fence_only_v3` to prove every local V3 receipt strictly after `handoff_point` through `local_tail` has unchanged application frontier and attribution strictly in `{ReplicationSourceHold, PrimaryFence, JournaledServiceAudit, CleanClose, DirtyActivation}` or audit/control-only `DirectApplicationOrServiceAuditGroup`; any divergent frontier-neutral mutation (such as saga, outbox, or consumer state) is rejected.
7. **Partition-scoped saga owner authority preservation (`F-76`, amending ADR-0334).** `start_saga` replay by a non-owner returns `AuthorizationDenied`. On `resume_saga` for a `BlockedAuthority` saga, a non-owner may replace `retained_authority` only when both the caller and the original owner's stored capability grant hold `TenantScope::Global`, `PartitionScopeV1::All`, and no row policy; partition-scoped or row-policy-scoped owners retain exclusive authority to resume their sagas.
8. **Interrupted post-rename online cutover recovery (`F-130`/`F-131`, amending ADR-0352) and follower stage lifecycle (`F-48`).** `RedbMaintenanceStorage::reconcile_for_startup` runs `complete_interrupted_online_migration_cutover_if_needed` prior to opening `RedbStore` so a crash immediately after `fs::rename(&stage, &database_file)` finishes moving stage sidecars and removes predecessor sealed extents and temporary journals. Follower online migration resumes persisted `ReadyForCutover` stages across restarts and sweeps orphaned `*.stage*` sidecars even when the primary `.stage` file is absent.
9. **Pre-auth listener cap and outbox primary fencing.** The unauthenticated pre-auth connection cap is raised from 64 to 256 (covering cleartext and TLS listeners, documented in `docs/configuration.md`), loopback peers are exempt from the remote per-peer cap (still bounded by the global pool), `max_pre_auth_connections_per_peer` is configurable per listener, and the outbox dispatcher is authorized to fence the primary upon proven commit-status uncertainty.
10. **Subsequent Wave B1–B3 & Pass-4 backlog implementation reconciliation.** After initial pass-3 acceptance, the maintainer directed full remediation of the remaining Section 4 audit and performance backlog (`F-05`, `F-08`, `F-09/F-49`, `F-12`, `F-54`, `F-57`, `F-64`, `F-65`, `F-66`, `F-68`, `F-71`, `F-98`, `F-100/F-171`, `F-116`, `F-117`, `F-139`, `F-143`, `F-144`, `F-166`, `F-167`, `F-175`, `F-179`, `F-180`, `F-186`, `F-187`, `F-188`, `F-189`, and `P-01`–`P-21`). In particular, Pass 4 reconciled: `P-01` single-survivor group commit and lease clearing; `F-54` `.riffm`-authorized role/row-policy changes with stored-edge load compatibility; `F-100/F-171` per-path IR workflow lease validation matching the compiler; `F-189` non-blocking CA-clamped TLS leaf renewal and panic-free DER time parsing; `F-188` single-snapshot SSH-verified checksums in `install-riffdb`; `P-13` HNSW degree/construction tuning (`MAX_NEIGHBORS = 16`, `LARGE_SHARD_EF_CONSTRUCTION = 48`) with 2,500-vector recall proof; and `F-143` read/write lock separation on `SharedMaintenanceStorage`.

## Options considered

1. **Preserve pre-1.0 binary compatibility for ephemeral dev golden fixtures:** Rejected because RiffDB has zero external production deployments and maintaining legacy pre-1.0 encodings adds unnecessary complexity before initial release.
2. **Allow unscoped non-owners to resume any `BlockedAuthority` saga without inspecting the owner's grant:** Rejected because a partition-scoped owner's saga would silently widen its authority upon operator resume (`F-76`).

## Consequences

- Every guarantee/surface change landed in passes 2–3 and the pre-1.0 golden fixture baseline now has explicit human approval recorded in `adr/`.
- ADRs `0355`–`0373` are updated from delegated review placeholders to explicit maintainer approval (`2026-11-20`).
- Unchanged Section 4 audit and performance backlog items remain explicitly tracked and deferred rather than silently dropped.

## Standing design tests

- **Interface safety:** Callers cannot opt out of credential rate limiting, quorum durability, post-handoff receipt verification, or partition-scoped saga isolation.
- **Scale:** Group `RequestConflict` fallback is bounded by the existing max commit group size; post-handoff receipt verification scans only the bounded post-handoff suffix; follower stage sweeps are bounded by directory entries in the database parent.

## Checks

- `tests/storage_recovery/storage_recovery_matrix.rs::fresh_consumer_empty_prefix_pull_advances_checkpoint_without_integrity_error`
- `tests/mcp/mcp_conformance.rs::hosted_http_rate_limits_credential_guessing_before_authenticator_lookup`
- `tests/command_semantics/command_concurrency.rs::duplicate_request_id_in_group_isolates_offending_command_as_request_conflict`
- `crates/riffdb-storage-redb/tests/online_migration_stage_recovery.rs::interrupted_post_rename_online_cutover_finishes_sidecars_and_cleans_predecessor_extents_on_reopen`
- `crates/riffdb-storage-redb/src/shared_ports.rs::post_handoff_verification_accepts_hold_only_and_refuses_frontier_neutral_outbox_mutation`
- `crates/riffdb-server/src/saga_worker_tests.rs::unscoped_non_owner_cannot_hijack_partition_scoped_owners_blocked_authority_saga`
- `crates/riffdb-storage-redb/src/migration_delta_stage.rs::sweep_orphaned_follower_stages_removes_orphan_sidecars_and_preserves_active_ones`
