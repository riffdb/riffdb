---
adr: "0375"
title: Pass 4 Hardening TLS Renewal Signed Installer And Backlog Guarantees
status: accepted
tier: guarantee
date: 2026-11-20
accepted: 2026-11-20
acceptance: 'maintainer, in session, 2026-11-20: "i accept the adr"'
requires: [ADR-0337, ADR-0352, ADR-0353, ADR-0358, ADR-0370, ADR-0373, ADR-0374]
amends: [ADR-0337, ADR-0352, ADR-0353, ADR-0358, ADR-0370, ADR-0374]
supersedes: []
requirements: []
packages: []
obligations: []
review_triggers:
  - Auto-issued TLS leaf renewal issues a leaf outliving its CA or runs blocking keygen/fsync inside an async poll loop.
  - A passive voter (`auto_failover = false`) grants a higher-epoch vote without an active `VoterExclusionFence`.
  - Storage accepts an empty-prefix `scanned_upper` checkpoint whose `(partition_hash, event_id)` is absent from authoritative commit/route history.
  - A single-survivor commit group returns `Integrity` and stops the commit coordinator.
  - Sealed-extent footer verification trusts filesystem `stat` metadata instead of a verified content SHA-256 digest.
  - "The signed installer (`release/distribution/install-riffdb`) installs artifacts without verifying a single immutable snapshot of `checksums.sha256` against its detached SSH signature."
---
# ADR-0375: Pass 4 Hardening TLS Renewal Signed Installer And Backlog Guarantees

## Context

Following acceptance of ADR-0374, the maintainer directed full remediation of the remaining audit and performance backlog (`Waves B1–B3`) and verification findings from Pass 4. Several of those remediations touch guarantee- and surface-tier boundaries (auto-issued TLS leaf renewal, detached-signature verification in `install-riffdb`, catalog migration compatibility for roles/row policies, IR workflow lease validation, passive-voter exclusion fencing, storage-side `scanned_upper` verification, follower post-rename cutover resume, sealed-extent cache integrity, HNSW large-shard recall bounds, and configurable pre-auth per-peer connection limits). This record captures those normative decisions cleanly in a dedicated `proposed` ADR for explicit maintainer acceptance rather than folding unapproved surface/guarantee changes into ADR-0374.

## Decision

1. **Auto-issued TLS leaf renewal and DER time parsing (`F-189`).** Direct-TLS listeners configured with `auto_issue = true` renew approaching-expiry leaf certificates asynchronously on `tokio::task::spawn_blocking` gated by an atomic in-flight guard and retry backoff (never inside `Stream::poll_next`). Reissued leaf `notAfter` is clamped to the issuing CA's `notAfter`, failing closed if the CA itself expires within 60 seconds. `parse_der_time_unix` operates exclusively on raw ASCII byte slices with checked indexing (never `&str` byte-offset slicing).
2. **Signed distribution installer single-snapshot verification (`F-188`).** `release/distribution/install-riffdb` requires `--allowed-signers <PATH>` and `--identity <ID>`, copies `checksums.sha256` once into a private `0600` temporary file, verifies `checksums.sha256.sig` via `ssh-keygen -Y verify` over that exact snapshot, and performs all artifact checksum lookups from the verified snapshot.
3. **Role and row-policy migration compatibility (`F-54`).** `compare_successor` continues reporting undeclared role and row-policy changes as incompatible, explicit `.riffm` migrations may authorize `"role:*"` and `"row_policy:*"` `ExistingPlanChange` deltas, and `ActiveCatalogSnapshot::load_active` preserves loadability for pre-`F-54` stored edges whose only omitted finding is a role or row-policy delta.
4. **Per-path IR workflow lease validation (`F-100` / `F-171`).** `validate_commands_against_workflows` evaluates workflow lease requirements per effect path (matching the compiler's `command_effect_paths`: skipping `NoEffect`/`Reject` arms and verifying top-level mutating instructions) so compiler-accepted commands decode consistently.
5. **Single-survivor group commit and lease safety (`P-01`, amending ADR-0370).** After pre-filtering cancelled or expired peers from a batched group, `shared_conflict_lease` is cleared whenever fewer than two survivors remain, and `CheckedStagedCommand::commit_group` permits any non-empty staged batch (`!entries.is_empty()`), preventing P-01 isolation or `BatchFull` carry-over from stopping the commit coordinator.
6. **Passive-voter exclusion fencing (`F-05`, amending ADR-0358).** Followers construct and attach `VoterExclusionFence` whenever `replication.voters` is non-empty (regardless of `auto_failover`), and both `FollowerEpochVoteService::request_epoch_vote` and `collect_quorum_fence_evidence` fail closed when `voter_exclusion` is absent.
7. **Storage-side `scanned_upper` verification (`F-123`).** Whenever `CreateAndLease` or `Lease` advances an empty-prefix consumer checkpoint to `After(upper)`, redb verifies in O(1) inside the write transaction that `(partition_hash, upper)` exists in authoritative `COMMITS` (CapsuleV2/CapsuleV1) or legacy `EVENT_ROUTES` + `EVENTS`; if absent and at or below `META_RETENTION_WATERMARK` it aborts with `StateChanged`, otherwise it fails closed with `CorruptData`.
8. **Follower post-rename online cutover resume (`F-130` / `F-131`, amending ADR-0352) and dropped-projection restart (`F-197`).** `publish_follower_online_migration_stage` commits the base `.redb` rename before mutating target sidecars; `discard_follower_stage_path` removes `stage_marker` before the base `.stage` file; and `RedbFollowerStore::open` runs `complete_interrupted_follower_online_migration_cutover_if_needed` prior to format preflight. Follower startup admission and `FollowerColumnarRuntime::open` skip statically configured projections made incompatible by a replicated catalog drop while keeping config validation and contract-declared specs fail-closed.
9. **Sealed-extent integrity (`P-04`), HNSW large-shard recall (`P-13`), and pre-auth / MCP ingress bounds.** Stat-only sealed-extent caching (`SEALED_EXTENT_FOOTER_CACHE`) is removed so cached footers require a verified full SHA-256 digest (`SEALED_EXTENT_VERIFIED_SHA_CACHE`). HNSW large shards (`> 2,048` rows) use `MAX_NEIGHBORS = 16` and `LARGE_SHARD_EF_CONSTRUCTION = 48` to sustain SPEC VEC-010 recall targets. Pre-auth connection admission exempts loopback from the remote per-peer cap (while preserving the global pool bound) and adds configurable `max_pre_auth_connections_per_peer`. Hosted MCP lets callers with a live in-memory `Mcp-Session-Id` reach authentication behind shared NATs while still rate-limiting unauthenticated credential guesses before `authenticate()`.
10. **Legacy query-module discovery resilience (`F-166`) and per-saga authority proofs.** Fresh query/reactive module compilation enforces strict MCP tool-name lints, whereas stored-module decode tolerates legacy persisted names and `discover_command_tools` skips invalid/colliding legacy query tools instead of failing discovery for all principals. `prove_application_successor` probes every bound saga name individually via a side-effect-free unknown-field `start_saga` call.

## Options considered

1. **Amend accepted ADR-0374 in place with all Wave B1–B3 and Pass-4 guarantee changes:** Rejected because ADR-0374 already records an earlier maintainer acceptance timestamp; separating post-pass-3 guarantee/surface decisions into `proposed` ADR-0375 keeps the audit trail explicit.
2. **Retain stat-only sealed-extent caching (`P-04`):** Rejected because in-place payload corruption preserving `(dev, ino, len, mtime, ctime)` would bypass frame verification during backup and reclamation.

## Consequences

- Every guarantee- and surface-tier behavioral change introduced across Waves B1–B3 and Pass 4 has an explicit, inspectable decision record pending maintainer acceptance.
- All proof checks listed below pass in automated workspace verification.

## Standing Design Tests

- **Interface safety:** Callers cannot disable TLS CA clamping, installer signature verification, voter exclusion fencing, storage-side `scanned_upper` verification, or SHA-256 sealed-extent validation.
- **Scale:** HNSW bounds stay fixed (`MAX_NEIGHBORS = 16`, `LARGE_SHARD_EF_CONSTRUCTION = 48`); storage-side `scanned_upper` check is O(1); adaptive startup uniqueness validation (`P-20`) stays within the 16 MiB digest cap; dynamic MCP tool resolution exits early once lexicographical order passes the requested name (`F-167`).

## Checks

- `crates/riffdb-config/src/x509.rs::reissue_leaf_clamps_not_after_to_ca_expiry_and_der_time_parser_never_panics`
- `crates/riffdb-columnar/src/hnsw.rs::large_shard_hnsw_achieves_recall_target_above_threshold`
- `crates/riffdb-projection/src/recovery.rs::p08_tests::mid_commit_running_state_cap_crossing_falls_back_cleanly_for_all_keys`
- `crates/riffdb-storage-redb/src/migration_delta_stage.rs::interrupted_follower_post_rename_cutover_finalizes_sidecars_and_ignores_discarded_stage`
- `crates/riffdb-storage-redb/src/journal.rs::sealed_extent_verified_sha_cache_invalidates_on_digest_change_and_bounds_capacity`
- `crates/riffdb-server/src/lifecycle_service.rs::retire_follower_requires_quorum_counts_only_live_non_degraded_followers`
- `crates/riffdb-server/src/projection_worker.rs::pruned_history_blocks_fresh_rebuild_unless_recoverable_candidate_exists`
- `crates/riffdb-server/src/daemon_demotion.rs::switchover_phase2_matches_formatted_voter_entries_and_rejects_mismatches`
- `crates/riffdb-cli/src/online_format_upgrade.rs::online_upgrade_lock_probe_detects_live_predecessor_owner_lock`
- `tests/command_semantics/command_concurrency.rs::cancelled_peer_in_grouped_batch_commits_survivor_without_stopping_coordinator`
- `tests/storage_recovery/storage_recovery_matrix.rs::fresh_consumer_empty_prefix_pull_advances_checkpoint_without_integrity_error`
- `tests/mcp/mcp_conformance.rs::hosted_http_preserves_live_session_behind_nat_when_neighbor_exhausts_auth_bucket`
