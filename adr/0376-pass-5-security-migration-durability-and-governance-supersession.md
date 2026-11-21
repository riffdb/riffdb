---
adr: "0376"
title: Pass 5 Security Migration Durability And Governance Supersession
status: accepted
tier: guarantee
date: 2026-11-20
accepted: 2026-11-21
acceptance: 'maintainer, in session, 2026-11-21: "Approved"'
requires: [ADR-0334, ADR-0337, ADR-0352, ADR-0353, ADR-0358, ADR-0370, ADR-0373, ADR-0374, ADR-0375]
amends: [ADR-0334, ADR-0337, ADR-0352, ADR-0353, ADR-0358, ADR-0370, ADR-0373, ADR-0374, ADR-0375]
supersedes: []
requirements: [CMP-001, DSL-001, MCP-001, MIG-015, REC-001, REP-003, SEC-001, TXN-001]
packages: [WP-949]
obligations:
  - id: f76-saga-resume-never-widens
    description: Resuming a saga by a different capability with the same principal_id and wider scope never widens retained_authority or touches another org.
    package: WP-949
    proof: run_multi_version_coexistence_in
  - id: mcp-preauth-bypass-bound-to-session
    description: Hosted MCP pre-auth rate-limit bypass requires constant-time keyed digest match against the session-creation credential, does not refresh activity, and terminates abused sessions.
    package: WP-949
    proof: hosted_http_binds_pre_auth_limiter_bypass_to_session_credential_and_terminates_on_abuse
  - id: f54-explicit-role-and-row-policy-syntax
    description: Undeclared role and row_policy changes fail migration compilation with source-span diagnostics; explicit acknowledge role and acknowledge row_policy declarations compile cleanly.
    package: WP-949
    proof: f54_undeclared_role_and_row_policy_changes_fail_with_span_and_explicit_acknowledgements_pass
  - id: f54-v27-durable-cutoff-load-validation
    description: Pre-V27 stored catalog migration edges remain loadable while post-cutoff V27+ edges with undeclared role or row_policy changes fail catalog load.
    package: WP-949
    proof: f54_role_and_row_policy_deploy_migration_and_cutoff_load_validation
  - id: p01-shared-conflict-lease-cancelled-peer-survivor
    description: Pre-filtering a cancelled peer from a shared_conflict_lease commutative group commits the single survivor cleanly without stopping the commit coordinator.
    package: WP-949
    proof: cancelled_peer_in_grouped_batch_commits_survivor_without_stopping_coordinator
  - id: f100-f171-workflow-decision-lease-gate
    description: Workflow decision lease validation round-trips compiler-accepted bundles cleanly across V25 and V27 while rejecting unleased mutations.
    package: WP-949
    proof: f100_f171_workflow_lease_decision_compiles_and_round_trips_while_unleased_is_rejected
  - id: f143-gate-a-zero-error-online-migration-catchup
    description: Online migration receipt serialization does not block concurrent GetContractMigrationOperation observers and preserves strict pre-snapshot and mid-migration catch-up deltas on primary and follower.
    package: WP-949
    proof: real_daemon_gate_a_online_migration_and_attached_follower_cut_over_under_continuous_group_writes_with_zero_errors
  - id: f166-per-principal-visibility-before-dedup
    description: Query module compilation rejects new colliding snake_case MCP tool names while discovery evaluates per-principal visibility before legacy snake_case deduplication with invariant catalog cardinality.
    package: WP-949
    proof: f166_prioritizing_visible_selects_authorized_colliding_query_before_snake_case_dedup
  - id: f68-release-source-upgrade-rollback
    description: scripts/release-source-upgrade rolls back candidate binaries on readiness failure, PID mismatch, and stop timeout without leaving stale PID files.
    package: WP-949
    proof: f68_release_source_upgrade_rolls_back_on_candidate_failure_and_stop_timeout
  - id: f123-adr0373-storage-recovery-proof-path
    description: Empty-prefix consumer checkpoint advancement is proven at tests/storage_recovery/storage_recovery_matrix.rs (correcting the non-existent path cited in ADR-0373).
    package: WP-949
    proof: fresh_consumer_empty_prefix_pull_advances_checkpoint_without_integrity_error
review_triggers:
  - Saga resume replaces retained_authority with a capability wider in tenant scope, partition scope, or row policy.
  - Hosted MCP pre-auth bypass grants access on a live session ID without constant-time credential digest match or refreshes activity on unauthenticated probes.
  - A migration edge at format version V27 or higher modifies a role or row_policy without explicit acknowledge role or acknowledge row_policy declaration.
  - An accepted ADR file is edited in place instead of superseded by a new proposed ADR, or a builder writes an acceptance stamp.
---
# ADR-0376: Pass 5 Security Migration Durability And Governance Supersession

## Context

The fifth verification pass identified four maintainer-directed guarantee and governance decisions plus ten medium defects and several lower hardening items: (1) saga resume could widen retained authority when sharing a `principal_id` with a broader capability; (2) hosted MCP HTTP's pre-authentication rate-limit bypass checked only live session ID existence before `authenticate()`; (3) migration-authorized edges permitted undeclared role and row-policy changes with no durable cutoff; and (4) previously accepted `ADR-0374` had been edited in place rather than superseded, while `ADR-0375` carried empty `obligations: []`, omitted several behavioral changes, and retained contradictory prose. This proposed record restores `ADR-0374` to its exact `e41d602cd` text, supersedes the five changed `ADR-0374` decisions cleanly, records every Pass-4/Pass-5 behavioral change omitted from `ADR-0375`, and binds every obligation to real public-boundary proofs for explicit maintainer acceptance.

## Decision

1. **Saga resume never widens retained authority (`F-76`, amending ADR-0334 and ADR-0374 Decision 7).** `resume_saga_impl` may replace a saga's `retained_authority` only when the caller presents the exact same `capability_id` or a live `CapabilityGrantV1` proven no wider than the retained grant in tenant scope, partition scope, and row policy (`capability_grant_no_wider_than`). Matching `principal_id` alone never authorizes widening. Cancelling a `BlockedAuthority` saga clears any uncommitted `Forward` pending invocation so compensation/clean abort completes cleanly.
2. **Hosted MCP pre-auth bypass bound to session credential (`ADR-0374` Decision 3 supersession).** Each hosted MCP session stores an OS-random 32-byte key (`riffdb_auth::SystemEntropy`) and keyed BLAKE3 digest (`KeyedHashDomain::McpSessionBinding`) of the session-creation bearer token. When the per-IP pre-auth bucket is exhausted, pre-auth bypass is granted only if the presented bearer token matches that digest in constant time without refreshing session activity. Failed authentication probes carrying a live `Mcp-Session-Id` increment a per-session failure counter and terminate/close the session at threshold `5`.
3. **Explicit `.riffm` role and row-policy acknowledgements with `V27` durable cutoff (`F-54`, amending ADR-0375 Decision 3).** `.riffm` grammar adds `acknowledge role <Name>` and `acknowledge row_policy <Name>`, encoded in `MigrationStepKindV1` as tags `0x10` and `0x11`. Modifying or removing any role or row policy without an explicit acknowledgement fails compilation and deployment with a source-span diagnostic (`MissingMigrationProof`, `UnnecessaryMigrationProof`, `DuplicateMigrationProof`). Successor bundles bump to `BUNDLE_FORMAT_VERSION_V27` / `GRAMMAR_VERSION_V27` / `EXECUTABLE_IR_VERSION_V27`; `ActiveCatalogSnapshot` preserves lenient loadability only for pre-cutoff (`< V27`) stored edges and strictly re-validates `V27+` edges on load.
4. **Supersession of changed `ADR-0374` decisions and governance standing rule.** `ADR-0374` is restored verbatim to `e41d602cd`. Accepted ADR text is never edited in place; changes go into a new superseding `proposed` ADR, and builders never write `accepted:`/`acceptance:` stamps. This record formally supersedes:
   - `ADR-0374` Decision 1 path corrections (`crates/riffdb-storage-redb/src/historical-evidence-sequence-v1.fixture`, `fixtures/compatibility/native-publication-intent-v1/manifest.json`);
   - `ADR-0374` Decision 5 (`D-09`): `create_capability` counts live (`follower_count - degraded_followers`) followers and fails closed on progress-read errors; `retire_follower` assesses per-target `DualFrontier` catch-up health and remaining caught-up voter count in a single composite read so healthy targets always enforce primary lease and quorum while dead/lagging targets break quorum deadlocks immediately before budget exhaustion;
   - `ADR-0374` Decision 6: switchover post-handoff attribution proof enforces unchanged application frontier and closed allowlist `{ReplicationSourceHold, PrimaryFence, JournaledServiceAudit, CleanClose, DirtyActivation}` plus audit/control-only `DirectApplicationOrServiceAuditGroup`;
   - `ADR-0374` Decision 9: pre-auth loopback exemption from per-peer cap (still bounded by global pool) with configurable `max_pre_auth_connections_per_peer` and documented local reverse-proxy guidance (`docs/configuration.md`, `docs/operations/REMOTE-INGRESS.md`);
   - `ADR-0374` Decision 10: backlog items originally deferred at pass-3 closure are now governed by `ADR-0375` and this record;
   - `ADR-0373` check path correction: `fresh_consumer_empty_prefix_pull_advances_checkpoint_without_integrity_error` lives at `tests/storage_recovery/storage_recovery_matrix.rs`.
5. **Online migration lock model (`F-143`), election cutover gating (`F-48`), and quorum/voter hardening (`F-08`).** `SharedMaintenanceStorage` separates offline exclusive custody (`RwLock`) from online migration receipt read-compare-write-rename serialization (`online_receipt_lock: Mutex<()>`, always acquired before `.read()`), so worker progress and Pause/Resume/Abort/Start serialize without blocking concurrent `GetContractMigrationOperation` readers; 10 s online worker stop timeouts fail closed with `Unavailable`. Followers suppress auto-failover elections while local `pending_cutover` backfill runs and refresh primary activity when cutover finishes. Quorum wait skips frontier-neutral hold-tail receipts; promotion voter RPCs use `endpoint.identity()` as TLS fallback (matching demotion) and fan out concurrently via `JoinSet` with bounded timeouts.
6. **Projection recovery (`F-12`, `P-08`), cursor eviction (`P-12`), IR gating (`F-100`/`F-171`), and follower/CLI/TLS hardening.** `HistoryPruned` maps to `MissingCommit`; projection workers skip suspended `published` validation/application during `Rebuilding` so checkpointed candidates recover cleanly to `Ready` and uncheckpointed candidates reach `Invalid` without livelock. Running-summary replay preserves `ProjectionRowPrior::Present` across mid-commit cap crossings on any key order (`P-08`). Cursor registries enforce per-principal and global byte budgets with caller-first eviction and global FIFO fallback when a caller holds zero cursors (`P-12`). Workflow decision strict lease validation is version-gated on `EXECUTABLE_IR_VERSION_V27` (`F-100`/`F-171`). Follower columnar rebind skips `UnknownEntity`/`UnknownField` only when ancestor catalog lineage proves the projection previously resolved (`F-197`). Follower cutover discards stale target `.derived` sidecars when the promoted stage has none (`F-130`/`F-131`). Auto-issue TLS renewal fails closed on invalid/expired/missing existing CA files without overwriting `ca.pem`, reloads before renewing with failure backoff, guards `in_flight` via RAII, and runs a 60 s idle renewal timer (`F-189`). Online format upgrade runs its fail-closed database/maintenance/retained lock probe unconditionally after stopping predecessor PID/unit and fails closed on corrupt `swap.journal` (`F-09`/`F-49`). `discover_command_tools` evaluates per-principal visibility before legacy `snake_case` deduplication while preserving invariant catalog cardinality, records skipped legacy tools via `ServiceTelemetryEvent::InternalIntegrity`, and fails closed on descriptor errors (`F-166`). `scripts/release-source-upgrade` rolls back on PID mismatch, candidate failure, and stop timeout with SIGKILL escalation (`F-68`); `release/distribution/install-riffdb` uses one unified cleanup trap; HNSW `ann_cache` reserves a monotonic `384 B/node` sized for degree 16 (`P-13`).

## Options considered

1. **Edit `ADR-0374` or `ADR-0375` in place to fold Pass-5 changes:** Rejected under the standing governance rule that accepted ADR text is immutable; all supersessions and additions belong in a new `proposed` record awaiting maintainer sign-off.
2. **Use `RwLock::write()` on `SharedMaintenanceStorage` for online migration receipt progress updates:** Rejected after real-daemon Gate-A testing proved write locks on the outer slot caused concurrent `GetContractMigrationOperation` `try_read()` observers to fail with `StorageUnavailable`; a dedicated `online_receipt_lock` serializes receipt mutations while keeping observers lock-free.

## Consequences

- `ADR-0374` matches its exact accepted `e41d602cd` text with zero silent edits.
- Every guarantee- and surface-tier decision from Pass 5 is documented in one `proposed` ADR with ten populated obligations resolving to public-boundary tests.
- Maintainer review and acceptance of `ADR-0376` completes Pass-5 governance cleanly.

## Standing Design Tests

- **Interface safety:** No public surface permits silent saga authority widening (`F-76`), unauthenticated MCP rate-limit bypass, undeclared role/row-policy mutation (`F-54`), silent CA replacement (`F-189`), unleased healthy follower retirement (`D-09`), or silent startup typo swallowing (`F-197`).
- **Scale:** Session-binding lookup is O(1) constant-time keyed BLAKE3 without mutating session LRU/activity; HNSW reservations scale monotonically at `384 B/node`; voter RPCs fan out concurrently with 5 s bounded timeouts; online migration receipt locks never span blocking file copies or `.await`.

## Checks

- `tests/service/multi_version_coexistence.rs::run_multi_version_coexistence_in`
- `tests/mcp/mcp_conformance.rs::hosted_http_binds_pre_auth_limiter_bypass_to_session_credential_and_terminates_on_abuse`
- `crates/riffdb-contract-compiler/tests/migration.rs::f54_undeclared_role_and_row_policy_changes_fail_with_span_and_explicit_acknowledgements_pass`
- `crates/riffdb-catalog/tests/catalog_semantics.rs::f54_role_and_row_policy_deploy_migration_and_cutoff_load_validation`
- `tests/command_semantics/command_concurrency.rs::cancelled_peer_in_grouped_batch_commits_survivor_without_stopping_coordinator`
- `crates/riffdb-contract-compiler/tests/command_decisions.rs::f100_f171_workflow_lease_decision_compiles_and_round_trips_while_unleased_is_rejected`
- `tests/storage_recovery/online_migration_cutover_matrix.rs::real_daemon_gate_a_online_migration_and_attached_follower_cut_over_under_continuous_group_writes_with_zero_errors`
- `crates/riffdb-query-module/tests/module_codec.rs::f166_prioritizing_visible_selects_authorized_colliding_query_before_snake_case_dedup`
- `crates/riffdb-cli/tests/online_format_upgrade.rs::f68_release_source_upgrade_rolls_back_on_candidate_failure_and_stop_timeout`
- `tests/storage_recovery/storage_recovery_matrix.rs::fresh_consumer_empty_prefix_pull_advances_checkpoint_without_integrity_error`
