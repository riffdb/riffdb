---
adr: "0377"
title: Pass 6 Policy Acknowledgement Cutoff Saga Authority And Retirement Gating
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840'
requires: [ADR-0376]
amends: [ADR-0376]
supersedes: []
requirements: [MIG-015, SEC-001, MCP-001, REP-003, TXN-001, CMP-001, DSL-001, REC-001]
packages: [WP-950]
obligations:
  - id: v27-written-only-for-policy-change
    description: Bundle format V27 is written only for a successor that adds, removes, or changes a role or row policy; every other bundle keeps its prior least-sufficient version.
    package: WP-950
    proof: v27_is_written_only_for_a_successor_that_changes_a_role_or_row_policy
  - id: v27-least-sufficient-policy-cutoff
    description: A successor below V27 that carries a role or row-policy change is refused at deploy.
    package: WP-950
    proof: a_successor_below_v27_that_changes_a_role_or_row_policy_is_refused_at_deploy
  - id: policy-additions-require-acknowledgement
    description: A role or row policy added on an existing entity requires an explicit acknowledge declaration in the migration.
    package: WP-950
    proof: an_added_role_or_row_policy_on_an_existing_entity_requires_acknowledgement
  - id: v27-migrated-edge-load-recheck
    description: A V27 migrated edge fails catalog load when its retained migration does not acknowledge the role or row-policy change.
    package: WP-950
    proof: a_v27_migrated_edge_fails_load_when_its_migration_does_not_acknowledge_the_change
  - id: pre-v27-migrated-edge-stays-loadable
    description: A migrated edge stored below V27 loads without acknowledgement evidence.
    package: WP-950
    proof: a_migrated_edge_stored_below_v27_loads_without_acknowledgement_evidence
  - id: decision-arm-foreign-write-refused
    description: The compiler refuses a genesis decision arm that writes a lease-protected binding it does not own, with a source-span diagnostic at the write.
    package: WP-950
    proof: genesis_arm_writing_another_decisions_lease_protected_binding_is_refused_at_the_write
  - id: successor-decision-arm-foreign-write-refused
    description: The compiler refuses the same write in a successor contract, with a source-span diagnostic at the write.
    package: WP-950
    proof: successor_arm_writing_another_decisions_lease_protected_binding_is_refused_at_the_write
  - id: stored-bundles-keep-bytes
    description: Every frozen pre-V27 bundle decodes to its exact bytes, hash, and version.
    package: WP-950
    proof: every_frozen_pre_v27_bundle_decodes_to_its_exact_bytes_hash_and_version
  - id: mcp-session-failure-count-reset
    description: The hosted MCP per-session failure count resets on authenticated activity bound to the session's capability.
    package: WP-950
    proof: hosted_http_session_failure_count_resets_on_authenticated_activity
  - id: mcp-session-internal-error-not-charged
    description: An internal authenticator error is not charged against the hosted MCP session and does not terminate it.
    package: WP-950
    proof: hosted_http_internal_authenticator_error_does_not_terminate_session
  - id: mcp-session-charged-for-revoked-capability
    description: A rejected credential whose capability is revoked is charged against the hosted MCP session.
    package: WP-950
    proof: hosted_mcp_session_is_charged_for_a_revoked_capability
  - id: discovery-skips-undescribable-legacy-tools
    description: Discovery skips undescribable tools in stored legacy modules for every principal alike and resolves colliding names per principal.
    package: WP-950
    proof: f166_discovery_skips_undescribable_legacy_tools_and_resolves_collisions_per_principal
  - id: discovery-legacy-skip-same-for-every-principal
    description: A second principal sees the same legacy tool skip as the first and its own collision winner.
    package: WP-950
    proof: f166_a_second_principal_sees_the_same_legacy_skip_and_its_own_collision_winner
  - id: voter-scoped-degraded-count
    description: Voter-filtered replication progress counts degraded followers over the voter population.
    package: WP-950
    proof: voter_filtered_progress_counts_degraded_followers_over_the_voter_population
  - id: voter-scoped-operational-health
    description: With voters configured, the primary's replication health component counts registered followers, acknowledgement, lag, and budget or expiry degradation over the voters only, while Statistics report every registration.
    package: WP-950
    proof: operational_health_counts_degraded_registrations_over_the_configured_voters
  - id: migration-late-pause-and-abort
    description: A Pause that outlives the worker stop wait still pauses and Resume completes.
    package: WP-950
    proof: pause_that_outlives_the_worker_stop_wait_still_pauses_and_resume_completes
  - id: migration-late-abort-keeps-claim
    description: An Abort that outlives the worker stop wait keeps the claim until the receipt is terminal.
    package: WP-950
    proof: abort_that_outlives_the_worker_stop_wait_keeps_the_claim_until_the_receipt_is_terminal
  - id: tls-leaf-without-ca-fails-start-up
    description: Auto-issue start-up with a leaf but no CA fails closed with the daemon's RDB-LOG-0004 tls_auto_issue_ca_missing refusal and without minting a CA, and deleting leaf and CA together re-issues.
    package: WP-950
    proof: direct_tls_real_process_acceptance
  - id: upgrade-swap-lock-and-identity
    description: The online format upgrade refuses to swap while the database lock is held, even when the named predecessor pid is dead.
    package: WP-950
    proof: f09_f49_fresh_online_swap_refuses_dead_predecessor_pid_while_database_lock_is_held
  - id: upgrade-predecessor-identity
    description: The online format upgrade refuses to signal a live predecessor pid that is not riffdbd, with predecessor_identity_unverified.
    package: WP-950
    proof: f09_f49_promoted_stopped_resume_verifies_pid_identity_and_probes_database_lock
  - id: upgrade-predecessor-backup-root
    description: The online format upgrade refuses a predecessor that runs with another backup root before stopping it.
    package: WP-950
    proof: f09_f49_systemd_unit_with_another_backup_root_is_refused_before_it_is_stopped
  - id: upgrade-backup-root-invalid
    description: The online format upgrade refuses a relative backup root with backup_root_invalid.
    package: WP-950
    proof: f09_f49_relative_backup_root_is_refused_with_backup_root_invalid
  - id: upgrade-lock-probe-failed
    description: The online format upgrade refuses the swap with predecessor_lock_probe_failed when the owner lock cannot be verified.
    package: WP-950
    proof: f09_f49_unverifiable_owner_lock_refuses_the_swap_with_predecessor_lock_probe_failed
  - id: upgrade-corrupt-journal-scoped
    description: corrupt_swap_journal is scoped to its target database and reports journal_path.
    package: WP-950
    proof: f09_f49_corrupt_swap_journal_is_scoped_to_its_database_and_reports_journal_path
  - id: installer-stops-on-signal
    description: install-riffdb cleans up and exits non-zero on INT or TERM.
    package: WP-950
    proof: sigterm_during_install_cleans_up_and_exits_non_zero
review_triggers:
  - Bundle format V27 is written for a successor with no role or row-policy change, or gains any meaning beyond the acknowledgement cutoff.
  - Saga resume replaces retained authority on a running saga, or with a grant that is not a grant_subset of the retained one.
  - Saga cancel drops a pending forward step by any path other than the atomic drop and saga step fence of ADR-0378.
  - Follower retirement proceeds without a valid primary lease.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0377: Pass 6 Policy Acknowledgement Cutoff Saga Authority And Retirement Gating

## Context

The sixth verification pass found that several ADR-0376 decisions were implemented in ways that conflicted with `SPEC.md` or with each other: bundle format V27 doubled as a lease-validation gate and was not a real cutoff, follower retirement skipped the primary lease under ordinary write load, and saga cancel could drop a step that had committed. The maintainer chose directions in session on 2026-11-21; items the builders chose themselves are marked **builder choice** and need maintainer confirmation.

This record amends ADR-0376 without editing it. It replaces ADR-0376 decision 1 (resume rule and cancel on `BlockedAuthority`), the per-session failure-count text of decision 2, decision 3 (V27 wording, additions), the D-09 text in decision 4, the F-143, F-48 text in decision 5, and the `F-100`/`F-171`, `F-12`, `F-130`/`F-131`, `F-189`, `F-09`/`F-49`, `F-166`, `F-68`, and `P-13` text in decision 6. The implementation is on `main` ahead of acceptance, and this text describes it as built. The cancel half of the original decision 6 was since replaced by ADR-0378, which is also built.

## Decision

1. **V27 is least-sufficient.** `ContractBundle` construction (`new_with_workflows_and_row_policies`) writes `BUNDLE_FORMAT_VERSION_V27` only for a successor whose compatibility report has a `role:` or `row_policy:` entry. All other bundles keep their prior least-sufficient version, bytes, and hash (`FTS-004`, ADR-0256, ADR-0264). V27 carries no lease meaning: the workflow lease rule is identical at every IR version.
2. **Compiler owns the decision-arm write rule.** A decision arm writing through a non-read binding other than one it owns or its decision consumes is `RDB-C013` at the write with cause `WriteOutsideOwningDecisionArm`; a top-level write beside decisions was already `RDB-C013`. `CommandPlan` construction refuses both shapes at V25, V26, and V27.
3. **Every role and row-policy change is acknowledged.** Added, removed, and modified roles, and row policies added, removed, or modified on an existing entity, each require `acknowledge role <Name>` or `acknowledge row_policy <Name>`. A row policy added together with its new entity needs none. Direct deploy refuses such a successor; migration admission requires the candidate's policy findings to equal the recomputed ones and the candidate to be V27.
4. **Load re-check.** For a V27 migrated edge, `load_active` requires the stored policy findings to equal the recomputed ones and the retained migration to acknowledge each; an absent migration bundle fails closed. Edges below V27 stay lenient.
5. **Saga resume.** On a parked saga (`BlockedAuthority` or `BlockedRetryable`) the same capability refreshes the retained authority from the caller's live principal. A different capability must be a `riffdb_policy::grant_subset` of the retained grant with the retained actor kind and an audience set containing the retained audience, and replaces the retained authority (keeping the retained actor kind and audience) only while the saga is `BlockedAuthority`; otherwise authority is unchanged. Resume of a running saga is authorised and changes nothing. A wider capability is denied in every state. Owner isolation runs per compare-and-swap attempt. Expiry is not compared (**builder choice**).
6. **Saga cancel.** Cancel of a `BlockedAuthority` saga with a pending `Forward` invocation is replaced by ADR-0378 decisions 5–6. Recovery reports retryable, not `BlockedAuthority`, when its own outcome lookup was not admitted.
7. **Hosted MCP sessions.** The per-session failure count resets on authenticated activity bound to the session's capability. Only credential rejections are charged: an authenticator `Unauthenticated` or `CapabilityRevoked`, or, while the peer IP is exhausted, a credential not matching the session's binding digest. A session without a binding digest is never charged and never granted the bypass. The threshold stays five; a session id plus five wrong credentials terminates that session.
8. **Discovery (`F-166`).** In a stored module with legacy tool-name violations, a query whose derived tool name is invalid or reserved is skipped for every principal alike; colliding names resolve per principal to the first authorized candidate; a validly named tool that cannot be described fails closed, as does any other module. The skip is reported through `LegacyQueryToolsSkipped`, deduplicated over the last 8 module identities per service instance.
9. **Follower retirement (`D-09`).** `retire_follower` always enforces the primary lease when a lease tracker exists. The quorum wait is skipped only when the target voter has had no authenticated acknowledgement for `DEAD_VOTER_LEASE_MULTIPLE` (3) lease periods and fewer than `required_followers` other registered voters not presumed dead remain (quorum acknowledgement mode only). Without `auto_failover` or configured voters there is no tracker, and under quorum acknowledgement the retire always waits. When voters are configured, the quorum acknowledgement waits, the retirement gate, and the primary's `replication` health component (its `registered_followers`, acknowledgement, lag, and budget or expiry degradation) count only the voters' registrations; health reads them through the storage-api snapshot method `replication_source_progress_for_voters_v3`. Without voters every registration counts. Statistics always report every retained registration. Proposed ADR-0387 would replace static `voters` with membership.
10. **Online migration control (`F-143`).** `reconcile_after_reopen` takes the receipt lock. A Pause or Abort whose worker-stop wait times out returns unavailable and is honoured later by the worker under the lock. Stop requests only rise (Abort outranks Pause) and are never withdrawn. Resume returns unavailable while a stop is pending. The claim is released only for a terminal receipt.
11. **Election during cutover backfill (`F-48`).** While a pending-cutover backfill runs, the follower keeps renewing its acknowledgement; a renewal the current primary answers moves the election-timer baseline as a received frame does. Auto-failover elects once the normal effective election timeout (election timeout + rank offset) has passed since the last frame or answered renewal, then at most once per effective election timeout, and is held back while voter exclusion would block the vote. No lease, vote or promised-epoch state is credited.
12. **TLS auto-issue (`F-189`).** A leaf present with either CA file missing fails start-up (reported as `RDB-LOG-0004`) and runtime renewal with `tls_auto_issue_ca_missing`; nothing is minted. There is no CA rotation: the operator deletes leaf and CA together and clients re-pin. Renewal failure emits `RDB-LOG-0104` once per failure streak. One renewal owner exists per canonical leaf path, staging files are unique per write and removed on failure, and every TLS listener renews proactively.
13. **Online format upgrade (`F-09`/`F-49`, `F-68`).** The exclusive lock on the maintenance `owner.lock` is held from the probe through the last rename on every swap path, and the probe fails closed when it checked nothing outside the mid-swap journal phases. On Linux the predecessor (by pid or systemd main pid) must be `riffdbd` with the same config and backup root, else `predecessor_identity_unverified` or `predecessor_backup_root_mismatch`; an unobservable environment fails closed. New codes also include `predecessor_lock_probe_failed` and `backup_root_invalid`; `corrupt_swap_journal` is scoped to the target database and carries `journal_path`. `scripts/release-source-upgrade` leaves at most one predecessor running after rollback, never sends it SIGKILL, validates `RIFFDB_UPGRADE_STOP_TIMEOUT_SECS` and `RIFFDB_UPGRADE_READY_TIMEOUT_SECS`, and `install-riffdb` exits 130 or 143 on INT or TERM.
14. **Storage and projection.** Follower cutover writes a versioned `<stage>.cutover-intent` sentinel before the base rename; an unknown version refuses the open, garbage is treated as absent. A healthy published generation whose validation replay is pruned (`ProjectionRecoveryErrorKind::HistoryPruned`) and whose next commit is still retained re-reads the checkpoint once, then keeps applying forward and retries validation each pass instead of becoming `Invalid`; otherwise it records `MissingCommit`. The ANN cache reservation is derived from the graph's real allocation bound.

## Options considered

1. **Write every new bundle as V27:** rejected; it contradicts the least-sufficient writer requirements and changes the hash of unchanged contracts.
2. **Cancel drops the step once its deadline passes:** rejected; no deadline is persisted and a command can commit after its deadline check.
3. **Fence the idempotency key on cancel:** taken up by ADR-0378 without a durable or wire change.

## Consequences

- A successor that changes a role or row policy must be deployed only after every node runs the new binary; a new follower refuses a pre-V27 successor carrying such a change.
- Under this record alone an authority-blocked saga whose capability is gone could not terminate and blocked `retire-before`; this is addressed by ADR-0378 (WP-951).
- Without `auto_failover`, retiring a follower under quorum acknowledgement commits the retirement locally once, and each call, an exact retry included, returns outcome-unknown after the quorum timeout until quorum returns.
- A follower promoted during a pending-cutover backfill becomes primary on the previous contract. A lossless switchover is refused; an accepted-loss promotion discards the stage, reports the abandoned migration once, replaces its replicated `Prepare` with an `Abort`, and the operation can be requested again.
- Known gap: off Linux the upgrade tool verifies the predecessor by command line only and accepts an unobservable `RIFFDB_BACKUP_ROOT`.
- The second-principal `F-166` proof runs on the service harness, not a real daemon, because a real-daemon test would need a pre-lint stored-module fixture.
- **Public-boundary proofs** for decisions first covered only in-crate: saga resume and cancel (5, 6) in `tests/service/saga_authority_boundary.rs`; the retirement gate and voter-scoped health (9) in `tests/replication_follower/retire_gate.rs`; the election (11) in `tests/storage_recovery/online_migration_cutover_promotion.rs`; projection deferral (14) in `tests/projection_validation_retention.rs`; the cutover sentinel crash table (14) in `tests/storage_recovery/follower_cutover_crash.rs`; the ANN bound (14) in `crates/riffdb-columnar/tests/ann_reservation.rs`; and the forward completion of an in-flight saga across a Gate A cutover in `tests/service/multi_version_coexistence.rs`.

## Standing design tests

- **Interface safety:** no public surface can widen saga authority, change a role or row policy without naming it, retire a follower without a valid lease, or replace a CA silently.
- **Scale:** policy diffs, acknowledgement checks, the dead-voter rule, and the discovery report set are bounded; no check scans history.

## Checks

- `crates/riffdb-catalog/tests/policy_acknowledgement_cutoff.rs`, `workflow_lease_decode.rs`; `crates/riffdb-contract-ir/tests/stored_bundle_compatibility.rs`
- `crates/riffdb-contract-compiler/tests/migration.rs`, `command_decisions.rs`, `workflow_lease_decision_writes.rs`
- `tests/mcp/mcp_conformance.rs` (built only with the `stdio`/`streamable-http` features, as under `--all-features`), `tests/public_guarantees/hosted_mcp_session_failures.rs`, `tests/service/service_end_to_end.rs`, `tests/remote_ingress.rs`
- `tests/replication_registration_maintenance.rs`, `tests/storage_recovery/online_migration_cutover_matrix.rs`
- The public-boundary proofs listed under Consequences
- `crates/riffdb-cli/tests/online_format_upgrade.rs`, `install_riffdb_signal.rs`
- `./scripts/check-version-topology`, `./scripts/check-adr-obligations`
