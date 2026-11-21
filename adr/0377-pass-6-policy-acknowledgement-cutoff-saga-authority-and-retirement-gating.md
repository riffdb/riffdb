---
adr: "0377"
title: Pass 6 Policy Acknowledgement Cutoff Saga Authority And Retirement Gating
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0376]
amends: [ADR-0376]
supersedes: []
requirements: [MIG-015, SEC-001, MCP-001, REP-003, TXN-001, CMP-001, DSL-001, REC-001]
packages: [WP-950]
obligations:
  - id: v27-least-sufficient-policy-cutoff
    description: Bundle format V27 is written only for a successor that adds, removes, or changes a role or row policy, and a successor below V27 carrying such a change is refused at deploy.
    package: WP-950
    proof: a_successor_below_v27_that_changes_a_role_or_row_policy_is_refused_at_deploy
  - id: policy-additions-require-acknowledgement
    description: A role or row policy added on an existing entity requires an explicit acknowledge declaration in the migration.
    package: WP-950
    proof: an_added_role_or_row_policy_on_an_existing_entity_requires_acknowledgement
  - id: v27-migrated-edge-load-recheck
    description: A V27 migrated edge fails catalog load when its retained migration does not acknowledge the role or row-policy change, while edges below V27 stay loadable.
    package: WP-950
    proof: a_v27_migrated_edge_fails_load_when_its_migration_does_not_acknowledge_the_change
  - id: decision-arm-foreign-write-refused
    description: The compiler refuses a decision arm that writes a lease-protected binding it does not own, with a source-span diagnostic at the write, for genesis and successor contracts.
    package: WP-950
    proof: genesis_arm_writing_another_decisions_lease_protected_binding_is_refused_at_the_write
  - id: stored-bundles-keep-bytes
    description: Every frozen pre-V27 bundle decodes to its exact bytes, hash, and version.
    package: WP-950
    proof: every_frozen_pre_v27_bundle_decodes_to_its_exact_bytes_hash_and_version
  - id: mcp-session-failure-count-reset
    description: The hosted MCP per-session failure count resets on authenticated activity and only credential rejections are charged.
    package: WP-950
    proof: hosted_http_session_failure_count_resets_on_authenticated_activity
  - id: discovery-skips-undescribable-legacy-tools
    description: Discovery skips undescribable tools in stored legacy modules for every principal alike and resolves colliding names per principal.
    package: WP-950
    proof: f166_discovery_skips_undescribable_legacy_tools_and_resolves_collisions_per_principal
  - id: voter-scoped-degraded-count
    description: Voter-filtered replication progress counts degraded followers over the voter population.
    package: WP-950
    proof: voter_filtered_progress_counts_degraded_followers_over_the_voter_population
  - id: migration-late-pause-and-abort
    description: A Pause that outlives the worker stop wait still pauses and Resume completes; an Abort that outlives it keeps the claim until the receipt is terminal.
    package: WP-950
    proof: pause_that_outlives_the_worker_stop_wait_still_pauses_and_resume_completes
  - id: tls-leaf-without-ca-fails-start-up
    description: Auto-issue start-up with a leaf but no CA fails closed without minting a CA, and deleting leaf and CA together re-issues.
    package: WP-950
    proof: direct_tls_real_process_acceptance
  - id: upgrade-swap-lock-and-identity
    description: The online format upgrade refuses to swap while the database lock is held and verifies the predecessor identity and backup root before signalling.
    package: WP-950
    proof: f09_f49_fresh_online_swap_refuses_dead_predecessor_pid_while_database_lock_is_held
  - id: installer-stops-on-signal
    description: install-riffdb cleans up and exits non-zero on INT or TERM.
    package: WP-950
    proof: sigterm_during_install_cleans_up_and_exits_non_zero
review_triggers:
  - Bundle format V27 is written for a successor with no role or row-policy change, or gains any meaning beyond the acknowledgement cutoff.
  - Saga resume replaces retained authority on a running saga, or with a grant that is not a grant_subset of the retained one.
  - Saga cancel drops a pending forward step without a durable fence on its idempotency identity.
  - Follower retirement proceeds without a valid primary lease.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0377: Pass 6 Policy Acknowledgement Cutoff Saga Authority And Retirement Gating

## Context

The sixth verification pass found that several ADR-0376 decisions were implemented in ways that conflicted with `SPEC.md` or with each other: bundle format V27 doubled as a lease-validation gate and was not a real cutoff, follower retirement skipped the primary lease under ordinary write load, and saga cancel could drop a step that had committed. The maintainer chose directions in session on 2026-11-21; items the builders chose themselves are marked **builder choice** and need maintainer confirmation.

This record amends ADR-0376 without editing it. It replaces ADR-0376 decision 1 (resume rule and cancel on `BlockedAuthority`), decision 3 (V27 wording, additions), the D-09 text in decision 4, the F-143, F-48 text in decision 5, and the `F-100`/`F-171`, `F-12`, `F-130`/`F-131`, `F-189`, `F-09`/`F-49`, `F-166`, `F-68`, and `P-13` text in decision 6. The implementation is already on the working branch ahead of acceptance.

## Decision

1. **V27 is least-sufficient.** `ContractBundle::new` writes `BUNDLE_FORMAT_VERSION_V27` only for a successor whose compatibility report has a `role:` or `row_policy:` entry. All other bundles keep their prior least-sufficient version, bytes, and hash (`FTS-004`, ADR-0256, ADR-0264). V27 carries no lease meaning: the workflow lease rule is identical at every IR version.
2. **Compiler owns the decision-arm write rule.** A decision arm writing through a binding it does not own is `RDB-C013` at the write with cause `WriteOutsideOwningDecisionArm`; a top-level write beside decisions was already `RDB-C013`. `CommandPlan` construction refuses both shapes at V25, V26, and V27.
3. **Every role and row-policy change is acknowledged.** Added, removed, and modified roles, and row policies added, removed, or modified on an existing entity, each require `acknowledge role <Name>` or `acknowledge row_policy <Name>`. A row policy added together with its new entity needs none. Direct deploy refuses such a successor; migration admission requires the candidate's policy findings to equal the recomputed ones and the candidate to be V27.
4. **Load re-check.** For a V27 migrated edge, `load_active` requires the stored policy findings to equal the recomputed ones and the retained migration to acknowledge each; an absent migration bundle fails closed. Edges below V27 stay lenient.
5. **Saga resume.** Retained authority is replaced only by the same capability, or by a different capability that is a `riffdb_policy::grant_subset` of the retained grant while the saga is parked (`BlockedAuthority` or `BlockedRetryable`). Resume of a running saga is authorised and changes nothing. A wider capability is denied in every state. Actor kind and audience are kept from the retained authority. Owner isolation runs per compare-and-swap attempt. Expiry is not compared (**builder choice**).
6. **Saga cancel.** Cancel looks up the pending forward step's outcome under its persisted idempotency identity. A stored outcome moves the saga to `Compensating`. An absent outcome keeps the invocation, records `cancel_requested`, and leaves the saga `BlockedAuthority`: no request deadline is persisted on the invocation and the coordinator checks deadlines only before the storage transaction, so absence is not final. An unreadable lookup returns a retryable error. Recovery reports retryable, not `BlockedAuthority`, when its own lookup was not admitted.
7. **Hosted MCP sessions.** The per-session failure count resets on authenticated activity bound to the session's capability. Only `Unauthenticated` and `CapabilityRevoked` are charged. A session without a binding digest is never charged and never granted the bypass. The threshold stays five; a session id plus five wrong credentials terminates that session.
8. **Discovery (`F-166`).** In a stored module with legacy tool-name violations, a tool that cannot be named or described is skipped for every principal alike and reported once per module per service instance. Any other module fails closed.
9. **Follower retirement (`D-09`).** `retire_follower` always enforces the primary lease when a lease tracker exists. The quorum wait is skipped only when the target voter has had no authenticated acknowledgement for `DEAD_VOTER_LEASE_MULTIPLE` (3) lease periods and fewer than `required_followers` other live voters remain. Without `auto_failover` there is no tracker and the retire always waits. Degraded counts are voter-scoped when voters are configured.
10. **Online migration control (`F-143`).** `reconcile_after_reopen` takes the receipt lock. A Pause or Abort whose worker-stop wait times out returns unavailable and is honoured later by the worker under the lock. Stop requests only rise (Abort outranks Pause) and are never withdrawn. Resume returns unavailable while a stop is pending. The claim is released only for a terminal receipt.
11. **Election suppression (`F-48`).** While a pending-cutover backfill runs, auto-failover is suppressed for at most 4 x (election timeout + rank offset) since the last real frame (**builder choice**), then submitted at most once per effective election timeout. No lease or vote state is credited.
12. **TLS auto-issue (`F-189`).** A leaf present with either CA file missing fails start-up and runtime renewal with `tls_auto_issue_ca_missing`; nothing is minted. There is no CA rotation: the operator deletes leaf and CA together and clients re-pin. Renewal failure emits `RDB-LOG-0104` once per failure streak. One renewal owner exists per canonical leaf path, staging files are unique per write and removed on failure, and every TLS listener renews proactively.
13. **Online format upgrade (`F-09`/`F-49`, `F-68`).** The exclusive lock on the maintenance `owner.lock` is held from the probe through the last rename on every swap path, and the probe fails closed when it checked nothing outside the mid-swap journal phases. On Linux the predecessor (by pid or systemd main pid) must be `riffdbd` with the same config and backup root, else `predecessor_identity_unverified` or `predecessor_backup_root_mismatch`; an unobservable environment fails closed. New codes also include `predecessor_lock_probe_failed` and `backup_root_invalid`; `corrupt_swap_journal` is scoped to the target database and carries `journal_path`. `scripts/release-source-upgrade` leaves at most one predecessor running after rollback, never sends it SIGKILL, validates `RIFFDB_UPGRADE_STOP_TIMEOUT_SECS` and `RIFFDB_UPGRADE_READY_TIMEOUT_SECS`, and `install-riffdb` exits 130 or 143 on INT or TERM.
14. **Storage and projection.** Follower cutover writes a versioned `<stage>.cutover-intent` sentinel before the base rename; an unknown version refuses the open, garbage is treated as absent. A published generation whose validation replay is pruned (`ProjectionRecoveryErrorKind::HistoryPruned`) keeps applying forward and retries validation each pass instead of becoming `Invalid`. The ANN cache reservation is derived from the graph's real allocation bound.

## Options considered

1. **Write every new bundle as V27:** rejected; it contradicts the least-sufficient writer requirements and changes the hash of unchanged contracts.
2. **Cancel drops the step once its deadline passes:** rejected; no deadline is persisted and a command can commit after its deadline check.
3. **Fence the idempotency key on cancel:** deferred; it needs a new coordinator operation, an authorization rule, and a wire or durable outcome change.

## Consequences

- A successor that changes a role or row policy must be deployed only after every node runs the new binary; a new follower refuses a pre-V27 successor carrying such a change.
- An authority-blocked saga whose capability is gone cannot terminate and blocks `retire-before`. **Deferred, first priority:** the idempotency-key fence, as its own package.
- Without `auto_failover`, retiring a dead follower under quorum mode returns outcome-unknown until quorum returns.
- A follower promoted during a pending-cutover backfill becomes primary on the old contract; the migration must be re-applied, and its stage file may be orphaned.
- Known gaps: `from_historical_bundles` checks policy-finding exactness but not acknowledgements; the `F-166` skip applies per module, not per tool, and still uses the integrity telemetry event; off Linux the upgrade tool verifies the predecessor by command line only.

- **Proof gaps.** These decisions have only in-crate tests and need public-boundary proofs before the package closes: saga resume and cancel (decisions 5, 6), the retirement gate (9), election suppression (11), projection deferral and the cutover sentinel crash table (14), the ANN bound (14), and the forward completion of an in-flight saga across a Gate A cutover.

## Standing design tests

- **Interface safety:** no public surface can widen saga authority, change a role or row policy without naming it, retire a follower without a valid lease, or replace a CA silently.
- **Scale:** policy diffs, acknowledgement checks, the dead-voter rule, and the discovery report set are bounded; no check scans history.

## Checks

- `crates/riffdb-catalog/tests/policy_acknowledgement_cutoff.rs`, `stored_bundle_compatibility.rs`, `workflow_lease_decode.rs`
- `crates/riffdb-contract-compiler/tests/migration.rs`, `command_decisions.rs`
- `tests/mcp/mcp_conformance.rs`, `tests/service/service_end_to_end.rs`, `tests/remote_ingress.rs`
- `tests/replication_registration_maintenance.rs`, `tests/storage_recovery/online_migration_cutover_matrix.rs`
- `crates/riffdb-cli/tests/online_format_upgrade.rs`, `install_riffdb_signal.rs`
- `./scripts/check-version-topology`, `./scripts/check-adr-obligations`
