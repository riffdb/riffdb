---
adr: "0380"
title: Contract Cutover Activates At Follower Quorum
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0352, ADR-0337, ADR-0358, ADR-0366, ADR-0353]
amends: [ADR-0352, ADR-0353]
supersedes: []
requirements: [MIG-022, MIG-023, MIG-024, REP-003, REP-004, REP-005, REP-006, REP-010]
packages: [WP-953, WP-958, WP-959, WP-960, WP-955]
obligations:
  - id: composed-cutover-leaves-the-stage-reusable
    description: Composing a cutover any number of times leaves the stage byte-identical and ready; commit clears the journal row and applies the composed bytes in one transaction on a source stage and on a follower stage, reaching the same history position.
    package: WP-953
    proof: a_composed_and_withdrawn_cutover_leaves_the_stage_ready_and_commit_applies_the_same_bytes
  - id: encodings-are-frozen
    description: Receipt format 2 with its proposal sidecar and audit intents, the prepared marker, the withdrawn sync event, the ranked vote position, vote response, quorum fence certificate and fence evidence revisions decode their frozen vectors and refuse the previous revisions where stated.
    package: WP-953
    proof: cutover_proposal_encodings_match_their_frozen_vectors
  - id: successor-unobservable-before-quorum-hold
    description: Under quorum acknowledgement no request to the primary or to any follower (active contract, contract version, command, resource and MCP discovery, application catalog, any read or write) is answered under the successor before the activation threshold of followers has durably prepared the cutover.
    package: WP-958
    proof: no_client_on_primary_or_follower_observes_the_successor_before_the_quorum_has_prepared_it
  - id: reads-and-writes-cross-the-cutover
    description: Continuous reads, read-only commands, idempotency inspection and audited administrative reads see zero failed requests from before Prepare to after activation; continuous Group-durability quorum writes, event-consumer acknowledgements and outbox transitions park and complete on the generation that survives, failing only on a client deadline or the waiter cap.
    package: WP-958
    proof: reads_and_parked_writes_cross_the_two_phase_cutover_and_rebind
  - id: unheld-proposal-keeps-the-stage-and-retries
    description: A proposal not prepared by its deadline is withdrawn with zero failed requests, every stage is kept without a new snapshot, the withdrawal is a replicated record that removes every marker, the operation returns to catching up and a later proposal cuts over; an operator abort discards; pause and abort report success only when the quorum holds them.
    package: WP-958
    proof: a_withdrawn_proposal_keeps_every_stage_and_a_later_proposal_cuts_over
  - id: no-audit-is-lost-across-a-proposal
    description: Every service audit admitted during the freeze, including stream opens and stream terminal audits, is durable before its operation is answered and appears exactly once in the changelog after the freeze on either generation and after a kill in Proposed or Activating; authoritative readiness never fails with AuditUnavailable because of the freeze.
    package: WP-958
    proof: audits_admitted_during_a_proposal_are_committed_exactly_once_after_it
  - id: controls-available-during-a-proposal
    description: While a proposal waits, status reports the attempt and the ready and prepared counts, and pause, resume, abort and primary fence answer without parking.
    package: WP-958
    proof: status_pause_and_abort_answer_while_a_proposed_cutover_waits
  - id: primary-proposal-crash-matrix
    description: A primary killed before the proposal, while proposed, after the durable activating phase and before its rename, and after the rename converges to withdrawn-on-predecessor with the stage kept, or to the activated successor.
    package: WP-958
    proof: a_primary_killed_at_each_proposal_edge_converges_to_withdrawn_or_activated
  - id: park-and-swap-budgets-are-measured
    description: The readiness lag bounds, the swap budget and the resulting proposal deadline are the values measured on both bench profiles and recorded with the evidence in this record before the package closes.
    package: WP-958
    proof: scripts/check-cutover-write-park-evidence
  - id: follower-prepare-crash-matrix
    description: A follower killed before the marker, after the marker, after the held notice and before the stage commit, after the stage commit and before its rename, and after the rename keeps a valid stage and reaches prepared or swapped; a follower whose stage cannot apply the composed bytes refuses with a typed finding, leaves readiness, degrades health and does not cause repeated withdrawals.
    package: WP-959
    proof: a_follower_killed_at_each_prepare_edge_keeps_its_stage_and_converges
  - id: stale-readiness-and-markers-do-not-count
    description: A ready follower that dies on an idle database stops counting within the stated lifetime, and a marker for a withdrawn, paused or aborted proposal never wins an election once the withdrawal is quorum-held.
    package: WP-959
    proof: dead_readiness_and_withdrawn_markers_never_admit_or_revive_a_cutover
  - id: failover-preserves-acknowledged-state
    description: Quorum election, lossless switchover and deposed-primary rejoin at each phase yield exactly the acknowledged state; a node elected while prepared promotes with its tail at the cutover and serves as soon as its own epoch holds it, which after a single failure needs no follower backfill; a double failover loses nothing a client observed.
    package: WP-959
    proof: failover_at_each_cutover_phase_and_double_failover_preserve_the_observed_contract
  - id: accepted-loss-names-a-held-cutover
    description: An accepted-loss promotion that would drop a quorum-held cutover is refused without the flag naming that operation, and with it the receipt, audit record and log report the dropped cutover.
    package: WP-959
    proof: an_accepted_loss_promotion_refuses_to_drop_a_held_cutover_without_the_named_flag
  - id: configurations-without-election-membership
    description: With quorum acknowledgement and no configured voters the same rule holds against lossless switchover; with local acknowledgement or no replication the cutover has no proposal wait.
    package: WP-959
    proof: cutover_without_configured_voters_and_under_local_acknowledgement
  - id: upgrade-refuses-old-peers-and-in-flight-migrations
    description: A binary on either side of this change refuses the other at the stream handshake with a typed outcome and no stall; the new binary refuses to start on an old-format receipt in an in-flight phase or an old follower stage, completes an old published cutover, and a stop-all upgrade of a quiescent cluster preserves data and contract with no rewrite.
    package: WP-960
    proof: upgrade_refuses_old_peers_and_in_flight_migrations_and_keeps_quiescent_data
  - id: offline-apply-activates-at-quorum
    description: An offline apply under quorum acknowledgement admits no application request under the successor until the required followers hold the cutover.
    package: WP-955
    proof: an_offline_apply_serves_the_successor_only_after_the_quorum_holds_it
review_triggers:
  - Any primary or follower surface answers under the successor before the activation threshold has durably prepared the cutover, live or after a restart or promotion.
  - The predecessor store is closed or renamed over before the durable activating phase, or any stage contains the cutover or loses its journal row before it.
  - Readiness, or any report not backed by a durable prepared marker, counts toward the hold.
  - A withdrawal discards a stage, re-snapshots a follower, fails a parked request, or is acknowledged before the quorum holds its record.
  - A prepared marker ranks at or above a real transaction at the cutover sequence, or an older attempt at or above a newer one, at any comparison.
  - A service audit admitted during the freeze is lost, duplicated, or committed before the freeze ends.
  - A write is parked inside the commit coordinator, or the coordinator freeze or store flag is reached on a path that is expected to park.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0380: Contract Cutover Activates At Follower Quorum

## Context

ADR-0352 cuts over on the primary alone: under the hold it stops the graph (`process_graph.rs:1890`), commits `ContractMigrationCutover` on its stage, renames the stage over the database and installs successor routes (`daemon_online_migration.rs:322`). Only then can a follower fetch the cutover, and a follower mid-backfill keeps it in memory while renewing its old position, which satisfies the lease. `tests/storage_recovery/online_migration_cutover_promotion.rs` shows a client observing the successor and a failover returning the predecessor. Maintainer decisions of 2026-11-21: the cutover completes at quorum; the predecessor serves until then; two-phase; no workarounds; breaking changes are allowed before 1.0.0 with an offline upgrade that keeps data and no mixed-version handling; a quorum outage during a proposal keeps the stage and retries; an accepted-loss promotion that drops a held cutover needs an explicit named flag; the readiness bound is measured.

This record amends ADR-0352 decision 1.4 (the order of the final phase) and decision 2 (follower cutover), and ADR-0353 decision 3 with REP-010 (no negotiation across this protocol revision), without editing them. Three earlier drafts were corrected in review; the premises each depended on are listed under Consequences.

## Decision

1. **Terms.** *P* is the predecessor tail when writes are parked; *C* is the cutover transaction for `P + 1`, existing only as bytes until activation. A node is *prepared* for attempt *n* when it durably holds a marker with C's bytes for that attempt. *K* is `required_followers`; the *activation threshold* T is `min(K + 1, followers in the acknowledgement set)`. *Held(C)*: T distinct followers are prepared for the current attempt or have applied C. Guarantee: no application-facing surface of any node answers under the successor before Held(C), and no store or stage contains C before then.
2. **Readiness.** A follower whose stage has finished backfill and replayed every receipt through its acknowledged position reports `stage_ready_operation_id` on each stream open. A report lives for twice the source's stream idle limit and is renewed by every open of that hold, so ordinary acknowledgement reopens keep it and a dead follower loses it. The primary proposes only when T followers are ready inside the lag bound. Readiness is consumed when the proposal starts and is not evidence for Held. The lag bound is not configurable; WP-958 measures it (starting point 64 transactions, 8 MiB).
3. **Park gate.** A bounded service-layer gate, taken before authorization-dependent preparation and before audit, holds every write-class request: commands, saga and administrative mutations, event-consumer acknowledgements and outbox transitions (which write without the coordinator, `consumer_ports.rs:63`, `derived.rs:287`). Bounds: 4,096 waiters and the proposal deadline; a client deadline or a full gate is the existing typed refusal. Read-only commands, queries, idempotency inspection and audited administrative reads do not park. On withdrawal waiters proceed on the predecessor; on activation they rebind to the successor generation before preparation, as an idle consumer pull already does (`cutover_rebind`, `consumer_operations.rs:480`). Waiters leave only as coordinator capacity is available, so the coordinator's 512 queue and 150 ms admission shed see no burst and gate time is not admission time.
4. **Backstops.** The coordinator rejects, and a reversible store flag at the `write_fenced` sites refuses, any authoritative commit while a proposal is open. Reaching either on a path meant to park is a defect; the refusal is request-scoped and never fails authoritative readiness.
5. **Write-ahead audit.** While a proposal is open no audit commits. Each service audit, including stream opens and stream terminal audits, is appended with its coordinator timestamp to the proposal sidecar and synced before the operation is answered (at most 4,096 intents and 4 MiB; a full log parks the operation). The intents commit as the first transactions after the freeze, in order, on whichever generation survives, and on restart from `Proposed` or `Activating`; an intent carries an identity so replay is exactly once.
6. **Compose.** With in-flight writes drained the driver replays the final delta and composes C. *Compose* builds C in a stage transaction, returns the encoded `AuthoritativeTransactionV3` and resulting position, and aborts; it does not clear the stage journal row. *Commit* clears the row and applies exactly those bytes in one transaction, on a source stage and on a follower stage (`PreparedImmediateReceipt::apply`). The receipt becomes `Proposed` with attempt *n*, P, and C in the synced sidecar.
7. **Ship and prepare.** The source sends C's frame after the frames through P. A caught-up follower trial-applies C in an aborted stage transaction. On success it writes and syncs `online-prepared-v1` (magic `RDBOMPV1`, format 1: operation, lineage, epoch, attempt, P, C position and hash, C's bytes; at most 1 MiB), refusing if its promised epoch exceeds the stream epoch, and acknowledges with a stream open carrying `prepared_cutover { attempt, C }`. On failure it sends `prepare_refused { attempt, class }`, leaves readiness, discards its divergent stage and reports degraded health; the primary withdraws once and does not count that follower until it is ready again. During the freeze the source validates opens read-only against the stored hold, feeds the lease tracker and records flags in memory; hold rows do not advance.
8. **Rank.** `ReplicationEpochVotePositionV1` gains an optional prepared attempt and cutover hash. A position prepared for attempt *n* at P is above P, above any lower attempt, and below any transaction at `P + 1`. `is_at_least_as_up_to_date_as` is the single definition, used at its four sites (`follower_service.rs:205`, `daemon_promotion.rs:860`, `replication_quorum.rs:333`, `:544`); the vote request, vote response and `QuorumFenceCertificateV1` carry the ranked position.
9. **Activate.** On Held(C) the primary durably writes `Activating`, sends `cutover_held { attempt, C }` on every open stream, then stops the graph, commits C on the stage, renames, opens the successor, drains the audit intents, marks `Complete`, installs routes and releases the park gate. Reads close only for this swap. A prepared follower that receives the notice (on its stream or its next open, retried without backoff) commits C on its stage, renames, reopens, deletes the marker and acknowledges C.
10. **Deadline.** The proposal deadline is the park ceiling minus the measured swap budget, and never more than `quorum_ack_timeout_ms`. "Writes do not fail because of a proposal" means: not beyond a client's own deadline and the waiter cap.
11. **Withdraw and retry.** At the deadline, on a prepare refusal, or on pause or abort, the primary writes the receipt back to `CatchingUp` (attempt and reason kept), then commits `OnlineMigrationProposalWithdrawnV1 { operation, attempt }` (sync event kind 4) at `P + 1`, then the audit intents, then releases the gate. Every stage is still at P and ready, so catch-up continues; a follower that applies any transaction at `P + 1` other than C deletes its marker. Pause, resume and abort already wait for the quorum on the changelog tail (`lifecycle_service.rs:2301-2339`), so their success means the withdrawal is held and no stale marker can win an election; otherwise they return `OutcomeUnknown`. Retries wait for readiness and a backoff from 1 s to 60 s, unbounded; status shows `proposal_attempts` and the last reason. Abort then discards as today. After `Activating` nothing is withdrawn.
12. **Intersection.** K >= ceil(N/2) (ADR-0366) intersects every `floor(N/2) + 1` election, and by decision 8 a winner is prepared for the held attempt or beyond. Without configured voters only direct-fence promotion exists: demotion answers a typed retryable refusal while `Proposed` and completes the swap first while `Activating`. Local acknowledgement or no replication: Held(C) is immediate.
13. **Promotion.** A node elected while prepared commits C, renames and reopens, then promotes; `from_quorum_fence_certificate` accepts a candidate position (P, prepared C) with the applied tail exactly C. As primary it admits no application request until K followers are prepared or applied under its own epoch; a marker counts there without stage readiness, written by any follower that receives C. Because activation needed T = K + 1, a single failure leaves K prepared followers and the wait is one acknowledgement round. An unprepared promoted follower is on the predecessor and the existing abort of the unowned Prepare removes stages and markers. A deposed primary in `Proposed` is an ordinary predecessor at P.
14. **Accepted loss.** `PrimaryFenceSourceEvidenceV2` adds the fenced primary's latest held cutover. A promotion whose target has neither applied nor prepared it is refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless `PromoteFollowerRequest.accept_cutover_loss_operation_id = 7` names it (CLI `--accept-cutover-loss <operation-id>` on the promote command). The receipt gains `dropped_cutover_operation_id = 11` and the candidate hash; the promotion audit and `RDB-LOG-0306` record the same.
15. **Restart.** Primary: `Proposed` withdraws as in decision 11 with the stage kept; `Activating` commits C if the stage is at P, renames, drains intents and serves under the ordinary start-up lease rule; published `CuttingOver` completes as today. Follower: a marker beside a stage at P re-acknowledges; a stage one transaction ahead whose tail is the marker's C is kept and renamed; a marker beside a store at C is deleted.
16. **Controls and status.** Status, pause, resume, abort and `FenceReplicationPrimary` bypass the ingress gate and the park gate. Online phases gain `PROPOSED = 9`, `ACTIVATING = 10`; the operation gains `followers_stage_ready = 18`, `followers_prepared = 19`, `followers_required = 20`, `proposal_attempts = 21`, `last_withdrawal = 22`.
17. **Encodings.** Receipt `RDBOMRV1` format 2 and its sidecar; the marker; sync event kind 4; ranked vote position, vote response and certificate revisions; fence evidence V2; promotion receipt and audit revisions; `StreamChangelogRequest` fields 15 to 18 (`stage_ready_operation_id`, `prepared_cutover`, `replication_protocol` = 2, `prepare_refused`); response item `cutover_held = 8` and `replication_protocol = 9`; a `stage-format-v2` sidecar on follower stages. Prepare, Cutover and Abort rows, Changelog V3 frames and hold rows keep their bytes.
18. **Upgrade (WP-960).** No negotiation. A source refuses a request without protocol 2 with the existing `UNSUPPORTED_FORMAT`, which earlier binaries already map to a typed error; a follower fuses with a typed health finding on a first response without protocol 2. The new binary refuses to start, naming the operation, on a format 1 receipt in `Snapshotting`, `Backfilling`, `Paused`, `CatchingUp` or unpublished `CuttingOver`, and on a follower stage without the sidecar; a published format 1 `CuttingOver` completes as today. Procedure: finish or abort any migration, stop all nodes, replace binaries, start; no data rewrite.
19. **Unchanged.** C's content and position, serving window, pending-admission and retired-version checks, shims, Gate A/B/C, projection and columnar rebinding in the stage, retention pins, renewals as liveness for a follower still in backfill (`566e25059`).
20. **Offline apply (WP-955).** After publication no application request is admitted until K followers hold the cutover.
21. **SPEC wording.** MIG-022 final sentence: "Final `CuttingOver` MUST park writes while reads continue on `v1`, propose one `ContractMigrationCutover`, and swap the generation only after the followers required by this section have durably prepared it; a proposal that is not prepared in time MUST be withdrawn with every stage retained and proposed again." MIG-023 adds the marker, the notices, the withdrawn record and readiness. REP-005 adds decisions 13 and 14. REP-006: "Activation of a contract cutover is an outcome under this rule." REP-010, appended: "A release that changes the replication protocol revision is not an adjacent compatible release: both sides MUST refuse the handshake with a typed outcome, and the upgrade is performed with all nodes stopped and no contract migration in flight."

## Options considered

1. **Swap last, C as bytes, park at the service layer:** chosen.
2. **Park in the coordinator:** rejected; activation shuts the coordinator down and rejects its queue (`audit_executor.rs:3579`), and a queued write is already prepared against the predecessor.
3. **Commit C on stages at prepare with a savepoint:** rejected; every stage needs a durable rollback.
4. **Serve predecessor reads on a node promoted while prepared:** rejected; the old primary may have activated, so that would take back an observed contract. The threshold of K + 1 removes the wait instead.
5. **Buffer audits in memory, or refuse stream opens during the freeze:** rejected; loss under SPEC 13.5, or no acknowledgement path.

## Consequences

- An observed successor is never lost by an election, switchover or double failover; reads close only for the local swap; a failed proposal costs one bounded park.
- A cutover needs K + 1 healthy, ready followers (or all of them). With every follower prepared and a second failure before any follower finishes, the surviving node serves only when its own backfill ends; no state is lost.
- **Premises.** Verified by reading: quiesce is destructive; coordinator shutdown rejects queued work; stage commits are synced per commit (`store/stage_local_write.rs:29`); the journal row is cleared in its own transaction today; the vote rule has one definition and four callers; the certificate requires candidate position equal to the tail; `write_fenced` is one-way and checked at store write sites; acknowledgements are refused on a fenced store and stream opens are audited; heads ride only on frames; the handshake digest is the storage catalog; pause, resume and abort wait for the tail quorum; earlier binaries map `UNSUPPORTED_FORMAT` to a typed error; a starting primary under automatic failover admits writes and linearizable reads only with its lease. No probe was run. Unverified, verify first and stop if false: (a) every write-class entry point can take the park gate before preparation, including multiplexed sessions, MCP and HTTP; (b) compose returns the receipt before commit and commit reproduces the bytes; (c) retention, projection and columnar workers tolerate the store flag for one deadline; (d) an audit intent can commit later with its original timestamp; (e) what an earlier binary does with an unknown refusal value (not relied on).
- **Out of scope:** a promoted primary serving data its followers do not yet hold (beyond the contract); elections, leases, acknowledgement batching.

## Standing design tests

- **Interface safety:** no request, credential, configuration or control activates an unheld cutover, skips readiness, tunes a bound, or withdraws after `Activating`; dropping a held cutover needs the flag naming it.
- **Scale:** one report and one flag per hold, one marker of at most 1 MiB per stage, 4,096 waiters, 4,096 audit intents, no scan.

## Checks

- Real-daemon tests under `tests/storage_recovery/` (production-default durability, barriers, no sleeps) for every obligation, with readers, writers, consumers and outbox running on primary and follower throughout.
- Process-kill matrices for decision 15; double failover; switchover and rejoin during a proposal; repeated withdrawal on an idle and a loaded database; no-voters and local configurations.
- Frozen vectors for every encoding of decision 17; old-binary fixtures for the handshake refusals and an in-flight format 1 receipt in each phase.
- `scripts/check-cutover-write-park-evidence`, `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
