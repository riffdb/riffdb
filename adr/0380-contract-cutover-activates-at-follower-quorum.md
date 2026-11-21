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
    description: Composing a cutover any number of times leaves the stage logically unchanged and ready; commit clears the journal row and applies the composed bytes in one transaction on a source stage and on a follower stage, reaching the same history position.
    package: WP-953
    proof: a_composed_and_withdrawn_cutover_leaves_the_stage_ready_and_commit_applies_the_same_bytes
  - id: encodings-are-frozen
    description: Receipt format 2 with its proposal sidecar and audit intents, the prepared marker, sync event format 2, the ranked vote position, vote response, quorum fence certificate and fence evidence revisions decode their frozen vectors and refuse the previous revisions where stated.
    package: WP-953
    proof: cutover_proposal_encodings_match_their_frozen_vectors
  - id: successor-unobservable-before-quorum-hold
    description: Under quorum acknowledgement no request to the primary or to any follower (active contract, contract version, command, resource and MCP discovery, application catalog, any read or write) is answered under the successor before the activation threshold of followers has durably prepared the cutover.
    package: WP-958
    proof: no_client_on_primary_or_follower_observes_the_successor_before_the_quorum_has_prepared_it
  - id: reads-and-writes-cross-the-cutover
    description: Continuous reads, read-only commands, idempotency inspection and audited administrative reads see zero failed requests from before Prepare to after activation; continuous Group-durability quorum writes and event-consumer acknowledgements park and complete on the generation that survives, failing only on a client deadline or the waiter cap; the saga, outbox, retention and columnar workers are held and resume without a restart.
    package: WP-958
    proof: reads_and_parked_writes_cross_the_two_phase_cutover_and_rebind
  - id: unheld-proposal-keeps-the-stage-and-retries
    description: A proposal not prepared by its deadline is withdrawn with zero failed requests, every stage is kept without a new snapshot, the withdrawal is a replicated record committed before any other transaction after P that removes every marker, including after a kill between the two, the operation returns to catching up and a later proposal cuts over at a later position; an operator abort discards; pause and abort report success only when the quorum holds them.
    package: WP-958
    proof: a_withdrawn_proposal_keeps_every_stage_and_a_later_proposal_cuts_over
  - id: no-audit-is-lost-across-a-proposal
    description: No audited operation whose answer waits for the quorum today is answered during the freeze; every stream-open and stream-terminal audit admitted during it is synced before the answer and appears exactly once in the changelog after the freeze on either generation and after a kill in Proposed or Activating; no audit reaches the coordinator during the freeze and authoritative readiness never fails because of it.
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
    description: Quorum election, lossless switchover and deposed-primary rejoin at each phase yield exactly the acknowledged state; a node at the cutover answers nothing until the cutover is known held, including after a kill between its rename and its promotion; a node elected while prepared promotes with its tail at the cutover and serves as soon as its own epoch holds it, which after a single failure needs no follower backfill; a node left at an unheld cutover the cluster abandoned reports a typed finding and is re-bootstrapped; a double failover loses nothing a client observed.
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
    description: A binary on either side of this change refuses the other at the stream handshake with a typed outcome and no stall; the new binary refuses a store with an old-format receipt in an in-flight phase before any format mutation, with a typed error and an offline abort that the new binary performs, discards an old follower stage, completes an old published cutover, and an in-place upgrade of a quiescent cluster preserves data and contract.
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
  - A write is parked inside the commit coordinator, a worker meets the store flag instead of being held, or a read site honours the flag.
  - A node whose store is at the cutover answers any application request before the cutover is known held.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0380: Contract Cutover Activates At Follower Quorum

## Context

ADR-0352 cuts over on the primary alone: under the hold it stops the graph (`process_graph.rs:1890`), commits `ContractMigrationCutover` on its stage, renames the stage over the database and installs successor routes (`daemon_online_migration.rs:322`). Only then can a follower fetch the cutover, and a follower mid-backfill keeps it in memory while renewing its old position, which satisfies the lease. `tests/storage_recovery/online_migration_cutover_promotion.rs` shows a client observing the successor and a failover returning the predecessor. Maintainer decisions of 2026-11-21: the cutover completes at quorum; the predecessor serves until then; two-phase; no workarounds; breaking changes are allowed before 1.0.0 with no mixed-version handling and an in-place upgrade that keeps data; a quorum outage during a proposal keeps the stage and retries; an accepted-loss promotion that drops a held cutover needs an explicit named flag; the readiness bound is measured.

This record amends ADR-0352 decision 1.4 (order of the final phase) and decision 2 (follower cutover), and ADR-0353 decision 3 with REP-010 (no negotiation across this protocol revision), without editing them. Four drafts were corrected in review; the premises are listed under Consequences.

## Decision

1. **Terms.** *P* is the predecessor tail when writes are held; *C* is the cutover transaction for `P + 1`, existing only as bytes until activation. A node is *prepared* for attempt *n* when its store is at P and it durably holds a marker with C for that attempt. *K* is `required_followers`. The counting set is the configured voters when voters are configured, otherwise the registered followers; the *activation threshold* T is `min(K + 1, size of the counting set)`. *Held(C)*: T distinct members of the counting set are prepared for the current attempt or have applied C. A marker is not an acknowledgement of C. Guarantee: no application-facing surface of any node answers under the successor before Held(C) is known to that node, and no store or stage contains C before Held(C) or an election won on a marker.
2. **Readiness.** A follower whose stage has finished backfill and replayed every receipt through its acknowledged position reports `stage_ready_operation_id` on each stream open. A report lives for twice the source's stream idle limit and is renewed by every open of that hold. The primary proposes only when T members are ready inside the lag bound. Readiness is consumed when the proposal starts and is never evidence for Held. The bound is measured in WP-958 (starting point 64 transactions, 8 MiB), not configured.
3. **Hold.** The existing `CutoverHoldGate` (`cutover_hold_gate.rs:89`), taken at transport before preparation and audit, gains a proposal mode: write-class operations, and audited operations whose answer waits for the quorum today, park (4,096 waiters, the proposal deadline); every other read passes. Class is a generated attribute of `ServiceOperationV1`, applied per operation on unary gRPC, multiplexed sessions, hosted MCP, HTTP ingress, administrative RPCs, consumer pull and acknowledgement, reactions and reimport. Release is paced to free coordinator capacity (today it releases all at once), so the 512 queue and 150 ms admission shed see no burst. Waiters proceed on the predecessor after a withdrawal and rebind to the successor after activation, as an idle consumer pull does (`cutover_rebind`).
4. **Writers outside the gate.** The saga worker, outbox worker, retention lane and columnar control are explicitly held before the freeze and resumed after it; each gains a hold and resume that leaves its state intact (none exists today; only shutdown does). Maintenance operations, which bypass admission, answer the typed retryable refusal while a proposal is open. A database with an active migration is not hibernated. `StreamChangelog` keeps skipping the gate.
5. **Backstops.** The coordinator rejects, and a reversible store flag refuses, an authoritative commit while a proposal is open. The flag is checked only at write sites, never at the read sites that check `write_fenced`. Reaching either is a defect, is request-scoped, and never stops a lane or fails readiness. No audit path reaches the coordinator during the freeze.
6. **Audit.** Operations whose audit is quorum-held before the answer are parked by decision 3. Stream opens and stream terminal audits, whose audit today is committed locally and not quorum-held before the stream is served, append an intent with its coordinator timestamp to the proposal sidecar and sync it before the answer (at most 4,096 intents, 4 MiB; a full log refuses the open retryably). Intents commit as the first transactions after the withdrawal record or after C, in order and exactly once by identity, and on restart from `Proposed` or `Activating`. A synced intent has the durability of today's locally committed audit row.
7. **Compose.** With in-flight writes drained the driver replays the final delta and composes C. *Compose* builds C in a stage transaction, returns the encoded `AuthoritativeTransactionV3` and resulting position, and aborts; it does not clear the stage journal row. *Commit* clears the row and applies those bytes in one stage-local write with a prepared history advance, on a source stage and on a follower stage, reaching the same history position (logical identity, proven by probe on the source stage). The receipt becomes `Proposed` with attempt *n*, P, and C in the synced sidecar.
8. **Ship and prepare.** The source sends C's frame after the frames through P. A caught-up follower trial-applies C in an aborted stage transaction, then writes and syncs `online-prepared-v1` (magic `RDBOMPV1`, format 1: operation, lineage, epoch, attempt, P, C position and hash, C's bytes; at most 1 MiB), refusing if its promised epoch exceeds the stream epoch or its store is not at P, and reports `prepared_cutover { attempt, C }` on a stream open. If the trial fails it sends `prepare_refused { attempt, class }`, leaves readiness, discards its divergent stage and degrades health; the primary withdraws once and does not count it until it is ready again. During the freeze the source validates opens read-only against the stored hold, feeds the lease tracker and keeps flags in memory; hold rows do not advance.
9. **Rank.** `ReplicationEpochVotePositionV1` gains an optional prepared attempt and cutover hash: prepared for attempt *n* at P is above P, above any lower attempt, and below any transaction at `P + 1`. `is_at_least_as_up_to_date_as` is the one definition, at four sites (`follower_service.rs:205`, `daemon_promotion.rs:860`, `replication_quorum.rs:333`, `:544`); vote request, vote response and `QuorumFenceCertificateV1` carry the ranked position.
10. **Activate.** On Held(C) the primary durably writes `Activating`, sends `cutover_held { attempt, C }` on every open stream, then stops the graph, commits C on the stage, renames, opens the successor, commits the audit intents, marks `Complete`, installs routes, resumes the workers and releases the gate. Reads close only for this swap. A prepared follower that receives the notice (on its stream or its next open, retried without backoff) commits C on its stage, renames, reopens, replays its projections on the successor, deletes the marker, and only then acknowledges C.
11. **Deadline.** The proposal deadline is the park ceiling minus the measured swap budget, and at most `quorum_ack_timeout_ms`. "Writes do not fail because of a proposal" means: not beyond a client's own deadline and the waiter cap.
12. **Withdraw and retry.** At the deadline, on a prepare refusal, or on pause or abort, with the receipt still `Proposed`, the primary clears the store flag and commits the withdrawal at `P + 1` before any other transaction: the operation's sync row (key tag `0x68`, attribution `ContractMigrationBatch`, as Prepare and Abort are written) is rewritten as sync event format 2, the Prepare plus `withdrawn_attempt = n`. No new changelog attribution or key is needed. Then the receipt returns to `CatchingUp`, the intents commit, workers resume and the gate releases; release waits for the local commit of the withdrawal, not its quorum. A restart in `Proposed`, or in `CatchingUp` with an attempt above the row's `withdrawn_attempt`, commits the withdrawal first. Because each withdrawal occupies `P + 1`, two attempts never share P. A follower that applies any transaction at `P + 1` other than C deletes its marker; every stage is still at P and catches up. Pause, resume and abort already wait for the quorum on the tail (`lifecycle_service.rs:2301-2339`), so success means no stale marker can win an election. Retries wait for readiness and a backoff from 1 s to 60 s, unbounded, shown as `proposal_attempts` and the last reason. Abort then discards as today.
13. **Intersection.** K >= ceil(N/2) (ADR-0366) intersects every `floor(N/2) + 1` election and by decision 9 a winner is prepared for the held attempt or beyond. Without configured voters only direct-fence promotion exists: demotion answers a typed retryable refusal while `Proposed` and completes the swap first while `Activating`. Local acknowledgement or no replication: Held(C) is immediate.
14. **A node at C.** A node whose store contains C and whose marker is still present does not know C is held and answers no application request, reads included. It learns it by a held notice, or as primary when K members of the counting set are prepared or applied under its own epoch (a marker counts there without stage readiness). A node elected while prepared commits C, renames, reopens and promotes, in the order C, promotion anchor, then the ADR-0379 retirement record last; `from_quorum_fence_certificate` accepts a candidate position (P, prepared C) with the applied tail exactly C. Because activation needed K + 1, a single failure leaves K prepared members and the wait is one round. A node killed between its rename and a durable promotion restarts as a silent follower at C. If the cluster continues without C it reports the typed finding `unheld_cutover_abandoned` and is re-bootstrapped from the primary; it never serves. A node that holds a marker but cannot commit C stays closed with a typed finding.
15. **Accepted loss.** `PrimaryFenceSourceEvidenceV2` adds the fenced primary's latest held cutover. A promotion whose target has neither applied nor prepared it is refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless `PromoteFollowerRequest.accept_cutover_loss_operation_id = 7` names it (CLI `--accept-cutover-loss <operation-id>` on the promote command). The receipt gains `dropped_cutover_operation_id = 11` and the candidate hash; the promotion audit and `RDB-LOG-0306` record the same.
16. **Restart.** Primary: decision 12 for `Proposed`; `Activating` commits C if the stage is at P, renames, commits intents and serves under the ordinary start-up lease rule; published `CuttingOver` completes as today. Follower: a marker beside a stage at P re-reports; a stage one transaction ahead whose tail is the marker's C is kept and renamed; a store at C with a marker is decision 14.
17. **Controls and status.** Status, pause, resume, abort and `FenceReplicationPrimary` bypass the gate. Online phases gain `PROPOSED = 9`, `ACTIVATING = 10`; the operation gains `followers_stage_ready = 18`, `followers_prepared = 19`, `followers_required = 20`, `proposal_attempts = 21`, `last_withdrawal = 22`.
18. **Encodings.** Receipt `RDBOMRV1` format 2 and its sidecar; the marker; sync event format 2; ranked vote position, vote response and certificate revisions; fence evidence V2; promotion receipt and audit revisions; `StreamChangelogRequest` fields 15 to 18 (`stage_ready_operation_id`, `prepared_cutover`, `replication_protocol` = 2, `prepare_refused`); response item `cutover_held = 8` and `replication_protocol = 9`. Cutover and Abort rows, Changelog V3 frames, attributions and hold rows keep their bytes.
19. **Upgrade (WP-960).** No negotiation: a source refuses a request without protocol 2 with the existing `UNSUPPORTED_FORMAT`; a follower fuses with a typed health finding on a first response without it. Format advance stays in place at open (AFC-013); nodes upgrade in any order and mismatched pairs refuse each other until both run the new binary. Before any format mutation the new binary refuses a store whose format 1 receipt is `Snapshotting`, `Backfilling`, `Paused`, `CatchingUp` or unpublished `CuttingOver`, with a typed error naming the operation and the remedy: `riffdb migrate abort --offline`, run by the new binary, marks that receipt aborted and removes the stage without opening the store for writing, and the next start replaces the Prepare with an Abort through the existing reconcile (`9c6f9c4ca`). A published format 1 `CuttingOver` completes as today. A follower discards an old-format stage and stages again.
20. **Offline apply (WP-955).** After publication no application request is admitted until K members hold the cutover.
21. **Unchanged.** C's content and position, serving window, pending-admission and retired-version checks, shims, Gate A/B/C, projection and columnar rebinding in the stage, retention pins, renewals as liveness for a follower still in backfill.
22. **SPEC wording.** MIG-022 final sentence: "Final `CuttingOver` MUST hold writes while reads continue on `v1`, propose one `ContractMigrationCutover`, and swap the generation only after the followers required by this section have durably prepared it; a proposal that is not prepared in time MUST be withdrawn with every stage retained and proposed again." MIG-023 adds the marker, the notice, the withdrawal and readiness. REP-005 adds decisions 14 and 15. REP-006: "Activation of a contract cutover is an outcome under this rule." REP-010, appended: "A release that changes the replication protocol revision is not an adjacent compatible release: both sides MUST refuse the handshake with a typed outcome until both run it, and no contract migration may be in flight across it."

## Options considered

1. **Swap last, C as bytes, hold at the existing transport gate:** chosen.
2. **Park in the coordinator, or let workers meet a store flag:** rejected; activation rejects the coordinator queue, and the retention lane stops for the life of the process on a storage error.
3. **Commit C on stages at prepare with a savepoint:** rejected; every stage needs a durable rollback.
4. **Serve predecessor reads on a node at an unheld C:** rejected; the old primary may have activated.
5. **A separate withdrawn record with its own attribution:** rejected; attributions are a closed set per catalog version and the sync row already carries the fact.
6. **Replicate audit intents before answering a stream open:** rejected; no channel exists during the freeze, and today's stream audit is not quorum-held either.

## Consequences

- An observed successor is never lost or retracted by an election, switchover or double failover; reads close only for the local swap; a failed proposal costs one bounded park.
- A cutover needs K + 1 ready members (or all of them); a node at an abandoned C is re-bootstrapped.
- **Verified by reading:** quiesce is destructive; coordinator shutdown rejects queued work; stage commits are synced per commit; the journal row is cleared in its own transaction today; one rank definition with four callers; the certificate requires candidate position equal to the tail; acknowledgements are refused on a fenced store and stream opens are audited; heads ride only on frames; the handshake digest is the storage catalog; pause, resume and abort wait for the tail quorum; Prepare and Abort are written under `ContractMigrationBatch`; hibernating routes return no permit. **Verified by probe (reviewer):** compose then commit reproduces the receipt on a source stage; an audit intent commits later with its original timestamp. **False and redesigned:** workers tolerating the flag; a new service gate; outbox parking.
- **Verify first, stop if false.** WP-953: commit on a follower stage through a storage-level follower harness the package creates; a sync-row rewrite at `P + 1` outside a batch. WP-958: paced release; the terminal stream audit after coordinator shutdown; hibernation refusal; the already-acknowledged open feeding the lease during a freeze; stream audit not quorum-held before serving; hold and resume of each worker; an operation class for every `ServiceOperationV1`. WP-959: follower live projection rows on the stage commit of C; a prune frame during stage catch-up; divergence detection for a node at an unheld C. WP-960: refusal ordering before the writer advance.
- **Out of scope:** a promoted primary serving data its followers do not yet hold (beyond the contract); elections, leases, acknowledgement batching; projection recovery (no dependence on a recovery base).

## Standing design tests

- **Interface safety:** no request, credential, configuration or control activates an unheld cutover, skips readiness, tunes a bound, or withdraws after `Activating`; dropping a held cutover needs the flag naming it.
- **Scale:** one report and one flag per hold, one marker of at most 1 MiB per stage, 4,096 waiters, 4,096 audit intents, no scan.

## Checks

- Real-daemon tests under `tests/storage_recovery/` (production-default durability, barriers, no sleeps) for every obligation, with readers, writers, consumers, sagas and outbox running throughout.
- Process-kill matrices for decisions 12, 14 and 16; double failover; switchover and rejoin during a proposal; repeated withdrawal on an idle and a loaded database; no-voters and local configurations.
- Frozen vectors for every encoding of decision 18; old-binary fixtures for the handshake refusals and an in-flight format 1 receipt in each phase.
- `scripts/check-cutover-write-park-evidence`, `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
