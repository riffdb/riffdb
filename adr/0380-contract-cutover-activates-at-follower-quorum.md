---
adr: "0380"
title: Contract Cutover Activates At Follower Quorum
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0352, ADR-0337, ADR-0358, ADR-0366, ADR-0353]
amends: []
supersedes: []
requirements: [MIG-022, MIG-023, MIG-024, REP-003, REP-004, REP-005, REP-006, REP-010]
packages: [WP-953, WP-955]
obligations:
  - id: successor-unobservable-before-quorum-hold
    description: Under quorum acknowledgement no request to the primary or to any follower (active contract, contract version, command, resource and MCP discovery, application catalog, any read or write) is answered under the successor before the required voters have durably prepared the cutover.
    package: WP-953
    proof: no_client_on_primary_or_follower_observes_the_successor_before_the_quorum_has_prepared_it
  - id: reads-never-close-before-the-local-swap
    description: Continuous reads on the primary and on a follower see zero failed requests from before Prepare to after activation, including a proposal that waits, is withdrawn, or is aborted; continuous Group-durability quorum writes see zero failures on the normal path and the measured write wait stays inside the stated budget.
    package: WP-953
    proof: reads_and_quorum_writes_cross_the_two_phase_cutover_with_zero_errors
  - id: proposal-waits-for-live-readiness
    description: The primary proposes only while the required voters report a caught-up stage on a live stream inside the transaction and byte lag bound; a ready follower that dies on an idle database stops counting, and the predecessor keeps serving reads and writes.
    package: WP-953
    proof: a_dead_ready_follower_on_an_idle_database_never_admits_a_proposal
  - id: controls-available-during-a-proposal
    description: While a proposed cutover waits, status reports the proposal and the prepared counts, abort withdraws it and writes resume on the predecessor, pause and resume answer with their typed results, and none of them parks behind the gate.
    package: WP-953
    proof: status_pause_and_abort_answer_while_a_proposed_cutover_waits
  - id: unheld-proposal-keeps-the-stage-and-retries
    description: A proposal the quorum does not prepare by its deadline is withdrawn with zero failed reads and writes, the stage and every follower stage are kept without a new snapshot, the operation returns to catching up, reports the attempt, and cuts over on a later proposal; an operator abort discards.
    package: WP-953
    proof: a_withdrawn_proposal_keeps_every_stage_and_a_later_proposal_cuts_over
  - id: accepted-loss-names-a-held-cutover
    description: An accepted-loss promotion that would drop a quorum-held cutover is refused without the flag naming that operation, and with it the receipt, audit record and log report the dropped cutover.
    package: WP-953
    proof: an_accepted_loss_promotion_refuses_to_drop_a_held_cutover_without_the_named_flag
  - id: readiness-bound-is-measured
    description: The readiness lag bounds are the values at which measured write-park time on both bench profiles meets the stated budget, recorded with the evidence in this record before the package closes.
    package: WP-953
    proof: scripts/check-cutover-write-park-evidence
  - id: follower-prepare-crash-matrix
    description: A follower killed before the marker, after the marker, after the held notice and before the stage commit, after the stage commit and before its rename, and after the rename restarts without discarding a valid stage and reaches prepared or swapped.
    package: WP-953
    proof: a_follower_killed_at_each_prepare_edge_keeps_its_stage_and_converges
  - id: primary-proposal-crash-matrix
    description: A primary killed before the proposal, while proposed, after the durable activating phase and before its rename, and after the rename converges to withdrawn-on-predecessor or activated-successor, never to a served successor that was not held.
    package: WP-953
    proof: a_primary_killed_at_each_proposal_edge_converges_to_withdrawn_or_activated
  - id: failover-preserves-acknowledged-state
    description: Quorum election, lossless switchover and deposed-primary rejoin at each phase, including with an unheld proposal, yield exactly the acknowledged state; a held cutover survives; a deposed primary with an unheld proposal rejoins by discarding its stage.
    package: WP-953
    proof: failover_switchover_and_rejoin_at_each_cutover_phase_preserve_the_acknowledged_state
  - id: double-failover-cannot-lose-an-observed-contract
    description: A follower promoted from a prepared marker admits no application request until the required voters hold the cutover in its own epoch, so a second failover to voters without the cutover loses nothing a client observed.
    package: WP-953
    proof: a_double_failover_never_loses_an_observed_successor_contract
  - id: configurations-without-election-membership
    description: With quorum acknowledgement and no configured voters the same prepare rule holds against lossless switchover; with local acknowledgement or no replication the cutover runs with no proposal wait.
    package: WP-953
    proof: cutover_without_configured_voters_and_under_local_acknowledgement
  - id: upgrade-refuses-old-peers-and-in-flight-migrations
    description: A binary on either side of this change refuses the other at the stream handshake with a typed refusal and no stall; the new binary refuses to start on an old-format receipt in an in-flight phase or an old follower stage, completes an old published cutover, and a stop-all upgrade of a quiescent cluster preserves data and contract with no rewrite.
    package: WP-953
    proof: upgrade_refuses_old_peers_and_in_flight_migrations_and_keeps_quiescent_data
  - id: offline-apply-activates-at-quorum
    description: An offline apply under quorum acknowledgement admits no application request under the successor until the required voters hold the cutover.
    package: WP-955
    proof: an_offline_apply_serves_the_successor_only_after_the_quorum_holds_it
review_triggers:
  - Any primary or follower surface answers under the successor before the required voters have durably prepared the cutover, live or after a restart or promotion.
  - The predecessor store is closed or renamed over before the durable activating phase, or any stage contains the cutover before it.
  - A timeout withdrawal discards a stage, re-snapshots a follower, or fails a parked write.
  - Readiness, or any report not backed by a durable prepared marker, counts toward the hold.
  - A proposal is withdrawn after the activating phase is durable, or a promoted primary withdraws an inherited one.
  - A prepared marker ranks at or above a real transaction at the cutover sequence, or an older proposal attempt ranks at or above a newer one.
  - The Prepare, Cutover or Abort sync rows or Changelog V3 frames change bytes.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0380: Contract Cutover Activates At Follower Quorum

## Context

ADR-0352 cuts over on the primary alone: under the hold it stops the graph (`process_graph.rs:1890`), commits `ContractMigrationCutover` on its stage, renames the stage over the database (`online_migration_store.rs:517`) and installs successor routes (`daemon_online_migration.rs:322`). Only then can a follower fetch the cutover, and a follower mid-backfill keeps it in memory while renewing its old position, which satisfies the lease. `tests/storage_recovery/online_migration_cutover_promotion.rs` shows a client observing the successor and a failover returning the predecessor. Maintainer decisions of 2026-11-21: the cutover completes at quorum; the predecessor serves until then; the cutover is two-phase; no workarounds; breaking protocol and format changes are allowed before 1.0.0 with an offline upgrade that keeps data and no mixed-version handling; a quorum outage during a proposal keeps the stage and retries; an accepted-loss promotion that drops a held cutover needs an explicit named flag; the readiness bound is measured, not configured.

Two earlier drafts were rejected in review. The second kept the predecessor open by quiescing writers and resuming them; reading shows that quiesce is destructive (it stops the lifecycle, drops the service and takes the coordinator), so this draft never quiesces before activation and never puts the cutover into any stage before it is held.

## Decision

1. **Terms.** *P* is the predecessor tail when writes freeze; *C* is the cutover transaction for `P + 1`, existing only as bytes until activation. A node is *prepared* for attempt *n* when it durably holds a marker with C's bytes for that attempt beside a stage caught up to P. *Held(C)*: `required_followers` distinct followers of the acknowledgement set are prepared for the current attempt or have applied C. Guarantee: no application-facing surface of any node answers under the successor before Held(C); no store or stage contains C before then.
2. **Readiness.** A follower whose stage has finished backfill and replayed every receipt through its acknowledged position reports `stage_ready_operation_id` on its stream open. The primary counts it only while that stream is open. It proposes only when `required_followers` are ready inside the lag bound, rechecked at freeze. The bound is not configurable: WP-953 measures write-park time on both bench profiles at several bounds and records the chosen transaction and byte values here with the evidence; the starting point is 64 transactions and 8 MiB.
3. **Freeze.** The commit coordinator gains a bounded freeze: submissions park (existing 4,096 and 3 s bounds) and in-flight commits drain. The store gains a reversible `cutover_write_freeze` flag checked at the sites that check `write_fenced` today, so no other writer (hold rows, service audit, retention, administration) commits. Nothing is stopped: reads, discovery, sessions, routes and workers keep running on the predecessor; background writers see the retryable refusal they already handle for a fenced store.
4. **Compose.** With the tail fixed at P the driver flushes the journal checkpoint, replays the final delta onto the stage and composes C: `finalize_converged_cutover` is split into *compose*, which builds C in a stage transaction, returns the encoded `AuthoritativeTransactionV3` and resulting position, and aborts, and *commit*, which applies exactly those bytes. The receipt becomes `Proposed` with attempt *n*, P, and C's bytes in a synced sidecar.
5. **Ship and prepare.** The source sends C's frame, bound to P's hash, after the frames through P. A caught-up follower validates C with an aborted trial apply on its stage, then writes and syncs `online-prepared-v1` (magic `RDBOMPV1`, format 1: operation, lineage, epoch, attempt, P, C position and hash, C's frame bytes; at most 1 MiB), and acknowledges by a stream open carrying its applied position P and `prepared_cutover { attempt, C }`. Its stage and store are untouched and it keeps serving. While frozen the source validates such an open, and a renewal at the stored position, read-only against the stored hold, feeds the lease tracker, records the prepared flag in memory and buffers the stream audit (bounded by holds times renewals) for the first commit after the freeze.
6. **Rank.** In acknowledgement and vote comparison (`follower_service.rs:205`, the one site) a node prepared for attempt *n* at P ranks above P, above any lower attempt, and below any transaction at `P + 1`. The vote request carries the candidate's prepared attempt and position.
7. **Activate.** On Held(C) the primary durably writes phase `Activating`, sends `cutover_held { attempt, C }` on every open stream, then runs today's sequence: stop the graph, commit C on the stage, rename, open the successor, mark `Complete`, install routes, release the coordinator. Reads close only for this swap. A prepared follower that receives the notice (on its stream or on its next open, retried without backoff) commits C on its stage, renames, reopens, deletes the marker and acknowledges C.
8. **Withdraw and retry.** The proposal deadline is the smaller of `quorum_ack_timeout_ms` and the park ceiling, measured from the freeze, so no parked write times out. At the deadline without Held(C), or on loss of readiness, the primary writes the receipt back to `CatchingUp` (attempt count and reason kept), clears the freeze and releases the coordinator: parked writes commit on the predecessor at `P + 1`. Every stage is still at P, so the primary's delta catch-up continues from P, and a prepared follower that receives a frame at `P + 1` that is not C deletes its marker and replays the frame onto its stage. No stage is discarded or re-snapshotted. The next proposal waits for readiness and a backoff doubling from 1 s to 60 s; attempts are unbounded and each costs writers at most the deadline and no error. Status shows `proposal_attempts` and the last withdrawal reason. Operator `abort` withdraws and then discards as today. After `Activating` nothing is withdrawn.
9. **Bound.** Normal write wait: drain, final replay, one frame round, one synced marker write on each required follower, then the local swap.
10. **Intersection.** With N voters, `required_followers >= ceil(N/2)` (ADR-0366) intersects every `floor(N/2) + 1` election and by decision 6 a winner is prepared for the held attempt or beyond. Without configured voters only direct-fence promotion exists: `DemotePrimaryToFollower` answers a typed retryable refusal while `Proposed` (at most one deadline) and completes the swap first while `Activating`. Local acknowledgement or no replication: Held(C) is immediate and there is no wait.
11. **Promotion.** A prepared follower that wins an election or is promoted first swaps exactly as on a held notice, then promotes through the unchanged path, and as primary admits no application request, reads included, until Held(C) under its own epoch; it never withdraws. An unprepared promoted follower is on the predecessor and the existing abort of the unowned Prepare (`9c6f9c4ca`, `383cfb5cd`) removes stages and markers. A deposed primary in `Proposed` holds an ordinary predecessor at P and rejoins by the ordinary path.
12. **Accepted loss.** `PrimaryFenceSourceEvidenceV2` adds the fenced primary's latest held cutover (operation, administration sequence, position). A promotion whose target has neither applied nor prepared it is refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless `PromoteFollowerRequest.accept_cutover_loss_operation_id = 7` names it (`riffdb follower promote --accept-cutover-loss <operation-id>`). The receipt gains `dropped_cutover_operation_id = 11` and the candidate hash; the promotion service audit and `RDB-LOG-0306` record the same, beside `application_rpo`.
13. **Restart.** Primary: `Proposed` returns to `CatchingUp` with the stage kept; `Activating` commits C if the stage is at P, renames and serves; published `CuttingOver` completes as today. Follower: a marker beside a stage at P re-acknowledges; a stage one transaction ahead whose tail is the marker's C is kept and renamed (the only change to the discard rule at `follower_online_migration.rs:781`); a marker beside a store at C is deleted.
14. **Controls and status.** Status, pause, resume, abort and `FenceReplicationPrimary` bypass the ingress gate and do not use the frozen coordinator until they withdraw. Online phases gain `PROPOSED = 9`, `ACTIVATING = 10`; the operation gains `followers_stage_ready = 18`, `followers_prepared = 19`, `followers_required = 20`, `proposal_attempts = 21`, `last_withdrawal = 22`. `Complete` is written only after Held(C).
15. **Encodings.** Receipt `RDBOMRV1` format 2 (phases, attempt, P, C sidecar hash); the marker; fence evidence V2; promotion receipt and audit revisions; `StreamChangelogRequest` fields `stage_ready_operation_id = 15`, `prepared_cutover = 16`, `replication_protocol = 17` (value 2); response item `cutover_held = 8`, `replication_protocol = 9`; `ReplicationRefusal.UNSUPPORTED_PROTOCOL = 11`; vote request prepared fields; a `stage-format-v2` sidecar on follower stages. Sync rows, Changelog V3 and hold rows keep their bytes. Each gets frozen vectors.
16. **Upgrade.** No negotiation: a source refuses a request without protocol 2; a follower fuses with a typed health finding on a first response without it. The new binary refuses to start, naming the operation, on a format 1 receipt in `Snapshotting`, `Backfilling`, `Paused`, `CatchingUp` or unpublished `CuttingOver`, and on a follower stage without the sidecar; a published format 1 `CuttingOver` completes as today. Procedure: finish or abort any migration, stop all nodes, replace binaries, start; no data rewrite. REP-010 records this boundary as an exception.
17. **Unchanged.** C's content and position, serving window, pending-admission and retired-version checks, shims, Gate A/B/C, projection and columnar rebinding in the stage, retention pins, renewals as liveness for a follower still in backfill (`566e25059`), which prepares when its backfill ends.
18. **Offline apply (WP-955).** After publication no application request is admitted until the required voters hold the cutover.
19. **SPEC wording** (WP-953). MIG-022 final sentence: "Final `CuttingOver` MUST park writes while reads continue on `v1`, propose one `ContractMigrationCutover`, and swap the generation only after the followers required by REP-006 have durably prepared it; a proposal that is not prepared in time MUST be withdrawn with every stage retained and proposed again." MIG-023 adds the marker, the notice and readiness; REP-005 adds decisions 11 and 12; REP-006: "Activation of a contract cutover is an outcome under this rule."

## Options considered

1. **Swap last, C only as bytes until held:** chosen. Withdrawal deletes markers; no savepoint, no stage rollback.
2. **Commit C on stages at prepare, with a stage savepoint for withdrawal:** rejected; every stage needs a durable rollback and a restart rule for a stage ahead of its store.
3. **Quiesce writers and resume:** impossible as built; needs a graph reopen, which closes reads.
4. **Swap first and hold the gate; reads at the quorum frontier; intent rows on the predecessor:** rejected in the earlier drafts.

## Consequences

- An observed successor is never lost by an election, switchover or double failover; reads close only for the local swap; a failed proposal costs writers one bounded park and no error.
- Breaking wire, receipt and evidence changes with an enforced stop-all upgrade.
- **Premises.** Verified by reading: stage commits are synced per commit (`store/stage_local_write.rs:29`); one vote comparison site; `write_fenced` is checked at the store's write admission sites and is one-way, so the freeze is a second flag; heads ride only on frames, hence the notice item; the handshake digest is the storage catalog, so a prepared follower can open a stream; the multi-database path runs the same sequence and is untouched before `Activating`. False as built and redesigned here: resumable quiesce (decision 3); stream opens without a durable write (`changelog_follower_acknowledgement.rs:44`, `audit.rs:939`; decision 5 states the change); reading C from a closed stage, read-or-write classification at the gate, and a rename inside the promotion are no longer needed. Unverified, no probe was run, builder verifies first and stops if false: (a) the coordinator can park and release without loss of order; (b) every authoritative writer reaches the coordinator or a `write_fenced` site; (c) compose can return the receipt before commit and commit reproduces the same bytes; (d) background workers survive freeze refusals; (e) deferring stream audit is acceptable under SPEC 13.5.
- **Out of scope:** a promoted primary serving data its followers do not yet hold (beyond the contract); elections, leases, acknowledgement batching.
- **Open question 1:** Is losing buffered stream-open audits in a crash during a proposal acceptable, or must opens be refused instead (the proposal then relies on streams already open)?

## Standing design tests

- **Interface safety:** no request, credential, configuration or control activates an unheld cutover, skips readiness, tunes the bound, or withdraws after `Activating`; dropping a held cutover needs the flag naming it.
- **Scale:** one report and one prepared flag per hold, one marker of at most 1 MiB per stage, existing park bounds, bounded audit buffer, no scan.

## Checks

- Real-daemon tests under `tests/storage_recovery/` (production-default durability, barriers, no sleeps) for every obligation, with readers and writers on primary and follower throughout.
- Process-kill matrices for decision 13; double failover; switchover and rejoin during a proposal; repeated withdrawal on an idle and a loaded database; no-voters and local configurations.
- Frozen vectors for every encoding of decision 15; old-binary fixtures for the handshake refusals and for an in-flight format 1 receipt in each phase.
- `scripts/check-cutover-write-park-evidence`, `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
