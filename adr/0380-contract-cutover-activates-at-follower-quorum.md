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
  - id: unheld-proposal-is-withdrawn
    description: A proposal the quorum does not prepare fails parked writes as ordinary quorum writes fail, keeps reads open, and is withdrawn at the stated deadline with the operation failed closed and every prepared follower discarding its marker.
    package: WP-953
    proof: an_unprepared_proposal_is_withdrawn_and_the_predecessor_resumes_writes
  - id: follower-prepare-crash-matrix
    description: A follower killed before applying the cutover to its stage, after the stage commit and before the marker, after the marker, after the held notice and before its rename, and after the rename restarts without discarding a valid stage and reaches prepared or swapped.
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
  - The predecessor store is closed, renamed over, or written at or after the proposed position before the durable activating phase.
  - Readiness, or any report not backed by a durable prepared marker, counts toward the hold.
  - A proposal is withdrawn after the activating phase is durable, or a promoted primary withdraws an inherited one.
  - A prepared marker ranks at or above a real transaction at the cutover sequence in any acknowledgement or vote comparison.
  - The Prepare, Cutover or Abort sync rows or Changelog V3 frames change bytes.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0380: Contract Cutover Activates At Follower Quorum

## Context

ADR-0352 cuts over on the primary alone: under the hold it clears the route, shuts transport and quiesces writers (`daemon_online_migration.rs:167-169`), commits `ContractMigrationCutover` on its stage, renames the stage over the database (`online_migration_store.rs:517`) and installs successor routes (`:322`). Only then can a follower fetch the cutover, and a follower mid-backfill keeps it in memory while renewing its old position, which satisfies the lease. `tests/storage_recovery/online_migration_cutover_promotion.rs` shows a client observing the successor and a failover returning the predecessor. The first draft of this record kept that order and only delayed route release; review showed it destroys the predecessor before the quorum holds anything, with no bounded way back. The maintainer decided on 2026-11-21: the cutover completes at quorum, the predecessor serves until then, the cutover is two-phase, no workarounds, breaking protocol and format changes are allowed before 1.0.0 with an offline upgrade that keeps data and no mixed-version handling.

Read in code, not executed: heads ride only on frames (`replication_source.rs:417-428`); only `StreamChangelog`, `PromoteFollower` and `DemotePrimaryToFollower` bypass the gate (`riffdb-api-grpc/src/server.rs:1597`); a follower restart discards a stage whose point is neither the pre-frame nor the applied position (`follower_online_migration.rs:781-797`); a stream failure backs off from 250 ms (`replication_follower_worker.rs:6`, `:188`), an end of stream with a pending cutover does not (`:163`); the handshake `catalog_digest` is the storage catalog, not the contract; the multi-database path has the same order as the single one; the online receipt carries magic `RDBOMRV1` and a format version.

## Decision

1. **Terms.** *P* is the final predecessor position, *C* the cutover transaction at `P + 1`. A node is *prepared* when its stage durably contains C and a prepared marker names it. *Held(C)* is: `required_followers` distinct followers of the acknowledgement set are prepared at C or have applied C. The guarantee: no application-facing surface of any node answers under the successor before Held(C), and the primary's predecessor store is neither closed nor written at `P + 1` before Held(C) is durable on the primary.
2. **Readiness.** A follower whose stage has finished backfill and replayed every receipt through its acknowledged position reports `stage_ready_operation_id` on its stream open. The primary counts a report only while that stream is open; a stream end clears it. The driver proposes only when `required_followers` are ready within 64 transactions and 8 MiB of frames of the tail, rechecked at hold entry (else defer to `CatchingUp` without spending an attempt). Readiness never counts toward Held.
3. **Propose.** The hold parks mutating operations only; reads keep running on the open predecessor graph behind the existing predecessor-write fence. The primary drains in-flight writes, quiesces every writer, replays the final delta and commits C on the stage as today, closes the stage, and writes receipt phase `Proposed` with C's position and hash. From here until withdrawal or activation the predecessor store commits nothing: stream opens, renewals and prepared acknowledgements are admitted without a durable write.
4. **Ship.** While `Proposed`, the replication source serves predecessor frames through P from the open store and then one frame holding C's receipt, read from the closed stage and bound to P's history hash. The frame bytes are those the successor will later serve.
5. **Prepare.** A follower with a caught-up stage applies C to the stage in a durable stage commit, persists the locator snapshot, closes the stage, then writes and syncs `online-prepared-v1` beside it (magic `RDBOMPV1`, format 1: operation, lineage, epoch, P, C position and hash, stage identity; at most 512 bytes). It does not rename and keeps serving predecessor reads. It acknowledges with its applied position P and `prepared_cutover = C` on the stream open. A follower still in backfill keeps the frame as today and prepares when its backfill ends.
6. **Order.** In every acknowledgement and vote comparison a prepared node ranks above P and below any transaction at `P + 1`. `RequestReplicationEpochVote` carries the candidate's `prepared_cutover`; a prepared voter refuses a candidate at P that is not prepared, and a voter holding a real `P + 1` refuses a merely prepared candidate.
7. **Activate.** On Held(C) the primary, under the receipt lock, durably writes phase `Activating`, sends `cutover_held { C }` on every open stream, then closes the predecessor, renames, opens the successor, marks `Complete`, installs routes and releases writes. Reads close only for this local swap. A prepared follower that receives the notice (on its stream, or first on any later open) renames, reopens, deletes the marker and acknowledges C; a prepared follower retries an ended stream without backoff. Followers swap in parallel with the primary; post-activation writes wait for them as for any commit.
8. **Withdraw.** Before `Activating` the proposal can be withdrawn by committing a transaction at `P + 1` on the predecessor: the operator's `abort`, a primary fence, or the automatic withdrawal after `quorum_ack_timeout_ms` without Held(C). Withdrawal resumes the writers, commits `OnlineMigrationAbortV1`, fails the operation closed (new failure class `QUORUM_NOT_PREPARED` for the timeout) and discards the primary stage. A prepared follower that receives any frame at `P + 1` other than C deletes its marker and stage. Parked writes that outlive the 3 s gate ceiling get retryable `StorageUnavailable`, as a quorum write gets `OutcomeUnknown`. After `Activating` nothing is withdrawn.
9. **Bound.** Normal write wait: today's drain and final replay, plus one round of at most 64 transactions and one durable stage commit on the followers, plus the local swap. It no longer contains a follower backfill, rename or reopen.
10. **Intersection.** With N voters, `required_followers >= ceil(N/2)` (ADR-0366) intersects every `floor(N/2) + 1` election; by decision 6 a winner is prepared or beyond once Held(C). Without configured voters only direct-fence promotion exists: `DemotePrimaryToFollower` answers a typed retryable refusal while `Proposed` (abort or wait), completes the local swap first while `Activating`, and then requires the target at C; an accepted-loss promotion may lose a held cutover as it loses acknowledged commits (`RDB-LOG-0306`). With local acknowledgement or no replication Held(C) is immediate and decisions 3 to 7 run with no wait.
11. **Promotion.** A follower promoted while prepared renames its stage inside the promotion, before the incarnation stamp, and as primary admits no application request (reads included) until Held(C) under its own epoch, counting prepared and applied followers; it never withdraws. A follower promoted with no marker is on the predecessor and the existing abort of the unowned Prepare (`9c6f9c4ca`, `383cfb5cd`) removes every stage and marker. A follower that already swapped saw the notice and serves at once. A deposed primary in `Proposed` holds an untouched predecessor at P and rejoins by the ordinary path, discarding its stage on the Abort.
12. **Primary restart.** `CatchingUp` or earlier: resume. `Proposed`: withdraw (today's `PublicationUncertain` outcome, now safe by decision 6). `Activating` before the rename: roll forward and serve. After the rename: `Complete` as today.
13. **Follower restart.** The discard rule is replaced: a stage one transaction ahead of the applied position whose tail is the cutover for the active Prepare is kept; without a marker the marker is written; with one the follower re-acknowledges. Any other mismatch discards as today. A marker beside a store already at C is deleted.
14. **Controls and status.** `GetContractMigrationOperation`, pause, resume, abort and `FenceReplicationPrimary` bypass the gate. Online phases gain `PROPOSED = 9` and `ACTIVATING = 10`; `ContractMigrationOperation` gains `followers_stage_ready = 18`, `followers_prepared = 19`, `followers_required = 20`. `Complete` is written only after Held(C), so the status gate of `1bacb1070` follows from the receipt.
15. **Encodings.** Receipt `RDBOMRV1` format 2 (phases 9 and 10, C position and hash). Marker as in decision 5. `StreamChangelogRequest`: `stage_ready_operation_id = 15`, `ReplicationPosition prepared_cutover = 16`, `uint32 replication_protocol = 17` (value 2). `StreamChangelogResponse`: item `cutover_held = 8`, `replication_protocol = 9`. `ReplicationRefusal`: `UNSUPPORTED_PROTOCOL = 11`. Vote request: `prepared_cutover`. Follower stages gain a `stage-format-v2` sidecar. Sync rows, Changelog V3 and hold rows keep their bytes; frozen vectors are added for the receipt, the marker and each message.
16. **Upgrade.** No negotiation. A source refuses a request without protocol 2 with `UNSUPPORTED_PROTOCOL`; a follower fuses with a typed health finding on a first response without it. The new binary refuses to start, with a typed error naming the operation, on a format 1 receipt in `Snapshotting`, `Backfilling`, `Paused`, `CatchingUp` or unpublished `CuttingOver`, and on a follower stage without the sidecar; a format 1 `CuttingOver` receipt whose successor is published completes as today. The procedure is: finish or abort any migration, stop all nodes, replace binaries, start. No data is rewritten. REP-010 gains this release boundary as a stated exception.
17. **Unchanged.** C's bytes and position, the serving window, pending-admission and retired-version checks (sagas, retire-before), shims, Gate A/B/C, projection and columnar rebinding in the stage, retention pins, renewals as liveness (`566e25059`) for a follower still in backfill.
18. **Offline apply (WP-955).** After publication the primary admits no application request until the required voters hold the cutover; how a follower receives an offline cutover is specified there.
19. **SPEC wording** (WP-953). MIG-022 final sentence: "Final `CuttingOver` MUST park mutating requests behind the bounded gate while reads continue on `v1`, propose one `ContractMigrationCutover` on the stage, and swap the generation only after the followers required by REP-006 have durably prepared it; an unprepared proposal MUST be withdrawn with `v1` intact." MIG-023 adds the prepared marker, `cutover_held` and the readiness rule. REP-005 adds decision 11. REP-006 adds: "Activation of a contract cutover is an outcome under this rule."

## Options considered

1. **Swap last, prepare in stages:** chosen. An unheld C exists only in stages, so every exit before `Activating` leaves ordinary predecessor stores.
2. **Swap first, hold the gate for the acknowledgement (first draft):** rejected; findings above.
3. **Serve reads at the quorum frontier after an early swap:** rejected; two generations per request and writes still wait.
4. **Replicated intent and commit rows on the predecessor:** rejected; C would need a floating position or the predecessor would hold successor state.
5. **Keep the proposal across a timeout by restoring the stage to P:** deferred; needs a stage savepoint, see open question 1.

## Consequences

- An observed successor is never lost by an election, switchover or double failover; reads stay open; a failed prepare costs the migration, not availability.
- Breaking wire and receipt changes; an offline, no-rewrite upgrade with enforced refusals.
- **Verify first; stop and report if false:** (1) a running graph can quiesce writers, keep serving reads on every surface including sessions, and resume writers without a reopen; (2) stream opens, lease renewals and stream audit can be admitted with no durable write while `Proposed`; (3) a follower stage commit can be made durable per commit, and a closed stage can be read for C's receipt; (4) every surface classifies an operation as read or mutating at the gate; (5) the promotion stamp path accepts a store renamed inside the promotion; (6) vote comparison has one site where decision 6 fits; (7) the multi-database route replacement admits a read-only hold.
- **Out of scope:** a promoted primary serving data its followers do not yet hold (beyond the contract); elections, leases, acknowledgement batching.
- **Open question 1:** Withdraw after `quorum_ack_timeout_ms` fails a long migration on a quorum outage inside the window. Accept, or fund the stage savepoint so the proposal defers instead?
- **Open question 2:** Should an accepted-loss promotion that drops a held cutover require an explicit flag?
- **Open question 3:** Are the 64-transaction and 8 MiB readiness bounds right for both bench profiles?

## Standing design tests

- **Interface safety:** no request, credential, configuration or control activates an unheld cutover, skips readiness or withdraws after `Activating`; abort is the only operator exit and is refused once activating.
- **Scale:** one report and one prepared flag per registered hold, one marker per stage, one predicate evaluation per stream open, existing waiter and time bounds, no scan.

## Checks

- Real-daemon tests under `tests/storage_recovery/` (production-default durability, barriers, no sleeps) for the twelve obligations, with readers and writers running on primary and follower throughout.
- Process-kill matrices for decisions 12 and 13 with the cutover fixture daemon; double failover; switchover and rejoin with an unheld proposal; no-voters and local configurations.
- Frozen vectors for receipt format 2, the marker and the changed messages; old-binary fixtures for the handshake refusals and for a store with an in-flight format 1 receipt in each phase.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
