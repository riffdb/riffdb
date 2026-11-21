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
packages: [WP-953]
obligations:
  - id: successor-unobservable-before-quorum-hold
    description: Under quorum acknowledgement no request to the primary (active contract, contract version, command, resource and MCP discovery, application catalog, any read or write) is answered under the successor while fewer than the configured followers have acknowledged the cutover position; the predecessor answers until the cutover hold begins.
    package: WP-953
    proof: no_client_observes_the_successor_contract_before_the_quorum_holds_the_cutover
  - id: cutover-waits-for-follower-readiness
    description: The primary does not begin the cutover hold while fewer than the configured followers report a caught-up local stage; it keeps serving and committing the predecessor with zero failed requests, reports the readiness counts, and honours pause and abort.
    package: WP-953
    proof: a_primary_keeps_serving_the_predecessor_until_a_follower_quorum_is_stage_ready
  - id: failover-at-each-phase-preserves-acknowledged-state
    description: A primary killed while preparing, after proposing the cutover and before the hold, and after the hold yields a promoted primary whose contract and data equal exactly the acknowledged state; a held cutover survives every quorum election and lossless switchover.
    package: WP-953
    proof: failover_at_each_cutover_phase_preserves_exactly_the_acknowledged_state
  - id: zero-error-writes-through-two-phase-cutover
    description: Continuous Group-durability writes under quorum acknowledgement cross readiness, hold, follower swap and activation with zero failed requests, and the measured hold stays inside the stated budget.
    package: WP-953
    proof: continuous_quorum_writes_cross_the_two_phase_cutover_with_zero_errors
  - id: proposed-cutover-crash-matrix
    description: A process kill of the primary at each edge of decision 9 and of a follower at each edge of decision 10 converges on restart to predecessor-serving with the operation failed closed, or to successor-pending-then-active, never to a served successor that is not held.
    package: WP-953
    proof: process_kills_around_a_proposed_cutover_converge_to_predecessor_or_held_successor
  - id: unheld-cutover-stays-closed-after-ceiling
    description: When the hold ceiling passes with the cutover proposed and not held, callers receive retryable StorageUnavailable, no predecessor or successor answer is given, and the database activates without operator action once the quorum holds it.
    package: WP-953
    proof: a_proposed_cutover_the_quorum_does_not_hold_fails_closed_and_activates_when_held
  - id: follower-read-withholds-unheld-successor
    description: A follower that has swapped to the successor publishes no successor read view until the source reports the cutover held, and behaves as today against a source that does not report it.
    package: WP-953
    proof: a_follower_serves_the_successor_only_after_the_source_reports_the_cutover_held
  - id: mixed-version-readiness
    description: A follower binary that predates this record never counts as stage ready, so a primary that needs it keeps serving the predecessor and reports why; local acknowledgement and unreplicated databases cut over exactly as before.
    package: WP-953
    proof: a_follower_without_readiness_reports_never_admits_a_quorum_cutover
review_triggers:
  - Any primary surface answers under the successor contract before the configured follower count has acknowledged the cutover position, on the live path or after a restart.
  - Stage readiness, or any other non-durable report, is used as evidence that a cutover is held.
  - A proposed cutover is withdrawn, re-sequenced or replaced by another transaction in the same leadership epoch.
  - The Prepare, Cutover or Abort sync rows, Changelog V3, the acknowledgement hold rows or the online receipt change bytes or meaning.
  - The predecessor becomes unavailable outside the bounded cutover hold while the cutover has not been proposed.
  - An authoritative writer of the successor generation other than replication control runs before activation.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0380: Contract Cutover Activates At Follower Quorum

## Context

ADR-0352 cuts an online contract migration over on the primary alone. Under `CutoverHoldGate` the primary commits `ContractMigrationCutover` on its private stage, renames the stage over the database (`online_migration_store.rs:487`), opens the successor and calls `install_and_release` (`daemon_online_migration.rs:322`); from then on every surface answers under the successor. The record first becomes replicable only after that install, because replication admission goes through the active route that `clear_active_for_swap` removed (`cutover_hold_gate.rs:325`, `:453`). A follower applies the cutover only when its own backfill is done; until then it keeps the frame in memory (`CutoverPendingBackfill`, `follower_online_migration.rs:593`) and renews its acknowledgement of the earlier position, which is enough for the primary's lease. Acknowledged writes are safe (their quorum wait needs positions past the cutover), but the contract is not: `tests/storage_recovery/online_migration_cutover_promotion.rs` shows a primary reporting the successor active while its only voter is on the predecessor, and promoting that voter yields a primary on the predecessor. `1bacb1070` and `9db27496a` withhold only the terminal status.

The maintainer decided on 2026-11-21 that the cutover completes at quorum: the primary does not activate the successor until the follower quorum holds the cutover point, serves the predecessor until then with no unavailability window, and the cutover becomes two-phase, prepare everywhere and then activate. This record designs that with no new durable record. Facts cited with a file were read, not executed.

## Decision

1. **Terms.** *C* is the Changelog V3 position of the `ContractMigrationCutover` record. *Held(C)* is the existing acknowledgement predicate `has_quorum_acknowledged_changelog_point_v3(progress, C, required_followers)` over the configured voters (`shared_ports.rs:217`), the same one that releases a command outcome. *Proposed* is the instant the primary's online receipt becomes `CuttingOver`. *Activated* is the first instant any application-facing surface of the primary answers under the successor. The guarantee: under `commit_acknowledgement = "quorum"`, Activated never precedes Held(C), live or after any restart.
2. **Durable records: none new.** `OnlineMigrationPrepareV1`, `ContractMigrationCutoverV1`, `OnlineMigrationAbortV1` (sync event `RDBOMSV1`, format 1), the cutover administration record, the acknowledgement hold rows and the `online-receipt-v1` file keep bytes, positions and meaning. They suffice because the fact "this node is committed to the cutover" is already durable and already acknowledged: a follower acknowledges a position at or past C only after it has renamed its stage over its database, reopened it and found `covered == cutover_point` (`follower_online_migration.rs:708-740`), and the primary already stores each acknowledgement. What is missing is only the order of two existing events on the primary, and one advisory report. No writer policy, reader floor or storage fixture changes.
3. **Phase one, prepare everywhere.** Prepare, follower staging, backfill and catch-up are unchanged. A follower is *stage ready* at an acknowledged position when its on-disk stage for the operation has finished backfill and has replayed every receipt through that position; a caught-up follower replays each frame onto its stage inside the frame apply, before acknowledging (`follower_online_migration.rs:490`), so its stage lag is its replication lag. It reports this on the acknowledgement it already sends: additive `bytes stage_ready_operation_id = 15` on `StreamChangelogRequest`, exactly 16 bytes or empty, legal only with `follower_hold_id`. The primary keeps the latest report per hold in memory, cleared by any acknowledgement without it. The report is a scheduling hint with no authority: it gates when the hold may begin and is never evidence for Held(C).
4. **Cutover admission.** The driver returns `ReadyForCutover` only when, in addition to today's lag bound, `required_followers` distinct followers of the acknowledgement set are stage ready for this operation at positions no more than `FOLLOWER_READY_MAX_LAG` (proposed 256 transactions) behind the live tail; the hold re-checks it on entry and defers to `CatchingUp` without spending a deferral attempt if it no longer holds. Until then the receipt stays `CatchingUp`, the primary serves and commits the predecessor, delta catch-up keeps the primary stage within bound, and `pause`, `resume` and `abort` work as today. There is no automatic abort: `ContractMigrationOperation` gains `followers_stage_ready = 18` and `followers_required = 19`, and the existing hold-budget health degradation applies.
5. **Phase two, propose.** The hold proceeds exactly as today through drain, writer quiesce, final delta replay, the cutover record at `final_seq + 1`, receipt `CuttingOver`, close of the predecessor, stage publication, successor open and graph build. The cutover point does not move and there is no second hold. From Proposed the position after `final_seq` belongs to the cutover for this leadership epoch; it is never withdrawn (a follower may already hold it, and a second transaction at that position in the same epoch would fork the log).
6. **Hold for the quorum.** The successor graph is installed with `install_active` (replication, epoch vote, fence and promotion admission open; `cutover_hold_gate.rs:312`) while the gate stays held, so followers fetch the final frames and the cutover. The primary then waits for Held(C) and for its lease. Only then, under the receipt lock, it marks the receipt `Complete`, releases the migration claim, starts the successor's authoritative background writers (saga, outbox dispatch, reactive, registration, retention, supervised jobs) and releases the gate. Before that only replication control (acknowledgement hold rows, stream audit) commits. No successor request is admitted before Held(C), so no post-activation write can be acknowledged ahead of it.
7. **Hold budget.** Parked callers are bounded as today (4,096 waiters, 3 s). The hold now contains one extra round: ready followers replay at most `FOLLOWER_READY_MAX_LAG` receipts, apply the cutover, swap, reopen and acknowledge by reopening their stream (already immediate after a swap, `replication_follower_receiver.rs:584`). The `<500 ms` figure of ADR-0352 stays the target and becomes a measured gate in the zero-error test. If the ceiling passes first, parked and new callers get retryable `StorageUnavailable` without parking, the receipt stays `CuttingOver`, and the wait continues until Held(C) or loss of leadership. This is the one window with no answer; it needs a ready follower to fail between the readiness check and its acknowledgement, the same event that already makes quorum writes `OutcomeUnknown`.
8. **Intersection.** With N configured voters ADR-0366 requires `required_followers >= ceil(N/2)` and an election needs `floor(N/2) + 1` grants, each given only to a candidate whose durable frontier is at least the granter's (ADR-0337 decision 2). The sets intersect, so once Held(C) every electable candidate's durable store contains C and opens on the successor. A lossless switchover requires RPO 0 and so includes C. Without configured voters only direct-fence promotion exists. An accepted-loss promotion of a follower behind C is the one permitted way to lose a held cutover, exactly as it loses acknowledged commits, and remains the operator's recorded choice (`RDB-LOG-0306`).
9. **Primary crash points, decided from durable state.** (a) Before Proposed: resume `CatchingUp` as today. (b) Proposed, before the rename: `FailedClosed(PublicationUncertain)` and Abort as today; nothing was replicable. (c) After the rename, receipt `CuttingOver` and the active catalog is the candidate: today's reconcile marks `Complete` (`online_migration.rs:238`); instead the receipt stays `CuttingOver`, start-up opens the successor with replication admission only, and decision 6 resumes, deriving C from the retained migration edge. (d) Receipt `Complete`: ordinary start. A primary deposed in (c) never regains its lease and stays closed. A promoted follower needs no rule: its store either contains C (successor) or does not (predecessor, with the existing abort of the unowned Prepare, `9c6f9c4ca`, `383cfb5cd`).
10. **Followers.** Voters outside the ready quorum and non-voters are unchanged: they may still receive the cutover mid-backfill, hold it in memory, and renew as liveness (`566e25059`); they are not counted and do not delay activation. A follower killed before its rename restarts on the predecessor at its acknowledged position and resumes or rebuilds its stage; after the rename it restarts on the successor and acknowledges C. Promotion mid-prepare discards the stage as today.
11. **Follower reads.** `ReplicationSourceHead` gains `optional uint64 quorum_held_transaction_sequence = 4`. A follower that swapped at C publishes its successor read view only after a head reports a value at or past C, and answers the existing retryable refusal until then. If the source omits the field the follower behaves as today.
12. **Degenerate modes.** With `commit_acknowledgement = "local"` or no replication, Held(C) is true at once and readiness is not required: behaviour is today's. Offline apply is unchanged.
13. **Status.** `Complete` is written only at activation, so the gate of `1bacb1070` follows from the receipt and is kept for `FailedClosed` and `Aborted`. During the wait the phase is `CuttingOver`.
14. **Unchanged by construction.** The cutover record, serving window, predecessor-write fence, pending-admission and retired-version checks (sagas pinned to versions, retire-before), forward shims and Gate A/B/C transforms, projection and columnar rebinding inside the stage, retention pins and the Prepare reconcile all run at the same position with the same bytes. Only route release and background-writer start move later.
15. **Mixed versions.** No record encoding changes, so REP-010 negotiation is untouched. An older follower never reports readiness: a primary that needs it stays in `CatchingUp` and reports the counts. An older primary ignores the report and cuts over as before, so upgrade the primary before relying on this guarantee.
16. **Proposed SPEC wording** (WP-953 edits `SPEC.md`). MIG-022, replacing "atomically swap the generation, and release parked requests into `v2`": "atomically swap the generation, and release parked requests into `v2` only once the cutover position is acknowledged as REP-006 requires for a committed sequence; a cutover that is not so acknowledged MUST NOT be observable through any application-facing surface, and after the hold ceiling callers MUST receive retryable `StorageUnavailable` until it is." MIG-023, appended: "Under quorum acknowledgement the primary MUST NOT begin `CuttingOver` until the configured number of followers report a completed, caught-up local stage; until then `v1` MUST keep serving." REP-006, appended: "Activation of a contract cutover is an outcome under this rule."

## Options considered

1. **Readiness report, then hold the gate for the existing acknowledgement:** chosen. No durable record; one advisory request field; safety rests only on the acknowledgement that already protects writes.
2. **Hold the gate until quorum, without readiness:** rejected. A follower may need its whole backfill after the cutover arrives, so the hold exceeds its ceiling by minutes or hours and the database is unavailable with no way back.
3. **Activate at once, serve reads at the quorum frontier:** rejected. The predecessor store is replaced at publication, so this needs two open generations, a versioned route per request and frontier-bounded reads on every surface, and writes still wait.
4. **A replicated intent row and a later commit row:** rejected. Two new record kinds and a reader floor to reach the same commit point; a proposed decision still cannot be withdrawn within an epoch.
5. **Ship the cutover frame from the finalized stage before the local swap:** deferred. It overlaps the follower round with the primary's own swap, but needs a second frame source over a store that is not live.

## Consequences

- An observed successor contract is never lost by a quorum election or lossless switchover; the status gate becomes structural.
- The cutover hold grows by one follower round trip, and a migration under quorum acknowledgement cannot cut over until enough followers finish backfill.
- New fail-closed window (decision 7) and a restart in decision 9(c) that waits for followers before the database answers.
- Public additive fields: two request or head fields in `replication.proto`, two in `ContractMigrationOperation`; handbook pages `docs/contracts/MIGRATIONS.md`, `docs/operations/FOLLOWER-ADMINISTRATION.md`, `TROUBLESHOOTING.md`; CLI progress lines.
- **Could not verify by reading; builder must verify, and stop and report if false:** (1) the successor graph can be built with application admission and authoritative background writers held while the commit coordinator still journals acknowledgement rows; (2) the lease tracker of the new graph, and the multi-database path (`execute_multi_db_online_cutover`), admit the same ordering; (3) a follower whose stream ends at the source generation swap reopens without the 250 ms failure backoff (`replication_follower_worker.rs:6`); (4) follower stage commits are durable enough that a ready report survives a follower restart, and a stage that already applied the cutover before a kill is resumed or rebuilt, not corrupt; (5) a head reaches a follower on an otherwise idle stream; (6) a deposed primary holding an unheld C rejoins by the existing divergent-suffix path; (7) the readiness lag bound and the follower's final apply fit the hold target on both bench profiles.
- **Out of scope:** offline apply under quorum acknowledgement; a newly promoted primary serving state its own followers do not yet hold (all data, not only the contract); administration-sequence RPO on promotion receipts; any change to elections, leases or acknowledgement batching.
- **Open question 1:** Is the fail-closed window of decision 7 accepted, or must predecessor reads continue there (option 3's cost)?
- **Open question 2:** Should follower read gating (decision 11) ship in WP-953 or separately? It is severable.
- **Open question 3:** Should a promoted primary apply the same rule to a cutover it applied as a follower and never saw held?
- **Open question 4:** Is an unbounded wait for follower readiness right, or is a configured deadline that aborts wanted?
- **Open question 5:** Should offline apply get the same activation rule?
- **Open question 6:** Is roughly twice the present hold acceptable, or is option 5 required before release?

## Standing design tests

- **Interface safety:** no request, credential, configuration or operator control can activate an unheld cutover, skip readiness or withdraw a proposed cutover; the readiness report cannot satisfy the hold.
- **Scale:** one in-memory report per registered hold, one predicate evaluation per acknowledgement wake-up, the existing waiter and time bounds, and no scan.

## Checks

- `tests/storage_recovery/online_migration_cutover_promotion.rs` and `online_migration_cutover_matrix.rs` (real daemons, production-default durability, barriers, no sleeps): the eight obligations, with observation polled on every listed surface from before Prepare to after activation.
- Process-kill matrix at each edge of decisions 9 and 10 using the cutover fixture daemon and its probe points.
- Compatibility: regenerated public protocol fixtures for the four additive fields; unchanged sync-event, receipt and Changelog V3 vectors; a previous-release follower fixture for decision 15.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
