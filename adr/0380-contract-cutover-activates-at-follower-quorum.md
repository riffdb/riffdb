---
adr: "0380"
title: Contract Cutover Activates At Follower Quorum
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840; Amendment 1 accepted in session, 2026-11-30, exact text as it stands at 289e63bc0; Amendment 2 accepted in session, 2026-11-30, exact text as it stands at 0bce7b205; Amendment 3 accepted in session, 2026-12-02, exact text as it stands at f7ef7daf1'
requires: [ADR-0352, ADR-0337, ADR-0353, ADR-0387]
amends: [ADR-0352, ADR-0353]
supersedes: []
requirements: [MIG-022, MIG-023, MIG-024, REP-003, REP-004, REP-005, REP-006, REP-010, CQA-001, CQA-002, CQA-003, CQA-004, CQA-005, CQA-006, CQA-007, CQA-008, CQA-009, CQA-010, CQA-011, CQA-012, CQA-013, CQA-014, CQA-015, CQA-016, CQA-017]
packages: [WP-953, WP-958, WP-959, WP-960, WP-955, WP-1013]
# No deferred obligation: no proof exists before building. Each planned proof
# is a pending requirement CQA-001..CQA-017 owned by the package that was to
# deliver it, worded in
# docs/architecture/CONTRACT-CUTOVER-QUORUM-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the packages by the acceptance commit.
# Amendment 3's obligations were added at WP-1013 closure (item 9's proofs).
obligations:
  - id: OBL-0380-1
    package: WP-1013
    proof: a_slow_attempt_withdraws_and_retries_without_failing_a_parked_write
    says: Under local and quorum acknowledgement an attempt slowed before the commit point past its hold deadline is withdrawn with reason Deadline and sends no held notice, the writes parked behind it succeed on the predecessor, and a later attempt activates.
  - id: OBL-0380-2
    package: WP-1013
    proof: an_overrunning_committed_swap_delays_parked_writes_without_failing_them
    says: A swap slowed after Activating past the 3 s park ceiling fails no parked write, each succeeding on the successor, and a write whose own deadline passes while parked gets the deadline outcome.
  - id: OBL-0380-3
    package: WP-1013
    proof: a_crash_at_the_commit_point_resolves_to_withdrawal_or_completion
    says: The deadline check and the Activating write are one critical section; a process killed just before the write restarts Proposed and is withdrawn and retried, and one killed just after it completes the swap.
  - id: OBL-0380-4
    package: WP-1013
    proof: exhausted_attempts_pause_with_the_cause_in_status
    says: Ten consecutive attempts ended at their deadline pause the migration with the stage kept and last_withdrawal DEADLINE in status, no write fails meanwhile, and a resume starts a new count that cuts over.
review_triggers:
  - Any primary or follower surface answers under the successor before the activation threshold has durably prepared the cutover, live or after a restart or promotion.
  - The predecessor store is closed or renamed over before the durable activating phase, or any stage contains the cutover or loses its journal row before it.
  - Readiness, or any report not backed by a durable prepared marker, counts toward the hold; or a learner, a report not naming the primary's epoch, or fewer than every voter configuration in effect counts.
  - A voter configuration is appended, or a voter-removal barrier starts, between a proposal's start and its withdrawal or the quorum acknowledgement of C.
  - A withdrawal discards a stage, re-snapshots a follower, fails a parked request, or is acknowledged before the quorum holds its record.
  - A prepared marker ranks at or above a real transaction at the cutover sequence, or an older attempt at or above a newer one, at any comparison.
  - A service audit admitted during the freeze is lost, duplicated, or committed before the freeze ends.
  - A write is parked inside the commit coordinator, a worker meets the store flag instead of being held, or a read site honours the flag.
  - A node whose store is at the cutover answers any application request before the cutover is known held.
  - The predecessor store is opened as a source while the receipt is Activating, or a withdrawal or marker rule is stated against anything but the exact tail.
  - Any transaction of any kind commits on the primary's predecessor or source stage while a proposal is open, or a frame after P other than C is shipped after the held notice.
  - A mixed-version or mixed-order upgrade path is added for this protocol revision.
  - Any step before `Activating` runs past the hold deadline without ending the attempt, `Activating` is written after it, a parked write is refused at the park ceiling after `Activating`, or the retry bound, backoff or hold becomes configurable.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0380: Contract Cutover Activates At Follower Quorum

## Context

ADR-0352 cuts over on the primary alone: under the hold it stops the graph (`process_graph.rs:1890`), commits `ContractMigrationCutover` on its stage, renames the stage over the database and installs successor routes (`daemon_online_migration.rs:322`). Only then can a follower fetch the cutover, and a follower mid-backfill keeps it in memory while renewing its old position, which satisfies the lease. `tests/storage_recovery/online_migration_cutover_promotion.rs` shows a client observing the successor and a failover returning the predecessor. Maintainer decisions of 2026-11-21: the cutover completes at quorum; the predecessor serves until then; two-phase; no workarounds; breaking changes are allowed before 1.0.0 with no mixed-version handling, provided an offline upgrade keeps the data; a quorum outage during a proposal keeps the stage and retries; an accepted-loss promotion that drops a held cutover needs an explicit named flag; the readiness bound is measured.

This record amends ADR-0352 decision 1.4 (order of the final phase) and decision 2 (follower cutover), and ADR-0353 decision 3 with REP-010 (no negotiation across this protocol revision), without editing them. This revision builds on ADR-0387, accepted before it and not amended here (its annex 4.2 holds the prepared-cutover rank and the designee's drain, and 4.10 this record's rulings), which supersedes ADR-0358 and ADR-0366: there is no configured voter list, epoch vote, quorum fence certificate or hand-built lease; voters and learners are the Raft membership, changed by `riffdb cluster member`; a designation's epoch is the epoch base plus the Raft term of its own log id; and the acknowledgement mode, K and `auto_failover` are replicated policy, each designation's governing its epoch. A deployment without a control plane keeps registered followers and direct-fence promotion. Earlier drafts were corrected in review, several times because a premise taken from reading was false when probed. Every premise is listed under Consequences and marked **[P]** probe, **[R]** reading (file and line) or **[U]** unverified.

## Decision

1. **Terms.** *P* is the exact tail of the predecessor store (sequence and history hash) when writes are held; *C* is the cutover transaction bound to P as its predecessor, existing only as bytes until activation. Attempt *n* ends when the primary's store commits any transaction after P other than C, of any kind, control-only included: C's bytes embed P's sequence and hash, so nothing can be re-bound **[R]**. A *control-only* transaction moves no application frontier and is one that `verify_post_handoff_receipts_hold_or_fence_only_v3` admits: source hold, primary fence, clean close, dirty activation, or audit-only **[R]**; it ends an attempt like any other. A node is *prepared* for attempt *n* when its store tail is exactly P and it durably holds a marker with C for that attempt. *K* is the acknowledgement count of the primary's epoch: under an ADR-0387 control plane the K carried in that epoch's designation (annex 4.8), so a `cluster policy` change during a proposal changes nothing for it; without one, `required_followers`. The *counting sets*: under a control plane, each voter configuration in effect at the primary's epoch, as ADR-0387 releases count them (one configuration, each half of a joint one, and from the start of a voter-removal barrier the current and the new one, annex 4.4), each without the primary; learners never count. Without one, the registered followers. For a counting set S the *activation threshold* is T_S = `min(K + 1, |S|)`. A member's prepared or applied report counts only when it names the primary's epoch and was sent under ADR-0387's report lock with the member's vote mapping to that epoch (decision 8). *Held(C)*: for every counting set S, T_S distinct members of S are prepared for the current attempt or have applied C. A marker is not an acknowledgement of C. Guarantee: no application-facing surface of any node answers under the successor before Held(C) is known to that node, and no store or stage contains C before Held(C) or the designation of a node prepared for C.
2. **Readiness.** A follower whose stage has finished backfill and replayed every receipt through its acknowledged position reports `stage_ready_operation_id` on each stream open. A report lives for twice the source's stream idle limit and is renewed by every open of that hold. The primary proposes only when every counting set S has T_S members ready inside the lag bound and no membership change is in flight (decision 13). Readiness is consumed when the proposal starts and is never evidence for Held. The bound is measured in WP-958 (starting point 64 transactions, 8 MiB), not configured.
3. **Hold.** The existing `CutoverHoldGate` (`cutover_hold_gate.rs:89`), taken at transport before preparation and audit, gains a proposal mode: write-class operations, and audited operations whose answer waits for the quorum today, park (4,096 waiters, the proposal deadline); every other read passes. Class is a generated attribute of `ServiceOperationV1`, applied per operation on unary gRPC, multiplexed sessions, hosted MCP, HTTP ingress, administrative RPCs, consumer pull and acknowledgement, reactions and reimport. Release is paced to free coordinator capacity (today it releases all at once), so the 512 queue and 150 ms admission shed see no burst. Waiters proceed on the predecessor after a withdrawal and rebind to the successor after activation, as an idle consumer pull does (`cutover_rebind`).
4. **Writers outside the gate.** The saga worker, outbox worker, retention lane and columnar control are explicitly held before the freeze and resumed after it; each gains a hold and resume that leaves its state intact (none exists today; only shutdown does). Maintenance operations, which bypass admission, answer the typed retryable refusal while a proposal is open. A database with an active migration is not hibernated. `StreamChangelog` keeps skipping the gate.
5. **Nothing commits while a proposal is open.** Every one of the 35 attributions **[R]** is accounted for. Held by decisions 3 and 4: application, command admission and failure, saga (journaled as installation campaign), consumer, outbox, capability administration, export, catalog, query-module and reactive-module administration, index and storage migration. Service audit: decision 6. Held lanes: retention hold and prune, projection source maintenance (the retention lane drives it), validated-prefix checkpoint, columnar and vector control, V3 rotation and history reclamation. `ReplicationSourceHold`: hold rows do not advance (decision 8). `ContractMigrationBatch`: only this operation's withdrawal. `PrimaryFence` ends the attempt by design. `CleanClose` and `DirtyActivation` come only from closing and opening a source store; a live proposal does neither, and a graceful shutdown while `Proposed` withdraws first, so the withdrawal is the transaction after P and the clean close follows it. `V3Activation`, `FollowerApply`, `Promotion` and `RestoreAnchor` never commit on a live primary. P is read after the coordinator's journal is checkpointed, so no journaled frame lands after it **[U]**. As backstops the coordinator rejects, and a reversible store flag refuses at write sites only, any authoritative commit, never at the read sites that check `write_fenced`; reaching either is a request-scoped defect that never stops a lane or fails readiness. No audit path reaches the coordinator during the freeze.
6. **Audit.** Operations whose audit is quorum-held before the answer are parked by decision 3. Stream opens and stream terminal audits, whose audit today is committed locally and not quorum-held before the stream is served, append an intent with its coordinator timestamp to the proposal sidecar and sync it before the answer (at most 4,096 intents, 4 MiB; a full log refuses the open retryably). Intents commit as the first transactions after the withdrawal record or after C, in order and exactly once by identity, and on restart from `Proposed` or `Activating`. A synced intent has the durability of today's locally committed audit row.
7. **Compose.** With in-flight writes drained the driver replays the final delta and composes C. *Compose* builds C in a stage transaction, returns the encoded `AuthoritativeTransactionV3` and resulting position, and aborts; it does not clear the stage journal row. *Commit* clears the row and applies those bytes in one stage-local write with a prepared history advance, on a source stage and on a follower stage, reaching the same history position (logical identity, proven by probe on the source stage). The receipt becomes `Proposed` with attempt *n*, P, and C in the synced sidecar.
8. **Ship and prepare.** The source sends C's frame after the frames through P. A caught-up follower trial-applies C in an aborted stage transaction, then writes and syncs `online-prepared-v1` (magic `RDBOMPV1`, format 1: operation, lineage, epoch, attempt, P, C position and hash, C's bytes; at most 1 MiB), refusing if its persisted vote maps above the stream epoch (ADR-0387 decision 6a) or its store is not at P, and reports `prepared_cutover { attempt, C }` on a stream open. The marker is written, reported and read under ADR-0387's report lock as its annex 4.2 states, so it is part of the frozen frontier. A prepared member acts on a held notice (decision 10) only under that lock while its vote still maps to the marker's epoch; once the vote maps above it, the member commits C only as a frame streamed by a later designee, and only a designee commits C from a marker, in its drain (annex 4.2). If the trial fails it sends `prepare_refused { attempt, class }`, leaves readiness, discards its divergent stage and degrades health; the primary withdraws once and does not count it until it is ready again. During the freeze the source validates opens read-only against the stored hold and keeps flags in memory (the primary's lease comes from ADR-0387's heartbeats, not from opens); hold rows do not advance.
9. **Rank.** The prepared-cutover rank and its single comparison are ADR-0387's (decision 6(b)–(c), annex 4.2, CPC-004): prepared for attempt *n* at P ranks above P and any lower attempt and below any transaction at `P + 1`, control-only ones included. This record sets the rank from the marker of decision 8 and from the primary's sidecar while `Proposed` or `Activating` with its tail at P. The epoch vote, its comparison sites and `QuorumFenceCertificateV1` are removed by ADR-0387 and gain nothing here.
10. **Activate.** On Held(C) the primary durably writes `Activating`, sends `cutover_held { attempt, C }` on every open stream, ships no further frame, then stops the graph, commits C on the stage, renames, opens the successor, commits the audit intents, marks `Complete`, installs routes, resumes the workers and releases the gate. Closing the predecessor commits its clean close after P (`process_graph.rs:2117` **[R]**); the transport is already shut (`daemon_online_migration.rs:168` **[R]**), so it is never shipped, and the rename discards it. Reads close only for this swap. A prepared follower that receives the notice (on its stream or its next open, retried without backoff) and passes decision 8's vote check commits C on its stage, renames, reopens, replays its projections on the successor, deletes the marker, and only then acknowledges C.
11. **Deadline.** The proposal deadline is the park ceiling minus the measured swap budget, and at most `quorum_ack_timeout_ms`. "Writes do not fail because of a proposal" means: not beyond a client's own deadline and the waiter cap.
12. **Withdraw and retry.** At the deadline, on a prepare refusal, or on pause or abort, with the receipt still `Proposed`, the primary clears the store flag and commits the withdrawal as its next transaction: the operation's sync row (key tag `0x68`, attribution `ContractMigrationBatch`, as Prepare and Abort are written) is rewritten as sync event format 2, the Prepare plus `withdrawn_attempt = n`. No new attribution or key is needed. On the live path that transaction is the one after P. After a restart it is not: every activation of a source store, clean or dirty, commits a `DirtyActivation` transaction, sometimes after a start-up validated-prefix checkpoint (`store.rs:1334`, `startup.rs:1775-1793` **[R]**; three reopens moved the tail by three or four control transactions **[P]**), and that transaction has already ended the attempt under decision 1. The withdrawal therefore has no position precondition; it requires only that the receipt is `Proposed`, or `CatchingUp` with an attempt above the row's `withdrawn_attempt`, and it commits before the receipt changes, before the intents, before the workers resume and before the gate releases (release waits for its local commit, not its quorum). Since some transaction always follows P, two attempts never share P. A follower that applies any transaction after P other than C deletes its marker; every stage is still at P and catches up. Pause, resume and abort already wait for the quorum on the tail (`lifecycle_service.rs:2301-2339`), which under a control plane is ADR-0387's release rule in every configuration, so success means the withdrawal is in every later designee's history (annex section 5) and outranks every stale marker. Retries wait for readiness and a backoff from 1 s to 60 s, unbounded, shown as `proposal_attempts` and the last reason. Abort then discards as today.
13. **Intersection and races.** With N voters in a configuration, the primary included, ADR-0387 decision 8 keeps K >= ceil(N/2) − 1, so T_S >= min(ceil(N/2), N − 1) and meets every majority of that configuration. A designation after Held(C) reads reports from a majority of every configuration in effect, so one report is prepared for the held attempt or has applied C, and by decision 9 the designee is prepared or beyond (annex section 5's argument, with the marker for the commit). *Membership* (maintainer, 2026-11-22; ADR-0387 annex 4.10). A proposal starts only when the membership is one configuration with no barrier, joint phase or learner promotion pending; retries wait for one in flight. From a proposal's start until its withdrawal commits or C is quorum-acknowledged under ADR-0387's release rule, the primary appends no voter configuration and starts no barrier: a membership command that would do so withdraws a `Proposed` attempt as pause does, and while `Activating` waits for C's acknowledgement (bounded by the swap budget plus the quorum acknowledgement timeout), then proceeds. Learner changes are unrestricted. *Designation.* The primary writes `Proposed` and `Activating` only under the report lock while its vote maps to its epoch (annex 4.2), and `Activating` only once Held(C) is known. A designation that ends the primary's admission while `Proposed` ends the attempt there: the node neither withdraws nor activates, its parked requests are answered as admission loss answers them, and the designee's rank decides (decision 14). While `Activating`, Held(C) held under the primary's epoch, so every later designee holds or is prepared for C; the old primary, whose vote has moved, commits C only as a frame streamed by that designee (annex 4.2) and re-attaches as a prefix. A `Continue` re-designation of the proposing primary ranks it prepared, so it carries C forward by decision 14 instead of withdrawing (maintainer, 2026-11-22; annex 4.10). *Switchover* (`cluster switchover` and `DemotePrimaryToFollower`) answers a typed retryable refusal while `Proposed` and completes the swap first while `Activating`. Without a control plane only direct-fence promotion exists, under the same switchover rule. Local acknowledgement or no replication: Held(C) is immediate and nothing is proposed.
14. **A node at C.** A node whose store contains C and whose marker is still present does not know C is held and answers no application request, reads included. It learns it by a held notice, acted on only under decision 8's vote check, or as primary when `min(K, |S|)` members of every counting set S of its own epoch are prepared or have applied C under that epoch (a marker counts there without stage readiness). An attached follower commits no lifecycle transaction when it opens (`follower_lifecycle.rs:46` **[R]**, **[P]**), so a prepared follower that restarts is still exactly at P. A deposed primary discards its source stage, sidecar and proposal receipt (unreplicated audit intents are lost as a deposed primary's locally committed audit rows are) and re-attaches by ADR-0387 decision 10: a prefix of the designee's lineage resumes and receives C as any lagging follower does (ADR-0352 decision 2), and a control-only tail beyond P (a dirty activation after a crash, a fence) is a suffix that decision 10 truncates. Without a control plane the existing post-handoff check (`daemon_demotion.rs:279` **[R]**) applies and any other divergence is re-bootstrapped as today. A designee whose report ranks prepared commits C from its marker (the former primary, from its sidecar) as ADR-0387's drain before its designation is appended (decision 6(a), annex 4.2, CPC-006), renames and reopens. It designates at C, in the order C, promotion anchor (`Fork`, or `Continue` for the proposing primary), then the ADR-0379 retirement record last. Without a control plane a prepared direct-fence promotion target does the same before promoting. Because activation needed T_S = K + 1 wherever K + 1 <= |S|, a single failure leaves K prepared members and the wait is one round. A node killed between its rename and a durable designation restarts as a silent follower at C. If the designee's lineage lacks C, no designation counted Held(C) and C was never quorum-acknowledged: the node reports the typed finding `unheld_cutover_abandoned`, and its suffix from P is truncated by ADR-0387 decision 10 through the sibling-store path **[U: that a cutover is never inverted in place]**, or, without a control plane, it is re-bootstrapped from the primary; it never serves. A node that holds a marker but cannot commit C stays closed with a typed finding.
15. **Accepted loss.** Under a control plane a quorum epoch admits only the designee, which decision 13 shows holds or is prepared for every held cutover, so no flag exists there; `cluster promote --accept-loss`, allowed only outside quorum epochs where nothing is proposed, records any cutover it drops in the receipt fields below. Without a control plane, `PrimaryFenceSourceEvidenceV2` adds the fenced primary's latest held cutover. A promotion whose target has neither applied nor prepared it is refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless `PromoteFollowerRequest.accept_cutover_loss_operation_id = 7` names it (CLI `--accept-cutover-loss <operation-id>` on the promote command). The receipt gains `dropped_cutover_operation_id = 11` and the candidate hash; the promotion audit and `RDB-LOG-0306` record the same.
16. **Restart.** Primary, receipt `Proposed`: the predecessor opens as usual, which ends the attempt, and decision 12 commits the withdrawal with the stage kept, under a control plane once the node is designated again (if another node is designated first, decision 14's deposed primary applies). The stage opens through `RedbStore::open_with_commit_profile` (`online_migration.rs:325`), not a start-up activation path, so it commits no lifecycle transaction of its own **[R]**, and its catch-up advances its history by every predecessor receipt, control-only ones included (`migration_delta_stage.rs:793-808` **[R]**), so it follows the predecessor past P. Receipt `Activating`: start-up resolves the cutover from the receipt, sidecar and stage files before the predecessor store is opened as a source, and never opens it: the standing function reports whether the stage tail is P with its journal row (commit C, then rename, only while its vote, read under the report lock, maps to its epoch; otherwise the stage stays at P and C arrives as a frame from the designee, annex 4.2) or C without it (rename), then the successor opens, commits the intents once it admits writes, and serves under ADR-0387 decision 5 (without a control plane, the ordinary start-up rule); if another node is designated, the designee holds C (decision 13) and this node re-attaches as a prefix. A stage that holds C does not open as a stage (its active catalog is the successor); `online_source_stage_standing` and `online_follower_stage_standing` read where it stands instead. Published `CuttingOver` completes as today. Follower: a marker beside a stage at P re-reports; a stage standing at the marker's C is renamed; a store at C with a marker is decision 14.
17. **Controls and status.** Status, pause, resume, abort and `FenceReplicationPrimary` bypass the gate. Online phases gain `PROPOSED = 9`, `ACTIVATING = 10`; the operation gains `followers_stage_ready = 18`, `followers_prepared = 19`, `followers_required = 20`, `proposal_attempts = 21`, `last_withdrawal = 22`.
18. **Encodings.** Receipt `RDBOMRV1` format 2; proposal sidecar `RDBOMXV1` with audit intents; prepared marker `RDBOMPV1`; stage format sidecar `RDBOMFV1`; held-cutover fence evidence `RDBOMHV1` (the V2 evidence is a new envelope, not a revision of V1 bytes); sync event format 2; the prepared rank is a field of ADR-0387's frontier report from its first revision (WP-982), not an encoding of this record; the prepare refusal class names a vote above the stream epoch (wire value 2), never a promised epoch; promotion receipt and audit revisions; `StreamChangelogRequest` fields 15 to 18 (`stage_ready_operation_id`, `prepared_cutover`, `replication_protocol` = 2, `prepare_refused`); response item `cutover_held = 8` and `replication_protocol = 9`. Cutover and Abort rows, Changelog V3 frames, attributions and hold rows keep their bytes.
19. **Upgrade (WP-960).** The only supported upgrade across this revision is offline: stop every node, with no contract migration in flight; replace the binary on every node; start the nodes. Mixed-version and mixed-order upgrades are not supported, and nothing is built for them. This record adds no store rewrite: the new receipt, sidecar and marker formats are written only by migrations started on the new binary, and Prepare, Cutover and Abort rows, Changelog V3 frames and attributions keep their bytes. As safety nets only, never as an upgrade path: a source refuses a request without protocol 2 with the existing `UNSUPPORTED_FORMAT`, and a follower fuses with a typed health finding on a first response without it. At the format preflight, before anything changes, the new binary refuses a store whose format 1 receipt is `Snapshotting`, `Backfilling`, `Paused`, `CatchingUp` or unpublished `CuttingOver`, with a typed error naming the operation and the remedy: `riffdb migrate abort --offline`, run by the new binary, marks that receipt aborted and removes the stage without opening the store for writing, and the next start replaces the Prepare with an Abort through the existing reconcile (`9c6f9c4ca`). A published format 1 `CuttingOver` completes as today. A follower discards an old-format stage. ADR-0387 decision 14's migration (`cluster init`, bootstrap, `member add`) follows that procedure with no migration in flight. If ADR-0384's catalog cut ships in the same release, its stop-everything procedure and follower re-bootstrap govern, and its conversion refuses such a store before converting; for a catalog V2 store the old binary runs the abort or the completion, and the 0.3.0 binary does not handle an old-format migration (ADR-0384 decisions 8 and 18).
20. **Offline apply (WP-955).** After publication no application request is admitted until `min(K, |S|)` members of every counting set S hold the cutover under the primary's epoch.
21. **Unchanged.** C's content and position, serving window, pending-admission and retired-version checks, shims, Gate A/B/C, projection and columnar rebinding in the stage, retention pins, renewals as liveness for a follower still in backfill.
22. **SPEC wording.** The acceptance commit installs, verbatim and after ADR-0384's and ADR-0387's SPEC edits, the five passages of the annex's section 2, in this order: `MIG-022`'s final sentence replaced; `MIG-023` replaced whole (readiness, the prepared marker, the counting sets and threshold, the held notice under the vote check, and the withdrawal); `REP-005`, as ADR-0387 replaces it, appended with decisions 14 and 15; `REP-006`, as ADR-0387 replaces it, appended with the activation rule; and `REP-010`, as ADR-0384 replaces it, appended with the protocol-revision refusal.
23. **Requirements and acceptance.** This record keeps no deferred obligation, because no proof exists at acceptance. Each planned proof is a pending requirement owned by the package that builds it: `CQA-001` and `CQA-002` by WP-953, `CQA-003` to `CQA-009` by WP-958, `CQA-010` to `CQA-015` by WP-959, `CQA-016` by WP-960 and `CQA-017` by WP-955, with wording, owners and planned proof names in `docs/architecture/CONTRACT-CUTOVER-QUORUM-PENDING-REQUIREMENTS.md`, whose text at the accepted revision is part of this record. The acceptance commit, after ADR-0387's, follows that annex's mechanics: it registers `CQA-*` in SPEC Appendix E and adds the identifiers to `SPEC.md` section 4.8 with that wording, to `requirements` here and to each owning package's `requirements`; until then none of them appears in any of those files. It also installs decision 22's SPEC text, as that annex's section 2 gives it. A package cannot close without a `req:` tag for each identifier it owns on a public-boundary test or a script `./scripts/ci-all` runs.

### Amendment 1: a primary fence commits with its own audit (accepted 2026-11-30)

WP-958 found that the decision 5 backstops refuse a primary fence's own
`Started` and terminal service-audit rows while `Proposed`, so the fence that
decision 5 says "ends the attempt by design" and decision 17 lets bypass the
gate fails with `StorageUnavailable`. Decision 5's last sentence, "No audit
path reaches the coordinator during the freeze", was written about the
operations the freeze holds.

1. **The fence is admitted whole.** While `Proposed`, the coordinator and the
   store flag admit a `FenceReplicationPrimary` operation's own service-audit
   rows and its `PrimaryFence` transaction, and nothing else the backstops
   refuse today. Its first commit after P ends the attempt under decision 1;
   the node then neither withdraws nor activates, as decision 13 states for a
   designation that ends admission, and clears both backstops.
2. **Reading of decision 5.** "No audit path reaches the coordinator during the
   freeze" applies to the operations decisions 3 to 6 hold or defer. A fence's
   audit is part of the fence, which decision 5 already accounts for.
3. **While `Activating`** nothing changes: Held(C) is known, and the backstops
   keep refusing every commit other than C until the swap.
4. **Proof.** WP-958: a fence committed while `Proposed` returns success with
   its audit rows committed after P, the attempt ends fenced with no
   withdrawal, and both backstops are cleared
   (`proposal_driver` and `quorum_proposal` fence tests).

### Amendment 2: the measured cutover bounds (accepted 2026-11-30)

WP-958 measured the decision 2 and 11 bounds under CQA-009, on a development
workstation (AMD Ryzen 9 7950X, consumer NVMe, debug build) and on the C3D
bench profile (8 vCPU AMD EPYC 9B14, GCP pd-balanced, release build), both
under Group durability with one continuous writer, 16 runs on C3D. The
maintainer ruled on 2026-11-30 that the C3D profile alone is the bench
profile: N1 is retired and E2 is not needed. The evidence and the derivation
rule are `release/evidence/wp-958/cutover-write-park.json`, checked by
`scripts/check-cutover-write-park-evidence`.

1. **Readiness lag (decision 2).** The bound is 400 changelog transactions and
   8 MiB of frames: twice the largest lag measured on either profile (195
   transactions and 0.67 MiB, on C3D), rounded up to a multiple of 16, with the
   byte bound at its 8 MiB floor.
2. **Swap budget and deadline (decision 11).** The swap budget is 1,550 ms:
   twice the largest measured hold-to-release swap (626.6 ms, on the
   workstation's debug build; C3D's largest is 125.6 ms), rounded up to 50 ms,
   plus the 250 ms held-notice delivery budget. The proposal deadline is
   therefore 1,450 ms of the 3 s park ceiling, and at most
   `quorum_ack_timeout_ms`. On C3D every parked write was answered within
   206.9 ms, and a 4,096-intent audit drain took at most 126.9 ms.
3. **Requirement.** The acceptance commit restates `CQA-009` in the annex:
   "measured on both bench profiles" becomes "measured on the C3D bench
   profile".

### Amendment 3: an attempt that cannot swap within the hold withdraws (accepted 2026-12-02)

WP-1009 found on 2026-12-02 that on a heavily loaded host (load average 15 to
45) parked writes failed with `StorageUnavailable` during a local-acknowledgement
cutover, at 974036f75 and 929b1c717 as well: the swap ended 5 to 6.5 s after
the proposal opened, past the 3 s park ceiling, while the drain took under
10 ms. Reading **[R]**: decision 11's deadline starts only when the quorum wait
starts, after the final replay and compose, and is not applied under local
acknowledgement (`daemon_online_migration.rs`, `settle_on_live_predecessor`);
after three deferrals the drain runs under the whole 3 s ceiling
(`MAX_DEFERRED_CUTOVER_ATTEMPTS`, `online_migration_driver.rs:34`); and the
catch-up worker closes the source stage (`:569`) so the cutover reopens it under
the hold (`open_stage_or_fail_closed`, about 340 ms per open measured earlier).
Hold to proposal is the largest measured share of the swap (C3D at most 68.7 of
125.6 ms; workstation 405.5 of 626.6 ms; `release/evidence/wp-958/cutover-write-park.json`).
Which step took the time on the loaded host is **[U]**. Maintainer decision,
2026-12-02: abort and retry, as gh-ost's cut-over lock timeout does; a write
never fails because of a cutover.

1. **One hold deadline.** Every attempt, under any acknowledgement mode, has one deadline D: the instant the gate enters proposal mode, plus the 3 s park ceiling, minus the swap budget (1,550 ms, Amendment 2). Every write parks at or after that instant, so D leaves each one the whole swap budget. The drain, the final replay, compose and the quorum wait (also bounded by `quorum_ack_timeout_ms` from its start) each stop at D. This D is decision 11's deadline; the 250 ms convergence budget and the escalation to the full ceiling after three deferrals are removed.
2. **Before the hold.** The catch-up worker hands its open source stage to the cutover instead of closing it, so the hold opens with the stage open and within the readiness bound; a pause or abort in between closes it as the worker does today. P is still read after the journal checkpoint under the hold (decision 5).
3. **Commit point: `Activating`.** The primary writes `Activating` only if D has not passed, checked in the critical section that already checks for a pause or abort and seals the store, under the receipt lock (`activate_held_cutover`, `seal_for_held_cutover`). Until that write the attempt ends cleanly: before `Proposed` nothing is durable and the receipt stays `CatchingUp`; from `Proposed` decision 12 withdraws it with reason `Deadline`, and the parked writes proceed on the predecessor once the withdrawal commits locally. From `Activating` the swap is committed and finishes (decisions 10 and 16): held notice, quiesce, commit C, close the predecessor, rename, open and build the successor, intents, `Complete`, routes, paced release. The swap budget now bounds that phase alone, which Amendment 2's value, measured from hold to release, over-covers. Once `Activating` is durable the park ceiling no longer applies: parked writes wait for the release, as writes blocked behind gh-ost's rename do, so a committed swap that overruns 3 s delays them and refuses none. The committed phase is sized by the swap budget, and each request's own deadline is the backstop: a waiter whose deadline passes gets the existing deadline outcome. A swap that fails, rather than overruns, stops the node as today.
4. **Crash at the commit point.** The check and the `Activating` write are one critical section, so a crash leaves `Proposed` (start-up withdraws, decision 16, and the cutover retries) or `Activating` (start-up completes it); a crash before `Proposed` leaves nothing to resolve.
5. **Followers.** The held notice is sent only after `Activating` (decision 10), so an attempt ended at D sent none. Followers delete their prepared markers when they apply the withdrawal (decision 12) and report readiness again; the retry waits for readiness, and decision 13's membership freeze ends with the withdrawal as today.
6. **Retry and stall.** An attempt ended at D, by a prepare refusal or as superseded, before or after `Proposed`, retries after decision 12's backoff (1 s doubling to 60 s). After 10 consecutive such attempts (about four minutes) the driver pauses the migration as `riffdb migrate pause` does, keeping the stage, with `last_withdrawal` set to the last cause; status shows `PAUSED`, `proposal_attempts` and `last_withdrawal`, and `riffdb migrate resume` starts a new count. The count is held in memory and restarts with the process. Nothing is configurable: the bound, backoff, ceiling and budget are constants. This item replaces decision 12's "unbounded".
7. **SPEC.** The acceptance commit replaces, in `MIG-022`, "(at most 4,096 waiters, the park ceiling before retryable `StorageUnavailable`)" with "(at most 4,096 waiters, the park ceiling before retryable `StorageUnavailable` until the cutover activates, then the request's own deadline)", and "a proposal that is not prepared in time MUST be withdrawn with every stage retained and proposed again" with "an attempt that is not prepared, or cannot begin its swap with the swap budget left of the park ceiling, MUST be withdrawn before it activates, with every stage retained, and proposed again after a backoff; after ten consecutive such attempts the migration MUST pause with the cause in its status".
8. **Interface safety.** No application, CLI, MCP, SDK or configuration surface changes. No caller can extend the hold, activate past D, withdraw after `Activating`, or change the bound; pause and resume remain the only controls. A writer parks at most once per attempt: within the ceiling while the attempt can still end, and after `Activating` until the release or its own deadline. No write is refused because of a cutover; the waiter cap of 4,096 still bounds the park.
9. **Proofs (WP-1013).** Real daemons under production durability, written first and RED on main, in `tests/storage_recovery/online_cutover_hold_deadline.rs`: `a_slow_attempt_withdraws_and_retries_without_failing_a_parked_write` (a test-fixtures delay before the commit point on the first two attempts, under local and quorum acknowledgement: no write fails, two `Deadline` withdrawals, the follower's markers deleted, then activation); `an_overrunning_committed_swap_delays_parked_writes_without_failing_them` (a test-fixtures delay after `Activating` pushes the swap past 3 s: every parked write succeeds on the successor, and one whose own deadline passes gets the deadline outcome); `a_crash_at_the_commit_point_resolves_to_withdrawal_or_completion` (a process kill just before and just after the `Activating` write); `exhausted_attempts_pause_with_the_cause_in_status` (a persistent delay: ten attempts, then `PAUSED` with `last_withdrawal = DEADLINE` and no failed write; resume cuts over once it is lifted). **[U] Verify first, stop if false:** under the WP-1009 load the committed phase stays within 1,550 ms once the stage opens before the hold.

### Amendment 4: authenticate, then park (proposed 2026-12-05; exact text not yet accepted)

The review of ADR-0391 Amendment 1 at 0a21c7e78 found that the cutover gate
admits before authentication. **[R]** On gRPC the transport takes the
`CutoverHoldGate` permit, and parks, before `pre_admit_http_request`
authenticates (`server.rs`, the inbound `call`). Hosted MCP and HTTP ingress
park in the gate's FIFO as a read before they authenticate
(`wait_for_authentication`, item 3 of Amendment 3). An anonymous caller
therefore sees a cutover by timing, and its parked requests take the
`CUTOVER_HOLD_MAX_WAITERS` slots (4,096). Once those are full, every
authenticated write gets `StorageUnavailable`, which breaks "a write never
fails because of a cutover". Maintainer decision, 2026-12-05: authenticate,
then park.

1. **Order.** On every surface the gate covers, a request selects its
   database, authenticates against that database's security context, and only
   then takes a gate permit. Surfaces: unary and streaming gRPC, multiplexed
   sessions, hosted MCP, HTTP ingress, administrative RPCs, consumer pull and
   acknowledgement, reactions and reimport. A caller that fails authentication
   gets ADR-0391 Amendment 1's answer at once: `UNAUTHENTICATED`, the
   `riffdb.app.v1` `AuthorizationDenied` envelope, or `401`. It never parks
   and never holds a waiter slot. Only an authenticated caller parks, and the
   principal it was authenticated as is the one admitted after release.
2. **The security context is unchanged across the swap.** The capability facts
   a credential is checked against are the same before and after activation,
   because capability writes are write-class and park. The digest keys are
   per process. While the predecessor is open (proposal mode, before
   `Activating`), authentication reads them there. In the committed phase the
   predecessor is closed and the successor is not yet installed, so for that
   window there is nothing to read them from. A request arriving then waits
   for the successor's routes to be installed, then authenticates, then takes
   its permit. The wait is bounded by the swap budget, by the request's own
   deadline and, before a connection is authenticated, by its pre-authentication
   deadline (Amendment 3 item 3). It takes no waiter slot. Listener bounds and
   the per-peer pre-authentication rate limit bound how many requests can wait
   this way. An anonymous caller can therefore see a committed swap of at most
   the swap budget by timing. It cannot fill the waiter slots or fail an
   authenticated write.
3. **Routes that skip the gate.** `StreamChangelog`, `PromoteFollower` and
   `DemotePrimaryToFollower` bypass the gate at the transport (decision 3).
   They also authenticate first. In the swap window they wait as item 2
   describes, and only an authenticated caller gets their `StorageUnavailable`.
4. **Database aliases are not secret.** A caller may infer from timing that an
   alias exists, the same way it can infer a hostname. Answers stay identical
   (ADR-0391 Amendment 1, decision 5). No dummy lookup is added, and `MDB-005`
   is unchanged.
5. **SPEC.** In `MIG-022`, the acceptance commit replaces "behind the bounded
   `CutoverHoldGate` (at most 4,096 waiters," with "behind the bounded
   `CutoverHoldGate`, which admits and parks only a request already
   authenticated against the database (at most 4,096 waiters,".
6. **Interface safety.** No field, flag or configuration is added, and no
   caller can choose the order. The waiter bound now limits authenticated
   callers only, and an anonymous caller can neither take nor exhaust it.
7. **Proofs.** All run on real daemons under production durability, are
   written first, and must be RED on main. They are tagged `MIG-022, NET-008`
   in `tests/storage_recovery/online_cutover_hold_deadline.rs`.
   - `an_anonymous_caller_neither_parks_nor_holds_a_waiter_slot_during_a_cutover`:
     a cutover is held open by the test-fixtures delay before the commit
     point. Anonymous and unissued-credential writes on gRPC, a
     `riffdb.app.v1` RPC, REST and hosted MCP are answered before the
     release, with their Amendment 1 answers. The gate's waiter count stays
     zero. With the waiter bound lowered to 4 through test fixtures, 16
     anonymous writes leave an authenticated write parked, and that write
     then succeeds.
   - `a_request_in_the_committed_swap_authenticates_after_the_successor_installs`:
     the test-fixtures delay after `Activating` holds the swap open. An
     authenticated write succeeds on the successor. An anonymous one gets
     `UNAUTHENTICATED` after the install without holding a waiter slot.
     `StreamChangelog`, `PromoteFollower` and `DemotePrimaryToFollower`
     without a credential answer `UNAUTHENTICATED`, not `StorageUnavailable`.

## Options considered

1. **Swap last, C as bytes, hold at the existing transport gate:** chosen.
2. **Park in the coordinator, or let workers meet a store flag:** rejected; activation rejects the coordinator queue, and the retention lane stops for the life of the process on a storage error.
3. **Commit C on stages at prepare with a savepoint:** rejected; every stage needs a durable rollback.
4. **Serve predecessor reads on a node at an unheld C:** rejected; the old primary may have activated.
5. **A separate withdrawn record with its own attribution:** rejected; attributions are a closed set per catalog version and the sync row already carries the fact.
6. **Replicate audit intents before answering a stream open:** rejected; no channel exists during the freeze, and today's stream audit is not quorum-held either.
7. **Carry the cutover or the prepared count in the Raft log:** rejected; ADR-0387 keeps every changelog frame out of it, and the frontier report already orders designation.
8. **Freeze membership for the whole migration:** rejected; replacing a dead voter would wait for a long backfill. The freeze covers only a proposal.

## Consequences

- An observed successor is never lost or retracted by a designation, switchover, membership change or double failover; reads close only for the local swap; a failed proposal costs one bounded park.
- A cutover needs K + 1 ready members (or all of them); a node at an abandoned C is re-bootstrapped.
- **Premises [P] probe.** A source reopen after a kill commits `DirtyActivation` and three reopens moved the tail from 91 to 94 or 95 (WP-953 builder). A source open, clean close and clean consumption each commit one control transaction and an attached follower's activation commits none (existing lifecycle unit tests, run for the previous revision). A stage holding C does not open as a stage (builder). Compose then commit reproduces the receipt on a source stage, by logical identity, and an audit intent commits later with its original timestamp (reviewer).
- **Premises [R] reading, checked in this revision.** The one `DirtyActivation` writer runs on every source activation, is called only from the two start-up activation paths and returns early for an attached follower (`store.rs:1334-1414`, `startup.rs:1790`, `startup_v3_activation.rs:57`, `follower_lifecycle.rs:46`). Lifecycle receipts bind predecessor sequence and prior hash (`store_changelog_lifecycle.rs:49-53`), and a follower stage applies C only on a tail equal to C's predecessor (`migration_delta_stage.rs:353-384`). Stage catch-up advances per receipt (`:793-808`); stages open outside start-up (`online_migration.rs:325`, `:376`). The control-only classifier and its rejoin use (`shared_ports.rs:124-210`, `daemon_demotion.rs:279`). Today's cutover shuts transport before quiesce, gracefully closes the predecessor after finalising, and closes the stage after C (`daemon_online_migration.rs:168`, `process_graph.rs:2117`, `online_migration_driver.rs:770`). 35 attributions (`receipt.rs:85`). The epoch-vote rank (`replication_quorum.rs:87`) and the certificate (`replication_primary_fence_evidence.rs:70`) are what ADR-0387 removes, so the rank lives only in its frontier report; pause, resume and abort wait for the current changelog quorum (`lifecycle_service.rs:2301-2339`); the hold gate exists with 4,096 waiters (`cutover_hold_gate.rs:89`).
- **Premises [R] reading, from earlier revisions and not re-checked here.** Quiesce is destructive; coordinator shutdown rejects queued work; stage commits are synced per commit; the journal row is cleared in its own transaction today; acknowledgements are refused on a fenced store and stream opens are audited; heads ride only on frames; the handshake digest is the storage catalog; Prepare and Abort are written under `ContractMigrationBatch`; hibernating routes return no permit.
- **False and redesigned.** Workers tolerating the flag; a new service gate; outbox parking; a withdrawal at exactly `P + 1` after a restart; a stage at C reopening as a stage.
- **[U] Verify first, stop if false.** WP-953: commit on a follower stage through a storage-level follower harness the package creates; a sync-row rewrite outside a batch. WP-958: P read after the journal checkpoint, with no journaled frame after it; each held lane (and the registration, archive, exact, projection and scrub workers today's quiesce stops) commits nothing while held; a live proposal never gracefully closes the source stage, or that close adds nothing to the stage's history; start-up finishes an `Activating` cutover before any source open of the predecessor; paced release; the terminal stream audit after coordinator shutdown; hibernation refusal; stream audit not quorum-held before serving; hold and resume of each worker; an operation class for every `ServiceOperationV1`. WP-959: ADR-0387's U11 (the drain before the designation entry) holds, which WP-980 and WP-983 prove; a deposed primary at a source stage discards its proposal state and resumes as a prefix; a follower's start-up commits no validated-prefix receipt; follower live projection rows on the stage commit of C; a prune frame during stage catch-up; divergence detection for a node at an unheld C. WP-960: refusal ordering before any format mutation, and before ADR-0384's conversion if both ship together.
- **Dependency, not designed here:** the protocol assumes a stage converges under continuous writes with projections present. A stage with a rebuilt projection plus catch-up deltas is reported not to converge today (the rebuild runs at the fixed snapshot frontier and refuses after a later application commit, `RDB-M111`); a separate builder is confirming it on a real daemon, and WP-958 depends on its repair.
- **Out of scope:** a promoted primary serving data its followers do not yet hold (beyond the contract); ADR-0387's election, lease, membership and transfer mechanics; acknowledgement batching; projection recovery (no dependence on a recovery base).

## Standing design tests

- **Interface safety:** no request, credential, configuration or control activates an unheld cutover, skips readiness, tunes a bound, or withdraws after `Activating`; dropping a held cutover needs the flag naming it.
- **Scale:** one report and one flag per hold, one marker of at most 1 MiB per stage, 4,096 waiters, 4,096 audit intents, no scan.

## Checks

- WP-953: storage-boundary harness tests with a process kill at each new durable edge (`tests/storage_recovery/online_cutover_compose_commit.rs`); its two requirements, `CQA-001` and `CQA-002`, are proven there, not on real daemons.
- WP-958, WP-959, WP-960, WP-955: real-daemon tests under `tests/storage_recovery/` (production-default durability, barriers, no sleeps), with readers, writers, consumers, sagas and outbox running throughout.
- Process-kill matrices for decisions 12, 14 and 16; double failover; switchover, member add, remove and replace, transfer and re-attachment during each phase, at N = 3 voters plus a learner; repeated withdrawal on an idle and a loaded database; no-control-plane and local configurations.
- Frozen vectors for every encoding of decision 18; old-binary fixtures for the handshake refusals and an in-flight format 1 receipt in each phase; a stop-all offline upgrade of a quiescent cluster.
- `scripts/check-cutover-write-park-evidence`, `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
