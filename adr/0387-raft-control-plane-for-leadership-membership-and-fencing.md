---
adr: "0387"
title: Raft Control Plane For Leadership Membership And Fencing
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840; the Consequences bullet on unaudited control RPCs accepted in session, 2026-12-02, exact text as it stands at 3be8176f8; Amendment 1 accepted in session, 2026-12-02, exact text as it stands at 5db490ea4; Amendment 2 accepted in session, 2026-12-03, exact text as it stands at 1cdcbaadd on the WP-984 branch; Amendment 3 accepted in session, 2026-12-03, exact text as it stands at 0ef3e4a16; Amendment 4 accepted in session, 2026-12-03, exact text as it stands at 722d792c3; Amendments 5 and 6 accepted in session, 2026-12-04, exact text as it stands at 15321ed63 and 77585f6ef; Amendment 7 accepted in session, 2026-12-04, exact text as it stands at 683d69dd0 on the WP-984 branch; Amendment 8 accepted in session, 2026-12-05, exact text as it stands at 006a67405; Amendment 9 accepted in session, 2026-12-06, exact text as it stands at 7954dda09; Amendment 10 accepted in session, 2026-12-14'
requires: [ADR-0072, ADR-0093, ADR-0178, ADR-0337, ADR-0353, ADR-0358, ADR-0366, ADR-0374, ADR-0375, ADR-0376, ADR-0384]
amends: [ADR-0093, ADR-0178, ADR-0337, ADR-0353, ADR-0374, ADR-0375, ADR-0376]
supersedes: [ADR-0358, ADR-0366]
requirements: [REP-001, REP-003, REP-005, REP-006, REP-011, CPC-001, CPC-002, CPC-003, CPC-004, CPC-005, CPC-006, CPC-007, CPC-008, CPC-009, CPC-010, CPC-011, CPC-012, CPC-013, CPC-014, CPC-015, CPC-016, CPC-017, CPC-018, CPC-019, CPC-020]
packages: [WP-980, WP-981, WP-982, WP-983, WP-984, WP-985, WP-987, WP-1025]
# No deferred obligation: no proof exists before building. Each proof is a
# pending requirement CPC-001..CPC-020 owned by one package, worded in
# docs/architecture/CONTROL-PLANE-CONSENSUS-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the packages by the acceptance commit.
# Amendment 1's, 2's, 5's, 6's, 7's, 8's and 9's proofs, listed in their
# items 9, 10, 7, 6, 6, 8 and 5, are declared below.
obligations:
  - id: closed-admission-refuses-audited-requests
    package: WP-984
    proof: a_primary_without_admission_refuses_audited_requests_and_keeps_serving
    says: Amendment 1. A primary whose control admission is closed refuses each audited request as unavailable before its audit, writes nothing for it, and keeps serving unaudited reads.
  - id: losing-admission-with-audits-in-flight
    package: WP-984
    proof: a_primary_losing_admission_with_audits_in_flight_keeps_serving
    says: Amendment 1. A primary that loses admission while audits are in flight refuses them without counting a closed-admission refusal as an audit failure, and keeps serving.
  - id: closed-writer-refuses-exactly-audited
    package: WP-984
    proof: a_closed_writer_refuses_exactly_the_audited_operations
    boundary_proof: a_primary_without_admission_refuses_audited_requests_and_keeps_serving
    says: Amendment 1. A writer whose admission is closed refuses exactly the audited operations and admits every other.
  - id: switchover-hands-over-without-loss
    package: WP-984
    proof: a_switchover_hands_over_without_loss_and_the_former_primary_attaches
    says: Amendment 2. A switchover designates the target by Continue at the former primary's S_handoff; every released write is on the target and the former primary attaches as its follower without a rebuild.
  - id: switchover-to-lagging-target-refused
    package: WP-984
    proof: a_switchover_to_a_lagging_target_is_refused_and_the_primary_keeps_serving
    says: Amendments 2 and 9. A target that does not acknowledge the primary's tail within L is refused TARGET_BEHIND with admission never closed and nothing recorded, and the primary keeps serving.
  - id: killed-switchover-never-writes-at-its-epoch
    package: WP-984
    proof: a_primary_killed_at_each_switchover_step_never_writes_at_its_epoch_again
    says: Amendment 2. A primary killed before, after or past its hand-off record writes no frame at its epoch past S_handoff, and the cluster recovers without loss.
  - id: switchover-authorization
    package: WP-984
    proof: cluster_switchover_is_refused_for_application_roles_and_served_only_by_the_leader
    says: Amendment 2. Application roles are refused cluster switchover with nothing written, and a member that is not the designated primary does not serve it.
  - id: failed-transfer-reverts-hand-off
    package: WP-984
    proof: a_switchover_whose_transfer_fails_reverts_and_the_primary_resumes
    says: Amendment 5. A primary whose leadership transfer fails after its hand-off record, still leading its term with its own designation, reverts the hand-off in one transaction, answers UNAVAILABLE, resumes writing without loss, and a later switchover succeeds.
  - id: reused-switchover-request-id-refused
    package: WP-984
    proof: a_reused_switchover_request_id_with_another_target_is_refused
    says: Amendment 6. A switchover request_id reused for another target is refused IDEMPOTENCY_KEY_REUSE with nothing written, and the same request_id and target still replays.
  - id: reused-rebootstrap-request-id-refused
    package: WP-984
    proof: a_reused_rebootstrap_request_id_for_another_member_is_refused
    says: Amendment 6. A follower rebootstrap request_id reused for another member is refused IDEMPOTENCY_KEY_REUSE and grants nothing.
  - id: handed-off-row-keeps-permissions
    package: WP-984
    proof: a_permission_survives_its_primary_designated_again_after_its_own_hand_off
    says: Amendment 7. The handed_off row records the accepted-loss entries of the Active row it replaced, and a Continue of the same primary after its own hand-off carries them, so a new rebootstrap request is refused IN_PROGRESS and the original replays.
  - id: member-stream-reopens-during-hand-off
    package: WP-1025
    proof: a_switchover_whose_target_stream_drops_as_the_hold_begins_hands_over
    says: Amendment 8. A target whose member stream ends as the hold begins reopens it during the hold and the switchover hands over without loss; no member stream writes a service-audit row, and its open and end are logged as RDB-LOG-0313 and RDB-LOG-0314.
  - id: switchover-precondition-and-retry-bound
    package: WP-1025
    proof: a_switchover_to_a_detached_target_is_refused_before_admission_closes
    says: Amendment 8. A switchover whose target holds no attached member stream is answered TARGET_BEHIND without closing admission, and no switchover closes admission within one lease of a reverted hold's reopening.
  - id: member-stream-admission-unaudited
    package: WP-1025
    proof: a_member_stream_is_admitted_unaudited_only_while_closed_for_a_hand_off
    boundary_proof: a_switchover_whose_target_stream_drops_as_the_hold_begins_hands_over
    says: Amendment 8. A member-bound stream open appends no audit; a writer closed for a hand-off admits it, a writer closed for any other reason refuses it before it starts, and an unbound open is audited as before.
  - id: member-stream-log-rate-limit
    package: WP-1025
    proof: each_member_stream_line_is_logged_at_most_once_a_minute
    boundary_proof: a_switchover_whose_target_stream_drops_as_the_hold_begins_hands_over
    says: Amendment 8. RDB-LOG-0313 and RDB-LOG-0314 are logged at most once a minute per member, code and reason, carry the suppressed count, and track a bounded set.
  - id: switchover-waits-for-target-catch-up
    package: WP-1025
    proof: a_switchover_on_a_quiet_cluster_hands_over_at_its_first_attempt_through_the_cli
    says: Amendment 9. A switchover on a quiet cluster, whose target's stream reopened with its open as its only acknowledgement, waits with admission open for the target to acknowledge the tail and hands over at its first attempt.
  - id: directory-rollback-refused-at-start
    package: WP-987
    proof: directory_rollback_of_a_member_is_refused_before_it_votes_acknowledges_or_serves
    says: Amendment 10. A member whose data directory and control store are restored from an older copy while `<backup_root>/.maintenance/control-rollback.v1` stays intact is refused `control_plane_rollback_detected` before it votes, acknowledges, or serves, even offline with peers unreachable.
  - id: whole-node-rollback-refused-by-peers
    package: WP-987
    proof: whole_node_rollback_of_a_member_is_refused_by_peer_high_water_marks_before_it_votes_acknowledges_or_serves
    says: Amendment 10. A member whose whole node (`<data_dir>`, `<backup_root>`, and projections) is restored from an older snapshot is refused `control_plane_rollback_detected` by live peer high-water marks before it votes, acknowledges, or serves, persists durable quarantine across restart, and is recovered cleanly via `riffdb cluster member replace` onto an empty data directory.
review_triggers:
  - An OpenRaft type, error or feature flag is named outside the private modules of riffdb-replication, or the pin, feature set or leader-id mode changes beyond a 0.10.x patch.
  - An application command, outcome, event, changelog frame, registration or hold is written to the Raft log, or a Raft write joins the commit hot path.
  - A write is admitted or a result released without leadership, the node's own applied designation, a persisted vote still at its epoch and an unexpired data lease, or a lease is credited from anything but a quorum-acknowledged heartbeat send time.
  - A node applies a newly received frame, or acknowledges a frame, of an epoch lower than its persisted vote, or a designation is committed without sealed frontier reports from a majority of every voter configuration, or reports are ranked other than by (epoch, sequence) of the last durable received frame with only annex 4.2's prepared-cutover tie-break.
  - A configuration dropping a voter is appended before the new configuration alone covers the barrier target, a release during the barrier counts one configuration, or OpenRaft's single-step change_membership is used.
  - The acknowledgement mode or count is taken from node configuration rather than replicated control state, or an automatic Fork or truncation discards an epoch not designated under quorum.
  - A voter starts without its control store, is restored, wiped or rewound while a member, or a suffix is truncated that the never-quorum-acknowledged proof does not cover, or without its durable receipt.
  - Leadership transfer or a campaign is sent before write and read admission is closed.
  - A linearizable read or local-acknowledgement release is answered on the lease alone, without a quorum heartbeat round broadcast after its snapshot or durability.
  - A deployment without a control plane gains a control store, a Raft task or an admission check.
  - Under Amendment 2, a non-latest designee takes `Continue` without a `handed_off` report of the latest designee in its term, or a primary writes or releases at its epoch after its `ControlHandoffV1`.
  - Under Amendment 1, a node whose admission is closed starts an audited operation or its audit, or a refusal for closed admission, before or at the append, counts toward or resets the consecutive audit-failure count.
---
# ADR-0387: Raft Control Plane For Leadership Membership And Fencing

## Context

ADR-0337 decisions 2 and 3 and ADR-0358 hand-built election, voter exclusion
and the primary lease. The 2026-11-21 investigation found [P]: every candidate
self-promises epoch + 1, so split votes are permanent and each node tries
once; the static `voters` list makes a new primary count the dead voter and
never admit writes; and the lease is credited when the paced acknowledgement
completes (60 ms to 3.4 s), so a writing primary self-fences and can believe
itself leased after a voter's exclusion lapsed (4439baebd fixed only the
voter's side).

On 2026-11-21 the maintainer moved 0.3.0 automatic failover to a proven Raft
for the control plane only; the commit coordinator, Changelog V3 stream, async
followers, ADR-0337 decision 1, incarnations, holds, registrations and explicit
accepted-loss promotion stay. Boundary 10 and critical-dependency review apply;
REP-001 forbids Raft; ADR-0178 rejected OpenRaft for changing acknowledgement
and the hot path, which this does not. [R] read, [P] probed, [U] unverified;
annex sections 4 and 5 are normative parts of this record.

## Decision

1. **Library** (maintainer, 2026-11-21). OpenRaft `=0.10.1`, default features
   off, `tokio-rt` only, `leader_id_std`; the pin may move within 0.10.x once
   WP-980's tests pin each behaviour relied on (annex section 3 [P]). Read in
   the source [R], each pinned by a WP-980 test: the leader lease is
   `election_timeout_max` and is credited from heartbeat send time; followers
   refuse votes under a committed vote's lease, except an authorised transfer,
   which disables every follower's lease; a lagging transfer target ignores the
   transfer; pre-vote is off unless `Some(true)`; `change_membership` writes a
   one-voter change in one step and any membership entry takes effect when
   appended; a self-quorum leader's lease holds while it is not transferring.
2. **Confinement.** Only a new crate, `riffdb-replication`, in its own layer
   between `riffdb-commit` and `riffdb-service` and used only by
   `riffdb-server`, depends on OpenRaft. No public item, proto message, storage
   key, durable record, error, log or metric names an OpenRaft type;
   `scripts/check-consensus-confinement` in `./scripts/ci-all` enforces it. The
   authority cell type the coordinator reads lives in `riffdb-commit`. An
   OpenRaft fatal error closes admission, never aborts; no unsafe code.
3. **Raft log.** A closed set: `ClusterInit` (database id, cluster id, epoch
   base, policy); `ReplicationPolicy`; membership whose node records carry node
   id, endpoint, TLS identity, registration hold and role; `DesignatePrimary`
   (node, epoch, `Fork` or `Continue`, anchor, policy, reports digest, accepted
   loss); library blank entries; versioned protobuf with fixtures. Application
   transactions, outcomes, events, frames, registrations and holds never enter
   it; the coordinator stays the only assigner of commit sequences.
4. **Epoch.** A designation's epoch is the epoch base plus the term in its own
   log id, never the term that commits it; apply rejects a second designation
   in one term. `ClusterInit` sets the base to the store's epoch [U1: WP-980].
   `Continue` (incarnation kept) applies only to the latest designation's
   primary at its own head, or a switchover target at `S_handoff` after the
   primary closed admission; every other designee is `Fork` (ADR-0072 stamp
   path, REP-005). V3 frames already bind the epoch [R], so they do not change;
   code assuming epoch + 1 goes [U2: WP-980].
5. **Admission.** The coordinator admits a write, and releases a durable result
   or a linearizable read, only while the node is leader at term t, has applied
   its own designation at base + t, its vote cell (decision 6a) still maps to
   that epoch, read after the write is durable, its data lease is unexpired,
   and, for a read or local release, decision 7's confirmation holds. The
   authority cell holds epoch and deadline from OpenRaft's metrics watch; a
   check is atomic loads and a clock read, with no await, I/O or lock; a read
   checks after its snapshot. The binding closes write and read admission
   synchronously before it sends a transfer or a vote request. Loss closes the
   epoch, as `CoordinatorFenceHandle` does [R]; a failed release check returns
   `OutcomeUnknown`. A new designation opens a new admission generation [U3:
   WP-983; else the switchover role transition is reused].
6. **Frontier-respecting designation.** (a) The vote cell is set in
   `save_vote` before the vote reply. Once its vote maps above e a member
   applies no newly received frame of epoch e, but frames already durably
   received may drain, and a designee drains them, with ADR-0380's prepared
   cutover, before appending its designation [U11: WP-983]. A member
   acknowledges a durable frame only under the lock under which reports read
   (vote, durable received frontier); the primary's own report reads its head
   under it. The primary counts acknowledgements from voters naming its epoch,
   per configuration. (b) A new leader at term t collects reports (epoch,
   sequence, incarnation, hash of the last durable received frame, optional
   prepared-cutover rank) from a majority of every voter configuration with
   votes of term t or later. (c) Reports rank by (epoch, sequence), then the
   rank only between equal hashes (annex 4.2); one off the latest designated
   lineage is never ahead; equal pairs with different hashes fail closed. If
   one is ahead, the leader waits for its control log to match, transfers to
   it and stops; otherwise it drains and designates at its head. A failure
   re-collects in a new term. (d) The designee holds every quorum-acknowledged
   commit (annex section 5). (e) Later commits were never quorum-acknowledged;
   designation and receipts record every report.
7. **Lease and confirmation.** L is `lease_duration_ms`, set as OpenRaft's
   `election_timeout_max`; heartbeats are at most L/4 apart; pre-vote is
   `Some(true)`. The data lease ends at t_s + L(1 − ρ)/(1 + ρ) − L/100, t_s
   being the send time of the newest heartbeat round acknowledged by a
   majority of every configuration, moved to `CLOCK_BOOTTIME` (annex 4.3), ρ
   `max_clock_rate_error_ppm` (default 50,000, range 1,000 to 100,000); a
   self-quorum leader's lease holds while not transferring. The lease gates
   admission; no safety property rests on it. A linearizable read, after its
   snapshot, and a local-acknowledgement release, after durability, wait for a
   heartbeat round broadcast after that point and acknowledged by a majority
   of every configuration (OpenRaft `ReadPolicy::ReadIndex`, batched), then
   recheck decision 5; quorum acknowledgement already implies it (6d). So a
   primary whose clocks froze in a pause cannot answer past its real lease
   (annex 4.9: no cheaper guard can close this). Assumed: no out-of-band
   rollback of a member's data directory (A1; detection is follow-up WP-987).
8. **Membership.** Voters and learners are the Raft membership, changed only by
   operator commands as explicit `append_membership` phases (a new voter is
   first a learner), never `change_membership`; configuration `voters` is
   removed. Before a voter is dropped, a barrier (annex 4.4) makes every release
   count both configurations and waits until the new one alone covers what was
   quorum-acknowledged. With N voters including the primary, every change
   keeps the current epoch's K and the latest policy's K within ceil(N/2) − 1
   to N − 1 for each configuration it creates, N within the voter limit; the
   designated primary leaves only after a transfer; replacement is never
   automatic. A new primary ensures, through the audited path, a registration
   for every member and learner before writes [U5: WP-984], which cannot be
   retired; removal replaces the dead-voter skip of ADR-0374 decision 5 and
   ADR-0376. No majority, no designation: restart voters or restore; no forced
   reset in 0.3.0 (maintainer, 2026-11-21).
9. **Automatic failover** (maintainer, 2026-11-21) needs quorum mode within
   decision 8, and permits a `Fork` of the decision 6 designee only when every
   epoch it can discard was designated under quorum; otherwise only `Continue`
   or `promote`. The policy (mode, K, `auto_failover`) is control state, and
   each designation's governs its epoch (annex 4.8).
10. **Re-attach and truncation** (maintainer, 2026-11-21). Members and learners
    read the designee from applied control state and reconnect with their hold.
    A prefix of the designee's lineage resumes, across a `Fork` through
    ADR-0384's inheritance fact [U6: WP-984]. A node past its fork point (the
    end of its common prefix with the designee's lineage) whose suffix epochs
    were all designated under quorum truncates exactly that suffix with no
    operator step: the primary first commits an audited receipt naming the
    node, fork point, range and its first, last and chained digests; the node
    then rewinds in place if U9 holds, else bootstraps a sibling store and
    swaps it in, keeping the old one until the new validates (maintainer), and
    re-attaches. Annex 4.6 gives the proof and the crash, hold and backup rules.
    Otherwise the suffix may have been acknowledged: the node is refused as
    `history_diverged`, keeps its data, and rejoins only by `riffdb follower
    rebootstrap`, whose receipt records accepted loss.
11. **Persistence and identity.** Per database, `<database>.control.redb` in
    `riffdb-storage-redb` behind a `riffdb-storage-api` port: own writer,
    immediate durability for every vote, append, purge and snapshot, under the
    exclusive maintenance owner [U7: WP-981]; never journaled, coordinator-
    written, backed up or archived; heartbeats write nothing [U8: WP-980]. A
    random node id and the cluster id, checked on every control RPC, live in it.
    A member's database is never restored, wiped or rewound, except decision
    10's truncation, and a member without its own control store refuses to
    start; it leaves by `member remove|replace` (annex 4.5).
12. **Operator surface** (`riffdb cluster`, administrative gRPC, today's fence,
    switchover and promotion authorities, never an application role): `init`
    (single voter, `Continue`); `status`; `policy`; `member
    add|promote|remove|replace`; `switchover --target` (close writes and reads,
    drain behind `CutoverHoldGate` to `S_handoff`, transfer, `Continue` at
    `S_handoff`, former primary attaches at `S_handoff + 1`); `promote --target
    [--accept-loss]` with a live majority, refused in a quorum epoch unless the
    target is the decision 6 designee, needing `--accept-loss` otherwise unless
    the previous primary reported the target's frontier, the receipt recording
    every report and the RPO. No command names an epoch, term, vote or
    designation, forces membership or unfences. Non-control deployments keep
    their commands; certificate, epoch vote, voter exclusion, lease tracker go.
13. **No control plane, no cost:** no control store, Raft task or lease check.
14. **Migration.** Offline, after ADR-0384 (accepted first) and its decision 18:
    `cluster init`, bootstrap, `member add`; `voters` is refused with a remedy.
15. **Supersession and SPEC.** Supersedes ADR-0358 and ADR-0366; amends ADR-0337
    (decision 1 kept, 2 and 3 replaced), ADR-0353 decision 3, ADR-0374 decision
    5, ADR-0375 decision 6 (removed), ADR-0376's retirement gating, ADR-0178
    option 2 and ADR-0093 section 8. The acceptance commit follows the annex's
    mechanics, retiring OBL-0337-2 and OBL-0337-3 and applying section 2 to
    SPEC verbatim. ADR-0380 builds on this record without amending it (4.10).

### Amendment 1: a primary whose admission is closed refuses audited requests before their audit (accepted 2026-12-02)

WP-984 found on 2026-12-02 that a restarted primary that is not designated
keeps its admission closed (decision 5), and its writer refuses every audit
then as transient storage unavailability. The service still admitted audited
requests. Each member `StreamChangelog` open reached the writer, its audit
was refused, and the service counted a request-scoped audit failure. After
`MAX_CONSECUTIVE_AUDIT_FAILURES` (8) in a row the runtime stopped
(`RDB-LOG-0005`, `AuditUnavailable`), and the cluster lost a node to a closed
admission. etcd answers a request it cannot serve as a non-leader with "not
leader" before doing any work; this does the same.

1. **Audited operations.** On a primary the service appends a service audit,
   through `AdministrationAuditExecutor`, for every `ServiceOperationV1` that a
   follower refuses (`requires_primary`, `follower_admission.rs`) and for
   `GetStatistics`. No other operation appends one. The classification is an
   exhaustive match with no wildcard, so a new operation needs a decision. A
   member runs a follower lifecycle: it refuses every one of these as
   `FOLLOWER_MODE` before any audit, as today, and audits none through a writer.
2. **Closed.** Admission is closed while the node's writer has a bound
   control admission whose check under decision 5 refuses: not leader at term
   t, its own designation at base + t not applied, its vote cell not at that
   epoch, or its data lease expired. `AdministrationAuditExecutor::admits_audits()`
   returns that same check, as atomic loads and one clock read. A deployment
   without a control plane binds none, so it is never closed (decision 13).
3. **Where it is checked.** `RiffDbServiceInner::admit_operation`, the shared
   admission that gRPC, MCP, CLI and SDK requests all pass, calls
   `admits_audits()` after follower admission and before resource admission.
   This runs before the operation future, its authorization or its audit
   starts. A closed node refuses an audited operation there as retryable
   `UNAVAILABLE` (`storage_unavailable`). It records the terminal telemetry
   and writes nothing.
4. **A closed admission is never an audit failure.** The refusal in item 3
   runs no audit, so it neither counts toward nor resets ADR-0070's
   consecutive count. Admission can close after the check and before the
   append. The writer still refuses that audit before storage access (decision
   5), and that refusal is classified like ADR-0380's `ProposalRefused`: the
   caller gets retryable `UNAVAILABLE` (`storage_unavailable`), and it never
   counts toward or resets the count. On wp984-c21 no type distinguishes this
   case. `reject_work_unit_not_admitted` (`audit_executor.rs`) answers
   `AdministrationAuditExecutionError::Storage` of kind `Unavailable`, the
   same as broken storage, and the service maps it to
   `AuditFailureCause::RequestScoped`. This amendment adds the internal
   variant `AdministrationAuditExecutionError::ControlAdmissionClosed`, for
   which `is_transient_storage_unavailable()` stays true, and the cause
   `AuditFailureCause::AdmissionClosed`, which `note_audit_failure_with_cause`
   ignores as it does `ProposalRefused`. Neither is public. The count and
   `RDB-LOG-0005` remain for audit storage that fails, and a closed node never
   stops itself. An `AdmissionClosed` refusal records no `AuditUnavailable`
   telemetry event, as the refusal in item 3 records none.
5. **The cost.** A denial the closed node would give is answered
   `UNAVAILABLE`, because the audit is its only durable record and the node
   cannot write it. The caller gets the real answer from the open primary.
   Transport authentication writes no audit and is unchanged.
6. **`PromoteFollower` and `CPC-013`.** The lifecycle's promotion owner admits
   `PromoteFollower`; this admission does not. A primary already answers it
   `UNAVAILABLE` (`service_not_ready`). A member writes its denial, including
   ADR-0405 decision 9's `AUTHORIZATION_DENIED` with
   `use_control_plane_promotion`, as a promotion receipt in its own
   maintenance store, which no control admission gates. So it keeps that typed
   answer. `CPC-013` and its tests do not change.
7. **Text.** The acceptance commit appends to SPEC `CPC-005`: "While its
   admission is closed under this requirement, a primary MUST refuse every
   operation that appends a service audit as retryable `UNAVAILABLE` before
   the operation or its audit begins, writing nothing, and neither that
   refusal nor a writer's refusal of an audit because admission is closed MAY
   count as an audit failure."
8. **Design tests.** Interface safety: no surface, field, error code or
   setting is added. Existing operations gain an existing retryable error.
   No caller can skip the check or choose whether a request is audited. A
   refused request has no effect, so a retry under the same idempotency key
   is safe. The refusal names nothing. Scale: atomic loads and one clock read
   per audited request.
9. **Package and proofs.** WP-984 implements this amendment. The proofs are
   tagged `CPC-005`:
   - `a_primary_without_admission_refuses_audited_requests_and_keeps_serving`
     in `tests/replication_control_plane/failover.rs`. With the seed's lease
     held, its writes are refused retryably, and a restarted voter retries its
     member stream for longer than eight backoff intervals. The seed logs no
     `ServiceAuditUnavailable` and no `RDB-LOG-0005`, and it releases a write
     once renewal resumes. RED: 8 x `ServiceAuditUnavailable`, then
     `RDB-LOG-0005` `AuditUnavailable` and a stopped runtime.
   - `a_primary_losing_admission_with_audits_in_flight_keeps_serving` in the
     same file. A test-fixtures hook parks each audited request after it
     passes the check in item 3 and before its audit append, and prints a line
     for each one parked. Twelve audited requests are parked. Then the lease
     is held until the seed prints `lease-expired`, and the hook releases them.
     Each is answered retryable `UNAVAILABLE`. The seed logs no
     `ServiceAuditUnavailable` and no `RDB-LOG-0005`, its runtime keeps
     running, and it releases a write once renewal resumes. RED: the seed stops with `RDB-LOG-0005`
     `AuditUnavailable`.
   - A riffdb-service test that a closed writer refuses exactly the operations
     of item 1, and none other, before any audit append.

### Amendment 2: a switchover target continues only on the primary's durable hand-off (accepted 2026-12-03)

WP-984 found on 2026-12-03 that decision 12's `switchover --target` cannot
be built on the accepted text. Decision 4 lets a designee that is not the
latest one take `Continue` only as "a switchover target at `S_handoff` after
the primary closed admission". The target X becomes leader by a transfer and
ranks frontier reports (decision 6c). On a tie with the latest designee P it
picks P and transfers back (`driver.rs`, `ranking.designee`, `continues`). No
report or entry tells X that P closed admission. A tie is not evidence: P can
make a write durable after its vote moved. That write is unreleased, but it
is in P's store, so a `Continue` on a bare tie could leave two histories in
one incarnation. OpenRaft's `TransferLeader` carries no payload, and decision
3's entry set has no switchover entry. This is what etcd's `MoveLeader` and a
Raft leadership transfer do: the old leader stops accepting proposals, waits
until the target's log matches, and only then sends `TimeoutNow`.

1. **The hand-off record.** After the drain, P durably writes
   `DemotedStandby(S_handoff)` as a source-only replication control row in
   its store, `ControlHandoffV1` (its designation epoch and the
   `ChangelogHistoryPointV3` at `S_handoff`, versioned with a compatibility
   fixture). It writes it in one transaction under the report lock (annex
   4.1) only while its vote maps to its epoch. It is not a role-state file:
   under a control plane roles come from applied control state (`REP-011`).
   While the row exists at P's epoch, P's coordinator admits no write and
   releases no result at that epoch (decision 5), so P never writes again at
   it. P commits no `PrimaryFence`: under a control plane a committed
   designation replaces fence evidence (`REP-005`). The row is removed only
   in the transaction that applies a later designation of P (its `Continue`
   step or its `Fork` promotion), or with the store when P attaches as a
   follower.
2. **The report.** `ControlFrontierReportV1` gains `bool handed_off = 7`. A
   member sets it, under the report lock, exactly when its store holds
   `ControlHandoffV1` at its own epoch whose point equals the reported head.
   `ControlReportDigestInputV1`, and so every designation's reports digest,
   includes it. A designation records it like every other report field.
3. **The ranking rule.** This is decision 6(c), changed in one case only. A
   leader may tie at (epoch, sequence) and hash with the latest designee P,
   where P's report in this term has `handed_off`. If it does, the leader
   chooses itself and designates itself `Continue` at that head, whichever
   voter it is. It then promotes by ADR-0353's switchover promotion at the
   designated epoch, with a continuous handoff anchor at `S_handoff`
   (`REP-011`). Every other tie, and every case where one report is ahead,
   is unchanged. Without P's report in the term, nothing changes: a leader
   that cannot see the hand-off ranks as today, and under quorum with
   `auto_failover` it may `Fork`, which is lossless here.
4. **The command.** `ChangeClusterRequest` gains `uint64 switchover_to = 8`
   (a node id), served by the leader (the designated primary) under the
   operator authority of the other arms, with `request_id` idempotency.
   `riffdb cluster switchover --target <node>` sends it. P then:
   1. refuses `NOT_VOTER` unless the target is a voter other than itself,
      and `IN_PROGRESS` during a membership change;
   2. closes write and read admission and drains in-flight commits behind
      `CutoverHoldGate` to `S_handoff`;
   3. waits, at most L, until the target has acknowledged `S_handoff` on its
      member stream under P's epoch;
   4. writes `ControlHandoffV1` (item 1);
   5. transfers leadership to the target (annex 4.7: admission is already
      closed);
   6. answers the status once the target's designation is applied, or after
      L with the status as it stands.
   If step 3 times out, P releases the hold, reopens admission at its own
   epoch, writes nothing, and answers the new
   `CLUSTER_REFUSAL_TARGET_BEHIND = 17`.
5. **No revocation after the record.** Before step 4, admission was closed
   only in memory, as the existing `PrepareHandoff` holds the gate before its
   fence and releases it on any refusal (`HoldReleaseGuard`,
   `daemon_demotion.rs`). So releasing it there reopens nothing durable.
   After step 4 there is no path back at P's epoch (Amendment 5: except its revert while P still leads its term). Accepted text has no
   rule for a demoted primary reopening at its own epoch. `REP-011` requires
   "transition the former primary cleanly to `DemotedStandby(S_handoff)`
   without irreversible `PrimaryFenced` bricking", and ADR-0353 decision 3
   has no abort step after the fence. Reopening at its own epoch after the
   record would let P write past a point the target may already continue
   from. So, narrowly: P stays demoted. It reopens only by a later
   designation of itself, which a later leader makes under rule 3 or
   decision 6(c), or by the operator retrying `switchover`. A retry from the
   record skips steps 2 and 4.
6. **The former primary.** Once P applies a designation of another node
   that continues its lineage, P is a member like any other. Its store's
   tail is `S_handoff`, so under ADR-0410 decision 2 it crosses the target's
   switchover anchor in place and attaches at `S_handoff + 1` with its
   membership hold. It converts its store in place as ADR-0353's
   `CompleteAttachment` does, with no wipe or re-bootstrap. The target
   registers every member's hold at its anchor in its first round, as a
   `Fork` designee does (ADR-0410 decision 4), so P's hold is attached at
   `S_handoff`.
7. **Crashes.**
   - Killed before the record: nothing durable changed. P restarts as the
     latest designee, and decision 6 designates it again.
   - Killed after the record and before the transfer: P reports
     `handed_off`. A leader that ties with it continues under rule 3. A
     leader behind it transfers to it, and P is designated again (item 5).
   - Killed after the transfer: X ranks without P's report. Under quorum
     with `auto_failover` it forks losslessly. Otherwise it waits for P or
     the operator. Either way P, restarted, holds `S_handoff` and crosses
     the new anchor, or is designated again if it returns first.
8. **Text.** The acceptance commit appends to SPEC `CPC-013`: "Under a
   control plane the former primary MUST durably record its hand-off at
   `S_handoff` before it transfers leadership, MUST admit no write and
   release no result at its epoch afterwards, and MUST return to admission
   only by a later designation; a leader MUST designate itself `Continue` at
   a head that ties the latest designee's only when that designee's report
   in its term states that hand-off, and the switchover MUST be refused as
   `TARGET_BEHIND`, with nothing written, when the target has not
   acknowledged `S_handoff` within the lease duration." Decision 4's
   "`Continue` ... a switchover target at `S_handoff` after the primary
   closed admission" is read with "durably, by item 1 of Amendment 2".
9. **Design tests.** Interface safety: the arm names only a voter. It names
   no epoch, term, vote or designation, and forces nothing. It cannot lose a
   write: the target must hold `S_handoff` before anything durable is
   written, and only a tie with the recorded hand-off permits `Continue`. It
   needs no application, MCP or SDK change. The proto field, the refusal and
   the CLI command are operator surfaces only. Scale: one row per store, one
   boolean per report, and one bounded wait.
10. **Package and checks.** WP-984 implements this amendment. A fixtures
    commit regenerates, for human review, the control and administration
    descriptors, schema hashes, inventory, public validation, the
    `ControlHandoffV1` compatibility vector, client vectors and the CLI
    adapter freeze. The proofs are real-daemon tests in
    `tests/replication_control_plane/`, each RED first and tagged
    `CPC-013` and `REP-011`:
    - `a_switchover_hands_over_without_loss_and_the_former_primary_attaches`.
      Three voters run under quorum. Writes are in flight, and `switchover
      --target` names a follower. No write is released between the hold and
      the target's designation. The target is designated `Continue` with the
      incarnation kept. Every write released before is readable on it. The
      former primary attaches at `S_handoff + 1` with no bootstrap, and the
      command's provenance and audit are recorded. A repeated `request_id`
      changes nothing. RED: the arm does not exist.
    - `a_switchover_to_a_lagging_target_is_refused_and_the_primary_keeps_serving`.
      The target is held behind. The answer is `TARGET_BEHIND`, no
      `ControlHandoffV1` is written, and the primary releases a write
      afterwards. RED: the arm does not exist.
    - `a_primary_killed_at_each_switchover_step_never_writes_at_its_epoch_again`.
      P is killed before the record, after the record, and after the
      transfer. Each time exactly one primary admits writes, no released
      write is lost, and P either is designated again or attaches. RED: the
      arm does not exist.
    - `cluster_switchover_is_refused_for_application_roles_and_served_only_by_the_leader`.
      An application principal is refused with nothing written, and a
      follower refuses `NOT_LEADER`. RED: the arm does not exist.
    - A riffdb-replication ranking test: a tie with a `handed_off` latest
      designee chooses the leader `Continue`; a tie without it chooses the
      designee; one report ahead is unchanged.

### Amendment 3: `cluster promote --target` designates the frontier, and only it (accepted 2026-12-03)

WP-984 found on 2026-12-03 that decision 12's `promote --target
[--accept-loss]` cannot be built on the accepted text as it stands. ADR-0405
decision 9 refuses `PromoteFollower` under a control plane with the remedy
`riffdb cluster promote --target`, but no arm carries it. ADR-0405 decision 3
promotes only a designation "accepting no loss", so the one designation
decision 12 exists for, an accepted-loss `Fork`, could never promote. ADR-0405
decision 1 refuses evidence in which any report ranks above the anchor, so a
target behind a live reporter cannot be promoted either. A designation is
appended only by its designee as leader (decisions 4 and 5), and OpenRaft's
`TransferLeader` carries no payload, so the leader cannot hand the operator's
request on. etcd has no forced promotion; this keeps decision 12's narrower
form and builds it from the parts decision 6 already has.

1. **The command.** `ChangeClusterRequest` gains `ClusterPromotion promote =
   10` (`uint64 target = 1`, `bool accept_loss = 2`), and `riffdb cluster
   promote --target <node> [--accept-loss]` sends it. It is served by the
   leader under the operator authority of the other arms, with `request_id`
   idempotency. A node that does not lead refuses `NOT_LEADER`.
2. **The checks**, in order, at the leader in its term, each refusal writing
   nothing: the target is not a voter, `NOT_VOTER`; a membership change is in
   flight, `IN_PROGRESS`; the term already holds an applied designation, the
   new `CLUSTER_REFUSAL_DESIGNATED = 18` (a serving primary is moved by
   `switchover`), unless it names the target, which is answered as done;
   reports from a majority of every voter configuration were not collected
   under decision 6(b), the new `CLUSTER_REFUSAL_NO_MAJORITY = 19` (decision
   12's live majority); the target's report does not rank highest under
   decision 6(c), the new `CLUSTER_REFUSAL_TARGET_NOT_FRONTIER = 20`.
   Requiring the highest rank is decision 12's "decision 6 designee" in a
   quorum epoch (reports that tie hold one history), and ADR-0405 decision 1's
   rule in every epoch.
3. **Loss.** The promotion can lose an acknowledged write exactly when some
   epoch its `Fork` can discard was designated under local acknowledgement
   (annex 4.8's walk, by mode alone) and the latest designee's report in this
   term does not rank highest, that is, the previous primary did not report
   the target's frontier. Then, without `accept_loss`, it is refused as the
   new `CLUSTER_REFUSAL_LOSS_NOT_ACCEPTED = 21`, and with it the designation
   records `accepted_loss = true`. Otherwise it records `false`, whatever the
   flag: nothing can be lost.
4. **Reaching the target.** When the target leads, it drains and designates
   itself at its head in this term (`Continue` where decision 4 permits,
   else `Fork`) with the reports it ranked, promotes under ADR-0405 decision
   5, and answers once its designation is applied and its promotion or step
   succeeded, otherwise `OutcomeUnknown`. When another node leads, the
   target ranks highest, so the leader transfers leadership to it (decision
   6(c)'s transfer, admission closed first under annex 4.7) and answers
   `NOT_LEADER`; the operator repeats the command, which the target now
   serves. The driver transfers to a strictly better reporter, as decision
   6(c) says, before it leaves a designation to an operator, so the leader
   normally ranks highest.
5. **ADR-0405 decision 3** is read with "accepting no loss, unless item 3
   of ADR-0387 Amendment 3 appended it with `accepted_loss`". The entry
   records the flag beside every report's digest, the promotion receipt
   records every report and the RPO to the most advanced reporter, zero as a
   lower bound (ADR-0405 decision 2), and the service audit records the
   operator's request. No durable format changes.
6. **The audit.** The leader serving a promotion hosts no primary store:
   its service is a follower, which appends no service audit (ADR-0387
   Amendment 1 item 1), as `PromoteFollower`'s follower side does not. So
   on a follower `ChangeCluster` admits this arm alone. It is authenticated
   and authorized exactly as the other arms (capability administration,
   never an application role), with no service audit, and every other arm
   still answers `FollowerMode`. The operator's principal (actor, kind and
   capability id) is carried to the promotion, whose ADR-0405 decision 5
   attempt receipt records it in place of `riffdb-control-plane`, with the
   request's own ingress (`Grpc`). The promoted store keeps that receipt, so the
   promotion is an audited administrative operation naming its operator
   (`REP-005`). A refusal writes nothing and is answered to the caller only.
7. **Crashes.** Before the append nothing is written. After it, ADR-0405
   decision 6 applies; a retry under the same `request_id` replays its
   outcome, and one under a new id finds the term's designation (item 2).
8. **Design tests.** Interface safety: the arm names a voter and one flag,
   never an epoch, term, vote or designation. It cannot discard a
   quorum-acknowledged commit: the target ranks highest. Accepted loss exists
   only when a local epoch can be discarded, and is named and recorded. No
   application, MCP or SDK surface changes. Scale: one report round.
9. **Proofs**, real-daemon tests in `tests/replication_control_plane/`, RED
   first, tagged `CPC-013` and `REP-005`:
   `cluster_promote_designates_the_frontier_and_records_accepted_loss` (each
   refusal of item 2 and 3 writes nothing; with `--accept-loss` the target is
   designated `Fork` recording it, admits a write, and its receipt records
   every report), `cluster_promote_is_refused_for_application_roles_and_served_only_by_the_leader`,
   and `a_local_acknowledgement_suffix_is_refused_as_history_diverged` (ADR-0410
   Amendment 8), whose deposed primary is now forked away by this command
   under local acknowledgement rather than by automatic failover.

### Amendment 4: the hand-off and the accepted-loss permissions are states of the primary admission row (accepted 2026-12-03)

WP-984 found on 2026-12-03 that two accepted records need a row the store
cannot yet hold. Amendment 2 item 1 writes `ControlHandoffV1` as "a source-only
replication control row in its store". ADR-0410 Amendment 8 decision 10 writes
"a source-only permission row keyed by node id". The authoritative-state
catalog V3 classifies every row a transaction may write, by table and exact
`meta` key. A new namespace changes the catalog V3 digest that every lineage
names (ADR-0399), so every store, fixture and vector would change. The catalog
already holds one source-only replication-control row: the primary admission
row (tag 208, `meta` key `replication_primary_admission/v1`,
`ReplicationPrimaryAdmissionV2`). It records whether the primary admits at
its epoch: `Active`, or `Fenced` with its record. Both new facts are about
that admission at that epoch, so they become states of that row.

1. **The hand-off.** `ReplicationPrimaryAdmissionV2`'s `oneof state` gains
   `ControlHandoffV1 handed_off = 3`: the database id, history incarnation
   and catalog digest of `Active`, the designation epoch, and the
   `ChangelogHistoryPointV3` at `S_handoff`. Amendment 2 item 1's write is
   the transaction that replaces `Active` at P's epoch with `handed_off`,
   under the report lock while P's vote maps to its epoch. While the row is
   `handed_off` at P's epoch, P's coordinator admits no write and releases no
   result, as for `Fenced`. The transaction that applies a later designation
   of P writes `Active` at its epoch, and a promotion or attachment replaces
   the row as it does today. Item 2's `handed_off` report field reads it.
2. **The permissions.** `Active` gains `repeated AcceptedLossPermission
   accepted_loss_permissions = 5`, the `StoredReplicationAdministrationV1`
   message of ADR-0410 Amendment 8 decision 10: node id, predecessor
   incarnation and primary epoch. Entries are unique by node id, in node-id
   order, at most `MAX_CLUSTER_MEMBERS`, and each names the row's own epoch.
   These entries are decision 10's "rows keyed by node id". The permission
   transaction rewrites `Active` with the entry added, and the receipt
   transaction rewrites it without, each beside its record. A later
   designation writes a new `Active` at its own epoch with no entries, so
   decision 10.2's epoch lapse needs no sweep. A node that left the
   membership is not covered at its open; the next registration round
   rewrites `Active` without its entry.
3. **Encoding.** An absent field and an empty repeated field encode no bytes,
   so every existing V2 row and vector stays byte-identical, and decoding
   refuses an entry out of order, a duplicate, an entry at another epoch, or
   more than the bound. New vectors for `handed_off` and for `Active` with one
   permission are added with compatibility fixtures. No catalog, namespace,
   table or key changes, and no other record changes.
4. **Design tests.** Interface safety: no application, MCP, SDK or CLI
   surface changes; no caller names a row, and only the arms of Amendment 2
   and ADR-0410 Amendment 8 decision 10 write these states. Scale: one row
   per store, one point, and at most `MAX_CLUSTER_MEMBERS` entries.
5. **Package.** WP-984 implements this amendment with Amendment 2 and ADR-0410
   Amendment 8 decision 10, whose proofs cover it.

### Amendment 5: a hand-off whose transfer does not complete is reverted while its primary still leads its term (accepted 2026-12-04)

WP-984's final review found on 2026-12-04 that Amendment 2 item 5 leaves a
primary stranded. When `transfer_to` fails, or the target never campaigns,
P stays the Raft leader in its term with its admission row `handed_off`. No
later leader exists to designate P again, and P's service, whose admission is
closed, refuses the operator's retry and `cluster status` before they reach
the control plane, so neither recovery item 5 names is reachable. etcd's
leader transfer times out and the old leader resumes; Raft's own transfer
does the same (the leader aborts it after an election timeout). Reopening at
P's epoch after the record is safe exactly while no other node can have
continued from `S_handoff`, and Amendment 2 item 3 makes that condition
checkable: a `Continue` from `S_handoff` by another node needs P's
`handed_off` report sealed in a later term.

1. **Revert.** If the transfer fails, or after L P still leads the same term
   and has applied no later designation, P reverts its hand-off in one
   transaction: the admission row returns from `handed_off` to `Active` at
   P's epoch, with the accepted-loss entries it held before (Amendment 4 item
   2), re-derived from the permission and receipt records at that epoch. Only
   then does P reopen admission in memory. The transaction is authorized
   under the report lock only while P's persisted vote term and the vote cell
   both still map to P's epoch, P leads that term, and P's applied latest
   designation is still P at that epoch. A report P seals in a later term
   reads its vote term first and its frontier under the same lock, so it
   either precedes the revert, whose check then refuses, or states no
   hand-off. Once a later designation is applied or a later term is observed,
   nothing is reverted.
2. **Every reopening is durable.** Amendment 2 item 4's release before the
   record (`TARGET_BEHIND`) also passes through item 1's transaction, which
   writes nothing when the row is `Active`. A hand-off write whose outcome is
   unknown can therefore never be followed by an in-memory reopening alone.
3. **The answer.** A reverted switchover answers retryable `UNAVAILABLE`
   (`storage_unavailable`): nothing changed, and the operator retries,
   replaying the same `request_id`. No refusal code is added.
4. **Reachable recovery.** While admission is closed for a hand-off (in memory
   or by the record), the service serves `GetClusterStatus` and the
   `switchover` arm of `ChangeCluster` authenticated and authorized exactly
   as on an open primary but with no service audit, as a follower serves
   `promote` (Amendment 3 item 6): P must write nothing at its epoch, and an
   audit row is a frame. The switchover's own `Started` row, written before
   the hold, stays in the history (Amendment 2 item 4); a retry from the
   record skips steps 2 and 4 and writes nothing. Every other audited
   operation is refused as Amendment 1 item 3 states.
5. **Item 5 reads** "After step 4 there is no path back at P's epoch, except
   Amendment 5's revert while P still leads its term."
6. **Design tests.** Interface safety: no surface, field or refusal is added;
   no caller can request a revert, and none happens once another node could
   continue. Scale: one row rewrite of at most `MAX_CLUSTER_MEMBERS` entries,
   one bounded scan of the epoch's administration records.
7. **Proof**, a real-daemon test in `tests/replication_control_plane/`, RED
   first, tagged `CPC-013` and `REP-011`:
   `a_switchover_whose_transfer_fails_reverts_and_the_primary_resumes` (a
   test-fixtures hook fails the transfer; P answers `UNAVAILABLE`, releases a
   write, loses none, and a retry hands over).

### Amendment 6: a cluster change's audit names its change, so a reused `request_id` is refused (accepted 2026-12-04)

WP-984's final review found on 2026-12-04 that the `request_id` idempotency
Amendments 2 and 3 and ADR-0410 Amendment 8 decision 10.5 promise is
incomplete. `ChangeCluster` appends its service audit with no target, and a
replayable start matches a durable `Started` row by operation, principal,
ingress, targets and approval only. A retry that reuses a `request_id` with
another switchover target, rebootstrap member or promotion target is replayed
as the original, and on a primary that recorded its hand-off it transfers
leadership to a node never checked against `S_handoff`. Every other
idempotent surface refuses a reused key with another payload as
`IDEMPOTENCY_KEY_REUSE` (ADR-0374 decision 4); this applies the same rule.

1. **The target.** `ServiceAuditTargetV4`'s `oneof target` gains
   `ClusterChangeAuditTargetV1 cluster_change = 14`: `uint32 arm` (the
   `ChangeClusterRequest` field number of the change), `uint64 node_id` (the
   switchover target, the rebootstrap member, the promotion target, or the
   member, voter or learner the arm names; zero for `policy` and `init`),
   `uint64 second_node_id` (`replace`'s learner, else zero) and `bool
   accept_loss`. It is written only in `ServiceAuditRecordV5`, as the saga
   targets are, so no existing record changes. A `ChangeCluster` audit
   carries exactly one; its canonical key is the tag `0x0e` and the four
   fields big-endian.
2. **The match.** A replayable start matches its `Started` row only when
   that target is equal, so a reused `request_id` with another change is
   refused `IDEMPOTENCY_KEY_REUSE` with nothing written. `GetClusterStatus`
   keeps no target.
3. **The permission's replay.** `permit_accepted_loss` replays a record of
   the same `request_id` only when it names the same node; otherwise it is
   refused, and the operator is answered `IDEMPOTENCY_KEY_REUSE`.
4. **Fixtures.** One fixtures commit regenerates, for human review, the
   storage descriptors, schema hashes, durable inventory and a V5 vector
   with the new target.
5. **Design tests.** Interface safety: no request field, refusal or setting
   changes; a retry under the same key and change behaves as before, and a
   reused key can no longer act on another node. Scale: one fixed-size
   target per audit row.
6. **Proofs**, real-daemon tests in `tests/replication_control_plane/`, RED
   first, tagged `CPC-013`:
   `a_reused_switchover_request_id_with_another_target_is_refused` and
   `a_reused_rebootstrap_request_id_for_another_member_is_refused`.

### Amendment 7: a hand-off keeps the accepted-loss entries it closed (accepted 2026-12-04)

WP-984's final review found on 2026-12-04 that Amendment 4 item 1's
`handed_off` state holds no accepted-loss entries. If P hands off, X never
campaigns, and a later leader designates P again by a `Continue`, ADR-0410
Amendment 12 item 1 carries "every outstanding entry" from P's row, which now
holds none. P's permissions are lost although no other node was designated,
contrary to ADR-0410 Amendment 13 item 1 and the handbook. Amendment 5 item
1's revert re-derives the entries "from the permission and receipt records at
that epoch", but a `Continue` carries entries forward from earlier epochs,
whose permission records are not at that epoch; the implementation kept them
in the writer's memory instead, which a restart loses.

1. **The row.** `ControlHandoffV1` gains `repeated
   StoredReplicationAdministrationV1.AcceptedLossPermission
   accepted_loss_permissions = 6`, under Amendment 4 item 2's rules: unique
   and ascending by node id, at most `MAX_CLUSTER_MEMBERS`, each at the
   row's epoch. The hand-off transaction writes `handed_off` with exactly
   the entries of the `Active` row it replaces. No entry is added or removed
   while the row is `handed_off`: every permission and receipt is refused on
   it (Amendment 2 item 1).
2. **Continue.** A `Continue` of the same primary carries the outstanding
   entries of its row, `Active` or `handed_off`, as ADR-0410 Amendment 12
   item 1 states. Amendment 13 item 1's lapse at a `Continue` of another
   node and at a `Fork` is unchanged.
3. **Revert.** Amendment 5 item 1's "re-derived from the permission and
   receipt records at that epoch" reads: taken from the `handed_off` row,
   which is the permission record at that epoch. Nothing is kept in memory.
4. **Encoding.** An empty repeated field encodes no bytes, so the existing
   `handed_off` vector is unchanged; a vector with one entry is added. No
   catalog, namespace, table or key changes.
5. **Design tests.** Interface safety: no surface changes; an operator's
   committed permission no longer disappears silently when its primary is
   designated again after a hand-off. Scale: one row of at most
   `MAX_CLUSTER_MEMBERS` entries, already bounded.
6. **Proof**, a real-daemon test in `tests/replication_control_plane/`, RED
   first, tagged `CPC-029`:
   `a_permission_survives_its_primary_designated_again_after_its_own_hand_off`.

### Amendment 8: member streams write no audit row, and a switchover closes admission only for an attached target (accepted 2026-12-05)

A stress run of `a_reused_switchover_request_id_with_another_target_is_refused`
on 2026-12-05 found that a switchover can livelock. The stream-audit amendment
(SPEC "Accepted amendment: administrative replication stream audit") audits
every `StreamChangelog` establishment, so Amendment 1 item 1 counts it as an
audited operation. Amendment 5 item 4 refuses every audited operation while
admission is closed for a hand-off. The switchover's step 3 (Amendment 2 item
4) then waits for an acknowledgement that cannot arrive:

- The target's stream was establishing when P closed admission. Its
  `Succeeded` row was refused (`AdmissionClosed`) and the stream ended.
- Every reopen during the hold was refused `UNAVAILABLE` before it started.
  A quiet stream also ends at ADR-0416's 30 s idle limit, so the same thing
  happens to a stream that was attached.
- Each attempt held admission for L, reverted and answered `TARGET_BEHIND`.
- An operator retrying at once kept admission closed almost all the time, and
  the target's backed-off reopens kept landing inside a hold. The run saw 144
  reverts and 14 refused reopens in about four minutes; every thread was idle.

PostgreSQL logs a replication connection (`log_replication_commands`) and
writes no audit row for it. etcd's leadership transfer starts only once the
target's log matches the leader's. This amendment follows both.

1. **No audit rows for member streams.** A member stream is a
   `StreamChangelog` exchange that the cluster listener bound to a recorded
   member under ADR-0393 decision 8 (`CPC-021`) before it called the service.
   That covers each phase a member opens: `Follower` (resume on its
   registration hold), `Bootstrap` (a learner's or a rebuilt member's held
   snapshot, ADR-0393 decision 7), `Attach`, and `Tail` with a leaf that names
   a member. No member stream writes a service-audit row: no `Started`,
   `Succeeded`, `Denied`, `Cancelled` or `Failed`. Every other check is
   unchanged:
   - NET-004's credential and `ReplicateChangelog` authorization, and the
     service's current-policy rechecks before and after source admission;
   - decision 8's leaf binding, validity and membership rechecks;
   - ADR-0410's registration gate (`CPC-024`).

   A request refused before it is bound (`NOT_MEMBER`, no member, or a policy
   denial at binding) wrote no row before this amendment and writes none now.
   Unchanged and still audited: every stream on the application listener
   (backup, export, plain tails), `FenceEvidence`, and every stream in a
   deployment without a control plane.
2. **Operator log lines instead.** A primary logs each member stream it
   establishes as `RDB-LOG-0313` (member stream opened) and each one that ends
   as `RDB-LOG-0314` (member stream ended). A line names only:
   - the member's node id;
   - the phase: `follower`, `bootstrap`, `attach` or `tail`;
   - for `RDB-LOG-0314`, a closed reason class: idle limit, lifetime, source
     closed, refusal (its typed refusal name), denial, cancellation or
     transport failure.

   It carries no hold id, position, hash, address, certificate, credential or
   principal reference. Each (member, code, reason) is logged at most once a
   minute. The next line for it carries the number of lines it suppressed.
   The tracked set is bounded by `MAX_CLUSTER_MEMBERS` times the code-and-reason
   pairs, as `RDB-LOG-0312` is. Bounded security telemetry for a denial between
   frames is unchanged.
3. **Closed admission.** Amendment 1 item 1 no longer classifies
   `StreamChangelog` as audited on a member stream; the service learns that
   the stream is bound from the transport, never from the request. Amendment 1
   item 3 still refuses a member stream as retryable `UNAVAILABLE`, before it
   starts, while admission is closed for any reason other than a hand-off. A
   primary closed for a hand-off (Amendment 5 item 4, in memory or by the
   record) serves member streams as an open primary does. An open that is
   already establishing when the hold begins completes, because nothing in it
   asks the writer to append. The stream's acknowledgements take ADR-0413's
   path unchanged.
4. **Attached-target precondition.** Before Amendment 2 item 4's step 2, P
   checks the target. It closes admission only if both hold at that moment:
   - **Attached:** P holds an established, unclosed member stream bound to the
     target.
   - **Acknowledging:** on that stream, the target's latest accepted
     acknowledgement (its acknowledging open counts as one) either names P's
     durable tail, or was accepted less than L ago.

   Otherwise P answers `TARGET_BEHIND` at once. It has not closed admission,
   written no `ControlHandoffV1` and not held the gate. The switchover's
   `Started` row and its terminal row are written as for any refusal
   (Amendment 6). Step 3's wait of at most L, and its revert, are unchanged for
   a target that passed the check and then fell behind.
5. **Revert and retry bound.** A hold that ends without the target's
   acknowledgement reverts by Amendment 5 items 1 and 2 before the answer is
   sent: admission reopens when the revert transaction commits, never after
   the reply. After P reopens from a reverted hold, it closes admission for
   another switchover no sooner than L later. A switchover that arrives in that
   window answers `TARGET_BEHIND` with nothing closed. A retry loop can
   therefore hold admission closed for at most half of any interval of 2L,
   plus the drain.
6. **Text.** The acceptance commit amends SPEC:
   - **The stream-audit amendment:** it appends "Under a control plane a
     member stream, a `StreamChangelog` exchange the cluster listener bound
     to a recorded member under `CPC-021`, appends no service-audit row; its
     establishment and end are logged as `RDB-LOG-0313` and `RDB-LOG-0314`."
     The sentence "There is no unaudited success fallback" holds for every
     other establishment.
   - **§13.5:** its first paragraph gains "except a control-plane member
     stream (`CPC-005`)".
   - **`CPC-005`:** it appends "A member stream appends no service audit; a
     primary whose admission is closed MUST refuse it as retryable
     `UNAVAILABLE` before it starts, except while closed for a switchover
     hand-off, when it MUST serve it."
   - **`CPC-013`:** it appends "A switchover MUST close admission only while
     the target holds an established member stream whose latest
     acknowledgement names the primary's durable tail or was accepted within
     the lease duration, and otherwise MUST answer `TARGET_BEHIND` with
     admission never closed; a reverted hand-off MUST reopen admission before
     it answers, and the primary MUST NOT close admission for another
     switchover within one lease duration of that reopening."

   ADR-0413 decision 3's "Establishment is audited once" applies to every
   stream except a member stream. Amendment 1 item 1's exhaustive
   classification, and the stream-audit amendment's inventory entry, read
   with item 3.
7. **Design tests.**
   - **Interface safety:** no field, refusal, setting or command is added.
     No caller chooses whether a stream is audited: the transport's member
     binding decides, and an application listener stream cannot obtain it.
     A member's authority is unchanged and still recorded: `member add`,
     registration and every administrative command keep their audit.
   - **Scale:** two fewer audit rows per member stream, including the quiet
     30 s reopens, which today add frames to every idle cluster. At most
     `MAX_CLUSTER_MEMBERS` times the pairs of rate-limit entries. One
     timestamp per stream and one per primary for the retry bound.
8. **Proof**, real-daemon tests in `tests/replication_control_plane/`, each
   RED first and tagged `CPC-005` and `CPC-013`:
   - `a_switchover_whose_target_stream_drops_as_the_hold_begins_hands_over`.
     A test-fixtures hook closes the target's member stream once, as P closes
     admission. The switchover hands over within its first two attempts, and
     every write released before it is on the target. P's audit holds no
     `StreamChangelog` row for a member, and its log holds `RDB-LOG-0313` and
     `RDB-LOG-0314` for the target. RED: `TARGET_BEHIND` on every retry until
     the test's deadline.
   - `a_switchover_to_a_detached_target_is_refused_before_admission_closes`.
     A test-fixtures hook refuses the target's member stream opens on P. The
     switchover answers `TARGET_BEHIND`; P's hold hook reports no closure; a
     write issued during the call is released without waiting for a hold. A
     second switchover sent at once after a reverted hold is also answered
     `TARGET_BEHIND` with no closure. RED: P closes admission and holds L.
   - A riffdb-service test: a member-bound open on a writer closed for a
     hand-off is admitted and appends no audit; the same open closed for any
     other reason is refused before it starts; an unbound open is audited as
     before.
   - A riffdb-server test of item 2's rate limit and its bound.
   - The existing `a_switchover_to_a_lagging_target_is_refused_and_the_primary_keeps_serving`
     and `a_closed_writer_refuses_exactly_the_audited_operations` are updated
     for items 3 and 4.

Options considered:
- **Audit member streams unaudited only during a hand-off:** this keeps rows
  outside the hold, but makes the record depend on timing, and the quiet-stream
  frames remain.
- **Precondition alone:** it narrows the race but keeps it. A stream that
  ends during the hold, at the idle limit for example, still cannot reopen.
- **Back off in the harness:** this hides a livelock an operator retry loop
  reaches.

### Amendment 9: a switchover waits for its target to catch up before it closes admission (accepted 2026-12-06)

Amendment 8 item 4 refuses the first switchover on a quiet cluster. The
switchover's `Started` row (Amendment 2 item 4) is a frame appended before
the check, so P's durable tail is past every acknowledgement the target has
sent. On an idle cluster the target last acknowledged more than L ago: an
attached stream sends no keepalive acknowledgement, and reopens only at the
30 s idle limit. Both arms of the check fail, and P answers `TARGET_BEHIND`.
A retry a moment later usually passes, since the target has just
acknowledged the first attempt's rows, but `riffdb cluster switchover` does
not retry. etcd's `MoveLeader` waits, with the leader still serving, until
the transferee's log matches before it stops proposals. This amendment
follows it.

1. **Replaces Amendment 8 item 4.** After Amendment 8 item 5's check and
   before Amendment 2 item 4's step 2, P checks the target; a retry from the
   record (Amendment 2 item 5) skips this item, as it skips steps 2 and 4.
   The target is *attached* when P holds an established, unclosed member
   stream bound to it; the position the stream opened at is its first
   acknowledgement. A target that is not attached is answered
   `TARGET_BEHIND` at once. For an attached target, P notes its durable tail
   T and waits at most L, admission open and the gate not held, until the
   target has acknowledged T or later on a member stream bound to it under
   P's epoch; a stream ending during the wait does not end it, and an
   acknowledgement on a stream the target reopens counts. Once it has, P
   takes step 1's checks again, then step 2 (close admission, drain) and
   step 3, whose wait of at most L covers the writes admitted after T and the
   drain. A target that has not acknowledged T within L is answered
   `TARGET_BEHIND`. Either refusal writes no `ControlHandoffV1`, never closes
   admission and never holds the gate; the switchover's `Started` row and its
   terminal row are written as for any refusal (Amendment 6). Step 3's revert
   is unchanged for a target that caught up and then fell behind.
2. **Amendment 8 item 5 is unchanged.** Its retry bound starts whenever P
   reopens from a reverted hold (after step 3 times out, or after Amendment
   5's revert); a switchover arriving within it is answered `TARGET_BEHIND`
   before item 1's wait. A switchover refused in item 1 closed nothing and
   starts no bound.
3. **Text.** The acceptance commit replaces `CPC-013`'s sentence "A
   switchover MUST close admission only while the target holds an
   established member stream whose latest acknowledgement names the
   primary's durable tail or was accepted within the lease duration, and
   otherwise MUST answer `TARGET_BEHIND` with admission never closed" with
   "A switchover MUST close admission only once the target, on an
   established member stream, has acknowledged the primary's durable tail as
   it stood when the switchover began waiting for it, and MUST answer
   `TARGET_BEHIND`, with admission never closed, when the target is not
   attached or has not acknowledged that tail within the lease duration".
   The rest of the sentence is unchanged.
4. **Design tests.**
   - **Interface safety:** no field, refusal, setting or command is added. The
     wait is bounded by L, during which P serves as before, so a switchover
     never pauses writes or reads for a target that cannot catch up.
   - **Scale:** one bounded wait per switchover, on the stream's existing
     acknowledgements. No periodic timer, keepalive or row is added. The
     pause shortens to the drain plus the target's replication lag, because
     the hold starts only once the target has caught up.
5. **Proof**, real-daemon tests in `tests/replication_control_plane/`, RED
   first and tagged `CPC-013`:
   - `a_switchover_on_a_quiet_cluster_hands_over_at_its_first_attempt_through_the_cli`.
     Three voters are formed and left idle for longer than L. A test-fixtures
     hook ends the target's member stream once while idle, so the stream it
     reopens carries its open as its only acknowledgement, as after the idle
     limit. One `riffdb cluster switchover --target 2` on the primary then
     hands over at its first attempt, and every write released before it is
     on the target. RED: `cluster_target_behind`.
   - Amendment 8's `a_switchover_to_a_detached_target_is_refused_before_admission_closes`
     holds unchanged. `a_switchover_to_a_lagging_target_is_refused_and_the_primary_keeps_serving`
     asserts that the target, which never catches up, is refused after L with
     no hold taken and nothing recorded.

Options considered:
- **Compare against the tail before the `Started` row:** the smallest change,
  but the service would have to capture the tail before its audit append and
  pass it across the port. It also still refuses a target whose quiet stream
  has not acknowledged within L.
- **A keepalive acknowledgement:** this adds traffic to every idle cluster to
  serve a rare command, and still races the `Started` row.

### Amendment 10: out-of-band rollback detection for a control-plane member (accepted 2026-12-14)

ADR-0387 assumption A1 assumes no out-of-band rollback of a member's data
directory or disk image (file backup restore, volume snapshot, or VM snapshot).
Restoring an earlier copy of `<database>.control.redb` (with or without
`<database>.redb`) could let a member forget a persisted vote or a durable
changelog acknowledgement it already sent. This amendment replaces silent
assumption A1 with two complementary detection layers that run on a single-disk
deployment with no second volume and no external service, refusing start with a
typed remedy (`riffdb cluster member replace`) before the member votes,
acknowledges, or serves.

1. **Same-disk external monotonic counter (directory-level rollback).**
   - `<database>.control.redb` `META` gains `rollback_counter` (`u64`, starting
     at `1` on creation) and `RedbMaintenanceStorage` owns a sibling durable
     file `<backup_root>/.maintenance/control-rollback.v1` outside the database
     data directory on the same disk (next to `control-join.v1`, under
     `ControlStoreCustody`), carrying canonical checksummed
     `{ version: 1, cluster_id, node_id, counter: u64, max_acked_epoch: u64, max_acked_sequence: u64 }`.
   - **Crash-safe write order:** Every durable control-store mutation (`create`,
     `save_vote`, `append`, `install_snapshot`) increments `rollback_counter` in
     `<database>.control.redb` first (immediate durability), then durably writes
     and fsyncs `control-rollback.v1` with the new counter *before* returning or
     sending any control reply (`VoteReply`, `AppendResponse`,
     `InstallSnapshot`, `FrontierReport`). Clean shutdown and `FrontierReport`
     likewise advance `(max_acked_epoch, max_acked_sequence)` in
     `control-rollback.v1` without adding any per-write fsync to the data hot
     path.
   - **Start check (before opening Raft, replication, or serving):**
     - If `control-rollback.v1` exists with a different `(cluster_id, node_id)`
       than `<database>.control.redb`, or exists without a control store, or has
       `counter > store.rollback_counter`, or has
       `(max_acked_epoch, max_acked_sequence) > store_durable_tail` (with
       `max_acked_epoch > 0`), start MUST fail closed with
       `ControlRollbackDetected` naming `riffdb cluster member replace`.
     - If `store.rollback_counter > file.counter` (crash between committing the
       control store and updating the sibling file, before any reply was sent),
       startup advances `control-rollback.v1` forward to
       `store.rollback_counter` (fsynced) and proceeds with zero false
       positives.
     - If a durable quarantine marker
       `<backup_root>/.maintenance/control-rollback-quarantine.v1` exists for
       this identity, start MUST fail closed with `ControlRollbackDetected`
       immediately even offline.
2. **Peer-held per-member high-water marks (whole-disk / VM snapshot rollback).**
   - Each voter's `<database>.control.redb` `META` stores a bounded map
     `peer_high_water` (keyed by `ControlNodeIdV1`, strictly bounded by current
     membership `<= MAX_CONTROL_MEMBERS_V1`), recording per member
     `(counter: u64, voted_term: u64, acked_epoch: u64, acked_sequence: u64)`.
   - **Updates (zero hot-path fsyncs):**
     - Every voter durably advances `peer_high_water[m].voted_term` and
       `peer_high_water[m].counter` in `<database>.control.redb` when it
       observes a persisted vote or control RPC from `m` (`Vote`, `VoteReply`,
       `Append`, `InstallSnapshot`, `FrontierReport`; `PreVote` never advances
       `voted_term`). A candidate persists `m`'s `VoteReply` high-water mark
       before counting `m`'s vote toward winning the term.
     - The primary updates `peer_high_water[m].(acked_epoch, acked_sequence)` in
       memory immediately upon receiving follower `m`'s changelog
       acknowledgement (before counting it for quorum release), piggybacks the
       bounded `peer_high_water` map on `Append` heartbeats and
       `InstallSnapshot` so every voter persists it at heartbeat cadence (and on
       clean shutdown, leadership yield, or before answering `RollbackCheck`),
       with zero extra fsyncs on the commit hot path.
     - Entries for members removed from committed membership are pruned when
       membership commits (such members are already refused `NOT_MEMBER`).
   - **Pre-participation startup check (`ControlPlaneService/RollbackCheck`):**
     - Every multi-voter member starting over an existing control store MUST run
       an authenticated `RollbackCheck` RPC (same member-CA mTLS, replication
       capability, and `ControlPeerV1` header checks as existing control RPCs)
       to every other voter in its membership *before* accepting votes, starting
       its follower receiver, or opening serving admission.
     - The request carries
       `(local_counter, local_vote_term, local_durable_epoch, local_durable_sequence)`.
       Each peer answers with the component-wise maximum of its durable
       `peer_high_water[m]` and its live in-memory high-water for `m`, plus
       whether `m` has been removed from a newer membership.
     - If **any** voter reports `observed_counter > local_counter`,
       `observed_voted_term > local_vote_term`,
       `(observed_acked_epoch, observed_acked_sequence) > (local_durable_epoch, local_durable_sequence)`,
       or that `m` was removed from membership, `m` writes
       `control-rollback-quarantine.v1` (fsynced) and fails closed with
       `ControlRollbackDetected` naming `riffdb cluster member replace`.
     - `m` begins normal control-plane participation only once either (a) every
       other voter has answered clean, or (b) at least `Q - 1` other voters
       (forming a majority of every voter configuration with `m`, preserving
       single-fault restart liveness at `N = 3`) have answered clean and one
       lease duration `L` has elapsed for remaining unreachable peers to reply.
   - **Ongoing peer enforcement:** `ControlPeerV1` carries optional additive
     `sender_rollback_counter` (field 4), and `ControlRpcRefusalV1` adds
     `MEMBER_ROLLED_BACK` (field 8). If any peer later receives a control RPC
     from `m` with a `rollback_counter` or `vote_term` strictly below
     `peer_high_water[m]`, it refuses with `MEMBER_ROLLED_BACK`; receiving
     `MEMBER_ROLLED_BACK` from any authenticated voter causes `m` to close
     admission synchronously, write `control-rollback-quarantine.v1`, and halt
     with `ControlRollbackDetected`.
3. **Safety proof sketch (no double-vote and no forgotten acknowledgement).**
   - **Directory-level restore (any fault count, including offline peers):**
     Write order (1) guarantees that before `m` sends any `VoteReply` for term
     `t`, `control-rollback.v1` is fsynced at `counter >= K_t`. Any restored
     `<database>.control.redb` lacking that vote holds
     `counter < K_t <= file.counter`, so Layer 1 refuses start before `m` can
     vote, acknowledge, or serve.
   - **Whole-disk / VM snapshot restore (single-fault model: at most one voter
     rolled back while remaining voters are intact):**
     - *No double-vote in term `t`:* Any vote `m` granted in term `t` that
       elected candidate `C` (or was observed by any peer) was durably recorded
       in `peer_high_water[m].voted_term >= t` on `C` (and propagated to live
       voters via heartbeats) before `C` won term `t`. When rolled-back `m`
       restarts, `m` cannot cast a vote until `RollbackCheck` receives clean
       replies from all live voters (or a majority after `L`). Since `C` (and
       any voter that received `C`'s heartbeats) is live and holds
       `voted_term >= t > local_vote_term`, `m` is refused with
       `ControlRollbackDetected` before voting; if `C` was transiently
       partitioned during `L`, `C` refuses `m`'s next RPC with
       `MEMBER_ROLLED_BACK` and `m` halts.
     - *No forgotten acknowledgement `(e, s)`:* Any follower acknowledgement
       `(e, s)` that `m` sent to primary `P` was recorded in `P`'s
       `peer_high_water[m]` before `P` released the quorum write (and propagated
       to voters on heartbeats). On restart, `P` (or any voter holding the
       propagated mark) reports `(e, s) > local_durable_tail`, refusing `m`
       before it can report a rolled-back frontier, vote, or serve. Legitimate
       truncation/re-bootstrap under ADR-0387 decision 10 never trips this check
       because truncation never discards a quorum-acknowledged frame and moves
       `m` to a strictly higher epoch `e' > e` (so `(e', s') > (e, s)`). (Two
       simultaneous failures — e.g. permanently destroying `P` while also
       whole-disk rolling back `m` before heartbeat propagation at `N = 3` —
       exceeds single-fault tolerance, which is information-theoretically
       undetectable without external state.)
4. **Design tests.**
   - **Interface safety:** Adds refusals only (`ControlRollbackDetected`,
     `MEMBER_ROLLED_BACK`). Zero override, force, reset-counter, or unfence
     commands or flags are added; the sole operator remedy is
     `riffdb cluster member replace` onto an empty data directory.
   - **Scale:** One fixed-size `control-rollback.v1` record per member; one
     `peer_high_water` map per voter strictly bounded by
     `MAX_CONTROL_MEMBERS_V1`; zero per-write fsyncs on the data hot path.
   - **Single-disk compatibility:** `control-rollback.v1` lives in
     `<backup_root>/.maintenance/` beside `control-join.v1` on the same single
     disk; no second volume or external service is required.
5. **Proof** (real-daemon tests in `tests/replication_control_plane/`, RED then
   GREEN, tagged `REP-005`):
   - `directory_rollback_of_a_member_is_refused_before_it_votes_acknowledges_or_serves`
     (copy a voter's data directory, advance terms and writes, restore only the
     data directory leaving `<backup_root>/.maintenance/` intact, restart, and
     prove refusal with `member replace` remedy and zero votes/acks/serving).
   - `whole_node_rollback_of_a_member_is_refused_by_peer_high_water_marks_before_it_votes_acknowledges_or_serves`
     (copy the voter's entire directory tree including
     `<backup_root>/.maintenance/`, advance terms and quorum-acknowledged writes,
     restore the whole node, restart on a single-disk layout, and prove refusal
     via peer high-water marks before voting, acknowledging, or serving,
     followed by clean recovery via `member replace`).

Options considered:
- **External counter alone:** fails on whole-disk / VM snapshot rollback because
  `<backup_root>/.maintenance/` rolls back with `<data_dir>`. Rejected.
- **Synchronous per-ack `control.redb` fsync on the primary:** adds a second
  fsync to every quorum write (violating ADR-0178/ADR-0387) without improving
  the 2-fault permanent-primary-loss case. Rejected.
- **Require all `N - 1` peers unconditionally at startup:** deadlocks a clean
  reboot of a healthy voter at `N = 3` whenever one peer is permanently dead,
  preventing `member replace`. Rejected in favor of querying all voters with the
  `L`-bounded majority completion rule plus ongoing runtime `MEMBER_ROLLED_BACK`
  enforcement.

## Options considered

1. **Control-plane Raft through OpenRaft (chosen):** proven election, lease and
   membership, for a fast-moving dependency, a store and heartbeats per
   database, epoch gaps and a binding we model-check.
2. **Repair the custom protocol:** format changes and unproven joint consensus.
3. **Full Raft data path:** a second fsync on the hot path and changed
   acknowledgement (ADR-0178's objection). Rejected.
4. **External coordinator (etcd):** another failure domain, still this
   binding. Rejected. Annex section 3 weighs raft-rs; 4.9 the read guards.

## Consequences

- A dead voter needs an operator replacement; losing a majority stops writes;
  truncation can cost a full bootstrap (annex 4.6).
- ADR-0385's failover, partition and membership scenarios need WP-983 to
  WP-985 (earlier receipts are `partial`); profile A is three voters plus one
  learner (maintainer, 2026-11-21). Deferred: lost-majority recovery, automatic
  replacement, route placement, mixed-version clusters.
- Control RPCs are not audited (WP-984): they run at heartbeat rate, are
  served while no data generation (which holds the audit log) serves
  (ADR-0393 Amendment 1), and confer no authority: only the audited `member
  add` and the member CA confer it (ADR-0393). Their `UNAUTHENTICATED` and
  `NOT_MEMBER` refusals are counted per refusal and method, with no identity.
- A switchover can take about 3L plus the drain (Amendment 9): the catch-up
  wait, step 3's wait and step 6's wait for the target's designation. With L
  above about 10 s that exceeds the default 30 s client deadline, and the
  caller sees an unknown outcome it resolves by retrying the request id.

## Standing design tests

- **Interface safety:** No application surface changes. No operator command
  expresses an epoch, term, vote, designation, forced membership, unfence, or a
  promotion that can lose a quorum-acknowledged commit; automatic truncation
  covers only proven never-acknowledged suffixes, and accepted loss exists only
  outside quorum epochs, named and recorded; no request skips confirmation.
- **Scale:** only control entries enter Raft; one bounded group per database.

## Checks

Each CPC requirement is tagged on a public-boundary test or CI-wired script:
library probes; confinement check; control-store crash matrix; explored model
of decisions 5 to 10 with truncation; real-daemon partition, pause, frozen
clock, kill, membership and restore tests at N = 3 plus a learner; profile A.
