---
adr: "0387"
title: Raft Control Plane For Leadership Membership And Fencing
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840; the Consequences bullet on unaudited control RPCs accepted in session, 2026-12-02, exact text as it stands at 3be8176f8; Amendment 1 accepted in session, 2026-12-02, exact text as it stands at 5db490ea4'
requires: [ADR-0072, ADR-0093, ADR-0178, ADR-0337, ADR-0353, ADR-0358, ADR-0366, ADR-0374, ADR-0375, ADR-0376, ADR-0384]
amends: [ADR-0093, ADR-0178, ADR-0337, ADR-0353, ADR-0374, ADR-0375, ADR-0376]
supersedes: [ADR-0358, ADR-0366]
requirements: [REP-001, REP-003, REP-005, REP-006, REP-011, CPC-001, CPC-002, CPC-003, CPC-004, CPC-005, CPC-006, CPC-007, CPC-008, CPC-009, CPC-010, CPC-011, CPC-012, CPC-013, CPC-014, CPC-015, CPC-016, CPC-017, CPC-018, CPC-019, CPC-020]
packages: [WP-980, WP-981, WP-982, WP-983, WP-984, WP-985, WP-987]
# No deferred obligation: no proof exists before building. Each proof is a
# pending requirement CPC-001..CPC-020 owned by one package, worded in
# docs/architecture/CONTROL-PLANE-CONSENSUS-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the packages by the acceptance commit.
# Amendment 1's proofs, listed in its item 9 and tagged CPC-005, become
# obligations once they exist:
# a_primary_without_admission_refuses_audited_requests_and_keeps_serving,
# a_primary_losing_admission_with_audits_in_flight_keeps_serving and the
# riffdb-service test that a closed writer refuses exactly the audited
# operations.
obligations: []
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
