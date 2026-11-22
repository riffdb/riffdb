---
adr: "0387"
title: Raft Control Plane For Leadership Membership And Fencing
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0072, ADR-0093, ADR-0178, ADR-0337, ADR-0353, ADR-0358, ADR-0366, ADR-0374, ADR-0375, ADR-0376, ADR-0384]
amends: [ADR-0093, ADR-0178, ADR-0337, ADR-0353, ADR-0374, ADR-0375, ADR-0376]
supersedes: [ADR-0358, ADR-0366]
requirements: [REP-001, REP-003, REP-005, REP-006, REP-011]
packages: [WP-980, WP-981, WP-982, WP-983, WP-984, WP-985]
# No deferred obligation: no proof exists before building. Each proof is a
# pending requirement CPC-001..CPC-016 owned by one package, worded in
# docs/architecture/CONTROL-PLANE-CONSENSUS-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the packages by the acceptance commit.
obligations: []
review_triggers:
  - An OpenRaft type, error or feature flag is named outside the private modules of riffdb-replication, or the pin, feature set or leader-id mode changes beyond a 0.10.x patch.
  - An application command, outcome, event, changelog frame, registration or hold is written to the Raft log, or a Raft write joins the commit hot path.
  - A write is admitted or a result released without leadership, the node's own applied designation and an unexpired data lease, or a lease is credited from anything but a quorum-acknowledged heartbeat send time.
  - A node applies or acknowledges a frame of an epoch lower than its persisted vote, or a designation is committed without sealed frontier reports from a majority of every voter configuration.
  - A path discards a node's history suffix, changes membership, or designates a less advanced node without an explicit operator command and a durable record.
  - A deployment without a control plane gains a control store, a Raft task or an admission check.
---
# ADR-0387: Raft Control Plane For Leadership Membership And Fencing

## Context

ADR-0337 decisions 2 and 3 and ADR-0358 hand-built election, voter exclusion
and the primary lease. The investigation of 2026-11-21 found [P]: candidates
all propose epoch + 1 and durably self-promise it, so split votes are
permanent; a node that promised exits its receiver on `StaleEpoch`, so it tries
once; membership is the static `voters` list, so a new primary counts the dead
voter and its own hold and never admits writes, and other followers are
stranded; and the lease is credited when the serialised, paced durable
acknowledgement completes (60 ms to 3.4 s), so a writing primary self-fences
and can believe itself leased after a voter's 1.05 L exclusion lapsed. Commit
4439baebd fixed only a voter's own exclusion. The rest of the repair is Raft,
re-derived by hand without its evidence.

On 2026-11-21 the maintainer moved 0.3.0 automatic failover to a proven Raft
for the control plane only; the commit coordinator, Changelog V3 stream, async
followers, ADR-0337 decision 1, incarnations, holds, registrations and explicit
accepted-loss promotion stay. Boundary 10 and critical-dependency review apply;
REP-001 forbids Raft; ADR-0178 rejected OpenRaft for changing acknowledgement
and the hot path, which this does not. [R] read, [P] probed, [U] unverified.

## Decision

1. **Library.** OpenRaft `=0.10.1`, `default-features = false`, features
   `["tokio-rt"]`, single-leader-per-term leader id (`leader_id_std`), under
   the dependency review in annex section 3 [P: licences, `cargo deny`, tree,
   unsafe inventory, release history]. It ships what decisions 6 and 7 need:
   lease credited at heartbeat send time, vote refusal under a live lease,
   pre-vote, leadership transfer and joint consensus [R: crate protocol docs;
   WP-980 pins each by test]. Maintainer, 2026-11-21: accepted at this pin,
   which may move within 0.10.x once WP-980's tests pass; minor or major stops.
2. **Confinement.** Only a new crate, `riffdb-replication`, depends on
   OpenRaft; it has its own layer between `riffdb-commit` and `riffdb-service`
   in `scripts/check-crate-graph`, and only `riffdb-server` depends on it. No
   public item, proto message, storage key, durable record, public error, log
   or metric field names an OpenRaft type; `scripts/check-consensus-confinement`
   in `./scripts/ci-all` enforces it. An OpenRaft fatal error closes admission
   and never aborts. The crate is `#![forbid(unsafe_code)]`.
3. **Raft log.** A closed set: `ClusterInit` (database id, cluster id, epoch
   base); joint-consensus membership whose node records carry node id,
   endpoint, TLS server identity, registration hold id and voter or learner;
   `DesignatePrimary` (node, epoch, `Fork` or `Continue`, anchor incarnation,
   sequence and history hash, reports digest, accepted loss); library blank
   entries. Records are versioned protobuf with fixtures. Application
   transactions, outcomes, events, frames, registrations and holds never enter
   it; the commit coordinator stays the only assigner of commit sequences.
4. **Epoch is the term.** A designation's epoch is the epoch base plus the term
   that commits it; `ClusterInit` sets the base to the store's epoch [U1:
   WP-980 may seed the vote so the base is 0]. Epochs only increase, may skip,
   and each names one leader. Each new term needs a designation before writes:
   the previous primary re-elected designates `Continue` (incarnation kept,
   continuous anchor, as ADR-0353 switchover); any other designee after a
   failure designates `Fork` (new incarnation by the ADR-0072 stamp path, as
   REP-005). V3 frames already bind the epoch [R: `ChangelogFrameBindingV3`],
   so frames do not change; code assuming epoch + 1 goes [U2: WP-980 lists it].
5. **Admission.** The coordinator admits a write, and releases a locally
   durable result or a linearizable read, only while the node is OpenRaft
   leader at term t, has applied its own designation at base + t, and holds an
   unexpired data lease. The binding publishes epoch and deadline into a
   lock-free cell from OpenRaft's metrics watch; a check is one atomic load and
   one clock read, with no await, I/O or lock. Loss closes admission for that
   epoch as `CoordinatorFenceHandle` does [R]; a failed release revalidation
   returns `OutcomeUnknown`. A new designation opens a new admission generation
   in process [U3: WP-983; else the switchover role transition is reused].
6. **Frontier-respecting designation.** (a) A member applies or acknowledges a
   frame of epoch e only while its persisted vote maps to e. The primary counts
   an acknowledgement only from a voter naming its epoch, and in a joint
   configuration needs the condition in each. (b) A new leader at term t is not
   yet primary: it collects reports (vote term, incarnation, applied sequence,
   history hash) by a bounded concurrent RPC from a majority of every voter
   configuration, itself included, counting only votes of term t or later.
   (c) If a reporter is strictly ahead, it transfers leadership to the most
   advanced, which repeats (b); otherwise it commits its own designation with
   its applied head as anchor. Equal sequences with different hashes fail
   closed; a failed transfer is retried after the election timeout. (d) A
   quorum-acknowledged commit is durable on the primary and K voters that
   acknowledged under its epoch; applied positions only grow, and K + 1 plus a
   majority exceeds N (decision 8), so a sealed report covers it and the
   designee holds it. This replaces ADR-0337's epoch vote and certificate.
   (e) Later commits were never quorum-acknowledged and resolve by same-key
   retry; designation and receipt record the anchor, reports and lower-bound RPO.
7. **Lease.** OpenRaft's leader lease is L (`lease_duration_ms`), heartbeats at
   most L/4 apart, pre-vote on; a follower refuses votes for L after the last
   heartbeat and does not campaign before L plus the election timeout [R:
   OpenRaft docs; WP-980 tests]. The data lease ends at t_s + L(1 − ρ)/(1 + ρ):
   t_s is the send time of the newest heartbeat round acknowledged by a
   majority of every voter configuration (`last_quorum_acked`) on the leader's
   `CLOCK_BOOTTIME` (existing `rustix` edge); ρ is `max_clock_rate_error_ppm`
   (default 50,000, range 1,000 to 100,000). Assumed: monotonic clocks and
   relative rate error at most ρ; a stopped follower clock only delays its
   vote; a leader `CLOCK_BOOTTIME` jump over the monotonic clock beyond L/100
   fences the epoch until a later heartbeat is quorum-acknowledged [U4: VM
   pause; WP-985, ADR-0385]. So the leader self-fences before any voter can
   vote again, and changelog acknowledgements are no lease input. Under quorum
   acknowledgement no acknowledged write depends on clocks (6d).
8. **Membership.** Voters and learners are the Raft membership, changed only by
   joint consensus through decision 12; configuration `voters` is removed, and
   asynchronous followers are learners. Adding is register, bootstrap, learner,
   then voter once caught up; replacing a dead voter is one joint change, never
   automatic; the designated primary leaves only after a transfer. With N
   voters including the primary, a change is refused if K falls outside
   ceil(N/2) − 1 to N − 1 or N exceeds `MAX_REPLICATION_VOTERS_V1`. A new
   primary ensures, through the audited path, a registration for every member
   and learner before writes [U5: WP-984 probes replicated registrations]. A
   member's registration cannot be retired; retirement needs leadership, lease
   and quorum acknowledgement, and member removal replaces the dead-voter skip
   of ADR-0374 decision 5 and ADR-0376. No majority, no designation: restart
   voters or restore; no forced reset in 0.3.0 (maintainer, 2026-11-21).
9. **Automatic failover** (maintainer, 2026-11-21) is refused without a control
   plane and `commit_acknowledgement = "quorum"` within decision 8; it permits a
   `Fork` of the decision 6 designee, otherwise only `Continue` or `promote`.
10. **Re-attach.** Members and learners read the designee from applied control
    state and reconnect with their hold. A prefix at or below the anchor
    resumes, across a `Fork` through ADR-0384's inheritance fact [U6: WP-984
    probes, builds it if absent]. A node beyond the anchor, the deposed primary
    included, is refused as `history_diverged`, keeps its data, degrades health,
    and rejoins only by `riffdb follower rebootstrap`, whose audited receipt
    records the discarded range. Roles come from applied control state only.
11. **Persistence.** Per database, `<database>.control.redb` beside the
    database, in `riffdb-storage-redb` behind a `riffdb-storage-api` port of
    RiffDB types: its own writer, immediate durability on every vote, append,
    purge and snapshot, under the exclusive maintenance owner [U7: WP-981].
    Never journaled, written by the coordinator, backed up or archived; a few
    KiB, snapshotted and purged within bounds; heartbeats write nothing [U8:
    WP-980 counts fsyncs]. At start an own designation not yet cut over resumes
    promotion through existing receipts, and a lineage below another node's
    designation starts as a fenced follower.
12. **Operator surface** (`riffdb cluster`, administrative gRPC, today's fence,
    switchover and promotion authorities, never an application role): `init`
    (single voter, `Continue`, no fork); `status`; `member
    add|promote|remove|replace`; `switchover --target` (drain behind
    `CutoverHoldGate` to `S_handoff`, transfer, `Continue` at `S_handoff`, former
    primary attaches at `S_handoff + 1`); `promote --target [--accept-loss]`
    with a live majority, refused under quorum acknowledgement unless the target
    is the decision 6 designee, needing `--accept-loss` under local
    acknowledgement unless the previous primary reported the target's frontier,
    its receipt recording every report and the RPO. No command names an epoch,
    term, vote or designation, forces membership or unfences. Non-control
    deployments keep follower fence, promote, failover and switchover;
    `QuorumFenceCertificateV1`, `RequestReplicationEpochVote`, voter exclusion,
    `promised-epoch.v1` and the lease tracker are removed.
13. **No control plane, no cost.** Without `[server.replication.control_plane]`
    there is no control store, Raft task or lease check; PERF-008 holds (ADR-0171).
14. **Migration.** Offline only. After ADR-0384 decision 18 starts the converted
    primary, the operator runs `cluster init`, bootstraps followers and adds
    members. Configured `voters` is refused with a typed remedy;
    ADR-0384's conversion deletes `promised-epoch.v1`; 0.2.5 peers are refused.
15. **Supersession and SPEC.** Supersedes ADR-0358 and ADR-0366. Amends ADR-0337
    (decision 1 kept, 2 and 3 replaced), ADR-0353 decision 3 (switchover by
    decision 12 under a control plane), ADR-0374 decision 5, ADR-0375 decision 6
    (removed), ADR-0376's retirement gating, ADR-0178 option 2 and ADR-0093
    section 8. The acceptance commit applies annex section 2 verbatim and adds
    CPC-001 to CPC-016 from section 1; the annex at the accepted revision is
    part of this record.

## Options considered

1. **Control-plane Raft through OpenRaft (chosen):** proven election, lease and
   membership; costs a fast-moving critical dependency with unsafe code, a
   store and heartbeats per database, epoch gaps, and a binding (decisions 5 to
   7) that is ours to model-check. raft-rs is weighed in annex section 3.
2. **Repair the custom protocol** (escalating epochs, pre-vote, abandonment,
   durable election loop, L/3 renewals, send-time credit): each a protocol and
   format change, and membership still needs hand-built joint consensus with
   no external evidence. Comparable cost, less assurance.
3. **Full Raft data path:** one mechanism, but a second fsync or journal
   replacement on the hot path, changed acknowledgement (ADR-0178's
   objection), and rewritten followers and changelog. Rejected.
4. **External coordinator (etcd):** proven, but another cluster to run, secure
   and upgrade against `docs/VISION.md`'s one failure domain, wall-clock TTL
   leases, fencing still needs this binding, useless for one node. Rejected.

## Consequences

- A dead voter needs an operator replacement; losing a majority stops writes.
- ADR-0385's failover, partition and membership scenarios name WP-983 to
  WP-985 as prerequisites (earlier receipts are `partial`); profile A is three
  voters plus one learner (maintainer, 2026-11-21). Deferred: lost-majority
  recovery, automatic replacement, route placement, mixed-version clusters.

## Standing design tests

- **Interface safety:** No application surface changes. No operator command
  expresses an epoch, term, vote, designation, forced membership, unfence, or a
  promotion that can lose a quorum-acknowledged commit; accepted loss exists
  only under local acknowledgement, named and recorded; intersection-breaking
  membership is refused; no request skips the lease.
- **Scale:** Raft carries only control entries, so commit cost is independent
  of it; membership, reports, log and store are bounded; each of up to 32
  databases has its own group. Nothing assumes co-located storage.

## Checks

Each CPC requirement (annex section 1) is tagged on a public-boundary test or a
CI-wired script: library probes (WP-980); `scripts/check-consensus-confinement`,
a control-store crash matrix and an explored-schedule model of decisions 5 to 7
(WP-981, WP-983); real-daemon partition, pause and kill tests with the three
failing repro tests of 2026-11-21 green (WP-983 to WP-985); ADR-0385 profile A.
