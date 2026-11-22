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
# pending requirement CPC-001..CPC-019 owned by one package, worded in
# docs/architecture/CONTROL-PLANE-CONSENSUS-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the packages by the acceptance commit.
obligations: []
review_triggers:
  - An OpenRaft type, error or feature flag is named outside the private modules of riffdb-replication, or the pin, feature set or leader-id mode changes beyond a 0.10.x patch.
  - An application command, outcome, event, changelog frame, registration or hold is written to the Raft log, or a Raft write joins the commit hot path.
  - A write is admitted or a result released without leadership, the node's own applied designation and an unexpired data lease, or a lease is credited from anything but a quorum-acknowledged heartbeat send time.
  - A node applies or acknowledges a frame of an epoch lower than its persisted vote, or a designation is committed without sealed frontier reports from a majority of every voter configuration, or reports are ranked other than by (last-frame epoch, sequence).
  - A configuration dropping a voter takes effect before the new configuration alone covers the highest quorum-acknowledged sequence, or OpenRaft's single-step change_membership is used.
  - A voter starts without its control store, is restored, wiped or rewound while a member, or a suffix is truncated that the never-quorum-acknowledged proof does not cover, or without its durable receipt.
  - Leadership transfer or a campaign is sent before write and read admission is closed.
  - A deployment without a control plane gains a control store, a Raft task or an admission check.
---
# ADR-0387: Raft Control Plane For Leadership Membership And Fencing

## Context

ADR-0337 decisions 2 and 3 and ADR-0358 hand-built election, voter exclusion
and the primary lease. The investigation of 2026-11-21 found [P]: candidates
all propose epoch + 1 and durably self-promise it, so split votes are
permanent; a node that promised exits on `StaleEpoch`, so it tries once;
membership is the static `voters` list, so a new primary counts the dead voter
and its own hold and never admits writes; and the lease is credited when the
paced durable acknowledgement completes (60 ms to 3.4 s), so a writing primary
self-fences and can believe itself leased after a voter's exclusion lapsed.
Commit 4439baebd fixed only a voter's own exclusion; the rest is Raft.

On 2026-11-21 the maintainer moved 0.3.0 automatic failover to a proven Raft
for the control plane only; the commit coordinator, Changelog V3 stream, async
followers, ADR-0337 decision 1, incarnations, holds, registrations and explicit
accepted-loss promotion stay. Boundary 10 and critical-dependency review apply;
REP-001 forbids Raft; ADR-0178 rejected OpenRaft for changing acknowledgement
and the hot path, which this does not. [R] read, [P] probed, [U] unverified.
The annex's normative detail (sections 4 and 5) is part of this record.

## Decision

1. **Library** (maintainer, 2026-11-21). OpenRaft `=0.10.1`, default features
   off, `tokio-rt` only, `leader_id_std`; the pin may move within 0.10.x once
   WP-980's tests pin each behaviour relied on. Review in annex section 3 [P].
   Read in 0.10.1 source [R], each pinned by a WP-980 test: the leader lease is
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
   OpenRaft fatal error closes admission, never aborts; unsafe code is forbidden.
3. **Raft log.** A closed set: `ClusterInit` (database id, cluster id, epoch
   base); membership whose node records carry node id, endpoint, TLS identity,
   registration hold and role; `DesignatePrimary` (node, epoch, `Fork` or
   `Continue`, anchor, reports digest, accepted loss); library blank entries;
   versioned protobuf with fixtures. Application transactions, outcomes,
   events, frames, registrations and holds never enter it; the commit
   coordinator stays the only assigner of commit sequences.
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
   its own designation at base + t, and its data lease is unexpired. The cell
   holds epoch and deadline from OpenRaft's metrics watch; a check is an atomic
   load and a clock read, with no await, I/O or lock; a read checks after its
   snapshot is taken. The binding closes write and read admission
   synchronously before it sends a transfer or a vote request. Loss closes the
   epoch, as `CoordinatorFenceHandle` does [R]; a failed release check returns
   `OutcomeUnknown`. A new designation opens a new admission generation [U3:
   WP-983; else the switchover role transition is reused].
6. **Frontier-respecting designation.** (a) A member stops applying frames of
   epoch e once its vote maps above e; it acknowledges a durable frame only
   under the lock under which reports read (vote, durable received frontier),
   and the vote cell is set in `save_vote` before the vote reply. The primary
   counts acknowledgements from voters naming its epoch, per configuration.
   (b) A new leader at term t collects reports (last-frame epoch, sequence,
   incarnation, hash) from a majority of every voter configuration with votes
   of term t or later. (c) Reports rank by (last-frame epoch, sequence); one off
   the latest designated lineage is never ahead; equal pairs with different
   hashes fail closed. If one is ahead, the leader waits for its control log to
   match, transfers to it and stops; otherwise it designates itself at its
   head. A failure re-collects in a new term. (d) The designee holds every
   quorum-acknowledged commit (annex section 5). (e) Later commits were never
   quorum-acknowledged; designation and receipt record every report.
7. **Lease.** L is `lease_duration_ms`, set as OpenRaft's
   `election_timeout_max`; heartbeats are at most L/4 apart; pre-vote is
   `Some(true)`. The data lease ends at t_s + L(1 − ρ)/(1 + ρ) − L/100, where
   t_s is the send time of the newest heartbeat round acknowledged by a
   majority of every configuration, moved from OpenRaft's monotonic clock to
   `CLOCK_BOOTTIME` by an offset sampled before it (annex 4.3), so a host
   suspension counts against the lease, and ρ is `max_clock_rate_error_ppm`
   (default 50,000, range 1,000 to 100,000); L/100 covers sampling and reads;
   a self-quorum leader's lease holds while not transferring. Assumed:
   monotonic clocks, relative rate error at most ρ, and that a paused virtual
   machine's clocks advance [U4: WP-985, ADR-0385]. No voter can vote while
   it holds, except after a transfer or campaign, which decision 5 precedes by
   closing admission. Quorum-acknowledged writes never depend on clocks (6d);
   linearizable reads and local-acknowledgement writes do.
8. **Membership.** Voters and learners are the Raft membership, changed only by
   operator commands (decision 12) as explicit `append_membership` phases,
   never `change_membership`; configuration `voters` is removed and async
   followers are learners. Before a configuration that drops a voter is
   appended, the primary waits until the quorum-acknowledged frontier counted
   over the new configuration alone reaches the highest quorum-acknowledged
   sequence. With N voters including the primary, K must stay within
   ceil(N/2) − 1 to N − 1 and N within `MAX_REPLICATION_VOTERS_V1`; the
   designated primary leaves only after a transfer; replacement is never
   automatic. A new primary ensures, through the audited path, a registration
   for every member and learner before writes [U5: WP-984]; a member's
   registration cannot be retired; member removal replaces the dead-voter skip
   of ADR-0374 decision 5 and ADR-0376. No majority, no designation: restart
   voters or restore; no forced reset in 0.3.0 (maintainer, 2026-11-21).
9. **Automatic failover** (maintainer, 2026-11-21) is refused without a control
   plane and `commit_acknowledgement = "quorum"` within decision 8; it permits a
   `Fork` of the decision 6 designee, otherwise only `Continue` or `promote`.
10. **Re-attach and truncation** (maintainer, 2026-11-21). Members and learners
    read the designee from applied control state and reconnect with their hold.
    A prefix of the designee's lineage resumes, across a `Fork` through
    ADR-0384's inheritance fact [U6: WP-984]. Under quorum acknowledgement a
    node past its fork point, the latest anchor on the designee's lineage its
    history extends, truncates exactly that suffix with no operator step: the
    primary first commits an audited receipt naming the node, the fork point,
    the range and its first, last and chained digests, and the node then
    rebuilds to the fork point and re-attaches; annex 4.6 gives the proof that
    the suffix was never quorum-acknowledged and the crash, hold and backup
    rules. Under local acknowledgement the suffix may have been acknowledged:
    the node is refused as `history_diverged`, keeps its data, and rejoins only
    by `riffdb follower rebootstrap`, whose receipt records accepted loss.
11. **Persistence and identity.** Per database, `<database>.control.redb` in
    `riffdb-storage-redb` behind a `riffdb-storage-api` port: own writer,
    immediate durability for every vote, append, purge and snapshot, under the
    exclusive maintenance owner [U7: WP-981]; never journaled, coordinator-
    written, backed up or archived; heartbeats write nothing [U8: WP-980]. The
    node id is minted randomly with the store and kept there; every control RPC
    carries the cluster id and a mismatch is refused. A node whose join marker
    exists but whose control store is missing or foreign refuses to start; a
    voter's database is never restored, wiped or rewound while it is a member,
    except decision 10's truncation; it leaves by `member remove|replace` and
    rejoins under a new id. Start-up reconciliation is in annex 4.5.
12. **Operator surface** (`riffdb cluster`, administrative gRPC, today's fence,
    switchover and promotion authorities, never an application role): `init`
    (single voter, `Continue`, no fork); `status`; `member
    add|promote|remove|replace`; `switchover --target` (close writes and reads,
    drain behind `CutoverHoldGate` to `S_handoff`, transfer, `Continue` at
    `S_handoff`, former primary attaches at `S_handoff + 1`); `promote --target
    [--accept-loss]` with a live majority, refused under quorum acknowledgement
    unless the target is the decision 6 designee, needing `--accept-loss` under
    local acknowledgement unless the previous primary reported the target's
    frontier, its receipt recording every report and the RPO. No command names
    an epoch, term, vote or designation, forces membership or unfences.
    Non-control deployments keep fence, promote, failover and switchover; the
    certificate, epoch vote, voter exclusion and lease tracker are removed.
13. **No control plane, no cost.** Without `[server.replication.control_plane]`
    there is no control store, Raft task or lease check; PERF-008 holds.
14. **Migration.** Offline; ADR-0384 is accepted first. After its decision 18,
    `cluster init`, bootstrap and `member add`; configured `voters` is refused
    with a remedy; ADR-0384 step (vii) deletes `promised-epoch.v1` [R: 3f8b4cf96].
15. **Supersession and SPEC.** Supersedes ADR-0358 and ADR-0366. Amends ADR-0337
    (decision 1 kept, 2 and 3 replaced), ADR-0353 decision 3, ADR-0374 decision
    5, ADR-0375 decision 6 (removed), ADR-0376's retirement gating, ADR-0178
    option 2 and ADR-0093 section 8. The acceptance commit follows annex
    "Acceptance-commit mechanics": superseded front matter on ADR-0358 and
    ADR-0366, ADR-0337's OBL-0337-2 and OBL-0337-3 retired with their tuples
    preserved in the annex, section 2 applied to SPEC verbatim, CPC-* added.

## Options considered

1. **Control-plane Raft through OpenRaft (chosen):** proven election, lease and
   membership; costs a fast-moving dependency with unsafe code, a store and
   heartbeats per database, epoch gaps, and a binding we must model-check.
2. **Repair the custom protocol:** every fix a protocol and format change, and
   hand-built joint consensus with no external evidence. Less assurance.
3. **Full Raft data path:** a second fsync or journal replacement on the hot
   path and changed acknowledgement (ADR-0178's objection). Rejected.
4. **External coordinator (etcd):** another cluster and failure domain, TTL
   leases, still needs this binding, useless for one node. Rejected. raft-rs as
   the engine is weighed in annex section 3.

## Consequences

- A dead voter needs an operator replacement; losing a majority stops writes;
  truncation rebuilds a diverged node, at worst a full bootstrap (annex 4.6).
- ADR-0385's failover, partition and membership scenarios name WP-983 to
  WP-985 as prerequisites (earlier receipts are `partial`); profile A is three
  voters plus one learner (maintainer, 2026-11-21). Deferred: lost-majority
  recovery, automatic replacement, route placement, mixed-version clusters.

## Standing design tests

- **Interface safety:** No application surface changes. No operator command
  expresses an epoch, term, vote, designation, forced membership, unfence, or a
  promotion that can lose a quorum-acknowledged commit; automatic truncation
  covers only proven never-acknowledged suffixes, and accepted loss exists only
  under local acknowledgement, named and recorded; no request skips the lease.
- **Scale:** Raft carries only control entries; membership, reports, log and
  store are bounded; each of 32 databases has its own group; no co-location.

## Checks

Each CPC requirement (annex section 1) is tagged on a public-boundary test or a
CI-wired script: library probes (WP-980); the confinement check, a control-store
crash matrix and an explored-schedule model of decisions 5 to 10 including
truncation (WP-981, WP-983); real-daemon partition, pause, kill, membership and
restore tests at N = 3 plus a learner (WP-983 to WP-985); ADR-0385 profile A.
