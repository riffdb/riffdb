# Control-plane consensus pending requirements

Annex to proposed ADR-0387. The text of this page at the revision the
maintainer accepts is part of that record. Until then the `CPC` identifiers
below are pending: they are not in `SPEC.md`, in the record's `requirements`
or in any package's `requirements`. The record keeps no deferred obligation,
because no proof exists before building; each proof is instead a requirement
owned by the package that builds it, and that package cannot close without a
`req:` tag on a public-boundary test (`tests/**`, `crates/*/tests/**`) or a
script wired into `./scripts/ci-all` (`docs/CONTRIBUTING.md`, "Obligations and
requirement tags"). The prefix `CPC` occurs nowhere in `SPEC.md`.

## Acceptance-commit mechanics

ADR-0384 is accepted before ADR-0387: decision 14 relies on ADR-0384 step
(vii) deleting `promised-epoch.v1` (3f8b4cf96). Without
`[server.replication.control_plane]` a deployment runs none of this record
(decision 13, CPC-014). The ADR-0387 acceptance commit
touches only `adr/**`, `work_packages.yaml` and `SPEC.md`, and does all of the
following together:

1. Sets ADR-0387 `status: accepted`, `accepted:` and `acceptance:`, adds
   `CPC-001` to `CPC-020` to its `requirements`, and regenerates the index.
2. Sets `status: superseded` and `superseded_by: [ADR-0387]` on ADR-0358 and
   ADR-0366 (precedent ADR-0197), leaving their bodies unchanged.
3. Retires ADR-0337's `OBL-0337-2` and `OBL-0337-3` whole by removing them
   from its `obligations`, keeping `OBL-0337-1` (precedent ADR-0302 retiring
   `OBL-0216-3`). No `struck_obligations` entry is added: that map keys deferred
   body sentences naming a package with "must", and ADR-0337's body has none,
   so an entry would fail `check-adr-obligations` as a stale struck source.
   Their exact tuples (id, package, description, proof), preserved here:
   - `OBL-0337-2`, package WP-905, proof
     `epoch_vote_quorum_fences_stale_primary_and_elects_highest_frontier_candidate`:
     "Persist promised_leadership_epoch durably on voters, fence out stale
     epochs on follower appliers, and promote the highest-frontier candidate
     via QuorumFenceCertificateV1 when the old primary is unreachable."
   - `OBL-0337-3`, package WP-906, proof
     `primary_lease_expiry_self_fences_and_auto_failover_promotes_new_primary`:
     "Self-fence the primary before follower election_timeout expires when
     voter quorum lease contact is lost, and automatically elect and promote
     the highest-frontier follower with zero lost quorum commits."
   Their behaviour is proven afresh by `CPC-004`, `CPC-007` and `CPC-008`.
   ADR-0366's obligation lapses with its supersession.
4. Adds a subsection `### Raft control plane (ADR-0387)` after `REP-011` in
   SPEC section 4.10 holding section 1's requirements, taking only the text
   after the colon (the parenthesised owner is not copied), and the row
   `` | `CPC-*` | Raft control plane for leadership, membership and fencing | ``
   after the `REP-*` row of Appendix E.
5. Applies section 2 verbatim, each passage replaced whole.
6. Adds each identifier to its owning package's `requirements`.

A later commit marks this page superseded by `SPEC.md`.

## 1. Requirements

- `CPC-001` (WP-981): Only `riffdb-replication` MUST depend on OpenRaft, at
  the exact pinned version with default features off; no public item, protocol
  message, storage key, durable record, public error, log field or metric of
  any crate MUST name an OpenRaft type; the crate MUST forbid unsafe code; and
  the admission authority cell MUST be a type of `riffdb-commit` or lower.
- `CPC-002` (WP-981): The Raft log MUST hold only cluster initialisation,
  membership, primary designation and library blank entries, encoded as
  versioned records with compatibility fixtures; an application transaction,
  outcome, event, changelog frame, registration or hold MUST NOT be written to
  it; a designation's epoch MUST be the epoch base plus the term of its own log
  id, and applying a second designation of one term MUST be refused.
- `CPC-003` (WP-981): The control store MUST make every vote, log append,
  purge and snapshot durable before the corresponding reply or effect, MUST be
  separate from the commit coordinator, journal, backups and archives, and a
  process kill at each control durability boundary MUST recover without a
  second vote in one term or a lost committed entry.
- `CPC-004` (WP-983): Under explored schedules of partitions, pauses, kills,
  leadership transfers, membership changes, suffix truncations and relative
  clock-rate error within the bound, at most one node MUST admit writes per
  epoch, no two nodes MUST admit writes at overlapping real times, every
  designee MUST hold every quorum-acknowledged commit, including across joint
  configurations whose voters exclude the primary, the designee MUST rank at
  or above every report its designation used by (epoch, sequence) (ADR-0408),
  a prepared-cutover rank MUST order only reports of equal epoch, sequence and
  history hash, and no
  truncation MUST remove a quorum-acknowledged commit; the last three
  properties MUST also hold under any clock-rate error. Designation, the
  transfer choice and the `cluster promote --target` designee check MUST use
  this one comparison.
- `CPC-005` (WP-983): A primary MUST admit an authoritative write and release a
  locally durable result or a linearizable read only while it is the Raft
  leader, has applied its own designation at the current epoch, its persisted
  vote, read after the write is durable, still maps to that epoch, and it holds
  an unexpired data lease, checked for a read after its snapshot is taken; it
  MUST close write and read admission before it sends a leadership transfer or
  a vote request; a release whose check fails MUST return `OutcomeUnknown` and
  keep same-key recovery.
- `CPC-006` (WP-983): A member MUST NOT apply a newly received changelog frame
  of an epoch lower than its persisted vote, but MAY drain frames durably
  received before that vote, and a designee MUST drain them, including a
  prepared cutover its report ranked, before its designation entry is
  appended; a prepared cutover C MUST be committed only by a designee in its
  drain, or, by a member whose vote maps above the marker's epoch, only as a
  frame streamed by a later designee; a primary MUST gain the
  prepared-cutover rank only under the report lock while its vote maps to its
  epoch; it MUST acknowledge a durable frame only
  under the lock under which frontier reports read the vote and the durable
  received frontier, with the vote published before the vote reply; a
  primary's own report MUST read its durable head under the same lock; a
  report MUST carry its last durable received frame; a primary MUST count a
  quorum acknowledgement only from a voter member naming its own epoch, in
  each configuration of a joint membership; and every designation MUST record
  every frontier report it used.
- `CPC-007` (WP-984): After the primary of a three-voter `auto_failover`
  cluster dies, the two surviving voters MUST designate a primary that admits
  writes, a learner MUST re-attach to it, and no quorum-acknowledged commit
  MUST be lost, including when a surviving voter holds a longer suffix of an
  older epoch.
- `CPC-008` (WP-983): A primary's data lease MUST be credited only from the
  send time of a heartbeat round acknowledged by a majority of every voter
  configuration, measured on a clock that counts suspension, or held while a
  self-quorum leader is not transferring; it MUST end before any voter can
  vote for a higher term under the stated clock assumptions, and MUST stay
  valid while a writing primary's voters are live, independent of changelog
  acknowledgement latency.
- `CPC-009` (WP-985): A stopped, partitioned, suspended or clock-skewed
  primary, including one whose clocks froze during a pause, MUST never have a
  quorum-acknowledged write released that a successor's history lacks, a
  local-acknowledgement write released that a successor lacks outside an
  accepted-loss receipt, or a linearizable read answered from state older than
  a write released before the read arrived outside an accepted-loss receipt.
- `CPC-010` (WP-984): Voters and learners MUST change only through the
  operator surface as explicit membership phases, never a library single-step
  change; a dead voter MUST be replaceable while a majority is live; a
  membership change MUST keep both the current epoch's designated K and the
  latest policy's K within ceil(N/2) − 1 to N − 1 for every configuration it
  creates, and MUST be refused otherwise or if it removes the designated
  primary.
- `CPC-011` (WP-984): A member or learner whose history is a prefix of the
  designee's lineage MUST re-attach without operator action; a node past its
  fork point whose suffix epochs were all designated under quorum
  acknowledgement MUST truncate exactly that suffix and re-attach without
  operator action; any other diverged node MUST be refused as
  `history_diverged` with its data kept and MUST rejoin only through `riffdb
  follower rebootstrap`, whose receipt records accepted loss.
- `CPC-012` (WP-984): A new primary MUST hold a registration for every member
  and learner before admitting writes, and the registration of a current
  member MUST NOT be retired.
- `CPC-013` (WP-984): A switchover under a control plane MUST close writes and
  reads before the transfer, be lossless, preserve the history incarnation and
  re-attach the former primary at `S_handoff + 1`; an operator promotion MUST
  be refused under quorum acknowledgement unless the target is the frontier
  designee, MUST require an explicit accepted-loss flag under local
  acknowledgement unless no acknowledged write can be lost, and MUST record
  every frontier report and the RPO; no operator surface MUST accept an epoch,
  term, vote, designation, forced membership or unfence.
- `CPC-014` (WP-975): A deployment without a control plane MUST create no
  control store, run no Raft task and perform no lease check, and its
  interactive and write-only measurements MUST remain within the ADR-0171
  stability rule of the pre-change build.
- `CPC-015` (WP-985): Real-daemon partition, pause and kill tests of primary,
  voters and learners MUST hold the single-writer, no-lost-acknowledged-write
  and re-attachment properties, and their failures MUST be reported as typed
  outcomes.
- `CPC-016` (WP-984): The acknowledgement mode, acknowledgement count and
  `auto_failover` MUST be cluster control state carried in each designation
  and governing its epoch; a node whose configuration disagrees with applied
  control state, `auto_failover` without a control plane and quorum mode, a
  configured `voters` list, and a clock-rate bound outside its range MUST each
  be refused with a typed remedy; and an automatic `Fork` MUST be permitted
  only when every epoch it can discard was designated under quorum mode.
- `CPC-017` (WP-984): From the start of a barrier before a membership
  configuration that drops a voter, a release MUST require the acknowledgement
  condition in both the current and the new configuration; the configuration
  MUST be appended only after the new configuration alone covers the highest
  sequence quorum-acknowledged before the barrier started, or the change MUST
  be refused with membership unchanged; and a new voter MUST first join as a
  learner.
- `CPC-018` (WP-984): A node MUST refuse to start when its join marker exists
  and its control store is missing or carries another node or cluster id;
  control RPCs with a foreign cluster id MUST be refused; and a member's
  database MUST NOT be restored, wiped or rewound except by suffix truncation
  until it is removed from the membership.
- `CPC-019` (WP-984): A suffix truncation MUST be preceded by a durable,
  audited receipt on the primary naming the node, fork point, range and its
  first, last and chained digests; MUST remove only frames past the fork
  point; MUST complete or resume after a crash at any step without serving,
  acknowledging or reporting a position the receipt does not cover; and
  resume MUST NOT remove a frame outside the receipt's range.
- `CPC-020` (WP-983): A linearizable read MUST be answered, and a
  local-acknowledgement write released, only after a heartbeat round broadcast
  after the read's snapshot or the write's durability is acknowledged by a
  majority of every voter configuration and its leadership, designation and
  persisted vote are rechecked, with no
  dependence on any clock; concurrent requests MUST share one round; and
  reads under `Causal`, `Bounded` and `Available` MUST NOT wait for it.

## 2. SPEC replacements

Each passage is replaced whole; existing `req:` tags on replaced text are moved
by the package that removes the old behaviour (WP-983, WP-984).

**Section 1.1 row `Replication`.** Replace
`| Replication | None | OpenRaft-based replication behind an internal facade |`
with
`| Replication | None | Changelog V3 follower replication; an optional OpenRaft control plane for leadership, membership and fencing behind riffdb-replication (ADR-0387); never application data |`.

**Section 3 `REP-001` row.** Replace the row beginning `| No replication in POC |` with
`| No consensus in the data path | `REP-001` Application transactions, outcomes, events, and changelog frames MUST NOT pass through a consensus log. Raft MAY be used only as the ADR-0387 control plane, behind `riffdb-replication`, for leadership terms, membership, and primary designation. | Keeps one commit coordinator and acknowledgement path while using proven election and membership. |`.

**Section 5.4 row `Future replication`.** Replace
`| Future replication | OpenRaft 0.9.x behind a facade | MVP replicated state machine; not linked into POC server |`
with
`| Replication control plane | OpenRaft 0.10.x at an exact pin, default features off, behind riffdb-replication | Leadership terms, membership, and primary designation only (ADR-0387) |`.

**`REP-003`.** Replace with:

- `REP-003`: Replication MUST be one capability-guarded server-streaming RPC
  whose handshake binds database identity, history incarnation, leadership
  epoch, and resume sequence. Frames MUST be the existing checksummed,
  sequence-addressed changelog frames; resume MUST be possible from any
  acknowledged sequence the primary retains and MUST answer a pruned resume
  with the typed `history_pruned` outcome. A stream or acknowledgement carrying
  a stale epoch or foreign incarnation MUST be refused with a typed outcome.
  Under an ADR-0387 control plane the leadership epoch is the epoch base plus
  the Raft term of the designation entry's own log id, and a member MUST NOT
  apply a frame of an epoch lower than its persisted vote that it received
  after that vote, nor acknowledge any frame of such an epoch; frames durably
  received before the vote MAY be drained (ADR-0387 decision 6a).
  The replication permission MUST be administrative and MUST NOT be bindable to
  an application role. The emitter MUST read only published durable snapshots
  and MUST NOT hold the exclusive write gate.

**`REP-005`.** Replace with:

- `REP-005`: Promotion MUST be an audited administrative operation that
  requires proof the old primary is fenced: direct primary fence evidence
  `PrimaryFenceSourceEvidenceV1`, or, under an ADR-0387 control plane, a
  committed designation of the promoted node at a higher leadership epoch. It
  drains the received prefix, mints a new history incarnation at the applied
  head through the ADR-0072 stamp path unless it is a lossless switchover or
  the previous primary's own re-designation, and moves the leadership epoch so
  every old-lineage frontier, token, cursor, and stream fails closed. The
  promotion receipt MUST record the applied sequence and the RPO as the exact
  sequence delta at fencing or, under a control plane, every frontier report
  and the delta to the most advanced reporter as a lower bound. When
  `auto_failover = true` is configured it MUST run over an ADR-0387 control
  plane whose replicated policy is `commit_acknowledgement = "quorum"`; the
  primary MUST stop admitting writes when its data lease ends, which under
  decision 7's clock assumptions is before any voter can vote for a higher
  term, and MUST NOT release a result once its
  persisted vote leaves its epoch; a linearizable read or
  local-acknowledgement release MUST wait for a fresh quorum heartbeat
  confirmation; the designee MUST hold every quorum-acknowledged commit;
  and a promotion or history truncation that can discard an epoch designated
  without quorum acknowledgement MUST be explicit and record accepted loss.

**`REP-006`.** Replace its last sentence, beginning `When
`commit_acknowledgement = "quorum"``, with: When `commit_acknowledgement =
"quorum"` is configured on a primary, external command outcome release MUST
wait until the configured count of distinct registered followers durably
acknowledges the committed sequence, or fail closed with `OutcomeUnknown`
(`ADR-0337`); under an ADR-0387 control plane those followers MUST be voter
members acknowledging under the primary's epoch, in each configuration of a
joint membership and, from the start of a voter-removal barrier, in both the
current and the new configuration, and the acknowledgement mode and count MUST
be the cluster's replicated policy.

**`REP-011`.** Replace with:

- `REP-011`: Planned cluster switchover (`DemotePrimaryToFollower` and `follower
  switchover`) MUST drain in-flight primary commits behind `CutoverHoldGate` to
  `S_handoff`, transition the former primary cleanly to
  `DemotedStandby(S_handoff)` without irreversible `PrimaryFenced` bricking,
  promote the caught-up target follower at a higher leadership epoch
  (`leadership_epoch + 1` without a control plane; under an ADR-0387 control
  plane, the epoch of the target's designation after a Raft leadership
  transfer, with writes and reads closed before the transfer) with a
  continuous `Changelog V3` handoff anchor at `S_handoff` so the upgraded former
  primary delta-attaches at `S_handoff + 1` without disk wipe or cursor
  invalidation (while uncoordinated crash or quorum failover under `REP-005`
  continues to advance `history_incarnation`), and persist runtime replication
  role state in `<data_dir>/replication-role-state-v1.json` across restarts,
  except that under a control plane roles come from applied control state.

**Section 20.6 Stage B.** Replace the bullet beginning `- OpenRaft or
equivalent consensus` with:

- An OpenRaft control plane behind `riffdb-replication` for leadership terms,
  membership, and primary designation (ADR-0387); the data path remains the
  changelog stream, and ADR-0093 section 8's safeguards are carried by
  ADR-0337 decision 1 and ADR-0387.

**Section 21 row `R-13`.** Replace the row with
`| `R-13` | Raft integration forces semantic redesign | Low | High | A control-plane type or entry reaches the commit path or a durable data record | Raft confined to the ADR-0387 control plane behind `riffdb-replication`, an architecture check on the confinement, and an explored-schedule model of the binding. |`.

## 3. Dependency review

Probed on 2026-11-21 in a scratch crate outside the repository, with the
workstation toolchain:

- `openraft = { version = "=0.10.1", default-features = false, features =
  ["tokio-rt"] }`; licence MIT OR Apache-2.0; Rust 1.88 minimum.
- Normal dependency tree: 57 crates. New names or versions against
  `Cargo.lock`: `anyerror` 0.1.13, `backoff-series` 0.1.1, `base2histogram`
  0.2.3, `convert_case` 0.10.0, `derive_more` and `derive_more-impl` 2.1.1,
  `display-more` 0.2.7, `generic-array` 0.14.7, `maplit` 1.0.2,
  `openraft`, `openraft-macros`, `openraft-rt` and `openraft-rt-tokio`
  0.10.1, `peel-off` 0.1.1, `quorum-set` 0.6.2, `validit` 0.2.6, and second
  versions of `block-buffer` 0.10.4, `crypto-common` 0.1.7, `digest` 0.10.7
  and `sha2` 0.10.9 (through `quorum-set`), plus patch-level differences in
  `pin-project-lite`, `rand` and `smallvec` that resolve to the workspace
  versions on integration.
- `cargo deny check` with this repository's `deny.toml` (git patch entries
  removed): advisories, bans, licences and sources pass. It builds.
- `unsafe`: one block in `openraft` (`log_id/std_log_id.rs`, a cast through a
  `repr(transparent)` leader id), one in `openraft-rt`; new transitive unsafe
  in `generic-array`, `sha2` 0.10 and `block-buffer` 0.10; the rest of the tree
  (`tokio`, `futures-*`, `smallvec`, `rand`, `getrandom`) is already in the
  workspace.
- Release history: 0.9.25 on 2026-07-28, 0.9.26 on 2026-11-09, 0.10.0 on
  2026-11-10 after 38 alphas, 0.10.1 on 2026-11-19. The 0.9 line with default
  features off still pulls `clap`, `byte-unit` and `rust_decimal`.
- Read in the 0.10.1 source: the leader lease is `election_timeout_max`
  (`engine/engine_config.rs`); `enable_pre_vote` defaults to `None`, off
  (`config/config.rs`); the lease is credited from the send stamp of a
  quorum-acknowledged heartbeat (`proposer/leader.rs`, `docs/protocol/
  leader_lease.md`); a self-quorum leader's lease holds unless transferring
  (`proposer/leader.rs` `is_lease_valid`); a lagging transfer target ignores
  the transfer and every follower's lease is disabled by it
  (`core/raft_core.rs`); `change_membership` writes a one-voter change in one
  entry and every membership entry takes effect when appended
  (`docs/faq/02-core-concepts/01-differences-from-raft.md`).
- raft-rs (`raft` 0.7.0, TiKV, Apache-2.0): production-proven with pre-vote,
  check-quorum, lease reads and joint consensus, but last released 2023-03-07;
  its I/O-free core leaves storage, transport, ticking and lease timing to the
  embedder, and it brings a protobuf 2 or prost codec and `slog`. More binding
  code of our own, which is the risk this record exists to reduce.

## 4. Normative detail

Each clause binds the ADR-0387 decision it names.

### 4.1 Acknowledgement, release and report ordering (decisions 5 and 6a)

The vote cell is published inside the control store's `save_vote`, after the
vote is durable and before OpenRaft can send the vote reply. The applier checks
the cell before it starts applying a frame and refuses a newly received frame
whose epoch is below the epoch the vote maps to; frames durably received
before the vote may drain (4.2). After the frame is durable it takes the
report lock, reads the cell, and sends the acknowledgement only if the vote
still maps to the frame's epoch. The report handler takes the same lock and
reads the vote and the durable received frontier, which includes every frame
that is durable whether or not it was acknowledged. So any acknowledged
position is at or below every later report of that node.

The primary is fenced the same way. Admission, and every release of a durable
result or linearizable read, reads the vote cell after the write is durable
and proceeds only if the vote still maps to the primary's epoch; the authority
cell alone is not enough, because it follows OpenRaft's metrics watch
asynchronously and a primary that has stepped down to a higher vote can grant
votes at once [R: `engine/engine_impl.rs` `handle_vote_req`, which refuses only
under a committed vote's lease or a live leader's quorum lease]. The primary's
own report reads its durable head under the same report lock. The head
publication and vote-cell load on release, and the vote-cell store and head
load on report, are sequentially consistent (SeqCst atomics or the report
lock). So every commit the primary releases is at or below every report it
sends for a later term, whatever the clocks do.

### 4.2 Ranking and lineage (decision 6c)

A report carries the epoch, sequence, incarnation and history hash of its last
durable received frame. Reports rank lexicographically by (epoch, sequence),
and no lineage test reorders them (ADR-0408): one writer per epoch and
hash-chained frames make (epoch, sequence) name one history, as Raft's
election restriction does. Equal (epoch, sequence) with different hashes is
corruption and fails closed. A designee whose report is beyond its own latest
designation's anchor at that anchor's epoch is the latest designee at its
drained head and is designated again there. Lineage is still used for the
fork point and truncation (4.6), re-attachment and ADR-0405's evidence checks.
A transfer target is chosen only when strictly ahead;
voter frontiers are frozen once they vote, so a chain of transfers moves
strictly forward and ends. The leader sends a transfer only after the target's
control log matches its own (a lagging target ignores it); a failed transfer
is abandoned and reports are collected again in a new term. A designee drains
its received frames and designates at its durable received head.

*Prepared-cutover rank (ADR-0380 decision 9).* A report may carry an optional
rank (attempt, C hash), set by a member holding a prepared-cutover marker
whose predecessor P is its durable head, and by a primary whose cutover is
`Proposed` or `Activating` with its tail at P; the marker is written and read
under the 4.1 report lock with the vote still at the marker's epoch, so it is
part of the frozen frontier. A primary enters `Proposed` or `Activating`, and
so gains the rank, only under the report lock while its vote maps to its
epoch. Only a designee commits C, in its drain; a member whose vote maps above
the marker's epoch commits C only as a frame streamed by a later designee. So
no member's report moves from (e, P, prepared) to (e, P + 1) after it votes. The rank is compared only between reports whose
epoch, sequence and history hash are all equal: prepared for attempt n ranks
above unprepared and above any lower attempt, and equal attempts with
different C hashes fail closed. Since (epoch, sequence) is compared first, no
rank lifts a report to or above one at P + 1. Designation, the transfer
choice and the `cluster promote --target` designee check use this one
comparison, and the designation's reports digest covers the rank.

Why H1 and section 5 still hold: reports with equal epoch, sequence and hash
have the same history up to that frame, so they hold the same commits and the
same lineage membership; breaking a tie among them can neither pick a node
lacking a quorum-acknowledged commit.
Section 5 needs only that the designee ranks at or above a holder h, which
the extended order still gives, since it refines (epoch, sequence) without
reordering unequal pairs. Ranks are frozen with the frontier once a member
votes, so a chain of transfers still moves strictly forward in the extended
order and ends.

*Drain (decision 6a).* The ban on applying lower-epoch frames covers frames
received after the vote. Frames already durably received are inside the
member's reported frontier, so applying them changes no report; a designee
applies them before appending its `DesignatePrimary`. A designee whose report
ranked prepared commits its cutover C from its marker as part of that drain:
C is inside the frontier its report carried, so this is a drain, not the
application of a lower-epoch frame. It then designates at C. The order
assumes the binding runs the drain between winning leadership and appending
the designation, and that every member applies control entries in log order,
so none acts on the designation before it commits [U11: WP-980 pins
OpenRaft's apply order; WP-983 proves the drain-then-append order].

### 4.3 Clock domain and assumptions (decision 7)

OpenRaft instants are tokio's monotonic clock. The binding samples the offset
`CLOCK_BOOTTIME − CLOCK_MONOTONIC` at least every L/8, reading `CLOCK_BOOTTIME`
first and `CLOCK_MONOTONIC` second, so a suspension between the two reads can
only shrink the sample. It keeps the samples covering the last two lease
periods and converts t_s by adding the newest offset sampled at or before t_s.
The offset never decreases, so a stale sample is conservative: the converted
t_s is never later than the true one, and a suspension at any time after the
sample counts against the deadline, which is compared with `CLOCK_BOOTTIME` at
every check. A suspension between samples therefore only shortens the lease.
The L/100 term is a margin for clock-read granularity and the delay between a
check and the coordinator acting on it, not for sampling. In real time the
deadline is at or before t_s + L/(1 + ρ), which is at or before every
follower's lease end. A self-quorum leader (only voter) holds its lease while
it is leader and not transferring, as OpenRaft's own `is_lease_valid` does; no
other node can vote.

No safety property rests on this lease (4.9); it bounds how long a deposed
primary keeps admitting writes that cannot complete, and so availability. A
paused virtual machine whose clocks freeze (U4) costs only that.

Assumption A1: a node's data directory, which carries its control store, is
never rolled back out of band (a file, volume or virtual machine snapshot
restored under a running membership). It is not detected in 0.3.0; a rollback
can make a node vote twice in one term or forget a durable acknowledgement.
Follow-up WP-987, not a 0.3.0 gate, adds detection that works on a single
disk.

### 4.4 Membership phases and barrier (decision 8)

Every change is a sequence of `append_membership` entries, each appended only
after the previous one commits. To add: the node joins as a learner, catches
up, then joint, then voter. To replace: the new node joins as a learner and
catches up, then joint (old, new), then new. To remove: joint (old, new), then
new. WP-980 pins whether OpenRaft also refuses a voter not already a learner.

Barrier, before the first entry that excludes a current voter from either half:
the primary fixes the target T, the highest sequence quorum-acknowledged
before the barrier starts. From the start of the barrier, a release requires
the acknowledgement condition in both the current and the new configuration.
In every configuration counted, the condition is K + 1 holders among that
configuration's voters: the primary counts only when it is one of them, so a
configuration without it needs K + 1 acknowledging voters (ADR-0408).
Here and in every release K is the K of the current epoch's designation; N
stays within `MAX_REPLICATION_VOTERS_V1`. The
primary waits, for at most the quorum acknowledgement timeout, until the
new configuration alone, acknowledging under its epoch, meets that condition
at T; it then appends the joint entry. Writes during the barrier wait on
both configurations and may end as `OutcomeUnknown`. On timeout the change is
refused; nothing was appended, so membership is unchanged whatever OpenRaft's
apply-on-append does, and release returns to the current configuration alone.
From the joint entry on, release needs the condition in each configuration.
Adding a voter needs no barrier: every holder of a commit stays.

### 4.5 Identity and start-up (decision 11)

`cluster init`, and a joiner's first start from its join file, write a join
marker `<backup_root>/.maintenance/control-join.v1` (node id, cluster id, CRC)
after the control store, created with its seed or initial membership in its
first transaction, is durable; a store without a marker gains one from its
identity (ADR-0414). At start with a control plane configured: a
marker without a store, or a store whose node or cluster id differs, refuses
start with a typed remedy (`member remove` or `replace` on the cluster, then
remove the join marker, empty the data directory and join under a new id); no
marker and no store
means not a member. While the marker exists, `riffdb restore`, a bootstrap
into the existing directory and any operation that lowers the applied position
are refused, except decision 10's truncation and ADR-0410's rebuild from the
designee. Reconciliation: an own
designation not yet cut over resumes promotion through the existing receipts;
a data lineage below another node's designation starts as a follower and
re-attaches, is rebuilt or truncates by decision 10 and ADR-0410.

### 4.6 Suffix truncation (decision 10)

*Fork point.* The node's fork point is the end of the longest common prefix of
its history and the designee's lineage, computed from points and retained
inheritance facts (ADR-0410 decision 1); the primary's hash check (step 2)
bounds it to that prefix or earlier. Automatic truncation applies only when
every epoch of the suffix was designated under quorum (4.8).

*Never quorum-acknowledged.* Every suffix frame is absent from the designee's
history and has an epoch below the designee's own designation, since that
epoch's frames come only from the designee. By decision 6(d) applied to that
designation, no suffix frame was quorum-acknowledged. So none was released as
success; such clients hold `OutcomeUnknown` or nothing and resolve by same-key
retry against the new primary. `Available` and `Bounded` reads the node served
may have observed the suffix; causal tokens naming it fail closed after the
`Fork` (REP-004).

*Order.* (1) Under its exclusive owner the node computes the fork point, the
range and the history hashes at the fork point, the first suffix frame and the
head. (2) Its follower open past the fork point asks the primary to record the receipt (ADR-0410 Amendment 8); the primary checks
that the fork point is on its lineage with a matching hash and commits an
audit receipt through the coordinator, idempotent by node id, incarnation and
range, and quorum-acknowledged. (3) The node writes a CRC intent file naming
the receipt. (4) It rebuilds to the fork point (maintainer, 2026-11-21): if
WP-984's U9 probe proves that V3 receipts carry enough to invert, by rewinding
in place, applying the inverse of each suffix receipt from the head down
under the intent; otherwise by bootstrapping a sibling store from the primary
and swapping it in by rename and directory fsync, keeping the old store until
the new one validates. A deposed primary's range of source-only frames
is discarded by that conversion instead (ADR-0410 Amendment 10). The selection is made once, by WP-984 from the probe,
not per run; an in-place rewind that meets a receipt it cannot invert stops,
and the node continues by the sibling path from the same intent. Each inverse
step is one durable transaction that also lowers the head; on resume the node
rewinds only while its head hash is a frame of the receipt's chained range. A
head at the fork point, or a validated sibling store, proceeds to step 5. The
intent records which path was taken.
(5) It removes the intent and re-attaches. A crash resumes from the intent;
the receipt is idempotent. During (1) to (5) the node serves no reads, sends
no acknowledgements, and reports its pre-truncation store, which ranks below
the latest lineage.

*Holds, registrations, backups.* The primary registers the node at its own
lineage, with the hold at its anchor, before admitting writes (ADR-0410
decision 4), and the rebuild bootstraps under that registration. Registrations
and holds the node held as a former primary are source-only and go with its
store; only the new primary's own registrations govern. The receipt is
history on the primary and so in its backups and archives. Backups of the node taken before truncation keep the
stale lineage and are refused for a member (4.5) and by incarnation checks
elsewhere.

*Local acknowledgement.* When any suffix epoch was designated under local
acknowledgement, the suffix may have been acknowledged, so nothing is
automatic: `riffdb follower rebootstrap` runs the same steps with the receipt
marked accepted loss.

### 4.7 Transfer, campaign and reads (decisions 5 and 7)

OpenRaft disables every follower's lease on an authorised transfer and lets a
transferred-to or campaigning node collect votes at once [R:
`core/raft_core.rs` `HandleTransferLeader`, `engine/engine_impl.rs`
`authorized_transfer`]. The binding's network layer therefore closes write and
read admission, synchronously, before it sends a transfer or a vote request
from a node holding admission. A read takes its snapshot first and checks the
lease after.

### 4.8 Replication policy (decisions 3 and 9)

The policy is the acknowledgement mode, K and `auto_failover`. `cluster init`
writes it in `ClusterInit`; `cluster policy` appends a `ReplicationPolicy`
entry, refused unless the new K is in range for the current membership; it
does not change the current epoch's K. A membership change must keep both the
current epoch's designated K and the latest policy's K in range for every
configuration it creates (decision 8). Each `DesignatePrimary` carries the policy in force when it is
appended, and that policy governs its whole epoch: the primary releases by it,
and an epoch is designated under quorum exactly when its designation carries
quorum mode. A new policy therefore takes effect at the next designation (a
`switchover` applies it without loss). Server configuration of
`commit_acknowledgement`, the acknowledgement count or `auto_failover` that
disagrees with applied control state refuses start, or the change, with a
typed remedy naming `cluster policy`. An automatic `Fork` or truncation is
permitted only when every epoch it can discard, from the fork point to the
discarded head, was designated under quorum; otherwise only `promote
--accept-loss` or `riffdb follower rebootstrap` applies.

### 4.9 Confirmation of reads and local releases (decision 7)

*Scope.* A linearizable read is a result the primary answers as its current
committed state with no frontier or token bounding it: the reads ADR-0337 and
ADR-0358 call linearizable, including a read-only command's outcome. Reads
under `Causal`, `Bounded` and `Available` are defined by frontiers: a deposed
primary answers them from its own lineage, and a token naming a later
lineage fails closed (REP-004), so they need no confirmation. Which primary
paths promise current state is inventoried first by WP-983 [U10].

*Inventory (WP-983, U10).* Gated: entity gets and index scans; a read-only
command's outcome; an outcome lookup that finds nothing (an absence is
current state; a found outcome is a durable result, released as its commit
is); and symbolic and named queries under `AdmissionHead` consistency. Not
gated, and carrying no freshness claim: projection queries under `Causal`,
`Bounded` or `Available`; symbolic queries without `AdmissionHead` and live
named-query watches, which answer from a published snapshot with its
frontier; commit-log, event and provenance reads, which are addressed by
sequence or cursor and return their position, not current state; and
contract, installation, module, catalog, projection-status and vector-state
reads, which are administrative metadata.

*Guard.* The release gate collects linearizable reads whose snapshot is taken
and local-acknowledgement writes that are durable, then calls OpenRaft's read
linearizer with `ReadPolicy::ReadIndex`, once for the whole batch, after the
last member joined it. OpenRaft answers only when a heartbeat round broadcast
after the call is acknowledged by a quorum of the effective membership, which
for a joint membership is a majority of each configuration; it orders rounds
by a send stamp of time and heartbeat round number, so a round broadcast after
the call ranks above every earlier one even if the clock has not moved [R:
`core/raft_core.rs`, the comment and comparison around `SendStamp::new(now -
max_quorum_ack_age, heartbeat_round)`]. The gate then rechecks decision 5
(leadership, designation, vote cell) and answers; any failure returns the
read as unavailable and the write as `OutcomeUnknown`.

*Linearizable under quorum acknowledgement (WP-983, coordinator ruling).*
Under `commit_acknowledgement = "quorum"` a linearizable read observes only
committed state, as Raft's ReadIndex serves at the commit index: a write
durable on the primary but not yet quorum-acknowledged is not committed, and
a successor may never hold it. So a gated read, once its snapshot is taken,
waits until the application head of that snapshot, which the authoritative
read records from the same storage snapshot as its rows (or the `AdmissionHead`
query reports), is acknowledged by the quorum, bounded by the configured
quorum timeout, and only then takes the round above; a timeout answers it
unavailable. A write that landed after the snapshot never delays the read; a
read whose head was not recorded waits for the durable tail read after its
snapshot, which bounds it. It never answers a write that is not committed. A
read-only command's outcome already waits the same way, and local
acknowledgement is unchanged.

*Proof.* Let x be the batch's call point, after every member's snapshot or
durability. Each acknowledging voter acknowledged at term t after x, so it had
not then voted above t. A higher-term leader needs votes from a majority of
every configuration, which meets the acknowledging quorum (4.4 keeps
configurations overlapping), so it was elected after some acknowledger's
acknowledgement, after x. So at x this primary was the only one that could
have released anything at a higher position, and no other designation existed.
A read linearizes at its snapshot point: every write released before it was
released by this primary or its predecessors and is in the snapshot. A local
write was durable on this primary before any successor's designation, so a
successor either holds it or discards it inside an explicit accepted-loss
receipt that covers the old primary's unreported suffix. Nothing uses a clock,
so a frozen, stepped or skewed clock cannot break it. Quorum acknowledgement
needs no extra round: K voters acknowledging under the epoch after durability,
plus the primary, form the same kind of quorum (section 5).

*No cheaper guard closes the hole.* Between resuming and receiving its first
message from a peer, a primary whose clocks froze holds exactly the state it
had before the pause, so any rule decided only from local state answers as it
would have without the pause, while in real time a successor may already
write. A guard must therefore wait for a message from a majority sent after
the request point: one round trip. The options weighed: followers reporting
elapsed time, or refusing stale heartbeat stamps, inform the leader only on
the next round, which is this guard at a later moment; comparing
`CLOCK_BOOTTIME` with `CLOCK_REALTIME` or a peer clock catches a jump only
once real time is corrected (NTP may step much later, and a hypervisor may
correct both clocks together), so it narrows the window but does not close
it; a fresh round only after a detected discontinuity inherits that
detector's gap.

*Cost.* One control-plane round trip to the fastest majority, added to each
linearizable read and each local-acknowledgement release; heartbeats write
nothing (U8), so no follower fsync: a same-zone round trip is well under a
millisecond, against the hundreds of microseconds to milliseconds of a local
fsync already on the write path. Batching shares one round among all
requests waiting, so the message cost is one round per batch rather than per
request; the throughput effect is measured by WP-983 on ADR-0385 profile A,
not assumed. Writes under quorum acknowledgement and
`Causal`, `Bounded` or `Available` reads pay nothing. A single-voter cluster
confirms at once. The lease-only alternative (zero cost) stays open to the
maintainer only by reinstating U4 as a safety assumption.

### 4.10 ADR-0380 rulings (decisions 4, 8 and 12)

ADR-0380 (contract cutover at follower quorum) builds on this record and does
not amend it. Two of its rulings are consistent with this record and are not
events for its review triggers: a membership command withdraws an open
`Proposed` cutover, and waits for an `Activating` one to be
quorum-acknowledged, before it appends a voter configuration or starts a
barrier; and a `Continue` re-designation of the proposing primary carries its
proposal forward. The prepared-cutover rank and the drain above are the
only changes it needs here, and they are part of this record.

## 5. Proof of decision 6(d)

As restated by ADR-0408 decision 5. Let c, of epoch e, be released under
quorum acknowledgement, and D a designation at term t > e using reports from a
majority M of every voter configuration, each read after its vote reached t.
Each configuration that counted the release holds c on K + 1 of its voters
(4.4), and the barrier carries this to every later configuration, so some
holder h is in M (decision 8). If h is the primary of epoch e, its report was
read under the report lock after its vote left e, and c's release read the
vote cell at e after c was durable, so the report includes c (4.1); otherwise
h acknowledged c before its vote left e. So h's report is at or above
(e, c.seq). The designee d ranks at or above h (4.2). If d's epoch is e, d is
on e's single-writer chain at or above c.seq and holds c. If it is E > e, d's
history is the anchor of E's designation followed by frames of epoch E; by
induction on designations that designee held every commit released below E,
c included, so d holds c. Frames of epoch e beyond a later anchor were never
quorum-acknowledged, since a voter refuses frames below its vote (4.1).

## 6. Open premises

| Id | Premise | Probed by |
|---|---|---|
| U1 | The initial vote can be seeded so the epoch base is 0 | WP-980 |
| U2 | Only promotion and the certificate assume epoch + 1 | WP-980 |
| U3 | The coordinator can open a new admission generation in process | WP-983 |
| U4 | A paused virtual machine's clocks advance on the campaign hosts; now availability only (4.9). Probed by WP-985: Linux `SIGSTOP`/`SIGCONT` advances `CLOCK_BOOTTIME` 1:1 with wall time (`5,233 ms` measured against `5,233 ms` wall time across a >1,500 ms lease pause), closing admission immediately on resume; when `CLOCK_BOOTTIME` is frozen across a pause (`test-fixtures` clock seam + `riffdb-sim` schedules), only availability is affected (brief open admission until peer contact) and clock-free `ReadIndex` confirmation prevents stale linearizable reads and un-receipted local-write releases. | WP-985, ADR-0385 N8 |
| U5 | Replicated registrations survive promotion as usable holds; false, replaced by ADR-0410 decision 4 | WP-984 |
| U6 | A prefix follower resumes across a `Fork` through the inheritance fact; false except at the anchor's predecessor tail, which ADR-0410 decision 2 crosses with new code; any other prefix is rebuilt (ADR-0410 decision 3) | WP-984 |
| U7 | The exclusive maintenance owner covers the control store | WP-981 |
| U8 | Steady-state heartbeats write nothing to the control store | WP-980 |
| U9 | V3 receipts carry enough to invert a suffix in place; false, the sibling store is selected | WP-984 |
| U10 | The primary read paths promising current state are enumerable and gateable | WP-983 |
| U11 | A new leader can drain, including a prepared cutover, before appending its designation, and members apply control entries in log order | WP-980, WP-983 |
| A1 | No out-of-band rollback of a member's data directory (4.3); detection is follow-up WP-987 | assumption |

A premise that proves false stops its package, which reports to the
maintainer before building around it.
