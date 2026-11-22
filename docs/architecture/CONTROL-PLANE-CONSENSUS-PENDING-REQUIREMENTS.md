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

The acceptance commit touches only `adr/**`, `work_packages.yaml` and
`SPEC.md`, and does all of the following together:

1. Sets ADR-0387 `status: accepted`, `accepted:` and `acceptance:`, adds
   `CPC-001` to `CPC-016` to its `requirements`, and regenerates the index.
2. Adds a subsection `### Raft control plane (ADR-0387)` after `REP-011` in
   SPEC section 4.10 holding section 1's requirements, taking only the text
   after the colon (the parenthesised owner is not copied), and the row
   `` | `CPC-*` | Raft control plane for leadership, membership and fencing | ``
   after the `REP-*` row of Appendix E.
3. Applies section 2 verbatim, each passage replaced whole.
4. Adds each identifier to its owning package's `requirements`.

A later commit marks this page superseded by `SPEC.md`.

## 1. Requirements

- `CPC-001` (WP-981): Only `riffdb-replication` MUST depend on OpenRaft, at
  the exact pinned version with default features off; no public item, protocol
  message, storage key, durable record, public error, log field or metric of
  any crate MUST name an OpenRaft type, and the crate MUST forbid unsafe code.
- `CPC-002` (WP-981): The Raft log MUST hold only cluster initialisation,
  membership, primary designation and library blank entries, encoded as
  versioned records with compatibility fixtures; an application transaction,
  outcome, event, changelog frame, registration or hold MUST NOT be written to
  it.
- `CPC-003` (WP-981): The control store MUST make every vote, log append,
  purge and snapshot durable before the corresponding reply or effect, MUST be
  separate from the commit coordinator, journal, backups and archives, and a
  process kill at each control durability boundary MUST recover without a
  second vote in one term or a lost committed entry.
- `CPC-004` (WP-983): Under explored schedules of partitions, pauses, kills
  and relative clock-rate error within the configured bound, at most one node
  MUST admit writes per epoch, no two nodes MUST admit writes at overlapping
  real times, and every designee MUST hold every quorum-acknowledged commit.
- `CPC-005` (WP-983): A primary MUST admit an authoritative write and release a
  locally durable result or a linearizable read only while it is the Raft
  leader, has applied its own designation at the current epoch and holds an
  unexpired data lease; a release whose revalidation fails MUST return
  `OutcomeUnknown` and keep same-key recovery.
- `CPC-006` (WP-983): A member MUST NOT apply or acknowledge a changelog frame
  of an epoch lower than its persisted vote, and a primary MUST count a quorum
  acknowledgement only from a voter member naming its own epoch, in each
  configuration of a joint membership.
- `CPC-007` (WP-983): After the primary of an `auto_failover` cluster dies, a
  surviving majority MUST designate a primary that admits writes, with no
  quorum-acknowledged commit lost, including when a voter dies with it and
  when one voter is configured.
- `CPC-008` (WP-983): A primary's data lease MUST be credited only from the
  send time of a heartbeat round acknowledged by a majority of every voter
  configuration, MUST end before any voter can vote for a higher term under
  the stated clock assumptions, and MUST stay valid while a writing primary's
  voters are live, independent of changelog acknowledgement latency.
- `CPC-009` (WP-985): A detected leader suspension MUST close the lease until a
  later heartbeat is quorum-acknowledged, and a stopped, partitioned or
  clock-skewed primary within the bound MUST never acknowledge a write that a
  successor's history lacks.
- `CPC-010` (WP-984): Voters and learners MUST change only by joint consensus
  through the operator surface; a dead voter MUST be replaceable while a
  majority is live; a change that leaves the configured quorum acknowledgement
  count outside ceil(N/2) − 1 to N − 1 voter followers, or removes the
  designated primary, MUST be refused.
- `CPC-011` (WP-984): A member or learner whose history is a prefix of the
  designee's MUST re-attach to the new primary without operator action; a node
  past the anchor MUST be refused as `history_diverged` with its data kept and
  MUST rejoin only through an explicit rebootstrap whose audited receipt
  records the discarded range.
- `CPC-012` (WP-984): A new primary MUST hold a registration for every member
  and learner before admitting writes, and the registration of a current
  member MUST NOT be retired.
- `CPC-013` (WP-984): A switchover under a control plane MUST be lossless,
  preserve the history incarnation and re-attach the former primary at
  `S_handoff + 1`; an operator promotion MUST be refused under quorum
  acknowledgement unless the target is the frontier designee, MUST require an
  explicit accepted-loss flag under local acknowledgement unless no
  acknowledged write can be lost, and MUST record every frontier report and
  the RPO; no operator surface MUST accept an epoch, term, vote, designation,
  forced membership or unfence.
- `CPC-014` (WP-983): A deployment without a control plane MUST create no
  control store, run no Raft task and perform no lease check, and its
  interactive and write-only measurements MUST remain within the ADR-0171
  stability rule of the pre-change build.
- `CPC-015` (WP-985): Real-daemon partition, pause and kill tests of primary,
  voters and learners MUST hold the single-writer, no-lost-acknowledged-write
  and re-attachment properties, and their failures MUST be reported as typed
  outcomes.
- `CPC-016` (WP-984): Configuration MUST refuse `auto_failover` without a
  control plane and quorum acknowledgement, a configured `voters` list, and a
  clock-rate bound outside its range, each with a typed remedy.

## 2. SPEC replacements

Each passage is replaced whole; existing `req:` tags on replaced text are moved
by the package that removes the old behaviour (WP-983).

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
  the Raft term that committed the primary's designation, and a member MUST
  NOT apply or acknowledge a frame of an epoch lower than its persisted vote.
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
  plane with `commit_acknowledgement = "quorum"`; the primary MUST stop
  admitting writes and releasing results when its data lease ends, before any
  voter can vote for a higher term, and the designee MUST hold every
  quorum-acknowledged commit.

**`REP-006`.** Replace its last sentence, beginning `When
`commit_acknowledgement = "quorum"``, with: When `commit_acknowledgement =
"quorum"` is configured on a primary, external command outcome release MUST
wait until the configured count of distinct registered followers durably
acknowledges the committed sequence, or fail closed with `OutcomeUnknown`
(`ADR-0337`); under an ADR-0387 control plane those followers MUST be voter
members acknowledging under the primary's epoch, in each configuration of a
joint membership.

**`REP-011`.** Append: Under an ADR-0387 control plane the switchover MUST
transfer Raft leadership to the target and commit its designation at
`S_handoff` without a new history incarnation, and replication roles MUST come
from applied control state rather than the role state file.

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
- raft-rs (`raft` 0.7.0, TiKV, Apache-2.0): production-proven with pre-vote,
  check-quorum, lease reads and joint consensus, but last released 2023-03-07;
  its I/O-free core leaves storage, transport, ticking and lease timing to the
  embedder, and it brings a protobuf 2 or prost codec and `slog`. More binding
  code of our own, which is the risk this record exists to reduce.

## 4. Open premises

| Id | Premise | Probed by |
|---|---|---|
| U1 | The initial vote can be seeded so the epoch base is 0 | WP-980 |
| U2 | Only promotion and the certificate assume epoch + 1 | WP-980 |
| U3 | The coordinator can open a new admission generation in process | WP-983 |
| U4 | Clock behaviour of a paused virtual machine on the campaign hosts | WP-985, ADR-0385 |
| U5 | Replicated registrations survive promotion as usable holds | WP-984 |
| U6 | A prefix follower resumes across a `Fork` through the inheritance fact | WP-984 |
| U7 | The exclusive maintenance owner covers the control store | WP-981 |
| U8 | Steady-state heartbeats write nothing to the control store | WP-980 |

A premise that proves false stops its package, which reports to the
maintainer before building around it.
