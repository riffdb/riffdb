---
adr: "0417"
title: Source Drains Checkpoint In Place Without Rotating The Journal
status: proposed
tier: guarantee
date: 2026-12-02
accepted: null
acceptance: null
requires: [ADR-0263, ADR-0271, ADR-0317, ADR-0280, ADR-0416]
amends:
  - ADR-0263's checkpoint rotation, by advancing the active extent's anchor in place for an on-demand checkpoint instead of rotating to a spare (decisions 1 to 4).
  - ADR-0317 Amendment 2, by withdrawing items 1 and 2 and the on-demand count of item 5, and correcting its throughput statement (decision 8).
supersedes: []
requirements: [REC-001, REC-002, STO-032, EFF-002]
packages: [WP-1011]
# No deferred obligation: no proof exists before building. Each proof named
# under Checks is tagged with the requirement it proves when WP-1011 lands.
obligations: []
review_triggers:
  - An on-demand checkpoint renames an extent, consumes or prepares a spare, starts a seal, or waits for any of them.
  - The active extent's anchor is written before the redb transaction that materializes its batch is durable, or two owners can write the active extent's header at the same time.
  - Recovery accepts a redb frontier that is not a frame boundary of the retained suffix, or replays a frame at or below that frontier.
  - A source drain materializes more than 256 transitions or 1 MiB under the writer lease, or waits for a checkpoint while holding it.
  - A checkpoint's materialized mutations, receipts, footprint or history stubs differ between an in-place and a rotating checkpoint of the same frames.
---
# ADR-0417: Source Drains Checkpoint In Place Without Rotating The Journal

## Context

A source drain is an outbox or event-consumer transition, a retention source
reclamation, or a follower's checkpoint request. Each commits directly to
redb or reads the checkpointed root, so every acknowledged journal frame ahead
of it must be materialized first: one V3 receipt chain orders journaled and
direct receipts. ADR-0271 decision 5 bounds what a drain materializes under the
writer lease to 256 transitions and 1 MiB. A larger suffix yields to the
ordinary asynchronous checkpoint (`store.rs:3741-3784`,
`source_reclamation_drain.rs:77-86`), and that checkpoint is always a rotation:
active extent to the checkpoint name, spare to the active name, then a seal
(`store_journal_runtime.rs:476-545`). Each rotation consumes a 320 MiB extent
that ADR-0280 zero-fills (0.96 s unpaced on the workstation). Rotation is not
what materialization needs: the in-lease drain (`finish_journal_checkpoint`)
already advances the active extent's anchor in place.

The drain must then find at most 256 transitions left, but ordered writers keep
appending while it waits. On main it waits a fill plus a checkpoint, so it
progresses only while ordered writes stay under about 256 per fill, 270 per
second; above that every turn starts another rotation and delivery stops.
ADR-0317 Amendment 2 read the same figure as a delivery ceiling. Release-profile
storage measurements on main (caefccdb2), workstation NVMe, 320 MiB extents,
ordered single-audit writers, and one outbox admitting a committed direct
transition after a 100 ms pause standing in for delivery:

| Build | Writers | Ordered/s | Outbox/s | Admission p50 | Rotations |
|---|---|---|---|---|---|
| main | 16 | 2,637 | 0.03 (2 in 66 s; one waited 64.9 s) | n/a | 41 (13 GiB filled) |
| main | 32 | n/a | 0 completed in 300 s | n/a | n/a |
| in-place prototype | 16 | 4,513 | 5.9 (6.8 is the pause's limit) | 47 ms | 1 |
| in-place prototype | 32 | 3,759 | 4.7 | 69 ms | 1 |

The prototype made 178 and 145 in-place checkpoints of about 630 transitions
each. With a 10 or 20 ms pause the suffix never exceeded the bound and both
builds behaved alike. PostgreSQL does not couple these: a checkpoint advances
the redo pointer within the current WAL segment, which switches when full.

## Decision

1. **A checkpoint and a rotation are separate.** A checkpoint materializes a
   published suffix into redb and advances the active extent's anchor. A
   rotation seals the active extent and installs a spare. Only ADR-0317
   Amendment 1 item 1's triggers (progress `p >= 1`) and a required reanchor
   rotate; such a rotation checkpoints its suffix as today.
2. **An on-demand checkpoint cuts in place.** One started by an outbox or
   event-consumer admission that finds an oversized suffix, or by a source
   checkpoint request (retention source reclamation, a follower), with no
   rotating trigger, takes the published suffix's frames and counters as its
   batch and records the cut: the end position of the batch's last frame, its
   frontier and hash. The runtime keeps its lane, generation and physical byte
   count; its other suffix counters restart after the cut, and writers keep
   appending to the same extent. No name changes and no spare or seal is used.
3. **The anchor follows the durable commit.** Off the lease, the worker
   materializes the batch with the existing function (the same mutations,
   receipts, source-continuation footprint, and history stubs naming the
   active generation, as in-lease drains already write), commits with
   immediate durability, then reads back the batch's last frame, checks it
   against the cut (a mismatch is a typed corruption refusal), writes the
   anchored header to the slot not holding the current one, and syncs it.
   Completion and installation are unchanged, except that no sealer starts.
4. **One header writer.** Lanes write only the data region. The active header
   is written by the checkpoint-slot owner (an in-place worker, or an in-lease
   drain, which runs only with no checkpoint in flight), or by a rotation,
   recovery or seal, none of which overlap it. A torn write leaves the
   previous slot selected.
5. **Drain bounds and liveness.** Under the lease a drain still materializes
   at most 256 transitions and 1 MiB (ADR-0271 decision 5). An oversized
   suffix still yields: the admission releases the lease, waits off it for
   the in-place checkpoint, and retries; it never waits for a spare or seal.
   A drain therefore progresses while ordered writes add at most 256
   transitions during one checkpoint's duration `C`: about 4,500 to 8,000 per
   second at the 30 to 55 ms the prototype's admission latencies imply.
   Beyond that it yields as it does today; option 3 removes the bound.
6. **Crash and recovery.** The order is: the batch's frames are durable by
   their group sync, then the redb commit, then the header. V3 recovery
   already verifies each retained frame at or below redb's materialized tail
   against the history roots, replays later frames in one transaction, and
   anchors at the tail (`journal_recovery_stream.rs`). A crash before the
   commit replays the batch; after it, with or without a torn header, the
   batch verifies and only later frames replay. No checkpoint-named extent is
   created, so that recovery branch is unaffected. Recovery stays idempotent
   and creates no commit, event or outcome (REC-001, REC-002). The legacy path,
   used only without V3 recovery roots, accepts redb only at the anchor or
   tail, so an on-demand checkpoint there is an invariant violation that
   fences; every store this release creates is Fresh V3 (ADR-0399 decision 2).
7. **Retention, history and replication.** Logical pruning already works
   inside an extent (ADR-0263 Amendment 4 item 1), and every retention step
   boundary still recovers (STO-032). Physical reclamation still retires only
   whole sealed extents, so under drain load an extent retains up to one
   rotation interval (32,768 transitions or 128 MiB of frames) instead of about
   256 transitions. Readers resolve stubs into the active extent as after any
   in-lease drain. Followers have no journal (REP-002). Materialization is the
   same function, so it moves the ADR-0416 qualification epoch exactly as
   today; neither a rotation nor an anchor write touches redb. Outbox delivery
   stays after commit and retryable (EFF-002).
8. **ADR-0317 Amendment 2.** No rotation is on-demand any more, so its item 1
   (deferral), item 2 (source ratios in preparation progress) and the
   on-demand count of item 5 are withdrawn and their machinery removed. Items
   3, 4 and 6 stand for rotating triggers; Amendment 1 is unchanged, so a
   store under drain load prepares a spare only once `p >= 1/4`. Its "about
   256 suffix transitions per `F`" is a liveness limit on ordered writes, as
   the Context shows, not a delivery rate.
9. **No format or surface change.** The header already records the anchor
   position, frontier and hash, and an anchor followed by frames is the state
   every in-lease drain leaves. No durable encoding, configuration or public
   operation changes. The checkpoint census counts in-place checkpoints apart
   from rotations, as a bounded diagnostic.

## Options considered

1. **Keep ADR-0317 Amendment 2:** delivery stops above about 270 ordered
   transitions per second and each loop fills 320 MiB. Rejected.
2. **Checkpoint in place (selected):** the PostgreSQL split; reuses the
   in-lease anchor advance and the existing recovery walk, with no new format
   and no new work under the lease.
3. **Journal outbox and consumer transitions, as ADR-0263 Amendment 5 did for
   pruning:** reading the suffix (logical decoding) is not the constraint; the
   direct commit's place in the receipt chain is. Journaled transitions need
   no drain, so no liveness limit, and stop the direct commit's syncs under
   the lease, which in these runs held ordered writes to 530 to 2,000 per
   second while the outbox admitted every 0 to 20 ms, against 3,800 to 4,500
   at a 100 ms pause with the prototype. It
   needs new frame kinds, a format version and precondition validation at
   sequencing. Deferred to its own record; complementary, since follower and
   retention requests still drain.
4. **Rotate to a logical position in the same file:** two generations in one
   file break the one-generation-per-file identity of stubs, footers, seals
   and retirement, for what option 2's anchor already provides. Rejected.
5. **Raise the 256-transition or 1 MiB bound:** moves work under the lease,
   which ADR-0271 option 3 rejected. Rejected.
6. **Every checkpoint in place, rotating only when full:** the complete
   PostgreSQL rule, but it changes ADR-0317 Amendment 1's progress, which
   WP-1010 is building, and the defect comes only from on-demand rotations.
   Not adopted here.

## Consequences

- A drain no longer waits on disk fill, and drain load no longer writes
  320 MiB per about 256 transitions ahead of the journal's group syncs on
  the one shared disk.
- A residual liveness limit remains, raised from about 270 to several
  thousand ordered transitions per second on the workstation; option 3 is
  needed to remove it.
- Fewer, larger sealed extents under drain load; physical reclamation of the
  newest history waits up to one rotation interval.
- WP-1011 removes Amendment 2 machinery that WP-1010 adds, so it follows
  WP-1010, which closes unchanged.

## Standing design tests

- **Interface safety:** no application, CLI, MCP, SDK or configuration surface
  changes. No caller can start, place, size or skip a checkpoint, choose
  whether it rotates, move an anchor, or make a drain materialize more under
  the lease. Acknowledgement is still the ordered writer's group sync
  (ADR-0263 decision 5), and idempotency, org scoping, typed freshness and
  bounded queries are untouched.
- **Scale:** at most one checkpoint in flight per database, one header write
  and sync per checkpoint, no fill or file operation on a drain's path, and
  the unchanged in-lease bound. Fills stay bounded by ADR-0317 Amendment 1.

## Checks

WP-1011 writes each test first, runs it RED on the WP-1010 head, and tags it.

- `sustained_outbox_delivery_never_rotates_the_journal`
  (`tests/outbox/sustained_delivery_in_place.rs`): a real daemon under
  production durability delivers to the local archive sink beside ordered
  writes at 2,000 transitions per second for at least 200 drain turns that
  each find an oversized suffix. Every event is delivered once, no extent is
  sealed, renamed or prepared below `p = 1/4`, and in-place checkpoints are
  counted. An event-consumer variant asserts the same.
- `in_place_checkpoint_crash_recovers_every_acknowledged_command`
  (`tests/storage_recovery/in_place_checkpoint_crash.rs`): kills before the
  redb commit, between it and the header sync, during the header write, and
  after it. Each of two reopens recovers every acknowledged command with
  unchanged receipts, creates no commit, event or outcome, and then delivers
  pending outbox events.
- `follower_and_retention_checkpoint_requests_do_not_rotate` (same file): both
  are served in place, the follower validates and catches up, and a later
  rotation seals an extent that retention retires.
- Storage tests: in-place and rotating checkpoints of the same frames leave
  identical redb contents and footprints, ADR-0416 Amendment 1's
  checkpoint-materialization epoch case passes for both, and a store without
  V3 recovery roots refuses.
- Perf gate, release profile, C3D bench host, the WP-1010 perf-surface outbox
  variant at 1 and 32 clients against the WP-1010 head, with delivery paced
  so the suffix exceeds the bound: outbox transitions per second at least ten
  times the head's, no admission waiting longer than one second,
  ordered-write p99 no worse within host spread, and zero rotation waits.
