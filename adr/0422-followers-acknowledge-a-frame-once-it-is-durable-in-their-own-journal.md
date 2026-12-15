---
adr: "0422"
title: Followers Acknowledge A Frame Once It Is Durable In Their Own Journal
status: accepted
tier: guarantee
date: 2026-12-04
accepted: "2026-12-04"
acceptance: 'maintainer, in session, 2026-12-04: exact text accepted as it stands at 58648050c'
requires: [ADR-0413, ADR-0415, ADR-0417, ADR-0420, ADR-0387, ADR-0403, ADR-0408, ADR-0410, ADR-0399, ADR-0239]
amends:
  - ADR-0415 decisions 1 and 3 under the Standard profile, by making a batch durable in the follower's journal instead of one redb transaction, and recording the acknowledged point as the journal tail (decisions 1 and 4).
  - ADR-0417 decision 10's "Followers have no journal (REP-002)", by giving a Standard follower its own journal and in-place checkpoints (decision 2).
  - SPEC REP-002, REP-005 and REP-006 (decision 11).
supersedes: []
requirements: [REP-002, REP-004, REP-005, REP-006, REP-008]
packages: [WP-1019]
obligations:
  - id: OBL-0422-1
    package: WP-1019
    proof: a_quorum_acknowledged_frame_survives_a_follower_kill_at_every_journal_step
    says: Decision 6; a follower killed at every journal and checkpoint step loses no quorum-released write across two reopens and promotion.
  - id: OBL-0422-2
    package: WP-1019
    proof: a_designee_with_an_unmaterialized_suffix_replays_it_before_it_serves
    says: Decision 7; a designee with an unmaterialized suffix replays its full journal before serving reads or admitting writes under Fork, Continue, and mid-replay crash recovery.
  - id: OBL-0422-3
    package: WP-1019
    proof: follower_reports_and_resumes_from_its_journal_tail_after_restart
    says: Decisions 4 and 6; a restarted follower recovers its journal and reports and resumes at or above its journal tail.
  - id: OBL-0422-4
    package: WP-1019
    proof: follower_reads_never_see_a_frame_before_it_is_materialized
    says: Decision 5; follower entity reads, projected reads, and causal waits never expose unmaterialized journaled frames while health reports journal lag separately from read lag.
  - id: OBL-0422-5
    package: WP-1019
    proof: a_fork_crossing_discards_the_journal_suffix_past_its_anchor
    says: Decision 8; a Fork crossing materializes up to the anchor and reanchors the journal so no frame past the anchor survives to replay.
  - id: OBL-0422-6
    package: WP-1019
    proof: measure_follower_write_throughput
    says: The Checks gate; measures quorum-released writes per second, latencies, journal and read lag, Hardened followers, and promotion replay time.
review_triggers:
  - A follower acknowledges, reports or resumes from a point not synced in its journal or committed in its store, or from redb's materialized point where its journal tail is higher.
  - A follower serves a read, or a designee admits a write or writes its promotion or epoch-step receipt, before every journaled frame below that point is materialized.
  - Any pre-image, frontier, lineage, vote or chain check moves from before the journal sync to materialization.
  - A follower's suffix ceilings exceed the primary's scheduled checkpoint triggers, or receiving waits on anything but the suffix ceiling.
  - A crossing, truncation or rebootstrap leaves journaled frames past its anchor replayable.
  - The C3D gate falls below 1.8 times main at 32 clients, or Hardened followers regress outside the host's spread.
---
# ADR-0422: Followers Acknowledge A Frame Once It Is Durable In Their Own Journal

## Context

A follower acknowledges a batch of up to 32 frames only after one hardened redb transaction
(two-phase, `Durability::Immediate`) has checked and applied it (`apply_batch`,
`store_follower.rs:485-770`, ADR-0415). The primary acknowledges its own commits once they are
synced in the journal and materializes them later in in-place checkpoints (ADR-0263, ADR-0417).
So the replicated write path costs one journal sync on the primary plus one redb two-phase commit
on the follower. The time-boxed proof of concept (branch `raft-data-poc`,
`crates/riffdb-raft-data-poc/results/workstation-bench.txt`, three local processes, 132-byte
values, fsync on) measured that model at 2,758 and 2,516 acknowledged writes per second at 32
clients. A model where followers ack after one journal `fdatasync` and materialize lazily reached
6,156 and 6,224, about 2.3 times as many. OpenRaft on the data path reached 5,815 and 6,003. With
fsync off Raft reached only 0.35 to 0.6 times the journal model. So the gain comes from where
the follower syncs, not from Raft, and REP-001 stands. PostgreSQL standbys acknowledge flush
position from their WAL and replay later. Raft followers reply after persisting log entries, not
after applying them.

Five things change with the point a follower acknowledges: what designation ranks (ADR-0408
ranks members' durable reports), what a promotion must replay, follower read freshness, follower
disk and memory bounds, and recovery after a crash between ack and apply. Today
`durable_history()` reads redb's checkpoint roots, and every report, resume and acknowledgement
reads it (`replication_follower_receiver.rs:90-1140`). A journal moves that point.

## Decision

1. **What an acknowledgement means.** Under the Standard profile, a follower acknowledges a
   point once every frame up to it has been checked and synced with `fdatasync` in its own
   journal. Materialization into redb comes later. Under Hardened, which keeps no journal, ADR-0415
   is unchanged. The ADR-0413 message, coalescing (32 frames or 20 ms), vote gate and report lock
   are unchanged, and so are the wire, the source and holds.
2. **The follower journal.** A Standard follower keeps a journal of its own in the primary's
   extent format. It uses the same extent header slots, physical frame and footer magic, SHA-256
   frame checksums, sealed footer, preallocated spare (ADR-0280, ADR-0317) and fullness rotation
   (ADR-0417 decision 3). A new frame kind, `ReceivedReceipts` (8), carries one or more consecutive
   received V3 receipts verbatim, each already chained by its history hash. One received batch is
   one group append and one sync, and it is split across frames only to fit the profile's
   journal frame ceiling. An `EpochStep` receipt, and any receipt ADR-0415 decision 2 applies
   alone, gets a frame and a sync of its own. A receipt larger than the follower's journal frame
   ceiling, which can happen on a Compact follower of a Standard primary, takes the Hardened path
   alone (apply, commit, then acknowledge). Frame bytes never change.
3. **Every check before the sync.** Before a batch is synced, the receiver runs every check that
   `apply_inner` runs today, in order: reserved catalog, lineage and header epoch, the vote, the
   frame chain, receipt chaining, anchor attributions, table inventory, prefixes, export ledger,
   pre-images and physical frontiers. Each check runs against the follower's composite view:
   redb at the materialized point, overlaid by the journaled suffix. The batch's mutations then
   enter the overlay as the writer stages them on the primary. A failure aborts the batch before
   anything is written and fuses the handle, as today. An acknowledged frame therefore always
   materializes, and a materialization failure is typed corruption that fences the store. It is
   never a reason to revoke an acknowledgement.
4. **Two points, one reader each.** The applier exposes the *journal tail* and the *materialized
   point*, and nothing else is called `durable_history`. Acknowledgements, frontier reports
   (ADR-0408), the resume point of the next handshake, the vote-mapped frozen frontier and
   bootstrap fences read only the journal tail. Reads, causal waits (REP-004), projection replay
   and read-view publication read only the materialized point. The follower state row's recorded
   acknowledgement (ADR-0415 decision 3) is written at each materialization at the materialized
   point. It stays statistics-only and is never reported. The ADR-0408 ranking and its proof in
   decision 5 hold unchanged with "holds" read as "durable in its journal or store".
5. **Materialization and freshness.** A follower starts an in-place checkpoint whenever its suffix
   is non-empty and none is in flight. The checkpoint covers the whole published suffix and uses
   ADR-0417 decisions 4 to 7 unchanged: the same `Immediate` commit and anchor-after-commit
   order. It writes exactly the rows today's follower apply writes, including ADR-0420 locator
   rows. Follower reads pin only materialized roots. The applied frontier of REP-004 is the
   materialized point. Read lag therefore adds at most one in-flight checkpoint and the suffix
   that arrives during it. Replication health reports both the journal lag and the read lag, in
   sequences.
6. **Recovery.** At open, a Standard follower runs the primary's V3 journal recovery. It
   verifies retained frames at or below redb's tail against the history roots. It replays later
   frames through the decision 3 checks into one transaction, discards a torn tail at the last
   valid checksum, and anchors at the tail. A frame not wholly synced was never acknowledged.
   A frame that was acknowledged is synced, verified and replayed, so after a restart the journal
   tail is at or above every point the follower acknowledged or reported. No report, resume or
   acknowledgement is sent before recovery completes.
7. **Promotion replays first.** Before a designee writes its `Fork` promotion receipt (ADR-0405)
   or its `Continue` epoch step (ADR-0403), it drains (REP-005) by materializing every journaled
   frame. That covers frames journaled before its vote, which ADR-0387 decision 6a lets it drain.
   Only then does it serve, admit writes or append. A promotion recovered at boot
   (`daemon_replication_roles_designation`) runs decision 6 first. The promoted store's primary
   journal continues in the same extent after the anchor. History at or below the promotion point
   is served as it is today.
8. **Crossing, truncation and rebootstrap.** Any operation that today crosses or truncates the
   follower's applied tail now acts on the journal tail. These are a `Fork` anchor crossing, an
   accepted-loss truncation (ADR-0387 decision 10), a quarantine and a rebootstrap. Each first
   materializes up to the anchor. It then reanchors the journal at the anchor in a fresh extent
   (a required reanchor, ADR-0417 decision 1) and syncs that header before the new lineage's first
   frame, so no journaled frame past the anchor survives to replay. Whether a crossing is
   permitted is unchanged. It is decided against the journal tail, so a member holding
   acknowledged frames past an anchor is refused as it is today. A bootstrap installs the archive
   with an empty journal anchored at its fence, and a rebootstrap discards the old journal with
   the old store.
9. **Bounds.** The follower's suffix admission ceilings are the primary's scheduled checkpoint
   triggers: 32,768 transitions, 128 MiB of encoded frames and 128 MiB of overlay charge, under
   the unchanged 256 MiB overlay ceiling. At a ceiling the receiver stops taking frames off the
   stream until a checkpoint completes. HTTP/2 flow control then backs up the source, which never
   waits (ADR-0416), and quorum releases wait or answer `OutcomeUnknown`. This bounds a designee's
   promotion replay to one ceiling of suffix.
10. **Single disk and retention.** The journal shares the store's device (single-disk
   deployments). Each acknowledged batch still costs one sync, and checkpoint syncs leave the
   acknowledgement path. Disk adds the active extent and its spare, about 640 MiB Standard and
   16 MiB Compact. A sealed follower extent wholly at or below the materialized anchor is retired
   at once, since no stub or source reads it. Primary-side holds and retention do not change
   (ADR-0413 Amendments 1 and 2): a persisted hold never passes a point the follower acknowledged,
   and that point is now its journal tail.
11. **Format and text.** The `ReceivedReceipts` kind and the follower journal change the durable
   format. ADR-0399's writer and minimum-reader identity advance, and earlier follower stores are
   refused with `RDB-FORMAT-0101`, `create_new_database`. No conversion is built. The acceptance
   commit changes SPEC: in `REP-002`, "one or more consecutive frames already received per storage
   transaction, at most 32 frames within the byte and transition ceilings of one frame, in strict
   sequence order, advancing the applied frontier only after local durability" becomes "one or
   more consecutive frames already received per durable append, at most 32 frames within the byte
   and transition ceilings of one frame, in strict sequence order; under the Standard profile a
   batch is durable once every check passes and its journal append is synced, and is materialized
   afterwards, and the applied frontier advances only as frames are materialized". In `REP-005`,
   "It drains the received prefix" becomes "It drains the received prefix, materializing every
   frame durable in its journal before it serves, admits or appends". `REP-006` gains, after its
   acknowledgement sentence: "An acknowledgement or frontier report MUST name a point synced in the
   follower's journal or committed in its store, and after a restart MUST be sent only once journal
   recovery completes." `REP-004` and `REP-008` are unchanged.

## Options considered

1. **Keep acknowledging after the redb commit:** measured at about half the throughput, and the
   cost is the follower's second, two-phase sync. Rejected.
2. **Raft on the data path:** at parity with the journal model with fsync on, at 0.35 to 0.6
   times with it off. It also reverses REP-001 and ADR-0387. Rejected.
3. **Journal the received V3 frames whole:** a frame may reach 32 MiB
   (`MAX_CHANGELOG_FRAME_BYTES`), over the 16 MiB Standard and 4 MiB Compact journal frame
   ceilings. The frame checksum chain is not persisted today: resume reseeds it from the history
   hash. Receipts carry the same chain. Rejected.
4. **Convert received receipts into primary journal kinds:** byte-identical journals, but only if
   the conversion is lossless for every receipt kind, which nothing proves. Rejected for now.
5. **Validate at materialization instead of before the sync:** faster, but an acknowledged frame
   could then fail to apply and fuse a voter that counts toward a quorum. Rejected.
6. **Follower reads through the overlay, or non-durable (`Durability::None`) materialization:**
   both give fresher reads. The first changes REP-004's read view, and the second adds a second
   durability point (ADR-0098). Deferred until the gate's read-lag figures call for one.

## Consequences

- Replicated Standard writes need one sync per acknowledged batch on each side. The gate expects
  about twice main's throughput at 32 clients.
- Follower reads lag the acknowledged point by up to one checkpoint. Read lag becomes its own
  health figure, an operator-visible change to `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- A designee's promotion takes up to one suffix ceiling of materialization longer. The gate
  measures it.
- Followers need about 640 MiB more disk (16 MiB Compact). On one device the checkpoint and
  journal syncs share bandwidth.
- The follower and primary storage paths converge on one journal, recovery and checkpoint
  implementation.
- Deferred: option 6, and serving source history from a promoted follower's received extents.

## Standing design tests

- **Interface safety:** no application, CLI, MCP, SDK or configuration surface gains an option.
  Nothing can acknowledge before the sync, skip a check, read an unmaterialized frame, choose the
  materialization cadence, or have a materialized point reported in place of the journal tail.
  Durability of acknowledged writes does not weaken. A quorum-acknowledged frame is synced in the
  journals of K + 1 holders, so it survives any minority of crashes and is replayed before any of
  them reports, resumes or is promoted (decisions 6 and 7). Health gains one read-only figure.
- **Scale:** per follower, the suffix is bounded at 32,768 transitions, 128 MiB of frames and
  128 MiB of overlay, with two extents of disk and one sync per batch of at most 32 frames.
  Promotion replay is bounded by one suffix ceiling. Streams stay at most 16.

## Checks

WP-1019 writes each test first, runs it RED on main, and tags it `REP-002`, `REP-005` or `REP-006`.

- **Crash at every step** (OBL-0422-1): real daemons under quorum, K = 1, production `Group`
  durability. The follower is killed by test-fixtures hooks at each step: after the checks and
  before the append, mid-append (torn), after the sync but before the acknowledgement is sent,
  after the acknowledgement, mid-checkpoint before the redb commit, after the commit and before
  the header, and on a torn header. After two reopens, every write released under quorum is
  present on the follower once it is materialized. The first report after each reopen is at or
  above every point acknowledged before the kill, and no frame past the torn point is
  acknowledged. The primary is then killed and the follower promoted, and it holds every
  released write.
- **Promotion that must replay** (OBL-0422-2): a test-fixtures hook stalls the follower's
  checkpoint so its suffix sits near the ceiling. The primary is killed. The designee's first
  served read and first admitted write each follow materialization of its whole journal tail. The
  test runs for both `Fork` and `Continue`, and once more with the designee killed mid-replay.
- OBL-0422-3 to 5 at real daemons, as named in the front matter, with the vote gate and a `Fork`
  crossing exercised on a follower that holds an unmaterialized suffix.
- **Performance gate (WP-1019 exit).** On the C3D host pair under ADR-0239 discipline, primary and
  one voter follower each on its own host, `commit_acknowledgement = "quorum"`, K = 1. The metric
  is quorum-released writes per second at 32 clients, from `measure_follower_write_throughput`'s
  quorum arm in the release profile. The candidate and the same main revision run interleaved,
  at least five pairs, and the result counts only outside the host's run-to-run spread. The gate
  expects about 2 times main and passes at 1.8 times or better. p50 and p99 must not regress. The
  run reports journal and read lag in sequences, promotion replay time at the suffix ceiling,
  Hardened followers within spread, and a single-host arm (primary and follower on one device)
  not below main.
