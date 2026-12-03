---
adr: "0417"
title: Checkpoints Materialize In Place And The Journal Rotates Only When Full
status: accepted
tier: guarantee
date: 2026-12-02
accepted: 2026-12-02
acceptance: 'maintainer, in session, 2026-12-02: exact text, with its marked amendments to ADR-0317, accepted as it stands at 12cbd79bd; Amendment 1 accepted in session, 2026-12-02, exact text as it stands at feaa44292; Amendment 1 item 1 Compact range correction accepted in session, 2026-12-02, exact text as it stands at 46655dfe0; Amendment 2 accepted in session, 2026-12-03, exact text as it stands at be49ad47f'
requires: [ADR-0263, ADR-0271, ADR-0317, ADR-0280, ADR-0416, ADR-0399]
amends:
  - ADR-0263's checkpoint rotation and decision 7, by checkpointing every suffix in place and rotating only a full extent; decision 7's suffix ceilings start in-place checkpoints only (decisions 1 to 3).
  - ADR-0317 Amendment 1 items 1, 2, 4 and 5 and option 3, by keying spare preparation to extent fullness, amended in place and marked (decision 8).
  - ADR-0317 Amendment 2, by withdrawing items 1 and 2, applying items 3 and 4 to the fullness rotation, and restating items 5 to 7, in place and marked (decision 8).
supersedes: []
requirements: [REC-001, REC-002, STO-032, EFF-002]
packages: [WP-1010]
obligations:
  - id: OBL-0417-2
    package: WP-1010
    summary: A kill before the redb commit, between it and the header sync, during the header write, on a torn header and after it, for a scheduled in-place checkpoint and an on-demand one started by a follower's delta-switchover attach to a primary promoted under load (Amendment 2), recovers every acknowledged command on each of two reopens with unchanged receipts, creates no commit, event or outcome, delivers pending outbox events, and does not rotate
    proof: in_place_checkpoint_crash_recovers_every_acknowledged_command
  - id: OBL-0417-3
    package: WP-1010
    summary: With writes past the scheduled transition trigger (lowered by a test-fixtures hook so it falls inside a compact extent; the 128 MiB byte and overlay triggers cannot, and start the same in-place cut) and a follower's delta-switchover attach to a primary promoted under load (Amendment 2), every checkpoint start is a scheduled or on-demand in-place cut or a fullness rotation, at least one on demand, and the extent rotates only at the threshold; a frame that would cross capacity lands whole in the new extent; the attach's checkpoint request is served in place
    proof: journal_rotates_only_when_the_extent_is_full
  - id: OBL-0417-4
    package: WP-1010
    summary: Online retention retires a whole sealed extent, and a backup taken while the active extent is part full restores into a fresh directory that recovers and serves every retained command
    proof: a_full_extent_retires_and_a_mid_extent_backup_restores
  - id: OBL-0417-5
    package: WP-1010
    summary: A mid-extent backup restored over a primary bootstraps a new follower to the primary's exact state, which then streams later writes
    proof: a_mid_extent_backup_restores_and_bootstraps_a_follower
  - id: OBL-0417-6
    package: WP-1010
    summary: In-place and rotating checkpoints of the same frames leave identical redb contents and identical history receipts, with their source-continuation footprints, for the frames both checkpointed
    proof: in_place_and_rotating_checkpoints_leave_identical_redb_contents
    boundary_proof: journal_rotates_only_when_the_extent_is_full
  - id: OBL-0417-7
    package: WP-1010
    summary: An in-place checkpoint on a store without V3 recovery roots fences instead of writing an anchor recovery could not verify
    proof: a_store_without_v3_recovery_roots_fences_an_in_place_checkpoint
    boundary_exempt_reason: Every store a release opens is Fresh V3 (ADR-0399), so a store without V3 recovery roots is reachable only below the public boundary.
  - id: OBL-0417-8
    package: WP-1010
    summary: Amendment 1 - an extent of many small frames that then takes a maximum frame rotates before its frames and footer outgrow the extent file, seals, and reads back; a seal past the file refuses and never renames
    proof: a_full_extent_of_small_frames_then_a_maximum_frame_seals_and_reads_back
    boundary_proof: small_commands_then_a_large_one_fill_seal_retire_and_back_up
review_triggers:
  - Any checkpoint renames an extent, consumes or prepares a spare, or starts a seal; or the journal rotates for any reason other than fullness or a required reanchor.
  - The active extent's anchor is written before the redb transaction that materializes its batch is durable, or two owners can write the active extent's header at the same time.
  - Recovery accepts a redb frontier that is not a frame boundary of the retained suffix, or replays a frame at or below that frontier.
  - A source drain materializes more than 256 transitions or 1 MiB under the writer lease, or waits for a checkpoint while holding it.
  - A frame is split across extents, or a sealed extent's footer or seal walk exceeds a compiled bound.
  - Under Amendment 1, a sealed extent's frames and footer exceed its extent file, a seal renames an extent it refused, or the fullness threshold reserves less than the padded footer for the extent's frame count plus one.
---
# ADR-0417: Checkpoints Materialize In Place And The Journal Rotates Only When Full

## Context

An outbox or event-consumer transition, a retention source reclamation, or a
follower's checkpoint request (a source drain) needs every acknowledged frame
ahead of it materialized in redb, because one V3 receipt chain orders journaled
and direct receipts. ADR-0271 decision 5 lets a drain materialize at most 256
transitions and 1 MiB under the writer lease. A larger suffix yields to the
asynchronous checkpoint (`store.rs:3741-3784`, `source_reclamation_drain.rs:77-86`),
and every asynchronous checkpoint rotates the journal, consuming a 320 MiB extent
that ADR-0280 zero-fills, about 0.96 s unpaced on the workstation
(`store_journal_runtime.rs:476-545`). The in-lease drain already advances the
active extent's anchor in place (`finish_journal_checkpoint`), so rotation is
not what materialization needs.

Ordered writers keep appending while the drain waits, and it can proceed only
when at most 256 transitions remain. On main a drain therefore stops once
ordered writes exceed about 256 per fill, 270 per second: each turn starts
another rotation. Release-profile storage runs on main (caefccdb2), workstation
NVMe, 320 MiB extents, one outbox committing a direct transition after a
100 ms pause: at 16 writers and 2,637 ordered transitions per second it
admitted twice in 66 s (one waited 64.9 s) over 41 rotations and 13 GiB of fill;
at 32 writers none completed in 300 s. An in-place prototype admitted 5.9 and
4.7 per second (6.8 is the pause's limit) at 4,513 and 3,759 ordered
transitions per second, with admission p50 47 and 69 ms. PostgreSQL keeps these
apart: a checkpoint advances the redo pointer, and a WAL segment switches when
full. Journaling outbox and consumer transitions, so they need no drain, is a
complementary record drafted separately.

## Decision

1. **One rule.** Every checkpoint, scheduled or on-demand, materializes in
   place and advances the active extent's anchor. The journal rotates only
   when the active extent is full, or on a required reanchor.
2. **Checkpoint triggers.** ADR-0263 decision 7's scheduled triggers (32,768
   suffix transitions, 128 MiB of encoded frames, 128 MiB of overlay charge)
   and the on-demand ones (an outbox or consumer admission that finds an
   oversized suffix; a source checkpoint request from retention source
   reclamation or a follower) only start an in-place checkpoint. *(Amended by
   ADR-0418, effective with WP-1012, as corrected by Amendment 2: under
   Standard, checkpoints are scheduled, at fullness, or on demand when a
   follower's delta-switchover attach finds the published suffix over 256
   transitions or 1 MiB. Outbox, consumer, retention, a bootstrap attach and
   on-stream acknowledgements request none.)* The 65,536
   transition and 256 MiB suffix admission ceilings are unchanged.
3. **Fullness.** The rotation threshold is the data capacity less one maximum
   padded frame: about 304 MiB Standard, and about 4 MiB for Compact's 8 MiB
   extent with 4 MiB frames. Physical bytes in use (retained frames before the
   anchor plus the suffix) at or past it rotate the extent. Below it any frame
   up to the profile maximum fits; a larger frame is refused `LimitExceeded`
   as today. An admission whose frame would cross capacity waits off the lease
   for the rotation and writes the frame whole into the new extent; a frame
   is never split. A rotation checkpoints its remaining suffix and seals the
   extent as today, completing a missing spare under ADR-0317 Amendment 1
   item 4 as amended. *(Amended by Amendment 1, accepted 2026-12-02: the threshold
   also reserves the padded sealed footer for the extent's frame count plus
   one.)*
4. **In-place cut.** A checkpoint takes the published suffix's frames and
   counters as its batch and records the cut: the end position of the batch's
   last frame, its frontier and hash. The runtime keeps its lane, generation
   and physical byte count; its other suffix counters restart after the cut,
   and writers keep appending to the same extent.
5. **The anchor follows the durable commit.** Off the lease, the worker
   materializes the batch with the existing function (the same mutations,
   receipts, source-continuation footprint and history stubs naming the
   active generation, as in-lease drains already write) and commits with
   immediate durability. It then reads back the batch's last frame, checks it
   against the cut (a mismatch is a typed corruption refusal), writes the
   anchored header to the slot not holding the current one, and syncs it.
   Installation is unchanged except that no sealer starts.
6. **One header writer.** Lanes write only the data region. The active header
   is written by the checkpoint-slot owner (an in-place worker, or an in-lease
   drain, which runs only with no checkpoint in flight) or by recovery. A
   rotation starts only once the slot is free, and from its first rename the
   old extent's header belongs to its seal and the new extent's to the
   rotation. A torn write leaves the previous slot selected.
7. **Crash and recovery.** For a checkpoint the order is: the batch's frames
   are durable by their group sync, then the redb commit, then the header. V3
   recovery already verifies each retained frame at or below redb's tail
   against the history roots, replays later frames in one transaction, and
   anchors at the tail (`journal_recovery_stream.rs`). A crash before the
   commit replays the batch; after it, with or without a torn header, the
   batch verifies and only later frames replay. A rotation's crash windows
   and checkpoint-name branch are unchanged. Recovery stays idempotent and
   creates no commit, event or outcome (REC-001, REC-002). Without V3 recovery
   roots the legacy path accepts redb only at the anchor or tail, so a
   checkpoint there is an invariant violation that fences; before 1.0 every
   store a release opens is Fresh V3 and older stores are refused (ADR-0399).
8. **ADR-0317.** Amendment 1's progress `p` becomes fullness: physical bytes
   in use over the rotation threshold. Preparation starts at `p >= 1/4` and is
   paced to be ready at `p = 7/8`; pacing, crash and Compact items stand. Its
   no-wait bound becomes `J <= 198 MiB/s` on the workstation (100 MiB/s
   Compact), above the device's sustained 156 MiB/s, with no command-rate
   term. Amendment 2 items 1 and 2 are withdrawn; item 3 (refuse, never fence,
   on a failed fill) and item 4 (progress stored at each frame append) apply
   to the fullness rotation; item 5's census counts rotations by trigger
   (fullness, reanchor) and in-place checkpoints by trigger (scheduled,
   on-demand). Each change is marked in ADR-0317's text.
9. **Drain bound and liveness.** Under the lease a drain still materializes
   at most 256 transitions and 1 MiB. An oversized suffix yields: the
   admission releases the lease, waits off it for the in-flight checkpoint,
   starting one if none is, and retries. It never waits for a fill except
   behind a fullness rotation whose spare is unready, which the no-wait bound
   excludes in steady state. A drain progresses while ordered writes add at
   most 256 transitions during one checkpoint `C`: about 4,500 to 8,000 per
   second at the prototype's 30 to 55 ms. The complementary journaling
   record removes this bound for outbox and consumer transitions. *(Amended
   by ADR-0418, effective with WP-1012, as corrected by Amendment 2: this
   bound no longer applies to outbox and consumer transitions; under Standard
   it remains only for a follower's delta-switchover attach.)*
10. **Retention, backup and followers.** Logical pruning already works inside
    an extent (ADR-0263 Amendment 4) and its step boundaries still recover
    (STO-032). Physical reclamation retires whole sealed extents, so a sealed
    extent now holds up to about 304 MiB of frames (4 MiB Compact), against at
    most 128 MiB or 32,768 transitions before and about 256 transitions under
    drain load. On one shared disk, pruned history in the newest sealed
    extent can stay allocated up to about 304 MiB longer, and an extent that
    never fills is never retired, though its space was preallocated anyway.
    Fill writes fall from at least 2.5 times frame bytes to about 1.05 times.
    A footer holds at most capacity over the 4 KiB frame alignment, 77,824
    entries, against at most 32,768 before. *(Amended by Amendment 1,
    accepted 2026-12-02: the frames and their footer fit the extent file, so a footer
    holds at most about 74,340 entries Standard; the reader's bound stands.)* Backup and restore copy and
    validate the same sealed and live extents (ADR-0263 Amendment 1 A5): the
    same bytes in fewer files, and the live extent carries more checkpointed
    frames. Followers have no journal (REP-002), bootstrap from that archive,
    and resolve stubs into the active extent as after any in-lease drain. The
    same materialization moves the ADR-0416 qualification epoch exactly as
    today; neither an anchor write nor a rotation touches redb. Outbox
    delivery stays after commit and retryable (EFF-002). No time-based
    rotation is added, as PostgreSQL's `archive_timeout` is off by default.
11. **No format or surface change.** The header already records the anchor
    position, frontier and hash, and an anchor followed by frames is the state
    every in-lease drain leaves. No durable encoding, configuration or public
    operation changes.

### Amendment 1: fullness reserves the sealed footer (accepted 2026-12-02)

WP-1010's adversarial review found on 2026-12-02 that decision 3 reserves one
maximum padded frame but not the sealed footer. The seal
(`seal_extent_with_media`) writes the footer at the frames' tail and sets the
file length to frames plus footer without comparing it with the extent file,
while every reader (`read_selected_extent_header`) refuses a file longer than
its header slots plus data capacity. A footer costs 192 bytes a frame, up to
about 14 MiB Standard, so an extent of many small frames that then admits one
large frame below the threshold seals without error and is then refused as
corrupt by retention, backup and recovery. Reproduced on the test build's
40 MiB extent: 64 small frames, a filler frame to one page below the
threshold, and one 16 MiB frame sealed at 41,963,520 bytes against 41,951,232.

1. **Fullness reserves the footer.** Decision 3's threshold becomes the data
   capacity less one maximum padded frame less the padded sealed footer for
   the extent's frame count plus one. Physical bytes in use at or past it
   rotate the extent, so below it the next frame of up to the profile maximum
   and the footer then indexing every frame both fit the extent file. That is
   about 290 MiB Standard when every frame is one 4 KiB alignment unit, up to
   about 304 MiB with few large frames, and about 3.8 MiB Compact when every
   frame is one 4 KiB alignment unit, up to about 4 MiB with few large frames.
   Spare-preparation fullness (decision 8) divides by the same threshold. The
   admission capacity check, physical bytes after the frame at most the data
   capacity, gains the same footer term, so a frame past it waits off the
   lease for the rotation as decision 3 says.
2. **Frame count.** The writer counts each frame it appends to the active
   extent and restarts the count at zero when a rotation installs a new
   extent; an in-place checkpoint keeps it, as it keeps the physical byte
   count (decision 4). Frames already before the tail when the store opens
   count as their physical bytes over the 4 KiB frame alignment, an upper
   bound that never undercounts and reads nothing at open; it can rotate a
   reopened extent of large frames up to about 14 MiB early.
3. **Seal-time refusal.** Before the seal writes the anchored header or the
   footer, and when it resumes over a footer already written, it checks that
   the frames' tail plus the padded footer is at most the extent file size.
   Otherwise it refuses with a typed capacity error, writes nothing, never
   renames the extent, and leaves it at the sealing name, where the next seal
   or rotation refuses it the same way and fences no acknowledged write.
   Under item 1 it cannot trigger; it is a defence.
4. **Bounds and format.** A footer now holds at most about 74,340 entries
   Standard. The reader's 77,824-entry bound, every durable encoding and every
   reader are unchanged. Decision 10's retention, backup and follower
   consequences stand with the smaller threshold.

**Interface safety.** No application, CLI, MCP, SDK or configuration surface
changes. No caller can size, skip or relocate the footer reservation, seal an
extent past its file, or make a seal rename an extent it refused. Acknowledged
writes keep their durability and idempotency; a refused seal refuses the next
rotation's admission typed, never `CommitStatusUnknown`.

**Scale.** One counter per active extent, no read at open, one comparison per
admission and seal; the footer stays within its compiled bound.

**Checks.** `a_full_extent_of_small_frames_then_a_maximum_frame_seals_and_reads_back`
(`journal/tests/sealing_tests.rs`) drives the reviewer's scenario through the
fullness rule, seals, and reads the extent back fully and by index; it was RED
on the WP-1010 head before this amendment. `a_seal_past_the_extent_file_refuses_and_never_renames`
(same file) seals an extent whose frames and footer exceed the file and
asserts the typed refusal, the unrenamed sealing name and unchanged bytes.
`small_commands_then_a_large_one_fill_seal_retire_and_back_up`
(`tests/storage_recovery/in_place_checkpoint_crash.rs`) fills an extent
through a real daemon with many small commands and then a large one, rotates
it, and reads, backs up, restores and retires the sealed extent.

### Amendment 2: OBL-0417-1 is withdrawn, and a delta-switchover attach is the one on-demand trigger (accepted 2026-12-03)

ADR-0418 decision 9 (accepted 2026-12-02) deletes
`sustained_outbox_delivery_never_rotates_the_journal` and its storage-level
consumer variant, whose drains WP-1012 removes, but this record's front
matter still owed OBL-0417-1 with that proof. ADR-0418's acceptance also
marked decisions 2 and 9 as leaving retention source reclamation and
follower checkpoint requests as on-demand triggers. Under Standard that is
false for retention, and true for a follower only at a delta-switchover
attach.

**The gate.** A stream acknowledgement first runs `follower_open_check`
(`store_changelog_source_control.rs`). An `Attached` registration returns
true and the acknowledgement rides a hold-advance offer, which exists
exactly under Standard (`replication_hold_advance_offers_v3`; ADR-0413
Amendment 2). It returns false only for an `AwaitingBootstrap` registration
that `permits_delta_switchover_attach` (`changelog_registered_ack.rs`)
admits: a lineage anchored past sequence 1, with the fence between the
minimum resume point and the tail. Only that acknowledgement reaches
`acknowledge_or_validate`, the executor's follower acknowledgement,
`advance_prepared_follower_acknowledgement`,
`Barrier::try_from_continuation_observed` and `prepare_online_source_root`,
whose oversized-suffix yield calls `note_source_publication_request`, the
only setter of the flag `store_journal_runtime.rs` reads to choose
`InPlaceTrigger::OnDemand`.

**The flows, at WP-1012's head.**

1. Bootstrap attach: no request. `attach_bootstrap` takes `Barrier::acquire`,
   which drains the published suffix under the lease, and leaves the
   registration `Attached`. A real daemon attaching a fresh follower after
   1,280 writes ended with `in_place_on_demand=0` and no source-lease turn.
2. Delta-switchover attach: requests. In a real daemon, a lossless
   switchover whose promoted primary took 400 journaled audits before the
   demoted primary re-attached by delta logged 48,558 source checkpoint
   requests and then one in-place checkpoint with trigger `OnDemand`.
3. A registration attached after the suffix grew: a member without a store
   bootstraps (flow 1); one with a store on a lineage anchored past 1 takes
   flow 2; on a lineage anchored at 1 the delta attach is refused, as ADR-0410
   decision 3 states.
4. A follower restarting: its registration is `Attached`, so its
   acknowledgements ride hold-advance offers. No request.
5. Several databases: each database's source has the same two entries,
   `acknowledge_or_validate` and the Hardened-only `persist`. Same answers.
6. ADR-0410 decision 3 re-registers every member `AwaitingBootstrap` at a
   promotion, so a member that keeps its store re-attaches by flow 2 after
   failover or switchover. ADR-0413 Amendments 1 and 2 count on-stream
   acknowledgements without a writer turn and carry hold advances on
   materializing transactions. Retention under Standard runs
   `reclaim_history_journaled_online_step`, which never reaches
   `prepare_online_source_root`.

Under Hardened, `prepare_online_source_root` still runs, from `persist` and
from retention's two drained-root admissions, but with no journal runtime it
clears the request and returns ready, so no on-demand checkpoint exists.

1. **Withdrawn.** OBL-0417-1 is withdrawn and its identifier is never
   reused. Its subject, an outbox or consumer admission that finds an
   oversized suffix, no longer exists: under Standard those transitions are
   journal frames (ADR-0418 decisions 1 and 9), and under Hardened there is
   no journal.
2. **Trigger.** Under Standard, checkpoints are scheduled, at fullness, or
   on demand when a follower's delta-switchover attach, the first
   acknowledgement of an `AwaitingBootstrap` registration on a lineage
   anchored past sequence 1, as after any promotion or switchover, finds the
   published suffix over 256 transitions or 1 MiB. A bootstrap attach drains
   under the barrier and requests nothing; on-stream acknowledgements ride
   hold-advance offers; outbox, consumer and retention request none.
   Decisions 2 and 9's marked notes, this record's Checks, and ADR-0418
   decisions 8 and 9 are corrected in place and marked. The on-demand
   machinery stays; only the outbox and consumer request paths go, as
   ADR-0418 decision 9 already says.
3. **OBL-0417-2.** Its on-demand case is the first on-demand in-place
   checkpoint started by a delta-switchover attach to a primary promoted
   under load, killed at each point. The proof is unchanged.
4. **OBL-0417-3.** Its on-demand cuts come from a delta-switchover attach
   to a primary promoted under load; at least one is required, and every
   checkpoint start is still a scheduled or on-demand in-place cut or a
   fullness rotation. The proof is unchanged.
5. **OBL-0417-4.** Narrowed in its test, not its summary: the test runs no
   follower, so its check that an on-demand cut happened, which only an
   outbox admission drove, is removed. Its rotation checks stand.
6. **What replaces OBL-0417-1.** ADR-0418's
   `sustained_delivery_beside_ordered_writes_never_drains` proves outbox
   delivery and consumer acknowledgement beside ordered writes with no drain,
   checkpoint wait, direct commit, on-demand checkpoint or rotation before
   fullness. It is declared as ADR-0418's obligation at WP-1012 closure.
7. **Nothing else changes.** Every other decision, obligation, review trigger
   and amendment of this record stands as written.

## Options considered

1. **Keep ADR-0317 Amendment 2:** delivery stops above about 270 ordered
   transitions per second, filling 320 MiB per loop. Rejected.
2. **In place for on-demand checkpoints only:** fixes the measured stall but
   keeps two rules and a rotation, with a fill, per 128 MiB. Superseded by 3.
3. **Every checkpoint in place, rotation only when full (selected):** the
   PostgreSQL rule. It reuses the in-lease anchor advance and the recovery
   walk, adds no format, and keys spare preparation to one quantity.
4. **Read the unmaterialized suffix, as logical decoding reads WAL:** reading
   is not the constraint; the direct commit's place in the receipt chain is.
   Journaling those transitions is the complementary record.
5. **Rotate to a logical position in the same file:** two generations in one
   file break the one-generation-per-file identity of stubs, footers, seals
   and retirement, for what the anchor already provides. Rejected.
6. **Raise the 256-transition or 1 MiB bound:** moves work under the lease,
   which ADR-0271 option 3 rejected. Rejected.

## Consequences

- No checkpoint fills an extent; a drain waits for a checkpoint, never a fill
  in steady state, and the shared disk writes about one fill per full extent.
- Coarser physical reclamation, larger footers and seal walks, and a residual
  liveness bound that the journaling record removes.
- One package: WP-1010 is re-scoped to build ADR-0317 as amended here together
  with this record, reusing its paused `wp1010-c2` work. Its unbuilt
  Amendment 2 items 1 and 2 are dropped rather than built and removed, and
  pacing cannot be tuned against a rotation rule about to change.

## Standing design tests

- **Interface safety:** no application, CLI, MCP, SDK or configuration surface
  changes. No caller can start, place, size or skip a checkpoint or rotation,
  move an anchor, or make a drain materialize more under the lease.
  Acknowledgement is still the ordered writer's group sync (ADR-0263 decision
  5); idempotency, org scoping, typed freshness and bounded queries are
  untouched.
- **Scale:** one checkpoint in flight per database, one header write and sync
  per checkpoint, no fill on any drain's path, the unchanged in-lease and
  suffix bounds, at most 77,824 footer entries, one rotation per full extent.

## Checks

WP-1010 writes each test first, runs it RED on its paused head (a668647b5), and tags it.

- `sustained_outbox_delivery_never_rotates_the_journal`
  (`tests/outbox/sustained_delivery_in_place.rs`): a real daemon under
  production durability delivers to the local archive sink beside ordered
  writes at 2,000 transitions per second for at least 200 drain turns that
  find an oversized suffix. Every event is delivered once, and no extent
  rotates, is prepared or is sealed before fullness; a consumer variant too.
  *(Amended by ADR-0418: deleted with WP-1012, whose drains no longer exist;
  `journal_rotates_only_when_the_extent_is_full` still covers a follower's
  delta-switchover attach request, served in place, as corrected by
  Amendment 2.)*
- `in_place_checkpoint_crash_recovers_every_acknowledged_command`
  (`tests/storage_recovery/in_place_checkpoint_crash.rs`): kills before the
  redb commit, between it and the header sync, during the header write and
  after it, for a scheduled and an on-demand checkpoint. Each of two reopens
  recovers every acknowledged command with unchanged receipts, creates no
  commit, event or outcome, and then delivers pending outbox events.
- `journal_rotates_only_when_the_extent_is_full` (same file): with writes past
  every scheduled trigger, the extent rotates only at the threshold; a frame
  that would cross capacity lands whole in the new extent; follower and
  retention checkpoint requests are served in place; the sealed extent is
  retired by retention, and a backup taken mid-extent restores and
  bootstraps a follower.
- ADR-0317's amended tests, and storage tests that in-place and rotating
  checkpoints of the same frames leave identical redb contents and footprints
  and that a store without V3 recovery roots fences.
- Perf gate, release profile, C3D bench host, 32 clients, against a668647b5
  (WP-1010 paused head): the perf-surface outbox variant sustains delivery with ordered
  writes at least 2,000 per second, no admission waits over 1 s, ordered-write
  p99 is within host spread, rotation waits are 0, and the base variant's
  throughput and writer busy per document are not regressed. *(Amended by
  ADR-0418: its outbox variant is replaced by ADR-0418's perf gate once
  WP-1012 lands.)*
