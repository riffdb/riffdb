---
adr: "0317"
title: Compact Journal Extent Profile and Lazy Spare Allocation
status: accepted
tier: guarantee
date: 2026-10-18
accepted: 2026-10-18
acceptance: 'user, in session, 2026-10-18: "I accept"; Amendment 1 accepted in session, 2026-12-01, exact text as it stands at 96f5b1878; Amendment 2 accepted in session, 2026-12-02, exact text as it stands at 006dd96c8'
requires: [ADR-0103, ADR-0157, ADR-0263, ADR-0271, ADR-0316]
amends:
  - ADR-0263
  - ADR-0316
  - ADR-0280 decision 1, by pacing extent preparation against checkpoint progress between its synced chunks (Amendment 1).
  - ADR-0263's checkpoint rotation, by deferring an on-demand rotation that finds no published spare instead of filling one under the writer lease, and by refusing rather than fencing on a failed fill before the active extent is renamed (Amendment 2).
supersedes: []
requirements: [STO-032, REC-001, REC-002, REC-004, PERF-019, PERF-008]
packages: [WP-877, WP-1010]
obligations:
  - id: OBL-0317-1
    package: WP-877
    summary: Compact journal extent profile (8 MiB) enforces 4 MiB checkpoint thresholds and transitions losslessly to and from standard extents across restarts without breaking history stubs
    proof: compact_extent_profile_rotates_recovers_and_transitions_capacity_without_losing_history_stubs
  - id: OBL-0317-2
    package: WP-877
    summary: Compact journal extent profile defers spare extent creation on initial low-volume writes and prepares the spare at 25% utilization or on-demand checkpoint rotation
    proof: compact_extent_profile_defers_spare_until_utilization_threshold_or_checkpoint_rotation
  - id: OBL-0317-3
    package: WP-1010
    summary: A fresh database's bootstrap and first contract deploy prepare no spare extent and never enter extent maintenance, and a write load past a quarter of extent fullness publishes a spare before the next rotation (Amendment 1 item 9)
    proof: fresh_database_first_deploy_prepares_no_spare_extent
  - id: OBL-0317-4
    package: WP-1010
    summary: Sustained writes through at least four fullness rotations rotate only onto published spares with no rotation wait, and with preparation held a rotation completes its spare synchronously and loses no acknowledged command (Amendment 1 item 9)
    proof: sustained_writes_never_rotate_onto_an_unprepared_spare
  - id: OBL-0317-5
    package: WP-1010
    summary: A kill during a paced pause, between chunks, before the header write, or between the publishing rename and its directory sync recovers every acknowledged command on each of two reopens, leaves no scratch or spare, and prepares again only past the threshold (Amendment 1 item 9)
    proof: crash_during_paced_spare_preparation_recovers_and_reprepares_at_threshold
  - id: OBL-0317-6
    package: WP-1010
    summary: A failed in-line fill at a fullness rotation refuses exactly one admission with a typed retryable error, fences nothing, keeps reads and writes serving without reopen, prepares a spare on retry, and every acknowledged command survives a reopen (Amendment 2 items 3 and 7 as amended)
    proof: failed_spare_fill_refuses_one_admission_and_keeps_serving
  - id: OBL-0317-7
    package: WP-1010
    summary: Progress stored at each frame append starts preparation past a quarter of fullness while a checkpoint is held, before the hold releases (Amendment 2 items 4 and 7)
    proof: stale_progress_never_delays_spare_preparation
review_triggers:
  - Changing extent_profile drops uncheckpointed suffix frames or invalidates sealed history-stub locators.
  - Lazy spare allocation permits a checkpoint rotation to proceed without a validated, generation-monotonic replacement active extent.
  - Under Amendment 1, a writer starts spare preparation below the progress threshold, including at open or at checkpoint install; a ceiling-driven rotation waits on a spare in a sustained-write run on a reference host; a preparation leaves more than one 2 MiB chunk unsynced or pauses while a rotation waits; or a spare is published before its final sync, header write, and directory sync.
  - Under Amendment 2, an on-demand rotation completes a spare under the writer lease; a yielding admission waits for more than one preparation; a failed preparation before the active extent's first rename fences the store or reports a commit status unknown; or preparation reads progress older than the last frame append.
---
# ADR-0317: Compact Journal Extent Profile and Lazy Spare Allocation

## Context

Under `ADR-0263` Decision 7, every production database allocates an active `.riffjournal` extent of `PRODUCTION_EXTENT_DATA_BYTES = 320 MiB` (`320 MiB + 8 KiB` header) and, on the first writer initialization, immediately pre-allocates and zero-fills a second `.riffjournal.spare` extent of `320 MiB`. Consequently, a newly created or low-volume database consumes **640 MiB** of disk space and performs **640 MiB** of synchronous/background zero-fill I/O upon its first write.

For multi-database developer hosting (`[databases.<alias>]` under `ADR-0271` and `[databases.<alias>.limits]` under `ADR-0316`), pre-allocating `640 MiB` per database prevents packing hundreds of small developer or preview databases onto a shared NVMe volume and makes `max_storage_bytes` ceilings below `1 GiB` impractical. Meanwhile, `ExtentHeader` already stamps each extent's exact `data_bytes` capacity per file, and `normalize_active_capacity_to` already supports lossless capacity transitions at startup by either replacing an empty unanchored extent or sealing and retiring an extent that retains materialized history frames (`StubLocator`).

## Decision

1. **Compact Journal Extent Profile (`crates/riffdb-storage-redb`, `crates/riffdb-server`)**:
   - Introduce `JournalExtentProfile` (`Standard` | `Compact`, default `Standard`) in `riffdb-storage-redb` and expose optional `extent_profile = "standard" | "compact"` in `[maintenance.limits]` and `[databases.<alias>.limits]`.
   - `JournalExtentProfile::Standard` preserves existing behavior unchanged (`PRODUCTION_EXTENT_DATA_BYTES = 320 MiB` in release builds, `LEGACY_EXTENT_DATA_BYTES = 40 MiB` in test builds, `MAX_JOURNAL_FRAME_BYTES = 16 MiB`, and eager spare preparation on writer initialization).
   - `JournalExtentProfile::Compact` sets extent data capacity to `COMPACT_EXTENT_DATA_BYTES = 8 * 1024 * 1024` (**8 MiB**, file size `8,396,800` bytes with the 8 KiB dual-slot header), sets the per-frame physical ceiling to `COMPACT_MAX_JOURNAL_FRAME_BYTES = 4 * 1024 * 1024` (**4 MiB**), and triggers asynchronous checkpoint rotation when physical extent utilization reaches `COMPACT_EXTENT_DATA_BYTES / 2` (**4 MiB**).
   - Register `COMPACT_EXTENT_DATA_BYTES` in `known_extent_data_bytes` alongside `LEGACY_EXTENT_DATA_BYTES` and `PRODUCTION_EXTENT_DATA_BYTES`. When a database reopens under a changed `extent_profile` (`compact` $\leftrightarrow$ `standard`), startup recovery runs `normalize_active_capacity_to( configured_data_bytes )`: if the recovered active extent holds no materialized history (`anchor_position == EXTENT_DATA_OFFSET`), it is atomically replaced at `generation + 1` with the newly configured capacity; if it retains materialized history frames before the anchor, it is sealed to `.ext.<gen>` (retaining its stamped `data_bytes` for all `StubLocator` reads) and a new active extent is created at `generation + 1` with the newly configured capacity.

2. **Lazy Spare Extent Allocation in Compact Profile (`crates/riffdb-storage-redb`)**:
   - In `JournalExtentProfile::Compact`, `initialize_journal_runtime(JournalRuntimePurpose::Writer)` does **not** spawn `.riffjournal.spare` preparation when the active extent's physical utilization is below 25% (`physical_bytes < COMPACT_EXTENT_DATA_BYTES / 4`, i.e., `< 2 MiB`) and no existing `.riffjournal.spare` is present.
   - During foreground frame admission on a `Compact` store, once the active extent reaches `>= 25%` physical utilization (`>= 2 MiB`) or `suffix_transitions >= JOURNAL_CHECKPOINT_START_TRANSITIONS / 4`, the store triggers background `ensure_journal_spare` off the writer gate so the spare is ready before the 50% (`4 MiB`) checkpoint threshold.
   - If a checkpoint rotation (`start_async_checkpoint`) is triggered before `.riffjournal.spare` exists on disk (for example, by a direct administrative write or explicit checkpoint while utilization is `< 2 MiB`), `start_async_checkpoint` joins any in-flight sealer and prepares `.riffjournal.spare` on demand with the store's configured `extent_data_bytes` before rotating `active -> checkpoint` and `spare -> active`.

### Amendment 1: spares are prepared lazily and paced in both profiles (accepted 2026-12-01)

Decision 1 keeps eager spare preparation for the Standard profile. A writer
that opens without a spare starts zero-filling a 320 MiB `.riffjournal.spare`
at once, and every checkpoint install starts the next one. Recovery deletes any
spare on every open (`recover_durability_journal`), so every open, restart and
ADR-0318 wake of a Standard database fills 320 MiB, whether or not it then
writes. The fill is 160 back-to-back 2 MiB chunk syncs (ADR-0280 decision 1).
On one shared disk every foreground sync queues behind the current chunk. A
2 MiB-chunked 320 MiB fill takes 0.96 s on the workstation's consumer NVMe
(335 MB/s). Corrected by Amendment 2: WP-1010's release A/B left the first
deploy RPC unchanged (C3D bench host 891 to 887 ms). The fill's cost was in a
fresh database's open, bootstrap, first deploy, write and clean close (2,180
to 1,261 ms), because clean close joined the fill. PostgreSQL
pre-allocates the next WAL segment only once the current one is 75% used
(`PreallocXlogFiles`), and it paces checkpoint writes against progress toward
the next checkpoint (`checkpoint_completion_target`). This amendment applies
both patterns to spare preparation in both profiles. It replaces Decision 1's
"eager spare preparation on writer initialization" and Decision 2's two
thresholds. Decision 2's preparation at rotation stands as item 4, which
Amendment 2 narrows to ceiling-driven and reanchor rotations.

1. **Extent fullness.** *(Amended by ADR-0417, which rotates only on
   fullness; this item formerly took `p` as the largest of four ratios:
   suffix transitions over 32,768, encoded bytes over 128 MiB, physical bytes
   over the physical start, and overlay charge over 128 MiB.)* The active
   extent's progress `p` is its physical bytes in use (retained frames before
   the anchor plus the suffix) over the profile's rotation threshold: data
   capacity less one maximum padded frame, about 304 MiB Standard and about
   4 MiB Compact (its 8 MiB extent less one 4 MiB frame). `p >= 1` is exactly
   the condition under which the extent rotates. The transition, byte and
   overlay counts start only in-place checkpoints and do not enter `p`. No
   new counter, durable field, or configuration is added.
2. **Threshold.** The writer starts spare preparation only when `p >= 1/4` and
   no spare is published or being prepared. It checks at open, after
   recovery, and at each frame admission. It no longer prepares below the
   threshold at open, and no longer prepares at checkpoint install, where the
   new active extent is empty. A fresh database's bootstrap and first deploy
   write a few dozen transitions, far below the threshold, so they prepare
   nothing; item 9's first check proves it. *(Amended by ADR-0417:)* The
   threshold is about 76 MiB in use for Standard and about 1 MiB for Compact,
   which keeps no transition threshold; the former 8,192-transition threshold
   is withdrawn.
3. **Pacing.** Preparation keeps ADR-0280's 2 MiB chunks, each synced. It also
   keeps the final data sync, header write, directory sync, and publication
   order, and it stays off the ordered writer's path. The spare is due when
   `p` reaches 7/8. Let `p0` be the progress when preparation started, and
   `f` the fraction of the spare already filled. After each chunk, if
   `f >= (p - p0) / (7/8 - p0)`, the preparer is on schedule. It then pauses
   for as long as that chunk's write and sync took before it writes the next.
   Otherwise it continues at once, and it never pauses when `p0 >= 7/8`. On
   schedule it therefore holds the device at most half the time, and a
   foreground sync waits behind at most one chunk, as today. When writes
   outrun it, it runs at the unpaced rate, which is today's eager cost. The
   pause goes through the journal media port, so ADR-0113 simulation schedules
   it. A pause is bounded by one chunk's duration, and a waiting rotation ends
   it (item 4). The chunk size is unchanged, so ADR-0280's interference
   measurement stands, and no tuning knob is added.
4. **Rotation without a ready spare.** Correctness is unchanged: a rotation
   always installs a validated, generation-monotonic, empty extent of the
   configured capacity before it renames anything. Corrected by Amendment 2
   and *(amended by ADR-0417: "ceiling-driven" now means fullness, `p >= 1`)*:
   only a ceiling-driven or reanchor rotation completes a missing spare on
   the rotating path, marking any in-flight preparation urgent (it then makes
   no further pauses) and joining it, or creating the spare unpaced. That
   costs at most one extent fill: 0.96 s for 320 MiB and about 25 ms for
   8 MiB on the workstation. Acknowledged commands never wait on it, since
   acknowledgement is the group sync (ADR-0263 decision 5), but queued
   admissions do. A failed fill refuses one admission (Amendment 2 item 3).
   *(Amended by ADR-0417: no rotation is on-demand, so Amendment 2 item 1's
   deferral is withdrawn.)* A frame never splits: an admission whose frame
   would cross the data capacity first waits for the rotation, then writes
   the frame whole into the new extent; below the threshold any frame up to
   the profile maximum fits, and a larger one is refused `LimitExceeded`.
5. **Steady state.** A rotation waits only if the spare is still unfinished
   when `p` reaches 1. From `p = 1/4` to `p = 7/8` the preparation has 5/8 of
   the extent's rotation interval `T`, and behind schedule it runs unpaced.
   So no rotation waits while `T >= 1.6 x F`, where `F` is the unpaced fill
   time. *(Amended by ADR-0417; formerly `T` was the shorter of 32,768
   transitions and 128 MiB, giving 83 MiB/s and 21,000 commands per second.)*
   `T` is the rotation threshold's bytes at the journal write rate `J`, with
   no command-rate term. On the workstation (`F = 0.96 s`, 304 MiB), no
   rotation waits while `J <= 198 MiB/s`; for Compact (`F` about 25 ms, 4 MiB)
   while `J <= 100 MiB/s`. At 32 clients, perf-surface peaked at 32 MiB/s of
   frames (2026-12-01), a margin of 6.2 times. The device bounds sustained
   `J` near 156 MiB/s first, because each 304 MiB of frames costs a 320 MiB
   fill on the same 335 MB/s disk. A threshold of 1/2 would lower the bound
   to 119 MiB/s. This bound covers every rotation but a reanchor.
6. **Crash behaviour.** Preparation writes only `.riffjournal.next.prep`, and
   publishes it as `.riffjournal.spare` by rename and directory sync. That
   happens only after the final sync and header write (ADR-0280). A crash
   during paced preparation leaves at most a partial scratch file. The file
   is never authoritative, and recovery already deletes it and any spare
   before replay. A partial fill is never resumed or published. After reopen,
   preparation starts again only once item 2's threshold holds. Recovery and
   acknowledgement are unchanged.
7. **Profiles and the design target.** The same items 1 to 6 govern
   `standard` and `compact`. Only the capacities and physical start differ.
   The target stays one shared device (ADR-0263 option 5): pacing protects
   foreground syncs on that device rather than relying on a separate journal
   volume. Extent recycling (ADR-0263 Amendment 4) feeds preparation as
   today, and a recycled extent's shorter fill is paced the same way.
   The archive's deferral of disk writes during extent maintenance
   (`ExtentMaintenanceGuard`) now lasts for the paced preparation, at most
   twice `F`.
8. **Design tests.** Interface safety: no application, CLI, MCP, SDK, or
   configuration surface changes. No caller can start, skip, or hasten a
   preparation, or make a rotation proceed without a validated extent.
   Scale: at most one preparation per database at a time, at most one 2 MiB
   chunk unsynced, pauses bounded by one chunk's duration, a synchronous
   fill bounded by one extent, and no disk spent on a spare below `p = 1/4`.
9. **Checks.** WP-1010 writes each test first, runs it RED on main, and tags
   it. `fresh_database_first_deploy_prepares_no_spare_extent`
   (`tests/storage_recovery/lazy_spare_preparation.rs`) drives a real daemon
   through bootstrap and a first contract deploy. It shows that no
   `.riffjournal.spare` or `.riffjournal.next.prep` exists and that extent
   maintenance was never entered. It then shows that a write load past
   `p = 1/4` publishes a spare before the next rotation.
   `sustained_writes_never_rotate_onto_an_unprepared_spare`, in the same file,
   writes through at least four rotations at the maximum rate a test client
   sustains. It shows that every rotation consumed a published spare and that
   the wait counter stays 0. A control run, with preparation held at a
   test-fixtures hook, shows that the rotation completes synchronously, the
   counter reads 1, and no acknowledged command is lost.
   `crash_during_paced_spare_preparation_recovers_and_reprepares_at_threshold`
   kills the process during a paced pause, between chunks, before the header
   write, and between the publishing rename and the directory sync. Each of
   two reopens recovers every acknowledged command, holds no scratch or spare
   file, and prepares again only past the threshold. A release-profile
   perf-surface A/B against the pre-change main records the first-deploy wall
   time, the timed-window writer busy per document, and the wait counter at
   1 and 32 clients.

### Amendment 2: on-demand rotations prepare off the writer lease (accepted 2026-12-02)

WP-1010's review found that Amendment 1 moved extent fills under the writer lease. A source drain (an outbox or event-consumer transition, retention reclamation, or a follower's checkpoint request) bounds the suffix it materializes under the lease to 256 transitions or 1 MiB, so while one is active the store rotates on demand about every 256 transitions, far below `p = 1/4`. Main started a fill at every install, so the outbox path found a spare or yielded off the lease to the unfinished sealer. Under Amendment 1 no spare exists at those rotations: the path fills 320 MiB under the lease, about 1 s with every ordered writer queued, never from a recycled extent, and a failed fill fences the store until reopen. Item 5 analysed only ceiling-driven rotations, and the A/B had no outbox. PostgreSQL keeps WAL segment creation off the commit path, and so does this amendment. It also corrects, in place and marked, the context's measurement, items 4 and 5, and options 1 and 4.

1. **On-demand rotations defer.** *(Withdrawn by ADR-0417: every checkpoint is in place and no rotation is on-demand, so nothing defers.)* An on-demand rotation that finds no published spare fills nothing on its path. It starts the preparation unpaced, or marks the running one urgent, and defers. An outbox or consumer admission releases the lease, waits off it for that preparation, and retries, as it already does for an unfinished sealer. A source checkpoint request stays set and is served by the first admission after publication, as today. A yielding admission waits for at most the job ahead of it (a seal, which no longer fills), one unpaced fill `F`, and the checkpoint of another rotation that took the spare first; it then admits, or refuses under item 3. Ordered writers keep admitting meanwhile. A ceiling-driven or reanchor rotation keeps item 4.
2. **Preparation counts the source bound.** *(Withdrawn by ADR-0417, with the in-memory flag; its "about 270 per second" was a liveness limit on ordered writes, not a delivery rate.)* After a store's first on-demand rotation, until it closes, preparation progress is the larger of `p` and the source ratios, suffix transitions over 256 and encoded bytes over 1 MiB; rotation decisions still use `p`. Under outbox load the fill therefore starts 64 transitions after an install and, behind schedule, runs unpaced, as main's eager fill did. Each on-demand rotation still costs one fill, as on main, but off the lease and from a recycled extent when one exists. A sustained outbox therefore drains at most about 256 suffix transitions per `F` (about 270 per second on the workstation), the same bound as main. A store that never rotates on demand keeps item 2, so a fresh database still prepares nothing. No knob is added.
3. **A failed fill refuses; it does not fence.** A rotation takes the runtime only once a spare is published: a ceiling-driven *(amended by ADR-0417: fullness)* or reanchor rotation first completes a missing one by the same scratch-name preparation, unpaced. A failed preparation, in-line or awaited, refuses that admission with a typed retryable error (`LimitExceeded` for capacity, otherwise `Unavailable`, never `CommitStatusUnknown`) before any command is accepted. The runtime is untouched, the store keeps serving, and the next admission that needs a spare starts a fresh preparation. From the active name's first rename on, a failure still fences until reopen: the names on disk no longer match the runtime, and only recovery decides which extent owns the suffix.
4. **Progress is published where it changes.** *(Amended by ADR-0417: progress is extent fullness, so the overlay-charge publication drops out.)* The writer stores progress, and checks the threshold, after each frame append from the physical byte count it has just updated. That covers the windows with a checkpoint in flight or an unpublished suffix, in which Amendment 1 stored nothing and so could start and pace preparation late. A seal-only job chained behind a preparation does not mark it urgent.
5. **Waits by trigger.** *(Restated by ADR-0417.)* The census counts rotations by trigger (fullness, reanchor) and, separately, those that complete a spare on their own path; it counts in-place checkpoints by trigger (scheduled, on-demand). There is no on-demand rotation or deferral to count.
6. **Design tests.** Interface safety is as item 8. Scale: *(amended by ADR-0417)* no fill on any drain's path, and at most one in-line fill per fullness or reanchor rotation, as before.
7. **Checks.** *(Amended by ADR-0417: `outbox_load_never_fills_a_spare_under_the_writer_lease` is replaced by ADR-0417's `sustained_outbox_delivery_never_rotates_the_journal`; the failed-fill test keeps only its in-line fullness-rotation case; the outbox A/B is ADR-0417's perf gate.)* WP-1010 writes each test first in `tests/storage_recovery/lazy_spare_preparation.rs`, runs it RED on the `wp1010` head (f4b3519bf), and tags it. `outbox_load_never_fills_a_spare_under_the_writer_lease` drives outbox delivery beside ordered writes through at least four on-demand rotations: each consumes a published spare, waits are 0 for every trigger, deferrals are counted, and no ordered admission waits on a fill. `failed_spare_fill_refuses_one_admission_and_keeps_serving` injects one fill failure at a test-fixtures hook, once in-line at a ceiling-driven rotation with preparation held and once in an awaited on-demand preparation. Each refuses exactly one admission with the typed error; reads and later writes succeed without reopen, a spare is prepared on retry, and every acknowledged command survives a reopen. `stale_progress_never_delays_spare_preparation` holds a checkpoint at a test-fixtures hook while writes take the new active extent past `p = 1/4`, and shows preparation starting before the hold releases. `SimJournalMedia` must override the preparation clock and pause, as item 3 already requires; it does not yet. The release A/B adds a perf-surface outbox variant on the C3D bench host at 1 and 32 clients, recording outbox transitions per second, ordered-write p99 latency, and waits by trigger, against main and f4b3519bf.

## Options considered

These are for Amendment 1.

1. **Eager preparation (Decision 1):** fills 320 MiB on every open and
   checkpoint install, and (corrected by Amendment 2) costs a fresh
   database's open-to-close lifecycle about 0.9 s on one disk. Replaced.
2. **Pacing alone, eager start:** still fills 320 MiB on every open and wake,
   and a paced fill still adds one chunk to each setup sync. Rejected.
3. **Threshold of 1/2:** lowers the workstation's no-wait bound from 83 to
   50 MiB/s *(amended by ADR-0417: from 198 to 119 MiB/s)*, below the device bound, for no gain in the first-deploy case.
   Rejected.
4. **Defer a rotation until the spare is ready:** for a ceiling-driven
   rotation this changes when checkpoints start, and an idle database would
   need a retry driver. Not adopted for those. Corrected by Amendment 2: an
   on-demand rotation defers, since its source turn is the retry driver.
5. **`fallocate` or `FALLOC_FL_ZERO_RANGE`:** still deferred, for ADR-0280's
   reasons.
6. **Progress threshold of 1/4, paced against checkpoint progress
   (selected):** the WAL-segment pre-allocation pattern, using counters that
   already exist.

For Amendment 2:

7. **Fill on the rotating path (Amendment 1 item 4):** about 1 s under the writer lease per on-demand rotation, with every ordered writer queued, and a fence on failure. Rejected.
8. **Prepare at every install again:** restores main's outbox path, but starts an unpaced fill at every install, joined by clean close, on stores whose next rotation may never come. Rejected.
9. **Source ratios alone:** starts the fill earlier, but a fill outlasts the remaining 192 transitions at almost any outbox rate, so the rotation would still fill under the lease. Rejected alone.
10. **Deferral alone:** correct, but the outbox then waits a full `F` at every rotation instead of overlapping the fill with the next 256 transitions. Rejected alone.
11. **Defer, and count the source bound after the first on-demand rotation (selected):** keeps segment creation off the commit path, with two existing limits and one in-memory flag.

## Standing design tests

- **Interface safety:** Durability, crash recovery, generation monotonicity, and `StubLocator` history resolution are identical between `standard` and `compact` extent profiles; switching `extent_profile` across restarts is lossless and fail-closed.
- **Scale:** `compact` databases allocate a single `8 MiB` active journal extent on initial writes instead of `640 MiB` (`2 x 320 MiB`), an **80x** reduction in initial journal disk footprint and zero-fill I/O.

## Checks

- `cargo test -p riffdb-storage-redb compact_extent_profile_rotates_recovers_and_transitions_capacity_without_losing_history_stubs`
- `cargo test -p riffdb-storage-redb compact_extent_profile_defers_spare_until_utilization_threshold_or_checkpoint_rotation`
