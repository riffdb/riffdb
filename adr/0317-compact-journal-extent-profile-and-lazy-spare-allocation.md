---
adr: "0317"
title: Compact Journal Extent Profile and Lazy Spare Allocation
status: accepted
tier: guarantee
date: 2026-10-18
accepted: 2026-10-18
acceptance: 'user, in session, 2026-10-18: "I accept"; Amendment 1 accepted in session, 2026-12-01, exact text as it stands at 96f5b1878'
requires: [ADR-0103, ADR-0157, ADR-0263, ADR-0271, ADR-0316]
amends:
  - ADR-0263
  - ADR-0316
  - ADR-0280 decision 1, by pacing extent preparation against checkpoint progress between its synced chunks (Amendment 1, proposed).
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
review_triggers:
  - Changing extent_profile drops uncheckpointed suffix frames or invalidates sealed history-stub locators.
  - Lazy spare allocation permits a checkpoint rotation to proceed without a validated, generation-monotonic replacement active extent.
  - Under Amendment 1, a writer starts spare preparation below the progress threshold, including at open or at checkpoint install; a ceiling-driven rotation waits on a spare in a sustained-write run on a reference host; a preparation leaves more than one 2 MiB chunk unsynced or pauses while a rotation waits; or a spare is published before its final sync, header write, and directory sync.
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
On one shared disk every foreground sync queues behind the current chunk. On
the workstation (consumer NVMe), the first contract deploy on a fresh database
took about 800 ms longer, and kernel CPU for that run rose from 60 to 204 ms. A
2 MiB-chunked 320 MiB fill alone takes 0.96 s on that disk (335 MB/s). The
regression was hidden while the perf-surface baseline was built with
test-fixtures, which use 40 MiB extents (WP-978, fe8c5dc9e). PostgreSQL
pre-allocates the next WAL segment only once the current one is 75% used
(`PreallocXlogFiles`), and it paces checkpoint writes against progress toward
the next checkpoint (`checkpoint_completion_target`). This amendment applies
both patterns to spare preparation in both profiles. It replaces Decision 1's
"eager spare preparation on writer initialization" and Decision 2's two
thresholds. Decision 2's on-demand preparation at rotation stands, as item 4.

1. **Checkpoint progress.** The active extent's progress `p` is the largest of
   four ratios, each a counter over the start value that rotates it today:
   suffix transitions over 32,768, suffix encoded bytes over 128 MiB, suffix
   physical bytes over the profile's physical start (about 304 MiB Standard,
   4 MiB Compact), and the published overlay charge over 128 MiB. `p >= 1` is
   exactly the condition under which `start_async_checkpoint` rotates. No new
   counter, durable field, or configuration is added.
2. **Threshold.** The writer starts spare preparation only when `p >= 1/4` and
   no spare is published or being prepared. It checks at open, after
   recovery, and at each frame admission. It no longer prepares below the
   threshold at open, and no longer prepares at checkpoint install, where the
   new active extent is empty. A fresh database's bootstrap and first deploy
   write a few dozen transitions, far below the threshold, so they prepare
   nothing; item 9's first check proves it. For Compact,
   the physical threshold moves from 2 MiB to 1 MiB, and the transition
   threshold stays at 8,192.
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
   configured capacity before it renames anything. This holds for a
   ceiling-driven rotation and for an on-demand one (a source checkpoint
   request, a direct write, a reanchor, or an oversized outbox suffix). A
   rotation that finds no published spare completes one synchronously, as
   `start_async_checkpoint` does today. It marks any in-flight preparation
   urgent, which then makes no further pauses, and joins it. With none in
   flight, it creates the spare itself at the unpaced rate. The cost is at
   most one extent fill at the device's unpaced rate on the rotating path:
   0.96 s for 320 MiB and about 25 ms for 8 MiB on the workstation. Rotation
   runs before the next admission. Acknowledged commands never wait on it,
   since acknowledgement is the group sync (ADR-0263 decision 5), but queued
   admissions do. The outbox path's existing refusal to join an unfinished
   sealer under its lease stays. A failed preparation is retried here. A
   capacity failure refuses that admission with today's typed error, before
   any command is accepted.
5. **Steady state.** A rotation waits only if the spare is still unfinished
   when `p` reaches 1. From `p = 1/4` to `p = 7/8` the preparation has 5/8 of
   the extent's rotation interval `T`, and behind schedule it runs unpaced.
   So no rotation waits while `T >= 1.6 x F`, where `F` is the unpaced fill
   time. `T` is the shorter of 32,768 transitions at the command rate and
   128 MiB at the journal write rate `J`. On the workstation (`F = 0.96 s`),
   no rotation waits while `J <= 83 MiB/s` and the command rate stays at or
   below 21,000 per second. At 32 clients, perf-surface peaked there at
   4,600 documents per second and 32 MiB/s of frames (2026-12-01), a margin
   of 2.6 times on bytes and 4.6 times on commands. The device bounds
   sustained `J` near 91 MiB/s in any case, because each 128 MiB of frames
   already costs a 320 MiB fill. A
   threshold of 1/2 would lower the bound to 50 MiB/s. Each rotation that
   waits is counted, and the counter is reported beside the census.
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

## Options considered

These are for Amendment 1.

1. **Eager preparation (Decision 1):** fills 320 MiB on every open and
   checkpoint install, and costs the first deploy about 800 ms on one disk.
   Replaced.
2. **Pacing alone, eager start:** still fills 320 MiB on every open and wake,
   and a paced fill still adds one chunk to each setup sync. Rejected.
3. **Threshold of 1/2:** lowers the workstation's no-wait bound from 83 to
   50 MiB/s, below the device bound, for no gain in the first-deploy case.
   Rejected.
4. **Defer an on-demand or early rotation until the spare is ready:** the
   suffix ceilings allow twice the start values, so a rotation could wait for
   a later admission instead of filling synchronously. This changes when
   checkpoints start, and an idle database would need a retry driver. Not
   adopted; see item 4.
5. **`fallocate` or `FALLOC_FL_ZERO_RANGE`:** still deferred, for ADR-0280's
   reasons.
6. **Progress threshold of 1/4, paced against checkpoint progress
   (selected):** the WAL-segment pre-allocation pattern, using counters that
   already exist.

## Standing design tests

- **Interface safety:** Durability, crash recovery, generation monotonicity, and `StubLocator` history resolution are identical between `standard` and `compact` extent profiles; switching `extent_profile` across restarts is lossless and fail-closed.
- **Scale:** `compact` databases allocate a single `8 MiB` active journal extent on initial writes instead of `640 MiB` (`2 x 320 MiB`), an **80x** reduction in initial journal disk footprint and zero-fill I/O.

## Checks

- `cargo test -p riffdb-storage-redb compact_extent_profile_rotates_recovers_and_transitions_capacity_without_losing_history_stubs`
- `cargo test -p riffdb-storage-redb compact_extent_profile_defers_spare_until_utilization_threshold_or_checkpoint_rotation`
