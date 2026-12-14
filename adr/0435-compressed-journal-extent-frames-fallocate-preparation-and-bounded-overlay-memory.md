---
adr: "0435"
title: Compressed Journal Extent Frames, Fallocate Preparation, And Bounded Overlay Memory
status: accepted
tier: guarantee
date: 2026-12-14
accepted: 2026-12-14
acceptance: 'maintainer, in session, 2026-12-14: "i accept, looks good"'
requires: [ADR-0263, ADR-0280, ADR-0317, ADR-0417, ADR-0420]
amends:
  - ADR-0263 Decision 7, by reducing Standard production extent capacity from 320 MiB to 128 MiB and introducing versioned compressed physical extent frames (decisions 1 and 3).
  - ADR-0280 Decision 1, by reserving fresh extents with fallocate where supported and keeping 2 MiB chunked zero-fill as the portable fallback and C3D A/B control (decision 3).
  - ADR-0317 Decision 1 and Amendment 1, by updating Standard extent capacity to 128 MiB and keeping lazy spare preparation at 25% extent fullness (decision 3).
  - ADR-0417 Decision 2, by tightening Standard in-place checkpoint byte and overlay triggers to 64 MiB and 32 MiB (decision 4).
  - ADR-0420 Amendments 5 and 7, by lowering Standard deferred-row fold and writer-wait watermarks to 65,536 entries and 64 MiB (decision 4).
supersedes: []
requirements: [STO-032, REC-001, REC-002, EFF-002, PERF-008]
packages: [WP-1040]
obligations:
  - id: OBL-0435-1
    statement: Compressed V4 physical journal extent frames preserve logical frame hashes and V3/V4 read compatibility while failing closed on payload, codec, or oversized-length corruption.
    package: WP-1040
    proof: compressed_extent_frames_round_trip_preserve_hashes_and_refuse_corruption
  - id: OBL-0435-2
    statement: Coalesced batch flushes and fallocate-prepared extents preserve tail sentinels and recover cleanly across abrupt crashes and reopens.
    package: WP-1040
    proof: coalesced_batch_flush_and_fallocate_extent_recover_cleanly_across_reopens
  - id: OBL-0435-3
    statement: Tightened overlay and deferred-row memory watermarks preserve all committed records without loss, duplication, or misordering across checkpoints and reopens.
    package: WP-1040
    proof: tightened_overlay_and_deferred_row_watermarks_bound_memory_under_sustained_writes
review_triggers:
  - Any logical journal frame hash, V3 changelog receipt, history hash, or StubLocator offset alignment changes for identical logical mutations.
  - Compression introduces unsafe Rust, a non-deterministic encoder, an unbounded decompression allocation, or a new external dependency without review.
  - A fresh extent prepared with fallocate lacks its durable initial tail sentinel, header sync, or parent directory sync before publication.
  - Tightened overlay or deferred-row watermarks drop, duplicate, or misorder locator rows across checkpoint or crash recovery.
---
# ADR-0435: Compressed Journal Extent Frames, Fallocate Preparation, And Bounded Overlay Memory

## Context

Native-host PostgreSQL 18.7 C3D benchmarks (`fa66270b2`, 2026-12-14) exposed three storage-layer costs in `riffdb-storage-redb` during 15 seconds of TicketDesk interactive load (`15,212` mutations, `17.6 MB` logical table growth): (1) uncompressed `5,295 B/cmd` journal frames padded individually to `4 KiB` (`96.2 MB` frames vs `15.88 MB` PostgreSQL WAL, `6.3×` larger), (2) crossing the 25% fullness watermark triggered a synchronous-I/O-competing `320 MiB` (`335.5 MB`) zero-fill of `.riffjournal.spare` mid-workload (`382.7 MB` durable growth, `541.1 MB` physical writes, `positional_write` averaging `1.47 ms/flush` alongside `1.44 ms` `fdatasync`), and (3) `128 MiB` overlay + `192 MiB` predecessor + `524,288`-entry deferred-row watermarks allowed process RSS to grow `+341 MB` (`60.8 → 401.7 MB`) in 15 seconds.

These parameters sit inside guarantee-tier durability, crash recovery, and extent-format invariants (`ADR-0263`, `ADR-0280`, `ADR-0317`, `ADR-0417`, `ADR-0420`), so changing the physical frame encoding, extent size/preparation method, and overlay watermarks requires an accepted guarantee-tier record.

## Decision

1. **Versioned compressed physical extent frames (`EXTENT_FRAME_VERSION_V4 = 4`; prior uncompressed `EXTENT_FRAME_VERSION_V3 = 3`).**
   - `EncodedExtentFrame` introduces physical format version `4` (the next strictly increasing version above existing `RDBJPF03` version `3`) using a deterministic, `#![forbid(unsafe_code)]`, first-party LZ4 block codec inside `riffdb-storage-redb` (zero new dependencies).
   - Reserved header bytes `100..105` in the existing 128-byte physical header carry a closed 1-byte codec tag (`0 = uncompressed`, `1 = lz4_block_v1`) and big-endian `uncompressed_len_u32`. The writer selects `lz4_block_v1` strictly when compressed length `< uncompressed_len`, else `0`.
   - `logical.frame_hash()` remains the SHA-256 of the *uncompressed* canonical `EncodedJournalFrame` bytes; `extent_frame_checksum` covers the complete physical frame bytes. Every V3 changelog receipt, history hash, replication frame, and `StubLocator` offset remains bit-for-bit identical.
   - Readers accept both `EXTENT_FRAME_VERSION_V3 = 3` and `EXTENT_FRAME_VERSION_V4 = 4`. Decompression enforces `uncompressed_len <= MAX_JOURNAL_FRAME_BYTES`, exact decoded length, zero trailing bytes, and hash verification, failing closed as `JournalIoError::Corrupt`.
   - `writer_frame_census` reports the actual physical compression ratio (`complete_frame_reduction_ratio`).
2. **Coalesced single-write flush batches.**
   - A journal flush batch packs all encoded physical frames in the batch (each starting on a `4 KiB` `EXTENT_FRAME_ALIGNMENT` boundary for sector torn-write isolation and `StubLocator` compatibility) plus the trailing 128-byte zero-header sentinel into one contiguous buffer and issues a single `write_all_at` before `sync_data`.
3. **`128 MiB` Standard extent capacity and `fallocate` preparation with C3D A/B gate.**
   - `PRODUCTION_EXTENT_DATA_BYTES` changes from `320 MiB` to `128 MiB` (`128 * 1024 * 1024`, registered in `known_extent_data_bytes` alongside `320 MiB`, `40 MiB`, and `8 MiB`). Existing `320 MiB` stores open and transition losslessly through `ADR-0317`'s `normalize_active_capacity_to`. Lazy spare preparation stays at `25%` extent fullness (`~28 MiB` Standard).
   - On Linux, `create_extent_file_with_media` reserves physical blocks via safe `rustix::fs::fallocate(&file, FallocateFlags::empty(), 0, total)`, writes the initial 128-byte zero-header sentinel at `EXTENT_DATA_OFFSET`, syncs data, writes the extent header, syncs data, and syncs the parent directory. If `fallocate` returns `EOPNOTSUPP` or `ENOSYS` (or on non-Linux hosts), it falls back to `ADR-0280`'s 2 MiB chunked zero-fill.
   - Per `ADR-0280` Option 2, `fallocate` is A/B-measured against 2 MiB chunked zero-fill for `128 MiB` extents on C3D `ext4`. If unwritten-extent first-write metadata commits cause a net throughput or p99 regression on C3D, chunked zero-fill is retained for `128 MiB` extents and the measured result is recorded in the package closure.
4. **Bounded overlay and deferred-row watermarks.**
   - Lower `JOURNAL_CHECKPOINT_START_OVERLAY_BYTES` from `128 MiB` to `32 MiB`, `JOURNAL_CHECKPOINT_START_BYTES` from `128 MiB` to `64 MiB`, `JOURNAL_STAGE_OVERLAY_MAX_PREDECESSOR_BYTES` from `192 MiB` to `64 MiB`, `STANDARD_FOLD_START_ENTRIES` from `524,288` to `65,536`, and `WRITER_WAIT_BYTES` from `128 MiB` to `64 MiB`.
   - Existing suffix admission ceilings, crash-recovery re-derivation (`ADR-0420` Amendment 7), and typed capacity refusals (`RDB-CAPACITY-0101` / `RDB-CAPACITY-0102`) are unchanged.
5. **Non-stalling group-commit coalescing.**
   - The journal lane drains all queued frames submitted during an in-flight physical sync into the next coalesced batch up to `MAX_JOURNAL_TRANSITIONS` and `MAX_JOURNAL_FRAME_BYTES`, adding zero artificial delay to solitary `c = 1` writers.

## Options considered

1. **Keep `320 MiB` uncompressed zero-filled extents and `128/192 MiB` overlays:** rejected; causes `6.3×` WAL amplification, `320 MiB` mid-workload zero-fill interference, and `+340 MB` RSS growth in 15s.
2. **Compress `StoredCommandSegmentV1` inside logical Protobuf envelopes:** rejected; alters logical segment digests, replication frames, and cross-component codecs across multiple crates. Physical extent-frame compression achieves the same disk and I/O reduction while leaving all logical hashes and replication protocols untouched.
3. **Add an external compression crate (`lz4_flex` / `zstd`):** rejected; a pure-Rust `#![forbid(unsafe_code)]` LZ4 block encoder/decoder is ~150 lines, deterministic, statically bounded, and avoids adding a critical storage dependency.
4. **Remove `4 KiB` alignment between consecutive frames:** rejected; keeping `4 KiB` alignment preserves sector torn-write isolation and existing `StubLocator` alignment invariants while LZ4 shrinks typical small command frames from `8 KiB` (two sectors) to `4 KiB` (one sector).

## Consequences

- Physical journal I/O and extent fill rate drop significantly for small/medium commands without changing any logical hash, receipt, or replication wire format.
- Standard databases drop from `640 MiB` (`2 × 320 MiB`) to `256 MiB` (`2 × 128 MiB`) for active+spare extents while holding comparable logical command history under compression.
- Steady-state per-database RSS under write load drops sharply via `32 MiB` overlay checkpoints and `65,536`-entry locator folds.
- Earlier binaries cannot read `EXTENT_FRAME_VERSION_V4` extents; new binaries read both V3 and V4 extents losslessly.

## Standing design tests

- **Interface safety:** No public API, CLI flag, or configuration knob can disable checksums, alignment, durability syncs, or bounded decompression; corrupt compressed frames fail closed.
- **Scale:** Decompression allocates at most `MAX_JOURNAL_FRAME_BYTES`; overlay and deferred-row memory stay bounded at `32 MiB` / `64 MiB` watermarks independent of retained history length.

## Checks

- Unit, corruption-fuzz, and process-crash tests proving `OBL-0435-1`, `OBL-0435-2`, and `OBL-0435-3` in `crates/riffdb-storage-redb/tests/`.
- C3D native-PostgreSQL A/B benchmark run (`app-baseline --load interactive`, `perf-surface`, `saas-query-bench --full`) verifying disk writes, RSS, and `fallocate` vs chunked zero-fill behavior.
