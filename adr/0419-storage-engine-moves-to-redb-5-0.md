---
adr: "0419"
title: Storage Engine Moves To redb 5.0
status: accepted
tier: guarantee
date: 2026-12-02
accepted: '2026-12-03'
acceptance: 'maintainer, in session, 2026-12-03: exact text accepted as it stands at dfca11f01, with the riffdb-v5 fork branch pushed at d4a20fb'
requires: [ADR-0399, ADR-0418, ADR-0384]
amends: []
supersedes: []
requirements: [STO-001, STO-020, STO-021, REC-001]
packages: [WP-1014]
# Obligations declared at WP-1014 closure, as ADR-0418 does.
obligations:
  - id: ADR-0419-O1
    package: WP-1014
    proof: a_store_written_by_the_redb_4_engine_opens_and_round_trips_under_redb_5
    says: Clean and SIGKILL-dirty stores written by a main redb 4.4 build open, verify all 13 authoritative table row counts and the redb 4.4 authority digest, refuse non-repairing dirty opens with RepairAborted, repair, round-trip a redb 5.0 write, and reopen unchanged without bumping RiffDB format identity.
  - id: ADR-0419-O2
    package: WP-1014
    proof: a_live_daemon_refuses_second_process_offline_maintenance_opens
    says: While a real riffdbd daemon holds a store under production durability, a second process's daemon start, offline CLI capability inventory, compaction, retention status and prune, RedbStore::open, redb::Database::open, and redb::ReadOnlyDatabase::open are all refused cleanly without corrupting the store, and an offline status view blocks a concurrent daemon open.
  - id: ADR-0419-O3
    package: WP-1014
    proof: c3d_redb5_perf_surface_gate_holds
    says: On the C3D benchmark host across five interleaved perf-surface pairs at 32 clients under Standard durability, the redb 5.0 build's base-row write throughput is at least main's with write_p99_ms and writer_busy_us_per_doc no worse than run-to-run spread.
review_triggers:
  - The redb file format version, page layout, or region header changes, or any table key or value type gains a fixed-width or Option encoding redb 5 encodes differently from redb 4.4.
  - A RiffDB exclusion that must keep a redb engine off a file takes a whole-file flock without redb's full-range lock, or a redb engine opens a file that RiffDB custody holds.
  - The fork adds a fork-only API beyond those listed in decision 4, or carries a change upstream redb 5 already provides.
  - Two binaries on different redb engine lines open one store, or a store a redb 5 build has written opens under an earlier binary.
  - The C3D gate in decision 7 regresses, or the frozen redb 4.4 store fixture is edited.
---
# ADR-0419: Storage Engine Moves To redb 5.0

## Context

RiffDB stores everything in redb (`STO-001`) through a fork of redb 4.4.0 (`koshea/redb`,
rev `fdb728c`). The fork adds one upstream-candidate commit (`0d81c8a`: bounded native
read-only reopen, point frontier and reclamation plans) and a compiler pin. Upstream has
released redb 5.0.0. It moves the multi-process lock protocol to byte-range locks, adds an
unflushed header bit, makes `FileBackend::new` infallible, returns `BackendError` from
`StorageBackend`, removes inherent reads from `ReadOnlyTable`, replaces `RangeBounds` with
`KeyRange`, ties a `Range` to its table's borrow, and adds `ReadableTable::lower_bound` and
`upper_bound`. Staying on a 4.4 fork means carrying every upstream fix as fork work, with a
fork already 42.7k lines over its base. The maintainer decided on 2026-12-02 to move.

Three questions need a durable answer before the move merges. Does a store written by the
4.4 engine open unchanged, so no RiffDB format identity changes? Does redb 5's new lock
protocol still keep a RiffDB exclusion and a redb engine apart? What does the fork still
carry, and why?

## Decision

1. **Engine.** RiffDB depends on redb `=5.0.0` with `default-features = false,
   features = ["std"]`, patched to the `koshea/redb` branch `riffdb-v5`: upstream v5.0.0, plus
   the port of `0d81c8a`, the compiler pin, the 5.0 API adaptation, and the removal of the
   unreachable cold prepaid path (rev `d4a20fb`). The pinned rev is a pushed commit. A path
   override never merges.
2. **No format change.** redb's file format version is 3 in 4.4, in 5.0, and in the fork.
   RiffDB's durable format identity (ADR-0399: epoch 2, layout 1, writer 4, minimum reader 4)
   does not change. ADR-0418's writer 5 and minimum reader 5 (WP-1012) stays the only planned
   bump. A redb 4.4 store's unflushed bit is clear, so redb 5 reads its header as written. A
   store the 4.4 engine left dirty keeps its recovery flag: a non-repairing open refuses with
   `RepairAborted`, and RiffDB's ordinary repairing open recovers it.
3. **Option audit.** redb 5 changes how `Option<&str>`, `Option<String>`, `Option<bool>` and
   `Option<char>` encode. No RiffDB table uses them. RiffDB has no custom `Key` or `Value`
   type. All 128 `TableDefinition` sites use `&[u8]`, `&str`, `u8`, `u32` or `u64` (one
   test multimap uses `<u8, u8>`). The fork's own tables are test-only and use `u64`,
   `u128`, `&[u8]` or `&str`. Its `Option<&str>` and `Option<bool>` uses are accessor return
   types, never encoded.
4. **Fork-only surface.** RiffDB uses exactly these fork APIs:
   - `backends::FullRangeFileCustody` (`acquire`, `quote_capture_bytes`,
     `retained_resource_bytes`);
   - `ReadOnlyReopenError` and `ReadOnlyReopenHandoff`;
   - `PlannedReadOnlyDatabase`, `PlannedReadTransaction`, `PlannedStrTable`,
     `PlannedBytesTable`, `PlannedKeyValue`, `PlannedValue` and `PlannedByteRange`;
   - `NativeNumericalPool` (`control_capacity_bytes`, `from_retained_data`);
   - `ReadTransaction::read_context_plan_capture_bytes`.

   They are used from `native_file_custody.rs`, `store/source_native_read.rs`,
   `store/source_native_numerical_pool.rs`, and the endurance fault harness. Where upstream 5.0
   already provides something (writable-open checks, `RepairAborted`, the lock protocol), the
   upstream behaviour is kept and the fork version is dropped. Of these APIs,
   `FullRangeFileCustody` and the read-capture byte quote are general enough to offer
   upstream. The planned bounded reopen family is specific to RiffDB's admission accounting.
5. **Exclusion follows the new lock protocol.** redb 5 locks only open-file-description
   byte ranges (`F_OFD_SETLK`). It no longer takes the whole-file `flock` that redb 4.4 took
   on an exclusive-writer open. Every RiffDB whole-file custody (`LegacyFileCustody`: the
   receiver transfer cleanup, bootstrap and archive repositories, staged maintenance,
   columnar scratch, the source execution domain, and the daemon's `owner.lock`) therefore
   takes redb's full-range lock as well as its `flock`.
   - The range lock is exclusive on a writable descriptor, and shared on a read-only or
     shared custody.
   - Both locks are held on one open-file description, so the owner's own engine opened
     from a clone of that descriptor is not refused.
   - `Drop` releases the range lock before the `flock`.
   - A custody that cannot take both releases what it took and reports `WouldBlock`.
6. **One engine line per store; no downgrade.** The daemon takes `maintenance/owner.lock`
   before any engine open, so two daemons, of any build, never share a store. Offline CLI
   maintenance (capability inventory, compaction, retention) opens through `RedbStore::open`,
   an exclusive engine open, so it is refused while a daemon runs. The format preflight
   reads only the marker files. No RiffDB path opens a store read-only from a second binary
   while a daemon holds it. If one did: a redb 5 open refuses with `LockProtocolMismatch`
   while a 4.3 or 4.4 handle has the file open, and redb 4.2 or earlier, which RiffDB never
   shipped, must never open a file a 5.x engine holds. A store a redb 5 build has written
   is not supported under an earlier binary.
7. **Performance gate.** WP-1014 merges only if, on the C3D bench host pair and the
   perf-surface harness at 32 clients, the redb 5 build's base-row write throughput is at
   least that of main, with p99 and writer busy time no worse than run-to-run spread. A
   local workstation A/B is evidence for the decision and is not the gate (Consequences).

## Options considered

1. **Stay on the 4.4 fork:** no work now. Every upstream fix becomes fork work, and the
   fork's distance from upstream grows. Rejected by the maintainer.
2. **Move to 5.0 and bump RiffDB's format identity:** a refusal at open rather than a proof.
   Rejected. The redb file format is unchanged, and the fixture proof (decision 2) is
   stronger evidence than a marker. It would also collide with WP-1012's planned bump.
3. **Re-add redb 4.4's `flock` inside the fork:** keeps RiffDB's custody unchanged. Rejected,
   because it grows the fork and reintroduces a lock upstream removed. Decision 5 instead
   makes RiffDB's exclusion speak the engine's protocol.
4. **Drop the fork and use upstream 5.0 unmodified:** the goal. It is not reachable yet,
   because RiffDB's bounded native read and admission accounting need decision 4's APIs.
   The fork shrinks toward this as those APIs are upstreamed or replaced.

## Consequences

- Upstream redb fixes arrive by rebasing `riffdb-v5`, not by porting.
- The port is mechanical at almost every site:
  - the `ReadableTable` import;
  - ranges without a key turbofish;
  - `BackendError` in eleven `StorageBackend` implementations;
  - `create_with_backend` in place of `create_file`;
  - `range_owned` for `'static` cursors;
  - `compact(CompactionMode::Balanced)`.

  A guard that outlived its table is now a borrow error at compile time. Eight sites
  were rescoped to drop the guard first. None changed what is read or written.
- The offline physical-scrub copy can be shorter than its source after the redb 5 engine
  check. Its capacity bound, the source length, is unchanged.
- Six helper files are on the reviewed raw recipe list in `source_usage_architecture_tests`:
  `administration.rs`, `extent_reclamation.rs`, `native_source_fresh.rs`, `store.rs`,
  `validated_prefix.rs` and `vector_projection_control.rs`. They changed only by the
  mechanical moves above. Their digests are renewed by human review in WP-1014, and are not
  regenerated by an agent.
- redb 5 moves the simulator's physical operation stream. Seeded-corpus coordinate
  `0x51C2C067` now reaches 24 torn decisions against its bar of 30. Its other three
  expectations still hold. WP-1014 pins a scouted catalog V3 witness for it under the
  corpus's existing rerun bar, with human review. This ADR does not lower the bar.
- Hazard: the fork carries pre-existing clippy findings under `-D warnings`. They are out of
  scope here, and are left for a separate fork clean-up.
- Hazard: two fork tests need a root-owned immutable backup file. They skip with a message
  unless `RIFFDB_PRIVATE_ORIGINAL_BACKUP_READONLY_PATH` names one.
- The local A/B ran on one workstation with consumer NVMe. Its ratios do not port to the C3D
  pair, so decision 7's gate runs there.
- Deferred: upstreaming `FullRangeFileCustody` and the read-capture quote, and shrinking the
  fork to decision 4's list.

## Standing design tests

- **Interface safety:** no public surface changes. No application, agent or operator can
  choose a redb engine, a lock mode, or a downgrade. Engine selection is a build fact, and an
  older binary refuses a newer store through ADR-0399's identity. The custody change only
  adds exclusion, and no new opt-out is exposed.
- **Scale:** nothing grows with data. The custody holds one extra range lock per held file.
  The fixture is bounded (1.8 MB holds two stores as non-zero 4 KiB blocks).

## Checks

- `a_store_written_by_the_redb_4_engine_opens_and_round_trips_under_redb_5`
  (`crates/riffdb-storage-redb/tests/redb4_engine_store.rs`) runs on the frozen fixture
  `fixtures/storage/redb4-engine-stores-v1.bin`. A main build on the 4.4 fork wrote it
  through the real daemon and replication workload. It holds two stores: one stopped
  cleanly, and one restarted and killed with SIGKILL.
  - It asserts the redb 4.4 build's authority digest and the per-table row counts of all 13
    authoritative tables, read-only, before any write.
  - It asserts RiffDB's repairing open and clean close.
  - It asserts a redb 5 write, then a reopen and read-back.
  - For the dirty store, it asserts `RepairAborted` on a non-repairing open.
- Custody unit tests: `native_file_custody::*`, the receiver repository cleanup lock, and the
  archive custody tests, whose probe now detects an engine by its range lock.
- WP-1014 adds a public-boundary proof that a daemon holding a store refuses an offline
  maintenance open from a second process, and the C3D gate run.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`, the broad nextest
  battery, and redb's own suite on `riffdb-v5`.
