---
adr: "0451"
title: Retire the redb Fork and Adopt Upstream redb 5.0.1
status: accepted
tier: guarantee
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "accept", exact text as proposed in session'
requires: [ADR-0419, ADR-0399, ADR-0384]
amends: [ADR-0419]
supersedes: []
requirements: []
packages: [WP-1073]
obligations:
  - id: OBL-0451-1
    package: WP-1073
    proof: a_store_written_by_the_redb_4_engine_opens_and_round_trips_under_redb_5
    says: 'Workspace, example, benchmark, and fuzz builds depend directly on unmodified crates.io redb = "=5.0.1" (with koshea/redb removed from [patch.crates-io] and deny.toml allow-git), while redb 4.4 and 5.0 stores open, verify, repair, and round-trip without bumping RiffDB durable format identity.'
  - id: OBL-0451-2
    package: WP-1073
    proof: source_native_read_preadmits_peak_on_actual_prefix_ledger_and_keeps_all_children_charged
    boundary_proof: a_live_daemon_refuses_second_process_offline_maintenance_opens
    says: 'First-party NativeFileCustody, SourceOwnedNativeRead / SourceNativeReadTransaction, and SourceNativeNumericalPoolV1 preserve ADR-0419 lock exclusion, ProjectionSourceWorkingBudgetV1 pre-admission, leak-safe numeric alias retention, and closed source-free StorageError mapping over unmodified upstream redb = "=5.0.1".'
review_triggers:
  - Any workspace, example, benchmark, or fuzz manifest retains a git patch or deny.toml allow-git entry for redb.
  - NativeFileCustody drops either the whole-file flock or upstream redb FileBackend full-range OFD lock, or releases flock before the range lock.
  - SourceOwnedNativeRead or OriginalNativeBase opens a ReadOnlyDatabase or ReadTransaction before reserving its bounded memory envelope on ProjectionSourceWorkingBudgetV1, or leaks raw redb errors past native_read_error.
  - Durable format identity, redb file format version 3 compatibility, or dirty-open RepairAborted behavior regresses under redb 5.0.1.
---
# ADR-0451: Retire the redb Fork and Adopt Upstream redb 5.0.1

## Context

`ADR-0419` moved RiffDB from a redb 4.4 fork to a redb 5.0.0 fork (`koshea/redb`, rev `d4a20fb6`) carrying ~40,000+ lines of fork-only code across ~110 files, including a `build.rs` compiler-version layout pin and shadow `Planned*` read types. `ADR-0419` Option 4 already identified dropping the fork as the long-term goal.

An audit of the workspace shows that only four source files in `crates/riffdb-storage-redb` touch fork-only APIs:

1. `native_file_custody.rs` calls `redb::backends::FullRangeFileCustody::acquire`, which only wraps upstream `FileBackend::new` + `StorageBackend::try_lock_range(Unbounded, Unbounded)` + `close()` on `Drop` — already performed by `LegacyFileCustody` in the same file.
2. `store/source_native_read.rs` and `store/source_native_read/first_entry.rs` wrap `PlannedReadOnlyDatabase` / `PlannedReadTransaction` / `Planned*Table` solely to pre-admit bounded working memory from `ProjectionSourceWorkingBudgetV1`, enforce alias-count leak safety, retain base/file custody across children, and map native errors to closed `StorageError`.
3. `store/source_native_numerical_pool.rs` wraps `redb::NativeNumericalPool`, a small reference-counted limit carrier with no storage-engine coupling.

Meanwhile, upstream `redb 5.0.1` is published on crates.io (fixing `compact()` free-space retention with multi-page values, fixing a large-value `get_mut()`/`entry().and_modify()` panic, and improving `Durability::None` commit performance), with further upstream `5.x` performance improvements underway. Carrying a 40k-line fork blocks direct upstream adoption and is unsuitable for upstreaming as-is.

## Decision

1. **Upstream crates.io `redb = "=5.0.1"`.** Remove `[patch.crates-io].redb` from `Cargo.toml`, `examples/budget-comparison/Cargo.toml`, `examples/app-baseline/Cargo.toml`, `benchmarks/command-growth/Cargo.toml`, and `fuzz/Cargo.toml`; remove `https://github.com/koshea/redb` from `deny.toml` and `fuzz/deny.toml`; and pin `redb = { version = "=5.0.1", default-features = false, features = ["std"] }` across all crates depending directly on `redb`.
2. **First-party full-range file custody (`NativeFileCustody`).** Collapse `NativeFileCustody` onto `LegacyFileCustody` using upstream `redb::backends::FileBackend::try_lock_range(Unbounded, Unbounded)` and `flock`, preserving `ADR-0419` decision 5 lock exclusion and drop order without fork APIs.
3. **First-party bounded read-only reopen and read-context envelopes (`SourceOwnedNativeRead`, `SourceNativeReadTransaction`, `OriginalNativeBase`).** Replace the fork's `Planned*` shadow types and compiler-pinned internal layout quotes with first-party wrappers in `crates/riffdb-storage-redb` over upstream `redb::ReadOnlyDatabase` (`Builder::set_cache_size`), `redb::ReadTransaction`, `redb::ReadOnlyTable`, `redb::Range`, and `redb::AccessGuard`:
   - `SourceReadOnlyHandoff` carries the locked `LegacyFileCustody` descriptor and a conservative bounded memory envelope (`cache_bytes` + bounded B-tree/cursor/control overhead), pre-admitted on `ProjectionSourceWorkingBudgetV1` before `ReadOnlyDatabase::builder().set_cache_size(cache_bytes).open_with_backend(...)`.
   - `OriginalNativeBase` and `OriginalCapturedRead::open_native_checkpoint_read` pre-admit a conservative read-context envelope before opening or borrowing an upstream `redb::ReadTransaction`.
   - `NumericOwner` alias-count enforcement, `ActualBaseReadCustody`, and closed source-free `StorageError` mapping remain intact.
4. **First-party `NativeNumericalPool`.** Implement the refcounted numerical pool carrier directly in `crates/riffdb-storage-redb/src/store/source_native_numerical_pool.rs`, preserving exact `STO-032` admission, absorption, and leak-retention semantics with zero `redb` fork surface.
5. **Format and compatibility unchanged.** redb file format version 3 and RiffDB's durable format identity do not change. RiffDB never calls `Builder::set_check_integrity_on_open()`, so dirty read-only opens continue returning `DatabaseError::RepairAborted`.

## Standing design tests

- **Interface safety:** No public surface weakens lock exclusion, read-only dirty-open refusal (`RepairAborted`), working-memory pre-admission, or closed error redaction. `NativeFileCustody` still excludes both `flock` and `redb 5` OFD byte-range opens.
- **Scale:** Every read-only reopen sets an explicit bounded `set_cache_size` cap pre-admitted on `ProjectionSourceWorkingBudgetV1`; removing the fork removes 40k+ lines of fork code and the `rustc` layout pin, enabling direct adoption of upstream `redb 5.x` improvements.

## Options considered

1. **Upstream the existing `koshea/redb` fork:** ~40k lines of RiffDB-specific layout-pinned shadow types would be rejected upstream and permanently diverge. Rejected.
2. **Keep rebasing `koshea/redb` onto 5.0.1 and future 5.x releases:** Ongoing rebase friction and `rustc` version pin maintenance for four thin call sites. Rejected.
3. **Abstract the bounded envelopes in `riffdb-storage-redb` and adopt unmodified upstream `redb = "=5.0.1"` (chosen):** Preserves all safety and admission invariants while eliminating the fork completely.

## Consequences

- `koshea/redb` is no longer patched or allowed in `deny.toml`; `redb` resolves directly from crates.io.
- `ADR-0419` decision 4's fork-only API list is retired; `ADR-0419` decisions 2, 3, 5, and 6 remain in force.
- `SourceOwnedNativeRead` and `OriginalNativeBase` charge a conservative bounded envelope rather than compiler-pinned exact `size_of` introspection of private `redb` internals.

## Checks

- `cargo deny check`, `./scripts/check-adr-form`, `./scripts/check-adr-obligations`, `./scripts/check-workspace-policy`, `./scripts/check-shipped-binary-features`.
- `cargo test --locked -p riffdb-storage-redb --features benchmark-support --test redb4_engine_store` (`OBL-0451-1`), `cargo test --locked -p riffdb-storage-redb --lib source_native`, `cargo test --locked -p riffdb-server --test offline_maintenance_recovery --test operating_envelope --test kitchen_sink_evolution` (`OBL-0451-2`).
