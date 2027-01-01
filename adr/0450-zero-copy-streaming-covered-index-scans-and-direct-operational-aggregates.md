---
adr: "0450"
title: Zero-Copy Streaming Covered Index Scans and Direct Operational Aggregates
status: accepted
tier: surface
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "approved", exact text as proposed in session'
requires: [ADR-0307, ADR-0419, ADR-0449]
amends: []
supersedes: []
requirements: []
packages: [WP-1072]
obligations:
  - id: OBL-0450-1
    package: WP-1072
    proof: streaming_covered_aggregates_preserve_exact_results_continuations_and_partition_invalidation
    says: 'Zero-copy borrowed covered-index scans, composite-overlay streaming merges, authoritative-only query snapshots, and direct streaming covered-index operational aggregates preserve exact query results, continuations, fail-closed integrity validation, and immediate same-partition write invalidation at the live gRPC boundary.'
review_triggers:
  - Zero-copy compact V2 index envelope inspection, canonical record visiting, or selective key visiting skips CRC-32C, canonical Protobuf framing, canonical record ordering/typing, or nested entity key validation.
  - SnapshotFenceReader::stream_snapshot_index_range_raw or its Composite overlay 2-way merge diverges from scan_snapshot_index_range on forward/reverse bounds, tombstones, byte limits, or legacy V1 fallback.
  - OwnedSnapshotReader::open_authoritative_query_snapshot is used by a derived/projection reader that requires a pinned derived sidecar transaction.
  - Covered-aggregate caching serves stale results across same-partition mutations, ignores having/filter/limit/group parameters, or returns a stale application_head.
---
# ADR-0450: Zero-Copy Streaming Covered Index Scans and Direct Operational Aggregates

## Context

After ADR-0449 enabled zero-point-read covering indexes for `Decimal`/`Money` and per-partition watermark isolation, isolated 8 vCPU AMD EPYC C4D benchmarking showed that cold uncached 240-row covered-index aggregates still took ~555–561 µs (versus 54–155 µs on PostgreSQL 19.0). Profiling showed the redb B-tree range scan itself took ~17 µs and hardware CRC-32C took ~5 µs; ~90% of cold latency came from per-row `Box<[u8]>` copies, full prost decoding and canonical re-encoding of `StoredIndexEntryV2`, `OnceLock` canonical value materialization, per-row `QueryRow`/`Arc<[CanonicalValue]>`/`CanonicalString` allocations discarded after aggregation, `10_i128.pow` loops in `Decimal::new`, and eagerly acquiring `derived_open.lock()` plus a second redb read transaction on the derived sidecar database for authoritative-only queries.

## Decision

1. **Zero-allocation fail-closed envelope, canonical record, key, and decimal primitives (`WP-1072`):**
   - Add an O(1) expected-schema check in `riffdb-proto::envelope` and a single-pass `#[doc(hidden)]` `inspect_compact_index_entry_v2` + `encode_canonical_index_schema_binding_v1` in `riffdb-proto::durable` (re-exported via `riffdb-storage-api::proto_codec`). It checks the `RDB2` header, CRC-32C, payload ceiling, and canonical Protobuf fields 1/3/4/5 with zero heap allocations, returns `Ok(None)` on legacy V1 framing or legacy field 2 for seamless fallback, and returns `Err(...)` fail-closed on any corruption.
   - Add `#[doc(hidden)]` `CanonicalBorrowedValueV1` (`into_owned`, `encoded_len`, `encode_into`) and single-pass `visit_canonical_record_fields_v1` in `riffdb-types`, plus a 39-entry `POW10_I128` lookup table in `DecimalSpec::coefficient_limit`.
   - Add `KeySchema::decode_index_bytes_selective_into`, `has_retained_ordered_bytes`, and zero-alloc `visit_index_bytes_selective` in `riffdb-contract-ir`, validating every index component and nested entity key identically to `decode_index`.
2. **Zero-copy borrowed index streaming and authoritative-only query snapshots (`WP-1072`):**
   - Add `#[doc(hidden)]` `BorrowedIndexScanControlV1`, `BorrowedIndexScanVisitorV1`, and default-`Ok(None)` `SnapshotFenceReader::stream_snapshot_index_range_raw` in `riffdb-storage-api`, plus `FrozenCompositeOverlay::{table_has_entries_in_range, table_borrowed_range, table_borrowed_range_reverse}`.
   - Implement `stream_snapshot_index_range_raw` on `RedbOwnedSnapshot` using direct borrowed `redb::ReadOnlyTable::range` iteration for `Current`/`Durable` and non-overlapping `Composite` ranges, and a zero-copy 2-way streaming merge over `redb` + persistent overlay (honoring tombstones and exact bounds) when the overlay overlaps `[start, end]`.
   - Add `#[doc(hidden)]` default-delegating `OwnedSnapshotReader::open_authoritative_query_snapshot`, implemented on `RedbOperationalPorts` and `RedbSharedPorts` to omit the derived sidecar read transaction for authoritative-only queries in `StorageQueryExecutor` while keeping `open_owned_snapshot` unchanged for derived/projection readers.
3. **Direct streaming covered-index scans and operational aggregates (`WP-1072`):**
   - Wire `stream_snapshot_index_range_raw` into `StorageQueryView::read_covered_rows` and `read_covered_scan_page` with exact page-state rollback on `Fallback`.
   - Add `crates/riffdb-query-executor/src/streaming_covered_aggregate.rs` for single-step unprotected covered-index operational aggregates (ungrouped and grouped, including quantiles, exact u256 `stddev`, `first`/`last`, `collect`/`collect_distinct`, temporal buckets, `having`, `order by`, and `continuation`), falling back cleanly to `execute_operational_page_in_snapshot` outside its guard.
   - Add bounded non-blocking (`try_read`/`try_write`) partition-epoch-fenced caching (`LOCAL_COVERED_AGGREGATE_CACHE` / `SHARED_COVERED_AGGREGATE_CACHE`) keyed by `(executor_id, plan, limit, maximum_groups, step_predicates, having, dynamic_measure_filters)` and stamping live `application_head` on every hit.

## Consequences

- On isolated 8 vCPU AMD EPYC C4D benchmarks (`--full`), cold uncached 240-row covered aggregates improve by **2.47×** on `SlaQuantilesWindow` (555 → 225 µs) and **2.98×** on `BillingKpiWindow` (561 → 188 µs) at 0% scan-cache hits, while warm steady-state (`SlaQuantilesWindow` 116 → 91 µs, `BillingKpiWindow` 82 → 69 µs), mixed concurrency (`c=8, 32`), and cross-tenant durable-write throughput all improve.
- No durable format, wire schema, Protobuf tag, SQL/RiffQL syntax, or generated binding changes; all new trait and codec helpers are additive and `#[doc(hidden)]`.

## Standing design tests

- **Interface safety:** Zero public surface weakening. Every scanned row undergoes full CRC-32C, canonical Protobuf framing, canonical record validation, key schema validation, bound/fuel enforcement, and partition-epoch freshness checking; legacy/migration rows fall back transparently, and any corruption fails closed with `StorageErrorKind::CorruptData` / `QueryExecutionError::StorageCorruption`. Protected entities remain excluded from the unprotected fast path.
- **Scale:** Streaming covered aggregates allocate O(groups + quantile samples) bounded by compiled `maximum_groups` and `AggregateExecutionFuel` rather than O(scanned rows) `QueryRow` graphs. Caches are hard-capped (128 TLS / 256 shared) and use `try_read`/`try_write` to prevent cross-thread lock contention under cold misses.

## Checks

- Unit differential and fail-closed corruption tests in `crates/riffdb-proto/src/durable.rs`, `crates/riffdb-types/src/codec_decode_capacity.rs`, and `crates/riffdb-storage-redb/src/streaming_covered_tests.rs` (bit-for-bit oracle parity across ungrouped, grouped, temporal-bucketed, over-limit continuation, and covered-scan paths).
- Live gRPC public-boundary proof `OBL-0450-1` (`streaming_covered_aggregates_preserve_exact_results_continuations_and_partition_invalidation` in `tests/grpc/p1_riffdbd_restart/streaming_covered_aggregates.rs`).
- `./scripts/acceptance --wp WP-1072`, `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets --all-features -- -D warnings`, and all repository governance checks.
