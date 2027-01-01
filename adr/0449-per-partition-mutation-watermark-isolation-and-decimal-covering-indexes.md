---
adr: "0449"
title: Per-Partition Mutation Watermark Isolation and Decimal Covering Indexes
status: accepted
tier: guarantee
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "Approved", exact text as proposed in session'
requires: [ADR-0307, ADR-0339, ADR-0412]
amends: [ADR-0307]
supersedes: []
requirements: []
packages: [WP-1070, WP-1071]
obligations:
  - id: OBL-0449-1
    package: WP-1070
    proof: money_and_decimal_cover_fields_produce_zero_point_read_covered_plan
    says: 'Query compilation admits ValueTypeTag::Decimal and ValueTypeTag::Money in compact covered result layouts (ADR-0307 Decision 4) so operational aggregates over covered Decimal/Money fields execute as zero-point-read Index-Only Scans without changing compact wire codegen eligibility.'
  - id: OBL-0449-2
    package: WP-1071
    proof: cross_tenant_durable_writes_preserve_fts_regex_vector_and_covered_reads_while_same_tenant_invalidates
    says: 'Bounded fail-closed per-entity/partition mutation watermark tracking (EntityMutationTracker and SnapshotFenceReader::partition_unchanged_in_range) isolates cross-tenant FTS, trigram regex, HNSW vector join, covered-scan cache, and vector evidence admission from unrelated durable writes and background checkpoint drains, while failing closed on same-partition, dependency-entity, unattributed, or capacity-overflowed writes.'
review_triggers:
  - SnapshotFenceReader::partition_unchanged_in_range returns true across any unattributed commit, non-contiguous sequence gap, tracker overflow, or mutation to the queried (entity_id, partition_hash) or any policy relationship dependency entity.
  - A direct redb commit that writes ENTITIES or COMMITS (outside already-published journal checkpoint drain) fails to invalidate EntityMutationTracker fail-closed.
  - Covered-scan or vector evidence caches serve stale rows after a same-partition mutation, or execute_vector_join widens unified snapshot epoch semantics without proving every join step and policy dependency unchanged.
  - Compact wire codegen emits Decimal/Money without explicit wire-type support.
---
# ADR-0449: Per-Partition Mutation Watermark Isolation and Decimal Covering Indexes

## Context

Fair real-scale benchmarking against PostgreSQL 19.0 + `pgvector 1.0.0` surfaced two architectural gaps in multi-tenant read isolation and cold covered-index execution:

1. **Global commit-head invalidation under cross-tenant durable writes:** Covered-scan row caches, vector evidence observation caches, unprotected vector admission, FTS/trigram exact-text caches (`exact_text_adapter.rs`), and HNSW vector-join unified snapshot checks (`StorageQueryExecutor::execute_vector_join`, `ADR-0339`) previously keyed freshness on the database-global `application_head`. Under continuous durable writes to an unrelated tenant or entity, every tenant's caches were invalidated on every commit and FTS, trigram regex, and HNSW vector-join readers livelocked with `FreshnessUnsatisfied` / `StaleCursor` errors.
2. **Missing `Decimal`/`Money` covered-scan execution (`ADR-0307` Decision 4):** `compact_result_type_supported` in `crates/riffdb-query-compiler/src/lib.rs` omitted `ValueTypeTag::Decimal` and `ValueTypeTag::Money`, forcing covered aggregate queries over `money<USD>` (such as `BillingKpiWindow`) to fall back to per-row entity point reads on every uncached scan instead of zero-point-read Index-Only Scans.

## Decision

1. **`Decimal` and `Money` covered-scan layouts (`WP-1070`, amends `ADR-0307` Decision 4):**
   - Admit `ValueTypeTag::Decimal | ValueTypeTag::Money` in `compact_result_type_supported` (`crates/riffdb-query-compiler/src/lib.rs`) so covered indexes carrying `Decimal` or `Money` fields attach `CoveredResultLayoutV1` and execute with zero entity point reads.
   - Keep `compact_wire_type_supported` unchanged in `crates/riffdb-query-module` so generated wire codecs remain unaffected.
2. **Bounded, fail-closed `EntityMutationTracker` and `SnapshotFenceReader::partition_unchanged_in_range` (`WP-1071`):**
   - Add `EntityMutationTracker` in `crates/riffdb-storage-redb/src/entity_mutation_tracker.rs` with hard memory caps (`MAX_TRACKED_ENTITY_TYPES = 1_024`, `MAX_TRACKED_PARTITIONS = 8_192`), recording contiguous published application batches by `(EntityTypeId, Option<PartitionKeyHash>)`.
   - Any non-contiguous sequence jump, missing attribution, map overflow, or direct redb commit touching `ENTITIES` or `COMMITS` resets fail-closed (`tracking_since` / `invalidate_fail_closed`). Background checkpoint drains and control-plane writes that only materialize already-published journal frames mark those frames via `SourceContinuationFootprint::with_already_published_entities()` while still combining with any newly captured transaction mutations, so non-entity control-plane writes preserve the tracker and entity-mutating direct writes still fail closed.
   - Expose default fail-closed `SnapshotFenceReader::partition_unchanged_in_range(prior_head, head, entity_id, partition_hash, dependency_entities) -> bool` (defaulting to `false`) in `crates/riffdb-storage-api/src/owned_snapshot.rs`, implemented on `RedbOwnedSnapshot`.
3. **Per-partition cache and freshness isolation (`WP-1071`):**
   - Scope `LOCAL_COVERED_SCAN_ROWS_CACHE` and `SHARED_COVERED_SCAN_ROWS_CACHE` to `(head == self.head) || (epoch > 0 && index_epoch == cached.epoch)`.
   - Scope `vector_evidence_cache` and `PreparedUnprotectedAdmission` to live partition observation stamps `(revision, total_entities, source_stale_entities)`, stamping the live `frontier` on return without caching stale heads.
   - Use `partition_unchanged_in_range` in `exact_text_adapter.rs` (`TokenizedText` and `LongPattern`, tracking `observed_unchanged_head` and keeping `Ready` slots intact on `RebuildFailure::Transient`) and in `StorageQueryExecutor::execute_vector_join` (verifying every join step with its own `internal_partition_key_schema()` and all policy relationship dependencies before advancing the view across `(epoch, head]` while preserving `ADR-0339` unified snapshot semantics and `ADR-0412`).

## Options considered

1. **Per-query changelog scan to prove partition inactivity:** Rejected because scanning redb `COMMITS` on every FTS, regex, or vector-join read adds O(lag) storage reads on the hot path and still contends with checkpoints.
2. **Relaxing freshness or unified-epoch checks to ignore global head movement:** Rejected because it would silently violate `ADR-0339` and serve stale or torn results after same-tenant writes.
3. **Bounded fail-closed in-memory watermark (`EntityMutationTracker`) backed by `SnapshotFenceReader` (chosen):** O(1) lock-free/read-locked proof when history is contiguous and within bounds, with automatic fail-closed fallback to existing rebuild/refresh paths on any gap, restart, overflow, or direct entity write.

## Consequences

- Cross-tenant durable writes no longer livelock FTS, trigram regex, or HNSW vector-join queries or bust unrelated tenants' covered-scan and vector evidence caches; same-tenant writes and dependency-entity writes remain immediately visible and fail-closed.
- Cold/uncached `Money`/`Decimal` covered aggregates execute as zero-point-read Index-Only Scans.
- Tracker state is in-memory only and starts fail-closed after restart until contiguous post-open commits establish `tracking_since`.

## Standing design tests

- **Interface safety:** No public option weakens freshness, unified snapshot epochs (`ADR-0339`), row-policy noninterference (`ADR-0428`), or fail-closed fallback. `SnapshotFenceReader::partition_unchanged_in_range` defaults to `false`, and any uncertainty (gap, overflow, missing attribution, direct entity write) returns `false`.
- **Scale:** `EntityMutationTracker` memory is strictly bounded by `MAX_TRACKED_ENTITY_TYPES` (1,024) and `MAX_TRACKED_PARTITIONS` (8,192); lookup and update are O(1) per queried step and dependency entity.

## Checks

- Public-boundary proofs: `OBL-0449-1` (`money_and_decimal_cover_fields_produce_zero_point_read_covered_plan` in `crates/riffdb-query-compiler/tests/operational_families.rs`) and `OBL-0449-2` (`cross_tenant_durable_writes_preserve_fts_regex_vector_and_covered_reads_while_same_tenant_invalidates` in `tests/grpc/p1_riffdbd_restart/cross_tenant_watermark_isolation.rs`).
- Unit & architecture proofs: `tracks_cross_entity_and_cross_partition_isolation_fail_closed`, `per_partition_caches_survive_unrelated_head_advance_and_invalidate_on_partition_change`, `prepared_unprotected_admission_survives_unrelated_frontier_advance_and_checks_live_lag`, `source_usage_architecture_tests`, `./scripts/check-row-noninterference`, `./scripts/check-adr-obligations`, `./scripts/check-adr-form`, and `./scripts/check-generated`.
