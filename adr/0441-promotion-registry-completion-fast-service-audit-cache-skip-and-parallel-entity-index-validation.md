---
adr: "0441"
title: Promotion Registry Completion, Fast Service Audit Cache Skip, and Parallel Entity Index Validation
status: accepted
tier: guarantee
date: 2026-12-26
accepted: "2026-12-26"
acceptance: 'maintainer, in session, 2026-12-26: "approved"'
requires: [ADR-0085, ADR-0182, ADR-0275, ADR-0379, ADR-0385, ADR-0438, ADR-0439, ADR-0440]
amends: [ADR-0379, ADR-0440]
supersedes: []
requirements: [REC-005, REC-006, STO-031, REP-005]
packages: [WP-975]
obligations:
  - id: OBL-0441-1
    package: WP-975
    proof: fork_promotion_stamps_registry_completion_once_and_preserves_fail_closed_service_audit_and_entity_index_scrub
    says: 'A catalog V3 fork promotion runs complete source validation once before retirement, persists CompleteRegistryValidation for the promoted incarnation immediately after PromotionRetirement so subsequent promoted startup takes bounded dirty startup without a second full walk, skips V3 compact ServiceAudit rows in build_publication_audit_cache while phase 21 still fails closed with CorruptData on a corrupted V3 compact ServiceAudit payload, and parallelizes phase 5 (ENTITIES) and phase 6 (SECONDARY_INDEXES) while failing closed with CorruptData on corrupted entity or secondary-index rows.'
review_triggers:
  - Any path writes META_RECORD_REGISTRY before ADR-0379 PromotionRetirement commits on InitialCutover, or mixes META_RECORD_REGISTRY into the closed PromotionRetirement transaction.
  - A decoded external promotion receipt phase or non-current registry digest mints PromotionRegistryCompletionProof without a clean in-process complete OfflineIntegrityScrub walk.
  - Skipping V3 compact ServiceAudit rows in build_publication_audit_cache skips any non-ServiceAudit record type or weakens phase 21 full row validation.
  - Parallel phase 5/6 inspection or per-phase scoped workers allow worker threads to outlive the immutable ReadTransaction pin, mutate shared state, or alter physical row-order findings or entity-orphan queueing.
---
# ADR-0441: Promotion Registry Completion, Fast Service Audit Cache Skip, and Parallel Entity Index Validation

## Context

Under `ADR-0379` Decision 4, every catalog V3 promotion runs a complete
`OfflineIntegrityScrub` (`validate_committed_promotion`) before retiring the
promotion and opening the promoted primary. During the 24-hour endurance trial
(`WP-975` / `ADR-0385`) at ~438k commits, three remaining `O(N)` validation
bottlenecks caused `Fork` failovers to take `83–88 s` (exceeding `ADR-0385`
Decision 15's `60 s` failover ceiling) and projected single-walk `Continue`
switchovers (`P1`) past the `30 s` switchover ceiling before hour 24 (~1.3M
commits):

1. `build_publication_audit_cache_impl` scanned all of `AUDIT` before
   `structural_drain` and full-protobuf-decoded every materialized `Service`
   audit row single-threaded only to discard it (`| Service(_) => {}`), adding
   `~11 s` at 438k commits (`~33 s` at 1.3M commits) to every complete walk.
2. On every `Fork` failover, `reconcile_committed_promotion` ran one complete
   `OfflineIntegrityScrub` (`validate_committed_promotion`), retired the
   promotion (`ADR-0379`), and opened the retired primary; because
   `META_RECORD_REGISTRY` was never stamped for the newly minted
   `history_incarnation`, `complete_promoted_redb_startup` immediately ran a
   **second** complete `complete_validation` walk over the exact same file.
3. Phases 5 (`ENTITIES`) and 6 (`SECONDARY_INDEXES`) decoded all rows
   single-threaded, and `offline_parallel::inspect_rows` spawned and joined 4
   OS threads per 256-row page (~15k–45k thread-group spawns per full walk).

## Decision

1. **Fast-skip V3 compact `ServiceAudit` rows in `build_publication_audit_cache_impl`.**
   Before decoding an `AUDIT` row in `build_publication_audit_cache_impl`, skip
   any payload matching `ValidationSource::is_service_audit_v3_compact_header`
   (the exact 8-byte header prefix already used in `changelog_v3_roots.rs`),
   because `PublicationAuditCache` retains only `Catalog`, `QueryModule`, and
   `ReactiveModule` rows and never consumes `Service` rows. Phase 21 (`AUDIT`)
   continues to decode and validate every `Service` audit row in full and fails
   closed on any corruption or sequence discontinuity.
2. **Persist `CompleteRegistryValidation` after validated promotion retirement.**
   When `reconcile_committed_promotion` runs `validate_committed_promotion` on a
   catalog V3 promotion (`validates && retires`), `validate_committed_promotion`
   returns a crate-private `PromotionRegistryCompletionProof` minted solely
   after `CompleteLogicalValidation::verify()` proves exact-end structural,
   historical, catalog, and V3-history cleanliness with zero findings,
   `!saw_v1_index`, and `registry.digest() == current_record_registry_digest()`.
   `retire_validated_promotion` remains the exact closed `ADR-0379` commit on
   `Placement::InitialCutover` with no extra mutations. Immediately after
   `open_retired_promotion_source` opens the private dormant `RedbStore` under
   the same exclusive owner, `stamp_validated_promotion_registry` verifies the
   live `database_id`, `history_incarnation`, and `META_RECORD_REGISTRY` digest
   and, if not yet completed for that incarnation, commits
   `CompleteRegistryValidation` via `write_completed_registry_checkpoint`
   (retaining `ADR-0438`'s bounded `RecordRegistry`-only fallback). Subsequent
   `complete_promoted_redb_startup` on that promoted incarnation then qualifies
   for `ADR-0182` / `ADR-0275` bounded dirty startup without a second full walk.
3. **Parallelize phases 5 (`ENTITIES`) and 6 (`SECONDARY_INDEXES`) and reuse per-phase scoped workers.**
   Extend `offline_parallel.rs` to decode phase 5 (`ENTITIES` key/record decode
   and `binding_bundles` check, applying `entity_chains` consumption and
   orphan queueing on the owner thread in exact physical row order) and phase 6
   (`SECONDARY_INDEXES` stateless `inspect_index_row`) on the existing bounded
   4-worker pages (`<= MAX_INTEGRITY_FINDINGS = 256` rows, `<= 64 MiB` input).
   Inside `walk_complete_structural`, drain each parallel phase (`5`, `6`, `8`,
   `11`, `21`, `22`) with one `std::thread::scope` of 4 workers (bounded to at
   most one 256-row page in flight per batch), eliminating per-page OS thread
   churn while keeping `#![forbid(unsafe_code)]`, zero process-global threads,
   exact physical row ordering, and immediate cancellation/fail-closed behavior.

## Options considered

1. **Skip `validate_committed_promotion` on `Continue` switchovers:** rejected.
   Weakens `ADR-0379` Decision 4's requirement that every promotion prove
   complete source integrity before retirement.
2. **Fold `META_RECORD_REGISTRY` into `PromotionRetirement`:** rejected.
   Violates `ADR-0379` Decisions 2–4, which keep `PromotionRetirement` a closed
   three-row commit (`AUDIT`, `AUDIT_BY_REQUEST`, allocator). Committing
   registry completion as a separate post-retirement `ValidatedPrefixCheckpoint`
   transaction preserves `ADR-0379` unchanged and reuses `ADR-0438`.
3. **Global background thread pool:** rejected. Violates `AGENTS.md` (no
   process-global worker state or threads outliving the immutable MVCC pin).
   Per-phase `std::thread::scope` guarantees compile-time thread join before the
   read pin drops.

## Consequences

- `build_publication_audit_cache_impl` drops from `O(N)` protobuf decodes to
  `O(N)` 8-byte header prefix checks (`~11 s -> ~0.05 s` at 438k commits).
- `Fork` failovers run one complete validation instead of two, cutting failover
  recovery time below `ADR-0385`'s `60 s` ceiling through hour 24 (~1.3M
  commits).
- Parallel phase 5/6 decoding and per-phase scoped worker reuse reduce
  `structural_drain` and keep single-walk `P1` switchovers below `30 s` through
  hour 24.
- `reconcile_committed_promotion` on a `Fork` promotion writes one extra small
  `ValidatedPrefixCheckpoint` V3 changelog transaction immediately after
  `PromotionRetirement` (a no-op on `Continue` switchovers where the incarnation
  is already completed).
- Deferred: parallelizing `validate_catalog_history` (`ENTITIES` / `INDEXES`
  historical stream) is not needed while single-walk promotion stays under the
  30 s switchover ceiling at 1.3M commits.

## Standing design tests

- **Interface safety:** No public API, CLI flag, config field, or error class is
  added or loosened. `PromotionRegistryCompletionProof` is crate-private and
  mintable only from a verified in-process `CompleteLogicalValidation`. Every
  fail-closed check on `ServiceAudit`, `ENTITIES`, `SECONDARY_INDEXES`, and
  `PromotionRetirement` remains unconditional.
- **Scale:** Memory stays strictly bounded per batch (`<= 256` rows, `<= 64 MiB`
  input, `4` workers), thread count stays bounded (`4` scoped threads per phase,
  joined before phase exit), and `RecordRegistry` completion stays bounded to a
  single metadata mutation under `ADR-0438`.

## Checks

- Boundary regression `OBL-0441-1`:
  `fork_promotion_stamps_registry_completion_once_and_preserves_fail_closed_service_audit_and_entity_index_scrub`
  in `crates/riffdb-storage-redb/tests/cached_parallel_reciprocal_validation.rs`.
- Existing startup, promotion, and offline scrub batteries:
  `cargo test -p riffdb-storage-redb`, `cargo test -p riffdb-server startup_promotion`,
  and `./scripts/seam-sim-sweep --self-test && ./scripts/seam-sim-sweep --budget change`.
- Governance checks: `./scripts/check-adr-obligations`,
  `./scripts/check-acceptance-commits`, and `./scripts/acceptance --wp WP-975`.
