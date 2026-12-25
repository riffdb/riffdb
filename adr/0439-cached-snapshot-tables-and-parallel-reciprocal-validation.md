---
adr: "0439"
title: Cached Snapshot Tables and Parallel Reciprocal Validation for Complete Structural Scans
status: accepted
tier: guarantee
date: 2026-12-25
accepted: "2026-12-25"
acceptance: 'maintainer, in session, 2026-12-25: "i accept"'
requires: [ADR-0085, ADR-0182, ADR-0379, ADR-0385]
amends: []
supersedes: []
requirements: [REC-005, REC-006, STO-031, REP-005]
packages: [WP-975]
obligations:
  - id: OBL-0439-1
    package: WP-975
    proof: cached_parallel_reciprocal_validation_preserves_fail_closed_scrub
    says: 'Complete structural validation over a pruned store with materialized IDEMPOTENCY and PROVENANCE rows uses pre-opened snapshot tables and bounded 4-worker parallel inspection on phases 8 and 11, passes offline integrity scrub on valid pruned stores, and fails closed with CorruptData when a materialized reciprocal PROVENANCE or IDEMPOTENCY row below the retention watermark is missing.'
review_triggers:
  - StructuralReadCache outlives or is reused across a dropped or replaced validation_read snapshot.
  - Phase 8 or 11 parallel inspection skips CommandLocator verification, omits ExecutionFailed census accounting, or relaxes any reciprocal cross-link or watermark-coverage refusal.
  - Any public API, CLI flag, or configuration option lets a caller bypass structural or reciprocal validation.
---
# ADR-0439: Cached Snapshot Tables and Parallel Reciprocal Validation for Complete Structural Scans

## Context

Under `ADR-0379` and `ADR-0085` Amendment 2, live follower promotion and
complete startup validation walk every authoritative table in the store,
including retained materialized `IDEMPOTENCY` (`StoredOutcomeV1`) and
`PROVENANCE` (`StoredProvenanceRecordV1`) rows below the online retention
watermark. On a long-running 24-hour endurance store (`WP-975` / `ADR-0385`),
those tables hold ~1,000,000 materialized rows each even when online history
retention actively prunes `COMMITS`.

Previously, `inspect_terminal_row` (phase 8) and `inspect_provenance_row`
(phase 11) executed single-threaded and, for every row, reopened `COMMITS`,
`EVENTS`, `META`, `IDEMPOTENCY_PENDING`, `IDEMPOTENCY`, and `PROVENANCE` on
the same immutable `ReadTransaction`, re-decoding `META_RETENTION_WATERMARK`
per row (~8 million table opens and ~2 million watermark decodes per walk).
This pushed promotion validation and failover recovery toward or past
`ADR-0385` Decision 15's 30 s switchover and 60 s automatic failover ceilings.

## Decision

1. **Per-snapshot read cache (`StructuralReadCache`).** Within one pinned
   immutable `ReadTransaction` of `EvidenceScanCoreV1`, lazily open
   `ReadOnlyTable` handles for `COMMITS`, `EVENTS`, `IDEMPOTENCY`,
   `IDEMPOTENCY_PENDING`, and `PROVENANCE` once, decode
   `retention_watermark` once, record `commits_first_seq` from
   `COMMITS.first()` (falling back to `Some(0)` if the first key is
   malformed), and record `idempotency_pending_empty` from
   `full_structural_counts[9] == 0`. Clear `structural_read_cache` whenever
   `validation_read` is cleared, taken, or replaced, and at structural
   `ExactEnd`.
2. **Exact mathematical equivalence.** Because `COMMITS` keys are big-endian
   `u64` commit sequences and each multi-command segment is keyed by its
   smallest commit sequence, `commits_first_seq.is_none_or(|first| seq < first)`
   is identical to `commits.range(..=seq).next_back() == None`. Every
   decoding, digest-readability, schema-binding, pending-collision,
   watermark-coverage, and reciprocal cross-link check remains byte-for-byte
   and semantically identical and fail-closed.
3. **Bounded parallel reciprocal inspection.** Extend `offline_parallel.rs`
   (the existing 4-worker scoped pool over bounded `<= 64`-row pages that
   joins all workers before returning and preserves exact physical row order)
   to inspect materialized `StoredOutcomeV1`/`ExecutionFailed` rows (phase 8)
   and materialized `StoredProvenanceRecordV1` rows (phase 11) against the
   immutable `&StructuralReadCache` on `OfflineIntegrityScrub` and `Startup`
   walks when `checkpoint.is_none()` and `!bounded_dirty_startup`.
   `CommandLocator` rows (which consult the owner-thread `CommandHistory`)
   and `terminal_execution_failure_rows` census accounting remain on the
   owner thread in exact physical row order.
4. **No format or surface change.** No durable encoding, table schema,
   catalog digest, receipt attribution, public API, or validation guarantee
   changes.

## Options considered

1. **Skip reciprocal validation below the retention watermark:** weakens
   complete offline integrity scrub guarantees; rejected.
2. **Weaken `ADR-0379` promotion validation or `ADR-0385` failover ceilings:**
   unnecessary when the underlying single-threaded per-row table-reopen loop
   is straightforwardly fixable; rejected.
3. **Cache immutable snapshot tables/facts and parallelize materialized phase
   8 & 11 checks:** selected. Preserves every fail-closed invariant with zero
   format or API changes while eliminating millions of redundant table opens
   and metadata decodes per promotion.

## Consequences

- Complete structural validation and `RedbOfflineIntegrityScrub` stay
  semantically identical while running substantially faster on large pruned
  stores during live switchover (`P1`) and automatic failover (`R1`/`M4`/`N1`/`K2`).
- `StructuralReadCache` is strictly bound to one `ReadTransaction` lifetime
  and cleared at every snapshot boundary (`finish`, `finish_offline_integrity_scrub`,
  `finish_background_scrub`, `finish_for_prefix_refresh`, snapshot reopen,
  and structural `ExactEnd`).

## Standing design tests

- **Interface safety:** no public API, CLI flag, configuration key, or
  contract construct is added; callers cannot disable or weaken validation.
- **Scale:** `StructuralReadCache` holds five fixed `ReadOnlyTable` handles
  and three scalar fields (`O(1)` memory); parallel inspection remains
  bounded to 4 scoped workers and at most 64 rows per page.

## Checks

- Public-boundary test
  `cached_parallel_reciprocal_validation_preserves_fail_closed_scrub`
  (`OBL-0439-1`) in `crates/riffdb-storage-redb/tests/cached_parallel_reciprocal_validation.rs`.
- `cargo test --release -p riffdb-storage-redb --lib startup::offline_parallel::`
- `cargo test --release -p riffdb-storage-redb --lib startup::tests::`
- `cargo test --release -p riffdb-storage-redb --test promotion_retirement`
- `./scripts/check-adr-obligations`, `./scripts/check-acceptance-commits`.
