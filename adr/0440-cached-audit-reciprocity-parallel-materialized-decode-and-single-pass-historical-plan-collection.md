---
adr: "0440"
title: Cached Audit Reciprocity, Parallel Materialized Decode, and Single-Pass Historical Plan Collection
status: accepted
tier: guarantee
date: 2026-12-26
accepted: "2026-12-26"
acceptance: 'maintainer, in session, 2026-12-26: "approved"'
requires: [ADR-0085, ADR-0182, ADR-0287, ADR-0379, ADR-0385, ADR-0439]
amends: [ADR-0439]
supersedes: []
requirements: [REC-005, REC-006, STO-031, REP-005]
packages: [WP-975]
obligations:
  - id: OBL-0440-1
    package: WP-975
    proof: cached_audit_parallel_decode_and_single_pass_plan_collection_preserve_fail_closed_scrub
    says: 'Complete structural validation and offline integrity scrub over a pruned store with materialized IDEMPOTENCY, PROVENANCE, AUDIT, and AUDIT_BY_REQUEST rows cache audit/index tables in StructuralReadCache, decode materialized phase 8/11 rows on bounded 4-worker parallel pages (<= 256 rows), pre-collect IDEMPOTENCY and PROVENANCE plan references during the structural pass without re-scanning those tables in collect_plan_locators, pass on valid pruned stores, and fail closed with CorruptData when a pruned service-audit reciprocal link or plan key/value is corrupt.'
review_triggers:
  - StructuralReadCache or precollected plan sets outlive or are reused across a dropped, replaced, or incomplete validation_read snapshot.
  - Precollected IDEMPOTENCY or PROVENANCE plan sets alter historical_order_key ordering, omit a distinct ExecutablePlanRef, or mask a corrupt key/value refusal relative to the fallback full-table scan.
  - Same-snapshot intermediate continuity omits durable_commit_epoch checking, private restore binding validation, or full structural-count verification at session open, snapshot reopen, and ExactEnd.
  - Any public API, CLI flag, or configuration option lets a caller weaken or bypass structural, audit-reciprocity, or historical-plan validation.
---
# ADR-0440: Cached Audit Reciprocity, Parallel Materialized Decode, and Single-Pass Historical Plan Collection

## Context

Under `ADR-0379`, `ADR-0085` Amendment 2, and `ADR-0439`, live follower
promotion and follower startup validation execute a complete structural and
historical scan (`complete_validation`) over every authoritative table. On a
long-running endurance store (`WP-975` / `ADR-0385`), online history retention
prunes `COMMITS` while retaining materialized `IDEMPOTENCY`, `PROVENANCE`,
`AUDIT` (two rows per command), and `AUDIT_BY_REQUEST` (two rows per command).

In the 24-hour endurance trial (`v18` at ~137k pruned commits), four remaining
`O(N)` costs pushed a planned switchover (`P1`) to `34.07 s` against `ADR-0385`
Decision 15's `30 s` switchover ceiling (`structural_drain = 8.28 s`,
`catalog_history = 1.77 s`, scaling 10x by hour 24 / ~1.3M commits):
1. Phases 21 (`AUDIT`) and 22 (`AUDIT_BY_REQUEST`) bypassed `StructuralReadCache`,
   reopening `AUDIT`, `AUDIT_BY_REQUEST`, `COMMITS`, `EVENTS`, `META`, and
   `PROVENANCE` per row and re-decoding the current `AUDIT` row inside its own
   lifecycle check.
2. `ensure_structural_continuity` reopened all 41 redb tables to verify static
   table lengths on every 64-row page of the same immutable MVCC `ReadTransaction`.
3. `offline_parallel.rs` decoded phase 8 (`IDEMPOTENCY`) and phase 11
   (`PROVENANCE`) protobuf payloads single-threaded on the owner thread and
   spawned 4 OS threads per 64 rows.
4. `collect_plan_locators` in `catalog_history` re-scanned and re-decoded all
   rows of `IDEMPOTENCY` and `PROVENANCE` a second time, encoding
   `historical_order_key` per row even when only a handful of distinct plans exist.

## Decision

1. **Extend `StructuralReadCache` to phases 21 (`AUDIT`) and 22 (`AUDIT_BY_REQUEST`).**
   Open `AUDIT` and `AUDIT_BY_REQUEST` once per pinned `ReadTransaction` inside
   `StructuralReadCache`. Route `Service` audit reciprocity, request-index
   checks, and `AUDIT_BY_REQUEST` reverse-index validation through those cached
   handles, reusing the already-decoded `target` row when its own sequence
   appears in `service_lifecycle_is_reciprocal`, and using `commits_first_seq` +
   cached `retention_watermark` + cached `provenance` for pruned command links.
   Rare control-plane and unpruned segmented links delegate to existing paths.
2. **Same-snapshot continuity verification.** Verify all 41 table lengths and
   retained metadata at session open, whenever `open_snapshot_read()` opens a
   fresh `ReadTransaction`, and again at structural `ExactEnd`. On intermediate
   pages over the same immutable MVCC `ReadTransaction`, check
   `scan_epoch_matches` (except `BackgroundScrub`) and `validate_scan_binding`.
3. **Parallel materialized decode and 256-row parallel pages (amending `ADR-0439`).**
   Move protobuf decoding of materialized phase 8 (`IDEMPOTENCY`) and phase 11
   (`PROVENANCE`) rows onto the 4 bounded scoped workers; return
   `CommandLocator` rows to the owner thread in exact physical row order so
   `CommandHistory` lookups and `terminal_execution_failure_rows` accounting
   remain owner-thread ordered. Raise the parallel page cap from 64 to
   `MAX_INTEGRITY_FINDINGS` (256), while preserving `MAX_PAGE_INPUT` (64 MiB),
   4 scoped workers joined before return, and physical row order.
4. **Single-pass historical plan collection for `IDEMPOTENCY` and `PROVENANCE`.**
   Extend `ADR-0287`'s `PrecollectedCommitPlans` / `CommitPlanCollector` pattern
   to pre-collect distinct `ExecutablePlanRef` values (deduplicated by
   `BTreeSet<ExecutablePlanRef>` before encoding `historical_order_key`) and
   exact first-seen corruption refusals during full structural walks
   (`!bounded_dirty_startup && checkpoint.is_none()`) of phases 8 and 11.
   `collect_plan_locators` consumes precollected `IDEMPOTENCY` / `PROVENANCE`
   plan sets only after `structural_finished` on the same pinned `ReadTransaction`
   (cleared whenever `validation_read` is replaced or abandoned on ceiling),
   falling back to the existing table scans otherwise.
5. **No format, protocol, or public surface change.** Durable encodings, schemas,
   findings, and fail-closed guarantees remain unchanged.

## Options considered

1. **Relax `ADR-0379` promotion validation or `ADR-0385` switchover ceilings:**
   weakens durability/availability guarantees; rejected.
2. **Keep duplicate `IDEMPOTENCY`/`PROVENANCE` table scans in `catalog_history`:**
   scales to ~18 s per scan at 1.3M commits, threatening the 30 s switchover
   ceiling on C4D; rejected.
3. **Cache audit tables, parallelize materialized decode over 256-row pages, and
   pre-collect plans in one pass:** selected. Preserves every fail-closed check
   with zero format or surface changes.

## Consequences

- Full `complete_validation` during promotion, follower startup, and offline
  scrub eliminates millions of redundant table opens, 4x fewer thread spawns,
  4-core materialized decoding, and zero duplicate `IDEMPOTENCY`/`PROVENANCE`
  scans in `catalog_history`.
- Precollected plan collectors remain bounded by `MAX_STARTUP_EVIDENCE_INDEX_BYTES`
  and abandon cleanly to the fallback scan if exceeded.
- Self-oracle tests prove byte-identical `HistoricalEvidencePlan` output and
  first-error parity between precollected and fallback scans.

## Standing design tests

- **Interface safety:** no public API, CLI flag, configuration key, or contract
  construct is added; callers cannot disable or weaken validation.
- **Scale:** `StructuralReadCache` holds seven fixed `ReadOnlyTable` handles and
  three scalars (`O(1)`); parallel pages stay bounded to 4 scoped workers, 256
  rows, and 64 MiB input; plan collectors are bounded by
  `MAX_STARTUP_EVIDENCE_INDEX_BYTES`.

## Checks

- Public-boundary test
  `cached_audit_parallel_decode_and_single_pass_plan_collection_preserve_fail_closed_scrub`
  (`OBL-0440-1`) in `crates/riffdb-storage-redb/tests/cached_parallel_reciprocal_validation.rs`.
- Self-oracle unit tests for precollected `IDEMPOTENCY` and `PROVENANCE` plans
  in `crates/riffdb-storage-redb/src/startup/tests.rs`.
- `cargo test -p riffdb-storage-redb --lib startup::offline_parallel::`
- `cargo test -p riffdb-storage-redb --test cached_parallel_reciprocal_validation --test promotion_retirement`
- `./scripts/check-adr-obligations`, `./scripts/check-acceptance-commits`.
