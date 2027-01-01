---
adr: "0452"
title: Primary-Key-Prefix Ordered Range Scans
status: accepted
tier: surface
date: 2027-01-01
accepted: "2027-01-01"
acceptance: 'maintainer, in session, 2027-01-01: "approved", exact text as proposed in session'
requires: [ADR-0051, ADR-0053, ADR-0174]
amends: []
supersedes: []
requirements: []
packages: [WP-1074]
obligations:
  - id: OBL-0452-1
    package: WP-1074
    proof: primary_key_prefix_range_scans_order_paginate_filter_and_fence_cursors_without_secondary_index
    says: 'Primary-key-prefix ordered many queries without a declared secondary index execute directly against ENTITIES in forward and reverse order with range predicates, residual filtering, row-policy noninterference, fail-closed post-mutation cursor rejection, and compile-time RDB-QP003 rejection when ordering or ranging on length-prefixed string or bytes primary-key components.'
review_triggers:
  - The planner selects PrimaryKeyRange when an ordered or range-compared primary-key component uses a length-prefixed string or bytes codec rather than a byte-order-preserving fixed-width scalar codec.
  - PrimaryKeyRange preempts a declared secondary index (changing existing query plan hashes or bypassing a declared covering index) or omits partition-field equality scoping.
  - PrimaryKeyRange cursor continuations accept stale cursors across entity mutations or restarts, or bypass row-policy checks, hidden-work ceilings, or MAX_QUERY_SCANNED_ROWS.
---
# ADR-0452: Primary-Key-Prefix Ordered Range Scans

## Context

RiffDB stores authoritative entity rows in `ENTITIES` keyed by `[0x45, 0x01][EntityTypeId][pk_0][pk_1]...`, where fixed-width scalar primary-key components (`bool`, `i64`, `u64`, `timestamp`, `date`, `uuid`, `enum`) use order-preserving big-endian encodings. Previously, `choose_access` in `crates/riffdb-query-compiler` only mapped `many` bindings to declared secondary indexes, forcing authors to declare redundant secondary indexes such as `index by_org_id (org_id, todo_id)` on `entity Todo { key (org_id, todo_id) }`—adding write amplification, storage footprint, and an extra point read per scanned row.

## Decision

1. **Additive Query IR (`QUERY_IR_VERSION_PRIMARY_KEY_RANGE_V1 = 19`, `WP-1074`):**
   - Add `QueryAccessKind::PrimaryKeyRange { key_fields: Vec<String>, direction: AccessDirection }` with canonical program tag `10`.
   - Select `QUERY_IR_VERSION_PRIMARY_KEY_RANGE_V1` under least-sufficient versioning only when a query plan contains a `PrimaryKeyRange` step, keeping all existing query plan hashes byte-identical.
   - Update `release/version-topology-v1.json` with identity `19` in the query IR domain.
2. **Planner selection and byte-order soundness (`crates/riffdb-query-compiler`, `WP-1074`):**
   - Evaluate declared secondary indexes first so existing contracts keep identical plan hashes and declared covering indexes remain preferred.
   - When no declared secondary index satisfies a single-partition `many` binding (excluding expansions, finite partition sets, candidate sources, and mixed-direction orders), select `PrimaryKeyRange` iff:
     - a leading primary-key prefix `key_fields[0..order_start]` is constrained by exact equality (`=`) and includes `entity.partition_field()`,
     - `binding.order` matches `key_fields[order_start..]` in exact primary-key order with uniform direction (`all asc` or `all desc`), and
     - every component in `key_fields[order_start..]` (including any terminal `<`, `<=`, `>`, `>=` range predicate on `key_fields[order_start]`) uses a fixed-width byte-order-preserving canonical scalar codec (`bool`, `i64`, `u64`, `timestamp`, `date`, `uuid`, `enum`).
   - Exact equality (`=`) on leading `string` or `bytes` prefix components is permitted because canonical encoding is unique; ordering or range-comparing a `string` or `bytes` primary-key component is rejected because `EntityKeyBuilder` length-prefixes variable-width components rather than sorting them lexicographically, falling through to `RDB-QP003` with a concrete secondary-index suggestion.
   - Non-key predicates remain checked as residual filters over decoded rows within `MAX_QUERY_SCANNED_ROWS`.
3. **Direct entity-range execution, authorization, and cursor fencing (`WP-1074`):**
   - Add `SnapshotEntityRangePageV1` and `SnapshotFenceReader::scan_snapshot_entity_range` (reusing `SnapshotIndexRangeRequestV1`), implemented on `RedbOwnedSnapshot` via `read_range` / `read_range_reverse` over `JournalTable::Entities` (honoring `Composite` overlays and tombstones).
   - Execute `PrimaryKeyRange` directly over `ENTITIES` with zero secondary-index lookups and zero follow-up point reads, enforcing identical row-policy verdicts (`decide_row_read_v1`), hidden-work ceilings, scan-row budgets, and byte limits.
   - Bind `QueryContinuation` cursors for `PrimaryKeyRange` steps to durable `application_frontier()` under a distinct `<entity>:$primary_key` epoch key so any intervening commit or restart invalidates stale cursors fail-closed.
   - Authorize `PrimaryKeyRange` in `riffdb-query-module` under the step's entity, field, and row-scan budgets without requiring a synthetic secondary-index grant; surface `primary_key_range` in query `explain`.

## Consequences

- Authors no longer need redundant non-covering primary-key-prefix secondary indexes to paginate entities by primary key within a partition, eliminating secondary-index write amplification and per-row hydration point reads.
- Existing contracts with declared indexes produce unchanged plan hashes; `PrimaryKeyRange` cursors invalidate conservatively on any commit that advances `application_frontier()`.

## Standing design tests

- **Interface safety:** No public option bypasses partition scoping, bounded scan ceilings, row-policy noninterference, or fail-closed cursor validation. Length-prefixed `string`/`bytes` primary-key components cannot silently return length-ordered results as lexicographical order.
- **Scale:** `PrimaryKeyRange` scans strictly within `[prefix, exclusive_prefix_end)` of one entity type and partition, bounded by `MAX_QUERY_SCANNED_ROWS` and `MAX_SCAN_PAGE_BYTES`, with O(1) point reads per page.

## Checks

- Public-boundary RED-then-GREEN proof `OBL-0452-1` (`primary_key_prefix_range_scans_order_paginate_filter_and_fence_cursors_without_secondary_index`) covering forward/reverse scans, range bounds, residual predicates, row-policy noninterference, cursor invalidation on commit, and `RDB-QP003` rejection for `string` PK ordering.
- Update `docs/riffql/PLANNING.md` and `docs/contracts/AUTHORING.md`.
- `./scripts/acceptance --wp WP-1074`, `./scripts/check-version-topology`, `./scripts/check-generated`, `./scripts/handbook check`, and `./scripts/downstream-adapter-check`.
