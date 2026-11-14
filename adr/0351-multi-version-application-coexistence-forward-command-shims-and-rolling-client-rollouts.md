---
adr: "0351"
title: Multi-Version Application Coexistence Forward Command Shims And Rolling Client Rollouts
status: accepted
tier: guarantee
date: 2026-11-14
accepted: 2026-11-14
acceptance: 'maintainer, in session, 2026-11-14: "i accept, yes, begin implementing right away"'
requires: [ADR-0005, ADR-0014, ADR-0016, ADR-0023, ADR-0076, ADR-0077, ADR-0106, ADR-0148, ADR-0168, ADR-0310, ADR-0334, ADR-0344, ADR-0350]
amends: [ADR-0016, ADR-0076, ADR-0077, ADR-0106, ADR-0310, ADR-0344]
supersedes: []
requirements: [EVL-007, EVL-008, EVL-009, DRV-019]
packages: [WP-935, WP-936, WP-937]
obligations: []
review_triggers:
  - A shimmed `v_old` command commits an entity post-image without validating every `v_active` invariant, relationship, unique constraint, and secondary index or persists an entity stamped below `v_active`.
  - A destructive Gate B or Gate C migration (`retire`, `replace`, variant-collapsing `map enum`, `rekey`, `repartition`, or `conflict` domain change) preserves `v_floor < v_active` instead of advancing `v_floor = v_active`.
  - Query row materialization or covered index scanning fabricates a non-null default without a `LineageMaterializationProof` null-fill mask or skips capability field-visibility checks.
  - Startup contract readiness waiting silently binds a client to a foreign lineage or an incompatible non-ancestor contract bundle.
---
# ADR-0351: Multi-Version Application Coexistence Forward Command Shims And Rolling Client Rollouts

## Context

Rolling an application from `v1` to `v2` currently encounters an availability Catch-22 even for `Compatible` changes. `riffdb-driver-host` and `StableApplicationClient` reject startup with `IdentityMismatch` while the database is still at `v1`, yet the instant `v2` activates in `CATALOG_ACTIVE`, running `v1` pods fail `ExecuteCommand` with `RDB-CONTRACT-0101` (`contract_mismatch`), covered index scans in `riffdb-query-executor` and `riffdb-storage-redb` fail with `BackendIntegrity` (`corrupt()`) because `StoredIndexEntryV2` asserts exact `(contract_version, bundle_hash)`, `v2` queries reading newly added `optional<T>` fields on untouched `v1` rows fail `RowMaterializePlan` without `LineageMaterializationProof` null-fill masks, `RDB-K110` forbids existing commands from adding `optional<T>` inputs/writes, and `live_query` / reactive consumers reject `v1` module hashes.

At the client and transport edge, `DriverHost` keys targets only by `(database, role)` so one host cannot serve `v1` and `v2` processes concurrently, `riffdb-client-rust` retries `StorageUnavailable` and `TransportUnavailable` with zero backoff while generated TypeScript/Go/Python `driverd` SDKs default `maxAttempts` to `1`, `promote_standby_candidate` drops the demoted primary instead of rotating circularly, and `HostedMcp` returns HTTP `404` and discards `Mcp-Session-Id` sessions across generation swaps. Because RiffDB has zero external production deployments today, RiffDB's own internal index/lock/catalog encodings may be cleanly updated to establish zero-error rolling application coexistence from this baseline forward.

## Decision

1. **Bounded catalog serving window (`CatalogServingWindowV1`, `[v_floor ..= v_active]`):**
   - Replace single-version write admission in `riffdb-catalog` and `riffdb-service` with `CatalogServingWindowV1` retaining at most `MAX_ACTIVE_SERVING_VERSIONS = 8` consecutive validated lineage bundles `[v_floor ..= v_active]` plus their pinned `QueryModule` and `ReactiveModule` artifacts.
   - Preserve `v_floor` automatically across: (a) `Compatible` and `RequiresExplicitVersion` deploys—relaxing `RDB-K110` in `riffdb-contract-ir` so an existing command may append `optional<T>` inputs and populate newly added `optional<T>` entity/event fields (`v_old` callers implicitly bind `Null`); (b) Gate A migrations (`AddedRequiredField` with deterministic `.riffm` `transform`, `AddedIndex` and `cover(...)` changes, `AddedRelationship`, `AddedUniqueConstraint`, `AddedInvariant`, `ProjectionBackfill`, `AssertEntityPredicate`); and (c) Gate B symbolic renames (`rename entity | field | enum_variant | command | event | outcome | projection`) that preserve numeric `StableIdentity`.
   - Advance `v_floor = v_active` automatically on destructive Gate B/C steps (`retire`, `replace`, variant-collapsing `map enum`, `rekey`, `repartition`, `conflict` domain change)—disclosing `[breaking_client_cutover]` in `riffdb migrate plan` and `riffdb push`—or when an authorized operator runs `riffdb contract retire-before <version>` (`EVL-007`, `EVL-008`).

2. **Compiler-synthesized forward command shims (`ForwardEntityShimV1` / `ForwardCommandShimV1`):**
   - Lower `.riffm` Gate A deterministic row `transform` clauses and Gate B renames into canonical `ForwardEntityShimV1` plans stored alongside serving-window catalog metadata.
   - When a client bound to `v_old` (`v_floor <= v_old < v_active`) invokes `ExecuteCommand`, `ExecuteBatch`, or `Saga`:
     1. Execute the deterministic `v_old` command plan over `LineageMaterializationProof`-normalized snapshots (`NullFillMask` for ancestor optional fields; unknown `v_active` fields preserved unchanged across `mutate`).
     2. Apply the composed `v_old -> ... -> v_active` `ForwardEntityShimV1` chain to every created or mutated entity post-image before commit validation.
     3. Validate every `v_active` invariant, relationship, unique constraint, and secondary index in `riffdb-commit`, persist entity and index records stamped with `v_active` (preventing storage version regression), key idempotency across `[v_floor ..= v_active]` by `(lineage, stable_command_id, idempotency_key)` (verifying semantic input digest equality), and project the `v_old` outcome back via `StableIdentity` (`EVL-009`).

3. **Stable index schema binding, lineage-aware query materialization, and multi-version streams:**
   - Replace exact `(contract_version, bundle_hash)` on `StoredIndexEntry` with `(lineage, entity_id, index_id, index_layout_epoch)` so covered and uncovered index scans in `riffdb-query-executor` and `riffdb-storage-redb` read entries across `[v_floor ..= v_active]` without rewriting unchanged indexes.
   - Wire `LineageMaterializationProof` `NullFillMask` and numeric `FieldId` projection into `RowMaterializePlan` (`StorageQueryExecutor` and `RedbOwnedSnapshot`) so `v2` queries read untouched `v1` optional additions as `Null` and `v1`/`v2` queries project renamed fields seamlessly.
   - Admit `live_query` and reactive event consumer requests bound to any `module_hash` in `[v_floor ..= v_active]` (`EVL-008`, `EVL-009`).

4. **Order-independent `driverd` / SDK rollouts, retry backoff, standby ring, and Hosted MCP continuity:**
   - Key `DriverHost` targets by `(database, role, contract_version)` (`ApplicationLock` V9) so a shared `riffdb-driverd` serves `v1` and `v2` processes concurrently.
   - Add bounded `startup_contract_wait` (default `30s`, jittered backoff) when a `v2` client or `driverd` connects while the database is still at `v2`'s locked ancestor `v1`, polling `GetActiveContract` until `v2` enters `[v_floor ..= v_active]` (failing closed immediately on foreign lineage or incompatible bundle).
   - Add bounded jittered retry backoff (`25ms..400ms`) for `StorageUnavailable` and `TransportUnavailable` on commands and single-endpoint/standby queries in `riffdb-client-rust`, set generated TS/Go/Python `driverd` SDK default `maxAttempts = 3`, rotate demoted primaries back into `standby_endpoints` circularly, and preserve `HostedMcp` `Mcp-Session-Id` state across generation swaps while returning retryable HTTP `503` / JSON-RPC `StorageUnavailable` during transient cutover (`DRV-019`).

## Options considered

1. **Require application-authored dual-write commands across two PRs (expand/contract) for every required field or rename:** Rejected because RiffDB already owns deterministic compiled commands and row-local `.riffm` transforms (`AGENTS.md` Boundary 2), allowing the compiler and commit coordinator to synthesize exact single-write `v_active` post-images automatically in one deploy.
2. **Rewrite every unchanged secondary index entry on compatible contract version bumps:** Rejected because stamping `(lineage, entity_id, index_id, index_layout_epoch)` eliminates $O(N)$ index churn when key/cover layout is unchanged while failing closed whenever `index_layout_epoch` advances.

## Consequences

- `v1` and `v2` application pods can roll in either order (app-before-migration via `startup_contract_wait`, or migration-before-app via `[v_floor ..= v_active]` + forward shims) with zero request errors across `Compatible`, `RequiresExplicitVersion`, Gate A, and Gate B rename evolutions.
- Destructive Gate B/C evolutions still advance `v_floor = v_active` fail-closed and surface explicit cutover warnings in `migrate plan` and `push`.

## Standing design tests

- **Interface safety:** Callers never bypass `v_active` invariants, unique constraints, relationships, idempotency, or capability field-visibility rules through a `v_old` plan; destructive schema removals never keep stale `v_old` writers open.
- **Scale:** `CatalogServingWindowV1` caps retained active versions at `8`; forward row shims are pure row-local $O(\text{window\_len})$ compositions inside the single partition route (`docs/VISION.md`); client startup waits and retry backoffs are strictly bounded.

## Checks

- `crates/riffdb-catalog/tests/serving_window_queries.rs` and `tests/public_guarantees/` verifying concurrent `v1` + `v2` covered/uncovered queries, `NullFillMask` materialization, and optional command evolution.
- `tests/service/multi_version_coexistence.rs` proving concurrent `Group`-durability `v1` and `v2` commands, batches, sagas, idempotency replays, live queries, and reactive consumers across Gate A required-field transforms and Gate B renames, plus `v_floor = v_active` enforcement on destructive Gate B/C steps and `contract retire-before`.
- `scripts/driver-conformance` and `tests/public_guarantees/` verifying multi-version `driverd`, `startup_contract_wait`, 4-SDK retry backoff, circular standby rotation, and `HostedMcp` session continuity across generation swaps.
