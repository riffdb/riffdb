# RiffDB v0.3.3

`v0.3.3` is a drop-in patch release over `v0.3.2` (same durable epoch 2, writer 10 format; same gRPC/MCP wire protocol; same Contract IR V28 and Query IR V19) that fixes a release-packaging regression so all three prebuilt Node.js 24+ N-API platform packages (`@riffdb/client-linux-x64`, `@riffdb/client-linux-arm64`, `@riffdb/client-darwin-arm64`) publish with full OIDC provenance alongside `@riffdb/client`.

## Packaging and release-gate fixes

- **Preserve platform Node N-API addons across reproducible binary refresh:** Fixed `scripts/build-driver-distributions --refresh-binaries` to preserve each target's compiled `package/riffdb.node` addon when refreshing reproducible release-bundle binaries into the `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin` driver distributions (in `v0.3.2`, only `@riffdb/client-linux-arm64` published to npm).
- **Fail-closed npm platform package verification:** Updated `scripts/publish-release-artifacts` (and its `--self-test`) to fail closed before publication if any target's platform CLI or Node N-API `.tgz` archive is missing.

# RiffDB v0.3.2

`v0.3.2` is a drop-in compatible feature and performance release in the `0.3.x` series (same durable epoch 2, writer 10 format; same gRPC/MCP wire protocol; additive Contract IR V28 and Query IR V19) delivering an in-process Rust N-API transport for Node.js 24+ TypeScript applications, major query/vector/analytics performance gains, automatic primary-key-prefix range scans, first-class three-state `patch<T>` inputs, upstream `redb 5.0.1` adoption, and comprehensive developer-experience fixes.

## Direct in-process TypeScript transport (`ADR-0454`, `WP-1076`)

- **Prebuilt platform N-API addons for Node.js 24+:** `@riffdb/client` now ships optional platform packages (`@riffdb/client-darwin-arm64`, `@riffdb/client-linux-arm64`, `@riffdb/client-linux-x64`) built directly over `riffdb-driver-host`, allowing single-container and serverless TypeScript apps to connect directly to `riffdbd` over verified TLS via `DriverApplicationTransport.connectDirect(...)` or `RIFFDB_ENDPOINT` without deploying a `riffdb-driverd` sidecar container, shared socket volume, or `allowed_peer_uids`.
- **Same safety and parity guarantees:** Direct connections hold credentials inside opaque Rust-owned `BearerCredential` handles (`BearerCredential([REDACTED])` on `toString()`, `toJSON()`, and `util.inspect()`), verify `database`, `contractLineage`, `contractVersion`, `contractBundleHash`, and `remoteIdentityHash` against authoritative server metadata (failing closed with `RDB-DRIVER-0002` on mismatches or lock-only assertions such as `RIFFDB_ROLE`), preserve cross-version saga identity semantics, return typed `RDB-CAPACITY-0101` on capacity exhaustion, and cancel queued batch admission cleanly on `shutdown()` or `AbortSignal`.
- **Socket transport cancellation hardening:** `riffdb-driverd` (`riffdb-driver-host`) now reserves cancellation identities synchronously before spawning `Invoke`/`Batch` tasks, cancels connection-isolated in-flight work on client disconnect/EOF, and uses bounded cancellation-aware batch admission; `DriverApplicationTransport.shutdown()` sends explicit `cancel` frames before EOF.

## Query engine, storage, and performance (`ADR-0449`, `ADR-0450`, `ADR-0451`)

- **Per-partition watermark isolation and decimal covering indexes (`ADR-0449`, `WP-1070`, `WP-1071`):**
  - Admitted `decimal` and `money` columns into compact index-only covering scans (`Index-Only Scan`) without weakening exact decimal wire encoding.
  - Added bounded fail-closed `EntityMutationTracker` and `SnapshotFenceReader::partition_unchanged_in_range` so FTS, trigram regex, HNSW vector joins, and covered scan caches remain isolated from unrelated cross-tenant and unrelated-entity commits while preserving `ADR-0339` unified snapshot semantics and immediate same-partition invalidation.
- **Zero-copy streaming covered scans and operational aggregates (`ADR-0450`, `WP-1072`):**
  - Added zero-copy streaming covered index scans and direct streaming operational aggregates (with canonical group-key ordering preserved with and without `having`), single-pass ungrouped aggregates, and warm `ContractSelection::Active` fast paths.
- **Upstream `redb 5.0.1` (`ADR-0451`, `WP-1073`):**
  - Retired the forked `redb` dependency and adopted upstream `redb 5.0.1` directly from crates.io.

## Language, compiler, and developer experience (`ADR-0452`, `ADR-0453`, `ADR-0455`)

- **Primary-key-prefix range scans (`ADR-0452`, `WP-1074`, Query IR V19):** Named queries ordered by the trailing primary-key suffix can now execute directly against the primary key without requiring a redundant secondary index, and the redundant-index lint aligns conservatively with the planner's eligibility proof.
- **First-class three-state `patch<T>` inputs (`ADR-0453`, `ADR-0455`, `WP-1075`, `WP-1077`, Contract IR V28):** Added `patch<T>` input types and `apply_patch(...)` in contracts, along with `Patch<T>`, `patchKeep()`, `patchClear()`, `patchSet(value)`, and `patchFromNullableInput(value)` helpers in `@riffdb/client` so preserving, clearing, and replacing nullable fields happen atomically in one command.
- **Diagnostics, CLI, and TypeScript DX fixes:**
  - Fixed starter-less `riffdb init` + `riffdb check --sync-manifest` zero-role diagnostics (`RDB-AR012` / `RDB-AS011`).
  - Added concrete `index ...` declaration suggestions to `RDB-QP003` missing-index diagnostics.
  - Fixed generated TypeScript application-error narrowing under non-strict (`strict: false`) `tsconfig.json` settings and attached non-enumerable `toJSON()` support to complete result envelopes as well as decoded records.
  - Added handbook integration cookbooks for reliable cross-system OpenFGA authorization writes, scalable permission-filtered listing, and HTTP error mapping (verified by TypeScript compilation in CI), plus updated multi-database Compose, distinct-UID `allowed_peer_uids`, and direct-TLS documentation.

# RiffDB v0.3.1

`v0.3.1` is a drop-in compatible patch release in the `0.3.x` series (same durable epoch 2, writer 10 format; same gRPC/MCP wire protocol; same contract/query IR) delivering correctness fixes surfaced by downstream adapter qualification (`riffdb-langgraph`, `riffdb-mlflow`), bundled single-install CLI distribution, major developer-experience upgrades, the Astro Starlight documentation portal, PostgreSQL 19 benchmark comparators, and dependency security/maintenance upgrades.

## Engine, compiler, and query fixes

- **Decision-selected mutation coverage & constant write-graph charging (`ADR-0448`, `WP-1068`, `WP-1069`):**
  - Commit validation now evaluates compiler-sealed `decide` predicates per batch ordinal so unselected branch-local `init_or_mutate` slots do not trigger false duplicate-target `Integrity` / `AuditUnavailable` faults, while still enforcing strict target uniqueness and commit checks across all executed mutations (`riffdb-langgraph`).
  - Static command write-graph accounting (`RDB-C020`) now charges unconditionally assigned constant literal expressions at their canonical encoded byte length instead of field type maximum while preserving type-maximum charges for unoverwritten `InitOrMutate` initializers and retaining the 4 MiB write-graph ceiling (`riffdb-mlflow`).
- **Projection admission & ANN vector-join scaling fixes:**
  - Fixed `VectorJoin::execute` scan-fuel accounting so ANN-configured `nearest(...)` + dependent join queries (`ann_threshold`, `ADR-0255`) hydrate across partitions larger than `MAX_EXACT_VECTOR_PARTITION_ROWS_V1` (500 rows) on both warm HNSW and cold-cache fallback paths while keeping undeclared exact-only fields fail-closed.
  - Eliminated multi-tenant projection memory-budget over-reservation across tokenized text, long-pattern trigram, and `BTreeMap` owned-capacity accounting (single-tree `B = 6` node-count bound, transient per-field NFKC workspace charging, 2-phase exact posting admission, and exact-length checkpoint buffer admission), allowing 15+ concurrent multi-org FTS/hybrid/regex projection slots to coexist inside `ProviderBudget`.
- **Schema evolution, vector streaming, and reactive watch fixes:**
  - Preserved `text_index` identities across contract upgrades and fixed sorted-query schema evolution, child-entity vector deployment, unique conflict lifting, and migration vector diagnostics.
  - Allowed non-alphabetical watch parameters in reactive live queries and fixed 4096-dimension V2 columnar vector streaming.
  - Fixed anonymous-return Python query code generation.

## CLI, packaging, and developer experience

- **Bundled `riffdbd` in CLI packages:** npm `@riffdb/cli`, PyPI `riffdb-cli`, and `riffdb-install` now bundle `riffdbd` directly so `riffdb new` and `riffdb dev` work out of the box from a single install.
- **New workflow commands:** Added `riffdb check`, `riffdb dev status`, and `riffdb dev inspect`, with `v2+` evolved contract support, online dev migration replay, archived contract/migration lineage under `generated/lineage/`, and `riffdb.toml` + v1 lineage emission in `riffdb new`.
- **Watch mode and process hygiene:** Fixed `--watch` semantic diffing, SDK hash parity, live deploy/rebind, single-reload sync-manifest handling, order-independent sessions, SIGTERM wrapper propagation, and reparented grandchild process-tree cleanup.
- **Diagnostics and guides:** Upgraded `RDB-S004` keyword help, Python fallback diagnostics, and lock diagnostics; added progressive DX guides (`CONCEPTS-BY-STAGE`, `DATA-MODEL-DESIGN`, `DYNAMIC-TABLES`, `EVOLUTION-WALKTHROUGH`) backed by executable cookbook tests.

## Documentation portal, dependencies, and PostgreSQL 19 benchmarks

- **Astro Starlight handbook:** Migrated the public documentation site from mdBook to Astro Starlight with `llms.txt` / `llms-full.txt`, raw Markdown views, installable agent skills, custom `.riff`/`.riffq` Shiki syntax highlighting, and generated versioned grammar references.
- **Dependency upgrades:** Upgraded Rust, TypeScript, Astro, and Python dependencies across workspace and example lockfiles.
- **C4D native PostgreSQL 19.0 + `pgvector 1.0.0` fair benchmark report (31 December 2026):**
  Moved all active PostgreSQL comparators and CI preflights from PostgreSQL 18 to PostgreSQL 19 (preserving validation of historical PostgreSQL 18.4 receipts), added the full-scale idiomatic `benchmarks/run-fair-postgres-comparison` suite (`riffdb.fair-postgres-comparison/v1`), and verified both suites on an 8-vCPU `AMD EPYC 9B45` host (`native_loopback`, `same_device: true`, PostgreSQL `19.0`, `pgvector 1.0.0`, 3 reps) in [v0.3.1-native-postgresql-19-c4d-2026-12.md](https://github.com/riffdb/riffdb/blob/v0.3.1/docs/performance/v0.3.1-native-postgresql-19-c4d-2026-12.md):
  - Fair real-scale search/vector/analytics (`5` orgs, `10,000` 384-dim docs, `2,500` logs, `20,000` invoices, `20,000` tasks, `64` rotating queries, `0/36` PostgreSQL `Seq Scan`s, HNSW Recall@10 RiffDB `0.861` vs `pgvector` `1.000`): RiffDB leads on hybrid text-admitted vector rerank RRF (**2,634 QPS**, **2.00×** vs PG `minimal` / **2.12×** vs PG `safe-app`), indexed FTS + snippets (**3,283 QPS**, **1.67×** / **1.78×**), and trigram regex + snippets (**2,642 QPS**, **1.40×** / **1.47×**); PostgreSQL 19.0 + `pgvector 1.0.0` leads on standalone HNSW top-10 + project join (**4,034 / 3,696 QPS** vs **281 QPS**), covering-index billing KPIs (**17,474 / 16,530 QPS** vs **3,217 QPS**), SLA quantiles (**6,400 / 6,263 QPS** vs **3,722 QPS**), and the 6-workload concurrent mix (`c = 8`: **11,744 / 12,918 QPS** vs **4,773 QPS**).
  - `app-baseline` (`c = 8`, both profiles `eligible: true` and `stable: true`): interactive RiffDB **12,631 ops/s** (`245.8 µs` p50 / `2,490.4 µs` p99) vs native PostgreSQL 19.0 `minimal` **53,436 ops/s** (`25.6 µs` p50 / `1,179.6 µs` p99); write-only RiffDB **2,384 ops/s** (`2,228.2 µs` p50 / `2,752.5 µs` p95 / `28,311.6 µs` p99) vs native PostgreSQL 19.0 `minimal` **8,518 ops/s** (`917.5 µs` p50 / `1,245.2 µs` p95 / `1,703.9 µs` p99).

# RiffDB v0.3.0

## Capability lineage and durable compatibility

Capability rotation preserves access to pending and complete command outcomes
under current authorization. A capability of the same principal in another
lineage receives `IdempotencyKeyReuse` with `key_held_by_another_capability`
when it presents an occupied key. Contextual SDK workers acknowledge a
redelivered item when its reaction receives this terminal answer.

Sagas belong to the capability lineage that started them. A caller saga key is
scoped to its principal and environment, so two principals may use the same key
independently. Only the starting lineage, or an unscoped orchestrator holding
`ExecuteSaga` for the saga, can see, await, cancel or resume a saga; any other
caller receives `NotFound` for it, where earlier releases answered
`AuthorizationDenied`. A capability of the same principal outside the lineage
that starts a saga under a held key receives `IdempotencyKeyReuse` with
`key_held_by_another_capability`. `AbandonSaga` requires unscoped orchestrator
authority with `ExecuteSaga` on at least one saga. Replace a credential with
`riffdb capability rotate` or `riffdb role bind --rotates`, which keep its
outcomes and sagas; a credential issued any other way starts a new lineage and
cannot reach them.

This release writes durable epoch 2, writer 10. Stores, backups, and archives
from writer 9 or earlier are refused before engine open with
`RDB-FORMAT-0101 unsupported_format` and action `create_new_database`.

## Row-policy operation refusals

Capabilities carrying a row-policy grant are now refused `SubscribeCommits`,
`ListPendingOutboxDeliveries`, and `Stats` (`GetStatistics`) on gRPC and MCP
alike, in addition to the existing kernel and untargeted wakeup refusals
(`GetEntity`, `ScanIndex`, `QueryProjection`, `GetCommit`, `ScanCommits`,
`TraceProvenance`, and `GetReactiveWakeup`), because those operations count or
name commits and outbox deliveries across hidden rows (amending `ADR-0040` via
`ADR-0428`). Callers that need commit streams, outbox inspection, or server
statistics must use an operator capability without a row-policy grant.

## Narrowed maintenance custody and typed `MaintenanceBusy` responses (breaking operator change)

Per-database maintenance exclusion now runs through `MaintenanceCustody`, and
online backup, storage scrub, and restore preparation release the storage slot
write lock during their artifact, scrub, and staging phases while running
through `MaintenanceArtifactHandle` (`ADR-0389`, `WP-989`).

- **Breaking change for operator clients and CLI:** Maintenance starts
  (`CreateOfflineBackup`, `RestoreOfflineBackup`, `RestoreArchivedBackup`,
  `RetireOfflineBackup`, `StartOfflineStorageScrub`, `CheckContractMigration`,
  and `ApplyContractMigration`) that conflict with an active custody holder or
  nonterminal operation, as well as migration controls
  (`PauseContractMigration`, `ResumeContractMigration`, and
  `AbortContractMigration`) that conflict with a role change, startup/recovery,
  an offline loan, or a pending unhonoured worker stop, now return a typed
  `MaintenanceBusy` payload (`BUSY` start disposition or `busy` response
  variant) naming `holder` (`MaintenanceHolderKind`) and `holder_operation_id`
  instead of `StorageUnavailable`.
- The CLI renders `MaintenanceBusy` as domain failure `maintenance_busy` with
  exit code `1`, naming the holder and its operation ID; operators should poll
  the matching status command until the holder is terminal and retry.
- Older operator clients or CLIs will see an unknown enum value or oneof case
  for `BUSY` responses and should be upgraded alongside the server. Application
  clients, MCP, SDKs, `PublicErrorKind`, follower `FollowerMode` maintenance
  refusals, and on-disk formats are unchanged.

## Authoritative projection sources across retention pruning (`ADR-0392`)

Authoritative projection sources now live on Catalog V3 (`writer 10`) and
replace the earlier snapshot-blob projection cache (`ADR-0392`, `WP-991`–`WP-994`):

- **Durable source publication and retention coordination:** Primary stores
  publish authoritative V3 projection sources incrementally via a background
  source worker and coordinate retention pruning against source pins, so
  history retention advances without stranding projection recovery, backup
  restore, or fresh-follower bootstrap.
- **Rebuildable derived sidecar (`<db>.derived`):** `<db>.derived` is bound to
  `(database_id, history_incarnation)` via `sidecar_binding/v1` and now owns
  follower history-projection generations and replay controls. Missing,
  stale, or mismatched sidecars are discarded and rebuilt automatically from
  authoritative projection sources and retained commits.
- **Follower replay, prune rollover, and promotion continuity:** Follower
  projection replay runs asynchronously behind commit materialization
  (`GetProjectionStatus` reports `Lagging` while catching up) and automatically
  rolls over to replicated authoritative sources when a replicated retention
  prune overtakes the local replay frontier, preserving columnar and vector
  projection reads across prunes and restarts. Both `Continue` switchovers and
  `Fork` failovers preserve inherited V3 projection sources verbatim, rebind
  `<db>.derived`, continue source publication and retention pruning after
  restart, and allow re-attaching former primaries to rebuild derived state and
  resume replication without re-bootstrapping.

## Multi-database Raft clusters and high-density engine (`ADR-0444`, `ADR-0445`, `ADR-0446`)

- **Up to 512 independent Raft databases per process:** A single `riffdbd`
  process may host `1..=512` Raft-enabled `[databases.<alias>]` groups sharing
  one mTLS cluster listener with transport-level `AppendBatch` heartbeat
  coalescing, isolated per-database `<alias>.control.redb` stores, and
  independent elections, switchovers, and failovers (`ADR-0444`).
- **Per-database quotas, shared metrics, and zero-restart hot reload:**
  `max_storage_bytes` accounts total on-disk bytes across authoritative `redb`,
  journal, derived sidecar, projections, outbox, and backups; a shared loopback
  Prometheus `/metrics` registry exports per-database gauges and active signing
  key IDs; `capability_keys` and `idempotency_keys` (`0600` fail-closed) and
  soft per-database limits (`max_storage_bytes`, write/read RPS and burst)
  hot-reload online without restarts, including across Kubernetes `ConfigMap`
  `..data` symlink swaps; and cleanly retired Raft databases
  (`<alias>.control.redb.retired`) can be added or removed online without
  restarting peer groups (`ADR-0445`).
- **High-density memory, threads, and storage-only Raft hibernation:**
  Configurable `cache_profile = "compact"` (`2 MiB` primary `redb`, `512 KiB`
  derived sidecar, `1 MiB` locator ceiling), process-wide shared bounded worker
  pools (including shared `riffdb-conflict` deadline and telemetry workers,
  capping background threads at `O(1)` across all 512 active writers), and
  storage-only Raft hibernation (`idle_hibernate_seconds`) that closes idle
  data `redb` storage while keeping OpenRaft, `<alias>.control.redb`, vote
  fencing, and `AppendBatch` heartbeats resident (`ADR-0446`).

## First-party Kubernetes Operator (`ADR-0443`, `release/helm/riffdb-operator/`)

- Ships `riffdb-operator` and five `riffdb.dev/v1alpha1` CRDs
  (`RiffDBCluster`, `RiffDBDatabase`, `RiffDBBackup`, `RiffDBScheduledBackup`,
  `RiffDBRestore`) alongside the standalone `release/helm/riffdb/` chart.
- Orchestrates standalone multi-DB pools (`1..=512` DBs) and 3-/5-voter Raft HA
  clusters (`1..=512` DBs) using monotonic bare `Pod` + `PVC` instances (never
  a `StatefulSet` for Raft), split/automatic primary balancing
  (`primaryBalancing: auto`), zero-`pods/exec` `bootstrap.mode: initAgent`,
  automated TLS and digest-key rotation (`spec.security.keyRotation`),
  Direct-TLS HTTP/MCP and optional mTLS (`clientCaSecretRef`), strict
  Ingress+Egress `NetworkPolicy` (blocking `169.254.0.0/16`), monotonic RWO PVC
  expansion, `suspended` routing withdrawal, opt-in `DeprovisionPolicy: Delete`
  / `ArchiveThenDelete`, rolling switchover upgrades, and pure-Rust S3/RustFS
  SigV4 backup and point-in-time restore.

## Multi-node endurance qualification and C4D native PostgreSQL 18.7 benchmarks

- **27-hour multi-node endurance qualification (`WP-975`, `ADR-0385` / `ADR-0386`):**
  Qualified on clean ancestor commit `3620bd61c18cf777551130973b5bb8e79a9a917e`
  with `classification: "qualifying"`, `0` findings, `57/57` catalog scenarios
  witnessed (`218` scenario runs, `344/344` actions `ok`), `19,674,674`
  operations verified by offline `riffdb-history-oracle/v2` with `0`
  violations, `86,402 s` measured in Profile A (`standard` quorum Raft) +
  `10,802 s` measured in Profile B (`hardened` local acknowledgement), `129.431`
  of `148.000` machine-hours on five non-preemptible C4D machines, plus a clean
  `hardened`-under-quorum full-catalog shake-down. Slot-only redacted evidence
  is committed under `release/evidence/multi-node-endurance/v0.3.0/` and
  verified by `./scripts/check-version-topology --release-tag v0.3.0`. Release
  `0.3.0` also includes the subsequent `ADR-0445`/`ADR-0446` (`WP-1054`–`WP-1063`)
  multi-database and operator additions merged after `3620bd61c`.
- **C4D native PostgreSQL 18.7 benchmark report (Section 5, `c661f5d6a`, 30 December 2026):**
  Published in
  [v0.3.0-native-postgresql-c4d-2026-12.md (Section 5)](https://github.com/riffdb/riffdb/blob/v0.3.0/docs/performance/v0.3.0-native-postgresql-c4d-2026-12.md#5-final-pre-030-c4d-verification-c661f5d6a-30-december-2026)
  on an 8-vCPU `AMD EPYC 9B45` host (`native_loopback`, `same_device: true`,
  3-run medians):
  - `saas_analytics_mix` (`c = 32`): RiffDB public gRPC **27,338 QPS**
    (`2,523 µs` p99) vs native PostgreSQL `safe-app` **24,916 QPS**
    (`4,508 µs` p99; **+9.7% QPS, −44.0% p99**) and `minimal` **28,988 QPS**
    (`4,837 µs` p99; **−5.7% QPS, −47.8% p99**).
  - 7-read `adr_0339` mix (`c = 32`, public gRPC): RiffDB **21,694 QPS**
    (`3,287 µs` p99) vs native PostgreSQL `safe-app` **18,857 QPS**
    (`6,036 µs` p99; **+15.0% QPS, −45.5% p99**) and `minimal` **21,696 QPS**
    (`6,005 µs` p99; QPS parity, **−45.3% p99**).
  - `app-baseline` (`c = 8`, both profiles `eligible: true` and `stable: true`):
    interactive RiffDB **12,872 ops/s** (`246 µs` p50 / `2,359 µs` p99) vs
    native PostgreSQL `minimal` **51,302 ops/s** (`26 µs` p50 / `1,180 µs` p99);
    write-only RiffDB **2,430 ops/s** (`2,097 µs` p50 / `2,753 µs` p95 /
    `25,166 µs` p99) vs native PostgreSQL `minimal` **8,205 ops/s**
    (`950 µs` p50 / `1,311 µs` p95 / `1,770 µs` p99).
  - `CPC-014` non-control-plane overhead checks (Section 3) improved by
    **+6.22%** interactive (**−25.00%** p99) and **+12.18%** write-only
    (**−61.67%** p99) against pre-`WP-983`.

# RiffDB v0.2.5

## Deferred-Pipeline Idempotency Disjointness, Commit-Check Diagnostics, and 7-Surface Remote Conformance (`0.2.5`)

`v0.2.5` is a patch release in the `0.2.x` series (durable epoch 1, writer 5)
that hardens deferred-pipeline idempotency footprint disjointness, commit-check
invariant error classification, multi-database HostedHttp routing, MCP
JSON-escaped page-budget accounting, and CLI bootstrap/lock/dev safety:

- **Deferred-pipeline idempotency footprint disjointness (`ADR-0349`, `WP-928`):**
  `BatchCollisionTracker` records each admitted command's `(OrgScope,
  IdempotencyKey)` in its batch footprint so concurrent same-key commands never
  share a deferred pipeline batch; deferred pipeline execution also treats
  `IdempotencyDecision::Replay` and `IdempotencyDecision::Mismatch` arriving at
  a non-leading position as per-command non-committing outcomes rather than
  withdrawing the database.
- **Typed commit-check invariant diagnostics (`RDB-INPUT-0101`):** Commit-time
  check invariant rejections (`CommitCheckRejected`) map to public validation
  errors (`RDB-INPUT-0101`) with structured invariant diagnostic details instead
  of falling through to `deadline_exceeded`, and roll back cleanly without
  poisoning the idempotency key.
- **Multi-database HostedHttp routing and MCP cursor page-budget accounting
  (`ADR-0350`, `WP-929`–`WP-934`):** `riffdbd` routes `/mcp` and HTTP requests
  across all configured databases in multi-database deployments; MCP cursor
  pagination accounts for worst-case JSON string escaping (`6x` per UTF-8 byte)
  across sibling scalar, list, and nested aggregate bindings so responses never
  overflow `MAX_MCP_PAGE_BYTES`; and `riffdb-driverd` preserves underlying loop
  and session error diagnostics across all 7 remote surfaces.
- **CLI bootstrap, lock resolution, standalone `dev`, and stdout I/O hardening:**
  `riffdb capability bootstrap --force` cleans up newly replaced `--bearer-output`
  files if connection or authentication fails; `--lock` resolves caller-relative
  paths deterministically and refuses symlinks (`RDB-FS004`) before
  canonicalization; standalone `riffdb dev` resolves relative `RIFFDB_SERVER_BIN`
  paths before changing working directories; and CLI output surfaces propagate
  non-`BrokenPipe` write failures (such as `ENOSPC` on `/dev/full`) with a
  non-zero exit code.

In addition, `v0.2.5` retains all `v0.2.4`, `v0.2.3`, `v0.2.2`, and `v0.2.1` capabilities:

- **Compile/lock-time role scan-budget verification (`RDB-APP-0205`):**
  `riffdb application check` and `riffdb application lock` statically verify that
  every query permitted by a declared role fits within that role's `max_scan_rows`
  and `max_scan_bytes` ceiling—including primary-key `in $set` point-set row
  multiplicities—refusing under-budgeted roles at lock time before deployment.
- **Coarse-grained `RDB-AUTH-0214` authorization diagnostics
  (`authorization_diagnostics`):** When enabled (default `true` outside `prod` /
  `production`, default `false` in `prod` / `production`), `RDB-AUTH-0214`
  responses carry an optional closed 9-variant `authorization_diagnostic`
  classification (`role_not_granted`, `command_not_allowed`, `query_not_allowed`,
  `entity_not_allowed`, `index_not_allowed`, `column_not_allowed`,
  `scan_budget_exceeded`, `scope_mismatch`, `missing_permission`) across gRPC,
  `riffdb-driverd`, CLI JSON, MCP, and Rust, Go, TypeScript, and Python SDKs
  without altering `symbol_path` semantics.
- **`riffdb-driverd` peer UID allowlist (`driver.allowed_peer_uids`) and
  diagnostic logging:** `driverd.toml` supports `allowed_peer_uids` (up to 16
  explicit non-zero UIDs alongside the process owner UID) for rootless/distroless
  container topologies, preserves `allowed_peer_uids` across
  `riffdb application deploy --driver-config-output` redeployments, and logs
  structured `WARN` refusal events on peer-credential or session rejection.
- **SDK and CLI error diagnostics:** Go, TypeScript, and Python driver clients
  surface underlying error codes, messages, and `authorization_diagnostic`
  classifications instead of collapsing session failures; `riffdb application
  deploy` creates missing `--deployment-dir` parent directories and emits
  formatted errors on stderr when invoked in human mode.

- **Runtime byte-budgeted cursor pagination:** Cursor-paginated `many ... after
  $cursor` queries projecting wide `string` or `bytes` columns (`>= 4,096`
  bytes, up to `1,048,576` bytes) are statically sized for a single row plus the
  full worst-case static bytes of any sibling returned bindings (`<= 4 MiB`), and
  dynamically terminate pages before exceeding the step's remaining response
  byte budget while emitting a resume cursor.
- **Composable EAV candidate search & joined sorting:** `candidates` sources
  support `when $param { ... }` presence guards (including compound guard
  bodies), `in $set` k-way merge sources, operational comparisons/prefixes, and
  post-hydration `where` filters; omitted optional clauses evaluate to the
  intersection identity with fallback to a declared base source, non-contiguous
  index prefixes fail closed, and `order by binding.field asc|desc nulls last`
  enforces complete helper populations without contaminating root continuations.
- **First-party Rust Python Unix driver socket (`connect_driver_socket`,
  `connect_uri("unix://...")`, `connect_from_env`):** `DriverSocketState` in
  `crates/riffdb-client-python-native` implements `riffdb-driverd` Unix socket
  framing (`MAX_DRIVER_FRAME_BYTES` = 8 MiB), strict handshake and `request_id`
  correlation across both success and `DriverResponse::Error` frames,
  `OutcomeUnknown` classification on any post-send transport/frame failure
  during command execution, and explicit `UnsupportedTransportOperation` refusal
  on reactive methods before sending bytes.
- **CLI bootstrap `--force` safety, recovery retention, and `--environment` role
  selection:** `riffdb capability bootstrap` validates request semantics and
  server connectivity before overwriting any `--force` output, retains automatic
  recovery documents (`RDB-CAP001`) on `OutcomeUnknown`, emits structured
  `json-v2` and human diagnostics for local deployment/retention refusals, and
  selects locked manifest roles via `application deploy --environment <ENV>`.

- **Primary-key membership without requiring a secondary index:** RiffQL `many`
  queries whose complete primary key is constrained (`==` on partition/prefix
  key fields and `in $ids` on a primary-key field with ascending `order by`)
  now compile to bounded `QueryAccessKind::Point` plans within a single snapshot
  when no declared secondary index matches, while continuing to prefer declared
  covering indexes when present.
- **Explicit `Set<T, MAX>` bounds (`1..=65,535`) and `<query>All` chunking
  guarantees:** Generated `<query>All` / `<query>_all` / `<Query>All` SDK
  helpers across TypeScript, Python, and Go enforce upfront total item bounds
  (`items.length <= maxPages * MAX_ITEMS`) before issuing any RPC and
  canonically deduplicate and sort input sets in the query's `order by`
  direction (`asc`/`desc` and canonical vs `binary_utf8_v1` string collation).
- **Minimal-identity `riffdb-driverd` handshakes, automatic reconnect, and
  unified SDK ergonomics:** `riffdb-driverd` resolves single-application and
  single-role defaults from its configuration when optional identity hashes are
  omitted (`RIFFDB_DRIVER_SOCKET` + `RIFFDB_CREDENTIAL_FILE`); TypeScript and Go
  driver runtimes automatically reconnect on socket EOF/reset after a
  `riffdb-driverd` restart; Python adds `connect_from_env()`; and TypeScript
  generated clients accept both transport classes and factories while unifying
  `DriverApplicationTransport` and `DriverGeneratedApplicationTransport`.
- **CPython 3.11+ (`cp311-abi3`) wheels:** Prebuilt Python wheels now target the
  stable `cp311-abi3` ABI (`requires-python = ">=3.11"`), supporting CPython
  3.11, 3.12, 3.13, and 3.14 across `x86_64` and `aarch64` Linux (`manylinux`)
  and `arm64` macOS.
- **Contract bulk loop field access & operator CLI defaults:** Contract
  `for item in input.items` loops support direct field projection (`item.field`)
  inside command expressions; `riffdb tls issue` adds `--san-dns` and
  `--san-ip`; `riffdb capability bootstrap --operator` automatically includes
  configured server gRPC/MCP audiences; `riffdb application deploy` defaults
  role credential lifetime to 30 days; `durable_local` outbox defaults its
  directory to `<data_dir>/outbox` with `RDB-LOG-0305` diagnostics; and
  multi-database `riffdbd` servers wait for every configured database to
  complete recovery before serving readiness.
- **Pre-decode transport admission and authentication:** Both HTTP (`/mcp`,
  health/metrics) and gRPC (including 8 MiB command and 32 MiB administration
  migration services) enforce TLS handshake concurrency limits, authenticate
  bearer credentials, and bound concurrent inbound work before allocating or
  decoding request bodies.
- **Storage-verified saga step delegation and backup integrity:** Multi-step
  saga execution verifies retained step authority against authoritative storage
  records (`SagaStepAuthority`) and re-validates policy on every step; backup
  artifact validation always computes a full SHA-256 content digest rather than
  consulting a sampled-edge cache.
- **Bounded operator sockets, webhook deadlines, and protected CLI writes:**
  `OperatorDriverSocket` serves connections in bounded concurrent tasks that
  propagate shutdown; outbox HTTP/HTTPS webhook delivery enforces a single
  overall deadline across DNS resolution, TCP connect, TLS handshake, request
  write, and response reading; and CLI capability inventory persistence refuses
  symlinks and writes through mode-`0600` temporary files.
- **Watch, search, and columnar performance:** Idle watch stream reuse across
  Rust, Python, and TypeScript clients; incremental tokenized-text index
  checkpoint byte accounting; zero-copy ANN cache lookups; $O(N + k \log k)$
  exact nearest-neighbor selection; $O(N \log N)$ live-query key validation;
  chunked TypeScript frame buffering; and bounded columnar partition merges.

External ecosystem qualification covers one server/four databases with Better Auth,
OpenFGA, MLflow, and the synthetic todo application, including retained-state
restart and representative failure injection. Adapter candidate profile
migrations are explicit. The main repository runs product/SDK conformance and
contains no direct adapter-package imports or framework rehearsal dependency.

This is the `v0.2.5` release of RiffDB. It
provides contract-first command execution, shared public transports, durable
outcomes, provenance, outbox intent, projection frontiers, native MCP, offline
maintenance, replicated availability, and crash recovery backed by the passing
18-phase release gate receipt at
`release/evidence/deployable-application-alpha-v1.json`.

## After `0.2.5`: Role and Row-Policy Acknowledgement and Bundle V27

The changes in this section are in the source tree after the `v0.2.5` tag and
are not part of the `v0.2.5` artifacts.

- **Fix and breaking: one command writes at most 4 MiB, and a large command
  can no longer fence the coordinator (`ADR-0039` Amendment 2, `WP-1030`).**
  Before this change, an epoch whose commands together, or a single command
  of about 5.4 MB or more, could not fit one journal frame failed at the
  frame seal: every command in the epoch answered `OutcomeUnknown` and the
  coordinator was fenced. Each command is now admitted to its epoch's
  journal frame before it receives a commit sequence. A command that fits
  only a fresh epoch is moved there and commits normally. A command whose own
  write set exceeds 4 MiB, or cannot fit an empty frame, answers the
  non-retryable `ResourceLimit` with nothing written, on every retry under its
  key; that is a new refusal for commands between 4 MiB and the former
  16 MiB staged-write cap. Entity post-images count twice in the write set,
  so the cap is about 2 MiB of persisted entity data per command. Compilation
  refuses, with a source-spanned `RDB-C020` (`command_write_graph_bytes`)
  diagnostic, any command whose declared maximum write graph can pass 4 MiB
  (counting entity post-images twice, durable events once plus their 44-byte
  outbox references, each record at `min(declared_max, 1 MiB)` or its declared
  `aggregate_bytes`, and cascade deletes at their declared maximum), and lowers
  the collection input-and-write graph ceiling from 16 MiB to 8 MiB across
  compilation and bundle validation. Breaking: the durable-format identity
  advances to epoch 2, layout 1, minimum reader 7, writer 7, refusing writer-6
  and earlier stores before engine open with `RDB-FORMAT-0101
  unsupported_format`; create a new database.
- **Breaking: vector model names are bounded at 128 bytes and 32 revisions
  per field (`ADR-0039` Amendment 3, `WP-1030`).** A vector production's
  model identity and model version are each at most 128 bytes, down from 256:
  a contract whose `embed ... from (model, model_version)` inputs are
  declared wider than `string<128>`, or whose production clause names a
  longer model string, now fails to compile. Migrate those inputs to
  `string<128>`. Deploying a contract whose vector field has declared a 33rd
  model revision over the application's activated history, or a 257th
  (entity type, vector field) pair, is refused at activation with a
  source-spanned diagnostic; `riffdb application check` compares only the
  predecessor and the candidate, so the full-history check happens at deploy.
  Vector observation rows are now charged at a fixed type maximum, so a
  command embedding many vector fields fits the 4 MiB command write cap.
- **Fix: gRPC answers a bound-exceeded contract diagnostic instead of an
  internal error (`WP-1030`).** Before this change, deploying or validating
  source refused with an `RDB-C020` bound diagnostic over gRPC failed with a
  details-free internal error, because the response carried the compiler's
  value-bearing summary where the public schema admits only the code's
  registered summary. The semantic diagnostic now carries the registered
  summary with its source span; the CLI and compiler still name the bound
  and its values.
- **Security: a command no longer returns or acts on a protected row its row
  policy hides (`ADR-0424`, `WP-1022`).** Before this change, a command could
  read a row its capability's row policy hid: a `read` binding returned the
  row, a `require ... else` after a `mutate` could put the row's fields in its
  outcome, and a capability with no row-policy grant read protected rows
  unchecked. Each existing protected row a command binds is now checked against
  its binding's operation (`read` for `read`, `update` for `mutate` and
  `init_or_mutate`, `delete` for `delete`), on every path: mutating, read-only,
  saga step, reaction and reimport. What changes for applications:
  - A row the policy hides is treated as absent: the binding takes its `else`
    outcome. This is a behaviour change for a `mutate` or `delete` of a row
    the principal can neither change nor read, which previously returned
    `AuthorizationDenied` and now returns and persists the binding's `else`
    outcome. A row the principal can read but not change is still refused
    with `AuthorizationDenied`.
  - An `init_or_mutate` or `observe_or_initialize` binding of a hidden row,
    and a hidden root read, refuse the command with `AuthorizationDenied`
    and persist nothing.
  - A command that binds a protected entity is refused with
    `AuthorizationDenied` before any read unless the capability's row-policy
    grant names that entity's policy with every operation its bindings need.
    A capability with no row-policy grant can no longer run such a command.
    Saga, reaction, scheduled and reimport work runs under the starting or
    consuming capability and needs the same grant. Compiled application roles
    now also grant `read` on a protected root that a command reads.
  - A grant or revocation committed between a command's evaluation and its
    commit rolls the command back and runs it again, so the answer matches
    visibility at commit.
  - A hidden row is checked while it is read and counts against the command's
    read limits exactly as a missing key does (ADR-0424 Amendment 1). A large
    hidden row, or a hidden `delete` parent with many cascade children, can no
    longer turn the answer into `ResourceLimit`.
  - A `create` binding over an occupied key counts the existing row as a
    missing key, protected or not, and takes its duplicate outcome whatever
    the row's size. A cascade child the principal may not read is still
    deleted with its parent, but neither it nor its discovery counts against
    the command's read-state size (ADR-0424 Amendment 5). Against the
    read-target, read-dependency, entity-mutation, index-delta and index-work
    limits, every cascade counts at its declared maximum plus one children,
    so padding visible reads or writes cannot count hidden children, and a
    cascade delete past one of those limits answers `ResourceLimit` even when
    the parent has no children (ADR-0424 Amendment 6). A hidden child's
    stored image no longer counts against the evaluated-command, write-set or
    staged-write limits, and its key and read dependency no longer count
    against the evaluated-command limit. Against those limits, and the
    vector-evidence target limit, every cascade counts its declared maximum
    plus one key-only deletes at the child entity's largest key, read
    dependency, index entries and evidence, so a delete past a write limit answers
    `ResourceLimit` from its visible writes alone, whatever the hidden
    children hold (ADR-0424 Amendment 7). Hidden children no longer turn a
    write limit into the cascade's declared refusal, and a caller can no
    longer bound a hidden subtree's size. Since the refusal over a cascade's
    declared maximum counts hidden children, a caller who can create visible
    children can still learn a hidden count up to that maximum, and the same
    refusal for an undeletable hidden child (below) shows that one exists.
    Neither discloses which children are hidden, their fields or their size.
  - Fix: a command whose visible writes pass a staged-write bound before any
    sequence, such as a command emitting large events, now answers
    `ResourceLimit` with nothing written instead of failing as an
    `InternalDefect` that stopped the commit coordinator; the coordinator
    keeps serving later commands.
  - A cascade child hidden from the principal that it may not delete now
    takes the cascade's declared refusal, with nothing written, instead of
    `AuthorizationDenied`, which disclosed that a hidden child existed
    (ADR-0424 Amendment 4).
  - Fix: a cascade delete that finds no children, beside other writes, no
    longer fails as an `InternalDefect` that stops the commit coordinator;
    its writes take the canonical order and commit.
  - Fix: a cascade delete whose child entity has a vector field, beside a
    write to another entity with one that it sorts before, no longer fails
    as an `InternalDefect`
    that stops the commit coordinator; the vector evidence is read in
    canonical order and the delete commits.
  - Fix: a `bulk` cascade delete whose evaluation ends in `ResourceLimit` now
    records and returns that execution failure instead of stopping as an
    `InternalDefect`.
  - A command whose own write set exceeds the 16 MiB staged-write cap now
    answers the non-retryable `ResourceLimit` with nothing written, instead
    of the retryable `StorageUnavailable` it could never get past (ADR-0039
    Amendment 1). Group and storage capacity pressure still answer
    `StorageUnavailable`.
  - Outcomes stored before this change replay unchanged to the principal that
    received them. No request field, CLI flag, MCP argument or SDK option is
    added. See "What a command may observe" in
    `docs/security/ROW-POLICIES.md`.

- **Fix: a relationship row policy finds its rows when the aggregate root key
  is wider than `partition_by` (`WP-1022`).** A policy rule such as
  `exists DocumentGrant.by_document_subject(organization_id, document_id,
  principal.id)` probed the wrong partition when the aggregate root was keyed
  by more fields than it is partitioned by (for example key
  `(organization_id, document_id)`, `partition_by organization_id`). The
  probe failed, so the rule denied a principal that held the grant row, on
  command, query and event paths alike. The probe now reads the partition
  the related rows are stored under. Policies whose root key equals the
  partition key were not affected. No contract, request or stored format
  changes.

- **Breaking: an event-stream acknowledgement carries a batch of leases
  (`ADR-0421`, `WP-1017`).** A consumer acknowledges a whole pull in one
  request: 1 to 64 leases of one consumer, in strictly ascending `EventId`
  order, each with its own lease token, answered one per lease in request
  order. An empty, oversized, unordered or duplicated batch is refused as
  validation with nothing written. There is no cumulative form, and a single
  acknowledgement is a batch of one. What changes for applications and
  operators:
  - gRPC: `AcknowledgeEventStreamRequest` reserves fields 3 and 4
    (`event_id`, `lease_token`) and carries `repeated EventLeaseEvidence
    leases = 6`. `AcknowledgeEventStream` now returns
    `AcknowledgeEventStreamResponse`, one `EventConsumerAcknowledgement`
    (`event_id`, `result`) per lease, in place of
    `EventConsumerMutationResponse`.
  - A new answer, `EVENT_CONSUMER_MUTATION_RESULT_ALREADY_RESOLVED` (`7`;
    `already_resolved` on MCP, the CLI and the SDKs), reports an event at or
    behind the checkpoint or already acknowledged, with nothing changed.
    Resubmitting a batch after `OutcomeUnknown` under a new request id
    resolves each lease once. An event behind the checkpoint was previously
    refused as validation.
  - MCP: `riffdb_event_ack` takes `leases`, an array of `{event_id,
    lease_token}` (1 to 64 items), and one `history_incarnation`, in place of
    `event_id` and `lease_token`, and answers `{"acknowledgements":
    [{"event_id", "result"}]}` in place of `{"result"}`.
  - CLI: `riffdb event ack` takes a repeated `--lease
    COMMIT:ORDINAL=TOKEN` in place of `--event-id` and `--lease-token`, and
    prints one answer per line.
  - SDKs: the Rust SDK adds `acknowledge_events`; the TypeScript, Python and
    Go runtimes and the generated bindings gain a batch acknowledgement, and
    every single acknowledgement sends a batch of one. The generated driver
    stream `"ack"` action's input takes `leases` (1 to 64) and one
    `history_incarnation` in place of `event_id` and `lease_token`, and
    answers `{acknowledgements: [{event_id, result}]}`, so bindings generated
    before this change are refused as invalid input. Regenerate every
    application's bindings. Negative acknowledgement and
    contextual-subscription acknowledgement are unchanged and take one lease.
- **Fixed: MCP refuses a tool argument it cannot decode as validation, not
  as a retryable internal error (`MCP-023`).** A hosted `/mcp` or
  `riffdb-mcp` tool call whose arguments pass the tool's input schema but that
  the tool cannot decode or convert (for example a descending or duplicated
  `riffdb_event_ack` batch, or event id `0:0`) used to fail with JSON-RPC
  `-32603` and the retryable `RDB-MCP-BACKEND-RESPONSE` internal error, so an
  agent retried a request that could never succeed. It is now a tool error
  result whose public error has class `invalid_argument` and recovery action
  `correct_request`, names no submitted value, and writes nothing. This
  covers every fixed tool and generated named-query input (such as a cursor
  RiffDB never issued) on both MCP surfaces, and a request `riffdb-mcp`
  converts from the caller's arguments that the Rust SDK refuses to send. A
  fault in RiffDB's own adapter or bridge, such as a malformed discovered
  schema or a request the bridge builds itself, remains the internal error.
- **Outbox and event-consumer transitions commit through the journal
  (`ADR-0418`, `WP-1012`).** Under the `standard` profile every outbox claim,
  renewal, success, retry and dead letter, and every event-consumer lease,
  acknowledgement, seek and retirement, is now one frame in the ordered
  writer's group-commit journal instead of a direct database commit. None
  materializes the journal suffix first or waits for a checkpoint, so outbox
  delivery and consumer acknowledgement keep up beside ordered writes. A
  transition still returns, and an event is still delivered or a lease handed
  out, only after its frame is durable; delivery stays at least once.
  `hardened` keeps its direct commit, followers apply the transitions as
  ordinary history and refuse them as `Unavailable`, and while the journal is
  not yet open a transition is refused `Unavailable` and retried. The
  `riffdb-outbox-native-stages-v1` diagnostic keeps only the direct-commit
  stages (`gate_wait`, `engine_open`, `begin_held`, `commit_finish`), which
  only `hardened` records. Breaking: journal frame version 7 advances the
  durable format to writer 5, minimum reader 5, so a store written by a
  writer-4 build is refused with `RDB-FORMAT-0101 unsupported_format`; create
  a new database. No API, CLI, MCP, SDK or configuration surface changes.
  Fixed: a promoted follower, live or at a later start, opened its journal
  with the `standard` extent profile whatever `extent_profile` it was
  configured with; it now uses its configured profile, as an offline
  maintenance reopen of a primary now does too.
- **Checkpoints advance the journal in place, and it rotates only when full
  (`ADR-0417`, `ADR-0317` Amendments 1 and 2 as amended, `WP-1010`).** Every
  checkpoint used to move the journal to a fresh extent, and a `standard`
  database zero-filled a `320 MiB` spare for each one, on every open, restart
  and hibernation wake too. Under outbox or event-consumer delivery beside
  ordered writes, that meant a rotation and a fill about every 256 ordered
  transitions, and delivery stopped keeping up. Every checkpoint, scheduled or
  on demand, now writes its frames into the database and then advances the
  active extent's anchor in place; the journal rotates only when the active
  extent is full (about `304 MiB` of frames standard, `4 MiB` compact) or must
  be re-anchored. The spare is started only once the active extent is a
  quarter full and paced in synced 2 MiB chunks to be ready at seven eighths,
  so bootstrap and a first deploy fill no spare (`compact` starts at `1 MiB`).
  A rotation that finds no spare completes one first and counts it in the
  `riffdb-journal-spare-census-v1` shutdown diagnostic (`rotation_waits`),
  beside rotations and in-place checkpoints by trigger; if that fill fails,
  the one admission is refused with a retryable `StorageUnavailable` or
  `LimitExceeded` and the store keeps serving. Retention granularity changes:
  physical reclamation retires whole sealed extents, which now hold up to
  about `304 MiB` of frames instead of at most `128 MiB`, so pruned history in
  the newest sealed extent can stay allocated longer, and an extent that never
  fills is never retired. Backups hold fewer, larger sealed extent files. No
  configuration, stored byte or recovery rule changes.

- **One `riffdb-driverd` serves two versions of a role with read replicas.**
  A driver host with two `[[applications]]` for the same database and role
  (for example `v1` and `v2`) and `read_replica_endpoints` failed every `v1`
  query with `RDB-PROTOCOL-0101`. The hosted applications share one
  connection topology, and that topology kept only the last verified contract
  identity. A replica answer for `v1` was compared with `v2` and refused. The
  Rust application client now keeps every verified identity, up to 64. It
  checks each replica answer, and each standby before a failover, against
  the identity of the calling application. A single-application client
  behaves as before.
- **A follower killed on its own restarts.** A follower stopped without a
  clean close, while its primary kept writing, could be refused on restart
  with `replication_source` (`CorruptHistory`). Its start-up validation
  compared the event, outbox and outbox-status rows above the replicated
  validated-prefix checkpoint with a count that never included them, so any
  such row refused the open. Those rows are now counted, and the comparison
  still refuses a real mismatch. No stored byte changes.
- **`acknowledge role <Name>` and `acknowledge row_policy <Name>` in `.riffm`
  migrations.** A successor that removes, changes, or adds a `role`, or
  removes or changes a `row policy` or adds one over an existing entity, can
  no longer be deployed directly. It needs a migration that names each
  affected declaration. Previously an added role or row policy needed no
  migration. See `docs/contracts/MIGRATIONS.md`.
- **Bundle format V27 is selected only for such a successor.** Version
  selection remains least-sufficient: every other contract compiles to the
  same bytes and bundle hash as before. V27 changes no field layout. A server
  that predates V27 refuses a V27 bundle.
- **Deployment and catalog load check the acknowledgement.** Deployment
  refuses a successor that changes a role or row policy below V27 or with a
  compatibility report that does not name exactly those changes. Loading a
  stored V27 edge recomputes the changes and requires the retained migration
  bundle to acknowledge each one. Edges stored below V27 load as before.
- **Rolling upgrade.** Deploy a successor that adds, removes, or changes a
  role or row policy only after every node runs the new binary. An older
  leader admits such a successor at V26 or earlier, and a follower on the new
  binary refuses it. A migration of that kind that is already in flight must
  finish before any node is upgraded.
- **Decision-arm writes are located.** A `decide` arm that writes through a
  binding owned by another arm or consumed by another decision is refused as
  `RDB-C013` at the write, with the binding's declaration as the related
  span, instead of as `RDB-C023` at the command name.
- **`cancel_saga` settles an authority-blocked saga's pending step.** A saga
  that is `BlockedAuthority` with a forward step pending used to stay blocked
  when that step had no stored outcome, and kept `riffdb contract
  retire-before` refusing. Cancel now drops the step atomically with a check
  of its outcome: a step that committed is compensated, and a step that did
  not can never commit afterwards. A saga with no committed effect ends
  `AbortedClean` in that call. No stored record, wire message, or SDK changes.
- **Cancel rebinds a saga to the canceller's capability when it is no wider.**
  Compensation then runs under that capability, so a saga whose own capability
  was revoked or has expired terminates through one cancel by a capability of
  the same or a narrower grant. A wider canceller, such as an unscoped
  orchestrator, still cancels but never becomes the saga's authority; such a
  saga with effects to compensate parks until a no-wider capability resumes or
  cancels it. A canceller that cannot execute a compensating command leaves
  the saga parked with the reason, and a wider capability cannot then take it
  over. See `docs/contracts/WORKFLOWS.md`.
- **A saga step is refused at commit once its saga has moved on.** A step
  submitted by an executor that lost the saga (to a lease takeover, a resume,
  or a cancel) writes nothing; the current executor runs the step again under
  the same idempotency identity. Cancelling a running saga therefore refuses
  the step in flight, which is re-run and then compensated after the
  superseded executor's lease expires. See `docs/contracts/WORKFLOWS.md`.
- **Breaking: every SDK now recovers an uncertain command through one
  input-bound `RecoverOutcome` call (`ADR-0382`).** After an uncertain
  submission the Rust symbolic API, the generated Rust API, batch items that
  re-enter one at a time, the generated CLI, and the Go,
  TypeScript, and Python bindings all offer the exact request they submitted
  once to the new `CommandService.RecoverOutcome` RPC and return a stored
  outcome as the result. Previously only generated Rust commands looked the
  outcome up, and they did so by key alone, so a different request under a
  used key could be handed the earlier request's outcome as success. The
  server now derives the key and the canonical input hash from the carried
  request with its own admission code and answers only for it: a record the
  key holds for different input is the ordinary idempotency-key-reuse error.
  The call never admits, reserves, or executes, is authorized as executing the
  command would be, and is not exposed on MCP or the operator CLI; the
  key-only `GetOutcome` remains the operator and diagnostic lookup. A recovery
  call a closed connection refused locally is issued again on a fresh
  connection, at most three dispatches; one that was sent is never repeated,
  the command is never resubmitted by recovery, and the whole recovery is
  bounded by one request deadline. Kernel saga operations store no command
  outcome and still report `OutcomeUnknown`; read the saga by its identity.
  What changes for applications and operators:
  - Upgrade servers before or with clients. A client facing a server without
    `RecoverOutcome` reports a typed refusal that names the server upgrade
    (`ProtocolFailureKind::OutcomeRecoveryUnsupported`, CLI
    `outcome_recovery_unsupported`, driver `RDB-DRIVER-0102`, Python
    `OutcomeRecoveryUnsupported`) and leaves the outcome uncertain.
  - `ApplicationCommand::new` in the Rust client takes no recovery argument;
    `CommandOutcomeRecovery` is removed.
  - The generated operations catalog is now
    `riffdb-generated-application-operations/v7`; each command entry states
    its `idempotency_input`. `riffdb-driverd` refuses a V6 catalog at start.
  - Recovery is audited as its own service operation,
    `recover_command_outcome` (durable tag 63) with no new audit record
    version. A binary from an earlier release that reads such an audit
    record refuses it as corrupt data, as it does other later tags; older
    binaries are not supported on a newer store before 1.0.
  - Contextual reactions are not offered to `RecoverOutcome`: the server
    binds a reaction's idempotency value from its causation token. An
    uncertain reaction is instead re-executed by the client with the same
    causation token, selection, and command, at most three dispatches
    within one request deadline, and the server replays the stored outcome
    with no second commit. This holds for the Rust reaction APIs and, through
    the driver host, for Go, TypeScript, and Python. A reaction whose lease
    has expired or was redelivered now runs replay-only: an outcome already
    stored for it is returned (previously `authorization_denied`), a pending
    admission is never resumed and reports `outcome_unknown` (previously a
    stale token could complete it), and one with no stored outcome is still
    refused. The client returns a re-execution's answer only when it is a
    replayed outcome, `command_execution_failed`, or `idempotency_key_reuse`;
    any other answer, such as `follower_mode` or `authorization_denied`,
    reports `outcome_unknown`.
  - Fixed: resuming a stored pending admission stopped the server. Such rows
    remain in stores written by an earlier admission path. Its resuming
    request's `Started`
    audit record had never been written, and a resume that arrived just
    after another commit could not be evaluated. The resuming command now
    writes `Started` with its terminal record, success or
    `command_execution_failed`, in one transaction, and is evaluated behind
    an unpublished commit like a fresh command, so it completes exactly once.
  - The compiler refuses, as `RDB-C002`, a command that shares a saga's name,
    a command named with the reserved `__saga_` prefix, and an input named
    `__saga_op`: the server dispatches each as a saga. A contract using one
    must rename it.
  - Catalog V7's `idempotency_input` stays. Recovery does not read it; the
    driver host checks it when it loads a catalog, refusing a binding that
    is not one of the command's inputs or whose input is not a direct string
    or UUID. The Python in-process request field of that name is retired,
    and a request that names its own binding is refused as invalid input.

  **Upgrade step:** upgrade `riffdbd`, then regenerate every application and
  adapter with the new CLI (`riffdb application lock --write`) and redeploy
  the generated files with the new binaries. No data conversion is
  involved: contract bundles and plan hashes are unchanged and the records of
  a database this release opens are read as before (it opens no database of
  an earlier format; see the breaking entry below); the server only begins writing the
  new audit tag 63 for recovery calls. Regeneration changes the application lock's
  identity, as any regeneration does, so finish an in-flight installation or
  reimport campaign before regenerating; a campaign resumes only under the
  exact package it started with. See `docs/sdks/RUST.md`.
- **The `saga:` principal namespace is reserved.** `riffdb capability
  bootstrap` and `riffdb capability create` refuse a `principal_id` that
  begins with `saga:` as a validation error. A capability already stored
  under such a name stops authenticating on gRPC, HTTP/JSON, and MCP after
  the upgrade; revoke it and issue a replacement under another name. The
  daemon does not refuse to start and nothing is migrated. See
  `docs/security.md`.
- **Breaking for raw gRPC callers: a structurally invalid `riffdb.v1` request
  returns a typed validation error.** A body that fails strict decoding, or a
  request that fails conversion (for example undecodable migration bundles, an
  unspecified capability create mode, or a malformed `grpc-timeout`), now
  returns `INVALID_ARGUMENT` with `grpc-message` "request validation failed"
  and checked `riffdb.v1.PublicError` details: kind `Validation`, one
  `InvalidValue` issue at the root path. The old messages "invalid protobuf
  message" and "request failed structural validation" with empty details are
  gone; a caller that matched them must match the typed error instead. The
  details are the same fixed bytes for every such rejection and never name the
  field or carry request bytes. The Rust client now reports these as
  `ClientError::Public` with kind `Validation` instead of
  `Protocol(MissingPublicErrorDetails)`. The application session stream and
  the replication changelog and epoch-vote RPCs return the same error in place
  of their former details-free `INVALID_ARGUMENT` statuses; RiffDB's own
  session and follower clients handle it unchanged. `riffdb.app.v1` RPCs are
  unchanged. On an authenticated RPC, an unauthenticated caller receives
  `UNAUTHENTICATED`: the server now verifies the bearer credential before
  parsing `grpc-timeout`, where it previously parsed the header first.
  `CreateCapability` with a bearer credential now verifies it before decoding
  the body, and the replication RPCs verify the credential before reading the
  body. Bootstrap `CreateCapability` checks the loopback peer and the token's
  canonical form before decoding. On a database that can authenticate,
  authentication runs before readiness admission (ADR-0391 Amendment 1), and an
  unadmitted route answers `StorageUnavailable` without reading the body. There are two permanent, named exceptions: the
  unauthenticated `Health` probe, and `RestoreOfflineBackup` and
  `RestoreArchivedBackup` (ADR-0394), which refuse a missing credential before
  decoding but validate the body before verifying a presented credential,
  because the body selects how it is verified. See
  `docs/reference/ERRORS.md`. No proto, stored byte, or registry
  value changes (ADR-0391). See `docs/reference/ERRORS.md`.
- **Breaking: no upgrade from earlier databases (ADR-0399).** 0.3.0 cannot
  open databases, backups or archives written by 0.2.5 or any earlier build,
  and provides no upgrade: it refuses them at startup with
  `RDB-FORMAT-0101 unsupported_format` and changes nothing. Keep the earlier
  binary to read old data, and create a new database for 0.3.0. Until 1.0.0,
  any release that changes the durable format does the same. Every new store
  is catalog V3 and carries the marker pair (the `.riffdb-format-v1` fence at
  epoch 2, writer 7, written first, and the `.riffdb-format-v2` marker at
  epoch 2, layout 1, minimum reader 7, writer 7); no marker is advanced at
  open. Writer 7 (ADR-0039 Amendments 2 and 3) caps each command's write set at
  4 MiB, admits its journal frame before assigning a sequence, and bounds
  vector observation rows; writer 6 (ADR-0420) stores command locators as
  durable rows written with their command; and writer 5 (ADR-0418) journals
  outbox status and event-consumer transitions in journal frame version 7, so a
  store written by a writer-6 or earlier development build of this line is
  refused the same way: create a new database. `StreamChangelog` no longer negotiates a catalog version: the
  `max_catalog_version` (14) and `negotiated_catalog_version` (7) fields are
  reserved, and a peer offering any catalog other than V3 receives
  `UNSUPPORTED_CATALOG`. `riffdb storage upgrade` (with and without
  `--online`), `riffdb server upgrade-check` and `riffdbd --convert-storage`
  are removed; `cargo riffdb upgrade` only replaces the binaries, verifies
  authenticated health, and restores the previous binaries and reports the
  refusal when the new daemon refuses the store. Downgrade is not supported.
  The catalog V1 and V2 decoders and the epoch-1 and earlier epoch-2 writer
  identities are retired: they stay reserved with frozen vectors and no writer
  or runtime reader, and this note is their retirement notice (VER-006). Application export remains the
  supported way to take data out of an earlier store, with the earlier
  binary; no release imports an export as an upgrade. Same-format patch
  releases and rolling restarts with `riffdb follower switchover` open their
  stores unchanged. See `docs/upgrade-removal.md`.
- **An operator abort of an online contract migration is reported as
  `OPERATOR_ABORTED` (ADR-0388).** `riffdb.v1.ContractMigrationFailureClass`
  gains `CONTRACT_MIGRATION_FAILURE_CLASS_OPERATOR_ABORTED = 10`, and the CLI
  prints it as `operator_aborted`. An aborted operation used to report
  `INVALID_PREDECESSOR` and no backup; it now reports `OPERATOR_ABORTED` and,
  when the operation published one, the retained
  `pre-migration-<operation-id>` backup and its manifest hash. The class is
  derived when a receipt is read and is never stored: no stored byte, durable
  format or changelog payload changes, and operations aborted by an earlier
  build read the same way. Breaking for clients built before this change: they
  receive the unrecognised enum value 10 for an aborted operation. See
  `docs/contracts/MIGRATIONS.md`.
- **Generated saga facades match the saga client runtime (ADR-0409).**
  Breaking, with no migration path (ADR-0399):
  - The service reads each saga hint under one spelling only: the compiled
    saga name as the command, `__saga_op`, `saga_id` and `__await_millis`.
    It no longer reads `await_millis` or `__saga_id` as hints, so
    `await_millis` is ordinary saga input. A named `__saga_<op>__<Name>`
    command and every `__saga_start__` form are refused as invalid input; the
    empty-suffix `__saga_<op>__` form stays the operator CLI's by-identity
    path.
  - `riffdb_client_rust::ClientSagaDisposition::NotFound` is removed. The
    `StableApplicationClient` saga methods take the expected contract version,
    `get`, `await`, `cancel` and `resume` return `None` exactly for an unknown
    identity, and a wait above 30 seconds is refused before sending.
  - Generated saga methods change in Rust, Go, TypeScript and Python. `start`
    takes an optional wait and returns the disposition and instance view;
    `get`, `await` (with a required wait), `cancel` and `resume` return an
    optional view; `cancel` takes only the saga identity. The view's status
    and disposition are closed sets, and the TypeScript `outcome` union is
    removed. See `docs/contracts/WORKFLOWS.md`.
  - By-identity saga operations answer with the instance's identity
    (ADR-0409 Amendment 1). `get`, `await`, `cancel` and `resume` carry no
    expected contract version and get no serving-window check, so a facade
    for an older served version keeps working on its sagas after a newer
    version is activated; the service used to report the active version for
    them. The `StableApplicationClient` `get_saga`, `await_saga`,
    `cancel_saga` and `resume_saga` methods lose their
    `expected_contract_version` argument; `start_saga` keeps it. The saga
    view gains `contract_version` and `plan_hash` in every binding and in
    the MCP saga tool output schema, and no binding checks a by-identity
    result against its generated constants. A by-identity operation sent
    under another saga's compiled name is refused as invalid input. Every
    binding's `start` facade now checks the returned view's
    `contract_version` and `plan_hash` against its generated constants and
    refuses a mismatch as an invalid response on every transport; the Rust
    and Go facades did not check it, and the TypeScript facade compared the
    request with itself on the driver transport.
- **Causal vector reads at the primary wait for the token, not the head
  (`ADR-0412`, `WP-1004`).** The primary used to serve a nearest read only
  when the published projection frontier equalled the storage head, so under
  any concurrent write, even in another organization, a causal read of the
  caller's own write was refused `RDB-PROJECTION-0103` after its full wait.
  Each freshness class now waits only for its own condition: causal for its
  token, admission-head for the captured head, bounded for its lag, and
  available not at all. The wait is bounded by the declared `max_wait_ms`
  (250 ms for admission-head) and the request deadline, and publishes that do
  not reach the token no longer end it early. A row whose embedding was
  rewritten after the reported frontier is left out of that answer until the
  projection reaches the rewrite. A partition over the nearest candidate
  ceiling is refused at once as `RDB-QUERY-0102` instead of
  `RDB-PROJECTION-0103`. No wire message, stored record, or SDK changes. See
  `docs/getting-started/VECTOR-SEARCH.md`.
- **Generated bindings build for every feature combination and share one UUID
  rule (`ADR-0411`, `WP-1003`).**
  - A Go client generated for an application with vector inspection and no
    event stream or live query now compiles (it failed with
    `undefined: requiredU64`). Generated Rust clients build under
    `#![deny(warnings)]`: prelude helpers an application may leave unused
    carry a reasoned `dead_code` allowance. Generated Python command methods
    type-check under `mypy --strict` when every outcome of a command is
    field-less. `./scripts/check-sdk-runtimes` now builds the four bindings of
    nine feature-matrix applications (`fixtures/generated-binding-matrix/`).
  - An application `uuid` value is any 128 bits; its only text form is
    lowercase 8-4-4-4-12. The TypeScript runtime no longer requires variant
    bits `10`, so it accepts the nil UUID, `ffffffff-ffff-ffff-ffff-ffffffffffff`
    and other variants as input and decodes them from stored data. The
    generated Rust command encoder and the Go runtime now refuse uppercase or
    misplaced-hyphen text as invalid input before sending, where Rust accepted
    uppercase command input and Go reported an uncertain outcome. No wire,
    durable or schema bytes change. See `docs/reference/VALUES.md`.
- **Followers acknowledge every durable frame on the open replication stream
  (ADR-0413).** Under `commit_acknowledgement = "quorum"`, with or without a
  control plane, an administrative answer whose only durable effect is audit
  (for example `AbandonSaga` of an unknown saga) used to wait out
  `quorum_ack_timeout_ms` and return `OutcomeUnknown`, because a follower
  acknowledged such a frame only by reopening its stream. A follower now
  sends `ReplicationAcknowledgement` messages on its open stream after at
  most 32 durable frames or 20 ms of quiet, whatever the frame holds, so the
  answer is released. Breaking for raw gRPC callers, with no compatibility
  path (ADR-0399): `ReplicationService/StreamChangelog` is bidirectional. Its
  request stream is `ReplicationStreamRequest`: the first message is the
  unchanged `StreamChangelogRequest` open, and later messages are
  acknowledgements, accepted only on `Follower` and `Attach` streams. An
  acknowledgement on any other stream, or of a point the open's checks
  refuse, closes the stream with the typed refusal. A follower and primary
  must run the same release. See `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- **Quorum release counts follower acknowledgements in memory, and the hold
  persists lazily (ADR-0413 Amendments 1 and 2).** The primary used to persist
  a follower's hold on every acknowledgement, a control transaction that
  under `Standard` also checkpointed the journal and appended a hold receipt.
  With one follower attached, eight concurrent writers lost most of their
  throughput. An acknowledgement is now counted in memory after read-only
  checks. Quorum release counts only points this primary process received
  under its current epoch, so after a restart, failover or `Fork` designation
  a follower counts again only once it re-acknowledges.

  The persisted hold that retention reads advances at most once a second.
  Under `Standard` it is written inside a transaction that already writes
  the journal into the database, or by the clean close, and appends no
  receipt. Under `Hardened` it keeps its own Immediate control transaction
  and hold receipt. No wire, configuration or API change. See
  `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- **An online migration on a primary with a registered follower no longer
  retries its cutover under `local` acknowledgement (ADR-0380).** Only a
  `quorum` primary froze follower hold advances while a cutover proposal was
  open. Under the default `local` mode a follower's acknowledgement could
  commit a hold write after the proposal read its predecessor tail, which
  withdrew the proposal as `superseded` and retried it, often several times.
  Every primary that serves a registered follower now freezes hold advances
  for the proposal, so it activates on its first attempt.
- **Every online cutover attempt has one hold deadline (ADR-0380
  Amendment 3).** An attempt that cannot record `Activating` within 1,450 ms
  of parking writes ends cleanly, lets the parked writes proceed on the
  predecessor, and is tried again after a backoff of 1 s doubling to 60 s.
  After ten such attempts in a row the migration pauses with
  `proposal_attempts` and `last_withdrawal` naming the cause. Once
  `Activating` is durable, parked writes wait for the successor until their
  own deadline, taken once on arrival, instead of failing at the park
  ceiling. A hosted HTTP or MCP request that cannot authenticate because the
  swap has the routes down by its deadline, or by shortly before its
  connection's pre-authentication limit, is answered as retryable storage
  unavailability (HTTP and MCP `503`, gRPC `UNAVAILABLE`), never `401`.
  **Compatibility:** status can now report `proposal_attempts=0` with
  `last_withdrawal=deadline`; a CLI or SDK built before this change refuses
  that status as `InconsistentFields`, so upgrade them with the server. See
  `docs/contracts/MIGRATIONS.md`.
- **Followers make received frames durable in one transaction per batch
  (ADR-0415).** A follower used to spend two durable storage transactions on
  every frame it received, one to apply it and one to record its local
  acknowledged position, so under backlog its causal reads fell seconds
  behind a primary that group-commits. After it receives a frame, a follower
  now also takes the frames its connection has already delivered, never
  waiting for more, up to 32 frames within the size and transition limits of
  one frame, checks each in order, and makes them durable in one storage
  transaction that also records the acknowledged position. Any failing frame
  aborts the whole batch. Online-migration, epoch-step and first-after-attach
  frames, and the first frame of a different leadership epoch, are applied on
  their own. Reads, causal waits and stream acknowledgements see a batch only
  once all of it is durable; a batch counts as its frames toward the 32-frame
  acknowledgement bound and never takes more frames than that bound has room
  for, so no acknowledgement covers more than 32 frames. In a real-daemon test 64 held writes became durable
  on the follower in 3 transactions instead of 127. No wire, storage-format
  or configuration change. See `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- **Replication delivery never waits on an acknowledgement (ADR-0416).** A
  follower stopped tracking a sparse database, and a reopening follower
  received nothing, while the primary paced or retried one of its
  acknowledgements: the primary applied an open's acknowledgement before it
  returned the stream, and every stream ended `Unavailable` at the 30-second
  request deadline. The request deadline now bounds only a stream's
  establishment; an established stream ends at the 30-second idle limit, at
  its lifetime (15 minutes, or the caller's `grpc-timeout` when shorter), on
  a refusal, on cancellation or on keepalive failure. A `Follower` open is
  checked without writing and its position is applied as the stream's first
  acknowledgement while frames flow; its refusal closes the stream typed, and
  its cutover reports count once it is applied, never replacing a later
  open's. An absent or retired registration is still refused
  `InvalidPosition` before any frame, and the check takes no bootstrap job
  permit, so paced acknowledgements never refuse an open. The check judges
  the open's point on the primary's published history, journal included, so
  a switchover's re-attaching follower is not refused at a point the primary
  has not yet checkpointed. An acknowledgement in flight when its follower
  disconnects keeps that stream's slot, one of 16, until it ends, at most
  the 15-minute lifetime. A busy stream
  keeps one `StreamChangelog` audit pair for its lifetime. Audit change: an
  open whose first acknowledgement is refused on the stream is audited
  Started/Succeeded, with the refusal in replication telemetry, where it was
  Started/OutcomeUncertain. No wire, storage-format or
  configuration change. See `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- **A saga workload no longer makes follower acknowledgements repeat paced
  validation (ADR-0416 Amendment 1).** Every saga transition on a
  checkpointed write revoked the primary's completed validation of retained
  history, so each following acknowledgement walked the history again with
  paced rests: in a 60-second test with one saga every 500 ms, 95 to 109
  acknowledgements yielded and the slowest was recorded after 28 to 35 s.
  Each catalog namespace is now classified once as retained history or
  independent of it, on every commit path; only a write to retained history
  revokes the validation. The same test records every acknowledgement
  within 300 ms with no repeated validation. No wire, storage-format or
  configuration change. See `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- **A deployment-provisioned role credential carries the role's full grant.**
  `riffdb application deploy --provision-role`, `riffdb push
  --provision-role` and `application bind-dev-role` minted the role's unbound
  grant. Once a contract declares any row policy, the compiler withholds the role's event streams, watches and
  subscriptions from that grant, and also its queries and commands over a
  protected entity. The credential was then refused `authorization_denied`,
  for example on every event-stream consume and status call, while `riffdb
  role bind` of the same role worked. Provisioning and its credential
  rotation now bind the role for `app:<application>` exactly as `role bind`
  without `--principal-facts`, when the role declares no principal facts. A
  credential minted before this fix keeps its old grant: rerun deploy with
  `--provision-role <role> --replace-role-credential` to replace it.
  Deployment takes no facts document, so it now refuses a role that declares
  principal facts (`application_role_principal_facts_required`) or whose
  policy cannot bind `app:<application>`
  (`application_role_principal_unbindable`) before any remote change, instead
  of minting a credential with the reduced unbound grant. The error names
  `riffdb role bind --principal-facts` as the remedy. No wire message, stored
  record, role identity or lock changes. See
  `docs/getting-started/APPLICATION-MANIFEST.md`.
- **Online contract migration status reports quorum proposals (ADR-0380).**
  `riffdb.v1.OnlineContractMigrationPhase` gains `PROPOSED = 9` and
  `ACTIVATING = 10`. `ContractMigrationOperation` gains
  `followers_stage_ready = 18`, `followers_prepared = 19`,
  `followers_required = 20`, `proposal_attempts = 21` and
  `last_withdrawal = 22`, with the new `OnlineContractMigrationWithdrawal`
  enum. `riffdb migrate status` prints them. Clients built before this change
  receive the unrecognised phase values 9 and 10 for a proposed or activating
  cutover. While a proposal is open, stream-open and stream-terminal audits are
  written ahead into the proposal sidecar and committed after it ends, once
  each. A new stream is refused retryably when the sidecar is full. While a
  proposal is open, offline maintenance starts and `DemotePrimaryToFollower`
  are refused retryably with storage unavailable, a primary fence ends the
  attempt and the predecessor keeps serving, a fence request denied, failed
  or cancelled before it starts is audited through the sidecar and ends
  nothing, and a database with an active online migration is not hibernated.
  A primary restarted while `Proposed` withdraws as soon as its store opens,
  before any background writer starts; if the withdrawal is refused, start-up
  fails retryably (`class=proposed_withdrawal`). Release
  limit: followers do not yet prepare a proposed cutover. Until they do, an
  online migration on a quorum-acknowledgement primary with registered
  followers stays in `CatchingUp`, and the predecessor keeps serving. See
  `docs/contracts/MIGRATIONS.md`.
- **Quorum cutover readiness and proposal deadline are measured (ADR-0380).**
  A follower counts as stage-ready only while it trails the head by at most
  400 changelog transactions and 8 MiB of frames. The swap budget is 1,550 ms,
  so the proposal deadline is 1,450 ms, capped by `quorum_ack_timeout_ms`.
  The values come from `release/evidence/wp-958/cutover-write-park.json`, and
  `scripts/check-cutover-write-park-evidence` keeps the compiled values equal
  to them. They were measured on a development workstation and on the C3D
  bench profile.
- **An administrative write after a terminal status is admitted (ADR-0389
  Amendment 3).** `AcknowledgePromotionReceiptLoss` (`riffdb follower
  acknowledge-receipt-loss`) sent while an online backup, scrub or restore
  that already reports a terminal phase still holds the database for its last
  steps now waits up to 2 seconds for its release, as maintenance starts
  already did, instead of failing at once with `StorageUnavailable`. Past the
  wait, or when every waiting place is taken, it still returns the retryable
  `StorageUnavailable`. It never waits for a task whose phase is not terminal.
  See `docs/backup-restore.md`.
- **A contract migration carries aggregate child rows.** The migration check
  and apply derived each row's partition by evaluating the aggregate's
  partition expression, which names the root entity's key fields, against the
  row's own field IDs. A child entity gives the root key fields its own field
  IDs, so a database holding any child row (`child` in an `aggregate`) refused
  every migration as `invalid_predecessor` (`RDB-M102`), or, when the child
  field carrying the root's field ID had the same type, applied the migration
  with index entries filed under the wrong partition. The partition now comes
  from the root-key prefix of the row's own key, as history validation and
  command prefixes already derive it. Partition-scoped application export
  filters child rows by the same derivation.
- **A unified deploy whose migration check fails is a failure.** `riffdb
  application deploy --migrate`, `riffdb push --migrate`, and `riffdb migrate
  up` now exit `1` with `ok: false` when the migration check does not succeed;
  the error body is the check operation with its `phase` and `failure`.
  Previously they exited `0` and reported the refused check as a successful
  result, though nothing was applied. See `docs/contracts/MIGRATIONS.md`.
- **A unified deploy never treats an unloadable locked migration as absent.**
  `riffdb application deploy --migrate` and `riffdb push --migrate` skip the
  migration step only when the lock names no migration. When the lock names
  more than one migration into the contract, they now exit `2` with `ok:
  false`, `code: deploy_migration_ambiguous` and `recovery_action:
  apply_exact_migration`; when the one locked migration cannot be loaded, with
  `code: deploy_migration_unloadable` and `recovery_action:
  check_and_rewrite_lock`. Nothing is deployed in either case. Previously a
  load failure was read as "no migration" and the deploy went on to submit the
  contract without migrating, which the server then refused as
  `locked_contract_requires_migration`. See `docs/contracts/MIGRATIONS.md`.
- **A new partition's first provider query no longer waits behind other
  partitions.** In a database with a dozen or more warm `pattern_index`
  (`long_pattern_v1`) or `text_index` partitions receiving writes, the first
  query on a new partition could fail with `RDB-QUERY-0102`. The guidance
  said `refresh_contract` / `pin_active_module`, but nothing was wrong with
  the contract. The single background provider worker rebuilt every changed
  partition before it built the new one, so the build overran the 250 ms
  readiness window. A read-after-write on a warm partition could fail the
  same way. The worker now builds partitions that a request is waiting on
  before, and between, the rebuilds of partitions that nobody is waiting on.
  See `docs/riffql/LONG-PATTERN.md`.
- **A provider still building is a freshness refusal, and clients retry it.**
  When an exact provider (exact text, long pattern, exact predicate, nullable
  predicate or tokenized `text_index`) is still building or rebuilding at the
  end of its 250 ms readiness window, or a RiffQL query is the first demand of
  a cold columnar or vector source, the query now returns
  `RDB-PROJECTION-0103` (`retry` / `retry_later`), as ADR-0164 requires when a
  bounded freshness wait expires. It used to return `RDB-QUERY-0102` with
  `refresh_contract` / `pin_active_module`, which sent callers to fix a
  contract that was fine. The Rust client now retries `RDB-PROJECTION-0103`
  with backoff within `QueryOptions` `maximum_attempts` (default 3), and never
  starts a retry that would end past the caller's deadline; the Python,
  TypeScript and Go clients get the same retry through `riffdb-driverd`.
  `RDB-QUERY-0102` stays for queries the contract or module cannot serve,
  degraded or unregistered sources, bound overruns and exhausted provider
  capacity. Callers that matched `RDB-QUERY-0102` to detect a warming
  provider should match `RDB-PROJECTION-0103`. See `docs/reference/ERRORS.md`.
- **A row-policy caller is refused every event projection (ADR-0116,
  ADR-0111 Amendment 1).** A caller whose capability carries row policy
  could read, through a named `source projected` query, an event projection
  whose source event declares no `policy_anchor`. The aggregate could include
  events emitted for rows the caller cannot see. The named query now returns
  `AuthorizationDenied` for any event projection, anchored or not, as the raw
  `QueryProjection` RPC already did, until a policy-safe event-projection
  provider exists. Callers without row policy are unchanged. No wire, storage
  or contract change. See `docs/riffql/LANGUAGE.md`.
- **Offline retention and compaction refusals name their storage cause.**
  When offline `riffdb retention status`, `retention hold add|remove`,
  `retention projection-detach|projection-reattach`, `retention prune` or
  `riffdb storage compact` fails, the JSON error keeps its command `code` and
  `message` and adds `storage_error` (the closed storage failure kind, such as
  `incompatible_format`, `corrupt_data` or `unavailable`), `reason` (its
  public-safe text, also appended to the human line), `remedy`
  (`create_new_database` or `use_newer_release` for a format refusal, else
  null) and `format_refusal` (the retained and binary format identities and
  the next command, as `riffdb storage preflight` reports them, or null).
  Previously every such failure printed only the generic command code, so a
  store another release wrote and a path with no store were indistinguishable.
  No path or stored value is disclosed. See `docs/configuration.md`.
- **A failed offline prune is reported as fencing only when fencing refused
  it.** `riffdb retention prune` reports `retention_prune_refused` (with the
  binding fencing input) only when the store shows the target is beyond the
  maximum permissible watermark. Any other failure, such as a corrupt
  tombstone chain, a store it cannot write, or a write that failed after
  earlier sub-ranges committed, now exits `2` with `code:
  retention_prune_failed`, the typed cause above, and `prune_progress`:
  `requested_target`, `watermark_before`, `watermark_after` and
  `history_pruned` (null when either watermark could not be read). Previously
  every prune failure whose status still read was reported as refused by
  fencing, and its cause was discarded. The JSON fencing refusal also now
  carries `type: local`, `code: retention_prune_refused` and its `message`
  beside the fencing fields; before, the code appeared only on the human line.
- **`riffdb outbox archive inspect` refuses a signed database ID.** The hex
  database ID must be exactly hex digits; a leading `+` was accepted before
  and is now refused as invalid input. See
  `docs/operations/LOCAL-OUTBOX-ARCHIVE.md`.
- **A follower reports `storage_unavailable` while it applies a cutover.**
  While a follower applies a replicated online-migration cutover, its reads
  can briefly answer the retryable `storage_unavailable`; retry them. The
  window is now documented in `docs/operations/FOLLOWER-ADMINISTRATION.md`.
- **A control store without a control plane names a remedy that exists.**
  `riffdbd` refused such a database by telling operators to run
  `riffdb cluster member remove`, and a disagreeing acknowledgement policy by
  naming `riffdb cluster policy`; neither command ships in this release. The
  refusals now say to start the node with the release that created its control
  store without deleting the store, and to set the acknowledgement settings to
  the replicated policy or remove them. A configuration refused after
  operational logging starts, such as this one, now carries its
  `RDB-CONFIG-0001` text as the `refusal` attribute of the `RDB-LOG-0004`
  start failure record; before, the record said only `cause: config`. See
  `docs/operations/TROUBLESHOOTING.md`.
- **Cluster operator surface.** `riffdb cluster status`, `riffdb cluster
  policy` and `riffdb cluster member add|promote|remove|replace` call the new
  operator-only `AdminService/GetClusterStatus` and
  `AdminService/ChangeCluster` RPCs through the service's authorization and
  audit. They add no MCP tool. Removing a voter runs the voter-drop barrier:
  the change is refused with `cluster_barrier_not_covered`, and the
  membership is unchanged, unless the remaining voters alone hold every write
  that was quorum-acknowledged before the barrier started. `riffdb cluster
  init` creates a one-voter cluster of a primary configured for a control
  plane that holds no control store, under a random cluster id, refuses a
  quorum policy (no follower can count in one voter) with
  `cluster_invalid_policy` or `cluster_acknowledgement_out_of_range`, and
  answers `cluster_already_initialised` on a node that holds one; the plane
  starts at the next daemon start. See
  `docs/operations/CLUSTER-ADMINISTRATION.md`.
- **Control-plane configuration.** `[server.replication.control_plane]` (or
  `[databases.<alias>.replication.control_plane]`) configures a node's Raft
  control plane: its dedicated cluster listener, endpoint and TLS identity,
  member CA, member certificate and key, replication credential, lease and
  clock-rate bound. `riffdbd` refuses, with `RDB-CONFIG-0001` and a remedy
  before any listener opens, a control plane without its listener, member CA
  or certificate; a member CA that equals, shares a key with, issued or was
  issued by an application client CA; an application server certificate
  under the member CA; a member certificate without `clientAuth` and
  `serverAuth`, valid for more than 90 days or not naming its TLS identity;
  and a clock-rate bound outside 1,000 to 100,000 ppm. `voters`,
  `lease_duration_ms` and `election_timeout_ms` are removed from
  `[server.replication]`; `voters` refuses start naming `riffdb cluster init`
  and `member add`, and `auto_failover = true` needs a control plane and
  quorum acknowledgement. The Helm chart adds
  `server.replication.controlPlane` with a cluster Service and a
  NetworkPolicy admitting only the listed members to the cluster port. See
  `docs/operations/CONTROL-PLANE-CONFIGURATION.md`.
- **Control-plane registrations (`ADR-0410` decision 4, `CPC-012`).**
  `cluster init` and `member add` give each member a random registration
  hold, shown in `cluster status`. A designated primary registers every
  other member and learner at its own lineage (after a failover with the
  hold at its anchor; a learner added later awaiting its bootstrap) before
  it admits any write at its epoch. Each registration is the same
  `RegisterFollower` row and hold, written atomically with one audit record
  under the `riffdb-control-plane` service principal and the designation's
  epoch, authorized only by the node's applied designation, vote and
  membership, and idempotent by hold id; no request or configuration can
  ask for one. An operator `follower retire` of a current member's
  registration refuses with `registration_conflict`. The replication
  administration record gains a `control_plane` origin, which changes its
  schema hash: stores written by an earlier build are refused at open, as
  for every durable format change before 1.0. See
  `docs/operations/CLUSTER-ADMINISTRATION.md`.
- **Registrations are not acknowledgements (`ADR-0410` Amendment 2).** A
  control-plane registration pins retention but counts toward no write
  release, voter-drop barrier, or cutover count until its member
  acknowledges under the primary's epoch, so a retried command at a new
  primary's anchor is not released by registrations alone.
- **Joining a node (`ADR-0414`, `CPC-030`).** `member add` no longer takes
  `--node-id`: the designated primary mints the learner's node id and
  registration hold, and answers that the outcome is unknown when it cannot
  register the hold. `ClusterLearner.node_id` (field 1) is removed and
  reserved. `member add --join-file` and `cluster status --join-file` write
  a `riffdb.cluster-join/v1` file, which a new node names as `join_file` in
  `[server.replication.control_plane]`. The file's `designated_node_id`
  names the designated primary (`ADR-0414` Amendment 1): `member add` names
  the answering node, and `cluster status --join-file` names the applied
  designee or is refused with `cluster_no_designee`. The joiner creates its control store with
  that membership in the store's first transaction and writes a join marker,
  and refuses start, changing nothing, for an unreadable file, a file that
  does not record it, a primary store, another cluster's file, or a marker
  without its store. `cluster init` now writes its seed in the control
  store's first transaction. See
  `docs/operations/CLUSTER-ADMINISTRATION.md`.
- **A joiner needs only its join file (`ADR-0414` Amendments 1 and 2).**
  The join file gains `database_id` and `history_incarnation`, read from the
  writing node's own store, and `ClusterStatus` gains them as fields 7 and 8.
  A node with `[server.replication.control_plane]` started as a follower
  configures no source: `[server.replication_source]` beside it refuses
  start (`control_plane_with_replication_source`). An empty directory's
  first bootstrap goes to the member the file designates under the node's
  own hold, naming the file's lineage at epoch 1; a node with a store names
  its store's lineage; and each stream after that opens to the designated
  primary the plane applies. A file whose incarnation the designee refuses
  as `FOREIGN_LINEAGE` refuses start as `RDB-CONFIG-0001`
  (`control_plane_join_file_stale`) with the remedy to regenerate it.
- **A member that is not the designee says so (`ADR-0414` Amendment 3).**
  A control-plane member that is not the applied designated primary answers
  a member `ReplicationService/StreamChangelog` on its cluster listener, after
  binding the stream to the member, with the new
  `REPLICATION_REFUSAL_NOT_DESIGNEE` (12); a node still starting, or one whose
  plane has applied no designation, still answers `UNAVAILABLE`. A joiner
  whose file names a former designee now refuses start as
  `control_plane_join_file_stale` instead of retrying forever, and a member
  with a store re-reads its applied designation and streams from the member
  it names. Clients that do not know the value treat it as an unknown
  refusal, which fails closed.
- **Replication protocol revision 3 (`ADR-0410` Amendments 6 and 7).**
  `StreamChangelogResponse` gains `sender_lineage` (field 10, the new
  `ReplicationSenderLineage`), set only on a bootstrap manifest, and
  `designee_node_id` (field 11), set only on a `NOT_DESIGNEE` refusal. A
  bootstrap receiver judges the sender's stated history against its control
  vote and requires the artifact to continue into it, so a bootstrap
  interrupted across a leadership epoch step resumes instead of failing as
  `STALE_EPOCH`. A joiner retries a round whose `NOT_DESIGNEE` answers name a
  member its file records, or name different nodes, and refuses start as
  `control_plane_join_file_stale` only when they all name one node the file
  does not record. Both ends refuse a peer of another revision as
  `UNSUPPORTED_FORMAT`: upgrade every member of a cluster together.
- **Replication before the first deployment.** A primary that awaits its
  first contract deployment now serves `ReplicationService/StreamChangelog`,
  as it already served follower registration. It used to refuse every stream
  as `storage_unavailable`, so a node joining a cluster formed before any
  deployment retried forever and never became ready.
- **Member replication streams (`ADR-0393` decision 8, `CPC-024`).** The
  cluster listener now serves `ReplicationService/StreamChangelog` to
  members. A follower under a control plane streams from the designated
  primary's cluster listener and presents its member certificate; the
  connection verifies the primary's member certificate for its recorded
  `tls_identity` against the member CA. An attached-follower role state
  keeps its lineage and hold. A stream that names a
  member's registration hold is served only there, bound to a member
  certificate valid for that member alone, and is otherwise refused with the
  new `REPLICATION_REFUSAL_NOT_MEMBER` (11); on the cluster listener a
  stream that names no hold, such as a follower's tail behind an epoch step,
  is served only under a certificate valid for exactly one member and is
  otherwise refused the same way. A follower whose own member certificate
  its control plane would refuse now refuses to start
  (`RDB-CONFIG-0001`) instead of following. A bound stream whose
  certificate expires or whose member is no longer recorded is closed at its
  next acknowledgement. Streams without a member's hold keep their rules on
  the application listener. See
  `docs/operations/CONTROL-PLANE-CONFIGURATION.md`.
- **Member streams write no audit, and a switchover pauses only for an
  attached target (`ADR-0387` Amendment 8, `CPC-005`, `CPC-013`).** A
  switchover closed admission while its target's stream reopen was an
  audited operation, so a target whose stream ended as the hold began (at
  the idle limit, say) could not reopen it, and every retry paused writes
  for the lease duration and answered `cluster_target_behind`. A member
  stream (bound to a recorded member on the cluster listener, any phase but
  fence evidence) now writes no `StreamChangelog` service audit; the primary
  logs its establishment as `RDB-LOG-0313` and its end as `RDB-LOG-0314`,
  each member, code and reason at most once a minute with a `suppressed`
  count. A primary closed for a hand-off serves member streams; closed for
  any other reason it refuses them as `unavailable` before they start. A
  switchover now refuses at once a target holding no established member
  stream, and otherwise first waits at most the lease
  duration, still serving, for the target to acknowledge the primary's tail
  (`ADR-0387` Amendment 9, after etcd's `MoveLeader`); only then does it
  close admission, so the pause covers only the drain. A target that does
  not catch up, and any switchover within the lease duration after a
  reverted hold, answers `cluster_target_behind` with admission never
  closed. See
  `docs/operations/CLUSTER-ADMINISTRATION.md` and
  `docs/operations/TROUBLESHOOTING.md`.
- **Breaking: an expression is at most 32 levels deep in every language
  (ADR-0426).** A leaf (literal, path, parameter) is one level, each operator,
  `is null`, `exists` or `when` guard adds one, and parentheses add none, so at
  most 31 comparisons can be joined by `&&` or `||`. RiffQL had no depth bound,
  and a long enough `&&` chain aborted `riffdbd`; reactive predicates were
  bounded only by node count (about 1,000 levels); a migration `require` chain
  aborted the CLI. A deeper RiffQL expression is now refused with `RDB-QS006`,
  a reactive predicate with `RDB-RS001`, and a contract, row-policy or
  migration expression with `RDB-S006`. A query module deployed with a
  deeper expression fails to recompile on upgrade, so redeploy it first with
  the long equality chain rewritten as one membership test,
  `field in $set` with a `Set<...>` parameter, or split the query. A row policy
  with exactly 32 unparenthesized operator levels, accepted before, is also
  refused; parentheses no longer count against the bound.
- **Language front ends refuse malformed source with located diagnostics
  (ADR-0426).** Two contract shapes that panicked the compiler (an index option
  after an unknown index field, and a `reference` whose field lists differ in
  length) are `RDB-C004` and `RDB-C018`; a contract expression IR refuses for
  depth is `RDB-C020` (`expression_nesting`), never internal `RDB-C023`. The
  RiffQL formatter spells `\b` and `\f` so every valid string survives module
  compilation, and a canonical form that does not reproduce its query is the
  compiler defect `RDB-QM011`. `RDB-QP001` points at the mistyped literal,
  `riffdb contract explain` reports `path:line:column`, and each bound of
  `list<T, a..b>` has its own span.
- **A mistyped or retired backup name in a restore no longer breaks backups
  and restart.** `riffdb backup restore` of a name that holds no published
  backup, or of a retired name, on a ready database was accepted and ended
  `failed_closed` / `artifact_unavailable`; every later `backup create` then
  ended `artifact_invalid` and the next `riffdbd` start refused the database
  (`RDB-LOG-0004`, `CorruptData`, `receipt_reconciliation`). The restore is now
  refused before any receipt is written, as the non-retryable
  `validation_failed` (`not_found` or `retired`), and the database keeps
  serving. An archive restore (`riffdb storage restore --archive`) of such a
  name wrote its receipt and drained the database to offline before failing
  closed; it is now refused the same way, with no receipt and no drain. A
  store that an earlier build left with such a failed restore receipt opens
  again: a failed-closed restore that resolved no backup manifest binds no
  artifact, so startup no longer requires its backup. See
  `docs/backup-restore.md`.
- **Creating a backup with a used name is no longer a retryable storage
  failure.** `riffdb backup create` of a name that an earlier create, a
  retirement or a published backup already holds answered the retryable
  `storage_unavailable`, so a retrying client looped forever. It is now
  refused before any receipt is written as the non-retryable
  `validation_failed` (`already_exists`). See `docs/backup-restore.md`.
- **Retiring a mistyped or retired backup name is a refusal, not an internal
  defect.** `riffdb backup retire` of a name with no succeeded create was
  answered `internal_defect`, failed the maintenance lifecycle closed and
  reported an authoritative integrity failure in health; retiring a name
  already retired answered the retryable `storage_unavailable`. Both are now
  refused before any receipt is written as the non-retryable
  `validation_failed` (`not_found` or `retired`), and the database keeps
  serving.
- **A retried retirement no longer blocks recovery of an interrupted
  restore.** When a backup had a retirement that failed before it moved the
  backup and a later retirement that moved it, a restart that had to recover
  an interrupted restore publication refused the store as corrupt. It now
  accepts the pair, as ordinary startup already did.
- **A mistyped archive name no longer takes the database offline.**
  `riffdb storage restore <backup> --archive <name>` on a ready database
  looked the archive name up only after it had written the restore receipt
  and drained the database, then failed closed as `artifact_unavailable`. An
  archive name the database does not configure is now refused before any
  receipt or drain, as the non-retryable `validation_failed` (`not_found` at
  `archive_name`), and the database keeps serving. See
  `docs/backup-restore.md`.
- **A succeeded migration's backup can be retired.** The
  `pre-migration-<operation-id>` backup a contract migration keeps had no
  create receipt, so `riffdb backup retire` refused it and nothing could remove
  it. Once its migration has succeeded it is now retired like a created backup;
  its restore and a second retire are then refused as `retired`. The backup of
  a migration that has not succeeded stays unretirable. No receipt format
  changes. See `docs/backup-restore.md`.
- **A file that is not a store is no longer called an earlier release's
  store.** `riffdb storage preflight`, and `riffdbd` start, reported a file at
  the database path that is not a redb container (and has no format marker) as
  `retained=alpha-2.0 ... written by another release`. It is now the
  unsupported-format refusal with `reason=not_a_store`, naming no retained
  identity. The offline `riffdb retention` and `riffdb storage compact`
  refusals name the same cause: `incompatible_format` with the remedy
  `create_new_database` and no `format_refusal`. An unmarked redb store is
  still an earlier release's. See `docs/compatibility.md` and
  `docs/configuration.md`.
- **CLI break: a failed-closed maintenance operation exits 1.** `riffdb backup
  operation`, and `backup create`, `backup restore`, `backup retire`, `storage
  restore` or `storage scrub` when their answer is already terminal, printed a
  `failed_closed` operation as `ok: true` and exited 0, so a script polling to
  the terminal state could not tell failure from success. They now print the
  domain error `maintenance_failed_closed` (`ok: false`, details are the
  operation with its failure class) and exit 1. The golden
  `backup.restore.terminal.jsonl` changes to its failed form and
  `backup.operation.failed_closed.jsonl` is added (ADR-0404 Amendment 3). See
  `docs/backup-restore.md`.
- **A retirement that failed before moving the backup no longer consumes its
  name.** A `backup retire` that failed closed before renaming the backup (for
  example while draining) left the backup published but refused every later
  restore and retire of that name. The name now stays restorable and
  retirable until a retirement actually moves the backup (ADR-0050 amendment,
  backup name refusals and failed retirement). See `docs/backup-restore.md`.
- **Wire break: three new validation codes name a backup-name refusal.**
  `riffdb.v1.ValidationCode` gains `VALIDATION_CODE_ALREADY_EXISTS = 9`,
  `VALIDATION_CODE_NOT_FOUND = 10` and `VALIDATION_CODE_RETIRED = 11`. A
  create, restore or retire refused for its backup name carries one issue at
  `backup_name` (field 3) with the code for its cause, in place of
  `invalid_value` at the root; the CLI prints `validation_failed: <code>` for
  every validation error. A decoder from an earlier build rejects the new
  values as invalid public-error details (ADR-0050 amendment, backup name
  refusals and failed retirement). See `docs/backup-restore.md`.
- **Wire break: maintenance before the first contract is a contract mismatch
  with no version.** On a bootstrapped database with no contract, every
  offline-maintenance RPC (create, restore, archive restore, retire, scrub and
  operation status) answered the retryable `storage_unavailable`, so
  `riffdb backup create` told the operator to retry a request that could not
  succeed until a contract was deployed. Each is now refused before any
  receipt, read or authorization with the non-retryable `contract_mismatch`;
  nothing is written. `ContractMismatchDetails.active_contract_version` becomes
  `optional uint64` and is absent for this refusal only; the domain detail is
  `Option<ContractVersion>`. The CLI prints `contract_mismatch: no active
  contract; deploy one` and MCP adds `detail` with the same text. The Rust
  SDK's `PublicError` displays `contract_mismatch: no active contract; deploy
  one`, and the driver host sends that text as the `RDB-CONTRACT-0101`
  message, so the TypeScript, Python and Go SDKs show it too. A decoder
  from an earlier build rejects the absent version as invalid details
  (ADR-0062 Amendments 1 and 2). See `docs/backup-restore.md` and
  `docs/reference/ERRORS.md`.
- **The 256-key conflict ceiling counts distinct keys (ADR-0177 decision
  2).** Every mutating binding derives its aggregate's conflict key, so 257
  creates into one `conflict_key (organization_id)` aggregate, or 256 creates
  beside a bulk command's cascade-delete loop, failed to compile with an unlocated
  internal `RDB-C023`, and the conflict manager refused more than 256 declared
  keys even when they were duplicates. Derivations with the same key schema
  and structurally equal expressions now count once. More than 256 distinct
  keys is `RDB-C020` (`command_conflict_keys`) at the binding whose derivation
  crosses the ceiling, and a command declares at most 4,096 keys before
  deduplication. The locked key set and plan hashes are unchanged. `riffdb
  contract explain` and the explain RPC and MCP tool now report
  `conflict_key_count` as the distinct count, where it was the raw count of
  derivations.
- **A delete beside a bulk command's loop is a located diagnostic.** A bulk
  command deletes only in its `for` loop (ADR-0107, ADR-0126), and the one
  ordinary delete is admitted only outside a bulk command (ADR-0151). A
  `delete` beside the loop, for example of another aggregate's row beside a
  folder's cascade, failed with an unlocated internal `RDB-C023` at the
  command name; it is now `RDB-C045` at that delete.
- **Wire change: authentication precedes readiness, and an unselected database
  is an authentication failure (ADR-0391 Amendment 1).** On gRPC an anonymous
  `Execute` answered `UNAUTHENTICATED` on a `Ready` database but
  `StorageUnavailable` on one still awaiting its first contract, so a caller
  without a credential could tell the two apart. Every `riffdb.v1`,
  `riffdb.app.v1`, offline-maintenance and contract-migration RPC on a database
  in `DeploymentRequired`, `Ready` or `Exhausted` now authenticates first: a
  missing or unauthenticatable credential gets the same answer in each stage
  (`UNAUTHENTICATED` on `riffdb.v1`; on `riffdb.app.v1` the existing
  `PERMISSION_DENIED` "application operation is not authorized"
  `AuthorizationDenied` envelope), and an authenticated caller gets the
  admission answer it got before. A `riffdb-database` selector that selects no
  database (unknown, malformed, duplicated, or absent while several databases
  are hosted) now gets that same answer: gRPC `UNAUTHENTICATED` where it was
  `StorageUnavailable`, and hosted MCP `401` where it was `404`. REST already
  answered `401`. A known alias whose database cannot authenticate yet (before
  bootstrap, while starting or stopping, during offline maintenance, in
  recovery) still answers `StorageUnavailable`, on `riffdb.app.v1` too, before
  its body is read. A revoked credential on `riffdb.app.v1` is likewise refused
  with the `CapabilityRevoked` envelope before the body is read. Unauthenticated
  health is unchanged. No proto, stored byte or registry value changes. See
  `docs/reference/ERRORS.md`, `docs/security.md` and
  `docs/operations/MULTIPLE-DATABASES.md`.
- **Only an authenticated request parks behind a contract cutover (ADR-0380
  Amendment 4).** A gRPC request took an inbound permit (256 per process) and a
  `CutoverHoldGate` permit before it authenticated, and REST took its in-flight
  permit first, so anonymous requests parked behind a cutover could exhaust the
  permits or the 4,096 waiter slots and get an authenticated write answered
  `Overloaded` or `StorageUnavailable`. Every surface now selects the database
  and authenticates first; a caller that fails is answered at once, during a
  cutover as at any other time, and holds no permit or waiter slot. While a
  committed swap has no routes to authenticate against, a request waits for the
  successor's routes holding neither, until they are installed, its own
  deadline, or shortly before its connection's pre-authentication deadline
  (now on gRPC too); a wait that ends first is answered retryable
  `StorageUnavailable`. `StreamChangelog`, `PromoteFollower` and
  `DemotePrimaryToFollower` authenticate before they wait. A restore and the
  control-plane RPCs take their gate permit in their handler, after
  authenticating or checking the member certificate; bootstrap
  `CreateCapability` and credentialed `Health` take none. No proto,
  configuration or stored byte changes. See `docs/contracts/MIGRATIONS.md` and
  `docs/security.md`.

## Product Binaries

- `riffdbd`
- `riffdb`
- `riffdb-driverd`
- `riffdb-mcp`

Comparison, fixture, conformance, and safety runners are not shipped products.

## Compatibility

Public protocol, durable records, storage, contract IR, generated schema, MCP,
CLI output, backup manifest, and maintenance receipt formats are versioned.
This artifact carries `release/durable-format-manifest-v1.json` plus the exact
compatibility fixture inventory and release-pair table used to generate it.
The current identity is durable epoch 1, writer 5 (`0.2.5`). Downgrade is unsupported. See
`docs/compatibility.md`. The source tree after `v0.2.5` changes the identity
and removes every upgrade path described in this section; see "Breaking: no
upgrade from earlier databases" under "After `0.2.5`".

The manifest distinguishes the redb layout and each maintenance, migration,
and format-upgrade receipt family rather than treating coincident numeric
versions as interchangeable. Every supported edge names both source and target
release labels.

Daemon startup now compares the retained format marker before redb open and
prints `RDB-FORMAT-0101` with the sole safe action on mismatch. Operators can
run the same source-free check with `riffdb storage preflight`. The declared
same-epoch writer transitions to writer 5 are available only through the offline,
verified-backup-bound, restartable `riffdb storage upgrade` command. New
physical backups carry the exact format marker and compatible restore range;
legacy range-less backups require their source release.

Capability persistence preserves the original migration-only V2 schema and
uses V3+ for installation and operational authority. The reader contains one narrow recovery
case for the historical build that emitted the additive installation
field under V2's compact identity; new writes never reproduce that collision.

## Offline Contract Migration

Offline migration supports exact direct-parent migration through additive, structural,
and key/ownership gates. The operator workflow is available only through the
shared gRPC administration service, Rust SDK, and CLI with dedicated
`MigrateContract` authority. It retains an immutable pre-migration backup,
publishes a fully validated same-filesystem stage atomically, fences predecessor
writes, and recovers or rolls back before readiness. MCP and application
drivers intentionally expose no migration operation.

## Reactive Applications

RiffDB supports compiler-proved partitioned domain-event streams, bounded durable
consumers, live named queries, and contextual agent subscriptions. The
TicketDesk Application Source V4 example provides queue and detail watches
through an application-owned authenticated SSE relay and crash-safe generated
reaction helpers across Rust, TypeScript, Python, and MCP. Reactive delivery is
at least once and partition ordered; it is not raw CDC or exactly-once external
effect delivery.

## Replicated Availability and Archive Backup

`riffdbd --mode follower` provides authoritative-changelog shipping
(`riffdb.changelog-frame/v3`), gap-free resume, follower reads under the
existing `Causal`, `Bounded`, and `Available` freshness vocabulary, audited
follower registration and retirement with sequence hold budgets, quorum commit
durability and automatic failover (`ADR-0337`), explicit incarnation-fenced
primary promotion (`riffdb follower fence-primary` and `riffdb follower promote`),
and changelog-derived incremental archive backup and sequence-targeted restore
(`riffdb storage restore-archive`). Cascading followers and multi-primary writes
remain outside the 0.2.x scope.

## Operational Search and Multi-Step Sagas

RiffQL named queries support typo-tolerant fuzzy BM25 (`bm25_fuzzy`), bounded
highlighted snippet extraction (`snippet`), English Porter stemming, and
reciprocal rank fusion (`hybrid_rrf`) across generated Rust, Go, TypeScript,
Python, and MCP surfaces (`ADR-0338`). Multi-step durable saga coordination
persists atomically through authoritative tables and V3 changelog records so
online backups and replicated followers retain complete saga state.

## License

RiffDB is offered under either the MIT License or the Apache License, Version
2.0, at your option. The release bundle includes `COPYRIGHT`, `LICENSE-MIT`,
and `LICENSE-APACHE`.

Copyright © 2026 Kevin O'Shea and O'Shea & Sons, LLC.

## Destructive Restore Warning

Restore preserves `DatabaseId`, advances the durable `history_incarnation`, and
may rewind both authoritative sequence spaces to the backup frontier. Clients
that send their observed incarnation receive a typed mismatch instead of
silently binding a destroyed-suffix observation to new history. Clients that
do not participate remain unvalidated; discard every post-frontier locator,
cursor, session, sequence expectation, authorization observation, and
idempotency assumption after destructive restore.

## Evidence Qualification

- The product server uses redb. The isolated Fjall comparison fails the
  unchanged semantic conformance profile, so its report contains no eligible
  performance samples and this release makes no redb-versus-Fjall speed claim.
- Published redb, canonical PostgreSQL-versus-public-RiffDB, and semantic
  workload results are revision-specific. They carry their methodology, raw
  samples, storage medium, durability mode, and checked report hashes.
- Deliberately unsafe PostgreSQL counterexamples are correctness evidence only
  and are excluded from every performance result.
- Crash verification inventories 38 crash boundaries, executes the 18 required
  process-matrix cases, consumes named owner-package evidence for the
  remainder, and records zero production synchronization gaps.
- Replication verification records the receipted six-criterion replication and
  archive-restore acceptance campaign under
  `release/evidence/replication/replication-acceptance-v1.json` and the
  `PERF-008` emitter stability disclosure under
  `release/evidence/replication/perf-008-emitter-disclosure.md`.
- The bundle includes an installed-binary demo. It is distinct from the full
  source-checkout acceptance run and uses no Cargo or test harness.
- Release sign-off remains unsigned until the acceptance commands pass at the
  release revision and a maintainer records the architecture-review decision.

See `docs/architecture/DESIGN-DECISIONS.md` and `release/evidence/`.
