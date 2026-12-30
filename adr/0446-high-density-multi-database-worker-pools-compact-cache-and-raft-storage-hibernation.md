---
adr: "0446"
title: High-Density Multi-Database Worker Pools Compact Cache And Raft Storage Hibernation
status: accepted
tier: guarantee
date: 2026-12-29
accepted: 2026-12-29
acceptance: 'maintainer, in session, 2026-12-29'
requires: [ADR-0317, ADR-0387, ADR-0444, ADR-0445]
amends: [ADR-0444]
supersedes: []
requirements: []
packages: [WP-1059, WP-1060, WP-1061, WP-1062, WP-1063]
obligations: []
review_triggers:
  - Any shared worker pool would allow one database's blocking, scrub, retention, or projection workload to starve sibling databases' concurrency permits or leak DatabaseAlias/seam scoping across tasks.
  - Compact cache sizing would weaken redb durability profiles, crash recovery, or validated-prefix invariants.
  - Storage-only Raft hibernation would stop or delay OpenRaft heartbeats, close <alias>.control.redb, weaken ADR-0387 leader leases or rollback detection, drop a committed write during wake, or race with promotion/demotion cutover.
  - A Raft database would wake into the wrong replication role (e.g. primary after being deposed while hibernated) or skip persisted vote fencing.
---
# ADR-0446: High-Density Multi-Database Worker Pools Compact Cache And Raft Storage Hibernation

## Context

`ADR-0444` lifted RiffDB's Raft multi-database ceiling to 512 databases per
process and coalesced peer heartbeats via `AppendBatch`, reducing idle Raft
network traffic by 20x–40x. However, three engine-level resource overheads still
prevent packing 500 quiet HA databases onto modest multi-zone nodes:
1. Every open database allocates fixed `redb` caches (`12 MiB` primary +
   `4 MiB` derived sidecar + up to `16 MiB` locator cache ceiling) regardless
   of database size.
2. Every open database spawns ~15–25 dedicated OS threads (blocking port
   driver, projection, columnar, exact text, saga, retention, scrub, source,
   registration, telemetry, outbox), producing ~5,500–6,500 OS threads per
   `riffdbd` Pod at 500 resident Raft databases.
3. `ADR-0444` Decision 4 forbade `idle_hibernate_seconds` on Raft databases
   because standalone hibernation shuts down the entire database graph, which
   would stop OpenRaft heartbeats and trigger spurious failovers.

Eliminating these three bottlenecks without weakening `ADR-0387` consensus
safety, `ADR-0317` durability, or per-database fault isolation requires
changes inside `crates/riffdb-storage-redb` and `crates/riffdb-server` under
guarantee-tier review.

## Decision

1. **Configurable per-database `cache_profile` (`WP-1059`).** Add
   `[databases.<alias>.limits] cache_profile = "standard" | "compact"` (default
   `standard`) and expose `RiffDBDatabase.spec.limits.cacheProfile`.
   - `standard` retains existing cache budgets (`12 MiB` primary `redb`,
     `4 MiB` derived sidecar, `16 MiB` locator cache ceiling).
   - `compact` bounds per-database caches to `2 MiB` primary `redb`,
     `512 KiB` derived sidecar, and `1 MiB` locator cache ceiling while
     leaving commit durability, journal framing, and MVCC semantics untouched.
2. **Process-wide shared bounded worker pools and lazy optional workers
   (`WP-1060`).**
   - Introduce shared process-wide bounded worker pools for blocking reads,
     background scrub, online retention, projection materialization, source
     publication, registration maintenance, and telemetry sampling. Every
     submission carries its explicit `DatabaseAlias` scope and acquires a
     per-database bounded concurrency permit (respecting
     `max_blocking_operations` and preventing one noisy database from starving
     sibling databases).
   - Lazily defer spawning optional contract-driven workers (`columnar_worker`,
     `exact_text_adapter`, `saga_worker`, `outbox_worker`) when a database has
     no active contract or its active contract does not declare that feature;
     activate the worker atomically upon contract deployment/migration.
   - Preserve independent per-database error handling and shutdown: a worker
     fault on database A marks only database A unhealthy/stopped and never
     terminates the shared pool or sibling databases.
3. **Storage-only hibernation for idle Raft databases (`WP-1061`, amends
   `ADR-0444` Decision 4).** Permit `idle_hibernate_seconds` on Raft-enabled
   databases exclusively as **storage-only hibernation**:
   - **What stays resident:** The database's `ControlPlane` (OpenRaft state
     machine), `<alias>.control.redb`, `ControlVoteCell`, rollback marker,
     `AppendBatch` peer transport, and `HibernatableDatabaseRoute` remain
     resident and active so heartbeats, leader leases, elections, and rollback
     quarantine semantics are 100% unchanged.
   - **What hibernates:** After `idle_hibernate_seconds` with zero active
     application/replication jobs, commits, outbox deliveries, or open streams,
     `riffdbd` cleanly drains and closes the database's data `redb`, derived
     sidecar, and data workers (`CleanCloseState::Clean`), releasing file
     descriptors and data caches.
   - **Single-flight wake and role safety:** Any incoming client RPC,
     replication stream open/frame, control-plane promotion, demotion, or
     backup/maintenance operation wakes the data store in a single flight
     under the current applied control-plane designation and persisted vote
     fence (`vote_fence` keyed by `DatabaseId`). A primary deposed while
     hibernated wakes directly as a follower (never admitting writes under a
     stale epoch).
4. **End-to-end verification and documentation (`WP-1062`).** Extend
   `scripts/check-operator-e2e` (live `kind` + RustFS) and update
   `docs/operations/KUBERNETES-OPERATOR.md` and
   `docs/operations/MULTIPLE-DATABASES.md` to cover the full packed
   multi-tenant configuration.

### Amendment 1 (2026-12-29): Shared Conflict Deadline and Telemetry Workers (`WP-1063`)

Extends Decision 2 to `crates/riffdb-conflict` so active writers across all
512 hosted databases cannot exceed the process-wide `O(1)` thread ceiling:

- **Shared deadline wheel:** Production `ShardedConflictManager` instances
  register waiter deadlines onto one process-wide `OnceLock`
  `riffdb-conflict-deadlines` worker keyed by `(Instant, manager_id, waiter_id)`
  holding only `(Weak<Inner>, Weak<Waiter>)`. Dropping a manager purges its
  pending entries; deterministic `with_test_scheduler` (Loom/Shuttle/unit)
  retains its local isolated `TimerQueue` unchanged.
- **Shared telemetry dispatcher with per-manager fairness:** Production
  `ConflictTelemetry` routes events through one process-wide `OnceLock`
  `riffdb-conflict-telemetry` worker with a bounded per-manager in-flight
  permit count (`DEFAULT_TELEMETRY_QUEUE_CAPACITY`, or explicit test capacity)
  and a bounded process-wide channel so one noisy database cannot starve
  sibling observers, while preserving nonblocking lock progress, panic
  isolation around observer callbacks, and per-manager
  `dropped_telemetry_events()`.
- **Invariant preservation:** Conflict key ordering, shard locking, lease
  cancellation, and waiter wakeup semantics remain strictly per-manager and
  unchanged.

## Options considered

1. **Keep per-database dedicated threads and cap HA clusters at ~100–150 DBs:**
   Rejected. Leaves 3x–4x unnecessary compute cost on the table for quiet
   hobby/developer HA clusters and hits container `pids.max` limits before CPU
   or memory limits.
2. **Hibernate OpenRaft along with data storage (full sleep + cold wake):**
   Rejected. Breaks Raft leader leases, quorum availability, and automatic
   failover whenever a majority of quiet voters hibernate simultaneously.
3. **Shared/lazy worker pools + compact cache profile + storage-only Raft
   hibernation (Chosen):** Preserves 100% of `ADR-0387`/`ADR-0444` consensus
   safety while reducing 500-DB idle footprint from ~6,000 threads / ~14 GiB
   RAM to <200 threads / ~1–3 GiB RAM.

## Consequences

- A single 3-node multi-zone cluster can comfortably pack up to 512 quiet HA
  databases with automatic failover, strict per-database quotas, and fast
  single-flight wake.
- First request to a storage-hibernated Raft database pays one clean redb open
  latency (~10–40 ms); workloads needing zero wake latency simply omit
  `idle_hibernate_seconds`.
- Full cold-object-storage parking (evicting data files off PVC to S3/GCS)
  remains explicitly deferred to a future record.

## Standing design tests

- **Interface safety:** `cache_profile` and `idle_hibernate_seconds` cannot
  disable durability, vote fencing, rollback detection, or quorum
  acknowledgements; no Raft database can hibernate its control store or wake
  into a deposed primary role.
- **Scale:** Shared pools cap process-wide OS threads at a bounded constant
  independent of database count (`O(cores)` instead of `O(databases)`);
  per-database permits bound concurrency per alias; single-flight wake bounds
  concurrent wake waiters.

## Checks

- Public-boundary cache, worker-pool thread-ceiling, and Raft storage-only
  hibernation integration tests in `tests/`.
- Deterministic multi-database Raft hibernation + failover/deposition seam
  simulation in `crates/riffdb-sim` verified by `./scripts/seam-sim-sweep`.
- `./scripts/check-operator-e2e` live `kind` + RustFS acceptance run.
