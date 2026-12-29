---
adr: "0444"
title: Multi-Database Raft Control Planes Sharing One Cluster Listener
status: accepted
tier: guarantee
date: 2026-12-28
accepted: 2026-12-28
acceptance: 'maintainer, in session, 2026-12-28'
requires: [ADR-0387, ADR-0393, ADR-0414, ADR-0423, ADR-0443]
amends: [ADR-0387, ADR-0414, ADR-0443]
supersedes: []
requirements: []
packages: [WP-1050, WP-1051, WP-1052, WP-1053]
obligations: []
review_triggers:
  - "Two databases would share one Raft log, one ControlStorePort file, one ControlClusterIdV1, one LeadershipEpoch, one ControlReleaseGate, or one rollback quarantine file."
  - "A control-plane failure, rollback quarantine, election, or switchover on one database would fence writes or reads, close admission, or drop member streams on a sibling database."
  - "A Raft-enabled database would be permitted to hibernate (idle_hibernate_seconds) or be removed online while its <alias>.control.redb still belongs to an active cluster."
  - "AppendBatch coalescing would delay lease send-time stamping, weaken ADR-0387 leader-lease safety, change single-database unary Append behavior, or exceed bounded batch item/byte limits (64 items, 512 KiB)."
  - "Any change to riffdb-replication (OpenRaft) or <alias>.control.redb durable layout would be introduced without a separate storage/consensus ADR."
---
# ADR-0444: Multi-Database Raft Control Planes Sharing One Cluster Listener

## Context

`ADR-0387` and `ADR-0414` already designed storage (`<alias>.control.redb`),
rollback quarantine (`<backup_root>/.maintenance/control-rollback.v1`), gRPC
control-plane routing (`GrpcDatabaseRoutes.control_endpoints` keyed by
`DatabaseAlias`), and wire framing (`ControlPlaneWireClient` tagging every RPC
with `x-riffdb-database`) per database. However, `crates/riffdb-server`
currently holds one singleton `HostState` and five sibling seam states inside
`SeamNodeState`, and `control_plane_host::configure` / `check_startup` refuse
more than one database (`ServerConfigError::ControlPlaneDatabase`).

Because the Raft control plane is the only path providing automatic failover,
running dense HA clusters for hobby/developer and multi-tenant managed tiers
(hundreds of mostly-quiet databases sharing one 3- or 5-node cluster) requires
lifting `ControlPlaneDatabase` up to RiffDB's existing
`MAX_DATABASES_PER_PROCESS` (512) ceiling while coalescing peer heartbeats so
512 resident Raft groups do not generate ~4,096 uncoalesced unary RPCs/sec per
node.

## Decision

1. **One independent Raft control plane per database, zero cross-database fate
   sharing.** Each database configured with `[databases.replication.control_plane]`
   owns its own `<alias>.control.redb`, `ControlClusterIdV1`, `ControlNodeIdV1`,
   `ControlPlane` instance, `LeadershipEpoch`, `ControlReleaseGate`,
   `CutoverHoldGate`, `HostState`, `registrations::State`,
   `cluster_administration::State`, `member_streams::State`,
   `member_registration_log::State`, `replication_follower_refusal::State`, and
   per-database rollback quarantine marker. Databases never share a Raft log,
   election, designation, primary placement, or write fence. A single 3- or
   5-node cluster may simultaneously host Database A's primary on Node 1 and
   Database B's primary on Node 2.
2. **One shared mTLS cluster listener per node, strictly validated.** Up to
   `MAX_DATABASES_PER_PROCESS` (512) databases per `riffdbd` process may enable
   `[databases.replication.control_plane]`. All Raft-enabled databases on one
   node MUST declare identical node-level listener identity and TLS material
   (`listen`, `endpoint`, `tls_identity`, `member_ca`, `member_crl`,
   `certificate_chain`, `private_key`), or startup fails closed
   (`ServerConfigError::ControlPlaneListenerMismatch`). Each database retains
   its own independent `join_file`, replication policy, and `data_dir` /
   `backup_root`. Outbound peer channels are pooled to one mTLS HTTP/2
   `tonic::transport::Channel` per peer (`O(members)` sockets).
3. **Additive transport-level `AppendBatch` heartbeat coalescing.** Add one
   bounded control RPC method `ControlRpcMethodV1::AppendBatch` in
   `crates/riffdb-proto/src/control_rpc.rs` (canonical framing with committed
   wire fixtures, max `64` entries per batch, max `512 KiB` encoded request or
   response, each entry bounded by `Append`'s existing per-message limit).
   - **Single-DB invariance:** When a node hosts only one Raft database, the
     transport sends plain unary `Append` directly (zero behavioral change for
     single-DB `0.3.0` clusters).
   - **Multi-DB coalescing:** When `>= 2` Raft databases share a peer, a
     per-peer outbound coalescer above `ControlPlaneWireClient` batches
     concurrent `Append` requests and flushes when `64` items accumulate or a
     `5 ms` window expires (whichever occurs first). Because OpenRaft records
     heartbeat send time *before* calling the transport, a `<= 5 ms` batching
     wait strictly tightens lease credit (conservative; `ADR-0387` Decision 5
     and 7 invariants are unchanged).
   - **Server demux and rollback compatibility:** The cluster listener verifies
     `ADR-0393` mTLS peer identity and deadline once per batch, validates each
     entry's `DatabaseAlias`, dispatches entries to each database's
     `ControlPlaneRpcHandler`, and returns one bounded batch response. If a
     peer returns `UNIMPLEMENTED` for `AppendBatch`, the sender falls back
     cleanly to unary `Append` on that peer.
4. **Coexistence, hibernation, and online reload boundaries.** Standalone
   databases without `[databases.replication.control_plane]` may coexist on the
   same node provided they have no `<alias>.control.redb` beside them
   (`ControlStoreWithoutControlPlane` remains strictly enforced per database).
   Raft-enabled databases MUST NOT configure `idle_hibernate_seconds`. Online
   config reload may add a new Raft-enabled database without disturbing sibling
   Raft groups, refuses drift to shared node-level cluster listener settings,
   and refuses online removal of any database whose `<alias>.control.redb` or
   active Raft group is still present (requiring explicit `member remove` and
   offline retirement first).
5. **Zero changes to OpenRaft or durable control-store format.**
   `crates/riffdb-replication`, `<alias>.control.redb` layout, and
   `proto/riffdb/v1/admin.proto` remain 100% compatible with single-database
   `0.3.0` deployments with zero migration.
6. **Kubernetes Operator lift (`ADR-0443` amendment).** `WP-1053` lifts
   `riffdb-operator`'s single-DB Raft guard to `<= MAX_DATABASES_PER_PROCESS`
   (512) `RiffDBDatabase` CRs per `mode: raft` `RiffDBCluster`, provisioning
   per-database join-file Secrets, independent per-DB Raft reconciliation, and
   per-DB `<db>-primary` / `<db>-followers` `EndpointSlice` routing driven by
   `preferredPrimaryByDatabase`.

## Options considered

1. **Single shared Raft group governing all databases on a cluster:** Rejected.
   Pins all primaries to one node, couples rollback quarantine and failover
   blast radius across tenants, and breaks `ClusterInit` / `ControlStoreV1`.
2. **Independent per-database Raft groups capped at 64 without coalescing:**
   Rejected. Prevents packing hundreds of quiet hobby/developer HA databases
   onto one 3-node cluster without paying ~4,096 unary heartbeat RPCs/sec.
3. **Independent per-database Raft groups (up to 512) + transport-level
   `AppendBatch` coalescing (Chosen):** Keeps OpenRaft and durable storage
   untouched, preserves single-DB unary `Append`, reduces 512-DB heartbeat RPC
   rate by 20x–40x over `O(members)` HTTP/2 connections, and delivers full
   per-tenant fault isolation and active-active primary balancing.

## Consequences

- Managed hobby/developer HA clusters can pack up to 512 quiet HA databases
  onto one 3- or 5-node cluster (sized for resident redb/control stores and
  file descriptors) while keeping idle heartbeat traffic to ~100–200 batched
  RPCs/sec per node.
- Single-database deployments pay zero coalescing overhead and remain wire-
  compatible with mixed-version rolling upgrades via `UNIMPLEMENTED` fallback.
- Cross-database atomic transactions remain intentionally out of scope
  (`AGENTS.md` Boundary 10).

## Standing design tests

- **Interface safety:** No config key, CLI flag, RPC, or CRD allows sharing a
  control store across databases, hibernating a Raft voter, silently dropping
  an active Raft voter via reload, or bypassing per-database rollback
  quarantine.
- **Scale:** Hard ceiling of `MAX_DATABASES_PER_PROCESS` (512) per node;
  `AppendBatch` bounded at `64` items / `512 KiB` / `5 ms`; pooled per-peer
  HTTP/2 channels bound sockets to `O(members)`; per-DB `EndpointSlice`
  routing avoids unbounded Pod labels.

## Checks

- Public-boundary multi-database Raft integration tests in `tests/` proving
  independent primaries, switchover, failover, fail-closed config validation,
  `AppendBatch` coalescing + `UNIMPLEMENTED` fallback, and sibling isolation
  under rollback quarantine and partition.
- Committed canonical `AppendBatch` wire fixtures in `crates/riffdb-proto`.
- Deterministic multi-database seam simulation in `crates/riffdb-sim` verified
  by `./scripts/seam-sim-sweep --budget change`.
- `./scripts/check-consensus-confinement`, `./scripts/check-operator-crds`, and
  `riffdb-operator` multi-DB Raft reconciliation tests.
