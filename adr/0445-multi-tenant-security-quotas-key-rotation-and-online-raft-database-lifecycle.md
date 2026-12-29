---
adr: "0445"
title: Multi-Tenant Security Quotas Key Rotation And Online Raft Database Lifecycle
status: accepted
tier: surface
date: 2026-12-29
accepted: 2026-12-29
acceptance: 'maintainer, in session, 2026-12-29'
requires: [ADR-0393, ADR-0443, ADR-0444]
amends: [ADR-0443, ADR-0444]
supersedes: []
requirements: []
packages: [WP-1054, WP-1055, WP-1056, WP-1057, WP-1058]
obligations: []
review_triggers:
  - A digest-key reload would drop a key ID still referenced by live tokens or silently accept world-readable or malformed key files.
  - Soft-limit online reload would permit mutating immutable database fields (path, backup_root, projections_root, outbox, extent_profile, or cluster listener TLS).
  - DeprovisionPolicy default would change from Retain to Delete, or a Raft database would be deleted/reclaimed without explicit opt-in and clean retirement across members.
  - Operator NetworkPolicy egress or port 7443 ingress allowlists would expose the cluster metadata IP (169.254.169.254) or Raft port 7444 to non-member pods.
  - A CRD schema under fixtures/operator/crds/ would change without regenerating fixtures and human review.
---
# ADR-0445: Multi-Tenant Security Quotas Key Rotation And Online Raft Database Lifecycle

## Context

`ADR-0443` and `ADR-0444` enable a single 3- or 5-voter `riffdbd` cluster to
host up to 512 independent Raft databases sharing one mTLS cluster listener.
Deploying packed multi-tenant clusters securely in production (for example,
hundreds of isolated databases sharing one GKE cluster behind a regional edge
gateway) exposes five concrete gaps across `riffdbd` and `riffdb-operator`:
`StorageQuotaPaths` checks legacy `.journal`/`.format` names instead of current
`.riffjournal*`/`.control.redb` files, `metrics_listen` only exports the first
database's metrics, `riffdbd` cannot rotate `capability_keys`/`idempotency_keys`
or adjust soft quotas online, `riffdb-operator` does not expose `riffdbd`'s
per-database limits, `compact` extents, application-listener mTLS `client_ca`,
HTTP/MCP listeners, or strict egress `NetworkPolicy` rules, and adding or
reclaiming a Raft database on a live cluster is not yet automated without
restarts or disk leaks.

This record fixes the public config, CRD, network-policy, metrics, and
day-2 lifecycle surfaces needed in RiffDB itself while keeping SaaS billing,
userland identity, and fleet control planes strictly outside this repository
(`AGENTS.md` Boundary 12).

## Decision

1. **Accurate total per-database storage quota and multi-DB usage metrics
   (`WP-1054`).** Update `ServerDatabaseResourceGovernor` to measure all
   current owned files (`.redb`, `.riffjournal`, `.riffjournal.checkpoint`,
   `.riffjournal.next`, sealed `.riffjournal.ext.*`, `.derived`,
   `.control.redb`, `.riffdb-format*`, `projections_root`, `outbox_root`, and
   optional `backup_root`) under bounded cached accounting so one tenant cannot
   exhaust a shared PVC. Upgrade `RunningTelemetryExporter` (`metrics_listen`)
   to a process-wide registry exporting bounded, cardinality-safe per-database
   usage gauges/counters (`database` label, fixed categories) for all `1..=512`
   hosted databases.
2. **Online digest-key rotation and soft-limit reload (`WP-1055`).** Permit
   `riffdbd`'s config/file watcher to hot-reload `capability_keys` and
   `idempotency_keys` (promoting a new active signing key ID while retaining
   prior verifying key IDs until expired, failing closed on invalid/insecure
   files or key-ID removal) and to update soft per-database limits
   (`max_storage_bytes`, `max_write_rps`, `write_burst`, `max_read_rps`,
   `read_burst`) online without restarting or weakening immutable-field guards.
3. **Multi-tenant operator CRDs, mTLS, NetworkPolicy, and PVC expansion
   (`WP-1056`).** Extend `RiffDBDatabase.spec.limits` with `extentProfile`,
   `maxStorageBytes`, `maxWriteRps`, `writeBurst`, `maxReadRps`, `readBurst`,
   `maxBlockingOperations`, `blockingWorkerThreads`, `maxCoordinatorCapacity`,
   and `suspended: bool` (removes public `EndpointSlice` addresses while
   preserving data and Raft membership). Extend `RiffDBCluster` with
   `listener.clientCaSecretRef` (enforcing edge-to-pod mTLS on port `7443`),
   `listener.bounds.maxPreAuthConnectionsPerPeer`, optional `listener.http` and
   `listener.mcp`, `network` ingress/egress `NetworkPolicy` controls (applied
   to both standalone and Raft clusters, default-denying non-allowlisted egress
   including link-local metadata), and monotonic PVC expansion.
4. **Automated digest-key rotation and zero-`pods/exec` bootstrap (`WP-1057`).**
   Add opt-in `RiffDBCluster.spec.security.keyRotation` (appends new key
   versions and retires keys older than `maxCapabilityLifetime + grace` without
   restarts) and `bootstrap.mode: initAgent` (loopback bootstrap without
   requiring `pods/exec` RBAC).
5. **Zero-restart online Raft DB add, opt-in delete/reclaim, and automatic
   primary balancing (`WP-1058`).** Add an audited Raft database retirement
   handoff in `riffdbd` so a cleanly retired Raft group releases its
   `<alias>.control.redb` lock online without restarting sibling databases.
   Extend `riffdb-operator` with zero-restart online add of new `RiffDBDatabase`
   CRs onto live Raft clusters, opt-in `DeprovisionPolicy::Delete` /
   `ArchiveThenDelete` (never default; takes verified S3 backup when requested,
   retires Raft group, and reclaims all `<alias>` files across member PVCs),
   and rate-limited `spec.maintenance.primaryBalancing: auto | manual` via
   lossless `ChangeCluster(SwitchoverTo)`.

## Standing design tests

- **Interface safety:** Default `DeprovisionPolicy` remains `Retain`; PVC
  shrinks, key-ID drops, shared App/Member CAs, immutable-field drift, and
  unretired Raft deletion fail closed; no SaaS billing or userland auth enters
  CRDs or `riffdbd`.
- **Scale:** Multi-DB metrics cap label cardinality to `<= 512` aliases × fixed
  categories; disk accounting is bounded and cached; primary auto-balancing
  rate-limits switchovers to one in-flight per cluster.

## Checks

- Public-boundary engine tests in `tests/` (`WP-1054`, `WP-1055`, `WP-1058`).
- Public-boundary operator tests in `crates/riffdb-operator/tests/`, plus
  `./scripts/check-operator-crds` and `./scripts/check-operator-helm-render`.
