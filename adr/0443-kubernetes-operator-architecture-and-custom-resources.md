---
adr: "0443"
title: Kubernetes Operator Architecture And Custom Resources
status: accepted
tier: surface
date: 2026-12-28
accepted: 2026-12-28
acceptance: 'maintainer, in session, 2026-12-28'
requires: [ADR-0050, ADR-0063, ADR-0202, ADR-0387, ADR-0393, ADR-0414]
amends: []
supersedes: []
requirements: []
packages: [WP-1043, WP-1044, WP-1045, WP-1046, WP-1047, WP-1048, WP-1049]
obligations: []
review_triggers:
  - The operator would automatically invoke cluster promote --accept-loss, follower rebootstrap, voter replacement without explicit declarative spec intent, or an unconfirmed destructive restore.
  - The operator would manage Raft members with a Kubernetes StatefulSet, reuse a removed member's tls_identity, clone a PVC, or share a backup_root PVC across Raft members.
  - The operator would share a CA key or certificate between application TLS and member TLS, issue a member leaf exceeding 90 days, or weaken loopback bootstrap authentication on riffdbd.
  - crates/riffdb-operator would depend on riffdb-replication, riffdb-server, riffdb-storage-*, test-fixtures, or an OpenSSL/non-rustls TLS stack.
  - A CRD schema or golden manifest under fixtures/operator/crds/ would change without regenerating fixtures and human review.
---
# ADR-0443: Kubernetes Operator Architecture And Custom Resources

## Context

The standalone Helm chart (`release/helm/riffdb/`, `ADR-0202`) deploys one
single-replica `StatefulSet` per release. Operating a Raft control-plane
cluster (`ADR-0387`, `ADR-0393`, `ADR-0414`) or a multi-database managed
service on Kubernetes requires reconciling monotonic member identities without
ordinal reuse, multi-step `cluster init` / `member add --join-file` /
`member promote` choreography, zero-downtime rolling upgrades via
`cluster switchover`, per-database primary/follower `EndpointSlice` routing,
online multi-database `ConfigMap` reconciliation, and S3-compatible off-cluster
backup/PITR lifecycle orchestration.

Because `riffdbd` already owns Raft consensus, fencing, failover, re-attachment,
and rollback detection, a Kubernetes operator is purely a control-plane
orchestration client over RiffDB's existing audited `AdminService` RPCs. This
record fixes the crate boundary, pinned dependencies, CRD surface, TLS modes,
and non-negotiable safety boundaries for `crates/riffdb-operator` without
modifying `riffdbd` or delaying `0.3.0`.

## Decision

1. **First-party Rust crate and dependency confinement.** Add workspace crate
   `crates/riffdb-operator` (library + binary `riffdb-operator`), obeying
   `#![forbid(unsafe_code)]`, edition 2024, empty default features, and zero
   `test-fixtures` leakage. It sits in the top client layer alongside
   `riffdb-cli`, depending only on `riffdb-client-rust`, `riffdb-proto`,
   `riffdb-types`, `riffdb-errors`, and `riffdb-config` (never
   `riffdb-replication`, `riffdb-server`, or storage crates). External
   dependencies are pinned exact with `default-features = false` and rustls+ring
   only: `kube = "=5.3.0"` (`client`, `rustls-tls`, `ring`, `derive`, `runtime`,
   `ws`), `k8s-openapi = "=0.29.0"` (`v1_33`, `schemars`), and existing workspace
   crates (`schemars = "=1.2.3"`, `tokio`, `serde`, `serde_json`, `clap`,
   `tracing`, `sha2`, `hmac`, `base64`, `chrono`, `uuid`).

2. **CRD surface (`riffdb.dev/v1alpha1`).** Expose five closed, bounded CRDs
   whose JSON schemas are committed as golden YAML fixtures under
   `fixtures/operator/crds/`:
   - `RiffDBCluster`: manages either a `standalone` multi-database pool
     (`1..=512` databases, online `ConfigMap` reload, `idle_hibernate_seconds`)
     or a `raft` HA cluster (`3` or `5` voters, optional learners) as individual
     `Pod` + `PVC` pairs with a monotonic `nextInstanceSequence` counter (never
     a `StatefulSet`), per-member `Service`, peer-scoped `NetworkPolicy`, and
     quorum-aware `PodDisruptionBudget`.
   - `RiffDBDatabase`: binds one canonical database alias (`[a-z][a-z0-9_-]{0,63}`)
     to a `RiffDBCluster`, owns selector-less `<db>-primary` / `<db>-followers`
     `Service` + `EndpointSlice` routing, manages loopback bootstrap (`managed`
     via `pods/exec` running `/usr/local/bin/riffdb ... capability bootstrap`
     or `external` Secret) and lineage-preserving credential rotation. Enforces
     one database per `raft` cluster until multi-DB Raft lands in `riffdbd`.
   - `RiffDBBackup` and `RiffDBScheduledBackup`: immutable one-shot and cron
     backups persisting a UUIDv7 `operationId` before calling
     `CreateOfflineBackup` on the designated primary, syncing the verified
     closed inventory (`manifest.riffdb` + fixed files + sealed extents,
     strictly excluding `.maintenance/`) to S3-compatible object storage via a
     read-only `riffdb-operator backup-sync-agent` sidecar, and reclaiming local
     PVC space strictly via `RetireOfflineBackup`.
   - `RiffDBRestore`: immutable one-shot restore supporting `newCluster` /
     `newDatabase` disaster/PITR recovery (mandatory for Raft; downloads verified
     backup + optional archive via initContainer before `RestoreOfflineBackup` /
     `RestoreArchivedBackup`) and confirmed `inPlace` standalone restore
     (`confirmReplaceCurrentDatabase: true`).

3. **TLS modes and `ADR-0393` CA separation.** Support three explicit modes on
   `RiffDBCluster.spec.tls.mode`: `internal` (operator mints two strictly
   disjoint ECDSA P-256 CAs via `riffdb-config::x509` and rotates `<= 90d`
   single-SAN member leaves and server leaves), `certManager` (reconciles
   cert-manager `Certificate` CRs against distinct `applicationIssuerRef` and
   `memberIssuerRef`), and `external` (BYO Secrets). Every mode refuses shared
   App/Member CAs and leaves exceeding 90 days.

4. **Strict safety guardrails (`AGENTS.md` Boundary 11).** The operator never
   automatically runs `cluster promote --accept-loss`, `follower rebootstrap`,
   voter replacement on pod/PVC loss or `control_plane_rollback_detected`
   quarantine, or in-place Raft restore. Voter replacement runs only from an
   explicit declarative `spec.maintenance.replaceVoter` entry, allocating a new
   monotonic `tls_identity` and empty PVC before `ChangeCluster(ReplaceVoter)`.

5. **Packaging.** Keep `release/helm/riffdb/` unchanged for standalone
   operator-free deployments and add `release/helm/riffdb-operator/` to install
   the operator, CRDs, RBAC, and optional starter cluster/database CRs.

## Standing design tests

- **Interface safety:** No CRD field exposes raw `riffdbd` flags, Raft terms or
  epochs, `--accept-loss`, automatic voter replacement, shared App/Member CAs,
  mutable `:latest` image tags, or unconfirmed destructive restores. All
  operator mutations pass through `riffdbd`'s audited `AdminService` RPCs, and
  secret bytes never enter CRD specs, statuses, events, or logs.
- **Scale:** Every cluster bounds voters (`<= MAX_REPLICATION_VOTERS_V1`),
  databases (`<= 512` standalone; `1` raft until multi-DB Raft), backup names
  (`BackupNameV1`), in-flight operations, and per-RPC deadlines. Per-database
  `EndpointSlice` routing avoids unbounded Pod labels.

## Checks

- `scripts/check-workspace-policy`, `scripts/check-crate-graph`,
  `scripts/check-consensus-confinement`, `scripts/check-shipped-binary-features`,
  `cargo deny check`, and `cargo machete`.
- `scripts/check-operator-crds` (golden CRD YAML parity) and
  `scripts/check-operator-helm-render` (operator chart render parity).
- Deterministic mock-apiserver & mock-admin-port reconciliation and crash-retry
  tests in `crates/riffdb-operator`, plus `scripts/check-operator-e2e` against
  an ephemeral `kind` cluster and RustFS S3 store.
