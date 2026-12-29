# Kubernetes Operator

RiffDB provides a first-party Rust Kubernetes Operator (`riffdb-operator`, `ADR-0443`) for deploying and operating multi-database standalone pools, high-availability Raft clusters, automated TLS and credential rotation, and off-cluster S3-compatible backups and point-in-time restores.

## Choosing Between the Standalone Helm Chart and the Operator

RiffDB intentionally maintains two complementary Kubernetes packaging paths:

| Deployment Need | Recommended Path |
| --- | --- |
| Single-replica standalone `riffdbd` without CRDs or cluster-wide controllers | `release/helm/riffdb/` ([Helm Operations](HELM-OPERATIONS.md)) |
| Multi-database standalone pools (`1..=512` databases) with online reload and hibernation | `release/helm/riffdb-operator/` + `RiffDBCluster` (`mode: standalone`) |
| 3- or 5-voter HA Raft clusters (`1..=512` databases) with automated joins, failover routing, rolling switchover upgrades, and S3/RustFS backups | `release/helm/riffdb-operator/` + `RiffDBCluster` (`mode: raft`) |

Installing the operator does not modify or deprecate `release/helm/riffdb/`.

## Installing the Operator

Install the operator, `riffdb.dev/v1alpha1` CRDs, and least-privilege RBAC with Helm:

```bash
helm install riffdb-operator ./release/helm/riffdb-operator \
  --namespace riffdb-system \
  --create-namespace
```

Key installation controls:

- **Single-namespace mode:** pass `--set namespaceScope=my-namespace` to restrict watches and RBAC from a `ClusterRole` to a namespaced `Role`.
- **Disable `pods/exec`:** if every `RiffDBDatabase` uses `bootstrap.mode: external` (pre-created operator credentials `Secret`), pass `--set rbac.allowManagedBootstrapExec=false` to remove `pods/exec` from RBAC completely.
- **cert-manager integration:** pass `--set rbac.allowCertManager=true` when clusters use `tls.mode: certManager`.
- **Optional starter cluster:** pass `--set starterCluster.enabled=true` (and optionally `--set starterCluster.mode=raft --set starterCluster.voters=3`) to create an initial `RiffDBCluster` and `RiffDBDatabase` in the release namespace.

The operator container (`release/container/Dockerfile.operator`) runs as fixed non-root user `65532:65532` with `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, dropped Linux capabilities, and `/healthz` + `/readyz` HTTP probes on port `8081`. It never requests `delete` permissions on `PersistentVolumeClaim` objects.

## Custom Resources (`riffdb.dev/v1alpha1`)

The operator owns five bounded custom resources whose canonical OpenAPI schemas are committed under `fixtures/operator/crds/` and synced into `release/helm/riffdb-operator/crds/`:

1. **`RiffDBCluster`**: Manages either a `standalone` multi-database pool (`1..=512` databases, online `ConfigMap` reconciliation, per-database idle hibernation) or a `raft` HA cluster (`3` or `5` voters plus optional learners, hosting `1..=512` independent Raft databases sharing one mTLS cluster listener with transport-level `AppendBatch` heartbeat coalescing per `ADR-0444`). Raft members are always reconciled as individual `Pod` + `PVC` pairs with a strictly monotonic `status.nextInstanceSequence` counter — never a Kubernetes `StatefulSet` — so removed member identities and `tls_identity` values are never reused.
2. **`RiffDBDatabase`**: Binds one canonical database alias (`[a-z][a-z0-9_-]{0,63}`) to a `RiffDBCluster`, reconciles selector-less `<db>-primary` and `<db>-followers` `Service` + `EndpointSlice` routing, manages loopback bootstrap (`managed` via `pods/exec` or `external` `Secret`), and performs lineage-preserving automatic credential rotation (`rotates_capability_id`).
   - **Multi-database Raft clusters (`ADR-0444`):** Up to `512` `RiffDBDatabase` CRs may bind to one `mode: raft` `RiffDBCluster`. Each database owns its own `<alias>.control.redb`, Raft cluster ID, per-database join-file `Secret` (`<instance>-join-<alias>`), independent primary election and failover, and independent `<db>-primary` / `<db>-followers` `EndpointSlice`s, while all databases on a Pod share one validated mTLS cluster listener. Idle hibernation (`spec.limits.idleHibernateSeconds`) remains forbidden on Raft databases. Use `spec.maintenance.preferredPrimaryByDatabase` to spread database primaries across voters.
3. **`RiffDBBackup`**: Immutable one-shot backup. Persists a caller-stable UUIDv7 `status.operationId` before calling `CreateOfflineBackup` on the designated primary, backs off cleanly on `MaintenanceBusy`, optionally verifies the closed backup inventory (`database.redb`, `journal.riffextent`, `format.riffdb`, `format-fence.riffdb`, `manifest.riffdb`, plus sealed extents — strictly excluding `.maintenance/`) and uploads to S3-compatible object storage, and optionally reclaims local PVC space strictly via `RetireOfflineBackup`.
4. **`RiffDBScheduledBackup`**: Runs a 5-field UTC cron schedule (`min hour dom mon dow`), honors `spec.suspend`, generates deterministic `BackupNameV1` child `RiffDBBackup` resources, and enforces bounded retention while strictly keeping at least `retainCount` newest `Succeeded` backups.
5. **`RiffDBRestore`**: Immutable one-shot restore supporting `newCluster` disaster recovery and archive PITR (`archiveName` + optional `stopAtSequence`) — mandatory for Raft clusters — and confirmed standalone `inPlace` restore (`confirmReplaceCurrentDatabase: true`).

## TLS Modes and `ADR-0393` CA Separation

`RiffDBCluster.spec.tls.mode` supports three modes, all enforcing strictly disjoint Application and Member Certificate Authorities (`ADR-0393`) and member leaf lifetimes of at most 90 days (`24..=2160` hours):

- **`internal` (default):** The operator generates two disjoint ECDSA P-256 CAs via `riffdb-config::x509`, mints per-instance server and single-SAN member leaves, and automatically renews leaves inside their renewal window.
- **`certManager`:** Reconciles `cert-manager.io/v1` `Certificate` resources against distinct `applicationIssuerRef` and `memberIssuerRef` issuers (sharing an issuer is rejected).
- **`external`:** Consumes operator-supplied Kubernetes `Secret` objects and refuses startup if the application CA and member CA certificates match.

## S3-Compatible Off-Cluster Backups (AWS S3, R2, MinIO, RustFS)

`RiffDBBackup`, `RiffDBScheduledBackup`, and `RiffDBRestore` support any S3-compatible endpoint using pure-Rust `rustls` + AWS Signature V4 (`AWS4-HMAC-SHA256`) via `riffdb-operator backup-sync-agent`:

- Production endpoints must use `https://`.
- Path-style endpoints (such as MinIO or RustFS) set `forcePathStyle: true`.
- Ephemeral in-cluster test stores (such as RustFS in `kind`) may opt into `http://` only by setting `allowInsecureHttp: true`.
- Every upload writes `riffdb-upload-index-v1.json` last as an atomic commit marker; every download verifies all file SHA-256 digests and any pinned `expectedManifestSha256` before atomically placing files into `backup_root`.

## Day-2 Operations and Safety Guardrails

The operator implements audited Day-2 workflows strictly over `riffdbd`'s `AdminService` gRPC API:

- **Rolling upgrades (`RollingSwitchover`):** Optionally gates on a verified pre-upgrade backup (`requireBackupBeforeUpgrade: true`), locks the cluster `PodDisruptionBudget` to `maxUnavailable: 0`, upgrades followers one at a time, backs off cleanly on `TARGET_BEHIND`, and runs lossless `ChangeCluster(SwitchoverTo)` before upgrading the former primary.
- **Planned switchover:** Set `spec.maintenance.preferredPrimaryByDatabase[<alias>]` to a healthy voter instance name to trigger a lossless `ChangeCluster(SwitchoverTo)`.
- **Explicit voter replacement:** Set `spec.maintenance.replaceVoter` with the target voter's `instanceName` and an auditable `reason`. The operator allocates a fresh monotonic instance (`<cluster>-N`) and empty PVC, joins it as a learner, waits for catch-up, and executes `ChangeCluster(ReplaceVoter)` without ever reusing the old `tls_identity`.

### Operations the Operator Never Runs Automatically

In accordance with `ADR-0443` Decision 4, the operator **never** performs any of the following automatically:

- `cluster promote --accept-loss`
- `follower rebootstrap`
- Automatic voter replacement on Pod/PVC loss or `control_plane_rollback_detected` quarantine (quarantined members halt rollouts and surface `RollbackQuarantined` / `MemberActionRequired` conditions until a human authors `spec.maintenance.replaceVoter`)
- Destructive `inPlace` restore on a live Raft cluster
- Direct deletion of local backup files on disk (always `RetireOfflineBackup`) or reading/writing `<backup_root>/.maintenance/`

## Verification Commands

```bash
# Verify golden CRD YAML parity
./scripts/check-operator-crds

# Verify operator Helm chart lint, RBAC, security contexts, and golden render
./scripts/check-operator-helm-render

# Run offline public-boundary E2E (CRDs, manifests, loopback SigV4 upload/download/tamper)
./scripts/check-operator-e2e --self-test

# Run full ephemeral kind + RustFS E2E acceptance
./scripts/check-operator-e2e
```
