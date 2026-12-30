# Helm Operations

The standalone RiffDB Helm chart (`release/helm/riffdb/`) is the supported
CRD-free Kubernetes packaging surface for deploying a single-replica `riffdbd`
StatefulSet with operator-provisioned Secrets. It assembles existing safe
binaries and references Secrets that an operator provisions separately. It does
not create credentials, capabilities, application installations, or any other
authority.

> [!TIP]
> **Multi-database pools or automated HA Raft clusters on Kubernetes?** Use the
> first-party [Kubernetes Operator](KUBERNETES-OPERATOR.md)
> (`release/helm/riffdb-operator/`), which orchestrates `1..=512` databases per
> standalone or 3-/5-voter Raft cluster, automated TLS and digest-key rotation,
> split primary balancing, storage-only Raft hibernation, rolling switchover
> upgrades, and S3-compatible backups/restores. Both charts are independently
> supported and coexist without conflict.

The chart is intended for a controlled design-partner network.
Network policy, ingress allowlists, certificate issuance, Secret
provisioning, backup export, and storage-class behavior remain the operator's
responsibility.

## Install

Create the target namespace and the external server Secret before installing.
The Secret must contain `server-chain.pem`, `server-key.pem`,
`capability.keys`, `idempotency.keys`, `riffdb-ca.pem`, and
`readiness.credential`, all from the same reviewed deployment. Keep Secret
values out of values files, rendered manifests, shell history, and logs.
The application and operator proof Secrets, when enabled, must be nonempty and
pairwise distinct from each other and from the server Secret. The chart refuses
an overlapping name and projects only `credential` and `ca.pem` into each proof
pod.

Review a pinned values file and render it before applying anything:

```bash
helm lint release/helm/riffdb
helm template riffdb release/helm/riffdb \
  --namespace riffdb --values /absolute/path/to/reviewed-values.yaml
helm upgrade --install riffdb release/helm/riffdb \
  --namespace riffdb --values /absolute/path/to/reviewed-values.yaml
```

An empty `image.tag` deliberately resolves to the chart `appVersion`. A
nonempty tag must equal that exact `appVersion`; the chart refuses any other
value. Never use a mutable tag. The data claim belongs to the StatefulSet and
the backup claim has Helm's keep policy, so neither is disposable release
state.

## Controlled network

Permit only reviewed design-partner sources to reach the TLS listener or the
pass-through proxy. Every chart-owned probe and proof Job uses the exact
`<release>.<namespace>.svc` identity; there is no values override for another
endpoint, host networking, or a loopback shortcut. Refuse public or untrusted
ingress at infrastructure boundaries. RiffDB authentication and authorization
remain mandatory inside that restricted network; network location is not
authority.

## Authenticated readiness

Liveness is the closed, payload-free pre-bootstrap health check and carries no
credential or database selector. Readiness uses `readiness.credential` copied
from the server Secret into the size-bounded memory-backed protected volume.
Its exec gate exits successfully only for the canonical typed `ready` response;
authenticated `not_ready`, `degraded`, malformed, or failed responses keep the
pod out of Service routing. A TLS-only or process-alive result does not satisfy
readiness.

The optional proof Jobs are disabled by default. When explicitly enabled, the
operator must first provision distinct `applicationSecretName` and
`operatorSecretName` Secrets, each containing `credential` and `ca.pem`. The
Jobs execute only `server health`, from separate pods, through service DNS.
They do not install an application or mint authority.

Optional pod-local telemetry (`server.telemetry.metrics.enabled` and
`server.telemetry.flightRecorder.enabled`) is also disabled by default. When
enabled, `metrics_listen` binds strictly to `127.0.0.1:<port>` inside the pod
for pod-local sidecar or `kubectl exec` scraping (never exposed on the cluster
`Service`), and `telemetry_flight_recorder` writes bounded periodic NDJSON
snapshots to `/var/lib/riffdb/data/telemetry-flight.ndjson` inside the writable
data volume so `riffdb telemetry summarize /var/lib/riffdb/data/telemetry-flight.ndjson`
can inspect latency percentiles and saturation in place.

## Follower deployment

To deploy a follower release that replicates from a primary release, set
`server.mode: follower` and populate `server.replicationSource` (`endpoint`,
`serverName`, `tlsTrustRootFile`, `credentialSecretKey`, `database`,
`databaseId`, `historyIncarnation`, `leadershipEpoch`, and `holdId`). The
follower's external server Secret must include the replication-stream bearer
token under `server.replicationSource.credentialSecretKey` (default
`replication-source.credential`), which the `protect-server-secrets` init
container copies into `/run/riffdb-protected/` with `0400` permissions. The
chart refuses follower rendering if any required `replicationSource` identity
field is omitted. See [Follower administration](FOLLOWER-ADMINISTRATION.md) for
hold registration, status inspection, and audited failover.

## HA quorum, runtime role persistence, and rolling switchover

To configure quorum commit durability on the chart, set
`server.replication.commitAcknowledgement: quorum` with `quorumAckFollowers`
and `quorumAckTimeoutMilliseconds`. Automatic failover
(`server.replication.autoFailover: true`) needs a control plane and quorum
acknowledgement; the chart refuses to render it otherwise.

### Control plane

`server.replication.controlPlane.enabled: true` on a primary release renders
`[server.replication.control_plane]` (see
[Control-Plane Configuration](CONTROL-PLANE-CONFIGURATION.md)), exposes the
cluster listener on `controlPlane.port` (default 7444) through a
`<fullname>-cluster` Service, and adds a NetworkPolicy that admits only the
server pods of the releases listed in `controlPlane.members` (by `release`
and `namespace`) to that port; with no members listed nothing may reach it.
The node's TLS identity defaults to the cluster Service's DNS name,
`<fullname>-cluster.<namespace>.svc`, which the member certificate must name.

`server.secretName` must then also hold the member CA bundle, the member
certificate chain and key, and the member replication credential, under the
keys that `memberCaFile`, `certificateChainFile`, `privateKeyFile` and
`credentialFile` name, and, when `memberCrlFile` is set, the member CA's
certificate revocation list under that key. Each must differ from every other protected input,
and the cluster port from the application and metrics ports, or the chart
refuses to render. The chart also projects
`server.replicationSource.credentialSecretKey` into `/run/riffdb-protected/`
so the pod can transition into an attached follower during a planned
`riffdb follower switchover`. Form the cluster with `riffdb cluster init`
and restart the pod.

Whenever a pod executes `PromoteFollower` or `DemotePrimaryToFollower` (`riffdb
follower switchover`), `riffdbd` atomically writes and fsyncs a CRC32C-verified
`/var/lib/riffdb/data/replication-role-state-v1.json` record on its persistent
data volume. On container restart or rolling image update, that persisted role
overrides the static bootstrap `server.mode` in `riffdbd.toml` (failing closed
if tampered or corrupted, or if it was written for another store). Each pod's
volume is its own data directory; never mount one volume into two pods, and
never clone one pod's volume to make another, which copies its store's
instance identity (see
[One store per data directory](STARTUP-INTEGRITY.md#one-store-per-data-directory)). Set `server.rollOnConfigChange: false` during HA
operations when you want `ConfigMap` edits to remain decoupled from automatic
StatefulSet pod restarts.

For a binary release that keeps the durable format (the same marker pair),
upgrade follower StatefulSets first, run `riffdb follower
switchover` to move primary leadership losslessly (`RPO = 0`, preserving
`history_incarnation`), and then upgrade the former primary StatefulSet—without
stopping the cluster or wiping persistent volumes. A release that changes the
durable format refuses every earlier store, so it cannot be rolled through a
running cluster: before 1.0 there is no mixed-version cluster and no upgrade,
and its deployment starts from new databases (see
[Upgrade and Removal](../upgrade-removal.md)).

## Drain

Stop new application, MCP, and administrative submissions at ingress, then
terminate the StatefulSet pod normally. `riffdbd` stops admission and performs
its bounded internal drain on SIGTERM. Require a clean container exit before
closed-database work; never use a forced deletion as an upgrade step.

## Verified backup

Before the drain, create a named backup through the authenticated public
maintenance API and retain its operation ID:

```bash
riffdb --config /run/operator/client.toml backup create before-upgrade
riffdb --config /run/operator/client.toml backup operation OPERATION_UUIDV7
```

Proceed only after terminal success. Preserve the immutable backup and verify
its manifest as described in [Backup and Restore](../backup-restore.md). Do not
readmit writes after taking the upgrade backup. Copy retained backups outside
the cluster failure domain according to local recovery policy.

## Storage preflight

With every RiffDB pod stopped and the database volume mounted exclusively into
a controlled maintenance environment, run the target binary's source-free
decision:

```bash
riffdb storage preflight --database-path /var/lib/riffdb/data/riffdb.redb
```

`current` (or `initialize_current` for an empty volume) permits target
startup. Any other result is a refusal: before 1.0 no release opens a store
written by another release, and nothing converts or upgrades one (`ADR-0399`).
Keep the earlier release for that data and create a new database; see
[Upgrade and Removal](../upgrade-removal.md). Do not edit a marker, receipt,
database, or journal to bypass it.

## Chart upgrade

Pin and verify the target chart archive and image, render the target with the
reviewed values, compare the objects and Secret/PVC references, take the
verified backup, drain, and complete Storage preflight. Only then run:

```bash
helm upgrade riffdb /absolute/path/to/riffdb-TARGET.tgz \
  --namespace riffdb --values /absolute/path/to/reviewed-values.yaml
```

Require complete startup validation, authenticated readiness, and the bounded
application smoke before reopening ingress. The repository-local
`scripts/check-helm-upgrade-rehearsal` packages reserved local identities and
renders object transitions only; it does not prove or claim published release
artifacts, Kubernetes execution, durable compatibility, or database rollback.

## Certificate rotation

Issue a successor certificate for the exact configured service DNS name. Update
the external server Secret atomically with the successor chain/key and the
needed trust overlap, then perform a bounded rolling restart. Prove TLS and
authenticated readiness through service DNS before retiring the predecessor
certificate or trust root. Never place certificate private keys in chart
values.

## Credential rotation

Create a least-authority successor capability through the existing authorized
capability surface and write its bearer only to the appropriate external
Secret. Use the **successor, prove, switch, revoke** sequence: prove the
successor from its separate workload, switch the Secret consumer, confirm
authenticated readiness or application health, and only then revoke the
predecessor with reason `replaced`. Rotate application, operator, and readiness
principals independently; the chart never creates their authority.

Create the successor as a rotation of the predecessor so it keeps the
predecessor's in-flight command outcomes and sagas: `riffdb role bind
--rotates <predecessor>` for a role-bound application credential, `riffdb
capability rotate` for a capability created from a request, or
`rotates_capability_id` on the administrative `CreateCapability` RPC. A
successor issued any other way starts a new capability lineage and cannot
recover its predecessor's outcomes or sagas.

## Restore

Restoration is a destructive history replacement, not a chart rollback. Stop
all database pods, select a previously verified immutable backup, and follow
[Backup and Restore](../backup-restore.md). For a nonempty target the public
operation requires `--confirm-replace-current-database`. Require full startup
validation and authenticated readiness before reopening ingress.

## Deployment rollback

Before the candidate binary has accessed storage, `helm rollback` may restore
the predecessor deployment objects. After candidate storage access, do not
assume that object rollback makes the database compatible. Follow the durable
format manifest: retry forward with the target release, or deliberately perform
the documented destructive Restore from the verified pre-upgrade backup.

## Durable downgrade refusal

Helm history is not a database-format history. An unsupported downgrade remains
refused even if Kubernetes can render or start an older container. Never force,
reset, hand-edit, or delete durable format evidence. If no manifest-authorized
edge exists, preserve the stopped volume and backup and request human review.
