# RiffDB Helm charts

This directory contains two independently supported Helm charts:

- **`release/helm/riffdb/`** (documented below) — CRD-free standalone chart for
  a single-replica `riffdbd` StatefulSet, its TLS pass-through proxy, and
  retained storage. Rendered output is committed under `rendered/` and checked
  by `./scripts/check-helm-render`.
- **`release/helm/riffdb-operator/`** ([chart README](riffdb-operator/README.md),
  [Kubernetes Operator handbook](../../docs/operations/KUBERNETES-OPERATOR.md)) —
  first-party Rust Kubernetes Operator (`riffdb-operator`) + `riffdb.dev/v1alpha1`
  CRDs for multi-database standalone pools (`1..=512` DBs), 3-/5-voter HA Raft
  clusters (`1..=512` DBs), automated TLS/digest-key rotation, storage-only
  Raft hibernation, rolling switchover upgrades, and S3-compatible
  backups/restores. Rendered output is checked by
  `./scripts/check-operator-helm-render` and `./scripts/check-operator-crds`.

## Why this exists alongside `release/kubernetes/riffdb.yaml`

That manifest is a retained **historical acceptance fixture**. It hardcodes
`riffdb:remote-alpha`, pins one namespace, states no resource requests or
limits, and bundles two proof Jobs with the workload. It is not the current
NET-010 proof and is not something an operator installs or upgrades. The chart
and its parsed-object checks own the repository-local packaging proof.

This chart deploys the same workload with the parts an operator must set
exposed as values, and makes the proof Jobs opt-in
(`acceptanceJobs.enabled`, default `false`).

## What is deliberately not configurable (standalone chart)

The standalone `release/helm/riffdb` chart exposes only the documented
`riffdbd` configuration surface, with no external network metrics listener
(only an optional loopback-only metrics listener and persistent soak flight
recorder), storage-engine selector, general tuning surface, or secret value in
TOML. The chart adds no knob beyond that surface. In particular:

- **No secret values are templated.** Certificate chain, private key,
  capability keys, idempotency keys, readiness credential, and probe trust
  root come from a Kubernetes Secret named by `server.secretName`. The chart
  never renders their contents, and an init container copies them into a
  memory-backed volume with the restricted modes `riffdbd` requires.
- **Chart-owned traffic has one identity.** Probes and proof Jobs always dial
  the exact release Service DNS name and verify that same certificate name.
  The values surface has no endpoint or TLS-name override.
- **TLS terminates at `riffdbd`, not at the proxy.** The proxy is pass-through,
  so no private key reaches it.
- **`server.replicas` is exactly one.** `riffdbd` is a single-writer engine;
  the values schema refuses a second server rather than presenting it as a
  shard or replica set.

## Version binding

`image.tag` is empty by default and resolves to the chart's `appVersion`. A
nonempty override is accepted only when it is exactly equal to `appVersion`, so
the chart refuses release/image drift. WP-728 binds both to the tag it
publishes.

The proxy image is digest-pinned, matching the acceptance manifest.

## Storage

`server.persistence.data` becomes the StatefulSet's volume claim template.
`server.persistence.backups` is a separate claim carrying
`helm.sh/resource-policy: keep`, because backups must outlive the release —
uninstalling a release that deleted its own backups would make
restore-after-disk-loss untestable, and END-001 requires that drill.

Set `storageClassName` explicitly in production. The default empty value takes
the cluster default, which is convenient for a first install and wrong for
anything whose durability you care about.

## Resource requests

The acceptance manifest states none. This chart sets modest requests and a
memory limit, because an unbounded database pod is the first thing evicted
under node pressure. The values schema requires resource objects for the
server, proxy, and proof containers and rejects missing or malformed bounds.
Raise them against your own workload — the defaults are a floor that lets a
small cluster schedule the pod, not a sizing recommendation.

No CPU limit is set. Throttling a database's CPU produces latency behaviour
that looks like a RiffDB problem and is not one.

## Rendering and review

```sh
helm lint release/helm/riffdb
./scripts/check-helm-render            # verify against the committed golden
./scripts/check-helm-render --write    # after reviewing a deliberate change
```

The golden exists so a values or template edit is reviewable as a manifest
diff. Reviewing the template alone reviews the source of a program whose output
an operator runs; the golden reviews the output.

`./scripts/check-helm-operator-package` parses both the default and opt-in
renders. The opt-in render contains exactly one stable-application health Job
and one operator health Job, each using its own pre-created external Secret,
service DNS, the chart-bound image, and a protected memory volume. No Job or
proof Secret reference appears in the default render.

## Local lifecycle rehearsal

`./scripts/check-helm-upgrade-rehearsal` packages the chart under two reserved
`0.0.0-wp727.local-*` identities in temporary storage. It renders install,
upgrade, and rollback with frozen values, parses their objects, and proves
stable release, namespace, workload, PVC, and Secret identity while only the
declared image, CPU request, proxy replica, and derived metadata move.

This is deliberately offline, non-release evidence. It contacts no registry,
cluster, or database and makes no publication, execution, storage compatibility,
or durable rollback claim. Genuine two-published-version execution evidence is
owned by WP-783.

## Process-level startup boundary

`helm lint` and `helm template` prove the chart renders. They prove nothing
about whether an API server accepts the objects or a cluster starts the pods.
WP-727 makes no controlled-cluster execution claim. The bounded
`scripts/check-container-startup` check instead starts the release image with a
read-only root filesystem, uid 65532, and only the documented volumes, and
requires the server's ready marker.

That process-level check found a defect the render checks could not.

**`projections_root` defaulted under a read-only path.** It falls back to
`<cwd>/projections`, the image's `WORKDIR` is `/var/lib/riffdb`, and the pod
mounts only `data` and `backups` under `readOnlyRootFilesystem: true`. The
exact-text runtime could not open, and process graph construction refused. The
chart now sets `projections_root` inside the data volume.

The same defect originally existed in `release/container/compose.yaml` and the
historical `release/kubernetes/riffdb.yaml`; commit `210ffcd8` repaired both and
made the process-level startup check guard their shared release-image boundary.
The historical YAML parser alone could not have detected that failure.

The probes also need `tls_trust_root` and `tls_server_name`, which the first
draft of this chart omitted. Without them the probe fails
`configuration_invalid` and the pod never reports ready while the server is
listening perfectly well.

## Operator procedure

The [Helm operations runbook](../../docs/operations/HELM-OPERATIONS.md) covers
install, controlled-network restriction, authenticated readiness, drain,
verified backup, closed-database storage preflight, chart upgrade, certificate
and capability rotation, restore, safe deployment rollback, and durable
downgrade refusal.

The daemon emits one `riffdb.log/v1` JSON record per stderr line at `info`
by default. Collect the container's stderr stream with the platform's log agent
(e.g. a Kubernetes node collector or a container runtime log driver), preserving
JSON fields and timestamps. Configure retention and backpressure at that
collector. No shell redirection or writable image root is required. Avoid
logging environment variables, credentials, or raw requests in sidecars.
Local protected rotation and log queue/drop metrics are documented in the
[configuration handbook](../../docs/configuration.md).
