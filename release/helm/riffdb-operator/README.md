# RiffDB Kubernetes Operator Helm Chart (`riffdb-operator`)

Installs the first-party Rust Kubernetes Operator (`riffdb-operator`), the five
`riffdb.dev/v1alpha1` CustomResourceDefinitions (`RiffDBCluster`,
`RiffDBDatabase`, `RiffDBBackup`, `RiffDBScheduledBackup`, `RiffDBRestore`),
and least-privilege RBAC.

For architecture, CRD specs, packed multi-tenant HA profiles, TLS/key-rotation
modes, and Day-2 runbooks, see the
[Kubernetes Operator handbook](../../../docs/operations/KUBERNETES-OPERATOR.md).

## Install

```bash
helm install riffdb-operator ./release/helm/riffdb-operator \
  --namespace riffdb-system --create-namespace
```

### Optional hardening & namespace scoping

- **Namespace-scoped install:** set `--set watchNamespace=<namespace>` to
  restrict the operator to a single namespace (`Role` + `RoleBinding` instead
  of cluster-wide scope).
- **Zero `pods/exec` RBAC:** when every `RiffDBDatabase` uses
  `bootstrap.mode: initAgent` (in-pod loopback `bootstrap-agent` container) or
  `bootstrap.mode: external`, pass `--set rbac.allowManagedBootstrapExec=false`
  to omit `pods/exec` from RBAC completely.
- **cert-manager integration:** enable `--set rbac.enableCertManager=true` when
  using `spec.tls.mode: certManager`.

The operator never requests `delete` permissions on `PersistentVolumeClaim`
objects and runs as non-root UID/GID `65532` with `readOnlyRootFilesystem: true`
and `ALL` capabilities dropped.

## Verification

```bash
./scripts/check-operator-crds
./scripts/check-operator-helm-render
./scripts/check-operator-e2e --self-test
./scripts/check-operator-e2e
```
