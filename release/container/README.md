# Remote container alpha

This directory is a release-derived direct-TLS deployment example. Build the
three release binaries (`riffdb`, `riffdbd`, and `riffdb-driverd`) first, build
`Dockerfile`, and place protected runtime material in a private directory
selected by `RIFFDB_CONTAINER_ROOT`. Set `RIFFDB_CONTAINER_UID` and
`RIFFDB_CONTAINER_GID` to the owner of that private directory (the acceptance
script uses the invoking user). The certificate must contain `riffdbd` as a DNS
SAN. Copy the three TOML templates into that directory and keep credentials and
private keys mode `0600`.
The image packages `/usr/local/bin/riffdb`, `/usr/local/bin/riffdbd`,
`/usr/local/bin/riffdb-driverd`, and `/usr/local/bin/copy-protected`, and
normalizes the installed binary modes before switching to the non-root runtime
identity (`65532:65532`), so the build host's umask does not affect startup and
the same image can run `riffdbd`, `riffdb` CLI provisioning tasks, and the
`riffdb-driverd` socket host.
When `docker` is backed by rootless Podman, the acceptance harness adds a
temporary `keep-id` override for the three RiffDB containers; the checked
Compose file remains directly compatible with Docker Engine.

`riffdbd` alone mounts the database, backup volume, digest keys, and TLS private
key. `application-probe` mounts only its application credential, client
configuration, and CA. `operator-probe` mounts a distinct operator credential.
The HAProxy sibling performs TCP pass-through and cannot assert a RiffDB
principal, database, or tenant. It re-resolves the database service through the
container runtime's resolver so a replacement container cannot leave the proxy
pinned to a stale address.

Bring up the database and proxy, perform the one-time bootstrap from the
database container's own loopback namespace into the protected `bootstrap/`
handoff directory, and then use that operator credential through the TLS proxy
to create the application credential. Remote bootstrap remains forbidden; the
application and every post-bootstrap operator operation use the network path.
Enable the two one-shot proof profiles after provisioning:

```bash
docker compose -f release/container/compose.yaml up -d riffdbd riffdb-proxy
docker compose -f release/container/compose.yaml --profile operator run --rm operator-probe
docker compose -f release/container/compose.yaml --profile application run --rm application-probe
```

The database healthcheck is deliberately unauthenticated liveness. Routing
readiness is the authenticated, selected-database probe executed by the
operator and application containers. Replace certificate/key and client CA
files atomically; do not overwrite them in place. Stop with the configured
grace period so the server can complete its bounded drain.

This alpha example is for controlled design-partner networks. It does not add
per-principal rate limits, tenant storage quotas, mTLS, or public certificate
automation.

The daemon emits one `riffdb.log/v1` JSON record per stderr line at `info`
by default. Collect the container's stderr stream with the platform's log agent
(e.g. a Kubernetes node collector or a container runtime log driver), preserving
JSON fields and timestamps. Configure retention and backpressure at that
collector. No shell redirection or writable image root is required. Avoid
logging environment variables, credentials, or raw requests in sidecars.
Local protected rotation and log queue/drop metrics are documented in the
[configuration handbook](../../docs/configuration.md).
