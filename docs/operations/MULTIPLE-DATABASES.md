# Multiple Databases

One `riffdbd` process can host up to 512 independently durable databases. Each
configured alias has its own redb file, catalog, credentials, commit sequence,
projections, outbox, health state, and recovery boundary.

## Selection occurs before authentication

Every public connection selects a canonical database alias before its
credential is authenticated. A credential is bound to one database audience
and cannot authorize another alias. The server does not fall back to a default
database when an explicit selection is unknown or malformed.

Public paths select the alias as follows:

| Path | Selection |
|---|---|
| CLI and generated clients | Client configuration `database` value |
| MCP stdio | `database` in the MCP configuration file |
| Hosted MCP | `riffdb-database` request header |
| gRPC | Checked database-routing metadata from the client facade |

## Add or remove a database

When `riffdbd` is started with a configuration file that declares `[databases.<alias>]`
tables, the daemon monitors that configuration file for modifications and reconciles the
configured database inventory online without restarting the process or interrupting
active peer aliases:

- **Online provisioning:** Adding a new `[databases.<alias>]` entry opens or initializes
  its `path`, starts its per-database workers (and idle-hibernation supervisor
  when `limits.idle_hibernate_seconds` is configured), and registers the alias on the gRPC and
  hosted MCP routing tables.
- **Online deprovisioning:** Removing an existing `[databases.<alias>]` entry removes
  the alias from gRPC and hosted MCP routing, drains its per-database workers, writes
  `CleanCloseState::Clean`, and releases its `redb` file lock while leaving its durable
  file on disk.
- **Fail-closed validation:** If a modified configuration file is malformed, exceeds
  512 databases (`512 KiB` configuration document bound), mutates an existing
  `[databases.<alias>]` entry (`retained_database_changed` — such as changing its
  `path`, `projections_root`, or `[databases.<alias>.outbox]` after the alias is
  opened), or mutates process-wide listener, TLS, authentication, or resource
  settings, the reload is rejected with a warning diagnostic (`config reload rejected`)
  and the previously active database inventory remains unchanged. To apply
  configuration changes to an already-open database alias, restart `riffdbd`
  (for example, `docker compose restart riffdbd`).

For installer-managed single-user deployments, you can also use the database management
workflow described in [Installation](../installation.md).

Do not copy a credential from one alias into another configuration. Create or
bind the application role against the target database so the credential,
audience, active contract, and named operations agree.

## Multi-Database `riffdbd.toml` and Docker Compose Bootstrap

When using `[databases.<alias>]` tables, `[server]` defines only process-wide
settings (`audience`, `capability_keys`, `idempotency_keys`, and listeners).
**Do not** set `database` or `environment` under `[server]` when `[databases.<alias>]`
tables are present — each `[databases.<alias>]` entry owns its own `path`,
`backup_root`, `projections_root`, `environment`, and `[databases.<alias>.outbox]`
(always set `projections_root` to a writable directory inside container volumes, and
configure `[databases.<alias>.outbox]` when deployed contracts emit durable outbox
events):

```toml
[server]
audience = "my-cluster-audience"
capability_keys = "/run/secrets/capability.keys"
idempotency_keys = "/run/secrets/idempotency.keys"

[server.application_listener]
mode = "direct_tls"
listen = "0.0.0.0:7443"
public_endpoint = "https://riffdbd:7443"
certificate_chain = "/run/secrets/server.pem"
private_key = "/run/secrets/server.key"

[databases.openfga]
path = "/var/lib/riffdb/data/openfga.redb"
backup_root = "/var/lib/riffdb/backups/openfga"
projections_root = "/var/lib/riffdb/data/projections/openfga"
environment = "playground"

[databases.openfga.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/openfga"
quota_encoded_bytes = 268435456

[databases.better-auth]
path = "/var/lib/riffdb/data/better-auth.redb"
backup_root = "/var/lib/riffdb/backups/better-auth"
projections_root = "/var/lib/riffdb/data/projections/better-auth"
environment = "playground"

[databases.better-auth.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/better-auth"
quota_encoded_bytes = 268435456
```

When running in Docker Compose with a published host port (for example
`127.0.0.1:17443:7443`) and a certificate issued with
`SAN = DNS:riffdbd, DNS:localhost, IP:127.0.0.1`:

1. **Container `healthcheck` (unauthenticated process liveness):**
   Omit `--database` and omit `--tls-server-name` (or set it to `127.0.0.1` to
   match `--endpoint https://127.0.0.1:7443`):
   ```yaml
   healthcheck:
     test: ["CMD", "riffdb", "--endpoint", "https://127.0.0.1:7443", "--tls-trust-root", "/run/secrets/ca.pem", "server", "health"]
     interval: 2s
     timeout: 3s
     retries: 30
   ```
2. **Per-database `capability bootstrap --operator` (executed inside the container):**
   Bootstrap is a one-shot local-authority operation per database and must
   connect to loopback inside the container (`https://127.0.0.1:7443`). Do **not** set
   `tls_server_name = "riffdbd"` when `endpoint` is `https://127.0.0.1:7443`
   (mismatched endpoint/TLS identities fail closed with `configuration_invalid`);
   omit `tls_server_name` so `127.0.0.1` is verified against the certificate's
   `IP:127.0.0.1` SAN.
   `capability bootstrap --operator` automatically includes the server's
   configured `[server] audience` alongside `riffdb-cli` and `riffdb-mcp` (or you
   can pass repeatable `--audience <AUDIENCE>` explicitly). You can bootstrap all
   configured databases in one loop:
   ```bash
   for db in openfga better-auth; do
     cred="/var/lib/riffdb/bootstrap/operator-${db}.credential"
     docker compose exec -T riffdbd /bin/sh -eu -c '
       db="$1"
       cred="$2"
       if [ -e "$cred" ]; then
         if [ -s "$cred" ] && riffdb \
           --output json \
           --endpoint https://127.0.0.1:7443 \
           --tls-trust-root /run/secrets/ca.pem \
           --database "$db" \
           --credential-file "$cred" \
           server health >/dev/null 2>&1; then
           exit 0
         fi
         printf "existing credential %s failed authentication for database %s; inspect server state or pass --force only if %s has not yet completed bootstrap\n" "$cred" "$db" "$db" >&2
         exit 1
       fi
       out="$(riffdb \
         --output json \
         --endpoint https://127.0.0.1:7443 \
         --tls-trust-root /run/secrets/ca.pem \
         --database "$db" \
         capability bootstrap \
         --operator \
         --audience playground-grpc \
         --lifetime-seconds 2592000 \
         --bearer-output "$cred")"
       case "$out" in
         *\"status\":\"created\"*) ;;
         *)
           rm -f "$cred"
           echo "$out" >&2
           exit 1
           ;;
       esac
     ' sh "$db" "$cred"
   done
   ```
   Or as a one-shot init service in `compose.yaml` that shares `riffdbd`'s network namespace (`network_mode: "service:riffdbd"`) so `127.0.0.1:7443` is local loopback. Preserve any existing credential file and never pass `--force` unconditionally on rerun (an already-bootstrapped database returns `bootstrap_conflict` with exit code `0`, so `--force` would overwrite a working local bearer before the server reports the conflict):
   ```yaml
   services:
     riffdb-bootstrap:
       image: riffdb:latest
       network_mode: "service:riffdbd"
       depends_on:
         riffdbd:
           condition: service_healthy
       volumes:
         - ./secrets:/run/secrets:ro
         - riffdb-bootstrap:/var/lib/riffdb/bootstrap
       entrypoint: ["/bin/sh", "-eu", "-c"]
       command:
         - |
           for db in openfga better-auth; do
             cred="/var/lib/riffdb/bootstrap/operator-$${db}.credential"
             if [ -e "$$cred" ]; then
               if [ -s "$$cred" ] && riffdb --output json \
                 --endpoint https://127.0.0.1:7443 \
                 --tls-trust-root /run/secrets/ca.pem \
                 --database "$$db" \
                 --credential-file "$$cred" \
                 server health >/dev/null 2>&1; then
                 continue
               fi
               printf "existing credential %s failed authentication for database %s; inspect server state or pass --force only if %s has not yet completed bootstrap\n" "$$cred" "$$db" "$$db" >&2
               exit 1
             fi
             out="$$(riffdb --output json \
               --endpoint https://127.0.0.1:7443 \
               --tls-trust-root /run/secrets/ca.pem \
               --database "$$db" \
               capability bootstrap --operator \
               --audience playground-grpc \
               --lifetime-seconds 2592000 \
               --bearer-output "$$cred")"
             case "$$out" in
               *\"status\":\"created\"*) ;;
               *)
                 rm -f "$$cred"
                 echo "$$out" >&2
                 exit 1
                 ;;
             esac
           done
   ```

## Complete Multi-Database Container Recipe (Five Isolated Databases + `riffdb-driverd`)

> [!WARNING]
> **Unreleased candidate recipe (requires post-`0.2.5` artifacts or local candidate builds):**
> The currently published `ghcr.io/riffdb/riffdb:0.2.5` image and PyPI wheels
> (`riffdb-langgraph==0.2.5`, `riffdb-mlflow==0.2.6`) predate `/usr/local/bin/riffdb-driverd`
> in the server image and the `riffdb-langgraph-deployment` / `riffdb-mlflow-deployment`
> extraction entrypoints. Until the next release (`ghcr.io/riffdb/riffdb:0.2.6`,
> `@riffdb/better-auth@0.2.6`, `riffdb-langgraph==0.2.6`, `riffdb-mlflow==0.2.7`,
> `openfga-riffdb` `v0.3.6`) is cut and published, build the candidate base image
> from `release/container/Dockerfile` (`riffdb-candidate:local`) and build the
> adapter wheels/tarballs from source (as verified end-to-end by
> `./scripts/check-container-startup`).

This consolidated candidate recipe runs one `riffdbd` server hosting five isolated
databases (`todo`, `better-auth`, `openfga`, `langgraph`, and `mlflow`), one
shared `riffdb-driverd` Unix-socket host, and idempotent provisioning stages
that survive clean-volume startup, safe bootstrap/deploy reruns, and
retained-state container restarts.

### 1. Container image contents and adapter application artifacts

- **Candidate RiffDB container (`release/container/Dockerfile`, upcoming `ghcr.io/riffdb/riffdb:0.2.6`):**
  Runs as UID/GID `65532:65532` and installs `/usr/local/bin/riffdb`,
  `/usr/local/bin/riffdbd`, `/usr/local/bin/riffdb-driverd`, and
  `/usr/local/bin/copy-protected` alongside POSIX `/bin/sh` and coreutils
  (`od`, `sha256sum`, `chmod`, `chown`). It intentionally omits `openssl` and
  `curl`. Generate 32-byte hex keys with `od -An -tx1 -N32 /dev/urandom | tr -d ' \n'`
  and issue TLS certificates with `riffdb tls issue`.
  *(Note: the earlier published `ghcr.io/riffdb/riffdb:0.2.5` image omitted `riffdb-driverd`.)*
- **Packaging locked adapter application sources into a tools image:**
  In the candidate adapter builds (upcoming `@riffdb/better-auth@0.2.6`,
  `riffdb-langgraph==0.2.6`, `riffdb-mlflow==0.2.7`, `openfga-riffdb` `v0.3.6`),
  each adapter distributes its complete locked RiffDB application (`riffdb.application.json`,
  `riffdb.application.lock.json`, `riffdb/`, and generated bindings) directly in
  its release artifact:
  - `@riffdb/better-auth` (npm tarball or `node_modules/@riffdb/better-auth/profiles/<profile>/`)
  - `riffdb-langgraph` and `riffdb-mlflow` (candidate wheels package the complete
    deployable application tree inside `site-packages/<pkg>/_deployment/` and
    expose `riffdb-langgraph-deployment --copy-to <dir>` and
    `riffdb-mlflow-deployment --copy-to <dir>` without writing to `site-packages`
    or shared `/tmp` paths; published `0.2.5` / `0.2.6` wheels do not include
    these entrypoints)
  - `openfga-riffdb` (GitHub release binary archive `openfga-riffdb_<ver>_linux_amd64.tar.gz`
    plus source archive `riffdb-openfga-<ver>.tar.gz`)

```dockerfile
# syntax=docker/dockerfile:1
# Candidate recipe targeting upcoming 0.2.6 / 0.2.7 releases (or local candidate artifacts)
ARG RIFFDB_BASE_IMAGE=ghcr.io/riffdb/riffdb:0.2.6
ARG BETTER_AUTH_VERSION=0.2.6
ARG LANGGRAPH_VERSION=0.2.6
ARG MLFLOW_VERSION=0.2.7
ARG OPENFGA_RIFFDB_VERSION=0.3.6

FROM docker.io/library/node:22-bookworm-slim AS npm
ARG BETTER_AUTH_VERSION
WORKDIR /fetch
RUN npm pack --silent "@riffdb/better-auth@${BETTER_AUTH_VERSION}" \
 && mkdir -p better-auth \
 && tar -xzf "riffdb-better-auth-${BETTER_AUTH_VERSION}.tgz" -C better-auth --strip-components=1

FROM docker.io/library/python:3.12-slim AS py
ARG LANGGRAPH_VERSION
ARG MLFLOW_VERSION
ARG OPENFGA_RIFFDB_VERSION
WORKDIR /fetch
RUN pip install --no-cache-dir "riffdb-langgraph==${LANGGRAPH_VERSION}" "riffdb-mlflow==${MLFLOW_VERSION}" \
 && riffdb-langgraph-deployment --copy-to /fetch/langgraph \
 && riffdb-mlflow-deployment --copy-to /fetch/mlflow \
 && python -c "import tarfile, urllib.request; \
    urllib.request.urlretrieve('https://github.com/riffdb/riffdb-openfga/releases/download/v${OPENFGA_RIFFDB_VERSION}/riffdb-openfga-${OPENFGA_RIFFDB_VERSION}.tar.gz', 'openfga.tgz')" \
 && mkdir -p openfga && tar -xzf openfga.tgz -C openfga --strip-components=1

# Extend the candidate RiffDB image (which includes riffdb, riffdbd, and riffdb-driverd)
FROM ${RIFFDB_BASE_IMAGE}
USER 0:0
COPY --from=npm /fetch/better-auth /opt/riffdb-apps/better-auth
COPY --from=py  /fetch/langgraph   /opt/riffdb-apps/langgraph
COPY --from=py  /fetch/mlflow      /opt/riffdb-apps/mlflow
COPY --from=py  /fetch/openfga     /opt/riffdb-apps/openfga
COPY riffdb.application.json riffdb.application.lock.json riffdb.toml /opt/riffdb-apps/todo/
COPY riffdb /opt/riffdb-apps/todo/riffdb
COPY generated /opt/riffdb-apps/todo/generated
RUN chmod -R a+rX,go-w /opt/riffdb-apps
USER 65532:65532
WORKDIR /var/lib/riffdb
```

### 2. Volume ownership, directory modes, and `backup_root` custody

- **Volume ownership (`65532:65532`) and permissions:**
  Named Docker/Podman volumes default to `root:root`. Run a one-shot
  `user: "0:0"` volume-init service before `setup` to `chown 65532:65532` every
  mounted volume root, set mode `0700` on private directories (`/var/lib/riffdb/secrets`,
  `/var/lib/riffdb/runtime`, `/var/lib/riffdb/creds/*`, and `/run/riffdb`), and
  set mode `0755` on shared read-only handoff directories (`/var/lib/riffdb/public`).
- **`backup_root` automatic directory preparation and diagnostics:**
  For each `[databases.<alias>]` entry, `riffdbd` automatically creates missing
  intermediate and leaf directories for `backup_root` (for example
  `/var/lib/riffdb/data/backups/<db>`) with mode `0700` using capability-anchored
  (`openat`) traversal when the nearest existing ancestor inside the volume is
  writable and owned by `65532`. If any ancestor is a symlink, owned by another
  UID, or unwritable (such as a path on the read-only container root outside a
  mounted volume), `riffdbd` fails closed and emits a redacted `RDB-LOG-0004`
  record naming `setting="backup_root"`, `database_alias`, `class`, and `fix`.

### 3. Five-database `riffdbd.toml`

When `[databases.<alias>]` tables are present, `[server]` defines only
process-wide settings (`audience`, `capability_keys`, `idempotency_keys`, and
listeners). **Do not** set `database` or `environment` under `[server]` — each
`[databases.<alias>]` entry owns its own `path`, `backup_root`,
`projections_root`, `environment`, and `[databases.<alias>.outbox]`:

```toml
[server]
audience = "riffdb-app-stack"
capability_keys = "/var/lib/riffdb/secrets/capability.keys"
idempotency_keys = "/var/lib/riffdb/secrets/idempotency.keys"

[server.application_listener]
mode = "direct_tls"
listen = "0.0.0.0:7443"
public_endpoint = "https://riffdbd:7443"
certificate_chain = "/var/lib/riffdb/secrets/tls/server.pem"
private_key = "/var/lib/riffdb/secrets/tls/server.key"

[databases.todo]
path = "/var/lib/riffdb/data/todo.redb"
backup_root = "/var/lib/riffdb/data/backups/todo"
projections_root = "/var/lib/riffdb/data/projections/todo"
environment = "development"

[databases.todo.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/todo"
quota_encoded_bytes = 268435456

[databases.better-auth]
path = "/var/lib/riffdb/data/better-auth.redb"
backup_root = "/var/lib/riffdb/data/backups/better-auth"
projections_root = "/var/lib/riffdb/data/projections/better-auth"
environment = "development"

[databases.better-auth.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/better-auth"
quota_encoded_bytes = 268435456

[databases.openfga]
path = "/var/lib/riffdb/data/openfga.redb"
backup_root = "/var/lib/riffdb/data/backups/openfga"
projections_root = "/var/lib/riffdb/data/projections/openfga"
environment = "development"

[databases.openfga.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/openfga"
quota_encoded_bytes = 268435456

[databases.langgraph]
path = "/var/lib/riffdb/data/langgraph.redb"
backup_root = "/var/lib/riffdb/data/backups/langgraph"
projections_root = "/var/lib/riffdb/data/projections/langgraph"
environment = "development"

[databases.langgraph.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/langgraph"
quota_encoded_bytes = 268435456

[databases.mlflow]
path = "/var/lib/riffdb/data/mlflow.redb"
backup_root = "/var/lib/riffdb/data/backups/mlflow"
projections_root = "/var/lib/riffdb/data/projections/mlflow"
environment = "development"

[databases.mlflow.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/mlflow"
quota_encoded_bytes = 268435456
```

### 4. End-to-end `compose.yaml` (volumes, setup, server, loopback bootstrap, network deploy, and `riffdb-driverd`)

Split provisioning into distinct services so each step uses the exact network
namespace and endpoint required by RiffDB's security model:
1. `riffdb-volumes` (`user: "0:0"`): initializes volume ownership (`65532:65532`) and directory modes (`0700` / `0755`).
2. `riffdb-setup` (`user: "65532:65532"`): idempotently generates `0600` digest keys via `/dev/urandom`, issues the CA and server certificate with `SAN = DNS:riffdbd, DNS:localhost, IP:127.0.0.1` via `riffdb tls issue`, publishes `ca.pem` (`0644`) to the public volume, and writes `riffdbd.toml` (`0600`).
3. `riffdbd` (`user: "65532:65532"`): runs the server with an unauthenticated liveness healthcheck against `https://127.0.0.1:7443` (omitting `--database` and `--tls-server-name`).
4. `riffdb-bootstrap` (`network_mode: "service:riffdbd"`): runs inside `riffdbd`'s network namespace so `https://127.0.0.1:7443` is local loopback. Checks existing operator credentials first via `server health` so reruns and restarts are idempotent and never pass `--force` over a valid credential.
5. `riffdb-deploy` (bridge network): runs `riffdb application deploy` against `https://riffdbd:7443 --tls-server-name riffdbd` — the **exact endpoint that `riffdb-driverd` and direct-TLS Python services use** — so `driverd.toml` and `RIFFDB_REMOTE_HASH` in `*.env` match without overrides.
6. `riffdb-driverd` (`user: "65532:65532"`): runs `/usr/local/bin/riffdb-driverd /var/lib/riffdb/runtime/driver/driverd.toml` (installed in the candidate image built from `release/container/Dockerfile` / upcoming `ghcr.io/riffdb/riffdb:0.2.6` and inherited by `*riffdb-tools` alongside `/opt/riffdb-apps/*/riffdb.application.lock.json`), serving `/run/riffdb/driver.sock` to client containers that also run as `65532:65532` (`SO_PEERCRED`).

```yaml
x-riffdb-tools: &riffdb-tools
  image: my-org/riffdb-tools:latest
  build: { context: ., dockerfile: infra/riffdb/Dockerfile }
  user: "65532:65532"

services:
  riffdb-volumes:
    <<: *riffdb-tools
    user: "0:0"
    entrypoint: ["/usr/local/bin/volumes.sh"]
    volumes:
      - riffdb-secrets:/var/lib/riffdb/secrets
      - riffdb-data:/var/lib/riffdb/data
      - riffdb-runtime:/var/lib/riffdb/runtime
      - riffdb-public:/var/lib/riffdb/public
      - mlflow-credential:/var/lib/riffdb/creds/mlflow
      - langgraph-credential:/var/lib/riffdb/creds/langgraph
      - riffdb-socket:/run/riffdb

  riffdb-setup:
    <<: *riffdb-tools
    depends_on: { riffdb-volumes: { condition: service_completed_successfully } }
    entrypoint: ["/usr/local/bin/setup.sh"]
    volumes:
      - riffdb-secrets:/var/lib/riffdb/secrets
      - riffdb-public:/var/lib/riffdb/public

  riffdbd:
    image: ${RIFFDB_BASE_IMAGE:-ghcr.io/riffdb/riffdb:0.2.6}
    user: "65532:65532"
    command: ["riffdbd", "--config", "/var/lib/riffdb/secrets/riffdbd.toml"]
    restart: unless-stopped
    stop_grace_period: 30s
    depends_on: { riffdb-setup: { condition: service_completed_successfully } }
    ports: ["127.0.0.1:17443:7443"]
    volumes:
      - riffdb-secrets:/var/lib/riffdb/secrets:ro
      - riffdb-data:/var/lib/riffdb/data
    healthcheck:
      test: ["CMD", "riffdb", "--endpoint", "https://127.0.0.1:7443", "--tls-trust-root", "/var/lib/riffdb/secrets/tls/ca.pem", "server", "health"]
      interval: 2s
      timeout: 3s
      retries: 60

  riffdb-bootstrap:
    <<: *riffdb-tools
    network_mode: "service:riffdbd"
    depends_on: { riffdbd: { condition: service_healthy } }
    entrypoint: ["/usr/local/bin/bootstrap.sh"]
    volumes:
      - riffdb-secrets:/var/lib/riffdb/secrets:ro
      - riffdb-runtime:/var/lib/riffdb/runtime

  riffdb-deploy:
    <<: *riffdb-tools
    depends_on: { riffdb-bootstrap: { condition: service_completed_successfully } }
    entrypoint: ["/usr/local/bin/deploy.sh"]
    volumes:
      - riffdb-public:/var/lib/riffdb/public
      - riffdb-runtime:/var/lib/riffdb/runtime
      - mlflow-credential:/var/lib/riffdb/creds/mlflow
      - langgraph-credential:/var/lib/riffdb/creds/langgraph

  riffdb-driverd:
    <<: *riffdb-tools
    command: ["riffdb-driverd", "/var/lib/riffdb/runtime/driver/driverd.toml"]
    restart: unless-stopped
    depends_on: { riffdb-deploy: { condition: service_completed_successfully } }
    volumes:
      - riffdb-public:/var/lib/riffdb/public:ro
      - riffdb-runtime:/var/lib/riffdb/runtime:ro
      - riffdb-socket:/run/riffdb
    healthcheck:
      test: ["CMD", "sh", "-c", "test -S /run/riffdb/driver.sock"]
      interval: 2s
      timeout: 2s
      retries: 60

volumes:
  riffdb-secrets:
  riffdb-data:
  riffdb-runtime:
  riffdb-public:
  mlflow-credential:
  langgraph-credential:
  riffdb-socket:
```

Where `/usr/local/bin/{volumes,setup,bootstrap,deploy}.sh` inside `*riffdb-tools` are:

```bash
# /usr/local/bin/volumes.sh (runs as 0:0)
#!/bin/sh
set -eu
for d in /var/lib/riffdb/secrets /var/lib/riffdb/data /var/lib/riffdb/runtime \
         /var/lib/riffdb/public /var/lib/riffdb/creds/mlflow \
         /var/lib/riffdb/creds/langgraph /run/riffdb; do
  mkdir -p "$d" && chown 65532:65532 "$d"
done
chmod 0700 /run/riffdb /var/lib/riffdb/secrets /var/lib/riffdb/runtime \
           /var/lib/riffdb/creds/mlflow /var/lib/riffdb/creds/langgraph
chmod 0755 /var/lib/riffdb/public

# /usr/local/bin/setup.sh (runs as 65532:65532)
#!/bin/sh
set -eu
S=/var/lib/riffdb/secrets
umask 077
hex32() { od -An -tx1 -N32 /dev/urandom | tr -d ' \n'; }
[ -s "$S/capability.keys" ] || printf 'riffdb-capability-digest-keys-v1\n1:%s\n' "$(hex32)" > "$S/capability.keys"
[ -s "$S/idempotency.keys" ] || printf 'riffdb-idempotency-digest-keys-v1\n1:%s\n' "$(hex32)" > "$S/idempotency.keys"
chmod 0600 "$S/capability.keys" "$S/idempotency.keys"
if [ ! -s "$S/tls/server.pem" ]; then
  rm -rf "$S/tls"
  riffdb tls issue --out-dir "$S/tls" --san-dns riffdbd --san-dns localhost --san-ip 127.0.0.1
fi
chmod 0644 "$S/tls/ca.pem" "$S/tls/server.pem"
chmod 0600 "$S/tls/server.key"
chmod 0755 "$S/tls"
cp "$S/tls/ca.pem" /var/lib/riffdb/public/ca.pem.tmp
mv /var/lib/riffdb/public/ca.pem.tmp /var/lib/riffdb/public/ca.pem
chmod 0644 /var/lib/riffdb/public/ca.pem

# /usr/local/bin/bootstrap.sh (runs as 65532:65532 in network_mode: "service:riffdbd")
#!/bin/sh
set -eu
CA=/var/lib/riffdb/secrets/tls/ca.pem
OP=/var/lib/riffdb/runtime/operator
mkdir -p "$OP" && chmod 0700 "$OP"
for db in todo better-auth openfga langgraph mlflow; do
  cred="$OP/$db.credential"
  if [ -s "$cred" ]; then
    if riffdb --output json --endpoint https://127.0.0.1:7443 \
      --tls-trust-root "$CA" --database "$db" \
      --credential-file "$cred" server health >/dev/null 2>&1; then
      continue
    fi
    printf "existing credential %s failed authentication for %s\n" "$cred" "$db" >&2
    exit 1
  fi
  out="$(riffdb --output json --endpoint https://127.0.0.1:7443 \
    --tls-trust-root "$CA" --database "$db" \
    capability bootstrap --operator --lifetime-seconds 2592000 \
    --bearer-output "$cred")"
  case "$out" in
    *'"status":"created"'*) ;;
    *) rm -f "$cred"; echo "$out" >&2; exit 1 ;;
  esac
done

# /usr/local/bin/deploy.sh (runs as 65532:65532 on the bridge network)
#!/bin/sh
set -eu
CA=/var/lib/riffdb/public/ca.pem
RT=/var/lib/riffdb/runtime
APPS=/opt/riffdb-apps
DRIVER_CONF="$RT/driver/driverd.toml"
SOCKET=/run/riffdb/driver.sock
ENV_OUT=/var/lib/riffdb/public
mkdir -p "$RT/deployments" "$RT/driver" "$RT/roles"
chmod 0700 "$RT/deployments" "$RT/driver" "$RT/roles"
deploy() {
  db="$1"; app="$2"; role="$3"; cred="$4"; shift 4
  riffdb --output json --endpoint https://riffdbd:7443 \
    --tls-trust-root "$CA" --tls-server-name riffdbd \
    --database "$db" --credential-file "$RT/operator/$db.credential" \
    application deploy "$APPS/$app/riffdb.application.json" \
    --lock "$APPS/$app/riffdb.application.lock.json" \
    --provision-role "$role" \
    --deployment-dir "$RT/deployments" \
    --credential-output "$cred" "$@"
}
deploy todo        todo        TodoService           "$RT/roles/todo.credential" \
  --driver-config-output "$DRIVER_CONF" --driver-socket "$SOCKET" --driver-env-output "$ENV_OUT/todo.env"
deploy better-auth better-auth BetterAuthServer      "$RT/roles/better-auth.credential" \
  --driver-config-output "$DRIVER_CONF" --driver-socket "$SOCKET" --driver-env-output "$ENV_OUT/better-auth.env"
deploy openfga     openfga     OpenFGAServer         "$RT/roles/openfga.credential" \
  --driver-config-output "$DRIVER_CONF" --driver-socket "$SOCKET" --driver-env-output "$ENV_OUT/openfga.env"
deploy langgraph   langgraph   LangGraphCheckpointer /var/lib/riffdb/creds/langgraph/langgraph.credential
deploy mlflow      mlflow      MLflowTrackingServer  /var/lib/riffdb/creds/mlflow/mlflow.credential
chmod 0644 "$ENV_OUT"/*.env
```

### 5. Custom environments, credential lifetimes, rotation, and UID rules

1. **Custom environments and credential rotation (`--replace-role-credential`):**
   Both `capability bootstrap --operator` and `application deploy --provision-role`
   default `--lifetime-seconds` to `2592000` (30 days, the maximum capability
   lifetime). Pass `--force` to `capability bootstrap` only on an unbootstrapped
   database when intentionally replacing a leftover local output file from a
   prior interrupted attempt (cleanup of newly created or `--force`-replaced
   local files on connection or RPC failure is automatic, whereas a
   `bootstrap_conflict` response on an already-bootstrapped database returns
   exit status `0`).
   When an application manifest locks roles for multiple environments (such as
   `development`, `staging`, and `production` in `riffdb.application.json` and
   `riffdb.application.lock.json`), pass `--environment <ENV>` to
   `riffdb application deploy` to select the locked role whose declared
   `environment` matches `<ENV>` (or to verify that `--provision-role <ROLE>`
   is locked for `<ENV>`). Adding a new environment requires declaring a role
   for that environment in `riffdb.application.json` and running
   `riffdb application lock --write`:
   ```bash
   riffdb --database openfga application deploy \
     --environment staging \
     --replace-role-credential \
     --lifetime-seconds 2592000 \
     --credential-output /absolute/path/to/creds/role-openfga.credential
   ```
   During `--replace-role-credential`, the CLI proves the successor credential
   against the server and atomically replaces the watched `driverd.toml`
   credential path (`--credential-output` when supplied, or
   `<deployment-root>/driver-role.credential` by default) before revoking the
   predecessor capability, allowing a running `riffdb-driverd` host to reload
   the rotated credential without a restart.
2. **Host-side `riffdb-driverd` deployment across all four adapters:**
   Every language runtime (Go, TypeScript, and Python) can also connect through
   one host-level `riffdb-driverd` Unix socket (`RIFFDB_DRIVER_SOCKET`):
   ```bash
   riffdb --database openfga application deploy /path/to/riffdb-openfga/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   riffdb --database better-auth application deploy /path/to/riffdb-better-auth/profiles/organization-security/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   riffdb --database mlflow application deploy /path/to/riffdb-mlflow/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   riffdb --database langgraph application deploy /path/to/riffdb-langgraph/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   export RIFFDB_DRIVER_SOCKET=/run/user/1000/riffdb/driver.sock
   ```
3. **Container UID (`SO_PEERCRED`) and remote identity hash when sharing a socket across containers:**
   - `riffdb-driverd` enforces Linux `SO_PEERCRED` on every accepted Unix socket connection: the client process must run as the **same effective UID** as the owner of the socket directory (`65532:65532` in the Compose recipe above). If a container image defaults to `nonroot` (`65532`) while `riffdb-driverd` runs as your mapped host UID (`1000` with `userns_mode: "keep-id"`), set `user: "1000:100"` and `userns_mode: "keep-id"` on the client container as well.
   - `RIFFDB_REMOTE_HASH` in the generated `driver.env` is `sha256("<endpoint>|<tls_server_name>")` for the endpoint used during `riffdb application deploy`. Because `riffdb-deploy` in the Compose recipe above runs on the bridge network against `https://riffdbd:7443 --tls-server-name riffdbd`, the emitted `driver.env` already matches `driverd.toml`. If you ever run `riffdb application deploy` on the host against `https://127.0.0.1:17443` while `driverd.toml` inside a container network connects to `https://riffdbd:7443`, either **omit `RIFFDB_REMOTE_HASH`** (`OPENFGA_RIFFDB_REMOTE_IDENTITY_HASH`) so `riffdb-driverd` resolves and returns its verified remote identity hash on handshake, or compute `printf 'https://riffdbd:7443|riffdbd' | sha256sum`.
4. **Resetting a database after a failed bootstrap attempt:**
   Bootstrap is strictly one-shot per database. Each `<db>.redb` file has
   durable companion files in the same directory (`<db>.redb.journal*`,
   `<db>.redb.format`, `<db>.redb.derived`, `<db>.redb.riffoutbox`) plus its
   `projections_root` directory. Deleting only `<db>.redb` (or deleting files
   while `riffdbd` is still running and holding open file descriptors) leaves
   companion files from the previous `DatabaseId` behind and causes startup
   recovery or `credential_invalid` failures. To reset one database cleanly
   while `riffdbd` is stopped, remove all of its companion paths together:
   ```bash
   rm -rf /var/lib/riffdb/data/openfga.redb* \
          /var/lib/riffdb/data/outbox/openfga \
          /var/lib/riffdb/data/projections/openfga
   ```
   When redeploying an application against a recreated database from the same
   working tree, either pass `--replace-role-credential` or remove the stale
   local deployment state under `<app>/.riffdb/deployments/` (or `--deployment-dir`).
5. **Host-side client configuration, Rootless Podman permissions, and host-loopback services:**
   Use an **absolute path** for `credential_file` and `tls_trust_root`, ensure
   credential and key files are mode `0600` (regular files, never symlinks), and
   omit `tls_server_name` (or set `tls_server_name = "127.0.0.1"` to match
   `endpoint = "https://127.0.0.1:17443"`):
   ```toml
   [client]
   endpoint = "https://127.0.0.1:17443"
   database = "openfga"
   output = "json"
   max_attempts = 3
   credential_file = "/absolute/path/to/creds/operator-openfga.credential"
   tls_trust_root = "/absolute/path/to/secrets/ca.pem"
   ```
   *(In-network container peers that connect to `endpoint = "https://riffdbd:7443"`
   verify `DNS:riffdbd` automatically.)*

   > [!TIP]
   > **Rootless Podman UID mapping (`keep-id`) and host-loopback services:**
   > - The release `riffdbd` container runs as UID/GID `65532:65532` and requires `0600` secret files owned by its effective UID. When bind-mounting host directories under Rootless Podman, add `userns_mode: "keep-id:uid=65532,gid=65532"` so host-owned `0600` files appear owned by `65532:65532` inside the container (or use named volumes initialized by `riffdb-volumes` as shown above).
   > - Rootless bridge networks (`host.containers.internal` / `extra_hosts: ["host.docker.internal:host-gateway"]`) reach host services that listen on `*:11434` or the container gateway interface, but cannot reach host services that bind strictly to `127.0.0.1`. For containers that must reach host-loopback endpoints, either bind the host service to `0.0.0.0` / the container bridge, run the container with `network_mode: host`, or connect through a shared Unix socket volume (`riffdb-driverd`).

## MCP per application

Create one MCP configuration per database and role. Multiple entries may point
to the same `riffdb-mcp` binary and `riffdbd` endpoint, but each bridge is bound
to exactly one selected alias and credential. This preserves least authority
without requiring a separate server instance.

Run before registering a bridge:

```bash
riffdb-mcp doctor --config ~/.config/riffdb/mcp-myapp.toml
```

The doctor verifies routing and credential/tool discovery without widening a
narrow application role merely to grant health access.

## Isolation and operations

Backup, restore, reset, and removal operate on one database while the service is
offline. A fault in one database can make that database unavailable without
changing another database's authoritative state. Process-level resource limits
remain shared, so capacity planning must account for the combined configured
set.
