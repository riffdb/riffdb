# Multiple Databases

One `riffdbd` process can host up to 512 independently durable databases. Each
configured alias has its own redb file, catalog, credentials, commit sequence,
projections, outbox, health state, and recovery boundary.

## Selection occurs before authentication

Every public connection selects a canonical database alias before its
credential is authenticated, because each database authenticates against its
own capabilities. A credential is bound to one database audience and cannot
authorize another alias. The server does not fall back to a default database
when an explicit selection is unknown or malformed.

A selection that selects no database is answered as a failed authentication,
exactly as a known alias without a credential is answered: an unknown alias, a
malformed one, a duplicated `riffdb-database` selector, or no selector while
the process hosts several databases. gRPC answers `UNAUTHENTICATED`
(`riffdb.app.v1`, its `AuthorizationDenied` envelope), and REST and hosted MCP
answer `401`. An anonymous caller therefore cannot list the aliases a process
hosts from its answers. Aliases are not secret, though: a caller may infer from
timing that an alias exists, the same way it can infer a hostname. RiffDB keeps
the answers identical and performs no dummy lookup to hide that difference, so
do not put anything confidential in an alias. A known alias whose database cannot authenticate yet
(before bootstrap, while starting or stopping, during offline maintenance, or in
recovery) still answers gRPC `StorageUnavailable`, so its own clients retry
through that window. See [Errors and Outcomes](../reference/ERRORS.md).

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
- **Online soft-limit updates:** Updating soft per-database quotas in
  `[databases.<alias>.limits]` (`max_storage_bytes`, `max_write_rps`,
  `write_burst`, `max_read_rps`, `read_burst`) takes effect atomically online
  without restarting the process or interrupting sibling databases, and
  refreshes `riffdb_database_storage_quota_bytes` on `/metrics`. Immutable
  fields (`path`, `backup_root`, `projections_root`, `environment`,
  `[databases.<alias>.outbox]`, `extent_profile`, `cache_profile`,
  `max_blocking_operations`, `blocking_worker_threads`,
  `max_coordinator_capacity`, `idle_hibernate_seconds`, and control-plane
  topology) remain strictly fail-closed (`retained_database_changed`) and
  require a restart.
- **Online Raft retirement:** For a Raft-enabled database whose non-primary
  members have already been removed via `riffdb cluster member remove` (`<= 1`
  member remaining), writing the audited `<alias>.control.redb.retired` marker
  beside `<alias>.control.redb` authorizes removing `[databases.<alias>]` from
  `riffdbd.toml` online without restarting sibling Raft databases (`ADR-0445`
  Decision 5). Attempting online removal while `> 1` member remains or without
  the retirement marker fails closed.
- **Online digest-key rotation:** Updating `capability_keys` or
  `idempotency_keys` on disk (atomically replacing a mode-`0600` regular file
  with a new active signing key ID prepended while retaining every previously
  loaded verifying key ID with unchanged bytes and cross-namespace disjointness)
  promotes the new active signing key online without restarting and updates
  `riffdb_digest_active_key_id{namespace="capability|idempotency"}` on
  `/metrics`. World-readable files, malformed documents, cross-namespace key
  reuse, key-material mutation, or dropping a currently loaded key ID fail
  closed while leaving the active key rings intact.
- **Fail-closed validation:** If a modified configuration file is malformed, exceeds
  512 databases (`512 KiB` configuration document bound), mutates an immutable
  field of an existing `[databases.<alias>]` entry (`retained_database_changed` —
  such as changing its `path`, `projections_root`, `extent_profile`, or
  `[databases.<alias>.outbox]` after the alias is opened), or mutates
  process-wide listener, TLS, authentication, or resource settings, the reload
  is rejected with a warning diagnostic (`config reload rejected`) and the
  previously active database inventory remains unchanged. An added
  database whose data directory another `riffdbd` owns is rejected with
  `data_directory_in_use`, and one beside a role state written for another store
  with `role_state_of_another_store` or `role_state_without_store` (see
  [One store per data directory](STARTUP-INTEGRITY.md#one-store-per-data-directory)).
  An added database whose store another release's format wrote is rejected
  first, before its role state is read, with `unsupported_format`: the
  `RDB-LOG-0101` event names the added database in `database_alias` and
  carries the `RDB-FORMAT-0101` refusal naming both format identities and the
  action, and a store a newer release wrote also
  names `"remedy":"use_newer_release"` and its fix (see
  [Storage format refusals](../reference/ERRORS.md#storage-format-refusals)).
  Removing a database releases its data directory once no other database of
  the process uses it. To apply
  configuration changes to an already-open database alias, restart `riffdbd`
  (for example, `docker compose restart riffdbd`).

For installer-managed single-user deployments, you can also use the database management
workflow described in [Installation](../installation.md).

Do not copy a credential from one alias into another configuration. Create or
bind the application role against the target database so the credential,
audience, active contract, and named operations agree.

> [!TIP]
> **Coordinating application writes with an external authorization database (such as OpenFGA):**
> When one `riffdbd` instance hosts both your application database (for example
> `todos`) and an authorization datastore (`openfga`), avoid dual-writing them
> directly in an HTTP handler. Follow the
> [Reliable Cross-System Authorization Writes](../integrations/RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md)
> cookbook to commit entities and durable outbox intents atomically, deliver
> OpenFGA tuples idempotently with crash recovery, and reconcile missing tuples.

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

[databases.todos]
path = "/var/lib/riffdb/data/todos.redb"
backup_root = "/var/lib/riffdb/backups/todos"
projections_root = "/var/lib/riffdb/data/projections/todos"
environment = "playground"

[databases.todos.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/todos"
quota_encoded_bytes = 268435456

[databases.billing]
path = "/var/lib/riffdb/data/billing.redb"
backup_root = "/var/lib/riffdb/backups/billing"
projections_root = "/var/lib/riffdb/data/projections/billing"
environment = "playground"

[databases.billing.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/billing"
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
   for db in todos billing; do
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
           for db in todos billing; do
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

> [!NOTE]
> **Published container image includes `riffdb-driverd`:**
> The published `ghcr.io/riffdb/riffdb:0.3.3` image includes `/usr/local/bin/riffdb`,
> `/usr/local/bin/riffdbd`, `/usr/local/bin/riffdb-driverd`, and `/usr/local/bin/copy-protected`
> (built from `release/container/Dockerfile` and verified end-to-end by
> `./scripts/check-container-startup`). No separate candidate image build is required.

This consolidated recipe runs one `riffdbd` server hosting five isolated
application databases (`todos`, `billing`, `inventory`, `scheduling`, and
`analytics`), one shared `riffdb-driverd` Unix-socket host, and idempotent
provisioning stages that survive clean-volume startup, safe bootstrap/deploy
reruns, and retained-state container restarts.

### 1. Container image contents and locked application trees

- **Published RiffDB container (`ghcr.io/riffdb/riffdb:0.3.3`, built from `release/container/Dockerfile`):**
  Runs as UID/GID `65532:65532` and installs `/usr/local/bin/riffdb`,
  `/usr/local/bin/riffdbd`, `/usr/local/bin/riffdb-driverd`, and
  `/usr/local/bin/copy-protected` alongside POSIX `/bin/sh` and coreutils
  (`od`, `sha256sum`, `chmod`, `chown`). It intentionally omits `openssl` and
  `curl`. Generate 32-byte hex keys with `od -An -tx1 -N32 /dev/urandom | tr -d ' \n'`
  and issue TLS certificates with `riffdb tls issue`.
- **Packaging locked application trees into a tools image:**
  Each application deployment requires its complete locked application tree:
  `riffdb.application.json`, `riffdb.application.lock.json`, `riffdb/`
  (`contract.riff` and `queries/*.riffq`), and `generated/`. Copy each locked
  application directory into `/opt/riffdb-apps/<app>/` in a small derived tools
  image so both `riffdb-deploy` and `riffdb-driverd` share the exact same
  read-only lockfile paths:

```dockerfile
# syntax=docker/dockerfile:1
ARG RIFFDB_BASE_IMAGE=ghcr.io/riffdb/riffdb:0.3.3

FROM ${RIFFDB_BASE_IMAGE}
USER 0:0
COPY apps/todos      /opt/riffdb-apps/todos
COPY apps/billing    /opt/riffdb-apps/billing
COPY apps/inventory  /opt/riffdb-apps/inventory
COPY apps/scheduling /opt/riffdb-apps/scheduling
COPY apps/analytics  /opt/riffdb-apps/analytics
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

[databases.todos]
path = "/var/lib/riffdb/data/todos.redb"
backup_root = "/var/lib/riffdb/data/backups/todos"
projections_root = "/var/lib/riffdb/data/projections/todos"
environment = "development"

[databases.todos.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/todos"
quota_encoded_bytes = 268435456

[databases.billing]
path = "/var/lib/riffdb/data/billing.redb"
backup_root = "/var/lib/riffdb/data/backups/billing"
projections_root = "/var/lib/riffdb/data/projections/billing"
environment = "development"

[databases.billing.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/billing"
quota_encoded_bytes = 268435456

[databases.inventory]
path = "/var/lib/riffdb/data/inventory.redb"
backup_root = "/var/lib/riffdb/data/backups/inventory"
projections_root = "/var/lib/riffdb/data/projections/inventory"
environment = "development"

[databases.inventory.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/inventory"
quota_encoded_bytes = 268435456

[databases.scheduling]
path = "/var/lib/riffdb/data/scheduling.redb"
backup_root = "/var/lib/riffdb/data/backups/scheduling"
projections_root = "/var/lib/riffdb/data/projections/scheduling"
environment = "development"

[databases.scheduling.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/scheduling"
quota_encoded_bytes = 268435456

[databases.analytics]
path = "/var/lib/riffdb/data/analytics.redb"
backup_root = "/var/lib/riffdb/data/backups/analytics"
projections_root = "/var/lib/riffdb/data/projections/analytics"
environment = "development"

[databases.analytics.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/analytics"
quota_encoded_bytes = 268435456
```

### 4. End-to-end `compose.yaml` (volumes, setup, server, loopback bootstrap, network deploy, and `riffdb-driverd`)

Split provisioning into distinct services so each step uses the exact network
namespace and endpoint required by RiffDB's security model:
1. `riffdb-volumes` (`user: "0:0"`): initializes volume ownership (`65532:65532`) and directory modes (`0700` / `0755`).
2. `riffdb-setup` (`user: "65532:65532"`): idempotently generates `0600` digest keys via `/dev/urandom`, issues the CA and server certificate with `SAN = DNS:riffdbd, DNS:localhost, IP:127.0.0.1` via `riffdb tls issue`, publishes `ca.pem` (`0644`) to the public volume, and writes `riffdbd.toml` (`0600`).
3. `riffdbd` (`user: "65532:65532"`): runs the server with an unauthenticated liveness healthcheck against `https://127.0.0.1:7443` (omitting `--database` and `--tls-server-name`).
4. `riffdb-bootstrap` (`network_mode: "service:riffdbd"`): runs inside `riffdbd`'s network namespace so `https://127.0.0.1:7443` is local loopback. Checks existing operator credentials first via `server health` so reruns and restarts are idempotent and never pass `--force` over a valid credential.
5. `riffdb-deploy` (bridge network): runs `riffdb application deploy` against `https://riffdbd:7443 --tls-server-name riffdbd` — the **exact endpoint that `riffdb-driverd` and direct-TLS application services use** — so `driverd.toml` and `RIFFDB_REMOTE_HASH` in `*.env` match without overrides.
6. `riffdb-driverd` (`user: "65532:65532"`): runs `/usr/local/bin/riffdb-driverd /var/lib/riffdb/runtime/driver/driverd.toml` (included in the published `ghcr.io/riffdb/riffdb:0.3.3` image built from `release/container/Dockerfile` and inherited by `*riffdb-tools` alongside `/opt/riffdb-apps/*/riffdb.application.lock.json`), serving `/run/riffdb/driver.sock` to client containers whose UID matches `65532` or is explicitly listed in `[driver].allowed_peer_uids` (`SO_PEERCRED`).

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
      - analytics-credential:/var/lib/riffdb/creds/analytics
      - scheduling-credential:/var/lib/riffdb/creds/scheduling
      - riffdb-socket:/run/riffdb

  riffdb-setup:
    <<: *riffdb-tools
    depends_on: { riffdb-volumes: { condition: service_completed_successfully } }
    entrypoint: ["/usr/local/bin/setup.sh"]
    volumes:
      - riffdb-secrets:/var/lib/riffdb/secrets
      - riffdb-public:/var/lib/riffdb/public

  riffdbd:
    image: ${RIFFDB_BASE_IMAGE:-ghcr.io/riffdb/riffdb:0.3.3}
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
      - analytics-credential:/var/lib/riffdb/creds/analytics
      - scheduling-credential:/var/lib/riffdb/creds/scheduling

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
  analytics-credential:
  scheduling-credential:
  riffdb-socket:
```

Where `/usr/local/bin/{volumes,setup,bootstrap,deploy}.sh` inside `*riffdb-tools` are:

```bash
# /usr/local/bin/volumes.sh (runs as 0:0)
#!/bin/sh
set -eu
for d in /var/lib/riffdb/secrets /var/lib/riffdb/data /var/lib/riffdb/runtime \
         /var/lib/riffdb/public /var/lib/riffdb/creds/analytics \
         /var/lib/riffdb/creds/scheduling /run/riffdb; do
  mkdir -p "$d" && chown 65532:65532 "$d"
done
chmod 0700 /run/riffdb /var/lib/riffdb/secrets /var/lib/riffdb/runtime \
           /var/lib/riffdb/creds/analytics /var/lib/riffdb/creds/scheduling
# If application containers connect from a distinct non-root UID (for example
# node:24-slim at UID 1000) via `[driver].allowed_peer_uids = [1000]` in
# driverd.toml, use `chmod 0755 /run/riffdb` instead of `0700` so the peer can
# traverse the directory while SO_PEERCRED enforces the exact UID allowlist.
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
for db in todos billing inventory scheduling analytics; do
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
deploy todos      todos      TodoService       "$RT/roles/todos.credential" \
  --driver-config-output "$DRIVER_CONF" --driver-socket "$SOCKET" --driver-env-output "$ENV_OUT/todos.env"
deploy billing    billing    BillingService    "$RT/roles/billing.credential" \
  --driver-config-output "$DRIVER_CONF" --driver-socket "$SOCKET" --driver-env-output "$ENV_OUT/billing.env"
deploy inventory  inventory  InventoryService  "$RT/roles/inventory.credential" \
  --driver-config-output "$DRIVER_CONF" --driver-socket "$SOCKET" --driver-env-output "$ENV_OUT/inventory.env"
deploy scheduling scheduling SchedulingWorker  /var/lib/riffdb/creds/scheduling/scheduling.credential
deploy analytics  analytics  AnalyticsTracker  /var/lib/riffdb/creds/analytics/analytics.credential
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
   riffdb --database billing application deploy \
     --environment staging \
     --replace-role-credential \
     --lifetime-seconds 2592000 \
     --credential-output /absolute/path/to/creds/role-billing.credential
   ```
   During `--replace-role-credential`, the CLI proves the successor credential
   against the server and atomically replaces the watched `driverd.toml`
   credential path (`--credential-output` when supplied, or
   `<deployment-root>/driver-role.credential` by default) before revoking the
   predecessor capability, allowing a running `riffdb-driverd` host to reload
   the rotated credential without a restart.
2. **Host-side `riffdb-driverd` deployment across multiple applications:**
   Every language runtime (Go, TypeScript, and Python) can also connect through
   one host-level `riffdb-driverd` Unix socket (`RIFFDB_DRIVER_SOCKET`):
   ```bash
   riffdb --database todos application deploy /path/to/apps/todos/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   riffdb --database billing application deploy /path/to/apps/billing/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   riffdb --database inventory application deploy /path/to/apps/inventory/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   riffdb --database scheduling application deploy /path/to/apps/scheduling/riffdb.application.json --environment staging --deployment-dir /run/user/1000/riffdb/deployments --driver-config-output /run/user/1000/riffdb/driverd.toml --driver-socket /run/user/1000/riffdb/driver.sock
   export RIFFDB_DRIVER_SOCKET=/run/user/1000/riffdb/driver.sock
   ```
3. **Container UID (`SO_PEERCRED`), `allowed_peer_uids`, and remote identity hash when sharing a socket across containers:**
   - Application containers do **not** have to run as UID `65532`. TypeScript applications on **Node.js 24+** can alternatively connect directly over verified TLS via the in-process Rust N-API addon (`RIFFDB_ENDPOINT` + `RIFFDB_CREDENTIAL_FILE` + `RIFFDB_TLS_TRUST_ROOT`, `ADR-0454`) with no `riffdb-driverd` sidecar or socket volume. When using `riffdb-driverd`, it enforces Linux `SO_PEERCRED` on every accepted Unix socket connection and admits either the socket directory's owner UID (`65532` in the Compose recipe above) **or** up to 16 explicit non-zero UIDs listed under `[driver].allowed_peer_uids` in `driverd.toml` (for example `allowed_peer_uids = [1000]` for a `node:24-slim` container running as `user: "1000:1000"`, with `/run/riffdb` mode `0755`). See [Driver Host: Container deployment architecture and peer UIDs](../sdks/DRIVER-HOST.md#container-deployment-architecture-and-peer-uids) for a complete distinct-UID Compose example and Rootless Podman troubleshooting.
   - `RIFFDB_REMOTE_HASH` in the generated `driver.env` is `sha256("<endpoint>|<tls_server_name>")` for the endpoint used during `riffdb application deploy`. Because `riffdb-deploy` in the Compose recipe above runs on the bridge network against `https://riffdbd:7443 --tls-server-name riffdbd`, the emitted `driver.env` already matches `driverd.toml`. If you ever run `riffdb application deploy` on the host against `https://127.0.0.1:17443` while `driverd.toml` inside a container network connects to `https://riffdbd:7443`, either **omit `RIFFDB_REMOTE_HASH`** so `riffdb-driverd` resolves and returns its verified remote identity hash on handshake, or compute `printf 'https://riffdbd:7443|riffdbd' | sha256sum`.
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
   rm -rf /var/lib/riffdb/data/billing.redb* \
          /var/lib/riffdb/data/outbox/billing \
          /var/lib/riffdb/data/projections/billing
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
   database = "billing"
   output = "json"
   max_attempts = 3
   credential_file = "/absolute/path/to/creds/operator-billing.credential"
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

## Per-database disk quotas and multi-database Prometheus metrics

Each `[databases.<alias>.limits]` block may configure `max_storage_bytes`
(minimum `65536` bytes) alongside rate and concurrency limits. The resource
governor accounts for the full on-disk footprint owned by that alias—its
`.redb` store, `.riffdb-format*` markers, active/checkpoint/next/sealed
`.riffjournal*` files, `.derived` and `<alias>.control.redb` state,
`projections_root`, configured `outbox` directory, and `backup_root`—using a
bounded TTL cache (`250ms`) so hot write paths avoid re-walking directories on
every RPC. When an alias reaches or exceeds `max_storage_bytes`, storage-growing
writes on that alias fail closed with `Overloaded` while reads, uncertainty
recovery, capability revocation, application exports, health probes, and
sibling databases remain unaffected.

When `[server] metrics_listen` is configured on loopback, `GET /metrics`
exports bounded, cardinality-safe per-database Prometheus gauges and counters
for all hosted primary and follower aliases (`1..=512`), even when the first
configured database is a follower or hibernated:

- `riffdb_database_storage_bytes{database="<alias>",category="authoritative|journal|derived|projections|outbox|backups"}`
- `riffdb_database_total_storage_bytes{database="<alias>"}`
- `riffdb_database_storage_quota_bytes{database="<alias>"}` (`0` when unlimited)
- `riffdb_database_role{database="<alias>",role="primary|follower"}`
- `riffdb_database_command_requests_total{database="<alias>"}`
- `riffdb_database_commits_total{database="<alias>"}`

## High-Density Packing (`cache_profile`, Shared Worker Pools, and Raft Storage-Only Hibernation)

To pack dozens to hundreds of mostly-quiet databases (including HA Raft
databases, up to `512` per process) onto modest nodes without weakening
durability or per-database fault isolation (`ADR-0446`):

- **Compact cache and extent profiles:** Under `[databases.<alias>.limits]`, set
  `extent_profile = "compact"` (`8 MiB` journal extents instead of `64 MiB`) and
  `cache_profile = "compact"` (`2 MiB` primary `redb` cache, `512 KiB` derived
  sidecar cache, and `1 MiB` per-scope positive command-locator cache ceiling
  instead of `12 MiB` / `4 MiB` / `16 MiB`). Both profiles are immutable once a
  database is opened and leave commit durability, journal framing, and MVCC
  semantics unchanged.
- **Process-wide shared bounded worker pools:** `riffdbd` multiplexes blocking
  reads, command evaluation/writing/completion, projections, scrub, retention,
  source publication, saga recovery, and registration maintenance across bounded
  `O(cores)` process-wide pools gated by each database's
  `max_blocking_operations` permit and explicit `DatabaseAlias` scope. Optional
  contract-driven workers stay dormant when unused, keeping process OS-thread
  counts bounded (`O(cores)` rather than `O(databases)`) while preserving strict
  per-database error isolation.
- **Storage-only hibernation for idle Raft databases:** Configuring
  `idle_hibernate_seconds` (`1..=86400`) on a Raft-enabled database enables
  **storage-only hibernation** (`ADR-0446` Decision 3, amending `ADR-0444`
  Decision 4). Once leadership and membership are settled with zero learners and
  every active voter has acknowledged the durable tail, an idle primary drains
  and cleanly closes its data `redb`, derived sidecar, and data workers
  (`CleanCloseState::Clean`) while keeping its `ControlPlane` (OpenRaft),
  `<alias>.control.redb`, persisted `ControlVoteCell`, rollback marker, and
  `AppendBatch` heartbeats resident. Any incoming client RPC, lagging-member
  replication open, promotion, demotion, or maintenance operation wakes the data
  store in a single flight after verifying applied designation and persisted
  vote fencing; a primary deposed while storage-hibernated transitions directly
  to follower restart and never admits writes at a stale epoch.

```toml
[databases.tenant_alpha.limits]
extent_profile = "compact"
cache_profile = "compact"
max_storage_bytes = 1073741824
max_write_rps = 200
write_burst = 400
max_read_rps = 500
read_burst = 1000
idle_hibernate_seconds = 300
```

## Five-Database Application Stack Pattern (Docker Compose)

Larger platforms commonly host several independent subsystems on a single
`riffdbd` process—for example `app`, `identity`, `policy`, `workflows`, and
`events`—so every subsystem gets its own storage file, catalog, credentials,
projections, and outbox without running five separate database servers.

To keep multi-database deployments concise and idempotent across restarts:

1. **Declare `[databases.<alias>.outbox]` up front on every database whose
   contract executes `emit`.** `riffdb application deploy` emits an
   `outbox_requirement` notice when a contract emits domain events; configuring
   `[databases.<alias>.outbox]` before first boot avoids degraded `outbox`
   readiness after the first emitted event.
2. **Drive bootstrap and `application deploy` from a single table-driven loop**
   rather than duplicating per-database shell blocks.
3. **Choose the lightest transport per service:** use the in-process Rust N-API
   addon (`RIFFDB_ENDPOINT` + `RIFFDB_CREDENTIAL_FILE` + `RIFFDB_TLS_TRUST_ROOT`)
   for standalone Node.js 24+ services, a shared `riffdb-driverd` Unix socket
   (`RIFFDB_DRIVER_SOCKET`) when you want privilege-separated local services
   sharing one driver host, and direct TLS for remote or non-socket services.

```toml
# riffdbd.toml — five isolated databases hosted by one riffdbd process
[server]
audience = "platform-cluster"
capability_keys = "/run/secrets/capability.keys"
idempotency_keys = "/run/secrets/idempotency.keys"

[server.application_listener]
mode = "direct_tls"
listen = "0.0.0.0:7443"
public_endpoint = "https://riffdbd:7443"
certificate_chain = "/run/secrets/server.pem"
private_key = "/run/secrets/server.key"

[databases.app]
path = "/var/lib/riffdb/data/app.redb"
backup_root = "/var/lib/riffdb/backups/app"
projections_root = "/var/lib/riffdb/data/projections/app"
environment = "production"

[databases.app.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/app"
quota_encoded_bytes = 268435456

[databases.identity]
path = "/var/lib/riffdb/data/identity.redb"
backup_root = "/var/lib/riffdb/backups/identity"
projections_root = "/var/lib/riffdb/data/projections/identity"
environment = "production"

[databases.policy]
path = "/var/lib/riffdb/data/policy.redb"
backup_root = "/var/lib/riffdb/backups/policy"
projections_root = "/var/lib/riffdb/data/projections/policy"
environment = "production"

[databases.workflows]
path = "/var/lib/riffdb/data/workflows.redb"
backup_root = "/var/lib/riffdb/backups/workflows"
projections_root = "/var/lib/riffdb/data/projections/workflows"
environment = "production"

[databases.workflows.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/workflows"
quota_encoded_bytes = 268435456

[databases.events]
path = "/var/lib/riffdb/data/events.redb"
backup_root = "/var/lib/riffdb/backups/events"
projections_root = "/var/lib/riffdb/data/projections/events"
environment = "production"

[databases.events.outbox]
kind = "durable_local"
directory = "/var/lib/riffdb/data/outbox/events"
quota_encoded_bytes = 268435456
```

A single one-shot deployment script can deploy all five locked applications,
provision each service's least-privilege credential, and emit per-service
driver environment files (`--driver-env-output`) plus a shared `driverd.toml`:

```bash
#!/bin/sh
set -eu

# Format: "<database-alias> <manifest-path> <role-name>"
APPS="
app       /apps/app/riffdb.application.json       AppService
identity  /apps/identity/riffdb.application.json  IdentityService
policy    /apps/policy/riffdb.application.json    PolicyService
workflows /apps/workflows/riffdb.application.json WorkflowService
events    /apps/events/riffdb.application.json    EventService
"

printf '%s\n' "$APPS" | while read -r db manifest role; do
  [ -n "$db" ] || continue
  riffdb \
    --output json \
    --endpoint https://riffdbd:7443 \
    --tls-trust-root /run/secrets/ca.pem \
    --tls-server-name riffdbd \
    --database "$db" \
    --credential-file "/var/lib/riffdb/bootstrap/operator-${db}.credential" \
    application deploy "$manifest" \
    --deployment-dir "/var/lib/riffdb/deployments/${db}" \
    --provision-role "$role" \
    --credential-output "/var/lib/riffdb/credentials/${db}.credential" \
    --driver-config-output /var/lib/riffdb/driver/driverd.toml \
    --driver-env-output "/var/lib/riffdb/driver/${db}.env" \
    --driver-socket /run/riffdb/driver.sock
done
```

Because each service receives its own `<alias>.env` file (and optional
`<alias>.credential` file for direct TLS / N-API clients), a single Node.js 24+
process that needs to call multiple databases can load separate environment
maps without mutating `process.env`:

```ts
import { DriverGeneratedApplicationTransport } from "@riffdb/client";
import { AppClient } from "./generated/app/client.ts";
import { IdentityClient } from "./generated/identity/client.ts";

const app = await AppClient.connectFromEnv(
  DriverGeneratedApplicationTransport,
  { env: appEnv },
);
const identity = await IdentityClient.connectFromEnv(
  DriverGeneratedApplicationTransport,
  { env: identityEnv },
);
```

## Isolation and operations

Backup, restore, reset, and removal operate on one database while the service is
offline. A fault in one database can make that database unavailable without
changing another database's authoritative state. Process-level resource limits
remain shared, so capacity planning must account for the combined configured
set.
