# Driver Host

`riffdb-driverd` is the long-lived Rust transport owner for generated
server-side TypeScript and Go bindings. It connects to one remote RiffDB
application over verified TLS, retains the protected capability credential,
pools HTTP/2 connections, and exposes only the intersection of one exact
generated application catalog and the selected symbolic role over a private
Unix socket. An operation generated for a different role is absent rather than
being sent remotely and rejected after the fact.

The host is not a generic gRPC proxy. Its local protocol cannot express kernel
entity/index reads, administration, contract deployment, ad-hoc RiffQL, raw
Protobuf, credentials, remote endpoints, numeric compiler IDs, field masks, or
arbitrary methods. Request input collections remain bounded at 4,096 items,
while query response payloads (`compact_query_result`, `packed_query_result`,
and response lists) accept up to 65,534 rows within the unchanged 8 MiB frame
ceiling. Generated TypeScript and Python reactive `seek*` methods require an
explicit checkpoint argument rather than defaulting to `"before-first"`.

## Configuration

Pass exactly one protected TOML path to `riffdb-driverd`. The file must be a
regular, non-symlink file with no group or other permissions. Every configured
path is absolute and normalized.

```toml
[driver]
socket = "/run/myapp/riffdb-driver.sock"

[application]
lock_file = "/srv/myapp/riffdb.application.lock.json"
manifest_file = "/srv/myapp/generated/riffdb.application.exact.json"
operation_catalog_file = "/srv/myapp/generated/mcp/tools.json"
database = "ea"
role = "EaApplication"

[remote]
endpoint = "https://riffdb.internal:7443"
tls_trust_root = "/run/secrets/riffdb-ca.pem"
tls_server_name = "riffdb.internal"
credential_file = "/run/secrets/ea-application.credential"
pool_connections = 4
streams_per_connection = 64
```

The socket parent directory must already exist, be a real directory, and have
no group or other permission bits. The socket is created as mode `0600`.
Another live owner, a symlink, or a regular file at the path stops startup. A
private same-owner stale socket can be reclaimed. Linux peer credentials
(`SO_PEERCRED`) are checked before a request is read: by default, the
connecting client process must run as the **same effective UID** as the owner
of the socket's parent directory (for example, in Docker/Podman Compose, run
both `riffdb-driverd` and socket client containers with matching `user:` and
`userns_mode: "keep-id"`). When a non-root client container runs under a
distinct fixed UID (such as distroless `65532`), `[driver]` may declare
`allowed_peer_uids = [65532]` (up to 16 explicit non-zero UIDs); the parent
directory must remain non-group/world-writable (`mode & 0o022 == 0`), and
`SO_PEERCRED` admits only the socket owner UID or a listed UID.

`riffdb-driverd` prints one stderr line for each refused peer, never a path
or the peer's request:

- a peer UID that is neither the owner nor listed: the peer UID, the socket
  owner UID and the `allowed_peer_uids` list;
- unverifiable peer credentials;
- a refused handshake: its code (`RDB-DRIVER-0001` handshake required or
  `RDB-DRIVER-0002` identity mismatch) and the refusal message, which names
  the mismatched identity fields, such as `role_definition_hash`, or an
  ambiguous target.

Rejections reach the printer through a 64-entry queue; if it fills, later
lines are dropped, the next line counts them, and a count still pending when
the daemon stops is printed at shutdown. Embedding the `riffdb-driver-host`
library prints nothing: `DriverSocket::serve_until` takes a
`SocketRejectionObserver`, which receives each `SocketRejection` with the same
closed fields (`DriverErrorCode`, `HandshakeMismatch`, owner UID and allowed
UIDs), and `IgnoreSocketRejections` (the default of
`DriverRuntime::serve_until`) discards every rejection. An observer only
reads a rejection; it cannot change it.

The complete socket pathname must fit the operating system's Unix socket
address, measured in filesystem bytes. Linux permits at most 107 bytes; other
Unix platforms may impose a smaller limit. Use a short protected runtime
directory. Native preflight rejects an unrepresentable address before reading
application artifacts, opening remote connections or changing the socket path.
The same platform check applies to the operator driver.

The endpoint is always HTTPS. There is no cleartext fallback, native-root mode,
trust-all mode, client-certificate setting, cipher-suite setting, or TLS
provider setting on this surface.

When deploying with `riffdb application deploy --provision-role <ROLE>`, the CLI
automatically writes `client.toml`, `client.env`, and `mcp.toml` into the
deployment directory. When the locked application includes TypeScript or Go
bindings (or when `--driver-config-output`, `--driver-env-output`, or
`--driver-socket` is passed explicitly), it also writes `driverd.toml`,
`driver.env`, and `operation-catalog.json` into the deployment directory,
defaulting the Unix socket path to a short runtime path (`<= 100` bytes). When
`--driver-config-output` points to an existing `driverd.toml` targeting the same
`[remote]` endpoint, `riffdb application deploy` merges the new database and
role into `[[applications]]` (up to 64 application targets per daemon) so a
single `riffdb-driverd` process and Unix socket can serve multiple databases and
roles simultaneously. One daemon serves one socket: if `--driver-socket` names a
different socket from the `[driver].socket` of the existing `--driver-config-output`
file, or of the deployment directory's own `driverd.toml`, the deploy is refused
with `driver_socket_mismatch` before it changes anything. The error names the
file, `configured_socket`, `requested_socket`, and the remedy: rerun with the
configured socket, or change or remove that file's `[driver].socket`:

The emitted `RIFFDB_ROLE_HASH` pins the symbolic role definition in the exact
application lock. It differs from the bound authorization identity, which also
includes deployment scope. Use the emitted environment directly; changing this
hash causes the driver handshake to fail closed.

```toml
[driver]
socket = "/run/user/1000/riffdb/driver.sock"

[[applications]]
lock_file = "/srv/todos/riffdb.application.lock.json"
manifest_file = "/srv/todos/generated/riffdb.application.exact.json"
operation_catalog_file = "/srv/todos/generated/mcp/tools.json"
database = "todos"
role = "TodoService"
credential_file = "/run/secrets/todos-service.credential"

[[applications]]
lock_file = "/srv/auth/riffdb.application.lock.json"
manifest_file = "/srv/auth/generated/riffdb.application.exact.json"
operation_catalog_file = "/srv/auth/generated/mcp/tools.json"
database = "better-auth"
role = "BetterAuthAdapter"
credential_file = "/run/secrets/better-auth.credential"

[remote]
endpoint = "https://riffdb.internal:7443"
tls_trust_root = "/run/secrets/riffdb-ca.pem"
tls_server_name = "riffdb.internal"
pool_connections = 4
streams_per_connection = 64
```

Create the socket parent directory with mode `0700` before starting the host.
Use the runtime directory for the account running the host.

Under `[remote]`, optional `standby_endpoints` and `read_replica_endpoints`
each accept up to four HTTPS endpoints in preference order. The standby list
supplies alternative endpoints for routing after a role change. The read
replica list supplies endpoints for eligible reads that satisfy the request's
freshness requirements. Both lists use the configured TLS trust root and server
name. The host checks each endpoint against the same exact application identities.
When several `[[applications]]` share one daemon, including two contract
versions of the same database and role, every application uses the same
endpoints. Each query is checked against the identity of the application that
sent it. A replica answer whose identity differs fails closed as
`RDB-PROTOCOL-0101`. A standby is checked against that same identity before a
failover.

Each query carries the invocation's `deadline_millis` to the server as the
standard gRPC deadline, so a follower's wait for a `read_after_commit` floor
ends no later than the caller's deadline. A `read_after_commit` query routed to
a read replica spends at most a quarter of the remaining deadline, capped at
250 milliseconds, at the replicas before it falls back to the primary with the
rest.

When a configured `credential_file` is rotated atomically on disk
(`riffdb application deploy --replace-role-credential` or
`riffdb capability rotate`), `riffdb-driverd` detects the inode/mtime change and
reloads the bearer token live without restarting the driver host or dropping
established local Unix socket sessions.

### Container deployment architecture and peer UIDs

> [!TIP]
> **Single-container TypeScript option (`ADR-0454`):** TypeScript applications on
> **Node.js 24+** can skip the `riffdb-driverd` sidecar, shared socket volume,
> and `allowed_peer_uids` entirely by setting `RIFFDB_ENDPOINT`,
> `RIFFDB_CREDENTIAL_FILE`, and `RIFFDB_TLS_TRUST_ROOT`. `@riffdb/client` loads
> the prebuilt platform Rust N-API addon in-process with identical TLS,
> credential-redaction, retry, and error semantics. Direct connections verify
> `database`, `contractLineage`, `contractVersion`, `contractBundleHash`, and
> `remoteIdentityHash` against `riffdbd`, and fail closed with `RDB-DRIVER-0002`
> if lock-only assertions (`RIFFDB_ROLE`, `RIFFDB_ROLE_HASH`,
> `RIFFDB_MANIFEST_HASH`, or `RIFFDB_CATALOG_HASH`) are set — unset those
> variables when migrating from `riffdb-driverd` to direct TLS, or keep the
> sidecar pattern below for Go applications, strict OS-process isolation between
> the application and its role credential, or role/lock identity pinning.

```mermaid
flowchart LR
  App["App Container (TypeScript / Go)<br/>e.g. node:24-slim, UID 1000"]
  Sock[("Shared Socket Volume<br/>/run/riffdb/driver.sock<br/>SO_PEERCRED check:<br/>owner UID 65532 OR allowed_peer_uids")]
  Driver["riffdb-driverd Container<br/>UID 65532<br/>0600 role credential + exact lock"]
  Server["riffdbd Container<br/>https://riffdbd:7443<br/>Verified TLS / HTTP/2"]

  App -->|"Local JSON over Unix socket"| Sock
  Sock -->|"Peer UID admitted"| Driver
  Driver -->|"HTTPS + Bearer capability"| Server
```

Application containers do **not** need to run as UID `65532`. Choose whichever
pattern matches your container images:

1. **Same UID (default, strictest socket mode):** Run both `riffdb-driverd` and
   application containers as `user: "65532:65532"`, set `/run/riffdb` to mode
   `0700` owned by `65532:65532`, and omit `allowed_peer_uids`. `riffdb-driverd`
   creates the socket with mode `0600` and admits only UID `65532`.
2. **Distinct application UID (`allowed_peer_uids`):** Keep `riffdb-driverd` on
   its default UID `65532` while running an official runtime image under its own
   non-root UID (for example `node:24-slim` at `user: "1000:1000"`). List the
   application UID in `[driver].allowed_peer_uids` (up to 16 explicit non-zero
   UIDs) and set `/run/riffdb` to mode `0755` (owned by `65532:65532`, never
   group- or world-writable). `riffdb-driverd` sets socket mode `0666` so the
   kernel permits `connect()`, then checks `SO_PEERCRED` before reading any byte
   and admits **only** UID `65532` or a UID listed in `allowed_peer_uids`.

#### Working Compose example with distinct driver (`65532`) and application (`1000`) UIDs

`driverd.toml` (owned by `65532:65532`, mode `0600`):

```toml
[driver]
socket = "/run/riffdb/driver.sock"
allowed_peer_uids = [1000]

[[applications]]
lock_file = "/opt/riffdb-apps/todos/riffdb.application.lock.json"
manifest_file = "/opt/riffdb-apps/todos/generated/riffdb.application.exact.json"
operation_catalog_file = "/opt/riffdb-apps/todos/generated/mcp/tools.json"
database = "todos"
role = "TodosApplication"
credential_file = "/var/lib/riffdb/runtime/roles/todos.credential"

[remote]
endpoint = "https://riffdbd:7443"
tls_trust_root = "/var/lib/riffdb/public/ca.pem"
tls_server_name = "riffdbd"
pool_connections = 4
streams_per_connection = 64
```

`compose.yaml` excerpt:

```yaml
services:
  riffdb-volumes:
    image: ghcr.io/riffdb/riffdb:0.3.2
    user: "0:0"
    entrypoint:
      - /bin/sh
      - -eu
      - -c
      - |
        mkdir -p /run/riffdb && chown 65532:65532 /run/riffdb && chmod 0755 /run/riffdb
    volumes:
      - riffdb-socket:/run/riffdb

  riffdb-driverd:
    image: my-org/riffdb-tools:latest
    user: "65532:65532"
    command: ["riffdb-driverd", "/var/lib/riffdb/runtime/driver/driverd.toml"]
    depends_on:
      riffdb-volumes: { condition: service_completed_successfully }
    volumes:
      - riffdb-runtime:/var/lib/riffdb/runtime:ro
      - riffdb-public:/var/lib/riffdb/public:ro
      - riffdb-socket:/run/riffdb
    healthcheck:
      test: ["CMD", "sh", "-c", "test -S /run/riffdb/driver.sock"]
      interval: 2s
      timeout: 2s
      retries: 60

  web-api:
    image: node:24-slim
    user: "1000:1000"
    depends_on:
      riffdb-driverd: { condition: service_healthy }
    environment:
      RIFFDB_DRIVER_SOCKET: /run/riffdb/driver.sock
      RIFFDB_DATABASE: todos
      RIFFDB_ROLE: TodosApplication
    volumes:
      - riffdb-socket:/run/riffdb
```

#### Troubleshooting Rootless Podman

- **Peer UID rejected (`rejected local socket connection: peer uid X does not match socket owner uid Y or allowed_peer_uids [...]`):**
  Check `riffdb-driverd` stderr for the exact numeric `peer uid` seen inside the
  container user namespace. Either add that non-zero UID to
  `[driver].allowed_peer_uids` (with `/run/riffdb` mode `0755`) or run both
  containers with matching `user:` and `userns_mode: "keep-id"`.
- **Bind-mounted host secrets owned by host UID `1000` appear as `root` or `nobody` inside `65532` containers:**
  For host bind mounts under Rootless Podman, add
  `userns_mode: "keep-id:uid=65532,gid=65532"` on services that read `0600`
  secrets or keys, or prefer named Podman volumes initialized by a one-shot
  `user: "0:0"` init service (`chown 65532:65532`).
- **Socket directory rejected at startup (`UnsafeDirectory`):**
  When `allowed_peer_uids` is omitted, the parent directory must have mode `0700`
  (`mode & 0o077 == 0`). When `allowed_peer_uids` is non-empty, the parent
  directory may allow traverse/read (`0755` or `0750`), but must never be group-
  or world-writable (`mode & 0o022 == 0`).
- **SELinux `EACCES` on bind-mounted socket or secret directories (Fedora/RHEL):**
  Append `:z` to shared socket volumes mounted by multiple containers (or `:Z`
  for single-container private volumes) when using host bind mounts.

### Serving several contract versions

One `riffdb-driverd` can serve two contract versions of the same database and
role at once, for example `v1` and `v2` instances of one application during a
rolling upgrade. Each `[[applications]]` entry is a separate target keyed by
`(database, role, contract_version)`, where the contract version comes from the
entry's lock file. Two entries with the same key stop startup. Give each
version its own lock, manifest, operation catalog and `credential_file`:

```toml
[[applications]]
lock_file = "/srv/todos/v1/riffdb.application.lock.json"
manifest_file = "/srv/todos/v1/generated/riffdb.application.exact.json"
operation_catalog_file = "/srv/todos/v1/generated/mcp/tools.json"
database = "todos"
role = "TodoService"
credential_file = "/run/secrets/todos-service-v1.credential"

[[applications]]
lock_file = "/srv/todos/v2/riffdb.application.lock.json"
manifest_file = "/srv/todos/v2/generated/riffdb.application.exact.json"
operation_catalog_file = "/srv/todos/v2/generated/mcp/tools.json"
database = "todos"
role = "TodoService"
credential_file = "/run/secrets/todos-service-v2.credential"
```

At startup the host proves, for each target, that the database's active
contract is that target's version or retains it in the serving window
`[v_floor ..= v_active]`. Each client's handshake carries its generated
bindings' identity, including the contract version, and is bound to the one
target that matches it; a handshake that matches more than one target is
refused as ambiguous (`RDB-DRIVER-0002`). A `v1` session's commands carry
version 1, and the server runs them through the forward command shim described
in [contract migrations](../contracts/MIGRATIONS.md#serving-predecessor-clients-during-a-rollout).

`riffdb application deploy --driver-config-output` adds a target for a lock
file at a new path whose contract version differs from the existing target's,
and replaces a target with the same lock file or contract version. Keep the
`v1` credential unrevoked while `v1` instances run: deploying `v2` with
`--replace-role-credential` revokes the predecessor capability. Remove the
`v1` target and revoke its credential once the `v1` instances have drained.

## Exact handshake

Before binding the socket, the host authenticates across every pooled TLS
channel and verifies each configured database alias, active contract
lineage/version, and bundle hash against its exact lock. Every local connection
then begins with protocol V2 `handshake`. Generated TypeScript and Go clients
present their baked-in `(contract_lineage, contract_version, contract_bundle_hash)`
(and optional `role` and `database` when multiple targets share the same daemon);
`application_manifest_hash`, `operation_catalog_hash`, `role_definition_hash`,
and `remote_identity_hash` (as well as `contract_lineage`, `contract_version`,
`contract_bundle_hash`, and `role` when `riffdb-driverd` serves a single
unambiguous matching target) may be omitted in the request and are resolved and
returned by `riffdb-driverd` from the verified target catalog. When supplied by
the client, every hash is verified for byte-for-byte equality. If
`riffdb-driverd` restarts on the same Unix socket path, retained TypeScript and
Go driver sessions automatically reconnect and re-handshake on the next
invocation. Both sides prove:

- protocol version and driver build identity;
- application manifest, active contract, generated module/operation catalog,
  and per-invocation schema hashes;
- selected database alias and symbolic role-definition hash;
- application value and structured-error registry hashes; and
- a digest of the host-configured verified remote endpoint identity
  (`sha256("<endpoint>|<tls_server_name>")`). When `riffdb application deploy`
  runs on the host against a port-forwarded URL (such as
  `https://127.0.0.1:17443`) while `driverd.toml` inside a container network
  targets an internal service name (such as `https://riffdbd:7443` with
  `tls_server_name = "riffdbd"`), omit `RIFFDB_REMOTE_HASH` from the client
  environment (or compute `sha256("https://riffdbd:7443|riffdbd")`) so the
  client does not pin the host-forwarded URL's hash against the container
  daemon's endpoint.

The local protocol never carries the endpoint or bearer credential itself. A
mismatch closes the application session before any remote operation runs.

`generated/mcp/tools.json` retains the least-sufficient V2 through V5 profile
when no generated command is present. A nonempty command registry selects the
strict V7 successor and records that predecessor profile. V7 command entries
bind the compiler's command ID and underscore MCP name, exact input and outcome
schemas, the service-owned operation envelope, and the mechanically composed
hosted output schema. Each command entry also states `idempotency_input`: the
input its contract names in the `idempotency_key` clause, or `null` for a
command that stores no outcome. The host refuses a catalog whose stated
binding is not one of the command's inputs or whose input is not a direct
string or UUID. Outcome recovery does not read it; the server derives the key
from the submitted request. Command and visible-query `mcp_descriptor` objects contain
only `name`, `inputSchema`, `outputSchema`, and the four standard safety hints.
The catalog is a generated expectation for parity checking; the live policy
grant still decides visibility and the service still owns dispatch.

Moving an exact package to V7 changes its MCP artifact hash and enclosing lock
identity but not the application-lock schema. Preview and review that hash
change before `application lock --write`; old V2 through V5 catalogs remain
readable and carry no V7 parity claim.

V6, the earlier command-bearing catalog, is no longer read. `riffdb-driverd`
refuses it at start with "driver operation catalog was generated by an earlier
RiffDB release" and names the fix: run `riffdb application lock --write` with
the current CLI and redeploy the generated files. Regeneration rewrites the
catalog, the generated Python module, and their two hashes in the lock. The
contract bundle, plan hashes, and database contents are untouched.

### Uncertain commands

When a command's submissions end in uncertainty, the host offers the exact
request it submitted once to the server's input-bound `RecoverOutcome` call
before it answers. The server derives the key and compares the input itself:
a stored outcome of the same input is returned as an ordinary result, and a
record the same key holds for different input is the `RDB-COMMAND-0101`
idempotency-key-reuse error with `outcome_uncertain: false`, never the other
request's result. Only when nothing is stored, the record is still pending,
or the call cannot be answered does the caller receive the `OutcomeUnknown`
error with `outcome_uncertain: true`. Nothing a local caller sends can change
which request is recovered. The command is never resubmitted by this
recovery. A server that predates the call is reported as `RDB-DRIVER-0102`
("the server does not support outcome recovery; upgrade the server") with
`outcome_uncertain: true`. Go, TypeScript, and socket-connected Python callers
get this behaviour without any change to their generated code. Batch items
whose batch reply is lost re-enter one at a time under their own keys, and a
re-entry that ends in uncertainty is recovered the same way. Reactive entries retain their closed
operation kind and action, and contextual reactions still pin the declared
reaction and target command identity.

## Calls, batches, and backpressure

An `invoke` selects one generated operation and repeats the exact generated
input-schema hash. Values use the shared tagged application-value registry;
integers and exact decimals never pass through floating point. Fixed-dimension
vectors cross this local JSON boundary as bounded arrays of exact IEEE-754
binary32 component bits; the host reconstructs and revalidates the canonical
finite vector before application dispatch. Query calls may carry an opaque
cursor, a read-after-commit frontier, and the one closed `admission_head`
consistency value. Deadline and retry bounds are explicit. Driver protocol V4
adds that stronger value; V1 through V3 remain readable but fail closed rather
than accept or downgrade it.

For a compiler-proven covering named query, a generated client also advertises
that it accepts the V2 compact result arm. The host returns the compiler-sealed
entity symbol, field order once, and bounded positional rows. The generated
operation-specific decoder checks that exact outcome, result field, entity,
layout, row width, value type, and bound before constructing typed results
directly. Callers cannot request a physical index or supply a layout. Queries
without a complete safe cover, and older clients that do not opt in, continue
to receive the legacy named-record result. CLI and MCP also retain that legacy
shape.

A `batch` selects one generated command, at most 4,096 independently
idempotent inputs, concurrency from 1 through 384, and a contiguous resume
checkpoint. Each item remains an ordinary command with its own durable outcome
and error. The batch is not one atomic transaction and cannot submit arbitrary
writes.

Pool connections, HTTP/2 stream admission, local connection count,
per-connection operations, response queues, and frame sizes are bounded.
Saturation returns the typed `RDB-CAPACITY-0101` result rather than creating an
unbounded queue. A peer has five minutes to complete its initial handshake.
After an exact handshake succeeds, the session remains attached until the
caller closes it or the host drains. This matters for generated applications
whose least-authority role sessions may legitimately remain quiet for more than
five minutes; the 256-connection host ceiling bounds that retained resource.

## Cancellation and uncertainty

Local requests and batches have explicit identities and may be cancelled from
the same authenticated local session. Batch cancellation propagates
to each in-flight ordinary command. Cancelling a read stops waiting without a
commit claim. Cancelling or timing out a command after submission reports
`outcome_uncertain: true` and prescribes resolution with the same idempotency
identity. It never reports that the command failed merely because the local
caller stopped waiting.
This includes contextual reaction actions that dispatch compiled commands.
Their recovery uses the original causation token and command input.

Go and TypeScript also report `RDB-UNCERTAIN-0101` if the local socket drops
after a command was submitted. A later call can reconnect after verifying the
replacement session identity. For command recovery, reuse the original
idempotency key and input.

TypeScript bounds its local invocation and reconnect wait with
`deadlineMillis`. Initial connection and handshake are jointly bounded at
30 seconds. After submission, an explicit abort sends cancellation and waits
up to one second for the driver's checked response, within the invocation
deadline.
The driver accepts operation deadlines up to 300 seconds. Its verified remote
channels give that deadline time to elapse before the transport ceiling.

Rust task cancellation also releases the local in-flight request registration
and pool admission. Dropping a batch releases its parent registration and
aborts its owned child tasks, whose registrations retire when their cancellation
is polled. A completed or aborted request does not reserve its local request ID
for the host's lifetime. This cleanup makes no claim about the durable outcome
of a submitted command; recovery still uses the original idempotency identity.

On SIGINT/SIGTERM integration, the host stops accepting work, asks established
connections to drain, allows a bounded 30-second completion interval, then
closes the private socket. Remote command uncertainty remains represented by
the same structured result.

## Reactive operations

The same `invoke` envelope supports generated durable stream pulls,
acknowledgements, negative acknowledgements, seeks, status, contextual work
items and reactions, plus resumable live-query updates. Cursors, lease tokens,
and causation tokens remain opaque. A live-query invocation returns one typed
snapshot, patch, reset, checkpoint, or terminal update; the caller reconnects
with the returned cursor.

Structured failures preserve the stable code, category, retryability, recovery
action, checked operation and symbol path, authorized contract identity, trace
identity, incident identity, and command uncertainty flag. Both success and
`error` frames are correlated by `request_id`; an uncorrelated or malformed
reply drops the local socket session, and any unusable reply received after a
command request is sent is classified as `OutcomeUnknown`. Local parsing never
classifies failures from prose.

## Reimport operator host

Application reimport uses a different process, socket, protocol, capability,
and target-language binding: `riffdb-operator-driverd`. It is not a mode of
`riffdb-driverd`, and the normal generated application client has no reimport
method. The Rust process owns verified TLS, the Capability V7 credential, the
exact portability artifacts, and the campaign identity. A target-language
operator sees only the protected socket and the public handshake identity.

The operator configuration is a protected regular TOML file (mode `0600`),
and every referenced path is absolute, normalized, non-symlinked, and
non-writable by group or other users:

```toml
[driver]
socket = "/run/riffdb/reimport-018f.sock"

[campaign]
database = "restored"
campaign_id = "018f2f85-3c20-7a31-8f11-112233445566"
contract_lineage = "orders"
scope = "whole_application"
portability_manifest = "/srv/orders/riffdb.portability.json"
export_manifest = "/srv/orders/export-manifest.json"
export_receipt = "/srv/orders/export-receipt.json"

[remote]
endpoint = "https://riffdb.internal:7443"
tls_trust_root = "/run/secrets/riffdb-ca.pem"
tls_server_name = "riffdb.internal"
credential_file = "/run/secrets/orders-reimport.credential"
```

Start the protected host with exactly that path:

```bash
riffdb-operator-driverd /run/riffdb/orders-reimport.toml
```

The V1 local protocol admits only `start`, `apply_page`, `status`, and
`cancel`. `start` must repeat the exact manifest and receipt already loaded by
the Rust host; `apply_page` carries one bounded canonical export page and its
exact hash. The host rejects alternate campaign, database, manifest, receipt,
page, cursor, or completion identities before invoking the server. It cannot
express an application command, raw row write, caller-selected idempotency,
remote endpoint, bearer credential, or storage operation.

The language bindings are deliberately separate from generated application
facades:

```go
session, err := operator.ConnectOperator(ctx, socketPath, operator.OperatorIdentity{
    Database: "restored", CampaignID: campaignID,
    PortabilityManifestHash: portabilityHash,
})
```

```ts
import { OperatorTransport } from "@riffdb/client/operator";

const operator = await OperatorTransport.connect(socketPath, {
  database: "restored", campaignId, portabilityManifestHash,
});
```

```python
from riffdb_application.operator import OperatorIdentity, OperatorTransport

operator = OperatorTransport.connect(
    socket_path,
    OperatorIdentity("restored", campaign_id, portability_manifest_hash),
)
```

One operator session is serial and bounded because it advances one durable
campaign. Closing the local connection does not cancel or roll back the
campaign; reconnect with the same identity and call `status`. Target-language
bindings decode structured public errors and never receive credentials or
secret diagnostic values.

## Cross-language conformance

RiffDB freezes one shared corpus under `fixtures/driver`. Rust, Go,
TypeScript, and Python each create and replay a command, perform a
read-after-commit query, and observe the same typed idempotency-reuse failure
against one verified-TLS daemon, database, contract, and symbolic role. The
same gate revokes that role and proves the retained host no longer supplies
authority. Every language observes the same typed `RDB-AUTH-0215` capability
revocation rather than a generic authorization denial. Local installed-artifact cells cover bounded cancellation,
uncertainty, malformed frames, reactive cursor/lease handling, and shutdown.

Run the complete proof with:

```bash
./scripts/driver-conformance --all-languages --remote
```

`fixtures/driver/manifests/*-v1.json` states each language's exact transport,
platform claims, feature availability, and corpus digest. An unsupported cell
is named explicitly; it is not filled by handwritten application glue.

The driver host is Linux-only. Generated Go and long-lived TypeScript
bindings speak this protocol through one retained local session. Their public
runtimes expose only the protected socket and public exact-handshake identity;
they have no endpoint, TLS, bearer-credential, gRPC, remote retry classifier,
kernel, or administration surface. Application authors must not hand-write
protocol frames. See [Go Applications](GO.md) and
[TypeScript Applications](../getting-started/TYPESCRIPT-APPLICATIONS.md).
