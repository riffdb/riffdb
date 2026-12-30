# Remote and Local Application Ingress

RiffDB application gRPC has three and only three listener profiles:

- `loopback_cleartext` for local development;
- `direct_tls` for TCP beyond literal loopback; and
- `local_socket` for a same-host or same-pod first-party client.

Hosted MCP supports `loopback_cleartext` and `direct_tls`. There is no insecure
non-loopback profile. Every protected operation still requires a RiffDB bearer
capability and the normal database selector; transport identity never becomes
application authority.

## Direct TLS

Configure a canonical public endpoint and one static certificate/key pair:

```toml
[server]
audience = "riffdb-application"
capability_keys = "/etc/riffdb/capability.keys"
idempotency_keys = "/etc/riffdb/idempotency.keys"

[server.application_listener]
mode = "direct_tls"
listen = "0.0.0.0:7443"
public_endpoint = "https://riffdb.internal.example:7443"
certificate_chain = "/etc/riffdb/tls/server-chain.pem"
private_key = "/etc/riffdb/tls/server-key.pem"
```

The leaf certificate must contain the endpoint's DNS name or IP address in its
subject alternative names. RiffDB validates the complete pair and endpoint
identity before opening the listener. The certificate must be a regular,
non-symlink file that is not group/world writable. The private key must be a
regular, non-symlink file with no group or other permission bits.

Replace certificate and key files using atomic same-directory renames. On the
next connection RiffDB reads both files as one snapshot and installs the new
identity only if the complete pair validates. Invalid or partially published
material retains the previous valid snapshot and emits a path-free diagnostic.
Established connections keep their existing identity until bounded drain.

The Rust client supports either an explicit CA bundle or the platform system CA
bundle:

```rust,ignore
use std::num::NonZeroU32;
use std::time::Duration;
use riffdb_client_rust::RiffDbClient;
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig,
    TlsServerIdentity,
};

let tls = TlsClientConfig::new(
    CanonicalHttpsEndpoint::parse("https://riffdb.internal.example:7443")?,
    ProtectedFilePath::new("/etc/my-app/riffdb-ca.pem")?,
    TlsServerIdentity::parse("riffdb.internal.example")?,
    Duration::from_secs(10),
    Duration::from_secs(30),
    NonZeroU32::new(1).unwrap(),
    NonZeroU32::new(128).unwrap(),
)?;
let client = RiffDbClient::connect_verified_tls(&tls).await?;
```

For publicly trusted endpoints (such as Let's Encrypt or cloud-managed TLS),
use `TlsClientConfig::system_trust` or omit `tls_trust_root` and
`tls_server_name` in client configuration to verify against the operating
system's CA bundle and derive the server identity from the endpoint host.

For a long-lived host that creates replacement channels, retain a
`VerifiedTlsConnector` instead. It validates the initial CA bundle, atomically
adopts a complete valid file replacement for later handshakes, and retains its
last valid snapshot when a replacement is missing, unsafe, or malformed.
Existing `RiffDbClient` channels keep the snapshot used for their handshake.
`last_reload_status()` reports only the closed current/retained disposition and
never exposes a path or certificate bytes.

The TLS surface uses rustls with the reviewed `ring` provider, certificate/key
files on the server, and either an explicit CA root or the platform system CA
bundle plus verified peer identity on the client. There is no mTLS, trust-all,
redirect, downgrade, cipher-suite, protocol-version, or provider configuration.

The CLI and `riffdb-mcp` stdio bridge accept the same verified target through
their configuration files (`client.toml` and `mcp.toml`, both written by
`riffdb application deploy`):

```toml
[client]
endpoint = "https://riffdb.internal.example:7443"
database = "default"
credential_file = "/run/secrets/riffdb-application.credential"
tls_trust_root = "/run/secrets/riffdb-ca.pem"
tls_server_name = "riffdb.internal.example"
```

```toml
[mcp]
endpoint = "https://riffdb.internal.example:7443"
database = "default"
credential_file = "/run/secrets/riffdb-application.credential"
expected_audience = "riffdb-application"
tls_trust_root = "/run/secrets/riffdb-ca.pem"
tls_server_name = "riffdb.internal.example"
```

When connecting directly to the hosted Streamable HTTP MCP endpoint at
`https://riffdb.internal.example:7443/mcp` instead of `riffdb-mcp`, bind a
separate capability credential with `--audience https://riffdb.internal.example:7443/mcp`
(see [MCP for Agents](../mcp/agent-cookbook.md)).

When `tls_trust_root` is omitted on an `https://` endpoint, the client uses the
platform system CA bundle; when `tls_server_name` is omitted, it derives the
expected server identity from the endpoint authority host. When supplied,
`tls_trust_root` must be an **absolute, normalized path** and `tls_server_name`
**must equal the host in `endpoint`** (for example, `endpoint = "https://127.0.0.1:7443"`
cannot be paired with `tls_server_name = "riffdbd"` or `"localhost"` — omit
`tls_server_name` to verify `IP:127.0.0.1`, or connect to `https://riffdbd:7443`).
`--tls-trust-root`, `--tls-server-name`, `RIFFDB_TLS_TRUST_ROOT`, and
`RIFFDB_TLS_SERVER_NAME` are the only CLI and environment overrides for those
TLS selectors. The CLI does not accept inline certificate PEM, bearer material,
or a verification override on the command line.

## Liveness and readiness

`riffdb server health` without a credential is a payload-free liveness probe.
It must also omit a database selector. Its successful response says only that
the application protocol process is alive: lifecycle is unspecified, the
database alias and authentication audience are empty, and readiness is false.
Adding a database selector to an unauthenticated probe rejects rather than
confirming whether that alias exists.

Database readiness is a separate authenticated probe. Supply the selected
database and a protected credential authorized for health; the response may
then include lifecycle, readiness, database alias, audience, and component
status. The canonical component names are `authoritative_storage`, `catalog`,
`commit_coordinator`, `projection`, `outbox`, `vector_staleness`, `replication`,
`promotion_receipt`, and `archive`; each is `healthy`, `degraded`, or
`unavailable`. `vector_staleness` reports embedding
quality state under its own identity and must not be interpreted as projection
or vector-index readiness.

The `archive` component is reported only when at least one archive is
configured for the database (`[[maintenance.archives]]` or
`[[databases.<alias>.archives]]`). A restore-only binding, one without
`backup = ...`, counts as configured: it runs no collector, so it reports
`healthy` alone. The component is `healthy` while every collector is running
or retrying without a recorded failure, and `degraded` while any collector
records a sink, collector, integrity, history-gap or unsupported-format
failure, or a collector could not start or has died. It is never
`unavailable` and carries no detail:
the archive's `RDB-LOG-0004` record and `riffdb-archive-v1` diagnostics name
the failure. Each request reads the collectors' live status. A degraded archive
makes aggregate authenticated health `degraded` while the database stays ready
and keeps serving; `authoritative_storage` is never changed by it.

On a primary, vector staleness is observed from the active contract's retained
vector health summaries. A breached threshold reports `degraded`; unavailable
or inconsistent observations report `unavailable`. A database whose contract
declares a vector field but holds no vector entity has no summary yet; it
reports `healthy` (zero partitions, zero stale entities) until the first vector
write (`degraded` while `projection` is not healthy), so a fresh deployment passes the
role-provisioning readiness gate. A partition observation without its summary,
or a summary that is malformed, names another lineage or an undeclared field,
or carries a drifted threshold, still reports `unavailable`. Contracts without
vector fields omit that component. Once authoritative serving is available, a
non-healthy projection, outbox, vector-staleness, replication, or archive component makes
aggregate authenticated health `degraded`. Container routing must use
authenticated readiness, while process restart may use unauthenticated
liveness. Neither probe prints bearer material.

### Replication health and statistics

Both node roles publish one `replication` health component. Its typed counters
also appear in authenticated gRPC Statistics. `role` is `primary` or `follower`.
Each frontier contains separate application and administration positions,
including an explicit before-first position. The counters are observations;
they cannot satisfy a read's freshness policy or authorize promotion.

The continuous follower waits for publication notifications on an open source
stream. A clean stream close reconnects after a fixed 250 ms pause and resets
failure backoff. Transient source failures back off from 250 ms to at most
30 seconds; a successfully applied frame also resets that backoff. Shutdown
interrupts either wait and drains storage work before releasing custody.
A complete frame already received is validated and durably applied before
shutdown releases the applier. Corrupt received input fails the drain; no new
stream is opened after shutdown is requested.

| Counter | Primary | Follower |
| --- | --- | --- |
| `source_frontier` | Published local source head | Last validated source-head observation, when known |
| `applied_frontier` | Published local source head | Completed local applied prefix |
| `acknowledged_frontier` | Oldest registered follower's durable acknowledgement | Recorded local durable acknowledgement, when present |
| `registered_followers` | Retained follower count, including disconnected followers | Omitted |
| `application_lag_sequences`, `administration_lag_sequences` | Source head minus oldest acknowledgement | Observed source head minus applied prefix |

Lag is measured in logical sequences, never elapsed time. Control-only receipts
do not increase it. A zero value means the two observed positions match;
omission means unknown or not applicable. A primary with no registered followers
reports count zero, omits acknowledgement and lag, and has healthy replication.
A follower can have an applied prefix without a recorded local acknowledgement
after recovery. Older sources may omit source-head metadata; the follower then
omits lag instead of reporting zero. MCP and CLI present 64-bit sequences and
lag as decimal strings to preserve their full range.

Other replication observations are healthy only when both lag counters are
zero and acknowledgement is present; otherwise they are degraded. A primary
also reports degradation when a live registration reaches its hold budget or
configured sequence expiry, even if both lag counters are zero. When
`[server.replication] voters` is configured, the primary's health component
counts only the voters' registrations, the same population the quorum
acknowledgement waits and follower retirement use: its
`registered_followers`, acknowledgement, lag, and budget or expiry degradation
ignore every other follower registration. Without configured voters every
follower registration counts. Statistics always report every retained
registration, voter or not. This health
observation never releases retention by itself. The internal expiry continuation
requires a previously persisted degradation point and an atomic audited release;
the primary schedules it through its existing coordinator. The observer makes
bounded passes and joins before coordinator shutdown. Operators manage these
policies through [follower registration and retirement](FOLLOWER-ADMINISTRATION.md).
A follower requires an available replication component, catalog, and authoritative read
storage for readiness. It has no primary commit-coordinator component. An
unavailable replication component makes follower health `not_ready`.

Under the accepted follower audit boundary, authorized Health/Statistics and
authenticated denied reads emit bounded redacted telemetry. They do not append
local durable audit. Writes and reads whose policy requires durable audit
remain refused with the typed follower-mode outcome.

## Application credential rotation

An application deployed with `--provision-role` retains its exact role hash,
capability ID, protected credential path, and resumable deployment state under
`.riffdb/deployments/<database>/`. Rotate it by rerunning the same exact locked
deployment with the same role and explicit replacement:

```bash
riffdb --config /run/secrets/riffdb-operator.toml application deploy \
  riffdb.application.json \
  --lock riffdb.application.lock.json \
  --provision-role TicketDeskApplication \
  --replace-role-credential
```

Replacement is a retained campaign, not revoke-then-create. RiffDB records a
fresh successor identity, creates a new create-only protected credential file,
proves the selected database and audience with authenticated health, proves
the successor's active contract and complete authorized command/query catalog,
switches generated application client configuration, then explicitly revokes
the predecessor. The predecessor file is removed only after revocation is
durably observed. The bearer is never returned in command output or deployment
state.

If the process stops at any phase, rerun the identical command with
`--replace-role-credential`. Omitting the flag while a campaign is active
fails with a resume instruction. If a crash loses a just-created successor
secret before local retention, the retry revokes that exact unusable
successor, preserves the predecessor, and asks for one more retry with a fresh
identity. A capability-ID conflict is never treated as authority owned by the
campaign and is never revoked.

Certificate/trust rotation and capability rotation are independent. Replacing
TLS files does not create, widen, or revoke an application role; replacing an
application credential does not modify TLS trust.

## Protected local socket

For a same-host or same-pod process, configure:

```toml
[server.application_listener]
mode = "local_socket"
path = "/run/riffdb/application.sock"
access = "owner_only"
```

`owner_only` publishes mode `0600`; `owner_and_group` publishes `0660`. The
parent directory must already exist and must not be group/world writable.
RiffDB refuses an existing pathname instead of deleting a potentially
unrelated file. After an unclean stop, the operator must verify and remove a
stale socket before restart. Normal shutdown removes only the socket inode the
process created.

The socket protects the transport boundary; it does not bypass bearer
authentication, database selection, authorization, or shared application
service semantics.

## Bounds and proxies

The optional `[server.application_listener.bounds]` table sets bounded maximum
connections, HTTP/2 streams per connection, handshake, idle, keepalive, and
drain durations. Defaults are documented in the
[configuration reference](../configuration.md). These are resource ceilings,
not application authority or durability controls.

Successful reads or writes reset the connection idle deadline. Both directions
observe expiry even when separate tasks are waiting to read and write.
Cancelling a Rust client call after its response has already been routed leaves
the session usable. Cancelling an outstanding call retains bounded correlation
state for late responses; command outcome uncertainty still requires the normal
idempotency recovery flow.

RiffDB ignores `Forwarded`, `X-Forwarded-*`, and proxy-supplied principal,
tenant, database, and authorization assertions. A proxy may carry the byte
stream, but the ordinary RiffDB credential and current authorization checks are
always repeated by the shared service. For hosted MCP HTTP sessions, the
pre-authentication rate-limit bypass is bound in constant time to the keyed
digest of the credential that created the live session; repeated invalid
credentials against a live session ID are rejected without refreshing session
activity and terminate the session at the abuse threshold (`ADR-0376`).
Because literal loopback peers share the loopback exemption from the per-peer
pre-auth bucket (remaining bounded by the global pre-auth pool), deployments
fronting `riffdbd` with a local loopback reverse proxy should enforce
per-client edge rate limits at the proxy.

Per-database storage ceilings (`max_storage_bytes`), write/read token-bucket
rate limits (`max_write_rps`, `max_read_rps`), and blocking pool bounds are
configured in `[maintenance.limits]` or `[databases.<alias>.limits]`; see the
[configuration reference](../configuration.md#per-database-resource-limits).
Deploy remote ingress behind external network connection controls as well when
operating shared infrastructure.

## Compose and Kubernetes

The current checked release surfaces are:

- `release/container/compose.yaml`,
  with a direct-TLS database, TCP pass-through proxy, and disjoint one-shot
  application/operator proof containers; and
- `release/helm/riffdb`, with a standalone stateful database pod, retained
  backup volume, authenticated typed-readiness gate, payload-free liveness,
  pass-through proxy, and opt-in proof Jobs using separate external Secrets; and
- `release/helm/riffdb-operator`, the first-party Rust Kubernetes Operator for
  multi-database standalone pools (`1..=512` databases), 3-/5-voter HA Raft
  clusters, automated TLS/key rotation, strict Ingress+Egress `NetworkPolicy`,
  and S3-compatible backups/restores (see
  [Kubernetes Operator](KUBERNETES-OPERATOR.md)).

`release/kubernetes/riffdb.yaml` and
`scripts/remote-kubernetes-render-check` are retained historical fixtures. They
are not the current NET-010 proof, an operator installation path, or
controlled-cluster execution evidence.

The release container normalizes the installed `riffdb` and `riffdbd` modes
inside the image before switching to its fixed non-root identity. A restrictive
host build umask therefore cannot produce an image whose runtime user cannot
execute the installed binaries. The acceptance harness also detects a rootless
Podman-backed `docker` command and applies `keep-id` only to the three RiffDB
containers, preserving owner-only config and credential mounts without running
the service as container root. Docker Engine uses the checked Compose file
without that override.

The application workloads mount no database, backup, digest key, TLS private
key, or operator credential. Chart Secret projections select only the required
keys and are copied by a bounded init container into a size-bounded,
memory-backed owner-only directory because RiffDB deliberately rejects
group-readable bearer and private-key files. Chart-owned probes and proof Jobs
use the exact release Service DNS identity; the values surface has no endpoint
or TLS-name override that can redirect them. Application routing begins only
after the authenticated probe returns the canonical typed `ready` result.
Bootstrap remains local-authority-only and outside chart assembly. The Compose
ceremony executes that one operation inside the database container's loopback
namespace and publishes the result to a protected operator-only handoff
directory. It does not permit bootstrap through the proxy.

Run `./scripts/remote-compose-acceptance` for the real container proof,
`./scripts/check-helm-operator-package` for the parsed chart gate, and
`./scripts/check-helm-upgrade-rehearsal` for the explicitly offline non-release
lifecycle render. The Compose proof builds the release image, starts sibling
containers, bootstraps through the TLS proxy, proves separate credentials,
rotates certificate files and the application credential, rejects the revoked
predecessor, and performs a bounded graceful stop. The pass-through proxy uses
the container runtime's resolver with bounded retries, so replacing or
restarting the database container cannot leave it pinned to a stale backend
address. Neither surface treats proxy headers or network placement as
authority.

Hosted MCP permits up to eight initialized sessions per authenticated capability
and 128 sessions per listener. Initialization returns HTTP 429 at either limit.
Repeated unauthenticated or invalid-credential requests also exhaust a bounded
per-IP failure bucket that returns HTTP 429 before invoking capability storage;
established callers carrying a live `Mcp-Session-Id` behind a shared NAT still
reach authentication so a misbehaving neighbor cannot lock out active sessions.

Each live session also counts rejected credentials presented with its
`Mcp-Session-Id`. Five consecutive rejections terminate that session; its owner
then receives HTTP 404 (HTTP 429 while the per-IP bucket is exhausted) and must
initialize a new one. The count covers wrong, malformed, expired, and revoked
credentials, whether or not the per-IP bucket is exhausted. It is cleared by the
next request that authenticates and matches the session's capability, so only an
unbroken run of five terminates. Requests that fail because the authenticator
could not decide (for example, capability storage is unavailable) are not
counted. The threshold is fixed and not configurable.

Session IDs are therefore sensitive. A party that learns a live
`Mcp-Session-Id` cannot use the session without its credential, but it can end
that session by sending five wrong credentials with the ID. Carry session IDs
only over TLS, keep them out of logs and URLs, and treat an unexpected HTTP 404
on an established session as a reason to re-initialize and review access logs.
