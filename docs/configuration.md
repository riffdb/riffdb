# Configuration Reference

Application gRPC has a closed listener profile: development-only cleartext on
a literal loopback address, verified direct TLS (with optional mutual TLS and
automatic X.509 v3 certificate provisioning) on TCP, or a protected Unix
socket. Hosted MCP and direct HTTP/JSON application ingress support
literal-loopback cleartext or verified direct TLS (and mTLS) on TCP. There is
no insecure remote mode.
See [Remote and Local Application Ingress](operations/REMOTE-INGRESS.md).

Run `riffdbd --help` or `riffdbd -h` to print daemon options without loading a
configuration. CLI saga operations accept the shared client configuration and TLS flags.

## Project `riffdb.toml`

The database-shaped `init`, `push`, `generate`, `status`, `diff`, and `migrate`
verbs use a closed project document. They select `riffdb.toml` in the current
directory by default; explicit `--config` and then `RIFFDB_CONFIG` take
precedence. Other CLI commands retain the existing no-discovery behavior.

```toml
[client]
endpoint = "http://127.0.0.1:7443"
database = "default"

[project]
schema = "riffdb.application.json"
generators = ["rust"]
```

The schema path must be bounded, workspace-relative, and free of `.` or `..`
components. `generators` contains one through four unique values from `rust`,
`go`, `typescript`, and `python`. Unknown keys, duplicate targets, symlinked
configuration files, absolute or escaping schema paths, and empty target lists
reject without fallback. See the [Database-Shaped Project
Workflow](getting-started/DATABASE-WORKFLOW.md) for command semantics.

## `riffdbd`

Every server field resolves independently in this order:

1. an explicit CLI value;
2. its `RIFFDB_*` environment value;
3. an explicitly selected TOML document; then
4. the built-in safe local default.

A present invalid higher-precedence value rejects instead of falling through.
The TOML path is selected by `--config`, then `RIFFDB_CONFIG`, then absence.
There is no implicit configuration-file discovery.

The legacy database, environment, and backup settings below define one database
with alias `default`. A process may instead define 1 through 512
`[databases.<alias>]` tables. Mixing the legacy and named forms rejects.

| Setting | CLI | Environment | TOML | Default | Restart | Impact |
|---|---|---|---|---|---|---|
| Database | `--database` | `RIFFDB_DATABASE` | `server.database` | `data/riffdb.redb` | Yes | Correctness, storage compatibility |
| Application listener | `--listen` (legacy loopback only) | `RIFFDB_LISTEN` (legacy loopback only) | `server.grpc_listen` or `server.application_listener` | `127.0.0.1:7443` loopback cleartext | Yes | Availability, security |
| Environment | `--environment` | `RIFFDB_ENVIRONMENT` | `server.environment` | `local` | Yes | Capability authentication compatibility |
| gRPC audience | `--audience` | `RIFFDB_AUDIENCE` | `server.audience` | `riffdb-grpc-loopback` | Yes | Capability authentication compatibility |
| Hosted MCP listen | `--mcp-listen` | `RIFFDB_MCP_LISTEN` | `server.mcp_listen` or `server.mcp_listener` | absent | Yes | Availability, security |
| Hosted MCP origins | repeatable `--mcp-origin` | `RIFFDB_MCP_ORIGINS` | `server.mcp_origins` | empty | Yes | Browser-origin security |
| HTTP/JSON ingress listen | `--http-listen` | `RIFFDB_HTTP_LISTEN` | `server.http_listen` or `server.http_listener` | absent | Yes | Availability, security |
| Metrics listen | `--metrics-listen` | `RIFFDB_METRICS_LISTEN` | `server.metrics_listen` | absent | Yes | Observability, loopback security |
| Telemetry flight recorder | `--telemetry-flight-recorder` | `RIFFDB_TELEMETRY_FLIGHT_RECORDER` | `server.telemetry_flight_recorder` | absent | Yes | Observability, disk usage |
| Telemetry flight interval | `--telemetry-flight-interval-ms` | `RIFFDB_TELEMETRY_FLIGHT_INTERVAL_MS` | `server.telemetry_flight_interval_ms` | `10000` | Yes | Observability sampling cadence |
| Telemetry OTLP endpoint | `--telemetry-otlp-endpoint` | `RIFFDB_TELEMETRY_OTLP_ENDPOINT` | `server.telemetry_otlp_endpoint` | absent | Yes | External OTLP collector push |
| Telemetry push interval | `--telemetry-push-interval-ms` | `RIFFDB_TELEMETRY_PUSH_INTERVAL_MS` | `server.telemetry_push_interval_ms` | `10000` | Yes | External OTLP push cadence |
| Telemetry bearer token | `--telemetry-bearer-token-file` | `RIFFDB_TELEMETRY_BEARER_TOKEN_FILE` | `server.telemetry_bearer_token_file` | absent | Yes | Collector bearer authentication |
| Telemetry CA certificate | `--telemetry-ca-certificate-path` | `RIFFDB_TELEMETRY_CA_CERTIFICATE_PATH` | `server.telemetry_ca_certificate_path` | absent | Yes | Collector TLS verification |
| Backup root | `--backup-root` | `RIFFDB_BACKUP_ROOT` | `maintenance.backup_root` | `$CWD/backups` | Yes | Correctness, recovery, security |
| Projections root | `--projections-root` | `RIFFDB_PROJECTIONS_ROOT` | `maintenance.projections_root` or `databases.<alias>.projections_root` | `$CWD/projections`; for a named database, `<alias>-projections` beside its `backup_root` | Yes | Derived projection storage location, disk usage |
| Capability key path | `--capability-keys` | `RIFFDB_CAPABILITY_KEYS` | `server.capability_keys` | `config/capability.keys` | Yes | Authentication and key compatibility |
| Idempotency key path | `--idempotency-keys` | `RIFFDB_IDEMPOTENCY_KEYS` | `server.idempotency_keys` | `config/idempotency.keys` | Yes | Same-key recovery compatibility |
| Authorization diagnostics | `--authorization-diagnostics` | `RIFFDB_AUTHORIZATION_DIAGNOSTICS` | `server.authorization_diagnostics` or `databases.<alias>.authorization_diagnostics` | `true` (`false` when `environment` is `prod` or `production`) | Yes | Development authorization debugging vs production hardening |
| redb commit profile | `--redb-commit-profile` | `RIFFDB_REDB_COMMIT_PROFILE` | `server.redb_commit_profile` | `standard` | Yes | Durability defense, write throughput |

The only TOML tables and keys are:

```toml
[server]
database = "/var/lib/riffdb/data/riffdb.redb"
grpc_listen = "127.0.0.1:7443"
environment = "local"
audience = "riffdb-grpc-loopback"
capability_keys = "/etc/riffdb/capability.keys"
idempotency_keys = "/etc/riffdb/idempotency.keys"
# redb_commit_profile = "standard"
# mcp_listen = "127.0.0.1:7444"
# mcp_origins = ["http://127.0.0.1:3000"]
# http_listen = "127.0.0.1:7445"
# metrics_listen = "127.0.0.1:9464"
# telemetry_flight_recorder = "/var/lib/riffdb/telemetry/flight.ndjson"
# telemetry_flight_interval_ms = 10000
# telemetry_otlp_endpoint = "https://otel.example.com:4318/v1/metrics"
# telemetry_push_interval_ms = 10000
# telemetry_bearer_token_file = "/etc/riffdb/otel.token"
# telemetry_ca_certificate_path = "/etc/riffdb/otel-ca.pem"

[maintenance]
backup_root = "/var/lib/riffdb/backups"
# projections_root = "/var/lib/riffdb/projections"
```

`projections_root` is the absolute directory where columnar projection workers
keep their derived, rebuildable state. It must be a normalized absolute path
with a parent directory, and is resolved per database: the legacy
single-database form reads `--projections-root`, `RIFFDB_PROJECTIONS_ROOT`, then
`maintenance.projections_root`, defaulting to `projections` under the working
directory; a `[databases.<alias>]` table sets its own `projections_root`, and
without one uses `<alias>-projections` beside that database's `backup_root`. In
a container, point it inside the writable data volume.

`redb_commit_profile` is `standard` (the default) or `hardened`; any other value
refuses start. Both profiles commit every acknowledged write with immediate
durability under the same acknowledgement contract. `standard` uses redb's
checksummed one-phase commit slots with group commit, and assumes a
non-Byzantine host and storage stack. `hardened` adds redb's two-phase commit
defense for a stronger local threat model and takes the synchronous commit path
instead of group commit, at lower write throughput. The profile applies to
every database the process serves, and changing it requires a restart.

`server.database` must name a store this release wrote, or a path with no
store, which the first start initializes as a new catalog V3 database. No
setting, flag or environment variable selects a storage format or catalog, or
forces, resets, converts or upgrades a store: a store, backup or archive
written by another release is refused with `RDB-FORMAT-0101
unsupported_format` and nothing is changed (see
[Upgrade and Removal](upgrade-removal.md)).

### Direct HTTP/JSON application ingress, native mTLS, and automatic certificates

When `--http-listen` (`RIFFDB_HTTP_LISTEN`, `server.http_listen`, or
`[server.http_listener]`) is configured, `riffdbd` exposes a bounded HTTP/JSON
application ingress listener backed by the same `ApplicationService`,
`CredentialAuthenticator` (`Authorization: Bearer <token>`), and
`ListenerBounds` admission pipeline as gRPC and MCP:

- `GET /v1/health`: unauthenticated process-alive probe (`{"status":"alive"}`),
  or authenticated database readiness when `Authorization: Bearer <token>` (and
  optional `?database=<alias>`) is supplied.
- Every database route authenticates the bearer before it gives any readiness
  answer. A missing or unauthenticatable credential, and a `{database}` that
  names no configured database, receive the same `401`
  (`{"error":{"code":"unauthenticated","message":"authentication required"}}`).
- `POST /v1/databases/{database}/commands/{command}`: executes a compiled
  command by name with JSON arguments and required `Idempotency-Key` header (or
  `"idempotency_key"` body field).
- `POST /v1/databases/{database}/queries/{module}/{query}`: executes a compiled
  named RiffQL query with JSON parameters, freshness selection, and optional
  cursor pagination.
- `GET /v1/databases/{database}/outcomes/{idempotency_key}`: recovers a
  persisted command outcome by idempotency key.

Database-scoped HTTP requests return the same `401 Unauthorized` response for
an unknown alias and a credential that the selected database cannot authenticate.
Authenticated HTTP/JSON requests record their own durable `rest_http` service
audit ingress identity (`ServiceAuditRecordV4`, distinct from `grpc` and
`mcp_http`), retain every hosted HTTP control-plane restriction, and enforce
bounded per-database, per-caller post-authentication rate limiting that returns
`429 Too Many Requests` (`{"error":{"code":"overloaded",...}}`) without
disclosing alias or credential validity (`ADR-0361`). Pre-authentication rate
limiting enforces a bounded per-peer bucket alongside a global pre-auth pool;
loopback peer addresses (`127.0.0.1`, `::1`) bypass the per-peer bucket while
remaining bounded by the global pool, so if a local reverse proxy forwards
external clients over loopback, apply external per-client rate limiting at the
proxy edge as well.

Any `direct_tls` listener (`[server.application_listener]`,
`[server.mcp_listener]`, or `[server.http_listener]`) may enable native mutual
TLS by setting `client_ca_certificate = "/etc/riffdb/client-ca.pem"` and/or
automatic X.509 v3 certificate provisioning by setting `auto_issue = true` (with
optional `ca_certificate`, `ca_private_key`, and `validity_days`; startup verifies
existing auto-issued certificates against the current wall clock, reissues
expired certificates automatically, and renews approaching-expiry leaf
certificates asynchronously on a blocking worker before expiry, clamping each
reissued leaf's `notAfter` to the issuing CA's `notAfter` and failing closed if
the CA itself is near expiry). Operators can
also generate complete CA, SAN-bound server, and client mTLS bundles offline
with `riffdb tls issue --out-dir <DIR> --endpoint https://<host>:<port> --issue-client`.
When `client_ca_certificate` names a separate file from `ca_certificate`,
provide the client trust roots before startup. Server auto-issuance preserves
that file. Using the same path enables auto-issuance of a client certificate
from the generated CA.

First issuance happens only when neither the leaf (`certificate_chain`,
`private_key`) nor the CA (`ca_certificate`, `ca_private_key`) exists. Start-up
fails closed with lifecycle failure kind `tls_auto_issue_ca_missing`, and
writes nothing, when a leaf file exists but both CA files are missing, or when
exactly one of the two CA files is missing (with or without a leaf): a
replacement CA would silently invalidate the trust root every client has
pinned, and half a CA can neither sign nor be safely replaced. A CA whose two
files are present but unreadable, corrupt, not yet valid or expired fails
start-up closed with `tls_configuration`.

RiffDB does not rotate the auto-issued CA. It is issued with the validity
reported by its certificate, and a leaf is never issued past the CA's
`notAfter`. When the CA expires, or its files are lost, an operator must:

1. Stop `riffdbd`.
2. Delete the leaf certificate, the leaf private key, the CA certificate and
   the CA private key together (and the `client.pem`/`client.key` beside the CA
   if client issuance was enabled; they are re-issued).
3. Start `riffdbd`. It issues a new CA and leaf as a first issuance.
4. Distribute the new CA certificate; every client must re-pin it (and use
   the re-issued client certificate under mutual TLS) before it can connect.

Deleting only some of these files does not re-issue: a leaf without its CA
fails closed as above, and a CA without a leaf only issues a new leaf under
that CA.

At runtime every `direct_tls` listener (application, MCP and HTTP) checks
its auto-issued leaf once a minute, also while idle, and renews it before
expiry. Listeners configured with the same certificate files share one
renewal, so the files are never written by two listeners at once. If a
renewal cannot be completed (for example the CA is missing, unreadable or
expired) the listener keeps serving the current leaf, retries every 30
seconds, and logs `RDB-LOG-0104` once until a renewal succeeds. The event
names no file path and no key material.

### Server operational logging

`riffdbd` installs a process-owned, bounded logging pipeline before constructing
any database. The default is readable text on stderr at `info`. Select JSON Lines
for a container, systemd collector, or cloud log agent:

```toml
[server.logging]
format = "json"
level = "info"
stderr = true

# Optional, closed first-party component overrides:
[server.logging.components]
projection = "debug"
```

`--log-format` / `RIFFDB_LOG_FORMAT` and `--log-level` / `RIFFDB_LOG_LEVEL`
override the corresponding file fields. Formats are `text` and `json`; levels
are `error`, `warn`, `info`, `debug`, and `trace`. `--log-stderr` /
`RIFFDB_LOG_STDERR` accepts `true` or `false`; stderr is required while no other
log sink is configured. `--log-components` / `RIFFDB_LOG_COMPONENTS` replaces
file overrides with a bounded comma-separated selection such as
`projection=debug,storage=info`. The allowed components are `server`,
`configuration`, `projection`, `outbox`, `replication`, `retention`, `telemetry`,
`storage`, and `transport`. Unknown settings, components, and levels fail closed.
Logging settings require a server restart; a rejected online change retains the
previous configuration. `RUST_LOG` cannot enable dependency logging or bypass
redaction, even when the selected level is `trace`.

Each `riffdb.log/v1` record contains a UTC timestamp, severity, stable event code,
component, fixed message, build version, opaque process instance ID, and a closed
attribute object. Records contain no credentials, absolute paths, submitted
values, hostnames, or arbitrary internal error prose. Every record fits 16 KiB.
Producers enqueue output to an off-thread bounded writer; diagnostic delivery is
best effort and cannot change command outcomes or replace durable audit evidence.
Outbox native-stage and archive-stage censuses use the same pipeline as
`RDB-LOG-0900` evidence records. Their numeric protocol is carried in
`attributes.evidence` in JSON mode and obeys the configured sinks and drain.

Storage evidence lines take the same path. The storage engine never writes to
stdout or stderr: each `riffdb-retention-logical-bytes-v1`,
`riffdb-retention-physical-bytes-v1`, `riffdb-retention-source-bytes-v1/v2`,
`riffdb-retention-extent-retired-v1`, their `-refusal-v1` forms,
`riffdb-bootstrap-custody-work-v1` and
`riffdb-backend-read-probe-v1` sample is a fixed set of numbers queued in a
per-database outlet of 64 samples. One process-wide drain tick, which every
daemon runs whatever its retention, outbox or replication configuration,
empties every outlet once a second and emits each sample as an `RDB-LOG-0900`
record: in text mode the line is unchanged byte for byte, and in JSON mode it
is `attributes.evidence`. A sample therefore appears up to a second after it
was measured. At shutdown the tick stops and one final drain emits what each
closed database recorded last. A full outlet drops the newest sample rather
than delay a writer, and a process registers at most 1024 databases' outlets;
the next drain reports either loss as
`riffdb-storage-evidence-dropped-v1\tdropped=<samples>\tunregistered_stores=<databases>`.
The qualification collectors refuse a run that reports it.

Evidence records, the drop line included, are `INFO` events of the `server`
component, so they obey the log level like any other event: they are written
only when `level` (and any `server` entry under `components`) is `info`,
`debug` or `trace`. At `warn` or `error` the daemon writes no evidence at all.
The qualification scripts start `riffdbd` with `RIFFDB_LOG_LEVEL=info` and a
`server` component level of `info` or below, and refuse a run that produced no
evidence. Launches whose stderr is also read for `[riffdbd-diag]` provider
samples force `RIFFDB_LOG_FORMAT=text`; the campaign refuses a provider sample
in JSON form, and every provider collector refuses a run with none.

Reload rejection uses `RDB-LOG-0101` with a closed cause, retained-configuration
status, and repair guidance. Successful reconciliation uses `RDB-LOG-0102`.
Regular provider samples use debug-level `RDB-LOG-0200`; unavailable accounting
uses warning-level `RDB-LOG-0201` and remains visible at the default level.
For endurance evidence, explicitly enable `projection=debug`. Text output retains
the numeric provider protocol; JSON output carries the same counters in
`attributes`. The collector rejects missing, stale, unavailable, or malformed
samples rather than substituting zeros.

### Optional OTLP logs and request traces

Configure logs and traces independently in the server file. Each table requires
its full collector endpoint and a restart. An absent table disables that signal.

```toml
[server.telemetry.logs]
endpoint = "https://otel.example.com:4318/v1/logs"
# bearer_token_file = "/etc/riffdb/otel.token"
# ca_certificate_path = "/etc/riffdb/otel-ca.pem"
queue_capacity = 2048
batch_size = 128
export_interval_ms = 1000
timeout_ms = 5000

[server.telemetry.traces]
endpoint = "https://otel.example.com:4318/v1/traces"
sample_per_million = 100000
```

Both tables accept the queue, batch, interval, timeout, bearer and CA fields above.
Only traces accept `sample_per_million`. Bounds are 64–4096 queued records,
1–512 records per batch (no greater than queue capacity), 100–60000 ms between
exports, 100–10000 ms for the whole export, and 0–1000000 sampled requests per
million. Logs reserve 64 queue slots for warnings/errors; a capacity of 64 admits
only those severities. Configured OTLP logs can serve as the only log sink when
`server.logging.stderr = false`. Collector delivery remains best effort.

Use verified HTTPS, or literal-loopback HTTP for a local collector. Endpoints
cannot contain credentials, query strings or fragments. Redirects and remote
cleartext fail closed. Bearer files and CA bundles follow protected file custody;
paths must be disjoint from database, log and other process-owned storage.
`OTEL_*` environment values cannot select effective endpoints, credentials,
headers, resources, sampling or limits. No hostname, process argument or
application identity is detected into exported resources. Each resource contains
only `service.name=riffdbd`, the build version, and the same opaque process
instance ID used by local logs.

OTLP logs use the official SDK JSON encoder, the fixed `riffdb.operational`
scope and a structured `riffdb.log/v1` body. Request-scoped logs add `request_id`
and, when trace context exists, `trace_id` and `span_id`, also carried in the
native OTLP correlation fields. Unsigned observations beyond OTLP’s signed int64
range retain their exact decimal strings. Request spans use static names and the
checked SPEC 16.4 field vocabulary; unavailable observations stay absent. A trace is
separate from request, incident, idempotency and durable outcome identity.

Ingress accepts one exact W3C version-00 `traceparent` (55 lowercase ASCII
characters with nonzero trace/span IDs). Invalid or duplicate values are ignored;
`baggage` and `tracestate` are omitted. Remote IDs and sampled flags cannot change
local sampling, authorization or resource bounds. The process admits at most
4096 live spans, including retained executor parents, with at most 32 attributes,
32 events, one link and 256 bytes per string.

Log and trace exporters run independently on dedicated bounded workers. Each has
one in-flight batch, at most three attempts within its whole-export deadline,
a 1 MiB request cap and a 64 KiB response cap. Only a complete valid OTLP response
confirms acceptance; aggregate partial rejection is counted separately. Queue
loss, failure, acceptance, export duration and last-success age appear in closed
`riffdb_telemetry_*` metrics. An unknown success age is `-1`. Metrics contain no
endpoint, exception prose, request, tenant or trace labels. Local-only
`RDB-LOG-0610` warnings report the first failure and repeat at most once per
minute during an outage; `RDB-LOG-0611` reports recovery. These records cannot
recurse through OTLP logs.
An outage cannot change database readiness or command outcomes. Shutdown uses
the process diagnostic deadline; telemetry is neither durable nor exactly-once.

### Loopback metrics, OTLP push, and telemetry flight recorder

When `--metrics-listen` (`RIFFDB_METRICS_LISTEN` or `server.metrics_listen`) is
configured, `riffdbd` binds a literal IPv4 or IPv6 loopback address with a
non-zero port and serves read-only HTTP/1 `GET /metrics` in Prometheus text
format (`text/plain; version=0.0.4; charset=utf-8`) and `GET /v1/metrics` in
OpenTelemetry JSON `ExportMetricsServiceRequest` format (`application/json`).
Non-loopback addresses, zero ports, non-`GET` methods, and other request paths
fail closed. All exported counters, gauges, and stage histograms use closed
compile-time label vocabularies and numeric identifiers; raw tenant, entity,
request, and secret values are never emitted.

When `--telemetry-flight-recorder <PATH>` (`RIFFDB_TELEMETRY_FLIGHT_RECORDER` or
`server.telemetry_flight_recorder`) is configured, `riffdbd` appends one bounded
`riffdb.telemetry.flight-record.v1` NDJSON line at startup, every
`--telemetry-flight-interval-ms` (`100..=3600000`, default `10000`), and after
graceful drain on shutdown. Operators can aggregate a recorded flight file
offline with `riffdb telemetry summarize <PATH>` (in human or `--output json`
mode) to inspect throughput deltas, stage latency `p50`/`p95`/`p99` high-water
marks, writer busy saturation, health transitions, online retention state/fence
and pruned-sequence progress, and storage/journal byte growth across 24-hour and
72-hour soak runs.

When `--telemetry-otlp-endpoint <URL>` (`RIFFDB_TELEMETRY_OTLP_ENDPOINT` or
`server.telemetry_otlp_endpoint`) is configured, `riffdbd` periodically (every
`--telemetry-push-interval-ms`, `100..=3600000`, default `10000`) and once on
graceful shutdown drain sends a bounded HTTP/1.1 `POST` carrying the
redaction-safe OTLP JSON `ExportMetricsServiceRequest` snapshot to a verified
`https://` collector endpoint or a literal loopback `http://127.0.0.1:<port>/...`
/ `http://[::1]:<port>/...` collector agent. Non-loopback cleartext `http://`
collector endpoints fail closed at configuration parse time.

Metrics push preserves the existing cumulative metric names, types, buckets,
labels, resource and OTLP JSON value model. Its process-owned worker captures the
latest cumulative state when ready; interval snapshots never accumulate in a
queue. Large snapshots split into requests of at most 512 data points and
1 MiB, retaining every point's timestamp, labels and cumulative semantics.
Encoding is bounded to a 16 MiB snapshot and 64 requests. The complete snapshot
shares one five-second export budget; a later interval observes current totals,
including after an outage, and never replays them as deltas.

A complete bounded HTTP/OTLP response is required for acceptance. Partial
rejection counts accepted and rejected data points separately. A 429 or retryable
5xx can retry at most twice within the same deadline; an excessive or malformed
`Retry-After` stops the batch rather than overriding collector backpressure.
Malformed/truncated/oversized responses, TLS errors and unavailable protected
credentials are failures. Collector error text is discarded. Bearer and trust
material are checked again between exports, so an invalid replacement fails
closed and a valid protected rotation is adopted without changing the endpoint.

Metrics has its own I/O runtime and one pending resolver lookup, independent of
log/trace workers and database request execution. Primary graph replacement
retains only the latest metrics source; an older graph cannot stop its successor.
On process shutdown, periodic capture stops, request observations finish, and
all three signals plus local writers share the same final diagnostic deadline,
at most five seconds inside the existing process deadline. Exporter failures
remain visible through closed `riffdb_telemetry_*` metrics and local diagnostic
warnings without changing readiness or acknowledged database outcomes.

### Named archive directories

An operator may bind up to 16 archive names per database in TOML. The legacy
single-database form uses `[[maintenance.archives]]`; the named form uses
`[[databases.<alias>.archives]]`. Each entry requires `name`, `path`, and `encryption`:

```toml
[[maintenance.archives]]
name = "daily"
path = "/var/lib/riffdb/archives/daily"
encryption = "operator_managed"
```

Names are checked identifiers and must be unique within their database. Paths
must be bounded absolute directories and disjoint from every database, backup,
projection, archive and other reserved process path. Invalid or overlapping
entries reject configuration. `encryption` is either `unencrypted` or
`operator_managed`; the latter declares external operator-provided encryption,
and does not ask RiffDB to encrypt files. Archive paths never come from restore
request input.

Add `backup = "baseline"` to the entry to collect published changelog frames
beside the verified full backup named `baseline` under this database's
`backup_root`. Without `backup`, the entry is available for restore only.
The backup must already exist when the database starts. Each collector verifies
its backup and existing archive before appending; it never rebinds an archive
to a different backup or history incarnation. Use a new directory for a new base.

Collection runs independently of command acknowledgement and the write gate.
Each collector buffers at most one uncertain frame and retries those exact bytes
up to three attempts. Transient runtime sink unavailability keeps primary writes
available, fences online retention at the last confirmed archive sequence,
reports the authenticated health `archive` component `degraded`, and retries with bounded exponential backoff
(1 s up to 60 s) so collection resumes automatically when the sink returns. A
missing or invalid backup, unavailable startup sink, pruned history gap, changed
lineage, or permanent integrity fault stops that collector with a redacted
diagnostic without stopping primary writes; correct the cause and restart or
re-seed from a fresh backup to resume. Shutdown joins all collectors before
closing storage. The `0.3.x` release supports local filesystem sinks;
`operator_managed` encryption must be supplied outside RiffDB.
See [Backup and Restore](backup-restore.md).

### Durable local and HTTP webhook outbox destinations

An optional `[maintenance.outbox]` section, or `[databases.<alias>.outbox]`
for named databases, configures either:

- `kind = "durable_local"` with an optional absolute protected `directory`
  (defaults to `<database_path>.riffoutbox` when omitted, and automatically
  created with mode `0700` on startup if it does not exist yet) and positive
  `quota_encoded_bytes` (defaults to `268_435_456` / 256 MiB when omitted), or
- `kind = "http_webhook"` with a verified `https://` or literal loopback
  `http://` `endpoint`, optional `destination_id` (default
  `"server/http-webhook"`), optional `ca_certificate_path`, optional mode-`0600`
  `bearer_token_path`, `timeout_seconds` (`1..=300`, default `5`), and
  `max_attempts` (`1..=64`, default `32`). Webhook deliveries always execute
  outside the authoritative command commit transaction, carry the hex-encoded
  12-byte `EventId` in `Idempotency-Key` and `X-RiffDB-Event-Id`, retry `401`,
  `403`, `408`, `429`, `5xx`, and transport errors after delays that double from
  one second up to five minutes (`401` and `403` are retried through `max_attempts`
  before dead-lettering so transient webhook credential-rotation windows do not
  drop events). Other permanent `4xx` rejections go directly to the dead-letter
  state.

Configuration is restart-applied and refused on followers. When online sequence
retention (`retained_sequences`) is configured on a primary database and
`[maintenance.outbox]` (or `[databases.<alias>.outbox]`) is omitted, `riffdbd`
automatically provisions a `durable_local` outbox spool at
`<database_path>.riffoutbox` with a 256 MiB (`268_435_456`-byte) quota so
emitted events are durably archived and acknowledged for online history
pruning. See [Durable Local Outbox Archive](operations/LOCAL-OUTBOX-ARCHIVE.md)
for custody, delivery, accounting, and offline inspection.

### Online retention

`riffdbd` can compact commit history while it serves. The legacy
single-database form uses `[maintenance.retention]`; the named form uses
`[databases.<alias>.retention]`:

```toml
[maintenance.retention]
retained_sequences = 1000000
sequences_per_epoch = 256
```

Set exactly one of `retained_sequences`, a positive count of commit sequences
to keep below the durable application head, or `hold = true`.
`sequences_per_epoch` bounds each step, from 1 through 256 (default 256). An
absent section is a hold, so a configuration that never names retention prunes
nothing online. Targets are sequence counts, never ages. Any other key, both
forms together, or an out-of-range value rejects configuration.

With a target, one background lane per database advances the retention
watermark in steps. Each step is one administration transition through the
database's single ordered writer. It removes whole command segments, appends the
chained tombstone, and advances the watermark in one atomic commit.
A journal-backed command waits until its extent is sealed. A sealed extent may
span several logical prune steps; each step still covers at most 256 sequences.
Logical pruning keeps the extent's bytes intact. The lane reclaims a whole file
only after every command in it has been pruned and the existing source-history
protocol has released every receipt reference. The retained source resume anchor,
older pinned snapshots, and an active background scrub keep the file alive. The
lane never creates a source acknowledgement or discards a receipt to free space.
One retired file can supply the next preallocated journal spare; excess eligible
files are deleted. Only sealed extents are reclaimed: history pruned inside the
active extent keeps its bytes until that extent fills and rotates (or is
re-anchored) and is then sealed and retired, so a database whose active extent
never fills holds up to one extent of pruned history on disk, within the space
the extent preallocated. File work runs outside the ordered writer gate.
Repeated requests for a missing spare share the unfinished preparation job and
its completion signal. They do not queue additional waiting sealer threads or
create new extent-publication obligations. Each actual extent publication keeps
its own completion tracking. A completed failed preparation permits a fresh
attempt; it does not certify a failed extent publication.
The lane holds no exclusive lease and opens no second writer. A writer waits
behind at most the one step in progress. After each attempt that took the writer gate, the lane rests
nineteen times the time it held the gate, so it holds the writer at most about
five percent of the time and a large backlog compacts gradually rather than at
full speed. It plans each step without the writer gate and takes the gate only
when it has history to remove. With the Standard durability profile, it prepares
retained views and the tombstone digest from a pinned composite snapshot outside
the gate. The writer revalidates every precondition and current fence before
submitting one V4 prune frame through the existing group-sync journal lane.
Durability completes after releasing the gate; watermark publication precedes
the corresponding deletion view. It does not drain unrelated command frames
just to prune. Checkpoint materialization remains background work. Hardened
profile steps retain their direct engine transaction. Once the lane reaches its
target or a fence it rechecks about once a second. A single command segment
larger than the budget is removed alone, never more than 256 sequences.
A crash at any point in a step reopens with the watermark either before or after
that step, and the restarted lane resumes.

Offline pruning releases its owned primary and projection-sidecar handles
before reading back the committed watermark for its result. This preserves the
same projection fences and sub-range deletion semantics.

The lane never passes a fence: projection frontiers, durable event-consumer
checkpoints, undelivered outbox events, a staged contract migration, operator
holds, and registered followers' acknowledged frontiers. An unreadable fencing
source stops the lane with an internal incident until the next restart; it never
prunes past it. No gRPC health member, control RPC, or MCP tool drives the lane,
and application principals have no retention operation. While `riffdbd` serves,
`/metrics`, `/v1/metrics`, and the periodic NDJSON flight recorder export the
closed online retention state (`riffdb_online_retention_state` /
`online_retention_state`), active binding fence
(`riffdb_online_retention_fence` / `online_retention_fence`), completed step
count (`riffdb_online_retention_steps_total`), pruned sequence count
(`riffdb_online_retention_sequences_total`), and latest watermark sequence
(`riffdb_online_retention_watermark_sequence`). The shutdown release census line
also records its state after graph teardown has joined the lane, the name of the
fence that last held it, and its final step and sequence counts. An enabled lane
normally ends as `cancelled`; a refused lane remains `refused`, and a configured
hold that starts no worker remains `holding`. The graph and process release
receipts share that frozen observation. The separate
`riffdb-retention-extents-v1` line records files deleted or recycled, passes held
by references or readers, and off-writer reclamation microseconds. Logical
sequence progress does not imply physical space reclamation.

On terminal refusal, `riffdb-retention-refusal-v1` records closed numeric
`phase`, `kind`, and `site` fields. Phase 1 covers step and observation work;
phase 2 covers validated-prefix refresh. The site identifies the server
boundary that returned the error:

| Site | Boundary |
| --- | --- |
| 1 | Retention step attempt |
| 2 | Validated-prefix refresh |
| 3 | Captured-observation pending probe |
| 4 | Observation work during writer rest |
| 5 | Observation or publication work during checkpoint wait |

Kind 1 means unavailable; 2 unknown commit status; 3 corrupt data; 4 incompatible
format; 5 limit exceeded; 6 invariant violation; 7 exhausted sequence; 8 pruned
history. These fields contain no request values or source paths. The lane still
records its internal incident and stops. A site identifies a boundary, which can
contain several native calls; it neither authorizes a retry nor proves the cause.

The retention lane also owns source-receipt reclamation across observations.
It validates immutable history in pages of at most 256 rows, then yields if a
writer is queued, a checkpoint is in flight, or the journal is not drained.
It also yields until off-gate extent sealing finishes, before capturing a
validation pin. A changed publication discards the candidate. At a later independently durable
checkpoint it rechecks consumer and derived-reader holds and removes at most
256 receipts. Source holds retain their separate 4,096-registration bound.
Its own reclamation and prefix-refresh receipts cannot create an
idle reclamation loop. The separate `riffdb-retention-receipts-v1` shutdown line
records `removed` receipts and `gate_us`; that time participates in the lane's
existing writer-occupancy pacing. Receipt removal does not prove that an extent
was deleted or reused.

Eligibility planning and checkpoint licensing resolve receipt points on the
same immutable source view that passed native validation, including its
acknowledged journal suffix. A newer installed checkpoint does not extend an
older captured source's readable range. Missing coverage beyond that range
yields; a missing receipt inside claimed coverage still refuses the lane.

Follower acknowledgement preparation shares this source-proof owner and its
maintenance rest deadline. Initial validation runs in bounded pages outside the
writer; the closed acknowledgement enters the existing commit coordinator only
after preparation. A completed candidate retains custody until admission,
yield or cancellation. Ordinary queued writers keep their FIFO order. The
32-frame report cadence and existing request deadlines are unchanged.
Once a follower's proof is complete, its acknowledgement's preparation and
writer turn are neither delayed by nor charged to that rest; initial validation,
background validation and reclamation stay paced.

Held bootstrap manifest/page reads share that same source certificate through
a closed native read protocol. The first complete proof advances in bounded
pages outside the writer; subsequent checks use the qualified source pin or
checked native successors. Each release rechecks current exact custody after
bounded artifact I/O. Incomplete validation releases no bytes, and a reader
cannot displace a prepared follower acknowledgement. These remain foreground
reads under existing source-job capacity and deadlines; they create no control
write, reclamation license or extra maintenance budget. Receiver startup and
publication continue to use their complete validators.
The internal `riffdb-bootstrap-custody-work-v1` diagnostic reports numeric
`result` (0 ready, 1 yielded, 2 refused), `elapsed_us`, `initial_rows` and
`continued_rows` for actual native proof work: a release that the current
source pin proves ready without walking a native row writes no sample, so a
bootstrap reports its proof pages, yields and refusals, not one sample per
manifest or page it releases. It contains no hold identity,
payload or endpoint. Elapsed observations are not CPU measurements; the maximum
unsigned value means unknown.

The runtime binds the shared source scheduler even when retention is held.
Acknowledgement custody uses the same rest policy. Rebinding cannot reset
already charged rest or clock-overflow refusal.

After retention invalidates optional validated-prefix startup evidence, the
maintenance lane can rebuild it from a complete structural, catalog-semantic,
and retained-history scrub on one pinned snapshot. Each validation page contains
at most 64 rows and observes shutdown cancellation. Population validation and
checkpoint planning run outside the writer gate. Publication requires the exact
unchanged history binding and a drained, sealed checkpoint; otherwise the
candidate is discarded. The lane never reuses deleted evidence or forces a
journal drain to publish it. Pin capture and publication participate in the
existing maintenance pacing. Sustained-load recovery remains subject to the
milestone's first-successful-write rehearsal gate.

Pruned history stays auditable. A pruned command keeps its outcome and
provenance, so its idempotent retry answers the original result. Reads of its
events or commit, and commit scans that start at or below the watermark,
return the typed `HistoryPruned` error.

When `retained_sequences` is configured on a primary database without an
explicit `[maintenance.outbox]` (or `[databases.<alias>.outbox]`) section,
`riffdbd` automatically spools and acknowledges emitted outbox events in the
sibling `<database_path>.riffoutbox` archive (256 MiB quota) so undelivered
outbox events do not stall online pruning. Similarly, when a declared columnar
projection is still `Cold` at startup and holds
`online_retention_fence="projection_durable_frontier"`, the online retention
lane signals the columnar worker to advance the cold projection's durable
generation and control row on disk while keeping the slot `Cold` in process
memory (retaining zero snapshot heap until a query activates it). Operators can
still explicitly detach an unused projection with
`riffdb retention projection-detach`. Online logical pruning is
paced to roughly five percent of writer time in journaled steps of at most 256
sequences. Sealed journal extents (`<database>.riffjournal.sealed.<generation>`)
retain command and receipt history referenced by compact stubs in the database
file until logical pruning and source-history reclamation release every
reference, and must never be deleted by hand. The offline `riffdb retention`
operations remain available on a stopped database; see
[Backup and Restore](backup-restore.md).

A refused offline `riffdb retention status`, `hold add`, `hold remove`,
`projection-detach`, `projection-reattach` or `prune`, or
`riffdb storage compact`, keeps its command-specific `code` (for example
`retention_status_failed`) and names its typed cause: `storage_error` is the
closed storage failure kind (`unavailable`, `corrupt_data`,
`incompatible_format`, `limit_exceeded`, and so on), `reason` is its
public-safe text, `remedy` names a format refusal's remedy, and
`format_refusal` carries the retained and binary format identities and the
next command when the store's format markers decoded, exactly as
`riffdb storage preflight` reports them. A file at the database path that is
not a RiffDB store at all is `incompatible_format` with the remedy
`create_new_database`, a `reason` naming `reason=not_a_store`, and no
`format_refusal`, since no release's identity is guessed for it. The human line appends the same
reason. No refusal names the path it was given. A store whose offline status
replay would exceed its 1 GiB in-memory view is refused as `limit_exceeded`:
start the daemon once and stop it so it checkpoints the suffix, then run status
again.

`riffdb retention prune` reports `retention_prune_refused`, with the requested
target, the maximum permissible watermark and the fencing input that binds it,
only when the store shows the target is beyond that maximum. The fencing input
is the `fence_binding` field of `retention status`, of a successful `retention
prune` and of the `retention_prune_refused` refusal. It is one of these stable
codes: `DurableApplicationHead`, `ProjectionDurableFrontier`,
`ProjectionSourceClosure`, `OperatorHold`, `UndeliveredOutboxLowWater`,
`StagedMigrationFrozenFrontier`, `ConsumerLowWater`, `FollowerLowWater`,
`SourcePrefixClosure` or `Unbounded`.
Online retention telemetry names its fences separately, in snake_case.

History projections on catalog V3 publish authoritative replay sources in the
primary database under the shared maintenance pacing owner, bounded by the
database's fixed 256 MiB selected-source and 512 MiB total source-table charge
budgets (with no configuration knob to raise them). Retention cannot prune
past the minimum published source frontier across active history projections
(`ProjectionSourceClosure`), and a projection whose source would exceed a
charge budget reports a typed `projection_source_findings` entry in
authenticated health (`degraded` overall status, readiness retained) while
holding retention. Any
other prune failure is `retention_prune_failed` with the typed cause above and
`prune_progress`: `requested_target`, `watermark_before`, `watermark_after`
and `history_pruned`. Each sub-range commits atomically, so a prune that fails
partway leaves history pruned up to `watermark_after`; `history_pruned` is
null when either watermark could not be read.

The legacy `server.grpc_listen` form always means literal-loopback cleartext.
For an explicit closed listener profile, omit `grpc_listen` and select exactly
one tagged table:

```toml
[server.application_listener]
mode = "loopback_cleartext"
listen = "127.0.0.1:7443"
```

```toml
[server.application_listener]
mode = "direct_tls"
listen = "0.0.0.0:7443"
public_endpoint = "https://riffdb.internal.example:7443"
certificate_chain = "/etc/riffdb/tls/server-chain.pem"
private_key = "/etc/riffdb/tls/server-key.pem"

[server.application_listener.bounds]
max_connections = 1024
max_streams_per_connection = 128
handshake_timeout_seconds = 10
idle_timeout_seconds = 300
keepalive_interval_seconds = 30
drain_timeout_seconds = 30
```

```toml
[server.application_listener]
mode = "local_socket"
path = "/run/riffdb/application.sock"
access = "owner_only" # or "owner_and_group"
```

The explicit listener table cannot be mixed with `grpc_listen`, `--listen`, or
`RIFFDB_LISTEN`. TLS has no cleartext fallback, trust-all
mode, cipher-suite selector, or provider selector (optional mutual TLS is
enabled strictly by configuring `client_ca_certificate`). The
certificate must contain the DNS/IP identity in `public_endpoint`; validation
happens before bind. Certificate/key replacements are adopted atomically for
new handshakes only after the complete pair validates. Unauthenticated
connections on direct-TLS and cleartext gRPC, HTTP/JSON, and hosted MCP
listeners share a bounded pre-authentication slot pool (at most half of
`max_connections`, capped at 256 globally; remote non-loopback peers default to
at most one quarter of that pool, capped at 16 per peer IP, minimum 1, and can
be tuned per listener via `max_pre_auth_connections_per_peer`, while loopback
peers remain bounded by the global pool) and must complete cryptographic
authentication within 15 seconds (clamped to `idle_timeout_seconds`); transport
keepalive traffic does not extend that pre-authentication deadline.

The equivalent multi-database form is:

```toml
[server]
grpc_listen = "127.0.0.1:7443"
audience = "riffdb-grpc-loopback"
capability_keys = "/etc/riffdb/capability.keys"
idempotency_keys = "/etc/riffdb/idempotency.keys"

[databases.ea]
path = "/var/lib/riffdb/data/ea.redb"
backup_root = "/var/lib/riffdb/backups/ea"
environment = "local"

[databases.budget_demo]
path = "/var/lib/riffdb/data/budget-demo.redb"
backup_root = "/var/lib/riffdb/backups/budget-demo"
environment = "local"
```

Aliases match `[a-z][a-z0-9_-]{0,63}`, sort by canonical bytes, and are unique.
All database, backup, projection, source/receiver artifact, and key paths across
the process must be pairwise lexically disjoint. The process opens every database and builds every graph
before publishing readiness. One structural startup failure stops the process.

When `riffdbd` runs with `[databases.<alias>]` loaded from a configuration file
(`--config` or `RIFFDB_CONFIG`), updating that file on disk (including via
atomic Kubernetes `ConfigMap` `..data` symlink swaps) reconciles database
aliases and soft per-database limits online without interrupting peer
databases:

- Newly added `[databases.<alias>]` sections (standalone or Raft control-plane
  databases sharing the process cluster listener) are validated, opened, and
  published onto the gRPC, Hosted HTTP, and Hosted MCP routing tables only
  after startup and disjoint-path checks succeed.
- Removed `[databases.<alias>]` sections (when at least one database remains
  configured) are atomically unpublished from the routing tables, drained,
  closed with a clean-close checkpoint, and released from their `redb` file
  locks. Raft databases require clean control-store retirement
  (`<alias>.control.redb.retired`) before online removal.
- Soft per-database limits (`max_storage_bytes`, `max_write_rps`,
  `write_burst`, `max_read_rps`, `read_burst`) reload atomically in place on
  retained databases (including Raft primaries and followers) without a restart.
- `capability_keys` and `idempotency_keys` files are also watched online
  (`0600` fail-closed, rejecting malformed, world-readable, key-dropping, or
  cross-namespace-colliding updates) so HMAC signing key rotations apply across
  every hosted database without a restart (`ADR-0445`).
- Any reload that fails TOML validation, introduces overlapping paths, mutates
  process-global listener/audience/key settings, or changes a retained
  database's immutable storage paths, `extent_profile`, `cache_profile`,
  `idle_hibernate_seconds`, or environment fails closed, logs a
  `configuration reload rejected` diagnostic, and retains the active inventory
  unchanged.

Backup roots must be siblings. This is valid:

```toml
[databases.default]
path = "/var/lib/riffdb/data/riffdb.redb"
backup_root = "/var/lib/riffdb/backups/default"
environment = "local"

[databases.ea]
path = "/var/lib/riffdb/data/ea.redb"
backup_root = "/var/lib/riffdb/backups/ea"
environment = "local"
```

This is invalid because one configured root contains another:

```toml
[databases.default]
path = "/var/lib/riffdb/data/riffdb.redb"
backup_root = "/var/lib/riffdb/backups"
environment = "local"

[databases.ea]
path = "/var/lib/riffdb/data/ea.redb"
backup_root = "/var/lib/riffdb/backups/ea"
environment = "local"
```

Startup reports the two conflicting logical roles and aliases, but never
echoes configured path values.

The complete document is UTF-8 and at most 524,288 bytes. Unknown tables or
keys, duplicates, wrong types, duplicate scalar flags, missing flag values, and
empty selected values reject. Paths are nonempty, at most 4,096 platform bytes,
and lexically normalized. The database and key paths may be relative to the
server working directory; the backup root must be absolute.

The database path, backup root, projection root, source and receiver artifact
roots, capability key path, and idempotency key path must be lexically disjoint. A file
is not accepted when another configured path is equal to it, contains it, or is
contained by it.

Each database reserves a private replication artifact root by appending
`.riffreplication` to its path (for example, `data/main.redb.riffreplication`).
The derived path also has the 4,096-byte ceiling. This directory holds at most
four source bootstrap artifacts and an exclusion lock; it cannot overlap any
other configured database or root. Source composition creates it with private
permissions and refuses symlink or identity substitution.

Each database also reserves `.riffreceiver` beside its database path, with the
same path-length and disjointness checks. Its fixed receiver inventory is
separate from source artifacts so promotion cannot mix the two layouts. The
managed receiver holds an exclusive inventory lock and creates private transfer
and candidate directories. Initial creation uses temporary names until the first
durable progress checkpoint exists; crash recovery discards only those known
unpublished files and resumes published progress. After authenticated attachment
succeeds, the receiver removes candidate scratch links and then transfer evidence,
while retaining the live follower's engine lock. Interrupted cleanup resumes
against the validated live follower. See [follower mode](#follower-mode) for daemon
configuration and lifecycle behavior.

The packaged systemd unit fixes the authoritative state root at
`/var/lib/riffdb/data`, the backup root at `/var/lib/riffdb/backups`, and the
configuration root at `/etc/riffdb`. The latter contains the root-owned
`riffdbd.toml` path-only configuration and the two protected digest-key
documents. It contains no raw digest key in TOML.

### Per-database resource limits

An optional `[maintenance.limits]` table (or `[databases.<alias>.limits]` in the
multi-database form) bounds per-database storage, request rates, blocking pool
concurrency, commit coordinator capacity, journal extent sizing, and idle
hibernation:

```toml
[maintenance.limits]
max_storage_bytes = 536870912
max_write_rps = 50
write_burst = 100
max_read_rps = 250
read_burst = 500
max_blocking_operations = 4
blocking_worker_threads = 2
max_coordinator_capacity = 32
extent_profile = "compact"
cache_profile = "compact"
idle_hibernate_seconds = 300
```

- `max_storage_bytes` (`65_536..`, online-reloadable): refuses new state-growing
  commands, contract deployments, migrations, and capability creations with typed
  `Overloaded` when the database's total on-disk footprint across authoritative
  `redb`, journal, derived sidecar, projections, outbox, and backups reaches or
  exceeds the ceiling (`ADR-0445`). Reads, `ResolveCommandOutcome`,
  `RevokeCapability`, and application exports (`StartApplicationExport`,
  `GetApplicationExportPage`, `GetApplicationExport`, `CancelApplicationExport`)
  remain permitted at the storage ceiling so data and outcomes are never stranded.
- `max_write_rps` (`1..=1_000_000`, online-reloadable) and optional `write_burst`
  (`1..=1_000_000`, default `max_write_rps`): monotonic token-bucket governor
  for mutating commands and administration writes.
- `max_read_rps` (`1..=1_000_000`, online-reloadable) and optional `read_burst`
  (`1..=1_000_000`, default `max_read_rps`): monotonic token-bucket governor for
  reads, queries, and export scans (`GetHealth` and `GetStatistics` probes are
  exempt).
- `max_blocking_operations` (`1..=256`), `blocking_worker_threads` (`1..=8`), and
  `max_coordinator_capacity` (`1..=4_096`): override the per-database blocking
  concurrency permit bound and commit coordinator queue bounds over the shared
  process-wide worker pools (`ADR-0446`).
- `cache_profile` (`"standard"` or `"compact"`, default `"standard"`, requires
  restart): selects per-database `redb` and locator cache ceilings (`ADR-0446`).
  `"standard"` uses `12 MiB` primary `redb`, `4 MiB` derived sidecar, and up to
  `16 MiB` locator cache; `"compact"` bounds them to `2 MiB` primary `redb`,
  `512 KiB` derived sidecar, and `1 MiB` locator cache without weakening
  durability or recovery guarantees.
- `extent_profile` (`"standard"` or `"compact"`, default `"standard"`): selects
  the per-database journal extent profile. `"standard"` uses `128 MiB` extents;
  `"compact"` uses `8 MiB` extents. A follower keeps no journal; once promoted,
  live or at a restart, it journals in its own configured profile. Every
  checkpoint, scheduled or requested when a demoted or failed-over member
  re-attaches by delta to a primary with more than 256 transitions or 1 MiB
  unmaterialized, writes its frames
  into the database and then advances the active extent's anchor in place; the
  journal moves to a new extent only when the active one is full or must be
  re-anchored. Full means its capacity less one maximum frame and less the
  sealed index (192 bytes a frame) that the extent will carry once it rotates:
  about `290 MiB` to `304 MiB` standard and up to `4 MiB` compact, lower for
  many small frames. A write that would not fit waits for that rotation and
  lands whole in the new extent; a waiting write is counted as
  `checkpoint_rotation_waits` in the `riffdb-journal-spare-census-v1` shutdown
  line when it waited for an in-flight checkpoint first. Both profiles preallocate only the active extent at
  first. The next (spare) extent is zero-filled in the background only once the
  active extent is a quarter full (for `"compact"`, `1 MiB`), so opening,
  waking, bootstrapping, or deploying a contract on a lightly written database
  fills no spare. The fill is paced against the extent's fullness so it is ready
  by seven eighths and shares the disk with acknowledged writes. A rotation
  that still finds no spare completes one before it proceeds and counts it as a
  rotation wait in the `riffdb-journal-spare-census-v1` shutdown line, beside
  rotations by trigger and in-place checkpoints by trigger. If that fill fails,
  the one write that needed it is refused with a retryable `StorageUnavailable`
  (or `LimitExceeded` when the disk is full); the store is not fenced and later
  writes proceed. Switching profiles across restarts normalizes empty active
  extents in place and seals extents that contain materialized history stubs
  before opening the next generation at the newly configured capacity.
- `idle_hibernate_seconds` (`1..=86_400`, default absent): enables scale-to-zero
  idle hibernation for a database in multi-database hosting. When no gRPC,
  hosted HTTP, or hosted MCP request has touched the database for
  `idle_hibernate_seconds`, and the database has no active service jobs, no
  active commit notification subscribers, and zero pending outbox deliveries,
  the supervisor cleanly drains the database's runtime graph, commits a
  clean-close certificate, and releases its exclusive `redb` file lock and data
  caches while keeping the process and alias routes alive. On Raft-enabled
  databases, `idle_hibernate_seconds` performs **storage-only hibernation**
  (`ADR-0446`): once membership is settled with zero learners and all voters
  caught up, data `redb` closes while OpenRaft, `<alias>.control.redb`, vote
  fencing, and `AppendBatch` heartbeats remain resident so leases and failover
  are uninterrupted. The next client request, replication stream, or
  promotion/demotion event transparently wakes data storage via single-flight
  role-verified initialization before dispatching.

Optional hosted MCP settings:

| Option | Value | Restart | Impact |
|---|---|---|---|
| `--mcp-listen` | Literal loopback address with nonzero port | Yes | Enables loopback-cleartext Streamable HTTP MCP |
| `--mcp-origin` | Repeatable checked origin | Yes | Browser-origin authorization |

In TOML, `[server.mcp_listener]` may also select an explicit `loopback_cleartext`
or `direct_tls` profile (mutually exclusive with `mcp_listen` / `mcp_origins` /
`--mcp-listen` / `--mcp-origin`):

```toml
[server.mcp_listener]
mode = "direct_tls"
listen = "0.0.0.0:7444"
public_endpoint = "https://riffdb.internal.example:7444"
certificate_chain = "/etc/riffdb/tls/server-chain.pem"
private_key = "/etc/riffdb/tls/server-key.pem"
origins = ["https://app.internal.example:8443"]
```

`--mcp-origin` without `--mcp-listen` rejects. With no allowed origins, only
requests without an `Origin` header are accepted. The MCP protected-resource
audience is derived as `http://<listen-authority>/mcp` for `loopback_cleartext`
and `<public_endpoint>/mcp` for `direct_tls`; it cannot be configured and must
differ from the gRPC audience. Direct-TLS origins must use `https://`.

`RIFFDB_MCP_ORIGINS` is one nonempty comma-separated list with no trimming or
normalization. TOML uses a string array and CLI uses one flag per origin.
Whichever source wins supplies the whole list. At most 16 unique origins and
8,192 aggregate bytes are accepted; each origin is at most 512 visible ASCII
bytes and must pass the hosted transport's origin checks.

Other `RIFFDB_*` variables are not server settings. There is no
storage-engine selector, group-commit tuning, transaction callback,
or nondeterministic scheduler setting in the configuration surface.

## Digest-Key Documents

Capability keys:

```text
riffdb-capability-digest-keys-v1
1:<exactly 64 lowercase hexadecimal characters>
```

Idempotency keys:

```text
riffdb-idempotency-digest-keys-v1
1:<exactly 64 lowercase hexadecimal characters>
```

Documents are at most 1,024 bytes, end with LF, contain one through eight
entries, use unique nonzero canonical decimal IDs, and contain no duplicate
material. The first listed entry is the write key; later entries remain
readable for rotation. The two namespaces must never reuse material.

On Linux, each secret source must be a regular non-symlink final component
owned by the process effective user with no group or other mode bits. Metadata
is checked before and after a no-follow open.

## `riffdb` Client

Configuration is resolved independently for each field, highest precedence
first:

| Field | Flag | Environment | TOML | Default |
|---|---|---|---|---|
| Endpoint | `--endpoint` | `RIFFDB_ENDPOINT` | `client.endpoint` | `http://127.0.0.1:7443` |
| Database | `--database` | `RIFFDB_DATABASE` | `client.database` | `default` |
| Output | `--output` | `RIFFDB_OUTPUT` | `client.output` | `human` |
| Attempts | `--max-attempts` | `RIFFDB_MAX_ATTEMPTS` | `client.max_attempts` | `3` |
| Credential file | `--credential-file` | `RIFFDB_CREDENTIAL_FILE` | `client.credential_file` | absent |
| TLS trust root | `--tls-trust-root` | `RIFFDB_TLS_TRUST_ROOT` | `client.tls_trust_root` | system CA bundle on `https://` |
| TLS server name | `--tls-server-name` | `RIFFDB_TLS_SERVER_NAME` | `client.tls_server_name` | endpoint host on `https://` |
| TLS client certificate | `--tls-client-cert` | `RIFFDB_TLS_CLIENT_CERT` | `client.tls_client_cert` | absent (no client certificate) |
| TLS client key | `--tls-client-key` | `RIFFDB_TLS_CLIENT_KEY` | `client.tls_client_key` | absent (no client certificate) |

The TOML path is selected only by `--config`, then `RIFFDB_CONFIG`, then
absence. There is no directory discovery. A present invalid higher-precedence
value rejects instead of falling through.

The endpoint is either exact lowercase
`http://<literal-loopback-IP>:<port-1..65535>` or canonical
`https://<DNS-or-IP>:<port-1..65535>`. For HTTPS, omitting `tls_trust_root`
selects the platform system CA bundle, and omitting `tls_server_name` derives
the expected peer identity from the endpoint authority host; when supplied,
`tls_trust_root` must be an absolute, normalized path and `tls_server_name` must
match the endpoint authority. `tls_client_cert` and `tls_client_key` select a
PEM client certificate chain and its private key for servers that require
mutual TLS: both must be supplied together, each as an absolute path naming a
file distinct from the other and from `tls_trust_root`; supplying only one
rejects. Supplying any TLS field
for cleartext or requesting a trust-all/downgrade mode rejects.
Generated application client configuration retains any explicit non-secret TLS
selectors. Unknown, duplicate, or wrong-type input rejects. Output is `human`
or `json`. Attempts is canonical decimal `1..=10`.

Exactly one normal credential source may resolve:

- the protected credential file selected above; or
- `RIFFDB_CAPABILITY_TOKEN`, an exact 43-byte bearer presentation.

Supplying both rejects. Prefer the protected file. Machine output is one compact
JSON object plus LF and no other stdout bytes.

## `riffdb-mcp` Stdio Bridge

The bridge accepts only:

```text
--config PATH
--endpoint LOOPBACK_HTTP_ENDPOINT
--database DATABASE
doctor --config PATH
```

Configuration path precedence is `--config`, `RIFFDB_MCP_CONFIG`, then absent.
Endpoint precedence is `--endpoint`, `RIFFDB_MCP_ENDPOINT`, `[mcp].endpoint`,
then `http://127.0.0.1:7443`. Database precedence is `--database`,
`RIFFDB_MCP_DATABASE`, `[mcp].database`, then `default`.

Its TOML contains only:

```toml
[mcp]
endpoint = "http://127.0.0.1:7443"
database = "default"
credential_file = "/var/lib/riffdb-mcp/credential"
expected_audience = "riffdb-grpc-loopback"
```

Credential selection is exactly one of `RIFFDB_MCP_CAPABILITY_TOKEN`,
`RIFFDB_MCP_CREDENTIAL_FILE`, or `[mcp].credential_file`. The environment file
path takes precedence over the TOML path, while simultaneous raw token and file
selection rejects. The credential is loaded once and moved into the ordinary
public gRPC client. `expected_audience`, when present, is bounded target-identity
evidence written by application provisioning; it grants no authority and has
no flag or environment override.

The bridge accepts a database alias, not a path. It does not accept a storage
option, environment, audience authority override, policy, or server-side
authority.

## Follower mode

`--mode follower` (or `RIFFDB_MODE=follower`, or `[server] mode = "follower"`)
selects the separate follower startup path before primary initialization or
maintenance. The default remains `primary`. Each configured database must have
one complete `replication_source` block; primary mode rejects such blocks.
The exception is a database with `[server.replication.control_plane]`: it
follows the primary its control plane designates and must configure no
`replication_source` (see
[Control-Plane Configuration](operations/CONTROL-PLANE-CONFIGURATION.md)).
The mode follows the usual CLI, environment, then file precedence. Source
identity and trust settings are file-only and cannot be overridden individually.

For the legacy single-database form, use `[server.replication_source]`. For a
named database, use `[databases.<alias>.replication_source]`. Required fields are:

| Field | Meaning |
| --- | --- |
| `endpoint` | Canonical HTTPS primary endpoint |
| `trust_root` | Absolute path to the primary's CA certificate file |
| `server_name` | Exact verified server identity matching the endpoint |
| `credential_file` | Absolute path to a protected replication capability token file |
| `database` | Database alias at the source |
| `database_id` | Expected UUIDv7 database identity, with hyphens |
| `history_incarnation` | Expected nonzero history incarnation |
| `leadership_epoch` | Expected nonzero leadership epoch |
| `hold_id` | Stable nonzero 16-byte source hold ID, as 32 lowercase hex digits |

Credential files use the existing protected-file loader. TLS always verifies the
configured CA and server name. Trust and credential paths cannot overlap database,
backup, projection, replication scratch or digest-key paths. All source peers are
checked before local construction starts. Receiver scratch is the reserved
`<database-path>.riffreceiver` sibling directory.

Follower configuration selects no catalog version: a follower binds catalog V3
as a constant of the binary, no catalog version is negotiated, and a peer
offering any other catalog receives the typed `UNSUPPORTED_CATALOG` refusal.
Replicate only between servers of the same
durable format; before 1.0 a mixed-version cluster across a format change is
unsupported.

Startup bootstraps an absent follower or fully validates and reopens an existing
one. A retained complete transfer permits the existing candidate-publication
recovery path to check its exact fence and destination before replacement.
Tail reception uses the supervised worker's bounded retry and shutdown rules.
A committed promotion is reconciled from local authoritative control and external
audit before loading former-source credentials. Once completely validated, it
starts as a source even with its existing follower configuration. Unresolved
pre-cutover attempts enter restricted promotion-retry hosting after full local
validation, without connecting to the former source at boot. Ordinary readiness
stays fenced. A freshly authorized exact retry requires that source's
authenticated fence proof before cutover. See
[follower administration](operations/FOLLOWER-ADMINISTRATION.md).

After validation, the daemon activates a writer-free application service for each
configured alias, binds configured hosted MCP routes, and emits the ordinary
application-ready receipt. Standard input accepts `shutdown`; process signals
also stop the daemon. Shutdown closes transport admission, stops replication and
drains accepted service reads before releasing the remaining snapshot pins.

Authentication and current policy observe the latest completed follower prefix.
A capability or contract installed later on the source becomes visible through
replication; followers expose no local capability-bootstrap convenience path.
Commands, administration, migration, maintenance and export return the typed
follower-mode refusal. The experimental promotion operation has its own external
audit owner. Policy-required durable read audit still refuses.

The daemon process tests compare every authoritative namespace under the
app-baseline workload and resume across repeated source and follower crashes.
The follower replication and projection freshness checks pass their full CI
gates, including follower freshness, provider equality and sequence-lag reporting.

Follower named queries can use the existing exact-text, exact-predicate,
tokenized-text and long-pattern providers. Their local checkpoints live under
the configured `projections_root` and remain rebuildable. Background workers
read only completed follower snapshots; the applied application frontier is
their local head for minimum-commit and AdmissionHead checks. A provider that
has not caught up returns the existing typed freshness or availability refusal.
Configured scalar and vector columnar sources stay cold until demand. One owned
worker builds independently validated disposable V2 views under
`projections_root/follower-columnar`; no source artifact is required and no local
authoritative control is written. Cold or activating sources return the typed
Building outcome to projected queries; a RiffQL query that reads one returns
the freshness refusal `RDB-PROJECTION-0103` with `retry` / `retry_later`
guidance, which first-party clients retry within `maximum_attempts`. These
sources keep columnar health degraded until they publish. Failed
materialization remains closed until owned recovery or restart; a request cannot
clear failure. Restart rebuilds these disposable views from the completed prefix.

Projected reads retain [Causal, Bounded and Available](concepts/CONSISTENCY.md)
semantics using the applied local head. Replication source-head observations only
report lag. Foreign database/history tokens refuse before waiting, and opaque
cursors are local to one live process. See
[sequence-lag health and statistics](operations/REMOTE-INGRESS.md) for both-node reporting.

## Exact-provider checkpoint custody

On Linux, exact-text, predicate, nullable-predicate, tokenized-text and
long-pattern checkpoint directories are created privately (`0700`), with private
regular checkpoint files (`0600`) owned by the daemon user. Checkpoint access
rejects symlinked path components, foreign ownership, broadened permissions,
extra hard links and replaced directory or file identities. Paths are bounded
by 4096 encoded bytes and 32 components; relative configured paths remain
supported. Unsupported platforms refuse this checkpoint custody.

Publication synchronizes complete pending bytes, publishes without replacing
an occupied name, and synchronizes the pinned directory. Restart completes only
a verified two-name publication or rebuilds absent derived state. Partial work
cannot become authoritative state. Checkpoint envelope formats remain unchanged.
An installation with older permissive derived directories or files must stop the
daemon and make these owned directories and files private before restarting;
RiffDB refuses unsafe custody instead of changing permissions on existing objects.
Ownership records retain live directory and file descriptors through cleanup,
so a deleted object's inode cannot be reused while its ownership claim remains.
Retirement removes only the recorded selected and pending derived objects after
all captures release. A foreign replacement is preserved; the retiring registration
continues to consume capacity until its custody can be proved.

## Exact-provider retention clock

Primary and follower servers use the same process-local monotonic clock for
cursor expiry and exact-provider minimum retention. A failed clock sample,
backward time, or an unrepresentable retention deadline returns the existing
provider `Unavailable` error. There is no application or operator override.
Each exact-provider family retains its 256-registration limit. Under registration
or aggregate admission pressure, the server retires the least-recently-used eligible
owner, with canonical family/key tie breaking. Eligibility requires the existing
300-second minimum retention to expire and all query, cursor, worker and
publication pins to release. Successful access extends retention; failed capture
does not. When every owner is protected, new demand returns typed unavailable.
Later access to an evicted registration starts ordinary Building/rebuild admission
with a fresh generation. It cannot resume a cursor using a substitute epoch.

One pre-admitted 512-KiB cleanup lane remains reserved for the runtime's lifetime,
allowing cleanup at budget saturation. Cleanup runs outside the discovery lock;
contention refuses new admission without changing an owner's phase. Bounded,
admitted worker inventories hold keys only and capture one live owner at a time.

A freshly authorized higher revision of the same capability retires its older
registrations across all five families. Existing captures remain charged until
released; retirement cannot shorten the 300-second retention obligation.
Obsolete workers stop before source observation and at bounded replay, scan,
materialization and publication points. Each worker pass attempts at most four
eligible retired-owner cleanups, including when no capacity pressure exists;
this cleanup does not evict idle active registrations.


New exact-provider registrations reserve owned registration data and shared
compiled metadata against one compiled 1-GiB process budget. Shared metadata is
charged once and retains its charge through its final data reference, including
catalog references. Budget pressure or incomplete ownership evidence returns the
existing typed `Unavailable` result. Servers sharing a process share this pool;
there is no budget configuration or application cache control. Queries and
workers also reserve their explicit capture pins against this pool; capture
pressure returns the same typed unavailable result. Encoded checkpoint read
buffers reserve capacity before reading and retain their charge through the last
buffer reference. Budget pressure leaves rebuild work eligible for a later retry.
Provider source decoding and derived-row normalization reserve construction
capacity before allocation. Unchanged rows share their admitted original;
materialized fields retain their charge through the final semantic row clone.
Private provider row and delta conversion buffers also reserve native capacities
before copying, and retain their reservations through destruction.
One process-owned sampler emits bounded provider diagnostics at startup, at most
once per 60 seconds, and once at final process drain, including when databases
hibernate. Enable `projection=debug` to collect regular samples. Text evidence
uses `trigger=exact_provider_lifecycle`; JSON uses `RDB-LOG-0200`. Both retain the
fixed numeric fields: the process
limit, fixed owner bytes, owned/reserved bytes, outstanding reservations
(`reserved_work`), live/released accounting allocations, active/retiring owners,
unique pinned owners, distinct pin guards, and finally released owners.
Cloned references to one pin guard count once. Retiring or pinned state retains
its bytes; removing discovery entries cannot report an owner as released.
Clock or accounting failure emits `available=false` without fabricated counters
and remains a warning. These records contain no keys, tenants, capabilities,
paths or payloads. Multiple database runtimes share the same aggregate pool and
do not duplicate its samples.

Provider catalog capture borrows an exactly matching catalog already published
by the ordinary catalog adapter or completed follower prefix. It reserves shared
ownership before capture and refuses when that publication is absent, stale or
contended; providers cannot cold-decode a private catalog. Retained physical
source descriptors retain their metadata charge through their final capture.

Provider receipt replay and source-pin validation reserve native construction
work before decoding, including archived history stubs. Retained cursors and
receipts carry their charges through destruction; pressure refuses without
advancing a receipt cursor. Provider head checks read the immutable snapshot
frontier without decoding a command record.

Provider policy reads, observation copies and evaluation work now reserve
capacity on the same captured source; resulting proofs retain their charge
through final destruction.

A strictly newer contract can retire eligible provider state for the same named
operation and exact partition/authority identity after pins and minimum retention
clear. Historical explicit queries can rebuild with a fresh owner.

For bounded local files, set `server.logging.directory` (or
`--log-directory` / `RIFFDB_LOG_DIRECTORY`). RiffDB creates an owned `0700`
directory and `0600` single-link files named `riffdb.log`, `riffdb.log.1`, etc.
Symlinks, permissive custody, and overlap with data, projections, credentials,
backups, or flight-recorder paths fail closed. The directory must remain owned
by the daemon account. Each process holds an exclusive directory lock across
rotation; use a dedicated log directory per daemon. Another owner fails early
with `log_directory_in_use`, and normal exit or process death releases the lock. Files are best-effort operational evidence, not a durable
audit log. Use the journal/export interfaces for authoritative records.

`server.logging.max_file_bytes` defaults to 33554432 (32 MiB), range
1048576–268435456 (1–256 MiB). `server.logging.max_files` defaults to 8, range
2–32, including the current file. CLI flags `--log-max-file-bytes` and
`--log-max-files`, or corresponding `RIFFDB_LOG_MAX_FILE_BYTES` and
`RIFFDB_LOG_MAX_FILES`, override TOML. Retention settings require a directory.
Restart enforces the selected retention bound and discards an incomplete final
record. Disabling `stderr` requires a configured alternate log sink.

Each sink has its own bounded 4096-record queue; 64 slots are reserved for
warnings and errors. Producers never wait for output I/O. Full queues drop
records. `riffdb_logging_records_total` distinguishes enqueue, completed write,
drop, I/O failure, and records still pending at the final deadline; queue depth
and sink-enabled gauges use only closed destination labels. A completed write
does not promise fsync or downstream ingestion. Sink failure/recovery events
`RDB-LOG-0600` / `RDB-LOG-0601` are limited to one per minute per sink and reach
healthy configured outputs. Diagnostic draining shares the existing final
process deadline, so a blocked collector cannot extend shutdown indefinitely.

For a systemd service, keep `StandardOutput` for the daemon's evidence protocol,
set `StandardError=journal`, and set `Environment=RIFFDB_LOG_FORMAT=json`.
Use `journalctl -u riffdbd -o cat` to inspect the original JSON lines, or a
journal collector to forward them. Configure journald's own retention limit.


## Actionable client diagnostics

`riffdb --output json-v2` selects `riffdb.cli.output/v2`; the same selection is
available through `RIFFDB_OUTPUT=json-v2` or `client.output = "json-v2"`.
The terminal retains the existing result/error value and adds a `diagnostics`
array, limited to 32 entries and 65536 bytes. `--output json` keeps the v1
wire output. Human errors include the additional facts on stderr; JSON uses
stdout and preserves existing exit codes (configuration refusal 2, TLS failure 1).

For example, `riffdb --output json-v2 --max-attempts 11 server health` returns
`configuration_invalid` with setting `client.max_attempts`, source `flag`,
cause `retry_bounds`, expected `integer in 1..=10`, and a repair. Setting source
is the winning flag, environment, file, or default; an invalid higher-precedence
value never falls through. For a malformed or unreadable selected configuration,
setting `config` identifies the file selection source. Wrong typed client entries
identify the known setting and source `file`. Unknown key names and supplied
values are omitted.

TLS diagnostics distinguish relative protected paths, unmatched endpoint identity,
incomplete client certificate/key pairs, unavailable trust-root files, unsafe
trust-root permissions, and a peer that could not be reached or verified.
The last class does not claim which network or certificate check failed.
When the SDK cannot identify one material setting, the diagnostic names the
`tls` component without inventing a setting/source. Diagnostics contain no paths,
submitted values, PEM, credentials, or raw parser/transport error excerpts.


Credential-file failures carry the SDK's original protected-open cause into
human/v2 diagnostics: `not_found`, `read_denied`, `not_regular`, `wrong_owner`,
`permissions`, `file_changed`, `invalid_length`, `invalid_presentation`,
`effective_user_unavailable`, `unavailable`, or `unsupported_platform`.
The CLI does not re-stat the file to guess why it was rejected. Legacy JSON
keeps the existing `credential_invalid` response.
