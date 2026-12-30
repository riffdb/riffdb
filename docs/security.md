# Security Posture and Threat Model

RiffDB targets a controlled Linux deployment. Application gRPC can
use verified direct TLS (with optional mutual TLS and automatic X.509 v3
certificate provisioning) or a protected Unix socket; hosted MCP and direct
HTTP/JSON application ingress support literal-loopback cleartext or verified
direct TLS (and mTLS).
For shared multi-database hosting, `riffdbd` and `riffdb-operator` enforce
per-database storage/rate quotas, capability and database-alias isolation,
disjoint application/member CAs, optional client mTLS, and strict
Ingress+Egress `NetworkPolicy` (blocking cloud link-local metadata
`169.254.0.0/16`); internet-facing perimeter hardening (DDoS protection, edge
rate limiting, external identity/control-plane isolation) remains the
operator's responsibility outside `riffdbd`.

The source-build TLS dependency baseline is pinned to rustls 0.23.46 and
rustls-webpki 0.103.16 with the existing ring provider. This addresses
[RUSTSEC-2026-0285](https://github.com/rustls/rustls/security/advisories/GHSA-2mjx-qc3c-rqvc),
which concerns handshake messages crossing encryption-key boundaries. Peer
verification, transport limits and capability authentication remain required;
there is no insecure fallback or application-selectable provider.

The 0.23.46 rustls patch and 0.103.16 rustls-webpki patch also address
RUSTSEC-2026-0346 through RUSTSEC-2026-0349 and RUSTSEC-2026-0382, with no TLS
provider or feature-set change. See the
[upstream release](https://github.com/rustls/rustls/releases/tag/v%2F0.23.46).

## Trust Boundaries

- `riffdbd` owns authoritative storage, key providers, authentication,
  authorization, command execution, sequencing, and atomic persistence.
- `riffdb`, the Rust SDK, hosted MCP, and `riffdb-mcp` are public clients. None
  may open redb or construct a privileged service.
- MCP tool discovery and invocation are policy filtered. Maintenance is not an
  MCP operation.
- Authentication precedes readiness admission (`ADR-0391` Amendment 1). On a
  database that can authenticate (`DeploymentRequired`, `Ready` or
  `Exhausted`), gRPC, REST and hosted MCP refuse a caller with no credential, or
  one the database cannot authenticate, with the same answer in each stage,
  before any readiness answer: `UNAUTHENTICATED` on `riffdb.v1`,
  `PERMISSION_DENIED` "application operation is not authorized"
  (`AuthorizationDenied`) on `riffdb.app.v1`, and `401` on REST and hosted
  MCP. A `riffdb-database`
  selector that selects no database (unknown, malformed, duplicated, or absent
  among several databases) gets that same answer, so an anonymous caller can
  neither tell those stages apart nor list a process's aliases. What it can
  still tell, on gRPC, is one bit per known alias: whether that database can
  authenticate yet. Before bootstrap, while starting or stopping, during
  offline maintenance and in recovery it answers `StorageUnavailable`.
  Database aliases are not secret: a caller may infer from timing that an
  alias exists, the same way it can infer a hostname. The answers themselves
  stay identical, and no dummy lookup is performed to hide the difference.
  Unauthenticated health stays constant: gRPC `Health` with no request id,
  credential or database metadata, and `GET /v1/health` without
  `Authorization`, report only that the process is alive.
- Only an authenticated request parks behind a contract cutover or holds an
  inbound request permit (`ADR-0380` Amendment 4). A caller that fails
  authentication gets the answer above at once, during a cutover as at any
  other time, and holds no waiter slot and no permit, so anonymous requests can
  fill neither the gate's 4,096 waiter slots nor gRPC's 256 inbound permits,
  and cannot fail an authenticated write. While a committed swap has no routes
  to authenticate against, a request waits for the successor's routes holding
  neither, then authenticates. That wait shows by timing that a swap is in
  progress, and nothing else; see
  [contract migrations](contracts/MIGRATIONS.md#cutover-holds-deadlines-and-retries).
- Administrative V3 replication requires the explicit `ReplicateChangelog`
  permission, global tenant scope and all partitions. Application-role grants
  and bootstrap convenience capabilities cannot carry it. Each release uses
  current policy, and the RPC requires direct TLS or a protected local socket.
  The outbound replication peer requires an explicit protected CA file and
  exact server-name TLS verification before any credential is sent. It exposes
  no arbitrary-channel or cleartext constructor. Receiver connections verify
  the configured source lineage and complete durable transfer before allowing
  offline materialization; receiving bytes alone never grants readiness.
  Create the follower's credential as a dedicated capability whose only
  permission is `{ "type": "replicate_changelog" }` under
  `{ "type": "global" }` tenant scope and `{ "type": "all" }` partition scope,
  with `riffdb capability create --request <file> --credential-output <path>`;
  [follower administration](operations/FOLLOWER-ADMINISTRATION.md#create-the-replication-capability)
  gives the complete request. A primary serves the replication stream only once
  it is ready, so in this release a follower bootstraps only after the
  primary's first contract deployment. Storage scrub is primary-only: a
  follower runs no background scrub and refuses `riffdb storage scrub` with
  the follower-mode error.
- Under a Raft control plane, the control RPCs between members (append, vote,
  pre-vote, snapshot install, frontier report and leadership transfer) run
  only on the dedicated cluster listener and are authorised by the caller's
  member certificate and the membership alone: chained to the member CA,
  within its validity period and valid for the recorded identity of exactly
  the member the request names. They read no bearer credential and no
  capability, a presented credential changes nothing, and the certificate
  grants no principal, role or permission. This is the only exception to the
  credential rule above; member replication streams, bootstraps,
  registrations, joins and every administrative command keep it. See
  [control-plane configuration](operations/CONTROL-PLANE-CONFIGURATION.md#control-rpcs-between-members).
- Projection and outbox workers consume committed authoritative state. Their
  failure may degrade service but cannot roll back a commit.
- The deterministic runtime receives checked inputs and reserved logical time;
  it has no ambient I/O, clock, or randomness.
- Row-policy source, principal-fact schemas, and role selection are compiler
  inputs. Application requests cannot submit a predicate, fact, evaluator, or
  bypass. The [row-policy reference](security/ROW-POLICIES.md) records the
  current compiler/runtime boundary.
- Symbolic application export has distinct Capability V5 authority. Entity,
  event, provenance, public-audit, capability-administration, and backup rights
  do not imply export. Principal-filtered scope requires the exact current V4
  role/policy extension, and a page is refused with `AuthorizationDenied` when
  that extension has no read binding for a protected entity the export would
  release; whole-application scope requires an explicit named lineage under
  global tenant and all-partition scope.
- Compiler-owned application reimport has distinct Capability V7 authority.
  It binds one exact destination installation campaign, contract lineage,
  portability-manifest hash, and principal-filtered or whole-application
  scope. Every reimport grant also carries an exact compiled application-role
  identity and row-policy grant; whole-application scope does not disable that
  policy.

Operational logging uses typed, closed events before subscribers. Server
severity/component configuration cannot enable arbitrary dependency targets or
`RUST_LOG` directives. JSON collection preserves the same redaction boundary as
text output; diagnostic log delivery is best effort and does not replace the
durable audit/provenance record. See [server operational
logging](configuration.md#server-operational-logging).

## Primary Threats

| Threat | Control | Residual limit |
|---|---|---|
| Unauthorized mutation | Opaque capabilities, current-state policy, shared service path | No production identity provider |
| MCP tool overexposure | Authorization-filtered catalogs and stale-name denial | Hosted transport requires loopback or verified direct TLS |
| Credential disclosure | Exact protected-file rules, zeroizing custody, redacted errors | Local root can read process/state |
| Retry duplication | Canonical input hash and principal/command/key identity | Restore can erase the suffix containing an idempotency record |
| Torn authoritative state | One commit coordinator and atomic storage transaction | Process/storage defects remain possible |
| Malformed input exhaustion | Bounded parsing, scans, waits, schemas, and diagnostics | Configured limits are not availability SLOs |
| Logging leakage | Closed telemetry vocabularies before subscriber layers | Operator-added subscribers require review |
| Corrupt storage | Complete startup structural/catalog validation, fail closed | No privileged repair tool |
| Backup path traversal | Checked name joined only beneath server-owned root | Backups are not encrypted |
| Destructive restore abuse | Exact confirmation plus current and staged authorization | History-incarnation fence; residual risk is non-participating clients |

## Deployment Rules

- Keep cleartext application gRPC, hosted MCP, and direct HTTP/JSON ingress on
  literal loopback. Remote application gRPC, hosted MCP, and HTTP/JSON ingress
  must use the `direct_tls` profile (optionally with `client_ca_certificate` for
  mutual TLS and `auto_issue = true` for automatic X.509 v3 certificate
  provisioning); same-host/sidecar clients may use a protected `local_socket`
  profile for application gRPC.
- Client TLS certificates in mTLS authenticate the transport peer only and never
  assert a RiffDB principal, role, database, or permission (`NET-004`); every
  protected operation still requires a valid opaque RiffDB bearer capability.
- External OTLP metrics push (`telemetry_otlp_endpoint`) and outbox webhook
  delivery (`kind = "http_webhook"`) require verified `https://` or literal
  loopback `http://` endpoints; remote cleartext HTTP is rejected at
  configuration parse time (`NET-002`).
- Principal identifiers that begin with `saga:` are reserved. RiffDB derives
  the identity each saga executes its steps under as
  `saga:<lineage>:<saga>:<role>`, so `riffdb capability bootstrap` and
  `riffdb capability create` refuse a `principal_id` with that prefix as a
  validation error. A bootstrap attempt that fails, for this or any other
  reason, stops the daemon accepting requests until it is restarted. A
  capability stored under such a name before the reservation no longer
  authenticates on any transport: the credential is rejected as
  unauthenticated, the daemon starts normally, and the
  `reserved_principal_namespace` authentication rejection is counted once for
  each such capability in a process. `riffdb capability list` shows each
  capability's principal; revoke the affected one and issue a replacement
  under another name. If every capability able to administer capabilities is
  named in the reserved namespace, none of them authenticates and no
  replacement can be issued through the service: before upgrading, issue an
  administrator capability under another name. After upgrading there is no
  in-service recovery, because bootstrap runs once per database; the
  reservation itself changes no stored format, so the release that issued the
  capability still authenticates it and can issue the replacement.
- A TCP or HTTP/2 proxy may forward verified TLS, but forwarded identity,
  tenant, database, principal, and authorization assertions are ignored. The
  normal RiffDB bearer credential and database selector remain mandatory.
- Keep the database file, backup root, capability digest-key file, and
  idempotency digest-key file lexically disjoint. The packaged layout does so.
- Make the `riffdb` service account the only writer to the database directory.
  Never run two `riffdbd` processes against one database, and never grant the
  CLI, MCP bridge, backup utilities, or another service direct write access.
- Own secret files by the exact service effective user at mode `0600`.
- Protect TLS private keys with no group or other permission bits. Replace the
  certificate and key atomically; an invalid replacement retains the last
  valid identity for new handshakes.
- Give the optional MCP bridge a narrowly scoped normal capability. Never use
  the bootstrap document as its long-lived credential.
- Treat membership in the `riffdb-mcp` socket group as access to the bridge
  capability.
- Protect backup artifacts and receipts even though they contain no digest-key
  documents.
- Inspect only structured, redaction-safe output. Do not add raw business
  values, tokens, filesystem paths, or arbitrary error strings to telemetry.

The systemd units remove ambient capabilities, deny privilege escalation,
restrict writable paths, devices, namespaces, kernel interfaces, address
families, and non-loopback IP traffic. The bridge units have no access to the
RiffDB state directory. Hardening is defense in depth; application-enforced
loopback and authorization rules remain authoritative.

## Incident Handling

For suspected bearer compromise, revoke the capability through the public
service and replace the credential file. Replacing a file alone does not revoke
the durable capability. Operators can list and inspect issued or revoked
capabilities without exposing bearer tokens or secret verifiers using
`riffdb capability list` and `riffdb capability show`, either against a closed
database file (`--database-path <PATH>`) or against the local non-secret
operator inventory ledger (`--inventory-file <PATH>`).

For database-path inventory, `--limit` bounds examined capability records before
status or principal filtering. A page can contain no matches and still return a
`next_after` cursor. Pass that cursor to `--after` with the same filters until
`next_after` is null; an empty filtered page alone does not mean the scan is done.

For digest-key compromise, stop admission and obtain architecture review before
rotation. Capability and idempotency keys are distinct typed namespaces and
must not reuse material. Preserve required readable keys during rotation.

For storage or receipt corruption, stop. RiffDB intentionally fails readiness
closed and has no online repair path. Restore only from a fully validated
offline backup and account for the destructive rewind limitations.

Capability-create JSON may include a bounded `grant.export.applications`
array. Each entry names one contract lineage, selects `principal_filtered` or
`whole_application`, and explicitly selects entities, events, provenance, and
public audit. At least one of entities or events is required. This authority
surface is separate from ordinary read or administrator credentials.

An operator capability for reimport adds `grant.reimport` alongside its
compiler-derived `grant.row_policy` and matching
`application_role_identity` permission. The reimport object accepts only:

```json
{
  "contract_lineage": "TicketDesk",
  "campaign_id": "01900000-0000-7000-8000-000000000043",
  "portability_manifest_hash": "4343434343434343434343434343434343434343434343434343434343434343",
  "scope": "whole_application"
}
```

The campaign ID must be the exact destination installation UUIDv7 and the
hash must identify the canonical adapter-owned portability manifest. Changing
either identity, using the capability against another database, dropping the
row-policy grant, or widening a principal-filtered grant fails closed. This
authority is not advertised through application command discovery or MCP.

## Follower read audit boundary

The accepted follower service audit boundary
keeps the follower applier as the sole writer. The follower service component
retains current authorization and redaction for reads. Authorized Health/Statistics
and authenticated read denials produce bounded redacted operational telemetry,
with no durable local service audit guarantee. Denials release no protected data.
Telemetry cannot satisfy a policy-required durable audit obligation; standard reads
with that obligation return the typed follower-mode refusal before releasing data.
Applications requiring durable audit of reads or denials must use the primary.
Primary audit behavior and replicated audit records are unchanged.

The daemon and process crash tests exercise this boundary across restarts. See
[follower administration](operations/FOLLOWER-ADMINISTRATION.md)
before planning deployment.
