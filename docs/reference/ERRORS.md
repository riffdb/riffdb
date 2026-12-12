# Errors and Outcomes

RiffDB separates declared business outcomes from public operational errors and
internal defect details.

## Declared outcomes

A command contract lists a closed set of outcomes. Both success and expected
business rejection are ordinary typed command results. Callers branch on the
generated outcome variant; they do not parse an error string.

The terminal outcome is persisted atomically with the command and returned on
an exact idempotent replay.

A cluster administration command (`riffdb cluster ...`) that changes nothing
answers a typed refusal, such as `cluster_not_leader` or
`cluster_target_behind`, rather than a public error. [Cluster
administration](../operations/CLUSTER-ADMINISTRATION.md#refusals) lists
every refusal.

## Public errors

Public errors use a bounded typed taxonomy for conditions such as invalid
input, unauthenticated or unauthorized access, conflict, incompatible contract,
resource limit, unavailable service, deadline, and unresolved outcome. Details
contain only schema-safe, redacted fields. Reusing an already-committed audit
`request_id` for a distinct request fails only that offending command as a
non-retryable `InvalidValue` validation error (`RequestConflict` internally)
without failing innocent peers batched in the same commit group or stopping the
commit coordinator. The same refusal applies to every audited operation, such
as a contract deploy, a capability change, or a replication administration
call, whose `request_id` another request already recorded, and to an exact
repeat of such a request: nothing is written, and the call succeeds only under
a fresh `request_id`. An operation that replays an exact repeat answers it from
its recorded outcome instead.

A command whose own write set exceeds the 4 MiB per-command write cap, or
whose write set cannot fit an empty journal frame, fails with the
non-retryable `ResourceLimit` execution failure. Nothing is written, the
coordinator keeps serving, and a retry under the same idempotency key gets the
same answer. A command that only meets a full durability epoch is moved to the
next one by the server and never sees an error for it
([Bounded commands](../contracts/BOUNDED-COMMANDS.md)).

A structurally invalid `riffdb.v1` request returns one fixed validation error.
This covers a body that fails the server's strict wire decoding and a request
that decodes but cannot be converted, such as undecodable migration bundles,
an unspecified capability create mode, or a malformed `grpc-timeout` header.
The response is `INVALID_ARGUMENT` with `grpc-message` "request validation
failed" and checked `riffdb.v1.PublicError` details of kind `Validation`
(`validation_failed`, `correct_request` recovery), carrying exactly one
`InvalidValue` issue with an empty path. The content is fixed: the details are
the same bytes for every such rejection on every RPC, and never name the field,
field number, offset, length, count, or reason, or echo any request byte. The
Rust client reports it as `ClientError::Public` with kind `Validation`, and no
retry helper retries it. Symbolic `riffdb.app.v1` RPCs keep their
`InvalidRequest` (`RDB-APP-0001`) application error envelope instead.

Database selection, authentication, and readiness admission run, in that
order, before this check. On an authenticated RPC, an unauthenticated caller
receives `UNAUTHENTICATED`: the server verifies the bearer credential before it
reads the `grpc-timeout` header or decodes the body, so a caller without a valid
credential cannot use this error to test whether a body or header is valid.
This covers the application session, replication, and `CreateCapability`.

A database that can authenticate is one in `DeploymentRequired`, `Ready` or
`Exhausted`, including a `Ready` database whose runtime is not routing yet. On
it, every `riffdb.v1`, `riffdb.app.v1`, offline-maintenance and
contract-migration RPC authenticates the caller before readiness admission
(`ADR-0391` Amendment 1). A caller with no credential, or with one the database
cannot authenticate, receives `UNAUTHENTICATED` with the fixed message
`authentication failed` and no details. On `riffdb.app.v1` RPCs it receives the
existing application envelope for that case instead: `PERMISSION_DENIED` with
the message `application operation is not authorized` and the
`AuthorizationDenied` application error. The answer is the same in all three
stages, so an anonymous caller cannot tell a `Ready` database from one still
awaiting its first contract. Authentication writes nothing: no receipt, audit
record or idempotency record.

A `riffdb-database` selector that selects no database is answered as a failed
authentication: an unknown alias, a malformed one, a duplicated selector, or no
selector while the process hosts several databases. gRPC answers
`UNAUTHENTICATED` with the fixed message and no details (`riffdb.app.v1`, the
`AuthorizationDenied` envelope above), and REST and hosted MCP answer `401` with
the same body a known alias without a credential gets, so an anonymous caller
cannot list a process's aliases. A malformed alias is not a validation error.
The Rust and Python SDKs, the CLI and stdio MCP refuse a malformed alias locally
before sending.
Bootstrap `CreateCapability` authenticates by checking the loopback peer and
the canonical form of the bootstrap token, and both checks run before the body
is decoded. While bootstrap is still open, a bootstrap whose token does not
match the completed bootstrap receives the typed bootstrap-conflict result;
once a contract is active, any bootstrap request receives `StorageUnavailable`
before its body is decoded.

A database that cannot authenticate yet answers `StorageUnavailable` before
authenticating or reading the body: before bootstrap, while starting or
stopping, with its store offline for maintenance, and in recovery mode. A known
alias whose database is in one of those states therefore still answers
`StorageUnavailable` (on `riffdb.app.v1`, the `StorageUnavailable` application
envelope), whether or not the body would decode. On a database that can
authenticate, an authenticated caller whose operation the route has not admitted
receives `StorageUnavailable` without the body being read, so it learns nothing
about a body the route would not accept. A revoked credential is likewise
refused before the body is read: `PERMISSION_DENIED`, and on `riffdb.app.v1` the
`CapabilityRevoked` envelope, whether or not the body would decode.
One cause has its own answer: a bootstrapped database with no active contract
refuses every offline-maintenance RPC (create, restore, archive restore,
retire, scrub and operation status) with the non-retryable `ContractMismatch`
(`FAILED_PRECONDITION`) whose `ContractMismatchDetails` carries no
`active_contract_version` (`ADR-0062` Amendments 1 and 2). This answer
follows authentication (Amendment 3): a request with an unknown credential, or
with no credential, receives `UNAUTHENTICATED` and learns nothing about the
contract. A present version is
always nonzero and names the contract the caller must refresh to; an absent
one means there is none, and the caller deploys one. The gRPC status message
stays the kind's fixed text; every client renders the absent version as
`no active contract; deploy one`: the CLI, MCP's `detail`, the Rust SDK's
`PublicError` display, and the `RDB-CONTRACT-0101` message the driver host
gives the TypeScript, Python and Go SDKs.

Validation issues carry a closed `ValidationCode`. Besides the field-shape
codes (`missing_required_value` through `duplicate_field`), three name the
cause of a refused backup name at the request's `backup_name`:
`already_exists`, `not_found` and `retired`. `not_found` also names an
archive restore on a ready database whose `archive_name`
(`RestoreArchivedBackupRequest` field 5) matches no archive the database
configures; in recovery mode that request instead receives the uniform
staged-authorization denial. An issue never carries the name or any other
value.

There are two named exceptions. `Health` without a `request_id` is the
unauthenticated liveness probe. It decodes its body without a credential, so a
corrupt `Health` body gets this error whether or not the caller is
authenticated, and the probe ignores `grpc-timeout`.

`RestoreOfflineBackup` and `RestoreArchivedBackup` are the other permanent
exception. These operator-only maintenance RPCs refuse a request
with no credential with `UNAUTHENTICATED` before decoding. The body then
selects how a presented credential is verified: a ready database, a restore
retry admitted only for its exact interrupted input, or recovery mode, which
never authenticates against current state. A restore request that presents a
wrong credential with a malformed body can therefore receive this validation
error instead of `UNAUTHENTICATED`.

`RDB-REP-0101` is the registered follower-mode refusal (`follower_mode` on the
legacy envelope), with `FAILED_PRECONDITION` transport status and
`correct_request` recovery. Follower commands and operations requiring local
authority return this outcome; policy-required durable read audit also refuses.
`RDB-REP-0102` (`primary_fenced` in the legacy envelope) refuses commands
after a durable primary fence, including after restart. It uses
`FAILED_PRECONDITION` and `contact_operator` recovery. It carries no receipt,
registration, sequence or credential. Fencing cannot be undone; retrying a
command does not reopen admission. See [follower administration](../operations/FOLLOWER-ADMINISTRATION.md).

Storage refuses a write for capacity before it is durable, with one of two
typed codes, never `StorageUnavailable` (`ADR-0420` decision 8).
`RDB-CAPACITY-0101` (`overloaded`, `RESOURCE_EXHAUSTED`, `retry` recovery,
`retry_later` fix) means the write waited for a checkpoint to drain the
journal overlay until just before its own request deadline, and the overlay
stayed above its bound; the refusal arrives within that deadline and a later
attempt can succeed. Each member of a write group waits to its own deadline;
a peer's deadline or cancellation never refuses another member. Work queued
behind a write that waits for a checkpoint keeps its order, and nothing
overtakes the waiting write. That holds as well while a direct write waits
for a checkpoint to install: an administration audit, or a control-plane
write (a catalog, module or capability change), which itself waits until
the checkpoint completes. Meanwhile each queued command, read-only command
or audit that a request deadline bounds is refused with
`RDB-CAPACITY-0101` at that deadline, before it runs, or as cancelled when
its request is cancelled; queued work with no request deadline stays queued
and runs in order. A fence or stop during the wait answers every queued unit
at once, as fenced or stopped. A graceful shutdown does not: it keeps
waiting, each waiting command or audit bounded by its own deadline (an audit
with no request deadline by ten seconds), and drains in order. `RDB-CAPACITY-0102` (`storage_capacity_exhausted`,
`RESOURCE_EXHAUSTED`, HTTP 507, `contact_operator` recovery,
`free_storage_or_retain_less` fix, message "database storage capacity is
exhausted") means storage has no room left: the device was full, or a disk
quota was used up, when a checkpoint, a commit or a journal write was made.
Retrying does not help: a write
that failed for space fences the store, so after an operator frees storage or
retains less history, `riffdbd` must be restarted before writes are admitted
again. Neither refusal fails readiness, and every write acknowledged before it
is kept. Each also logs `RDB-LOG-0311`; see
[Troubleshooting](../operations/TROUBLESHOOTING.md#writes-are-refused-for-storage-capacity).

`RDB-PROJECTION-0103` (`FAILED_PRECONDITION`, `retry` recovery, `retry_later`
fix) means no derived provider snapshot satisfied the query's freshness within
its bounded wait. That includes an exact provider (exact text, long pattern,
exact predicate, nullable predicate or tokenized `text_index`) still building
or rebuilding when its readiness window ends, and the first demand of a cold
columnar or vector source. The Rust client, and the Python, TypeScript and Go
clients through `riffdb-driverd`, retry it with backoff within the query's
`maximum_attempts` and never past the caller's deadline; with one attempt the
caller receives it directly. `RDB-QUERY-0102` (`refresh_contract` recovery,
`pin_active_module` fix) stays for a query the contract or deployed module
cannot serve: a query name absent from the module, a role or row policy that
no longer matches, a degraded, invalid or unregistered projection source, a
result that exceeds a candidate or scan bound, or exhausted exact-provider
capacity.

Detectable scoped-token or discovery-fence history mismatches return
`RDB-HISTORY-0101`. Unresolved opaque process-local continuations, including
foreign or obsolete handles, return `RDB-CURSOR-0101` without releasing a page.

MCP invalid arguments return a redacted diagnostic with a JSON Pointer `path`,
a stable `code`, and an `expected` description. It never echoes the rejected
value. Arguments that pass the tool's input schema but that the tool cannot
decode or convert, such as an unordered `riffdb_event_ack` batch, return a
tool error result carrying a public validation error (`invalid_argument`,
`correct_request`), never the retryable `RDB-MCP-BACKEND-RESPONSE` internal
error, on hosted `/mcp` and `riffdb-mcp` alike. See [Application Errors](../getting-started/APPLICATION-ERRORS.md) for
language binding behavior.

## Operator remedies

An `authorization_denied` public error can carry one closed operator remedy.
It names the supported operation to use instead of the refused one. On gRPC
it is the `operator_remedy` member of `PublicError.details`, holding a closed
symbol. The strict decoder refuses an unknown symbol, and refuses a remedy
on any other kind. The CLI prints the symbol as `remedy` and the command as
`fix` in JSON. Human output ends with `fix: <command>`.

| Remedy | Raised for | `fix` |
|---|---|---|
| `use_control_plane_promotion` | `riffdb follower promote` (other than a lossless switchover) while a control plane is configured. It is refused before drain and the follower is intact. See [Control-Plane Promotion](../operations/CONTROL-PLANE-PROMOTION.md). This release cannot configure a control plane yet. | `riffdb cluster promote --target` (not shipped in this release) |

## Internal failures

Internal sources and panic details remain in bounded structured tracing with an
incident ID. A public response may carry that incident ID for correlation, but
never a storage error, peer-controlled raw text, credential, or backtrace.

## Storage format refusals

A daemon that finds stored data in a format it does not read refuses with the
closed storage class `IncompatibleFormat`. When a supported procedure makes the
store readable, the refusal also carries a closed remedy. The structured
failure event (`RDB-LOG-0004`) names it in its `remedy` attribute, gives the
operator action as a snake_case `fix` token and as prose in `diagnostic`, and
names no path, alias or stored value. When operational logging cannot start,
the plain startup refusal line carries the same remedy and prose.

| Remedy | Raised for | Operator action |
|---|---|---|
| `create_new_database` | A store, backup or archive written by an earlier release or another build: any marker inventory that carries another release's marker or fence and is not newer (below), or a present store with no marker (refused before any engine open), or this release's pair over a store whose catalog is not V3 or whose origin is not `FreshV3` (`ADR-0399`). | `fix` is `create_a_new_database_with_this_release`. The daemon exits with `RDB-FORMAT-0101`, reason `unsupported_format`, the retained and binary identities and `action=create_new_database`. A marker refusal changes nothing; a catalog or origin refusal comes after the ordinary open, which may repair engine allocator state but changes no row and no marker. Keep the earlier binary to read the old data; see [Upgrade and Removal](../upgrade-removal.md). |
| `use_newer_release` | A store or backup written by a newer release (an archive destination carries no decoded identity and keeps `create_new_database`): a decoded marker whose storage epoch is greater than this binary's, or whose epoch is equal and whose active writer version is greater (`ADR-0401`). Corrupt, ambiguous or undecodable markers keep their own refusals. | `fix` is `run_the_newer_release_that_wrote_this_database`, and `diagnostic` is "this database was written by a newer RiffDB release; run that release or a later one; this release changed nothing". The daemon exits with `RDB-FORMAT-0101`, reason `unsupported_format`, the retained and binary identities and `action=use_newer_release`, before any engine open, on a primary or follower start, and an inventory reload rejects an added database over such a store before reading its role state. Restore refuses a newer backup before staging or replacing anything and reports both identities and this remedy (below). Nothing is changed. Reinstall the release that wrote the database (the retained identity names its format), or a later one; do not move the data aside. |
| `create_new_database` | A `.sagalog` file beside a catalog V3 store (`ADR-0381`). | The daemon exits with `RDB-LOG-0004` class `IncompatibleFormat`, `remedy` `create_new_database` and the `fix` above, and changes nothing. |
| `create_new_database` | A legacy V1 secondary-index row, or a V1 saga row or saga journal frame, found by a start-up that validates every table (`ADR-0381`, `ADR-0399`). | The daemon exits with `RDB-FORMAT-0101` naming the row kind, `reason=earlier_row_encoding` (index) or `reason=earlier_saga_encoding` (saga), and `action=create_new_database`. The open has committed its own lifecycle writes first; the logical content and format markers are unchanged. |
| `create_new_database` | A V1 saga row or frame first read after a bounded start-up, which reads no saga row before readiness. | The daemon keeps serving. The storage read fails with `IncompatibleFormat` and this remedy, so that saga request fails and every saga worker claim pass fails; no saga advances. |

A present store that holds only half of this release's own marker pair (the
fence without the v2 marker, or the v2 marker without the fence) was left by an
interrupted restore or initialization. The daemon refuses it as an ambiguous
inventory with `RDB-FORMAT-0101`, no remedy and no retained identity, changes
nothing, and names the action: rerun the interrupted restore or initialization
with this release, or have an operator review the database's marker files.

### Restore and archive format refusals

A restore or archive replay whose backup carries a decoded format identity of
another release is refused before anything is staged or replaced (`ADR-0404`).
The operation's terminal receipt records the failure class
`unsupported_format` with both identities and the action, so the refusal
survives a restart and every read of the operation reports it:

- `GetOfflineMaintenanceOperation` returns phase `FAILED_CLOSED`, failure
  `OFFLINE_MAINTENANCE_FAILURE_CLASS_UNSUPPORTED_FORMAT` and a
  `format_refusal` with the retained and binary epoch and writer and the
  action `CREATE_NEW_DATABASE` or `USE_NEWER_RELEASE`.
- `riffdb backup restore` and `riffdb storage restore --archive` (when the
  refusal is already terminal) and `riffdb backup operation` exit with code 1
  and the domain error `unsupported_format`. The human line reads, in order,
  `RDB-FORMAT-0101 unsupported_format: retained=alpha-E.W binary=alpha-E.W
  action=<action> fix=<fix>`; JSON output carries the same fields under
  `error.details.format_refusal` (`code`, `reason`, `retained`, `binary`,
  `action`, `fix`).

In recovery mode (`ADR-0404` Amendment 2) a restore or archive restore of
such a backup discloses nothing about its format until it is authorized, by
the live store's capability table when it is readable (that authorization runs
before the backup's markers are read) and otherwise by the backup itself. The
daemon reads the markers in any case, to log an unauthorized refusal:

- Authorized: the request is refused with a durable terminal receipt carrying
  its admission. The start response is the terminal `FAILED_CLOSED` operation
  with the class and `format_refusal`, the CLI exits 1 with the same line, a
  later `GetOfflineMaintenanceOperation` finds it, an authorized retry answers
  the same receipt, and recovery stays open for a restore of another backup.
- Not authorized by any readable authority (a backup this release cannot read
  authorizes nobody): the reply is the `AuthorizationDenied` a missing backup
  name receives, with nothing written to the data directory or the backup
  root. One `RDB-LOG-0004` record (`storage`, error) names the backup and
  carries `code` `RDB-FORMAT-0101`, `reason` `unsupported_format`, `retained`,
  `binary`, `action` and `fix`, at most once per backup name and identity pair
  per process.

An archive worker whose configured backup another release wrote stops
extending that archive and changes nothing in it, and one `RDB-LOG-0004` record
(`replication`, error) names the archive and carries `code` `RDB-FORMAT-0101`, `reason`
`unsupported_format`, `retained`, `binary`, `action` and `fix`. No receipt or
operation records it; authenticated health reports the `archive` component
`degraded` with no detail.

A newer identity names `use_newer_release` and
`run_the_newer_release_that_wrote_this_database`; any other names
`create_new_database` and `create_a_new_database_with_this_release`. The
refusal carries no path or stored value: the JSON `error.details` names the
operation as every maintenance result does, its `backup_name` and, for an
archive replay, `archive_restore.archive_name`, and `format_refusal` holds only
the identities, the action and the fix token. A backup whose markers do not
decode carries no identity and keeps its existing failure class,
`artifact_invalid`, and so does a foreign marker or fence beside the restore
target, which is not the backup's identity. Retiring a backup keeps the
integrity failure it always had.

An `IncompatibleFormat` refusal without a remedy has no in-place repair; see
[Upgrade and Removal](../upgrade-removal.md) for supported formats. Under this
release's markers, a store format version or durable-record registry that is
not this release's is refused as corrupt data, since no release writes one.

## Unknown outcome

`OutcomeUnknown` means bounded retry and outcome resolution could not establish
the command's terminal result. It is not a declared business outcome and does
not prove the command failed. Retain the same idempotency key and investigate
service availability before making another logical attempt.

Before reporting it, every SDK offers the exact submitted request once to the
server's input-bound `RecoverOutcome` call. That call answers only for the
request it carries: a record the key holds for different input is reported as
idempotency-key reuse (`RDB-COMMAND-0101`), not as an unknown outcome and never
as the other request's result. A server that predates the call leaves the
outcome uncertain and is reported as a protocol failure that names the server
upgrade: `ProtocolFailureKind::OutcomeRecoveryUnsupported` in the Rust client,
`outcome_recovery_unsupported` in the CLI,
`RDB-DRIVER-0102` from the driver host, and `OutcomeRecoveryUnsupported` in
Python.

A capability in another lineage of the same principal receives
`IdempotencyKeyReuse` (`RDB-COMMAND-0101`) with the diagnostic
`key_held_by_another_capability` for a held key. The diagnostic applies to
command retries, outcome lookups, and recovery for both pending and complete
records, and to `start_saga` under a caller saga key held by another lineage,
whatever the saga's state. It discloses key occupancy within the principal.
