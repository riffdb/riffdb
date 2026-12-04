---
adr: "0404"
title: Offline Maintenance Reports An Unsupported Format With Its Remedy
status: accepted
tier: guarantee
date: 2026-11-27
accepted: 2026-11-27
acceptance: 'maintainer, in session, 2026-11-27: exact text accepted as it stands at 004d9a875; Amendment 1 accepted in session, 2026-11-28, exact text as it stands at a2086aac6; Amendment 2 accepted in session, 2026-11-28, exact text as it stands at e9996666a; Amendment 3 accepted in session, 2026-12-04, exact text as it stands at ba3440feb'
requires: [ADR-0399, ADR-0401]
amends:
  - ADR-0399 decision 3 and ADR-0401 decision 2, by carrying a restore's or archive replay's format refusal, with both identities and its remedy, to the operator API and CLI instead of collapsing it into an integrity failure.
supersedes: []
requirements: [AFC-009, AFC-016]
packages: [WP-999]
# The planned proof is registered at acceptance as pending requirement AFC-016,
# owned by WP-999, until it lands.
obligations: []
review_triggers:
  - An operator-visible format refusal omits either identity or the remedy, or carries a path or stored value.
  - A format refusal is reported as an integrity, storage or internal failure.
---
# ADR-0404: Offline Maintenance Reports An Unsupported Format With Its Remedy

## Context

AFC-009 requires a format refusal to state the retained and binary identities
and the remedy. Daemon and follower start do (ADR-0399, ADR-0401). Offline
maintenance does not: `riffdb backup restore` of a backup written by another
release is refused before anything is staged or replaced, but the server maps
`IncompatibleFormat` to `OfflineMaintenanceStartPortError::Integrity`, and the
operator sees only a failed restore. No existing public field can carry the
refusal. etcd and PostgreSQL restore tools name the version they cannot read.

## Decision

1. **Failure class.** `admin.proto` `OfflineMaintenanceFailureClass` gains
   `OFFLINE_MAINTENANCE_FAILURE_CLASS_UNSUPPORTED_FORMAT = 9`.
2. **Refusal detail.** `admin.proto` gains
   `message OfflineMaintenanceFormatRefusal { uint32 retained_epoch = 1; uint32 retained_writer = 2; uint32 binary_epoch = 3; uint32 binary_writer = 4; OfflineMaintenanceFormatAction action = 5; }`
   with `enum OfflineMaintenanceFormatAction` values `UNSPECIFIED = 0`,
   `CREATE_NEW_DATABASE = 1` and `USE_NEWER_RELEASE = 2`, and
   `OfflineMaintenanceOperation` gains
   `OfflineMaintenanceFormatRefusal format_refusal = 8`, set only with that
   failure class. It carries no path, name or stored value.
3. **Durable receipt.** `OfflineMaintenanceReceiptFailureV1` gains
   `UnsupportedFormat { retained, binary, action }` with its own encoding tag
   and frozen vector, so the terminal receipt and every later status read
   report the same refusal.
4. **Where it applies.** A restore, archive replay or archive extension whose
   backup or archive carries a decoded identity other than the binary's
   records this failure in its terminal receipt, before staging or replacing
   anything, exactly where ADR-0399 decision 3 already refuses. A refusal
   without a decoded identity keeps its existing class.
5. **Service and CLI.** The service port error gains
   `UnsupportedFormat(...)` carrying the same values. The CLI renders
   `RDB-FORMAT-0101 unsupported_format`, `retained=alpha-E.W
   binary=alpha-E.W`, the action and the fix token of ADR-0399 or ADR-0401,
   with exit code 1. `PublicErrorKind` is unchanged, so application clients,
   MCP and the SDKs are unaffected.
6. **Requirement.** The acceptance commit adds `AFC-016` to SPEC: "An offline
   restore, archive replay or archive extension refused for another release's
   format MUST record and report, through the operator API and CLI, the
   retained and binary identities and the remedy, and MUST NOT report it as an
   integrity, storage or internal failure."

### Amendment 1: archive extension and recovery mode (accepted 2026-11-28)

Decision 4 names archive extension, but extension is the background archive
worker: it has no operation, receipt or start response to carry the refusal.
WP-999's review also found that a restore started while the daemon is in
recovery mode still reports another release's backup as `storage_unavailable`
or as an authorization failure.

1. **Archive extension.** When an archive worker's backup or archive carries a
   decoded identity other than the binary's, the worker stops extending that
   archive and changes nothing in it, operational health reports the archive
   degraded, and one structured failure event (`RDB-LOG-0004`) carries
   `RDB-FORMAT-0101` `unsupported_format`, both identities, the action and the
   fix token. No receipt or proto field is added for it.
2. **Recovery mode.** A restore or archive restore started in recovery mode
   reports the refusal exactly as decision 5 does, before authorization of the
   live target is attempted, and is never retried as unavailable.
3. **Only the input's identity.** The refusal is reported only for an identity
   decoded from the backup or archive. A foreign marker or fence on the restore
   target keeps its existing class.
4. **Requirement.** The acceptance commit restates `AFC-016`: "An offline
   restore or archive replay refused for another release's format, in normal
   or recovery mode, MUST record and report, through the operator API and CLI,
   the retained and binary identities and the remedy, and MUST NOT report it as
   an integrity, storage, authorization or internal failure; an archive worker
   refused for another release's format MUST stop extending, report the archive
   degraded, and log the same identities and remedy."

### Amendment 2: recovery mode authorizes first (accepted 2026-11-28)

Amendment 1 decision 2 put the recovery-mode format refusal before
authorization. WP-999's review showed that in recovery mode only a bearer's
syntax has been checked at that point, so a caller holding no capability
learns whether a backup name exists, the release format that wrote it and
this daemon's own format, which contradicts the uniform denial in
`docs/backup-restore.md`. A receipt cannot be written there either: it would
let an unauthenticated caller create durable files and squat operation IDs.
Servers give details to authorized callers and their own logs, and a uniform
denial to everyone else.

1. **Authorize first.** A restore or archive restore in recovery mode is
   authorized, by the same authority as any recovery restore, before the
   backup's format markers are read. An authorized request whose backup or
   archive carries another release's identity is refused as decision 5 states,
   with a terminal receipt carrying its real admission, so a later status read
   finds it.
2. **No readable authority.** When no authority can authorize the request,
   including when the only authority is a backup this release cannot read, the
   reply is the uniform `AuthorizationDenied` and nothing is written to the data
   directory or backup root. The daemon logs one `RDB-LOG-0004` event with
   `RDB-FORMAT-0101`, both identities, the action and the fix token, at most
   once per backup name and identity pair per process.
3. **Supersedes** Amendment 1 decision 2. Amendment 1 decisions 1 and 3 stand.
4. **Requirement.** The acceptance commit restates `AFC-016`: "An offline
   restore or archive replay refused for another release's format MUST, once
   the request is authorized, record and report through the operator API and
   CLI the retained and binary identities and the remedy, and MUST NOT report
   it as an integrity, storage or internal failure; in recovery mode a request
   no authority can authorize MUST receive the uniform authorization denial and
   the refusal MUST be logged; an archive worker refused for another release's
   format MUST stop extending, report the archive degraded, and log the same
   identities and remedy."
5. **Proof.** WP-999: an authorized recovery restore of a foreign backup is
   refused with a receipt found by a later status read; an unauthorized one,
   including with a syntactically valid unknown bearer, receives the same
   denial as a missing backup name, writes nothing, and logs the refusal once.

### Amendment 3: every failed-closed maintenance result exits 1 (accepted 2026-12-04)

Decision 5 gives only the unsupported-format refusal exit code 1. Every other
terminal `failed_closed` maintenance observation renders as a success: the
accepted golden `backup.restore.terminal.jsonl` is `ok: true` with
`phase: failed_closed`, and `riffdb backup operation` exits 0 for a restore
that ended `artifact_unavailable`. A script that polls an operation to its
terminal state cannot tell success from failure without parsing the JSON body,
while `riffdb push --migrate` already exits 1 when its migration check fails.
The CLI output registry of ADR-0041 binds these bytes, so changing them needs
this decision.

1. **Failed closed is a domain failure.** When the CLI renders a maintenance
   observation whose phase is `failed_closed`, from `backup operation`, or from
   `backup create`, `backup restore`, `backup retire`, `storage restore` or
   `storage scrub` when the start answer is already terminal, it reports
   `ok: false` and exits 1. The error is
   `{type: domain, code: maintenance_failed_closed, message, details}` whose
   `details` is the unchanged operation object, failure class included. The
   human line is `<command>: maintenance_failed_closed: failure=<class>`.
2. **Unchanged.** The unsupported-format refusal keeps its `RDB-FORMAT-0101`
   rendering (decision 5). Accepted, already-accepted, nonterminal, succeeded
   and not-found observations keep exit 0, and uncertainty keeps exit 3. The
   protocol, receipts, service and `riffdb migration status` are unchanged.
3. **Registry.** The golden `backup.restore.terminal.jsonl` is replaced by its
   failed form, and `backup.operation.failed_closed.jsonl` is added. This is a
   CLI break before 1.0, named in the release notes.
4. **Proof.** A process test of the release CLI: `riffdb backup operation` of a
   `failed_closed` receipt exits 1 with the code and failure class, and of a
   succeeded receipt exits 0.

## Options considered

1. **Keep the integrity mapping:** breaks AFC-009 for operators. Rejected.
2. **A new public error kind:** reaches application clients and SDKs, which
   never run maintenance. Rejected.
3. **A failure class with structured detail:** chosen; operator surface only.

## Consequences

- Operators see the same versioned refusal from a restore as from startup.
- One durable receipt variant and one proto message, before 1.0.
- The CLI reference and `docs/backup-restore.md` change.

## Standing design tests

- **Interface safety:** operator-only fields, no path or stored value; no
  application surface changes.
- **Scale:** constant-size detail per receipt.

## Checks

- WP-999 boundary test: `riffdb backup restore` of a newer and of an earlier
  backup reports the failure class, both identities and the action through
  the CLI and `GetOfflineMaintenanceOperation`, with the target unchanged.
- Frozen vectors for the receipt variant and the proto messages;
  `./scripts/check-generated`.
