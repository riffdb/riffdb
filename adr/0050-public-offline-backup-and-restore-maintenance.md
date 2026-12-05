# ADR-0050: Public Offline Backup and Restore Maintenance

- **Status:** Accepted
- **Obligations (WP-758):**
  - `OBL-0050-1` Source: `8f280e775964d68f18ea01fb16ddacf49fdc04e81a24afc2d3fd59adeba9cb23`. Proof: `public_backup_restore_preserves_identity_and_rewinds_authoritative_history`, `staged_only_recovery_denies_bad_credentials_and_restores_empty_or_corrupt_targets`, `staged_restore_refuses_policy_required_approval_without_local_authority`, `receipt_codec_is_canonical_checksummed_and_version_closed`, `overlapping_or_symlinked_maintenance_roots_fail_closed_without_path_text`, `maintenance_detects_backup_root_and_database_parent_replacement_after_open`, `run_receipt_case`, `run_backup_case`, `run_stage_case`, `run_publication_case`.
  - `OBL-0050-2` Pre-migration backup retirement and archive-name amendment, part (a). Proof: `a_retired_pre_migration_backup_is_refused_as_retired`.
  - `OBL-0050-3` Pre-migration backup retirement and archive-name amendment, part (b). Proof: `an_archive_restore_naming_an_unconfigured_archive_is_refused_before_any_receipt_or_drain`.

- **Direction approved:** 2026-07-24
- **Exact text accepted:** 2026-07-24
- **Accepted:** 2026-07-24
- **Acceptance reference:** Human maintainer confirmation in the current Codex
  session on 2026-07-24
- **Clarification accepted:** 2026-07-24, human maintainer confirmation in the
  current Codex session
- **Backup-retirement amendment accepted:** 2026-08-14, human maintainer
  confirmation in the current Codex session
- **Archive-restore amendment accepted:** 2026-09-15, maintainer in session,
  "Approve exact text", explicitly approving
  `docs/architecture/WP-749-ARCHIVE-RESTORE-RECEIPT-REVIEW.md`
- **Backup-name amendment accepted:** 2026-12-05, maintainer in session,
  exact text accepted as it stands at 4563eeb79; its decision 1 revised and
  accepted in session, 2026-12-05, exact text as it stands at f94ca9a20
- **Pre-migration backup retirement and archive-name amendment:** Accepted
  2026-12-05; maintainer, in session: exact text accepted as it stands at
  d10a37a43
- **Archive-name scope correction:** Proposed 2026-12-05; direction chosen
  by the maintainer in session, exact text not yet accepted
- **Requires:** ADR-0004, ADR-0005, ADR-0006, ADR-0007, ADR-0009,
  ADR-0018, ADR-0019, ADR-0021, ADR-0025, ADR-0026, ADR-0027,
  ADR-0028, ADR-0032, ADR-0034, ADR-0037, ADR-0040, ADR-0041, and
  ADR-0049
- **Resolves:** ADR-0041's reserved WP-155 public backup/restore boundary
- **Amends:** SPEC Sections 5.2 through 5.3, 10.2, 10.6, 11.2, 13.3
  through 13.5, 16.1 through 16.3, 17.5 through 17.7, 18.5 through
  18.6, 19.2 through 19.5, 20.3 through 20.4, 21, 22, Appendices B and
  C, and the affected WP-070, WP-120, WP-127, WP-130, WP-150,
  WP-185, WP-190, and WP-200 package boundaries
- **Decision deadline:** Before WP-155 implementation begins and before
  WP-190 or WP-200 can complete

The human maintainer accepted this exact design in the current Codex session
on 2026-07-24. This record activates the reserved WP-155 package and makes it a
P2 gate member after WP-185 and before WP-190. It reuses WP-070's existing
offline redb backup manifest and artifact mechanics; it does not create a
second backup format or a privileged CLI file-copy path.

## Context

The POC specification requires an offline consistent backup and verified
restore, but ADR-0041 deliberately left the public operation, authorization,
audit, quiescence, destructive confirmation, uncertainty recovery, and
readiness boundaries unresolved.

An offline operation cannot use the ordinary durable service-audit terminal:
the database is closed during backup and may be replaced during restore.
Appending a terminal after restore would mutate the restored historical
snapshot and could allocate an administration sequence that did not exist in
the backup. A process crash can also occur after filesystem publication but
before a public response. A narrow receipt outside the database is therefore
required for maintenance audit and uncertainty recovery.

Restore creates a second semantic hazard. The POC has a permanent
`DatabaseId` but no database-incarnation or history-epoch identity. Restoring
an older snapshot preserves `DatabaseId`, removes a suffix of application and
administration history, and permits the restored allocators to reuse those
sequence values. That limitation must be explicit rather than hidden behind a
claim that old locators remain globally unique.

## Decision

### Accepted amendment: archive restore receipt V3 and distinct RPC

The exact "Archive restore receipt V3" amendment in SPEC §4.10 is incorporated
here in full. The maintainer accepted it in session on 2026-09-15: "Approve exact
text", referring to `docs/architecture/WP-749-ARCHIVE-RESTORE-RECEIPT-REVIEW.md`.
It qualifies this record's restore input, RPC inventory and V1-only writer rules,
including the retirement amendment below. Archive restore alone writes V3 and
uses the distinct `RestoreArchivedBackup` RPC; ordinary create/restore V1 and
retirement V2 remain frozen. WP-749 owns exact retry selection, application-stop
granularity, staged authorization, publication and compatibility proofs. The
existing authorization, bounded receipt and destructive ceremony rules apply.

### Add exactly three public operations

The existing public `AdminService` gains exactly these additive unary RPCs:

```text
CreateOfflineBackup
RestoreOfflineBackup
GetOfflineMaintenanceOperation
```

The public RPC inventory becomes five services and 25 RPCs. These operations
are available through gRPC, `riffdb-client-rust`, and `riffdb-cli`. They are not
MCP tools or resources, are not added to the MCP fixed-tool registry, and are
not available through `riffdb-mcp`.

The exact CLI identities and grammar roots are:

```text
backup.create     riffdb backup create <name>
backup.restore    riffdb backup restore <name> [--confirm-replace-current-database]
backup.operation  riffdb backup operation <maintenance-operation-id>
```

Machine output retains the existing `riffdb.cli.output/v1` envelope and owns
closed command-specific DTOs and goldens. No command opens redb or resolves a
filesystem path locally.

Every start request carries:

- a fresh checked transport `RequestId`;
- a caller-stable checked UUIDv7 `OfflineMaintenanceOperationId`;
- the exact operation kind;
- one checked `BackupNameV1`; and
- for restore, the closed replacement confirmation.

`BackupNameV1` contains 1 through 64 ASCII bytes. The first byte is lowercase
`a` through `z` or `0` through `9`; remaining bytes may additionally be `-` or
`_`. It contains no dot, separator, drive prefix, normalization, Unicode, or
empty component. The server joins only this value beneath its configured
absolute `backup_root`. A public request never carries a database path, backup
root, artifact path, receipt path, URI, or arbitrary filename.

The restore wire confirmation is the exact closed value
`ALLOW_REPLACE_NONEMPTY_TARGET`. The CLI emits it only for
`--confirm-replace-current-database`. Every nonempty target, including a
healthy, unreadable, or corrupt target, requires that value. An empty target
does not require another flag. Confirmation is not authorization, approval,
authentication, or evidence that the target is safe to replace.

Starting an operation durably creates or resolves its receipt before returning
`Accepted`, `AlreadyAccepted`, or a terminal observation. Reusing an
`OfflineMaintenanceOperationId` with a different operation kind, backup name,
or confirmation is a stable input-mismatch failure and starts no work. Each
retry uses a fresh `RequestId` and the same maintenance operation ID and exact
semantic input. `GetOfflineMaintenanceOperation` returns only a bounded closed
status and safe failure class.

WP-155 is a schema-owner phase solely for these three operations, their
messages, the new public maintenance identifier, and their exact client/CLI
fixtures. It may not change an existing RPC, field number, service, durable
message, MCP schema, contract bundle, or command protocol.

### Use the shared service and policy without extending durable audit enums

`riffdb-service` owns API-neutral maintenance request/result traits and the
orchestration entry point. gRPC performs only structural decoding,
authentication handoff, bounds, and total wire conversion. The SDK and CLI use
only the public gRPC client. No adapter calls storage-redb directly.

`riffdb-policy` owns a narrow offline-maintenance authorization request and
proof. It reuses current capability resolution, expiry, environment, audience,
tenant, approval, and deny-by-default behavior. POC maintenance requires the
existing unparameterized `AdministerCapabilities` permission, global tenant
scope, and every ordinarily applicable approval obligation. It does not add a
new durable capability-permission tag. The maintenance operation kind is a
separate process-local closed registry and does not extend the 22-value durable
`ServiceOperationV1` registry.

The maintenance receipt is the accepted audit exception. WP-155 does not append
`StoredServiceAuditRecordV1` Started or terminal rows for these operations and
does not synthesize a terminal after reopen. This preserves the accepted
22-operation durable audit enum, exact durable registry, restored snapshot, and
administration allocator. The receipt records the bounded admitted principal,
operation, input identity, approval disposition, and terminal class needed for
audit and recovery. Bootstrap remains the sole principal-less database
mutation; restore of an empty or corrupt target is separately authorized
against the staged backup and is never principal-less.

### Retain one credential only across the restore handoff

`riffdb-auth` owns one non-`Clone`, nonserializable, redacted, bounded,
zeroizing maintenance credential handoff. It accepts only the already
bearer-stripped ordinary 43-byte presentation and exposes it solely as a
borrowed `OpaqueCredential` to `CredentialAuthenticator`. It has no parser,
digest provider, authorization decision, raw accessor, fallback, or durable
representation.

For replacement of a healthy current database:

1. the ordinary bearer is authenticated and authorized against the current
   database before admission or drain;
2. the exact presentation is retained in the auth-owned handoff;
3. after the selected backup is restored to private staging and completely
   validated, the bearer is freshly authenticated and authorized against that
   staged backup; and
4. only then may publication replace the current target.

The current authorization result cannot satisfy staged authorization. The same
presentation must independently pass both current and staged checks; no
principal, decision, capability fact, or policy result is carried across.

For an empty, unreadable, or corrupt target there is no claimed current
authorization. The selected backup is first checksum-verified, restored to
private staging, and passed through the complete storage-structural, catalog,
digest-inventory, allocator, capability/audit, and active-contract validation
path. The retained bearer is then authenticated and authorized against that
validated staged database. Failure at either stage publishes nothing and
returns only a generic bounded public class.

The credential is never written to a receipt, manifest, database, diagnostic,
trace, metric, or public result. It is dropped before target publication and
before a terminal receipt is persisted. A process crash cannot recover the
credential; the caller retries the same operation ID and presentation, and the
receipt/filesystem state determines whether work may resume.

If that crash occurs after a healthy target admitted and drained a restore but
before destructive publication, startup validates the unchanged current
database but must not expose ordinary readiness. It may expose only the normal
gRPC `RestoreOfflineBackup` admission for the exact operation ID and immutable
semantic input already frozen in the nonterminal receipt. That retry performs a
fresh current-database authentication and authorization using the caller's new
presentation, reacquires the existing operation, and repeats the independent
staged authentication and authorization before publication. An unrelated
operation ID, input mismatch, backup creation, maintenance polling, command,
read, capability administration, bootstrap, health detail, and MCP request all
remain closed.

This credential-recovery admission is a private lifecycle state. It adds no
public operation, durable phase, receipt field, authorization proof, or
credential representation. Exact receipt resolution remains the authority for
retry identity; the presence of a healthy current database does not permit a
new maintenance operation to bypass the incomplete receipt.

### Keep maintenance lifecycle private and exclusive

The server-private lifecycle is:

```text
Ready -> Draining -> Offline -> Validating -> Ready
                                      \----> FailedClosed
```

A startup that cannot validate an empty/corrupt target may expose only
restricted health and the exact recovery-mode `RestoreOfflineBackup` admission
needed to stage and authorize a named backup. It exposes no command, read,
MCP, capability administration, backup-create, or maintenance-polling path.

Admission freezes one operation receipt and closes new ordinary service and MCP
work. Draining waits under a fixed deadline for already accepted service,
coordinator, projection, outbox, notification, and MCP work, then closes their
ports and the redb database. Timeout moves to `FailedClosed`; it never kills a
task and continues as if quiescence were proved.

While redb is offline:

- no protected request is accepted;
- `GetOfflineMaintenanceOperation` is unavailable;
- no bearer is newly authenticated;
- no service audit, command, read, health detail, MCP call, projection query,
  outbox transition, or maintenance start is executed; and
- the one admitted maintenance driver owns the private backend handle.

Backup creation runs WP-070's complete offline artifact publication, then
reopens the unchanged database and repeats the complete authoritative/catalog
startup validation before readiness.

Restore first materializes a private staged target from the immutable named
backup and verifies its complete manifest/artifact checksum. It runs the full
ordinary startup validation and staged authorization against that exact
materialization. It then invokes the backend's source/target-bound destructive
publication under `ALLOW_REPLACE_NONEMPTY_TARGET` when required, re-verifies
the immutable source and target, and runs a fresh complete post-publication
startup validation. Readiness is false until the post-publication proof and
terminal receipt are both durable.

Derived workers restart only after authoritative readiness is reproved. They
recover from the restored authoritative frontier under ADR-0049. No projection,
outbox accelerator, cursor, session, subscriber, or process-generation state
from before drain is reused.

### Persist a narrow external maintenance receipt ledger

The configured `backup_root` contains one reserved service-owned subtree:

```text
<backup_root>/.maintenance/
```

`BackupNameV1` can never address it. It is disjoint from named immutable backup
artifact directories and from the database data directory. Only the
maintenance adapter may read or write it.

The subtree contains one versioned, checksummed, atomically replaced receipt
per `OfflineMaintenanceOperationId`. A receipt has immutable semantic input
and a bounded monotonic phase history. At minimum it records:

- receipt format version and operation ID;
- operation kind and canonical input hash;
- checked backup name;
- admitted actor/capability identity in the existing redacted audit form;
- applicable approval identity;
- source/staged `DatabaseId`;
- backup manifest identity and included application frontier when known;
- the closed phases `Accepted`, `Draining`, `Offline`, `ArtifactPublished`,
  `Validating`, `Succeeded`, and `FailedClosed`;
- a closed safe failure code; and
- the checksum of the complete canonical receipt body.

One receipt has at most 16 monotonic transitions. Rewriting uses a new sibling
temporary file, complete write, file sync, atomic rename, and parent-directory
sync. A failed parent sync makes the result uncertain. The exact encoding,
field order, checksum preimage, file naming, maximum byte size, and golden
fixtures are frozen by WP-155 before implementation of the driver. SHA-256
remains owned by `riffdb-storage-redb`; no new checksum dependency owner is
added.

On startup, the maintenance controller validates every receipt before ordinary
readiness. An unknown version, bad checksum, noncanonical input, duplicate
operation ID, phase regression, impossible transition, or receipt/artifact
mismatch fails closed. An incomplete receipt is reconciled only from exact
filesystem and checksum evidence:

- a named backup is published only if its complete immutable inventory and
  manifest match the receipt input;
- a restored target is published only if its complete artifact checksum and
  manifest match the receipt; and
- otherwise the operation remains safely failed/uncertain and no success is
  invented.

This subtree is durable operational state but is not RiffDB database metadata,
not part of the `StoredEnvelope` registry, not a redb table/key, not copied into
a backup artifact, and not authoritative application history. It is the sole
POC exception used to audit and resolve an offline maintenance operation.
Changing its encoding or semantics requires compatibility and recovery review.

### Accept the explicit restore-rewind limitation

Restore preserves the exact `DatabaseId` stored in the backup. It does not mint
a new database, node, process, history, or incarnation identifier.

After destructive restore, every observation created after the backup's
included frontier is invalid, including:

- command outcome and idempotency assumptions;
- commit, provenance, event, outbox, projection, and audit locators;
- pagination cursors, subscriptions, sessions, process generations, and
  read-after-sequence expectations;
- capability changes and authorization facts; and
- external facts inferred from the destroyed suffix.

The restored application and administration allocators resume from the backup.
Destroyed application and administration sequence suffixes may therefore be
reused for different future records. An idempotency key whose row existed only
in the destroyed suffix may be accepted again. The database provides no
incarnation component with which a client can distinguish old and new uses of a
reused sequence.

Documentation, CLI confirmation, release notes, and the POC known-limitations
report must state this prominently. A durable incarnation/history-epoch,
globally stable pre-restore locators, tombstone journal, point-in-time recovery,
and non-reusing sequence policy are deferred beyond the POC and require a new
ADR. No implementation may imply that preserved `DatabaseId` preserves the
destroyed history.

### Superseded limitation (ADR-0072)

ADR-0072 adds a durable, monotonic `history_incarnation` retained-metadata
fence bumped only on destructive restore. Sequence-anchored public requests may
optionally validate an `observed_history_incarnation` and receive
`RDB-HISTORY-0101` on mismatch. Sequence reuse after restore remains possible;
the limitation narrows from "undetectable" to "detectable by participating
clients." Residual risk for non-participating clients remains documented.

### Accepted amendment: receipted immutable-backup retirement

The original "exactly three public operations" and maintenance-receipt-V1-only
clauses are superseded only as follows. The `AdminService` gains one additive
unary `RetireOfflineBackup` RPC, and the CLI gains:

```text
backup.retire    riffdb backup retire <name>
```

Retirement is available only through gRPC, `riffdb-client-rust`, and
`riffdb-cli`; it is not an MCP operation and accepts no path, URI, glob,
retention expression, or caller-selected receipt identity. It uses the same
checked `BackupNameV1`, caller-stable `OfflineMaintenanceOperationId`, current
global `AdministerCapabilities` authorization, approval obligations, bounded
polling operation, and external maintenance ownership lock as create and
restore. No new capability permission, service-audit operation, application
write, storage handle, or principal-less path is introduced.

Retirement is permitted only when the selected named backup is a completely
validated immutable inventory and an exact succeeded create receipt binds the
same backup name and manifest identity. A retired name is permanently consumed:
it cannot be used by a later create or restore, even after its artifact bytes
are gone. The create receipt remains immutable audit history. A terminal retire
receipt names the originating create operation and exact manifest identity, and
is the sole evidence under which startup may accept that create receipt without
its formerly published named artifact.

Retirement uses maintenance receipt format V2. Existing V1 create/restore
receipts remain byte-frozen and readable; create and restore continue writing
the least sufficient V1 format. Only retire writes V2. An old binary that does
not understand V2 refuses the maintenance subtree before database mutation.
V2 retains the existing checksum, canonical input, monotonic phase, transition,
size, and redaction rules and adds only the closed retire operation kind,
originating-create identity, and retired-manifest identity required to prove
the state transition.

Deletion is crash-safe and does not reinterpret absence as success. After
authorization and receipt admission, the adapter validates the named inventory,
atomically renames that directory within the same backup root into the reserved
`.maintenance/retired/<maintenance-operation-id>` stage, syncs both parent
directories, and only then removes the staged immutable files with bounded
inventory checks. Startup reconciliation accepts exactly these states:

1. accepted retire receipt plus matching named backup: resume the checked rename;
2. post-rename receipt plus one matching reserved retired stage: finish bounded
   deletion and terminalization;
3. terminal succeeded retire receipt plus neither named nor staged artifact:
   accept the create/retire pair as durable retirement; or
4. any missing, extra, mismatched, duplicated, symlinked, unknown-version, or
   unreceipted state: fail closed before readiness.

The reserved retirement directory and its entries are maintenance-owned,
non-addressable by `BackupNameV1`, bounded by the one-incomplete-operation rule,
and covered by path-pinning, same-filesystem, checksum, fsync, rename, inventory,
and crash tests. Retirement may serialize through the existing offline
maintenance controller; it never weakens database quiescence or claims an
atomic transaction across database and filesystem state.

WP-610 owns the additive protocol, V2 receipt fixtures and migration refusal,
storage state machine, service/policy wiring, Rust client, CLI, handbook, and
endurance integration. The alpha endurance harness MUST use this public
operation to enforce its retained-backup bound. Direct `remove`, `rmtree`,
receipt deletion, or startup tolerance for an absent published backup is a
release-gate failure.

### Accepted amendment: backup name refusals and failed retirement

A retirement that fails closed before it moves the backup consumes its name
today: `backup restore` and a second `backup retire` of that name are refused
although the immutable backup is still published and intact. Each name refusal
(name in use, no such backup, retired) also reaches the caller as one bare
`validation_failed` (`invalid_value`), so an operator cannot tell them apart.

1. **What consumes a name.** A retirement consumes its name only once it has
   moved the backup. It moves the backup only by renaming it into its own
   reserved retired stage, and records `ArtifactPublished` before deleting
   anything. A failed-closed retire receipt that never recorded
   `ArtifactPublished` and whose own stage does not exist has therefore not
   moved it; only the receipt's own evidence decides, so a later retirement
   that does move the backup leaves that answer unchanged. Such a name stays
   restorable while its backup is published, and `backup retire` of it is
   admitted again with a new operation ID. Any other retire receipt, terminal
   or not, consumes the name exactly as above. `backup create` of the name
   stays refused: the name is in use.
2. **Receipt inventory.** Several retire receipts may then bind one create, but
   at most one of them is not such an unmoved failure. Startup reconciliation
   accepts that inventory and fails closed on any other duplicate, as today.
   Receipt V2 bytes and the four reconciliation states are unchanged.
3. **Cause of a name refusal.** A create, restore or retire refused for its
   name, before any receipt, stays the non-retryable `Validation` kind with one
   issue at path `[field 3]` (the request's `backup_name`). Its code names the
   cause: `ValidationCode` gains `ALREADY_EXISTS = 9` (create of a used name),
   `NOT_FOUND = 10` (restore or retire of a name with no published backup) and
   `RETIRED = 11` (restore or retire of a consumed name). The issue carries no
   name or other value. The CLI prints `validation_failed: <code>`; every SDK
   decodes the three values.
4. **Proof.** Process tests: a retirement failed closed before its rename leaves
   the name restorable and retirable, and a restart reconciles it; a moved one
   leaves it `RETIRED`. Each refusal carries its code, path and no receipt.

Options considered: treating every failed retirement as consuming (the current
behaviour) strands an intact backup; a separate public error kind per cause
reaches every SDK for three refusals of one request field.

### Accepted amendment: retiring a pre-migration backup and refusing an unconfigured archive name

This amendment has two parts: (a) a succeeded migration's backup becomes
retirable, and (b) an archive restore naming no configured archive is refused
at admission.

#### (a) Retiring a pre-migration backup

A contract migration publishes `pre-migration-<operation-id>` and keeps it as a
normal operator-visible backup (ADR-0078, ADR-0352). No create receipt binds
it, so `backup retire` of it is refused as `NOT_FOUND`, which says the name
holds no published backup, and nothing can ever remove it.

1. **Second origin.** Retirement also accepts a published
   `pre-migration-<id>` backup that a succeeded migration receipt binds: a
   staged contract migration receipt (ADR-0078) in phase `Succeeded`, or an
   online migration receipt (ADR-0352) in phase `Complete`, whose operation
   identity is `<id>` and whose recorded backup name and manifest identity
   equal the validated inventory. That migration is the backup's origin, as a
   succeeded create is for a created backup. Every other admission rule is
   unchanged: complete immutable-inventory validation, authorization,
   approvals, the maintenance lock, and no active migration.
2. **Same rules as a create-bound backup.** Decision 1 of the backup-name
   amendment decides what consumes the name, and decision 2 allows at most one
   consuming retirement per origin. Restore of a consumed `pre-migration-<id>`
   is refused as `RETIRED`; create of the name stays `ALREADY_EXISTS`. The
   migration receipt stays immutable history and still names its backup.
3. **No new bytes.** Receipt V2 is unchanged: its originating-operation field
   holds the migration operation identity. Admission and startup resolve it to
   exactly one origin, either a succeeded create receipt or a succeeded
   migration receipt binding the same name and manifest identity; none, or
   both, fails closed. The four reconciliation states read "origin/retire
   pair" for "create/retire pair". Startup does not require a succeeded
   migration's backup today; that is unchanged, and making it a startup
   requirement, as a create's backup is, is outside this amendment.
4. **Not retirable.** The backup of a migration that is not succeeded (still
   running, failed closed, rolled back or aborted) keeps today's refusal.
   No request field, RPC, permission, validation code or receipt format is
   added.
5. **Proof (RED, then GREEN).** A real-`riffdbd` process test in
   `tests/storage_recovery/online_migration_cutover_matrix.rs`,
   `a_retired_pre_migration_backup_is_refused_as_retired`, completes an online
   contract migration through the public apply, retires its
   `pre-migration-<id>` backup through the public retire, then refuses its
   restore and a second retire as `RETIRED` at `backup_name` with no receipt,
   and restarts the database cleanly. Before the change it fails at the
   retire, refused as `NOT_FOUND`.

Options considered: a new receipt V3 kind naming the origin adds a format for a
fact the receipts already prove; a dedicated validation code for a published
but unretirable backup would leave every migration backup undeletable.

#### (b) Refusing an unconfigured archive name

`RestoreArchivedBackup` (`riffdb storage restore <backup> --archive <name>`)
looks its archive name up only in the archive-restore driver, after the
receipt is written and the database drained offline. A mistyped name on a
ready database writes a V3 receipt, takes the database offline and then fails
closed as `artifact_unavailable`.

6. **Admission refusal.** A new archive restore whose `archive_name` equals no
   archive configured for the target database is refused at admission, before
   any receipt, drain or listener change, on a ready database and in recovery
   mode alike. The answer is the non-retryable `validation_failed` with one
   value-free issue, code `NOT_FOUND` (`not_found`), at the request's
   `archive_name` (field 5 of `RestoreArchivedBackupRequest`). The database
   keeps serving and nothing durable is written.
7. **Order and scope.** The backup-name refusal of the backup-name amendment
   (decision 3) is checked first, so a request with an unusable backup name
   still names `backup_name`; the archive name is checked next, by exact
   equality against the configured names, with no filesystem or repository
   access. A replay of an existing receipt under the same operation identity
   is unchanged and resumes through its receipt. The driver's own lookup stays
   as a fail-closed check, for a configuration changed between admission and
   the offline step. No request field, RPC, permission, validation code or
   receipt format is added.
8. **Proof (RED, then GREEN).** A real-`riffdbd` process test in
   `tests/maintenance/offline_maintenance_recovery.rs`,
   `an_archive_restore_naming_an_unconfigured_archive_is_refused_before_any_receipt_or_drain`,
   creates a published backup on a ready database, starts an archive restore
   of it naming an archive that is not configured, and requires `NOT_FOUND` at
   `archive_name`, no operation receipt, an uninterrupted listener (the same
   connection answers the next request) and a clean restart. Before the change
   it fails: the restore is accepted and the receipt exists.

Interface safety (AGENTS.md boundary 11): both parts keep the existing
`backup retire <name>` and `storage restore --archive <name>` surfaces with
their authorization and audit. No caller can name a receipt, path, origin or
archive location; the retirement origin is decided only from durable receipts,
and the archive only from server configuration.

### Proposed amendment: the archive-name refusal applies to a ready database only

Decision 6 refuses an unconfigured archive name "on a ready database and in
recovery mode alike". In recovery mode that answer would contradict ADR-0404
Amendment 2 decision 2 (F-42): with no live authority, every fault an archive
restore meets before its staged authorization, an unconfigured archive name
among them, receives the uniform staged-authorization denial a missing backup
name receives, so a caller who cannot be authorized learns nothing about the
configuration. Recovery mode also has nothing to protect here: the database is
already offline, so a mistyped name cannot drain it.

9. **Ready database only.** In decision 6, "on a ready database and in
   recovery mode alike" reads "on a ready database". In recovery mode, an
   archive restore naming an unconfigured archive keeps the uniform
   staged-authorization denial of ADR-0404 Amendment 2 decision 2, identical
   to the answer for a missing backup name, and writes nothing. Decisions 7
   and 8 are otherwise unchanged.
10. **Proof.** The decision 8 test also restarts the database in recovery
    mode and requires that an archive restore of the published backup naming
    an unconfigured archive receives the same `AuthorizationDenied` answer as
    one naming a missing backup, never `NOT_FOUND` at `archive_name`, writes
    no receipt, and leaves recovery open: an ordinary recovery restore of the
    backup then succeeds.

## Consequences

- Backup and restore use the normal public-client and shared service/policy
  boundaries without giving CLI, gRPC, or MCP a redb path.
- A distinct receipt format is required because the operation intentionally
  closes or replaces the database that owns normal audit records.
- The database's exact six metadata categories and 27-readable/26-writable
  durable registry remain unchanged.
- Restore can recover an empty or corrupt target without a principal-less
  bypass by authenticating against the fully validated staged backup.
- Protected polling is unavailable during the offline interval.
- The POC has a documented destructive-rewind limitation until an incarnation
  design is accepted.

## Rejected Alternatives

1. **Expose WP-070 file copy directly in CLI:** rejected because it bypasses
   API-neutral authorization, lifecycle, audit, and uncertainty recovery.
2. **Run backup while redb remains open:** deferred; online backup is an alpha
   feature and requires a different consistency contract.
3. **Append a normal service-audit terminal after restore:** rejected because
   it mutates the restored snapshot and invents an administration suffix.
4. **Store the receipt in redb:** rejected because it would be unavailable
   during offline work and overwritten by restore.
5. **Authorize an empty/corrupt restore from the current database:** rejected
   because no trustworthy current authorization state exists.
6. **Trust only current authorization for healthy replacement:** rejected
   because the restoring bearer might not exist or be authorized in the backup
   that will become current.
7. **Carry an authenticated principal across restore:** rejected because the
   staged database must make a fresh authentication and authorization decision.
8. **Add a separate recovery credential:** rejected; the ordinary bearer is
   retained only long enough to authenticate against the validated staged
   backup.
9. **Expose maintenance through MCP:** rejected for the POC because destructive
   offline administration is outside the accepted MCP tool/risk model.
10. **Mint a new `DatabaseId` on restore:** rejected because restore preserves
    the backed-up database identity and would break manifest and durable links.
11. **Claim sequences never repeat after rewind:** rejected because no
    incarnation or external allocator exists in the POC.

## Compatibility

The three public RPCs and their messages are additive pre-release public
protocol changes owned by WP-155. Descriptor, source, schema inventory, field
number, structural-validation, wire, SDK, CLI JSONL, and fuzz fixtures must be
accepted and reproducible before implementation merges. The public service
inventory becomes exactly five services and 25 RPCs.

The maintenance receipt is a new versioned external durable format and requires
golden, corruption, upgrade-rejection, and crash fixtures. It does not alter
the redb table layout, `StoredEnvelope`, storage format version, backup manifest
v1, durable Protobuf registry, service-audit operation enum, capability
permission registry, contract IR, MCP registry, or application command API.

## Security

All public paths are loopback POC administration paths. Authorization is
deny-by-default and requires an existing global administrative capability and
approval obligations. A corrupt or absent target grants no authority.
Staged-backup authentication occurs only after complete checksum and semantic
validation. The destructive flag grants no permission. Backup names cannot
escape their configured root. Credentials and internal filesystem paths never
enter receipts, logs, metrics, public errors, or output. Receipt corruption and
ambiguous publication fail closed.

## Testing

WP-155 must include:

- public descriptor/wire/SDK/CLI goldens for the exact three operations,
  checked UUIDv7 operation IDs, backup-name grammar, replacement enum, unknown
  fields, size limits, and stable retry identity;
- architecture tests proving gRPC/SDK/CLI use the API-neutral service and that
  MCP, CLI, and service have no direct redb maintenance handle;
- current plus staged authorization tests for healthy replacement, staged-only
  tests for empty/corrupt recovery, approval and global-scope denial, credential
  zeroization/redaction canaries, and no reused authorization result;
- receipt exact-byte/checksum/canonical-order/version/transition fixtures and
  parser fuzzing;
- process failpoints before/after receipt sync, drain, close, backup publish,
  staged restore, staged validation/auth, target publication, post-publication
  validation, terminal receipt, and readiness;
- nonempty confirmation and path-traversal/symlink/race rejection;
- no-request/no-poll evidence while offline and complete bounded quiescence;
- successful reopen only after full structural/catalog/digest/capability/audit
  validation and derived-worker restart;
- preservation of `DatabaseId`, removal and possible reuse of application and
  administration suffixes, invalidation of cursors/sessions/locators/outcomes,
  and same-key behavior after rewind; and
- repeated same-operation retries that neither publish a second artifact nor
  repeat a destructive restore.

WP-190 repeats the process-level failure matrix and WP-200 verifies the shipped
documentation, systemd lifecycle, release artifacts, and known limitation.

## Requirements and Work Packages

- **Requirements:** `SYS-001`, `API-001`, `ID-001`, `ID-005`, `STO-020`,
  `STO-021`, `STO-022`, `REC-001`, `REC-002`, `SEC-001`, `SEC-002`,
  `SEC-003`, `POC-008`, `POC-009`, and `POC-010`
- **Defines:** `WP-155`
- **Amendment defines:** `WP-610`
- **Corrective consumers:** `WP-070`, `WP-120`, `WP-127`, `WP-130`,
  `WP-150`, and `WP-185`
- **Final evidence:** `WP-190` and `WP-200`

Any proposal to add online backup, remote/object storage, an MCP maintenance
surface, a direct file path, a principal-less restore, a new durable capability
or service-audit enum value, a second backup format, a different rewind rule,
or a database incarnation requires new human review.
