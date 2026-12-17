# Offline Backup and Restore

RiffDB's backup and restore operations are offline, exclusive maintenance
operations. They are exposed through the public gRPC API, Rust client, and
`riffdb` CLI. They are not MCP tools, and neither the CLI nor a client receives
or resolves a server filesystem path.

## Configuration

For an already-active changelog V3 database, the
offline incarnation stamp validates retained receipts and source fences
before atomically installing a new lineage anchor and clearing replication-local
progress. A destructive restore cannot continue the old replication tail; a
receiver needs a new bootstrap. The
public maintenance operation ID and retry protocol below are unchanged.

The offline retention-watermark stamp also validates retained V3 history before
returning from an equal-value retry. A changed watermark and its exact V3 receipt
commit together in the existing hardened transaction. This adds no commit or
flush and changes neither watermark normalization nor the recorded tombstone
chain-root binding.

Retention also runs online inside `riffdbd` when its configuration names a
retained-sequence target; see [Online retention](configuration.md#online-retention).
The online lane uses the same fencing set, tombstone chain, and watermark as the
offline operations below, which remain available on a stopped database.

Offline and online retention both respect each registered follower's durable
acknowledged application frontier. A follower that has acknowledged no application commit
pins the watermark at zero; a faster follower cannot release a slower follower's
fence. Retention status reports `FollowerLowWater` when this is the binding
minimum. Unreadable or inconsistent V3 hold evidence refuses collection and
prune. Budget exhaustion degrades typed Health and never releases a hold by
itself. The internal coordinator supports audited retirement and configured
sequence expiry, with durable degradation before expiry release and bounded
background scheduling. [Follower registration and retirement](operations/FOLLOWER-ADMINISTRATION.md)
are available through the primary operator interfaces. Fencing and promotion
use explicit operator administration.

`riffdbd` requires an absolute `--backup-root` path. The path must be lexically
disjoint from the database file, capability digest keys, and idempotency digest
keys. Only the server joins a checked backup name beneath this root.

The service account needs permission to:

- read and write the backup root;
- create and synchronize `<backup-root>/.maintenance`;
- create and retire immutable named backup directories; and
- close, reopen, and, for restore, replace the configured database target.

Do not place the database or secret key files beneath the backup root.

## Names and Operation IDs

A backup name contains 1 through 64 ASCII bytes. Its first byte is a lowercase
letter or digit. Remaining bytes may also contain `-` and `_`. Dots, path
separators, drive prefixes, whitespace, and Unicode are rejected.

Each public API start request carries a UUIDv7 maintenance operation ID. SDK
callers generate it; the CLI generates it for the operator and returns it in
accepted or uncertain output. Keep that ID until the operation reaches a
terminal state. An API/SDK retry uses:

- a fresh transport request ID;
- the same maintenance operation ID; and
- the exact same operation kind, backup name, and restore confirmation.

Reusing an operation ID with different semantic input fails with a stable input
mismatch and starts no work.

## Create a Backup

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  backup create before-upgrade
```

The CLI prints the maintenance operation ID and the current bounded status.
Poll an accepted operation with:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  backup operation 01900000-0000-7000-8000-000000000000
```

The server durably creates or resolves the external maintenance receipt before
reporting acceptance. On a ready database, `backup create` executes online:
it excludes concurrent maintenance operations on that database while keeping
ordinary command and query admission open, pins a consistent checkpoint root,
materializes and verifies the complete immutable backup in private staging, and
atomically publishes the named backup directory. When resuming an interrupted
create at startup before readiness, the server completes the operation through
the offline recovery driver before publishing readiness.

A maintenance operation that ends `failed_closed` is a failure for scripts:
`backup operation`, and `backup create`, `backup restore`, `backup retire`,
`storage restore` or `storage scrub` when their answer is already terminal,
report `ok: false` and exit 1 with the domain error `maintenance_failed_closed`,
whose details are the operation with its failure class:

```text
backup.operation: maintenance_failed_closed: failure=artifact_unavailable
```

A succeeded, accepted or still-running operation, and `not_found`, exit 0
(`ADR-0404` Amendment 3). Before 0.3.0 a failed-closed operation exited 0.

`backup operation` (`GetOfflineMaintenanceOperation`) reads the operation's
published receipt directly and waits for no lock the backup holds. It answers
for the whole backup, including the artifact build, whose time grows with the
database size, and it reports the phase last published, such as `Offline` while
the artifact is built. Contract migration status
(`GetContractMigrationOperation`) answers during the backup in the same way.
Contention with a running backup never makes either call fail. Either call
still returns the retryable `StorageUnavailable` when storage fails or a
promotion cutover is in progress on the node. `GetOfflineMaintenanceOperation`
also returns it while offline maintenance holds the database, for example an
offline restore, and after the database's maintenance lifecycle has failed
closed.

Retry after the condition clears.

A status read reports the phase last renamed into place, which can be ahead of
what the server has made durable. After a node restart, a status can therefore
report an earlier phase than one seen before the restart. The operation resumes
from its durable receipt, and its status moves forward again from there.

`backup operation` can report a terminal phase while the task that wrote it
still holds maintenance custody for its last directory sync and release.

- Repeating the same operation ID (the same `backup create`, `backup restore`,
  archive restore, `backup retire`, storage scrub, `ApplyContractMigration` or
  `CheckContractMigration`) is answered from the published receipt, as
  `TERMINAL` or `ALREADY_ACCEPTED`, without waiting for that task. Reusing an
  operation ID for a different kind of operation is refused as
  `IdempotencyKeyReuse`.
- A new start, including a contract migration start, that meets such a
  finished task waits up to 2 seconds for its release. When one start is
  waiting, it is then admitted.
- When several starts are waiting, one is admitted and each of the others
  receives disposition `BUSY` with a `MaintenanceBusy` payload naming the
  conflicting holder kind (`ONLINE_BACKUP`, `ONLINE_SCRUB`, `ONLINE_RESTORE`,
  `OFFLINE_MAINTENANCE`, `CONTRACT_MIGRATION`, `PROMOTION`, `DEMOTION`, or
  `STARTUP_OR_RECOVERY`) and its `holder_operation_id` (empty only for
  `STARTUP_OR_RECOVERY`). A start whose wait runs past 2 seconds, a start that
  finds the server's few waiting places all taken, or a start that conflicts
  with any active custody holder or nonterminal operation receives the same
  `BUSY` response without waiting. The CLI renders `BUSY` as domain failure
  `maintenance_busy` (exit code `1`), naming the holder and its operation ID.
  Poll the matching status operation until the holder is terminal, then repeat
  the start; `StorageUnavailable` is reserved for real I/O failures.
- A start never waits for a task whose receipt is not yet terminal.
- Every other administrative request that writes maintenance state follows
  the same bounded-wait rule. `riffdb follower acknowledge-receipt-loss`
  (`AcknowledgePromotionReceiptLoss`) waits up to 2 seconds for a finished
  task's release, shares the same waiting places, and returns the retryable
  `StorageUnavailable` past the wait or when every place is taken. It never
  waits for a task whose receipt is not yet terminal.

## Remote container disaster drill

The release Compose topology can exercise total database-volume loss through
the same public maintenance API used by operators:

```bash
./scripts/remote-compose-acceptance --backup-restore
```

The drill deploys and seeds the release-owned four-subject workload corpus,
creates and polls a backup from the separate operator container, creates a
post-backup authority record, stops the database container, empties only its
freshly allocated test data root, starts an empty replacement, and restores the
backup through the public TLS endpoint. It then reruns the generated OpenFGA,
MLflow, Better Auth, and Woodpecker observations, including a typed Better Auth
user/session graph whose secret token is never placed in the observation or
receipt. The retained Payload operational-query shape runs in the same corpus
as an additional regression and is labeled separately. The drill proves that the
backed-up operator and application authorities work and that the post-backup
authority disappeared. The operator container receives no database or backup
mount and never supplies a server filesystem path.

The complete adapter gate also validates each domain's immutable conformance
manifest and installation/evolution plans before running that destructive
corpus:

```bash
./scripts/adapter-disaster-recovery-acceptance --all-domains --remote
```

The drill writes a secret-free JSON receipt beneath
`target/adapter-disaster-recovery/`. The receipt binds both maintenance
operation identities and input hashes, the verified backup-manifest checksum,
the destroyed post-backup suffix, the exact contract bundle, startup
validation, the accepted four-subject inventory, the separately classified
Payload regression, and the reconciled adapter-observation digest. The backup
manifest is the frontier-bearing durable artifact; the receipt binds its
checksum rather than decoding storage-format bytes in application or operator
code. Recovery proves the declared lifecycle observation and does not promote any subject's evidence classification.
In particular, the MLflow and Woodpecker matrix results do not become upstream-
framework conformance through backup and restore.

An existing named backup is never silently replaced. A backup name is used
once: `backup create` of a name that a create receipt, a retirement or a
published backup directory already holds is refused before any receipt is
written, as the non-retryable `validation_failed` with the cause
`already_exists`. No retry of that name can succeed; choose a new name.

Every name refusal carries one value-free validation issue at the request's
`backup_name` (field 3) whose code names the cause: `already_exists` (create of
a name in use), `not_found` (restore or retire of a name with no published
backup) or `retired` (restore or retire of a consumed name). The CLI prints it
as `validation_failed: <code>`, and the JSON error carries it under
`details.issues`. Before 0.3.0 every name refusal carried `invalid_value`.

A database that was bootstrapped but has no contract deployed refuses every
offline-maintenance request (`backup create`, `backup restore`, archive
restore, `backup retire`, `storage scrub` and `backup operation`). The request
is authenticated first: an unknown credential, or no credential at all, gets
`unauthenticated` and learns nothing about the contract. An authenticated
request is then refused, before any receipt, read or authorization, as the
non-retryable `contract_mismatch` with no active contract version; the CLI
prints `contract_mismatch: no active contract; deploy one`. Nothing is
written. Deploy a contract, then repeat the
request. To restore a backup into a freshly bootstrapped server, deploy any
contract first, or restore into an empty target through recovery mode. Before
0.3.0 these requests answered the retryable `storage_unavailable`.

## Retire a Backup

Published immutable backups must not be deleted directly. Retire one exact
checked name through the authorized public surface:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  backup retire before-upgrade
```

Retirement requires the same global `AdministerCapabilities` authority as
create and restore. The server resolves the backup's origin and exact
manifest: the succeeded create receipt that published it or, for a contract
migration's `pre-migration-<operation-id>` backup, the succeeded migration
receipt that names it. The client never submits a path. It then renames the complete
[closed backup inventory](#closed-backup-inventory) (the five fixed files and
any sealed journal extents) into an operation-private maintenance directory,
syncs both parents, deletes only those known regular files, and records
terminal success. Poll the returned operation ID with `backup operation` exactly as for
create and restore.

A retirement of a name with no succeeded create or succeeded migration, a
mistyped name, or a name already retired is refused before any receipt is
written, as the non-retryable `validation_failed` with the cause `not_found` or
`retired`. The database keeps serving; check the name. The
`pre-migration-<operation-id>` backup of a migration that is still running,
failed, rolled back or was aborted is refused as `not_found`; it becomes
retirable only once its migration has succeeded.

A retirement consumes its name only once it has moved the backup into its
private retirement stage. A retirement that failed closed before that, for
example while draining, leaves the backup published: `backup restore` of the
name still works and `backup retire` of it can be run again with a new
operation ID. `backup create` of the name stays refused, because the name is
in use.

A terminal retirement receipt is the only reason startup accepts a succeeded
create receipt whose published artifact is absent, and the only way a
`pre-migration-<operation-id>` backup is removed. Missing artifacts without
that exact receipt pair, symlinks, unknown files, manifest mismatches, and
ambiguous staged state fail readiness closed. Retired names remain permanently
consumed: neither create nor restore can silently reuse them.

Do not remove a backup directory or any file beneath `.maintenance` with
filesystem tools. Routine retention should invoke `backup retire` after a newer
backup has been fully validated. An interrupted retirement is recovered from
its durable phase and exact origin/manifest evidence on restart.

## Restore a Backup

Restore to a nonempty target requires the exact destructive confirmation:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  backup restore before-upgrade \
  --confirm-replace-current-database
```

The flag confirms destructive replacement only. It does not authenticate the
caller, grant authority, satisfy an approval, or prove the backup is safe.

On a ready database, a restore whose name holds no published backup (a
mistyped name, or one never created) or names a retired backup is refused
before any receipt is written and before the database drains, whether it is a
`backup restore` or an archive restore (`storage restore --archive`), as the non-retryable `validation_failed`
with the cause `not_found` or `retired`. Nothing durable records the refused request, and the
database keeps serving, taking backups and restarting. Check the name and
start a new restore. A restore receipt that failed closed before it resolved
a backup manifest binds no artifact, so startup accepts it whether or not a
backup of that name exists.

For a healthy current database, RiffDB authenticates and authorizes the caller
against the live database, then executes all restore staging, archive replay,
physical and semantic verification, and fresh staged bearer authentication and
authorization in private staging while ordinary read and write admission on the
live database remains open. If staging, verification, or staged authorization
fails before publication, the receipt records `failed_closed` and the live
database continues serving in `Ready` without interruption. Only after the
staged candidate is sealed and authorized does RiffDB close ordinary admission
for the bounded cutover barrier, drain in-flight requests, atomically swap the
verified target into place, and reopen; the target's command locators are
rows of its own database, so readiness never waits on locator construction. The current
authorization result cannot satisfy staged authorization.

For an empty, unreadable, or corrupt target, the restricted recovery path
pre-authorizes the caller against an immutable read-only snapshot before
copying or staging any backup files, then validates the staged backup and
re-authorizes against the staged database. Missing or unreadable backup names
without proven authority return the same `AuthorizationDenied` refusal as an
unauthorized credential. External RPC retries of an already-published or
terminal recovery receipt must also present a valid authorized credential.
When a live target database's capability table is still readable in recovery
mode, RiffDB enforces that live capability table first so credentials revoked
after a historic backup was taken cannot restore that backup. When live storage
is absent or unreadable (disaster recovery), authorization relies on the
backup's capability table evaluated against the daemon's current clock and
current `capability.keys` (so expired credentials and keys removed by key
rotation remain denied).

Ordinary self-contained restore verifies every immutable artifact checksum,
refuses private engine repair, checks physical engine integrity, recovers the
complete journal and required history, and validates bounded metadata roots,
active catalog, bootstrap lifecycle and allocators before staged authorization.
It then stamps and publishes the restored incarnation and performs a fresh,
receipt-bound bounded startup before readiness. Success proves authorized
materialization and bounded recoverability; it does not certify a complete
semantic scrub of every entity, audit, outcome or other population row.
Retained event-consumer leases are normalized to the restored incarnation
before readiness.
First access still validates each record and fails closed on corruption. The
ordinary background scrub runs after readiness and degrades Health on failure.
Operators requiring complete semantic assurance can request the existing
[offline scrub](operations/STARTUP-INTEGRITY.md#background-and-offline-scrubs).
Supported legacy formats that need migration retain complete validation.
Archive replay, follower bootstrap and promotion retain their complete proofs.
On eligible native empty-target restores, temporary history reads borrow the
original backup's verified read-only sealed-extent descriptors. The backup's
complete manifest and artifact inventory remain pinned and checked; each read
has an independent position and refuses changed identities, writes or links.
The primary, active journal and marker are still copied and synchronized.
Backups requiring an active-extent capacity conversion use complete copying
and history hydration before validation. An interrupted private conversion
cannot make the replacement ready or publish it; the original backup is unchanged.
Complete retained-history validation and the receipt-authorized RestoreAnchor
must remove every surviving source reference before temporary readers release.
Original backup files remain unchanged, and publication contains exactly the
three self-contained database artifacts. Publication rechecks every original
backup artifact and independently reads back all three transferred artifacts.
A Prepared or Published restart reacquires and fully validates the original
backup; a StartupConsumed restart recovers the actual target and its later
acknowledged writes. These checks do not grant readiness or replace startup
validation.
Complete startup and private offline validation inspect audit rows through the
same bounded dispatcher: at most four workers, 64 rows and 64 MiB of copied
input per batch, all on the original immutable validation snapshot. Every
worker joins before the page returns; findings retain physical row order.
There is no operator setting to suppress checks. Copying, hashing, physical
integrity and journal recovery still scale with retained data; the sustainable TicketDesk recovery-time gate
remains unqualified.

### Closed backup inventory

New backups contain five fixed regular files:

```text
database.redb
journal.riffextent
format.riffdb
format-fence.riffdb
manifest.riffdb
```

Retained journal history adds one regular file per sealed extent, named
`journal.sealed.<20-digit-generation>.riffextent`. The manifest bounds this
inventory and authenticates every sealed file in generation order. The five
fixed files remain required even when there are no sealed extents. Checkpoints
advance the active extent in place and the journal seals an extent only once
it is full, so a backup holds fewer, larger sealed files (up to about `304 MiB`
of frames each for the standard profile) and its active extent can carry
frames already checkpointed into the database. Physical reclamation retires
whole sealed extents, so pruned history in the newest sealed extent can stay
allocated until that extent is retired.

`format-fence.riffdb` is the permanent v1 fence marker every backup of this
release carries beside its v2 marker (CVT-013). Its bytes must equal this
release's fence exactly. Restore refuses a backup whose fence is missing or
belongs to another release as `unsupported_format` (remedy
`create_new_database`), and a fence that does not decode as corruption, before
it discovers, creates, locks, stages or replaces the target. A backup whose
`format.riffdb` marker decodes to a newer identity than the binary's (a
greater storage epoch, or the same epoch and a greater writer) is refused at
the same point as `unsupported_format` with remedy `use_newer_release`
(`ADR-0401`): restore it with the release that wrote it, or a later one.

The restore's terminal receipt records either refusal as the failure class
`unsupported_format` with the backup's retained identity, this binary's
identity and the action (`ADR-0404`). `backup operation`, and `backup restore`
when its answer is already terminal, exit 1 and print, in order:

```text
backup.operation: RDB-FORMAT-0101 unsupported_format: retained=alpha-3.1 binary=alpha-2.4 action=use_newer_release fix=run_the_newer_release_that_wrote_this_database
```

With `--output json` the domain error `unsupported_format` carries the same
fields under `error.details.format_refusal`, and
`GetOfflineMaintenanceOperation` returns the failure class
`OFFLINE_MAINTENANCE_FAILURE_CLASS_UNSUPPORTED_FORMAT` with a
`format_refusal` message. An earlier backup names `create_new_database` and
`create_a_new_database_with_this_release`. An archive restore
(`storage restore --archive`) whose backup carries a decoded identity of
another release reports the refusal the same way. Nothing was staged or
replaced and the server stays ready. `error.details` names the operation as
every maintenance result does, its `backup_name` and, for an archive restore,
`archive_restore.archive_name`; `format_refusal` carries only the identities,
the action and the fix token, never a path or stored value. A backup whose
markers do not decode carries no identity and keeps the class
`artifact_invalid`, as does a foreign marker or fence beside the restore
target: that is not the backup's identity.

In recovery mode the same restore, ordinary or from an archive, discloses
nothing about the backup's format until it is authorized by the same authority
as any recovery restore (above). When the live store is readable, its
capability table authorizes the request before the backup's markers are read.
The daemon reads them in any case, to log the refusal (below), but no reply
reflects them before authorization succeeds. An authorized request is refused with a durable
terminal receipt carrying its admission: the start response is the terminal
failed-closed operation with the class and `format_refusal`, the CLI exits 1
with the same line, a later `GetOfflineMaintenanceOperation` or
`riffdb backup operation` finds it, and recovery stays open: restore a backup
this release wrote. A request that no readable authority authorizes, including
when the only authority would be a backup this release cannot read, receives
exactly the `AuthorizationDenied` a missing backup name receives and writes
nothing to the data directory or the backup root. With operational logging on,
one `RDB-LOG-0004` record (`storage`, error) names the backup with `code`
`RDB-FORMAT-0101`, both identities, the action and the fix, at most once per
backup name and identity pair while the process runs.

An archive worker (`[[maintenance.archives]]` with `backup = ...`) whose backup
another release wrote stops extending that archive and changes nothing in it,
and one `RDB-LOG-0004` record names the archive with `code` `RDB-FORMAT-0101`,
`reason` `unsupported_format`, both identities, the action and the fix token.
Authenticated health reports the `archive` component `degraded` while the
database keeps serving. Point the archive at a backup this release wrote. See
[Storage format refusals](reference/ERRORS.md#restore-and-archive-format-refusals).

The manifest authenticates the redb checkpoint, the complete fixed-size
durability-journal extent, and the exact pre-open format marker as one unit. It
also declares the inclusive binary format range allowed to restore the
physical artifacts. Restore checks that range before discovering, creating,
locking, staging, or replacing the target. It then checks every artifact
checksum, the journal database identity and selected generation, an empty
suffix at the manifest checkpoint, and the marker identity/fixture binding.
Each retained sealed extent must also pass complete frame and footer validation.
An oversized footer is corruption: restore rejects it before allocating the
footer contents or publishing the target. The marker is published last, so
startup cannot mistake a partially published restore for current data.

Unknown files, an absent current artifact, a legacy manifest without a physical
range, stale or mixed identities, and checksum damage fail closed. Historical
two- and three-file backups remain decodable for inspection and recovery with
their source release; the current binary does not infer physical compatibility
from successful decoding. This release restores only its own backups: restore a
legacy artifact with its source release, and create a new database with this
release (`docs/compatibility.md`; there is no upgrade edge before 1.0).

The active extent reserves and physically zero-fills its fixed capacity before
the database becomes ready, so insufficient space for it fails during startup,
backup staging, or restore staging. The next journal (spare) extent is not
created at open or restore: it is zero-filled at runtime, in the background,
once the active extent is a quarter full, paced to finish before the extent
fills and rotates. Insufficient space for that runtime fill therefore surfaces
while the database serves: a failed background fill is retried, and a
rotation that still finds no spare refuses the one write that needed it, as
below; no acknowledged command is lost. Recovery
discards a partial or unused spare, so a restored or reopened database holds
only its active and sealed extents until it is written again. A rotation that
finds no spare creates one first; a failure there refuses that one admission
with a typed retryable error before any command is accepted, without fencing
the store.

The journal format is local recovery media. Replication and changelog records
continue to derive from published durable frontiers and do not copy journal
bytes.

## Interruption and Recovery

Receipts live beneath:

```text
<backup-root>/.maintenance/
```

This subtree is reserved and cannot be selected by a backup name. A receipt is
versioned, checksummed, bounded, atomically replaced, and parent-directory
synchronized. It is durable operational state, not database metadata or
application history, and it is not included in backup artifacts.

The external ledger also recognizes archive-only
receipt V3. It preserves the verified archive selection across retries, shares
the existing maintenance ownership and inventory limit, and retains an admitted
private replay stage for archive recovery. Private replay can stop at the receipt's
exact selected manifest after the archive advances; an explicitly empty selected
suffix remains empty. Ordinary create/restore V1 and retire
V2 receipt bytes are unchanged. Restart routes an unfinished V3 receipt through
its archive-specific recovery checks. Recognizing a receipt does not validate
or publish its replay stage.
For an interior command stop, storage can rebuild a separate private artifact
from the verified backup and checked command-prefix evidence after full original
replay. It retains the original archive selection separately from its actual
application/audit frontier. Ordinary source and follower opens refuse this
artifact. A separate validation owner now checks its exact construction bytes,
full structural/catalog evidence, reciprocal command graph and actual stopped
frontier. It can release one pinned snapshot for staged authentication and current
policy without local writes. Once every authorization reader closes, storage can
seal the validated cut and publish it through the matching durable Offline V3
receipt. Its recorded incarnation authorizes a fresh RestoreAnchor at the actual
stopped frontier; only then is the source journal created and the normal format
marker restored. Interrupted private stages rebuild from the receipt's original selection.
One storage preparation owner now covers an empty suffix, the exact backup
fence, earlier complete receipts and interior command cuts. It first validates
the entire selected original suffix, then rebuilds an earlier stop from the same
backup and selection. An explicit sequence stops at its first exact boundary;
last-archived retains the selected terminal administration frontier. Both paths
provide a validated immutable snapshot for staged authorization and use the
same receipt-authorized publication owner. The internal driver now drains an
admitted V3 receipt, resolves its existing owned archive from operator configuration,
and persists
its verified selection before replay, authorizes the validated immutable stage,
and records the actual frontier and incarnation before publication. Success
requires fresh source startup validation and complete authoritative state equality
with the retained stage. Before publication is durably recorded, credential-free
resumption requires exact staged/target bytes and the receipt-bound RestoreAnchor,
marker and empty journal. After publication is recorded, recovery permits engine
bookkeeping changes from interrupted startup, but requires the same lineage, RestoreAnchor and dual frontier, permits only
empty `DirtyActivation` receipts from those startups, and compares every
authoritative row against the retained published stage before success.
It cannot rebuild an unpublished stage without credentials.
The storage owner can publish a separately validated and sealed replay only against
matching durable Offline V3 evidence and its recorded incarnation. It creates an
empty source journal at the actual restored application/administration frontier,
validates the new source completely, and then uses the existing replacement and
parent-sync boundaries. Pre-receipt cleanup cannot delete an admitted V3 stage.
The shared staged-authorization check uses one immutable restored-state snapshot;
it can check replayed grants, expiry, approvals and revocations without local
follower authority writes.

### Archive restore integration status

A ready source server now accepts the distinct `RestoreArchivedBackup` RPC and
Rust-client `RestoreArchivedBackup` submission. The CLI uses the same service:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  storage restore before-upgrade --archive daily \
  --stop-at-sequence 42 --confirm-replace-current-database
```

The archive name resolves through [server configuration](configuration.md).
Omitting `--stop-at-sequence` selects the last archived frontier when the server
first verifies the archive. An explicit sequence must be positive and fall
within the verified backup and selected suffix. The operation freezes that
selection before replay, and a retry retains the operation ID, archive name,
stop choice and replacement confirmation. The client never falls back to an
ordinary restore when the archive RPC is unavailable.

Accepted and uncertain output contains the maintenance operation ID. Poll it
using `backup operation`; rerunning `storage restore` generates a new ID.
A backup name with no published backup, or a retired one, is refused before
any receipt or drain as `validation_failed` with the cause `not_found` or
`retired`, exactly as for `backup restore`; `backup operation` finds no
receipt for its operation ID. On a ready database, an archive name that no
archive of this database configures (a typo such as `--archive nightyl`) is
then refused the same way, as `validation_failed` with the cause `not_found`
at `archive_name`: no receipt is written and the database does not drain. A
database in recovery mode keeps its uniform staged-authorization denial for
an unconfigured archive name, so an unauthenticated caller learns nothing
about the configuration.
Archive status includes `archive_restore.archive_name`, the requested stop,
and, once resolved, `backup_application_frontier` and `restored_frontier`.
The latter has independent application and administration positions. An absent
frontier means unresolved; `before_first` means a known empty history. Ordinary
maintenance output is unchanged.

For an interrupted archive restore admitted against a readable current database,
restart accepts only the same archive restore operation ID and exact input.
That retry authenticates against the current database and rechecks current
restore policy before resuming. Ordinary commands, new maintenance operations,
and receipt observation remain unavailable on this restricted retry host. The
retained bearer must also pass staged authentication and policy before any
unpublished target replacement. A different archive, stop, confirmation, or
ordinary restore request cannot resume the receipt.

After complete publication, restart can recover without a bearer or archive
access. It must verify the receipt-bound stage, exact restored target and full
restored authority before readiness. A partially published target does not gain
this credential-free authority.

When the current database is unavailable, the restricted recovery host accepts
archive restore through the same distinct RPC. It verifies the full backup and
selected archive prefix, reconstructs and validates the private candidate, then
authenticates the bearer and checks restore policy against that restored state.
A new recovery attempt persists its exact selection and admission in V3 only
after those checks pass. Denial before admission leaves no receipt or target
replacement. Without a live authority, every failure before that staged
authorization is answered with the same `AuthorizationDenied` as an unknown
backup name: an unknown name, an unreadable or corrupt archive, a transient I/O
error and a replay failure alike, so the reply carries nothing that
distinguishes them. With operational logging on, one `RDB-LOG-0308` record
(`storage`, warn) names the backup, the archive and the masked fault class
(a closed name such as `artifact_unavailable`, `artifact_invalid`,
`storage_unavailable`, `validation_failed` or `internal_failure`, never a path) with `outcome`
`authorization_denied`, at most once per configured archive and class while the
process runs (every archive name no binding configures shares one bucket). Recovery offers no ordinary application operations, backup creation,
or receipt polling.

An interrupted restore with an unreadable target uses the same staged checks
and its original receipt selection. It cannot choose a newer archive head or
change a recorded incarnation. Complete publication evidence permits validation
without a bearer or archive access; incomplete publication requires the retained
backup and selected archive prefix plus fresh staged authorization. Receipt
editing is unsupported.

Archive replay can advance projection controls beyond the local projection rows
copied from the full backup. Before validating a replayed candidate, restore uses
the same catalog-validated projection rebuild as follower startup. It reconstructs
only derived rows and apply markers, keeps source controls and history unchanged,
and then runs the complete structural and catalog scrub. An earlier stop repeats
this process at its selected boundary; an interior command cut rebuilds its
physical predecessor before reconstructing the private command prefix.

Automatic collection is enabled by the optional `backup` name in a configured
archive entry; see [Named archive directories](configuration.md#named-archive-directories).
The collector starts from the verified backup fence or the last confirmed
archive frame, validates retained history, and writes outside command
acknowledgement. Transient sink unavailability keeps primary writes available,
fences online retention at the last confirmed archive sequence, reports the
authenticated health `archive` component `degraded` (never `authoritative_storage`),
and retries with bounded exponential backoff (1 s up to 60 s)
so collection resumes automatically when the sink returns. Permanent integrity
faults or a history gap already pruned from the source stop the collector;
monitor the redacted `riffdb-archive-v1` diagnostics and re-seed from a fresh
full backup after correcting a permanent gap. The live sink-loss acceptance case
withdraws the archive directory after confirmed collection, checks that primary
writes still succeed after the collector reports sink unavailability (degraded
backoff), then restores only the confirmed prefix after the directory is
returned. This proves write availability and prefix recovery for that failure;
acknowledgement latency is measured separately.

Filesystem archive files are immutable. The collector may publish `CURRENT`
as a checked hard link to the durable manifest, retaining the same selector
bytes and atomic rename; existing independent selector files remain readable.
Do not edit archive artifacts in place.

The Linux acceptance runner `./scripts/check-archive-cli` builds the production
CLI and runs both stop modes against a real daemon with verified TLS and automatic
collection. It checks the generated operation ID, terminal JSON frontiers,
restored application data and exact retry through the Rust client. These two
process tests are explicitly ignored by ordinary Cargo test runs because they
require the separate CLI binary; `ci-all` runs the dedicated runner.

The storage recovery matrix covers an archive sink refusing a frame and losing
confirmation after persisting it. In both Standard and Hardened profiles, the
source commits further commands before a process exit; repeated source recovery
retains them, while validated archive replay includes only the durable archive
prefix. The collector never reports its uncertain frame as confirmed.

Full CI at `71ae34a7` and the later sink-failure matrix checks passed;
the repository bundle at
`release/evidence/wp-749/verification-71ae34a7/README.md` records their exact scope.
The later combined implementation also passed full integration CI. The
same-binary archive comparison
completed twenty valid cells and found measurable archive overhead: write-only
median throughput fell 8.49% and request P95 rose 4.35%. The later isolated diagnostic
measured acknowledgement P99 at 88.35 ms off and 114.93 ms on. Checkpoint-coupled
journal durability is the named dominant mechanism, present without archive;
roughly 11.7 ms remained unattributed. The checkpoint-coupled journal durability
mitigation is complete, with its remaining shared tail accepted. After bounding
cursor tail walks, single-pass frame digest computation, and deferring archive
disk writes during background spare-extent zero-filling, the
post-mitigation direct pair
passes host, correctness, and acknowledgement-latency qualification (`+0.00%`
report P50/P95, raw P50 `+1.46%`, raw P95 `+0.94%`, raw P99 `+0.35%`, throughput
`-1.17%`, and zero terminal archive lag).
The full replication qualification campaign remains separate, so multi-node
replication paths still require their own campaign before production
disaster-recovery deployment.

An SDK or direct API caller supplies the maintenance operation ID. After a lost
response or process interruption, that caller retries the exact same start
request with the same operation ID. It must not choose a new ID merely because
the prior response was uncertain.

The CLI start commands generate an operation ID internally and cannot reissue a
start request with a caller-selected ID. An accepted or uncertain CLI result
includes the generated ID. Resolve it by polling:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  backup operation 01900000-0000-7000-8000-000000000000
```

Do not rerun `backup create`, `backup restore`, or `backup retire` to resolve CLI uncertainty;
that would generate a different operation identity. Startup validates all
receipts and reconciles incomplete work only from exact receipt, manifest,
inventory, and checksum evidence. It does not infer success from a partial
directory or an ambiguous filesystem result.

Unknown receipt versions, invalid checksums, impossible phase transitions, or
receipt/artifact mismatches fail readiness closed. Operator repair of receipt
bytes is unsupported.

## Restore Rewinds History

Restore preserves the `DatabaseId` stored in the backup. Destructive restore
still rewinds sequence allocators and can reuse destroyed sequence suffixes.

Every restore, of a backup or an archive, makes a new store with a new store
instance identity, so two restores of one backup are two stores. A replication
role state beside the target was written for the store the restore replaced
and is refused at the next start; after an in-place restore, set
`server.mode` to the node's intended role, then remove the role state (see
[One store per data directory](operations/STARTUP-INTEGRITY.md#one-store-per-data-directory)).

A contract-migration rollback is not a new store. It restores the backup that
the same migration took of the same store, so the store keeps its instance
identity and a role state beside it keeps binding it.

A durable `history_incarnation` fence now makes that rewind
detectable. The incarnation is a retained-metadata value bootstrapped to 1 and
bumped only on destructive restore. Backups carry the value when present;
responses that expose commit-sequence-derived positions include the current
incarnation. Sequence-anchored requests may send optional
`observed_history_incarnation`; when present and different from the current
value, the server rejects with `RDB-HISTORY-0101` before any storage work.

Detection residual risk: clients that omit `observed_history_incarnation` keep
working unvalidated and can still silently bind stale observations. Adopt the
field for any long-lived cursor, subscription, or sequence-derived assumption.

A backup may physically contain the source database's private clean-close
lifecycle record, but restore never treats that record as permission to skip
validation. Destructive restore changes the history incarnation; the copied
lifecycle is therefore stale and is
consumed or replaced as dirty before the restored database can activate
writers. A later graceful shutdown may produce a new clean record bound to the
restored incarnation. Copying backup artifacts or a database file cannot forge
clean eligibility.

Ordinary backup restore and staged-only backup recovery verify the copied
artifacts before the first private engine open and retain its native exclusion
through history hydration, complete physical verification and bounded readiness,
the existing storage/catalog/retained-metadata/bootstrap/allocator joins, and
fresh staged bearer authentication. Required native compatibility preparation
uses the existing transformations; formats requiring migration retain complete
validation afterward. Bounded readiness creates no complete semantic-scrub proof, checkpoint,
registry-completion witness or clean certificate.
No operational source writer or readiness capability is activated for that
authorization read. Every immutable reader must close before receipt-authorized
stamping. The ordinary maintenance controller retains that unique private engine
through the stamp and then closes it once. Its live preparation state cannot
publish. Direct closed-stage and archive workflows retain their existing close
protocols.

The receipt-authorized incarnation stamp verifies the complete primary, journal
and marker content seals under the same native custody and uses the existing
immediate two-phase metadata transaction. Its complete retained-history evidence
is bound to the same private engine and native mutation generation; stamping
checks transaction-current roots before consuming that evidence. Equal-watermark
retries reuse the same complete evidence while preserving every restored fencing
and tombstone check. A real watermark change discards it and requires fresh
physical and complete history validation. This grants no complete semantic-scrub
assurance or journal replay permission.

For current ordinary receipt-authorized restore, command values that survive
publication are hydrated first. Predecessor HISTORY receipts can remain in their
original verified copied extents through complete validation and authorization.
The canonical RestoreAnchor removes those references atomically. After checking
that no command or receipt stub survives and observing engine close, the owner
retires the original extents and verifies the renewed empty journal above the
configured target's extent generation. Original descriptors, content seals and
file/inventory continuity remain checked until retirement. Registry completion
alone cannot admit deferred history: all three native command locator tables
must already exist. Images requiring table preparation retain the complete path;
unsupported images refuse before authorization or publication. The owner then
binds a fresh full seal of the three publication artifacts.
Publication retains immutable-backup revalidation, target exclusion, full
artifact checks, marker-last rename and fresh post-publication startup. On Linux,
an eligible self-contained ordinary restore into an empty target on the same
filesystem transfers the three original sealed files instead of copying them
again. A bounded private publication intent records their original identities and
seals before any move. Full readback of all three transferred files precedes final
publication. Other restore states retain verified copying; an interrupted transfer
cannot switch to copying or silently rebuild the target from the backup.

During eligible ordinary materialization, the retained original-backup owner
performs the complete content check before first use. At native publication,
that same owner revalidates all original artifacts, including sealed history.
Bounded manifest-binding reads and continuity checks do not replace either full
boundary check. Without the actual retained owner, the complete original-backup
fallback check remains mandatory. Private artifact seals and independent
post-transfer readback are unchanged.

For an eligible fresh publication in the same process, the actual verified
immutable-backup and three-artifact owners now remain alive through startup
consumption. Original descriptors, full source seals and completed independent
transfer readback remain bound; exact file continuity and closed receipt/intent
inventories are checked again before consumption. The one bounded handoff admits
one consumer. A failed or abandoned retained owner cannot be replaced by a cold
owner within that handoff. An actual process restart reconstructs custody and
performs the complete cold checks.

Startup durably consumes that intent before opening the published native engine.
If startup is interrupted after consumption, recovery uses the actual published
database, performs ordinary native engine crash recovery when needed, and completes
current structural, journal and catalog validation before success. It cannot use
an obsolete pre-startup primary hash or a clean/checkpoint shortcut to admit changed
content. Private stages and a freshly transferred target still refuse engine repair.
The server keeps application admission fenced until the ordinary Succeeded receipt
is durable and matching intent removal and directory synchronization finish. A crash
after success can finish cleanup and normal startup, preserving subsequent writes.
A failed ownership or validation check preserves the immutable backup and actual
failure evidence. Existing timing gates and resource limits remain unchanged.

Private archive conversion, command-prefix reconstruction, archive validation,
promoted-backup validation and archive incarnation stamping also abort engine
repair requests. Private archive replay startup and projection preparation use
the same refusal policy; published follower crash recovery remains available.
A repaired private stage cannot gain publication authority from a subsequent
successful integrity check. Before incarnation stamping, the sealed owner also
rechecks its primary, journal, and format marker checksums; intended metadata
writes cannot replace the seal of a changed artifact. Stamping independently
refuses engine repair. Refusal leaves the immutable backup intact, and a retry
rebuilds the unpublished stage from that backup.

The private stage retains the native identities of its primary, journal, and
format marker through authorization, sealing, stamping, and publication.
Replacing any of these files with an identical copy still refuses the operation;
matching checksums alone cannot establish continuity. Archive recovery tracks
its intentional removal of the empty source journal, receipt-authorized creation
of the new RestoreAnchor journal, and rename of the retained marker explicitly.
Ordinary and archived backup restore use their owned private stages directly
for complete verification. Archive conversion, replay, projection rebuilding
and an interior command-prefix reconstruction retain the original native owner.
Their final immutable proof includes the complete physical, structural and
catalog checks; a private cut additionally proves its exact reconstruction
binding and reciprocal command graph. The server runs the ordinary startup
joins over that same proof before fresh bearer authentication. All authorization
readers must close before sealing. Journal absence and the original marker are
sealed alongside the primary; only the receipt-authorized journal creation and
marker restoration retire those bindings. The original incarnation transaction
is followed by a fresh complete source proof under continuous custody before
publication. A witnessed failure permanently invalidates that private candidate.
The complete rehearsal remains unqualified. Its saved-population primary-loss
restore gate passes; the scheduled-population 45-second release, final-source
CI and both measured campaigns remain outstanding. Backup preparation precedes deliberate
primary loss and remains separately visible, including its service interruption
and affected offered-work windows. Recovery retains one 60-second deadline from
primary loss through the first acknowledged write, exact replay and full state
reconciliation. Old combined-clock failures cannot be reclassified.
After the backup becomes durable, the campaign can continue reads while keeping
writes fenced at its included acknowledgement prefix. It pauses and drains those
readers after primary loss, charging that work to the same recovery deadline.
Original offers, queue and in-flight bounds, preparation interruption and read
progress remain part of the evidence; this adds no post-backup write-loss allowance.

The immutable backup artifact preserves the source bytes, including a matching
certificate. Private restore staging nevertheless drives the complete
structural and catalog-semantic streams through exact end before staged
authentication; it never uses those bytes to skip restore validation. Ordinary backup restore
consumes the complete native proof for authorization without an operational
startup open; copied clean or checkpoint state cannot replace that proof. Eligibility is a
property of the complete stopped database, journal, format marker, maintenance
state, and retained roots, not of certificate bytes alone. A complete stopped
lifecycle-unit copy preserves eligibility; a bare database-file copy does not
and takes complete validation. Another release's registry or internal format
is refused; maintenance replacement, retention hold or prune, and
history-incarnation rotation invalidate or fail closed. An offline integrity scrub deliberately preserves the bytes but
does not consume, refresh, or replace them.

A destructive restore removes every observation created after the restored
frontier: the full backup's included frontier for ordinary restore, or the
verified selected frontier for archive-suffix restore. The removed application
and administration sequence suffixes may later be reused for different records.
An idempotency key that existed only in the removed suffix may be accepted again.

After restore, discard all pre-restore:

- outcome, commit, provenance, event, outbox, projection, and audit locators
  beyond the restored frontier;
- idempotency assumptions about the removed suffix;
- pagination cursors, subscriptions, sessions, and process generations;
- read-after-sequence expectations beyond the restored frontier; and
- capability and authorization facts learned from the removed suffix.

Preserving `DatabaseId` does not make those observations valid. Archive-suffix
restore supports recovery at an exact commit sequence within its verified
coverage, and `RedbVerifiedArchiveBackup::resolve_archive_stop_at_timestamp`
resolves a wall-clock target timestamp (`Timestamp`) against a verified baseline
backup and bound `RedbArchiveRepository` into a deterministic
`ArchivePitrResolutionV1` (`stop_at_sequence` when an archive prefix applies, or
`None` when the target falls on the baseline backup fence and no archived commit
is `<= target`). Timestamp resolution refuses pre-fence targets, pre-first-commit
targets, and non-monotonic commit timestamps across the target boundary fail
closed (`ArchivePitrResolutionError`). Each confirmed archive frame also exposes
an `ArchiveFrameSummaryV1` (`RedbArchiveRepository::frame_summaries` and
`RedbArchiveRepository::set_confirmed_frame_observer`) with its monotonic sequence
and commit-timestamp range and SHA-256 digest for external object-store
replication hooks. Globally stable pre-restore locators, online backup, built-in
backup encryption, and a built-in remote object-store sink are not included in
`0.3.x`. The archive collector currently uses an operator-configured filesystem
directory.

### Promotion recovery evidence

Keep the private `<backup-root>/.maintenance/replication_promotion` ledger with
maintenance receipts and the configured database. Terminal failure retains any
frozen selection and refuses ordinary startup until an exact successful retry
has been completely reconciled under the current owner. Deleting this evidence
is not a recovery procedure. A V2 source always receives complete validation,
even after CLEAN; V1 clean-start behavior is unchanged. The experimental
[follower administration path](operations/FOLLOWER-ADMINISTRATION.md) describes
restricted pre-cutover retries and the required fresh source fence proof.

Private restore materialization retains the original primary, journal and
format-marker file identities before their first engine open. A same-byte
replacement of one of those files or its parent directory refuses the private
open. This identity check does not substitute for complete integrity validation.

Archive image validation preserves the immutable backup's exact history fence.
It performs complete physical, journal and structural/catalog verification
without appending ordinary source compatibility receipts before selected replay.
Ordinary backup restore retains its required source compatibility transformations.
The final receipt-stamped source proof closes without granting a second staged
authorization or source activation; fresh ordinary post-publication startup still
owns its existing compatibility and readiness checks.

## Offline storage compaction

After offline or online retention pruning deletes historical commit, event, and
outbox rows, the freed pages remain inside the `redb` file for internal reuse.
To compact those freed pages and lower the file's on-disk high-water mark while
`riffdbd` is stopped, run:

```bash
riffdb storage compact --database-path /var/lib/riffdb/database.redb
```

Compaction verifies the database format, journal rebase, retained V3 history,
and tombstone chain before and after running `redb::Database::compact()`,
compacts the derived sidecar when present, and reports `database_id`,
`bytes_before`, `bytes_after`, `reclaimed_bytes`, `compacted`,
`retention_watermark_sequence`, and `history_incarnation`.
