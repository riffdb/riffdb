# Startup Integrity and Clean Restarts

RiffDB chooses its startup-validation mode automatically. There is no flag,
configuration setting, API, or maintenance shortcut that can force the faster
mode or suppress complete validation.

An ordinary primary open synchronizes its parent directory after the engine file
exists and before returning a usable store. A failed directory sync refuses the
open. Reopening repeats this check, including when a previous attempt left a
valid file and format marker behind; journal creation is not required to make
the primary filename durable.

The changelog V3 substrate adds an internal first-activation transition.
An inactive database must complete structural and catalog validation before one
hardened transaction publishes the V3 registry and all required roots together.
The exclusive startup lease remains held through that proof join and the DIRTY
transition. A database already claiming the current V3 registry refuses missing
roots; deleting them cannot request legacy startup or a fresh activation. No
operator switch or application API controls this transition.

After a graceful shutdown, RiffDB writes a private clean-close lifecycle record
as the final authoritative database mutation. The record binds the database
identity and history incarnation, durable-format registry, exact application
and administration frontiers, selected journal header, fixed metadata roots,
active contract catalog, active query modules, and initial authority roots.
This release never reuses the record to skip startup validation: every start,
after a graceful shutdown or a crash, validates exactly as a dirty start does.
Before any writer, worker, maintenance task, or public service becomes active,
RiffDB durably replaces the record with its next dirty generation, so a crash
after readiness cannot leave clean evidence behind.

Whatever the lifecycle record holds (clean, dirty, missing, malformed, stale,
copied, or contradictory), it never selects a population walk. When the
current registry is admitted through a retained validated-prefix checkpoint or
an exact Completed binding, startup opens the storage engine, checks the
durable-format identity, recovers the complete journal suffix, validates the
bounded fixed metadata, catalog, and query-module roots, consumes the dirty
generation, and only then publishes readiness. This bounded path does not
enumerate entity, index, history, event, audit, provenance, projection, outbox,
or idempotency rows, and repeating it creates no command, event, outcome,
provenance, audit, projection, outbox, or allocator advance. The state that
recovery itself owns is capped at a compiled 64 MiB; exceeding the cap is a
typed internal-defect refusal, never a partial start. Without either the
checkpoint or the binding, startup runs complete validation before readiness.

An I/O failure during journal extent rotation fences writes until the database
reopens and recovers the acknowledged journal prefix.

Journal checkpoint transactions commit to `database.redb` using redb's two-phase
commit mode and open `database.redb` with quick-repair enabled, so restarting
after an abrupt stop does not require a storage-engine repair walk proportional
to database file size unless the engine's two-phase root slots themselves fail
validation and fall back to full repair.

At every journal checkpoint, asynchronous checkpoint installation, locator
builder completion, and graceful close, RiffDB atomically writes a checksummed
command-locator snapshot sidecar (`<db>.locator.riffsnapshot`) bound to the
database identity, history incarnation, record-registry digest, retention
watermark, and checkpointed frontiers. On a bounded clean or dirty start, when a
verified snapshot sidecar matches the open database's lineage and checkpointed
prefix `C`, startup loads the checkpointed segment directory from the sidecar,
folds only the uncheckpointed `COMMITS` suffix `(C, P]`, and publishes
`LocatorCapability::Complete` immediately at readiness. If the sidecar is
missing, truncated, checksum-invalid, or lineage-mismatched, startup logs the
fallback and starts the admitted background constructor to rebuild exact command
locators from `COMMITS` without failing readiness. Until the directory is
complete, operations that require it, including command writes and exact outcome
or provenance reads, return typed unavailable; they do not report an incomplete
lookup as absence. Bounded metadata reads remain available. The first dependent
request cannot trigger a synchronous history walk. A full startup completes the
directory for its exact source before handoff.

Native directory admission accounts for the decoded shapes and collections in a
command group before allocation. The existing 256-command group limit and native
memory ceilings remain unchanged. A legitimate group whose complete ownership
exceeds its available window still receives a typed capacity refusal.

Envelope decoders that reuse a canonicality buffer retain at most 64 KiB of
buffer capacity per thread between comparisons. A larger comparison releases
its oversized buffer before returning, including when the bytes are rejected.
This cache limit does not replace an operation's memory admission or increase
its allowance.

Before an ordinary authenticated request starts work on a live writer service,
the service checks the exact native source dependency. A complete source enters
the normal authorization and audit path immediately. A Pending source waits on
its admitted construction owner using the request's original deadline and
cancellation signal, without holding a writer lease. After completion, the
service verifies the current source and runs fresh authorization.

Exact command-directory construction is independent of standalone event-route
row decoding. Damaged routing rows still return typed corruption on routing
reads, while the public offline scrub can be admitted to report that damage.
Command-directory corruption and source traversal failures still refuse native
admission; no incomplete routing map can prove an empty result.

Only a request refused, cancelled or expired during this initial Pending phase,
before operation or audit work is accepted, can return without a durable service
audit row. Once work is admitted, the existing audit and failure-containment
rules apply. Invalid construction fails closed and affects authoritative health.
Daemon Ready, pre-bootstrap health, recovery-only authority and the recovery
timing limits retain their existing boundaries.

Online retention reports `awaiting_native_dependency` while its exact current
command directory is Pending. It admits no prune, prefix refresh, or dependent
observation work in that state, and rechecks through its existing cancellable
backoff. It never restarts construction to make retention progress. The native
writer checks the current source again under its lease before admitting a prune;
invalid construction and actual storage failures still stop the lane as
`refused`. A Pending hold does not count as retention progress.

A retained-history read can overlap checkpoint rotation and journal sealing.
RiffDB resolves the pinned generation across its existing journal names and makes
one bounded retry if the generation moves during lookup. It still verifies the
exact database, generation, frame position and content hash; malformed frames or
failed artifact custody checks refuse the read.

Restore normalizes retained event-consumer leases to the restored incarnation
before readiness. This metadata recovery can commit while command locators are
pending. It preserves the refusal of incomplete command lookups and requests
asynchronous construction for the committed successor.

Complete startup validation is still used when those bounded-recovery
preconditions do not hold: a database with neither a loadable validated-prefix
checkpoint nor an exact Completed registry binding, an inactive or incompatible
registry, or a follower start without a valid clean-close certificate. Pending
registry metadata provides no shortcut. A mismatch in a bound root fails
closed. None of these cases asks the operator to classify the preceding shutdown.

Complete native structural and catalog-semantic validation publishes the
private Completed registry binding through the sole ordered writer, atomically
with its prefix-completion receipt. It binds the exact database, history
incarnation and current registry. Partial validation, cancellation, migration,
a bounded restart and background refresh cannot create that witness. An
uncertain commit fences writes until normal recovery resolves it.

Restore advances the history incarnation. Copied completion and checkpoint
bindings cannot certify complete validation of that successor. An ordinary
self-contained restore instead binds fresh bounded readiness to its durable
restore receipt, verified backup, database identity, new incarnation and exact
application frontier. It checks private physical integrity and recovers the
complete journal before publication, then validates bounded roots and consumes
the dirty generation on reopen. It creates no complete scrub proof, checkpoint,
completion witness or clean certificate. Its first-access checks and background
scrub retain the assurance boundary below. Legacy migration, archive restore,
follower bootstrap and promotion retain their required complete validation.
The copied Completed binding still names the predecessor incarnation. A later
dirty restart without matching clean evidence or another eligible checkpoint
therefore uses complete validation under the existing startup rules. Bounded
restore does not silently renew that binding; a successful restore alone must
not be interpreted as a promise of bounded startup after every later crash.
When complete validation runs, it can replace the exact predecessor checkpoint
bytes with a new proof chain and publish its own completion binding in the same
durable receipt. An ordinary checkpoint refresh cannot perform that renewal.

Online retention still deletes the optional validated-prefix checkpoint in its
first prune step. Ordinary writes and prune preserve the Completed binding,
so its absence does not require another population walk. This binding proves
completed format/catalog validation; it grants no source-reclamation authority
or evidence that every current row is intact. First-access checks and the
complete rate-bounded background scrub remain required.

With sequence retention enabled, maintenance can independently rebuild the
deleted optional checkpoint from complete pinned structural, catalog, and
retained-history validation. Publication refuses a changed history binding and
yields to busy writers or unfinished checkpoints. It does not reuse the
invalidated proof or force a journal drain. See [retention configuration](../configuration.md)
for the maintenance bounds. The sustainable TicketDesk milestone separately
measures the first successful write after restart.

## One store per data directory

A data directory is the directory that holds a database file. It also holds
that store's runtime replication role,
`<data_dir>/replication-role-state-v1.json` (prefixed with the alias for a
named database other than `default`), which overrides the configured
`server.mode` after a promotion or switchover. Give each node its own data
directory. One `riffdbd` may keep several of its own databases in one data
directory, because their role states are keyed by distinct aliases; two
daemons may not.

Two checks enforce this before `riffdbd` writes anything, its logs included,
and again before an online inventory reload provisions an added database:

- **The data directory is owned.** `riffdbd` takes an exclusive advisory lock
  (`flock`) on each data directory and holds it while it serves a database
  there. The lock is on the directory itself and creates no file. The
  operating system releases it when the process ends, so a crash leaves
  nothing to remove. A second daemon whose database file is in a held
  directory exits with
  `RDB-CONFIG-0001: the data directory of database '<alias>' is owned by
  another riffdbd; ...`. A reload that adds such a database is rejected with
  reason `data_directory_in_use` and releases any lock it took. The lock is
  local to one host: on a network filesystem, `flock` may not exclude a
  daemon on another host, so never point two hosts at one data directory.
- **The role state is the store's.** Every store has an instance identity, a
  UUIDv7 assigned once when the store is made: when a database is created,
  when a follower bootstraps its store, and when a backup or archive is
  restored (each restore makes a new store). Promotion, demotion, switchover,
  online migration and a contract-migration rollback keep it (the rollback
  restores the backup the same migration took of the same store), and no
  backup, bootstrap transfer or replication stream carries it into another
  store. Every role state
  (schema `riffdb.replication.role-state/v2`; the file name is unchanged)
  records the database and the store instance it was written for. Under the
  lock, `riffdbd` reads each role state once, checks it, and only then applies
  it. It reads the store's identities without changing a byte of the store:
  the database from its journal header, its sealing extent (left by a crash
  during journal rotation) or its storage engine, and the instance identity
  from its storage engine. A store whose engine was not closed cleanly is read
  through an in-memory view, so its crash repair still happens at the store's
  own start. A role state written for another store, including another
  replica of the same database or the store a restored copy came from, is
  refused with
  `RDB-CONFIG-0001: the replication role state beside database '<alias>' was
  not written for that store; ...`; a reload reports
  `role_state_of_another_store`.
- **Role states and stores of an earlier build.** A role state of the earlier
  `riffdb.replication.role-state/v1` schema records no store instance, so it
  binds no store. It is refused as an invalid role state, with or without a
  store beside it, as is a role state whose store instance identity is
  missing or malformed:
  `RDB-CONFIG-0001: follower source configuration is invalid or incomplete`.
  A store whose replication follower record carries no instance identity,
  written by an earlier build, is refused as corrupt before it is opened for
  writing. This release upgrades neither: keep the earlier build for that
  store, or create a new database.
- **A role state without its store.** A follower role state with no store
  beside it is applied: the follower bootstraps a new store from its recorded
  source, which must serve the recorded database, and the new store takes the
  instance identity the role state records. A primary or demoted-standby
  role state with no store is refused with
  `RDB-CONFIG-0001: the replication role state beside database '<alias>'
  records a primary store that is not there; ...`, because starting would
  create a new database under it; a reload reports `role_state_without_store`.

Neither check has a flag, setting, or environment variable that bypasses it,
and a refusal changes nothing in the data directory. To recover, stop the
other daemon or give each daemon its own data directory. Remove a role state
only when it was copied in from another node or another database, or to start
a new database where a primary's store is gone; the role state a node wrote
for its own store is what keeps a promoted or demoted node in its role across
restarts. Before you remove one, set `server.mode` in the configuration to
the role the node should have: without its role state, a node starts in its
configured mode, so a promoted primary configured as a follower would start
as a follower again. A Helm `StatefulSet` gives each pod its own persistent
volume and therefore its own data directory. After an in-place restore, set
`server.mode` and then remove the role state beside the restored store: it was
written for the store the backup replaced.

Two cases have nothing to compare against. A follower role state copied into
an empty data directory still bootstraps a store under it. Copying a whole data
directory copies its store's instance identity with it, and the directory lock
excludes the copy only on one host. Never clone a data directory; make a new
node by bootstrapping a follower or restoring a backup.

## Assurance boundary

A clean or bounded dirty restart is a continuity proof, not a full database
scrub. It verifies the bounded roots needed to establish operational readiness
without walking every live or retained population row. Rows skipped by startup
retain their local envelope, checksum, canonical-key, schema, size, and
required relationship checks before they can affect authorization, execution,
output, delivery, projection, or mutation. Latent corruption unrelated to the
bounded roots can therefore be reported when the affected row is first
accessed.

Those checks validate RiffDB records and their relationships. Ordinary redb
reads do not verify every traversed engine page checksum. Bounded readiness
and the background semantic scrub therefore do not certify the entire physical
engine tree; explicit physical verification belongs to the offline scrub.

Databases created by this release carry the V3 authoritative state catalog.
Each restart that meets the preconditions above uses the bounded recovery
path, so a graceful restart and a crash restart pay the same bounded cost.
Before
readiness, RiffDB point-validates the database's source admission and, when it
is fenced, the referenced fence record and its exact receipt; a missing or
contradictory record refuses startup. The exhaustive search for a fence row
written outside any transaction belongs to the scrubs described below.

## Background and offline scrubs

Because no restart walks the population, exhaustive corruption discovery
happens in two places, both read-only: a background scrub after every start,
and an offline scrub an operator requests. Neither repairs, deletes, or hides
a row, and neither is an application, agent, or MCP operation.

After readiness, one server-owned background scrub reads the complete
structural and retained-history evidence through a least-authority reader at a
fixed rows-per-step rate. Authenticated health reports it as the
`storage_scrub` member, which holds exactly one state: `pending`, `running`,
`complete`, `failed`, or `cancelled`. Every process start begins at `pending`,
and shutdown cancels a running scrub. A failure records one incident ID in the
member and sets the `authoritative_storage` component to degraded, so aggregate
health reports `degraded` while service continues and the damaged rows keep
failing closed when accessed. A retained-history failure, such as a stray
fence row, instead withdraws authoritative readiness: every database this
release opens is catalog V3, whose primary admission makes source authority
depend on retained history, so the server reports `not_ready`. Health carries
no diagnostic text, row, key, count, path, or hash. The scrub has no rate,
schedule, scope, or suppression setting. It is one pass over the whole
database that keeps one core busy until it completes, so throughput just after
a start is lower until `storage_scrub` reports `complete`; benchmark windows
start only after that.

`riffdb storage scrub` requests the complete exact-end validation on demand. It
uses the same global `AdministerCapabilities` authorization and maintenance
receipt ledger as backup and restore. On a ready database, `storage scrub`
executes online over a pinned consistent snapshot without stopping ordinary
command or query admission or mutating the live database files; if corruption is
detected, it records `failed_closed` in the scrub receipt and transitions the
`storage_scrub` health member to `failed` with an incident ID while keeping
live admission open. When resuming an interrupted scrub at startup before
readiness, the server runs the offline scrub pass before reopening through
ordinary startup. The command
takes no arguments. It generates the operation ID and prints it; observe the
operation with `riffdb backup operation <maintenance-operation-id>`. Its phases
are `accepted`, `draining`, `offline`, `validating`, and then `succeeded` or
`failed_closed`. A scrub observation has kind `storage_scrub` and no backup
name.

Before the complete record walk, offline scrub captures one private verification
copy of the primary under exclusive original-file ownership and runs redb's
complete engine-integrity checker on it. The record walk uses that same copy
and reads the original native journals and retained extents. Neither pass
replays a journal or repairs the original. A repair callback, an unsuccessful
integrity result, source substitution, cancellation or unavailable capacity
refuses success. A journal suffix needing recovery must first pass ordinary
startup recovery; scrub cannot certify a partially materialized frontier.

Reserve additional local disk space for one fully allocated copy of the primary
file, plus filesystem overhead. The copy cannot grow beyond the captured primary
size; inability to allocate or verify within that capacity fails closed. The
verifier uses a private directory beside the primary, releases the copy after
success or ordinary failure, and reclaims its single recognized scratch artifact
after process exit. Unexpected files, symlinks, an original-file alias or
uncertain custody refuse cleanup and verification. No repaired copy is published.

A `validation_failed` scrub means the pass refused the database: incomplete,
contradictory, corrupt, or over-limit evidence all fail closed. The server
process then exits. Its next start opens the database through ordinary startup
with the terminal receipt retained, and the background scrub reports the same
defect. Keep the incident, and restore from a verified backup when directed. A
succeeded scrub creates no clean certificate, forces no readiness, and does not
suppress the next background scrub.

Only one maintenance operation of any kind may be incomplete at a time. If the
process stops during a scrub, the next start reruns the pass from its beginning
before ordinary startup; there is no resume point. Retrying the same operation
ID returns its stored observation, and reusing that ID for a backup, restore,
or retirement is refused as idempotency-key reuse. The scrub's receipt is a
bounded, checksummed version-4 maintenance receipt beside the other receipts in
the maintenance directory. Do not edit or delete lifecycle metadata or receipts
to simulate a scrub.

## Graceful shutdown

Configured columnar sources remain cold while the authoritative graph reaches
core readiness. Startup resolves their bounded checked registrations but does
not open or decode a generation artifact, build a snapshot, catch up, publish,
or checkpoint. Consequently a no-demand graceful close also performs no
columnar population work. The `projection` health component is degraded while
any registered columnar source remains cold or is activating; this derived
health signal does not withdraw authoritative storage, catalog, or command
readiness.

A command committed between row-recovery's head capture and its first replay
scan changes the recovery fence. Validation returns `FenceChanged` and leaves
projection rows and control unchanged. Corrupt storage evidence and a changed
continuation fence still fail validation.

History-dependent row projections need their complete authoritative input for
recovery. The current implementation can fail generation validation
after legitimate history pruning, and an empty restored sidecar cannot recreate
the missing prefix. Authoritative readiness and a successful write do not prove
projection recovery.

The first semantic projected read requests activation from the single
server-owned columnar worker and immediately receives the existing typed
`Building` result with no rows. Concurrent first reads coalesce onto that same
activation, and cancelling a requesting read does not cancel the shared worker
operation. There is no prewarm, eager-mode, activation, artifact-selection, or
validation-bypass setting in the CLI, configuration, SDKs, MCP, or transports.

Only the current selected generation becomes queryable after its complete
bounded validation. A corrupt, mismatched, stale, excessive, incompatible, or
unavailable selection fails closed and serves no rows; RiffDB never substitutes
another generation, layout, source, frontier, or authoritative scan. Repeated
requests do not create an artifact reopen loop. Correct the underlying storage
or selection problem and restart the process; a separately published vector
generation may also be admitted through its normal durable lifecycle. Do not
weaken freshness or emulate the query against authoritative rows.

Shutdown first stops admission and drains writers, workers, and the journal.
Native command-locator construction also closes admission for the actual engine,
cancels its queued work, and releases active construction sources before the
final mutation gate and clean-close record. Other databases keep their workers.
This drain has a fixed deadline of one second; failure leaves the barrier failed
and does not attempt CLEAN. Cancellation preserves incomplete locator status.
Already completed protected captures remain readable and charged until their
final references release.

The row-projection recovery and catch-up worker checks termination before each
bounded repository operation, including pages within authoritative replay. An
in-flight operation may finish; shutdown prevents the next operation. Interrupted
validation publishes no successful validation or replacement control state.
An integrity failure returned by an in-flight operation keeps its failure
classification when shutdown races it.

If the columnar worker is catching up, it observes the internal stop only after
finishing its current authoritative page of at most 64 commit records. It may
discard later unpublished in-memory columnar work at that boundary. Any safe
prefix published before the stop remains valid, but the stop itself does not
publish, notify, checkpoint, or advance the durable projection frontier.
There is no application, agent, configuration, or operator option for choosing
this behavior or changing its page size.

After restart, columnar state resumes from its last durable projection frontier
and replays the authoritative log idempotently. Projected reads can temporarily
return their existing typed building or lagging outcome until replay catches
up; this does not mean authoritative entity or commit data was lost. An
operator should retain the authoritative history required by the projection
and allow normal catch-up rather than editing projection files or weakening a
query's declared freshness policy.

After the durable journal-suffix barrier, RiffDB inspects the optional
validated-prefix checkpoint through fixed metadata and table cardinalities. It
never rebuilds, repairs, deletes, or rewrites that proof during shutdown. An
exact-current checkpoint and every companion proof row remain byte-identical;
an absent checkpoint remains absent, and stale or ineligible bytes remain
unchanged. Those states do not prevent a clean close because the lifecycle
certificate is independent evidence.

Shutdown finishes journal sealing already in progress and validates the empty
active journal, but does not preallocate a new spare extent for future writes.
Unused journal scratch is removed before the clean lifecycle record is written.

RiffDB then rereads the bounded lifecycle roots and writes the clean lifecycle
record with immediate durability as the final database mutation. Failure before
that commit leaves DIRTY; commit uncertainty is resolved on reopen as either the
complete prior DIRTY state or the complete CLEAN successor. A later dirty open
still verifies the retained prefix and exact suffix or performs complete
validation. Shutdown never moves that population work into the close path.

The internal shutdown receipt reports only a closed checkpoint disposition, a
closed lifecycle outcome, and three saturating stage durations. It contains no
database identity, path, frontier, generation, hash, key, value, row count, or
engine diagnostic.

Startup and shutdown durations are observations, not correctness deadlines or
comparative database benchmarks. Their cost depends on durability mode,
storage engine recovery, dataset shape, filesystem, and whether the preceding
close produced eligible clean evidence. The emitted lifecycle observations use
only closed stage names, bounded durations, success/failure state, and the
automatically selected startup mode. They contain no database path, identifier,
frontier, table population, hash, key, or application value, and none is an
accepted configuration or command input.

See also [Compatibility](../compatibility.md), [Backup and
Restore](../backup-restore.md), and [Troubleshooting](TROUBLESHOOTING.md).

## Command payload cache

Command lookup retains an immutable exact locator generation with each source
snapshot. Online pruning can remove current membership while an older pin keeps
its original directory and readable command bytes. A newer directory cannot
prove either presence or absence for that older snapshot.

Native locator ownership has a process-wide 512-MiB aggregate limit across all
databases and source constructors. Ordinary work may use 448 MiB; 64 MiB remains
reserved for maintenance and reclamation. At most 1,024 generation owners exist,
with one slot reserved for maintenance. Nodes, keys, manifests, descriptors,
construction scratch and queued retirement remain charged until physical release.
Cleanup yields after at most 256 ownership items. Capacity refusal happens before
durable submission and preserves protected pins. These are compiled limits,
with no tuning or bypass setting.

If private checkpoint rebase preparation encounters capacity pressure, the
completed checkpoint I/O and its admitted descriptor remain owned for a later
attempt. Releasing pressure lets that same checkpoint finish publication; it
does not require repeating the completed I/O or replacing retained reads.
Publication and invariant failures still fence writes.

Separately,
its disposable decoded payload cache is capped at 64 entries and a conservative
64 MiB ownership charge. Recovery scratch, the journal overlay and exact providers
retain their separate 64-MiB, 256-MiB and 1-GiB limits. Provider admission also
accounts for the native generations and source ownership it retains. Shared
engine caches are charged once at their actual configured capacity, with the
charge retained through final engine destruction. Derived snapshots retain the
engine that supplied their transaction; later sidecar creation cannot replace
an already captured empty read. Shared overlay buffers, tree nodes and journal
buffers likewise have one physical owner across retained snapshots. Ownership
includes allocation and control metadata; accounting for this metadata can
cause an earlier typed capacity refusal under the unchanged overlay limit.
Shared resolver, view and cached-root metadata remain charged through their last
physical owner, including tracked weak root allocations and queued retirement.
Admitting another provider for the same source reuses those shared charges.
These limits do not bound total database or
process memory. Startup construction
streams one admitted segment at a time. The payload
cache fills lazily from validated reads, so publication does not encode or
decode commands again to populate it.

Eviction can add an exact storage read and decode. Both cold and cached reads
validate against the caller's captured storage view; missing or corrupt evidence
is an error, never evidence that a committed command is absent. Follower
replacement retains the prior manifest and event membership needed to remove
old indexes even after payload eviction. These limits are internal and do not
add operator tuning or weaken recovery checks.

If a journal flush left an incomplete tail, recovery clears the discarded
suffix before reusing that extent position. A frame with a current footer
and a failed checksum still prevents startup.

## Complete-walk and bootstrap scale ceilings (v0.2.x)

Complete structural validation (background and offline scrubs) reconciles both
unique and non-unique secondary index rows bidirectionally against authoritative
entities and keeps cross-table reference sets in memory during a full walk,
which bounds practical single-pass complete walks to roughly 10 million
retained commands per database under standard host memory budgets. Configure
online history retention to keep the retained command window bounded;
disk-spilling complete validation is tracked as follow-up work.

Similarly, live follower bootstrap transfers stream the base snapshot in bounded
pages (up to 1,048,576 pages / 2^28 transferred rows within the 15-minute stream
budget) and verify the full transferred database before attachment; databases
exceeding those ceilings should seed new followers from a verified offline or
online full backup before attaching live changelog replication. See
[Follower Administration](FOLLOWER-ADMINISTRATION.md#operational-scale-ceilings-v02x).
