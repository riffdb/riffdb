# Contract migrations

RiffDB distinguishes a compatible contract successor from one that requires
existing authoritative rows or derived state to be checked or transformed.
The latter is `RequiresMigration`: the candidate is valid, but deployment does
not activate it without an exact migration artifact for the active parent.

The implementation compiles and locks Gate A additive, Gate B
structural, and Gate C key/ownership migration artifacts, checks and applies them through the public
administration service, and executes online four-phase catch-up migrations by default:
complete preflight, a zero-drain MVCC snapshot backup (`pre-migration-<operation-id>`),
bounded staged backfill, continuous changelog delta catch-up, projection generation
parity, and a sub-second atomic cutover with automatic post-publication rollback.
Operators may also explicitly opt into the drained offline path via `--offline`.
`riffdb migration plan` (`riffdb migrate plan`) remains a local read-only
inspection. The retained TicketDesk Gate-A, StructuralRows Gate-B, and
KeyOwnershipRows Gate-C fixtures freeze the additive, structural, and
key/ownership artifact boundaries.

## Semantic execution boundary

The catalog rechecks the exact parent, candidate, migration hash, direct
compatibility, and complete gate-specific proof before producing a validated plan.
Migration expressions run as pure row-local evaluations. Apply repeats the
whole read-only preflight before it constructs any mutation.

The commit-owned migration coordinator is the only first-party caller of the
stage mutation and cutover ports. It scans at most 256 rows per page and applies
at most 64 row/index transitions per atomic journal step. Every transition
rechecks the exact target, entity version, schema binding, canonical bytes, and
canonical row hash. Required projection generations are tied to the frozen
application frontier before final cutover.

Final validation still scans every row and validates the private stage and its
immutable history. The redb migration validator checks newly added unique constraints
with at most two entries per complete canonical unique prefix. Every row must
have exactly its independently derived owner, schema, partition and covered
values in the rebuilt index. Missing entries cannot hide duplicates. The
observation borrows the exclusive frozen stage and cannot survive a mutation
or restart; adapters without this observation retain independent full scans.
Preflight and cutover atomicity are unchanged.

Gate-A required-field transforms advance each changed entity version exactly
once and bind that post-image to the successor. Index-only and validation-only
work does not advance entity versions. Migration never assigns an application
commit sequence or rewrites command, outcome, event, provenance, idempotency,
outbox, or retained history bytes. Only successful final cutover assigns one
administration sequence in the reference model.

Every transformed row archives its exact displaced predecessor envelope under
the migration operation identity in the successor database. Startup accepts a
version transition without an application commit only when that archive row,
the permanent migration record, the migration hash, the predecessor chain tip,
and the successor schema binding all agree. Missing or inconsistent evidence
fails closed. These archives preserve historical continuity; they are not a
second writable entity store.

These semantics are not a hidden storage-edit API. The memory stage remains the
reference model. The redb implementation realizes the same sealed ports; only
the commit-owned coordinator can construct batches or cutover, and neither the
server recovery controller nor a storage adapter interprets migration IR.

## Online catch-up lifecycle and explicit offline mode

An accepted operation durably binds a UUIDv7 operation ID, canonical input
hash, exact parent/candidate/migration hashes, exact protected artifact files,
and restart-stable admission evidence. Same operation ID with different input
fails before any stage or drain work begins. The receipt uses a closed phase
graph and contains no row value, credential, token, or absolute path.

By default, contract migrations execute online across four resumable phases
while ordinary read and write admission on the target database remains `Ready`:

1. **`Snapshotting`** — Runs complete read-only preflight, reserves disk
   headroom, materializes and strictly verifies the immutable MVCC snapshot
   backup `pre-migration-<operation-id>` at `anchor_seq` with zero live writer
   drain, and pins changelog retention at `anchor_seq` until terminal cleanup.
2. **`Backfilling`** — Populates `<stage>.redb` from the snapshot in bounded
   pages (`<= 256` scanned rows, `<= 64` row/index mutations per atomic stage
   batch) while checkpointing `checked_rows` and `changed_rows` in the checksummed
   online receipt.
3. **`CatchingUp`** — Streams committed predecessor mutations `(anchor_seq, S_live]`
   from the durable V3 changelog into `<stage>.redb`, translating each
   authoritative post-image through the pure row-local migration IR and updating
   `delta_commits_applied` and `lag_commits`. If a newly committed predecessor
   row violates a successor constraint (`require`, narrowing conversion, or
   added uniqueness), the stage aborts fail-closed into `FailedClosed` while the
   live predecessor database continues serving uninterrupted.
4. **`CuttingOver`** — Once `lag_commits` converges within the cutover threshold,
   acquires the bounded `CutoverHoldGate` (`<= 4,096` queued waiters; a parked
   write waits at most the `3s` park ceiling before retryable
   `StorageUnavailable` until the cutover activates, then until it is released
   or its own request deadline passes), drains
   in-flight `v1` requests and quiesces every authoritative and background writer
   on the target database, folds the tiny final tail `(S_caught_up, S_freeze]`,
   verifies required projection generation parity, atomically swaps the stage
   into place, activates the candidate contract and multi-version serving window
   `[v_floor ..= v_active]`, and releases parked requests onto the successor
   schema without surfacing transient errors. When `CutoverHoldGate` begins holding,
   idle long-poll event pulls (`StreamEventConsumer`, `ConsumeEventStream`,
   `ConsumeContextualSubscription`, and `ReadEvents` with `maximum_wait > 0`) wake
   immediately so `StreamEventConsumer` releases its retiring-generation permit and
   rebinds across `CutoverHoldGate` onto the successor generation (while unary
   long-poll reads complete early with `wait_timed_out` / empty page) rather than
   holding a permit through a multi-second `maximum_wait` window. The catch-up
   worker hands its converged stage to the cutover open, so the hold starts
   with the stage open and its journal checkpointed. Each attempt has one hold
   deadline, described below; an attempt that cannot activate by it releases
   `CutoverHoldGate` back onto live `v1` and returns to `CatchingUp` with zero
   failed live requests, then tries again after a backoff.

### Cutover holds, deadlines and retries

Every cutover attempt, under local or quorum acknowledgement, has one hold
deadline: 1,450 ms after the gate starts parking writes, which is the 3 s park
ceiling less the 1,550 ms swap budget (`ADR-0380` Amendment 3). The drain of
admitted writes, the final replay, composing the cutover and, under quorum
acknowledgement, the wait for followers each stop at the deadline: the
deadline is checked before each replay batch of at most 64 commits, after
the replay, once the cutover is composed and before `Proposed` is written,
and before the predecessor is sealed for `Activating`. A step already
running when the deadline passes finishes first, so an attempt can end up
to one replay batch, or one compose, after it. The primary records
`Activating` only before the deadline, in the same critical section that
checks for a pause or abort. Until then the attempt ends cleanly: before
`Proposed` nothing is durable and the operation stays `CatchingUp`; from
`Proposed` it is withdrawn with reason `deadline`. Either way the parked
writes proceed on the predecessor. The attempt fails none of them; a parked
write still fails on its own request deadline or when the 4,096-waiter cap
is full, as at any other time.

Once `Activating` is durable the swap is committed and finishes. Parked
writes then wait for the successor instead of the park ceiling, so a swap
that runs past 3 s delays them and refuses none; a write whose own request
deadline passes while it waits gets the deadline outcome, over gRPC, on an
application session, and over HTTP and MCP ingress. A request's deadline is
taken once, on its arrival: time spent parked counts against it, and the
service call after the park gets only what is left.

Only a request that has authenticated against its database parks, and only
it takes an inbound request permit (`ADR-0380` Amendment 4). A request with
no credential, or one that fails to authenticate, is answered at once with
its usual refusal (`UNAUTHENTICATED`, the `riffdb.app.v1`
`AuthorizationDenied` envelope, or `401`) and holds neither a waiter slot nor
a permit, so anonymous requests cannot fill the gate or the 256 gRPC inbound
permits. A request that arrives while the swap has the predecessor's routes
down has nothing to authenticate against yet: it waits for the successor's
routes holding no server thread, permit or waiter slot, then authenticates
and is served. This also covers a gRPC migration status request whose route
is withdrawn after its first readiness check. If its deadline passes first,
or on a connection that has not
authenticated yet shortly before the connection's 15 s pre-authentication
limit (gRPC included), it is answered as retryable storage unavailability,
whatever its credential: HTTP `503` with code `storage_unavailable`, MCP
`503` without charging the pre-authentication rate limit, and gRPC
`UNAVAILABLE` (the `StorageUnavailable` envelope on `riffdb.app.v1`); a gRPC
request whose own deadline has passed gets the deadline outcome. A valid
credential is never refused with `401` for it. Any caller can therefore tell
by timing that a swap is in progress, and nothing more. `StreamChangelog`,
`PromoteFollower` and `DemotePrimaryToFollower`, which skip the gate,
authenticate first and wait the same way. A restore and the control-plane RPCs take their gate permit in their handler,
after authenticating or checking the member certificate; bootstrap
`CreateCapability` and credentialed `Health` take none. The 4,096-waiter cap bounds the authenticated requests
parked, and one refused by a full cap gets the same retryable answer. A process that stops at the commit point restarts
either `Proposed`, which start-up withdraws before the cutover is tried
again, or `Activating`, which start-up completes.

An attempt that ends at its deadline, by a follower's refusal or because the
predecessor moved past its tail is tried again after a backoff of 1 s,
doubling to 60 s. After ten such attempts in a row (about four minutes) the
migration pauses as `riffdb migrate pause` does: the stage is kept, the
predecessor keeps serving, and status shows `PAUSED` with `proposal_attempts`
and `last_withdrawal` naming the last cause. `proposal_attempts` counts only
the attempts that reached `Proposed`; an attempt that ended at its deadline
before `Proposed` wrote nothing and is not counted. A migration whose ten
attempts all ended that way therefore pauses with `proposal_attempts=0` and
`last_withdrawal=deadline`, and the CLI's progress line shows both. While
the attempts are still retrying, such endings are visible only as the
operation staying `CatchingUp` past convergence. `riffdb migrate resume` starts a
new count once the cause, typically a host too loaded to swap within the
hold, is addressed. The count is kept in memory and restarts with the
process. None of these bounds is configurable.

A CLI or SDK built before these status fields could carry
`proposal_attempts=0` with `last_withdrawal=deadline` refuses such a status
as inconsistent (`InconsistentFields`), because it required a withdrawal
reason to follow at least one proposed attempt. Upgrade the CLI and SDKs
with the server before a migration can pause this way; the server's answer
is unchanged for a migration whose attempts reached `Proposed`.

### Quorum cutover: `Proposed` and `Activating`

On a primary configured for quorum acknowledgement (`required_followers`
greater than zero) with registered followers, the cutover activates only once
the followers have durably prepared it (`ADR-0380`). After `CatchingUp`
converges, the primary waits until enough followers report their stage ready,
then:

- **`Proposed`** — the primary composes the cutover at its current tail `P`
  and waits up to the proposal deadline for followers to prepare it. Reads,
  read-only commands, status, pause, resume, abort and primary fence are
  answered throughout. Writes and event-consumer acknowledgements park on the
  gate; they complete on whichever generation survives, and fail only on their
  own deadline or the waiter cap. While a proposal is open, stream-open and
  stream-terminal audits are written ahead into the proposal sidecar and
  synced before the stream is answered. They commit after the proposal ends.
  If the sidecar is full (4,096 intents or 4 MiB), a new stream is refused
  retryably. Offline maintenance starts (backup, restore, scrub and the other
  offline operations) and `DemotePrimaryToFollower`, which the CLI switchover
  uses, are refused retryably with storage unavailable until the attempt
  withdraws or activates; retry them then. A primary fence commits with its own
  audit rows and ends the attempt: the node neither withdraws nor activates and
  keeps serving the predecessor. A fence request that is denied, fails or is
  cancelled before the fence starts performs no fence: its audit row is written
  ahead into the proposal sidecar like a stream audit, the caller gets its
  typed refusal, and the attempt goes on. A database with an active online migration is
  never hibernated.
- **`Activating`** — once the activation threshold `min(K + 1, |S|)` of
  followers has prepared the attempt, the primary records `Activating`, tells
  each open replication stream the attempt is held, swaps and serves the
  successor. The written-ahead audits commit after the cutover, once each.

The bounds are measured, not configured (`ADR-0380` decisions 2 and 11). A
follower counts as ready only while its acknowledged position trails the
primary's head by at most 400 changelog transactions and 8 MiB of frames.
The swap budget is 1,550 ms, so a proposal waits for followers at most until
the attempt's hold deadline, and never more than `quorum_ack_timeout_ms` from
the start of its wait.
The values and their measurements are in
`release/evidence/wp-958/cutover-write-park.json`. They were measured on a
development workstation and on the C3D bench profile (8 vCPU AMD EPYC 9B14,
network block storage).

An attempt that is not prepared by its deadline, that a follower refuses,
or that is interrupted by a pause, abort or restart, is withdrawn. The
withdrawal is a replicated record committed before the operation returns to
`CatchingUp`. The stage is kept, the predecessor keeps serving, and the
primary proposes again once followers are ready, after a backoff from 1 s to
60 s. No attempt that ended before `Activating` sent a held notice. A primary
restarted while `Proposed` commits the withdrawal and the
written-ahead audits as soon as its store opens, before any background writer
(consumer and outbox recovery, columnar projections, sagas, outbox delivery,
retention) starts and before it serves any request. If the store refuses the
withdrawal, start-up fails retryably with the graph-build class
`proposed_withdrawal` and nothing is served; the next start tries again.

`GetContractMigrationOperation` and `riffdb migrate status` report the
`proposed` and `activating` phases with `followers_stage_ready`,
`followers_prepared`, `followers_required` (zero without a follower quorum),
`proposal_attempts` and `last_withdrawal` (`deadline`, `prepare_refused`,
`paused`, `aborted`, `membership_change`, `restart` or `superseded`).
`membership_change` is reported only when a membership command withdrew the
attempt. `superseded` means the predecessor committed a transaction after the
proposal's tail that the proposal did not hold, so the attempt could no
longer activate. The CLI's progress
line prints them while a proposal is open, and whenever an attempt was
proposed or a cause is recorded, for example
`online_phase=proposed proposal_attempts=2 followers_stage_ready=1/1 followers_prepared=0/1 last_withdrawal=deadline`.

#### Follower preparation, counting sets, and failover across cutover

Under quorum acknowledgement, followers participate in every cutover proposal
before the primary activates:

1. **Stage readiness.** Once a follower's migration stage finishes backfill and
   replays every receipt through its acknowledged position, the follower
   reports `stage_ready_operation_id` on each replication stream open. The
   readiness report lives for twice the source's stream idle limit and is
   renewed on every stream open; readiness never counts as evidence that a
   cutover is held.
2. **Counting sets and threshold.** Under a control plane, each voter
   configuration in effect at the primary's epoch (excluding the primary;
   learners never count) forms a counting set `S` with activation threshold
   `T_S = min(K + 1, |S|)`, where `K` is the acknowledgement count carried by
   the primary's epoch designation. A `riffdb cluster policy` change while a
   proposal is open does not alter the active epoch's `K`. Without a control
   plane, the registered followers form the counting set with `K` from
   `quorum_ack_followers`. Under local acknowledgement or without replication,
   `Held(C)` is immediate and no proposal wait occurs.
3. **Follower trial apply and prepared marker.** On receiving a proposed
   cutover `C`, a follower verifies its stream epoch under the report lock,
   checks that its store and stage are at `C`'s exact predecessor `P`, trial-applies
   `C` against its stage without mutating the store, writes the durable
   prepared marker (`RDBOMPV1`), and reports `prepared_cutover` on its stream.
   If the stage is behind `P`, a later control-plane vote superseded the stream
   epoch, or trial apply fails, the follower reports a typed `prepare_refused`
   (logging `RDB-LOG-0315` and discarding a divergent stage) so the primary
   withdraws promptly.
4. **Activation and swap.** Once every counting set reaches `T_S` prepared or
   applied members under the primary's epoch, the primary durably writes
   `Activating`, delivers `cutover_held` on every open stream, and swaps its
   own stage to the successor. Each prepared follower that receives
   `cutover_held` (and passes the epoch vote check) commits `C` on its stage,
   renames and reopens the successor, replays projections, removes its marker,
   and acknowledges `C`.
5. **Membership and switchover races.** A proposal starts only when a single
   voter configuration is in effect with no barrier or learner promotion in
   flight. A voter-changing command (`member remove`, `member promote`,
   `member replace`) arriving while `Proposed` withdraws the proposal with
   reason `membership_change` before appending the membership change, and waits
   for the swap while `Activating`. `riffdb cluster switchover` (and
   `DemotePrimaryToFollower`) returns a retryable `StorageUnavailable` while
   `Proposed` and waits for the swap to complete first while `Activating`.
6. **Ranked election, prepared designee, and silent nodes.** A prepared voter's
   frontier ranks above an unprepared voter at `P` and below any node holding a
   real transaction at `P + 1` (newer attempt outranks older). A designated
   primary that ranks prepared commits `C` from its marker (or sidecar on a
   `Continue` re-designation of the proposing primary) during the designation
   drain and serves the successor; a deposed primary discards its source stage,
   sidecar, and proposal receipt and re-attaches cleanly. A node whose store
   holds `C` while its marker is still present answers no application request
   (reads included) until `Held(C)` is known via a held notice or primary
   quorum (`min(K, |S|)` members). If a newly designated primary's lineage
   lacks `C`, the silent node logs `RDB-LOG-0316` (`unheld_cutover_abandoned`),
   truncates its suffix from `P` via the sibling-store path (or re-bootstraps
   without a control plane), and removes the abandoned marker.
7. **Direct-fence accepted-loss promotion (without a control plane).** The
   fenced primary's evidence (`PrimaryFenceSourceEvidenceV2`) records its
   latest held cutover. Promoting a follower that has neither applied nor
   prepared that cutover is refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED`
   unless `--accept-cutover-loss <operation-id>` explicitly names it on
   `riffdb follower promote` or `riffdb follower failover`. The dropped cutover
   is recorded in the promotion receipt, promotion audit, and `RDB-LOG-0306`.

When a successor contract retains forward command shims for predecessor client
versions, deployed `v1` and `v2` application instances serve concurrently across
cutover. Adding an enum variant (`AddedEnumVariant`, `RequiresExplicitVersion`)
preserves `[v_floor ..= v_active]` without a migration: older clients continue
reading and mutating shared variants as well as queries that do not project the
expanded enum field, while any `v_old` query, initial watch, event consumer,
outcome lookup, or shimmed command that encounters a newly added variant absent
from `v_old`'s closed enum schema fails closed with typed `ContractMismatch`
(`RDB-CONTRACT-0101`, `RefreshContract`)—and an already-streaming `v_old` live
query terminates cleanly with `DEFINITION_CHANGED`—without fencing authoritative
readiness. If a migration intentionally retires a command or narrows the supported
client floor below `v_parent`, `riffdb.toml` must acknowledge that boundary
under `[breaking_client_cutover]`:

```toml
[breaking_client_cutover]
target_version = 3
min_client_version = 3
reason = "all v1/v2 workers drained prior to v3 cutover"
```

### Serving predecessor clients during a rollout

After cutover the database retains each predecessor contract bundle in the
serving window `[v_floor ..= v_active]`. A command from a client pinned to a
retained version `v_old < v_active` is dispatched by that version: the server
runs `v_old`'s own compiled command plan and attaches a compiler-synthesized
forward command shim (`ForwardCommandShimV1`). The shim composes the
consecutive migration hops from `v_old` to `v_active` (at most seven) and lifts
every entity post-image the plan produces to `v_active`'s schema: fields the
successor added are filled as `null` or by the migration's `.riffm`
expressions, and the migration's `require` predicates are checked against each
lifted row, which refuses the command if one fails. The write commits under
the active schema binding, so a predecessor client never writes a
predecessor-shaped row. A command that names no version runs against
`v_active`; a client pinned to a version outside the window is refused with
`ContractMismatch`.

The window stays open until an operator closes it:
`riffdb contract retire-before <VERSION>` advances `v_floor` and fences every
version below it. Retire a version only after every client pinned to it has
drained.

To roll application instances from `v1` to `v2` without downtime:

1. Keep the `v1` instances and their `v1` lock and generated bindings running.
   A single `riffdb-driverd` can serve both versions of one database and role
   at once; see
   [serving several contract versions](../sdks/DRIVER-HOST.md#serving-several-contract-versions).
2. Keep the `v1` role credential unrevoked. `riffdb application deploy
   --replace-role-credential` revokes the predecessor capability once the
   successor credential is proven, which would stop every `v1` instance that
   still authenticates with it. Provision the `v2` credential from a separate
   deployment directory (`--deployment-dir`) and `--credential-output`, so the
   `v1` deployment state and credential are untouched.
3. Move traffic to `v2`, then drain the `v1` instances.
4. Revoke the `v1` credential with `riffdb capability revoke`, remove the `v1`
   target from the driver host, and run `riffdb contract retire-before 2`.

Passing `--offline` on `riffdb migrate up`, `riffdb migration apply`,
`riffdb application deploy`, or `riffdb push --migrate` explicitly selects the
drained offline execution path, which drains the selected database before
staging and rejects ordinary traffic on that database until reopen while
configured sibling databases continue serving.

Under quorum acknowledgement (or under a control plane), publishing an offline
successor does not open application admission immediately (`ADR-0380` decision
20). The operation remains in `ValidatingPublished` — including across primary
restarts — and refuses every application request (active contract, contract
version, discovery, reads, writes, exports, reimports, and new maintenance
starts) until `min(K, |S|)` members of every counting set `S` hold the cutover
under the primary's current leadership epoch. `StreamChangelog`, follower
bootstrap, control-plane RPCs, primary fencing (`DemotePrimaryToFollower`), and
`GetContractMigrationOperation` stay open so followers can receive and
acknowledge the cutover; once the quorum holds it, the primary transitions the
receipt to `Succeeded` and opens ordinary admission. No configuration or flag
bypasses this hold; under `Local` acknowledgement without a control plane, the
cutover activates immediately.

Followers receive an offline cutover directly over `StreamChangelog` as bounded
`ContractMigrationBatch` V3 changelog frames followed by
`ContractMigrationCutover`. While an offline migration journal row is not yet
`Complete`, a follower continues persisting and acknowledging frames while
retaining its last consistent predecessor read view and deferring projection
replay; once `ContractMigrationCutover` completes the journal, the follower
reloads the successor catalog, catches up derived projections, and publishes
the successor read view.

## Restart and rollback behavior

Startup reconciles the checksummed external receipt, protected artifacts,
backup manifest, sibling stage, published target, in-database journal, permanent
migration record, and predecessor-write retirement. It never guesses between
inconsistent evidence.

- Before publication, the predecessor remains authoritative. Recovery resumes
  the exact journaled stage or recreates it from the verified backup.
- At the publication boundary, recovery determines whether the exact
  predecessor or exact successor is installed and continues from that state.
- After publication, the successor is not ready until a fresh complete startup
  validation succeeds.
- If published validation fails, recovery restores and freshly validates the
  exact automatic backup before readiness, then records `FailedRolledBack`.
- A target, receipt, stage, backup, journal, retirement, or permanent-record
  combination outside the closed reconciliation table fails closed.

Migration maintenance owns only the selected database files. Database identity
checks and path confinement prevent a stage, backup, or receipt from being
rebound to a sibling database. Apply drains only the database selected by the
client's `--database` or client configuration. Other configured databases keep
serving, while one process-wide migration exclusion prevents a second check or
apply from starting concurrently.

## Status reads during long maintenance

`GetContractMigrationOperation` (`riffdb migration status`) reads the
migration's published receipt and artifacts directly. It waits for no lock a
maintenance task holds, so it answers while an online backup, a storage scrub
or a restore preparation runs on the same database, while a migration worker
changes the receipt, and while another operator call is queued behind them.

- Every receipt is published by writing a temporary file, syncing it and
  renaming it into place. A status read returns the receipt last published when
  it opened the file, never a partly written one. While the node keeps running,
  it never reports an earlier phase than a read that finished before it began.
- Contention with maintenance never makes a status read fail. It still
  returns the retryable `StorageUnavailable` when storage fails and during a
  promotion cutover (below). A receipt or artifact that fails its checks is
  reported as an integrity failure.
- A status read reports the phase last renamed into place, which can be ahead
  of what the server has made durable. After a node restart, a status can
  therefore report an earlier phase than one seen before the restart; the
  migration resumes from its durable receipt and moves forward again.
- A status read never removes or repairs anything. Unpublished temporary files
  are cleaned up only by the receipt's owner.

Repeating `ApplyContractMigration` or `CheckContractMigration` with an
operation ID whose receipt is published is answered from that receipt and its
artifacts, as `TERMINAL` or `ALREADY_ACCEPTED`, without waiting for a
maintenance task.

An online backup, storage scrub or restore preparation can report a terminal
phase while it still holds maintenance custody for its last directory sync and
release. A new migration start that meets such a finished task waits up to 2
seconds for its release. When several starts are waiting, one is admitted and
each of the others receives disposition `BUSY` with a `MaintenanceBusy` detail
naming the conflicting holder and its operation ID (the CLI renders domain
failure `maintenance_busy` with exit code `1`). A start whose wait runs past 2
seconds, a start that finds the server's few waiting places all taken, or a
start that conflicts with a nonterminal maintenance task, active migration,
role change, or startup/recovery receives the same `BUSY` response without
waiting. Poll the matching status operation until the holder is terminal, then
repeat the start. A start never waits for a maintenance task whose receipt is
not yet terminal.

During a promotion, the node is not serving the promoted routes until its
cutover and startup reconciliation finish. A status call on that node in that
window returns the retryable `StorageUnavailable` at once; retry it. After the
promotion completes, the same call reports migrations the node completed before
it was promoted.

The durable V1 compatibility vectors live under
`fixtures/migrations/durable/v1`. Protobuf schema hashes and record bounds live
under `fixtures/proto`. Run `./scripts/generate-migration-durable-fixtures
--check` after changing a receipt codec, migration table key, or migration
record encoding.

## Exact identity model

One application release has one canonical successor contract bundle. Each
supported predecessor gets a separate direct migration:

```text
exact parent bundle + .riffm source + canonical successor bundle
    -> canonical MigrationBundleV1
```

A supported parent must have the same lineage and a lower version. It does not
have to be the successor bundle's immediate compilation parent. This permits a
release to support several retained predecessor versions without chaining
migrations or producing several successor identities. Source version numbers
alone are insufficient: the lock pins both endpoint bundle hashes.

At most 32 parent migrations may be retained in one Application Source V3
through V7.
Every source path, parent artifact path, parent version, and generated
migration artifact path must be unique.

## Author a migration

Retain the canonical parent bundle before changing the contract. Add the
successor contract source, bump its version, and declare the exact parent and
migration source in `riffdb.application.json`:

```json
{
  "schema": "riffdb.application-source/v3",
  "contract": {
    "lineage": "TicketDesk",
    "source": "riffdb/contract.riff",
    "version": 2
  },
  "migrations": [
    {
      "parent_bundle": "retained/ticketdesk-v1.riffdb.contract.bundle",
      "source": "riffdb/migrations/ticketdesk-v1-to-v2.riffm"
    }
  ]
}
```

The abbreviated object above shows only migration-related members. Source V3
also requires all normal source members and a Python generation target. See
the canonical fixture at
`fixtures/application-manifests/ticketdesk-migration-v3.json`.

For a required field, provide one deterministic row-local expression:

```riffm
migration TicketDesk from 1 to 2 {
  transform Ticket {
    set normalized_priority = old.priority + 1
  }
}
```

Migration expressions may inspect constants and fields on `old`. They cannot
read another row, access the network or filesystem, observe wall-clock time,
or use ambient randomness. Input size, nesting, declarations, expressions,
steps, output bytes, and retained parents are bounded.

For these Gate A changes, the compiler derives the step and no handwritten
clause is needed:

- add an index to an existing entity;
- add a relationship or unique constraint to existing entities;
- add an entity or aggregate invariant over existing rows; and
- add a projection that must be rebuilt from the frozen frontier.

An empty body is valid when all necessary work is compiler-derived:

```riffm
migration TicketDesk from 1 to 2 {}
```

A successor that changes who holds authority or who can see rows must say so.
The `.riffm` file names each affected declaration with
`acknowledge role <Name>` or `acknowledge row_policy <Name>` when the
successor:

- removes, changes, or adds a `role`; or
- removes or changes a `row policy`, or adds one over an entity the parent
  already defines.

```riffm
migration TicketDesk from 1 to 2 {
  acknowledge role OperatorRole
  acknowledge row_policy TicketAccess
}
```

An added declaration is acknowledged like a changed one because roles and row
policies are bound by name: a grant or delegation issued against an earlier
declaration of that name applies to whatever the name means in the active
contract, and the first row policy on an entity makes every unbound reader of
that entity lose access. A row policy declared together with the new entity it
protects needs no acknowledgement.

Such a successor cannot be deployed directly; it needs a migration, even one
whose body holds only acknowledgements. A missing acknowledgement fails
compilation with a source-span diagnostic and fails migration admission. An
acknowledgement that names an unchanged or unknown declaration is refused as
unnecessary.

A successor that makes one of these changes is compiled as bundle format V27.
No other bundle is: version selection stays least-sufficient, so a contract
that changes no role or row policy keeps the bytes and identity it had.
Deployment recomputes the difference from the parent and refuses a successor
that makes such a change below V27 or whose compatibility report does not name
exactly the changed roles and row policies. For an edge whose successor is
V27, catalog load checks again instead of trusting what was stored:

- the successor's report must name exactly the recomputed `role:` and
  `row_policy:` findings; and
- a migrated edge must have retained its migration bundle, and that bundle
  must acknowledge each one.

An edge that fails either check does not load. Edges stored below V27 were
written before these findings existed and load as they always did. A stored
bundle is never re-versioned, so upgrading the server does not change which
rule an existing edge is held to.

Missing, duplicate, stale, or unnecessary proofs fail with bounded source-span
diagnostics.

An existing command keeps its inputs and outcome fields; a successor may add
only optional ones. Removing, renaming, or retyping an input or outcome field
with no migration clause that carries the change fails as `RDB-C031` at the
command's name in the successor contract, and the diagnostic's cause says
whether the inputs, the outcome fields, or the command's plan changed. A rename
is declared as `rename field CreateItem.title to name` (input) or
`rename field CreateItem.Created.item to record` (outcome field); any other
signature change retires the command (`retire command CreateItem`) and declares
the new signature under a new command name.

### Structural Gate B

A semantic rename keeps the original numeric stable ID only when the exact type
and semantic role remain unchanged. The predecessor name becomes a permanent
lineage alias and can never be allocated again. Use the fully qualified owner
for scoped identities:

```riffm
migration StructuralRows from 1 to 2 {
  rename entity Row to Record
  rename field Row.status to workflow_status
}
```

Renaming an entity, field, enum variant, command, event, outcome, or projection
uses the migration-aware successor compiler. Ordinary successor compilation
does not infer a rename and continues to reject stable-ID reuse. The generated
application lock pins the migration-aware successor, so lock checks and deploy
preview agree on one exact bundle identity.

Changing a field's type or meaning is a replacement, not a rename. The old
identity is tombstoned, the replacement receives a fresh field ID, and every
predecessor row is checked before staging begins:

```riffm
migration StructuralRows from 1 to 2 {
  transform Row {
    require old.value >= 0
    replace value with amount using checked_i64_to_u64
  }
}
```

The closed Gate-B conversion names are:

- `identity` and `wrap_optional`;
- `assert_unwrap_optional`;
- `checked_i64_to_u64` and `checked_u64_to_i64`;
- `decimal_exact`;
- `assert_bounded_narrow` for strings, bytes, and lists;
- `list_elements` for the closed element-conversion set; and
- `uuid_to_string` and `string_to_uuid` using lowercase hyphenated UUID text.

The complete migration fails preflight on a failed `require`, null optional
unwrap, integer overflow or sign error, inexact decimal rescale, bound
violation, invalid list element, or noncanonical UUID string. It never rounds,
truncates, clamps, substitutes a fallback, or skips a row.

`require` and `set` expressions follow the contract expression depth rule: a
leaf is one level, each operator adds one, parentheses add none, and the limit
is 32, so at most 31 comparisons can be joined with `&&`. A deeper expression is
refused with `RDB-S006` at the migration file's line and column.

Enum changes require one exhaustive mapping entry for every predecessor
variant. Mapping targets must exist in the successor enum:

```riffm
map enum WorkflowStatus {
  Open -> Open
  Closed -> Archived
}
```

`retire` logically removes an entity, command, event, outcome, enum variant, or
projection identity. Entity rows move to the migration archive; historical
bundles and committed events, outcomes, provenance, and idempotency evidence
remain byte-exact. Retiring a command or entity also closes its owned identity
tree. There is no physical purge. A replacement projection uses a fresh
projection identity; retire the old projection and let the compiler derive the
new projection rebuild through the frozen frontier.

```riffm
migration Surface from 4 to 5 {
  retire command LegacyWrite
  retire projection OldTotals
}
```

Gate C supports primary-key replacement, rekeying, repartitioning,
aggregate-membership changes, relationship-target changes, and conflict-domain
changes. A rekey supplies every successor primary-key component as a row-local
expression over the complete predecessor row:

```riffm
migration Accounts from 2 to 3 {
  transform Account {
    set region = "global"
    rekey (old.tenant_id, "global", old.account_id)
  }
  acknowledge repartition Accounts
  acknowledge conflict Accounts
}
```

The compiler derives all affected authoritative indexes, relationships,
uniqueness checks, aggregate ownership, partition materialization, and conflict
meaning from the exact parent and successor. An acknowledgement authorizes only
the corresponding compiler-derived aggregate change; it cannot supply a key or
override the candidate schema.

Preflight evaluates every row before backup, proves complete successor-target
uniqueness, resolves relationships against the complete candidate target set,
and validates successor unique prefixes. A target already occupied in the
predecessor keyspace fails closed, even when another row would later vacate it.
Consequently Gate C does not support key swaps or predecessor-occupied rekey
chains; those require a future two-phase key namespace rather than inferred
ordering. Each admitted move archives the exact old target and row, advances the
entity version once, removes every old index suffix, and installs the successor
row and complete index set in the same journaled stage transaction. The private
stage remains invisible until final validation and cutover retire predecessor
writes.

## Lock and inspect

For a successor, lock creation asks the selected server for an authorized,
read-only parent-aware candidate preview. It then compiles every declared
migration locally and writes Application Lock V4 through V8 plus generated migration
bundles:

```bash
riffdb --config "$HOME/.config/riffdb/client.toml" \
  application lock --write
riffdb application lock --check
riffdb --output json migration plan \
  --application riffdb.application.json \
  --lock riffdb.application.lock.json
```

The plan reports the canonical successor, each supported parent and source
hash, migration bundle identity, stable step categories, step count, and fixed
resource bounds. Planning rechecks every locked file and fails on drift. It
does not contact storage or mutate a database.

Application Lock V4 through V8 pin the normal generated artifacts, canonical successor
bundle, exact `.riffm` source hash, retained parent bundle version and hash,
and generated `MigrationBundleV1` hash. Do not edit generated bundles or lock
identities by hand.

Contract migrations are operator-only. They are not generated as application
commands, application-role permissions, MCP tools, or MCP resources.

## Authorize a migration operator

Migration authority is a dedicated global, database/environment-bound, exact
lineage permission. Deploy, backup, restore, capability administration, MCP,
and application-role authority do not imply it. Create a separate short-lived
operator capability through an existing capability administrator:

```json
{
  "principal_id": "migration-operator",
  "actor_kind": "human",
  "requested_lifetime_seconds": 3600,
  "audiences": ["riffdb-grpc-loopback"],
  "grant": {
    "tenant_scope": { "type": "global" },
    "partition_scope": { "type": "all" },
    "permissions": [
      { "type": "migrate_contract", "contract_lineage": "TicketDesk" }
    ],
    "field_visibility": [],
    "max_scan_rows": 1,
    "approval_required": []
  }
}
```

```bash
riffdb --database ticketdesk \
  --credential-file "$HOME/.config/riffdb/operator.credential" \
  capability create \
  --request migration-operator.json \
  --credential-output "$HOME/.config/riffdb/migration.credential"
```

Adding `"migrate_contract"` to `approval_required` denies migration until an
approval integration can satisfy that obligation. `0.2.x` does not include a
built-in external approval integration, so leave it absent for an intentionally
authorized local operator. Retain the returned capability ID so it can be
revoked.

## Unified push, online controls, and explicit apply

For database-shaped projects (`riffdb.toml`), `riffdb push --migrate` (and
`riffdb application deploy --migrate`) runs the complete online catch-up
migration through cutover and immediately installs the successor `QueryModule`s,
`ReactiveModule`s, and requested role bindings in one command:

```bash
riffdb push --migrate --accept-lock "$proposed_lock_hash"
riffdb migrate status
```

Because `riffdb push --migrate` performs both contract migration and module/role
deployment under a single credential, its capability must carry
`migrate_contract` alongside the deployment permissions (`deploy_contract`,
`read_contract`, and `administer_capabilities` when provisioning roles).
When separating duties with the `migrate_contract`-only `migration.credential`
shown above, pass `--migration-credential-file` to `riffdb push --migrate` (or
`riffdb application deploy --migrate`) so the migration credential governs only
the migration preflight, apply, and progress RPCs while `--credential-file`
governs contract activation, module deployment, and role binding:

```bash
riffdb --credential-file "$HOME/.config/riffdb/operator.credential" \
  push --accept-lock "$proposed_lock_hash" \
  --migrate \
  --migration-credential-file "$HOME/.config/riffdb/migration.credential"
```

You can also run the cutover and module deployment in two explicit steps:

```bash
riffdb --credential-file "$HOME/.config/riffdb/migration.credential" migrate up
riffdb --credential-file "$HOME/.config/riffdb/operator.credential" push --accept-lock "$proposed_lock_hash"
```

To run and control the migration step independently from a project workspace:

```bash
riffdb migrate plan
riffdb migrate up --detach
riffdb migrate status
riffdb migrate pause
riffdb migrate resume
riffdb migrate up --operation-id "$apply_operation_uuidv7"
```

`riffdb migrate up` waits through cutover by default (`--wait`) and streams
bounded phase, row-count, and changelog-lag progress lines; `--detach` returns
as soon as the online operation is durably accepted. Before `CuttingOver`,
operators holding `MigrateContract` authority may `pause`, `resume`, or `abort`
an active online migration (`riffdb migrate abort` cleanly removes
`<stage>.redb` and releases the changelog retention hold while leaving the
`pre-migration-<operation-id>` backup intact and keeping live traffic
uninterrupted).

The `pre-migration-<operation-id>` backup is an ordinary published backup.
Once its migration has succeeded, `riffdb backup retire
pre-migration-<operation-id>` retires it like any other backup; afterwards its
restore and a second retire are refused as `retired`. The backup of a
migration that has not succeeded cannot be retired. See
[Retire a Backup](../backup-restore.md#retire-a-backup).

`riffdb push --migrate`, `riffdb application deploy --migrate`, and
`riffdb migrate up` check the migration before they apply it. When the check
does not succeed, the command applies nothing, exits `1`, and reports
`ok: false` (`migration_check_failed` in human output). The JSON error body is
the check operation (`kind: check`), whose `phase` and `failure` fields give
the outcome and the typed failure class, for example `phase: failed_closed`
and `failure: invalid_predecessor`. A standalone `riffdb migration check` still
reports the refused check as its successful result, with `phase:
failed_closed` and the same `failure` field.

`riffdb push --migrate` and `riffdb application deploy --migrate` skip the
migration step only when the lock names no migration. They never read a
locked migration they cannot use as "nothing to migrate": they deploy nothing,
exit `2`, and report `ok: false` with a typed `code` and `recovery_action`.

| `code` | Cause | `recovery_action` |
| --- | --- | --- |
| `deploy_migration_ambiguous` | The lock names more than one migration into the contract (for example from v1 and from v2). | `apply_exact_migration`: run `riffdb migration apply --confirm-apply <migration_hash>` for the migration whose parent is active, then deploy without `--migrate`. |
| `deploy_migration_unloadable` | The one locked migration, its parent bundle, or the candidate bundle cannot be read or no longer matches the lock. | `check_and_rewrite_lock`: run `riffdb application check`, then review and write the lock. |

For `riffdb application deploy`, a locked artifact that is already corrupt or
missing when the command starts fails the earlier exact-lock check instead, as
`application_lock_inexact`, and is likewise refused before anything is
deployed.

`pause` and `abort` first stop the background migration worker and wait up to
10 seconds for it. If the worker is in a step it cannot interrupt for that
long, the call returns the `busy` response (`MaintenanceBusy` naming
`CONTRACT_MIGRATION` and the migration's operation ID; CLI domain failure
`maintenance_busy`, exit code `1`) and the receipt is unchanged; the request is
not withdrawn. The worker records it when it next checks, so the operation
becomes `Paused` (and can be resumed) or `Aborted` without another call, and
repeating the call is safe. While such a request is pending, `resume` also
returns `busy` naming that migration; poll `migrate status` until the operation
is `Paused` before retrying `resume`. A pending `abort` is never withdrawn or
downgraded by a later `pause` or `resume`. The process-wide migration claim is
released only once the receipt is terminal, so a new migration start receives
`BUSY` naming that migration until an abort has actually been recorded.
`pause`, `resume`, and `abort` proceed without contending with an online
backup, online scrub, or online restore preparation; they return `busy` only
when a role change, startup/recovery, an offline maintenance loan, or an
unhonoured stop on the same migration conflicts.

An aborted operation ends with phase `FAILED_CLOSED`, online phase `ABORTED`
and failure class `OPERATOR_ABORTED` (`operator_aborted` in CLI output), which
no other outcome reports. When the operation had already published its
`pre-migration-<operation-id>` backup, the receipt names that retained backup
and its manifest hash, so `riffdb migrate status`, `riffdb migration status`
and the operation `riffdb migrate abort` returns all show which backup the
abort kept. An abort that lands before the backup is published names no
backup. The class is derived when the receipt is read and is never stored, so
an operation aborted by an earlier build reads the same way.

Direct manifest-driven callers can also invoke the low-level administration
verbs explicitly:

```bash
riffdb migration plan \
  --application riffdb.application.json \
  --lock riffdb.application.lock.json

riffdb --database ticketdesk \
  --credential-file "$HOME/.config/riffdb/migration.credential" \
  migration check \
  --operation-id "$check_operation_uuidv7" \
  --migration-hash "$migration_hash"

riffdb --database ticketdesk \
  --credential-file "$HOME/.config/riffdb/migration.credential" \
  migration apply \
  --operation-id "$apply_operation_uuidv7" \
  --confirm-apply "$migration_hash"

riffdb --database ticketdesk \
  --credential-file "$HOME/.config/riffdb/migration.credential" \
  migration status --operation-id "$apply_operation_uuidv7"
```

Add `--offline` to `migrate up`, `migration apply`, `application deploy`, or
`push --migrate` only when an explicit drained offline window is desired.

Responses contain only the closed phase/failure classes, bounded row and lag
counters, exact artifact hashes, and protected backup identity. The closed
failure classes, as the CLI prints them, are `artifact_mismatch`,
`invalid_predecessor`, `pending_admission`, `capacity_exhausted`,
`disk_unavailable`, `stage_corrupt`, `publication_uncertain`,
`published_validation_failed`, `rollback_failed` and `operator_aborted`; gRPC
reports the matching `CONTRACT_MIGRATION_FAILURE_CLASS_*` value. They never
contain row values, credentials, absolute paths, or internal error sources.
Same operation ID with different input fails before staging. A successful
repeat apply resolves as `already_applied` only when the permanent migration
edge and retained terminal receipt match exactly.

There remains no supported storage-level or manual file procedure for starting
a migration. TypeScript, Python, Go, Rust generated application clients, and MCP
expose no migration authority or operation; use the CLI, public gRPC
administration API, or the stable Rust operator client facade.
