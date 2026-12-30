# Follower registration and retirement

Operators can register and retire a follower through the primary's gRPC
`AdminService`, the Rust client, or `riffdb follower`. Both operations
use the shared application service and sole commit coordinator. They require a
current global `AdministerCapabilities` capability with all-partition scope.
Replication-stream permission alone is insufficient. Application roles,
row policies, tenant restrictions and unmet approval requirements refuse these
operations. They are not MCP tools.

Registration and the replication stream are available before contract
deployment: a primary that awaits its first deployment serves
`StreamChangelog`, so a follower can bootstrap from it before any contract is
deployed, and you do not need to deploy the first contract before you start a
follower. The primary checks its current database ID, history incarnation and
leadership epoch. Followers refuse both operations with the typed
follower-mode error.

## Create the replication capability

A follower authenticates to the primary with a dedicated replication capability:
the `replicate_changelog` permission under global tenant scope and all
partitions. Create it through an existing capability administrator on the
primary. A replication request file:

```json
{
  "principal_id": "follower-replicator",
  "actor_kind": "service",
  "requested_lifetime_seconds": 86400,
  "audiences": ["riffdb-grpc-loopback"],
  "grant": {
    "tenant_scope": { "type": "global" },
    "partition_scope": { "type": "all" },
    "permissions": [
      { "type": "replicate_changelog" }
    ],
    "field_visibility": [],
    "max_scan_rows": 100,
    "approval_required": []
  }
}
```

Use the primary's configured gRPC audience (`server.audience`) in place of the
default `riffdb-grpc-loopback`. Then create the capability and write its token
to the follower's protected credential file:

```bash
riffdb --config ./operator.toml --output json capability create \
  --request follower-replicator.json \
  --credential-output /etc/riffdb/follower-replication.credential
```

Name that file as `credential_file` in the follower's `replication_source`
block (see [follower mode](../configuration.md#follower-mode)). The permission
grants only the replication stream: it does not register or retire followers,
which need `AdministerCapabilities`. Retain the returned capability ID so you can
rotate or revoke it.

Use authenticated `riffdb server health` or `riffdb follower status` to read
the database ID, history incarnation, and leadership epoch observed on the
selected database. The database ID and epoch appear together when the server
can verify the local history.

## Register a follower

Use the exact source identity and the same nonzero opaque 16-byte hold ID that
the follower's replication configuration will use. Obtain the source identity
from the validated source configuration or authenticated replication
observation. The examples use placeholder source identity and protected
operator configuration; replace them with the intended source values.

```bash
riffdb --config ./operator.toml --output json follower register \
  --database-id 018f22a1-7b3c-7def-8123-456789abcdef \
  --history-incarnation 1 --leadership-epoch 1 \
  --hold-id 71717171717171717171717171717171 \
  --hold-budget-sequences 100000
```

The sequence budget must be positive. An optional `--expires-at-sequence N`
selects a positive **application commit sequence**, not a duration or wall-clock
deadline. Reaching the budget degrades health and continues to retain history.
A configured expiry first persists degradation; a later bounded coordinator
turn can commit its audited release. See [replication health](REMOTE-INGRESS.md#replication-health-and-statistics).

A new registration retains the source frontier while awaiting bootstrap. It
can also adopt an existing legacy follower hold without advancing that hold's
fence. Registration does not install a follower, start replication, or prove
that it has caught up.

Success returns `administration_sequence`, `registration_generation`, and
`status` (`applied` or `replayed`). CLI sequences are decimal strings. Keep the
registration generation for retirement. The generation identifies this
registration; it is not an application commit sequence or an authorization token.

## Retry and retire

An exact registration retry uses the same lineage, hold ID, budget and expiry.
Each submission uses a fresh request ID; the CLI creates one automatically.
The retry returns the original receipt. A changed
policy refuses. Retrying after retirement returns historical registration
evidence and does **not** recreate the hold. Use a fresh hold ID for a new
registration. Retired identities remain tombstones and count toward the
4096-entry source-hold bound.

Retire the exact generation returned by registration:

```bash
riffdb --config ./operator.toml --output json follower retire \
  --database-id 018f22a1-7b3c-7def-8123-456789abcdef \
  --history-incarnation 1 --leadership-epoch 1 \
  --hold-id 71717171717171717171717171717171 \
  --registration-generation 10
```

Replace `10` with the returned generation. Retirement releases this follower's
retention fence and matching bootstrap custody. Independent archive holds
remain. An exact retirement retry returns the original retirement receipt;
a stale generation refuses. A registration already released by configured
expiry cannot be reported as a successful explicit retirement.

On a node that hosts a control plane, the registration of a current
cluster member or learner is written by the control plane itself, under
the `riffdb-control-plane` service principal, and an operator retirement of
it refuses with `registration_conflict`; see
[Cluster Administration](CLUSTER-ADMINISTRATION.md#registrations).

The closed refusal results are `lineage_mismatch`, `registration_conflict`,
`registration_missing_or_stale`, `expiry_reached`, and `capacity_exhausted`.
Authentication, authorization, transport and uncertain-outcome errors use the
existing typed error surface. After an uncertain outcome, retry the identical
selection and policy with current authority. Changing identity would select a
different operation.

## Audit and operational limits

Started and terminal service audit records retain the exact lineage-scoped
follower target in `ServiceAuditRecordV3`. Success links the authoritative
registration or retirement receipt, including on replay. The hold, administration
record and V3 physical transaction commit atomically. Current authorization is
checked before admission, after capacity admission, and against transaction-
current facts before the coordinator commits.

Old audit generations retain their bytes. Use matching updated clients for the
new RPCs; see [compatibility](../compatibility.md). Automatic registry migration
is not provided. The fencing and promotion path below has recovery and under-load
proofs, a completed CI battery, and receipted replication acceptance evidence.

## Inspecting replication status

Operators can inspect the replication role, frontiers, lag sequences, and
registered follower count directly with `riffdb follower status`:

```bash
riffdb --config ./operator.toml --output json follower status
```

`riffdb follower status` queries the authenticated `Health` RPC and extracts the
`replication` component and `ReplicationStatistics` (`role`,
`history_incarnation`, `source_frontier`, `applied_frontier`,
`acknowledged_frontier`, `registered_followers`, `application_lag_sequences`,
`administration_lag_sequences`, `journal_application_lag_sequences`, and
`journal_administration_lag_sequences`).

Under the default `standard` commit profile (`redb_commit_profile = "standard"`),
a follower validates a received batch, syncs (`fdatasync`) it in its own
durability journal, and immediately sends its `ReplicationAcknowledgement` on
the open stream without waiting for a quiet window or redb materialization. It
then materializes the synced journal suffix into redb lazily through paced
in-place checkpoints (running immediately after at least 50 ms of idle time, on
explicit drain/promotion/shutdown, or once 4,096 transitions / 16 MiB of frames
accumulate, and otherwise spacing consecutive checkpoints by at most 50 ms
under sustained load):

- `acknowledged_frontier` reports the follower's synced journal tail;
  `journal_application_lag_sequences` and `journal_administration_lag_sequences`
  measure the sequence distance from the observed `source_frontier` to that
  journal tail (**journal lag**).
- `applied_frontier` reports the follower's materialized point in redb (the
  applied frontier served by `REP-004` reads and `Causal` waits);
  `application_lag_sequences` and `administration_lag_sequences` measure the
  sequence distance from the observed `source_frontier` to that materialized
  point (**read lag**).
- Under `redb_commit_profile = "hardened"`, a follower keeps no journal and
  commits each received batch directly into redb before acknowledging, so its
  journal lag and read lag coincide once acknowledged.

A Standard follower's durability journal shares the database file's directory
and adds an active extent plus a lazily prepared spare extent (about 256 MiB
under `extent_profile = "standard"`, or 16 MiB under `extent_profile = "compact"`).
Retired follower extents wholly at or below the materialized anchor are removed
immediately.

A follower whose source keeps refusing it keeps retrying. Once the refusals
have lasted 20 seconds it logs `RDB-LOG-0309` (`replication`, warning) naming
the refusal in `reason` (`transport_unavailable` for a source it cannot
reach, `unavailable` for a source that cannot serve replication yet, as
before its first contract deploy), and its `replication` health component
reads `degraded` until the source accepts it again, when it logs one
`RDB-LOG-0310`. A follower started before the primary's first deploy waits
unready, reports the refusal, and bootstraps once the deploy is published.
A bootstrapped follower whose credential the source refuses (a revoked
capability, or one without `replicate_changelog`) is not retried: it logs one
`RDB-LOG-0309` with `reason` `authorization_denied` and `retry` `false`, and
stops serving, health included, until it is restarted with a granted
credential. The same terminal fusion applies when a peer speaks a different
replication protocol revision or catalog version: the source refuses the
handshake immediately with `UNSUPPORTED_FORMAT` (or `UNSUPPORTED_CATALOG`)
after authorization, and a follower receiving a response of another protocol
revision fuses immediately with `RDB-LOG-0309` (`reason` `unsupported_format`
or `unsupported_catalog`, `retry` `false`, `fix`
`run_the_same_release_on_the_follower_and_its_source`), writing nothing during
bootstrap and stopping reads and healthy status if already bootstrapped.
See [troubleshooting](TROUBLESHOOTING.md#a-followers-source-keeps-refusing-it)
for every reason and its check.

Storage scrub is primary-only. A follower runs no background scrub, so its
`storage_scrub` health member stays `pending` for as long as it is a follower;
that is not a fault. `riffdb storage scrub` and every other maintenance start
on a follower is refused with the typed follower-mode error. Scrub the primary.

## Projection reads on a follower

A follower serves `QueryProjection` and `GetProjectionStatus` for every
projection in its active contract, with the same capability permissions
(`QueryProjection`, `ReadProjectionStatus`) as the primary. No follower
configuration is required. The follower stores its derived history-projection
generations and replay controls in its local rebuildable sidecar
(`<db>.derived`), bound to `(database_id, history_incarnation)`
(`ADR-0392`). A follower bootstrapped from a primary that has already run
retention pruning seeds its projections from the primary's replicated
authoritative V3 projection sources plus the retained commit tail, without
requiring pruned history.

Under the default `standard` commit profile, received frames synced in the
follower's journal are materialized by paced in-place checkpoints into
redb before projections replay and before those commits are published to
readers, so follower reads never observe an unmaterialized frame. Derived
projection replay runs asynchronously behind commit materialization, and
replication acknowledgement is decoupled from derived projection replay (except
where a contract migration cutover barrier requires prepared derived state).
When replay is caught up to the materialized `applied_frontier` `N`,
`GetProjectionStatus` reports `Ready` at frontier `N` and `QueryProjection`
with `required_sequence` at or below `N` answers `Ready` at `N` with the rows
the primary serves at sequence `N`. While replay is catching up,
`GetProjectionStatus` reports `Lagging` at the published projection frontier,
and `QueryProjection` with a larger `required_sequence` waits for
materialization and replay within the request's `wait_nanos` before returning
`WaitTimedOut` with the current published frontier. If a replicated retention
prune advances past a follower projection's published frontier, the follower
automatically rolls over to the replicated authoritative source and replays the
retained tail, surviving subsequent restarts without losing columnar or vector
projection reads. The follower's derived generation is its own, and it can
differ from the primary's.

## Primary fencing, promotion, and quorum durability

RiffDB exposes `riffdb follower fence-primary`, `riffdb follower promote`, and
`riffdb follower failover` through the same checked Rust client, gRPC service,
and policy owner, and supports deployment-configured quorum commit durability
(`[server.replication]`):

```toml
[server.replication]
commit_acknowledgement = "quorum"
quorum_ack_followers = 1
quorum_ack_timeout_ms = 5000
```

Automatic failover runs only over a Raft control plane (see
[Control-Plane Configuration](CONTROL-PLANE-CONFIGURATION.md)). The
hand-built election it replaces is removed: a `[server.replication]` section
that lists any `voters` refuses to start with `RDB-CONFIG-0001`, naming
`riffdb cluster init` and `riffdb cluster member add`, and one that sets
`auto_failover = true` without a control plane and
`commit_acknowledgement = "quorum"` refuses to start too. Without a control
plane, failover is the operator-driven fence and promotion below.

Once a control plane is configured, the acknowledgement mode and
`quorum_ack_followers` are cluster state, not node configuration: each
primary releases by the policy its own designation carries, whatever its
`[server.replication]` section says. A node whose section sets
`commit_acknowledgement` or `quorum_ack_followers` to anything other than
the replicated policy refuses to start with `RDB-CONFIG-0001`; set them to
the policy or remove them. `quorum_ack_timeout_ms` stays a node setting
(default 5000) and bounds each quorum release.

Each control-plane database owns an isolated `<alias>.control.redb` store
(up to `512` Raft databases may share one `riffdbd` cluster listener per
`ADR-0444`; see [Control-Plane Configuration](CONTROL-PLANE-CONFIGURATION.md)
and [Cluster Administration](CLUSTER-ADMINISTRATION.md)). A database with an
active control store beside it refuses to start without its control plane and
cannot be removed from a running multi-database inventory until cleanly retired
from its cluster (`riffdb cluster member remove`, renaming its control store to
`<alias>.control.redb.retired`). Never delete an active control store by hand.

`retire_follower` commits on the primary and then waits for the configured
quorum acknowledgement like any other administrative write. If the quorum is
unreachable, the retirement still commits locally on the primary, the call
returns `OutcomeUnknown` after `quorum_ack_timeout_ms`, and every exact retry
returns `OutcomeUnknown` again until enough followers acknowledge. The
retirement is not rolled back; the retry returns the original receipt once the
quorum is back.

- **Quorum Commit Durability (`commit_acknowledgement = "quorum"`):** The primary commits locally to the authoritative journal and holds external command outcome release until `quorum_ack_followers` distinct registered followers durably acknowledge the committed sequence. If the quorum barrier times out (`quorum_ack_timeout_ms`), `riffdbd` returns `OutcomeUnknown` so idempotent retry resolves the outcome safely.

- **How followers apply:** A follower makes the frames it receives durable
  in batches. After it receives a frame, it also takes the frames its
  connection has already delivered, never waiting for more, up to 32 frames
  whose total size and transitions fit the limits of one frame, and never
  more than bring the frames awaiting acknowledgement to 32. It checks
  every frame in order and makes the batch durable in one storage
  transaction, which also records the follower's local acknowledged
  position, so a batch costs one flush. If any frame fails a check, nothing
  of the batch is applied, and the follower resumes from its durable
  position on a new stream. A frame that carries an online-migration
  prepare, abort or cutover, a leadership-epoch step, the first frame after
  a new attachment, and the first frame of a different leadership epoch are
  each applied on their own; a frame repeating the durable position is
  refused. An online-migration cutover records the acknowledged position in
  its own commit. A frame that the follower's persisted vote refuses
  ends the batch: the frames before it are made durable first. Readers,
  causal reads and acknowledgements see a batch only once all of it is
  durable. With no backlog every frame is a batch of one; under backlog the
  follower's flushes grow with its disk, not with the primary's commit rate.

- **How followers acknowledge:** A follower acknowledges on the
  replication stream it already has open. After it makes a frame durable, it
  acknowledges the latest durable point once 32 frames are waiting (a batch
  counts as its frames, so no acknowledgement covers more than 32) or the
  stream has been quiet for 20 ms, whatever the
  frame holds: application
  writes, administrative audit only, or the primary's own hold receipts. It
  does not reopen the stream to acknowledge, so one stream establishment (one
  `StreamChangelog` Started/Succeeded audit pair, or for a control-plane
  member's stream, which writes no audit, one `RDB-LOG-0313` record) carries
  every acknowledgement for the stream's life, and an answer whose only durable
  effect is audit is released like any other. A follower whose persisted
  vote is above the stream's epoch sends no acknowledgement. A follower
  that finished its bootstrap but has not attached yet, and whose vote moved
  above the bootstrap's epoch meanwhile, does not wait for the primary to
  reach its vote: it opens a tail stream, applies frames without
  acknowledging, and attaches at its durable point once it has applied the
  primary's step to an epoch its vote admits. The primary accepts that
  attachment at any point of its published history the bootstrap's fence
  leads to, and refuses one before the fence or off that history with
  `InvalidPosition`. Every open also
  acknowledges the follower's durable position: the primary checks that
  position without writing, returns the stream, and applies the position as
  the stream's first acknowledgement while frames flow. Delivery never waits
  for an acknowledgement, so a follower keeps applying new writes while the
  primary paces or retries one. A caught-up follower's acknowledgement stays
  foreground: the primary keeps its completed validation of retained history
  across application, saga and deployment writes, and repeats the paced
  validation only after a write to retained history itself (the changelog,
  follower holds, audit rows, or the lineage, catalog, registry or format
  metadata it is read under). An online-migration cutover report carried by
  an open counts once that first acknowledgement is applied, and a report
  from an earlier open never replaces a later open's. The check before the
  stream refuses an absent or retired registration, a point behind an
  attached follower's acknowledged position, or a registration no
  acknowledgement could attach (one still awaiting its bootstrap, unless
  the open is a switchover's re-attaching follower within the primary's
  retained history), with `InvalidPosition` and no frame. The check judges
  the open's point on the same published history its acknowledgement is
  judged on, including writes the primary has journaled but not yet
  checkpointed. When the
  first acknowledgement itself is refused, the stream has already been
  established: it closes with that typed refusal, possibly after some frames,
  and its `StreamChangelog` audit pair is Started/Succeeded, with the
  refusal counted in replication telemetry, where an open refused this way
  used to be audited Started/OutcomeUncertain. During an online-migration
  freeze an acknowledgement that cannot be validated read-only closes the
  stream `Unavailable`, as before.

- **How the primary counts acknowledgements and persists holds:** The primary counts an acknowledgement
  in memory once its read-only checks pass. The point must be on the
  published history, for an attached registration, and not above the
  follower's vote. Counting takes no writer turn, checkpoint or hold write.
  Quorum release counts only points this primary process received under
  its current leadership epoch. It never counts a persisted hold. After a
  primary restart, a failover or a `Fork` designation, no follower counts
  toward a release until it acknowledges again. Its stream's first
  acknowledgement does that on reopen. Replication health and lag report
  the in-memory point, falling back to the persisted hold.

  The persisted hold, which retention and offline prune read, follows the
  counted point lazily: at most once a second per follower, never above a
  point the follower acknowledged, and never by a checkpoint of its own.
  Under the default `Standard` commit profile the hold row is written
  inside a transaction that already writes the journal into the database
  (the background checkpoint, a barrier drain or a direct write's drain)
  or by the final clean close. It appends no changelog receipt, so an
  advance never wakes a follower. A store with no new writes therefore
  leaves the hold where it is until a later write or a clean close carries
  it. A crash before that point leaves the previous hold, which only
  retains more history. Under `Hardened` the hold advances in its own
  Immediate control transaction and appends one hold receipt, as before.
  While an online-migration cutover proposal is open, no hold row advances,
  whatever `commit_acknowledgement` is: under the default `local` mode as
  under `quorum`, a primary serving a registered follower freezes hold
  advances before it reads the proposal's predecessor tail, so no hold write
  supersedes the proposal. The in-memory point keeps advancing.

- **How long a stream lives:** The request deadline bounds only a stream's
  establishment. An established stream ends when it has been idle for 30
  seconds, at its lifetime (15 minutes, or the caller's `grpc-timeout` when
  shorter), on a typed refusal, on cancellation, or when the connection's
  HTTP/2 keepalive fails. A busy follower therefore keeps one stream, and
  one `StreamChangelog` Started/Succeeded audit pair, for up to 15 minutes; a
  control-plane member's stream writes no audit pair (see [member stream
  records](TROUBLESHOOTING.md#member-stream-records)).
  The follower bounds its own open by 30 seconds and reopens after the
  lifetime, when its own cutover reports change (they ride only on an
  open), or when it owes an acknowledgement across a leadership-epoch step.
  A stream's acknowledgement runs to its end even when the stream does: an
  acknowledgement in flight when its follower disconnects keeps that
  stream's slot, one of the primary's 16, until it is applied or refused,
  which takes at most the 15-minute stream lifetime.

  On the wire, `ReplicationService/StreamChangelog` is bidirectional. The
  first request is the `StreamChangelogRequest` open; each later request is a
  `ReplicationAcknowledgement` naming one point. The primary applies at most
  one at a time and coalesces the rest into the latest, checks the replication
  permission again before each (a revoked capability closes the stream with
  `AuthorizationDenied`; a node that no longer admits replication closes it
  with `Unavailable`), and accepts them only on `Follower` and
  `Attach` streams. An acknowledgement on a tail, bootstrap or fence-evidence
  stream, or of a point the open's checks refuse (foreign lineage, stale
  epoch, unknown position), closes the stream with that typed refusal.
  Followers and primaries must run the same release.

Fencing requires the distinct global, all-partition
`fence_replication_primary` permission and a currently attached registration.
It drains admitted commands, permanently refuses subsequent authoritative
writes as `RDB-REP-0102`, and survives restart. There is no unfence command.
Required audit and replication evidence remain available. A lost response
requires an exact retry with the same operation ID, follower and generation.

Promotion requires current global `AdministerCapabilities` authority. Point
operator configuration at the follower; retain the source fence operation and
registration selection. The daemon obtains proof through its configured
CA/name-verified TLS source connection. The caller cannot supply a new
incarnation, epoch, RPO or unauthenticated proof.

Operators can run the two steps individually or orchestrate both steps in a
single audited command with `riffdb follower failover`:

```bash
riffdb --config ./follower-operator.toml --output json follower failover \
  --primary-config ./source-operator.toml \
  --database-id 018f22a1-7b3c-7def-8123-456789abcdef \
  --history-incarnation 1 --leadership-epoch 1 \
  --hold-id 71717171717171717171717171717171 \
  --registration-generation 10
```

When `--fence-operation-id` or `--operation-id` are omitted, `riffdb follower
failover` mints fresh UUIDv7 operation IDs before contacting either node, fences
the primary first, verifies the `applied` or `replayed` fence receipt, and then
promotes the follower. If either step returns an uncertain outcome, the CLI
error output preserves both `fence_operation_id` and `operation_id` so the
operator can retry the exact same operation IDs idempotently:

```text
riffdb --config ./source-operator.toml follower fence-primary \
  --database-id <SOURCE_DATABASE_UUIDV7> \
  --history-incarnation <INCARNATION> --leadership-epoch <EPOCH> \
  --hold-id <32_LOWERCASE_HEX_DIGITS> \
  --registration-generation <GENERATION> --operation-id <FENCE_UUIDV7>

riffdb --config ./follower-operator.toml follower promote \
  --database-id <SOURCE_DATABASE_UUIDV7> \
  --history-incarnation <INCARNATION> --leadership-epoch <EPOCH> \
  --hold-id <32_LOWERCASE_HEX_DIGITS> \
  --registration-generation <GENERATION> --operation-id <PROMOTION_UUIDV7> \
  --fence-operation-id <FENCE_UUIDV7>
```

For planned maintenance and same-format rolling restarts where both the current primary and
caught-up follower are reachable, use `riffdb follower switchover` instead of
`failover`:

```bash
riffdb --config ./follower-operator.toml --output json follower switchover \
  --primary https://primary.example.com:7443 \
  --target https://follower-1.example.com:7443 \
  --database-id 018f22a1-7b3c-7def-8123-456789abcdef \
  --history-incarnation 1 --leadership-epoch 1 \
  --hold-id 71717171717171717171717171717171 \
  --registration-generation 10 \
  --reattach-hold-id 70707070707070707070707070707070 \
  --reattach-trust-root-path /etc/riffdb/source-ca.pem \
  --reattach-credential-path /etc/riffdb/source.token
```

`riffdb follower switchover` drains in-flight commits on `--primary` behind
`CutoverHoldGate` to `S_handoff`, verifies `RPO = 0` on `--target`, promotes
`--target` at `leadership_epoch + 1` while preserving `history_incarnation` (so
event consumers and query cursors remain valid), registers `--reattach-hold-id` on
the promoted primary, and converts `--primary` in place into an attached follower
at `S_handoff + 1` via delta catch-up without disk wipe or re-bootstrap. Pass
explicit `--fence-operation-id` and `--operation-id` UUIDv7 values to retry an
interrupted switchover idempotently across any Phase 1–4 crash or lost response,
including after `--primary` has already converted to follower mode. The CLI
prints both IDs on stderr before submitting the first phase, including in JSON
output mode. If the target cannot reach the durable fence within its catch-up
window, it continues serving as a follower and can keep catching up for a retry.
Additional caught-up sibling followers from the predecessor epoch can be repointed to the
promoted primary at `leadership_epoch + 1` (after registering their `hold_id` on
the promoted primary) and resume delta replication across the switchover anchor
without wiping their data volume or re-bootstrapping. Uncoordinated crash
failover (`riffdb follower failover`) continues to advance
`history_incarnation + 1`.

Every store this release opens is catalog V3, and the two kinds of promotion
record differently. A lossless switchover (`Continue`) writes a start, its
control record naming the audit fact that began the unchanged incarnation, and
a success; inherited authoritative V3 projection sources remain verbatim and
subsequent source publications continue allocating higher ordinals in the same
incarnation. A failover (`Fork`) first writes a source inheritance fact naming
the catalog origin, then the same three records; inherited V3 projection
sources remain verbatim under their predecessor incarnation while new source
publications begin at ordinal `1` in the new `history_incarnation`, and
`<db>.derived` is rebound to that new incarnation. Both end with the promotion
retirement described below before the promoted node reports readiness, and the
promoted primary runs its own background source worker so it can continue
advancing retention pruning and seed fresh followers after restart. When a
former primary re-attaches after a prune — via switchover at `S_handoff + 1`,
prefix resume across a `Fork` anchor, or suffix truncation — it rebinds or
rebuilds `<db>.derived` from authoritative sources and retained history and
resumes acknowledging replication once caught up.

Both demotion phases require `FenceReplicationPrimary` authority. The server
rejects unauthorized requests before initiating role changes.

Under `commit_acknowledgement = "quorum"`, an online contract migration
proposes its cutover to ready followers and activates only after the quorum
threshold `min(K + 1, |S|)` of followers have durably prepared it (`RDBOMPV1`),
as described in [Schema Migrations](../contracts/MIGRATIONS.md). The migration
operation status reports a terminal phase (`Succeeded`, `FailedClosed` or
`FailedRolledBack`) only once `quorum_ack_followers` followers have
acknowledged it; until then the status call returns `OutcomeUnknown` after
`quorum_ack_timeout_ms`, and phases still in progress are reported as before. A
follower that has prepared the cutover commits it from its marker during
direct-fence promotion and opens on the successor contract. A follower that is
still finishing its local backfill has neither applied nor prepared the cutover,
so it cannot be the target of a lossless switchover. Without a control plane,
the fenced primary's evidence (`PrimaryFenceSourceEvidenceV2`) records any
held cutover; promoting a follower that has neither applied nor prepared that
held cutover is refused with `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless the
operator passes `--accept-cutover-loss <operation-id>` naming that operation on
`riffdb follower promote` or `riffdb follower failover`. When promoted with
accepted cutover loss (or when an unfinished migration was not held), the new
primary serves the previous contract: the application-sequence RPO does not
count the cutover, the promotion discards the follower's partial migration
stage, and `riffdbd` logs `RDB-LOG-0306` (`replication`, warning) with the
number of abandoned operations, whether their stages were discarded, and any
dropped held cutover operation ID and candidate hash. The migration is not
carried over and has to be applied again on the new primary. The new primary
replaces the abandoned migration's replicated prepare record with an abort, at
promotion and again at every primary start-up, so the abandoned migration no
longer holds back history retention, followers of the new primary discard any
stage they kept for it, and the same operation ID can be applied again.

While a follower applies a replicated online-migration cutover, a read it
serves, such as `GetActiveContract`, may briefly answer the retryable
`storage_unavailable` (HTTP `503`, gRPC `UNAVAILABLE`) instead of waiting for
the new contract. Nothing is lost: retry the read, with a bounded backoff, and
it answers from the cut-over contract once the follower has applied it. Any
other refusal during that window is not part of the cutover and should be
handled as usual.

An online contract migration requested on a database that was promoted from
follower does not complete: it ends `FailedClosed`, releasing its retention hold
and stage, and the database keeps serving the previous contract, including
across a restart.

Success reports the exact applied application sequence, new incarnation and
leadership epoch, administration sequence and application-sequence RPO.
Scoped causal tokens from the former incarnation return `RDB-HISTORY-0101`
on the promoted source, including while its local projection is unavailable.
Opaque continuations from the former service generation are invalid; restart a
query from fresh observations.
JSON integers are decimal strings; BeforeFirst is `null`. Keep both operation
IDs and the complete selection unchanged after an uncertain response. An exact
retry on a successfully promoted source checks fresh authority, returns the
original result and audits the invocation without contacting the former source.

### Promotion retirement and a lost promotion receipt

This release's stores use storage catalog V3. A store, peer stream or archive
that names catalog V1 or V2 belongs to an earlier release and is refused; it
is never converted. On a catalog V3 store, a completed promotion's lineage
holds one promotion retirement record, written after the receipt in the
maintenance ledger (`maintenance/replication_promotion/`) reached `Succeeded`
and the complete source validation passed. A
primary whose promotion is retired starts through the ordinary source open
with no promotion validation walk, also when the receipt file has been lost.

If a retired promotion's receipt is absent, the primary stays ready and
`riffdbd` logs `RDB-LOG-0307` (`replication`, warning, reason
`promotion_receipt_missing`) at every start. Authenticated health then carries
a `promotion_receipt` component with status `degraded` and finding
`promotion_receipt_missing`. The finding degrades the overall health status
but never withdraws readiness: the commit coordinator, storage, and every
other readiness component stay as they were, and authenticated
`riffdb server health` keeps reporting `readiness: true`: the finding is not a
readiness blocker.

There are two ways to clear the finding:

- Restore the exact receipt file from a backup of the maintenance directory,
  keeping the ledger directory's owner-only permissions. The next start
  matches it, and health reports no `promotion_receipt` component. On a
  running primary, run the acknowledgement command below after restoring: it
  re-joins the ledger as it now stands, takes an owner-only restored ledger
  into custody, reports `receipt_present`, and clears the finding without a
  restart.
- When no backup holds the receipt, acknowledge the loss:

  ```bash
  riffdb follower acknowledge-receipt-loss
  ```

  The command is on the administration gRPC surface
  (`AdminService/AcknowledgePromotionReceiptLoss`) and the CLI only; there is
  no MCP tool and no application SDK call for it. It requires a credential with
  capability administration (`AdministerCapabilities`), runs on the primary,
  and writes a `Started` and a terminal service-audit row, or a `Denied` row
  for a principal without that permission. It takes no target: it binds only
  the store's own retired promotion, re-joins the receipt ledger as it stands
  first, and writes `promotion-receipt-loss-acknowledgement.v1` beside the
  ledger. Health
  then reports the `promotion_receipt` component as `healthy` with finding
  `acknowledged`, the start no longer logs `RDB-LOG-0307`, and readiness is
  unchanged. The result `status` is one of:

  | Status | Meaning |
  | --- | --- |
  | `acknowledged` | This request wrote the acknowledgement. |
  | `already_acknowledged` | A matching acknowledgement was already present; nothing was written. |
  | `receipt_present` | The exact receipt is present; nothing is lost and nothing was written. |
  | `no_retired_promotion` | The store holds no retired promotion; nothing was written. |

  When the receipt ledger as it stands cannot be joined to the retired
  promotion (a contradictory or unresolved receipt, or a ledger directory
  that is not an owner-only directory), the command is refused: the CLI exits
  with error code `receipt_ledger_conflict`, and the gRPC response carries the
  outcome `PROMOTION_RECEIPT_LOSS_ACKNOWLEDGEMENT_REFUSED_LEDGER_CONFLICT`.
  Nothing is written, the audit records `Started` then `Failed`, and
  readiness and the standing finding stay exactly as they were. Correct the
  ledger and run the command again.

  The command is idempotent. `OutcomeUnknown` is returned, and audited as
  `OutcomeUncertain`, whenever the primary may have written the record but
  cannot confirm it, including a failure after the record was moved into
  place. Retrying with the same request ID, after `OutcomeUnknown` or after
  the primary restarted mid-request, replays that request. A replay is bound
  to the request's recorded `Started` audit row: it applies only when that
  row names the same principal, ingress and targets as the caller. Any other
  caller reusing the request ID is refused with `IdempotencyKeyReuse`, and
  nothing is read or written. A replay takes no ledger custody and does not
  re-join the ledger. It only reads whether the acknowledgement record is
  present. When it is, the replay returns `acknowledged`, the component
  reports the finding as acknowledged, and the request's missing terminal
  audit row is written exactly once. A replay that finds no record reports
  `OutcomeUnknown` and writes nothing, not even an audit row, because the
  original request may still be running; retry later with the same request
  ID, or run the command again with a new request ID. A replay that cannot
  read the record reports `StorageUnavailable`, also writing nothing. A retry
  with a new request ID reports
  `already_acknowledged` when the first write landed. Two concurrent
  acknowledgements serialize on the primary's maintenance owner: exactly
  one writes the record, and the other reports `already_acknowledged`, or
  `StorageUnavailable` with nothing written when the owner is busy, and can
  be retried. An acknowledgement sent just after an online backup, scrub or
  restore reports a terminal phase, while that task still holds the owner for
  its last steps, waits up to 2 seconds for the task's release instead of
  failing; see the maintenance start rules in `docs/backup-restore.md`. It
  never waits for a task whose phase is not terminal.

An acknowledgement binds the exact database identity, incarnation, epoch,
catalog digest, and retirement control record of one promotion. Only a
well-formed record for another promotion is ignored: the finding returns, and
a new acknowledgement may be written in its place. A torn record, or one with
the wrong size, magic, or checksum, is corruption and refuses the start.

A receipt that is present but contradicts the retirement, or any other
unresolved promotion attempt, still refuses the start, and an acknowledgement
never lifts that refusal. If such a receipt appears while the primary runs,
the acknowledgement command is refused as described above and readiness is
unchanged; the next start applies the refusal. Never delete receipts to
bypass recovery.

## Standby client failover and read-replica routing

Applications using `StableApplicationClient` or `riffdb-driverd` can configure
up to 4 `standby_endpoints` and up to 4 `read_replica_endpoints` in the driver
host `[remote]` section (or via `with_standby_clients` and
`with_read_replica_clients` in Rust):

- When the active primary returns `RDB-REP-0102` (`PrimaryFenced`),
  `RDB-REP-0101` (`FollowerMode`), `RDB-PROJECTION-0103`
  (`FreshnessUnsatisfied` on a causal `read_after_commit` query against a
  newly demoted primary), or transport unavailability during an idempotent
  command or query, the client probes configured standby endpoints across
  bounded jittered backoff passes while switchover promotion completes, verifies
  the active contract identity (`GetActiveContract` and serving-window ancestry),
  promotes the verified standby channel to active primary, and retries the
  operation with the original idempotency key.
- When `read_replica_endpoints` are configured, read queries that do not require
  `AdmissionHead` consistency route to healthy follower replicas first and fall
  back to the active primary if a replica is unavailable or lags behind a causal
  `read_after_commit` frontier. A replica holds a `read_after_commit` query
  until it applies that commit, so a routed one gets a short replica budget:
  at most a quarter of the remaining deadline, capped at 250 milliseconds, across
  the replicas. A freshness miss or the end of that budget falls back to the
  primary with the remaining deadline. Reads without a floor are answered by a
  replica at once and keep the full deadline.

Keep `<backup-root>/.maintenance/replication_promotion` with the database and
maintenance receipts. Missing or contradictory evidence fences readiness.
A failed or denied attempt that already froze a selection continues to fence
ordinary startup; terminal failure does not release its selected frontier.
Only complete reconciliation of an exact successful retry under the current
exclusive owner can discharge that selection. Earlier interrupted attempts for
that exact operation retain their original audit rows; a successful retry does
not fabricate terminal replies for them. Denial before selection does not leave
this fence. Never delete receipts to bypass recovery.

After committed cutover, restart validates the exact local control, audit and
external receipt before starting as a source, without loading the former
source's credentials. Pre-cutover restart fully validates the local follower and
hosts only authenticated `PromoteFollower` retries. It neither connects to the
source nor advances replication at boot, and emits no application-ready receipt.
Health, application reads/writes, bootstrap, replication and maintenance remain
unavailable. Use the same promotion operation, fence operation, target and
registration generation with a fresh request ID and current authority. Other
authenticated attempts are durably denied without changing the selection.

An authorized retry requires the configured source to be available for fresh
authenticated fence proof. It drains local readers, rechecks current capability
facts and expiry, and preserves the selected frontier before cutover. Success
is returned only after complete source validation and service activation. If
interrupted, retain the same configuration and evidence and retry; shutdown
does not imply that an uncertain cutover failed.
Follower projection generation and lifecycle remain locally owned derived
state; authoritative commit/entity zero-RPO claims do not extend
to derived state.

Replaying local projection rows and markers preserves the exact native command
directory capability of the captured authoritative source. A completed directory
stays usable across that derived-only write. A Pending directory remains Pending
and cannot establish command absence; replay does not manufacture completion or
replace the required startup validation.

## Operational scale ceilings (v0.2.x)

Single-stream follower bootstrap currently operates within a 15-minute stream
budget and a hard ceiling of 268,435,456 (`2^28`) transferred rows per bootstrap
session. Deployments approaching those limits should seed followers from a
verified backup or run online history retention before bootstrapping new
followers; resumable multi-stream bootstrap V2 is tracked as follow-up work.
