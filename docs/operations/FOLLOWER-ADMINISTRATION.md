# Follower registration and retirement

Operators can register and retire a follower through the primary's gRPC
`AdminService`, the Rust client, or `riffdb follower`. Both operations
use the shared application service and sole commit coordinator. They require a
current global `AdministerCapabilities` capability with all-partition scope.
Replication-stream permission alone is insufficient. Application roles,
row policies, tenant restrictions and unmet approval requirements refuse these
operations. They are not MCP tools.

Registration is available before contract deployment. The primary checks its
current database ID, history incarnation and leadership epoch. Followers refuse
both operations with the typed follower-mode error.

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
and `administration_lag_sequences`).

## Projection reads on a follower

A follower serves `QueryProjection` and `GetProjectionStatus` for every
projection in its active contract, with the same capability permissions
(`QueryProjection`, `ReadProjectionStatus`) as the primary. No follower
configuration is required. The follower computes the projection rows itself from
the commits it has applied. It replays every projection through each received
commit before it publishes that commit to readers. So once `Stats` or the
`replication` component reports an applied frontier of `N`, a projection query
with `required_sequence` at or below `N` answers `Ready` at frontier `N`, with
the rows the primary serves at sequence `N`. A larger `required_sequence` waits
for replication within the request's `wait_nanos` and then returns
`WaitTimedOut` with the follower's current frontier. On a follower,
`GetProjectionStatus` reports `Ready` with the published frontier at the applied
frontier. The follower's generation is its own, and it can differ from the
primary's.

## Primary fencing, promotion, quorum durability, and automatic failover

RiffDB exposes `riffdb follower fence-primary`, `riffdb follower promote`, and
`riffdb follower failover` through the same checked Rust client, gRPC service,
and policy owner, and supports deployment-configured quorum commit durability
and epoch-fenced automatic failover (`[server.replication]`):

```toml
[server.replication]
commit_acknowledgement = "quorum"
quorum_ack_followers = 1
quorum_ack_timeout_ms = 5000
auto_failover = true
lease_duration_ms = 3000
election_timeout_ms = 6000
voters = [
  "71717171717171717171717171717171@https://follower-1.example.com:7443#follower-1.example.com",
  "72727272727272727272727272727272@https://follower-2.example.com:7443#follower-2.example.com",
]
```

The voter list contains distinct follower hold IDs. Automatic failover
requires a nonempty list. Each switchover-eligible voter entry binds its hold ID
to an HTTPS endpoint (`<hold>@https://<host>:<port>`, which verifies the
endpoint authority as its TLS server identity, or
`<hold>@https://<host>:<port>#<server_name>` for an explicit TLS server name);
bare `<hold>` entries fail closed during switchover attachment. With `N`
configured voters, an election needs a
strict majority and the source lease needs at least `ceil(N / 2)` live
voters. A configured quorum acknowledgement must be between `ceil(N / 2)`
and `N`. The lease and acknowledgement thresholds each intersect a strict
majority. Invalid voter entries and duplicate holds are configuration errors.
`retire_follower` always requires a valid primary lease when `auto_failover`
is enabled; a primary that has not established or has lost its lease refuses
the request. After committing, it waits for the configured quorum
acknowledgement like any other administrative write. The wait is skipped only
when the target is a configured voter the primary has not received an
authenticated acknowledgement from for three lease periods
(`3 * lease_duration_ms`) and fewer than `quorum_ack_followers` other
registered voters remain that are not silent for the same period, so a dead
follower can be retired when the quorum could not be reached without it. A
follower that is merely behind the changelog tail is not treated as dead.
The skip does not apply without `auto_failover` (the primary then has no
acknowledgement recency signal), nor during the first three lease periods
after the primary starts or while the target has acknowledged within that
period. If the quorum is unreachable in those cases, the retirement still
commits locally on the primary, the call returns `OutcomeUnknown` after
`quorum_ack_timeout_ms`, and every exact retry returns `OutcomeUnknown` again
until enough followers acknowledge. The retirement is not rolled back; the
retry returns the original receipt once the quorum is back.

- **Quorum Commit Durability (`commit_acknowledgement = "quorum"`):** The primary commits locally to the authoritative journal and holds external command outcome release until `quorum_ack_followers` distinct registered followers durably acknowledge the committed sequence. If the quorum barrier times out (`quorum_ack_timeout_ms`), `riffdbd` returns `OutcomeUnknown` so idempotent retry resolves the outcome safely.
- **Unreachable-Primary Quorum Epoch Fencing (`QuorumFenceCertificateV1`):** When the former primary is unreachable during promotion, a voter follower requests `RequestReplicationEpochVote` across configured `voters`. Each voter durably persists `promised_leadership_epoch` in `.maintenance/promised-epoch.v1` before granting a vote—immediately fencing out any frames from older epochs—and only grants its vote if the candidate's durable frontier is at least as up to date as the voter's own.
- **Monotonic Lease Self-Fencing and Automatic Failover (`auto_failover = true`):** On startup the primary starts without synthetic voter contacts and refuses authoritative write and linearizable read admission (while keeping follower registration, health, replication streams, and direct primary fencing open) until `ceil(N / 2)` distinct configured voters deliver authenticated durable acknowledgements. Outgoing frames and unauthenticated/tail contacts never extend the lease. Once active, if fewer than `ceil(N / 2)` voters refresh authenticated acknowledgements within `lease_duration_ms` (`< election_timeout_ms`), the primary permanently self-fences (`CoordinatorFenced`) and revalidates the lease at admission and result release. Each voter records a local exclusion window of `lease_duration_ms` before sending an acknowledgement (and conservatively after voter restart), refusing higher-epoch votes during that exclusion and refusing renewals for older epochs after promising a higher epoch. Quorum fallback requires `auto_failover = true`, and a follower's failure detector refreshes primary activity after frame apply completes so long applies are not treated as primary silence. While a follower is applying the local backfill for a pending online-migration cutover it reads no frames, but it keeps renewing its acknowledgement of the position it had already applied, never of the pending cutover, so a leased primary does not lose its lease to a voter that is only busy. Each renewal that the primary of the current epoch answers counts as primary activity for that follower's election timer and for nothing else: a follower whose renewals are answered does not start an election however long the backfill runs. The follower renews every third of a lease period and bounds each backfill slice to a sixth, so two consecutive renewals reach the primary within three quarters of the lease. When a renewal fails or falls overdue, the normal effective election timeout (`election_timeout_ms + 50 ms * voter rank`, the rank being the follower's zero-based position in `voters`) applies from the last answered renewal or received frame; the follower then stops renewing and starts its election as soon as the voter exclusion of the last renewal it sent has lapsed, that is at most 1.05 lease periods after the election became due, and while the backfill continues at most once per effective election timeout. The same holds outside a backfill: once a voter's effective election timeout has elapsed it stops sending acknowledgements, so its retries against a lost primary do not keep renewing its exclusion, and it listens on an unacknowledged tail stream instead. Its first answer from the primary of the current epoch counts as primary activity and acknowledgements resume; otherwise the voter can vote, for itself or another, at most 1.05 lease periods after its last acknowledgement.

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

For planned maintenance and rolling binary upgrades where both the current primary and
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
without wiping their data volume or re-bootstrapping. Uncoordinated crash or
quorum failover (`riffdb follower failover` or `auto_failover = true`) continues
to advance `history_incarnation + 1`.

On a catalog V3 store (not yet produced by this release) the two kinds of
promotion record differently. A lossless switchover writes exactly a start,
its control record and a success, and the control record names the audit fact
that began the unchanged incarnation. A failover first writes a source
inheritance fact naming the catalog origin, then the same three records. Both
end with the promotion retirement described below, before the promoted node
reports readiness.

Both demotion phases require `FenceReplicationPrimary` authority. The server
rejects unauthorized requests before initiating role changes.

An online contract migration is cut over by the primary on its own, after the
request that started it has returned. Under `commit_acknowledgement = "quorum"`
the migration operation status reports a terminal phase (`Succeeded`,
`FailedClosed` or `FailedRolledBack`) only once `quorum_ack_followers` followers
have acknowledged it; until then the status call returns `OutcomeUnknown` after
`quorum_ack_timeout_ms`, and phases still in progress are reported as before. A
follower that has received the cutover but is still finishing its local backfill
has neither applied nor acknowledged it, so it cannot be the target of a
lossless switchover. If such a follower is promoted with the loss accepted, or
wins an automatic failover, it becomes a primary on the previous contract: the
application-sequence RPO does not count the cutover, the promotion discards the
follower's partial migration stage, and `riffdbd` logs `RDB-LOG-0306`
(`replication`, warning) with the number of abandoned operations and whether
their stages were discarded. The migration is not carried over and has to be
applied again on the new primary. The new primary replaces the abandoned
migration's replicated prepare record with an abort, at promotion and again at
every primary start-up, so the abandoned migration no longer holds back history
retention, followers of the new primary discard any stage they kept for it, and
the same operation ID can be applied again.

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

This release's stores use storage catalog V2, and a promoted catalog V2 primary
behaves as described above: every start joins its promotion's external receipt
in the maintenance ledger (`maintenance/replication_promotion/`) and validates
the promoted source again. On a catalog V3 store, a completed promotion's
lineage instead holds one promotion retirement record, written after the
receipt reached `Succeeded` and the complete source validation passed. A
primary whose promotion is retired starts through the ordinary source open
with no promotion validation walk, also when the receipt file has been lost.

If a retired promotion's receipt is absent, the primary stays ready and
`riffdbd` logs `RDB-LOG-0307` (`replication`, warning, reason
`promotion_receipt_missing`) at every start. Authenticated health then carries
a `promotion_receipt` component with status `degraded` and finding
`promotion_receipt_missing`. The finding degrades the overall health status
but never withdraws readiness: the commit coordinator, storage, and every
other readiness component stay as they were, and `riffdb server readiness`
does not treat it as a blocker.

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
  nothing is read or written. A replay is read-only: it takes no ledger
  custody, does not re-join the ledger and does not change the standing
  finding. It only reads whether the acknowledgement record is present,
  returns `acknowledged` when it is, and then writes the request's missing
  terminal audit row exactly once. A replay that finds no record reports
  `OutcomeUnknown` and writes nothing, not even an audit row, because the
  original request may still be running; retry later with the same request
  ID, or run the command again with a new request ID. A replay that cannot
  read the record reports `StorageUnavailable`, also writing nothing. The
  standing finding is cleared by the next acknowledgement with a new request
  ID, which reports `already_acknowledged`, or by the next start. A retry
  with a new request ID reports
  `already_acknowledged` when the first write landed. Two concurrent
  acknowledgements serialize on the primary's maintenance owner: exactly
  one writes the record, and the other reports `already_acknowledged`, or
  `StorageUnavailable` with nothing written when the owner is busy, and can
  be retried.

An acknowledgement binds the exact database identity, incarnation, epoch,
catalog digest, and retirement control record of one promotion. Only a
well-formed record for another promotion is ignored: the finding returns, and
a new acknowledgement may be written in its place. A torn record, or one with
the wrong size, magic, or checksum, is corruption and refuses the start. The
storage conversion's explicit lost-ledger acceptance writes the same record.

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
