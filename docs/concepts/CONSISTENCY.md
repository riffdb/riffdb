# Consistency and Recovery

RiffDB exposes the boundaries that application code usually has to infer from
separate transaction, queue, and projection systems.

## Authoritative state

Entity state, terminal outcomes, durable events, provenance, and the commit log
are authoritative. One successful command publishes them as one atomic graph.
If restart recovery observes incomplete or contradictory durable evidence, the
database fails closed rather than guessing.

## Idempotent uncertainty recovery

An idempotency key identifies one caller-intended RiffDB command. The canonical
input hash prevents that identity from being reused for different input. A
terminal outcome survives restart, so a caller can distinguish a known committed
result from `OutcomeUnknown` after retry capacity is exhausted.

Idempotency is scoped to **one individual RiffDB command** (its authoritative
entity mutations, terminal outcome, durable events, and outbox intents), not to
an enclosing multi-command application HTTP request or to external side effects
performed outside the database:

- If one application request executes multiple RiffDB commands (or a workflow of
  steps), derive a distinct, deterministic idempotency key per command step
  (for example `"{request_id}:reserve"` and `"{request_id}:confirm"`), or model
  the state transition in a single compiled command.
- Replaying a committed RiffDB command returns its stored outcome without
  re-executing the command plan, but it does not suppress or roll back external
  HTTP calls, emails, or third-party API writes that application code performs
  around the command. Drive external side effects from durable events or outbox
  intents (`## Durable effects` below).

## Provenance

Each mutation records the authenticated actor, ingress, request and
idempotency identities, contract and plan identities, logical inputs, and the
resulting commit. Public responses and logs are redacted before emission;
internal sources are correlated with bounded incident IDs rather than exposed.

## Durable effects

Commands record effect intent in the same atomic commit as state. Connectors
deliver from the outbox after commit and must tolerate duplicate external
delivery. The database does not claim that an unreliable external system is
inside its transaction.

## Projection frontiers

A projection frontier is the greatest contiguous authoritative commit applied
to a projection generation. Callers that need read-after-commit behavior pass a
known commit sequence and wait within a bounded deadline. A projection can be
rebuilt from authoritative history without changing command truth.

`QueryProjection` waits until the earlier of its `wait` (at most 30 seconds)
and the request deadline. While the projection advances, the wait keeps
observing it, however many commits it applies; it re-observes the projection at
most 64 times per second and otherwise waits for the next second. A projection
still behind the required sequence when the `wait` ends answers the typed
`WaitTimedOut` result with the frontier observed at that moment, never a
storage error, and a retry with the same sequence is safe. If projection
capacity is saturated when the `wait` ends, the last frontier the wait observed
answers `WaitTimedOut` at once; a wait that never observed the projection fails
with the deadline error. When the request deadline ends first, the call fails
with the deadline error instead.

A named query over an event or columnar projection
(`source projected <ProjectionName>` with `freshness causal ... max_wait_ms N`)
waits the same way, until the earlier of `max_wait_ms` and the request
deadline. It keeps observing the projection while it publishes, however many
times, at most 64 times per second. A projection still
behind the caller's commit when `max_wait_ms` ends returns
`FreshnessUnsatisfied`, never a storage error, and a retry is safe. Projection
capacity that stays saturated until `max_wait_ms` ends is the same
`FreshnessUnsatisfied`. When the request deadline ends first, the call fails
with the deadline error instead.

Aggregate projection catch-up groups up to 64 consecutive commits within the
existing total row and byte bounds. Each commit, including one with no relevant
event, retains its equality marker. Rows, all markers and the final frontier
become durable together, so intermediate positions in a batch are not separately
visible. A retry checks every marker, and an uncertain write is reconciled before
notification. Command acknowledgement and durability are unchanged.

Mean-bearing projection rows persist private exact 192-bit coefficient totals
and per-measure eligible counts (`StoredProjectionStateV2`, `ADR-0360`)
atomically alongside the public rounded scalar so split-commit updates,
restarts, and replays match single-commit evaluation identically without
requiring an accompanying `count()` measure. Legacy V1 mean-bearing rows without
exact accumulators fail closed and must be rebuilt from complete authoritative
history; non-mean projections retain their existing `StoredProjectionStateV1`
encoding.

Projected-query responses carry opaque V2 commit tokens and frontiers bound to
the database identity, history incarnation and applied position. Carry the
returned token unchanged for a causal projected read. A follower refuses a
token from another database or incarnation with `RDB-HISTORY-0101`, even when
the numerical commit sequences match. Available and Bounded reads report the
follower's local applied frontier.

A generated or named query sent to a follower with `read_after_commit` (or an
inherited session floor) above the follower's applied frontier waits for the
follower to apply that commit, then rechecks current authorization and reads one
complete snapshot. The wait ends at the earliest of the request deadline,
cancellation, or a server-owned ceiling of 10 seconds. A floor that is still
not applied then returns `RDB-PROJECTION-0103` (`FreshnessUnsatisfied`); the
follower never answers from a snapshot below the floor. At most 256 such waits
are parked in one follower process; beyond that the read returns
`StorageUnavailable`. On a primary, an acknowledged commit is already visible,
so the floor is checked once without waiting.

The first-party SDKs send each query's deadline to the server as the standard
gRPC deadline (`grpc-timeout`): the Rust `StableApplicationClient` uses its
request timeout (30 seconds by default), and the driver host, which serves the
Go, TypeScript and Python bindings, uses each invocation's `deadline_millis`.
The follower's wait therefore never outlives the caller. A query sent directly
to a follower keeps the full wait. A read-after-commit query that the client
routes to a configured read replica instead spends at most a quarter of its
remaining deadline, capped at 250 milliseconds, at the replicas; on a freshness
miss or that shorter deadline it falls back to the primary with the time that
remains.

Legacy V1 tokens remain decodable and accepted by the primary compatibility
path, but contain no database identity and cannot prove lineage to a follower.
Followers refuse them. Upgrade clients before consuming V2 projected responses;
V1-only readers reject the new version. No stored database, projection artifact
or Protobuf field changes as part of this opaque-token version change.

Discovery catalog fences carry the observed history incarnation too. A supplied
nonzero incarnation that differs from the current database is refused as
`RDB-HISTORY-0101`. A changed server process at the same incarnation instead
invalidates the catalog cache hint and forces freshly authorized discovery.
Opaque continuation cursors belong to their issuing process; foreign or obsolete
handles return `RDB-CURSOR-0101` and never restart a page internally.

On kernel `ScanIndex`, filtered or partition-scoped scans inspect at most 500
physical index entries per page so scan work stays strictly bounded. A page can
therefore return an empty `items` list with a non-null `next_cursor` (sparse
progress); callers must continue passing `next_cursor` until it is absent rather
than inferring completion from an empty page. On indexes whose key does not lead
with the partition key, sparse progress is a deliberate bounded-work trade-off:
an empty page with a continuation cursor can reveal that more than 500 physical
entries in other partitions matched the requested index prefix (existence only,
never values). Use partition-leading indexes when cross-partition existence
metadata must be hidden.

## Admission-head reads

When a caller needs a stronger read but does not possess a commit sequence, it
can request `AdmissionHead`. After initial authorization, RiffDB captures the
authoritative application head once and serves only a snapshot or provider
epoch at or beyond that floor. A later concurrent commit is not required, so
this is a precise fresh-through-admission guarantee rather than linearizability.

The wait is bounded by the request and server freshness limits. Lag, rebuild,
retirement, cancellation, and saturation return typed failures; RiffDB never
falls back to a stale result. The first page stores the consistency class and
floor in opaque server cursor state. Continuations reuse that state without
capturing a moving head, and a non-fenced cursor cannot be upgraded in place.
An explicit read-after-commit fence still applies, with the effective floor set
to the maximum of all applicable fences.

## Concurrency

Logical conflict capabilities reduce avoidable races but do not replace
transaction-current validation. Exact entity versions, index epochs, and
predicate dependencies are rechecked immediately before commit. This is what
protects observations that influenced an outcome even when the observed row was
not mutated.
