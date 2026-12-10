# Contextual agent subscriptions

A contextual subscription turns a durable domain event into bounded agent work
without running an agent, connector, or callback inside the originating
transaction. Its compiled definition binds one exact event stream, up to 16
named hydration queries, up to 32 declared command reactions, canonical
parameters, and fixed delivery limits.

## Work item semantics

One pull leases at most one event. RiffDB executes every hydration in one shared
read snapshot whose application head is at least the event's commit sequence.

For a protected pull, hidden reads across all hydration queries share the fixed
query allowance, separate from the event scan's allowance. Hydration cannot be
resumed independently: reaching its ceiling fails the pull with
`ResourceLimit` (`hidden work ceiling`) rather than returning partial context.

RiffDB prepares the delivery, hydrates it, and then rechecks the exact candidate
and snapshot before committing its lease. A pull that fails during hydration
never spends a delivery attempt or advances the checkpoint for that candidate.
If the active contract changes while a pull is hydrating, the pull fails with
retryable `StorageUnavailable` rather than hydrating again within the same
request; the next pull hydrates the same candidate under the new contract.
Commits made while a pull hydrates refuse it the same way only when they could
change what it read: a create, update, or delete of an entity type a hydration
query reads, within the partition that query is bound to, or of an entity type
the caller's row policy checks through a relationship. A query not bound to
its entity's leading key field is treated as reading that whole entity type.
The pull is also refused when more than 64 commits arrive before its lease
commits. Once the hydration snapshot is taken, commits to other partitions and
other entity types do not refuse it. A protected pull is also refused by any
commit made between selecting its event and taking that snapshot, because its
event ranks were decided against the earlier view.
The work item is released only after the lease commits. If delivery is uncertain
after that point, the usual lease-expiry and redelivery rules apply.

The returned item contains:

- the selected typed event and stable event ID;
- attempt-specific lease token, attempt, expiry, and history incarnation;
- one shared `context_head` and bounded named hydration results;
- only reactions that are both declared and currently authorized; and
- an opaque server-sealed causation token for each available reaction.

Hydrated values are never stored in consumer state. Redelivery recomputes them
under current authorization, so an agent must treat each returned item as a
fresh view. Available reactions can still return declared business-rejection
outcomes when command preconditions do not hold.

## Reaction safety

Reaction execution uses the ordinary application command service and commit
coordinator. The contextual permission is not command authority. Before a new
commit, RiffDB reauthorizes the target command and verifies the token's
database, history incarnation, reactive identity, canonical parameter and
consumer identity, event and lease attempt, principal, the capability that
pulled the item and its revision, target command, and expiry against durable
lease truth.

A causation token works only for the capability that pulled the item. Another
capability of the same principal is refused with `AuthorizationDenied`, even
when it holds every permission the reaction needs; it must pull the item
itself to receive its own token. Revoking the pulling capability makes every
token it holds unusable; the item is redelivered when its lease expires.
Tokens issued before this binding are refused: pull the item again.

A protected subscription's token carries the trigger's caller-visible rank.
The server authenticates the durable event identity for lease validation and
uses that identity for reaction retries.

For a protected role, lease truth alone is insufficient. Immediately before a
reaction command begins, the storage safe point also reloads the exact current
capability revision, the trigger event's compiler-owned policy anchor, its
current source row, and bounded relationship evidence in one authoritative
snapshot. A revoked capability, deleted or newly hidden row, changed role, old
unanchored event, or stale lease all produce the same authorization denial and
no new command admission. The nested command then performs its own ordinary
transaction-current authorization and commit verification.

RiffDB derives the direct UUID or bounded-string idempotency input from the
reactive module hash, contextual operation hash, event ID, command ID, and
declared reaction name. It replaces caller input at the service boundary. The
command's mutations, outcome, events, causing event, inherited root request,
provenance, and commit record are then atomic.

For a protected reaction, the command writer computes the released cause rank
from its ordered view immediately before staging the command. If the trigger
is now hidden, the command may still commit, but its outcome does not release
that position. If deciding the rank reaches the event hidden-work ceiling, the
command does not commit and returns `ResourceLimit` (`hidden work ceiling`).
Exact replay uses the durable cause identity and does not recompute the result.

Before committing a new protected reaction or recording a terminal execution
failure for it, the writer verifies that the exact contract bundle that
authorized the trigger is still served. A compatible successor can leave that
bundle served. If it has retired, the writer returns `ContractMismatch` without
committing the reaction or recording it as terminal.

The reaction operation and its nested command are separate audited service
operations. RiffDB derives a deterministic child request ID for the nested
command so their audit lifecycles cannot collide, while the durable causation
record continues to carry the original root request ID. Applications must not
construct or substitute either identity.

If the reaction commits but its response or the following acknowledgement is
lost, the event is redelivered. Repeating the reaction resolves the persisted
outcome and cannot duplicate authoritative state. An expired token may resolve
that exact prior outcome but cannot authorize a new commit.

An invocation that reuses the key with different input or causation receives
`IdempotencyKeyReuse`, including when the requests overlap. A retry with the
same input and causation preserves the outcome and provenance of the original
invocation.

A rotation successor can replay its predecessor's reaction outcome. A
capability of the same principal in another lineage sees `IdempotencyKeyReuse`
with `key_held_by_another_capability` after re-pulling the item. The SDK worker
acknowledges the item on that terminal answer because the reaction already
committed.

## Worker order

1. Pull one contextual work item.
2. Inspect its typed event, fresh hydration, and available reactions.
3. Execute one generated reaction helper or perform separately idempotent work.
4. Persist the successful result or external effect.
5. Acknowledge with the exact work item evidence.
6. Negative-acknowledge with a bounded delay when retry is appropriate.

Never acknowledge before protected work is durable. Never reconstruct a lease
or causation token. On restore, the new history incarnation invalidates old
lease evidence and the durable consumer resumes from its restored checkpoint.

## Public surfaces

The five API-neutral operations are consume, acknowledge, negative
acknowledge, status, and execute reaction. A consume call leases at most one
work item, even when the subscription declares a larger batch bound. gRPC
exposes these operations as bounded unary methods. Generated Rust, Go, TypeScript, Python, and MCP artifacts bind the exact
reactive identity. MCP fixed tools use underscore-only names:

- `riffdb_contextual_next`
- `riffdb_contextual_ack`
- `riffdb_contextual_nack`
- `riffdb_contextual_status`
- `riffdb_contextual_react`

MCP uses the same authorization and service path as every other transport. A
resource update is only a coalescible, payload-free wakeup; durable consumer
truth remains the source of correctness.

The singleton database-wide reactive wakeup is unavailable to protected roles
because it would expose hidden commit timing without a subscription identity.
Protected agents should long-poll `riffdb_contextual_next`; reconnecting or a
spurious host wakeup always returns to that durable, policy-revalidated path.

See [Reactive Modules](MODULES.md), [Reactive Application Clients](CLIENTS.md),
and [MCP for Agents](../mcp/agent-cookbook.md).
