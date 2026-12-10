# Domain events

Application-facing consumption is defined with bounded `.riffr` reactive
modules, not raw commit-log access. See [Reactive Modules](../reactive/MODULES.md)
for partition proofs, selected payload fields, exact identities, and role
permissions.

RiffDB domain events are immutable facts committed atomically with the command's
state changes, declared outcome, idempotency result, provenance, and commit
record. They are not a second event store and do not require reconstructing
entity state from events.

## Declaring an application-streamable event

An event is available to symbolic replay only when it declares the ordered
payload fields that derive its application partition:

```riff
event TicketCreated {
  partition_by (organization_id)
  policy_anchor current Ticket(
    organization_id: organization_id,
    ticket_id: ticket_id,
  )

  organization_id: uuid
  ticket_id: uuid
  created_at: timestamp
}
```

`policy_anchor current` is required before an event may be released to a
row-policy-protected role. It is compiler-owned: the declaration names exactly
one source entity and maps every partition/key component to a required,
exactly-typed payload field. Partial, optional, cross-partition, unindexed, or
multiple anchors fail compilation. RiffDB persists the resolved entity key and
policy identity with the event; clients never provide either one.

At every protected replay, tail, stream lease, acknowledgement, contextual
delivery, and contextual reaction safe point, RiffDB reloads the current
capability, current source row, and bounded relationship evidence together.
Missing/deleted rows, old events without an anchor, revoked facts, and denied
current policy are indistinguishable absence. Event payload field names are
never interpreted as authority. Consequently, a retained event can become
invisible after an ACL change and visible again when explicitly replayed from
an earlier retained cursor after authority is restored.

Every command that emits `TicketCreated` must supply the exact command partition
expression under the same aggregate-namespaced canonical key schema. The
compiler rejects a merely equal-looking value, a different expression, a
different aggregate namespace, a missing field, or a cross-partition emit.
There is no runtime fallback to a global scan.

Events without `partition_by` remain valid sources for projections and outbox
delivery, but the application event catalog marks them as unavailable for
replay and streaming.

An event projection cannot apply per-event current-row policy to its
aggregate, so a row-policy-protected role is refused every event projection
with `AuthorizationDenied`, whether or not its source event declares a
`policy_anchor`. See [Row policies](../security/ROW-POLICIES.md).

Outbox delivery remains retryable after commit. If a delivery attempt fails or
its completion races with a status change, the dispatcher retains its position
before the interrupted item. Remaining items in that page are available on the
next scan; delivery is still at least once and consumers must deduplicate by
the stable event ID. Operators can configure the [Durable Local Outbox
Archive](../operations/LOCAL-OUTBOX-ARCHIVE.md); applications retain the same
compiled event emission and consumption interfaces.

## Evolution

Events use the contract version and stable event symbol as their only evolution
clock. Adding an optional payload field is compatible and historical events are
materialized with `null` by the catalog. Changing a field's meaning requires a
new event symbol. Once an event has a partition proof, removing or changing that
proof is incompatible.

Adding a partition declaration to a previously unpartitioned event is allowed
only when the compiler proves every retained writer shape. Historical routing
is rebuilt from authoritative commits, and every replayed payload must derive
the same partition as its enclosing commit before it can cross the application
boundary.

## Replay safety

Application replay is symbolic and single-partition. Callers select an event
name, exact partition fields, and an explicit bounded payload field set. RiffDB
then joins each route to the immutable event, enclosing commit, historical
writer plan, and active lineage materialization proof. Missing or contradictory
evidence fails the complete page.

The normal envelope may include:

- stable event identity and symbolic event name;
- writer contract version and plan identity;
- commit sequence/ordinal and logical occurrence time;
- symbolic command name and command request correlation;
- safe actor kind and opaque provenance locator;
- history incarnation, opaque cursor, and explicitly selected payload fields.

It never includes raw principal or agent-session identity, partition or
conflict keys, unselected payload, credentials, or process-local trace data.

Replay order is increasing `EventId` within exactly one logical partition. This
does not promise global order, time-based retention, raw CDC, exactly-once
delivery, or event-sourced reconstruction.

## Inspecting events

RiffDB provides an operator-oriented event catalog over the shared application
service. `event describe` requires `ReadContract`; `event replay` and `event
tail` require `ReadCommit`. These permissions are intentionally broader than
the least-authority named-stream permissions generated for applications in
[Reactive Modules](../reactive/MODULES.md).

Describe the active declaration before constructing a replay request:

```bash
riffdb --database ticketdesk event describe TicketCreated
```

Replay requires every ordered partition component and at least one explicitly
selected payload field. CLI partition values use the same tagged canonical JSON
shape as other kernel commands:

```bash
riffdb --database ticketdesk event replay TicketCreated \
  --partition 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  --field ticket_id \
  --field created_at \
  --limit 50
```

`next_cursor` is opaque, process-local, principal-bound, and valid for five
minutes. It may be present on an empty page because the route scan advanced
past other event types in the same partition. Resume such a page with
`--cursor`; do not infer completion from an empty `items` array alone.

Every page also carries `disposition`. `page` is an ordinary visible page or
exact end. `bounded_progress` means the protected scan reached its fixed
1,024-candidate work ceiling and returns an opaque cursor without revealing how
many candidates were hidden. Resume it exactly like any other cursor. For a
protected cursor, capability revision and application-role policy identity are
part of the server-side binding; rotation or narrowing invalidates it rather
than splicing old and new authority.

On a protected stream, `observed_upper` is the last event the page released to
you. A page that releases nothing reports the position you resumed from: your
`--after` event, or the `observed_upper` of the page whose cursor you
presented. It is absent when you started before the first event. It never
names an event you cannot see, so it does not move when hidden events follow
your last visible one. Progress past hidden events is carried only by
`next_cursor`. Resuming from `observed_upper` instead is correct, but scans
those hidden events again.

Tail performs a race-free catch-up before waiting for a commit wakeup and then
replays authoritative routes again. It waits for at most 30 seconds and reports
`wait_timed_out: true` when that interval expires without a selected event.
A protected tail that reaches its internal routing limit on ordinary wakeups
returns an ordinary page, even if no item was selected. `bounded_progress` on
a protected tail means the hidden-work ceiling was reached and includes a
replay cursor. An unprotected tail retains its existing bounded-work response.
If the page has a cursor, use it to finish scanning the captured window through
replay. Otherwise, use `observed_upper` as the starting position for another
tail call.

```bash
riffdb --database ticketdesk event tail TicketCreated \
  --partition 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  --field ticket_id \
  --after 41:0 \
  --wait-nanos 30000000000
```

Both replay and tail return the current `history_incarnation`. Supplying it on
a later call detects restore and fails closed instead of interpreting a stale
position against replacement history. For a tail page with events, use the
last returned event ID as the next `--after` position.

The singleton global reactive-wakeup resource has no stream, consumer, or
partition identity, so it cannot distinguish visible from hidden commits.
RiffDB therefore denies that resource to row-policy-protected roles. Such
workers use the protected consumer pull/long-poll operation; a wakeup is never
authority to disclose or act on an event.
