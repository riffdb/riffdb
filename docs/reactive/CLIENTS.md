# Reactive application clients

Application Source V4 through V7 generate reactive operations for Rust, Go, TypeScript,
Python, and MCP from the same exact reactive-module identity. The CLI exposes
the same API-neutral service operations. Generated code owns operation names,
module hashes, parameter types, event variants, and live-query result variants;
application code supplies only values, a durable consumer name, and bounded
delivery options.

Regenerate after reviewing the source and exact lock:

```bash
riffdb application generate --locked
riffdb application lock --check
```

Do not hand-copy a module hash or recreate an event or live-update union in
application code. A changed generated reactive diff is an application API
change and must be reviewed with the source and lock that produced it.

## Durable event consumers

A consumer identity includes the selected database, immutable reactive-module
hash, operation name, canonical parameters, and consumer name. Reuse the same
consumer name and parameters to resume its checkpoint. Changing any identity
component selects a different consumer; it does not rename or inherit the old
one.

Delivery is at least once and partition ordered. For each delivery:

1. Validate and handle the generated closed event variant.
2. Commit any external side effect or idempotent RiffDB reaction.
3. Acknowledge with the exact delivery object or its retained lease evidence.
4. Negative-acknowledge with a bounded retry delay when work should be retried.

An event ID is stable, but its lease token is attempt-specific. A stale,
expired, or already-resolved lease returns a closed mutation result and never
grants authority by possession. Do not acknowledge before the work it protects
is durable. Seek is a separately authorized administrative operation and is not
implicitly granted to a normal consumer role.

The generated Rust, Go, and Python clients expose a typed delivery batch,
`next_<stream>`, acknowledge, negative-acknowledge, seek, and status methods.
Use the bounded `next_<stream>` pull when an empty batch is meaningful, such as
scheduled or serverless work. Python's generated method accepts the batch,
in-flight, lease, and maximum-wait bounds as keyword arguments and defaults to
a zero-wait pull. The stable Rust facade also exposes a checked streaming
response for workers that keep one gRPC stream open. TypeScript and Python
additionally expose generated async iterators; reconnecting an iterator uses
the same durable consumer identity.

A protected pull can report `bounded_progress` with a batch of visible items.
Handle those leases normally and pass the returned progress cursor when
continuing the scan.
The internal notification limit can instead return an empty `ready` batch:
ordinary commit wakeups are not hidden-work progress.

Protected replay and tail can also return a progress cursor before the first
visible event. Such a page can have no `observed_upper`. Use the cursor on the
next request to continue the same scan, including a paused causal lookup.

A protected consumer can seek after a previously
released event position using its caller-visible rank in that commit.
The server remaps the rank using current row authority.

Acknowledge a whole pull in one request. Every generated client offers a batch
acknowledgement beside the single one: Rust `ack_<stream>_batch`, TypeScript
`ack<Stream>Batch`, Python `ack_<stream>_batch`, and Go `AckBatch` on the
stream iterator. Each takes 1 to 64 deliveries of one consumer in strictly
ascending event order, as a pull returns them, and returns one answer per
delivery in the same order. The single acknowledgement sends a batch of one.
The runtimes expose the same pair: Rust `acknowledge_events` and
`acknowledge_event`, TypeScript `acknowledgeEvents` and `acknowledgeEvent`.
An answer of `already_resolved` means the event was already acknowledged or is
behind the checkpoint, so a batch resubmitted after an unknown outcome resolves
each lease once. Contextual subscriptions keep their one-item acknowledgement.

## Contextual agent subscriptions

Generated contextual clients expose one operation-specific `next`, ack, nack,
status, and reaction helper. A pull returns zero or one work item. The item
contains the typed event, one authoritative `context_head`, bounded named-query
hydrations, exact lease evidence, and only the declared reactions currently
authorized for the caller.

Pass the returned work item to generated reaction and acknowledgement methods;
do not reconstruct its token fields. RiffDB derives the reaction command's
idempotency input from the immutable subscription identity, event ID, command,
and reaction name. Caller-provided idempotency input is replaced before command
validation. A retry after an uncertain response therefore resolves the same
outcome. Acknowledge only after the reaction outcome or intended external work
is durable.

Context is recomputed on redelivery from one shared snapshot at or beyond the
event sequence. It is not persisted in the consumer record. Available means
the command is authorized at delivery time, not that its business preconditions
will succeed. Reaction execution performs fresh authorization and validates the
sealed token, live lease, restore incarnation, database, partition, principal,
and target command.

## Live named queries

Generated watch methods return the closed `Snapshot`, `Patch`, `Reset`,
`Checkpoint`, and `Terminal` update vocabulary. Apply updates in delivery order:

- Replace local state with a `Snapshot` or `Reset` result.
- Apply every operation in one `Patch` atomically to the named result field.
- Persist the cursor after the corresponding state update is durable.
- Update cursor and frontier on `Checkpoint` (idle keepalive checkpoints retain
  the previous frontier).
- Clear all retained result state and stop on `Terminal`.

Cursors are opaque evidence, not authority. Rust persists their bytes without
interpreting them. Go, TypeScript, Python, CLI, and MCP use standard padded Base64.
Reconnect with the last applied cursor and the same exact operation and
parameters. RiffDB reauthorizes the watch and returns a complete snapshot or a
typed reset when continuation evidence is no longer valid.

The TypeScript generator also emits a framework-neutral live store. Its
generated SSE relay accepts an application-owned `authorized()` callback and
an already-authorized update iterator. Run that relay in the application
server. Browser JavaScript receives application-authenticated SSE data but
never a RiffDB endpoint credential, capability, lease token, or direct database
connection.

## CLI operations

Use the exact module hash from the application lock:

```bash
riffdb event consume \
  --module-hash <64-hex-module-hash> \
  --operation TicketEvents \
  --parameter 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  --consumer-name ticket-worker \
  --batch-limit 4 \
  --lease-seconds 60

riffdb event status \
  --module-hash <64-hex-module-hash> \
  --operation TicketEvents \
  --parameter 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  --consumer-name ticket-worker

riffdb query watch \
  --module-hash <64-hex-module-hash> \
  --parameter 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  TicketWatch
```

`event ack`, `event nack`, and `event seek` use the exact identity printed by
the consume or status result. `event ack` takes the whole pulled batch as
repeated `--lease COMMIT:ORDINAL=TOKEN` (1 to 64, ascending) and prints one
answer per lease; `already_resolved` means a lease's event was already
acknowledged or is behind the checkpoint, so a batch retried after an unknown
outcome resolves each lease once. SDK workers acknowledge a pull the same way:
Rust `acknowledge_events(consumer, &deliveries)` returns one typed answer per
delivery, and `acknowledge_event` sends a batch of one. `query watch` returns one update and cursor per
invocation so shell programs can durably apply the update before reconnecting.
See the [CLI reference](../reference/CLI.md) for every bound and option.

Contextual workers use the same generated module, operation, parameters, and
consumer identity:

```bash
riffdb contextual next \
  --module-hash <64-hex-module-hash> \
  --operation TriageTicket \
  --parameter 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  --consumer-name triage-worker \
  --wait-nanos 30000000000

riffdb contextual react \
  --module-hash <64-hex-module-hash> \
  --operation TriageTicket \
  --parameter 'organization_id={"type":"uuid","value":"018f6f50-6f31-7d62-9a7e-4f8b913d2f11"}' \
  --consumer-name triage-worker \
  --reaction comment \
  --causation-token <token-from-next> \
  --command-name CreateComment \
  --input comment.json \
  --expected-version 1
```

`contextual ack` and `contextual nack` require the exact event ID, lease token,
and history incarnation returned by `contextual next`; `contextual status`
uses only the stable consumer identity. Prefer the generated SDK helpers in
application workers because they carry this evidence without reconstructing
it. The raw CLI is intended for process integrations and diagnosis, and still
uses the same authorization and application-service path as generated clients.

## MCP operations and wakeups

MCP exposes the fixed underscore-only tools `riffdb_event_next`,
`riffdb_event_ack`, `riffdb_event_nack`, `riffdb_event_seek`,
`riffdb_event_status`, and `riffdb_query_watch`. Generated application MCP
artifacts additionally contain exact operation-specific underscore-only names
and JSON Schemas. Every call resolves current authorization and uses the same
application service as gRPC, CLI, and the SDKs.

Contextual roles additionally expose `riffdb_contextual_next`,
`riffdb_contextual_ack`, `riffdb_contextual_nack`,
`riffdb_contextual_status`, and `riffdb_contextual_react`, plus generated
operation-specific tools. The reaction call forwards the causation token from
the work item; possession of that token never bypasses current policy or lease
validation.

An MCP `notifications/resources/updated` message is only a payload-free wakeup
hint. Subscribe to the exact `riffdb://reactive/wakeup` URI. The resource is
discoverable only when the role has at least one watch, event-consumer, or
contextual-consumer permission that does not require approval. Its body is an
opaque generation and must not be interpreted as a commit sequence or work
count. A change may be caused by unrelated application work, so clients should
coalesce refreshes. Fetch current work immediately after subscribing because a
subscription reports later changes and does not assert that the current queue
is empty.

The notification parameters contain one authorized resource URI and no event,
parameters, context, field values, or lease evidence. The client must retrieve
work with `riffdb_event_next` or refresh a watch with `riffdb_query_watch`;
reading a notification is never an acknowledgement. Notifications may
coalesce, so correctness must depend on the durable consumer checkpoint or live
cursor rather than notification count.

A successful `resources/subscribe` retains only the bounded fingerprint from
its fresh authorized resource read as the observer baseline. This is the
subscription linearization point: a later resource change is compared against
that baseline and cannot be absorbed by the first five-second observer pass.

See [Reactive Modules](MODULES.md), [Live Named Queries](LIVE-QUERIES.md), and
[MCP for Agents](../mcp/agent-cookbook.md).
