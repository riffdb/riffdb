---
adr: "0421"
title: Event Consumers Acknowledge A Batch In One Frame
status: accepted
tier: guarantee
date: 2026-12-03
accepted: "2026-12-03"
acceptance: 'maintainer, in session, 2026-12-03: exact text accepted as it stands at 9a189fb3a'
requires: [ADR-0080, ADR-0418, ADR-0061, ADR-0058, ADR-0007, ADR-0416]
amends:
  - ADR-0080, whose AcknowledgeEventStream names one event and lease; it now carries 1 to 64 leases of one consumer and answers each (decisions 1 to 4).
  - ADR-0418 decision 2 and its third review trigger, by letting an event-consumer frame carry the Started and Succeeded audit rows of the acknowledgement that produced it and assign their two administration sequences (decision 5).
  - ADR-0007 as narrowed by ADR-0058 and ADR-0061, by extending terminal admission from synchronous commands to event-stream acknowledgement (decision 5).
supersedes: []
requirements: [CON-002, CON-003, CON-004, CON-005, CON-007, CON-008]
packages: [WP-1017, WP-1018]
obligations:
  - id: OBL-0421-1
    package: WP-1017
    proof: a_pulled_batch_is_acknowledged_in_one_request_with_one_answer_per_lease
    says: A real daemon acknowledges a 64-event pull in one request; answers come back one per lease in request order, the checkpoint advances through the batch, and an out-of-order batch leaves exactly the expected sparse resolutions.
  - id: OBL-0421-2
    package: WP-1017
    proof: every_batched_acknowledgement_answer_is_decided_per_lease
    says: A batch mixing forged, unleased, expired, already-resolved and live leases answers each as decision 3 says and applies only the live ones; an entry past the window, naming no stream event, or a denied principal refuses the whole request with nothing written.
  - id: OBL-0421-3
    package: WP-1017
    proof: a_batch_retried_after_an_unknown_outcome_resolves_each_lease_once
    says: Resubmitting an applied batch under a fresh request id answers AlreadyResolved for every entry it applied and changes nothing; a reused request id is refused.
  - id: OBL-0421-4
    package: WP-1017
    proof: acknowledgement_batch_bounds_are_refused_on_grpc_mcp_and_cli
    says: An empty batch, 65 entries, a duplicate and a descending pair are refused as validation over gRPC, the MCP tool (its generated schema carries minItems 1 and maxItems 64) and the CLI, with nothing written.
  - id: OBL-0421-5
    package: WP-1017
    proof: client_acknowledges_a_pulled_batch_in_one_call
    says: The Rust SDK acknowledges a whole pull in one call and returns the typed per-lease answers; the single-delivery helper sends a batch of one.
# Each obligation below is declared by WP-1018 when its proof lands, as ADR-0419 does; the accepted text is unchanged.
# OBL-0421-6 (owner WP-1018, proof a_batch_acknowledgement_commits_its_audit_pair_in_its_transition_frame): Under production durability an acknowledgement writes one journal frame holding Started, the consumer transition and Succeeded, and no separate audit frame; a request that changes nothing writes one fused audit pair; the census counts one group sync per acknowledgement.
# OBL-0421-7 (owner WP-1018, proof batched_acknowledgement_crash_at_each_step_is_whole_or_absent): Kills before and after the frame's group sync, during and after its checkpoint leave, on each of two reopens, either the audit pair and the transition together or none of them, with one receipt and no commit, event or outcome.
# OBL-0421-8 (owner WP-1018, proof follower_applies_fused_acknowledgement_frames_as_ordinary_history): After catch-up a follower's consumer, delivery and audit rows and receipt chain equal the primary's, and the ADR-0416 counter records no epoch move from fused frames.
# OBL-0421-9 (owner WP-1018, proof a_consumer_acknowledging_each_pull_keeps_up_with_a_partition_under_32_writers): In release and debug, a serial consumer pulling up to 64 and acknowledging each pull in one request sustains at least twice its partition's event rate under 32 unpaced writers for 60 s, and its checkpoint reaches the head within 5 s of the load stopping.
review_triggers:
  - An acknowledgement request accepts more than 64 entries, entries of more than one consumer, or an entry without its own lease token, or any cumulative form that resolves an event whose lease the request does not carry.
  - One acknowledgement request produces more than one consumer transition frame, or its audit rows and transition commit in separate frames under the Standard profile.
  - A consumer frame carries audit rows other than one Started and one terminal row of the request that produced its transition, or assigns an application sequence.
  - An acknowledgement answer is returned, or an audit row becomes visible, before the frame carrying it is durable and published.
  - An entry is answered Applied or AlreadyResolved while its event remains leased or retryable.
---
# ADR-0421: Event Consumers Acknowledge A Batch In One Frame

## Context

`AcknowledgeEventStream` (ADR-0080) resolves one event under one lease token, though a pull
returns up to 64. Measured on 2026-12-03 in WP-1012 (release, local host), each
acknowledgement makes three serial durable group syncs: the `ControlPlaneMutation` audit
`Started` row (3.8 to 7.2 ms), the journaled consumer transition of ADR-0418 (3.4 to 5.9 ms)
and the audit `Succeeded` row (3.1 to 5.1 ms), after a prefix read of about 1.4 ms
(ea177ad0c). The client round trip is 6.5 ms at p50 and 53 ms at p99, so a serial consumer
acknowledges about 150 events per second: barely above one partition's 132 to 159 events
per second under 32 writing clients. A consumer that falls behind holds leases to expiry and
redelivers. The interface, not the engine, sets this ceiling.

Every comparable system acknowledges many messages per durable write: Kafka commits an offset
cumulatively, Google Pub/Sub acknowledges a list of ack ids, NATS JetStream offers AckAll, and
SQS has `DeleteMessageBatch`. A cumulative form fits only when one client owns a partition.
RiffDB leases each event separately under its own token, several clients may pull from one
consumer, and a retry may revisit an older event (ADR-0080), so an acknowledgement through
event E would resolve events whose leases another client holds. A list of leases fits the
model; the Pub/Sub and SQS shape. ADR-0061 already commits a synchronous command's `Started`
row, its effect and its terminal row in one transaction; consumer acknowledgement does not.

## Decision

1. **One shape.** `AcknowledgeEventStreamRequest` keeps `request_id`, `selection` and
   `history_incarnation` and replaces `event_id` and `lease_token` (fields 3 and 4, reserved)
   with `repeated EventLeaseEvidence leases = 6`, each an `EventId` and its lease token. It
   carries 1 to 64 entries (ADR-0080's pull bound) in strictly ascending `EventId` order, so
   no duplicate; anything else is refused as validation, with nothing written. A single
   acknowledgement is a batch of one. No cumulative form exists. `NegativeAcknowledgeEventStream`
   and the contextual-subscription operations are unchanged.
2. **One prefix, one transition.** After the usual preparation and reauthorization (CON-007),
   the service reads the acknowledgement prefix once, from the checkpoint through the
   highest entry, under ea177ad0c's bounds. Every entry above the checkpoint must name a
   stream event inside that prefix; otherwise the whole request is refused as validation, as
   a single acknowledgement is today. Under the writer lease, against the composite view
   (ADR-0418 decision 3), the storage owner evaluates the entries in ascending order with
   today's per-event rules and stages one net transition of the consumer: one `EventConsumers`
   row with the advanced checkpoint and sparse set, and deletes of the resolved delivery rows.
   That is ADR-0418's existing consumer frame shape; the sparse and delivery bounds are
   unchanged and cannot be exceeded, because every entry lies inside the 65-event window.
3. **Answers.** The response is `AcknowledgeEventStreamResponse`, one
   `EventConsumerAcknowledgement` (the entry's `EventId` and an `EventConsumerMutationResult`)
   per entry, in request order. Per entry: `Applied` when its live lease was resolved by
   this request; `AlreadyResolved` (new value 7) when the event is at or before the checkpoint
   or already in the sparse set, nothing changed; `StaleLease` when the event is not leased
   under that token; `LeaseExpired` when the lease expired by `observed_at`. Per request,
   repeated on every entry: `NotFound` when the consumer does not exist, `StateChanged` when
   the view no longer matches the selected prefix, in which case nothing applies. Entries that
   do not apply change nothing; those that apply commit together or not at all.
4. **Idempotency.** As today, the writes carry no idempotency key and a reused `request_id`
   is refused. A client that receives `OutcomeUnknown` resubmits the same leases under a new
   request id: an entry the first request applied answers `AlreadyResolved`, one it did not
   apply is evaluated afresh, and nothing applies twice.
5. **One frame per acknowledgement.** Under the Standard profile the acknowledgement uses
   ADR-0061's terminal admission: preparation (consumer inspect, prefix read, policy-anchor
   validation) precedes any durable row and releases nothing, a fresh authorization check
   immediately precedes writer admission, and one journal frame atomically appends the
   `Started` row, the transition, and the `Succeeded` row. ADR-0418 decision 2 is amended:
   a consumer frame may carry, before and after its transition, exactly those two audit rows
   (`Audit` and `AuditByRequest` puts) of the request that produced it, assigning their two
   administration sequences and no application sequence (CON-004); the encoder and decoder
   refuse any other audit content. The storage owner checks request-id vacancy at sequencing
   as the fused audit pair does today; a conflict writes nothing. A request that applies no
   entry writes the fused `Started` and `Succeeded` pair alone (one frame, as today's
   `append_prepared_audit_pair`); a refusal, denial or cancellation before admission writes
   the fused `Started` and terminal pair, as today. A crash before the group sync leaves
   neither audit nor transition, observationally before admission (ADR-0061); after it,
   all three apply exactly once (ADR-0418 decision 6). The audit class keeps a `Started` and a
   terminal row for every admitted acknowledgement, and no transition can now exist without
   its terminal row. The Hardened profile writes the same rows in one Immediate commit.
6. **Receipt, replication and format.** The fused frame derives one V3 receipt with the
   `EventConsumerTransition` attribution holding the audit puts beside the consumer rows, as a
   command frame's receipt holds its audit rows; followers apply it through their one
   applier. Under ADR-0416 the audit appends keep the epoch (its Amendment 1 decision 2) and
   the consumer tables are `Independent`, so the frame keeps the qualification epoch. The
   shape is a strict superset of ADR-0418's version 7 consumer frame, which no release has
   yet written; the format identity stays writer 5, minimum reader 5, provided WP-1018 merges
   before any release tag carries writer 5. Otherwise WP-1018 advances it under ADR-0399 as
   ADR-0418 decision 10 did. Frozen vectors cover the fused shape and its refusals.
7. **Public surfaces.** gRPC carries decision 1's messages. The MCP tool `riffdb_event_ack`
   takes a `leases` array with `minItems` 1 and `maxItems` 64 and returns the per-entry
   answers. `riffdb event ack` takes a repeated `--lease COMMIT:ORDINAL=TOKEN` and prints
   one answer per line. The Rust SDK adds `acknowledge_events(consumer, &[delivery])`;
   `acknowledge_event` and `acknowledge_event_lease` send a batch of one; the TypeScript,
   Python and Go runtimes and the generated application bindings gain the same pair. Every
   surface adapts the one API-neutral consumer service (CON-008). The handbook pages for the
   CLI reference, reactive clients, modules and MCP cookbook are updated in WP-1017.
8. **SPEC.** The acceptance commit adds to `CON-005` that an acknowledgement carries at most
   64 leases of one consumer, and to section 13.5 that an event-stream acknowledgement's
   `Started` and terminal rows commit in its transition's frame under terminal admission.

## Options considered

1. **A list of leases, one fused frame (selected):** the Pub/Sub and SQS shape; one durable
   write per batch; every resolved event proven by its own token.
2. **Cumulative acknowledgement through one event:** Kafka's shape, but it resolves events
   leased to other clients of the same consumer and retries below the acknowledged event,
   breaking CON-003's one-lease rule. Rejected.
3. **Batch only, keeping three syncs:** about 15 ms for 64 events meets the keep-up need, but
   a single acknowledgement keeps three syncs and the crash window that leaves a transition
   without its terminal row. Rejected for one write per batch; it is the fallback if decision
   5 is declined.
4. **Pipelining the three frames into one group sync:** needs a sequenced-but-not-durable
   result inside the service and still three frames. Rejected.
5. **Keeping a single-entry RPC beside the batch:** two shapes and two test matrices for one
   semantics; pre-1.0 breaks are allowed. Rejected.
6. **Batching negative acknowledgement too:** nack is the failure path, rare, and carries a
   per-event delay. Deferred until measured.

## Consequences

- A serial consumer acknowledges a 64-event pull in one round trip of about one prefix read
  and one group sync; a single acknowledgement drops from three syncs to one.
- The wire shape of `AcknowledgeEventStream` breaks; every SDK, the MCP tool and the CLI change
  together, and the release note states the break.
- The prefix read for a batch costs what a single acknowledgement of its highest event costs
  today; in a debug build under sibling load that read dominates.
- `AlreadyResolved` makes retry idempotent; today an already-acknowledged event behind the
  checkpoint is refused as validation.
- Deferred: batched negative acknowledgement and contextual-subscription acknowledgement.

## Standing design tests

- **Interface safety:** no surface can express an acknowledgement without each event's own
  lease token, a cumulative resolution of another client's lease, more than 64 entries,
  entries of two consumers, a skipped audit row or reauthorization, or an answer before the
  frame is durable. Durability of acknowledged writes, org scoping, typed freshness and
  bounded queries are untouched; the batch is bounded on the wire, in the generated MCP
  schema and in the storage frame.
- **Scale:** one prefix read of at most the 65-event window and 256 route pages, one frame of
  at most 64 delivery deletes, one consumer row and two audit rows per request; the journal
  ceilings are ADR-0418's.

## Checks

WP-1017 and WP-1018 write each public-boundary test first, run it RED on their base, and tag it.

- `tests/event_consumers/batched_acknowledgement.rs`: OBL-0421-1 to 4 on a real daemon under
  production durability; the existing `acknowledgement_prefix.rs` answer matrix is restated
  as batches of one with its answers unchanged except `AlreadyResolved` for an event behind
  the checkpoint, which the RED run records as today's validation refusal.
- `crates/riffdb-client-rust/tests`: OBL-0421-5; the TypeScript, Python and Go runtime tests
  acknowledge a pull in one call; the MCP generated input and output schema and authorization
  tests cover `riffdb_event_ack`.
- `tests/storage_recovery/batched_acknowledgement_crash.rs` and
  `tests/replication_follower/fused_acknowledgement_parity.rs`: OBL-0421-7 and 8. Storage
  tests cover the fused shape's frozen vectors and refusals, Standard and Hardened parity of
  rows and receipts, and the maximal frame within the 4 MiB bound.
- `tests/event_consumers/acknowledgement_keep_up.rs`: OBL-0421-6 and the gate OBL-0421-9, on
  the WP-1012 host in release and debug, reporting acknowledgement latency at p50 and p99 and
  the partition's event rate.
