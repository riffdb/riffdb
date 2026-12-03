---
adr: "0418"
title: Outbox And Event Consumer Transitions Commit Through The Journal
status: accepted
tier: guarantee
date: 2026-12-02
accepted: 2026-12-02
acceptance: 'maintainer, in session, 2026-12-02: exact text accepted as it stands at 89ae39464; Amendment 1 accepted in session, 2026-12-03, exact text as it stands at 702028a35; Amendment 2 accepted in session, 2026-12-03, exact text as it stands at baaa7ef55; Amendment 3 accepted in session, 2026-12-03, exact text as it stands at aaa0c1e27'
requires: [ADR-0263, ADR-0271, ADR-0284, ADR-0354, ADR-0399, ADR-0416, ADR-0417]
amends:
  - ADR-0263 Amendment 1, which lists consumer and outbox transitions among the direct lanes; under Standard they become journaled history (decision 1).
  - ADR-0271 decision 5's drain bound, which no longer applies to outbox or event-consumer transitions because they drain nothing (decision 9).
  - ADR-0417 decision 2, by removing the outbox and consumer on-demand checkpoint trigger, decision 9's liveness bound for those transitions, and its outbox-based test and perf gate, which WP-1012's replace (decision 9).
  - ADR-0399 decision 5's identity, which advances to writer 5 and minimum reader 5 (decision 10).
supersedes: []
requirements: [EFF-002, CON-002, CON-003, CON-004, CON-006, REC-001, REC-002, REP-002]
packages: [WP-1012]
# Obligations were added at WP-1012 closure, as ADR-0317 and ADR-0410 did:
# no proof existed before building. OBL-0418-1 replaces ADR-0417's withdrawn
# OBL-0417-1 (ADR-0417 Amendment 2 item 6).
obligations:
  - id: OBL-0418-1
    package: WP-1012
    summary: Through a real daemon under production durability, outbox delivery and consumer acknowledgement beside ordered writes keep commit-to-sink delivery lag p99 at most 1 s and maximum at most 2 s during load, empty the backlog within 5 s of load stopping, and take no drain, checkpoint wait, direct commit, on-demand checkpoint or rotation before fullness
    proof: sustained_delivery_beside_ordered_writes_never_drains
  - id: OBL-0418-2
    package: WP-1012
    summary: A process kill at every step of a journaled outbox or event-consumer transition, from staging through the checkpoint commit, applies each acknowledged transition exactly once; two recoveries agree, create no commit, event or receipt, and the sink never receives an event whose claim was not durable
    proof: journaled_transition_crash_at_each_step_applies_exactly_once
  - id: OBL-0418-3
    package: WP-1012
    summary: Journaled outbox and event-consumer transitions reach a follower as ordinary history through its one applier; its outbox status, consumer and delivery rows and receipt chain equal the primary's, and once promoted it delivers the events still pending
    proof: follower_applies_journaled_transitions_as_ordinary_history
  - id: OBL-0418-4
    package: WP-1012
    summary: No transition frame moves the ADR-0416 qualification epoch - a claim group, a combined success-and-claim frame, a success group and a consumer transition, each journaled and materialized in place, leave the epoch and a bound validation unchanged (Amendment 3 item 1)
    proof: every_transition_frame_kind_keeps_the_qualification_epoch
    boundary_exempt_reason: The ADR-0416 qualification epoch is read only when a prepared follower acknowledgement is submitted at a writer turn. Under Standard a follower's acknowledgements advance its hold through hold-advance offers carried by materializing commits and take no turn (ADR-0413 Amendment 2), and a bootstrap attach drains under the barrier; under Hardened, which submits, no transition frame exists. No public path submits an acknowledgement beside a transition frame, so the follower parity test cannot observe the clause.
review_triggers:
  - A Standard outbox or event-consumer transition commits directly to redb, materializes journal frames, or waits for a checkpoint, under the writer lease or otherwise.
  - A claim, lease, acknowledgement or status change is returned, or an event is delivered, before the frame carrying it is durable and published.
  - A transition frame carries a mutation outside its closed shape or advances an application or administration sequence, or a before-image differs from its expected hash at checkpoint or recovery without a typed corruption refusal.
  - A follower's outbox or consumer rows or receipts differ from the primary's, or a transition frame moves the ADR-0416 qualification epoch.
  - A binary opens a store written under the other format identity.
---
# ADR-0418: Outbox And Event Consumer Transitions Commit Through The Journal

## Context

Outbox status transitions (claim and success groups, renew, retry, dead letter; ADR-0273,
ADR-0284) and event-consumer transitions (create, lease, lease coordination with expired-lease
recovery, acknowledgement resolution, seek, retire) commit directly to redb with Immediate
durability under the writer lease (`store.rs` `begin_attributed_write_inner`,
`derived.rs` `transition_outbox`, `consumer.rs`). One V3 receipt chain orders journaled and
direct receipts, so before each such commit every acknowledged frame ahead of it is
materialized, and ADR-0271 decision 5 bounds that drain to 256 transitions or 1 MiB. Two
consumer reads (`replay_protected_events`, `validate_protected_event_consumer_lease`) open
and abort a write transaction only as a safe point, and drain the same way. The cost is
(a) a liveness limit: delivery stalls once ordered writes outpace the drain. ADR-0417 makes
every checkpoint materialize in place and rotates only a full extent, which raises the limit
to about 4,500 to 8,000 ordered transitions per second (its decision 9) without removing it;
and (b) throughput: the direct commit's syncs under the lease held ordered writes to 530 to
2,000 per second while an outbox admitted every 0 to 20 ms, against 3,800 to 4,500 otherwise.
ADR-0417 names journaling these transitions as its complementary record; this is that record.

These transitions are compare-and-swap writes of small authoritative rows. Retention pruning
(ADR-0263 Amendment 5) and saga transitions (ADR-0354) had the same shape and moved onto the
journal: stage under the lease against the composite view, encode a closed frame, share the
ordered writer's group sync, materialize at checkpoint. PostgreSQL treats a queue's state
change the same way: it is a WAL record like any other row update.

## Decision

1. **Scope.** Under the Standard profile every outbox status transition and every
   event-consumer transition commits as one journal frame through the ordered writer and its
   group sync. None commits directly to redb, materializes the journal suffix, or waits for a
   checkpoint. The two safe-point reads become composite reads and write nothing. The Hardened
   profile has no journal and keeps its Immediate redb commit, as ADR-0354 keeps for sagas.
2. **Frames.** Journal frame version 7 carries two closed kinds, `OutboxTransition = 6` and
   `EventConsumerTransition = 7`, with the existing header, hash chain and changelog binding.
   New table tags `EventConsumers = 24` and `EventConsumerDeliveries = 25` join
   `OutboxStatus = 22`. Versions 2 to 6, kinds 1 to 5 and their encodings are unchanged.
   - An outbox frame holds 1 to 16 (Amendment 2: 64, or 128 in a combined frame) `OutboxStatus` puts on distinct event keys, one per
     transition (`MAX_OUTBOX_CLAIM_GROUP_ENTRIES`, `MAX_OUTBOX_SUCCESS_GROUP_ENTRIES`), each
     decoding to a status for its key's event and carrying the exact prior-value hash, or
     absence for an initial pending event.
   - A consumer frame holds one transition: the net change of one consumer identity, a put or
     delete of its `EventConsumers` row and puts or deletes of only the changed delivery rows,
     all keyed by that identity, each with its exact prior hash or absence, and at most
     `MAX_CONSUMER_DELIVERY_RECORDS` delivery rows.
   - Both hold exactly one `NextChangelogTransaction` allocator assignment, no other table,
     no command or audit, and equal predecessor and covered frontiers: no application or
     administration sequence is assigned (CON-004). Each derives one V3 receipt with today's
     attribution (`OutboxTransition`, `EventConsumerTransition`). The encoder and decoder
     refuse any other shape as invalid. The largest consumer frame fits the compact profile's
     4 MiB frame bound; the package proves it with a fixture at the maximum row count.
3. **Preconditions at sequencing.** Under the writer lease, against the composite view that
   includes every frame sequenced ahead (the private successor, as maintenance writes use
   today), the storage owner evaluates the transition with the existing functions: the
   outbox expected-status comparison and its authoritative-intent check, and
   `evaluate_event_consumer_transition`, `normalize_consumer_recovery`,
   `prepare_consumer_resolution`, policy-admission revalidation and the empty-prefix anchor.
   Lease state (attempt, destination, deadline; consumer lease token and expiry) is part of
   the compared row, and time enters only as the request's `observed_at`, so evaluation is a
   pure function of the request and the view. Refusals keep their typed results:
   `StateChanged` with the observed state, `AuthoritativeIntentMissing`, `NotFound`,
   `AuthorizationChanged` or `Denied`, `LimitExceeded`. A refused or unchanged transition emits
   no frame. Expected hashes are taken from the view's bytes, so a transition retried after an
   unknown outcome either applies once or observes its own result as `StateChanged`; these
   writes carry no idempotency key and need none.
4. **Visibility.** A transition returns only after its frame is durable by the group sync and
   its successor is published, as every journaled write does (ADR-0263 decision 5). The
   delivery worker's pending and undelivered scans, outbox status reads, consumer inspect and
   inventory, and retention's consumer low water and covered-delivery check all read the
   published composite view; reads that use the checkpointed root today (`begin_read` in
   `consumer.rs`) move to it. No reader sees a transition before it is durable, and every
   read begun after the return sees it. Later writers see it at sequencing; frames are durable
   in prefix order, so a transition can never outlive a frame it observed. The pending-outbox
   transient index applies each frame's delta at publication, in frame order.
5. **Delivery.** At-least-once after commit is unchanged (EFF-002, CON-002). The worker
   delivers an event only after the command that created it is published and its own claim
   has returned `Applied`. A claim whose outcome is unknown is never followed by delivery in
   that process: a lane failure fences writes as today, and the worker re-reads after reopen.
   A crash between delivery and success re-delivers under a higher attempt, deduplicated by
   stable event id (EFF-003). A consumer lease reaches its client only after its frame is
   durable, and checkpoint advancement keeps CON-003's contiguous-prefix check at sequencing.
6. **Crash and recovery.** Checkpoint materialization applies each mutation after checking its
   expected hash against redb; a mismatch is a typed corruption refusal that fences, never a
   skip. Recovery verifies retained frames at or below redb's materialized tail and replays
   later frames in one transaction, as for every V3 frame. A crash before the group sync loses
   the unacknowledged transition whole; after it, the transition is applied exactly once
   however often recovery repeats. Recovery creates no commit, event or outcome (REC-001,
   REC-002). On reopen, expired outbox and consumer leases are recovered by the existing
   normalization (CON-006).
7. **Replication.** The receipt a checkpoint derives from a transition frame has the same
   attribution, keys, prior hashes and values as a direct commit of that transition.
   Followers have no journal (REP-002) and apply it through their one applier as ordinary
   history. Follower mode refuses these transitions as `Unavailable`. Under ADR-0416 Amendment
   1, `OutboxStatus`, `EventConsumers` and `EventConsumerDeliveries` are `Independent`; the two
   new `CompositeTableV1` variants join its exhaustive match as `Independent`, and the
   allocator is the receipt owner's checked allocation, so a transition frame keeps the
   qualification epoch. A promoted follower resumes delivery from the replicated rows.
8. **What remains direct.** Hardened-profile transitions, offline maintenance, and the
   remaining source drains: retention source reclamation and follower checkpoint requests,
   under ADR-0271 decision 5 and ADR-0417. *(Corrected by ADR-0417 Amendment 2: under
   Standard, retention journals its step and drains nothing; the one remaining source drain
   is a follower's delta-switchover attach.)* Under Standard there is no direct fallback: while
   the journal is not open (before readiness, or fenced) a transition is refused `Unavailable`
   and the worker retries after readiness.
9. **Drain removal.** `begin_attributed_write` refuses the `OutboxTransition` and
   `EventConsumerTransition` attributions under Standard as an invariant violation. The
   bounded-background branch, its oversized-suffix yield and the outbox stage census's drain
   stages are deleted. ADR-0417 is amended: decision 2 loses the outbox and consumer
   on-demand trigger, so its remaining on-demand triggers are retention source reclamation
   and follower checkpoint requests *(corrected by ADR-0417 Amendment 2: under Standard,
   checkpoints are scheduled, at fullness, or on demand when a follower's delta-switchover
   attach finds the published suffix over 256 transitions or 1 MiB; outbox, consumer,
   retention, a bootstrap attach and on-stream acknowledgements request none)*; decision 9's liveness bound no longer applies to these
   transitions; `sustained_outbox_delivery_never_rotates_the_journal` and its consumer
   variant, whose drains no longer exist, are deleted, with
   `journal_rotates_only_when_the_extent_is_full` still covering in-place follower and
   retention requests; and its perf gate's outbox variant is replaced by this record's. The
   acceptance commit marks each change in ADR-0417's text. The 256-transition, 1 MiB bound
   remains only for the drains in decision 8.
10. **Format.** The new frame version and table tags change the durable format, so under
    ADR-0399 the binary identity advances to writer 5 and minimum reader 5, distinct from
    every writer-4 store, including those dev builds made. Format preflight refuses each
    earlier store, backup and archive before any engine open with `RDB-FORMAT-0101`, reason
    `unsupported_format`, action `create_new_database`, naming both identities and changing
    nothing; an earlier binary refuses a new store (ADR-0401). No conversion is built. Every store this
    release opens has the new identity, so no reader-floor activation (ADR-0354 decision 4) is
    needed. Frozen vectors cover both kinds; the refusal fixture is the previous identity's
    marker bytes. The release note states the break.

### Amendment 1: the journal ceiling backpressure is not a checkpoint wait (accepted 2026-12-03)

At the journal suffix, overlay and checkpoint ceilings an outbox or event-consumer transition
takes the same bounded backpressure as every journaled write (`ensure_journal_frame_headroom`,
reached from `store/maintenance_writer.rs` into `store.rs`, which publishes the pending prefix
and finishes or starts the covered checkpoint before admitting the frame), so that wait is
excepted from the first review trigger and from the Checks' "no checkpoint wait", the trigger
still fires on any other checkpoint wait, and
`sustained_delivery_beside_ordered_writes_never_drains` asserts through a census counter that
steady-state delivery never reaches the ceilings.

### Amendment 2: 64-event pages and one frame for success and the next claim (accepted 2026-12-03)

Measured in WP-1012 (release, local host, 32 unpaced writers): the delivery worker is
serial and spends 76 percent of its time in claim and success frames, about 2.5 ms each
waiting for the group sync, two per 16-event page, so it delivers about 2,160 events per
second against 4,589 committed. The maintainer chose larger pages and one sync per page.

1. **Bounds.** The delivery worker's outbox page (the webhook and durable-local policies'
   `OutboxPageLimit`), `MAX_OUTBOX_CLAIM_GROUP_ENTRIES` and
   `MAX_OUTBOX_SUCCESS_GROUP_ENTRIES` are 64. The scan's encoded-byte bound, lease renewal,
   attempt limits and the no-destination recovery scan are unchanged.
2. **The combined frame.** After delivering page n the worker scans page n+1 and submits the
   success group of page n with the claim group of page n+1 as one outbox frame, one atomic
   journal frame with one allocator assignment and one receipt. Under the writer lease the
   storage owner evaluates the success group first, then the claim group against the view
   including those successes, each with today's checks and typed results; the frame carries
   whatever applies, and a refused claim group leaves a frame of the success group alone
   (no frame if neither applies). Decision 2's outbox shape becomes exactly one of: 1 to 64
   `OutboxStatus` puts of any states (every other outbox frame, as today); or a combined
   frame of 1 to 64 puts each to `Delivered` followed by 1 to 64 puts each to `Delivering`.
   Keys are distinct and the header count equals the puts. The encoder and decoder refuse
   anything else, so no frame mixes successes with retries, dead letters or renewals, or
   exceeds 64 of either state.
3. **Ordering and crash.** success(n) is durable no later than claim(n+1): they share a frame.
   Page n+1 is delivered only after that frame returns `Applied` (decision 5 unchanged). A
   crash before the frame is durable leaves page n `Delivering` and delivered but
   unacknowledged, which lease expiry re-delivers under a higher attempt, deduplicated by
   event id (EFF-002, EFF-003): today's window between delivery and success, now held
   for one page scan longer. Page n+1 was never claimed, so it is not delivered. After the
   frame, both apply exactly once (decision 6). No new duplicate window exists.
4. **Format.** The identity stays writer 5 and minimum reader 5, this record's own and
   unreleased, and the frame version stays 7. The new shapes are a strict superset of the
   old: every frame a writer-5 build wrote (1 to 16 puts of any states) remains valid, so no
   store needs refusing. Frozen vectors are added for the 64-put and combined shapes and their refusals; the
   existing outbox vectors are kept.
5. **SPEC.** SPEC.md names no outbox page or group bound, so it needs no edit. The acceptance
   commit marks decision 2's "1 to 16", the Consequences' "grouped up to 16" and the Scale
   test's "at most 16 outbox rows" as amended to 64 (128 in a combined frame).
6. **Checks.** Unchanged bounds and load: `sustained_delivery_beside_ordered_writes_never_drains`
   passes in release with margin on the WP-1012 host. The crash test adds kills before and
   after the combined frame's group sync. Storage tests prove both shapes, the refusals above,
   and a refused claim group carrying the success group alone.

### Amendment 3: the epoch clause's proof and the sustained Check's sink (accepted 2026-12-03)

1. **The epoch clause.** The ADR-0416 qualification epoch is read only when a prepared
   follower acknowledgement is submitted at a writer turn. Under Standard a follower's
   acknowledgements advance its hold through hold-advance offers carried by materializing
   commits and take no turn (ADR-0413 Amendment 2), and a bootstrap attach drains under the
   barrier; under Hardened, which submits, no transition frame exists. No public path submits
   an acknowledgement beside a transition frame, so the follower parity test cannot observe
   the clause. The acceptance commit moves "no transition frame moves the qualification epoch"
   from OBL-0418-3 into its own obligation, OBL-0418-4, proved by
   `every_transition_frame_kind_keeps_the_qualification_epoch`: it journals a claim group, a
   combined success-and-claim frame, a success group and a consumer transition, materializes
   each in place, and reads the epoch and a bound validation directly. OBL-0418-4 carries a
   `boundary_exempt_reason` stating the sentences above, and the follower Check drops "the
   ADR-0416 test-only counter records no epoch move from these frames".
2. **The sustained Check's sink.** The sustained-delivery Check delivers to an in-memory
   keep-alive webhook test sink, per the maintainer's ruling of 2026-12-03, because the local
   archive sink's per-event commit would measure the sink rather than the transition path.
   The acceptance commit marks the Check's "to the local archive sink" as amended.

## Options considered

1. **Keep direct commits, with ADR-0417's in-place checkpoints:** the liveness limit moves to
   several thousand ordered writes per second but remains, and each transition still syncs
   redb under the lease. Rejected.
2. **Journal the transitions (selected):** the pattern of ADR-0263 Amendment 5 and ADR-0354;
   no drain, no direct sync, one ordering mechanism for all Standard writes.
3. **Raise the drain bound:** moves materialization work under the lease, which ADR-0271
   option 3 rejected. Rejected.
4. **Keep outbox and consumer state in the derived sidecar:** a second Immediate sync on the
   one shared disk, and the rows are replicated authoritative state that a promoted follower
   needs to resume delivery without a duplicate storm. Rejected.
5. **Journal outbox only:** consumer acknowledgement, which clients wait on, keeps the same
   limit and cost. Rejected.

## Consequences

- Outbox delivery and consumer acknowledgement have no throughput limit relative to ordered
  writes; their frames share group syncs and the ordinary asynchronous checkpoint.
- A delivered outbox event adds about two frames (claim and success, each grouped up to 16; Amendment 2: 64, one combined frame per page)
  to the journal suffix; suffix, overlay and checkpoint ceilings are unchanged.
- A format break: earlier stores are refused, and a new database is required.
- ADR-0417's outbox-based test and gate are replaced, so WP-1012 follows WP-1010, which
  builds ADR-0417 and records the C3D 32-client rate this record's gate uses.

## Standing design tests

- **Interface safety:** no application, CLI, MCP, SDK or configuration surface changes. No
  caller can choose a direct or journaled commit, supply an expected hash, skip a precondition
  or receive a claim, lease or acknowledgement before it is durable. Durability of
  acknowledged writes, org scoping, typed freshness and bounded queries are untouched.
- **Scale:** each transition stages at most 16 (Amendment 2: 64, or 128 in a combined frame) outbox rows, or one consumer with at most
  4,096 delivery rows within one frame's byte bound; the lease is held for in-memory staging
  and one lane append only; one receipt per frame; the journal suffix, overlay and checkpoint
  ceilings are the existing ones.

## Checks

WP-1012 writes each public-boundary test first, runs it RED on its base, and tags it.

- `sustained_delivery_beside_ordered_writes_never_drains`
  (`tests/outbox/journaled_transitions.rs`): a real daemon under production durability runs
  ordered writes at the C3D 32-client rate that WP-1010's closure records (or this host's
  maximum, reported, if lower) for at least 60 s, each command emitting one outbox event to
  the local archive sink (Amendment 3: an in-memory keep-alive webhook test sink), beside a durable event consumer pulling and acknowledging. Every
  event is delivered with no duplicate absent a crash, the consumer checkpoint reaches the
  head, and with the sink not slow, each event's lag from its command's commit to the sink's
  acknowledgement is at most 1 s at p99 and 2 s at most during the load. The backlog empties
  within 5 s of the load stopping; the census records no drain, checkpoint wait or direct
  commit for either attribution, and no extent rotates before fullness.
- `journaled_transition_crash_at_each_step_applies_exactly_once`
  (`tests/storage_recovery/journaled_outbox_crash.rs`): kills after staging, after the lane
  append, after the group sync, after the return, during the checkpoint commit and after it,
  for claim, success, retry, dead-letter, lease, acknowledgement and seek. After each of two
  reopens every acknowledged transition is present once with one receipt, none is partial,
  no commit, event or outcome is created, and the sink never receives an event before its
  command and claim were acknowledged; pending events are then delivered.
- `follower_applies_journaled_transitions_as_ordinary_history`
  (`tests/replication_follower/journaled_outbox_parity.rs`): after catch-up a follower's three
  tables and receipt chain equal the primary's, the ADR-0416 test-only counter records no
  epoch move from these frames (struck by Amendment 3; see OBL-0418-4), and after promotion the remaining events are delivered.
- Storage tests: Standard and Hardened runs of the same transitions produce identical
  receipts; closed-shape encode and decode refusals with frozen vectors; the maximal consumer
  frame fixture; `an_independent_write_keeps_the_qualification_epoch` for both kinds; and the
  previous identity's marker refused before any engine open.
- Perf gate, release profile, C3D bench host, perf-surface at 1 and 32 clients against the
  WP-1010 closing head: ordered-write throughput and p99 with an outbox delivering continuously, at
  admission pauses of 0, 10 and 20 ms, within host spread of the same build with no outbox,
  spread taken from interleaved repeated no-outbox runs; zero outbox or consumer drains.
