---
adr: "0413"
title: Followers Acknowledge Every Durable Frame On The Open Stream
status: accepted
tier: guarantee
date: 2026-11-30
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text accepted as it stands at 86847d780; Amendment 1 accepted in session, 2026-12-01, exact text as it stands at 471b1d255; Amendment 2 accepted in session, 2026-12-01, exact text as it stands at ac383bb9f'
requires: [ADR-0337, ADR-0387, ADR-0296, ADR-0416]
amends:
  - ADR-0337 decision 1, by carrying the follower acknowledgement it names as a message on the open replication stream rather than a separate RPC.
  - SPEC REP-003 and REP-006 (decision 6).
  - ADR-0296 decisions 7 and 8, by Amendment 1 decision 3, and ADR-0337 decision 1, by counting the acknowledgement in memory (Amendment 1 decision 1).
  - SPEC REP-006 (Amendment 1 decision 8).
  - ADR-0296 decisions 6 to 8 under the Standard profile, and Amendment 1 decision 3, by persisting the hold inside a transaction that materializes the journal (Amendment 2, proposed).
  - SPEC REP-006 (Amendment 2 decision 8, proposed).
supersedes: []
requirements: [REP-003, REP-006, REP-008]
packages: [WP-1005, WP-1009]
# No deferred obligation: no proof exists before building. Each planned proof
# named under Checks is tagged with the requirement it proves when WP-1005
# lands.
obligations: []
review_triggers:
  - A follower withholds or delays past the coalescing bound an acknowledgement of a durable frame because of the attribution of its receipts.
  - Acknowledging re-establishes a replication stream, or appends an audit record or any changelog receipt other than the hold's persisted advance.
  - A message after the handshake is applied on a phase that does not acknowledge, or for a hold, lineage or epoch other than the stream's own.
  - An administrative result is released while a receipt at or below its release target is counted acknowledged without a quorum acknowledging it, other than a pure hold receipt under decision 4.
  - Under Amendment 1, an acknowledgement takes a writer turn, a checkpoint or a hold write; a persisted hold, or a point acknowledged before this process or epoch, counts toward a release; or a hold persists more than once per second, by a checkpoint of its own, or above a point its follower acknowledged.
  - Under Amendment 2, a Standard-profile hold advance appends a receipt or runs in a transaction of its own; a materialization or clean close fails because of a carried advance; or a validation is kept across one other than by its owner's rebase.
---
# ADR-0413: Followers Acknowledge Every Durable Frame On The Open Stream

## Context

Under `commit_acknowledgement = "quorum"`, with or without an ADR-0387 control
plane, an administrative operation is released only once the quorum holds the
changelog tail observed after it completes
(`wait_for_current_changelog_quorum`, `lifecycle_service.rs:1478-1531`).
A follower reports its durable position only by reopening `StreamChangelog`
(`replication_follower_receiver.rs:919-937`; the source records it at open,
`replication_source.rs:262-269`). Every establishment is intrinsically audited:
`Started` before the source opens and `Succeeded` before the handle is released
(`orchestration_replication_stream.rs:58-71`, `replication_audit.rs:245`, SPEC
"Accepted amendment: administrative replication stream audit"). Those rows are
receipts after the acknowledged point. Acknowledging them would reopen, and
the reopen would audit again, so a follower owes no acknowledgement for a frame
holding only hold or standalone service-audit receipts
(`receipt_requires_tail_ack_flush`, `replication_source.rs:68-84`, used at
`replication_follower_receiver.rs:420-423` and `722-725`). The source also
closes a stream 50 ms after emitting any other frame, only to force that
reopen (`EMITTED_TAIL_ACK_FLUSH_IDLE`, `replication_source.rs:60-66, 409-413`).
The amendment's "no per-frame audit feedback loop" is therefore kept by never
acknowledging audits. The hold has a second loop of the same kind: each
accepted acknowledgement commits a `ReplicationSourceHold` receipt
(`changelog_source_control_transaction.rs:333-338`). It is broken by not
persisting an advance across only hold receipts
(`store_changelog_source_control.rs:179-215`) and by counting trailing hold
receipts as acknowledged (`shared_ports.rs:230-283`).

So the tail almost always ends in audit receipts no follower acknowledges, and
an answer with no other receipt after the last acknowledgement times out. A
real-daemon probe on the quorum harness (`tests/replication_control_plane.rs`,
one voter follower, K = 1, 2 s timeout) ran `AbandonSaga` for an absent saga
three times without a control plane and three times under a control plane
with replicated policy `quorum:1`. All six answered `OutcomeUnknown` after
2,002 to 2,004 ms. The voter's administration lag grew 2, 4, 6 through 12
while its application lag stayed 0. In the same run `CreateCapability`, whose
receipt is not audit-only, was released in 140 to 174 ms, and an application
write was released. Each of the 27 administrative, consumer and read-only
command paths that call the wait (`lifecycle_service.rs:1420-2808`) is
exposed whenever nothing but audit receipts follows its last acknowledged
point. That covers `AbandonSaga` and `AcknowledgePromotionReceiptLoss`, whose
only durable effect is audit, and any answer that commits nothing. A
linearizable read whose head is unknown waits the same way
(`lifecycle_service.rs:1363`). Raft has the leader commit by
index on followers' replies to every appended entry. PostgreSQL standbys send
their flush position as status messages on the open replication connection.
Neither reconnects to acknowledge, and neither treats an entry's kind as a
reason to withhold the reply.

## Decision

1. **Every durable frame is acknowledged.** A follower, learner or registered
   follower acknowledges every frame it makes durable, whatever its receipts'
   attribution: application, administration, service audit, or hold. The
   attribution classification of acknowledgements
   (`receipt_requires_tail_ack_flush`) is removed. Acknowledgements coalesce
   within today's bounds: one is sent after at most 32 unacknowledged durable
   frames or 20 ms without a new frame. Each one covers every frame up to its
   point. It is sent under the report lock and vote check of ADR-0387 decision
   6a exactly as an acknowledging open is today.
2. **On the open stream.** `StreamChangelog` becomes a bidirectional stream.
   The first request message is today's `StreamChangelogRequest`, unchanged.
   Every later request message is a `ReplicationAcknowledgement` naming a
   durable point (sequence, history hash, frontier) on the stream's lineage.
   It applies to the hold the stream opened with, carries no other field, and
   fits the existing 1,024-byte request ceiling. Only the `Follower` and
   `Attach` phases accept acknowledgements. Any later message on another phase,
   or one naming a point off the stream's lineage or epoch, closes the stream
   with the typed refusal an acknowledging open with that point receives
   today. The source applies each acknowledgement through the path an open's
   acknowledgement takes now (`acknowledge_follower`, ADR-0296 validation,
   ADR-0380 decision 8, the REP-003 stale-epoch refusal). At most one is in
   flight per stream, and later ones coalesce into the next turn.
3. **Establishment is audited once; acknowledging appends nothing to audit.**
   An establishment keeps its `Started` and `Succeeded` rows, and the
   amendment's current-policy rechecks run before each acknowledgement is
   applied. A denial closes the stream with bounded telemetry and no further
   audit row, as a denial between frames does now. A follower reopens only when
   its stream ends: lifetime, the source's idle limit, failure, or a source
   that closes. It never reopens to acknowledge. The follower's acknowledging
   reopen (`report_pending`, `immediate_ack_flush`) and the source's 50 ms
   close after emission are removed. With these rows acknowledged on the open
   stream, nothing feeds them back.
4. **The hold persists acknowledgements without feeding itself.** Each
   accepted acknowledgement advances the registered hold through the
   coordinator with its `ReplicationSourceHold` receipt, as today. An advance
   across only pure hold receipts persists nothing, and the release check
   counts trailing pure hold receipts as acknowledged. Both rules are retained
   unchanged. They are the only receipts so counted, and only because a hold
   receipt records the acknowledgement itself. A service-audit receipt is
   counted only when acknowledged.
5. **Release is unchanged.** An administrative result is still released when
   the quorum holds the tail observed after it is durable, and otherwise
   answers `OutcomeUnknown` with same-key recovery. With decision 1, that tail
   is acknowledged within the coalescing bound whatever its receipts are.
6. **Text.** The acceptance commit changes SPEC as follows. In `REP-003`,
   "Replication MUST be one capability-guarded server-streaming RPC whose
   handshake binds" becomes "Replication MUST be one capability-guarded
   bidirectional streaming RPC whose responses carry frames, whose later
   requests carry only the follower's acknowledgements, and whose handshake,
   its first request, binds". `REP-006` gains, after its first sentence: "A
   follower MUST acknowledge every changelog frame it makes durable, whatever
   the attribution of its receipts, on its open replication stream within 32
   frames or 20 ms of quiet; an acknowledgement MUST NOT re-establish the
   stream, and MUST NOT append an audit record or any changelog receipt other
   than the persisted advance of its hold." ADR-0337 decision 1's
   "via `AcknowledgeReplicationFollower`" names that message. No separate RPC
   is added, as the stream-audit amendment requires.

### Amendment 1: release counts acknowledgements in memory and the hold persists lazily (accepted 2026-12-01)

On main at 8cd470b37, eight concurrent writers with one attached follower reach
33% of the follower-free rate, against 85% at 257f12cb4, and p95 rises from 5
to 28 ms (`tests/storage_recovery/follower_write_throughput.rs`, branch
`investigate-follower-c8-regression`). The bisect names WP-1005 (03e143045):
acknowledgements now arrive four to five times a second. Each one takes a
coordinator `Barrier` turn. To write the hold beside it, ADR-0296 decisions 7
and 8 have that turn materialize the published journal suffix in an Immediate
two-phase checkpoint (`store.rs:5375`, about 24 ms). The turn then commits the
hold receipt (`changelog_source_control_transaction.rs:279`, about 13 ms), and
each checkpoint rewrites the locator snapshot (`store.rs:6454`, 200 to 300 ms
of background CPU). REP-008 requires a registered follower to leave
acknowledgement latency unchanged. The checkpoint serves only the hold write.
The point is already validated read-only before it is applied: the stream
repeats the open's handshake and exact cursor open on the current publication
(`replication_source.rs:466-477`). During a freeze ADR-0380 decision 8 applies
nothing more. A Raft leader commits on `matchIndex` held in memory.
PostgreSQL keeps a synchronous standby's flush position in memory and writes
replication slots at checkpoint; after a crash a slot can only be behind, so
more WAL is kept.

This adopts option 5. It does not change ADR-0416 decision 4. A test-only
count of every qualification-epoch move ran the same bench on WP-1008
(9b7c870fc), with retention keeping 1,000 sequences. Of 540
acknowledgements, the forced checkpoints moved the epoch 0 times. The hold
writes moved it 540 times, each rebased by its own owner, and no submission
yielded `ChangedQualification`. The only other mover was the journaled source
cut, 57 times.

1. **Release counts the point in memory.** For each registered follower hold,
   the primary keeps the highest point acknowledged to this process under its
   current epoch. An acknowledgement is counted after read-only checks only:
   the stream's checks above, and that the hold is attached
   (`validate_follower_open`). It is never counted below the current point.
   It takes no writer turn, checkpoint or hold write. Quorum release of
   results and linearizable reads, the voter-removal barrier, and any other
   count of acknowledged points read these points, under the same voter, K and
   configuration rules. Decision 4's rule that trailing pure hold receipts
   count as acknowledged is kept.
2. **Counting starts empty.** When a primary process starts, and at every
   epoch step, no follower counts until it acknowledges to that process under
   the current epoch. A persisted hold never counts toward a release. This is
   Raft's `matchIndex` reset, and it is ADR-0410 Amendment 2's rule by
   construction. Followers acknowledge at their next open (ADR-0416 decision
   2). A release in that window waits within its timeout or answers
   `OutcomeUnknown`, which is conservative.
3. **The hold persists lazily.** The persisted hold is retention state. The
   source advances a hold to its in-memory point at most once per second, and
   at clean close, through ADR-0296's closed acknowledgement operation and
   validation. Under the Standard profile the advance is published through the
   ordinary group-commit journal on the acknowledged composite pin, as
   ADR-0278 publishes a journaled cut. Under Hardened, which has no journal
   suffix, it stays the Immediate control transaction. It never materializes
   the suffix, requests a checkpoint, or runs in an acknowledgement's path.
   Decision 4's rule stays: an advance across only pure hold receipts persists
   nothing. A cutover freeze stops the persisted advance as it stops today's
   (ADR-0380 decisions 5 and 8). In-memory points still advance, since they
   write nothing.
4. **After a restart the hold only lags.** Retention, reclamation (ADR-0278,
   ADR-0296 Amendment 1) and offline prune read only persisted holds. A
   persisted hold is a point the follower acknowledged and made durable, so it
   is at or below the follower's position. After a crash the source retains
   more history, never less. Budget health is recorded at each persisted
   advance, as today, and is health only.
5. **Health reads memory.** Replication health and statistics report a
   follower's lag from its in-memory point once it has acknowledged to this
   process, and from its persisted hold before that.
6. **No other reader changes.** Designation ranks the members' own durable
   reports (ADR-0408). Primary fences and epoch steps bind the source tail and
   the registration, not the point (ADR-0387, ADR-0403). Cutover counts member
   reports (ADR-0380 decision 8). `AcknowledgePromotionReceiptLoss` is
   released like any administrative result. A released result survives
   failover because the follower made it durable before acknowledging
   (REP-006), not because the primary recorded the acknowledgement.
7. **Locator snapshot.** ADR-0335 is unchanged. It writes the snapshot when a
   checkpoint advances the frontier. Without a checkpoint per acknowledgement,
   checkpoints return to the ordinary cadence its option 2 assumes.
8. **Text.** The acceptance commit changes SPEC `REP-006` as follows. "A
   registered follower's acknowledged frontier MUST join the retention fencing
   set as an additive input so offline prune never passes it." becomes "A
   registered follower's persisted hold MUST join the retention fencing set as
   an additive input so offline prune never passes it; the hold MUST NOT pass
   a point the follower acknowledged, and the source MUST advance it at most
   once per second and never by a checkpoint of its own or in the path of an
   acknowledgement." In the quorum sentence, "durably acknowledges the
   committed sequence, or fail closed" becomes "durably acknowledges the
   committed sequence, counting only acknowledgements this primary process
   received and validated under its current epoch and never a persisted hold,
   or fail closed". Decision 6's added sentence, and `REP-003` and `REP-008`,
   are unchanged.
9. **Design tests.** Interface safety: no application, CLI, MCP or SDK surface
   changes. No caller or follower can choose when a hold persists, have a
   persisted hold counted, or have a point counted that is off the published
   history, above its vote, or for another hold. Scale: one point per hold, at
   most 16, and at most one persisted advance per hold per second.
10. **Package and checks.** WP-1009 implements this amendment. Its planned
    proofs are tagged with `REP-006` or `REP-008` when it lands:
    `measure_follower_write_throughput` (`tests/storage_recovery/`), run in the
    release profile with `RIFFDB_FOLLOWER_WRITE_MIN_PERCENT=75`, RED on main.
    75% is ten points under the 85% 257f12cb4 measured, for run-to-run spread,
    and more than twice the 33% on main. A real-daemon test under quorum
    (`tests/replication_control_plane/`) shows a release takes no checkpoint
    and commits no hold receipt. Another restarts the primary and shows that
    no release counts before the follower re-acknowledges, and that history
    at or above the persisted hold is retained. A third shows that after a
    `Fork` designation the anchor registration counts toward nothing.

### Amendment 2: the hold persists inside a transaction that materializes the journal (accepted 2026-12-01)

Amendment 1 decision 3 publishes the Standard advance "through the ordinary
group-commit journal ... as ADR-0278 publishes a journaled cut". No journal
path exists for it: `JournalTable` has no source-hold table
(`journal.rs:458`), no `JournalFrameKind` maps to `ReplicationSourceHold`
(`journal.rs:605`, `changelog_v3.rs:694`), and ADR-0278 added a frame kind
for its cut. A receipt cannot be added to a checkpoint's transaction either.
The batch's receipt chain is fixed before it commits: the next extent's
frames already name its last receipt as predecessor
(`store_journal_runtime.rs:562`, checked at `store_journal_checkpoint.rs:100-139`),
and recovery replays the extent without anything the transaction added. A
hold row needs no receipt of its own. Validation requires only that its fence
names a receipt between minimum resume and the tail
(`changelog_v3_roots.rs:622-634`), and a hold receipt carries no mutation
(`store_changelog_source_control.rs:1135-1148`). PostgreSQL saves replication
slots during a checkpoint (`CheckPointReplicationSlots`) and logs no WAL for
them.

Three transactions materialize the published suffix: the background
checkpoint (`store_journal_checkpoint.rs:44-336`), the barrier drain
(`store.rs:5375-5451`), and a direct write's drain (`store.rs:3813-3850`).
An outbox, consumer or retention write drains any suffix within 256
transitions and 1 MiB into its own transaction (`store.rs:3741-3774`), so
under that load the background checkpoint may seldom run. This replaces
Amendment 1 decision 3's Standard mechanism. Its other decisions stand.

1. **Where.** Under the Standard profile the persisted advance is staged in a
   transaction that already materializes the published suffix, after its last
   frame, and in the final clean-close transaction before its state binding
   (`store_graceful_close.rs:259`). It adds no frame kind, transaction, fsync
   or checkpoint, and nothing to an acknowledgement's path. Under Hardened,
   which has no journal suffix, Amendment 1 decision 3's Immediate control
   transaction stays.
2. **What.** For each attached hold whose in-memory point is above its
   persisted hold, and whose last persisted advance is at least a second old,
   the transaction writes the hold at the lower of that point and the last
   receipt it holds before any receipt of its own, encoded by
   `registered_ack::advance` against that receipt. It checks, in
   the transaction: the store is not write-fenced, the cutover flag is clear
   (ADR-0380 decisions 5 and 8), the prior hold bytes equal those offered, the
   generation and `Attached` phase, lineage continuation, a strictly advancing
   fence, and a receipt at the fence with that point at or above minimum
   resume. These are ADR-0296 decision 6's rechecks. The transaction is
   decision 7's drained root and replaces decision 8's control transaction.
   A failed check skips that hold and never fails the materialization.
   The store flag is only a backstop: the proposal reads P before it sets the
   flag (`online_migration_driver.rs:806`), and a carrying commit between the
   two would be a hold row after P. So no advance is offered while a proposal
   is open. The freeze state is the server's (`cutover_quorum.rs:246-249`),
   which the storage transaction cannot read, so the source-control owner
   withholds offers instead. An offer is admitted through
   `admit_acknowledgement` (`cutover_quorum.rs:565-573`) and holds that
   admission until it is withdrawn or the transaction that took it commits or
   aborts. Offers are taken and withdrawn under one slot lock. The freeze
   (`freeze_hold_rows`, `daemon_online_migration.rs:218-229`) begins before P
   is read (`cutover_quorum.rs:549`), so no new offer is admitted. It then
   withdraws every untaken offer, and `drain_acknowledgements`
   (`cutover_quorum.rs:579-582`) waits for each taken one to finish. No offer
   exists from then until the freeze guard drops at the proposal's end.
3. **No receipt.** The advance appends no receipt, so it never feeds itself.
   Decision 4's two rules stay for the Hardened control transaction and for
   hold receipts already in history.
4. **Owner and rebase.** The source-control owner
   (`store_changelog_source_control.rs:334`) owns the advance. It offers one
   slot per hold and receives the outcome: hold, exact before and after bytes,
   published root and epoch. A hold write is `RetainedHistory` and not an
   append (ADR-0416 Amendment 1 decision 1), so the commit moves the
   qualification epoch once. The owner rebases its validation, license,
   eligible-bytes and accounting evidence across it only when that commit is
   the sole move since the walk's bound epoch, its other mutations alone would
   have kept the epoch, the hold set differs from the walk's evidence only by
   the outcome's bytes, and ordinary continuation validates the appended
   receipts. Otherwise the validation is revoked. This is ADR-0416
   Amendment 1 decision 5's "only its own owner rebases it". Persisting needs
   no completed walk: the point is checked against its receipt in the same
   transaction, as open-time validation checks every hold.
5. **Cadence.** At most once per second per hold still applies. While writes
   arrive, a direct write, a barrier or the background checkpoint materializes
   the suffix; the background checkpoint starts by half the suffix ceilings
   (32,768 transitions, or 128 MiB encoded or of overlay) or near the extent's
   physical end (`store_journal_runtime.rs:346-430`). An idle store with an
   empty suffix materializes nothing, so its hold waits for the next write or
   clean close. The hold is retention state only; what it keeps is history at
   or below the store's tail that the follower acknowledged after the last
   carrying commit. No timer or checkpoint is added. PostgreSQL also skips a
   checkpoint, and its slot save, when nothing was written.
6. **Crash.** The advance commits with its materialization in one Immediate
   commit or not at all. Before the commit the old hold stands and recovery
   replays the extent without it; after the commit the new hold stands. Both
   are at or below a point the follower made durable, so retention never
   drops below the follower.
7. **Unchanged.** No hold row commits from the freeze's drain until the
   proposal ends (decision 2), as ADR-0380 decisions 5 and 8 and ADR-0416's
   trigger require. Reclamation and
   offline prune read persisted holds, which only rise; a cut in the same
   batch was proved against the lower hold. ADR-0335's snapshot is written
   when a materialization advances the frontier (`store.rs:6454`), as today.
8. **Text.** The acceptance commit changes SPEC `REP-006`'s "the source MUST
   advance it at most once per second and never by a checkpoint of its own or
   in the path of an acknowledgement." to "the source MUST advance it at most
   once per second, only within a transaction that already materializes its
   journal or closes the store or, where it keeps no journal, its own control
   transaction, and never by a checkpoint of its own or in the path of an
   acknowledgement."
9. **Design tests.** Interface safety: no application, CLI, MCP or SDK
   surface changes. No caller or follower can choose which transaction carries
   an advance, when, or at what point, or fail a write through it. Scale: at
   most 16 offers, one row each, one epoch move per carrying commit, and one
   advance per hold per second.
10. **Checks.** WP-1009 tags these `REP-006`. A process-crash test,
    `a_checkpoint_carrying_a_hold_advance_recovers_the_old_or_the_new_hold`
    (`tests/storage_recovery/checkpoint_hold_advance.rs`), kills the process at
    the checkpoint's `BeforeCheckpointCommit` and `Materialized` points, as
    `checkpoint_pipeline.rs:361-425` does. Each of two reopens reads exactly
    the old or the new hold bytes, the same both times, and retains history at
    or above it. The same file shows that a direct write's drain and clean
    close carry the advance, that a set cutover flag or an idle store carries
    none, and that no hold receipt is appended. A server test beside today's
    freeze test (`replication_source_tests.rs:450`),
    `a_carrying_commit_during_an_open_proposal_carries_no_hold_advance`, offers
    an advance, opens a freeze, forces a background checkpoint and a direct
    write's drain while the proposal is open, and shows both commit with the
    hold row unchanged, and that an offer taken before the freeze has
    committed before the drain returns. A storage test per carrying
    site shows the owner's rebase keeps the validation, and another
    `RetainedHistory` write in the same commit revokes it.

## Options considered

1. **Acknowledge audit frames by reopening:** each reopen appends two audit
   receipts that are owed an acknowledgement, which is the unbounded loop the
   exclusion was added to stop. Rejected.
2. **Count trailing audit receipts as acknowledged:** `AcknowledgePromotionReceiptLoss`
   and an abandon's terminal row are themselves audit records. Releasing them
   unheld lets a failover lose an acknowledged administrative record, against
   REP-006 and ADR-0337. Rejected.
3. **Stop auditing re-establishment of the same hold:** this weakens the
   accepted stream-audit amendment, since each establishment is a fresh policy
   decision. Rejected.
4. **A separate unary acknowledgement RPC:** audited per call, it recreates
   the loop. Unaudited, it is an administrative RPC outside ADR-0007's
   intrinsic audit, and the amendment adds no separate RPC. Rejected.
5. **Release on the source's in-memory acknowledged point (Raft `matchIndex`)
   and persist the hold lazily:** this takes the hold write off the release
   path. It is a latency change, not this defect, and is deferred.
6. **Acknowledgement messages on the open stream:** this is the Raft reply and
   the PostgreSQL standby status message, and it keeps one audited
   establishment. Selected.

## Consequences

- An audit-only, not-found or no-op administrative answer under quorum is
  released within the quorum timeout. Replication health's administration lag
  returns to 0 at rest.
- An acknowledgement costs no audit rows and no stream establishment. Today it
  costs two audit receipts and an establishment. A quiet stream is
  re-established about every 30 s at the idle limit. That writes two audit
  receipts and one hold receipt, which are acknowledged once and end there.
- The `StreamChangelog` wire shape breaks. A primary and a follower must run
  the same release, and a mismatched peer refuses at the handshake. There is
  no compatibility path before 1.0. `ReplicationSourcePort`'s item source
  gains an acknowledgement call, and the in-process comparison ingress follows
  it.
- Deferred: option 5.

## Standing design tests

- **Interface safety:** no application surface changes. The client half of
  the stream can express only an acknowledgement for the stream's own hold
  and lineage. It cannot name another hold, skip ADR-0296's proof that the
  point is on the published history, or acknowledge above its vote. The
  replication permission stays administrative.
- **Scale:** acknowledgements are bounded by the 1,024-byte request ceiling,
  one in flight per stream, coalesced per turn, and at most 32 frames or 20 ms
  apart. Streams remain at most 16. Audit rows grow with establishments, not
  with frames or acknowledgements.

## Checks

- A real-daemon test on `tests/replication_control_plane.rs`, written first
  and run RED on main. It runs `AbandonSaga` for an absent saga under a static
  quorum of one and under a control plane with policy `quorum:1`. Each answer
  must be released within the quorum timeout, never `OutcomeUnknown`. Run on
  main, the same test reproduces the probe above.
- The same harness shows one establishment's `Started` and `Succeeded` rows
  over at least 64 acknowledgements on one stream. After the follower
  acknowledges the tail at rest, the tail sequence does not move before the
  idle limit, so no loop exists.
- Server tests: a hold-only and an audit-only frame are each acknowledged
  within the coalescing bound; an acknowledgement on a `Tail` phase, or one
  naming another lineage or a stale epoch, closes the stream with its typed
  refusal; an acknowledgement under a vote above the stream's epoch is not sent.
- The regenerated proto, operation-registry and wire fixtures for the
  bidirectional `StreamChangelog`, for human fixture review.
