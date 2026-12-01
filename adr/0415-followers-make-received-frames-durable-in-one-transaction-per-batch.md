---
adr: "0415"
title: Followers Make Received Frames Durable In One Transaction Per Batch
status: accepted
tier: guarantee
date: 2026-11-30
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text accepted as it stands at 4f874e439'
requires: [ADR-0413, ADR-0387, ADR-0337]
amends:
  - SPEC REP-002, by letting one follower storage transaction apply a bounded run of consecutive received frames (decision 5).
supersedes: []
requirements: [REP-002, REP-004, REP-006]
packages: [WP-1006]
# No deferred obligation: no proof exists before building. Each planned proof
# named under Checks is tagged with the requirement it proves when WP-1006
# lands.
obligations: []
review_triggers:
  - A follower storage transaction waits for a frame not yet received, or a batch exceeds 32 frames or one frame's byte or transition ceiling.
  - A batch includes a frame the vote refuses, crosses an epoch step or a leadership-epoch change in frame headers, or carries an online-migration event beside another frame.
  - The applied frontier, a read publication or an acknowledgement covers any frame of a batch before the whole batch is durable.
  - A follower makes a frame durable in more than one durable storage transaction on the receive path.
---
# ADR-0415: Followers Make Received Frames Durable In One Transaction Per Batch

## Context

A follower applies received frames in one serial loop, and each frame costs
two durable redb transactions. The first is the apply
(`apply_inner`, `Durability::Immediate` with two-phase commit,
`store_follower.rs:493-501`). The second records the follower-local
acknowledged point (`acknowledge_inner`, `store_follower.rs:731-742`, commit at
`:795`), called from the receive step at `replication_follower_receiver.rs:787`
once projection replay (`:785`) is done; publish follows at `:861`. When a
projection advances, replay adds a third (`rebuild_projection_commit`,
`store_follower_projection.rs:131-139`). The recorded acknowledgement is read
only for statistics (`follower_service.rs:633`). The frame actually acknowledged
to the source is sent on the open stream (ADR-0413,
`replication_follower_receiver.rs:577-581, 894-928`). The
source already coalesces published receipts into one frame
(`next_coalesced_frame`, `stream.rs:229-245`; `replication_source.rs:403-418`).
But the gRPC response stream pulls frames as fast as the HTTP/2 window allows
(`replication.rs:130-166`, library-default windows), so each publication
becomes its own frame and the backlog waits in the transport. WP-1005 removed
the 32-frame stream recycle that used to re-coalesce that backlog on reopen.
REP-002 requires "one frame per storage transaction", so the follower cannot
amortize its fsync over what it has already received.

The cost was re-measured on main (03e143045) with the WP-973 endurance campaign
(30 s, debug build, shared disk at load average 10 to 20, probes as in the
original investigation). On the follower's application stream, 1.19 to 1.23
receipts rode per frame (2.06 to 2.12 before WP-1005), and the median frame
was 983 bytes. At each apply, 92 frames (p50) waited in the transport without
concurrent consumers and 556 with them, up to 719 and 840. Per frame (p50),
the apply took 10.6 to 10.9 ms and the acknowledgement 7.8 ms. Summed over the
stream, apply was 35.9 s, acknowledgement 23.9 s and replay 11.5 s. Follower
causal reads took p50 5,306 ms and p99 10,006 ms without concurrent consumers,
and 1,342 ms and 3,202 ms with them, against the investigation's 90 ms and
830 ms. Follower `Available` and primary reads were unchanged at about 4 ms.
The earlier investigation measured frames carrying 5 to 16 receipts at the same
apply cost as one-receipt frames (7.0 to 17.9 ms against 9.7 to 10.4 ms), so the
per-frame cost is the fsync, not the receipts. PostgreSQL's walreceiver writes
every message it has received and then flushes once. Raft followers persist an
AppendEntries batch with one fsync, and Kafka fetches batches.

## Decision

1. **Batch what has arrived.** After receiving a frame, the receiver takes
   further frames from the open stream only if the transport has already
   delivered them, never waiting for one. A batch holds at most 32 frames, and
   its total bytes and transitions fit the ceilings of one frame
   (`MAX_CHANGELOG_FRAME_BYTES`, `MAX_STAGED_COMMANDS`). The applier applies the
   batch in one durable storage transaction. Every per-frame check runs for each
   frame in order before the commit: the reserved-catalog refusal, the header
   epoch against the vote (ADR-0387 decision 6a), lineage, the frame-chain
   checksum against the previous frame, receipt chaining and pre-images, and
   the frontiers. Any failure aborts the whole batch.
2. **Frames applied alone.** A frame that today takes a special path is
   applied alone and ends a batch. These are a frame carrying an online-migration
   prepare, abort or cutover event; a frame with an `EpochStep` receipt; the
   first frame after an attachment claim; an exact retry of the applied point;
   and a frame whose header epoch differs from the batch's. A frame the vote
   refuses is not added, and the batch before it is applied before the refusal
   is returned.
3. **The local acknowledgement rides in the apply transaction.** The apply
   transaction stages the follower state with the acknowledged point equal to
   the new applied point. The separate acknowledgement transaction is removed
   from the receive path. `acknowledge_durable_position` stays read-only when
   the point is already recorded, so an open that finds it there writes
   nothing. The acknowledgement sent on the stream is unchanged: it is gated by
   the vote under the report lock and coalesced within REP-006's 32 frames or
   20 ms. A batch counts as its frames, so a 32-frame batch is acknowledged
   before the next receive.
4. **Once per batch after durability.** Projection replay, read-view capture
   and publication run once per batch, after it is durable. The applied
   frontier, causal waits (REP-004) and the stream acknowledgement first see
   any frame of a batch only once the whole batch is durable.
5. **Text.** The acceptance commit changes REP-002's "one frame per storage
   transaction in strict sequence order" to "one or more consecutive frames
   already received per storage transaction, at most 32 frames within the byte
   and transition ceilings of one frame, in strict sequence order".

## Options considered

The gains below come from replaying the measured per-frame costs and arrival
times through a serial-loop model. Replaying today's loop gives a lag from
arrival to durability of p50 1,580 ms, p90 4,572 ms and p99 8,202 ms without
concurrent consumers (measured: 1,727, 4,697 and 8,499 ms), and 3,023, 7,572
and 11,442 ms with them.

1. **(a) Form frames at send time, with flow control on the bidirectional
   stream:** this keeps REP-002 and moves batching to the source. A follower
   demand or credit message lets the source coalesce the backlog into one
   frame. It saves the same fsyncs as (c): one durable transaction then covers
   the backlog. But it changes the wire again: ADR-0413 lets later requests
   carry only acknowledgements, and acknowledgements cannot be the credit,
   because each accepted one commits a hold receipt on the primary. Tuning the
   HTTP/2 window instead does not bound frame count, since windows count bytes
   and frames are about 1 KB. Rejected: (c) gets the same gain without
   touching the protocol.
2. **(b) Local acknowledgement inside the apply transaction:** this removes 33%
   of the loop's busy time (72.5 s to 48.6 s) and one of two fsyncs per frame.
   Lag falls to p50 76 ms, p90 1,525 ms and p99 4,905 ms without concurrent
   consumers, and to 1,633, 2,507 and 3,165 ms with them. It is needed but not
   enough, because the follower still pays one fsync per received frame.
   Selected (decision 3).
3. **(c) Batch received frames per follower transaction:** durable
   transactions fall from 2,512 to 1,374 under backlog. Lag falls to p50 45 ms
   and p90 125 ms without concurrent consumers, and to 49 ms and 137 ms with
   them. This is safe with frame-level hashes, because the frame chain is a
   per-connection transport check (`stream.rs:152-155`), seeded at resume and
   verified frame by frame (`store_follower.rs:534-553`). The durable chain is
   the receipt history hash, checked for every receipt (`:574-588`). A batch
   verifies both chains in order, and an abort leaves nothing durable. A failed
   applier fuses (`:468-476`) and resumes a new frame chain from the durable
   point. Selected with (b) (decisions 1, 2 and 5). Together they halve the
   busy time (72.5 s to 35.4 s) and give lag of p50 22 ms and p90 73 ms without
   concurrent consumers, and 25 ms and 93 ms with them.
4. **(d) Merge per-pull audits and per-commit outbox and columnar-control
   receipts:** these are 30%, 12% and 19% of the stream's receipts (943, 372
   and 591 of 3,112). Under today's one-frame-per-receipt behaviour, removing
   them would cut roughly 60% of the frames. Under (b) and (c) they ride inside
   batches at marginal cost. Merging them would weaken ADR-0007's intrinsic
   audit and the outbox's own transitions to buy a follower gain that batching
   already gives. Rejected here. Any primary-side cost they carry is a
   separate question.

## Consequences

- Under backlog a follower makes everything it has received durable with one
  fsync. With no backlog, each frame is a batch of one with one fsync instead
  of two.
- A causal read waits for the batch holding its token. That batch contains
  only frames already received, so the wait ends no later than today.
- There is no wire, storage-format or public-surface change. The internal
  `ChangelogFollowerApplyPortV3::apply_frame` becomes a batch apply. The
  follower state row keeps its encoding.
- Residual: a p99 of 1.5 to 3.6 s remains in the model. It comes from frames
  whose projection replay commits run to hundreds of milliseconds (the
  installation campaign). Replay durability is deferred to its own record.
- The numbers are from a debug build on a loaded shared disk (fsync p50 about
  13 ms). On an idle disk the ratios hold, but the absolute values will be
  smaller.

## Standing design tests

- **Interface safety:** no application, administrative or replication surface
  changes. A follower still refuses every write surface. No caller can choose
  a batch, skip a per-frame check or make a partly applied batch visible.
- **Scale:** a batch is bounded by 32 frames and by one frame's byte and
  transition ceilings, so transaction size and receiver memory keep today's
  bounds. Batches never wait to fill. Durable transactions grow with fsync
  capacity, not with the primary's commit rate.

## Checks

- A real-daemon test in `tests/replication_follower.rs`, written first and run
  RED on main. It holds the follower's applier while the primary commits 64
  single-command writes, then releases it. A causal read of the last token
  must be served, and the follower must have made all 64 durable in at most
  three durable transactions; on main it takes 128.
- Storage tests. A batch whose second frame breaks the frame chain, a receipt
  pre-image or a frontier commits nothing and fuses the applier. A crash at
  each `crash_edge` of a batch reopens at the pre-batch point. After every
  batch the recorded acknowledged point equals the applied point, with no
  second transaction.
- Receiver tests. A vote-refused frame ends the batch, and the frames before
  it are durable. Online-migration, epoch-step, attach-claim and retry frames
  are applied alone. A 32-frame batch is acknowledged on the stream before the
  next receive.
- The endurance campaign with consumers running concurrently passes its
  fault-free latency ceiling. Its probes show the p90 transport queue under
  32 frames and at most one durable transaction per batch.
