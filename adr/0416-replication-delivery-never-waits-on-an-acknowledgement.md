---
adr: "0416"
title: Replication Delivery Never Waits On An Acknowledgement
status: accepted
tier: guarantee
date: 2026-12-01
accepted: 2026-12-01
acceptance: 'maintainer, in session, 2026-12-01: exact text accepted as it stands at fcb545adf'
requires: [ADR-0413, ADR-0296, ADR-0380, ADR-0387]
amends:
  - ADR-0413 decisions 2 and 3, by applying an open's acknowledgement as the stream's first on-stream acknowledgement and by bounding only a stream's establishment with the request deadline.
  - ADR-0296 decision 9 and Amendment 1, by keeping a completed validation across the source's own history reclamation (decision 4).
  - SPEC REP-003 (decision 6).
supersedes: []
requirements: [REP-003, REP-004, REP-006]
packages: [WP-1008]
# No deferred obligation: no proof exists before building. Each planned proof
# named under Checks is tagged with the requirement it proves when WP-1008
# lands.
obligations: []
review_triggers:
  - A frame is withheld from a stream, or a stream is not returned to its follower, while an acknowledgement of that stream's hold is prepared, rested or recorded.
  - An established stream ends on a request deadline, or a follower ends a stream that is delivering frames on a timer of its own other than the lifetime limit.
  - An open's acknowledgement is recorded, or its report counted, before ADR-0296 validation completes, or a hold row commits after the cutover freeze reads P.
  - A completed validation is kept across a publication other than the source's own closed history reclamation, or a caught-up follower's acknowledgement turn takes more than one bounded preparation page and one writer turn while reclamation runs.
---
# ADR-0416: Replication Delivery Never Waits On An Acknowledgement

## Context

ADR-0413 assumes a stream ends only when it is quiet, failed or at its lifetime
limit. On main 94ca35683 every `StreamChangelog` ends at 30 s whatever it carries.
The server bounds the whole call by the request deadline, the shorter of the
caller's `grpc-timeout` and `REQUEST_DURATION_LIMIT` = 30 s (`daemon.rs:126`,
`server.rs:613-619`). That deadline bounds the open (`replication.rs:69-79`) and
every frame pull (`replication.rs:132`), and the stream then ends `Unavailable`
(`:168`). The follower caps its stream at 30 s as well (`TailStream.deadline =
open_deadline`, `replication_follower_receiver.rs:1193`, `:1206`). The intended
lifetime is 15 minutes at both ends: the source's `LIFETIME_LIMIT`
(`replication_source.rs:63`) and the client's `grpc-timeout`
(`replication_peer.rs:18`, `:86`). Neither is ever reached.

Every reopen is an acknowledging open. The source returns the stream only after
`acknowledge_or_validate` (`replication_source.rs:307-317`, `:85-120`) has
recorded the open's point through the follower's coalesced turn
(`replication_bootstrap_source.rs:214-236`, from 8996737cb). If a turn of that
hold is in flight, the open waits behind it, and no frame flows. Acknowledgements
sent on the stream do not block delivery: the follower hands them to a watch
(`replication_client.rs:198-207`), and the source applies them beside the frame
pull (`replication.rs:217-277`). On one database the investigator measured
acknowledgement turns of 30 to 40 s under load. Every submission yielded
`ChangedQualification` at its writer turn (`changelog_source_control_transaction.rs:202`)
and retired the completed validation (`changelog_follower_acknowledgement.rs:174`),
49 times in one run. They attribute the yield to `continue_source` refusing a
successor whose anchor or `minimum_resume` moved
(`changelog_v3_retained_validation.rs:247-250`), meaning the source's own
history was reclaimed between preparation and submission. A fresh walk is not
foreground (`maintenance/bootstrap_source.rs:84-99`), so the next acknowledgement
repeats paced initial validation: 112 to 130 pages with rests of about 400 ms.
In that run the `orders` follower applied nothing for 41 s. Causal reads were
refused `RDB-PROJECTION-0103` at their 10 s ceiling. The other database's turns
took about 10 ms. This record has not reproduced the yield count or its
attribution. Code gives a second route to the same yield: a source cut (`maintenance_writer.rs:478-480`)
moves the qualification epoch, and the journaled reclamation drops the walk when
that epoch moved again (`changelog_source_control_journaled.rs:465-484`).
The quorum release counts persisted holds
(`lifecycle_service.rs:1518-1572`), and its default timeout is 5 s
(`config_follower.rs:227`). A 30 s turn therefore fails every quorum release
behind it with `OutcomeUnknown`.

The real-daemon test `a_sparse_database_keeps_tracking_while_an_acknowledgement_turn_is_in_flight`
holds one paced turn open with the `RIFFDB_TEST_ACK_PACING_REST=hold` fixture,
then makes 24 writes 2 s apart. Each write must reach the follower's applied
frontier within 5 s. On 94ca35683 it fails 35.9 s into the writes, with the
frontier at 23 behind commit 24. Until the cut, the frontier trailed each write
by 2 to 5 ms. PostgreSQL's walsender streams without a per-request deadline.
Its liveness comes from keepalives and `wal_sender_timeout` on silence, and
standby feedback never gates WAL delivery. A Raft leader sends AppendEntries
without waiting to process earlier replies.

## Decision

1. **A request deadline bounds establishment only.** The request deadline
   bounds `StreamChangelog` from admission until the source returns its item
   source, as it does today (`replication.rs:47-79`). It does not bound later
   frame pulls. An established stream ends only at the source's 30 s idle
   limit, at the stream's lifetime limit, on a refusal, on cancellation, or on
   a transport liveness failure (HTTP/2 keepalive under `ListenerBounds`). The
   lifetime limit is the shorter of the source's 15-minute `LIFETIME_LIMIT`
   and the caller's `grpc-timeout`. The follower bounds its open by 30 s and
   its stream by its 15-minute receiver lifetime. It ends a stream that carries
   frames only at that lifetime, or when its own cutover reports change and
   must ride a new open (ADR-0380 decision 2; `cutover_quorum.rs:346-351`), or when it cannot carry
   an owed acknowledgement after an epoch step (ADR-0403 decision 6).
2. **An open's acknowledgement is the stream's first acknowledgement.**
   Before it returns the stream, a `Follower`-phase open performs only
   read-only checks: the handshake cursor open, which yields the
   foreign-lineage, stale-epoch, pruned and invalid-position refusals, and
   `validate_follower_open` against the stored hold. The open's point is then
   the first pending acknowledgement of the stream's acknowledgement half. It
   is applied by `acknowledge_or_validate` through the coalesced turn, as an
   on-stream acknowledgement is (ADR-0413 decision 2). Frames flow while it is
   applied. If the turn refuses, the stream closes with that typed refusal, as
   it does for an on-stream acknowledgement. The cutover report of the open is
   recorded when the acknowledgement is applied, as it is today. An `Attach`
   open still attaches before it serves, once per bootstrap.
3. **The freeze is unchanged.** The open's acknowledgement passes the same
   admission as any acknowledgement (`cutover_quorum.rs:525-542`). Admitted
   before the freeze, it holds its admission until it ends, and the freeze
   drains it before P is read. Admitted after, it is validated read-only
   against the stored hold, and no hold row advances (ADR-0380 decisions 5 and
   8). The vote check under the report lock (ADR-0387 decision 6a) still
   happens at the follower before the open is sent. No acknowledgement path is
   added or reordered; one more acknowledgement takes the existing one.
4. **Reclamation keeps a completed validation.** ADR-0296 decision 9 revokes
   reuse on lost qualification. The source's own closed history reclamation no
   longer counts as such a loss, whichever commit path ran it: checkpointed,
   checkpointed online or journaled. A completed validation rebases across it
   with the checks `rebase_own_deletion` makes
   (`changelog_v3_retained_validation.rs:299-345`). The lineage and anchor are
   equal. `minimum_resume` advanced by at most one bounded page. The
   reclamation receipt is validated canonically, and the deleted evidence is
   dropped. This holds when the walk is held by a prepared acknowledgement,
   and when the qualification epoch moved only through that reclamation. A
   `ChangedQualification` yield at the writer turn returns the request to
   preparation with its completed validation intact. Only preparation's
   `continue_source` decides whether to reuse it. Every other cause still
   revokes, and decisions 3 and 9's validators are unchanged.
5. **Measured.** WP-1008 counts each `ChangedQualification` yield by closed
   cause in a test-only counter, on the RED run and after the change. If a
   cause outside decision 4 accounts for the stall, the package stops for
   review and does not widen decision 4. A caught-up follower's turn then stays
   foreground, as ADR-0296 Amendment 1 decision 1 intends. Catch-up validation
   of a lagging follower stays paced (Amendment 1 decision 2). Under decision 2
   that pacing delays only the hold's advance, never its frames.
6. **Text.** The acceptance commit changes SPEC `REP-003`. After "A stream or
   acknowledgement carrying a stale epoch or foreign incarnation MUST be
   refused with a typed outcome." it inserts: "A request deadline MUST bound
   only a stream's establishment; an established stream MUST end only at its
   idle or lifetime limit, a refusal, cancellation or transport liveness
   failure, and the source MUST NOT withhold a frame while any acknowledgement,
   including the one its open carries, is being recorded." `REP-004` and
   `REP-006` are unchanged. Their waits and release rules hold, and decisions
   2 and 4 shorten them.

## Options considered

1. **Only decision 1, no per-request deadline on the stream:** busy streams stop
   ending. A stream that ends at the idle or lifetime limit still reopens
   behind a turn. A lagging follower, whose turns are paced by design, still
   stalls at each reopen. Necessary, but not sufficient.
2. **Only decision 2, delivery decoupled from the open's acknowledgement:** this
   alone passes the RED test. Streams would still be cut every 30 s, costing
   two audit rows, one hold receipt and a reconnect per follower each time, and
   ADR-0413's premise would stay false. Necessary, but not sufficient.
3. **Only decision 4, validation kept across reclamation:** turns return to about
   10 ms, so a reopen waits briefly. Delivery would still depend on
   acknowledgement latency, against PostgreSQL and Raft practice, and a paced
   catch-up turn would still stall a lagging follower. Not sufficient, but it
   is the only option that helps quorum release, which counts persisted holds.
4. **Raise the request limit for replication:** this moves the cut and keeps
   the coupling. Rejected as a workaround.
5. **Replace the idle close with keepalive items, as PostgreSQL does:** this
   is a wire change with no bearing on this defect, since a quiet stream that
   reopens behind a fast turn costs milliseconds. Deferred.
6. **Decisions 1, 2 and 4 together:** selected.

## Consequences

- Frame delivery stops depending on acknowledgement latency: a follower's
  applied frontier trails the primary by apply time even while its hold
  advance is paced or in flight. The 41 s stall becomes a reconnect at the
  lifetime limit.
- A stream carrying frames is established once per 15 minutes rather than once
  per 30 s. Its audit is two rows per establishment, and a quiet stream still
  re-establishes at the idle limit, as ADR-0413 states.
- Under quorum acknowledgement, a caught-up follower's hold advances in one
  foreground turn while reclamation runs, so releases stop timing out behind
  30 to 40 s turns. Decision 5 measures this.
- A cutover report rides only an open, so a changed report ends the stream.
  The new open does not block, so that costs one reconnect.
- No wire, durable format or public surface changes, and no fixtures are
  regenerated. Option 5 is deferred.

## Standing design tests

- **Interface safety:** no application, CLI, MCP or SDK surface changes. The
  stream's client half still expresses only acknowledgements for its own hold
  and lineage. No caller can choose a stream lifetime above the source's
  limit, skip ADR-0296 validation, or have frames gated or ungated. The
  replication permission stays administrative.
- **Scale:** streams stay at most 16, each bounded by the idle limit, the
  15-minute lifetime and transport keepalive. One acknowledgement is in flight
  per hold, and later ones coalesce. Keeping a validation across reclamation
  adds no pin, certificate or cache beyond ADR-0296 decision 4's limits.

## Checks

- `a_sparse_database_keeps_tracking_while_an_acknowledgement_turn_is_in_flight`
  (`tests/replication_follower/stream_lifetime.rs`), written first and RED on
  94ca35683 as above. It must pass with every write applied within 5 s.
- A real-daemon test `a_busy_stream_outlives_the_request_deadline`. One stream
  carries continuous writes for at least 90 s under production durability,
  with exactly one `Started` and `Succeeded` pair. It is RED on main.
- A real-daemon test `an_acknowledging_open_serves_frames_while_its_turn_rests`.
  The follower restarts while a turn is held by the fixture, and its next
  write is applied within 5 s. This proves decision 2 apart from decision 1.
- Server tests: an open whose turn refuses closes the stream with that typed
  refusal. An open acknowledgement admitted before a freeze drains before P is
  read, and one admitted after advances no hold row. A changed cutover report
  ends the stream and is recorded by the next open.
- A storage test `a_completed_validation_survives_its_own_reclamation_between_preparation_and_submission`,
  one for each reclamation path. The next acknowledgement reads no retained row
  outside the new receipts and takes no pacing rest. An unclassified
  publication still revokes.
- The endurance campaign that showed the stall, plus a quorum run with
  reclamation active. Neither shows an apply gap over 1 s, an
  `RDB-PROJECTION-0103` refusal or an `OutcomeUnknown` release, and decision
  5's cause counts are recorded in the closure.
