---
adr: "0420"
title: Command Locators Live In redb
status: accepted
tier: guarantee
date: 2026-12-03
accepted: "2026-12-03"
acceptance: 'maintainer, in session, 2026-12-03: exact text accepted as it stands at cc23a321e; Amendment 1 accepted in session, 2026-12-04, exact text as it stands at 69d0dc8e6; Amendment 2 accepted in session, 2026-12-04, exact text as it stands at f3a527f6b; Amendment 3 accepted in session, 2026-12-05, exact text as it stands at cdc9b62d4; Amendment 4 accepted in session, 2026-12-05, exact text as it stands at 15616ff2f; Amendment 5 accepted in session, 2026-12-05, exact text as it stands at 4fa5c5914; Amendment 6 accepted in session, 2026-12-05, exact text as it stands at 643296663; Amendment 7 accepted in session, 2026-12-05, exact text as it stands at 2e6900ae4'
requires: [ADR-0327, ADR-0244, ADR-0263, ADR-0335, ADR-0417, ADR-0418, ADR-0399, ADR-0182, ADR-0104, ADR-0165]
amends:
  - ADR-0327 decisions 1 to 3 and 5 to 10, by replacing snapshot-owned in-memory locator generations and the process locator pool with redb rows read through each reader's composite view; OBL-0327-1 and OBL-0327-2 stand, OBL-0327-3 to 6 are withdrawn (decision 11).
  - ADR-0244 decision 1, by restoring durable locator rows, written at materialization rather than on the foreground write path; its decisions 2 to 4 stand.
  - ADR-0335 decisions 2 and 3, by withdrawing the locator.riffsnapshot sidecar and its suffix fold.
supersedes: []
requirements: [TXN-042, STO-031, STO-032, REC-001, REC-005]
packages: [WP-1015, WP-1016]
obligations:
  - id: OBL-0420-1
    package: WP-1015
    proof: writes_past_the_former_locator_ceiling_keep_memory_flat
    says: A real daemon writes past the former ceiling (lowered by a test-fixtures hook for RED) and every outcome and provenance still resolves, with locator memory independent of history.
  - id: OBL-0420-2
    package: WP-1015
    proof: captured_read_keeps_outcome_and_provenance_after_online_retention
    says: A read pinned before online retention prunes a command still returns its original outcome and provenance; a later read gets the retained views.
  - id: OBL-0420-3
    package: WP-1015
    proof: locator_rows_commit_with_their_command_at_every_crash_point
    says: Kills around frame sync, checkpoint commit and header write leave exactly the rows of every acknowledged command, and none without one, on two reopens.
  - id: OBL-0420-4
    package: WP-1015
    proof: online_retention_removes_every_locator_row_of_a_pruned_command
    says: After online pruning the table holds rows only for retained commands, and pruned commands answer from retained views.
  - id: OBL-0420-5
    package: WP-1015
    proof: reopen_reaches_readiness_without_locator_construction
    says: A reopened store serves writes and locator reads at readiness with no locator construction, independent of retained history.
  - id: OBL-0420-6
    package: WP-1016
    proof: storage_capacity_refusals_are_typed_and_logged
    says: Overlay pressure refuses RDB-CAPACITY-0101 and exhausted storage RDB-CAPACITY-0102, each with one RDB-LOG-0311 line, never StorageUnavailable.
  - id: OBL-0420-7
    package: WP-1015
    proof: cached_locator_never_answers_for_another_view
    says: A cached row for a later, pruned or reused key never answers an older or newer view, and a cache miss never answers absence.
  - id: OBL-0420-8
    package: WP-1015
    proof: a_store_without_the_locator_table_is_refused_before_open
    says: Format preflight refuses every earlier store, backup and archive before engine open.
  - id: OBL-0420-9
    package: WP-1015
    proof: a_reopen_after_delivering_a_backlog_enumerates_only_the_backlog
    says: Amendment 1 item 6.
  - id: OBL-0420-10
    package: WP-1015
    proof: a_checkpoint_writes_exactly_the_rows_its_writer_derived
    says: Amendment 3 item 3.
  - id: OBL-0420-12
    package: WP-1015
    proof: a_hardened_reopen_derives_the_rows_past_the_fold_watermark
    says: Amendment 5 item 5.
  - id: OBL-0420-13
    package: WP-1015
    proof: a_standard_reopen_derives_the_rows_past_the_fold_watermark
    says: Amendment 7 item 4.
review_triggers:
  - A locator answer, including absence, comes from anything other than the reader's own composite view, or a cache entry answers absence.
  - A command's locator rows can become durable in a different redb transaction or journal frame from the command, other than a direct commit's fold (Amendment 5) or a Standard checkpoint's locator fold (Amendment 7), or a frame carries a derived locator put.
  - Startup builds, loads or folds a locator directory before readiness, or a locator-dependent operation waits on construction.
  - Any refusal on the locator path reaches a caller as StorageUnavailable or without its log reason.
  - Standard writes at 32 or 1 clients regress outside the C3D host's spread, or locator memory grows with retained history.
---
# ADR-0420: Command Locators Live In redb

## Context

Each command's six exact locators (idempotency, provenance, audit sequence, audit request,
event route, pending outbox) live in the process-wide `NativeLocatorPool` (ADR-0327), as
immutable trees in snapshot-owned generations derived from segment manifests. On 2026-12-03 a
PublishDocument command charged about 5.5 KB there. The charge is linear in retained commands, the
pool is shared by every database in a daemon, and its compiled ordinary ceiling (448 MiB in
ADR-0327 decision 3, raised to 3,584 MiB by 200d50f67) is reached at about 660,000 commands at 32
clients locally and 900,000 on a bench host. The refusal at `Budget::admit`, reached through
`prepare_delta` and the construction decoder, surfaces as untyped `StorageUnavailable` with no log
line, against ADR-0327's own consequence of a typed refusal. Retention does not help: the default
is `Hold`, and with `retained_sequences = 100000` the run failed at the same point. A reopen of
that store rebuilt about 3.49 GB of locator ownership before readiness (port activation 29.9 s of
32.9 s). ADR-0327 Consequences deferred "durable index snapshots"; the maintainer ruled on
2026-12-03 for a durable locator: rows in redb, written with their command, and a bounded cache.

Measured for this record (workstation, redb 4.4 fork, 12 MiB page cache as in production, scratch
probe not committed): a checkpoint-shaped transaction of 65,536 commands adds 6 locator rows per
command for 14.7 µs per command of insert and 2.2 µs of commit at 2.1 million commands (12.6
million rows), against 38.7 µs for a synthetic baseline of one 1 KiB entity, two index rows and
a history stub. A point read in a read transaction costs 2.65 µs hit or miss single-threaded and
10 µs per thread at 32 threads (3.15 million reads per second aggregate), against 0.77 µs for an
in-memory ordered map of 2.1 million keys; a larger redb page cache does not change it, because
random keys miss any cache of that size (256 MiB: 2.0 µs). The table takes 478 bytes of redb
file per command, fragmentation included, against about 5.5 KB of memory today. On main
(49ab53dd6, profiling build), perf-surface base PublishDocument spends 88.3 µs of writer time
per document at 32 clients (5,629 per second, p99 14.5 ms) and 220.5 µs at 1 client (559 per second, p99 5.47 ms).
So one added point read is at most about 3% of writer time, and the checkpoint rows about 10% of
one core at that rate. The writer time generation publication costs today, which this record
removes, was not isolated (perf events are denied on the workstation); WP-1015 measures it.

## Decision

1. **One table.** redb gains one authoritative table, `COMMAND_LOCATORS`. Its key is a closed
   kind byte (1 idempotency, 2 provenance, 3 audit sequence, 4 audit request, 5 event route,
   6 pending outbox) followed by that kind's exact manifest key, the bytes
   `expected_manifest_key` produces today. Its value is a fixed 15-byte versioned record: the
   segment's first commit sequence, command ordinal, member and member ordinal. The six kinds
   keep one shape and one validation rule (ADR-0165 decision 1); a request-scoped audit scan is a
   range scan of its kind and request prefix. The rows stay out of `IDEMPOTENCY`, `PROVENANCE`
   and `AUDIT_BY_REQUEST`, whose physical emptiness ADR-0085's counts rely on (ADR-0165
   decision 2). No second segment directory exists: `COMMITS`, with ADR-0263 stubs, already maps
   a first sequence to its segment.
2. **Written with the command.** Locator rows are a pure function of a segment's canonical
   manifest. Every transaction that writes a `COMMITS` row or stub writes that segment's rows in
   the same redb transaction: the Standard checkpoint that materializes a frame, a Hardened or
   direct-lane commit, follower materialization and restore. Under Standard the frame is the
   command's atomic unit (TXN-042), so the rows are durable with it by derivation: no frame tag,
   frame byte or writer encoding is added, and checkpoint and recovery re-derive the same rows
   from the same segment. Inserts do not pre-read (ADR-0165 decision 4); redb's returned prior
   value, if any, differing from the new one is typed corruption.
3. **The suffix.** When the writer stages a segment it adds the segment's derived rows to the
   overlay as `COMMAND_LOCATORS` puts, from the manifest it already holds, charged to the
   unchanged 256 MiB overlay ceiling; ADR-0417's 128 MiB overlay trigger bounds them. Replay of
   `(C, P]` derives the same entries. A command frame never carries a locator put, and a
   decoded frame that does is typed corruption; the only locator mutation a frame carries is a
   prune's delete (decision 7). Outbox and consumer frames (ADR-0418) touch no locator row:
   every kind is immutable for its command's lifetime, and delivery state stays in
   `OUTBOX_STATUS`.
4. **Same-view lookup.** Every locator read resolves through the reader's composite view: its
   overlay entry, else its redb read transaction. Both are immutable for the pin, so the
   same-view rule of ADR-0104 and ADR-0327 holds by construction, and absence from both is
   authoritative absence for that view, since no partial directory exists. Followers, archive,
   restored and static readers read their own redb and overlay the same way. Every exact key,
   member, ordinal and reciprocal check stays, and a row that names a segment lacking its key is
   typed corruption, never absence (ADR-0165 decision 3, ADR-0244 decision 2).
5. **What is removed.** `NativeLocatorPool` and its ceilings, `LocatorGeneration`, generation
   publication and `prepare_delta`, `LocatorCapability`'s pending and invalid states, the
   retirement queue, per-snapshot locator ownership, the locator construction decoder, the
   background manifest rebuild and `locator.riffsnapshot`. ADR-0266 provider accounting that
   rides the pool's family moves to the provider budget's own family; no provider, overlay,
   payload-cache or recovery-scratch ceiling changes.
6. **Bounded cache.** One process-wide positive cache maps (database, incarnation, kind, exact
   key) to a row value: 16 MiB compiled, counted in entry bytes, evicted least recently used,
   never refusing and never charged to a bound that can refuse a write. Only rows read from
   redb or published from a durable frame enter it. A hit answers only after the reader resolves
   the named segment in its own view and the reciprocal check matches; a segment absent from the
   view, or a mismatch, discards the entry and falls through to decision 4. A miss is never
   absence. Idempotency checks for new keys miss by design and pay the point read.
7. **Retention.** The journaled prune transition (ADR-0263 Amendment 5) deletes every locator row
   of each command it covers as explicit mutations with expected before-images, beside the
   retained outcome, provenance, audit and route views it already materializes; a missing row is
   typed corruption. At most 256 sequences per step (STO-031), so at most 1,536 deletes. Hardened
   and offline retention delete them in their existing transactions. Pruned commands answer from
   the retained views. A read pinned before the prune keeps its redb root and the extent custody
   ADR-0263 Amendment 4 already holds, so it keeps its original outcome and provenance
   (OBL-0327-1, OBL-0327-2). The table holds rows only for retained commands, on disk.
8. **Typed capacity refusal.** No locator bound remains in memory. A write that cannot stage
   because the overlay is at its admission bound waits off the lease for the in-flight
   checkpoint as today; if its deadline expires first it is refused before durability as
   `Overloaded`, `RDB-CAPACITY-0101`, action `retry_later`. When a checkpoint or extent
   allocation fails for exhausted storage, later writes are refused before durability with a new
   code, `StorageCapacityExhausted`, `RDB-CAPACITY-0102`, message "database storage capacity is
   exhausted", category `capacity`, action `contact_operator`, fix `free_storage_or_retain_less`.
   Each refusal emits the daemon event `RDB-LOG-0311`, "writes refused for storage capacity",
   WARN, component storage, with the database alias and a closed reason (`overlay_ceiling`,
   `storage_exhausted`), at most once a minute per reason and database, carrying no key, value,
   path or principal. Neither surfaces as `StorageUnavailable`; acknowledged writes are untouched.
9. **Startup.** Open builds, loads and folds no locator directory. Bounded startup replays
   `(C, P]` into the overlay as today (decision 3), so locator reads and writes are served at
   readiness. Complete validation and the background scrub (REC-007) verify, in their existing
   bounded passes, that each retained segment's derived rows exist and that no row names a
   missing segment; a mismatch is a typed refusal under ADR-0156 section 5, never repair.
10. **Format.** The table, its value encoding and the prune frame's locator deletes change the
    durable format, so ADR-0399's writer and minimum-reader identity advance past every earlier
    store (to 6 if ADR-0418's 5 has shipped). Format preflight refuses each earlier store, backup
    and archive before engine open with `RDB-FORMAT-0101`, reason `unsupported_format`, action
    `create_new_database`. No conversion is built. Frozen vectors cover the value record, every
    kind's key and a prune frame with locator deletes.
11. **ADR-0327 obligations.** OBL-0327-1 and OBL-0327-2 stand, with OBL-0420-2 as their boundary
    proof. OBL-0327-3 to 6 are withdrawn and never reused: generation publication, the pool
    budget, last-owner release and pending capability cease to exist.

### Amendment 1: bounded prune steps and a durable pending-outbox index (accepted 2026-12-04)

WP-1015 found two gaps. First, decision 7's arithmetic and the Scale test's bound are false for
commands with events. A command owns one provenance row, at most one idempotency row, two
audit-sequence and two audit-request rows, and an event-route and a pending-outbox row per
event, and it may carry 4,096 events (`MAX_EVENT_INTENTS`). A hard cap of 1,536 deletes that
one segment can exceed would wedge the lane on that segment forever. Second, the delivery
worker's pending, undelivered and intent sets (ADR-0418 decision 4's pending-outbox transient
index) were built from the generations decision 5 removes. No durable state enumerates them in
backlog-proportional work: an event without an `OUTBOX_STATUS` row is pending (SPEC 8.6), a
delivered event keeps its `Delivered` row until retention, and status keys carry no state, so
the sets need every intent and every status, and they held every retained event in memory.

1. **Step bound.** A prune step covers at most 256 sequences (STO-031) and stops before a whole
   segment whose locator deletes would take the step past 1,536, unless that segment is the
   step's first, which is removed alone, as a segment larger than the step budget is today.
   Decoding a prune frame refuses as typed corruption more locator deletes than six per
   command its tombstone covers plus two per `EVENTS` delete, and more than 1,536 when its
   `COMMITS` deletes name more than one segment.
2. **The table.** redb gains `OUTBOX_PENDING`, derived and authoritative for enumeration only.
   Its key is a closed state byte (1 pending: no status row or `Pending`; 2 delivering; 3 dead
   letter) followed by the event's exact `OUTBOX` key; its value is one version byte, 1. An
   event has exactly one row while it is not `Delivered` and none after. A dead letter keeps
   its row in state 3: it stays undelivered, as it fences retention and counts as undelivered
   today, and an operator's redrive moves it back to state 1.
3. **Writes.** The rows are a pure function of the materialized rows, written as decision 2
   writes locator rows, in every transaction that materializes a segment or an
   `OUTBOX_STATUS` put: a segment puts state 1 for each of its events; a status put deletes
   the event's row in the state its before-image names (absence names state 1) and puts the
   new state's row unless it is `Delivered`. The writer and replay stage the same rows as
   overlay entries for the suffix (decision 3). Frames carry no index put or delete, and
   ADR-0418's frame shapes are unchanged; a decoded frame carrying one is typed corruption.
4. **Reads.** The worker's pending page is a range of state 1 in the reader's composite view,
   its undelivered page the ordered merge of states 1 to 3, the undelivered count a bounded
   count of those ranges, and `outbox_intent_last` a reverse range of kind 6. Each is
   proportional to the backlog or the page, never to history; no process holds a set of
   events. This replaces ADR-0418 decision 4's pending-outbox transient index.
5. **Retention, startup, followers, restore, format.** A prune deletes, with before-images, any
   row that remains for a pruned event. Open does no index work. Followers, restore and
   archive derive the rows as they derive locator rows. The table rides decision 10's
   writer-6 break. Complete validation and the scrub (decision 9) verify one row per
   undelivered retained event and none for a delivered or missing one.
6. **Scale test and obligation.** The Scale test reads: "a prune step deletes at most 1,536
   locator rows, or the rows of its one segment (at most six per command and two per event);
   outbox enumeration is proportional to the backlog; startup does no history-proportional
   locator or outbox work". OBL-0420-9 (owner WP-1015, proof
   `a_reopen_after_delivering_a_backlog_enumerates_only_the_backlog`): through the storage
   crate's public boundary, a backlog of undelivered events is listed after a reopen in event
   order, delivering it leaves zero pending and undelivered with `OUTBOX_PENDING` empty while
   every `OUTBOX_STATUS` row remains, and a later reopen lists nothing; the 2,000,000-command
   run's flat RSS covers memory. Interface safety is unchanged: no surface gains an option.

### Amendment 2: the prune frame counts covered events from its tombstone (accepted 2026-12-04)

WP-1015 found that Amendment 1 item 1's decode bound cannot be met as written. A segment-owned
event (ADR-0263) has no `EVENTS` row, so a prune frame removing it carries no `EVENTS` delete,
yet its event-route and pending-outbox locator rows are deleted. Counting "two per `EVENTS`
delete" refuses every valid prune of a command that emitted an event.

1. **Decode bound.** Item 1's second sentence reads: "Decoding a prune frame refuses as typed
   corruption more locator deletes than six per command plus two per event its tombstone
   covers, and more than 1,536 when its `COMMITS` deletes name more than one segment." The
   tombstone's `commits_count` and `events_count` are the covered commands and events; both
   are already checked against the frame's range and bound into the tombstone's content
   digest, and `events_count` counts segment-owned and standalone events alike.
2. **Unchanged.** The step bound, the planner's stop rule, the Scale test and every other
   decision stand. No durable shape changes.

### Amendment 3: the same-process checkpoint applies the writer's derived rows (accepted 2026-12-05)

The first C3D gate run found Standard checkpoint materialization at 122.5 us/doc against
main's 38.4. Local probes put 24.6 of 57.8 us/doc in decoding each segment again, only to
rebuild the rows the writer had already derived from the same manifest (decision 3).

1. **Same-process checkpoint.** When the checkpoint materializes a frame that this process's
   writer staged, it may write the locator and pending-outbox rows that writer derived from the
   segment's manifest. The rows are held in memory beside the staged segment's summary and are
   never encoded into a frame, receipt or stub; decision 2's transaction rule and its
   corruption check on a differing prior value are unchanged.
2. **Everything else re-derives.** Recovery, bounded-startup replay, receipts, followers,
   restore, archive and any frame whose rows the writer did not record derive the rows from
   the segment's canonical bytes, as decision 2 states.
3. **Equivalence.** The writer and decoding use one derivation, a pure function of the
   manifest. `a_canonical_segment_derives_one_row_per_manifest_entry` pins that the manifest's
   rows equal the rows decoded from the canonical segment. OBL-0420-10 (owner WP-1015, proof
   `a_checkpoint_writes_exactly_the_rows_its_writer_derived`): through a real Standard daemon,
   a checkpoint that wrote its writer's rows leaves one provenance row per command tiling the
   sequence space and no row naming a missing segment, and every acknowledged command's retry
   resolves from its own row after a reopen. No durable shape, frame or interface changes.

### Amendment 4: a direct commit applies its writer's derived rows (accepted 2026-12-05)

The second C3D gate run passed every gated Standard metric, but Hardened at 32 clients lost
41.1% of its throughput, with writer busy per document up 85.5%. With no frame, a Hardened or
direct-lane commit writes its segment on the writer, and local counters put most of the loss
in decoding that segment again inside the commit transaction, only to rebuild the rows the
writer had derived from the same manifest moments before (decision 3).

1. **Direct commit.** A Hardened or direct-lane commit of a segment this process's writer
   built writes the locator and pending-outbox rows that writer derived from the segment's
   manifest, in the same redb transaction as its `COMMITS` row. Decision 2's transaction rule
   and its corruption check on a differing prior value are unchanged.
2. **Unchanged.** Amendment 3 item 2 stands: recovery, bounded-startup replay, receipts,
   followers, restore, archive and every segment the writer did not build derive the rows
   from the segment's canonical bytes.
3. **Equivalence.** The rows come from the derivation Amendment 3 item 3 pins.
   OBL-0420-11 (owner WP-1015, proof
   `a_hardened_commit_writes_exactly_the_rows_its_writer_derived`): through a real Hardened
   daemon, no commit decodes a segment its writer built, the rows written leave one
   provenance row per command tiling the sequence space and no row naming a missing segment,
   and every acknowledged command's retry resolves from its own row after a reopen. No
   durable shape, frame or interface changes.

### Amendment 5: a direct commit defers its derived rows to a batched fold (accepted 2026-12-05)

The third C3D gate run, with Amendment 4 in the binary, still lost 39.7% of Hardened throughput
at 32 clients. The cost is in device writes, not the writer's CPU. On C3D, at 100,000 documents
and 32 clients, a Hardened run issued 5.4 device writes per document against main's 2.8; the
disk was at its write-IOPS ceiling (about 7,700 writes/s in both runs), and 7,700 / 5.4 matches
head's 1,429 documents/s. Locally, measured from redb's own `pwrite` and `fsync` calls, a commit
wrote 87% more separate extents per document at 32 clients and 58% more at 1 client. Each
commit dirties, copy-on-write, the tail leaf of every kind region, one leaf per random
idempotency key, and their branch pages. The idempotency leaves grow more scattered as
history grows. Writing those pages once per batch amortizes them. Standard already does this
at its checkpoint, which ADR-0244 decision 1 asks of every profile: "written at
materialization rather than on the foreground write path".

1. **Direct commit.** A Hardened or direct-lane commit writes its `COMMITS` row and none of
   its locator or pending-outbox rows. Its writer stages the derived rows in the overlay,
   exactly as decision 3 stages a Standard segment's rows, so every composite-view read sees
   them from the commit on. This replaces Amendment 4 item 1 and, for direct commits,
   decision 2's same-transaction rule.
2. **Fold.** A background fold writes the staged rows of committed segments, in sequence
   order, into `COMMAND_LOCATORS` and `OUTBOX_PENDING` in one redb transaction per batch. The
   same transaction advances a `META` watermark naming the last sequence whose rows it holds.
   The overlay trigger of decision 3 bounds the unfolded rows. At the ceiling the writer
   waits for the fold, as a Standard writer waits for its checkpoint. Decision 2's corruption
   check on a differing prior value is unchanged.
3. **Recovery.** Opening a store derives the rows of every segment past the watermark from
   its canonical bytes into the overlay. These are bounded, as decision 3's suffix is, so
   startup does no history-proportional work. A follower, restore and archive derive as
   before (Amendment 3 item 2).
4. **Retention.** A prune step (decision 7) covers only sequences at or below the
   watermark. A step reaching past it first waits for the fold.
5. **Proof.** OBL-0420-12 (owner WP-1015, proof
   `a_hardened_reopen_derives_the_rows_past_the_fold_watermark`): a real Hardened daemon
   killed after acknowledged commits and before their fold reopens with a watermark below
   them, and every acknowledged command's retry, provenance read and pending outbox entry
   resolves. The table then holds exactly one provenance row per command after the next
   fold. OBL-0420-11 is withdrawn with Amendment 4 item 1. The second review trigger now
   excepts a direct commit's fold. No durable shape beyond the watermark key, no frame, and
   no interface changes.

### Amendment 6: Hardened defers its rows in a deferred-rows map (accepted 2026-12-05)

Implementing Amendment 5 found that a Hardened store has no composite overlay. Its readers
read the committed redb root directly, no composite view is published, and the overlay
advances only by sealed journal frames, which a direct commit does not write. Amendment 5
item 1 is restated for the direct commit:

1. **Deferred-rows map.** A direct commit's unfolded `COMMAND_LOCATORS` and `OUTBOX_PENDING`
   rows live in an immutable, shared deferred-rows map. Each redb root epoch is published
   atomically with the map that holds every unfolded row of that root's segments, so no
   reader observes a root without its rows or rows without their segment. The fold
   publishes its root with a map that no longer holds the rows it wrote.
2. **Reads.** Only reads of those two tables merge the map over the root. That includes the
   writer's own transaction reads and outbox enumeration. A row in both must be equal;
   otherwise the read is typed corruption. Every other read is unchanged.
3. **Unchanged.** Amendment 5 items 2 to 5 stand. The map is bounded by the overlay trigger
   of decision 3, counted toward the unchanged 256 MiB ceiling. A Standard store keeps
   decision 3's overlay. No durable shape, frame or interface changes beyond Amendment 5's
   watermark key.

### Amendment 7: a Standard checkpoint defers its locator rows to the fold (accepted 2026-12-05)

The fifth C3D gate ran on a quiet host, with a precheck confirming it, so main's spread was 0.4
to 2.4%. Standard throughput at 32 clients was 5.0% below main against a 1.2% spread. Writer
busy per document was up only 1.8%. Checkpoint materialization took 19,954 to 20,168 ms per
300,000 documents against main's 11,119 to 11,526. With equal bytes reaching the disk, the
device spent 64 s writing against main's 49 s. The checkpoint's scattered page writes contend
with the journal's `fdatasync` on the one device. Each checkpoint batch inserts about 150,000
rows of the random-keyed kinds (idempotency, audit by request, event route) into a table that
grows with history, so nearly every row dirties its own leaf. Sorting a batch's rows before
inserting is already done. Locally, from redb's own `pwrite` calls, at 50,000 documents and 32
clients, the redb file received:

| Variant | MB written | Write extents |
|---|---:|---:|
| rows inserted in frame order | 294 | 28,975 |
| rows sorted, inserted once per batch | 231 | 14,210 |
| sorted, inserted once per four batches | 165 | 8,922 |
| no locator rows written (floor) | 158 | 7,589 |
| main | 142, plus a 55 MB sidecar | 5,489 |

Fewer, larger batches touch each leaf once for many rows.

1. **Checkpoint.** A Standard checkpoint writes its frames' `COMMITS` stubs and pending-outbox
   rows as decision 2 and Amendment 3 state, and none of their `COMMAND_LOCATORS` rows. Those
   rows move from the composite overlay into Amendment 6's deferred-rows map. The map's new
   contents are published atomically with the checkpoint's root. This replaces decision 2's
   same-transaction rule for a Standard segment's locator rows.
2. **Fold.** Amendment 5 item 2's fold writes them, sorted by key, and advances the same
   watermark. A Standard fold starts once the map holds 524,288 rows, about four checkpoint
   batches. The map counts toward the unchanged 256 MiB ceiling, and the writer waits at that
   ceiling as Amendment 5 item 2 states.
3. **Reads, recovery, retention.** Amendment 6 item 2 applies to a Standard store's
   `COMMAND_LOCATORS` reads. Amendment 5 items 3 and 4 apply unchanged. Opening a store derives
   the rows of at most the fold's start bound from canonical bytes, which bounds readiness
   independently of history.
4. **Proof.** OBL-0420-13 (owner WP-1015, proof
   `a_standard_reopen_derives_the_rows_past_the_fold_watermark`): a real Standard daemon is
   killed after checkpoints and before their fold. It reopens with a watermark below them, and
   every acknowledged command's retry and provenance read resolves. After the next fold, the
   table holds one provenance row per command. The second review trigger now also excepts
   this fold, and OBL-0420-13 enters the front matter with its proof. No durable shape, frame or interface changes beyond Amendment 5's watermark key.

## Options considered

1. **Raise the ceiling again:** moves the failure, still linear in history and shared across
   databases. Rejected, as ADR-0327 option 3 already reasoned.
2. **Durable rows in the foreground transaction (ADR-0165):** cost 13.5% of seed throughput when
   commands committed to redb directly. Under ADR-0263 the Standard path commits to the journal,
   so this record writes rows at materialization instead, off the writer.
3. **Locator rows encoded in each frame:** ADR-0165 measured 180 bytes of frame per command for
   four rows; derivation from the segment the frame already holds costs nothing. Rejected.
4. **Spill generations to disk, or keep the sidecar and page it:** a second index with its own
   lifetime, crash and lineage rules beside redb's. Rejected.
5. **A Bloom filter to skip misses:** would answer absence from a structure other than the view,
   for about 2 µs per write. Deferred until measurement shows the point read matters.

## Consequences

- Locator capacity scales with disk; daemon memory no longer grows with retained commands, and
  several databases no longer share one locator ceiling.
- The writer loses per-command generation path copies and gains one composite point read on the
  idempotency check, about 2 µs. The checkpoint thread gains about 17 µs per command.
- The table costs disk proportional to retained commands. Pinned roots keep redb pages longer,
  as every pinned read already does.
- One new public error code, `RDB-CAPACITY-0102`, enters the registry and every generated binding.
- Deferred: a Bloom filter; per-kind compaction; making the cache size configurable.

## Standing design tests

- **Interface safety:** no application, CLI, MCP, SDK or configuration surface gains an option.
  No caller can choose where a locator lives, skip or defer its rows, read another view's rows,
  size the cache or make it answer absence. Idempotency, provenance, audit, org scoping and
  acknowledged durability are unchanged. The one public addition is a typed refusal with a
  remedy, replacing an untyped one.
- **Scale:** memory for locators is the 16 MiB cache plus overlay entries under the existing
  256 MiB ceiling; disk grows with retained commands; a prune step deletes at most 1,536 rows;
  startup does no history-proportional locator work.

## Checks

The packages write each test first and run it RED on main.

- OBL-0420-1 in `tests/storage_recovery/`: production durability, the old ceiling lowered by a
  test-fixtures hook for RED, the cache bound and scheduled checkpoint trigger lowered for GREEN;
  32 clients write past the old ceiling, then retries return original outcomes and provenance
  reads succeed, with no refusal and a bounded locator-memory census.
- OBL-0420-2 to 5, 7 and 8 at the storage crate's public boundary or a real daemon, as named.
- OBL-0420-6 through a real daemon with a test-fixtures overlay bound and an injected storage
  exhaustion: SDK-visible codes, one log line each, redaction asserted.
- **Performance gate (WP-1015 exit).** On C3D under ADR-0239 discipline, interleaved against the
  same main revision: perf-surface base PublishDocument at 32 and at 1 client, throughput and p50
  and p99 within the host's run-to-run spread, with writer busy per document, frame bytes per
  document and checkpoint time reported; Hardened measured and reported. A sustained run past
  2,000,000 commands at 32 clients under default `Hold` retention, RSS sampled every 10 s, with
  RSS at 2,000,000 within 10% of RSS at 500,000 and no refusal, then a reopen whose readiness does
  not grow with history.
