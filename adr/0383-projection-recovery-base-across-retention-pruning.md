---
adr: "0383"
title: Projection Recovery Base Across Retention Pruning
status: withdrawn
withdrawn: "2026-11-22, maintainer: built on in-place stores and an unusable source driver; replaced on catalog V3 by ADR-0392 (ADR-0384 decision 19(a))."
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0324, ADR-0326, ADR-0248, ADR-0240, ADR-0246, ADR-0182, ADR-0017, ADR-0353, ADR-0387]
amends:
  - ADR-0248 decisions 1 and 3 by keeping a follower's generations and their
    local controls in the follower's own sidecar, so ADR-0324 rollover has
    somewhere to live.
  - ADR-0324 decision 6 (proposed) by counting a pruned range whose
    authoritative history tombstone records zero events as read.
  - ADR-0324 decision 22 (proposed) by one audited operator acceptance of a
    retained-point origin for a store that pruned before sources existed.
supersedes: []
requirements: [REC-003, PRJ-003, PRJ-004, REP-002, REP-005, REP-006, AFC-013]
packages: [WP-961, WP-962, WP-963, WP-964]
obligations:
  - id: prune-needs-source-closure
    description: A retention step is held unless every active history projection has a published authoritative source through the proposed watermark, and a kill at any source or prune edge restarts with the previous or the new complete root.
    package: WP-961
    proof: retention_is_held_without_authoritative_source_closure
  - id: rebuild-after-prune-is-seeded
    description: A projection whose sidecar is removed after commit 1 is pruned is rebuilt from its source and retained tail and served again, under both commit profiles.
    package: WP-961
    proof: a_removed_sidecar_is_rebuilt_from_the_authoritative_source_after_a_prune
  - id: foreign-sidecar-is-discarded
    description: A sidecar from another store, incarnation, or point in time is discarded on open and rebuilt from the source; no projection is deferred or left Invalid for that cause.
    package: WP-962
    proof: a_hand_copied_stale_sidecar_is_discarded_and_rebuilt
  - id: pruned-primary-first-open
    description: A previous-format primary with pruned history opens with its authoritative data intact; a projection over event-free pruned ranges is rebuilt exactly and any other reports SourceUnavailable until the operator accepts a retained origin.
    package: WP-962
    proof: a_pruned_primary_from_the_previous_format_opens_and_reports_each_projection
  - id: follower-restarts-after-prunes
    description: A follower restarts after one and after several replicated prunes under both commit profiles, and its start-up validation reaches Clean from the replicated source.
    package: WP-963
    proof: hardened_follower_restarts_after_a_replicated_retention_prune
  - id: follower-prune-apply-rolls-over
    description: A follower applies a prune frame that breaks a local generation's closure by rolling that generation over first, never by refusing the frame, across a kill at each edge.
    package: WP-963
    proof: follower_rolls_over_before_applying_a_closure_breaking_prune
  - id: bootstrap-from-a-pruned-source
    description: A fresh follower bootstraps from a primary that has pruned and converges on the source's projection rows.
    package: WP-963
    proof: a_fresh_follower_bootstraps_from_a_pruned_primary
  - id: pruned-follower-from-previous-format
    description: A previous-format follower already past a prune is refused with the typed re-bootstrap error, and its re-bootstrap succeeds.
    package: WP-963
    proof: a_pruned_follower_from_the_previous_format_requires_and_completes_rebootstrap
  - id: no-acknowledgement-before-replay
    description: A follower never acknowledges a position its active projections have not replayed, including across the online-migration generation swap.
    package: WP-963
    proof: generation_swap_replays_projections_before_acknowledging
  - id: promoted-follower-serves-and-prunes
    description: A follower promoted after a replicated prune, live or after a restart, serves correct projection rows, prunes under its own sources, and seeds a new follower.
    package: WP-964
    proof: a_follower_promoted_after_a_prune_serves_prunes_and_seeds_a_follower
  - id: former-primary-reattaches-after-a-prune
    description: Under an ADR-0387 control plane a former primary re-attached after a replicated prune, by switchover, prefix resume or suffix truncation, stops its source worker, discards or keeps each generation by the sidecar binding, and acknowledges no position its projections have not replayed.
    package: WP-964
    proof: a_former_primary_reattached_after_a_prune_rebuilds_and_acknowledges_after_replay
  - id: columnar-and-vector-survive-a-prune
    description: A follower with columnar and vector projections restarts after a replicated prune.
    package: WP-964
    proof: columnar_and_vector_follower_restarts_after_a_replicated_prune
review_triggers:
  - Any ADR-0324 review trigger.
  - A cached row, frontier, marker hash, or checksum over them seeds, validates, or certifies anything.
  - A prune frame is refused, or replication stalls, because of a follower's local projection state.
  - A validation verdict is discarded or a recovery error is collapsed into corruption.
  - A follower acknowledges a position its projections have not replayed.
  - A new changelog attribution tag or authoritative catalog version is required.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0383: Projection Recovery Base Across Retention Pruning

## Context

Premise tags: **[P]** real-daemon probe on 2026-11-21, **[R]** reading,
**[U]** unverified. After a primary prunes and the prune replicates, a follower
refuses every restart, `PromoteFollower` fails with `StorageUnavailable`, and
a fresh follower cannot bootstrap **[P]**. Follower start-up validation always
ends `FenceChanged` with the result discarded **[P]**.

ADR-0324 already decides what stands in for pruned history: a
coordinator-published authoritative replay checkpoint ("source") in four
`ReplicatedAuthoritative` namespaces, with REC-003 and PRJ-004 forbidding
derived state from establishing its authority. It is built and not wired
**[R]**: the driver, adapter and commit coordinator exist, but
`drive_source_checkpoint` has no caller outside tests, `riffdb-server` never
references it, `derived/source_base.rs` states that no seeder, Source factory
or MetadataReader exists, and seeded generations are refused. What runs is
`derived/checkpoint.rs`: a best-effort copy of cache rows with no digest,
which ADR-0324 decision 1 forbids. This record re-decides nothing in ADR-0324.
It states what is wired, what is removed, what is new, and three amendments.
An earlier draft of this record proposed a copied "base"; it was unsound and
is withdrawn.

## Decision

Citations `D<n>` are ADR-0324 decisions.

1. **Production owner.** One source worker per database runs in
   `riffdb-server` under the existing maintenance and pacing owner (D7, D24,
   D25). It calls `drive_source_checkpoint` through the existing adapter and
   coordinator, publishes a source for every active history projection, and
   republishes when a generation reaches the D17 rollover threshold or
   retention needs closure further on. No public operation reaches it.
2. **Seeding and validation.** Implement the seeder, Source factory and
   MetadataReader (D12 to D15). Generations are seeded from the selected
   published source, bind a `GenerationSourceBaseV1`, and validate from that
   base plus the contiguous tail (D14). The refusals of seeded generations in
   `validate_projection_recovery_page_from` and `require_unseeded_control` are
   removed. D17 applies to unseeded generations too, so no generation's tail,
   and therefore no validation, exceeds 131,072 applied commits.
3. **Prune fence.** Retention fencing gains the independently read minimum
   history-projection source frontier and the generation and source pins
   (D11, D18), with a hold binding `ProjectionSourceClosure`. The published
   cache frontier remains a fence and is never closure (D11).
4. **The cache copy is deleted.** `derived/checkpoint.rs`, its in-memory map,
   its writes in retention, clean close, backup and journal recovery, and
   `read_projection_recovery_checkpoint` are removed. With them go the
   Deferred path (066cec8c3), its reporting (c784362f4), and the single
   checkpoint re-read (261308d9a): under D18 a pinned generation's tail cannot
   be pruned while it validates, and a generation that still lacks closure
   takes D20, suspend and rebuild from the latest complete source **[U until
   the pins exist; if a window remains it is a D18 defect, not a retry]**.
5. **Sidecar binding (maintainer, 2026-11-21).** `<db>.derived` records the
   database id and allocation-history incarnation of its store. On open a
   sidecar whose binding differs, whose controls are ahead of the store, or
   whose generations lack base plus tail is discarded, whole or per identity,
   and rebuilt from the source (D20). A successor store that finds a
   predecessor's sidecar discards it. A `Fork` promotion, a restore, and a
   follower applying a `Fork` anchor as it re-attaches (ADR-0387 decision 10)
   change the incarnation: the binding is rewritten after that commit, and a
   crash between the two costs one rebuild. A `Continue` designation (ADR-0387
   decision 4) keeps the incarnation and the binding. `docs/upgrade-removal.md` stops
   telling operators that sidecars must move with the database.
6. **Follower generations (amends ADR-0248).** A follower's control is
   synthesized with generation 1 **[R]** and `projection_frontier` is a
   replicated namespace **[R]**, so a follower has nowhere to record the two
   generations D13 and D19 require. A follower therefore keeps its generations
   and ordinary local controls in its own sidecar, bound as in 5; which
   projections exist still comes from the active catalog. The follower's
   sidecar commit is durable before the position is acknowledged. Projection
   rows leave the follower's authoritative file.
7. **Follower prune apply.** Sources reach a follower as ordinary V3 mutations
   before the prune that depends on them (D5, D11). Before a frame that breaks
   a local generation's closure the receiver pauses and rolls that generation
   over (D19); if it cannot, the generation is suspended and rebuilt (D20).
   The frame is always applied: local projection state never refuses a prune
   or stalls replication. The check is ordering, not authority.
8. **Follower start-up validation is real.** After catch-up each retained
   generation validates under D14 against its source base and tail; storage
   accepts the follower's local control; the verdict must be Clean; a finding
   takes D20. The discarded call is removed in the same change.
9. **Acknowledge after replay.** The generation-swap path applies the frame
   tail on the reopened store and acknowledges with no projection replay
   **[R]**. It replays first. This also meets ADR-0380's condition for
   acknowledging a cutover.
10. **Bootstrap, backup, archive.** A transfer carries the source namespaces
    at its fence (D5) **[U: that the bootstrap cursor already enumerates
    them; the probe failed because no source existed]**. The candidate seeds
    from the selected root and replays the tail, or from `BeforeFirst` when
    history is complete. Backup and restore follow D21; archive and
    point-in-time replay seed the same way. No manifest change is expected.
11. **Promotion.** Inherited source ids are unchanged and never rewritten;
    a `Fork` cutover installs `Next(1)` for the new incarnation (D2), and a
    `Continue` designation installs nothing. The promoted
    store runs the worker of decision 1 from then on. Nothing is rebound.
12. **A new identity after a prune** is D22 unchanged: `SourceUnavailable`
    before the catalog changes; sources are reused when the plan hash is
    unchanged. This record only wires the check.
13. **Errors.** Kinds are preserved through `replication_bootstrap`; no
    `.map_err(|_| corrupt())`. Pruned replay is D20, a missing source is
    `SourceUnavailable`, a source digest or locator mismatch is authoritative
    corruption (D14), and `RebootstrapRequired` exists only for decision 15.
14. **Stores that pruned before sources existed: primary (maintainer:
    "primary keeps data").** First open succeeds; authoritative data is
    untouched; cache-copy rows are deleted as the local cache they are. For
    each active projection the worker builds a source from what remains.
    *Proposed amendment to D6:* a pruned range whose history tombstone records
    `events_count` zero **[R: the field exists]** is counted as read, since
    projections are event-derived; then the source is exact. Otherwise the
    projection is Invalid with `SourceUnavailable`: status and queries say so
    with the retained point, health carries one finding per identity, and
    retention stays held for it. The operator either deploys a contract
    without that projection, or runs one audited administrative acceptance.
    *Proposed amendment to D22:* acceptance publishes a source whose origin
    commitment records the retained point, and projection status shows that
    origin for the life of the identity. No cached row is consulted. The
    acceptance must fit existing registered records **[U]**; if it cannot, it
    waits for the answer ADR-0379 is waiting for, and the other path stands.
15. **Stores that pruned before sources existed: follower (maintainer:
    "followers re-bootstrap").** A follower past a prune that holds no source
    for an active projection refuses to start with `RebootstrapRequired`,
    naming the action. A follower not past a prune opens, drops the projection
    rows in its authoritative file, and rebuilds once into its sidecar.
16. **Upgrade.** Everything above changes local tables only; the format
    advances in place at open (AFC-013, ADR-0353) with no offline conversion.
    A store still on the V2 authoritative catalog takes ADR-0326's cut first
    **[U: whether any supported store is]**.
17. **Role changes under ADR-0387.** A former primary that re-attaches
    (switchover at `S_handoff + 1`, prefix resume, or suffix truncation) stops
    the worker of decision 1 before its first follower apply and opens its
    sidecar as a follower's under decision 5; a truncation leaves controls
    ahead of the store, so those generations are rebuilt (D20). Decision 9
    holds after every re-attachment. A member refused by decision 15 leaves by
    `riffdb cluster member replace`, since ADR-0387 decision 11 forbids wiping
    a member's database.

## Options considered

1. **A copied, digest-stamped base (the earlier draft).** Rejected: D1,
   REC-003, PRJ-004.
2. **Read the follower's own rows as its checkpoint.** Passes the tests
   (prototyped **[P]**) and proves nothing. Rejected.
3. **Keep follower rows in the authoritative file.** Rejected: no place for a
   second generation or a local control without a new catalog namespace.
4. **Refuse the prune frame on an uncovered follower.** Rejected: D19, and a
   cache must not stall authoritative replication.
5. **Trust cached rows once at upgrade.** Rejected by the maintainer.

## Consequences

- A promoted follower holds exactly what a primary holds: replicated
  authoritative sources and a cache validated against them.
- Durable and wire changes: the sidecar binding record; follower projection
  rows move to a sidecar; cache-copy rows are deleted; one retention hold
  binding; public error kinds `SourceUnavailable` and `RebootstrapRequired`
  where not already exposed; possibly one acceptance record (decision 14). No
  changelog attribution, catalog version, or manifest change.
- Bounds are ADR-0324's: 64 roots; 65,536 rows and 64 MiB per source; 256 MiB
  selected and 512 MiB total; one candidate and one worker per database with
  64 MiB working memory; steps of 128 rows and 4 MiB; rollover at 32,768 and
  refusal at 131,072 applied commits (D17, D23 to D25). A projection above
  65,536 groups cannot have a source, so its store cannot prune **[R: D23]**.
- Follower replay is no longer atomic with frame apply; ordering (decisions 6
  and 9) replaces it.
- Out of scope: any change to D1 to D27 beyond the two marked amendments;
  follower projection reads, `Building` in the probe **[P]**; a language
  construct for retained-origin projections; columnar and vector mechanisms,
  which read as unaffected **[R]** and get a test, not a claim.
- Open questions: (a) both proposed ADR-0324 amendments; (b) the acceptance
  record's form; (c) whether follower validation may run after readiness and
  gate only promotion; (d) whether the 65,536-row cap is acceptable as a
  retention precondition; (e) the V2-catalog premise in decision 16.
- Size: 13,000 to 18,000 changed lines with tests. WP-961 worker, seeding,
  validation, fence, cache-copy removal (5,000 to 7,000); WP-962 sidecar
  binding and pruned-primary first open (2,000 to 3,000); WP-963 follower
  sidecar, rollover, validation, bootstrap, archive, swap, re-bootstrap (4,000
  to 6,000); WP-964 promotion, activation refusal, columnar and vector tests
  (about 2,000). Built in that order.

## Standing design tests

- **Interface safety:** no public checkpoint or source operation; the one
  operator acceptance is audited, names one identity, and cannot be issued
  for a projection that has a source.
- **Scale:** every bound above is ADR-0324's and refuses rather than grows.

## Checks

- Un-ignore `hardened_follower_restarts_after_a_replicated_retention_prune`,
  add its Standard twin and several prunes; every obligation's test runs at
  the public boundary and is shown failing first.
- Process kills at each edge: source candidate, page, root, rollover, prune,
  collection (D10), sidecar discard and binding rewrite, follower rollover
  before prune apply, generation swap, promotion cutover, first open.
- Fixtures: sidecar binding; one previous-format pruned primary with an
  event-free pruned range and one without; one previous-format pruned follower.
- `./scripts/check-adr-obligations`, `./scripts/check-generated`, and
  `./scripts/acceptance --wp` for each package.
