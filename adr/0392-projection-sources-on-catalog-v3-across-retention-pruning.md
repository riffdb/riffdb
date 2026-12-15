---
adr: "0392"
title: Projection Sources On Catalog V3 Across Retention Pruning
status: accepted
tier: guarantee
date: 2026-11-22
accepted: "2026-12-15"
acceptance: 'maintainer, in session, 2026-12-15: exact revised text accepted'
requires: [ADR-0324, ADR-0248, ADR-0240, ADR-0246, ADR-0182, ADR-0017, ADR-0384, ADR-0387, ADR-0380, ADR-0399, ADR-0422]
amends:
  - ADR-0324 decision 6 by counting a retention-pruned range whose authoritative tombstone records zero events as read (decision 7).
  - ADR-0324 decision 23 by removing the per-object 65,536-row cap, so one source is bounded only by the database's source charge budgets (decision 3).
  - ADR-0248 decisions 1 and 3 by keeping a follower's history-projection generations and their local controls in the follower's own sidecar (decision 10).
  - SPEC PRJ-004 and the paragraph after it, with the exact text of docs/architecture/PROJECTION-SOURCES-V3-SPEC-TEXT.md (decision 16).
supersedes: []
requirements: [REC-003, PRJ-003, PRJ-004, REP-002, REP-005, REP-006]
packages: [WP-991, WP-992, WP-993, WP-994]
obligations:
  - id: prune-needs-source-closure
    description: A retention step is held unless every active history projection has a published authoritative source through the proposed watermark, and a kill at any source or prune edge restarts with the previous or the new complete root.
    package: WP-991
    proof: retention_is_held_without_authoritative_source_closure
  - id: rebuild-after-prune-is-seeded
    description: A projection whose sidecar is removed after commit 1 is pruned is rebuilt from its source and retained tail and served again, under both commit profiles.
    package: WP-991
    proof: a_removed_sidecar_is_rebuilt_from_the_authoritative_source_after_a_prune
  - id: incremental-source-after-a-prune
    description: After a prune, the next source of an identity is evaluated from its published prior source plus the retained tail, equals an evaluation from commit 1 on an unpruned twin, and capture accepts the non-zero watermark the prior source covers.
    package: WP-991
    proof: a_source_republished_after_a_prune_equals_a_full_evaluation_on_an_unpruned_twin
  - id: large-source-in-bounded-steps
    description: A source above 65,536 rows publishes, seeds and validates within the ADR-0324 working-memory and step bounds, and a source above the charge budget holds retention with a typed finding naming the budget.
    package: WP-991
    proof: a_source_above_one_seed_publishes_and_seeds_in_bounded_steps
  - id: publication-keeps-writer-throughput
    description: Source publication on both bench profiles stays within the measured write-throughput and p99 interference bound recorded with the evidence in this record before the package closes.
    package: WP-991
    proof: scripts/check-source-publication-interference
  - id: foreign-sidecar-is-discarded
    description: A sidecar from another store, incarnation, or point in time, or with controls ahead of the store, is discarded on open and rebuilt from the source; no projection is deferred or left Invalid for that cause.
    package: WP-992
    proof: a_hand_copied_stale_sidecar_is_discarded_and_rebuilt
  - id: pruned-store-reports-each-projection
    description: On a store whose retention pruned commits before sources existed, a projection over event-free pruned ranges gets an exact source, and any other is Invalid with SourceUnavailable in status, queries and health, with retention held for it.
    package: WP-992
    proof: a_pruned_store_reports_each_projection_and_holds_retention_for_the_unsourced
  - id: follower-restarts-after-prunes
    description: A follower restarts after one and after several replicated prunes under both commit profiles, and its start-up validation reaches Clean from the replicated source.
    package: WP-993
    proof: hardened_follower_restarts_after_a_replicated_retention_prune
  - id: follower-prune-apply-rolls-over
    description: A follower applies a prune frame that breaks a local generation's closure by rolling that generation over first, never by refusing the frame, across a kill at each edge.
    package: WP-993
    proof: follower_rolls_over_before_applying_a_closure_breaking_prune
  - id: bootstrap-from-a-pruned-source
    description: A fresh follower bootstraps from a primary that has pruned and converges on the source's projection rows.
    package: WP-993
    proof: a_fresh_follower_bootstraps_from_a_pruned_primary
  - id: acknowledgement-independent-of-projections
    description: A follower whose projection replay is stalled keeps acknowledging durable frames and quorum writes keep completing, while the ADR-0380 generation swap still replays before acknowledging C.
    package: WP-993
    proof: a_stalled_follower_projection_never_delays_acknowledgement_outside_the_generation_swap
  - id: promoted-follower-serves-and-prunes
    description: A follower promoted after a replicated prune, by Fork and by Continue, live or after a restart, serves correct projection rows, prunes under its own sources, and seeds a new follower.
    package: WP-994
    proof: a_follower_promoted_after_a_prune_serves_prunes_and_seeds_a_follower
  - id: former-primary-reattaches-after-a-prune
    description: Under an ADR-0387 control plane a former primary re-attached after a replicated prune, by switchover, prefix resume or suffix truncation, stops its source worker, discards or keeps each generation by the sidecar binding, and acknowledges under decision 12.
    package: WP-994
    proof: a_former_primary_reattached_after_a_prune_rebuilds_and_acknowledges_after_replay
  - id: columnar-and-vector-survive-a-prune
    description: A follower with columnar and vector projections restarts after a replicated prune.
    package: WP-994
    proof: columnar_and_vector_follower_restarts_after_a_replicated_prune
review_triggers:
  - Any ADR-0324 review trigger.
  - A cached row, frontier, marker hash, or checksum over them seeds, validates, or certifies a source.
  - A prune frame is refused, replication stalls, or a quorum release waits, because of a follower's local projection state.
  - A validation verdict is discarded or a recovery error is collapsed into corruption.
  - A projection without an exact source is served with an origin later than commit 1, or any retained-origin acceptance is added.
  - A new changelog attribution, authoritative catalog version, namespace or record type is required beyond ADR-0324's four source namespaces.
  - Any path reads a catalog V2 store or a non-FreshV3 store, or weakens ADR-0399's pre-1.0 format refusal.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0392: Projection Sources On Catalog V3 Across Retention Pruning

## Context

Premise tags: **[P]** probe, **[R]** reading, **[U]** unverified. After a primary prunes and the prune replicates, a follower refuses every restart, `PromoteFollower` fails with `StorageUnavailable`, and a fresh follower cannot bootstrap; follower start-up validation ends `FenceChanged` and its result is discarded (ADR-0383's probe, 2026-11-21 **[P]**). ADR-0324 decides what stands in for pruned history, a coordinator-published authoritative replay checkpoint ("source") in four `ReplicatedAuthoritative` namespaces, which exist only on catalog V3. ADR-0384 as amended by ADR-0399 (WP-970) makes Fresh V3 the only running store and refuses every earlier format before open with `RDB-FORMAT-0101`, `create_new_database`, removing offline V2-to-V3 conversion. ADR-0324's machinery was also left partly unusable as built: evaluation always starts at commit 1, capture refuses a non-zero watermark, `await_maintenance_turn` refuses instead of waiting, no seeder, reader or generation pin exists, and the per-object bound is smaller than one tenant-by-day projection **[R]**. What runs today, `derived/checkpoint.rs`, is a best-effort cache copy that ADR-0324 decision 1 forbids.

This record replaces proposed ADR-0383, withdrawn by the maintainer on 2026-11-22, and is aligned with accepted ADR-0399 (no offline conversion) and ADR-0422 (Standard follower journal acknowledgement). It carries forward ADR-0383's sidecar binding with the ADR-0387 `Fork`/`Continue` rule, its promotion rule and its former-primary re-attachment. It runs on Fresh V3 stores only and re-decides nothing in ADR-0324 beyond the three marked amendments. Citations `D<n>` are ADR-0324 decisions.

## Decision

1. **Production owner.** One source worker per database runs in `riffdb-server` under the existing maintenance and pacing owner (D7, D24, D25), on the designated primary only. `await_maintenance_turn` waits for its turn instead of refusing. It publishes a source for every active history projection and republishes when a generation reaches the D17 rollover threshold or retention needs closure further on. No public operation reaches it.
2. **Incremental evaluation (D6).** A source is evaluated from commit 1 when every commit through the fence is retained, and otherwise from the identity's selected published source plus every retained commit after it; capture accepts a non-zero retention watermark exactly when that prior source covers it. Evaluation reads commit and event records, never changelog history rows **[U: WP-991 probes first and stops if a history row is read]**. Double evaluation and digest comparison stay as built.
3. **Size (amends D23).** A source object has no row cap of its own; it is bounded by the database's fixed selected-source (256 MiB) and total source-table (512 MiB) charge budgets, with no configuration knob to raise them. Evaluation, copy, seed and validation are paged (D25, D26) within D24's 64 MiB working memory, so no step's memory grows with the source. A projection whose source would exceed the budget cannot get a source: it reports a typed finding naming the budget, and retention stays held for it.
4. **Publication.** Only the coordinator's existing source maintenance operations write source pages, roots and controls (AGENTS boundaries 5 and 6); pages are D25 steps under the pacing owner's rest ratio. WP-991 measured counterbalanced ABBA write interference under 8 concurrent client lanes with active Phase-2 publication (`release/evidence/wp-991/source-publication-interference.json`, verified by `scripts/check-source-publication-interference`) and records the standing bound of `throughput_ratio >= 0.80` and `p99_ratio <= 1.50` on both bench profiles (measured on 16-core AMD Ryzen 9 7950X: `Standard` `throughput_ratio = 1.141`, `p99_ratio = 0.940`; `Hardened` `throughput_ratio = 1.111`, `p99_ratio = 0.770`).
5. **Seeding, validation, pins (D12 to D18).** Implement the seeder, Source factory and MetadataReader. Generations seed from the selected published source, bind `GenerationSourceBaseV1`, and validate from that base plus the contiguous tail (D14); the refusals of seeded generations in `validate_projection_recovery_page_from` and `require_unseeded_control` are removed. Generation and source pins exist and join retention fencing (D18). D17 applies to unseeded generations too.
6. **Prune fence and the cache copy.** Retention fencing gains the independently read minimum history-projection source frontier and the pins, with a hold binding `ProjectionSourceClosure` (D11); the cache frontier stays a fence and is never closure. `derived/checkpoint.rs`, its in-memory map, its writes in retention, clean close, backup and journal recovery, `read_projection_recovery_checkpoint`, the Deferred path (066cec8c3), its reporting (c784362f4) and the checkpoint re-read (261308d9a) are removed; a generation without closure takes D20.
7. **Pruned ranges without a covering source (amends D6).** A pruned range whose authoritative tombstone records `events_count` zero **[R: the field exists]** counts as read, since a projection reads only events and no group changes in such a range; the source is then exact. Any other projection whose pruned input no exact source covers is Invalid with `SourceUnavailable`: status and queries say so with the retained point, health carries one finding per identity, and retention stays held for it. The remedy is a contract that removes or replaces that projection; no retained-point origin is accepted (D22 unchanged).
8. **Format identity (ADR-0399).** No offline V2-to-V3 conversion or inherited-sidecar path exists (ADR-0399 removes ADR-0384 decisions 7 to 18 and forbids non-`FreshV3` stores or pinned earlier binaries before 1.0.0). Moving follower projection state out of the authoritative store into `<db>.derived` (decision 10) and adding the sidecar binding record (decision 9) advance ADR-0399's durable format writer and minimum-reader identity, refusing earlier stores with `RDB-FORMAT-0101`, `create_new_database`.
9. **Sidecar binding.** `<db>.derived` records the database id and allocation-history incarnation of its store. On open, a sidecar whose binding differs, whose controls are ahead of the store, or whose generations lack base plus tail is discarded, whole or per identity, and rebuilt from the source (D20); a successor store discards a predecessor's sidecar. A `Fork` promotion, a restore, and a follower applying a `Fork` anchor as it re-attaches (ADR-0387 decision 10) change the incarnation: the binding is rewritten after that commit, and a crash between the two costs one rebuild. A `Continue` designation (ADR-0387 decision 4) keeps the incarnation and the binding. `docs/upgrade-removal.md` stops telling operators that sidecars must move with the database.
10. **Follower generations (amends ADR-0248).** A follower's control is synthesized with generation 1 **[R]** and `projection_frontier` is replicated **[R]**, so a follower has nowhere to record D13's and D19's two generations. It keeps its generations and ordinary local controls in its own sidecar, bound as in decision 9; which projections exist still comes from the active catalog. Projection rows leave the follower's authoritative file.
11. **Follower apply, prune and start-up.** Sources reach a follower as ordinary V3 mutations before the prune that depends on them (D5, D11). Before a frame that breaks a local generation's closure, the replayer rolls that generation over (D19), or suspends and rebuilds it (D20); the frame is always applied. After catch-up each retained generation validates under D14 against its source base and tail; the verdict must be Clean and a finding takes D20; the discarded validation call is removed.
12. **Acknowledgement.** A follower acknowledges a frame when it is authoritatively durable (journal-synced on Standard per ADR-0422, committed on Hardened); projection replay follows it in order and lags as `Lagging`, never delaying an acknowledgement, a quorum release, a prune frame or a designation (ADR-0240, D19). The one exception is ADR-0380 decision 10's generation swap, which replays projections on the successor before acknowledging C; this record makes the swap path replay, which it does not do today **[R]**. Validation (decision 11) gates only the follower's own projection reads.
13. **Bootstrap, backup, archive.** A transfer carries the source namespaces at its fence (D5) **[U: that the bootstrap cursor enumerates them]**. The candidate seeds from the selected root and replays the tail, or from `BeforeFirst` when every commit is retained. Backup and restore follow D21; archive and point-in-time replay seed the same way. No manifest change is expected.
14. **Promotion and role changes (ADR-0387).** Inherited source ids are never rewritten; a `Fork` cutover installs `Next(1)` for the new incarnation (D2) and a `Continue` designation installs nothing. The designee runs decision 1's worker from its designation on; nothing is rebound. A former primary that re-attaches (switchover at `S_handoff + 1`, prefix resume, or suffix truncation) stops that worker before its first follower apply and opens its sidecar as a follower's under decision 9; a truncation leaves controls ahead of the store, so those generations are rebuilt (D20). A member's projection state never needs a re-bootstrap; ADR-0387 decision 11 forbids wiping a member's database, and decision 20 covers every loss.
15. **New identity and errors.** A new identity after a prune is D22 unchanged: `SourceUnavailable` before the catalog changes; sources are reused when the plan hash is unchanged. Error kinds are preserved through `replication_bootstrap`, with no `.map_err(|_| corrupt())`: pruned replay is D20, a missing source is `SourceUnavailable`, and a source digest or locator mismatch is authoritative corruption (D14).
16. **SPEC wording.** The acceptance commit installs, verbatim and after ADR-0384's, ADR-0387's and ADR-0380's SPEC edits, the two passages of `docs/architecture/PROJECTION-SOURCES-V3-SPEC-TEXT.md`, whose text at the accepted revision is part of this record, in this order: an append to `PRJ-004` (decisions 2, 3 and 7: incremental evaluation, the zero-event rule, `SourceUnavailable`, the budget finding and the held retention) and the paragraph after `PRJ-004` replaced whole (decisions 10 and 12: follower generations in the sidecar and acknowledgement independent of projection replay). No package applies SPEC text for this record.

## Options considered

1. **A copied, digest-stamped base (ADR-0383's first draft):** rejected; D1, REC-003, PRJ-004.
2. **Keep offline V2-to-V3 conversion with inherited unbound sidecars:** rejected; superseded by ADR-0399's pre-1.0 format refusal (`create_new_database`).
3. **Accept a retained-point origin for an unsourced projection (ADR-0383's D22 amendment):** rejected; future-only semantics that D22 excludes.
4. **Make the 256 MiB / 512 MiB source charge budgets configurable:** rejected; fixed budgets preserve the standing interface-safety test.
5. **Segment one source into several objects under one root:** rejected; a new record shape, where removing the row cap and paging every step bounds memory the same way.
6. **Acknowledge only after projection replay (ADR-0383 decision 6):** rejected; derived apply would gate quorum release, which ADR-0240, ADR-0422 and D19 forbid.
7. **Refuse the prune frame on an uncovered follower:** rejected; D19, and a cache must not stall authoritative replication.

## Consequences

- A promoted node holds exactly what a primary holds: replicated authoritative sources and a cache validated against them.
- Durable and wire changes: the sidecar binding record; follower projection rows move to a sidecar; cache-copy rows are deleted; one retention hold binding; ADR-0399 durable format writer/min-reader advance; public error kinds `SourceUnavailable` and the budget finding where not already exposed. No attribution, catalog version, namespace or manifest change.
- Bounds are ADR-0324's except decision 3: 64 roots; fixed 256 MiB selected and 512 MiB total source charge; one candidate and one worker per database with 64 MiB working memory; steps of 128 rows and 4 MiB; rollover at 32,768 and refusal at 131,072 applied commits.
- A store with an unsourced projection never prunes while that projection is active, and its followers cannot build it either; the operator's remedy is a contract change.
- **Resolved maintainer decisions (2026-12-15):** (1) Fixed 256 MiB selected / 512 MiB total source budgets (no config knob). (2) D22 unchanged; no retained-point origin for an unsourced projection. (3) Aligned with ADR-0399: no offline conversion or inherited-sidecar path; durable format identity advances cleanly. (4) Decision 12 acknowledgement independent of projection replay on both profiles (except ADR-0380 generation swap).
- **[U] Verify first, stop if false.** WP-991: evaluation reads no history row; capture with a prior source on a pruned V3 store; the pacing owner can host a waiting turn. WP-993: the bootstrap cursor enumerates the source namespaces; follower live projection rows on the swap's commit of C. WP-994: ADR-0387's `Fork` anchor reaches a re-attaching follower as an incarnation change it can observe.
- Out of scope: follower projection reads beyond decision 12; a language construct for retained-origin projections; columnar and vector mechanisms, which read as unaffected **[R]** and get a test, not a claim.
- Size: 12,000 to 17,000 changed lines with tests across WP-991 to WP-994, built in order after WP-970 and (for WP-994) WP-984.

## Standing design tests

- **Interface safety:** no public checkpoint or source operation; no configuration prunes without source closure, raises a bound, or serves an unsourced projection under a later origin.
- **Scale:** every bound refuses rather than grows; no step's memory depends on source size; no follower acknowledgement waits on derived state.

## Checks

- Un-ignore `hardened_follower_restarts_after_a_replicated_retention_prune` and add its Standard twin and several prunes; every obligation's test runs at the public boundary and is shown failing first.
- Process kills at each edge: source candidate, page, root, rollover, prune, collection (D10), sidecar discard and binding rewrite, follower rollover before prune apply, generation swap, promotion, re-attachment and truncation.
- Fixtures: sidecar binding; pruned Fresh V3 stores with an event-free pruned range and without one; a source above 65,536 rows; ADR-0399 durable format markers and manifest.
- `scripts/check-source-publication-interference`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/check-generated`, and `./scripts/acceptance --wp` for each package.
