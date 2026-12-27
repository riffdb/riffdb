---
adr: "0442"
title: Bounded Recovery for Attached V3 Followers and Certified V3 Promotions
status: accepted
tier: guarantee
date: 2026-12-27
accepted: "2026-12-27"
acceptance: 'maintainer, in session, 2026-12-27: "approved"'
requires: [ADR-0093, ADR-0182, ADR-0275, ADR-0379, ADR-0385, ADR-0420, ADR-0438, ADR-0441]
amends: [ADR-0093, ADR-0182, ADR-0379, ADR-0441]
supersedes: []
requirements: [REC-005, REC-006, STO-031, REP-005, PRT-002]
packages: [WP-975]
obligations:
  - id: OBL-0442-1
    package: WP-975
    proof: attached_v3_follower_reopen_and_fork_anchor_crossing_use_bounded_startup_and_preserve_bootstrap_scrub
    says: 'An already-attached catalog V3 follower whose META_RECORD_REGISTRY is completed for the current incarnation (or the verified fork-anchor predecessor incarnation at history.tail == history.anchor) reopens via bounded dirty startup and bounded projection recovery without a population walk, while newly bootstrapped followers still run the complete ADR-0093 offline scrub before attachment and corrupted bounded roots fail closed.'
  - id: OBL-0442-2
    package: WP-975
    proof: certified_v3_promotion_uses_bounded_validation_with_registry_only_stamp_and_background_scrub
    says: 'A live catalog V3 promotion whose META_RECORD_REGISTRY is completed for the current or verified fork-anchor predecessor incarnation validates initial cutover roots, bounded dirty roots, retention watermark/tombstone chain, and bounded catalog history before ADR-0379 PromotionRetirement, stamps only the ADR-0438 registry-only completion receipt on Fork promotions (never fabricating a validated-prefix checkpoint without a full walk), starts the ADR-0182 background complete scrub on primary readiness, and falls back to complete OfflineIntegrityScrub when the registry is uncertified or during backup restore and offline conversion.'
review_triggers:
  - Newly bootstrapped followers (RedbBootstrapMaterializer::finish().validate), backup restore verification (staged_promotion.rs), offline conversion (riffdbd --convert-storage), or riffdb storage scrub skip or weaken the complete OfflineIntegrityScrub walk.
  - An attached follower or live promotion takes bounded recovery when META_RECORD_REGISTRY lacks current_record_registry_digest or a verified completion witness for the exact current or fork-anchor predecessor incarnation.
  - Bounded fork-anchor crossing mutates META_RECORD_REGISTRY on the follower prior to tailing the primary's registry-completion frame, or bounded promotion writes a META_VALIDATED_PREFIX_CHECKPOINT without a complete walk.
  - A promoted primary opened via bounded promotion validation skips launching the ADR-0182 background complete scrub or converts row corruption outside bounded roots into absence, a business outcome, or repair.
  - Any ADR-0379 retirement fence, Succeeded external receipt join, contradictory receipt refusal, or PromotionRetirement three-row closed transaction shape is weakened.
---
# ADR-0442: Bounded Recovery for Attached V3 Followers and Certified V3 Promotions

## Context

`ADR-0182` made primary dirty recovery `O(1)` in database size (journal-suffix
replay plus bounded-root validation, fail-closed per-row validation on first
access, and an automatic post-readiness background complete scrub) because
`O(N)` population walks on the readiness path cannot satisfy HA recovery-time
objectives at production scale.

During the `WP-975` (`ADR-0385`) 24-hour C4D endurance trial (`campaign-v030-v20`,
`451k–478k` commits, 9 hours in), `ADR-0441` eliminated duplicate primary
promotion walks (`bounded_dirty=true`, `reconcile_ms = 15.26–16.98 s`), yet
`c0124-p1` lossless switchover took `47.19 s` (exceeding the `30 s` ceiling)
and `Fork` failovers took `53–54 s` (projected past `60 s` by hour 12). Two
remaining `O(N)` population walks sit directly on the live HA critical path:

1. **Follower reopen (`24.5 s` at 450k -> `~75 s` at 1.3M commits):**
   `open_redb_follower_startup_with_profiles_cancellable` runs
   `recover_follower_projections` (`begin_offline_bootstrap_scrub` -> full
   `validate_retained_history` + full `validate_catalog_history`, `~10 s`) and
   then `begin_structural_evidence_cancellable` (`~14.6 s`), which declines
   bounded dirty startup solely because `!self.shared.is_follower_mode()`
   (`startup.rs:1113`) and `bounded_startup` (`store_follower.rs:473`) remain
   blocked — even though `ADR-0093` already ran a complete offline scrub at
   bootstrap and `ADR-0420` made `COMMAND_LOCATORS` durable so the applier
   builds no startup directory (`store_follower.rs:477`). Every switchover,
   fork crossing, and follower restart stalls all surviving followers for
   `22–26 s` (`75 s` at hour 24) before any follower can acknowledge the first
   quorum write. Bootstrap (`P3`/`P4`) also executes three full walks in series.
2. **Live promotion validation (`15.26 s` at 451k -> `~44 s` at 1.3M commits ->
   minutes at multi-million-commit production scale):**
   `ADR-0379` Decision 4 runs a synchronous full `OfflineIntegrityScrub` inside
   `reconcile_committed_promotion` before committing `PromotionRetirement`. Even
   with `0.1 s` follower reopens and multi-core parallelization, an `O(N)` full
   population walk on live promotion cannot sustain `< 30 s` switchover or
   `< 60 s` failover as history grows to 1.3M commits and beyond in real-world
   deployments.

## Decision

Extend `ADR-0182`'s bounded recovery model (`O(1)` bounded-root validation +
fail-closed first-access row validation + automatic background complete scrub)
to already-attached catalog V3 followers and already-certified live catalog V3
promotions, while keeping full `OfflineIntegrityScrub` unconditional on
bootstrap, backup restore, offline conversion, uncertified stores, and explicit
offline scrub.

1. **Bounded dirty startup and projection recovery for already-attached V3
   followers (amends `ADR-0093` reopen path and `ADR-0182`).**
   - Newly bootstrapped followers (`RedbBootstrapMaterializer::finish().validate`)
     continue to execute the complete `ADR-0093` `OfflineIntegrityScrub` before
     attachment.
   - An already-attached catalog V3 follower (`is_attached == true`,
     `v3_active == true`) opening with `EvidenceOpenPurpose::Startup` qualifies
     for `ADR-0182` bounded dirty startup when `META_RECORD_REGISTRY` has
     `current_record_registry_digest()` and either:
     - `registry.completed_for(database_id, history_incarnation, current_digest)`,
       or
     - the follower sits at an exact fork anchor (`history.tail() ==
       history.anchor()`) whose `HISTORY` anchor receipt verifies
       `anchor.predecessor.lineage().history_incarnation()` and
       `registry.completed_for(database_id, predecessor_incarnation,
       current_digest)`. The follower never mutates `META_RECORD_REGISTRY`
       during fork crossing, so tailing the primary's subsequent `ADR-0441`
       registry-completion frame satisfies exact predecessor checking.
   - `RedbFollowerStore::begin_projection_recovery` opens with
     `EvidenceOpenPurpose::Startup` (taking the bounded catalog preflight when
     eligible, and falling back to full validation otherwise); archive restore
     preparation (`archive_preparation.rs`) retains explicit
     `OfflineIntegrityScrub`.
   - `RedbDormantPorts::into_follower_after_catalog_validation_cancellable`
     admits `bounded_startup` for an attached V3 follower that completed bounded
     dirty startup (requiring no startup directory under `ADR-0420`). Followers
     lacking a current certified registry fail closed to the complete walk.
2. **Bounded validation for certified live catalog V3 promotions (amends
   `ADR-0379` Decision 4, `ADR-0441` Decision 2, and `SPEC 13.5` / `PRT-002`).**
   - Inside live `reconcile_committed_promotion` (`validates && retires`) on
     initial cutover roots, when `v3_active`, `META_RECORD_REGISTRY` has
     `current_record_registry_digest()`, and `registry.completed_for` holds for
     the exact current incarnation (`Continue`) or the fork anchor receipt's
     verified predecessor incarnation (`Fork`), `validate_committed_promotion`
     performs **bounded promotion validation**:
     1. `PromotionValidationBinding::require_initial_cutover` (V3 roots,
        `!is_attached`, primary admission lineage with `fence().is_none()`,
        exact `AUDIT` control row, and `promotion_cutover::validate_record`
        over `AUDIT`, `AUDIT_BY_REQUEST`, and the `HISTORY` anchor),
     2. `validate_bounded_dirty_roots` (`META`, active catalog, query/reactive
        modules),
     3. retention watermark hash and tombstone-chain verification, and
     4. bounded catalog history validation (all contract bundles, migration
        edges, and active catalog pointer via `validate_catalog_history`).
   - All `ADR-0379` external-receipt durability, `Succeeded` join,
     contradictory-receipt fencing, and closed three-row `PromotionRetirement`
     invariants remain unchanged.
   - When bounded promotion validation succeeded on a `Fork` promotion,
     `stamp_validated_promotion_registry` carries the zero-V1-index registry
     witness forward to `new_incarnation` using **only** `ADR-0438`'s bounded
     `plan_registry_only_completion_receipt` (one `META_RECORD_REGISTRY`
     mutation) and **never** writes a `META_VALIDATED_PREFIX_CHECKPOINT`
     without a complete walk.
   - Immediately upon primary readiness, the promoted primary starts the
     `ADR-0182` background complete scrub over the full population (`scrub`
     health component `pending -> running -> complete` / `failed` with incident;
     every row outside bounded roots fails closed on first access per `ADR-0182`
     Decision 2).
   - Uncertified/legacy stores in `reconcile_committed_promotion`, backup
     restore verification (`staged_promotion.rs`), offline conversion
     (`riffdbd --convert-storage`), and `riffdb storage scrub` keep the full
     `OfflineIntegrityScrub` walk unconditionally.
3. **Proposed `SPEC.md` amendment (applied in the acceptance commit):**
   - Update `SPEC 13.5` (lines 6920–6925) and `PRT-002` so that for a catalog
     V3 promotion whose predecessor lineage already holds a current completed
     record-registry certification, promotion validation before retirement is
     the `ADR-0182` bounded root, anchor, retention, and catalog proof backed by
     fail-closed first-access row validation and the post-readiness background
     complete scrub, while uncertified stores, backup restores, and offline
     conversions continue to require complete offline validation before
     retirement.

## Options considered

1. **Keep `O(N)` full population walk in `validate_committed_promotion` and
   parallelize remaining phases (`COMMITS`, `single_commit_pass`,
   `catalog_history`):** rejected as the sole solution. Even a 3× speedup leaves
   live switchover/failover `O(N)` with database size (~15 s at 1.3M commits,
   exceeding 30 s/60 s again at 3–5M commits in real-world production).
2. **Skip validation on `Continue` switchovers only, keep `O(N)` on `Fork`:**
   rejected. `Fork` failovers at 1.3M–5M commits would still exceed the `60 s`
   failover ceiling in real-world deployments.
3. **Mutate `META_RECORD_REGISTRY` during follower fork-anchor crossing:**
   rejected. Breaks V3 `check_predecessor` when the follower subsequently tails
   the primary's `stamp_validated_promotion_registry` transaction. Verifying the
   anchor receipt's predecessor incarnation at `history.tail() ==
   history.anchor()` is `O(1)` and keeps exact V3 history equivalence.

## Consequences

- Follower reopen (switchover repoint, fork crossing, restart) and live
  promotion validation (`Continue` and `Fork`) become `O(1)` in database size
  (`~0.1–0.5 s`), bringing `P1` switchovers to `~1–3 s` (`< 30 s`), `Fork`
  failovers to `~15 s` (`< 60 s`), follower restarts to `~1–2 s` (`< 120 s`),
  and removing two redundant full walks from `P3`/`P4` bootstrap.
- **Protection trade-off (identical to `ADR-0182`):** latent media corruption
  in a row outside the bounded roots on a certified attached V3 follower is
  detected fail-closed on first access and by the post-promotion background
  complete scrub (degrading `Storage` with an incident ID), rather than
  synchronously blocking live failover/switchover readiness. Operators who want
  synchronous full population assurance retain `riffdb storage scrub`, and
  bootstrap, backup restore, and offline conversion remain full walks.
- Existing internal unit test
  `committed_promotion_full_validation_refuses_corruption_outside_anchor_roots`
  will be split/updated to prove (a) uncertified stores and backup/offline
  promotion scrub still refuse non-root corruption synchronously, and (b)
  certified live promotions refuse bounded-root/anchor corruption synchronously
  and fail closed on first access / background scrub for non-root corruption.

## Standing design tests

- **Interface safety:** No public API, CLI flag, config field, or opt-out knob
  is added. Callers cannot skip validation or forge registry completion;
  uncertified stores fail closed to the complete walk.
- **Scale:** Both follower reopen and certified live promotion allocate only
  bounded-root and active-catalog state (`O(1)` in entity/commit count, strictly
  within `ADR-0182`'s 64 MiB ceiling), and fork registry stamping emits one
  bounded `META_RECORD_REGISTRY` mutation (`ADR-0438`).

## Checks

- Boundary regressions `OBL-0442-1` and `OBL-0442-2` in
  `crates/riffdb-storage-redb/tests/cached_parallel_reciprocal_validation.rs`.
- Full storage/server promotion, follower, and scrub test suites +
  `./scripts/seam-sim-sweep --self-test && ./scripts/seam-sim-sweep --budget change`.
- Governance checks (`check-adr-form`, `check-adr-obligations`,
  `check-acceptance-commits`, `acceptance --wp WP-975`) and C4D endurance
  qualification (`WP-975`).
