---
adr: "0383"
title: Projection Recovery Base Across Retention Pruning
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0248, ADR-0240, ADR-0246, ADR-0182, ADR-0085, ADR-0017, ADR-0353, ADR-0360]
amends:
  - ADR-0248 decision 2 by shipping the projection recovery base, and nothing
    else derived, in a bootstrap transfer and an archive snapshot.
supersedes: []
requirements: [REP-002, REP-005, REP-006, REC-003, PRJ-004, AFC-013]
packages: [WP-961, WP-962, WP-963, WP-964]
obligations:
  - id: watermark-never-passes-a-base
    description: On a primary, a retention step that cannot leave every active projection with a digest-proven base at or past the new watermark is held, and a kill at any edge of the step restarts with a covering base.
    package: WP-961
    proof: primary_retention_step_is_held_without_a_covering_projection_base
  - id: stale-sidecar-is-reseeded
    description: A sidecar bound to another store, or behind the base, is discarded on open and rebuilt from the base and the retained suffix; the projection is served again and never reaches Invalid or a deferred state.
    package: WP-961
    proof: a_hand_copied_stale_sidecar_is_rebuilt_from_the_recovery_base
  - id: existing-pruned-primary-opens
    description: A store written before this record, with pruned history, opens in place and holds a proven base afterwards.
    package: WP-961
    proof: a_pruned_primary_from_the_previous_format_opens_with_a_proven_base
  - id: follower-restarts-after-prunes
    description: A follower restarts after one and after several replicated prunes under both commit profiles, and its start-up validation reaches Clean from its base.
    package: WP-962
    proof: hardened_follower_restarts_after_a_replicated_retention_prune
  - id: follower-prune-apply-is-fenced
    description: A follower refuses, in the applying transaction, a watermark that would pass an active projection without a covering base, and a kill at the apply boundary leaves watermark and base moved together or not at all.
    package: WP-962
    proof: follower_prune_apply_moves_watermark_and_base_together_across_a_kill
  - id: pruned-follower-from-previous-format-opens
    description: A follower that already holds a replicated prune under the previous format opens in place, freezes its base, and restarts.
    package: WP-962
    proof: a_pruned_follower_from_the_previous_format_opens_and_restarts
  - id: pruned-catch-up-is-typed
    description: Catch-up or validation that needs pruned history with no covering base reports the typed re-bootstrap error, never corruption.
    package: WP-962
    proof: catch_up_into_pruned_history_reports_rebootstrap_required
  - id: bootstrap-from-a-pruned-source
    description: A fresh follower bootstraps from a primary that has pruned, verifies the shipped base digest, and converges on the source's rows.
    package: WP-963
    proof: a_fresh_follower_bootstraps_from_a_pruned_primary
  - id: archive-restore-across-a-prune
    description: An archive restore and a point-in-time restore whose prefix is pruned rebuild projections from the archived base.
    package: WP-963
    proof: archive_restore_rebuilds_projections_from_the_archived_base
  - id: promoted-follower-serves-and-prunes
    description: A follower promoted after a replicated prune, live or after a restart, serves correct projection rows, runs its own retention step, and is itself a bootstrap source.
    package: WP-964
    proof: a_follower_promoted_after_a_prune_serves_prunes_and_seeds_a_follower
  - id: no-acknowledgement-before-replay
    description: A follower never acknowledges a position its active projections have not replayed, including across the online-migration generation swap.
    package: WP-964
    proof: generation_swap_replays_projections_before_acknowledging
review_triggers:
  - The watermark advances in a transaction that leaves an active projection without a covering proven base, on any role.
  - Anything derived other than the recovery base is shipped to a follower, or a shipped base is installed before its digest is verified.
  - A start-up or promotion path validates a projection by a replay whose length is not bounded by the base refresh interval.
  - A validation result is discarded, or a recovery error is collapsed into corruption.
  - A base is refreshed from a generation that has not validated Clean since the previous base.
  - A deferred-validation state is kept or reintroduced for a projection whose base covers the watermark.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0383: Projection Recovery Base Across Retention Pruning

## Context

Premise tags: **[P]** verified by a real-daemon probe on 2026-11-21, **[R]** by
reading the code, **[U]** unverified. After a primary prunes and the prune
replicates: a follower refuses every restart **[P]**; `PromoteFollower` fails
with `StorageUnavailable`, so failover is impossible **[P]**; a fresh follower
cannot bootstrap from that primary **[P]**. The causes: projection rows and
markers are `RebuildableLocal` and are not in a bootstrap transfer **[R]**; a
follower replays them into its authoritative file, generation 1, with no
control row **[R]**; its start-up "validation" always ends `FenceChanged`
because no control is stored, and the result is discarded **[P]**, so its only
effect is a scan from commit 1 that fails once history is pruned; every error
there is collapsed into corruption **[R]**. The primary keeps a checkpoint in
its authoritative file and writes it in the retention transaction **[R]**, but
the write is best effort, carries no digest **[R]**, is keyed like live
follower rows so the two meanings share one keyspace **[R]**, and a sidecar
that is behind it is deferred or made Invalid rather than rebuilt **[R]**.

The decision that cannot be left to a package: what state, on every role,
stands in for pruned history, what proves it, and who may move the watermark
past what. REC-003 and PRJ-004 promise rebuild from complete history; retention
makes history incomplete, and nothing states what replaces it.

## Decision

1. **Recovery base.** For each projection identity the authoritative file may
   hold one *recovery base*: the projection's rows at a frontier `C`, in new
   tables `projection_base_rows` (identity, group key) and
   `projection_base_records` (identity; `C`, row count, state digest, database
   id, history incarnation). The digest is the existing canonical hash over
   the rows in key order, without generation. A base is never read unless its
   record's digest and store binding verify. The base keyspace holds nothing
   else; live generations never live in it, on any role.
2. **Invariant.** For every projection of the active catalog: if the watermark
   `W` is above zero, or the durable head is `K` or more commits past the last
   base (`K` = 4096, the present refresh distance **[R]**), a verified base
   exists with `W <= C <= head`. A transaction that advances `W` either leaves
   that true or does not commit. Identities outside the active catalog never
   hold a prune; their bases are deleted when the catalog retires them.
3. **Refresh.** A base is written only from a generation that validated Clean
   since the previous base and has been applied atomically since: at a
   retention step, at clean close, before a backup or bootstrap capture, and
   when the head is `K` past it. A refresh replaces rows and record in one
   transaction of the authoritative file.
4. **Primary retention.** The online and offline steps write every needed
   base in the watermark transaction. If one cannot be written the step is
   held with a new binding `ProjectionRecoveryBase`; it never commits a
   watermark first. The existing fences stand: published projection frontier
   and the registered followers' acknowledged frontier (REP-006) **[R]**.
5. **Bind the sidecar to the primary.** The sidecar records the database id
   and history incarnation it belongs to and, per identity, the base frontier
   it was last reconciled with. On open, a sidecar whose store binding differs
   is discarded whole; an identity whose generations are behind the base
   frontier is discarded alone. A discarded identity is rebuilt by seeding a
   new generation from the base and replaying `(C, head]`, which the invariant
   keeps retained. A sidecar at or past the base validates as base plus suffix.
6. **Deferral is removed.** Under 5 a covered projection cannot meet pruned
   replay at open, so the Deferred path (066cec8c3) and its reporting
   (c784362f4) are deleted, and "sidecar behind the watermark becomes Invalid"
   becomes "reseeded". The single checkpoint re-read after a concurrent
   retention step (261308d9a) stays: that race remains. Pruned replay after
   the re-read is an invariant violation reported as a typed integrity
   failure. ADR-0360 decision 3 is unchanged: a base whose rows lack exact
   mean accumulators certifies nothing and its projection stays unavailable.
7. **Follower state.** A follower keeps its live generation where it is,
   replayed atomically with history (ADR-0248 decisions 1, 3, 4 stand), and
   additionally keeps a base under decisions 1 to 3. Its writer refreshes the
   base between frames; a prune frame is applied only if, in the same
   transaction, every active projection has a base with `C` at or past the
   new watermark, copying the live generation into the base there when the
   live frontier covers it and the standing base does not. Otherwise the frame
   is refused with `RebootstrapRequired` and nothing is applied. The server
   passes the active projection identities with the frame; storage accepts
   them only if bound to the catalog digest of the durable lineage **[U: that
   the frame binding's catalog digest suffices to bind the set]**.
8. **Follower start-up validation is real and bounded.** After catch-up, each
   active projection's live generation is validated against base plus
   `(C, head]`, at most `K` commits and less after a clean close, or against
   complete history when no base exists yet (head below `K`). Storage accepts
   the catalog-derived control for this. The result must be Clean. A finding
   discards the live generation and rebuilds it from the base; it is not a
   refusal to start. The discarded call and its `let _` are removed with the
   same change; no path keeps a validation whose verdict is unused.
9. **Acknowledgement.** A follower acknowledges a position only after every
   active projection is replayed through it. The generation-swap path, which
   today resets the tail and acknowledges without replay **[R]**, replays (or
   reseeds from the base carried into the new generation file) first. With
   REP-006 this is why a primary's watermark cannot pass a registered
   follower's projection frontier; decision 7 enforces it on the follower.
10. **Bootstrap and archive ship the base.** The bootstrap manifest becomes
    V2: a base section lists, per identity, `C`, row count and digest, and
    base rows travel as a page kind covered by the transfer transcript. The
    source refreshes its bases before capture, so every transfer from a store
    past `K` or with `W > 0` carries them. The receiver verifies each digest
    before the candidate is validated, installs the base, and replays
    `(C, fence]`. V1 manifests are refused; no dual reader. Archive base
    snapshots carry the same section. No other derived row or control is
    shipped.
11. **Promotion.** Cutover rebinds each base record to the new history
    incarnation in the cutover transaction and deletes the follower's live
    generation from the authoritative file; the new primary's sidecar is
    seeded from the base under decision 5, live or after a restart. A follower
    of the promoted store bootstraps under decision 10.
12. **Errors.** Storage and recovery errors keep their kind through
    `replication_bootstrap`: `HistoryPruned` without a covering base is
    `RebootstrapRequired` (public replication error, operator action: build
    the follower again); a digest or binding mismatch is a base integrity
    failure; real corruption stays corruption. `.map_err(|_| corrupt())` is
    removed from these paths.
13. **A projection first built after a prune.** A new identity whose base does
    not exist and whose history is pruned cannot be computed. Catalog
    activation that would declare one is refused on the primary before commit
    with a typed error naming the projection and the watermark, so it never
    reaches a follower. Online contract migration is the same case when it
    changes a plan hash **[U: whether a migration stage can change a
    projection identity without changing its meaning]**.
14. **Upgrade.** The storage format advances in place at open (AFC-013,
    ADR-0353). A primary moves its existing checkpoint rows into the base
    tables and writes their records; with `W > 0` and no covering checkpoint
    it reseeds nothing and reports the base integrity failure. A follower
    freezes its live generation as its base when the live frontier covers the
    watermark, which the acknowledgement order implies **[P for one case]**,
    and otherwise reports `RebootstrapRequired`. This one freeze trusts state
    that atomic replay maintained and nothing validated; it is the only such
    step. Followers that cannot restart today open and repair this way.

## Options considered

1. **Give the dead validation its own state as the checkpoint.** Makes the
   restart and promotion pass (prototyped **[P]**) while the verdict stays
   discarded. Rejected: it is the hollow fix.
2. **Remove follower validation; rely on atomic replay and the structural
   scrub.** Honest and small. Rejected: a promoted follower's rows would then
   never have been checked against history, which a primary's are, and a
   replay defect would surface only as wrong query results after failover.
3. **Full replay on every follower start.** Rejected: cost grows with
   history, and it is impossible after a prune.
4. **Keep one keyspace and let a follower's live rows be the base.** No
   format change. Rejected: nothing then stands apart from the rows to prove
   them, and a suffix cannot be validated against a state that has moved.
5. **Move the follower's live generation into a sidecar like a primary's.**
   One layout on every role. Rejected for now: it gives up replay that is
   atomic with history and rewrites the follower tail, bootstrap and archive
   replay for no guarantee decisions 7 and 8 do not already give.
6. **Typed refusal for bootstrap from a pruned source.** Rejected by the
   maintainer: a fresh follower must always be buildable.
7. **Attest the primary's base digest in the prune receipt.** Rejected: the
   follower's frontier at prune-apply is the primary's head, not the primary's
   base frontier, so the digests are not comparable without per-marker state.

## Consequences

- A promoted follower holds what a primary holds: a digest-proven base at or
  past the watermark in its authoritative file, and a live generation that
  validated against it.
- Durable and wire changes: two tables and a new namespace class (local, not
  in the changelog, in bootstrap, backup and archive); the sidecar binding
  record; bootstrap manifest V2 and the archive snapshot section; a storage
  format advance; two public error kinds and one retention hold binding. No
  changelog receipt changes.
- Cost: a base refresh rewrites a projection's rows, as the primary's
  checkpoint flush already does; a follower now pays it too, at most once per
  `K` commits, per prune it does not already cover, and at clean close.
- Out of scope: columnar and vector projections, which have replicated
  controls and initialise from authoritative state (PRJ-005 to PRJ-010)
  **[R: classification only]**; a "from retained history" projection
  declaration; follower projection reads, which answered `Building` in the
  probe **[P]** and are left as found; repair of ADR-0360 inexact bases.
- Open questions for the maintainer: (a) decision 13 for contract migration,
  where a refusal may block an upgrade on a pruned store; (b) whether `K`
  should be configurable or stay fixed; (c) whether a projection that is
  Invalid for another reason should hold retention or lose its base; (d)
  whether the upgrade freeze in decision 14 should first validate by full
  replay when history is still complete; (e) option 5 as a later record.
- Size: about 6,000 to 9,000 changed lines with tests, in four packages:
  WP-961 primary base, sidecar binding, format advance; WP-962 follower;
  WP-963 bootstrap and archive; WP-964 promotion, swap, activation refusal.

## Standing design tests

- **Interface safety:** no configuration, flag or request lets an operator or
  application advance the watermark without a base, install an unverified
  base, skip validation, or acknowledge ahead of replay.
- **Scale:** start-up validation replays at most `K` commits per projection;
  a refresh is linear in the rows of the projections it covers.

## Checks

- Un-ignore `hardened_follower_restarts_after_a_replicated_retention_prune`,
  add its Standard twin and several prunes; every obligation's test runs at
  the public boundary and is shown failing first.
- Process-kill tests at every new durable edge: base refresh, the primary
  watermark transaction, follower prune apply, sidecar discard and reseed,
  base install during bootstrap, promotion cutover, the format advance.
- Fixtures: base record and row encodings, sidecar binding, manifest V2,
  archive section, one previous-format pruned primary and one pruned follower.
- `./scripts/check-adr-obligations`, `./scripts/check-generated`, and
  `./scripts/acceptance --wp` for each package.
