---
adr: "0379"
title: Promotion Anchor Retirement After Validated Promotion
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0325]
amends: []
supersedes: []
requirements: [REP-005, REC-001, REC-004, STO-012, MIG-021, MIG-022]
packages: [WP-952]
obligations:
  - id: promoted-node-migrates-online
    description: After promotion and retirement an online contract migration runs to completion on the promoted node, live and again after a restart of that node, including the post-cutover reopen.
    package: WP-952
    proof: a_promoted_and_retired_primary_completes_an_online_migration_live_and_after_restart
  - id: same-operation-reapply-completes
    description: After a promotion abandons a migration, the same operation applied again completes on the promoted primary and on a follower attached to it.
    package: WP-952
    proof: a_same_operation_reapply_after_promotion_completes_on_primary_and_follower
  - id: retirement-requires-validated-succeeded-promotion
    description: Retirement is written only after the matching external receipt is durably Succeeded and the complete source validation has passed in the same owner; a missing, contradictory or non-terminal receipt leaves the source fenced and unretired.
    package: WP-952
    proof: retirement_is_refused_without_a_matching_succeeded_receipt_and_complete_validation
  - id: retirement-binds-one-promotion
    description: A retirement that names another lineage, administration sequence or control-record digest than the current promotion record is corruption, and a later promotion of the same node is unretired until it is itself reconciled.
    package: WP-952
    proof: a_retirement_never_covers_another_promotion
  - id: crash-around-retirement
    description: A process crash before the reader-floor raise, between the raise and the admission commit, and after the commit converges on restart to exactly unretired-and-reconcilable or retired, with one receipt and no second cutover.
    package: WP-952
    proof: crash_around_promotion_retirement_converges_to_unretired_or_retired
  - id: earlier-binary-promotion-retires-on-upgrade
    description: A store promoted by a binary that predates this record reaches the retired state on its first start under the new binary, through the ordinary committed-promotion reconciliation.
    package: WP-952
    proof: a_store_promoted_by_an_earlier_binary_retires_on_first_upgraded_start
  - id: old-binary-refuses-retired-store
    description: A binary below the retirement reader floor refuses a retired store with the typed format refusal before any engine open, and the frozen admission revision 3 vectors decode byte-identically.
    package: WP-952
    proof: a_reader_below_the_retirement_floor_refuses_a_retired_store
  - id: retirement-is-source-only
    description: The retirement never appears in a Changelog V3 mutation, a follower store, a bootstrap artifact or a restored target; a restored or re-promoted database starts unretired under its own anchor.
    package: WP-952
    proof: retirement_is_not_transferred_by_replication_bootstrap_or_restore
review_triggers:
  - Retirement is written on any path that has not joined the exact external receipt in phase Succeeded and completed the full source validation in the same exclusive owner.
  - An ordinary source open accepts a current-lineage promotion record without an exactly matching retirement.
  - The retirement enters a Changelog V3 mutation, a follower store, a bootstrap or backup transfer, or the authoritative catalog inventory.
  - An existing admission, fence or promotion revision, registry row or frozen vector changes bytes or meaning.
  - A binary below the reader floor can open, or misread, a retired store.
  - A reconciled-open mode or other stop-gap is added for promoted stores that are not retired.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0379: Promotion Anchor Retirement After Validated Promotion

## Context

A store promoted from follower carries a `StoredPromotionAdministrationV1` control row that `promotion_cutover::current_record` finds from the immutable history anchor (`crates/riffdb-storage-redb/src/promotion_cutover.rs:30-88`). While that row belongs to the current lineage, every `Source` and `OfflineSource` open is refused (`store_open.rs:622`, `require_reconciled_source_open`); the only way in is `reconcile_committed_promotion` (`maintenance/promotion_reconciliation.rs:278`), which joins the exact external `replication_promotion_receipt/v1`, runs a complete source validation and opens in `ReconciledPromotion` mode. This implements SPEC 13.5: "Only complete ordinary source validation and matching receipt reconciliation permit primary readiness" and "A missing or contradictory receipt fences readiness". What the refusal protects is the window in which the cutover is committed in the store but the external attempt is not yet terminal and the new lineage is not yet validated: a crash there, a copied store, or a lost ledger must not yield a writable primary. The store has no mutable fact that says this window has closed, so the refusal never ends. The record stops being needed for admission exactly when (a) the matching receipt is durably `Succeeded` and (b) a complete validation of the promoted source has passed; after that it is audit history.

Because the refusal never ends, a promoted node is not a full primary. The private stage of an online contract migration is a clone of the store and is opened by the ordinary source open (`online_migration.rs:325`), which refuses it; the post-cutover reopen (`riffdb-server/src/daemon_online_migration.rs:239`, `:617`) uses the ordinary open too. As built at `383cfb5cd` such a migration ends `FailedClosed`. Every restart of a promoted node also repeats the complete validation walk. The maintainer decided on 2026-11-21 to retire the anchor durably and to add no reconciled-open stop-gap. Facts here were read in the code and not executed, except the stage refusal, which the real-daemon tests of `7312187b3` reproduce.

## Decision

1. **Retired state.** A promotion is *retired* when the source-only admission row names it. Retirement changes no audit row, anchor, receipt or history byte; the promotion control row and its service audits stay and stay validated.
2. **Record.** Add `ReplicationPrimaryAdmissionV3`, family 76, revision 3, stored under the existing META key `replication_primary_admission/v1` in place of the revision 1 or 2 row. It carries the required 32-byte `catalog_digest` (catalog V2 or V3, so one revision serves both), a state that is `Active` (lineage) or `Fenced` (the exact embedded fence V1 or V2 envelope, dispatched by its own revision), and a required `retired_promotion { administration_sequence, control_record_sha256 }`, the SHA-256 of the complete stored control-row envelope. Payload ceiling 1,536 bytes; schema bounds checked before allocation. No new table, META key, catalog namespace, changelog attribution or wire message.
3. **Least-sufficient writer.** Revision 3 is written only by retirement and by a later fence of a retired source, which must preserve `retired_promotion`. A source that was never promoted, or is promoted and not yet retired, keeps writing revision 1 or 2 exactly as today. V1 and V2 encoders, decoders, constructors and vectors are unchanged.
4. **Retirement condition.** Only `reconcile_committed_promotion`, under the exclusive maintenance owner, retires, and only after all of: the external attempt matches the control row and is durably persisted in phase `Succeeded` (file and parent synced); the binding validates against the store (lineage, anchor, admission lineage, control-row bytes, audit reciprocity); the complete source validation of the opened `ReconciledPromotion` store has passed in this process; path custody still holds; and the admission is `Active` for the promoted lineage. No caller, configuration, decoded phase or earlier process supplies any of these.
5. **Transition.** In order: raise the per-database reader floor (decision 7) and sync it; then one durable engine commit that replaces the admission row with revision 3, taken through the store's mutation gate while the store is still private to the owner. It is a source-only control write, like the admission itself: it is not a Changelog V3 mutation, allocates no sequence and publishes nothing. The owner then returns the store as it does today.
6. **Admission check.** `require_reconciled_source_open` permits an ordinary open when no current-lineage promotion record exists, or when the admission is revision 3 and its `retired_promotion` equals the current record's administration sequence and digest and its lineage equals the retained lineage. A revision 3 row whose retirement names anything else, or which exists with no current record, is `CorruptData`. An unretired current record still refuses with `Unavailable`. `discover_committed_promotion` returns `None` for a retired store, so later starts take the ordinary start-up path with ordinary validation; `restore_readiness` and `restored_readiness` treat a retired record as no current promotion. Offline scrub additionally checks the retirement against the control row.
7. **Reader gate.** Add `PROMOTION_RETIREMENT_MIN_READER_VERSION = 3` and set the binary reader to 3. Retirement raises the marker's `min_reader_version` with the mechanism `fence_saga_journal_reader` uses (`format_preflight.rs:286`). A binary below the floor refuses at format preflight with the existing typed refusal ("run the RiffDB binary matching the database format manifest"). If the marker were lost or replaced, an older binary still cannot misread: its admission dispatch (`catalog_fencing_v2/dispatch.rs:54`) fails on the unknown revision and `validate_metadata_entry` (`changelog_v3_roots.rs:41`) returns a codec error before any writer exists. Storage epoch, physical layout and active writer version do not change.
8. **Registry.** Under ADR-0325 decision 15 the role is registered additively after the existing rows, preserving every row and frozen fixture; generated schema hash, bounds, wire vectors and compatibility inventory need concrete human fixture review before merge. Under decision 10 the external promotion-receipt framing is unchanged. ADR-0325 decision 1 holds: revision 3 is a distinct message, never a reinterpretation of revision 1 or 2 bytes.
9. **Stores promoted by an earlier binary.** No migration step exists or is needed. Their first start under this binary finds an unretired record, runs the same reconciliation and retires at its end. A store whose receipt is missing or contradictory stays fenced exactly as today and is never retired by inference.
10. **Promoted node is a full primary.** After retirement the migration stage (a clone carrying the admission row) and the post-cutover reopen use the ordinary open unchanged, so an online contract migration completes, live and after restart, and a same-operation re-apply completes on primary and follower. Live promotion reaches retirement before the node is ready, because it already ends in `reconcile_promoted_redb_startup`. There is no reconciled-open mode for stages and no interim path: an unretired store cannot run an online migration because it cannot be ready.
11. **Crash points.** Before the floor raise: unretired; restart reconciles as today. After the raise, before the admission commit: unretired with a raised floor, which only excludes old binaries; restart reconciles and retires. After the commit: retired; restart opens ordinarily. The engine commit is atomic, so no mixed row exists. No path increments a counter, chooses a frontier or rewrites a receipt.
12. **Transfer.** The admission namespace is `ReplicationControl(SourceOnly)`: it is excluded from V3 mutations and removed or rewritten by bootstrap, backup-to-follower and archive restore (`backup_v3.rs:194-208`, `maintenance/archive_restore.rs:233`). Followers of the promoted node, and followers attached later, never hold the retirement and need no upgrade to keep replicating. A physical backup of a retired source contains revision 3 and is validated as a retired source; a destructive restore stamps its own restore anchor and a fresh revision 1 or 2 admission, so the restored database is not a promoted store. Application export is unaffected.
13. **Second promotion.** A retirement binds one lineage, sequence and digest. A retired primary that is demoted loses its source-only admission; promoted again it has a new anchor, a new control row and an unretired admission, and retires through decision 4. A follower of a retired-anchor primary promotes the same way; its predecessor's retirement never reaches it.
14. **Proposed SPEC 13.5 amendment** (wording only; WP-952 edits `SPEC.md`), appended after "External attempt evidence remains available for audit and is not silently discarded on failure.": "Once recovery has durably published the terminal Succeeded receipt and completed the full validation of the promoted source, the same exclusive owner MAY retire the promotion by recording, in the source-only admission state, the exact administration sequence and digest of the promotion control record. Readiness of a source whose current promotion is retired no longer depends on the external receipt; it depends on ordinary source validation and on the retirement matching the retained control record exactly. A retirement is never inferred, never transferred by replication, bootstrap or restore, and never covers another promotion. A promotion that is not retired remains fenced by a missing or contradictory receipt."

## Options considered

1. **Admission revision 3 in the existing source-only key:** chosen. The admission row is already the fact "this source may be writable", is already source-only, and is already carried by a stage clone. One additive record revision, no catalog change, no replicated bytes, followers untouched.
2. **A replicated retirement record in the Audit namespace (new family, new V3 administration transaction):** rejected. It replicates a source-local fact, so every follower must understand the new family before any promotion in the cluster may retire, it consumes an administration sequence after an anchor whose shape is fixed as start/control/success, and backups and bootstraps would carry a retirement for a ledger they do not hold.
3. **A new META key or table:** rejected. META keys are a closed inventory bound to the authoritative catalog (`layout.rs:206`, `configured_source_open.rs:167`, `startup.rs:3394`); a new key needs a catalog successor whose digest is bound into every lineage, admission, fence and receipt.
4. **No durable change: a reconciled-promotion open for the stage and the post-cutover reopen:** rejected by the maintainer. It keeps a second open mode alive forever, puts a complete validation walk inside the 500 ms cutover hold, and leaves every restart of a promoted node paying that walk.
5. **Deleting or rewriting the control row or anchor:** rejected. An orphan promotion anchor is corruption by design (`promotion_cutover.rs:332-346`) and the anchor hash is in the retained roots.

## Consequences

- A promoted node becomes an ordinary primary after one reconciliation, and its later restarts no longer repeat the promotion validation walk.
- Guarantee change: after retirement, loss of the external ledger no longer fences readiness. The receipt remains audit evidence; the control row and service audits remain in the store.
- One-way per database: a retired store cannot be opened by a binary below reader 3. Followers and never-promoted primaries are unaffected, so a rolling upgrade needs no ordering beyond "do not downgrade a node after it retired". Offline tools that open the store must be this binary or newer.
- A fence of a retired source must write revision 3; a fence path that wrote revision 1 or 2 would silently unretire and fence start-up, so that path is a review trigger and a test.
- **Could not verify by reading; builder must verify, and stop and report if false:** (1) a source-only META replace outside a V3 transaction is consistent with clean-close certificates, validated-prefix checkpoints, bounded-dirty start-up and the archive prefix validator, as the fence and cutover admission writes suggest; (2) the migration stage has, or correctly inherits, a format marker with the raised floor, and stage materialization copies the admission row unchanged; (3) registering the role does not change `record_registry/v2` bytes of databases that never retire; (4) private backup validation (`PromotionValidationBinding::for_verified_backup`) and offline maintenance reopen (`maintenance_driver.rs:1640`) behave as decision 6 and 12 state for a retired source; (5) demotion, bootstrap, backup and archive restore remove or rewrite the admission on every path as decisions 12 and 13 assume (only the two cited sites were read); (6) catalog V3 promotions (`StoredPromotionAdministrationV2`), which `current_record` does not discover today, are either covered by the same check or shown not to exist in the redb backend.
- **Out of scope:** changing promotion selection, fencing, RPO arithmetic or receipt phases; retiring a promotion whose receipt is lost; removing the `ReconciledPromotion` open mode (still used once per promotion); follower-side discard of stage files on a received abort; catalog V3 promotion support beyond item (6).
- **Open question 1:** Should retirement also append a service-audit row (replicated, one administration sequence), or is the Succeeded receipt plus the admission row sufficient audit?
- **Open question 2:** Is one-way retirement on first upgraded start acceptable, or should retirement of earlier-binary promotions wait for an operator command so a downgrade stays possible until then?
- **Open question 3:** After retirement, may `riffdb` report a missing promotion receipt as a warning only, or must an operator-visible health finding remain?
- **Open question 4:** Reader version 3 is taken by this record; confirm no other in-flight record claims it.

## Standing design tests

- **Interface safety:** no public surface, configuration or operator command can request, skip, forge or revert a retirement; it happens only inside committed-promotion reconciliation, and an unretired promoted store is never ready.
- **Scale:** one point read of the admission row and one of the control row per source open; one row replace per promotion; no scan, no growth with history, and one complete validation walk per promotion instead of one per restart.

## Checks

- `tests/storage_recovery/online_migration_cutover_promotion.rs` (real daemons): promote, retire, online contract migration to completion live and after restart of the promoted node; same-operation re-apply completing on primary and follower; existing promotion tests unchanged.
- `tests/storage_recovery/`: process-cut coverage at each edge of decision 11 using the crate's `edge` and failpoint conventions; refusal without a matching Succeeded receipt; a fence after retirement; re-promotion; restore and bootstrap of a retired source.
- Compatibility: frozen revision 3 wire vectors and schema hash; unchanged revision 1 and 2 vectors; a store fixture promoted by the current release retiring on first start; a reader-2 preflight refusing a retired marker and a revision 3 row.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/check-version-topology`.
