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
    description: After a promotion an online contract migration runs to completion on the promoted node, live and again after a restart of that node, including the post-cutover reopen.
    package: WP-952
    proof: a_promoted_and_retired_primary_completes_an_online_migration_live_and_after_restart
  - id: same-operation-reapply-completes
    description: After a promotion abandons a migration, the same operation applied again completes on the promoted primary and on a follower attached to it.
    package: WP-952
    proof: a_same_operation_reapply_after_promotion_completes_on_primary_and_follower
  - id: retirement-is-part-of-promotion
    description: A promotion is not reported complete and the node is not ready until the retirement record is durable; it is written only after the matching external receipt is durably Succeeded and the complete source validation has passed in the same owner.
    package: WP-952
    proof: a_promotion_is_ready_only_after_its_retirement_record_is_durable
  - id: retirement-binds-one-promotion
    description: A retirement record that is not the first transaction after its promotion anchor, or names another lineage, sequence or digest, is corruption on a source, a follower and in scrub; a later promotion of the same node is unretired until it writes its own.
    package: WP-952
    proof: a_retirement_record_is_valid_only_directly_after_its_own_promotion_anchor
  - id: crash-around-retirement
    description: A process crash before the Succeeded receipt, between it and the retirement commit, and after the commit converges on restart to a retired, ready primary with one receipt and no second cutover.
    package: WP-952
    proof: crash_around_promotion_retirement_converges_to_a_retired_primary
  - id: retired-join-at-restart
    description: A retired store restarts and runs a maintenance operation with its ledger intact and with its ledger lost, and stays fenced when a present receipt contradicts the retirement.
    package: WP-952
    proof: a_retired_store_restarts_with_and_without_its_ledger_and_fences_on_a_contradictory_receipt
  - id: lost-receipt-health-finding
    description: A retired store whose promotion receipt is absent stays ready and reports the standing promotion-receipt finding in authenticated health and the operational log until the receipt is restored or an operator acknowledges the loss.
    package: WP-952
    proof: a_lost_promotion_receipt_is_a_standing_finding_until_restored_or_acknowledged
  - id: earlier-promotion-refuses-typed
    description: A store promoted by an earlier release, which has no retirement record, still starts through reconciliation and refuses an online contract migration at acceptance with the typed refusal, changing nothing.
    package: WP-952
    proof: a_store_promoted_by_an_earlier_release_refuses_online_migration_with_a_typed_error
  - id: old-binary-refuses-new-format
    description: A binary of the previous format writer refuses a store, backup or changelog frame written by this release with a typed format refusal and never misreads it; the frozen retirement record vectors decode byte-identically.
    package: WP-952
    proof: a_previous_writer_binary_refuses_a_store_written_with_the_retirement_format
review_triggers:
  - A promotion reports success or readiness before its retirement record is durable, or a retirement is written without the exact Succeeded receipt and complete validation in the same exclusive owner.
  - An ordinary source open or a ledger join accepts a current-lineage promotion without the exactly matching retirement record directly after its anchor, or accepts a present receipt that contradicts one.
  - A retirement record is written anywhere but as the first transaction after its own promotion anchor.
  - A missing promotion receipt on a retired store stops being reported before it is restored or acknowledged, or makes the node unready.
  - A reconciled-open mode, lazy retirement or other stop-gap is added so that an unretired promoted store can run an online migration.
  - An existing admission, fence or promotion record, registry row or frozen vector changes bytes or meaning.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0379: Promotion Anchor Retirement After Validated Promotion

## Context

A store promoted from follower carries a `StoredPromotionAdministrationV1` control row that `promotion_cutover::current_record` finds from the immutable history anchor (`crates/riffdb-storage-redb/src/promotion_cutover.rs:30-88`). Two fences depend on it. Store side: every `Source` and `OfflineSource` open is refused (`store_open.rs:622`); the only way in is `reconcile_committed_promotion` (`maintenance/promotion_reconciliation.rs:278`), which joins the exact external `replication_promotion_receipt/v1`, runs a complete source validation and opens in `ReconciledPromotion` mode. Ledger side: `require_no_unreconciled_promotion` (`maintenance/promotion_receipt_store.rs:184`) fails on any `Succeeded` receipt not matched by the owner's in-memory `reconciled_promotion` join, and it sits behind `verify_path_ownership` (`maintenance/store.rs:510`, about 125 call sites, including online stage materialization); at start `prepare_role` (`riffdb-server/src/daemon_replication_roles.rs:57-177`) routes any `Succeeded` receipt into reconciliation. Together they implement SPEC 13.5: "Only complete ordinary source validation and matching receipt reconciliation permit primary readiness" and "A missing or contradictory receipt fences readiness". What they protect is the window in which the cutover is committed but the external attempt is not terminal and the new lineage is not validated. The store holds no mutable fact that the window has closed, so neither fence ever ends. The record stops being needed for admission exactly when the matching receipt is durably `Succeeded` and a complete validation of the promoted source has passed; after that it is audit history.

Because the fences never end, a promoted node is not a full primary: the private stage of an online contract migration is a clone opened by the ordinary source open (`online_migration.rs:325`) and is refused, as is the post-cutover reopen (`riffdb-server/src/daemon_online_migration.rs:239`, `:617`); as built at `383cfb5cd` such a migration ends `FailedClosed`. The maintainer decided on 2026-11-21 to retire the anchor durably with a distinct audit record, to add no reconciled-open stop-gap, and that breaking changes need no clean upgrade path before 1.0.0. Everything here was read in the code, not executed, except the stage refusal, which the real-daemon test of `7312187b3` reaches.

## Decision

1. **Retirement is the last step of every promotion.** A promotion is *retired* when its lineage holds a retirement record directly after the promotion anchor. A promotion is not complete, reports no success and grants no readiness before that record is durable, so after a completed promotion an unretired promoted store does not exist. No existing audit row, anchor, admission row, external receipt or history byte changes.
2. **Record.** Add `StoredPromotionRetirementAdministrationV1`, family 87, revision 1 (86 is the highest registered family; the package confirms 87 is free), complete envelope at most 512 bytes, stored in the existing Audit namespace at the administration sequence directly after the promotion's success audit (anchor frontier + 1). It carries its own administration sequence, the lineage, the anchor point it succeeds, the control row's sequence, `control_record_sha256` (SHA-256 of the complete stored control-row envelope), the promotion's operation and request identity, and the external receipt's terminal timestamp, so a retry reconstructs identical bytes. No new table, META key, catalog namespace or admission revision.
3. **Receipt.** The record is written by one durable engine commit carrying a Changelog V3 receipt transaction shaped like the primary fence's (`primary_fence_transaction.rs:86-125`, `primary_fence_receipt.rs`): predecessor exactly the promotion anchor, mutations exactly the Audit put and the administration allocator replace, under a new closed attribution `ChangelogAttributionV3::PromotionRetirement` that is never a direct-write attribution. Any other mutation under it, or any other position for it, is corruption. Being a receipt transaction, it is seen by clean-close certificates, prefix and validated-prefix checkpoints and native-source control capture exactly as a fence is, and it replicates, backs up and bootstraps as ordinary history.
4. **Condition.** Only the exclusive maintenance owner writes it, inside `reconcile_committed_promotion`, and only when all hold in that owner: the external attempt matches the control row and is durably `Succeeded` (file and parent synced); the binding validates against the store; the complete source validation (`validate_committed_promotion`) has passed in this process; path custody holds; the retained roots are still exactly the initial cutover state (`require_initial_cutover`), with no journal file and no writer. No caller, configuration, decoded phase or earlier process supplies any of these.
5. **Fixed position is the lookup.** `current_record` already derives the control row from the immutable anchor; the retirement is the Audit row at anchor frontier + 1, one more bounded point read. `require_reconciled_source_open` permits an ordinary open when no current-lineage promotion record exists, or when that row is a retirement record whose lineage, anchor, control sequence and digest equal the current record. A retirement record that names anything else is `CorruptData`. A current record with any other row, or none, at that position is unretired and refuses with `Unavailable` as today.
6. **A lineage fact, not source-only state.** The record says that the promotion which created this lineage was reconciled against its ledger and fully validated by its source. That is true wherever the lineage's history is held, so replicating it is correct: a follower holds it as history and is refused as a source by its attached state; a promoted follower has a new anchor and its own unretired position; a destructive restore stamps its own anchor. Nothing can silently un-retire: fence, demotion and admission writers do not touch it.
7. **Ledger side: the retired join.** Discovery reports `None`, `Unretired(record)` or `Retired(record)`. For `Retired`, a present receipt for that promotion must be `Succeeded` and match the control row and the retirement exactly, and then sets the `reconciled_promotion` join without a validation walk; an absent receipt is tolerated and sets a retired join that matches no receipt and raises the finding of decision 10; a contradictory receipt, another unresolved attempt or a temporary still fences. `prepare_role` takes the retired join and the ordinary start-up path; `reopen_current_source` (`maintenance_driver.rs:1640`) does the same; `require_no_unreconciled_promotion` accepts a `Succeeded` receipt matched by a retired join and keeps requiring the continued presence of a receipt the join was made with. After retirement the store is opened by the ordinary source open and ordinary start-up validation; the `ReconciledPromotion` open mode is no longer used by a promotion of this release.
8. **Promoted node is a full primary.** The migration stage (a clone carrying the record) and the post-cutover reopen use the ordinary open, so an online contract migration completes live and after restart and a same-operation re-apply completes on primary and follower. There is no reconciled-open mode for stages, no lazy retirement and no interim path.
9. **Crash points.** Before the `Succeeded` receipt: as today, recovery finishes validation and receipt publication. Between the `Succeeded` receipt and the retirement commit: restart finds an unretired record with initial roots and a `Succeeded` receipt, validates again privately and retires before readiness. After the commit: retired; restart takes the retired join. The commit is atomic, so audit row, receipt and history roots move together. No path chooses a frontier, increments an incarnation or epoch, or rewrites an external receipt.
10. **Lost receipt after retirement.** A retired store whose promotion receipt is absent is ready and carries a standing finding, `promotion_receipt_missing`: authenticated health reports a `promotion_receipt` component as degraded with that reason without lowering readiness, `riffdbd` logs `RDB-LOG-0307` (`replication`, warning) at each start and at detection, and the handbook (`docs/operations/FOLLOWER-ADMINISTRATION.md`, `TROUBLESHOOTING.md`) explains it. It clears in two ways only. Restoring the exact receipt: the next retired join matches it. Operator acknowledgement: an authenticated, audited administrative command writes a bounded external `replication_promotion_receipt_loss_acknowledgement/v1` beside the ledger, binding the lineage, the control row's sequence and `control_record_sha256`; while a matching acknowledgement is present the component reports `acknowledged`. An acknowledgement for another promotion is ignored, and one beside a contradictory receipt does not lift the fence.
11. **Format version and what breaks.** The record and attribution are registered additively with frozen wire vectors, schema hash and bounds, reviewed as ADR-0325 decision 15 requires; decision 10 there holds, the external receipt framing is unchanged. The release format writer advances from 2 to 3 with minimum reader 3 for every store this release writes; there is no per-database floor and no reader negotiation. Breaks, all typed and none silent: (a) a binary of writer 2 refuses any store, backup or bootstrap artifact written by this release at format preflight ("run the RiffDB binary matching the database format manifest"), and refuses a frame with the new attribution at its closed decode, so a cluster is upgraded as a whole and not rolled back; (b) a store promoted by an earlier release has other history where the retirement belongs and can never be retired: it still starts through the existing reconciliation, and it refuses an online contract migration at acceptance with a typed failed-precondition refusal naming the unretired promotion, before any receipt or stage exists. Its remedies are an offline contract migration, or attaching a follower and promoting it with this release. No lazy retirement, rollback accommodation or mixed-version ordering exists.
12. **Proposed SPEC 13.5 amendment** (wording only; WP-952 edits `SPEC.md`), appended after "External attempt evidence remains available for audit and is not silently discarded on failure.": "A promotion completes by retirement: once recovery has durably published the terminal Succeeded receipt and completed the full validation of the promoted source, the same exclusive owner records, as the first transaction after the promotion anchor, an audited retirement of the exact promotion control record, and only then is the source ready. Readiness of a source whose current promotion is retired no longer depends on the presence of the external receipt; it depends on ordinary source validation and on the retirement matching the retained control record exactly. A present receipt that contradicts the retirement or the control record still fences readiness, and an absent one is a standing operator-visible finding until it is restored or acknowledged. A retirement is never inferred and never covers another promotion. A promotion without a retirement remains fenced by a missing or contradictory receipt."

## Options considered

1. **A retirement record at a fixed position, written as the last step of promotion:** chosen. One additive record and attribution, one point read, no second copy of the fact, nothing that a later writer can drop, and no state in which a promoted store is complete but unretired.
2. **A new revision of the source-only admission row, beside an audit record:** the earlier proposal; rejected now. It keeps the fact twice, needs every fence, demotion, native-source and offline-predecessor site moved to one revision dispatch so none silently un-retires, and needs a per-database reader floor with marker re-pinning. Its only advantage was not replicating the fact, which decision 6 shows is unnecessary.
3. **A dedicated META key or table:** rejected. META keys are a closed inventory bound to the catalog (`layout.rs:206`, `configured_source_open.rs:167`, `startup.rs:3394`); even with breaking changes allowed it needs a catalog successor bound into every lineage, for a fact the Audit namespace already holds.
4. **Retirement at any later position, found by scan or by a pointer:** rejected. It reintroduces a pointer row or an unbounded search, and exists only to carry forward stores promoted by earlier releases.
5. **Reusing a `PromoteFollower` service-audit row:** rejected by the maintainer; a distinct record kind is required.
6. **No durable change, a reconciled-open for stage and reopen:** rejected by the maintainer.
7. **Deleting or rewriting the control row or anchor:** rejected; an orphan promotion anchor is corruption (`promotion_cutover.rs:332-346`).

## Consequences

- A promoted node is an ordinary primary from its first ready moment, and its restarts skip the promotion validation walk.
- **Protections given up after retirement:** loss of the external ledger no longer fences readiness, and a raw copy of a retired source store without its ledger opens as a source, where today it was incidentally fenced. Kept: a contradictory receipt fences, and the control row, its service audits and the retirement record remain in the store.
- Every promotion consumes one more administration and changelog sequence.
- The format writer bump makes this release one-way for every store and requires whole-cluster upgrade (decision 11). Stores promoted by an earlier release lose nothing they have today and gain nothing: no online contract migration.
- New public surface: one health component and reason, one log code, one acknowledgement command with its external record, one typed refusal reason at migration acceptance.
- **Could not verify by reading; the package verifies these first and stops if one is false:** (1) a writer-2 binary handed a frame with the new attribution refuses it with a typed error rather than a panic or a silent skip; (2) no existing validator requires the first transaction after a promotion anchor to be something else, and follower apply and scrub can check the record's position; (3) the offline contract migration path works on a store promoted by an earlier release, as `reopen_current_source` suggests; (4) a typed refusal at migration acceptance is reachable on every ingress.
- **Out of scope:** promotion selection, fencing, RPO arithmetic and receipt phases; catalog V3 promotions, which `current_record` does not discover; removing the `ReconciledPromotion` open mode and the reconciliation start path, still used by earlier-release promotions; follower-side discard of stage files on a received abort.
- **Open questions:** none; the maintainer answered the audit-record, lost-receipt and compatibility questions on 2026-11-21.

## Standing design tests

- **Interface safety:** no public surface, configuration or operator command can request, skip, forge or revert a retirement, and the acknowledgement command can only quiet a finding, never lift a fence.
- **Scale:** two point reads per source open; one receipt transaction per promotion; no scan and no growth with history.

## Checks

- `tests/storage_recovery/online_migration_cutover_promotion.rs` (real daemons): promote, online contract migration to completion live and after restart; same-operation re-apply completing on primary and follower; the lost-receipt finding raised, restored and acknowledged; existing promotion tests unchanged apart from the extra sequence.
- `tests/storage_recovery/`: process cuts at each edge of decision 9; restart with the ledger intact and with it lost; a maintenance operation after restart; a contradictory receipt; retire, fence, switch back, demote, promote again; a misplaced or mismatched retirement record on a source and on a follower.
- Compatibility: frozen family 87 vectors and schema hash; a store fixture promoted by the current release starting and refusing online migration with the typed refusal; a writer-2 binary refusing a store and a backup written by this release.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/check-version-topology`.
