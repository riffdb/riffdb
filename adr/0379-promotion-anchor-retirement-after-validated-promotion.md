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
    description: After a promotion by this binary an online contract migration runs to completion on the promoted node, live and again after a restart of that node, including the post-cutover reopen.
    package: WP-952
    proof: a_promoted_and_retired_primary_completes_an_online_migration_live_and_after_restart
  - id: same-operation-reapply-completes
    description: After a promotion abandons a migration, the same operation applied again completes on the promoted primary and on a follower attached to it.
    package: WP-952
    proof: a_same_operation_reapply_after_promotion_completes_on_primary_and_follower
  - id: retirement-requires-validated-succeeded-promotion
    description: Retirement is written only after the matching external receipt is durably Succeeded and the complete source validation has passed in the same owner; a missing, contradictory or non-terminal receipt leaves an unretired source fenced.
    package: WP-952
    proof: retirement_is_refused_without_a_matching_succeeded_receipt_and_complete_validation
  - id: retired-join-at-restart
    description: A retired store restarts and runs a maintenance operation with its ledger intact and with its ledger lost, and stays fenced when a present receipt contradicts the retirement.
    package: WP-952
    proof: a_retired_store_restarts_with_and_without_its_ledger_and_fences_on_a_contradictory_receipt
  - id: retirement-binds-one-promotion
    description: A retirement that names another lineage, sequence or digest than the current promotion record is corruption; retire, fence, switch back and demote keeps or drops the retirement exactly as decided, and a later promotion is unretired.
    package: WP-952
    proof: a_retirement_survives_a_fence_and_never_covers_another_promotion
  - id: crash-around-retirement
    description: A process crash before the reader-floor raise, between the raise and the retirement commit, and after the commit converges on restart to exactly unretired-and-reconcilable or retired, with one receipt and no second cutover.
    package: WP-952
    proof: crash_around_promotion_retirement_converges_to_unretired_or_retired
  - id: earlier-binary-promotion-retires-lazily
    description: A store promoted by an earlier binary starts unretired under this binary, remains startable by the earlier binary after an upgrade rollback, and retires when an online contract migration is accepted.
    package: WP-952
    proof: an_earlier_binary_promotion_retires_at_migration_acceptance_and_not_at_start
  - id: old-binary-refuses-retired-store
    description: A binary below the retirement reader floor refuses a retired store, and a backup or bootstrap artifact taken from one, with the typed format refusal before any engine open; the frozen admission revision 3 vectors decode byte-identically.
    package: WP-952
    proof: a_reader_below_the_retirement_floor_refuses_a_retired_store_and_its_backup
  - id: retirement-is-source-only
    description: The retirement admission never appears in a Changelog V3 mutation, a follower store or a restored target; a streaming follower on the previous binary applies the retirement receipt unchanged.
    package: WP-952
    proof: retirement_admission_is_not_transferred_and_its_receipt_replays_on_a_previous_binary_follower
review_triggers:
  - Retirement is written on any path that has not joined the exact external receipt in phase Succeeded and completed the full source validation in the same exclusive owner.
  - An ordinary source open or a ledger join accepts a current-lineage promotion without an exactly matching retirement, or accepts a present receipt that contradicts one.
  - A store promoted by an earlier binary is retired at start, before first readiness, or without an operation that requires it.
  - The retirement admission enters a Changelog V3 mutation, a follower store, or the authoritative catalog inventory, or the retirement receipt needs bytes a previous-binary follower cannot replay.
  - A fence, demotion, native-source or offline-predecessor path decodes or writes the admission outside the single revision dispatch.
  - An existing admission, fence or promotion revision, registry row or frozen vector changes bytes or meaning.
  - A reconciled-open mode or other stop-gap is added for promoted stores that are not retired.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0379: Promotion Anchor Retirement After Validated Promotion

## Context

A store promoted from follower carries a `StoredPromotionAdministrationV1` control row that `promotion_cutover::current_record` finds from the immutable history anchor (`crates/riffdb-storage-redb/src/promotion_cutover.rs:30-88`). Two fences depend on it. Store side: every `Source` and `OfflineSource` open is refused (`store_open.rs:622`); the only way in is `reconcile_committed_promotion` (`maintenance/promotion_reconciliation.rs:278`), which joins the exact external `replication_promotion_receipt/v1`, runs a complete source validation and opens in `ReconciledPromotion` mode. Ledger side: `require_no_unreconciled_promotion` (`maintenance/promotion_receipt_store.rs:184`) fails on any `Succeeded` receipt not matched by the owner's in-memory `reconciled_promotion` join, and it sits behind `verify_path_ownership` (`maintenance/store.rs:510`, about 125 call sites, including online stage materialization); at start `prepare_role` (`riffdb-server/src/daemon_replication_roles.rs:57-177`) routes any `Succeeded` receipt into reconciliation. Together they implement SPEC 13.5: "Only complete ordinary source validation and matching receipt reconciliation permit primary readiness" and "A missing or contradictory receipt fences readiness". What they protect is the window in which the cutover is committed but the external attempt is not terminal and the new lineage is not validated. The store holds no mutable fact that the window has closed, so neither fence ever ends. The record stops being needed for admission exactly when the matching receipt is durably `Succeeded` and a complete validation of the promoted source has passed; after that it is audit history.

Because the fences never end, a promoted node is not a full primary: the private stage of an online contract migration is a clone opened by the ordinary source open (`online_migration.rs:325`) and is refused, as is the post-cutover reopen (`riffdb-server/src/daemon_online_migration.rs:239`, `:617`); as built at `383cfb5cd` such a migration ends `FailedClosed`. The maintainer decided on 2026-11-21 to retire the anchor durably, to add no reconciled-open stop-gap, and that stores promoted by an earlier binary retire lazily. Everything here was read in the code, not executed, except the stage refusal, which the real-daemon test of `7312187b3` reaches.

## Decision

1. **Retired state.** A promotion is *retired* when the source-only admission row names it. Retirement changes no existing audit row, anchor, external receipt or history byte; the control row and its service audits stay and stay validated.
2. **Record.** Add `ReplicationPrimaryAdmissionV3`, family 76, revision 3, stored under the existing META key `replication_primary_admission/v1`. Like revision 1 it means catalog V2 and carries no catalog digest; catalog V3 is out of scope (`current_record` discovers only catalog V2 promotions). It carries a state, `Active` (lineage) or `Fenced` (the exact embedded fence V1 envelope), and a required `retired_promotion { administration_sequence, control_record_sha256, retirement_audit_sequence }`: the control row's sequence, the SHA-256 of its complete stored envelope, and the sequence of the audit row of decision 5. Payload ceiling 1,536 bytes, checked before allocation. No new table, META key, catalog namespace, changelog attribution or wire message.
3. **One model, one dispatch.** The storage-API admission value gains the optional retirement (ADR-0325 decision 4); the revision 1 and 2 encoders refuse a value that carries one, and their bytes, decoders and vectors are unchanged. Encode dispatch (`catalog_fencing_v2/dispatch.rs:38-52`, today keyed on the catalog digest alone) selects revision 3 exactly when the value is retired. Every site moves to that dispatch: the strict revision 1 decoders at `primary_fence_state.rs:54`, `primary_fence_proof.rs:36` and `startup/offline_predecessor.rs:272`; the writers that would otherwise silently un-retire, `primary_fence_write.rs:94` and `primary_fence_transaction.rs:87` and `:296` (`source_metadata` byte comparison); and the native-source row comparison (`native_source_fresh.rs:253`). A fence of a retired source writes revision 3 `Fenced` with the retirement preserved. The offline predecessor upgrade to catalog V3 refuses a retired store with the typed format refusal until a later record gives revision 2 a retirement.
4. **Retirement condition.** Only the exclusive maintenance owner retires, and only when all hold in that owner: the external attempt matches the control row and is durably `Succeeded` (file and parent synced); the binding validates against the store (lineage, anchor, admission lineage, control-row bytes, audit reciprocity); the complete source validation has passed in this process and its `reconciled_promotion` join is still present; path custody holds; and the admission is `Active` for the promoted lineage. No caller, configuration, decoded phase or earlier process supplies any of these.
5. **Transition.** In order: raise the per-database reader floor (decision 8); then one durable engine commit that carries a Changelog V3 receipt transaction of the same shape as the primary fence (`primary_fence_transaction.rs:86-125`): the receipt's mutations are one audit row, its request-index row and the administration allocator replace, and the admission row is replaced beside the receipt in the same commit, never as a mutation. The audit row is an existing-family `StoredServiceAuditRecordV3` for `ServiceOperationV1::PromoteFollower`, phase `Succeeded`, linked to the control row, with the promotion's request identity and the receipt's terminal timestamp, so a retry reconstructs identical bytes; the receipt uses the existing `DirectApplicationOrServiceAuditGroup` attribution. Changelog bytes therefore gain one receipt made only of record families and an attribution every current follower already replays (the cutover's own service audits use the same family and operation, and `PromotionValidation::observe` skips service-audit rows, `promotion_cutover.rs:301`), so followers need no upgrade. Because the write is an ordinary receipt transaction, clean-close certificates, prefix and validated-prefix checkpoints and native-source control capture see it exactly as they see a fence.
6. **Timing.** A promotion performed by this binary retires as part of that promotion, at the end of `reconcile_committed_promotion`, before the node is ready. A store promoted by an earlier binary, and a store whose process died between `Succeeded` and retirement, is never retired at start or before first readiness: it starts through the existing reconciliation and stays unretired until an operation that requires retirement is accepted, which today is an online contract migration; acceptance retires under decision 4 before `Snapshotting`, or refuses with a typed error. Reason: `scripts/release-source-upgrade` restarts the predecessor binaries when the upgraded daemon misses readiness (`docs/upgrade-removal.md`), and a start-time retirement would leave that predecessor unable to open the store; SPEC 13.5 also authorizes "no automatic migration".
7. **Admission checks.** Store side: `require_reconciled_source_open` permits an ordinary open when no current-lineage promotion record exists, or when the admission is revision 3 and its retirement equals the current record's sequence and digest, names an existing audit row of decision 5, and its lineage equals the retained lineage. A revision 3 row that names anything else, or exists with no current record, is `CorruptData`; an unretired current record still refuses with `Unavailable`. Ledger side, the *retired join*: discovery reports `None`, `Unretired(record)` or `Retired(record)`. For `Retired`, a present receipt for that promotion must be `Succeeded` and match the control row and the retirement exactly, and then sets the `reconciled_promotion` join without the validation walk; an absent receipt is tolerated and sets a retired join that matches no receipt; a contradictory receipt, another unresolved attempt or a temporary still fences. `prepare_role` takes the retired join and the ordinary start-up path instead of `reconcile_restored_redb_startup`; `reopen_current_source` (`maintenance_driver.rs:1640`) does the same; `require_no_unreconciled_promotion` accepts a `Succeeded` receipt matched by a retired join and keeps requiring the continued presence of a receipt the join was made with. Ordinary start-up validation and offline scrub check the retirement against the control row and audit row.
8. **Reader gate.** Add `PROMOTION_RETIREMENT_MIN_READER_VERSION = 3`; the binary reader becomes 3 (2 is the saga journal floor, 3 is free; the stale public constants at `durable_format.rs:63-65` are corrected or removed). Retirement raises the marker's `min_reader_version` with the mechanism of `fence_saga_journal_reader` (`format_preflight.rs:286`). `replace_marker_bytes` renames a new inode while the owner's held marker handle must keep matching (`verify_promotion_files`), so the owner, under path custody, reopens the marker after the rename, checks its bytes equal the target marker, replaces its held handle and re-verifies before the retirement commit. A binary below the floor refuses at format preflight with the existing typed refusal. If a marker were lost, an older binary still cannot misread: its admission dispatch fails on the unknown revision before any writer exists (`changelog_v3_roots.rs:41`). Storage epoch, physical layout and active writer version do not change.
9. **Registry.** Under ADR-0325 decision 15 the role is registered additively after the existing rows, preserving every row and frozen fixture; schema hash, bounds, wire vectors and compatibility inventory need concrete human fixture review. Under decision 10 the external receipt framing is unchanged. Decision 1 holds: revision 3 is a distinct message.
10. **Promoted node is a full primary.** After retirement the migration stage (a clone carrying the admission row and created through `verify_path_ownership` under the retired join) and the post-cutover reopen use the ordinary open, so an online contract migration completes live and after restart and a same-operation re-apply completes on primary and follower. There is no reconciled-open mode for stages and no interim path.
11. **Crash points.** Before the floor raise: unretired; restart reconciles as today. After the raise, before the commit: unretired with a raised floor, which only excludes older binaries; restart reconciles, and the next requiring operation retires. After the commit: retired; restart takes the retired join. The commit is atomic, so admission, audit row, receipt and history roots move together. No path chooses a frontier, increments an incarnation or epoch, or rewrites an external receipt.
12. **Transfer and upgrade order.** The admission namespace is `ReplicationControl(SourceOnly)`: followers never hold it. Backup copies the format marker (`backup.rs:704`, `:2872`) and validates it against the reader (`:3539`), so a backup or bootstrap artifact of a retired primary carries the floor-3 marker and a binary below reader 3 cannot restore or bootstrap from it; streaming followers are unaffected. Ordering: upgrade every node that restores or bootstraps from a primary's backups before that primary is promoted by this binary or asked to migrate online; streaming followers may upgrade in any order; a node is not downgraded after it retired. A destructive restore stamps its own anchor and a fresh unretired admission. Application export is unaffected.
13. **Second promotion.** A retirement binds one lineage, sequence and digest. A retired primary that is fenced keeps it (decision 3); switched back and demoted it becomes an attached follower without a source admission; promoted again it has a new anchor, control row and unretired admission.
14. **Proposed SPEC 13.5 amendment** (wording only; WP-952 edits `SPEC.md`), appended after "External attempt evidence remains available for audit and is not silently discarded on failure.": "Once recovery has durably published the terminal Succeeded receipt and completed the full validation of the promoted source, the same exclusive owner MAY retire the promotion by recording, atomically with an audited receipt transaction, the exact administration sequence and digest of the promotion control record in the source-only admission state. Readiness of a source whose current promotion is retired no longer depends on the presence of the external receipt; it depends on ordinary source validation and on the retirement matching the retained control record exactly. A present receipt that contradicts the retirement or the control record still fences readiness. A retirement is never inferred, never performed at start for a promotion committed by an earlier release, never transferred to a follower, and never covers another promotion. A promotion that is not retired remains fenced by a missing or contradictory receipt."

## Options considered

1. **Admission revision 3, written beside an audited receipt transaction:** chosen. The admission row is already the fact "this source may be writable", is source-only, is carried by a stage clone, and every existing admission write already rides a receipt transaction.
2. **A bare META commit with no receipt:** rejected. No admission write has that shape, and its consistency with certificates and checkpoints would have to be proven instead of inherited.
3. **A new retirement record family or attribution in the changelog:** rejected. Followers would have to read it before any promotion in the cluster could retire.
4. **A new META key or table:** rejected. META keys are a closed inventory bound to the catalog (`layout.rs:206`, `configured_source_open.rs:167`, `startup.rs:3394`); a new key needs a catalog successor.
5. **No durable change, a reconciled-open for stage and reopen:** rejected by the maintainer; it keeps a second open mode in every path and puts a complete validation walk inside the cutover hold.
6. **Retiring at first upgraded start:** rejected by the maintainer (decision 6).
7. **Deleting or rewriting the control row or anchor:** rejected; an orphan promotion anchor is corruption (`promotion_cutover.rs:332-346`).

## Consequences

- A promoted node becomes an ordinary primary; a retired store's restarts skip the promotion validation walk.
- **Protections given up after retirement:** loss of the external ledger no longer fences readiness, and a raw copy of a retired store without its ledger opens as a source, where today it was incidentally fenced. Kept: a contradictory receipt fences, and the control row, service audits and retirement audit row remain in the store.
- One-way per database: a retired store, and backups of it, need reader 3. An unretired earlier-binary promotion stays openable by its earlier binary and keeps paying the reconciliation walk at each start until it retires.
- The retirement consumes one administration and one changelog sequence and replicates as an ordinary service-audit receipt.
- **Could not verify by reading; the package verifies these first and stops if one is false:** (1) service-audit validators (request-index reciprocity, start-up scan, follower scrub) accept a third `PromoteFollower` row for the promotion's request outside the anchor; (2) the demotion path removes the source admission (only the promotion cutover's removal at `maintenance/promotion_cutover_store.rs:200-212` was read); (3) the stage inherits a marker with the raised floor; (4) registering the role leaves `record_registry/v2` bytes of never-retired databases unchanged; (5) a typed refusal at migration acceptance is reachable on every ingress when lazy retirement fails.
- **Out of scope:** promotion selection, fencing, RPO arithmetic and receipt phases; retiring a promotion whose receipt is lost; catalog V3 promotions and the catalog upgrade of a retired store; removing the `ReconciledPromotion` open mode; follower-side discard of stage files on a received abort.
- **Open question 1:** Is the reused `PromoteFollower` service-audit row acceptable as the retirement's audit, or is a distinct audit record or phase wanted, which would add a family followers must read first?
- **Open question 2:** After retirement, is a missing promotion receipt reported as a warning only, or must an operator-visible health finding remain?

## Standing design tests

- **Interface safety:** no public surface, configuration or operator command can request, skip, forge or revert a retirement; it happens only inside the exclusive owner under decision 4, and an unretired promoted store is never ready without reconciliation.
- **Scale:** two point reads per source open; one receipt transaction per promotion; no scan, no growth with history, and one complete validation walk per promotion instead of one per restart once retired.

## Checks

- `tests/storage_recovery/online_migration_cutover_promotion.rs` (real daemons): promote, retire, online contract migration to completion live and after restart; same-operation re-apply completing on primary and follower; a previous-binary streaming follower replaying the retirement receipt; existing promotion tests unchanged.
- `tests/storage_recovery/`: process cuts at each edge of decision 11; restart with the ledger intact and with it lost; a maintenance operation after restart; a contradictory receipt; retire, fence, switch back, demote, promote again; lazy retirement at migration acceptance for an earlier-binary promotion; the upgrade-script rollback of such a store.
- Compatibility: frozen revision 3 vectors and schema hash; unchanged revision 1 and 2 vectors; a store fixture promoted by the current release; a reader-2 binary refusing a retired store and bootstrapping from a retired primary's backup.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/check-version-topology`.
