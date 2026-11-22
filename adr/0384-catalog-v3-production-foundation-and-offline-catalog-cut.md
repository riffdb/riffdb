---
adr: "0384"
title: Catalog V3 Production Foundation And Offline Catalog Cut
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0324, ADR-0325, ADR-0326, ADR-0353]
amends:
  - ADR-0326 decisions 1, 6, 8 and 17 by deleting every predecessor history row inside the offline conversion, so no catalog V2 row or frame reaches a running server; decision 20 by replacing its legacy-compatibility and mixed-version proofs with the conversion proofs of this record. Decision 9 stands; the cut removes only validated Retired registrations.
  - ADR-0326 decision 4 and ADR-0325 decisions 11 and 12 by cutting without projection plan input or source closure.
  - ADR-0325 decision 7 by removing the follower catalog selection, decision 13 by not preserving predecessor history bytes through the cut, and decision 15 by replacing its mixed-version activation proofs with the conversion proofs.
  - ADR-0353 decision 1 for catalog V2 and epoch-1 stores, which are refused before any marker advance instead of advanced in place; decision 2 by retiring the online loopback epoch upgrade; decision 3 by removing the replication catalog-version negotiation.
  - SPEC AFC-013 and AFC-014 as decision 13 states.
supersedes: []
requirements: [AFC-013, AFC-014, REP-002, REP-003, REP-005, REC-001, REC-004, STO-012, PRJ-004]
packages: [WP-965, WP-966, WP-967, WP-968, WP-969, WP-976, WP-977, WP-970, WP-978, WP-979]
obligations:
  - id: v3-store-runs-every-single-node-path
    description: A store created by the Fresh V3 recipe bootstraps its first capability, deploys a contract, commits, serves composite views and consumers, exports, scrubs with authority withdrawal, backs up and reopens, under both commit profiles, and two concurrent initialisations leave one winner.
    package: WP-965
    proof: a_fresh_catalog_v3_store_runs_every_single_node_path
  - id: v3-test-leg-ratchet
    description: Until WP-970 the V3 leg runs every target with binaries built under the leg configuration, each spawned binary reports that configuration, no store it creates is catalog V2, and the pending list only shrinks against its frozen baseline; from WP-970 the same script proves the default leg creates only catalog V3 stores and no pending list exists.
    package: WP-965
    proof: scripts/check-catalog-v3-leg
  - id: v3-primary-and-follower
    description: A catalog V3 primary registers, bootstraps and streams to a follower, which restarts, is fenced against, demoted and re-attached, with real daemons.
    package: WP-966
    proof: a_catalog_v3_primary_and_follower_replicate_fence_and_demote
  - id: v3-restore-and-archive
    description: A catalog V3 store is backed up, restored into a new incarnation with its inheritance fact, reopened, archived and recovered to a point in time, and a process cut at each restore edge leaves the predecessor or the successor.
    package: WP-967
    proof: a_catalog_v3_store_restores_archives_and_reopens_in_a_new_incarnation
  - id: v3-promotion
    description: A catalog V3 follower is promoted with its inheritance fact and retirement record, restarts as a full primary, completes an online contract migration and seeds a new follower.
    package: WP-968
    proof: a_catalog_v3_follower_promotes_retires_and_serves_as_primary
  - id: convert-refuses-typed
    description: The conversion refuses, before any marker or byte changes and with a typed reason and remedy, a running daemon, a fenced store, an attached follower, a registration that is not Retired, a legacy hold, an unshipped archive tail, an online contract migration in flight, an open maintenance receipt and an unresolved fence.
    package: WP-969
    proof: an_ineligible_store_is_refused_by_the_conversion_with_a_typed_reason
  - id: journal-hydration-keeps-history
    description: On Standard-profile stores written by the pinned v0.2.5 binary and the pinned previous main binary, step (ii) leaves no stub and no journal file, every resolved commit and history row is byte-identical, and a process cut at each sub-step leaves a store that both pinned binaries open and serve and that a rerun completes.
    package: WP-969
    proof: conversion_hydrates_every_stub_and_removes_the_journal_without_losing_history
  - id: convert-dry-run-changes-nothing
    description: A dry run on every eligible fixture resolves stubs read-only, stages every registered conversion and the cut and aborts, reports the space hydration needs, and leaves every data-directory file byte-identical.
    package: WP-976
    proof: a_conversion_dry_run_validates_and_changes_no_byte
  - id: convert-keeps-data
    description: The conversion of a v0.2.5 store and of an epoch-2 catalog V2 store (and of a catalog V1 store written by v0.2.5 if the decision 7 gate finds one possible), pruned or not, promoted or not, keeps every authoritative row, audit fact, consumer checkpoint and outbox row and the application frontier byte-identical, and the host's final validation passes.
    package: WP-976
    proof: a_converted_store_keeps_all_data_and_passes_final_validation
  - id: half-converted-store-refused-by-earlier-binaries
    description: A process cut at every edge from the first marker write to the completion fact leaves a store that the pinned v0.2.5 and previous main binaries refuse at format preflight without offering an upgrade; a rerun accepts each intermediate inventory and completes without a second allocation; a failure before the first conversion commit restores the original markers.
    package: WP-976
    proof: a_half_converted_store_is_refused_by_earlier_binaries_and_completes_on_rerun
  - id: earlier-promotion-converts-offline
    description: An unretired earlier-release promotion is reconciled before the cut (exact Succeeded receipt joined, complete validation) and retired after the cut under catalog V3 revision 3; a crash between the cut and the retirement is completed by a rerun; a contradictory receipt refuses before any marker change; no row is lost.
    package: WP-976
    proof: an_earlier_release_promotion_is_reconciled_before_the_cut_and_retired_after_it
  - id: lost-ledger-converts-with-explicit-acceptance
    description: With the receipt ledger lost, the conversion refuses an unretired promotion unless the operator passes --accept-missing-promotion-receipt, then retires it as receipt-absent and keeps every row; a present receipt is never overridden.
    package: WP-976
    proof: a_lost_ledger_promotion_converts_only_with_explicit_acceptance_and_keeps_its_data
  - id: below-anchor-deletion
    description: After conversion no history row below the cut anchor, no stub and no journal file remains; a process cut during deletion resumes; the completion fact is written last.
    package: WP-977
    proof: a_converted_store_retains_no_catalog_v2_row_or_frame
  - id: uncut-store-refused
    description: The release daemon refuses, before any marker advance and with nothing changed, an epoch-1 store, a catalog V2 store at any writer, a half-converted store naming the rerun, a V2 backup and a V2 archive prefix, each with the typed refusal naming the conversion; a converted store starts and commits, and after follower bootstrap the cluster serves.
    package: WP-970
    proof: an_uncut_store_is_refused_typed_and_serves_after_conversion
  - id: previous-binary-refuses-cut-store
    description: The pinned v0.2.5 and previous main binaries refuse a converted store, a Fresh V3 store and a backup of either with a typed format refusal, never an offered upgrade.
    package: WP-970
    proof: a_previous_binary_refuses_a_catalog_v3_store
review_triggers:
  - A running server opens, serves, replicates, restores or promotes a catalog V2 store or backup, or gains a second catalog selection.
  - The conversion drops an authoritative row, an audit fact, a consumer checkpoint or an outbox row, or relabels a predecessor frame.
  - A journal file is removed before every stub is hydrated and verified.
  - A follower registration or hold is removed other than as a validated Retired policy.
  - A fenced store, an attached follower or a store with a migration in flight is converted.
  - Any conversion commit precedes the marker floor raise, a refusal follows a marker change, or the completion fact precedes the deletion.
  - A store or backup of this release lacks the v1 fence marker.
  - Projection plan input, a cache or a derived row is consulted by the conversion.
  - A new attribution tag, catalog version or authoritative namespace is required beyond attribution 36 of decision 3.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0384: Catalog V3 Production Foundation And Offline Catalog Cut

## Context

Premise tags: **[P]** probed (first-draft probes on a detached copy of `9fe0e0c05`; review probe of 2026-11-21 at `32f41d5ae`; WP-952 builder's boundary tests in uncommitted work), **[R]** read in the source on 2026-11-21, **[U]** unverified. Site inventory, probe counts and review findings: `docs/architecture/CATALOG-V3-SITE-INVENTORY.md`.

Every production store is created under authoritative catalog V2 and keeps it for life **[R]**; the digest is part of the lineage, every frame binding and the stream handshake **[R]**. ADR-0324's replay sources need four namespaces that exist only in catalog V3, so ADR-0383's projection recovery defects cannot be fixed on any existing store. ADR-0325 and ADR-0326 decided the V3 records and one offline V2 to V3 cut; almost none of it runs. With creation switched to the Fresh V3 recipe: storage library 132 of 1,695 tests failing, server library 107 of 769, real-daemon follower target 22 of 32; capability bootstrap, follower registration, bootstrap materialisation, the restore stamp, the primary fence, cross-incarnation reopen and scrub authority withdrawal fail on V3 **[P]**. Of 91 inventoried sites 36 handle V3, 48 must change, 5 are predecessor-only, 2 unknown.

Two adversarial reviews shaped the upgrade half; each finding was re-read here:
- The only released line is v0.2.5 (tag `9aff4ad80`, 2026-11-14): epoch 1, writer 5, catalog V2, `.riffdb-format-v1` marker **[R]**. Epoch 2 is unreleased; main is epoch 2, writer 2 **[R]**. Both epochs use redb layout 1 and the current binary lists every version v0.2.5 writes as readable **[R]**; that it reads a v0.2.5 store's bytes correctly is **[U]**.
- Source-history reclamation deletes only from minimum resume upward (`changelog_source_control_retention.rs` `floor_with`) **[R]**, so it can delete nothing below a cut.
- Journal recovery requires a frame's recorded catalog to equal the lineage's (`changelog_v3_journal.rs`) **[R]**. Standard-profile `COMMITS` and `HISTORY` rows may be stubs resolved from the journal files (`history_stub.rs`, present at v0.2.5) **[R]**; removing those files without hydrating the stubs loses history while the Standard open still succeeds **[P: review probe, 3 of 7 rows]**. `hydrate_history_stubs` rewrites stubs as rows in bounded durable batches **[R]**, and the builder's host runs recover, hydrate, verify, remove journal files and locator snapshot, with history byte-identical at every process cut **[P: builder]**. An unregistered stub read returns `Unavailable` **[R]**. Journal saga frames become saga rows during recovery **[R]**.
- The current preflight returns `AmbiguousInventory` when both markers exist (`format_preflight.rs`) **[R]**. v0.2.5 reads only `.riffdb-format-v1`, classifies a database without one as a pre-manifest writer-0 store and offers its backup-bound upgrade, and refuses a v1 marker naming another epoch **[R]**. A main binary refuses a v2 marker whose minimum reader exceeds its own **[R]**.
- A receipt's attribution must not exceed its catalog's source count: 34 for V2, 35 for V3 (`changelog_v3/frame.rs` `validate_receipt_shape`) **[R]**, so ADR-0379's new attribution cannot be written on catalog V2.
- Generic Audit readers return `CorruptData` on any non-administration row (`administration.rs` `published_reactive_module_sequence`) **[R]**; the origin fact is such a row.
- ADR-0326 decision 9 permits removing only validated Retired policies, and v0.2.5 already has the audited `riffdb follower retire` **[R]**. v0.2.5 has no online contract migration **[R]**.
- 75 files create stores through `initialize_database`, 17 real-daemon targets spawn `riffdbd`, and 29 harness sites call `env_clear()` **[R]**; release installs build `riffdbd` per package with default features (`scripts/release-source-install`) **[R]**.

The maintainer decided on 2026-11-21: build the V3 foundation and gate 0.3.0 on it, with no stop-gaps; before 1.0.0 breaking format changes need no online or mixed-version machinery but keep an offline data-preserving upgrade for every existing store, versioned encodings, fixtures, a typed refusal and a release note; decisions 7, 15 and 17 below; followers are retired on the running old primary with no retirement written by the host; the V3 leg runs on every `ci-all` until WP-970; ADR-0379's promotion retirement and ADR-0381's saga encoding are built on catalog V3 only, written for existing stores once by the 0.3.0 conversion, and main never has a writer 3; the host is `riffdbd --convert-storage`. ADR-0380 decision 19 defers to this record's procedure. ADR-0379 and ADR-0381 are aligned to this record in the same revision.

## Decision

**Foundation.**

1. **One catalog in a running server.** From 0.3.0, a running `riffdbd` creates, opens, replicates, restores, promotes and scrubs catalog V3 stores only. Catalog V1 and V2 declarations, revision-1 records and frozen vectors stay registered and decodable for the conversion host of decision 7, which alone reads them. No configuration, flag, handshake field or decoded byte selects a catalog.
2. **Creation.** `initialize_database` uses the Fresh V3 recipe: the `FreshV3` origin fact at administration sequence 1, the V3 activation receipt, Active admission revision 2 and the source allocator at `Next(1)` (ADR-0326 decision 10), including the losing side of two concurrent initialisations, and writes the marker pair of decision 13. Capability bootstrap's emptiness premise becomes "no Audit row other than this store's exact catalog-origin fact".
3. **Records on V3.** A V3 store writes admission, fence and promotion revision 2 (ADR-0325 decision 2) and nothing of revision 1. Catalog V3 revision 3 admits attribution 36, `PromotionRetirement` (ADR-0379 decision 3), and is frozen with it by WP-965; it is the only attribution this record adds. Fence plan, state, proof and transaction, promotion and demotion cutover, `current_record`, the operational-port admission check, scrub authority withdrawal and every generic Audit reader select by the declared catalog through `catalog_dispatch`, and read origin, inheritance and completion facts as catalog facts, never as a principal's act.
4. **Replication.** Stream handshake, follower configuration, persisted role and fence request bind the V3 digest as a constant of the binary. The catalog-version negotiation is removed; a peer offering anything else gets the existing typed catalog refusal. Bootstrap transfer installs the V3 catalog root, the origin, inheritance and completion facts and the four source namespaces at its fence (ADR-0324 decision 5, ADR-0326 decision 9).
5. **New incarnations.** Restore and promotion of a V3 store write ADR-0326's inheritance fact (decisions 11 to 15) in their anchor transaction, with an empty witness list until sources publish. Cold-origin validation follows origin and inheritance facts across incarnations and epochs (decision 16).
6. **Test matrix until the switch.** The V3 leg of `./scripts/ci-all` builds every target, real-daemon targets included, into its own target directory with `RUSTFLAGS="--cfg riffdb_catalog_v3_leg"`. Code under `cfg(all(feature = "test-fixtures", riffdb_catalog_v3_leg))` makes `initialize_database` and a first daemon start use the Fresh V3 recipe and compiles the V2 creation recipe out, so a spawned process gets V3 whatever its environment (`env_clear()` cannot drop a build flag). Each binary built under the leg reports it in its version output. `scripts/check-catalog-v3-leg` fails the leg when a spawned binary lacks the report, a created store is catalog V2, a pending test passes, an unlisted test fails, or the pending list names a test absent from its frozen baseline (`fixtures/catalog-v3-leg/pending-baseline.txt`, written once by WP-965). A new test must pass on V3. The nextest retry policy is unchanged; a listed test that passes, even on retry, is removed in the same change, so later flakiness is an unlisted failure owned by that change. `scripts/check-workspace-policy` runs `cargo tree -e features,normal,build` on default-feature `riffdb-server` and `riffdb-cli` and fails if any first-party `test-fixtures` feature is enabled. WP-966 to WP-968 empty the list; WP-970 deletes the cfg code, list and leg, and keeps the script proving the default leg creates only V3 stores.

**Upgrade.**

7. **One upgrade path: `riffdbd --convert-storage <ALIAS> [start args]`.** 0.3.0 has one upgrade path from every earlier store: the stopped-node conversion host of WP-956. It is a mode of the daemon binary because it reuses the daemon's configuration resolution and start-up validation inputs and takes the same exclusive maintenance owner and lock, so it reaches exactly the files the daemon uses and cannot run against a live store. It accepts an epoch-1, writer-5, catalog V2 store (v0.2.5); an epoch-2, writer-1-to-3, catalog V2 store (main builds); and, as a rerun, any intermediate inventory of decision 13 including a writer-4 catalog V2 store. It writes an epoch-2, writer-4, minimum-reader-4, catalog V3 store in place. The AFC-014 loopback epoch upgrade (`riffdb storage upgrade --online`, `EPOCH_ONE_ONLINE_UPGRADE_EDGE`) is retired; `riffdb server upgrade-check` and `cargo riffdb upgrade` report the conversion as the only action. No intermediate release. **Catalog V1, gated by a probe:** WP-969's first step establishes whether any store reaching v0.2.5 can be catalog V1 **[U]**. If it can, the conversion also accepts it, with V1 predecessor validation in the host and the same steps and proofs, amending ADR-0326 decision 1 to permit a V1 to V3 cut; if it cannot, the host refuses one as unknown bytes (AFC-012).
8. **Eligibility, refused typed before any marker or byte changes.** Under the exclusive owner, from configuration and read-only inspection only, the host refuses, each with a typed reason and remedy: a running daemon; a fenced store (decision 17); an attached follower, naming bootstrap from the converted primary; any registration not `Retired` or any legacy hold, listing them and naming `riffdb follower retire` on the old primary, so removal is a separate audited act and the host writes no retirement; an archive behind the tail, naming a start of the old binary until it drains **[U: where the shipped frontier is read; WP-969 probes]**; an online contract migration in flight (a non-terminal receipt, a stage, or Prepare or Cutover sync rows), naming completion or abort on the old binary (ADR-0380 decision 19); an open bootstrap, archive, restore or offline-migration receipt; an unresolved fence; a promotion whose receipt contradicts its control row, or whose receipt is absent without `--accept-missing-promotion-receipt` (ADR-0379 decision 13).
9. **Dry run.** `--dry-run` runs decision 8 and decision 10's validation with a read-only extent resolver registered, stages every registered conversion and the cut in write transactions it aborts, reports what a real run would do and the space hydration will add (the retained journal-resident history), writes no marker, and leaves every data-directory file byte-identical **[U: that redb open and abort write nothing; the obligation measures it]**. A store needing recovery is reported, not recovered.
10. **Run order.** (i) Custody and decision 8. (ii) Preparation, under the markers as found, each sub-step durable and openable by v0.2.5 and the previous main binary: (a) catalog V2 recovery to the tail, which folds journal saga frames into rows, by recovery code that lives only in the host; (b) with the extent resolver registered, hydrate every `COMMITS` and `HISTORY` stub with `hydrate_history_stubs`, then verify none remains; (c) remove, in this order, the active journal, checkpoint, spare, preparing spare, sealing, recycled and every `sealed.N` file in generation order, then the locator snapshot; (d) fsync the parent directory. The `.sagalog` stays. (iii) Complete predecessor validation of the hydrated store: the ordinary V2 source validation the previous release ran at start, ADR-0326 decision 7's legacy-controls commitment, the hold observation, and, for an unretired promotion, the exact `Succeeded` receipt join (ADR-0379 decision 12), through `offline_predecessor` re-based to "this store under exclusive custody". (iv) **Marker floor**, after every registered conversion has prepared and before any conversion commit: decision 13's marker steps. A failure from here until the first conversion commit restores the original markers, since no row has changed. (v) Direct Hardened commits (no journal exists): the cut (decision 11), then the saga-row conversion (ADR-0381), which writes the new saga form only on the catalog V3 store, idempotent per row. (vi) Full V3 validation of everything at and above the cut anchor and of every kept namespace, which a rerun can repeat after deletion has begun, then the promotion retirement (decision 12). (vii) Below-anchor deletion. (viii) Validation as in (vi), then the completion fact. A rerun on a catalog V2 store always repeats (i) to (iii); on a `V2ToV3` store without the completion fact it repeats the saga-row conversion (skipping converted rows) and (vi), and continues; it never repeats an allocation.
11. **The cut transaction.** One Hardened commit, exactly ADR-0326 decision 5: the `V2ToV3` fact with the decision 7 commitment at the next administration sequence, the administration allocator, the exact registry replacement, the source allocator at `Next(1)`, the four source tables, the V3 catalog root, Active admission revision 2, and a history state whose anchor, minimum resume and tail are the cut receipt; it also removes every validated `Retired` registration (ADR-0326 decision 9), whose audit facts stay. Database id, incarnation, epoch, physical sequence chain and application frontier are unchanged. The fact's `predecessor_history` keeps the predecessor anchor **[R: `native_catalog_transition.rs`]**.
12. **Promotion retirement and below-anchor deletion.** *Retirement:* the reconciliation is done before the cut, because only the V2 validator checks the promoted source as the promoting release wrote it and only V2 discovery finds the control row from the anchor; the record is written after the cut, because V2 cannot admit attribution 36 and binding the evidence into the `V2ToV3` fact would change a frozen family-85 encoding and create a second form of the retirement that every retired-join site would read. For a converted store, `current_record` derives the control row from the cut fact's predecessor anchor; the retirement is the ADR-0379 record and receipt at the tail, binding that control row's sequence and digest, with `receipt_evidence` `Joined` or `AbsentAccepted`. A rerun after a crash between the cut and the retirement finds the control row the same way, repeats the receipt join, and takes step (vi) as the complete validation in its own process. *Deletion:* a new owner, separate from source reclamation, runs only when no journal file exists. In bounded, resumable steps it deletes every `HISTORY` row below the anchor and verifies that none, no stub and no journal file remains. No running path can then read a catalog V2 frame. Nothing after the cut reads a pre-cut history row **[U: outcome lookup, export, consumers, point-in-time recovery; WP-976 probes first and stops if one does]**.
13. **Markers, completion fact and refusals (amends AFC-013 and AFC-014).** *Markers:* every 0.3.0 store and backup carries a permanent v1 fence marker naming epoch 2, writer 4, which v0.2.5 refuses as another epoch and never treats as missing, beside the v2 marker at epoch 2, writer 4, minimum reader 4; the release preflight and the host accept exactly that pair and no other two-marker inventory. The host writes the v1 fence first (replacing an epoch-1 marker or adding one to an epoch-2 store), syncs, then publishes the v2 marker. The rerun accepts the inventories: original v1 only; original v2 only; v1 fence alone or with the original v2; the final pair. *Completion fact:* after deletion the host commits a new Audit record, registered additively with frozen vectors and schema bounds, binding database, incarnation, cut receipt and the deletion's verified totals. *Open:* the release daemon decides on the marker pair and the in-store facts, before any marker advance: it opens a store only if its catalog is V3 and its origin is `FreshV3`, or `V2ToV3` with the completion fact. It refuses with nothing changed an epoch-1 store and a catalog V2 store at any writer, naming `riffdbd --convert-storage`, and a `V2ToV3` store without the completion fact, naming the rerun. *AFC-013* is amended explicitly, since its in-place advance is a MUST: after "in place via `DurableFormatAction::OnlineCompatibleAdvance`" insert "when the store's authoritative catalog and catalog facts are those the binary runs; the binary decides this before any marker advance. A store whose authoritative catalog is V2 or whose epoch is 1 is refused with a typed error naming the offline conversion, which runs in place and keeps every authoritative row; its followers are bootstrapped again." *AFC-014*'s online staging is replaced by: "Physical epoch and catalog transitions before 1.0 are offline conversions of a stopped node, reported by `server upgrade-check` and `cargo riffdb upgrade`; no online staging path exists."
14. **What the conversion invalidates and keeps.** Invalidated: every follower, source hold, registration, acknowledgement, replication cursor and stream position before the cut; a request below the cut refuses and the follower bootstraps. Kept: entities, commits, events, outcomes and idempotency records, audit rows, capabilities, contract and catalog history, event-consumer checkpoints and outbox rows (they bind commit and event sequences and the contract lineage, never the storage catalog **[R]**), retention watermark and tombstones, and the projection sidecar (projection identity binds the contract lineage **[R]**). Projections are not rebuilt.
15. **Backups and archives from before the cut.** A pre-cut backup or archive prefix is restored only by the binary that wrote it, then converted. 0.3.0 refuses one with a typed error naming that sequence and keeps no catalog V2 restore, archive replay or point-in-time path. A V3 archive begins with a new base backup; 0.3.0 refuses to extend a catalog V2 archive destination.
16. **A store that has already pruned.** The conversion reads no projection plan input and requires no source closure; it activates V3 with no published source. ADR-0326 decision 4's `SourceUnavailable` and ADR-0325 decisions 11 and 12's closure no longer gate it. What a pruned store's projections rebuild from belongs to decision 19(a).
17. **A fenced former primary.** Its writes past the fence were never replicated and are abandoned. The host refuses a fenced store, saying so and that the node rejoins by bootstrap from the converted primary after its data directory is emptied.
18. **The single 0.3.0 upgrade procedure** (ADR-0380 decision 19 defers to it; it replaces ADR-0379's and ADR-0381's per-node rule): with no contract migration in flight, retire every follower registration on the running primary with `riffdb follower retire`, and take a verified backup of the primary with the old binary, the only recovery if a conversion fails after step (iv); stop every node; install 0.3.0 everywhere; on the primary run `riffdbd --convert-storage <ALIAS> --dry-run`, then without `--dry-run`; start the primary and take a new base backup; empty every follower's and fenced node's data directory and bootstrap it. No other order is supported or built.
19. **Program.** (a) *Projection sources on catalog V3*, replacing ADR-0383's blocked rewrite: worker, seeder and readers; incremental evaluation from a prior source plus tail; a per-source bound not sized to one seed; publication under AGENTS.md boundaries 5 and 6 and the writer's throughput; follower generations against the SPEC sentence after PRJ-004; the pruned-store finding. (b) *Removal of the host's predecessor code* (V2 recovery, validation and the epoch-1 reader) when a later release drops the conversion edge. Every V1 and V2 running path, revision-1 writer, the online epoch upgrade and the server's V2 restore go in 0.3.0 (WP-978).

## Options considered

1. **One catalog, one offline conversion from every earlier store, completion-keyed refusal:** chosen. No catalog branch runs; one command keeps all data from v0.2.5 or main.
2. **An intermediate release moving v0.2.5 to epoch 2 first:** rejected by the maintainer.
3. **Keep the AFC-014 loopback epoch upgrade, then cut:** rejected; online machinery, and it would stream V2 frames into a V3-only binary.
4. **A running server that serves V2 and V3:** rejected; 48 permanent two-way branches and mixed-version machinery.
5. **Keep predecessor rows under ADR-0326's two-case context, or keep journal extents and reclaim them later:** rejected; code for rows nothing reads, and the extent owner runs only in a live store.
6. **Retirement written on V2 before the cut, or bound into the `V2ToV3` fact:** rejected for the reasons in decision 12.
7. **A separate `riffdb storage convert` CLI:** rejected; it needs a second configuration resolver and cannot hold the daemon's lock.

## Consequences

- Every existing store needs one conversion; every follower and fenced node is bootstrapped again; the release is one-way. The procedure and dry run are the release-note entry.
- Hydration grows the redb file by the retained journal-resident history; the journal files it removes free about the same space after the run.
- The V3 leg doubles test time in `./scripts/ci-all` until WP-970.
- **Sequence.** WP-965 single-node V3, attribution 36 in revision 3, the leg (large). WP-966 replication (after WP-965). WP-967 restore and archive (after WP-965). WP-952 retirement on V3 (after WP-956, WP-965). WP-968 promotion with retirement (after WP-952, WP-966, WP-967). WP-954 saga pins on V3 (after WP-956, WP-965). WP-969 intake: probes, pinned earlier binaries, refusals, step (ii), validation (after WP-956, WP-965, WP-954). WP-976 markers, conversions, cut, retirement after the cut, dry run complete (after WP-969, WP-952). WP-977 deletion and completion fact (after WP-976). WP-970 switch: creation, identity, open and refusals, negotiation removal, `upgrade-check` (after WP-966 to WP-968, WP-977). WP-978 removal (after WP-970). WP-979 documentation (after WP-978).
- **Earlier binaries in CI.** `fixtures/compatibility/previous-binaries-v1.json` pins v0.2.5 (`9aff4ad80`) and the previous main commit (the parent of WP-969's first commit); `scripts/build-previous-binaries` builds both `riffdbd` with default features and `--locked` into a cache keyed by commit; every test naming an earlier binary uses them.
- **Interleaving.** WP-953, WP-958 to WP-960 touch the migration stage; WP-965 takes it last. WP-957 is independent. WP-961 to WP-964 wait for decision 19(a).
- **ADR-0324's machinery, as found.** Usable: record types, namespaces, allocator, accounting, staging map, double evaluation, page-wise copy, publish and abort **[P]**. To rebuild: evaluation always from commit 1, capture refuses a non-zero watermark, `await_maintenance_turn` refuses instead of waiting, no seeder, reader or generation pin, and a per-source bound any tenant-by-day projection exceeds **[R]**.
- **Not verified:** the **[U]** premises of decisions 7, 8, 9 and 12 and the context; whether v0.2.5's v1 marker decoder accepts an epoch-2 identity before refusing it.

## Standing design tests

- **Interface safety:** no application or operator surface selects a catalog, skips validation, converts a fenced, attached or migrating store, or removes an unretired registration; the dry run cannot mutate; the leg configuration exists in no release binary.
- **Scale:** the cut is one fixed-size commit after streaming validation; hydration, deletion and validation are bounded per step and resumable; hydration copies retained history once; the running server gains no per-catalog state.

## Checks

- The V3 leg and `scripts/check-catalog-v3-leg`; the pending list empty before WP-970.
- `tests/storage_recovery/`: conversion of Standard and Hardened stores written by the pinned v0.2.5 and previous main binaries, unpruned, pruned, promoted with and without ledger, with retired followers; dry run with byte equality; process cuts at every sub-step of (ii) and every later edge, checked with both pinned binaries and the release binary; each typed refusal; byte equality of every kept namespace and resolved row.
- Frozen vectors for catalog revision 3 with attribution 36, the `V2ToV3` fact, the completion fact, the v1 fence marker and a V3 bootstrap; `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-version-topology`.
