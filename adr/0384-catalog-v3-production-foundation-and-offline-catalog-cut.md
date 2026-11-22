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
  - ADR-0353 decision 1 for catalog V2 and epoch-1 stores, which are refused instead of advanced in place; decision 2 by retiring the online loopback epoch upgrade; decision 3 by removing the replication catalog-version negotiation.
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
    description: The catalog V3 test leg runs every target, real-daemon targets included, against Fresh V3 stores; a listed pending test that passes or an unlisted test that fails fails the leg.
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
    description: The conversion refuses, before any byte changes and with a typed reason and remedy, a running daemon, a fenced store, an attached follower, a registration that is not Retired, a legacy hold, an unshipped archive tail, an online contract migration in flight, an open maintenance receipt and an unresolved fence.
    package: WP-969
    proof: an_ineligible_store_is_refused_by_the_conversion_with_a_typed_reason
  - id: convert-dry-run-changes-nothing
    description: A dry run on an eligible store written by v0.2.5 and on one written by the previous main build validates, stages and aborts, and leaves every file in the data directory byte-identical.
    package: WP-969
    proof: a_conversion_dry_run_validates_and_changes_no_byte
  - id: convert-keeps-data
    description: The conversion of a v0.2.5 store and of an epoch-2 catalog V2 store (and, if the decision 7 gate finds one possible, of a catalog V1 store written by v0.2.5), pruned or not, promoted or not, keeps every authoritative row, audit fact, consumer checkpoint and outbox row and the application frontier, and the store then starts and commits.
    package: WP-976
    proof: a_converted_store_keeps_all_data_and_starts_as_catalog_v3
  - id: half-converted-store-refused-everywhere
    description: A process cut at every edge after the marker floor is raised leaves a store that the release daemon refuses naming the rerun, that v0.2.5 and the previous main binary refuse at format preflight, and that a second conversion run completes without a second allocation.
    package: WP-976
    proof: a_half_converted_store_is_refused_by_every_binary_and_completes_on_rerun
  - id: below-anchor-deletion
    description: After conversion no history row below the cut anchor, no commit stub resolving into a pre-cut frame and no journal extent holding a catalog V2 frame remains; a process cut during deletion resumes; the completion fact is written last.
    package: WP-977
    proof: a_converted_store_retains_no_catalog_v2_row_or_frame
  - id: uncut-store-refused
    description: The release daemon refuses an epoch-1 store, a catalog V2 store, a V2 backup and a V2 archive prefix with the typed refusal naming the conversion and changes nothing; after conversion and follower bootstrap the cluster serves.
    package: WP-970
    proof: an_uncut_store_is_refused_typed_and_serves_after_conversion
  - id: previous-binary-refuses-cut-store
    description: v0.2.5 and the previous main binary refuse a converted store, a Fresh V3 store and a backup of either with a typed format refusal, never an offered upgrade.
    package: WP-970
    proof: a_previous_binary_refuses_a_catalog_v3_store
review_triggers:
  - A running server opens, serves, replicates, restores or promotes a catalog V2 store or backup, or gains a second catalog selection.
  - The conversion drops an authoritative row, an audit fact, a consumer checkpoint or an outbox row, or relabels a predecessor frame.
  - A follower registration or hold is removed other than as a validated Retired policy.
  - A fenced store, an attached follower or a store with a migration in flight is converted.
  - Any conversion commit precedes the marker floor raise, or the completion fact precedes the deletion.
  - Projection plan input, a cache or a derived row is consulted by the conversion.
  - A new attribution tag, catalog version or authoritative namespace is required.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0384: Catalog V3 Production Foundation And Offline Catalog Cut

## Context

Premise tags: **[P]** probed on 2026-11-21 (temporary change on a detached copy of `9fe0e0c05`, deleted), **[R]** read in the source on 2026-11-21, **[U]** unverified. Site inventory, probe counts and the review findings: `docs/architecture/CATALOG-V3-SITE-INVENTORY.md`.

Every production store is created under authoritative catalog V2 and keeps it for life **[R]**; the digest is part of the lineage, every frame binding and the stream handshake **[R]**. ADR-0324's replay sources need four namespaces that exist only in catalog V3, so ADR-0383's projection recovery defects cannot be fixed on any existing store. ADR-0325 and ADR-0326 decided the V3 records and one offline V2 to V3 cut; almost none of it runs. With store creation switched to the Fresh V3 recipe: storage library 132 of 1,695 tests failing, server library 107 of 769, real-daemon follower target 22 of 32 **[P]**; capability bootstrap, follower registration, bootstrap materialisation, the restore stamp, the primary fence, cross-incarnation reopen and scrub authority withdrawal fail on V3 **[P]**. Of 91 inventoried sites 36 handle V3, 48 must change, 5 are predecessor-only, 2 unknown.

An adversarial review found the upgrade half of the first draft unworkable; each finding was re-read here:
- The only released line is v0.2.5, tagged 2026-11-14: durable epoch 1, writer 5, catalog V2, `.riffdb-format-v1` marker **[R: `release/RELEASE_NOTES.md`; v0.2.5 `durable_format.rs`, `initialization.rs`]**. Epoch 2 (ADR-0353, WP-941 `3e5dfb52f`) is unreleased; main is epoch 2, writer 2, and WP-952's uncommitted work moves it to writer 3, minimum reader 3 **[R]**. The draft accepted only epoch-2 stores, so v0.2.5 had no data-keeping path. Both epochs use redb layout 1 and the current binary reads every storage, registry, frame and extent version v0.2.5 writes **[R: readable-version lists at both revisions]**; that it opens a v0.2.5 store's bytes correctly is **[U]**.
- The existing source-history reclamation deletes only from minimum resume upward (`changelog_source_control_retention.rs` `floor_with`) **[R]**; after a cut whose anchor, minimum resume and tail are the cut, it can delete nothing below it.
- Journal recovery requires the recorded frame catalog to equal the lineage's (`changelog_v3_journal.rs`, both recovery paths) **[R]**, so a V2 frame left unmaterialised past a cut is `CorruptData`. The marker is a sibling file (`format_preflight.rs`) **[R]**. v0.2.5 classifies a database without a `.riffdb-format-v1` marker as a pre-manifest writer-0 store and offers an offline in-place upgrade **[R: v0.2.5 `format_preflight.rs`]**; it refuses a v1 marker naming another epoch **[R]**. A main binary refuses a v2 marker whose minimum reader exceeds its own **[R: `preflight_marker_for_manifest`]**.
- Under the Standard profile, `COMMITS` and `HISTORY` rows may be stubs resolved from retained journal extents (ADR-0263, `history_stub.rs`) **[R]**; segment resolution reads by key without the frame's catalog **[R]**, while receipt resolution decodes under the recorded catalog **[R]**. How the extent scanner and physical scrub treat V2-bound frames under a V3 lineage is **[U]**.
- Generic audit readers decode every Audit row as an administration record and return `CorruptData` on anything else (`administration.rs` `published_reactive_module_sequence`) **[R]**; the origin fact is such a row.
- ADR-0326 decision 9 permits removing only validated Retired policies **[R]**; v0.2.5 already has an audited `riffdb follower retire` **[R: v0.2.5 `cli.rs`, `RetireFollower`]**. v0.2.5 has no online contract migration **[R: no `online_migration.rs` at the tag]**.
- Harnesses create stores through `initialize_database` (75 files) and 17 real-daemon targets run the production `riffdbd` **[R]**; nothing ran the suites on V3 except the deleted probe.
- WP-952 has not landed and `receipt.rs` has no `PromotionRetirement` attribution yet **[R]**, so catalog revision 3 is not final.

The maintainer decided on 2026-11-21 to build the V3 foundation and gate 0.3.0 on it, with no stop-gaps; before 1.0.0 breaking format changes need no online or mixed-version machinery but must keep an offline data-preserving upgrade, versioned encodings, fixtures, a typed refusal and a release note. In session the maintainer also decided decisions 7, 15 and 17 below, that every existing store must have an offline data-keeping upgrade (so a catalog V1 store, if one can exist, is converted, decision 7), that followers are retired on the running old primary by the existing audited operation with no retirement written by the host (decision 8), and that the V3 leg runs on every `ci-all` until WP-970 (decision 6). ADR-0380 decision 19 makes a stopped offline upgrade the only one across its revision and defers to this record's procedure when both ship.

## Decision

**Foundation.**

1. **One catalog in a running server.** From 0.3.0, a running `riffdbd` creates, opens, replicates, restores, promotes and scrubs catalog V3 stores only. Catalog V1 and V2 declarations, revision-1 records and frozen vectors stay registered and decodable for the conversion host of decision 7, which alone reads them. No configuration, flag, handshake field or decoded byte selects a catalog.
2. **Creation.** `initialize_database` uses the Fresh V3 recipe: the `FreshV3` origin fact at administration sequence 1, the V3 activation receipt, Active admission revision 2 and the source allocator at `Next(1)` (ADR-0326 decision 10), including the losing side of two concurrent initialisations. Capability bootstrap's emptiness premise becomes "no Audit row other than this store's exact catalog-origin fact".
3. **Records on V3.** A V3 store writes admission, fence and promotion revision 2 (ADR-0325 decision 2) and nothing of revision 1. ADR-0379's retirement record keeps its family and wire form and accepts the V3 lineage. Fence plan, state, proof and transaction, promotion and demotion cutover, `current_record`, the operational-port admission check, scrub authority withdrawal and every generic Audit reader select by the declared catalog through `catalog_dispatch`, and read the origin, inheritance and completion facts as catalog facts, never as a principal's administrative act.
4. **Replication.** Stream handshake, follower configuration, persisted role and fence request bind the V3 digest as a constant of the binary. The catalog-version negotiation is removed; a peer offering anything else gets the existing typed catalog refusal. Bootstrap transfer installs the V3 catalog root, the origin, inheritance and completion facts and the four source namespaces at its fence (ADR-0324 decision 5, ADR-0326 decision 9).
5. **New incarnations.** Restore and promotion of a V3 store write ADR-0326's inheritance fact (decisions 11 to 15) in their anchor transaction, with an empty witness list until sources publish. Cold-origin validation follows origin and inheritance facts across incarnations and epochs (decision 16).
6. **Test matrix until the switch.** A fixture-only creation selector, compiled only under `test-fixtures` and read once at store creation from the environment, makes `initialize_database` and a first daemon start use the Fresh V3 recipe. `./scripts/ci-all` gains a V3 leg that runs every nextest target, real-daemon targets included (built with `--all-features`, so the spawned `riffdbd` honours the selector), with the selector set. A checked-in pending list names the tests not yet passing on V3; `scripts/check-catalog-v3-leg` fails the leg when a listed test passes or an unlisted one fails, so the list only shrinks. `scripts/check-workspace-policy` proves the release `riffdbd` is built without `test-fixtures`. WP-965 adds the selector, leg and list from the inventory's failures; WP-966 to WP-968 empty it; WP-970 deletes selector, list and leg. Main stays green on both legs throughout.

**Upgrade.**

7. **One upgrade path: `riffdb storage convert`.** 0.3.0 has one upgrade path from every earlier store: the stopped-node conversion `riffdb storage convert --config <server.toml> --database <alias>` (ADR-0379 decision 12's host, `riffdbd --convert-storage`, WP-956). It accepts an epoch-1, writer-5, catalog V2 store (v0.2.5) and an epoch-2, writer-1-to-3, catalog V2 store (main builds), and writes an epoch-2, writer-4, minimum-reader-4, catalog V3 store in one run, in place, with no backup or second copy. The AFC-014 loopback-follower epoch upgrade (`riffdb storage upgrade --online`, `EPOCH_ONE_ONLINE_UPGRADE_EDGE`) is retired; `riffdb server upgrade-check` and `cargo riffdb upgrade` report the conversion as the only action for those stores. No intermediate release is made. **Catalog V1, gated by a probe:** WP-969's first step establishes whether any store that reaches v0.2.5 can be catalog V1 (legacy activation, `startup_v3_activation.rs`) **[U]**. If it can, the conversion also accepts an epoch-1 catalog V1 store and writes the same V3 result in the same run, with V1 predecessor validation in the host, the same refusals, order and proofs, and a V1 fixture written by the v0.2.5 binary; this then amends ADR-0326 decision 1 to permit a V1 to V3 cut. If it cannot, no release produced such a store and the host refuses one as unknown bytes (AFC-012); no existing store is left without a path.
8. **Eligibility, refused typed before any byte changes.** Under the exclusive maintenance owner and the daemon lock, from configuration and read-only inspection only, the host refuses, each with a typed reason and remedy: a running daemon; a fenced store (decision 17); an attached follower, naming bootstrap from the converted primary; any registration not `Retired` or any legacy hold, listing them and naming `riffdb follower retire` on the old primary, so that removal is a separate audited act before the cut and the host writes no retirement of its own; an archive destination behind the tail, naming a start of the old binary until it drains **[U: where the shipped frontier is read; WP-969 probes]**; an online contract migration in flight (any non-terminal receipt, a stage, or Prepare or Cutover sync rows), naming completion or abort on the old binary (ADR-0380 decision 19); any open bootstrap, archive, restore or offline-migration receipt; an unresolved fence.
9. **Dry run.** `--dry-run` runs decision 8, decision 10's validation, and stages every registered conversion and the cut in write transactions it aborts, then reports what a real run would do. It writes no marker and leaves every data-directory file byte-identical **[U: that redb open and abort write nothing; the obligation measures it]**. A store whose journal holds frames past its checkpoint is reported as needing recovery, not recovered.
10. **Run order.** (i) Custody and decision 8. (ii) Catalog V2 journal recovery to a checkpoint at the tail with no frame past it, by V2 recovery code that lives only in the host. (iii) Complete predecessor validation in place: the ordinary V2 source validation the previous release ran at start, ADR-0326 decision 7's legacy-controls commitment and the hold observation, through `offline_predecessor` re-based from "epoch 1, writer 4, immutable backup" to "this store under exclusive custody". (iv) **Marker floor raise, before any conversion commit:** atomically publish the v2 marker at epoch 2, writer 4, minimum reader 4, and on an epoch-1 store replace (never delete) the v1 marker with one naming epoch 2, so v0.2.5 and main binaries refuse from here on. (v) The registered conversions in fixed order, each its own commit and each accepting epoch-1 stores: promotion retirement (ADR-0379), saga rows (ADR-0381), then the cut (decision 11). (vi) Full ordinary V3 validation of the cut store **[U: that it accepts rows below the anchor before deletion; WP-976 probes and, if not, validates the deletion's result instead]**. (vii) Below-anchor deletion (decision 12). (viii) Full V3 validation, then the completion fact (decision 13). A rerun after a crash at any edge re-derives the step from the in-store catalog, origin and completion facts and continues; it never repeats an allocation.
11. **The cut transaction.** One hardened commit, exactly ADR-0326 decision 5: the `V2ToV3` fact with the decision 7 commitment at the next administration sequence, the administration allocator, the exact registry replacement, the source allocator at `Next(1)`, the four source tables, the V3 catalog root, Active admission revision 2, and a history state whose anchor, minimum resume and tail are the cut receipt; it also removes every validated `Retired` registration (ADR-0326 decision 9), whose audit facts stay. Database id, incarnation, epoch, physical sequence chain and application frontier are unchanged; no new attribution. A checkpoint at the tail follows before step (vi).
12. **Below-anchor deletion owner.** A new owner, separate from source reclamation, runs only when recovery is clean, a checkpoint sits at the tail and the journal replay floor is at or past the cut. In bounded, resumable steps it deletes every `HISTORY` row below the anchor; rewrites every `COMMITS` segment stub whose frame predates the cut into its ordinary row, byte-identical to the resolved value; and then lets the existing extent owner reclaim the pre-cut extents, which are now unreferenced. It verifies that no history row below the anchor, no stub into a pre-cut frame and no extent frame bound to the V2 digest remains. This makes the extent-scanner and scrub question of the context moot by construction: no running path ever reads a V2-bound frame. Nothing after the cut reads a pre-cut history row, because every pre-cut position is invalidated (decision 14) **[U: outcome lookup, export, consumers and point-in-time recovery; WP-976 probes first and stops if one does]**.
13. **Completion fact and refusals (amends AFC-013 and AFC-014).** After deletion the host commits a catalog-cut completion fact: a new Audit record registered additively with frozen vectors and schema bounds, binding database, incarnation, cut receipt and the deletion's verified totals. The release daemon opens a store only if its marker is current, its in-store catalog is V3, and its origin is `FreshV3` or `V2ToV3` with the completion fact; the decision is keyed on those in-store facts, not on the marker alone. It refuses, at preflight and with nothing changed, an epoch-1 store, a writer-1-to-3 store and a catalog V2 store, naming `riffdb storage convert`, and a `V2ToV3` store without the completion fact, naming the rerun. AFC-013 gains: "The one exception is a store whose authoritative catalog is V2 or whose epoch is 1: it is refused with a typed error naming the offline conversion, which runs in place and keeps every authoritative row; its followers are bootstrapped again." AFC-014's online epoch staging is replaced by: "Physical epoch and catalog transitions before 1.0 are offline conversions of a stopped node, reported by `server upgrade-check` and `cargo riffdb upgrade`; no online staging path exists."
14. **What the conversion invalidates and keeps.** Invalidated: every follower, source hold, registration, acknowledgement, replication cursor and stream position before the cut; a request below the cut refuses and the follower bootstraps. Kept: entities, commits, events, outcomes and idempotency records, audit rows, capabilities, contract and catalog history, event-consumer checkpoints and outbox rows (they bind commit and event sequences and the contract lineage, never the storage catalog **[R]**), retention watermark and tombstones, and the projection sidecar (projection identity binds the contract lineage **[R]**). Projections are not rebuilt.
15. **Backups and archives from before the cut.** A pre-cut backup or archive prefix is restored only by the binary that wrote it, then converted. 0.3.0 refuses one with a typed error naming that sequence, and keeps no catalog V2 restore, archive replay or point-in-time path in the running server. A V3 archive begins with a new base backup, which the host tells the operator to take; 0.3.0 refuses to extend a catalog V2 archive destination.
16. **A store that has already pruned.** The conversion reads no projection plan input and requires no source closure; it activates V3 with no published source. ADR-0326 decision 4's `SourceUnavailable` and ADR-0325 decisions 11 and 12's closure no longer gate it. What a pruned store's projections rebuild from belongs to decision 19(a); until then projection recovery behaves as before.
17. **A fenced former primary.** Its writes past the fence were never replicated and are abandoned. The host refuses a fenced store, saying that those writes are abandoned and that the node rejoins by bootstrap from the converted primary after its data directory is emptied.
18. **The single 0.3.0 upgrade procedure** (ADR-0380 decision 19 defers to it): with no contract migration in flight, retire every follower registration on the running primary with `riffdb follower retire`; stop every node; install 0.3.0 everywhere; on the primary run `riffdb storage convert --dry-run`, then `riffdb storage convert`; start the primary and take a new base backup; empty every follower's and every fenced node's data directory and bootstrap it. No other upgrade order is supported or built.
19. **Program.** (a) *Projection sources on catalog V3*, replacing ADR-0383's blocked rewrite: worker, seeder and readers; incremental evaluation from a prior source plus tail; a per-source bound not sized to one seed; publication under AGENTS.md boundaries 5 and 6 and the writer's throughput; follower generations against the SPEC sentence after PRJ-004; the pruned-store finding of decision 16. (b) *Removal of the conversion's predecessor code* (V2 recovery, validation and the epoch-1 reader in the host, V1 and V2 declarations except frozen vectors) when a later release drops the conversion edge. Every V1 and V2 running path, revision-1 writer, the in-place writer advance, the online epoch upgrade and the server's V2 restore are removed in 0.3.0 by WP-978.

## Options considered

1. **One catalog, one offline conversion from every earlier store, completion-keyed refusal:** chosen. No catalog branch runs; one command keeps all data from v0.2.5 or main.
2. **An intermediate release that moves v0.2.5 to epoch 2 first:** rejected by the maintainer; two upgrades and a release with no other purpose.
3. **Keep the AFC-014 loopback-follower epoch upgrade, then cut:** rejected. It is the online machinery the rule excludes, and it would stream V2 frames into a binary that runs only V3.
4. **A running server that serves V2 and V3:** rejected; 48 permanent two-way branches, no replay sources on V2, mixed-version machinery.
5. **Keep predecessor rows under ADR-0326's two-case context:** rejected; validation, scrub and retention code for rows nothing can read.
6. **Remove registrations inside the cut on an operator flag:** rejected after review; ADR-0326 decision 9 removes only validated Retired policies, and v0.2.5's audited retire already exists.
7. **Restore of a V2 backup by 0.3.0:** rejected by the maintainer; it would keep a V2 restore path in the server.

## Consequences

- Every existing store needs one conversion; every follower and fenced node is bootstrapped again; the release is one-way. The dry run and the procedure are the release-note entry.
- ADR-0379's writer 2 to 3 advance at ordinary start (WP-952, WP-956) has no eligible store in 0.3.0 and is removed by WP-978; its conversion step stays in the host. ADR-0380 decision 19's offline abort does not apply to a catalog V2 store, which 0.3.0 does not open; the remedy there is the old binary.
- Until WP-970 the V3 leg doubles test time in `./scripts/ci-all`.
- **Sequence.** WP-965 single-node V3 paths, selector and leg (large; after WP-952). WP-966 replication, fence, demotion (large; after WP-965). WP-967 restore, inheritance, archive, cross-incarnation reopen (large; after WP-965). WP-968 promotion with retirement (medium; after WP-966, WP-967). WP-969 conversion intake: refusals, recovery, predecessor validation, dry run, premise probes (large; after WP-956, WP-965). WP-976 marker floor, conversions on epoch 1, cut transaction, post-cut validation (large; after WP-969, WP-952, WP-954). WP-977 deletion owner, stub rewrite, completion fact (large; after WP-976). WP-970 the switch: Fresh V3 creation, completion-keyed refusals, backup and archive refusals, negotiation removal, `upgrade-check`, selector removal (large; after WP-966 to WP-968 and WP-977). WP-978 removal of V1 and V2 running paths and the online epoch upgrade (medium; after WP-970). WP-979 handbook, SPEC AFC-013 and AFC-014, compatibility page and release notes (small; after WP-978). 0.3.0 ships after WP-979.
- **Interleaving.** WP-953, WP-958 to WP-960 touch the migration stage, a clone through the backup anchor: WP-965 takes it last. WP-957 is independent. WP-961 to WP-964 wait for decision 19(a).
- **ADR-0324's machinery, as found.** Usable: record types, namespaces, allocator, accounting, staging map, double evaluation, page-wise copy, publish and abort **[P]**. To rebuild: the driver always evaluates from commit 1 and capture refuses a non-zero watermark **[R]**; `await_maintenance_turn` refuses instead of waiting **[R]**; the adapter is behind a feature no crate enables, with no seeder, reader or generation pin **[R]**; the 65,536-row, 64 MiB bound per source is exceeded by any projection keyed by tenant and day **[R]**. Decision 19(a) must compare a simpler coordinator-committed compaction source with completing ADR-0324.
- **Not verified:** the **[U]** premises of decisions 8, 9, 10 and 12 and of the context; that current code reads a v0.2.5 store's bytes correctly; whether both markers present confuse the release preflight.

## Standing design tests

- **Interface safety:** no application or operator surface selects a catalog, skips the conversion's validation, converts a fenced, attached or migrating store, or removes a registration that was not retired through its audited operation; the dry run cannot mutate; the test selector does not exist in a release binary.
- **Scale:** the cut is one fixed-size commit after streaming validation; deletion and stub rewrite are bounded per step and resumable; the running server gains no per-catalog state. The stub rewrite copies retained commit segments once, bounded by retained history, not by the store.

## Checks

- The V3 leg and `scripts/check-catalog-v3-leg` through WP-965 to WP-968; the pending list empty before WP-970.
- `tests/storage_recovery/`: conversion of stores written by the v0.2.5 binary and by the previous main build, unpruned, pruned, promoted and with retired followers; a dry run with byte equality; process cuts at every edge with v0.2.5, main and release binaries; each typed refusal; byte-equality of every kept namespace and resolved commit.
- Frozen vectors for catalog revision 3 (after WP-952), the `V2ToV3` fact, the completion fact and a V3 bootstrap; `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-version-topology`.
