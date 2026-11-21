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
  - ADR-0326 decisions 1, 6 and 8 by reclaiming every predecessor history row inside the offline cut, so no catalog V2 row reaches a running server.
  - ADR-0326 decision 4 and ADR-0325 decisions 11 and 12 by cutting without projection plan input and by letting the operator retire follower registrations in the cut.
  - ADR-0325 decision 7 by removing the follower catalog selection; a running server knows one catalog.
  - SPEC AFC-013 for this one step, by refusing a catalog V2 store with a typed error naming the conversion.
supersedes: []
requirements: [AFC-013, REP-002, REP-003, REP-005, REC-001, REC-004, STO-012, PRJ-004]
packages: [WP-965, WP-966, WP-967, WP-968, WP-969, WP-970]
obligations:
  - id: v3-store-runs-every-single-node-path
    description: A store created by the Fresh V3 recipe bootstraps its first capability, deploys a contract, commits, serves composite views and consumers, exports, scrubs with authority withdrawal, backs up and reopens, under both commit profiles.
    package: WP-965
    proof: a_fresh_catalog_v3_store_runs_every_single_node_path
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
  - id: cut-keeps-data
    description: The offline cut of a catalog V2 store, pruned or not, keeps every authoritative row, the application frontier, consumer checkpoints and outbox, leaves no predecessor history row, and the store then starts and commits.
    package: WP-969
    proof: an_offline_catalog_cut_keeps_all_data_and_starts_as_catalog_v3
  - id: cut-crash-and-retry
    description: A process cut before, inside and after the cut commit and during reclamation leaves an uncut convertible store or a cut store; a second run changes nothing and allocates nothing.
    package: WP-969
    proof: a_crashed_catalog_cut_is_uncut_or_cut_and_reruns_idempotently
  - id: cut-refuses-typed
    description: The cut refuses, before any mutation and with a typed reason, a fenced predecessor, an attached follower, an unretired promotion, live holds without the retirement flag, a catalog V1 store and a running daemon.
    package: WP-969
    proof: an_ineligible_store_is_refused_by_the_catalog_cut_with_a_typed_reason
  - id: uncut-store-refused
    description: The release daemon refuses a catalog V2 store with the typed refusal naming the conversion mode and changes nothing; the conversion mode cuts a primary and refuses an attached follower naming re-bootstrap; after conversion and re-bootstrap the cluster serves.
    package: WP-970
    proof: an_uncut_store_is_refused_typed_and_serves_after_conversion
  - id: previous-binary-refuses-cut-store
    description: A binary of the previous format writer refuses a cut store, a Fresh V3 store and a backup of either with the typed format refusal.
    package: WP-970
    proof: a_previous_writer_binary_refuses_a_catalog_v3_store
review_triggers:
  - A running server opens, serves, replicates or promotes a catalog V2 store, or gains a second catalog selection.
  - The cut drops an authoritative row, an audit fact, a consumer checkpoint or an outbox row, or relabels a predecessor frame.
  - A follower registration or hold is removed by the cut without the operator's explicit flag.
  - A fenced predecessor, an attached follower or an unretired promotion becomes Active through the cut.
  - Projection plan input, a cache or a derived row is consulted by the cut.
  - A new attribution tag, catalog version or authoritative namespace is required.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0384: Catalog V3 Production Foundation And Offline Catalog Cut

## Context

Premise tags: **[P]** probed on 2026-11-21 (temporary change on a detached copy of `9fe0e0c05`, deleted), **[R]** read in the source, **[U]** unverified. The full site inventory and the probe counts are in `docs/architecture/CATALOG-V3-SITE-INVENTORY.md`.

Every production store is created under authoritative catalog V2 and keeps it for life **[R]**; the digest is part of the lineage, every frame binding and the stream handshake **[R]**. ADR-0324's replay sources need four namespaces that exist only in catalog V3, so the projection recovery defects of ADR-0383 cannot be fixed on any existing or new store. ADR-0325 and ADR-0326 decided the V3 records and one offline V2 to V3 cut; almost none of it runs. Switching store creation to the existing Fresh V3 recipe and running the suites gave: storage library 132 of 1,695 failing, server library 107 of 769, the real-daemon follower target 22 of 32 **[P]**. A Fresh V3 store cannot bootstrap its first capability, because that step requires an empty Audit table and the store's origin fact is in it; follower registration does not commit; bootstrap materialization, the restore stamp and the primary fence fail; a restored or promoted V3 store could not reopen (the cold-origin check accepts only incarnation 1, initial epoch); a failed retained-history scrub does not withdraw authority **[P]**. Of 91 inventoried sites 36 already handle V3, 48 must change, 5 are predecessor-only, 2 are unknown, and the first of those causes was found by no search for a catalog name. The cut's predecessor validation is built only for a marker of epoch 1, writer 4 and against a byte-exact backup; the current marker is epoch 2, writer 2 (ADR-0353), so it can validate no store this release line produces **[R]**. The cut transaction, its receipt and the `V2ToV3` origin are never constructed **[R]**.

The maintainer decided on 2026-11-21 to build the V3 foundation, to gate 0.3.0 on it, to fix the design without stop-gaps, and that before 1.0.0 breaking format changes are allowed with no mixed-version machinery, provided an upgrade path keeps the data and may be offline. This record decides the foundation and the cut. It decides nothing about how replay sources are built or seeded; decision 14 lists those records.

## Decision

1. **One catalog in a running server.** From the release that carries this record, a running `riffdbd` creates, opens, replicates, restores, promotes and scrubs catalog V3 stores only. Catalog V1 and V2 declarations, revision-1 records and their frozen vectors stay registered and decodable; they are read only by the offline cut of decisions 6 to 10 and by the offline restore of decision 12. No configuration, flag, handshake field or decoded byte selects a catalog.
2. **Creation.** `initialize_database` uses the Fresh V3 recipe: the `FreshV3` origin fact at administration sequence 1, the V3 activation receipt, Active admission revision 2 and the source allocator at `Next(1)`, as ADR-0326 decision 10 states. The V2 recipe and its transient pre-V3 registry become fixture-only. Capability bootstrap's emptiness premise becomes "no audit row other than this store's exact catalog-origin fact"; the origin fact is never counted as an administrative act of a principal.
3. **Records on V3.** A V3 store writes admission, fence and promotion revision 2 (ADR-0325 decision 2) and nothing of revision 1. The promotion retirement record of ADR-0379 keeps its family and wire form, which already carries the digest **[R]**, and its constructor accepts the V3 lineage. Fence plan, state, proof and transaction, promotion and demotion cutover, `current_record`, the operational-port admission check and the scrub authority withdrawal select by the store's declared catalog through the one dispatch owner (`catalog_dispatch`), never by comparing with a V2 constant.
4. **Replication.** The stream handshake, follower configuration, persisted role and fence request bind the V3 digest as a constant of the binary. The replication catalog-version negotiation is removed: a peer that offers anything but V3 is refused with the existing typed catalog refusal. Bootstrap transfer installs the V3 catalog root, the origin or inheritance facts and the four source namespaces at its fence, as ADR-0324 decision 5 and ADR-0326 decision 9 state.
5. **New incarnations.** Restore and promotion of a V3 store write the inheritance fact of ADR-0326 decisions 11 to 15 in their anchor transaction, with the witness list that the published sources require; until the records of decision 14 publish sources that list is empty, and the transaction shape does not change when it fills. Cold-origin validation follows origin and inheritance facts across incarnations and epochs (ADR-0326 decision 16) instead of accepting incarnation 1 only.
6. **The cut is hosted by the conversion mode.** `riffdbd --convert-storage <ALIAS>` (ADR-0379, WP-956) runs its registered conversions in one fixed order: promotion retirement (ADR-0379), saga rows (ADR-0381), catalog cut. The cut is last because it requires that no promotion is unresolved and because it becomes the history anchor: every earlier conversion receipt is a predecessor receipt in front of it. The format marker advances once, to writer 3 with minimum reader 3, only after every conversion and the reclamation of decision 9 have completed; a fresh store is created at writer 3. No store is advanced in place at ordinary start.
7. **Predecessor validation, in place.** Under the exclusive maintenance owner and the daemon's lock, with validation inputs built from the server configuration, the host runs the complete ordinary source validation of the catalog V2 store, the same validator the previous release ran at start, then the legacy-controls commitment of ADR-0326 decision 7 and the hold observation. It needs no backup and no second copy: the cut is one atomic commit and the store before it is the exact predecessor. The existing `offline_predecessor` owner is re-based from "epoch 1, writer 4, immutable backup" to "the store itself under exclusive custody"; its legacy-controls and hold observers are reused.
8. **Eligibility, refused typed before any mutation.** The store is catalog V2, source mode, explicitly Active, with no unresolved fence and no unretired promotion; no bootstrap, archive, restore or migration receipt is open; and its source holds are empty, or every registration is `Retired`, or the operator passed `--retire-followers`. With that flag the cut removes every registration and hold in its own commit; their registration and stream audit facts stay. Without it a live registration is a typed drain refusal that lists the holds. A fenced predecessor stays fenced and is refused: it is a superseded lineage, and its node rejoins by bootstrap. An attached follower is refused naming re-bootstrap. A catalog V1 store is refused **[U: whether any epoch-2 store can be V1; the package probes and reports]**.
9. **The cut transaction and reclamation.** One hardened commit, exactly ADR-0326 decision 5: the `V2ToV3` fact with the decision 7 commitment at the next administration sequence, the administration allocator, the exact registry replacement, the source allocator at `Next(1)`, the four source tables, the V3 catalog root, Active admission revision 2, and a history state whose anchor, minimum resume and tail are the cut receipt; database id, incarnation, epoch, physical sequence chain and application frontier are unchanged. It carries no new attribution. After the commit and before the marker advance, the host deletes every predecessor history row through the existing reclamation owner, in bounded steps, and verifies none remains. A store therefore never runs with rows of two catalogs, and the private two-case validation context of ADR-0326 decisions 6 and 8 is not built. This is sound because the cut already makes every pre-cut position unreachable (decision 10) and because history below the anchor is ordinarily reclaimed **[R; U: that no post-cut reader needs a pre-cut history row. WP-969 probes outcome lookup, export, consumers and point-in-time recovery first and stops if one does]**.
10. **What the cut invalidates and what it keeps.** Invalidated: every follower, source hold, registration, acknowledgement, replication cursor and stream position before the cut; a request below the cut refuses and the follower bootstraps again. Kept unchanged: entities, commits, events, outcomes and idempotency records, audit rows, capabilities, contract and catalog history, event-consumer checkpoints and outbox rows (they bind commit and event sequences and the contract lineage, never the storage catalog **[R]**), retention watermark and tombstones, and the projection sidecar (projection identity binds the contract lineage **[R]**). Projections are not rebuilt by the cut.
11. **A store that has already pruned.** The cut reads no projection plan input and requires no source closure: it activates V3 with no published source. ADR-0326 decision 4's `SourceUnavailable` for missing plan input and ADR-0325 decisions 11 and 12's closure requirement no longer gate the cut. A pruned primary keeps all its data and converts like any other. What its projections can be rebuilt from, and the typed finding for a projection whose history is gone, belong to the projection-source record of decision 14; until that record's packages land, projection recovery behaves exactly as before the cut.
12. **Backups and archives from before the cut.** A catalog V2 backup stays restorable by the existing offline restore, which yields a catalog V2 store that the daemon refuses and the conversion mode then cuts. The archive prefix before the cut ends at the cut; point-in-time recovery to an earlier instant restores the V2 base and replays V2 frames offline, then converts **[U: that archive restore of a V2 prefix still runs once the server paths are V3-only; WP-970 keeps the existing test of it green or reports]**. The host tells the operator to take a new base backup after conversion. No running-server path reads a V2 backup.
13. **Uncut stores and old binaries (amends AFC-013 for this step).** The release daemon refuses a writer-2 store at the existing format preflight, before open and with nothing changed, with the typed refusal naming `riffdbd --convert-storage <ALIAS>`; run on an attached follower's store, the conversion mode refuses with the typed reason naming re-bootstrap. A writer-2 binary refuses a writer-3 store, backup and frame by minimum reader. Cluster procedure, with no negotiation: stop every node; install the release everywhere; on the primary run the conversion mode with `--retire-followers`; start the primary; empty each follower's data directory and bootstrap it. AFC-013 otherwise stands; its sentence gains: "The step from a store whose authoritative catalog is V2 is the one exception: it is refused with a typed error naming the offline conversion, which runs in place and needs no backup or second copy; an attached follower of such a store is bootstrapped again." Reasons: the digest is in every frame and handshake, so no in-place advance keeps a follower attached; the cut removes follower registrations, which only an operator may decide; and one refusal for every uncut store keeps a second catalog out of the running server.
14. **Program: records still to be written.** (a) *Projection sources on catalog V3*, replacing ADR-0383's blocked rewrite and amending ADR-0324: the production source worker, seeder and readers; incremental evaluation from a prior source plus tail; a per-source bound that is not sized to one seed; publication with respect to AGENTS.md boundaries 5 and 6 and the writer's throughput; follower generations against the SPEC sentence after PRJ-004; the pruned-store finding of decision 11. (b) *Removal of predecessor code* after the release that carries the cut: the V1 and V2 running paths, revision-1 writers and the V2 offline restore, at the next writer advance. Nothing else is known to be needed.

## Options considered

1. **One catalog, offline cut that reclaims predecessor history, typed refusal of uncut stores:** chosen. The running server has no catalog branch, the cut is one commit plus bounded deletion, and the upgrade keeps all data.
2. **A running server that serves V2 and V3 stores:** rejected. AFC-013 would stand unamended, but all 48 changing sites become permanent two-way branches, replay sources stay impossible on V2 stores, and it is the mixed-version machinery the maintainer excluded.
3. **Cut automatically at ordinary start when the store is eligible:** rejected, with regret for single-node stores. It keeps AFC-013's words for them, but any store with a follower must still be refused, an attached follower cannot be cut at all, so the amendment is needed anyway, and two entry points to one one-way transition is a second path to prove.
4. **ADR-0326 as accepted, keeping predecessor rows under a two-case context until ordinary retention reclaims them:** rejected. Nothing can read those rows after the cut, and the context would be validation, scrub and retention code that exists only for rows nobody can use.
5. **A new incarnation by export and re-import or by restore:** rejected, as in ADR-0326; it resets history ancestry and changes identity for consumers that the cut leaves alone.

## Consequences

- Every existing store needs one run of the conversion mode; every follower is bootstrapped again; the release is one-way.
- Catalog V2 remains as offline predecessor code and frozen vectors for one release line.
- ADR-0379's in-place writer advance at ordinary start, built by WP-952 and WP-956, has no eligible store once WP-970 lands and is removed there; until then main keeps it.
- **Sequence.** WP-965 single-node V3 paths (large). WP-966 replication, fence and demotion on V3 (large; after WP-965). WP-967 restore, inheritance fact, archive and cross-incarnation reopen (large; after WP-965; parallel with WP-966). WP-968 promotion on V3 with retirement (medium; after WP-966, WP-967 and WP-952). WP-969 the cut in the conversion host (large; after WP-956 and WP-965; parallel with WP-966 to WP-968). WP-970 the switch: Fresh V3 creation, typed refusals, removal of V2 running paths and the negotiation, fixtures, simulator, handbook, SPEC and release notes (large; after all). Through WP-969 production still creates and runs V2 and every new path is exercised through the fixture recipe by running the existing suites against it, so main is green and shippable as today at each step; nothing between is half-switched. WP-970 is the single commit series after which only V3 runs, and 0.3.0 ships after it.
- **Interleaving.** WP-956 and WP-952 land first; WP-968 ports their retirement to V3. WP-953, WP-958, WP-959 and WP-960 (contract cutover) touch the migration stage, which is a clone through the backup anchor: WP-965 takes the stage clone last, after WP-958. WP-954's saga-row conversion registers in the host before the cut. WP-957 is independent. WP-961 to WP-964 wait for the record of decision 14(a) and are re-scoped by it.
- **ADR-0324's machinery, as found.** Usable: the record types, namespaces, source allocator, origin and usage accounting, the staging map, the double evaluation and the page-wise copy, publish and abort steps; their tests pass on V3-created stores **[P]**. To build or rebuild: the driver always evaluates from commit 1 and capture refuses any store with a non-zero watermark, so no second source can follow a prune **[R]**; `await_maintenance_turn` refuses instead of waiting, so publication under writer load returns `SourceUnavailable` **[R]**; the adapter is behind a feature no crate enables; there is no seeder, source reader or generation pin **[R]**. The 65,536-row, 64 MiB bound per source is exceeded by any projection keyed by tenant and day: the example applications declare two history projections, one of at most 64 groups and one of workspaces times days **[R]**. A materially simpler design is plausible now that formats may break, a source as an ordinary coordinator-committed compaction row set advanced incrementally with the commits it folds, and the record of decision 14(a) must compare it with completing ADR-0324 before either is built.
- **Not verified:** publication under real concurrent load and a second source after a prune were read, not run; columnar and vector follower restart after a prune was not run; the two **[U]** premises of decisions 9 and 12; that the previous binary refuses typed rather than panics on a V3 store.

## Standing design tests

- **Interface safety:** no application or operator surface selects a catalog, skips the cut's validation, or converts a fenced or attached store; `--retire-followers` removes replication registrations only and can drop no data.
- **Scale:** the cut is one fixed-size commit after a streaming validation; reclamation is bounded per step; the running server gains no per-catalog state.

## Checks

- Existing storage, service, server and real-daemon suites run against Fresh V3 stores throughout WP-965 to WP-968, with the failing counts of the inventory driven to zero.
- `tests/storage_recovery/`: the cut on unpruned, pruned, retired-promotion and follower-bearing fixtures written by the previous release; process cuts at every edge; each typed refusal; byte-equality of every kept namespace before and after.
- Frozen vectors for catalog revision 3, the `V2ToV3` fact and a V3 bootstrap; `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-version-topology`.
