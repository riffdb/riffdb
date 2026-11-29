# Authoritative catalog V3 site inventory

Reference for ADR-0384. Every place where the authoritative storage catalog
version or digest is chosen, assumed, hard-coded or matched, at revision
`9fe0e0c05` (2026-11-21), with what must change before catalog V3 can be the
only catalog a running server knows. Line numbers drift; the function names
are the stable reference.

Classes: **ok** already handles V3 or is catalog-generic; **change** hard-codes
V2, refuses V3, or reaches V3 only through a test gate; **pre** predecessor-only
code that stays V2 by design and moves behind the offline cut; **unknown** not
established.

Evidence: **P** a probe ran it (section 1); **R** read in the source.

Historical. Catalog V3 is now the only catalog a running server creates or
opens (WP-970, WP-978), and accepted ADR-0399 removed the offline V2-to-V3
conversion, every upgrade tool and the pinned earlier binaries (WP-998). The
**pre** class, sections 10 and 15 to 17, and every mention of a conversion,
cut, dry run, `riffdbd --convert-storage`, `scripts/build-previous-binaries`
or `previous-binaries-v1.json` record what was planned or built and then
deleted, not a supported path. This release refuses every earlier store,
backup and archive with `RDB-FORMAT-0101 unsupported_format` and provides no
upgrade; see [Upgrade and Removal](../upgrade-removal.md).

## 1. Probes

All probes ran on a detached copy of `9fe0e0c05` in which
`RedbStore::initialize_database` was switched to the Fresh V3 recipe
(`native_source_fresh::stage_empty_v3`), then deleted.

| Probe | Result |
|---|---|
| `riffdb-storage-redb` library tests on V3-created stores | 1,695 run, 1,563 pass, 132 fail |
| `riffdb-service` library tests | 264 run, 264 pass |
| `riffdb-server` library tests | 769 run, 662 pass, 107 fail |
| `replication_follower` real-daemon target, with the capability-bootstrap premise and the follower configuration digest also switched to V3 | 32 run, 10 pass, 22 fail |
| Existing native source driver, publication-step and step-evidence tests (ADR-0324 machinery) on those stores | all pass |

Failure clusters in `riffdb-storage-redb` (count of failing tests):
restore readiness and native transfer 22 + 9; promotion cutover and
reconciliation 30; primary fence and replication administration 33;
backup publication 10; archive prefix and PITR 7; composite views 5;
tests that assert the V2 predecessor on purpose 6; consumer recovery,
application export, source usage, retention rotation, staged transfer and
others 10.

Failure clusters in `riffdb-server`: bootstrap receiver and follower 34;
archive driver 17; saga worker 14; projection recovery 12; promotion start-up
7 + 5; maintenance driver 6; columnar adapter 3; replication source 3; scrub,
HTTP ingress, follower daemon and transport 6.

Named causes established by the probes:

1. **Capability bootstrap is impossible on a Fresh V3 store.**
   `bootstrap_capability` (`riffdb-storage-redb/src/administration.rs`)
   requires an empty Audit table; a Fresh V3 store holds its catalog-origin
   fact at administration sequence 1, so the first capability returns
   `BootstrapConflict` and every later call is `Unauthenticated`. No search
   for a catalog name finds this site.
2. **Follower registration does not commit** on a V3 source
   (`begin_replication_administration(..).commit` returns
   `InvariantViolation`).
3. **Bootstrap materialization of a V3 source is `CorruptData`**
   (`bootstrap_materialize::install_roots` encodes catalogs V1 and V2 only).
4. **A restore stamp is `CorruptData`**, and a restored or promoted V3 store
   could not reopen anyway: the cold-origin validator accepts only
   incarnation 1, the initial epoch and a `FreshV3` origin.
5. **The primary fence returns `StorageUnavailable`** through the public
   surface; the fence plan, state, proof and transaction all require V2.
6. **A follower daemon refuses to start** against a V3 primary
   (`replication_source`), and the promotion, demotion and columnar follower
   tests fail behind it.
7. **A failed retained-history scrub does not withdraw source authority** on
   V3 (`scrub_worker` keys the withdrawal on the V2 predicate).

## 2. Store creation and changelog activation (`riffdb-storage-redb/src`)

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `store/initialization.rs` `initialize_database` | always `SourceCreation::Current` | change | P |
| `store/initialization.rs` `SourceCreation` | V3 and legacy variants behind `cfg(any(test, feature = "test-fixtures"))` | change | R |
| `store/initialization.rs` `ProvenEmptyInitializationV1` | dead-code allowance outside tests | change | R |
| `store/initialization.rs` `write_initial_metadata` | writes the transient pre-V3 registry of the V2 recipe | change | R |
| `changelog_v3_activation.rs` `stage_new_source` | hard-codes the V2 digest | change | R |
| `changelog_v3_activation.rs` `stage` | encodes V1 and V2 only, requires the pre-V3 registry, writes admission for V2 only | change | R |
| `changelog_v3_activation.rs` `stage_validated`, `stage_validated_completed` | V1 only, legacy activation | pre | R |
| `startup_v3_activation.rs` | legacy activation yields catalog V1 | pre | R |
| `native_source_fresh.rs` `stage_empty_v3` | the only V3 creation recipe; dead-code allowance outside tests | change | P |
| `native_source_fresh/cold.rs`, `cold/materialized.rs` | reopen accepts only incarnation 1, initial epoch, `FreshV3` origin at administration 1 | change | P |
| `native_source_fresh/context.rs` | refuses any `predecessor_cut` | change | R |
| `administration.rs` `bootstrap_capability` | requires an empty Audit table | change | P |

## 3. Open, start-up validation and layout

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `catalog_dispatch.rs` | namespace, admission and table dispatch over V1, V2, V3 | ok | R |
| `primary_admission_roots.rs` | decodes all three; presence policy generic | ok | R |
| `store_v3_layout.rs` | layout by declared catalog | ok | R |
| `changelog_v3_roots.rs` | table cap, attached branch and source allocator cover V3 | ok | R |
| `store_changelog_lifecycle.rs` | bounded clean start for V1 only; V2 and V3 take full validation | ok | R |
| `store.rs` `activate_operational_ports` | checks admission and fence only when the catalog is V2 | change | R |
| `startup.rs` `v2_source`, `source_catalog_v2`, `startup/scan_core.rs` | scrub flag is true for V2 only | change | P |
| `store/configured_source_open.rs` | pre-V3 registry checks only | ok | R |
| `promotion_cutover.rs` `require_reconciled_source_open` | goes through `current_record`, which is `None` on V3 | change | R |

## 4. Changelog write path, frame codec, attribution and counters

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `riffdb-storage-api/src/changelog_v3/frame.rs` | source counts 33, 34, 35 per catalog; namespace and receipt shape per catalog | ok | R |
| `changelog_v3/receipt.rs`, `receipt_codec.rs` | 35 attributions, `new_for_catalog`, superset decode then per-catalog check | ok | R |
| `changelog_v3/history.rs` `ChangelogLineageV3::new` | silently selects catalog V1 | change | R |
| `changelog_v3/history.rs` `new_with_catalog`, `proto_codec/changelog.rs` `decode_lineage` | accept all three | ok | R |
| `changelog_v3/mutation.rs`, `state_cursor.rs`, `command_prefix.rs` | V3 namespace type; command prefixes exclude source namespaces by design | ok | R |
| `riffdb-storage-redb/src/changelog_v3.rs`, `changelog_v3_capture.rs`, `changelog_v3_write.rs`, `changelog_v3_journal.rs` | receipt bound, capture and table inventory dispatch on all three | ok | P |
| `store_journal_checkpoint.rs`, `changelog_v3_cursor.rs`, `journal.rs` | `*_for_catalog(lineage digest)` | ok | P |
| `command_prefix.rs`, `source_continuation.rs` | V1 lookups for the closed journal table set | ok | R |

## 5. Stream handshake and replication

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `changelog_v3/stream.rs` default replication catalog version 2 | a V3 lineage negotiates down to 2 | change | R |
| `changelog_v3/stream.rs` receipt revalidation | a V3 lineage at effective version 2 is checked against catalog V2 and refuses V3 namespaces | change | R |
| `changelog_v3/stream.rs` digest equals lineage | generic | ok | R |
| `riffdb-server/src/replication_source.rs`, `replication_source_bootstrap.rs`, `replication_bootstrap_source.rs`, `archive_worker.rs` | digest and negotiation passed through | ok | R |
| `riffdb-service/src/replication.rs`, `replication_request.rs`, `riffdb-api-grpc/src/replication*.rs` | pass-through and equality | ok | R |
| `riffdb-server/src/config_follower.rs` `FollowerSourceDocument::resolve` | hard-codes the V2 digest; the document has no catalog field | change | P |
| `riffdb-server/src/replication_role_state.rs` `resolve_attached_follower_config` | hard-codes the V2 digest; the persisted role has no catalog field | change | R |
| `riffdb-server/src/replication_peer.rs` | fence request built with the V2 digest; refuses a non-V2 source | change | R |
| `riffdb-server/src/replication_follower_receiver.rs`, `daemon_follower.rs`, `replication_receiver_connection.rs`, `follower_online_migration.rs` | digest from the configured lineage or the frame | ok | P |
| `riffdb-storage-redb/src/store_follower.rs`, `changelog_v3_state.rs`, `changelog_v3_retained_validation.rs` | follower apply and retained validation generic | ok | R |
| replication administration commit on a V3 source | returns `InvariantViolation` | change | P |

## 6. Bootstrap transfer and namespace enumeration

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `riffdb-storage-api/src/changelog_v3/bootstrap.rs`, `bootstrap_codec.rs` | V3 superset filtered by the lineage catalog | ok | R |
| `maintenance/bootstrap_materialize.rs` `install_roots` | encodes V1 and V2 only | change | P |
| bootstrap receiver on a V3 source (`riffdb-server` bootstrap tests) | 34 failing tests | change | P |

## 7. Backup, restore, archive and point-in-time recovery

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `backup_v3.rs` restore anchor lineage | keeps the predecessor catalog | ok | R |
| `backup_v3.rs` `at_frontier` | admission written for V2 only; a V3 anchor is left without its required admission | change | P |
| restore stamp on a V3 store | `CorruptData`; no inheritance fact is written (ADR-0326 decision 14) | change | P |
| `maintenance/archive_receipt_codec.rs` `decode_selection` | accepts V1 and V2 only | change | P |
| `maintenance/archive_restore.rs`, `archive_prefix_validation.rs`, `archive_pitr.rs`, `archive_prefix.rs` | generic in the source; 7 failing tests behind the codec | unknown | P |
| `riffdb-server` archive, restore and hibernation hosts | no catalog reference | ok | R |

## 8. Promotion, fence, demotion and admission records

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `riffdb-storage-api` admission, fence and promotion revision 2 (`new_catalog_bound`, `active_catalog_bound`, `catalog_fencing_v2/*`) | V3 forms exist, registered as families 76, 77, 78 revision 2 | ok | R |
| `catalog_fencing_v2/dispatch.rs` | picks the revision from the digest | ok | R |
| revision 1 constructors and codecs | pinned to V2 by ADR-0325 decision 1 | pre | R |
| `replication_promotion_retirement.rs`, `proto_codec/changelog/promotion_retirement.rs` | the retirement record of ADR-0379 refuses V3 | change | R |
| `primary_fence_write.rs`, `primary_fence_state.rs`, `primary_fence_proof.rs`, `primary_fence_transaction.rs` | plan, read, observe and transaction require V2 and write revision 1 | change | P |
| `promotion_cutover.rs` `current_record` | `None` unless V2 | change | R |
| `maintenance/promotion_cutover_store.rs` `apply_promotion_cutover` | requires V2; writes revision 1 admission; three administration items, no inheritance fact | change | P |
| `maintenance/demotion_cutover_store.rs` (two functions) | require V2 on both lineages | change | R |
| `maintenance/promotion_receipt_codec.rs`, `promotion_restore_reconciliation.rs` | generic | ok | R |
| `riffdb-server/src/daemon_promotion*.rs`, `daemon_demotion.rs` | pass-through, V2 through role state | ok | R |

## 9. Catalog transition and inheritance records

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `native_catalog_transition.rs`, family 85 | `FreshV3` and `V2ToV3` both encode | ok | R |
| `NativeCatalogTransitionOriginV1::V2ToV3` | never constructed outside codec tests | change | R |
| `source_inheritance.rs`, family 86 | codec complete; no writer in restore or promotion | change | R |

## 10. Offline cut as built

Historical: this section describes the removed conversion (ADR-0399); nothing in it is a supported path.

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `startup/offline_predecessor.rs`, `artifacts.rs` | complete predecessor validation, but only for a store whose marker is epoch 1, writer 4, and only against a byte-exact immutable backup; the current marker is epoch 2, writer 2 | change | R |
| `startup/offline_predecessor/legacy_controls.rs` | ADR-0326 decision 7 commitment | pre | R |
| `startup/offline_predecessor/source_policies.rs` | refuses any hold that is not a retired registration | pre | R |
| `cut_predecessor_entry.rs` `CatalogCutPredecessorV1` | test-only re-export; no caller | change | R |
| `format_upgrade.rs` | refuses a writer 4 to 5 edge that no longer exists | change | R |
| cut transaction, cut receipt, reclamation | absent | change | R |

## 11. Retention, scrub, export, online migration, format

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `store/source_original_retention.rs`, `source_logical_read.rs`, `journal/source_reclamation.rs` | dispatch on all three | ok | R |
| `retention.rs` | no catalog reference | ok | R |
| `riffdb-server/src/scrub_worker.rs` | authority withdrawal keyed on the V2 flag | change | P |
| `maintenance/physical_scrub.rs`, `scrub_receipt_codec.rs` | no catalog reference | ok | R |
| `riffdb-server/src/application_export_adapter.rs` | contract lineage only | ok | R |
| `application_export` snapshot test on V3 | one count assertion fails on the origin fact | change | P |
| `online_migration.rs`, `maintenance/online_migration_store.rs`, `migration_stage_history.rs`, `riffdb-server/src/online_migration_driver.rs` | lineage compared, not selected | ok | R |
| online migration stage clone | goes through `backup_v3.rs` `at_frontier` and the cold-origin validator | change | R |
| composite view apply, consumer recovery after restore | `CorruptData` on V3 | change | P |
| attribution construction (`StorageFormatMigration`, `V3Activation`, `RestoreAnchor`, `Promotion`) | `new_for_catalog` | ok | R |
| `durable_format.rs` | writer and reader are a separate axis from the catalog | ok | R |

## 12. Projection source machinery (ADR-0324)

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `source_checkpoint_adapter/*`, `source_usage_census_read.rs` | V3 only, behind the `projection-source-driver` feature that no crate enables | change | R |
| `riffdb-projection/src/source_driver/*`, `riffdb-commit/src/source_checkpoint.rs` | no catalog reference; no caller outside tests | ok | P |
| 13 files with `cfg_attr(not(test), allow(dead_code))`, 2 more with the fixture variant | scaffolding with no production caller | change | R |

## 13. Fixtures, generators, tests, simulator, documents

| Site | What it does | Class | Ev. |
|---|---|---|---|
| `riffdb-proto` registries and generated messages | every V3 record registered and writable; the V3 source count rises to 36 in WP-965 | ok | R |
| `riffdb-storage-api/examples/generate_authoritative_catalog.rs`, `generate_durable_format_manifest.rs` | V1 and V2 only; no V3 catalog vector exists | change | R |
| `generate_replication_bootstrap_fixtures.rs` | V1 vector only | change | R |
| `scripts/generate-proto` catalog fixture list | V1 and V2 only | unknown | R |
| `riffdb-testkit/src/model/namespaces.rs` | oracle inventory from the lineage digest | ok | R |
| `riffdb-sim` recovery oracle and seeded campaign | stores from `initialize_database` | change | R |
| about 15 in-process harnesses, the real-daemon harnesses | stores from `initialize_database` or first daemon start | change | P |
| tests that pin V2 (`startup_v2_primary_tests.rs`, `primary_fence_write_tests.rs`, `promotion_receipt_tests.rs`, `changelog_v3_catalog_binding_tests.rs`, `zero_downtime_evolution`, `promotion_operations_tests.rs`, `config_follower.rs`) | assert the V2 digest | change | P |
| `docs/compatibility.md`, `docs/performance/alpha-endurance.md` | state that fresh sources use catalog V2 | change | R |

## 14. Totals

91 rows: 36 ok, 48 change, 5 predecessor-only, 2 unknown. Of the 48 that
change, 19 were reached by a probe and 29 were read. A row may stand for
several lines in one function; the probes of section 1 show that the rows
found by search are not the whole set, since the capability-bootstrap site
names no catalog at all.

## 15. Upgrade-path findings (review re-read, 2026-11-21)

Historical: this section describes the removed conversion (ADR-0399); nothing in it is a supported path.

Read at the working tree of 2026-11-21, after an adversarial review of the
first ADR-0384 draft. All rows are **R**; the open questions are listed after.

| Site | Finding | Consequence in ADR-0384 |
|---|---|---|
| `release/RELEASE_NOTES.md`, v0.2.5 `durable_format.rs`, `store/initialization.rs` | the released line is epoch 1, writer 5, catalog V2, `.riffdb-format-v1` marker; epoch 2 is unreleased | the conversion accepts epoch-1 and epoch-2 catalog V2 stores |
| `durable_format.rs` at v0.2.5 and now | both use redb layout 1; current readable lists cover every version v0.2.5 writes | in-place conversion of an epoch-1 store is plausible |
| `durable_format.rs` (WP-952 work, since parked) | it planned writer 3, minimum reader 3 for main | main never has writer 3; the converted and fresh V3 identity is writer 4, minimum reader 4 |
| `durable_format.rs` `EPOCH_ONE_ONLINE_UPGRADE_EDGE`, `preflight_marker_for_manifest` | an older epoch is routed to the online loopback upgrade | edge retired; a main binary refuses a minimum reader above its own |
| v0.2.5 `format_preflight.rs` | a database without a v1 marker is treated as a pre-manifest writer-0 store and offered an offline in-place upgrade; a v1 marker naming another epoch is refused | every 0.3.0 store and backup carries a v1 fence marker naming epoch 2, written before the v2 marker |
| `changelog_source_control_retention.rs` `floor_with` | reclamation deletes only from minimum resume upward | a separate below-anchor deletion owner |
| `changelog_v3_journal.rs`, both recovery paths | a recorded frame catalog must equal the lineage's, else `CorruptData` | V2 recovery to a checkpoint at the tail before the cut; marker floor raised before any conversion commit |
| `history_stub.rs` | Standard-profile `COMMITS` and `HISTORY` rows may be stubs into retained extents; segment resolution ignores the frame catalog, receipt resolution uses the recorded one | step (ii) hydrates every stub, verifies none remains, then removes the journal files and locator snapshot; a second review probe showed removal without hydration loses history silently |
| `administration.rs` `published_reactive_module_sequence` | decodes every Audit row as an administration record; anything else is `CorruptData` | generic Audit readers join WP-965 |
| v0.2.5 `cli.rs`, `RetireFollower` | an audited follower retirement already exists | the conversion removes only validated Retired registrations |
| v0.2.5 tree | no online contract migration exists | the migration-in-flight refusal applies to main-built stores |
| `changelog_v3/receipt.rs` | no `PromotionRetirement` attribution yet; `catalog_source_count` maps V3 to 35 | WP-965 raises the V3 count to 36, widening the V3 frame header, and freezes it |
| 75 files call `initialize_database`; 17 targets spawn `riffdbd`; 29 harness sites call `env_clear()` | an environment selector would be lost by spawned daemons | the V3 leg is a build configuration with a version-output witness |
| `format_preflight.rs` | both markers present is `AmbiguousInventory` | the preflight accepts exactly the v1 fence plus current v2 pair |
| `changelog_v3/frame.rs` `validate_receipt_shape` | attribution must not exceed the catalog's source count (V2 34, V3 35) | promotion retirement is V3-only, written after the cut |
| `history_stub.rs` | an unregistered stub read returns `Unavailable` | the dry run registers a read-only resolver |

Open, carried as unverified premises in ADR-0384: that current code reads a
v0.2.5 store's bytes correctly; whether any store reaching v0.2.5 is catalog V1;
where an archive's shipped frontier is read; that a dry run leaves redb files
byte-identical; that no post-cut reader needs a pre-cut history row; whether
v0.2.5's v1 marker decoder accepts an epoch-2 identity before refusing it. The
extent-scanner question is moot: no journal file survives step (ii).

## 16. Conversion-intake premise probes (WP-969, 2026-11-24)

Historical: this section describes the removed conversion (ADR-0399); nothing in it is a supported path.

Run against `riffdbd` built from v0.2.5 (`9aff4ad80`) by
`scripts/build-previous-binaries`, pinned in
`fixtures/compatibility/previous-binaries-v1.json`, by
`tests/storage_recovery/conversion_intake.rs` (first as a probe with the
registry row relabelled on a copy; the probe was then replaced by the host's
own admission and `the_host_prepares_a_v025_store_that_v025_still_serves`).
The pinned daemon bootstraps
a capability through the public API, deploys a partition-streamable contract,
commits 41 commands and stops cleanly. **P** rows ran; **R** rows are read at
tag v0.2.5.

| Premise | Result | Evidence |
|---|---|---|
| current code reads a v0.2.5 store's bytes correctly | holds, behind a registry gate | **P**: the ordinary current open refuses with `IncompatibleFormat` before reading any row, because no admission in `ensure_current_storage_format` or `IdentityRegistryAdmissionV1` names v0.2.5's final record-registry digest (`356e4768…`); stub resolution refuses for the same reason. With that one META row relabelled on a copy, the current library recovers the journal, finds no structural finding, validates catalog history and closes Clean, and the current daemon serves the entity and all 40 replayed events identically to v0.2.5. Envelopes decode because storage format V2 keys them by compact tag and revision, not schema hash. The host therefore needs its own admission of the v0.2.5 digest (the epoch-1 reader of decision 19(b)). |
| v0.2.5 opens a hydrated, journal-free Standard store | holds | **P**: a clean stop leaves 41 `COMMITS` and 53 `HISTORY` stubs; after hydration none remains, the journal files and locator snapshot are removed in the fixed order and the directory synced, and v0.2.5 starts and serves byte-identical entity and replay data. |
| a copy of a stopped store's files behaves as the original | holds | **P**: the original and a file copy (directories with their modes, since `.riffreplication` must stay private), each hydrated and made journal-free, have identical rows in every table and serve identically under v0.2.5. |
| no store reaching v0.2.5 is catalog V1 | **false** | **R**: v0.2.5 activates any store without V3 history on start (`startup.rs` `v3_activation_required` → `PendingV3Activation` → `changelog_v3_activation::stage_validated`, `ChangelogLineageV3::new` = catalog V1). Its `release-pairs-v1.json` upgrades writer 0 (pre-manifest) and writers 1–4 offline. Stores are created active at catalog V2 only since `d5bf8de25` (2026-09-20); every tagged release creates V2, but `poc-v0.1.0` and pre-2026-09-20 builds do not. Whether a released store can reach it was then run (see "Catalog V1 path, run" below): none can, so the host refuses catalog V1 as unknown bytes. |
| where the archive's shipped frontier is read | outside the store | **R**: the configured archive directory's `CURRENT` manifest (`RedbArchiveRepository::position()`: the head manifest's `covered()`, else the base backup's fence), bound to `<backup_root>/<archive.backup()>`. `RedbArchiveRepository::open` locks and recovers, so the host needs a read-only `CURRENT` reader. |
| where projection and derived-provider checkpoints are read | sidecar and store | **R**: projection frontiers in the store's and `<database>.derived`'s `PROJECTION_FRONTIER`, as retention reads them, skipping a projection detached by a `ProjectionDetach` retention hold (`riffdb retention projection-detach`); columnar derived-provider controls in the store's `COLUMNAR_PROJECTION_CONTROLS` (the sidecar also creates an empty table of that name, which the intake does not read); derived source pins are process-local only. |

The host implements these premises as follows (WP-969):

- **v0.2.5 registry admission.** `conversion_admission` admits exactly
  v0.2.5's final record-registry digest through a per-database token. Only
  the conversion intake can mint the token, because its custody proof has a
  private constructor. The intake mints it for the `META` database identity
  of the epoch-1 store it has classified, and the store's conversion handle
  owns it. The journal root check, checkpoint roots, identity read, storage
  format check and startup scan admit the digest only for a transaction
  whose `META` identity has a live token. Dropping the token revokes the
  admission. A second database opened in the same process stays refused
  (`a_second_database_in_the_process_is_refused_while_a_token_lives`). The
  release daemon, which never holds a token, still refuses an unconverted
  v0.2.5 store (`start_refused` in
  `the_host_prepares_a_v025_store_that_v025_still_serves`).
- **Clean-close and validated-prefix gates.** These need no admission. The
  clean-close certificate and the validated-prefix checkpoint are fast
  paths of a `Startup`-purpose open only (`startup.rs`
  `begin_structural_evidence_for_history`). The host's step (iii) validates
  with the `OfflineIntegrityScrub` purpose, which always walks the store
  completely. So the host has no dirty-start fallback to avoid, and
  admitting the digest at those gates would only widen the admission.
- **Archive frontier.** The intake reads the `CURRENT` manifest without a
  lock, recovery or temporary-file cleanup, or else the base backup's tail.
- **Hydration margin (decision 9), measured.** A v0.2.5 store with 31
  commits, killed mid-life, copied 432,607,432 bytes, of which 432,021,504
  are journal files. Almost all of that is the preallocated length of the
  active journal. Recovery, hydration and journal removal left 577,650 bytes,
  less than the copied non-journal files, so hydration added no net bytes
  (`the_dry_run_prepares_a_copy_and_never_changes_the_original`). The dry run
  therefore requires the copied bytes plus 100% of the journal files' lengths
  (`CONVERSION_HYDRATION_MARGIN_PERCENT`). This overstates by about the
  preallocated journal length: a small store asks for roughly twice its
  journal capacity of scratch space.
- **Sub-step (c) removal order.** Under ADR-0384's original order, a cut
  after the first removal left the store without its active journal but with
  `sealed.N` and the locator snapshot. v0.2.5 served that store identically
  but failed its clean stop (`graph_shutdown`). Once it had served the store,
  it had written a fresh active journal beside the old sealed extent, and the
  host's recovery then refused the store as corrupt.

  ADR-0396 (accepted 2026-11-24) reverses the order: sealed extents first,
  then the locator snapshot, then the active and working journal files.
  `step_ii_process_cuts_leave_stores_their_writer_serves` runs over stores
  killed mid-life by v0.2.5 and by the previous main build. At (c) each holds
  exactly three journal files, and the test cuts after the first, second and
  third removal (`journal-file-removed#1` to `#3`), asserting that two, one
  and none remain, as well as after assessment, recovery, hydration, the
  journal-free state and preparation. At each cut the writer starts, serves
  the store identically and stops cleanly, the other pinned binary refuses
  it, and a host rerun completes. Under the original order the test fails at
  the first removal's cut.
- **Catalog V1 path, run.** Every released tag was checked with
  `git show <tag>:path`: `poc-v0.1.0` (`c37919d5f`, 2026-07-28), `v0.1.0`
  (`2ba567d7d`, 2026-11-05), `v0.2.0` (`fc72da6e3`), `v0.2.1` (`b17348347`),
  `v0.2.2` (`641d8b990`), `v0.2.3` (`6463fdba9`), `v0.2.4` (`26eb4ec12`) and
  `v0.2.5` (`9aff4ad80`, 2026-11-14); the `clients/go/runtime` tags name the
  same commits. Every tag from `v0.1.0` creates catalog V2 natively
  (`changelog_v3_activation.rs` `stage_new_source`, lines 61 to 69, stages
  `AuthoritativeStateCatalogV2`). V1 arises only when v0.2.5 activates a
  store without V3 history (`startup_v3_activation.rs:75`
  `install_compatible_history` → `ChangelogLineageV3::new`, which
  `history.rs:25-35` defaults to V1), and `poc-v0.1.0`, which has no
  changelog code, is the only release whose stores lack that history. Its
  own daemon and CLI, given its release demo inputs, bootstrap a capability, deploy `LegalSpend`, commit two commands and
  publish an offline backup that reaches `succeeded`. Two things in the
  released binaries then stop the documented upgrade:
  1. The poc reopens the store after publishing the backup, before it
     returns to readiness, and commits. The stopped store then differs from
     the backup's `database.redb` in about 190 bytes. v0.2.5's `storage
     upgrade` compares whole-file SHA-256 and refuses
     ("does not exactly match the closed predecessor database").
  2. Even on a byte copy of the backup artifact, v0.2.5 writes its Accepted
     receipt and then fails closed. `classify_table_names` rejects the poc
     layout as `CorruptData`. The poc store lacks 22 tables that the oldest
     layout v0.2.5 accepts still has, among them `contract_migrations`,
     `event_consumers`, `query_modules` and `audit_by_request`.
  So no released binary chain produces a catalog V1 store, and the host
  implements decision 7's other branch: the intake decides the catalog
  first and refuses catalog V1, like any digest other than V2 or V3, as
  AFC-012's unknown format (`step=intake reason=foreign_format`), before any
  step and with every byte unchanged
  (`a_catalog_v1_store_is_refused_as_an_unknown_format_with_every_byte_unchanged`,
  on a synthetic V1 store). There is no V1 predecessor validation; the
  legacy-controls commitment accepts catalog V2 only.
- **Promotions on catalog V1.** Absent, so none is accepted. v0.2.5's only
  promotion cutover writer (`promotion_cutover_store.rs:91`) and its fence
  writers refuse a lineage that is not catalog V2, and `poc-v0.1.0` has no
  promotion.
- **Holds written by owners other than followers.** No v0.2.5 or main code
  writes an archive acknowledgement hold. Bootstrap writes a legacy hold only
  during an open bootstrap or attach, which the intake refuses anyway. An
  archive-configured v0.2.5 store is refused only as `archive_behind`, never
  as `legacy_holds`. Under the test harness, v0.2.5's collector shipped no
  frame across eight starts, so the drained archive is proved with stores
  written by the pinned previous main build's archive fixture, not with
  v0.2.5.
- **Promotion attempts left open.** The previous main build never closes an
  interrupted promotion attempt's receipt, even after a retry of the same
  operation succeeds. The intake therefore refuses a non-terminal receipt
  only while no receipt of the same operation succeeded or failed closed
  (`ADR-0384` decision 8).
- **Completed online migrations.** Each operation keeps one sync row, its
  latest event, so a completed migration keeps its `Cutover` row for good.
  The cutover commit writes that row, the active catalog and the
  operation's `Complete` journal row in one transaction, so the store itself
  proves the cutover. The intake treats a `Cutover` row as in flight only when
  the operation's journal row is not `Complete`, whatever the local receipts
  say: a promoted follower holds the replicated row and no receipt. A
  `Prepare` row and a local receipt that is not terminal are always in
  flight; a primary's post-cutover cleanup (its in-memory source hold, its
  stage directory) is left to the old binary by the latter.
- **Archive comparison.** A clean close appends a control transaction after
  the collector stops, and the old binary never ships it. The intake
  therefore compares the archive's dual frontier with the tail's.
  `unshipped` counts application commits plus administration transactions.

## 17. Marker floor, cut and post-cut steps (WP-976, 2026-11-26)

Historical: this section describes the removed conversion (ADR-0399); nothing in it is a supported path.

`ADR-0384` decision 10 (iv) to (vi), decisions 11 to 13, as amended by
`ADR-0396`. Run by `tests/storage_recovery/conversion_cut.rs`,
`conversion_intake.rs`, `storage_conversion_host.rs`,
`online_migration_cutover_matrix.rs` and
`tests/replication_follower/conversion_refusals.rs` against both pinned
binaries. **P** rows ran.

| Premise | Result | Evidence |
|---|---|---|
| attribution 18's closed shape admits the cut's Audit put and the saga-table puts | holds | **P**: the cut commit (Audit fact, administration allocator, registry, source allocator) and every post-cut saga commit (`ApplicationInstallationCampaigns` only, at most 64 rows each, frontier unchanged) pass the V3 receipt validation and the host's step (vi) validation. |
| no post-cut reader needs a pre-cut history row | holds for validation; readers not yet run | **P**: after the cut, the history state's anchor, minimum resume and tail are all the cut point, and the host's V3 validation passes. No release daemon opens a converted store until WP-970. Until then, outcome lookup, export, consumers, projection catch-up and point-in-time recovery cannot be run over one, and WP-977's deletion is the first step that relies on this premise. |
| full V3 validation accepts rows below the anchor | holds only under a scope | **P**: the ordinary retained-history walk starts at the anchor's predecessor chain and refuses predecessor-lineage rows. Inside the conversion, `ConvertedPredecessorRowsScopeV1` starts the walk at minimum resume, and the host separately validates the row at the predecessor's tail as its terminal receipt. The rows below stay until WP-977 deletes them. |
| a fenced V2 store can reach the host | it cannot | `ADR-0384` decision 8 and decision 17: `validate_source_evidence` forces Fenced admission for a current-lineage fence, so the intake refuses `fenced_store` before any marker changes. Proved by `fenced_and_promoted_stores_are_refused_until_their_receipts_resolve` (previous main) and `v025_attached_fenced_and_promoted_stores_meet_the_same_refusals` (v0.2.5). No fence receipt exists below a cut. |

As built:

- **Markers.** The original marker bytes are saved atomically to
  `<db>.riffdb-format-original` (staging file, fsync, rename, directory
  fsync). Then the v1 fence marker (epoch 2, writer 4, zero registry and
  compatibility digests, frozen by
  `fixtures/compatibility/conversion-v1-fence-marker-v1.hex`) is written,
  then the v2 marker (epoch 2, layout 1, minimum reader 4, writer 4). On a
  catalog V2 store, a failure or rerun refusal restores in reverse order and
  then deletes the saved file. After the cut, the host deletes the saved file
  first, on every run.
- **The cut.** One direct Hardened commit under `StorageFormatMigration`
  writes the `V2ToV3` fact (frozen by
  `fixtures/compatibility/catalog-v2-to-v3-cut-v1.hex`), the V3 catalog root
  and admission, and the anchor history state. It also removes every
  validated Retired registration and the two predecessor-only `META` rows.
  The cold owner reconstructs the anchor from the fact alone.
- **Promotion after the cut.** `current_record` finds the catalog V2 control
  row through the cut fact's predecessor anchor. The host reconciles the
  receipt by the sibling rule and retires the promotion at the tail after
  step (vi)'s validation. A refusal after the cut is `cut_committed`, which
  names the old-binary backup. Inside the conversion scope only, the
  reconciled-source open admits that one unretired catalog V2 promotion.
- **Dry run.** The dry run performs every step on the copy. It skips only the
  loss-acknowledgement write to the original's backup root, and reports the
  predicted cut receipt, retirement, saga-row count and final size.
