//! Actual native publication qualification and independent pinned-state oracles.
use super::*;
use crate::changelog_v3_retained_validation::RetainedHistoryValidation;
use riffdb_storage_api::{ChangelogAttributionV3, EvidencePageLimit};

/// The audit row of a Fresh V3 store's catalog origin.
const ORIGIN_AUDIT_ROWS: u64 = 1;

fn append_native(ports: &crate::RedbOperationalPorts, ordinal: u64) {
    let _lease = ports.shared.mutation_gate.acquire().unwrap();
    let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
        &ports.shared.database,
        crate::RedbCommitProfile::Hardened,
        ChangelogAttributionV3::OutboxTransition,
    )
    .unwrap();
    write
        .open_table(crate::layout::OUTBOX_STATUS)
        .unwrap()
        .insert(
            b"continuation-fixture".as_slice(),
            ordinal.to_be_bytes().as_slice(),
        )
        .unwrap();
    write.finish().unwrap().commit(&ports.shared).unwrap();
}

fn qualified_walk(ports: &crate::RedbOperationalPorts) -> RetainedHistoryValidation {
    let _lease = ports.shared.mutation_gate.acquire().unwrap();
    let epoch = ports
        .shared
        .source_continuation_epoch
        .load(std::sync::atomic::Ordering::Acquire);
    let mut walk = RetainedHistoryValidation::new(ports.shared.capture_checkpoint_root().unwrap())
        .unwrap()
        .unwrap();
    walk.bind_qualification(epoch);
    walk
}

// req: STO-030, STO-031, STO-032, END-008
#[test]
fn canonical_service_audit_appends_continue_against_the_complete_native_source_oracle() {
    let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
    let mut walk = qualified_walk(&ports);
    while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
    let epoch = ports
        .shared
        .source_continuation_epoch
        .load(Ordering::Acquire);
    {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &ports.shared.database,
            crate::RedbCommitProfile::Hardened,
            ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )
        .unwrap();
        // The catalog origin holds administration sequence 1.
        let sequence = riffdb_types::AdministrationSequence::new(2).unwrap();
        write
            .open_table(crate::layout::AUDIT)
            .unwrap()
            .insert(
                crate::keys::encode_audit_key(sequence).as_slice(),
                crate::test_audit::canonical_denied_service_audit(sequence).as_slice(),
            )
            .unwrap();
        let allocator =
            riffdb_storage_api::proto_codec::encode_administration_sequence_allocator_v1(
                riffdb_storage_api::AdministrationSequenceAllocator::next(
                    sequence.checked_next().unwrap(),
                ),
            )
            .unwrap();
        write
            .open_table(crate::layout::META)
            .unwrap()
            .insert(
                crate::layout::META_ADMINISTRATION_SEQUENCE,
                allocator.as_bytes(),
            )
            .unwrap();
        write.finish().unwrap().commit(&ports.shared).unwrap();
    }
    assert_eq!(
        ports
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire),
        epoch
    );
    let root = ports.shared.capture_checkpoint_root().unwrap();
    let oracle = crate::changelog_v3_roots::validate_retained_history(&root)
        .unwrap()
        .unwrap();
    assert!(walk.continue_on(root, epoch).unwrap());
    assert!(walk.close_suffix_page().unwrap());
    assert_eq!(walk.proof().unwrap().history(), oracle);
    assert_eq!(walk.rows_read(), [8, ORIGIN_AUDIT_ROWS + 1]);
}

// req: STO-030, STO-031, STO-032, END-008
#[test]
fn native_continuation_reads_one_initial_population_then_only_added_receipts() {
    for population in [7_u64, 300, 600] {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        for ordinal in 8..=population {
            append_native(&ports, ordinal);
        }
        let mut walk = qualified_walk(&ports);
        while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
        assert_eq!(walk.rows_read(), [population, ORIGIN_AUDIT_ROWS]);
        let old_pin = crate::checkpoint_root::CheckpointRoot::downgrade_for_tracking(
            walk.proof().unwrap().root(),
        );
        for ordinal in population + 1..=population + 5 {
            append_native(&ports, ordinal);
        }
        let epoch = ports
            .shared
            .source_continuation_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        let current = ports.shared.capture_checkpoint_root().unwrap();
        let expected = crate::changelog_v3_roots::validate_retained_history(&current)
            .unwrap()
            .unwrap();
        assert!(walk.continue_on(current.clone(), epoch).unwrap());
        assert!(
            old_pin.upgrade().is_none(),
            "replaced validation pin must retire"
        );
        assert!(walk.close_suffix_page().unwrap());
        assert_eq!(walk.proof().unwrap().history(), expected);
        assert_eq!(walk.rows_read(), [population + 5, ORIGIN_AUDIT_ROWS]);
        assert!(walk.continue_on(current, epoch).unwrap());
        assert!(walk.close_suffix_page().unwrap());
        assert_eq!(
            walk.rows_read(),
            [population + 5, ORIGIN_AUDIT_ROWS],
            "an idle certificate never walks again"
        );
        let final_pin = crate::checkpoint_root::CheckpointRoot::downgrade_for_tracking(
            walk.proof().unwrap().root(),
        );
        drop(walk);
        assert!(
            final_pin.upgrade().is_none(),
            "owner retirement releases the final pin"
        );
    }
}

// req: STO-030, STO-032, REC-001
#[test]
fn unclassified_publication_invalidates_a_proof_even_when_source_roots_are_equal() {
    let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
    let mut walk = qualified_walk(&ports);
    while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
    let before = walk.proof().unwrap().history();
    let old_epoch = ports
        .shared
        .source_continuation_epoch
        .load(std::sync::atomic::Ordering::Acquire);
    let lease = ports.shared.mutation_gate.acquire().unwrap();
    let write = ports.shared.database.begin_write().unwrap();
    write
        .open_table(crate::layout::OUTBOX_STATUS)
        .unwrap()
        .insert(
            b"uncovered-native-owner".as_slice(),
            b"actual-change".as_slice(),
        )
        .unwrap();
    ports.shared.commit_durable(write).unwrap();
    drop(lease);
    let epoch = ports
        .shared
        .source_continuation_epoch
        .load(std::sync::atomic::Ordering::Acquire);
    let current = ports.shared.capture_checkpoint_root().unwrap();
    assert_ne!(old_epoch, epoch);
    assert_eq!(
        crate::changelog_v3_roots::validate_retained_history(&current).unwrap(),
        Some(before)
    );
    assert!(!walk.continue_on(current, epoch).unwrap());
}

// req: STO-030, STO-032, REC-001
#[test]
fn qualification_overflow_cannot_revalidate_an_old_epoch() {
    let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
    let mut walk = qualified_walk(&ports);
    while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
    ports
        .shared
        .source_continuation_epoch
        .store(u64::MAX - 1, std::sync::atomic::Ordering::Release);
    ports.shared.invalidate_source_continuation();
    ports.shared.invalidate_source_continuation();
    assert_eq!(
        ports
            .shared
            .source_continuation_epoch
            .load(std::sync::atomic::Ordering::Acquire),
        u64::MAX
    );
    assert!(!walk.qualifies(u64::MAX));
    walk.bind_qualification(u64::MAX);
    assert!(!walk.qualifies(u64::MAX));
}

// req: STO-030, STO-031, STO-032, END-008
#[test]
fn a_completed_native_certificate_drops_its_reader_pin_between_turns() {
    let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
    let mut walk = qualified_walk(&ports);
    while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
    let old_pin = crate::checkpoint_root::CheckpointRoot::downgrade_for_tracking(
        walk.proof().unwrap().root(),
    );
    let old_rows = walk.rows_read();
    walk.release_completed_pin();
    assert!(old_pin.upgrade().is_none());
    assert_eq!(
        walk.proof().err().unwrap().kind(),
        StorageErrorKind::Unavailable
    );
    append_native(&ports, 8);
    let epoch = ports
        .shared
        .source_continuation_epoch
        .load(Ordering::Acquire);
    let current = ports.shared.capture_checkpoint_root().unwrap();
    let expected = crate::changelog_v3_roots::validate_retained_history(&current)
        .unwrap()
        .unwrap();
    assert!(walk.continue_on(current, epoch).unwrap());
    assert!(walk.close_suffix_page().unwrap());
    assert_eq!(walk.proof().unwrap().history(), expected);
    assert_eq!(walk.rows_read(), [old_rows[0] + 1, old_rows[1]]);
}

// req: STO-030, STO-032, REC-001
#[test]
fn changed_receipt_preimages_and_gaps_refuse_continuation_and_release_failed_pins() {
    use crate::changelog_v3_activation::HISTORY;
    for substitute in [false, true] {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        let mut walk = qualified_walk(&ports);
        while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
        walk.release_completed_pin();
        let write = ports.shared.database.begin_write().unwrap();
        {
            let mut table = write.open_table(HISTORY).unwrap();
            if substitute {
                let replacement = table
                    .get(3_u64.to_be_bytes().as_slice())
                    .unwrap()
                    .unwrap()
                    .value()
                    .to_vec();
                table
                    .insert(2_u64.to_be_bytes().as_slice(), replacement.as_slice())
                    .unwrap();
            } else {
                table.remove(2_u64.to_be_bytes().as_slice()).unwrap();
            }
        }
        ports.shared.commit_durable(write).unwrap();
        let epoch = ports
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire);
        let current = ports.shared.capture_checkpoint_root().unwrap();
        assert!(!walk.continue_on(current.clone(), epoch).unwrap());
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(&current)
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData
        );
        drop(current);
        drop(walk);
        let mut control = ports.replication_source_control();
        // Initial admission captures a pin only. Complete row validation is
        // the next bounded off-gate page, after the owner rests for capture.
        assert_eq!(control.reclaim_history_online().unwrap().0, 0);
        assert!(control.receipt_validation_pending());
        assert_eq!(
            control.reclaim_history_online().unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
        assert!(!control.receipt_validation_pending());
        assert!(
            ports
                .shared
                .extent_roots
                .lock()
                .unwrap()
                .iter()
                .all(|pin| pin.strong_count() == 0),
            "failed validation releases every nondurable candidate pin"
        );
    }
}

/// `ADR-0416` Amendment 1 on the captured Immediate path, the one a saga
/// transition commits through: a write to an `Independent` namespace keeps
/// the qualification epoch, so a completed validation survives it; a
/// replaced `RetainedHistory` row and an `unknown()` footprint still move it.
mod an_independent_write_keeps_the_qualification_epoch {
    use super::*;

    fn epoch(ports: &crate::RedbOperationalPorts) -> u64 {
        ports
            .shared
            .source_continuation_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn captured(
        ports: &crate::RedbOperationalPorts,
        table: redb::TableDefinition<&'static [u8], &'static [u8]>,
        key: &[u8],
        value: &[u8],
    ) {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &ports.shared.database,
            crate::RedbCommitProfile::Hardened,
            ChangelogAttributionV3::ApplicationInstallationCampaign,
        )
        .unwrap();
        write.open_table(table).unwrap().insert(key, value).unwrap();
        write.finish().unwrap().commit(&ports.shared).unwrap();
    }

    // req: REP-006, STO-030
    #[test]
    fn on_the_captured_immediate_path() {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        let walk = qualified_walk(&ports);
        let before = epoch(&ports);
        // A saga instance row, written and then transitioned in place.
        captured(
            &ports,
            crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS,
            b"saga-instance",
            b"started",
        );
        captured(
            &ports,
            crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS,
            b"saga-instance",
            b"transitioned",
        );
        assert_eq!(epoch(&ports), before, "saga row writes keep the epoch");
        assert!(
            walk.qualifies(epoch(&ports)),
            "the validation stays qualified"
        );
        // A new audit-by-request row is the append continuation validates;
        // replacing it is a write to retained history.
        captured(
            &ports,
            crate::layout::AUDIT_BY_REQUEST,
            b"request",
            b"first",
        );
        assert_eq!(
            epoch(&ports),
            before,
            "a new retained-history append keeps it"
        );
        captured(
            &ports,
            crate::layout::AUDIT_BY_REQUEST,
            b"request",
            b"second",
        );
        let moved = epoch(&ports);
        assert!(
            moved > before,
            "a replaced retained-history row moves the epoch"
        );
        assert!(!walk.qualifies(moved));
        // A commit with no mutation inventory moves it too.
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let raw = ports.shared.database.begin_write().unwrap();
        raw.open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
            .unwrap()
            .insert(b"saga-instance".as_slice(), b"raw".as_slice())
            .unwrap();
        ports.shared.commit_durable(raw).unwrap();
        assert!(
            epoch(&ports) > moved,
            "an unknown() footprint moves the epoch"
        );
    }

    /// Applies and commits one direct receipt of `mutations` at the tail.
    fn prepared(
        ports: &crate::RedbOperationalPorts,
        attribution: ChangelogAttributionV3,
        mutations: Vec<riffdb_storage_api::AuthoritativeMutationV3>,
    ) {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let history = crate::changelog_v3_roots::read_checkpoint_roots(
            &ports.shared.database.begin_read().unwrap(),
        )
        .unwrap()
        .unwrap();
        let receipt = riffdb_storage_api::AuthoritativeTransactionV3::new(
            riffdb_storage_api::AuthoritativeTransactionBindingV3 {
                database_id: history.lineage().database_id(),
                history_incarnation: history.lineage().history_incarnation(),
                predecessor: Some(history.tail().sequence()),
                sequence: history.expected_allocator().allocate_one().unwrap().0,
                predecessor_frontier: history.tail().frontier(),
                covered_frontier: history.tail().frontier(),
                prior_history_hash: history.tail().history_hash(),
            },
            attribution,
            mutations,
        )
        .unwrap();
        crate::changelog_v3_write::PreparedImmediateReceipt::apply(
            &ports.shared.database,
            crate::RedbCommitProfile::Hardened,
            &receipt,
        )
        .unwrap()
        .commit(&ports.shared)
        .unwrap();
    }

    // req: REP-006, STO-030
    #[test]
    fn on_the_prepared_immediate_receipt() {
        use riffdb_storage_api::{AuthoritativeMutationV3 as M, AuthoritativeNamespaceV1 as N};
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        let walk = qualified_walk(&ports);
        let before = epoch(&ports);
        let saga = ChangelogAttributionV3::ApplicationInstallationCampaign;
        prepared(
            &ports,
            saga,
            vec![
                M::put(
                    N::ApplicationInstallationCampaigns,
                    b"saga",
                    None,
                    b"started",
                )
                .unwrap(),
            ],
        );
        prepared(
            &ports,
            saga,
            vec![
                M::replace(
                    N::ApplicationInstallationCampaigns,
                    b"saga",
                    b"started",
                    b"transitioned",
                )
                .unwrap(),
            ],
        );
        assert_eq!(epoch(&ports), before, "saga row writes keep the epoch");
        assert!(walk.qualifies(epoch(&ports)));
        prepared(
            &ports,
            saga,
            vec![M::put(N::AuditByRequest, b"request", None, b"first").unwrap()],
        );
        assert_eq!(epoch(&ports), before, "a new audit-by-request row keeps it");
        let mut moved = before;
        // Every RetainedHistory namespace of the catalog is either carried
        // here or shown unable to ride a receipt. A carried one has its
        // first existing row rewritten in place, byte for byte; a
        // replacement is never one of continuation's appends, so each moves
        // the epoch. None is skipped for want of a row.
        let mut carried = Vec::new();
        let mut uncarriable = Vec::new();
        for namespace in riffdb_storage_api::AuthoritativeStateCatalogV3.namespaces() {
            if crate::source_continuation::source_dependence(namespace)
                != crate::source_continuation::SourceDependence::RetainedHistory
            {
                continue;
            }
            let key = namespace.metadata_key().unwrap_or("probe");
            // A receipt carries only replicated authoritative rows: the
            // receipt's own mutation constructor refuses a replication
            // control namespace (source-only, lineage-shared or
            // follower-local), whatever its key.
            if namespace.class()
                != riffdb_storage_api::ReplicationAuthorityClassV1::ReplicatedAuthoritative
            {
                assert_eq!(
                    M::put(namespace, key.as_bytes(), None, b"row").unwrap_err(),
                    riffdb_storage_api::ChangelogV3Error::InvalidNamespace,
                    "{namespace:?} cannot ride a receipt"
                );
                uncarriable.push(namespace);
                continue;
            }
            let read = ports.shared.database.begin_read().unwrap();
            let (key, value) = match namespace.metadata_key() {
                Some(key) => {
                    let meta = read.open_table(crate::layout::META).unwrap();
                    let value = meta
                        .get(key)
                        .unwrap()
                        .unwrap_or_else(|| panic!("{namespace:?} has its metadata row"));
                    (key.as_bytes().to_vec(), value.value().to_vec())
                }
                None => {
                    let table = redb::TableDefinition::<&[u8], &[u8]>::new(namespace.table());
                    let table = read.open_table(table).unwrap();
                    let row = redb::ReadableTable::first(&table)
                        .unwrap()
                        .unwrap_or_else(|| panic!("{namespace:?} has a row"));
                    (row.0.value().to_vec(), row.1.value().to_vec())
                }
            };
            drop(read);
            prepared(
                &ports,
                saga,
                vec![M::replace(namespace, &key, &value, &value).unwrap()],
            );
            let now = epoch(&ports);
            assert!(now > moved, "a {namespace:?} write moves the epoch");
            moved = now;
            carried.push(namespace);
        }
        // Hand-reviewed against the catalog declarations: the seven
        // replicated authoritative RetainedHistory namespaces ride a receipt;
        // the replication control ones never do, and move the epoch only
        // through the closed owners' `unknown()` footprints.
        use riffdb_storage_api::{AuthoritativeNamespaceV2 as N2, AuthoritativeNamespaceV3 as N3};
        assert_eq!(
            carried,
            [
                N::Audit,
                N::AuditByRequest,
                N::FormatVersion,
                N::DatabaseIdentity,
                N::RecordRegistry,
                N::HistoryIncarnation,
                N::ChangelogV2RotationReceipt,
            ]
            .map(N3::from)
        );
        let mut expected_uncarriable = [
            N::CleanCloseLifecycle,
            N::AuthoritativeStateCatalog,
            N::LeadershipEpoch,
            N::ChangelogHistoryState,
            N::NextChangelogTransaction,
            N::ReplicationFollowerState,
            N::ReplicationSourceHolds,
            N::ChangelogHistory,
        ]
        .map(N3::from)
        .to_vec();
        expected_uncarriable.push(N3::Existing(N2::ReplicationPrimaryAdmission));
        uncarriable.sort();
        expected_uncarriable.sort();
        assert_eq!(uncarriable, expected_uncarriable);
        assert!(!walk.qualifies(moved));
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let raw = ports.shared.database.begin_write().unwrap();
        raw.open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
            .unwrap()
            .insert(b"saga".as_slice(), b"raw".as_slice())
            .unwrap();
        ports.shared.commit_durable(raw).unwrap();
        assert!(epoch(&ports) > moved, "an unknown() footprint moves it");
    }

    /// The database the saga store's fixture is initialized as.
    fn saga_database() -> riffdb_types::DatabaseId {
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x5a; 10])
            .unwrap()
    }

    /// One saga instance of [`saga_database`], in the store's row layout
    /// (`ADR-0381` decision 1).
    fn saga_instance(seed: u8) -> riffdb_types::StoredSagaInstanceV2 {
        use riffdb_types::*;
        let mut id = [seed; 16];
        id[6] = 0x70 | (seed & 0x0f);
        id[8] = 0x80 | (seed & 0x3f);
        let lineage = ContractLineage::new("OrderDesk").unwrap();
        let delegated =
            format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutService").unwrap();
        let now = Timestamp::new(1_700_000_000, 0).unwrap();
        let authority = SagaRetainedAuthorityV1::new(
            CapabilityId::from_bytes(id).unwrap(),
            std::num::NonZeroU64::MIN,
            ActorId::new("user:alice").unwrap(),
            ActorKind::Human,
            Audience::new("riffdb:OrderDesk").unwrap(),
            TenantScope::Global,
            now,
        );
        let row = StoredSagaInstanceV2::new(
            SagaId::from_bytes(id).unwrap(),
            saga_database(),
            Environment::new("prod").unwrap(),
            TenantScope::Global,
            lineage,
            ContractVersion::new(1).unwrap(),
            ContractBundleHash::from_bytes([0x11; 32]),
            PlanHash::from_bytes([0x22; 32]),
            "PlaceOrder",
            "CheckoutService",
            delegated,
            u64::from(seed),
            IdempotencyKey::new(format!("order-{seed}")).unwrap(),
            authority,
            SagaRevision::first(),
            SagaFencingToken::first(),
            SagaLifecycleStatusV1::RunningForward,
            0,
            false,
            0,
            now,
            None,
            vec![seed],
            None,
            Vec::new(),
            None,
            None,
            now,
            now,
        )
        .unwrap();
        let mut parts = row.to_parts();
        parts.row_format = SagaRowFormatV1::V2;
        parts.build().unwrap()
    }

    /// Admits a saga and claims it, a transition, through the saga store.
    fn admit_and_claim(ports: &crate::RedbOperationalPorts, seed: u8) {
        use riffdb_storage_api::{SagaAdmissionStorageOutcomeV1, SagaCoordinationRepository};
        let saga = saga_instance(seed);
        assert!(matches!(
            ports
                .admit_or_get_saga(&saga, riffdb_types::FieldId::new(1).unwrap())
                .unwrap(),
            SagaAdmissionStorageOutcomeV1::Admitted(_)
        ));
        let now = riffdb_types::Timestamp::new(1_700_000_005, 0).unwrap();
        let expires = riffdb_types::Timestamp::new(1_700_000_035, 0).unwrap();
        let claimed = ports
            .claim_due_sagas([0xaa; 16], now, expires, 1, u64::from(seed))
            .unwrap();
        assert_eq!(claimed.len(), 1);
    }

    /// The saga store on a production-durability (Standard) store journals
    /// its rows through the maintenance writer, and the journal checkpoint
    /// later materializes them: neither moves the epoch for a saga row. The
    /// writer refuses a replaced audit row before durability, and an
    /// `unknown()` footprint still moves the epoch.
    // req: REP-006, STO-030
    #[test]
    fn on_the_journaled_maintenance_writer_and_its_checkpoint_materialization() {
        // The store a daemon's first start creates, as the saga store's own
        // tests open it.
        let scope = crate::test_path::ScopedDirectory::new("independent-saga-journal");
        let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
        store.initialize_database(saga_database()).unwrap();
        let ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        assert!(ports.standard_writer_journal_enabled());
        let walk = qualified_walk(&ports);
        let before = epoch(&ports);
        let materialized = ports.shared.capture_checkpoint_root().unwrap().identity();
        admit_and_claim(&ports, 2);
        admit_and_claim(&ports, 3);
        assert!(
            ports.shared.journal_suffix_activity().unwrap().1 > 0,
            "the saga rows ride the journal"
        );
        assert_eq!(
            epoch(&ports),
            before,
            "journaled saga row writes keep the epoch"
        );
        {
            let _lease = ports.shared.mutation_gate.acquire().unwrap();
            ports
                .shared
                .checkpoint_published_journal_suffix_for_barrier()
                .unwrap();
        }
        assert_ne!(
            ports.shared.capture_checkpoint_root().unwrap().identity(),
            materialized,
            "the checkpoint materialized the journaled saga rows"
        );
        assert_eq!(
            epoch(&ports),
            before,
            "materializing saga rows keeps the epoch"
        );
        assert!(walk.qualifies(epoch(&ports)));

        // Retained history through the same journaled writer: the store's
        // first audit row replaced by another canonical audit of its
        // sequence, below the administration frontier, is never
        // continuation's append. This closed writer refuses it before it is
        // durable, so it can neither keep nor move the epoch.
        let (key, _) = ports
            .begin_composite_read()
            .unwrap()
            .read_range_to(crate::journal::JournalTable::Audit, &[], None, 1)
            .unwrap()
            .pop()
            .expect("the catalog origin's audit row");
        let sequence = crate::keys::decode_audit_key(&key).unwrap();
        let access = ports.begin_deferred_service_audit_write().unwrap();
        access
            .put_command_value(
                crate::journal::JournalTable::Audit,
                key.to_vec(),
                crate::test_audit::canonical_denied_service_audit(sequence),
            )
            .unwrap();
        assert!(
            access.commit().is_err(),
            "the journaled writer refuses a retained-history replacement"
        );
        let moved = epoch(&ports);
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let raw = ports.shared.database.begin_write().unwrap();
        raw.open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
            .unwrap()
            .insert(b"saga".as_slice(), b"raw".as_slice())
            .unwrap();
        ports.shared.commit_durable(raw).unwrap();
        assert!(epoch(&ports) > moved, "an unknown() footprint moves it");
    }
}

/// `ADR-0416` Amendment 2: `ProjectionSourceAllocator` is read by source
/// validation yet `Independent`, because every continuation re-reads and
/// re-validates it from the successor root (`continue_source` ->
/// `root.history()` -> `read_checkpoint_roots` -> `validate_roots` ->
/// `validate_source_allocator`). A canonical change keeps the epoch and is
/// accepted on continuation; a foreign, undecodable or missing allocator
/// fails that continuation closed, so a stale value is never trusted.
// req: REP-006, STO-030
#[test]
fn a_changed_source_allocator_is_revalidated_by_every_continuation() {
    use riffdb_storage_api::{
        AuthoritativeNamespaceV3 as N3, ProjectionCheckpointOrdinalAllocatorV1 as Allocator,
        ProjectionCheckpointOrdinalPositionV1 as Position,
    };
    let key = N3::ProjectionSourceAllocator.metadata_key().unwrap();
    let (_scope, ports, states) = crate::changelog_v3_control_tests::fixture();
    let incarnation = states[0].lineage().history_incarnation();
    let epoch = || {
        ports
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire)
    };
    let encoded = |incarnation| {
        riffdb_storage_api::proto_codec::encode_projection_checkpoint_ordinal_allocator_v1(
            &Allocator::new(incarnation, Position::Exhausted).unwrap(),
        )
        .unwrap()
        .as_bytes()
        .to_vec()
    };
    let original = ports
        .shared
        .database
        .begin_read()
        .unwrap()
        .open_table(crate::layout::META)
        .unwrap()
        .get(key)
        .unwrap()
        .expect("a catalog V3 store holds the source allocator")
        .value()
        .to_vec();

    // A canonical allocator change after a completed walk, through the
    // captured Immediate path: an Independent write that keeps the epoch.
    let mut walk = qualified_walk(&ports);
    while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
    let bound = epoch();
    {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &ports.shared.database,
            crate::RedbCommitProfile::Hardened,
            ChangelogAttributionV3::OutboxTransition,
        )
        .unwrap();
        write
            .open_table(crate::layout::META)
            .unwrap()
            .insert(key, encoded(incarnation).as_slice())
            .unwrap();
        write.finish().unwrap().commit(&ports.shared).unwrap();
    }
    assert_eq!(epoch(), bound, "an allocator write keeps the epoch");
    let root = ports.shared.capture_checkpoint_root().unwrap();
    assert!(
        walk.continue_on(root, bound).unwrap(),
        "the continuation re-validates the changed allocator and reuses the walk"
    );

    // A forged, corrupt or missing allocator, stored below every writer as
    // corruption would be, with the walk bound to the epoch that store left,
    // as an Independent write would keep it: the continuation re-reads the
    // allocator and fails closed.
    for (case, forged) in [
        (
            "a foreign history incarnation",
            Some(encoded(incarnation + 1)),
        ),
        ("an undecodable value", Some(b"not-an-allocator".to_vec())),
        ("a missing value", None),
    ] {
        let mut walk = qualified_walk(&ports);
        while !walk.advance(EvidencePageLimit::new(64).unwrap()).unwrap() {}
        {
            let _lease = ports.shared.mutation_gate.acquire().unwrap();
            let write = ports.shared.database.begin_write().unwrap();
            {
                let mut meta = write.open_table(crate::layout::META).unwrap();
                match &forged {
                    Some(value) => drop(meta.insert(key, value.as_slice()).unwrap()),
                    None => drop(meta.remove(key).unwrap()),
                }
            }
            ports.shared.commit_durable(write).unwrap();
        }
        let current = epoch();
        walk.bind_qualification(current);
        let root = ports.shared.capture_checkpoint_root().unwrap();
        assert_eq!(
            walk.continue_on(root, current).unwrap_err().kind(),
            StorageErrorKind::CorruptData,
            "{case} fails the continuation closed"
        );
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let write = ports.shared.database.begin_write().unwrap();
        write
            .open_table(crate::layout::META)
            .unwrap()
            .insert(key, original.as_slice())
            .unwrap();
        ports.shared.commit_durable(write).unwrap();
    }
}
