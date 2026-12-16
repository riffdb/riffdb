//! Standard saga durability and V3 publication evidence.

use super::*;

pub(super) fn saga_instance(
    revision: riffdb_types::SagaRevision,
) -> riffdb_types::StoredSagaInstanceV2 {
    saga_with_state(0x22, "order-1", revision, false)
}

fn replayable_saga_instance(
    revision: riffdb_types::SagaRevision,
) -> riffdb_types::StoredSagaInstanceV2 {
    use riffdb_types::{CanonicalRecord, CanonicalValue, FieldId, encode_canonical_record};

    let mut parts = saga_instance(revision).to_parts();
    let input = CanonicalRecord::new(vec![(
        FieldId::new(1).unwrap(),
        CanonicalValue::Uuid(parts.saga_id.into_bytes()),
    )])
    .unwrap();
    parts.saga_input_bytes = encode_canonical_record(&input).unwrap();
    parts.build().unwrap()
}

fn saga_with_state(
    id_seed: u8,
    idempotency_key: &str,
    revision: riffdb_types::SagaRevision,
    terminal: bool,
) -> riffdb_types::StoredSagaInstanceV2 {
    use riffdb_types::{
        ContractBundleHash, ContractLineage, ContractVersion, IdempotencyKey, PlanHash,
        SagaFencingToken, SagaId, SagaLifecycleStatusV1, SagaRetainedAuthorityV1,
        SagaTerminalOutcomeRecordV1, StoredSagaInstanceV2, format_saga_delegated_actor_id,
    };

    let lineage = ContractLineage::new("OrderDesk").unwrap();
    let now = Timestamp::new(1_700_000_000, 0).unwrap();
    let authority = SagaRetainedAuthorityV1::new(
        CapabilityId::from_bytes(uuid_bytes(0x21)).unwrap(),
        NonZeroU64::MIN,
        ActorId::new("customer").unwrap(),
        ActorKind::Human,
        Audience::new("riffdb:OrderDesk").unwrap(),
        TenantScope::Global,
        now,
    );
    StoredSagaInstanceV2::new(
        SagaId::from_bytes(uuid_bytes(id_seed)).unwrap(),
        database_id(),
        Environment::new("prod").unwrap(),
        TenantScope::Global,
        lineage.clone(),
        ContractVersion::new(1).unwrap(),
        ContractBundleHash::from_bytes([0x11; 32]),
        PlanHash::from_bytes([0x22; 32]),
        "PlaceOrder",
        "CheckoutService",
        format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutService").unwrap(),
        10,
        IdempotencyKey::new(idempotency_key).unwrap(),
        authority,
        revision,
        SagaFencingToken::first(),
        if terminal {
            SagaLifecycleStatusV1::Completed
        } else {
            SagaLifecycleStatusV1::RunningForward
        },
        0,
        revision != riffdb_types::SagaRevision::first() && !terminal,
        0,
        now,
        None,
        vec![1, 2, 3],
        None,
        Vec::new(),
        terminal.then(|| {
            SagaTerminalOutcomeRecordV1::new(OutcomeId::new(1).unwrap(), "Placed", Vec::new())
                .unwrap()
        }),
        None,
        now,
        now,
    )
    .unwrap()
    .with_row_format(store_row_format())
    .unwrap()
}

/// The saga row layout of the store under test: a catalog V3 store holds V2
/// rows (`ADR-0381` decision 1), so the rows it returns carry that layout.
pub(super) fn store_row_format() -> riffdb_types::SagaRowFormatV1 {
    riffdb_types::SagaRowFormatV1::V2
}

fn decompress_lz4_block(input: &[u8], expected_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(expected_len);
    let mut pos = 0_usize;
    loop {
        let token = input[pos];
        pos += 1;
        let mut lit_len = usize::from(token >> 4);
        if lit_len == 15 {
            loop {
                let extra = input[pos];
                pos += 1;
                lit_len += usize::from(extra);
                if extra != 255 {
                    break;
                }
            }
        }
        out.extend_from_slice(&input[pos..pos + lit_len]);
        pos += lit_len;
        if pos == input.len() {
            assert_eq!(token & 0x0f, 0);
            break;
        }
        let offset = usize::from(u16::from_le_bytes([input[pos], input[pos + 1]]));
        pos += 2;
        let mut match_len = usize::from(token & 0x0f) + 4;
        if (token & 0x0f) == 15 {
            loop {
                let extra = input[pos];
                pos += 1;
                match_len += usize::from(extra);
                if extra != 255 {
                    break;
                }
            }
        }
        let start = out.len() - offset;
        for i in 0..match_len {
            let b = out[start + i];
            out.push(b);
        }
    }
    assert_eq!(out.len(), expected_len);
    out
}

fn first_journal_frame(database: &Path) -> Vec<u8> {
    use std::io::{Read, Seek, SeekFrom};

    let path = database.with_extension("redb.riffjournal");
    let mut file = std::fs::File::open(path).unwrap();
    file.seek(SeekFrom::Start(8192)).unwrap();
    let mut header = [0; 128];
    file.read_exact(&mut header).unwrap();
    assert_eq!(&header[..8], b"RDBJPF03");
    let version = u16::from_be_bytes(header[8..10].try_into().unwrap());
    let length = u32::from_be_bytes(header[28..32].try_into().unwrap()) as usize;
    assert!(
        length < 4096,
        "the golden saga admission fits one physical block"
    );
    let mut payload = vec![0; length];
    file.read_exact(&mut payload).unwrap();
    if version == 4 && header[100] == 1 {
        let uncompressed_len = u32::from_be_bytes(header[101..105].try_into().unwrap()) as usize;
        decompress_lz4_block(&payload, uncompressed_len)
    } else {
        payload
    }
}

// req: WF-002, WF-005
#[test]
fn standard_saga_admit_and_cas_publish_through_journal() {
    use riffdb_storage_api::{
        SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1,
        SagaCoordinationRepository,
    };

    let path = TestDatabasePath::new("standard-saga-journal");
    prepare_command_database(&path.0);
    let (ports, receiver) = observed_ports(&path.0, RedbCommitProfile::Standard);
    let anchor = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    let initial = saga_instance(riffdb_types::SagaRevision::first());
    let next = saga_instance(initial.revision().checked_next().unwrap());

    assert_eq!(
        ports
            .admit_or_get_saga(&initial, riffdb_types::FieldId::new(1).unwrap())
            .unwrap(),
        SagaAdmissionStorageOutcomeV1::Admitted(Box::new(initial.clone()))
    );
    let admission = receiver.try_recv().ok();

    let expected = SagaCompareExpectedV1::fenced(initial.revision(), initial.fencing_token());
    assert_eq!(
        ports.compare_and_swap_saga(expected, &next).unwrap(),
        SagaCasOutcomeV1::Applied(Box::new(next.clone()))
    );
    let update = receiver.try_recv().ok();
    assert_eq!(ports.read_saga(initial.saga_id()).unwrap(), Some(next));

    let snapshot = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = snapshot
        .changelog_receipts_v3(anchor.lineage(), anchor.tail())
        .unwrap();
    for _ in 0..2 {
        let receipt = cursor
            .next_receipt()
            .unwrap()
            .expect("durable saga receipt");
        assert_eq!(receipt.attribution(), A::ApplicationInstallationCampaign);
        assert_eq!(receipt.mutations().len(), 1);
        let mutation = &receipt.mutations()[0];
        assert_eq!(
            mutation.namespace().as_v1(),
            Some(N::ApplicationInstallationCampaigns)
        );
        assert_eq!(mutation.key(), initial.saga_id().as_bytes());
        let binding = receipt.binding();
        assert_eq!(binding.predecessor_frontier, binding.covered_frontier);
    }
    assert!(cursor.next_receipt().unwrap().is_none());

    assert_eq!(
        [admission, update].map(|publication| publication.map(|pin| pin.journaled())),
        [Some(true), Some(true)],
        "Standard saga admission and CAS must acknowledge journal-backed publications"
    );
    // The frame's frontier covers the creation facts of a Fresh V3 store
    // (ADR-0384 decision 6).
    let (golden, name) = (
        include_str!("../../fixtures/compatibility/journal-frame-v6-saga-catalog-v3.hex"),
        "journal-frame-v6-saga-catalog-v3.hex",
    );
    let actual = first_journal_frame(&path.0)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    if std::env::var_os("RIFFDB_REGENERATE_SAGA_JOURNAL_GOLDEN").is_some() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/compatibility")
            .join(name);
        std::fs::write(fixture, format!("{actual}\n")).unwrap();
        return;
    }
    assert_eq!(actual, golden.trim());
}

const CRASH_PHASE: &str = "RIFFDB_SAGA_JOURNAL_CRASH_PHASE";
const CRASH_PATH: &str = "RIFFDB_SAGA_JOURNAL_CRASH_PATH";

#[test]
fn saga_journal_crash_child() {
    use riffdb_storage_api::SagaCoordinationRepository;
    use riffdb_storage_redb::RedbCheckpointTestPoint;

    let Ok(phase) = std::env::var(CRASH_PHASE) else {
        return;
    };
    let path = PathBuf::from(std::env::var_os(CRASH_PATH).unwrap());
    let (checkpoint_controller, checkpoint) = RedbTestController::checkpoint_schedule();
    let operation = RedbTestOperation::ApplicationInstallationCampaign;
    let controller = match phase.as_str() {
        "reader-floor" => RedbTestController::abort_before_commit(operation),
        "flushed" => RedbTestController::abort_after_commit(operation),
        _ => checkpoint_controller,
    };
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller(&path, controller).unwrap(),
    );
    let initial = replayable_saga_instance(riffdb_types::SagaRevision::first());
    let next = replayable_saga_instance(initial.revision().checked_next().unwrap());
    assert!(matches!(
        ports
            .admit_or_get_saga(&initial, riffdb_types::FieldId::new(1).unwrap())
            .unwrap(),
        riffdb_storage_api::SagaAdmissionStorageOutcomeV1::Admitted(_)
    ));
    assert!(
        matches!(phase.as_str(), "checkpoint" | "acknowledged"),
        "the armed crash did not run"
    );
    assert!(matches!(
        ports
            .compare_and_swap_saga(
                riffdb_storage_api::SagaCompareExpectedV1::fenced(
                    initial.revision(),
                    initial.fencing_token(),
                ),
                &next,
            )
            .unwrap(),
        riffdb_storage_api::SagaCasOutcomeV1::Applied(_)
    ));
    if phase == "checkpoint" {
        checkpoint.arm(RedbCheckpointTestPoint::BeforeCheckpointCommit);
        checkpoint.request_checkpoint();
        let _epoch = ports.begin_deferred_command_epoch().unwrap();
        checkpoint.wait(RedbCheckpointTestPoint::BeforeCheckpointCommit);
    } else {
        assert_eq!(phase, "acknowledged");
    }
    std::process::exit(93);
}

// req: REC-001, WF-002, WF-005, AFC-002
#[test]
fn saga_journal_crashes_preserve_exact_state_and_v3_receipts() {
    use riffdb_storage_api::{
        SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1,
        SagaCoordinationRepository,
    };

    for (phase, saga_receipt_count) in [
        ("reader-floor", 0),
        ("flushed", 1),
        ("acknowledged", 2),
        ("checkpoint", 2),
    ] {
        let path = TestDatabasePath::new("saga-journal-crash");
        let anchor = install_fixture(&path.0);
        let marker_path = riffdb_storage_redb::durable_format_marker_path(&path.0);
        let reader_floor = || {
            riffdb_storage_redb::decode_durable_format_marker(&std::fs::read(&marker_path).unwrap())
                .unwrap()
                .min_reader_version()
        };
        // ADR-0399: the marker pair is written once at creation and never
        // advanced; this release's reader floor already covers the journal.
        let release_floor =
            riffdb_storage_api::current_durable_format_marker().min_reader_version();
        assert!(release_floor >= riffdb_storage_api::SAGA_JOURNAL_MIN_READER_VERSION);
        assert_eq!(reader_floor(), release_floor);
        let child = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("v3_command_receipts::saga_journal::saga_journal_crash_child")
            .env(CRASH_PHASE, phase)
            .env(CRASH_PATH, &path.0)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        if saga_receipt_count == 2 {
            assert_eq!(child.status.code(), Some(93), "{child:?}");
        } else {
            assert_child_aborted(child.status, phase);
        }
        assert_eq!(reader_floor(), release_floor);
        let initial = replayable_saga_instance(riffdb_types::SagaRevision::first());
        let next = replayable_saga_instance(initial.revision().checked_next().unwrap());
        let id = initial.saga_id();
        let expected_state = match saga_receipt_count {
            0 => None,
            1 => Some(initial.clone()),
            _ => Some(next.clone()),
        };
        {
            let database = Database::open(&path.0).unwrap();
            let read = database.begin_read().unwrap();
            let table = read
                .open_table(TableDefinition::<&[u8], &[u8]>::new(
                    N::ApplicationInstallationCampaigns.table(),
                ))
                .unwrap();
            assert!(
                table.get(id.as_bytes().as_slice()).unwrap().is_none(),
                "{phase}"
            );
        }

        let mut exact = None;
        for _ in 0..2 {
            let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
            assert_eq!(ports.read_saga(id).unwrap(), expected_state);
            if saga_receipt_count == 2 {
                assert_eq!(
                    ports
                        .admit_or_get_saga(&initial, riffdb_types::FieldId::new(1).unwrap())
                        .unwrap(),
                    SagaAdmissionStorageOutcomeV1::Replayed(Box::new(next.clone()))
                );
                let expected =
                    SagaCompareExpectedV1::fenced(initial.revision(), initial.fencing_token());
                assert_eq!(
                    ports.compare_and_swap_saga(expected, &next).unwrap(),
                    SagaCasOutcomeV1::Conflict(Some(Box::new(next.clone())))
                );
            }
            let snapshot = ports.published_changelog_snapshot_v3().unwrap();
            let mut cursor = snapshot
                .changelog_receipts_v3(anchor.lineage(), anchor.tail())
                .unwrap();
            let mut saga_receipts = Vec::new();
            while let Some(receipt) = cursor.next_receipt().unwrap() {
                if receipt.attribution() == A::ApplicationInstallationCampaign {
                    assert!(saga_receipts.len() < 2);
                    saga_receipts.push(receipt.encode().unwrap());
                }
            }
            assert_eq!(saga_receipts.len(), saga_receipt_count);
            if let Some(predecessor) = exact.replace(saga_receipts.clone()) {
                assert_eq!(saga_receipts, predecessor);
            }
        }
    }
}

// req: WF-002, REP-003, REP-007, REC-001
#[test]
fn saga_journal_state_replicates_and_survives_physical_backup_restore() {
    use riffdb_storage_api::{
        ApplicationExportSnapshotPort, ApplicationExportSourcePageV1, AuthoritativeStateCursorV3,
        AuthoritativeStateStepV3, BackupBuildMetadataV1, ChangelogFrameBindingV3, ChangelogFrameV3,
        ChangelogHistoryPointV3, OfflineBackupPersistencePort, OfflineRestoreOverwritePolicyV1,
        OfflineRestorePersistencePort, OfflineRestoreResultV1, SagaCompareExpectedV1,
        SagaCoordinationRepository,
    };
    use riffdb_storage_redb::{
        GracefulCheckpointDispositionV1, RedbOfflineBackup, RedbOfflineRestore,
    };
    use riffdb_types::ApplicationExportClassV1;

    fn saga_rows(mut cursor: Box<dyn AuthoritativeStateCursorV3>) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut rows = Vec::new();
        while let Some(item) = cursor.next_item().unwrap() {
            if let AuthoritativeStateStepV3::Row(row) = item
                && row.namespace().as_v1() == Some(N::ApplicationInstallationCampaigns)
            {
                assert!(rows.len() < 2);
                rows.push((row.key().to_vec(), row.value().to_vec()));
            }
        }
        rows
    }

    fn export_pages(ports: &RedbOperationalPorts) -> [ApplicationExportSourcePageV1; 4] {
        let snapshot = ports
            .capture_application_export_snapshot(validated_contract_bundle().lineage())
            .unwrap();
        let limit = StorageScanLimit::new(16).unwrap();
        [
            ApplicationExportClassV1::Entity,
            ApplicationExportClassV1::Event,
            ApplicationExportClassV1::Provenance,
            ApplicationExportClassV1::PublicAudit,
        ]
        .map(|class| {
            let page = snapshot
                .read_application_export_source_page(class, None, limit)
                .unwrap();
            assert!(page.exact_end());
            page
        })
    }

    let path = TestDatabasePath::new("saga-replication-backup");
    prepare_command_database(&path.0);
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
    commit_command_fixture(&ports, &command_fixture_at(1));
    let follower_path = path.0.with_extension("follower.redb");
    let baseline = super::prefix_predecessors::bootstrap(&ports, &follower_path);
    let mut applier = super::prefix_predecessors::open_follower(&follower_path);
    let original_export = export_pages(&ports);
    assert_eq!(original_export[0].records().len(), 1);

    let revision = riffdb_types::SagaRevision::first();
    let active = saga_instance(revision);
    let admitted = saga_with_state(0x23, "order-2", revision, false);
    let terminal = saga_with_state(0x23, "order-2", revision.checked_next().unwrap(), true);
    ports
        .admit_or_get_saga(&active, riffdb_types::FieldId::new(1).unwrap())
        .unwrap();
    ports
        .admit_or_get_saga(&admitted, riffdb_types::FieldId::new(1).unwrap())
        .unwrap();
    ports
        .compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(admitted.revision(), admitted.fencing_token()),
            &terminal,
        )
        .unwrap();
    assert!(export_pages(&ports) == original_export);

    let snapshot = ports.published_changelog_snapshot_v3().unwrap();
    let rows = saga_rows(snapshot.authoritative_state_v3().unwrap());
    assert_eq!(rows.len(), 2);
    let mut cursor = snapshot
        .changelog_receipts_v3(baseline.lineage(), baseline.tail())
        .unwrap();
    let mut receipts = Vec::new();
    while let Some(receipt) = cursor.next_receipt().unwrap() {
        assert!(receipts.len() < 8);
        receipts.push(receipt);
    }
    assert_eq!(
        receipts
            .iter()
            .filter(|receipt| receipt.attribution() == A::ApplicationInstallationCampaign)
            .count(),
        3,
    );
    let expected = ChangelogHistoryPointV3::from_receipt(receipts.last().unwrap()).unwrap();
    let lineage = baseline.lineage();
    let frame = ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch().get(),
            lineage.catalog_digest(),
            baseline.tail().history_hash(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap();
    assert_eq!(applier.apply_frame(&frame).unwrap(), expected);
    applier.drain_journal().unwrap();
    assert_eq!(saga_rows(applier.authoritative_state_v3().unwrap()), rows);
    drop(cursor);
    drop(snapshot);
    assert!(!matches!(
        ports.complete_graceful_close().disposition(),
        GracefulCheckpointDispositionV1::BarrierFailed
            | GracefulCheckpointDispositionV1::ClassificationFailed
    ));
    drop(ports);

    let backup_dir = path.0.with_extension("backup");
    let build = BackupBuildMetadataV1::new(
        env!("CARGO_PKG_VERSION"),
        "0123456789abcdef",
        "rustc",
        1,
        vec!["saga".to_owned()],
    )
    .unwrap();
    RedbOfflineBackup::bind(&path.0, &backup_dir)
        .create_offline_backup(&build)
        .unwrap();
    let restore_dir = path.0.with_extension("restored");
    std::fs::create_dir(&restore_dir).unwrap();
    let restored = RedbOfflineRestore::bind(&backup_dir, &restore_dir)
        .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
        .unwrap();
    assert!(matches!(restored, OfflineRestoreResultV1::Restored { .. }));
    let restored_path = restore_dir.join("database.redb");
    let marker = riffdb_storage_redb::durable_format_marker_path(&restored_path);
    assert_eq!(
        riffdb_storage_redb::decode_durable_format_marker(&std::fs::read(marker).unwrap())
            .unwrap()
            .min_reader_version(),
        riffdb_storage_api::current_durable_format_marker().min_reader_version(),
    );
    let ports = open_operational_completed_fixture(RedbStore::open(restored_path).unwrap());
    assert!(export_pages(&ports) == original_export);
    for saga in [active, terminal] {
        assert_eq!(ports.read_saga(saga.saga_id()).unwrap(), Some(saga));
    }
}
