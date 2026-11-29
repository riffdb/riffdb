#![cfg(feature = "test-fixtures")]
#![forbid(unsafe_code)]
//! ADR-0388 decision 5: an aborted online receipt stored before
//! `OperatorAborted` existed holds phase `Aborted` and no failure. It is never
//! rewritten, and it reads as `OPERATOR_ABORTED` with its retained backup.

use std::num::NonZeroU64;
use std::path::PathBuf;

use riffdb_api_grpc::get_contract_migration_operation_result_to_proto;
use riffdb_proto::v1;
use riffdb_server::test_fixtures::report_online_contract_migration_receipt;
use riffdb_service::GetContractMigrationOperationResult;
use riffdb_storage_api::{
    AuditPrincipalV1, AuthoritativeStateCatalogV3, BackupIntegrityChecksumV1,
    ChangelogHistoryPointV3, ChangelogLineageV3, ChangelogTransactionSequence,
    ContractMigrationAdmissionV1, ContractMigrationArtifactFileV1, ContractMigrationArtifactsV1,
    ContractMigrationOperationArtifactsV1, OfflineBackupManifestIdentityV1,
    OnlineContractMigrationReceiptV1, OnlineMigrationPhaseV1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, ApprovalId, BackupNameV1, CapabilityId,
    CommitSequence, ContractBundleHash, ContractLineage, ContractMigrationInputHash,
    ContractMigrationOperationId, DatabaseId, DualFrontier, LeadershipEpochV1, MigrationBundleHash,
    RequestId, ServiceIngressKindV1, Timestamp,
};

const GOLDEN: &str = "online-migration-receipt-v1-operator-aborted.hex";
const REGENERATE: &str = "RIFFDB_REGENERATE_ABORTED_ONLINE_RECEIPT_GOLDEN";

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/storage")
        .join(GOLDEN)
}

fn database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_764_000_000_000, [0x31; 10]).expect("database")
}

fn operation_id() -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(1_764_000_000_100, [0x32; 10])
        .expect("operation")
}

fn backup_name() -> BackupNameV1 {
    BackupNameV1::new(format!("pre-migration-{}", operation_id())).expect("backup name")
}

/// An online migration aborted by its operator during `Backfilling`, after
/// it published its pre-migration backup, as the encoder before ADR-0388
/// stored it.
fn aborted_receipt() -> OnlineContractMigrationReceiptV1 {
    let file = |length: u64, byte: u8| {
        ContractMigrationArtifactFileV1::new(length, [byte; 32]).expect("artifact file")
    };
    let accepted = OnlineContractMigrationReceiptV1::accept(
        database_id(),
        operation_id(),
        ContractMigrationInputHash::from_bytes([0x41; 32]),
        ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([0x42; 32]),
            ContractBundleHash::from_bytes([0x43; 32]),
            MigrationBundleHash::from_bytes([0x44; 32]),
        ),
        ContractMigrationOperationArtifactsV1::new(file(4_096, 0x45), file(512, 0x46)),
        ContractMigrationAdmissionV1::new(
            AuditPrincipalV1::new(
                ActorId::new("migration-operator").expect("actor"),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(1_764_000_000_200, [0x47; 10])
                    .expect("capability"),
                NonZeroU64::new(3).expect("revision"),
            ),
            Some(ApprovalId::new("migration-approval").expect("approval")),
            RequestId::from_unix_milliseconds_and_random(1_764_000_000_300, [0x48; 10])
                .expect("request"),
            Timestamp::new(1_764_000_000, 400).expect("timestamp"),
            ServiceIngressKindV1::Grpc,
        ),
    );
    let lineage = ChangelogLineageV3::new_with_catalog(
        database_id(),
        1,
        LeadershipEpochV1::new(1).expect("epoch"),
        AuthoritativeStateCatalogV3.digest(),
    )
    .expect("lineage");
    let anchor = ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(17).expect("sequence"),
        [0x49; 32],
        DualFrontier::new(CommitSequence::new(12), AdministrationSequence::new(5)),
    );
    let manifest = OfflineBackupManifestIdentityV1::new(
        BackupIntegrityChecksumV1::new(vec![0x4A; 32]).expect("manifest checksum"),
        database_id(),
        CommitSequence::new(12),
    );
    accepted
        .with_pinned_anchor(Some(lineage), Some(anchor))
        .and_then(|receipt| receipt.with_backup(backup_name(), manifest))
        .and_then(|receipt| receipt.begin_backfilling([0x4B; 32]))
        .and_then(|receipt| receipt.with_backfill_progress(256, 192))
        .and_then(OnlineContractMigrationReceiptV1::mark_aborted)
        .expect("aborted receipt")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    let text = text.trim();
    assert!(text.len().is_multiple_of(2), "odd hex length");
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex digit"))
        .collect()
}

// req: OAB-004
#[test]
fn an_aborted_online_receipt_written_before_operator_aborted_reads_as_operator_aborted() {
    if std::env::var_os(REGENERATE).is_some() {
        let encoded = aborted_receipt().encode_canonical().expect("encode");
        std::fs::write(fixture_path(), format!("{}\n", hex(&encoded))).expect("write golden");
    }
    let golden = unhex(&std::fs::read_to_string(fixture_path()).expect("golden fixture"));

    // The stored bytes decode, and re-encode byte for byte: the format is
    // unchanged and the receipt is never rewritten.
    let decoded = OnlineContractMigrationReceiptV1::decode_canonical(&golden).expect("decode");
    assert_eq!(decoded.encode_canonical().expect("re-encode"), golden);
    assert_eq!(decoded, aborted_receipt(), "{GOLDEN} drifted");
    assert_eq!(decoded.current_phase(), OnlineMigrationPhaseV1::Aborted);
    assert_eq!(decoded.failure(), None, "the stored receipt holds no class");

    // It reads, on the path GetContractMigrationOperation uses, as an
    // operator abort that names the retained backup.
    let observation = report_online_contract_migration_receipt(
        &decoded,
        ContractLineage::new("OnlineCutoverEvolution").expect("lineage"),
    )
    .expect("the aborted receipt is reportable");
    let response = get_contract_migration_operation_result_to_proto(
        &GetContractMigrationOperationResult::Found(Box::new(observation)),
    );
    let Some(v1::get_contract_migration_operation_response::Result::Found(operation)) =
        response.result
    else {
        panic!("the aborted receipt is found");
    };
    assert_eq!(operation.operation_id, operation_id().as_bytes().to_vec());
    assert_eq!(
        operation.kind,
        v1::ContractMigrationOperationKind::Apply as i32
    );
    assert_eq!(
        operation.phase,
        v1::ContractMigrationPhase::FailedClosed as i32,
        "{operation:?}"
    );
    assert_eq!(
        operation.online_phase,
        v1::OnlineContractMigrationPhase::Aborted as i32,
        "{operation:?}"
    );
    assert_eq!(
        operation.failure,
        v1::ContractMigrationFailureClass::OperatorAborted as i32,
        "an operator abort reports OPERATOR_ABORTED: {operation:?}"
    );
    assert_eq!(
        operation.backup_name,
        backup_name().as_str(),
        "{operation:?}"
    );
    assert_eq!(
        operation.backup_manifest_hash,
        vec![0x4A; 32],
        "{operation:?}"
    );
    assert_eq!(operation.checked_rows, 256);
    assert_eq!(operation.changed_rows, 192);
}
