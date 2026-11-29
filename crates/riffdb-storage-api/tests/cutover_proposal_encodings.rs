#![forbid(unsafe_code)]
//! Frozen vectors of the cutover proposal encodings of `ADR-0380` decision 18:
//! receipt format 2, the proposal sidecar with its audit intents, the prepared
//! marker, the stage format sidecar, sync event format 2 and the held-cutover
//! fence evidence envelope. Each decodes its vector, re-encodes it byte for
//! byte, and the revisions `ADR-0380` and `ADR-0399` retire are refused.
//!
//! Regenerate a vector only on an accepted format change, with
//! `RIFFDB_WRITE_CUTOVER_VECTORS=1`, and review the fixture diff.

use std::num::NonZeroU64;
use std::path::PathBuf;

use riffdb_storage_api::{
    AuditPrincipalV1, AuthoritativeTransactionV3, BackupIntegrityChecksumV1,
    ChangelogAttributionV3, ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogLineageV3,
    ComposedCutoverV1, ContractMigrationAdmissionV1, ContractMigrationArtifactFileV1,
    ContractMigrationArtifactsV1, ContractMigrationCutoverV1,
    ContractMigrationOperationArtifactsV1, CutoverHeldNoticeV1, HeldCutoverV1,
    MAX_PROPOSAL_AUDIT_INTENTS, OfflineBackupManifestIdentityV1, OnlineContractMigrationReceiptV1,
    OnlineMigrationPhaseV1, OnlineMigrationPrepareV1, OnlineMigrationPreparedMarkerV1,
    OnlineMigrationProposalSidecarV1, OnlineMigrationReplicationEventV1,
    OnlineMigrationStageFormatV1, OnlineMigrationStageKindV1, OnlineMigrationWithdrawalReasonV1,
    ProposalAuditIntentV1, ServiceAuditAppendIntentV1, decode_held_cutover_envelope_v1,
    encode_held_cutover_envelope_v1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, ApprovalId, BackupNameV1, CapabilityId,
    ContractBundleHash, ContractMigrationInputHash, ContractMigrationOperationId, DatabaseId,
    LeadershipEpochV1, MigrationBundleHash, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, Timestamp,
};

fn vector_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/storage")
        .join(name)
}

fn decode_hex(text: &str) -> Vec<u8> {
    let content = text.strip_suffix('\n').expect("canonical final newline");
    assert!(content.len().is_multiple_of(2));
    content
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut text: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    text.push('\n');
    text
}

/// Returns the frozen bytes of `name`, asserting `encoded` equals them.
fn frozen(name: &str, encoded: &[u8]) -> Vec<u8> {
    let path = vector_path(name);
    if std::env::var("RIFFDB_WRITE_CUTOVER_VECTORS").as_deref() == Ok("1") {
        std::fs::write(&path, encode_hex(encoded)).unwrap();
    }
    let golden = decode_hex(&std::fs::read_to_string(&path).expect("frozen vector"));
    assert_eq!(encoded, golden.as_slice(), "{name} changed bytes");
    golden
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
        }
    }
    !crc
}

/// Rewrites the big-endian `u16` at `offset` and reseals the trailing CRC32C,
/// so only the field under test is wrong.
fn with_u16_resealed(bytes: &[u8], offset: usize, value: u16) -> Vec<u8> {
    let mut body = bytes[..bytes.len() - 4].to_vec();
    body[offset..offset + 2].copy_from_slice(&value.to_be_bytes());
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_be_bytes());
    body
}

fn uuid(seed: u8) -> [u8; 16] {
    *RequestId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
        .unwrap()
        .as_bytes()
}

fn operation() -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x4c; 10])
        .unwrap()
}

/// The frozen Changelog V3 frame's lineage and first receipt, re-attributed
/// as the cutover transaction `C` and bound to its own predecessor `P`.
fn composed() -> (ChangelogLineageV3, ComposedCutoverV1) {
    let frame = ChangelogFrameV3::decode(&decode_hex(include_str!(
        "../../../fixtures/replication/changelog-frame-v3.hex"
    )))
    .unwrap();
    let binding = frame.binding();
    let lineage = ChangelogLineageV3::new_with_catalog(
        binding.database_id(),
        binding.history_incarnation(),
        LeadershipEpochV1::new(binding.leadership_epoch()).unwrap(),
        binding.catalog_digest(),
    )
    .unwrap();
    let source = frame
        .receipts()
        .iter()
        .find(|receipt| receipt.binding().predecessor.is_some())
        .expect("a receipt after the first");
    let receipt = AuthoritativeTransactionV3::new(
        source.binding(),
        ChangelogAttributionV3::ContractMigrationCutover,
        source.mutations().to_vec(),
    )
    .unwrap();
    let receipt_binding = receipt.binding();
    let predecessor = ChangelogHistoryPointV3::new(
        receipt_binding.predecessor.unwrap(),
        receipt_binding.prior_history_hash,
        receipt_binding.predecessor_frontier,
    );
    (
        lineage,
        ComposedCutoverV1::from_receipt(predecessor, receipt).unwrap(),
    )
}

fn intent(seed: u8, phase: ServiceAuditPhaseV1) -> ProposalAuditIntentV1 {
    ProposalAuditIntentV1::new(
        ServiceAuditAppendIntentV1::new(
            RequestId::from_bytes(uuid(seed)).unwrap(),
            Timestamp::new(1_700_000_010, u32::from(seed)).unwrap(),
            ServiceOperationV1::StreamChangelog,
            phase,
            AuditPrincipalV1::new(
                ActorId::new("replication-follower").unwrap(),
                ActorKind::Service,
                CapabilityId::from_bytes(uuid(2)).unwrap(),
                NonZeroU64::MIN,
            ),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .unwrap(),
    )
}

fn sidecar(
    database_id: DatabaseId,
    cutover: &ComposedCutoverV1,
) -> OnlineMigrationProposalSidecarV1 {
    let mut sidecar = OnlineMigrationProposalSidecarV1::new(
        database_id,
        operation(),
        NonZeroU64::new(3).unwrap(),
        cutover.clone(),
    )
    .unwrap();
    sidecar
        .push_intent(intent(7, ServiceAuditPhaseV1::Started))
        .unwrap();
    sidecar
        .push_intent(intent(8, ServiceAuditPhaseV1::Succeeded))
        .unwrap();
    sidecar
}

fn catching_up_receipt(database_id: DatabaseId) -> OnlineContractMigrationReceiptV1 {
    let artifact = ContractMigrationArtifactFileV1::new(64, [0x31; 32]).unwrap();
    OnlineContractMigrationReceiptV1::accept(
        database_id,
        operation(),
        ContractMigrationInputHash::from_bytes([0x32; 32]),
        ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([0x33; 32]),
            ContractBundleHash::from_bytes([0x34; 32]),
            MigrationBundleHash::from_bytes([0x35; 32]),
        ),
        ContractMigrationOperationArtifactsV1::new(artifact, artifact),
        ContractMigrationAdmissionV1::new(
            AuditPrincipalV1::new(
                ActorId::new("migration-operator").unwrap(),
                ActorKind::Human,
                CapabilityId::from_bytes(uuid(4)).unwrap(),
                NonZeroU64::MIN,
            ),
            Some(ApprovalId::new("cutover-approval").unwrap()),
            RequestId::from_bytes(uuid(5)).unwrap(),
            Timestamp::new(1_700_000_001, 0).unwrap(),
            ServiceIngressKindV1::Grpc,
        ),
    )
    .with_backup(
        BackupNameV1::new("pre-migration-cutover").unwrap(),
        OfflineBackupManifestIdentityV1::new(
            BackupIntegrityChecksumV1::new(vec![0x36; 32]).unwrap(),
            database_id,
            None,
        ),
    )
    .unwrap()
    .begin_backfilling([0x37; 32])
    .unwrap()
    .transition_phase(OnlineMigrationPhaseV1::CatchingUp)
    .unwrap()
}

fn prepare(database_id: DatabaseId, anchor: ChangelogHistoryPointV3) -> OnlineMigrationPrepareV1 {
    OnlineMigrationPrepareV1::new(
        database_id,
        operation(),
        ContractMigrationInputHash::from_bytes([0x32; 32]),
        ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([0x33; 32]),
            ContractBundleHash::from_bytes([0x34; 32]),
            MigrationBundleHash::from_bytes([0x35; 32]),
        ),
        anchor,
        vec![0x41; 24],
        vec![0x42; 16],
    )
    .unwrap()
}

// req: CQA-002, REP-005
#[test]
fn cutover_proposal_encodings_match_their_frozen_vectors() {
    let (lineage, cutover) = composed();
    let database_id = lineage.database_id();
    let attempt = NonZeroU64::new(3).unwrap();

    // Receipt format 2: a proposal, and the withdrawal of the next attempt.
    let proposed = catching_up_receipt(database_id).propose().unwrap();
    assert_eq!(proposed.format_version(), 2);
    let golden = frozen(
        "online-migration-receipt-v2-proposed.hex",
        &proposed.encode_canonical().unwrap(),
    );
    let decoded = OnlineContractMigrationReceiptV1::decode_canonical(&golden).unwrap();
    assert_eq!(decoded, proposed);
    assert_eq!(decoded.current_phase(), OnlineMigrationPhaseV1::Proposed);
    assert_eq!(decoded.proposal_attempt(), NonZeroU64::new(1));
    let withdrawn = decoded
        .withdraw(OnlineMigrationWithdrawalReasonV1::Deadline)
        .unwrap()
        .propose()
        .unwrap()
        .withdraw(OnlineMigrationWithdrawalReasonV1::PrepareRefused)
        .unwrap();
    let golden = frozen(
        "online-migration-receipt-v2-withdrawn.hex",
        &withdrawn.encode_canonical().unwrap(),
    );
    let decoded = OnlineContractMigrationReceiptV1::decode_canonical(&golden).unwrap();
    assert_eq!(decoded.current_phase(), OnlineMigrationPhaseV1::CatchingUp);
    assert_eq!(decoded.proposal_attempts(), 2);
    assert_eq!(
        decoded.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::PrepareRefused)
    );
    let activating = decoded.propose().unwrap().activate().unwrap();
    let golden = frozen(
        "online-migration-receipt-v2-activating.hex",
        &activating.encode_canonical().unwrap(),
    );
    assert_eq!(
        OnlineContractMigrationReceiptV1::decode_canonical(&golden)
            .unwrap()
            .current_phase(),
        OnlineMigrationPhaseV1::Activating
    );
    // Decision 19 and ADR-0399: an in-flight format 1 receipt is refused,
    // while a terminal one (OAB-004's vector) still reads.
    assert!(
        OnlineContractMigrationReceiptV1::decode_canonical(&with_u16_resealed(&golden, 8, 1))
            .is_err()
    );
    let legacy = decode_hex(include_str!(
        "../../../fixtures/storage/online-migration-receipt-v1-operator-aborted.hex"
    ));
    let legacy_receipt = OnlineContractMigrationReceiptV1::decode_canonical(&legacy).unwrap();
    assert_eq!(legacy_receipt.format_version(), 1);
    assert_eq!(legacy_receipt.encode_canonical().unwrap(), legacy);
    assert!(
        OnlineContractMigrationReceiptV1::decode_canonical(&with_u16_resealed(&golden, 8, 3))
            .is_err()
    );

    // The prepared marker.
    let marker = OnlineMigrationPreparedMarkerV1::new(
        operation(),
        lineage,
        LeadershipEpochV1::new(5).unwrap(),
        attempt,
        cutover.clone(),
    )
    .unwrap();
    let golden = frozen(
        "online-migration-prepared-marker-v1.hex",
        &marker.encode_canonical().unwrap(),
    );
    let decoded = OnlineMigrationPreparedMarkerV1::decode_canonical(&golden).unwrap();
    assert_eq!(decoded, marker);
    assert_eq!(decoded.cutover().encoded(), cutover.encoded());
    assert!(decoded.is_named_by(&CutoverHeldNoticeV1::new(
        operation(),
        attempt,
        cutover.position()
    )));
    assert!(!decoded.is_named_by(&CutoverHeldNoticeV1::new(
        operation(),
        NonZeroU64::new(2).unwrap(),
        cutover.position()
    )));
    assert!(
        OnlineMigrationPreparedMarkerV1::decode_canonical(&with_u16_resealed(&golden, 8, 2))
            .is_err()
    );
    let mut damaged = golden.clone();
    damaged[40] ^= 1;
    assert!(OnlineMigrationPreparedMarkerV1::decode_canonical(&damaged).is_err());

    // The proposal sidecar with two audit intents.
    let sidecar = sidecar(database_id, &cutover);
    let golden = frozen(
        "online-migration-proposal-sidecar-v1.hex",
        &sidecar.encode_canonical().unwrap(),
    );
    let decoded = OnlineMigrationProposalSidecarV1::decode_canonical(&golden).unwrap();
    assert_eq!(decoded, sidecar);
    assert_eq!(decoded.intents().len(), 2);
    assert_eq!(
        decoded.intents()[1].identity(),
        (
            RequestId::from_bytes(uuid(8)).unwrap(),
            ServiceAuditPhaseV1::Succeeded
        )
    );
    assert!(
        OnlineMigrationProposalSidecarV1::decode_canonical(&with_u16_resealed(
            &sidecar.encode_header().unwrap(),
            8,
            2
        ))
        .is_err()
    );

    // The stage format sidecar, and an old-format stage's revision.
    let format = OnlineMigrationStageFormatV1::new(
        database_id,
        operation(),
        OnlineMigrationStageKindV1::Follower,
    );
    let golden = frozen(
        "online-migration-stage-format-v1.hex",
        &format.encode_canonical().unwrap(),
    );
    assert_eq!(
        OnlineMigrationStageFormatV1::decode_canonical(&golden).unwrap(),
        format
    );
    let revision_offset = golden.len() - 4 - 2;
    assert!(
        OnlineMigrationStageFormatV1::decode_canonical(&with_u16_resealed(
            &golden,
            revision_offset,
            1
        ))
        .is_err()
    );

    // Sync event format 2: a withdrawn Prepare. Prepare, Cutover and Abort
    // without a withdrawal keep format 1.
    let anchor = cutover.predecessor();
    let plain = OnlineMigrationReplicationEventV1::Prepare(prepare(database_id, anchor))
        .encode_canonical()
        .unwrap();
    assert_eq!(&plain[8..10], &1_u16.to_be_bytes());
    let withdrawn = OnlineMigrationReplicationEventV1::Prepare(
        prepare(database_id, anchor)
            .with_withdrawn_attempt(attempt)
            .unwrap(),
    );
    let golden = frozen(
        "online-migration-sync-event-v2-withdrawn-prepare.hex",
        &withdrawn.encode_canonical().unwrap(),
    );
    assert_eq!(&golden[8..10], &2_u16.to_be_bytes());
    match OnlineMigrationReplicationEventV1::decode_canonical(&golden).unwrap() {
        OnlineMigrationReplicationEventV1::Prepare(prepare) => {
            assert_eq!(prepare.withdrawn_attempt(), Some(attempt));
            assert!(prepare.with_withdrawn_attempt(attempt).is_err());
        }
        other => panic!("withdrawn Prepare decoded as {other:?}"),
    }
    let cutover_row = OnlineMigrationReplicationEventV1::Cutover(ContractMigrationCutoverV1::new(
        database_id,
        operation(),
        ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([0x33; 32]),
            ContractBundleHash::from_bytes([0x34; 32]),
            MigrationBundleHash::from_bytes([0x35; 32]),
        ),
        AdministrationSequence::new(9).unwrap(),
        None,
    ))
    .encode_canonical()
    .unwrap();
    assert_eq!(&cutover_row[8..10], &1_u16.to_be_bytes());
    assert!(
        OnlineMigrationReplicationEventV1::decode_canonical(&with_sync_version(&cutover_row, 2))
            .is_err()
    );
    assert!(
        OnlineMigrationReplicationEventV1::decode_canonical(&with_sync_version(&golden, 3))
            .is_err()
    );

    // The held-cutover fence evidence envelope, with and without a cutover.
    let held = HeldCutoverV1::new(database_id, operation(), attempt, cutover.position());
    let golden = frozen(
        "held-cutover-evidence-v1.hex",
        &encode_held_cutover_envelope_v1(Some(&held)).unwrap(),
    );
    assert_eq!(
        decode_held_cutover_envelope_v1(&golden).unwrap(),
        Some(held)
    );
    let golden = frozen(
        "held-cutover-evidence-v1-none.hex",
        &encode_held_cutover_envelope_v1(None).unwrap(),
    );
    assert_eq!(decode_held_cutover_envelope_v1(&golden).unwrap(), None);
    assert!(decode_held_cutover_envelope_v1(&with_u16_resealed(&golden, 8, 2)).is_err());
}

/// Sync rows end in a CRC32C over everything before it, like the others.
fn with_sync_version(bytes: &[u8], version: u16) -> Vec<u8> {
    with_u16_resealed(bytes, 8, version)
}

// req: CQA-002
#[test]
fn a_torn_final_sidecar_append_is_dropped_and_any_other_damage_is_refused() {
    let (lineage, cutover) = composed();
    let sidecar = sidecar(lineage.database_id(), &cutover);
    let whole = sidecar.encode_canonical().unwrap();
    let header = sidecar.encode_header().unwrap().len();

    // An append cut anywhere inside a frame recovers the intents before it.
    let one = {
        let mut first = OnlineMigrationProposalSidecarV1::new(
            lineage.database_id(),
            operation(),
            NonZeroU64::new(3).unwrap(),
            cutover.clone(),
        )
        .unwrap();
        first
            .push_intent(intent(7, ServiceAuditPhaseV1::Started))
            .unwrap();
        first.encode_canonical().unwrap().len()
    };
    for (cut, kept) in [
        (header + 1, 0),
        (header + 4, 0),
        (one - 1, 0),
        (one + 2, 1),
        (one + 9, 1),
        (whole.len() - 1, 1),
    ] {
        let decoded = OnlineMigrationProposalSidecarV1::decode_recovering(&whole[..cut]).unwrap();
        assert!(decoded.torn_tail, "cut at {cut}");
        assert_eq!(decoded.sidecar.intents().len(), kept, "cut at {cut}");
        assert!(OnlineMigrationProposalSidecarV1::decode_canonical(&whole[..cut]).is_err());
    }
    // A zero-filled tail is a torn append too.
    let mut zero_tail = whole.clone();
    zero_tail.extend_from_slice(&[0; 32]);
    let decoded = OnlineMigrationProposalSidecarV1::decode_recovering(&zero_tail).unwrap();
    assert!(decoded.torn_tail);
    assert_eq!(decoded.valid_len, whole.len());
    assert_eq!(decoded.sidecar.intents().len(), 2);
    // A damaged frame followed by another is not torn: refused.
    let mut damaged = whole.clone();
    damaged[header + 6] ^= 1;
    assert!(OnlineMigrationProposalSidecarV1::decode_recovering(&damaged).is_err());
    // A damaged header is refused.
    let mut damaged = whole;
    damaged[20] ^= 1;
    assert!(OnlineMigrationProposalSidecarV1::decode_recovering(&damaged).is_err());

    // Exactly once by identity, and bounded.
    let mut again = sidecar.clone();
    assert!(
        again
            .push_intent(intent(7, ServiceAuditPhaseV1::Started))
            .is_err()
    );
    assert_eq!(again, sidecar);
    let mut full = OnlineMigrationProposalSidecarV1::new(
        lineage.database_id(),
        operation(),
        NonZeroU64::MIN,
        cutover,
    )
    .unwrap();
    for seed in 0..MAX_PROPOSAL_AUDIT_INTENTS {
        let request = RequestId::from_unix_milliseconds_and_random(1_700_000_000_000, {
            let mut random = [0_u8; 10];
            random[..8].copy_from_slice(&(seed as u64).to_be_bytes());
            random
        })
        .unwrap();
        let mut next = intent(9, ServiceAuditPhaseV1::Started);
        next = ProposalAuditIntentV1::new(
            ServiceAuditAppendIntentV1::new(
                request,
                next.intent().timestamp(),
                next.intent().operation(),
                next.intent().phase(),
                next.intent().principal().cloned().unwrap(),
                next.intent().ingress(),
                next.intent().targets().clone(),
                None,
                next.intent().link(),
            )
            .unwrap(),
        );
        full.push_intent(next).unwrap();
    }
    assert!(
        full.push_intent(intent(9, ServiceAuditPhaseV1::Succeeded))
            .is_err()
    );
}
