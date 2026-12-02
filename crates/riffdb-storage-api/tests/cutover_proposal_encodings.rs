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
    AuditPrincipalV1, AuthoritativeStateCatalogV3, AuthoritativeTransactionV3,
    BackupIntegrityChecksumV1, ChangelogAttributionV3, ChangelogFrameV3, ChangelogHistoryPointV3,
    ChangelogHistoryStateV3, ChangelogLineageV3, ChangelogTransactionSequence, ComposedCutoverV1,
    ContractMigrationAdmissionV1, ContractMigrationArtifactFileV1, ContractMigrationArtifactsV1,
    ContractMigrationCutoverV1, ContractMigrationOperationArtifactsV1,
    ContractMigrationReceiptFailureV1, CutoverHeldNoticeV1, HeldCutoverV1,
    MAX_PROPOSAL_AUDIT_INTENT_BYTES, MAX_PROPOSAL_AUDIT_INTENTS, OfflineBackupManifestIdentityV1,
    OnlineContractMigrationReceiptV1, OnlineMigrationAbortV1, OnlineMigrationPhaseV1,
    OnlineMigrationPrepareV1, OnlineMigrationPreparedMarkerV1, OnlineMigrationProposalSidecarV1,
    OnlineMigrationReplicationEventV1, OnlineMigrationStageFormatV1, OnlineMigrationStageKindV1,
    OnlineMigrationWithdrawalReasonV1, PrimaryFenceSourceEvidenceV1, PrimaryFenceSourceEvidenceV2,
    ProposalAuditIntentV1, ServiceAuditAppendIntentV1, StoredPrimaryFenceAdministrationV1,
    decode_held_cutover_envelope_v1, encode_held_cutover_envelope_v1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, ApprovalId, BackupNameV1, CapabilityId,
    CommitSequence, ContractBundleHash, ContractMigrationInputHash, ContractMigrationOperationId,
    DatabaseId, DualFrontier, LeadershipEpochV1, MigrationBundleHash, ReplicationFenceOperationId,
    ReplicationFollowerAuditTargetV1, ReplicationSourceHoldIdV1, RequestId, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    Timestamp,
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

    // The prepared marker, under its lineage's own epoch only.
    let other_epoch = LeadershipEpochV1::new(lineage.leadership_epoch().get() + 1).unwrap();
    assert!(
        OnlineMigrationPreparedMarkerV1::new(
            operation(),
            lineage,
            other_epoch,
            attempt,
            cutover.clone()
        )
        .is_err()
    );
    let marker = OnlineMigrationPreparedMarkerV1::new(
        operation(),
        lineage,
        lineage.leadership_epoch(),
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

/// Rewrites the receipt's last byte before its CRC32C, the withdrawal cause.
fn with_withdrawal_tag_resealed(bytes: &[u8], tag: u8) -> Vec<u8> {
    let mut body = bytes[..bytes.len() - 4].to_vec();
    *body.last_mut().unwrap() = tag;
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_be_bytes());
    body
}

// A migration paused after ten attempts that all ended at their deadline
// before `Proposed` keeps `Deadline` with no attempt proposed (`ADR-0380`
// Amendment 3 item 6). Every other cause names a withdrawn proposal, so a
// receipt with no attempt and any other cause is refused, both to build
// and to decode.
// req: CQA-002, MIG-024
#[test]
fn only_the_deadline_stands_as_a_cause_with_no_proposed_attempt() {
    let (lineage, _) = composed();
    let paused = catching_up_receipt(lineage.database_id())
        .pause_after_ended_attempts(OnlineMigrationWithdrawalReasonV1::Deadline)
        .unwrap();
    let golden = frozen(
        "online-migration-receipt-v2-paused-unproposed.hex",
        &paused.encode_canonical().unwrap(),
    );
    let decoded = OnlineContractMigrationReceiptV1::decode_canonical(&golden).unwrap();
    assert_eq!(decoded, paused);
    assert_eq!(
        (
            decoded.current_phase(),
            decoded.proposal_attempts(),
            decoded.last_withdrawal()
        ),
        (
            OnlineMigrationPhaseV1::Paused,
            0,
            Some(OnlineMigrationWithdrawalReasonV1::Deadline)
        )
    );
    assert_eq!(*golden.get(golden.len() - 5).unwrap(), 1, "the cause's tag");
    for reason in [
        OnlineMigrationWithdrawalReasonV1::PrepareRefused,
        OnlineMigrationWithdrawalReasonV1::Paused,
        OnlineMigrationWithdrawalReasonV1::Aborted,
        OnlineMigrationWithdrawalReasonV1::MembershipChange,
        OnlineMigrationWithdrawalReasonV1::Restart,
        OnlineMigrationWithdrawalReasonV1::Superseded,
    ] {
        assert!(
            catching_up_receipt(lineage.database_id())
                .pause_after_ended_attempts(reason)
                .is_err(),
            "{reason:?} is not built with no attempt proposed"
        );
    }
    for tag in 2..=7 {
        assert!(
            OnlineContractMigrationReceiptV1::decode_canonical(&with_withdrawal_tag_resealed(
                &golden, tag
            ))
            .is_err(),
            "cause tag {tag} with no attempt proposed is refused"
        );
    }
    // With an attempt proposed and withdrawn, any cause stands.
    let withdrawn = catching_up_receipt(lineage.database_id())
        .propose()
        .unwrap()
        .withdraw(OnlineMigrationWithdrawalReasonV1::Superseded)
        .unwrap()
        .pause_after_ended_attempts(OnlineMigrationWithdrawalReasonV1::Superseded)
        .unwrap();
    assert_eq!(
        OnlineContractMigrationReceiptV1::decode_canonical(&withdrawn.encode_canonical().unwrap())
            .unwrap(),
        withdrawn
    );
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

// req: CQA-002
#[test]
fn prepare_cutover_and_abort_sync_rows_keep_their_format_1_bytes() {
    let (lineage, cutover) = composed();
    let database_id = lineage.database_id();
    let artifacts = ContractMigrationArtifactsV1::new(
        ContractBundleHash::from_bytes([0x33; 32]),
        ContractBundleHash::from_bytes([0x34; 32]),
        MigrationBundleHash::from_bytes([0x35; 32]),
    );
    let rows = [
        (
            "online-migration-sync-event-v1-prepare.hex",
            OnlineMigrationReplicationEventV1::Prepare(prepare(database_id, cutover.predecessor())),
        ),
        (
            "online-migration-sync-event-v1-cutover.hex",
            OnlineMigrationReplicationEventV1::Cutover(ContractMigrationCutoverV1::new(
                database_id,
                operation(),
                artifacts,
                AdministrationSequence::new(9).unwrap(),
                CommitSequence::new(41),
            )),
        ),
        (
            "online-migration-sync-event-v1-abort.hex",
            OnlineMigrationReplicationEventV1::Abort(
                OnlineMigrationAbortV1::new(
                    database_id,
                    operation(),
                    Some(ContractMigrationReceiptFailureV1::StageCorrupt),
                )
                .unwrap(),
            ),
        ),
    ];
    for (name, row) in rows {
        let golden = frozen(name, &row.encode_canonical().unwrap());
        assert_eq!(&golden[8..10], &1_u16.to_be_bytes(), "{name}");
        let decoded = OnlineMigrationReplicationEventV1::decode_canonical(&golden).unwrap();
        assert_eq!(decoded, row, "{name}");
        assert_eq!(decoded.encode_canonical().unwrap(), golden, "{name}");
    }
}

fn three_intent_sidecar() -> (Vec<u8>, usize, usize) {
    let (lineage, cutover) = composed();
    let mut sidecar = sidecar(lineage.database_id(), &cutover);
    let two = sidecar.encode_canonical().unwrap().len();
    sidecar
        .push_intent(intent(10, ServiceAuditPhaseV1::Started))
        .unwrap();
    let header = sidecar.encode_header().unwrap().len();
    (sidecar.encode_canonical().unwrap(), header, two)
}

// req: CQA-002
#[test]
fn damage_before_the_final_frame_is_refused_and_never_drops_a_synced_intent() {
    let (whole, header, final_start) = three_intent_sidecar();
    let complete = OnlineMigrationProposalSidecarV1::decode_recovering(&whole).unwrap();
    assert_eq!(complete.sidecar.intents().len(), 3);
    assert!(!complete.torn_tail);
    assert_eq!(complete.valid_len, whole.len());

    // An inflated length on the first frame once ran past the end of the
    // file and was taken for a torn append, dropping all three intents.
    let mut inflated = whole.clone();
    inflated[header] = 0x7f;
    assert!(
        OnlineMigrationProposalSidecarV1::decode_recovering(&inflated).is_err(),
        "an inflated first length dropped synced intents"
    );

    // Every byte of every non-final frame, damaged any way, is refused.
    for offset in header..final_start {
        for mask in [0x01_u8, 0x10, 0x7f, 0x80, 0xff] {
            let mut damaged = whole.clone();
            damaged[offset] ^= mask;
            if let Ok(decoded) = OnlineMigrationProposalSidecarV1::decode_recovering(&damaged) {
                panic!(
                    "damage at {offset} (mask {mask:#04x}) recovered {} intent(s), torn {}",
                    decoded.sidecar.intents().len(),
                    decoded.torn_tail
                );
            }
        }
    }

    // The final frame's header is checksummed: any change to it is refused,
    // including a length inflated past the end of the file.
    for offset in final_start..final_start + 8 {
        for mask in [0x01_u8, 0x7f, 0x80] {
            let mut damaged = whole.clone();
            damaged[offset] ^= mask;
            assert!(
                OnlineMigrationProposalSidecarV1::decode_recovering(&damaged).is_err(),
                "final header damage at {offset} (mask {mask:#04x})"
            );
        }
    }
    // A whole final frame whose payload or checksum is damaged was synced
    // at its full length, so it is refused rather than dropped.
    for offset in [final_start + 8, final_start + 20, whole.len() - 1] {
        let mut damaged = whole.clone();
        damaged[offset] ^= 0x01;
        assert!(
            OnlineMigrationProposalSidecarV1::decode_recovering(&damaged).is_err(),
            "final payload damage at {offset}"
        );
    }

    // Only a final frame with an intact header and a short payload is torn,
    // and the decode names the length an append truncates to first.
    for cut in [final_start + 8, final_start + 9, whole.len() - 1] {
        let decoded = OnlineMigrationProposalSidecarV1::decode_recovering(&whole[..cut]).unwrap();
        assert!(decoded.torn_tail, "cut at {cut}");
        assert_eq!(decoded.sidecar.intents().len(), 2, "cut at {cut}");
        assert_eq!(decoded.valid_len, final_start, "cut at {cut}");
    }
}

/// Appends one frame header with a correct checksum for `ordinal` and
/// `length`, as a forger who knows the format would.
fn forged_frame_header(ordinal: u64, length: u32) -> Vec<u8> {
    let mut material = ordinal.to_be_bytes().to_vec();
    material.extend_from_slice(&length.to_be_bytes());
    let mut header = length.to_be_bytes().to_vec();
    header.extend_from_slice(&crc32c(&material).to_be_bytes());
    header
}

// req: CQA-002
#[test]
fn a_zero_filled_tail_is_torn_and_a_checksummed_header_out_of_bounds_is_refused() {
    let (whole, _, final_start) = three_intent_sidecar();

    // A crash mid-append on a filesystem that extends the file before its
    // data leaves zeros: after the last whole frame, or after an intact
    // final header. Either is torn at the last whole frame.
    let mut zero_tail = whole.clone();
    zero_tail.extend_from_slice(&[0; 32]);
    let decoded = OnlineMigrationProposalSidecarV1::decode_recovering(&zero_tail).unwrap();
    assert!(decoded.torn_tail);
    assert_eq!(decoded.sidecar.intents().len(), 3);
    assert_eq!(decoded.valid_len, whole.len());
    for zeros in [1, 7, 8, 64] {
        let mut zero_frame = whole[..final_start].to_vec();
        zero_frame.extend(std::iter::repeat_n(0_u8, zeros));
        let decoded = OnlineMigrationProposalSidecarV1::decode_recovering(&zero_frame).unwrap();
        assert!(decoded.torn_tail, "{zeros} zero bytes");
        assert_eq!(decoded.valid_len, final_start, "{zeros} zero bytes");
    }
    for keep in [whole.len() - final_start, 40, 9] {
        let mut zero_payload = whole.clone();
        zero_payload.truncate(final_start + keep);
        for byte in &mut zero_payload[final_start + 8..] {
            *byte = 0;
        }
        let decoded = OnlineMigrationProposalSidecarV1::decode_recovering(&zero_payload).unwrap();
        assert!(
            decoded.torn_tail,
            "intact header, {keep} bytes zeroed after it"
        );
        assert_eq!(decoded.sidecar.intents().len(), 2);
        assert_eq!(decoded.valid_len, final_start);
    }
    // Any non-zero byte among the zeros is damage, not a torn append.
    let mut mixed = whole.clone();
    mixed.extend_from_slice(&[0; 16]);
    mixed.push(1);
    assert!(OnlineMigrationProposalSidecarV1::decode_recovering(&mixed).is_err());
    let mut mixed_payload = whole.clone();
    for byte in &mut mixed_payload[final_start + 8..] {
        *byte = 0;
    }
    let last = mixed_payload.len() - 1;
    mixed_payload[last] = 1;
    assert!(OnlineMigrationProposalSidecarV1::decode_recovering(&mixed_payload).is_err());

    // A header whose checksum is right but whose length is zero, or over
    // the bound, is refused rather than taken for a torn append, with or
    // without bytes after it.
    let max = u32::try_from(MAX_PROPOSAL_AUDIT_INTENT_BYTES).unwrap();
    for length in [0, max + 1, u32::MAX] {
        for trailing in [0_usize, 16] {
            let mut forged = whole.clone();
            forged.extend_from_slice(&forged_frame_header(4, length));
            forged.extend(std::iter::repeat_n(0x5a_u8, trailing));
            assert!(
                OnlineMigrationProposalSidecarV1::decode_recovering(&forged).is_err(),
                "a checksummed length {length} with {trailing} bytes after it"
            );
        }
    }
}

fn fence_point(sequence: u64, app: u64, admin: u64) -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(sequence).unwrap(),
        [sequence.to_be_bytes()[7]; 32],
        DualFrontier::new(CommitSequence::new(app), AdministrationSequence::new(admin)),
    )
}

/// Revision 1 source evidence for a primary fenced at tail 10.
fn fenced_primary_evidence() -> PrimaryFenceSourceEvidenceV1 {
    let lineage = ChangelogLineageV3::new_with_catalog(
        DatabaseId::from_unix_milliseconds_and_random(1234, [1; 10]).unwrap(),
        7,
        LeadershipEpochV1::new(3).unwrap(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap();
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([2; 16]).unwrap(),
    )
    .unwrap();
    let fence = StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        lineage,
        AdministrationSequence::new(6).unwrap(),
        Timestamp::new(1234, 0).unwrap(),
        ReplicationFenceOperationId::from_unix_milliseconds_and_random(1234, [3; 10]).unwrap(),
        RequestId::from_unix_milliseconds_and_random(1234, [5; 10]).unwrap(),
        AuditPrincipalV1::new(
            ActorId::new("fence-operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1234, [4; 10]).unwrap(),
            NonZeroU64::MIN,
        ),
        None,
        target,
        ChangelogTransactionSequence::new(4).unwrap(),
        fence_point(9, 11, 5),
    )
    .unwrap();
    let anchor = fence_point(1, 0, 0);
    PrimaryFenceSourceEvidenceV1::new(
        fence,
        fence_point(8, 3, 4),
        ChangelogHistoryStateV3::new_unstepped_for_test(
            lineage,
            anchor,
            fence_point(10, 11, 6),
            anchor,
        )
        .unwrap(),
    )
    .unwrap()
}

// req: REP-005, CQA-002
#[test]
fn fence_evidence_v2_carries_only_a_held_cutover_of_the_fenced_history() {
    let evidence = fenced_primary_evidence();
    let history = evidence.source_history();
    let database_id = history.lineage().database_id();
    let attempt = NonZeroU64::new(2).unwrap();

    // No held cutover, and a held cutover at or before the fenced tail.
    let none = PrimaryFenceSourceEvidenceV2::new(evidence.clone(), None).unwrap();
    assert_eq!(none.latest_held_cutover(), None);
    for cutover in [
        fence_point(10, 11, 6),
        fence_point(9, 11, 5),
        fence_point(5, 2, 3),
    ] {
        let held = HeldCutoverV1::new(database_id, operation(), attempt, cutover);
        let v2 = PrimaryFenceSourceEvidenceV2::new(evidence.clone(), Some(held)).unwrap();
        assert_eq!(v2.latest_held_cutover(), Some(held));
        assert!(v2.evidence() == &evidence);
        // The envelope travels beside unchanged revision 1 bytes.
        let envelope = v2.encode_held_cutover_envelope().unwrap();
        assert_eq!(
            envelope,
            encode_held_cutover_envelope_v1(Some(&held)).unwrap()
        );
        let decoded =
            PrimaryFenceSourceEvidenceV2::from_held_cutover_envelope(evidence.clone(), &envelope)
                .unwrap();
        assert!(decoded == v2);
        assert_eq!(
            decoded.evidence().encode_fence_record().unwrap(),
            evidence.encode_fence_record().unwrap()
        );
    }

    // Another database's held cutover is refused.
    let foreign = DatabaseId::from_unix_milliseconds_and_random(1234, [9; 10]).unwrap();
    let held = HeldCutoverV1::new(foreign, operation(), attempt, fence_point(9, 11, 5));
    assert!(PrimaryFenceSourceEvidenceV2::new(evidence.clone(), Some(held)).is_err());
    assert!(
        PrimaryFenceSourceEvidenceV2::from_held_cutover_envelope(
            evidence.clone(),
            &encode_held_cutover_envelope_v1(Some(&held)).unwrap()
        )
        .is_err()
    );
    // A held cutover beyond the fenced tail, off its history at the tail's
    // sequence, or ahead of its frontier is refused.
    for cutover in [
        fence_point(11, 12, 7),
        ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(10).unwrap(),
            [0xee; 32],
            DualFrontier::new(CommitSequence::new(11), AdministrationSequence::new(6)),
        ),
        fence_point(9, 12, 5),
    ] {
        let held = HeldCutoverV1::new(database_id, operation(), attempt, cutover);
        assert!(
            PrimaryFenceSourceEvidenceV2::new(evidence.clone(), Some(held)).is_err(),
            "held cutover at {:?} lies outside the fenced history",
            cutover.sequence()
        );
    }
    // A damaged envelope is refused.
    let mut damaged = none.encode_held_cutover_envelope().unwrap();
    damaged[9] ^= 1;
    assert!(PrimaryFenceSourceEvidenceV2::from_held_cutover_envelope(evidence, &damaged).is_err());
}
