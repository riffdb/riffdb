//! The V2 stage journal carries no retired locator-snapshot slot (ADR-0420),
//! and a format 1 journal that still carries it is refused, never read
//! leniently.
// req: MIG-021

use super::*;

fn journal() -> StoredContractMigrationJournalV2 {
    StoredContractMigrationJournalV2::new(StoredContractMigrationJournalV2Parts {
        database_id: DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x21; 10])
            .unwrap(),
        operation_id: ContractMigrationOperationId::from_unix_milliseconds_and_random(
            1_700_000_000_001,
            [0x22; 10],
        )
        .unwrap(),
        input_hash: ContractMigrationInputHash::from_bytes([0x23; 32]),
        artifacts: ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([0x24; 32]),
            ContractBundleHash::from_bytes([0x25; 32]),
            MigrationBundleHash::from_bytes([0x26; 32]),
        ),
        online_phase: OnlineMigrationPhaseV1::CatchingUp,
        step: ContractMigrationJournalStepV1::ReadyForCutover,
        source_hold_id: None,
        cursor: MigrationScanCursor::start(),
        checked_rows: 0,
        changed_rows: 0,
        batch_count: 0,
        delta_commits_applied: 0,
        frozen_application_frontier: None,
        required_projections: Vec::new(),
        witness: IncrementalMigrationWitnessV1::initial(None, 3, 4, 5),
        previous_hash: None,
    })
    .unwrap()
}

/// Re-seals `body` (magic through journal hash) with its trailing `CRC32C`.
fn sealed(mut body: Vec<u8>) -> Vec<u8> {
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_be_bytes());
    body
}

#[test]
fn journal_v2_round_trips_without_a_locator_slot_and_refuses_the_retired_shape() {
    let journal = journal();
    let bytes = journal.encode_canonical().unwrap();
    assert_eq!(bytes[8..10], 2_u16.to_be_bytes(), "format 2 is written");
    assert_eq!(
        StoredContractMigrationJournalV2::decode_canonical(&bytes).unwrap(),
        journal
    );

    // The format 1 shape: version 1, and a `None` locator-snapshot slot
    // between the mutation accumulator and the previous-hash option.
    let body = &bytes[..bytes.len() - 4];
    let previous_hash_at = body.len() - 32 - 1;
    let mut retired = body[..previous_hash_at].to_vec();
    retired[8..10].copy_from_slice(&1_u16.to_be_bytes());
    retired.push(0);
    retired.extend_from_slice(&body[previous_hash_at..]);
    assert_eq!(
        StoredContractMigrationJournalV2::decode_canonical(&sealed(retired.clone())),
        Err(StorageValueError::InvalidShape),
        "a format 1 journal is refused by its version"
    );

    // The retired slot under the current version is not read leniently.
    retired[8..10].copy_from_slice(&2_u16.to_be_bytes());
    assert!(StoredContractMigrationJournalV2::decode_canonical(&sealed(retired)).is_err());
}
