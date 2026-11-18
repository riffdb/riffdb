//! Release-level durable-format safety tests (`ADR-0353`).

use riffdb_storage_api::{
    AlphaFormatEpoch, CompatibilityFixtureDigest, DURABLE_FORMAT_MARKER_BYTES,
    DURABLE_FORMAT_MARKER_V1_BYTES, DurableFormatAction, DurableFormatIdentity,
    DurableFormatMarker, DurableFormatMarkerError, DurableFormatMarkerV1,
    DurableFormatReaderVersion, DurableFormatWriter, FormatWriter, REDB_LAYOUT_VERSION,
    SafeFormatCommand, StorageFormatEpoch, advanced_marker_for_manifest,
    current_durable_format_manifest, current_durable_format_marker, decode_durable_format_marker,
    decode_durable_format_marker_v1, encode_durable_format_marker, encode_durable_format_marker_v1,
    preflight_durable_format, preflight_durable_format_marker,
};
use riffdb_types::SchemaHash;

#[test]
// req: REP-007, AFC-007, AFC-013
fn incompatible_reader_or_layout_marker_refuses_before_any_open() {
    let current = current_durable_format_marker();
    let future_reader = DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version(),
        DurableFormatReaderVersion::new(
            current_durable_format_manifest()
                .binary_reader_version()
                .get()
                + 1,
        )
        .unwrap(),
        current.active_writer_version(),
    );
    assert_eq!(
        preflight_durable_format_marker(future_reader),
        Err(DurableFormatMarkerError::IncompatibleReaderVersion {
            required: DurableFormatReaderVersion::new(
                current_durable_format_manifest()
                    .binary_reader_version()
                    .get()
                    + 1
            )
            .unwrap(),
            binary: current_durable_format_manifest().binary_reader_version(),
        })
    );

    let mismatched_layout = DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version() + 1,
        current.min_reader_version(),
        current.active_writer_version(),
    );
    assert_eq!(
        preflight_durable_format_marker(mismatched_layout),
        Err(DurableFormatMarkerError::ManifestMismatch)
    );
}

#[test]
// req: AFC-013
fn current_manifest_names_every_closed_format_family() {
    let manifest = current_durable_format_manifest();

    assert_eq!(manifest.epoch(), StorageFormatEpoch::new(2).unwrap());
    assert_eq!(manifest.writer(), FormatWriter::new(2));
    assert_eq!(manifest.physical_layout_version(), REDB_LAYOUT_VERSION);
    assert_eq!(manifest.release(), env!("CARGO_PKG_VERSION"));
    assert_eq!(manifest.readable_storage_versions(), &[1, 2]);
    assert_eq!(manifest.writable_storage_versions(), &[2]);
    assert_eq!(manifest.readable_redb_layout_versions(), &[1]);
    assert_eq!(manifest.writable_redb_layout_versions(), &[1]);
    assert_eq!(manifest.readable_registry_versions(), &[2]);
    assert_eq!(manifest.writable_registry_versions(), &[2]);
    assert_eq!(manifest.readable_journal_frame_versions(), &[2, 3, 4, 5, 6]);
    assert_eq!(manifest.writable_journal_frame_versions(), &[5, 6]);
    assert_eq!(manifest.readable_journal_extent_versions(), &[3, 4]);
    assert_eq!(manifest.writable_journal_extent_versions(), &[4]);
    assert_eq!(manifest.readable_backup_versions(), &[1]);
    assert_eq!(manifest.writable_backup_versions(), &[1]);
    assert_eq!(manifest.readable_receipt_versions(), &[1, 2, 3, 4]);
    assert_eq!(manifest.writable_receipt_versions(), &[1, 2, 3, 4]);
    assert_eq!(
        manifest.readable_offline_maintenance_receipt_versions(),
        &[1, 2, 3, 4]
    );
    assert_eq!(
        manifest.writable_offline_maintenance_receipt_versions(),
        &[1, 2, 3, 4]
    );
    assert_eq!(
        manifest.readable_contract_migration_check_receipt_versions(),
        &[2]
    );
    assert_eq!(
        manifest.writable_contract_migration_check_receipt_versions(),
        &[2]
    );
    assert_eq!(manifest.readable_format_upgrade_receipt_versions(), &[1]);
    assert_eq!(manifest.writable_format_upgrade_receipt_versions(), &[1]);
    assert_eq!(manifest.readable_format_marker_versions(), &[1, 2]);
    assert_eq!(manifest.writable_format_marker_versions(), &[2]);
    assert_eq!(
        manifest.readable_records().len(),
        riffdb_proto::durable::READABLE_RECORD_SCHEMA_COUNT
    );
    assert_eq!(
        manifest.writable_records().len(),
        riffdb_proto::durable::WRITABLE_RECORD_SCHEMA_COUNT
    );
    assert_ne!(manifest.compatibility_fixture_digest().as_bytes(), &[0; 32]);
    assert_eq!(
        manifest.minimum_supported_source_release(),
        "0.2.5-epoch-2-predecessor"
    );
    assert_eq!(
        manifest.maximum_supported_source_release(),
        env!("CARGO_PKG_VERSION")
    );
    assert_eq!(
        manifest.release_edges()[0].source_release(),
        "0.2.5-epoch-2-predecessor"
    );
    assert_eq!(
        manifest.release_edges()[0].target_release(),
        env!("CARGO_PKG_VERSION")
    );
    assert!(!manifest.downgrade_supported());
}

#[test]
// req: AFC-002, AFC-013
fn preflight_is_closed_and_never_offers_force_ignore_or_reset() {
    let current = current_durable_format_manifest().identity();
    assert_eq!(
        preflight_durable_format(current),
        Ok(DurableFormatAction::OpenCurrent)
    );

    let compatible_predecessor = DurableFormatIdentity::new(
        AlphaFormatEpoch::new(2).unwrap(),
        DurableFormatWriter::new(0),
    );
    assert_eq!(
        preflight_durable_format(compatible_predecessor),
        Ok(DurableFormatAction::OnlineCompatibleAdvance)
    );

    let epoch_one = DurableFormatIdentity::new(
        AlphaFormatEpoch::new(1).unwrap(),
        DurableFormatWriter::new(5),
    );
    assert_eq!(
        preflight_durable_format(epoch_one),
        Ok(DurableFormatAction::OnlineEpochUpgrade {
            backup_required: false,
            downtime_required: false,
            next_command: SafeFormatCommand::OnlineUpgrade,
        })
    );

    let newer = DurableFormatIdentity::new(
        AlphaFormatEpoch::new(3).unwrap(),
        DurableFormatWriter::new(1),
    );
    let error = preflight_durable_format(newer).unwrap_err();
    assert_eq!(error.current(), newer);
    assert_eq!(error.binary(), current);
    assert_eq!(error.next_command(), SafeFormatCommand::UseMatchingBinary);
    assert!(!format!("{error:?} {error}").contains("force"));
    assert!(!format!("{error:?} {error}").contains("ignore"));
    assert!(!format!("{error:?} {error}").contains("reset"));
}

#[test]
// req: AFC-013
fn retained_marker_v2_is_fixed_checksummed_and_semver_decoupled() {
    let marker = current_durable_format_marker();
    let encoded = encode_durable_format_marker(marker);
    assert_eq!(encoded.len(), DURABLE_FORMAT_MARKER_BYTES);
    assert_eq!(decode_durable_format_marker(&encoded), Ok(marker));
    assert_eq!(
        preflight_durable_format_marker(marker),
        Ok(DurableFormatAction::OpenCurrent)
    );

    for end in 0..encoded.len() {
        assert!(decode_durable_format_marker(&encoded[..end]).is_err());
    }
    let mut corrupted = encoded;
    corrupted[24] ^= 1;
    assert_eq!(
        decode_durable_format_marker(&corrupted),
        Err(DurableFormatMarkerError::ChecksumMismatch)
    );

    let predecessor = DurableFormatMarker::new(
        marker.storage_epoch(),
        marker.physical_layout_version(),
        marker.min_reader_version(),
        FormatWriter::new(0),
    );
    assert_eq!(
        preflight_durable_format_marker(predecessor),
        Ok(DurableFormatAction::OnlineCompatibleAdvance)
    );
    assert_eq!(
        advanced_marker_for_manifest(predecessor, current_durable_format_manifest()),
        marker
    );
}

// req: STO-030, STO-032, REC-005
#[test]
fn same_epoch_writer_bounds_and_downgrade_refusal_remain_enforced() {
    let current = current_durable_format_manifest();
    let prior = DurableFormatIdentity::new(current.epoch(), DurableFormatWriter::new(0));
    assert_eq!(
        preflight_durable_format(prior),
        Ok(DurableFormatAction::OnlineCompatibleAdvance)
    );
    let future = DurableFormatIdentity::new(
        current.epoch(),
        DurableFormatWriter::new(current.writer().get() + 1),
    );
    assert!(preflight_durable_format(future).is_err());

    let future_writer_marker = DurableFormatMarker::new(
        current.epoch(),
        current.physical_layout_version(),
        current.min_reader_version(),
        DurableFormatWriter::new(current.writer().get() + 1),
    );
    assert_eq!(
        preflight_durable_format_marker(future_writer_marker),
        Err(DurableFormatMarkerError::ManifestMismatch)
    );
}

// req: AFC-001, AFC-002, REC-005, REC-006, REC-007
#[test]
fn retired_epoch_one_marker_v1_decodes_read_only_and_prescribes_epoch_upgrade() {
    let v1 = DurableFormatMarkerV1::new(
        DurableFormatIdentity::new(
            AlphaFormatEpoch::new(1).unwrap(),
            DurableFormatWriter::new(5),
        ),
        SchemaHash::from_bytes([0xa1; 32]),
        CompatibilityFixtureDigest::from_bytes([0x09; 32]),
    );
    let encoded = encode_durable_format_marker_v1(v1);
    assert_eq!(encoded.len(), DURABLE_FORMAT_MARKER_V1_BYTES);
    assert_eq!(decode_durable_format_marker_v1(&encoded), Ok(v1));
    assert_eq!(
        decode_durable_format_marker(&encoded),
        Err(DurableFormatMarkerError::Malformed)
    );
    assert_eq!(
        preflight_durable_format(v1.identity()),
        Ok(DurableFormatAction::OnlineEpochUpgrade {
            backup_required: false,
            downtime_required: false,
            next_command: SafeFormatCommand::OnlineUpgrade,
        })
    );
}
