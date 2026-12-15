//! Release-level durable-format safety tests (`ADR-0353`).

use riffdb_storage_api::{
    AlphaFormatEpoch, CompatibilityFixtureDigest, DURABLE_FORMAT_MARKER_BYTES,
    DURABLE_FORMAT_MARKER_V1_BYTES, DurableFormatAction, DurableFormatIdentity,
    DurableFormatMarker, DurableFormatMarkerError, DurableFormatMarkerV1,
    DurableFormatReaderVersion, DurableFormatWriter, FormatWriter, REDB_LAYOUT_VERSION,
    SafeFormatCommand, StorageFormatEpoch, current_durable_format_manifest,
    current_durable_format_marker, decode_durable_format_marker, decode_durable_format_marker_v1,
    encode_durable_format_marker, encode_durable_format_marker_v1, preflight_durable_format,
    preflight_durable_format_marker,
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
    // ADR-0399 decision 2: only the exact release marker opens; any other
    // reader requirement is another release's marker.
    assert_eq!(
        preflight_durable_format_marker(future_reader),
        Err(DurableFormatMarkerError::ManifestMismatch)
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
    assert_eq!(manifest.writer(), FormatWriter::new(10));
    assert_eq!(manifest.min_reader_version().get(), 10);
    assert_eq!(manifest.physical_layout_version(), REDB_LAYOUT_VERSION);
    assert_eq!(manifest.release(), env!("CARGO_PKG_VERSION"));
    assert_eq!(manifest.readable_storage_versions(), &[1, 2]);
    assert_eq!(manifest.writable_storage_versions(), &[2]);
    assert_eq!(manifest.readable_redb_layout_versions(), &[1]);
    assert_eq!(manifest.writable_redb_layout_versions(), &[1]);
    assert_eq!(manifest.readable_registry_versions(), &[2]);
    assert_eq!(manifest.writable_registry_versions(), &[2]);
    assert_eq!(
        manifest.readable_journal_frame_versions(),
        &[2, 3, 4, 5, 6, 7, 8]
    );
    assert_eq!(manifest.writable_journal_frame_versions(), &[5, 6, 7, 8]);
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
    // ADR-0399 decision 5: this release opens only its own stores, so it
    // supports no earlier source release and names no release edge.
    assert_eq!(
        manifest.minimum_supported_source_release(),
        env!("CARGO_PKG_VERSION")
    );
    assert_eq!(
        manifest.maximum_supported_source_release(),
        env!("CARGO_PKG_VERSION")
    );
    assert!(manifest.release_edges().is_empty());
    assert!(!manifest.downgrade_supported());
}

#[test]
// req: AFC-002, AFC-013, CVT-012
fn preflight_is_closed_and_never_offers_force_ignore_or_reset() {
    let current = current_durable_format_manifest().identity();
    assert_eq!(
        preflight_durable_format(current),
        Ok(DurableFormatAction::OpenCurrent)
    );

    // ADR-0399 decision 2: every other identity, older or newer, is the one
    // typed unsupported-format refusal. An earlier identity's only action is
    // a new database; a newer one names the newer release (ADR-0401).
    for (other, newer) in [
        (
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(2).unwrap(),
                DurableFormatWriter::new(0),
            ),
            false,
        ),
        (
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(2).unwrap(),
                DurableFormatWriter::new(2),
            ),
            false,
        ),
        (
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(1).unwrap(),
                DurableFormatWriter::new(5),
            ),
            false,
        ),
        (
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(3).unwrap(),
                DurableFormatWriter::new(1),
            ),
            true,
        ),
    ] {
        let error = preflight_durable_format(other).unwrap_err();
        assert_eq!(error.current(), other);
        assert_eq!(error.binary(), current);
        let (command, action) = if newer {
            (
                SafeFormatCommand::UseNewerRelease,
                "action=use_newer_release",
            )
        } else {
            (
                SafeFormatCommand::CreateNewDatabase,
                "action=create_new_database",
            )
        };
        assert_eq!(error.next_command(), command);
        let rendered = format!("{error:?} {error}");
        assert!(rendered.contains("unsupported_format"), "{rendered}");
        assert!(rendered.contains(action), "{rendered}");
        if newer {
            assert!(!rendered.contains("create"), "{rendered}");
        }
        for forbidden in ["force", "ignore", "reset", "upgrade"] {
            assert!(!rendered.contains(forbidden), "{rendered}");
        }
    }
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

    // An earlier release's marker is not advanced; it is refused.
    let predecessor = DurableFormatMarker::new(
        marker.storage_epoch(),
        marker.physical_layout_version(),
        marker.min_reader_version(),
        FormatWriter::new(0),
    );
    assert_eq!(
        preflight_durable_format_marker(predecessor),
        Err(DurableFormatMarkerError::ManifestMismatch)
    );
}

// req: STO-030, STO-032, REC-005
#[test]
fn same_epoch_writer_bounds_and_downgrade_refusal_remain_enforced() {
    let current = current_durable_format_manifest();
    let prior = DurableFormatIdentity::new(current.epoch(), DurableFormatWriter::new(0));
    assert_eq!(
        preflight_durable_format(prior).unwrap_err().next_command(),
        SafeFormatCommand::CreateNewDatabase
    );
    let future = DurableFormatIdentity::new(
        current.epoch(),
        DurableFormatWriter::new(current.writer().get() + 1),
    );
    assert_eq!(
        preflight_durable_format(future).unwrap_err().next_command(),
        SafeFormatCommand::UseNewerRelease
    );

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
fn retired_epoch_one_marker_v1_decodes_read_only_and_is_refused() {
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
        preflight_durable_format(v1.identity())
            .unwrap_err()
            .next_command(),
        SafeFormatCommand::CreateNewDatabase
    );
}
