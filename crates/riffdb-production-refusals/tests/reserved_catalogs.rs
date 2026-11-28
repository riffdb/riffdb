// req: AFC-013, VER-007
//! A store, stream or record naming the reserved catalog V1 or V2 is refused
//! by the shipped build (ADR-0399). These tests hold only when
//! `riffdb-storage-api` is built without `test-fixtures`; see the crate docs.

use riffdb_proto::storage::v1::StoredChangelogHistoryStateV3;
use riffdb_storage_api::{
    AuthoritativeStateCatalogV1, AuthoritativeStateCatalogV2, AuthoritativeStateCatalogV3,
    ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ChangelogTransactionSequence, DurableCodecErrorKind, LeadershipEpochV1,
    decode_changelog_history_state_v3, encode_changelog_history_state_v3,
    is_reserved_catalog_identity,
};
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId, DualFrontier};

/// Set by `scripts/check-production-refusals`: a build that still carries the
/// frozen decoders is then a failure, not a deferral.
const REQUIRE: &str = "RIFFDB_REQUIRE_PRODUCTION_FEATURES";

fn lineage(catalog: [u8; 32]) -> Option<ChangelogLineageV3> {
    ChangelogLineageV3::new_with_catalog(
        DatabaseId::from_bytes([
            0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x01, 0x80, 0x02, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x03,
        ])
        .expect("valid UUIDv7"),
        1,
        LeadershipEpochV1::new(1).expect("epoch"),
        catalog,
    )
    .ok()
}

/// True when this build is the production set. The shipped constructor
/// admits only catalog V3; a `test-fixtures` build also admits catalog V1 to
/// rebuild frozen vectors, which is the observable difference.
fn production_build() -> bool {
    let production = lineage(AuthoritativeStateCatalogV1.digest()).is_none();
    if !production {
        assert!(
            std::env::var_os(REQUIRE).is_none(),
            "{REQUIRE} is set but riffdb-storage-api was built with test-fixtures"
        );
        eprintln!(
            "test-fixtures is unified into this build; scripts/check-production-refusals runs it alone"
        );
    }
    production
}

fn point(sequence: u64) -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(sequence).expect("sequence"),
        [u8::try_from(sequence).expect("small sequence"); 32],
        DualFrontier::new(
            CommitSequence::new(sequence),
            AdministrationSequence::new(0),
        ),
    )
}

/// A canonical, checksummed stored history root naming `catalog`.
fn stored_history(catalog: [u8; 32]) -> Vec<u8> {
    let v3 = lineage(AuthoritativeStateCatalogV3.digest()).expect("catalog V3 lineage");
    let state =
        ChangelogHistoryStateV3::new(v3, point(1), point(3), point(2), v3.leadership_epoch())
            .expect("roots");
    let encoded = encode_changelog_history_state_v3(state).expect("encode");
    let mut wire: StoredChangelogHistoryStateV3 =
        riffdb_proto::durable::decode_readable_message(encoded.as_bytes()).expect("wire");
    wire.catalog_digest = catalog.to_vec();
    riffdb_proto::durable::encode_current_message(&wire).expect("reseal envelope")
}

// req: AFC-013
#[test]
fn a_stored_history_root_naming_a_reserved_catalog_is_corrupt_data() {
    if !production_build() {
        return;
    }
    let current = stored_history(AuthoritativeStateCatalogV3.digest());
    let decoded = decode_changelog_history_state_v3(&current).expect("catalog V3 decodes");
    assert_eq!(
        decoded.value().lineage().catalog_digest(),
        AuthoritativeStateCatalogV3.digest()
    );
    // A store this binary opened was created under catalog V3, so a stored
    // root naming another catalog is damage, never another release's format.
    for catalog in [
        AuthoritativeStateCatalogV1.digest(),
        AuthoritativeStateCatalogV2.digest(),
        [0xA5; 32],
    ] {
        let error = decode_changelog_history_state_v3(&stored_history(catalog))
            .expect_err("a stored non-V3 lineage is refused");
        assert_eq!(error.kind(), DurableCodecErrorKind::CorruptData);
    }
}

// req: AFC-013, VER-007
#[test]
fn the_shipped_build_admits_only_catalog_v3_and_names_both_reserved_identities() {
    if !production_build() {
        return;
    }
    assert!(lineage(AuthoritativeStateCatalogV2.digest()).is_none());
    assert!(lineage(AuthoritativeStateCatalogV3.digest()).is_some());
    assert!(is_reserved_catalog_identity(
        AuthoritativeStateCatalogV1.digest()
    ));
    assert!(is_reserved_catalog_identity(
        AuthoritativeStateCatalogV2.digest()
    ));
    assert!(!is_reserved_catalog_identity(
        AuthoritativeStateCatalogV3.digest()
    ));

    let hex = include_str!(
        "../../../fixtures/replication/changelog-frame-v3-catalog-v3-promotion-retirement.hex"
    )
    .trim();
    let frame: Vec<u8> = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).expect("hex"), 16).expect("hex"))
        .collect();
    assert!(ChangelogFrameV3::decode(&frame).is_ok());
    assert!(!ChangelogFrameV3::declares_reserved_catalog(&frame));
    for catalog in [
        AuthoritativeStateCatalogV1.digest(),
        AuthoritativeStateCatalogV2.digest(),
    ] {
        let mut relabelled = frame.clone();
        // Magic, version, database ID, incarnation and epoch precede the catalog.
        relabelled[42..74].copy_from_slice(&catalog);
        assert!(ChangelogFrameV3::declares_reserved_catalog(&relabelled));
        assert!(ChangelogFrameV3::decode(&relabelled).is_err());
    }
}
