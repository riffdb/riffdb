//! A frame naming a reserved catalog is a peer's format refusal (ADR-0399).
// req: AFC-013, REP-010
use super::*;

#[test]
fn follower_refuses_a_frame_whose_lineage_names_a_reserved_catalog() {
    let source = TestDatabasePath::new("reserved-catalog-frame");
    install_fixture(&source.0);
    let (ports, receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
    commit_command_fixture(&ports, &command_fixture_at(1));
    let follower = source.0.with_extension("follower.redb");
    let baseline = bootstrap(&ports, &follower);
    commit_command_fixture(&ports, &command_fixture_at(2));
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = pin
        .changelog_receipts_v3(baseline.lineage(), baseline.tail())
        .unwrap();
    let mut receipts = Vec::new();
    while let Some(receipt) = cursor.next_receipt().unwrap() {
        assert!(receipts.len() < 16);
        receipts.push(receipt);
    }
    drop(cursor);
    drop(pin);
    drop(receiver);
    drop(ports);

    let lineage = baseline.lineage();
    // A damaged V3 catalog field is corruption, not another release: only an
    // exact reserved identity is the format refusal. Resealing the footer as
    // a peer would still leaves bytes no catalog V3 writer produces.
    let genuine = ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch().get(),
            lineage.catalog_digest(),
            baseline.tail().history_hash(),
        )
        .unwrap(),
        receipts.clone(),
    )
    .unwrap()
    .encode()
    .unwrap();
    for reseal in [false, true] {
        use sha2::{Digest, Sha256};
        let mut damaged = genuine.clone();
        // Magic, version, database ID, incarnation and epoch precede it.
        damaged[42] ^= 1;
        if reseal {
            let end = damaged.len() - 48;
            let checksum: [u8; 32] = Sha256::digest(&damaged[..end]).into();
            let at = damaged.len() - 32;
            damaged[at..].copy_from_slice(&checksum);
        }
        let mut applier = open_follower(&follower);
        let refused = applier
            .apply_frame(&damaged)
            .expect_err("a damaged catalog field must be refused");
        assert_eq!(
            refused.kind(),
            StorageErrorKind::CorruptData,
            "reseal {reseal}"
        );
        drop(applier);
        assert_eq!(
            open_follower(&follower).journal_tail_history().unwrap(),
            baseline
        );
    }
    for reserved in [
        AuthoritativeStateCatalogV1.digest(),
        AuthoritativeStateCatalogV2.digest(),
    ] {
        // The same receipts, framed under a lineage that differs from the
        // follower's only in its catalog: another release's peer.
        let frame = ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                lineage.database_id(),
                lineage.history_incarnation(),
                lineage.leadership_epoch().get(),
                reserved,
                baseline.tail().history_hash(),
            )
            .unwrap(),
            receipts.clone(),
        )
        .unwrap()
        .encode()
        .unwrap();
        let mut applier = open_follower(&follower);
        let refused = applier
            .apply_frame(&frame)
            .expect_err("a reserved catalog frame must be refused");
        assert_eq!(refused.kind(), StorageErrorKind::IncompatibleFormat);
        assert_eq!(
            refused.remedy().map(|remedy| remedy.as_str()),
            Some("create_new_database")
        );
        drop(applier);
        assert_eq!(
            open_follower(&follower).journal_tail_history().unwrap(),
            baseline,
            "a refused frame applies nothing"
        );
    }
}
