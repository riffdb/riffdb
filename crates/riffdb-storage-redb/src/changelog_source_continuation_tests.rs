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
}
