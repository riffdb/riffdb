//! ADR-0417: every checkpoint materializes in place and the journal rotates
//! only when its extent is full.
// req: STO-032, REC-001, REC-002
use super::*;
use crate::journal::JournalTable;
use riffdb_storage_api::{ServiceAuditAppendRepository, ServiceAuditGroupAppend};

fn audit_intent(ordinal: u64) -> riffdb_storage_api::ServiceAuditAppendIntentV1 {
    use riffdb_storage_api::{AuditPrincipalV1, ServiceAuditAppendIntentV1};
    use riffdb_types::{
        ActorId, ActorKind, CapabilityId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
        ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, Timestamp,
    };
    ServiceAuditAppendIntentV1::new(
        RequestId::from_unix_milliseconds_and_random(29 + ordinal, [0x61; 10]).unwrap(),
        Timestamp::new(1700000000, 0).unwrap(),
        ServiceOperationV1::GetHealth,
        ServiceAuditPhaseV1::Denied,
        AuditPrincipalV1::new(
            ActorId::new("in-place-fixture").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(29, [0x62; 10]).unwrap(),
            std::num::NonZeroU64::MIN,
        ),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::None,
    )
    .unwrap()
}

fn append_audits(ports: &mut RedbOperationalPorts, from: u64, count: u64) {
    for ordinal in from..from + count {
        let ServiceAuditGroupAppend::Submitted(fence) = ports
            .submit_service_audit_group(&[audit_intent(ordinal)])
            .unwrap()
        else {
            panic!("the standard native writer must acknowledge through its journal");
        };
        assert_eq!(fence.wait().unwrap().len(), 1);
    }
}

fn active_generation(ports: &RedbOperationalPorts) -> Option<u64> {
    crate::journal::extent_generation_with_media(
        ports.shared.journal_media.as_ref(),
        &crate::journal::journal_path(&ports.shared.path),
    )
    .unwrap()
}

/// Starts one checkpoint under the writer lease, waits for it off the lease,
/// and installs it.
fn checkpoint(ports: &RedbOperationalPorts, rotate: bool) {
    let lease = ports.shared.mutation_gate.acquire().unwrap();
    let started = if rotate {
        ports.shared.start_forced_rotation_for_test()
    } else {
        ports.shared.start_async_checkpoint_for_direct_write()
    };
    assert_eq!(started.unwrap(), journal_runtime::CheckpointStart::Started);
    let completion = ports
        .shared
        .journal_checkpoint
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|checkpoint| checkpoint.completion.clone())
        .unwrap();
    drop(lease);
    completion.poll(true).unwrap().unwrap();
    let lease = ports.shared.mutation_gate.acquire().unwrap();
    ports.shared.poll_async_checkpoint_locked(false).unwrap();
    drop(lease);
    assert!(ports.shared.journal_checkpoint.lock().unwrap().is_none());
    ports.shared.join_journal_sealer();
}

/// What a checkpoint leaves in redb: the committed tails, every audit row
/// and the retained receipt history.
/// The commit and administration tails, the audit rows, the validated
/// retained history, and every history receipt row, each of which carries
/// its source-continuation footprint.
type RedbContents = (
    Option<CommitSequence>,
    Option<AdministrationSequence>,
    Vec<(Box<[u8]>, Box<[u8]>)>,
    riffdb_storage_api::ChangelogHistoryStateV3,
    Vec<(Vec<u8>, Vec<u8>)>,
);

fn redb_contents(ports: &RedbOperationalPorts) -> RedbContents {
    let root = ports.shared.capture_checkpoint_root().unwrap();
    let audits = RedbReadAccess::Durable(root.clone())
        .read_range_to(JournalTable::Audit, &[], None, 4096)
        .unwrap();
    (
        read_commit_tail(&root).unwrap(),
        read_administration_tail(&root).unwrap(),
        audits,
        crate::changelog_v3_roots::validate_retained_history(&root)
            .unwrap()
            .unwrap(),
        history_receipts(&root),
    )
}

fn history_receipts(root: &redb::ReadTransaction) -> Vec<(Vec<u8>, Vec<u8>)> {
    use redb::ReadableTable;
    let table = root
        .open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap();
    let rows = table
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value().to_vec(), value.value().to_vec())
        })
        .take(4096)
        .collect::<Vec<_>>();
    assert!(rows.len() < 4096, "history receipts exceed the test bound");
    rows
}

// req: STO-032, REC-001, REC-002
#[test]
fn in_place_and_rotating_checkpoints_leave_identical_redb_contents() {
    let (_in_place_scope, mut in_place, _) = crate::changelog_v3_control_tests::fixture();
    let (_rotating_scope, mut rotating, _) = crate::changelog_v3_control_tests::fixture();
    append_audits(&mut in_place, 1, 300);
    append_audits(&mut rotating, 1, 300);
    let generation = active_generation(&in_place);

    checkpoint(&in_place, false);
    checkpoint(&rotating, true);

    // The in-place checkpoint kept its extent and anchored it at the cut; the
    // rotating one moved to a new extent and sealed the old one.
    assert_eq!(active_generation(&in_place), generation);
    assert_ne!(active_generation(&rotating), generation);
    assert!(
        !crate::journal::sealed_journal_path(&in_place.shared.path, generation.unwrap()).exists()
    );
    assert!(
        crate::journal::sealed_journal_path(&rotating.shared.path, generation.unwrap()).is_file()
    );
    let in_place_contents = redb_contents(&in_place);
    assert_eq!(in_place_contents.2.len(), 300 + 1);
    assert!(!in_place_contents.4.is_empty());
    assert_eq!(in_place_contents, redb_contents(&rotating));

    // Both keep appending and checkpointing to the same contents.
    append_audits(&mut in_place, 301, 40);
    append_audits(&mut rotating, 301, 40);
    checkpoint(&in_place, false);
    checkpoint(&rotating, false);
    // Later frames carry the source epoch of the extent each store wrote
    // them in, so their receipts differ after a rotation by design; the
    // receipts of the frames both checkpointed stay identical.
    let (left, right) = (redb_contents(&in_place), redb_contents(&rotating));
    assert_eq!(
        (&left.0, &left.1, &left.2, &left.3),
        (&right.0, &right.1, &right.2, &right.3)
    );
    let checkpointed = in_place_contents.4.len();
    assert_eq!(left.4[..checkpointed], right.4[..checkpointed]);
    assert_eq!(left.4[..checkpointed], in_place_contents.4[..]);
    // Past the first checkpoint both stores hold receipt rows under the same
    // keys, as many as before the source epochs diverged: only the epoch
    // inside each later receipt differs.
    assert!(
        left.4.len() > checkpointed,
        "the second checkpoint added receipts"
    );
    assert_eq!(left.4.len(), right.4.len());
    let keys =
        |rows: &[(Vec<u8>, Vec<u8>)]| rows.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
    assert_eq!(
        keys(&left.4[checkpointed..]),
        keys(&right.4[checkpointed..])
    );
}

// req: STO-032, REC-001
#[test]
fn a_store_without_v3_recovery_roots_fences_an_in_place_checkpoint() {
    let (_scope, mut ports, _) = crate::changelog_v3_control_tests::fixture();
    append_audits(&mut ports, 1, 4);
    ports
        .shared
        .journal_runtime
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .changelog_history = None;
    let lease = ports.shared.mutation_gate.acquire().unwrap();
    let refused = ports.shared.start_async_checkpoint_for_direct_write();
    drop(lease);
    assert_eq!(
        refused.unwrap_err().kind(),
        StorageErrorKind::InvariantViolation
    );
    assert!(ports.shared.write_fenced.load(Ordering::Acquire));
    assert!(ports.shared.journal_checkpoint.lock().unwrap().is_none());
}

/// The consumer variant of the real-daemon
/// `sustained_outbox_delivery_never_rotates_the_journal`, at the storage
/// boundary: the consumer transition takes the same attributed-write
/// admission and drain as the outbox one, so a daemon would add only a
/// client-paced acknowledgement loop.
// req: STO-032, REC-001, REC-002
#[test]
fn sustained_consumer_delivery_never_rotates_the_journal() {
    // Each round grows the suffix past the 256-transition source bound with
    // ordered (journaled) writes, then admits one event-consumer transition,
    // which checkpoints the oversized suffix in place, waiting off the lease,
    // and never rotates.
    let (_scope, mut ports, _) = crate::changelog_v3_control_tests::fixture();
    append_audits(&mut ports, 1, 1);
    let generation = active_generation(&ports);
    assert!(generation.is_some());
    let mut next = 2;
    for _ in 0..4 {
        append_audits(&mut ports, next, 300);
        next += 300;
        let consumer = RedbOperationalPorts {
            shared: Arc::clone(&ports.shared),
        };
        consumer
            .begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition,
            )
            .unwrap()
            .abort()
            .unwrap();
        assert_eq!(active_generation(&ports), generation);
        assert!(!crate::journal::checkpoint_journal_path(&ports.shared.path).exists());
        assert!(!crate::journal::spare_journal_path(&ports.shared.path).exists());
    }
    ports.shared.join_journal_sealer();
    assert!(!crate::journal::sealed_journal_path(&ports.shared.path, generation.unwrap()).exists());
    assert_eq!(redb_contents(&ports).2.len(), 1201 + 1);
}

fn extent_frames(ports: &RedbOperationalPorts) -> usize {
    ports
        .shared
        .journal_runtime()
        .unwrap()
        .as_ref()
        .unwrap()
        .extent_frames
}

/// ADR-0417 Amendment 1 item 2: an in-lease drain keeps the active extent's
/// frame count, as an in-place checkpoint does. Only frames already in an
/// extent the store opens are bounded by their bytes.
// req: STO-032
#[test]
fn an_in_lease_drain_keeps_the_extent_frame_count() {
    let (_scope, mut ports, _) = crate::changelog_v3_control_tests::fixture();
    // Each frame carries a group of audits, several alignment units long, so
    // the byte bound would overcount it.
    let group = |from: u64| (from..from + 48).map(audit_intent).collect::<Vec<_>>();
    let mut next = 1;
    for _ in 0..4 {
        let ServiceAuditGroupAppend::Submitted(fence) =
            ports.submit_service_audit_group(&group(next)).unwrap()
        else {
            panic!("the standard native writer must acknowledge through its journal");
        };
        assert_eq!(fence.wait().unwrap().len(), 48);
        next += 48;
    }
    let frames = extent_frames(&ports);
    let used = ports
        .shared
        .journal_runtime()
        .unwrap()
        .as_ref()
        .unwrap()
        .suffix_physical_bytes;
    assert!(frames < crate::journal::extent_frames_upper_bound(used));
    // An outbox transition drains the bounded suffix under the lease.
    let outbox = RedbOperationalPorts {
        shared: Arc::clone(&ports.shared),
    };
    outbox
        .begin_attributed_write(riffdb_storage_api::ChangelogAttributionV3::OutboxTransition)
        .unwrap()
        .commit()
        .unwrap();
    append_audits(&mut ports, next, 1);
    assert_eq!(extent_frames(&ports), frames + 1);
}
