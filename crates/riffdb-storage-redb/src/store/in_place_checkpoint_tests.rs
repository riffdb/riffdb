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
    // Each frame carries a large group of audits with distinct random IDs so
    // even under ADR-0435 V4 LZ4 compression each physical frame spans several
    // 4 KiB alignment units and the byte bound strictly overcounts `frames`.
    let distinct_audit = |ordinal: u64| {
        use riffdb_storage_api::{AuditPrincipalV1, ServiceAuditAppendIntentV1};
        use riffdb_types::{
            ActorId, ActorKind, CapabilityId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
            ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, Timestamp,
        };
        let mix = |seed: u64| -> [u8; 10] {
            let mut s = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut out = [0_u8; 10];
            for b in &mut out {
                s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = s;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                *b = (z ^ (z >> 31)) as u8;
            }
            out
        };
        let actor_bytes = mix(ordinal.wrapping_mul(17) + 3);
        let actor_hex: String = actor_bytes.iter().map(|b| format!("{b:02x}")).collect();
        ServiceAuditAppendIntentV1::new(
            RequestId::from_unix_milliseconds_and_random(29 + ordinal, mix(ordinal)).unwrap(),
            Timestamp::new(1_700_000_000 + i64::try_from(ordinal).unwrap(), 0).unwrap(),
            ServiceOperationV1::GetHealth,
            ServiceAuditPhaseV1::Denied,
            AuditPrincipalV1::new(
                ActorId::new(&actor_hex).unwrap(),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(
                    29 + ordinal,
                    mix(ordinal.wrapping_mul(31) + 7),
                )
                .unwrap(),
                std::num::NonZeroU64::MIN,
            ),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .unwrap()
    };
    let group = |from: u64| (from..from + 96).map(distinct_audit).collect::<Vec<_>>();
    let mut next = 1;
    for _ in 0..4 {
        let ServiceAuditGroupAppend::Submitted(fence) =
            ports.submit_service_audit_group(&group(next)).unwrap()
        else {
            panic!("the standard native writer must acknowledge through its journal");
        };
        assert_eq!(fence.wait().unwrap().len(), 96);
        next += 96;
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
    // A direct administration write drains the bounded suffix under the
    // lease.
    let direct = RedbOperationalPorts {
        shared: Arc::clone(&ports.shared),
    };
    direct.begin_write().unwrap().commit().unwrap();
    append_audits(&mut ports, next, 1);
    assert_eq!(extent_frames(&ports), frames + 1);
}

/// A frame whose extent must rotate waits for the in-flight checkpoint to
/// install off the writer lease only until its request deadline, then is
/// refused before durability as overload (`ADR-0420` decision 8): a held
/// checkpoint never holds the write past its deadline. Once the checkpoint
/// installs, writes are admitted again and nothing is fenced.
// req: TXN-042, REC-001
#[cfg(feature = "test-fixtures")]
#[test]
fn a_rotation_wait_ends_at_the_request_deadline() {
    use crate::hooks::RedbCheckpointTestPoint;
    use riffdb_storage_api::{
        StorageCapacityRefusal, WRITE_ADMISSION_REFUSAL_LEAD, WriteAdmissionWait,
    };

    type Begin = fn(&RedbOperationalPorts, &WriteAdmissionWait) -> Result<(), StorageError>;

    let (controller, schedule) = crate::RedbTestController::checkpoint_schedule();
    let (_scope, mut ports, _) =
        crate::changelog_v3_control_tests::fixture_with_controller(controller);
    append_audits(&mut ports, 1, 4);
    schedule.arm(RedbCheckpointTestPoint::BeforeMaterialization);
    {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        assert_eq!(
            ports
                .shared
                .start_async_checkpoint_for_direct_write()
                .unwrap(),
            journal_runtime::CheckpointStart::Started
        );
    }
    schedule.wait(RedbCheckpointTestPoint::BeforeMaterialization);
    // The next frame must rotate, which it cannot until the held checkpoint
    // installs.
    ports
        .shared
        .journal_runtime
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .reanchor_required = true;

    let refused = |begin: Begin| {
        let writer = RedbOperationalPorts {
            shared: Arc::clone(&ports.shared),
        };
        let (sender, receiver) = std::sync::mpsc::channel();
        let deadline =
            Instant::now() + WRITE_ADMISSION_REFUSAL_LEAD + std::time::Duration::from_millis(100);
        let thread = std::thread::spawn(move || {
            let result = begin(&writer, &WriteAdmissionWait::until(deadline));
            let _ = sender.send((
                result.map_err(|error| error.capacity_refusal()),
                Instant::now(),
            ));
        });
        // A watchdog, not synchronization: an unbounded wait never answers.
        let Ok((result, answered)) = receiver.recv_timeout(std::time::Duration::from_secs(20))
        else {
            schedule.release(RedbCheckpointTestPoint::BeforeMaterialization);
            thread.join().unwrap();
            panic!("the rotation wait outlived its request deadline");
        };
        thread.join().unwrap();
        assert_eq!(result, Err(Some(StorageCapacityRefusal::OverlayCeiling)));
        assert!(answered >= deadline - WRITE_ADMISSION_REFUSAL_LEAD);
    };
    refused(|ports, wait| ports.begin_deferred_epoch_within(wait).map(drop));
    refused(|ports, wait| {
        ports
            .begin_deferred_service_audit_write_within(wait)
            .map(drop)
    });

    // The released checkpoint installs; the rotation proceeds and writes are
    // admitted. The audit group write never waits on its own (the
    // coordinator holds it off the writer instead), so the test waits for
    // the checkpoint first.
    let completion = ports
        .shared
        .journal_checkpoint
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|checkpoint| checkpoint.completion.clone())
        .unwrap();
    schedule.release(RedbCheckpointTestPoint::BeforeMaterialization);
    completion.poll(true).unwrap().unwrap();
    append_audits(&mut ports, 5, 1);
    assert!(!ports.shared.write_fenced.load(Ordering::Acquire));
}

/// A direct write that waits for an in-flight checkpoint reports that wait
/// to the writer observer installed on its thread (`ADR-0420` decision 8):
/// a control-plane write, whose wait sits under the writer lease and no
/// request bounds, and a direct audit's own begin, whose wait is off the
/// lease. The sole command writer installs its observer on its thread, so its
/// intake keeps answering queued work during either wait. A thread with no
/// observer reports nothing.
// req: TXN-042, REC-001
#[cfg(feature = "test-fixtures")]
#[test]
fn a_direct_write_reports_its_checkpoint_wait_to_its_thread_writer() {
    use crate::hooks::RedbCheckpointTestPoint;
    use riffdb_storage_api::{WriteAdmissionObserver, observe_write_admission_on_this_thread};

    /// Sends every report the writer's intake would receive.
    struct Reporter(std::sync::Mutex<std::sync::mpsc::Sender<bool>>);

    impl WriteAdmissionObserver for Reporter {
        fn waiting(&self, waiting: bool) {
            let _ = self.0.lock().unwrap().send(waiting);
        }

        fn ended(&self) -> bool {
            false
        }
    }

    type Write = fn(&mut RedbOperationalPorts, u64) -> Result<(), StorageError>;

    let (controller, schedule) = crate::RedbTestController::checkpoint_schedule();
    let (_scope, mut ports, _) =
        crate::changelog_v3_control_tests::fixture_with_controller(controller);
    let mut next = 1;
    let writes: [(&str, Write); 2] = [
        ("control-plane write", |ports, _| {
            ports.begin_write()?.commit().map(drop)
        }),
        ("direct audit", |ports, ordinal| {
            ports.append_service_audit(&audit_intent(ordinal)).map(drop)
        }),
    ];
    for (name, write) in writes {
        // Journaled audits give the checkpoint something to materialize.
        append_audits(&mut ports, next, 4);
        let ordinal = next + 4;
        next += 5;
        schedule.arm(RedbCheckpointTestPoint::BeforeMaterialization);
        {
            let _lease = ports.shared.mutation_gate.acquire().unwrap();
            assert_eq!(
                ports
                    .shared
                    .start_async_checkpoint_for_direct_write()
                    .unwrap(),
                journal_runtime::CheckpointStart::Started
            );
        }
        schedule.wait(RedbCheckpointTestPoint::BeforeMaterialization);
        let (sender, reports) = std::sync::mpsc::channel();
        let mut writer = RedbOperationalPorts {
            shared: Arc::clone(&ports.shared),
        };
        let thread = std::thread::spawn(move || {
            let _observer = observe_write_admission_on_this_thread(Arc::new(Reporter(
                std::sync::Mutex::new(sender),
            )));
            write(&mut writer, ordinal)
        });
        // The write is held by the checkpoint and has said so; a watchdog
        // bounds the wait, it never orders it.
        let first = reports.recv_timeout(std::time::Duration::from_secs(20));
        schedule.release(RedbCheckpointTestPoint::BeforeMaterialization);
        thread.join().unwrap().unwrap();
        assert_eq!(first, Ok(true), "{name}: the held write reported its wait");
        let rest = reports.iter().collect::<Vec<_>>();
        assert_eq!(
            rest.last(),
            Some(&false),
            "{name}: the wait's end was reported"
        );
        assert!(!ports.shared.write_fenced.load(Ordering::Acquire));
    }

    // A thread with no observer: the same held wait reports to nobody, and
    // nothing installed on another thread observes it.
    append_audits(&mut ports, next, 4);
    schedule.arm(RedbCheckpointTestPoint::BeforeMaterialization);
    {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        assert_eq!(
            ports
                .shared
                .start_async_checkpoint_for_direct_write()
                .unwrap(),
            journal_runtime::CheckpointStart::Started
        );
    }
    schedule.wait(RedbCheckpointTestPoint::BeforeMaterialization);
    let (sender, reports) = std::sync::mpsc::channel();
    let _observer =
        observe_write_admission_on_this_thread(Arc::new(Reporter(std::sync::Mutex::new(sender))));
    let writer = RedbOperationalPorts {
        shared: Arc::clone(&ports.shared),
    };
    let thread = std::thread::spawn(move || writer.begin_write()?.commit().map(drop));
    schedule.release(RedbCheckpointTestPoint::BeforeMaterialization);
    thread.join().unwrap().unwrap();
    assert_eq!(reports.try_iter().count(), 0);
}
