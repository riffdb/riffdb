// req: REP-005, REC-001
use super::*;

struct AdmissionReader(Option<riffdb_storage_api::ReplicationPrimaryAdmissionV1>);
impl riffdb_storage_api::ReplicationPrimaryAdmissionReadPort for AdmissionReader {
    fn read_replication_primary_admission(
        &self,
    ) -> Result<riffdb_storage_api::ReplicationPrimaryAdmissionV1, StorageError> {
        self.0
            .clone()
            .ok_or_else(|| StorageError::new(StorageErrorKind::CorruptData, None))
    }
}

fn retained_fence() -> riffdb_storage_api::ReplicationPrimaryAdmissionV1 {
    use riffdb_storage_api::{
        ChangelogHistoryPointV3, ChangelogTransactionSequence, ReplicationPrimaryAdmissionV1,
        StoredPrimaryFenceAdministrationV1,
    };
    use riffdb_types::{
        DatabaseId, DualFrontier, LeadershipEpochV1, ReplicationFenceOperationId,
        ReplicationFollowerAuditTargetV1, ReplicationSourceHoldIdV1,
    };
    let input = checked_input(0xb5);
    ReplicationPrimaryAdmissionV1::fenced(
        StoredPrimaryFenceAdministrationV1::new(
            AdministrationSequence::new(3).unwrap(),
            fixed_timestamp(),
            ReplicationFenceOperationId::from_bytes(uuid_bytes(0xb6)).unwrap(),
            input.request_id,
            AuditPrincipalV1::new(
                input.principal_id,
                input.actor_kind,
                input.capability_id,
                input.capability_revision,
            ),
            None,
            ReplicationFollowerAuditTargetV1::new(
                DatabaseId::from_bytes(uuid_bytes(0xb7)).unwrap(),
                2,
                LeadershipEpochV1::new(3).unwrap(),
                ReplicationSourceHoldIdV1::new([0xb8; 16]).unwrap(),
            )
            .unwrap(),
            ChangelogTransactionSequence::new(4).unwrap(),
            ChangelogHistoryPointV3::new(
                ChangelogTransactionSequence::new(9).unwrap(),
                [0xb9; 32],
                DualFrontier::new(None, AdministrationSequence::new(2)),
            ),
        )
        .unwrap(),
    )
}

#[test]
fn startup_primary_admission_seeds_refusal_before_exposing_executors_but_keeps_audit() {
    let fenced = retained_fence();
    for admission in [
        riffdb_storage_api::ReplicationPrimaryAdmissionV1::active(fenced.lineage()).unwrap(),
        fenced,
    ] {
        let is_fenced = admission.fence().is_some();
        let primary =
            PrimaryAdmissionGate::from_repository(&AdmissionReader(Some(admission))).unwrap();
        let probe = Probe::new();
        let repository = RecordingRepository::appending(probe.clone());
        let clock = TestClock::fixed(fixed_timestamp());
        let running = RunningCommandCoordinator::spawn_with_operations(
            capacity(3),
            false,
            primary,
            Arc::new(DiscardApplicationCommitNotifications),
            Arc::new(NoopCommitTelemetry),
            move |_| Box::new(AuditOnlyCoordinatorOperations { repository, clock }),
        )
        .unwrap();
        let command = running.command_executor();
        let reserved = command.try_reserve_capacity().unwrap();
        let submission = reserved.begin_submission();
        if is_fenced {
            assert!(matches!(
                submission,
                Err(CommandExecutionAdmissionError::PrimaryFenced)
            ));
            assert!(matches!(
                block_on(running.control_plane_executor().reserve_capacity())
                    .unwrap()
                    .submit_replication_maintenance(),
                Err(ControlPlaneExecutionAdmissionError::PrimaryFenced)
            ));
        } else {
            drop(submission.unwrap());
        }
        drop(reserved);
        let audit = running.administration_audit_executor();
        block_on(
            block_on(audit.reserve_capacity())
                .unwrap()
                .submit(input(0xba))
                .unwrap()
                .completion(),
        )
        .unwrap();
        assert_eq!(probe.calls.load(Ordering::Acquire), 1);
        assert_eq!(
            command.lifecycle_state(),
            CoordinatorLifecycleState::Accepting
        );
        running.shutdown().unwrap();
    }
}

#[test]
fn startup_primary_admission_read_failure_never_defaults_to_active() {
    assert!(PrimaryAdmissionGate::from_repository(&AdmissionReader(None)).is_err());
}

#[test]
fn primary_pause_and_fence_refuse_authority_without_closing_required_audit() {
    let probe = Probe::new();
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(probe.clone()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let audit = running.administration_audit_executor();
    let command = running.command_executor();
    let control = running.control_plane_executor();
    let held_command = command.try_reserve_capacity().unwrap();
    let held_control = block_on(control.reserve_capacity()).unwrap();
    let pause = command.submission_gate.primary.pause().unwrap();
    assert!(matches!(
        held_command.begin_submission(),
        Err(CommandExecutionAdmissionError::Draining)
    ));
    assert!(matches!(
        held_control.submit_replication_maintenance(),
        Err(ControlPlaneExecutionAdmissionError::Draining)
    ));
    block_on(
        block_on(audit.reserve_capacity())
            .unwrap()
            .submit(input(0xb1))
            .unwrap()
            .completion(),
    )
    .unwrap();
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    // Simulate only the coordinator's checked durable-outcome handoff. This test
    // proves scheduling/audit separation, not storage activation or fence proof.
    block_on(pause.drain()).finish_fenced();
    assert!(matches!(
        held_command.begin_submission(),
        Err(CommandExecutionAdmissionError::PrimaryFenced)
    ));
    assert!(matches!(
        block_on(control.reserve_capacity())
            .unwrap()
            .submit_replication_maintenance(),
        Err(ControlPlaneExecutionAdmissionError::PrimaryFenced)
    ));
    // Capacity remains available so the shared service can authenticate and
    // durably audit a denial before returning the typed fencing refusal.
    drop(command.try_reserve_capacity().unwrap());
    block_on(
        block_on(audit.reserve_capacity())
            .unwrap()
            .submit(input(0xb2))
            .unwrap()
            .completion(),
    )
    .unwrap();
    assert_eq!(probe.calls.load(Ordering::Acquire), 2);
    // The closed bootstrap terminal lane also retains its audit-only capability.
    drop(
        block_on(control.reserve_capacity())
            .unwrap()
            .into_audit_submission()
            .unwrap(),
    );
    assert_eq!(
        command.lifecycle_state(),
        CoordinatorLifecycleState::Accepting
    );
    assert_eq!(
        control.lifecycle_state(),
        CoordinatorLifecycleState::Accepting
    );
    drop(held_command);
    running.shutdown().unwrap();
}

#[test]
fn reserved_capacity_is_not_admitted_work_and_cancelled_pause_restores_submission() {
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(2),
        RecordingRepository::appending(Probe::new()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let command = running.command_executor();
    let reserved = command.try_reserve_capacity().unwrap();
    let admitted = reserved.begin_submission().unwrap();
    let mut draining = Box::pin(command.submission_gate.primary.pause().unwrap().drain());
    assert!(poll_once(draining.as_mut()).is_pending());
    drop(admitted);
    let Poll::Ready(drained) = poll_once(draining.as_mut()) else {
        panic!("last submission drained");
    };
    // The older capacity permit remains reserved but grants no queued work and
    // does not keep the pause waiting once its synchronous submission was dropped.
    drop(drained);
    drop(reserved.begin_submission().unwrap());
    drop(reserved);
    running.shutdown().unwrap();
}

#[test]
fn primary_fence_cancelled_before_enqueue_releases_only_its_pause() {
    use crate::control_plane::primary_fence::tests as fence;
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(Probe::new()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let control = running.control_plane_executor();
    let command = running.command_executor();
    let primary = Arc::clone(&command.submission_gate.primary);
    let prior_sender = primary.begin().unwrap();
    let permit = block_on(control.reserve_capacity()).unwrap();
    let fixture = fence::fixture();
    let mut attempt =
        Box::pin(permit.submit_primary_fence(fence::preparation(&fixture, fence::request(12))));
    assert!(poll_once(attempt.as_mut()).is_pending());
    assert!(matches!(
        primary.begin(),
        Err(PrimaryAdmissionRefusal::Draining)
    ));
    drop(attempt);
    drop(
        primary
            .begin()
            .expect("cancelled unsent fence releases pause"),
    );
    drop(prior_sender);
    running.shutdown().unwrap();
}

#[test]
fn primary_fence_shutdown_during_sender_drain_refuses_enqueue_and_releases_pause() {
    use crate::control_plane::primary_fence::tests as fence;
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(Probe::new()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let control = running.control_plane_executor();
    let primary = Arc::clone(&control.submission_gate.primary);
    let prior_sender = primary.begin().unwrap();
    let permit = block_on(control.reserve_capacity()).unwrap();
    let fixture = fence::fixture();
    let mut attempt =
        Box::pin(permit.submit_primary_fence(fence::preparation(&fixture, fence::request(12))));
    assert!(poll_once(attempt.as_mut()).is_pending());
    // Exact close edge of shutdown, before accepted senders drain.
    control.submission_gate.close();
    drop(prior_sender);
    assert!(block_on(attempt).is_err());
    drop(primary.begin().expect("no durable fence was enqueued"));
    running.shutdown().unwrap();
}

/// ADR-0387 decision 5: once the control plane's admission is bound, the
/// writer admits every mutation only while it admits, whoever submits it.
/// An audit, which the primary fence keeps, is refused before storage while
/// admission is closed and appended once it opens; the ADR-0403 epoch step
/// reaches its own check while admission is closed.
// req: CPC-027
#[test]
fn a_bound_control_admission_refuses_every_mutation_while_closed() {
    use crate::{AdmissionAuthorityCell, AuthorityInstant, ControlAdmission, ControlVoteCell};
    use riffdb_types::LeadershipEpochV1;
    let epoch = |value| LeadershipEpochV1::new(value).unwrap();
    let probe = Probe::new();
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(probe.clone()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    assert!(
        running.administration_audit_executor().admits_audits(),
        "with no admission bound, audits are admitted"
    );
    let cell = Arc::new(AdmissionAuthorityCell::closed());
    let writer = cell.try_claim_writer().unwrap();
    let vote = Arc::new(ControlVoteCell::new());
    let admission = Arc::new(ControlAdmission::new(
        Arc::clone(&cell),
        Arc::clone(&vote),
        Arc::new(crate::MonotonicLeaseClock::new()),
        Some(epoch(4)),
    ));
    assert!(running.bind_control_admission(Arc::clone(&admission)));
    assert!(
        !running.bind_control_admission(Arc::clone(&admission)),
        "bound once"
    );
    let audit = running.administration_audit_executor();
    let append = |byte| {
        block_on(
            block_on(audit.reserve_capacity())
                .unwrap()
                .submit(input(byte))
                .unwrap()
                .completion(),
        )
    };
    // Closed: refused before storage, nothing written, and retryable. A
    // denied request's only durable record is such an audit, so a closed node
    // writes nothing for a denial and answers it as unavailable.
    // The handle answers what the writer would: a caller refuses an audited
    // request before its audit while this is false.
    assert!(!audit.admits_audits());
    let refused = append(0xc1).unwrap_err();
    assert!(refused.is_transient_storage_unavailable(), "{refused:?}");
    // Typed apart from broken storage, so the service never counts it as an
    // audit failure (ADR-0387 Amendment 1 item 4).
    assert_eq!(
        refused,
        crate::AdministrationAuditExecutionError::ControlAdmissionClosed
    );
    assert_eq!(probe.calls.load(Ordering::Acquire), 0);
    // The step is checked by its own rule while admission is closed.
    let step = riffdb_storage_api::EpochStepRequestV1 {
        to_epoch: epoch(5),
        history_incarnation: 1,
        anchor_sequence: riffdb_storage_api::ChangelogTransactionSequence::new(1).unwrap(),
        anchor_hash: [0; 32],
        designation_digest: [0; 32],
    };
    let stepped = block_on(
        block_on(running.control_plane_executor().reserve_capacity())
            .unwrap()
            .submit_epoch_step(step, Arc::clone(&admission))
            .unwrap()
            .completion(),
    );
    assert_eq!(
        stepped,
        Ok(riffdb_storage_api::EpochStepOutcomeV1::Refused(
            riffdb_storage_api::EpochStepRefusalV1::NotDesignated
        ))
    );
    // Open at the store's epoch: admitted.
    vote.publish(epoch(4));
    writer.open(epoch(4), AuthorityInstant::UNBOUNDED);
    assert!(audit.admits_audits());
    append(0xc2).unwrap();
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    // The vote moves on: closed again.
    vote.publish(epoch(5));
    assert!(!audit.admits_audits());
    assert!(append(0xc3).unwrap_err().is_transient_storage_unavailable());
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    running.shutdown().unwrap();
}

/// With a control admission bound and open, a fenced primary still refuses
/// its commands and control work as fenced, and still durably audits each
/// denial: the bound gate adds the control plane's condition and takes none
/// of the fence's away.
// req: CPC-027
#[test]
fn a_fenced_primary_with_open_control_admission_still_audits_its_denials() {
    use crate::{AdmissionAuthorityCell, AuthorityInstant, ControlAdmission, ControlVoteCell};
    use riffdb_types::LeadershipEpochV1;
    let epoch = LeadershipEpochV1::new(4).unwrap();
    let probe = Probe::new();
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(probe.clone()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let cell = Arc::new(AdmissionAuthorityCell::closed());
    let writer = cell.try_claim_writer().unwrap();
    let vote = Arc::new(ControlVoteCell::new());
    vote.publish(epoch);
    writer.open(epoch, AuthorityInstant::UNBOUNDED);
    assert!(
        running.bind_control_admission(Arc::new(ControlAdmission::new(
            Arc::clone(&cell),
            vote,
            Arc::new(crate::MonotonicLeaseClock::new()),
            Some(epoch),
        )))
    );
    let audit = running.administration_audit_executor();
    let command = running.command_executor();
    let control = running.control_plane_executor();
    let append = |byte| {
        block_on(
            block_on(audit.reserve_capacity())
                .unwrap()
                .submit(input(byte))
                .unwrap()
                .completion(),
        )
    };
    append(0xd1).unwrap();
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    let held_command = command.try_reserve_capacity().unwrap();
    let pause = command.submission_gate.primary.pause().unwrap();
    block_on(pause.drain()).finish_fenced();
    assert!(matches!(
        held_command.begin_submission(),
        Err(CommandExecutionAdmissionError::PrimaryFenced)
    ));
    assert!(matches!(
        block_on(control.reserve_capacity())
            .unwrap()
            .submit_replication_maintenance(),
        Err(ControlPlaneExecutionAdmissionError::PrimaryFenced)
    ));
    // The denial is still audited while the control admission is open.
    append(0xd2).unwrap();
    assert_eq!(probe.calls.load(Ordering::Acquire), 2);
    drop(held_command);
    running.shutdown().unwrap();
}

// req: MIG-022
#[test]
fn a_sealed_coordinator_refuses_authoritative_units_retryably_and_admits_them_after_unseal() {
    let probe = Probe::new();
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(probe.clone()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let audit = running.administration_audit_executor();
    let control = running.control_plane_executor();
    let seal = running.cutover_seal_handle();
    seal.seal();
    assert!(seal.is_sealed());
    let refused = block_on(
        block_on(audit.reserve_capacity())
            .unwrap()
            .submit(input(0xc1))
            .unwrap()
            .completion(),
    );
    assert!(
        matches!(
            &refused,
            Err(AdministrationAuditExecutionError::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable
        ),
        "a sealed coordinator refuses the audit retryably"
    );
    assert_eq!(
        probe.calls.load(Ordering::Acquire),
        0,
        "nothing reached storage"
    );
    let maintenance = block_on(
        block_on(control.reserve_capacity())
            .unwrap()
            .submit_replication_maintenance()
            .unwrap()
            .completion(),
    );
    assert!(matches!(
        maintenance
            .as_ref()
            .map_err(ControlPlaneExecutionError::kind),
        Err(crate::ControlPlaneExecutionErrorKind::StorageUnavailable)
    ));
    // The backstop is request-scoped: it neither fences nor stops anything.
    assert_eq!(
        control.lifecycle_state(),
        CoordinatorLifecycleState::Accepting
    );
    seal.unseal();
    block_on(
        block_on(audit.reserve_capacity())
            .unwrap()
            .submit(input(0xc2))
            .unwrap()
            .completion(),
    )
    .unwrap();
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    // A `Proposed` cutover's seal refuses the audit the same way.
    seal.seal_proposal();
    assert!(seal.is_sealed());
    let refused = block_on(
        block_on(audit.reserve_capacity())
            .unwrap()
            .submit(input(0xc3))
            .unwrap()
            .completion(),
    );
    assert!(matches!(
        &refused,
        Err(AdministrationAuditExecutionError::Storage(error))
            if error.kind() == StorageErrorKind::Unavailable
    ));
    assert_eq!(
        probe.calls.load(Ordering::Acquire),
        1,
        "nothing reached storage"
    );
    seal.unseal();
    running.shutdown().unwrap();
}

// `ADR-0380` Amendment 1: a `Proposed` seal admits a primary fence's own
// service audits and nothing else; an `Activating` seal admits neither.
// req: MIG-022
#[test]
fn a_proposed_seal_admits_only_a_primary_fence_s_own_audits() {
    let probe = Probe::new();
    let running = RunningCommandCoordinator::start_audit_only(
        capacity(3),
        RecordingRepository::appending(probe.clone()),
        TestClock::fixed(fixed_timestamp()),
    )
    .unwrap();
    let audit = running.administration_audit_executor();
    let seal = running.cutover_seal_handle();
    let submit = |fill: u8, operation: ServiceOperationV1| {
        let mut input = checked_input(fill);
        input.operation = operation;
        if operation == ServiceOperationV1::FenceReplicationPrimary {
            input.targets = riffdb_types::ServiceAuditTargetsV1::new([
                riffdb_types::ServiceAuditTargetV1::ReplicationFollower(
                    riffdb_types::ReplicationFollowerAuditTargetV1::new(
                        riffdb_types::DatabaseId::from_bytes(uuid_bytes(0xb7)).unwrap(),
                        2,
                        riffdb_types::LeadershipEpochV1::new(3).unwrap(),
                        riffdb_types::ReplicationSourceHoldIdV1::new([0xb8; 16]).unwrap(),
                    )
                    .unwrap(),
                ),
            ])
            .unwrap();
        }
        block_on(
            block_on(audit.reserve_capacity())
                .unwrap()
                .submit(Box::new(input))
                .unwrap()
                .completion(),
        )
    };
    let refused_retryably = |result: &Result<(), AdministrationAuditExecutionError>| {
        matches!(
            result,
            Err(AdministrationAuditExecutionError::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable
        )
    };
    seal.seal_proposal();
    submit(0xe1, ServiceOperationV1::FenceReplicationPrimary)
        .expect("a fence's own audit passes the Proposed seal");
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    for (fill, operation) in [
        (0xe2, ServiceOperationV1::CreateCapability),
        (0xe3, ServiceOperationV1::RevokeCapability),
        (0xe4, ServiceOperationV1::GetCommit),
    ] {
        assert!(
            refused_retryably(&submit(fill, operation)),
            "{operation:?} is refused while Proposed"
        );
    }
    assert_eq!(
        probe.calls.load(Ordering::Acquire),
        1,
        "nothing else reached storage"
    );
    seal.seal();
    assert!(
        refused_retryably(&submit(0xe5, ServiceOperationV1::FenceReplicationPrimary)),
        "an Activating seal refuses the fence's audit too"
    );
    assert_eq!(probe.calls.load(Ordering::Acquire), 1);
    seal.unseal();
    running.shutdown().unwrap();
}
