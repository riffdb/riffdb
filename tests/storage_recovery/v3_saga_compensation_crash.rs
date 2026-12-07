//! `ADR-0381` on a catalog V3 store under process cuts: a pinned compensating
//! commit and an operator abandon each converge, at every crash point, to one
//! compensating commit and one terminal row.
// req: SGC-010, WF-015, REC-001

use super::*;
use riffdb_storage_api::{
    SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1,
    SagaCoordinationRepository,
};
use riffdb_types::{
    CommittedSagaStepRecordV1, SagaAbandonRecordV1, SagaCompensationAuditTargetV1,
    SagaCompensationStuckReasonV1, SagaId, SagaLifecycleStatusV1, SagaStepDirectionV1,
    SagaStepEffectDispositionV1, ServiceAuditTargetV1, StepAuthorityPinV1, StoredSagaInstanceV2,
};

const PHASE: &str = "RIFFDB_SAGA_COMPENSATION_CRASH_PHASE";
const PATH: &str = "RIFFDB_SAGA_COMPENSATION_CRASH_PATH";
const KIND: &str = "RIFFDB_SAGA_COMPENSATION_CRASH_KIND";
/// Saga rows are journaled under the Standard profile and folded by a
/// checkpoint, so an abandon is also cut inside that checkpoint. A command
/// completion commits under `Sync` durability and leaves no checkpoint work.
const ABANDON_PHASES: [&str; 4] = [
    "before-commit",
    "after-commit",
    "acknowledged",
    "checkpoint",
];
const COMMAND_PHASES: [&str; 3] = ["before-commit", "after-commit", "acknowledged"];

fn pinned_capability() -> CapabilityId {
    CapabilityId::from_bytes(uuid_bytes(0x61)).unwrap()
}

fn discriminator() -> SagaCompensationAuditTargetV1 {
    SagaCompensationAuditTargetV1::new(
        SagaId::from_bytes(uuid_bytes(0x62)).unwrap(),
        0,
        pinned_capability(),
        NonZeroU64::new(2).unwrap(),
    )
}

/// The compensating command's audit lifecycle: the ordinary command targets
/// plus the discriminator, under the pinned capability's principal.
fn compensation_audit(
    fixture: &CommandFixture,
) -> riffdb_storage_api::CommandServiceAuditTransitionV1 {
    let (started, terminal) = command_audit_intents(fixture);
    let retarget = |intent: ServiceAuditAppendIntentV1, phase, link| {
        ServiceAuditAppendIntentV1::new(
            intent.request_id(),
            intent.timestamp(),
            ServiceOperationV1::ExecuteCommand,
            phase,
            catalog_principal(),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::SagaCompensation(discriminator())])
                .unwrap(),
            None,
            link,
        )
        .unwrap()
    };
    let link = terminal.link();
    riffdb_storage_api::CommandServiceAuditTransitionV1::started_and_terminal(
        retarget(
            started,
            ServiceAuditPhaseV1::Started,
            ServiceAuditLinkV1::None,
        ),
        retarget(terminal, ServiceAuditPhaseV1::Succeeded, link),
    )
    .unwrap()
}

/// The parked saga an operator abandons: one committed effectful step pinned
/// to its capability, stuck as `NoHandler`.
fn parked() -> StoredSagaInstanceV2 {
    let base = super::saga_journal::saga_instance(riffdb_types::SagaRevision::first())
        .with_row_format(riffdb_types::SagaRowFormatV1::V1)
        .unwrap();
    let mut parts = base.to_parts();
    parts.lifecycle_status = SagaLifecycleStatusV1::Compensating;
    parts.cancel_requested = true;
    parts.step_ledger = vec![
        CommittedSagaStepRecordV1::new(
            0,
            SagaStepDirectionV1::Forward,
            OutcomeId::new(1).unwrap(),
            SagaStepEffectDispositionV1::Effectful,
            vec![0xa0],
        )
        .unwrap(),
    ];
    let pin = StepAuthorityPinV1::Pinned {
        capability_id: pinned_capability(),
        capability_revision: NonZeroU64::new(2).unwrap(),
    };
    parts.step_ledger = parts
        .step_ledger
        .into_iter()
        .map(|entry| entry.with_authority_pin(pin))
        .collect();
    parts.row_format = riffdb_types::SagaRowFormatV1::V2;
    parts.lifecycle_status = SagaLifecycleStatusV1::CompensationFailed;
    parts.stuck_reason = Some(SagaCompensationStuckReasonV1::NoHandler);
    parts.diagnostic_reason = Some("compensation of step 0 cannot proceed: no_handler".to_owned());
    parts.build().unwrap()
}

fn abandoned(parked: &StoredSagaInstanceV2) -> StoredSagaInstanceV2 {
    let mut parts = parked.to_parts();
    parts.revision = parked.revision().checked_next().unwrap();
    parts.fencing_token = parked.fencing_token().checked_next().unwrap();
    parts.lifecycle_status = SagaLifecycleStatusV1::AbortedUncompensated;
    parts.stuck_reason = None;
    parts.diagnostic_reason = None;
    parts.lease = None;
    parts.pending_invocation = None;
    parts.abandon = Some(
        SagaAbandonRecordV1::new(
            ActorId::new("operator").unwrap(),
            CapabilityId::from_bytes(uuid_bytes(0x63)).unwrap(),
            "effects accepted",
            Timestamp::new(1_700_000_100, 0).unwrap(),
            parked.uncompensated_effectful_steps(),
        )
        .unwrap(),
    );
    parts.updated_at = Timestamp::new(1_700_000_100, 0).unwrap();
    parts.build().unwrap()
}

fn abandon_cas(ports: &RedbOperationalPorts) -> SagaCasOutcomeV1 {
    let parked = parked();
    ports
        .compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(parked.revision(), parked.fencing_token()),
            &abandoned(&parked),
        )
        .unwrap()
}

#[test]
fn saga_compensation_crash_child() {
    use riffdb_storage_redb::RedbCheckpointTestPoint;

    let Ok(phase) = std::env::var(PHASE) else {
        return;
    };
    let path = PathBuf::from(std::env::var_os(PATH).unwrap());
    let abandon = std::env::var(KIND).unwrap() == "abandon";
    let operation = if abandon {
        RedbTestOperation::ApplicationInstallationCampaign
    } else {
        RedbTestOperation::CommandBatch
    };
    let (checkpoint_controller, checkpoint) = RedbTestController::checkpoint_schedule();
    let controller = match phase.as_str() {
        "before-commit" => RedbTestController::abort_before_commit(operation),
        "after-commit" => RedbTestController::abort_after_commit(operation),
        _ => checkpoint_controller,
    };
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller(&path, controller).unwrap(),
    );
    if abandon {
        assert!(matches!(abandon_cas(&ports), SagaCasOutcomeV1::Applied(_)));
    } else {
        let fixture = command_fixture_at(1);
        commit_command_fixture_with_audit(&ports, &fixture, compensation_audit(&fixture));
    }
    assert!(
        matches!(phase.as_str(), "acknowledged" | "checkpoint"),
        "the armed crash did not run"
    );
    if phase == "checkpoint" {
        checkpoint.arm(RedbCheckpointTestPoint::BeforeCheckpointCommit);
        checkpoint.request_checkpoint();
        let _epoch = ports.begin_deferred_command_epoch().unwrap();
        checkpoint.wait(RedbCheckpointTestPoint::BeforeCheckpointCommit);
    }
    std::process::exit(93);
}

fn run_child(path: &Path, kind: &str, phase: &str) {
    let child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("v3_command_receipts::saga_compensation_crash::saga_compensation_crash_child")
        .env(PHASE, phase)
        .env(PATH, path)
        .env(KIND, kind)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    if matches!(phase, "acknowledged" | "checkpoint") {
        assert_eq!(child.status.code(), Some(93), "{kind} {phase}: {child:?}");
    } else {
        assert_child_aborted(child.status, phase);
    }
}

fn compensation_audits(ports: &RedbOperationalPorts) -> Vec<StoredServiceAuditRecordV1> {
    let AdministrationAuditScan::ExactEnd { records } = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(64).unwrap(),
        ))
        .unwrap()
    else {
        panic!("small recovery audit stream must reach exact end");
    };
    records
        .into_iter()
        .filter_map(|record| match record.into_parts().0 {
            StoredAdministrationAuditRecordV1::Service(service)
                if service.operation() == ServiceOperationV1::ExecuteCommand =>
            {
                Some(service)
            }
            _ => None,
        })
        .collect()
}

/// A pinned compensating commit cut at each point recovers either nothing,
/// after which the re-driven step commits once, or exactly the one commit,
/// which a re-drive replays; its audit rows keep the discriminator.
#[test]
fn a_pinned_compensating_commit_converges_to_one_commit_at_every_crash_point() {
    for phase in COMMAND_PHASES {
        let path = TestDatabasePath::new("saga-compensation-crash");
        install_fixture(&path.0);
        run_child(&path.0, "compensation", phase);
        let fixture = command_fixture_at(1);
        let sequence = fixture.records.commit().commit_sequence();
        for reopen in 0..2 {
            let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
            let committed = ports.read_commit(sequence).unwrap().is_some();
            if reopen == 0 {
                assert_eq!(committed, phase != "before-commit", "{phase}");
                if !committed {
                    commit_command_fixture_with_audit(
                        &ports,
                        &fixture,
                        compensation_audit(&fixture),
                    );
                }
            }
            // The re-driven step meets its own committed outcome and stages
            // nothing.
            let candidate = ports
                .begin_empty_batch()
                .unwrap()
                .begin_candidate(Box::new(fixture.intent.clone()))
                .unwrap();
            assert!(
                matches!(
                    candidate.recheck_admission().unwrap(),
                    CandidateAdmissionResult::StoredOutcome { .. }
                ),
                "{phase}: a re-driven compensation replays its commit"
            );
            assert!(ports.read_commit(sequence).unwrap().is_some());
            assert!(
                ports
                    .read_commit(sequence.checked_next().unwrap())
                    .unwrap()
                    .is_none(),
                "{phase}: exactly one compensating commit"
            );
            let audits = compensation_audits(&ports);
            assert_eq!(
                audits
                    .iter()
                    .map(StoredServiceAuditRecordV1::phase)
                    .collect::<Vec<_>>(),
                [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
                "{phase}"
            );
            for audit in &audits {
                assert!(
                    audit
                        .targets()
                        .as_slice()
                        .contains(&ServiceAuditTargetV1::SagaCompensation(discriminator())),
                    "{phase}: the discriminator survives recovery"
                );
            }
        }
    }
}

/// An abandon cut at each point recovers either the parked row, after which
/// the re-driven abandon applies once, or the one terminal row, against which
/// a re-drive is a no-op conflict.
#[test]
fn an_abandon_converges_to_one_terminal_row_at_every_crash_point() {
    for phase in ABANDON_PHASES {
        let path = TestDatabasePath::new("saga-abandon-crash");
        install_fixture(&path.0);
        let parked = parked();
        {
            let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
            assert!(matches!(
                ports
                    .admit_or_get_saga(&parked, riffdb_types::FieldId::new(1).unwrap())
                    .unwrap(),
                SagaAdmissionStorageOutcomeV1::Admitted(_)
            ));
        }
        run_child(&path.0, "abandon", phase);
        let terminal = abandoned(&parked);
        for reopen in 0..2 {
            let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
            let row = ports.read_saga(parked.saga_id()).unwrap().unwrap();
            if reopen == 0 && phase == "before-commit" {
                assert_eq!(
                    row.lifecycle_status(),
                    SagaLifecycleStatusV1::CompensationFailed
                );
                assert!(matches!(abandon_cas(&ports), SagaCasOutcomeV1::Applied(_)));
            } else {
                assert!(matches!(abandon_cas(&ports), SagaCasOutcomeV1::Conflict(_)));
            }
            let row = ports.read_saga(parked.saga_id()).unwrap().unwrap();
            assert_eq!(
                row.lifecycle_status(),
                SagaLifecycleStatusV1::AbortedUncompensated,
                "{phase}"
            );
            assert_eq!(row.revision(), terminal.revision(), "{phase}");
            assert_eq!(row.abandon_record(), terminal.abandon_record(), "{phase}");
            assert_eq!(
                row.abandon_record().unwrap().uncompensated_steps(),
                [0],
                "{phase}"
            );
        }
    }
}
