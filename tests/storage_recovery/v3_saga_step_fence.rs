//! Saga step fence and atomic cancel drop at the storage boundary (`ADR-0378`).
//!
//! Every proof drives the production redb ports through the storage contract
//! the commit coordinator and the saga executor use, under both commit
//! profiles: `Hardened` commits directly to the engine, `Standard` stages a
//! private epoch that is sealed, journaled, and only then published.
// req: TXN-042, TXN-044, REC-001, WF-013

use super::*;
use riffdb_storage_api::{
    SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1,
    SagaCoordinationRepository, SagaDropPendingOutcomeV1,
};
use riffdb_types::{
    PendingStepInvocationV1, SagaFencingToken, SagaId, SagaLifecycleStatusV1, SagaRevision,
    SagaStepDirectionV1, SagaStepFence, StoredSagaInstanceV2,
};

const PROFILES: [RedbCommitProfile; 2] = [RedbCommitProfile::Hardened, RedbCommitProfile::Standard];

fn saga_id() -> SagaId {
    SagaId::from_bytes(uuid_bytes(0x2c)).unwrap()
}

fn saga_actor() -> ActorId {
    riffdb_types::format_saga_delegated_actor_id(
        plan().contract_lineage(),
        "PlaceOrder",
        "CheckoutService",
    )
    .unwrap()
}

/// The pending forward invocation whose command is [`step_fixture`].
fn pending_step() -> PendingStepInvocationV1 {
    let plan = plan();
    PendingStepInvocationV1::new(
        0,
        SagaStepDirectionV1::Forward,
        plan.command_id(),
        plan.contract_lineage().clone(),
        plan.contract_version(),
        plan.contract_bundle_hash(),
        plan.command_plan_hash(),
        vec![1, 2, 3],
        TenantScope::Tenant(TenantId::new("tenant-a").unwrap()),
        saga_actor(),
        riffdb_types::IdempotencyKey::new("saga-step-0").unwrap(),
    )
    .unwrap()
}

fn saga_row(
    revision: SagaRevision,
    fencing_token: SagaFencingToken,
    status: SagaLifecycleStatusV1,
    pending: Option<PendingStepInvocationV1>,
    cancel_requested: bool,
) -> StoredSagaInstanceV2 {
    let plan = plan();
    let now = Timestamp::new(1_700_000_000, 0).unwrap();
    let authority = riffdb_types::SagaRetainedAuthorityV1::new(
        CapabilityId::from_bytes(uuid_bytes(0x21)).unwrap(),
        NonZeroU64::MIN,
        ActorId::new("customer").unwrap(),
        ActorKind::Human,
        Audience::new("riffdb:OrderDesk").unwrap(),
        TenantScope::Tenant(TenantId::new("tenant-a").unwrap()),
        now,
    );
    StoredSagaInstanceV2::new(
        saga_id(),
        database_id(),
        Environment::new("test").unwrap(),
        TenantScope::Tenant(TenantId::new("tenant-a").unwrap()),
        plan.contract_lineage().clone(),
        plan.contract_version(),
        plan.contract_bundle_hash(),
        riffdb_types::PlanHash::from_bytes([0x22; 32]),
        "PlaceOrder",
        "CheckoutService",
        saga_actor(),
        10,
        riffdb_types::IdempotencyKey::new("order-1").unwrap(),
        authority,
        revision,
        fencing_token,
        status,
        0,
        cancel_requested,
        0,
        now,
        None,
        vec![1, 2, 3],
        pending,
        Vec::new(),
        None,
        None,
        now,
        now,
    )
    .unwrap()
    .with_row_format(super::saga_journal::store_row_format())
    .unwrap()
}

/// The saga as its executor leaves it with step 0 pending.
fn running(revision: SagaRevision, token: SagaFencingToken) -> StoredSagaInstanceV2 {
    saga_row(
        revision,
        token,
        SagaLifecycleStatusV1::RunningForward,
        Some(pending_step()),
        false,
    )
}

fn blocked(revision: SagaRevision, token: SagaFencingToken) -> StoredSagaInstanceV2 {
    saga_row(
        revision,
        token,
        SagaLifecycleStatusV1::BlockedAuthority,
        Some(pending_step()),
        false,
    )
}

/// What `cancel_saga` writes when it drops the blocked step: no invocation, a
/// higher fencing token, and (no effectful step committed) `AbortedClean`.
fn dropped(revision: SagaRevision, token: SagaFencingToken) -> StoredSagaInstanceV2 {
    saga_row(
        revision,
        token,
        SagaLifecycleStatusV1::AbortedClean,
        None,
        true,
    )
}

fn fence(token: SagaFencingToken) -> SagaStepFence {
    SagaStepFence::new(saga_id(), token, 0, SagaStepDirectionV1::Forward)
}

/// The step command, under the delegated saga actor's idempotency identity.
/// Equal ordinals are the same identity, request, and target.
fn step_fixture(ordinal: u64, fence: Option<SagaStepFence>) -> CommandFixture {
    build_command_fixture_for_principal(
        ordinal,
        ordinal,
        None,
        AdmissionShape::VacantTerminal,
        false,
        None,
        saga_actor(),
        fence,
    )
}

fn open(path: &Path, profile: RedbCommitProfile) -> RedbOperationalPorts {
    open_operational_completed_fixture(RedbStore::open_with_commit_profile(path, profile).unwrap())
}

fn gate_held(ports: &RedbOperationalPorts) -> bool {
    ports.mutation_gate_is_held_for_test().unwrap()
}

/// Admits the saga at its first revision and token, with step 0 pending.
fn admit_running(ports: &RedbOperationalPorts) -> StoredSagaInstanceV2 {
    let admitted = running(SagaRevision::first(), SagaFencingToken::first());
    assert_eq!(
        ports
            .admit_or_get_saga(&admitted, riffdb_types::FieldId::new(1).unwrap())
            .unwrap(),
        SagaAdmissionStorageOutcomeV1::Admitted(Box::new(admitted.clone()))
    );
    admitted
}

fn swap(
    ports: &RedbOperationalPorts,
    expected: SagaCompareExpectedV1,
    next: &StoredSagaInstanceV2,
) {
    assert_eq!(
        ports.compare_and_swap_saga(expected, next).unwrap(),
        SagaCasOutcomeV1::Applied(Box::new(next.clone()))
    );
}

/// A claim by another executor: the next revision and the next fencing token.
fn claim(ports: &RedbOperationalPorts, current: &StoredSagaInstanceV2) -> StoredSagaInstanceV2 {
    let claimed = running(
        current.revision().checked_next().unwrap(),
        current.fencing_token().checked_next().unwrap(),
    );
    swap(
        ports,
        SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
        &claimed,
    );
    claimed
}

/// The executor records `BlockedAuthority`, keeping its fencing token.
fn block(ports: &RedbOperationalPorts, current: &StoredSagaInstanceV2) -> StoredSagaInstanceV2 {
    let parked = blocked(
        current.revision().checked_next().unwrap(),
        current.fencing_token(),
    );
    swap(
        ports,
        SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
        &parked,
    );
    parked
}

fn drop_blocked_step(
    ports: &RedbOperationalPorts,
    current: &StoredSagaInstanceV2,
    step: &CommandFixture,
) -> SagaDropPendingOutcomeV1 {
    ports
        .drop_pending_saga_step_if_no_terminal(
            current.revision(),
            &dropped(
                current.revision().checked_next().unwrap(),
                current.fencing_token().checked_next().unwrap(),
            ),
            &step.candidates,
        )
        .unwrap()
}

#[derive(Debug, Eq, PartialEq)]
enum Recheck {
    Proceed,
    SagaFenceSuperseded,
    UnfencedSagaIdentity,
    StoredOutcome,
    Other,
}

fn classify<P, N>(result: &CandidateAdmissionResult<P, N>) -> Recheck {
    match result {
        CandidateAdmissionResult::Proceed(_) => Recheck::Proceed,
        CandidateAdmissionResult::SagaFenceSuperseded(_) => Recheck::SagaFenceSuperseded,
        CandidateAdmissionResult::UnfencedSagaIdentity(_) => Recheck::UnfencedSagaIdentity,
        CandidateAdmissionResult::StoredOutcome { .. } => Recheck::StoredOutcome,
        _ => Recheck::Other,
    }
}

/// Opens the profile's own first-candidate transaction and rechecks `fixture`
/// in it, releasing the transaction: the serial micro-batch under `Hardened`
/// and a deferred epoch under `Standard`.
fn recheck_first(
    ports: &RedbOperationalPorts,
    profile: RedbCommitProfile,
    fixture: &CommandFixture,
) -> Recheck {
    let empty = match profile {
        RedbCommitProfile::Hardened => ports.begin_empty_batch().unwrap(),
        RedbCommitProfile::Standard => {
            DeferredCommandEpoch::begin_empty_batch(ports.begin_deferred_command_epoch().unwrap())
                .unwrap()
        }
    };
    assert!(gate_held(ports), "an open command batch owns the gate");
    let result = empty
        .begin_candidate(Box::new(fixture.intent.clone()))
        .unwrap()
        .recheck_admission()
        .unwrap();
    assert!(
        gate_held(ports),
        "the gate stays held across the admission recheck"
    );
    let class = classify(&result);
    drop(result);
    assert!(
        !gate_held(ports),
        "an abandoned candidate releases the gate"
    );
    class
}

/// Commits `fixture` through the profile's commit path, asserting that the
/// mutation gate is held from the admission recheck until the commit or seal.
fn commit_step(ports: &RedbOperationalPorts, profile: RedbCommitProfile, fixture: &CommandFixture) {
    let empty = match profile {
        RedbCommitProfile::Hardened => ports.begin_empty_batch().unwrap(),
        RedbCommitProfile::Standard => {
            DeferredCommandEpoch::begin_empty_batch(ports.begin_deferred_command_epoch().unwrap())
                .unwrap()
        }
    };
    let CandidateAdmissionResult::Proceed(candidate) = empty
        .begin_candidate(Box::new(fixture.intent.clone()))
        .unwrap()
        .recheck_admission()
        .unwrap()
    else {
        panic!("a saga step carrying the current fence must proceed");
    };
    assert!(gate_held(ports), "recheck passed under the gate");
    let (candidate, _) = candidate.read_transaction_current().unwrap();
    let candidate = candidate
        .plan_validated(fixture.affected_targets.clone())
        .read_affected_epoch_current()
        .unwrap();
    let CandidateCapacityResult::Reserved(candidate) = candidate
        .reserve_capacity(fixture.write_plan.clone())
        .unwrap()
    else {
        panic!("the step fits");
    };
    let candidate = candidate.assign_sequence().unwrap();
    assert_eq!(
        candidate.assignment().assigned(),
        fixture.records.commit().commit_sequence(),
        "no rejected attempt may have consumed a sequence"
    );
    let staged = candidate.stage(fixture.records.clone()).unwrap();
    assert!(
        gate_held(ports),
        "the lease that passed the fence check is the lease that staged the step"
    );
    match profile {
        RedbCommitProfile::Hardened => {
            staged
                .commit_with_service_audit_transitions(
                    DurabilityMode::Sync,
                    vec![command_audit_transition(fixture)],
                )
                .unwrap();
        }
        RedbCommitProfile::Standard => {
            let epoch = staged
                .apply_unpublished_with_service_audit_transitions(
                    DurabilityMode::Sync,
                    vec![command_audit_transition(fixture)],
                )
                .unwrap();
            assert!(gate_held(ports), "an unsealed epoch still owns the gate");
            DeferredCommandEpoch::fence(epoch).unwrap();
        }
    }
    assert!(!gate_held(ports));
}

fn assert_no_trace(ports: &RedbOperationalPorts, fixture: &CommandFixture) {
    assert_eq!(
        ports.lookup_admission(fixture.candidates.clone()).unwrap(),
        AdmissionLookupResultV1::NotFound,
        "no outcome and no pending admission under the step identity"
    );
    assert_eq!(
        ports
            .read_stored_outcome(fixture.pending.identity())
            .unwrap(),
        None
    );
    assert_eq!(
        ports
            .read_commit(fixture.records.commit().commit_sequence())
            .unwrap(),
        None,
        "no commit record and no sequence"
    );
    assert_eq!(
        ports
            .read_provenance(fixture.records.provenance().provenance_id())
            .unwrap(),
        None
    );
    for event in fixture.records.events() {
        assert_eq!(ports.read_durable_event(event.event_id()).unwrap(), None);
    }
    assert_eq!(ports.read_entity(&fixture.target).unwrap(), None);
    // No service audit row, started or terminal, under the step's request.
    let AdministrationAuditScan::ExactEnd { records } = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(64).unwrap(),
        ))
        .unwrap()
    else {
        panic!("the fixture audit stream fits one page");
    };
    assert!(
        records
            .into_iter()
            .all(|record| match record.into_parts().0 {
                StoredAdministrationAuditRecordV1::Service(service) =>
                    service.request_id() != fixture.pending.admission_request_id(),
                _ => true,
            }),
        "no audit row under the rejected step's request identity"
    );
}

fn history(ports: &RedbOperationalPorts) -> ChangelogHistoryStateV3 {
    ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
}

/// `ADR-0378` obligation `superseded-step-rejected-without-outcome`.
///
/// A step whose executor was superseded by a claim is refused on the serial
/// path, as a candidate appended to a nonempty batch, and in a deferred epoch.
/// The refusal writes nothing at all: the changelog history does not move.
#[test]
fn superseded_saga_step_is_rejected_at_commit_and_leaves_no_outcome() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-fence-superseded");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        let admitted = admit_running(&ports);
        let stale = fence(admitted.fencing_token());
        claim(&ports, &admitted);

        let before = history(&ports);
        let step = step_fixture(1, Some(stale));
        assert_eq!(
            recheck_first(&ports, profile, &step),
            Recheck::SagaFenceSuperseded,
            "{profile:?}: the first candidate of a transaction"
        );
        assert_no_trace(&ports, &step);
        assert_eq!(
            history(&ports),
            before,
            "{profile:?}: a rejected saga step writes nothing"
        );

        // Appended to a nonempty batch: the peer already staged is returned
        // untouched and commits alone.
        let peer = command_fixture_at(1);
        let appended = step_fixture(2, Some(stale));
        let empty = match profile {
            RedbCommitProfile::Hardened => ports.begin_empty_batch().unwrap(),
            RedbCommitProfile::Standard => DeferredCommandEpoch::begin_empty_batch(
                ports.begin_deferred_command_epoch().unwrap(),
            )
            .unwrap(),
        };
        let batch = stage_command_group(empty, std::slice::from_ref(&peer));
        let CandidateStartResult::Started(candidate) = batch
            .begin_candidate(Box::new(appended.intent.clone()))
            .unwrap()
        else {
            panic!("a two-command batch fits");
        };
        let CandidateAdmissionResult::SagaFenceSuperseded(abandoned) =
            candidate.recheck_admission().unwrap()
        else {
            panic!("{profile:?}: an appended superseded saga step must be refused");
        };
        assert!(gate_held(&ports));
        let (batch, intent) = abandoned.into_parts();
        assert!(
            *intent == appended.intent,
            "the unchanged intent is returned"
        );
        match profile {
            RedbCommitProfile::Hardened => {
                batch
                    .commit_with_service_audit_transitions(
                        DurabilityMode::Sync,
                        vec![command_audit_transition(&peer)],
                    )
                    .unwrap();
            }
            RedbCommitProfile::Standard => {
                DeferredCommandEpoch::fence(
                    batch
                        .apply_unpublished_with_service_audit_transitions(
                            DurabilityMode::Sync,
                            vec![command_audit_transition(&peer)],
                        )
                        .unwrap(),
                )
                .unwrap();
            }
        }
        assert_command_graph(&ports, &peer);
        assert_no_trace(&ports, &appended);
    }
}

/// `ADR-0378` obligation `redrive-after-rejection`.
///
/// The identity a refused attempt was submitted under is still vacant: the
/// claimant holding the current fencing token commits the same step under it,
/// at the sequence the refused attempt would have taken, with the same request
/// identity (so the refused attempt wrote no audit row either).
#[test]
fn new_claimant_redrives_a_rejected_saga_step_under_the_same_identity() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-fence-redrive");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        let admitted = admit_running(&ports);
        let superseded = step_fixture(1, Some(fence(admitted.fencing_token())));
        let claimed = claim(&ports, &admitted);
        assert_eq!(
            recheck_first(&ports, profile, &superseded),
            Recheck::SagaFenceSuperseded
        );

        let redrive = step_fixture(1, Some(fence(claimed.fencing_token())));
        assert_eq!(
            redrive.pending.identity(),
            superseded.pending.identity(),
            "the re-drive uses the same idempotency identity"
        );
        commit_step(&ports, profile, &redrive);
        assert_command_graph(&ports, &redrive);

        // The superseded executor stays refused, and a repeat by the current
        // executor is an ordinary idempotent replay.
        assert_eq!(
            recheck_first(&ports, profile, &superseded),
            Recheck::SagaFenceSuperseded
        );
        assert_eq!(
            recheck_first(&ports, profile, &redrive),
            Recheck::StoredOutcome
        );

        // Surviving a restart changes none of it.
        drop(ports);
        let reopened = open(&path.0, profile);
        assert_command_graph(&reopened, &redrive);
        assert_eq!(reopened.read_saga(saga_id()).unwrap(), Some(claimed));
    }
}

/// `ADR-0378` obligation `unfenced-saga-identity-refused`.
#[test]
fn unfenced_commit_under_a_saga_identity_is_refused() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-fence-unfenced");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        admit_running(&ports);
        let before = history(&ports);

        // Exactly the step a current executor could commit, minus its fence.
        let unfenced = step_fixture(1, None);
        assert_eq!(
            recheck_first(&ports, profile, &unfenced),
            Recheck::UnfencedSagaIdentity,
            "{profile:?}: a delegated saga actor's identity needs a fence"
        );
        assert_no_trace(&ports, &unfenced);
        assert_eq!(history(&ports), before);

        // The same holds with no saga instance at all, and an ordinary
        // identity cannot be given a fence.
        let orphan = step_fixture(2, None);
        assert_eq!(
            recheck_first(&ports, profile, &orphan),
            Recheck::UnfencedSagaIdentity
        );
        let ordinary = command_fixture_at(1);
        assert!(
            ordinary
                .context
                .clone()
                .with_saga_step_fence(fence(SagaFencingToken::first()))
                .is_err(),
            "only a delegated saga actor's identity may carry a fence"
        );
        commit_command_fixture(&ports, &ordinary);
        assert_command_graph(&ports, &ordinary);
    }
}

/// `ADR-0378` obligation `drop-first-late-step-cannot-commit`, at the storage
/// boundary: once the atomic drop commits, a step submitted under the dropped
/// invocation is refused, and the drop is final across a restart.
#[test]
fn atomic_drop_refuses_every_later_submission_of_the_dropped_step() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-drop-first");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        let admitted = admit_running(&ports);
        let parked = block(&ports, &admitted);
        // Queued by an executor that shares the parked saga's fencing token.
        let queued = step_fixture(1, Some(fence(parked.fencing_token())));

        let SagaDropPendingOutcomeV1::Dropped(terminal) =
            drop_blocked_step(&ports, &parked, &queued)
        else {
            panic!("{profile:?}: no outcome exists, so the step is dropped");
        };
        assert_eq!(
            terminal.lifecycle_status(),
            SagaLifecycleStatusV1::AbortedClean
        );
        assert!(terminal.pending_invocation().is_none());
        assert!(terminal.fencing_token() > parked.fencing_token());
        assert_eq!(
            ports.read_saga(saga_id()).unwrap(),
            Some((*terminal).clone())
        );

        assert_eq!(
            recheck_first(&ports, profile, &queued),
            Recheck::SagaFenceSuperseded,
            "{profile:?}: the queued step cannot commit after the drop"
        );
        // Not even under the token the drop wrote: no invocation is pending.
        let forged = step_fixture(1, Some(fence(terminal.fencing_token())));
        assert_eq!(
            recheck_first(&ports, profile, &forged),
            Recheck::SagaFenceSuperseded
        );
        assert_no_trace(&ports, &queued);

        drop(ports);
        let reopened = open(&path.0, profile);
        assert_eq!(reopened.read_saga(saga_id()).unwrap(), Some(*terminal));
        assert_eq!(
            recheck_first(&reopened, profile, &queued),
            Recheck::SagaFenceSuperseded
        );
        assert_no_trace(&reopened, &queued);
    }
}

/// `ADR-0378` obligation `commit-first-cancel-compensates`, at the storage
/// boundary: a step ordered before the drop makes the drop write nothing.
#[test]
fn atomic_drop_writes_nothing_when_the_step_committed_first() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-commit-first");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        let admitted = admit_running(&ports);
        let parked = block(&ports, &admitted);
        let queued = step_fixture(1, Some(fence(parked.fencing_token())));

        // The parked saga still carries the token and the invocation, so the
        // queued step commits.
        commit_step(&ports, profile, &queued);
        let before = history(&ports);
        assert_eq!(
            drop_blocked_step(&ports, &parked, &queued),
            SagaDropPendingOutcomeV1::TerminalOutcomeExists
        );
        assert_eq!(history(&ports), before, "the refused drop wrote nothing");
        assert_eq!(ports.read_saga(saga_id()).unwrap(), Some(parked));
        assert_command_graph(&ports, &queued);
    }
}

/// `ADR-0378` obligation `drop-sees-unacknowledged-group`.
///
/// The step's commit group is applied and sealed, and its journal write is
/// held before it is made durable. A published read still reports the step
/// identity vacant, which is why a lookup could never decide the drop. The
/// drop's own transaction chains from the applied frontier and sees the step.
#[test]
fn cancel_drop_sees_a_step_staged_in_an_unacknowledged_commit_group() {
    use riffdb_storage_redb::RedbCheckpointTestPoint as Point;

    let path = TestDatabasePath::new("saga-drop-unacknowledged");
    prepare_command_database(&path.0);
    let (controller, schedule) = RedbTestController::checkpoint_schedule();
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller_and_commit_profile(
            &path.0,
            RedbCommitProfile::Standard,
            controller,
        )
        .unwrap(),
    );
    let admitted = admit_running(&ports);
    let parked = block(&ports, &admitted);
    let queued = step_fixture(1, Some(fence(parked.fencing_token())));

    schedule.arm(Point::BeforeJournalSync);
    let epoch =
        apply_unpublished_command_fixture(ports.begin_deferred_command_epoch().unwrap(), &queued);
    let submitted = DeferredCommandEpoch::seal(epoch).unwrap();
    schedule.wait(Point::BeforeJournalSync);
    // Everything observed while the sync is held is collected first and
    // asserted only after the release, and the drop runs under a watchdog: a
    // drop that wrongly wrote would wait behind the held sync, and must fail
    // this test instead of hanging it.
    let gate_released = !gate_held(&ports);
    let published_before = ports.lookup_admission(queued.candidates.clone()).unwrap();
    let (dropped_tx, dropped_rx) = mpsc::channel();
    let (drop_outcome, saga_after, published_after) = std::thread::scope(|scope| {
        scope.spawn(|| {
            let _ = dropped_tx.send(drop_blocked_step(&ports, &parked, &queued));
        });
        let drop_outcome = dropped_rx.recv_timeout(std::time::Duration::from_secs(30));
        let saga_after = ports.read_saga(saga_id()).unwrap();
        let published_after = ports.lookup_admission(queued.candidates.clone()).unwrap();
        schedule.release(Point::BeforeJournalSync);
        (drop_outcome, saga_after, published_after)
    });
    assert!(gate_released, "a sealed epoch released the gate");
    assert_eq!(
        published_before,
        AdmissionLookupResultV1::NotFound,
        "the group is not acknowledged: a published read cannot see the step"
    );
    assert_eq!(
        drop_outcome.expect("the drop must not wait for the held journal sync"),
        SagaDropPendingOutcomeV1::TerminalOutcomeExists,
        "the drop must see a step that is applied but not yet durable"
    );
    assert_eq!(saga_after, Some(parked));
    assert_eq!(
        published_after,
        AdmissionLookupResultV1::NotFound,
        "the drop neither wrote nor forced the group's acknowledgement"
    );
    assert_eq!(DeferredCommandFence::wait(submitted).unwrap().len(), 1);
    assert_command_graph(&ports, &queued);
}

/// A superseded executor cannot make the step identity terminal through the
/// deterministic-failure lane either (`ADR-0378`): that lane is fenced by the
/// same check, and the current executor's failure still terminalises.
#[test]
fn superseded_saga_step_cannot_terminalise_its_identity_as_execution_failed() {
    let failure = |fixture: &CommandFixture, fence: Option<SagaStepFence>| {
        ExecutionFailureTransitionRequestV1::new_for_vacant_terminal_admission(
            fixture.pending.clone(),
            fixture.candidates.clone(),
            &fixture.snapshot,
            ExecutionFailureCode::ArithmeticFault,
        )
        .unwrap()
        .with_saga_step_fence(fence)
    };
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-fence-failure-lane");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        let admitted = admit_running(&ports);
        let stale = fence(admitted.fencing_token());
        let claimed = claim(&ports, &admitted);
        let step = step_fixture(1, Some(stale));
        let before = history(&ports);

        assert!(
            matches!(
                ports
                    .begin_execution_failure(failure(&step, Some(stale)))
                    .unwrap(),
                ExecutionFailureAdmissionResult::SagaFenceSuperseded
            ),
            "{profile:?}: a superseded executor's failure must not become terminal"
        );
        assert!(
            matches!(
                ports.begin_execution_failure(failure(&step, None)).unwrap(),
                ExecutionFailureAdmissionResult::UnfencedSagaIdentity
            ),
            "{profile:?}: a saga identity needs a fence on the failure lane too"
        );
        assert!(!gate_held(&ports));
        assert_no_trace(&ports, &step);
        assert_eq!(history(&ports), before);

        let ExecutionFailureAdmissionResult::Rechecked(rechecked) = ports
            .begin_execution_failure(failure(&step, Some(fence(claimed.fencing_token()))))
            .unwrap()
        else {
            panic!("{profile:?}: the current executor's failure proceeds");
        };
        let (awaiting, _) = rechecked.read_transaction_current().unwrap();
        awaiting.terminalize().unwrap();
        assert!(matches!(
            ports.lookup_admission(step.candidates.clone()).unwrap(),
            AdmissionLookupResultV1::Found(state)
                if matches!(*state, StoredAdmissionStateV1::ExecutionFailed(_))
        ));
    }
}

/// The reverse visibility (`ADR-0378` builder check 2): a saga write that is
/// applied but whose journal write is not yet durable already fences a step
/// whose transaction begins after it.
#[test]
fn saga_step_fence_sees_a_saga_write_that_is_applied_but_not_yet_durable() {
    use riffdb_storage_redb::RedbCheckpointTestPoint as Point;

    let path = TestDatabasePath::new("saga-fence-unacknowledged");
    prepare_command_database(&path.0);
    let (controller, schedule) = RedbTestController::checkpoint_schedule();
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller_and_commit_profile(
            &path.0,
            RedbCommitProfile::Standard,
            controller,
        )
        .unwrap(),
    );
    let admitted = admit_running(&ports);
    let queued = step_fixture(1, Some(fence(admitted.fencing_token())));
    let claimed = running(
        admitted.revision().checked_next().unwrap(),
        admitted.fencing_token().checked_next().unwrap(),
    );

    schedule.arm(Point::BeforeJournalSync);
    std::thread::scope(|scope| {
        let claimant = scope.spawn(|| {
            ports
                .compare_and_swap_saga(
                    SagaCompareExpectedV1::fenced(admitted.revision(), admitted.fencing_token()),
                    &claimed,
                )
                .unwrap()
        });
        // The claim's journal frame is written and held before its sync, so
        // the claimant has not been acknowledged. The step's transaction then
        // takes the gate after the claim released it.
        schedule.wait(Point::BeforeJournalSync);
        let rechecked = recheck_first(&ports, RedbCommitProfile::Standard, &queued);
        let acknowledged_early = claimant.is_finished();
        // Release before asserting, so a failed expectation cannot strand the
        // claimant behind the held sync.
        schedule.release(Point::BeforeJournalSync);
        assert_eq!(
            claimant.join().unwrap(),
            SagaCasOutcomeV1::Applied(Box::new(claimed.clone()))
        );
        assert!(!acknowledged_early, "the claim was still unacknowledged");
        assert_eq!(
            rechecked,
            Recheck::SagaFenceSuperseded,
            "an applied, not yet durable claim already supersedes the step"
        );
    });
    assert_no_trace(&ports, &queued);
}

/// `ADR-0378` obligation `resume-racing-cancel`, at the storage boundary.
///
/// Cancel read the parked saga; a resume then moved it. The drop compares the
/// revision cancel read, loses, and writes nothing, so the step the resumed
/// executor resubmits is never dropped. A saga that is no longer parked has no
/// step the drop will remove at any revision.
#[test]
fn atomic_drop_loses_to_a_resume_and_never_drops_a_running_step() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-drop-resume");
        prepare_command_database(&path.0);
        let ports = open(&path.0, profile);
        let admitted = admit_running(&ports);
        let parked = block(&ports, &admitted);
        let queued = step_fixture(1, Some(fence(parked.fencing_token())));

        // Resume of a parked saga: next revision, next token, running again.
        let resumed = running(
            parked.revision().checked_next().unwrap(),
            parked.fencing_token().checked_next().unwrap(),
        );
        swap(
            &ports,
            SagaCompareExpectedV1::revision_only(parked.revision()),
            &resumed,
        );
        let before = history(&ports);
        assert_eq!(
            drop_blocked_step(&ports, &parked, &queued),
            SagaDropPendingOutcomeV1::Conflict(Some(Box::new(resumed.clone()))),
            "{profile:?}: the drop must lose its compare-and-swap to the resume"
        );
        assert_eq!(
            drop_blocked_step(&ports, &resumed, &queued),
            SagaDropPendingOutcomeV1::Conflict(Some(Box::new(resumed.clone()))),
            "{profile:?}: a running saga's step is never dropped"
        );
        assert_eq!(history(&ports), before);
        assert_eq!(ports.read_saga(saga_id()).unwrap(), Some(resumed.clone()));

        let resubmitted = step_fixture(1, Some(fence(resumed.fencing_token())));
        commit_step(&ports, profile, &resubmitted);
        assert_command_graph(&ports, &resubmitted);
    }
}

/// A drop that storage could not complete reports a retryable failure and
/// changes nothing; the same drop then completes.
#[test]
fn atomic_drop_that_storage_cannot_complete_changes_nothing_and_is_retryable() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-drop-unavailable");
        prepare_command_database(&path.0);
        let (admitted, parked) = parked_saga();
        let queued = step_fixture(1, Some(fence(parked.fencing_token())));
        {
            let ports = open(&path.0, profile);
            assert_eq!(admit_running(&ports), admitted);
            assert_eq!(block(&ports, &admitted), parked);
        }
        let ports = open_operational_completed_fixture(
            RedbStore::open_with_test_controller_and_commit_profile(
                &path.0,
                profile,
                RedbTestController::return_before_commit(
                    RedbTestOperation::ApplicationInstallationCampaign,
                ),
            )
            .unwrap(),
        );
        let before = history(&ports);
        let failed = ports
            .drop_pending_saga_step_if_no_terminal(
                parked.revision(),
                &dropped(
                    parked.revision().checked_next().unwrap(),
                    parked.fencing_token().checked_next().unwrap(),
                ),
                &queued.candidates,
            )
            .expect_err("the armed storage fault must surface");
        assert_eq!(
            failed.kind(),
            riffdb_storage_api::StorageErrorKind::Unavailable,
            "{profile:?}: a drop that did not commit is retryable"
        );
        assert_eq!(ports.read_saga(saga_id()).unwrap(), Some(parked.clone()));
        assert_eq!(history(&ports), before);
        assert!(!gate_held(&ports));
        assert!(matches!(
            drop_blocked_step(&ports, &parked, &queued),
            SagaDropPendingOutcomeV1::Dropped(_)
        ));
    }
}

const UNACKED_CRASH_PATH: &str = "RIFFDB_SAGA_DROP_UNACKED_CRASH_PATH";

#[test]
fn saga_drop_after_unacknowledged_step_crash_child() {
    use riffdb_storage_redb::RedbCheckpointTestPoint as Point;

    let Some(path) = std::env::var_os(UNACKED_CRASH_PATH).map(PathBuf::from) else {
        return;
    };
    let (controller, schedule) = RedbTestController::checkpoint_schedule();
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller_and_commit_profile(
            &path,
            RedbCommitProfile::Standard,
            controller,
        )
        .unwrap(),
    );
    let (_, parked) = parked_saga();
    let queued = step_fixture(1, Some(fence(parked.fencing_token())));
    schedule.arm(Point::BeforeJournalSync);
    let epoch =
        apply_unpublished_command_fixture(ports.begin_deferred_command_epoch().unwrap(), &queued);
    let _submitted = DeferredCommandEpoch::seal(epoch).unwrap();
    schedule.wait(Point::BeforeJournalSync);
    assert_eq!(
        drop_blocked_step(&ports, &parked, &queued),
        SagaDropPendingOutcomeV1::TerminalOutcomeExists
    );
    // What cancel writes next: keep the step and compensate. Its journal
    // frame chains from the step's unsynced frame.
    let compensating = saga_row(
        parked.revision().checked_next().unwrap(),
        parked.fencing_token().checked_next().unwrap(),
        SagaLifecycleStatusV1::Compensating,
        Some(pending_step()),
        true,
    );
    let writer = ports.shared_ports();
    let expected = parked.revision();
    let (submitted_tx, submitted_rx) = mpsc::channel();
    std::thread::spawn(move || {
        submitted_tx.send(()).unwrap();
        let _ = writer.compare_and_swap_saga(
            SagaCompareExpectedV1::revision_only(expected),
            &compensating,
        );
    });
    submitted_rx.recv().unwrap();
    // The process dies with the step's journal sync still held: neither the
    // step nor anything ordered after it was ever acknowledged.
    std::process::abort();
}

/// The drop saw a step whose commit group was never acknowledged, and the
/// process then died. Journal recovery is prefix-ordered: every frame names
/// its predecessor's hash and sequences, and replay stops at the first frame
/// that is incomplete or does not chain. So whatever survives, the saga write
/// that relied on the step cannot survive without the step.
#[test]
fn crash_after_a_drop_saw_an_unacknowledged_step_keeps_the_saga_and_the_step_consistent() {
    let path = TestDatabasePath::new("saga-drop-unacked-crash");
    prepare_command_database(&path.0);
    let (admitted, parked) = parked_saga();
    let queued = step_fixture(1, Some(fence(parked.fencing_token())));
    {
        let ports = open(&path.0, RedbCommitProfile::Standard);
        assert_eq!(admit_running(&ports), admitted);
        assert_eq!(block(&ports, &admitted), parked);
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(
            "v3_command_receipts::saga_step_fence::saga_drop_after_unacknowledged_step_crash_child",
        )
        .env(UNACKED_CRASH_PATH, &path.0)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_child_aborted(child.status, "drop after unacknowledged step");

    for _ in 0..2 {
        let ports = open(&path.0, RedbCommitProfile::Standard);
        let current = ports.read_saga(saga_id()).unwrap().expect("saga survives");
        let step_committed = matches!(
            ports.lookup_admission(queued.candidates.clone()).unwrap(),
            AdmissionLookupResultV1::Found(_)
        );
        assert!(
            current.pending_invocation().is_some(),
            "no recovery may show the step dropped: {current:?}"
        );
        if current.lifecycle_status() == SagaLifecycleStatusV1::Compensating {
            assert!(
                step_committed,
                "a saga write ordered after the step cannot survive without the step"
            );
        } else {
            assert_eq!(current, parked);
        }
        // Cancel issued again converges on the recovered state.
        if current == parked {
            assert_eq!(
                matches!(
                    drop_blocked_step(&ports, &parked, &queued),
                    SagaDropPendingOutcomeV1::TerminalOutcomeExists
                ),
                step_committed
            );
            return;
        }
    }
}

const CRASH_PHASE: &str = "RIFFDB_SAGA_DROP_CRASH_PHASE";
const CRASH_PATH: &str = "RIFFDB_SAGA_DROP_CRASH_PATH";
const CRASH_PROFILE: &str = "RIFFDB_SAGA_DROP_CRASH_PROFILE";
const CRASH_STEP_COMMITTED: &str = "RIFFDB_SAGA_DROP_CRASH_STEP_COMMITTED";

fn profile_name(profile: RedbCommitProfile) -> &'static str {
    match profile {
        RedbCommitProfile::Hardened => "hardened",
        RedbCommitProfile::Standard => "standard",
    }
}

/// The state every crash arm starts from, rebuilt identically by the child.
fn parked_saga() -> (StoredSagaInstanceV2, StoredSagaInstanceV2) {
    let admitted = running(SagaRevision::first(), SagaFencingToken::first());
    let parked = blocked(
        admitted.revision().checked_next().unwrap(),
        admitted.fencing_token(),
    );
    (admitted, parked)
}

#[test]
fn saga_drop_crash_child() {
    let Ok(phase) = std::env::var(CRASH_PHASE) else {
        return;
    };
    let path = PathBuf::from(std::env::var_os(CRASH_PATH).unwrap());
    let profile = match std::env::var(CRASH_PROFILE).unwrap().as_str() {
        "hardened" => RedbCommitProfile::Hardened,
        "standard" => RedbCommitProfile::Standard,
        _ => panic!("unknown closed commit profile"),
    };
    let operation = RedbTestOperation::ApplicationInstallationCampaign;
    let ports = open_operational_completed_fixture(
        match phase.as_str() {
            "before" => RedbStore::open_with_test_controller_and_commit_profile(
                &path,
                profile,
                RedbTestController::abort_before_commit(operation),
            ),
            "during" => RedbStore::open_with_test_controller_and_commit_profile(
                &path,
                profile,
                RedbTestController::abort_after_commit(operation),
            ),
            "after" => RedbStore::open_with_commit_profile(&path, profile),
            _ => panic!("unknown closed crash phase"),
        }
        .unwrap(),
    );
    let (_, parked) = parked_saga();
    let queued = step_fixture(1, Some(fence(parked.fencing_token())));
    let outcome = drop_blocked_step(&ports, &parked, &queued);
    // Reached only when no armed boundary was crossed: after the drop was
    // acknowledged, or when the drop wrote nothing because the step committed.
    let step_committed = std::env::var_os(CRASH_STEP_COMMITTED).is_some();
    assert_eq!(
        matches!(outcome, SagaDropPendingOutcomeV1::TerminalOutcomeExists),
        step_committed
    );
    assert!(
        step_committed || phase == "after",
        "the armed crash did not run"
    );
    std::process::exit(93);
}

/// `ADR-0378` obligation `crash-around-drop`.
///
/// A real process is killed before the drop's write, after the write reached
/// its durability lane, and after the drop was acknowledged, under both commit
/// profiles. Restart converges every time: either the saga is still parked
/// with its step pending and the drop can simply be issued again, or the drop
/// is durable, final, and repeating it changes nothing. A step that committed
/// before the drop is never dropped, and no step commits because of a crash.
#[test]
fn crash_around_cancel_drop_converges_without_a_dropped_committed_step() {
    for profile in PROFILES {
        for (phase, step_committed) in [
            ("before", false),
            ("during", false),
            ("after", false),
            ("before", true),
            ("during", true),
            ("after", true),
        ] {
            let label = format!("{profile:?}/{phase}/step_committed={step_committed}");
            let path = TestDatabasePath::new("saga-drop-crash");
            prepare_command_database(&path.0);
            let (admitted, parked) = parked_saga();
            let queued = step_fixture(1, Some(fence(parked.fencing_token())));
            {
                let ports = open(&path.0, profile);
                assert_eq!(admit_running(&ports), admitted);
                assert_eq!(block(&ports, &admitted), parked);
                if step_committed {
                    commit_step(&ports, profile, &queued);
                }
            }

            let mut child = Command::new(std::env::current_exe().unwrap());
            child
                .arg("--exact")
                .arg("v3_command_receipts::saga_step_fence::saga_drop_crash_child")
                .env(CRASH_PHASE, phase)
                .env(CRASH_PATH, &path.0)
                .env(CRASH_PROFILE, profile_name(profile))
                .stdin(Stdio::null());
            if step_committed {
                child.env(CRASH_STEP_COMMITTED, "1");
            }
            let child = child.output().unwrap();
            let crashed = !step_committed && phase != "after";
            if crashed {
                assert_child_aborted(child.status, &label);
            } else {
                assert_eq!(child.status.code(), Some(93), "{label}: {child:?}");
            }

            let dropped_state = dropped(
                parked.revision().checked_next().unwrap(),
                parked.fencing_token().checked_next().unwrap(),
            );
            // Recovery is idempotent: two restarts observe the same state.
            for restart in 0..2 {
                let ports = open(&path.0, profile);
                let current = ports.read_saga(saga_id()).unwrap().expect("saga survives");
                if step_committed {
                    assert_eq!(
                        current, parked,
                        "{label}: a committed step is never dropped"
                    );
                    assert_command_graph(&ports, &queued);
                    assert_eq!(
                        drop_blocked_step(&ports, &parked, &queued),
                        SagaDropPendingOutcomeV1::TerminalOutcomeExists,
                        "{label}"
                    );
                    continue;
                }
                assert_no_trace(&ports, &queued);
                if phase == "before" && restart == 0 {
                    // Nothing became durable: the saga is exactly as cancel
                    // read it, and the same drop now completes.
                    assert_eq!(current, parked, "{label}");
                    assert_eq!(
                        drop_blocked_step(&ports, &parked, &queued),
                        SagaDropPendingOutcomeV1::Dropped(Box::new(dropped_state.clone())),
                        "{label}"
                    );
                } else {
                    assert_eq!(current, dropped_state, "{label}: the drop is durable");
                    assert_eq!(
                        drop_blocked_step(&ports, &parked, &queued),
                        SagaDropPendingOutcomeV1::Conflict(Some(Box::new(dropped_state.clone()))),
                        "{label}: repeating a durable drop changes nothing"
                    );
                }
                assert_eq!(
                    recheck_first(&ports, profile, &queued),
                    Recheck::SagaFenceSuperseded,
                    "{label}: no step commits after the drop"
                );
                assert_no_trace(&ports, &queued);
            }
        }
    }
}

/// `successor` with its starter principal, starter lineage, or both replaced.
fn with_other_starter(
    successor: StoredSagaInstanceV2,
    principal: bool,
    lineage: bool,
) -> StoredSagaInstanceV2 {
    let mut parts = successor.to_parts();
    if principal {
        parts.starter_principal_id = ActorId::new("another-starter").unwrap();
    }
    if lineage {
        parts.starter_lineage_id = CapabilityId::from_bytes(uuid_bytes(0x7a)).unwrap();
    }
    parts.build().unwrap()
}

const OTHER_STARTERS: [(&str, bool, bool); 3] = [
    ("another starter principal", true, false),
    ("another starter lineage", false, true),
    ("another starter principal and lineage", true, true),
];

/// ADR-0430 decision 1 and its first review trigger: a saga's starter
/// principal and lineage are fixed at admission. A compare-and-swap or an
/// atomic drop whose successor names another starter loses to the stored row,
/// and writes nothing to the saga row or the history; the same transitions
/// with the stored starter still apply.
// req: SGC-009, WF-005
#[test]
fn a_saga_successor_naming_another_starter_is_refused() {
    for profile in PROFILES {
        let path = TestDatabasePath::new("saga-starter-immutable");
        prepare_command_database(&path.0);
        let (admitted, parked) = parked_saga();
        let queued = step_fixture(1, Some(fence(parked.fencing_token())));
        let ports = open(&path.0, profile);
        assert_eq!(admit_running(&ports), admitted);

        let before = history(&ports);
        let expected = SagaCompareExpectedV1::fenced(admitted.revision(), admitted.fencing_token());
        for (label, principal, lineage) in OTHER_STARTERS {
            let claimed = with_other_starter(
                running(
                    admitted.revision().checked_next().unwrap(),
                    admitted.fencing_token().checked_next().unwrap(),
                ),
                principal,
                lineage,
            );
            assert_eq!(
                ports.compare_and_swap_saga(expected, &claimed).unwrap(),
                SagaCasOutcomeV1::Conflict(Some(Box::new(admitted.clone()))),
                "{profile:?}: a compare-and-swap to {label} must lose to the stored row"
            );
        }
        assert_eq!(ports.read_saga(saga_id()).unwrap(), Some(admitted.clone()));
        assert_eq!(history(&ports), before);

        assert_eq!(block(&ports, &admitted), parked);
        let before = history(&ports);
        for (label, principal, lineage) in OTHER_STARTERS {
            let cancelled = with_other_starter(
                dropped(
                    parked.revision().checked_next().unwrap(),
                    parked.fencing_token().checked_next().unwrap(),
                ),
                principal,
                lineage,
            );
            assert_eq!(
                ports
                    .drop_pending_saga_step_if_no_terminal(
                        parked.revision(),
                        &cancelled,
                        &queued.candidates
                    )
                    .unwrap(),
                SagaDropPendingOutcomeV1::Conflict(Some(Box::new(parked.clone()))),
                "{profile:?}: a drop to {label} must lose to the stored row"
            );
        }
        assert_eq!(ports.read_saga(saga_id()).unwrap(), Some(parked.clone()));
        assert_eq!(history(&ports), before);
        assert!(!gate_held(&ports));
        assert!(matches!(
            drop_blocked_step(&ports, &parked, &queued),
            SagaDropPendingOutcomeV1::Dropped(_)
        ));
    }
}
