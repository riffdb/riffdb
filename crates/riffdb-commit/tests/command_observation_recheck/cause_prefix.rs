use super::*;
use riffdb_policy::{
    EventConsumerOperationTarget, OperationTenantScope, PolicyScopedView,
    resolve_event_row_authorities,
};
use riffdb_storage_api::AuthoritativePointReader;
use riffdb_types::{
    ContractLineage, EventConsumerName, QueryParameterHash, ReactiveModuleHash,
    ReactiveOperationName,
};
use std::sync::atomic::AtomicU8;

const TRIGGER: &str = r#"
  event TriggerRecorded {
    partition_by (org_id)
    policy_anchor current Document(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: uuid
  }
  command RecordTrigger {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input secret: string<64>
    idempotency_key request_key
    create Document(org_id, doc_id) as doc else Exists {}
    set doc.secret = secret
    set doc.published = false
    emit TriggerRecorded { org_id: org_id, doc_id: doc_id }
    return Recorded {}
  }
"#;

const SUBSCRIPTION: &str = "FixtureReaction";
const MODULE: ReactiveModuleHash = ReactiveModuleHash::from_bytes([42; 32]);

pub(super) fn permission(lineage: ContractLineage) -> CapabilityPermissionV1 {
    CapabilityPermissionV1::ConsumeContextualSubscription(
        lineage,
        MODULE,
        ReactiveOperationName::new(SUBSCRIPTION).unwrap(),
    )
}

#[derive(Default)]
struct FailOnceAfterPrefixAuthorization(AtomicU8);

impl AdministrationClock for FailOnceAfterPrefixAuthorization {
    fn now(&self) -> Result<Timestamp, AdministrationClockError> {
        if self
            .0
            .compare_exchange(1, 2, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            Err(AdministrationClockError)
        } else {
            Ok(timestamp(1_700_000_010))
        }
    }
}

struct ArmFailure {
    inner: CommandAuthorizer,
    clock: Arc<FailOnceAfterPrefixAuthorization>,
}

impl PostEvaluationCommandAuthorizer for ArmFailure {
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError> {
        let proof = self.inner.authorize()?;
        self.clock.0.store(1, Ordering::Release);
        Ok(proof)
    }
}

fn document_fields(doc: u8) -> Vec<(&'static str, CanonicalValue)> {
    vec![
        ("org_id", CanonicalValue::Uuid(ORG)),
        ("doc_id", CanonicalValue::Uuid([doc; 16])),
        ("secret", CanonicalValue::string(SECRET).unwrap()),
    ]
}

// req: TXN-002, RAP-007
#[test]
fn close_prefix_does_not_drive_protected_reaction_after_writer_stop() {
    assert_writer_stop_refuses_queued_reaction(false);
}

// req: TXN-002, RAP-007
#[test]
fn split_groups_do_not_drive_protected_reaction_after_writer_stop() {
    assert_writer_stop_refuses_queued_reaction(true);
}

fn assert_writer_stop_refuses_queued_reaction(split: bool) {
    let database =
        RecheckDatabase::create_with("cause-prefix-stop", 0x53, Some(("RecordTrigger", TRIGGER)));
    let (controller, pauses) = RedbTestController::checkpoint_schedule();
    let ports = database.open_with_controller(controller);
    let reads = ports.shared_ports();
    let clock = Arc::new(FailOnceAfterPrefixAuthorization::default());
    let coordinator = RunningCommandCoordinator::start_with_parallel_evaluation_fixture(
        CoordinatorWorkloadCapacity::new(16).unwrap(),
        ports,
        reads.clone(),
        Arc::new(ShardedConflictManager::new(ConflictManagerConfig::default()).unwrap()),
        Arc::new(FixedClock(timestamp(1_700_000_010))),
        Arc::new(SequentialUuidV7Source::new(0x200)),
        clock.clone(),
        Arc::new(FixedClock(timestamp(200))),
        Arc::new(SequentialUuidV7Source::new(0x800)),
        Arc::new(NoopCommitNotifications),
    )
    .unwrap();
    let mut harness = Harness::around(database, coordinator, pauses);
    let root_request =
        request_id_from_counter(harness.database.request_counter.load(Ordering::Relaxed));
    let seed = harness
        .execute(harness.prepare("RecordTrigger", document_fields(0x01)))
        .unwrap();
    let trigger_commit = reads
        .read_commit(committed_sequence(&seed))
        .unwrap()
        .unwrap();
    let event = &trigger_commit.events()[0];
    harness
        .execute(harness.grant("GrantDocument", 0x01))
        .unwrap();

    let bundle = &harness.database.checked_bundle;
    let fixture = authorization_fixture(bundle, harness.database.capability_seed);
    let plan = harness.database.plans["RecordTrigger"].plan();
    let mut trigger_input = document_fields(0x01);
    trigger_input.push(("request_key", CanonicalValue::string("trigger").unwrap()));
    let partition =
        derive_input_command_facts(plan, input_record(plan.input().record(), trigger_input))
            .unwrap()
            .partition_key()
            .clone();
    let resolver = fixture.current_capability_resolver();
    let Decision::Allow(proof) = CurrentAuthorizer::new(
        &resolver,
        &FixedClock(timestamp(200)),
        &NoopAuthorizationTelemetry,
        database_id(),
        environment(),
    )
    .authorize(
        fixture.authenticated_principal(),
        OperationRequest::execute_contextual_reaction(EventConsumerOperationTarget::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            MODULE,
            ReactiveOperationName::new(SUBSCRIPTION).unwrap(),
            QueryParameterHash::from_bytes([2; 32]),
            EventConsumerName::new("fixture-worker").unwrap(),
            OperationTenantScope::global_only(),
            partition,
        )),
    )
    .unwrap() else {
        panic!("fixture must authorize its reaction")
    };
    let source = event.policy_anchor().unwrap().source().entity_type_id();
    let (authorities, token) =
        resolve_event_row_authorities(&proof, bundle.bundle(), &[source]).unwrap();
    let policy = PolicyScopedView::new(authorities, token);
    assert!(policy.has_row_policy_grant());

    let (first_command, first_input) = if split {
        // A cascade takes the separate compatibility-group path rather than
        // the transaction-local serial epoch used by overlapping creates.
        let album = CanonicalValue::Uuid([0x25; 16]);
        harness.expect_outcome(
            "CreateAlbum",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("album_id", album.clone()),
                ("body", CanonicalValue::string("album").unwrap()),
            ],
            "AlbumCreated",
        );
        (
            "DeleteAlbum",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("album_ids", CanonicalValue::list(vec![album]).unwrap()),
            ],
        )
    } else {
        ("CreateDocument", document_fields(0x24))
    };
    let holder = harness.holder(0x23);
    let first = harness
        .runtime
        .block_on(harness.database.prepare_with_authorizer(
            &harness.inspector,
            first_command,
            "failed-prefix".to_owned(),
            first_input.clone(),
            harness.database.capability_seed,
            |inner| {
                Box::new(ArmFailure {
                    inner,
                    clock: clock.clone(),
                })
            },
        ));
    let reaction = harness
        .prepare(first_command, first_input)
        .with_protected_cause(
            event.event_id(),
            root_request,
            trigger_commit.partition_hash(),
            timestamp(200),
            Arc::new(policy),
            bundle,
        )
        .unwrap();

    let [held, duplicate, first, reaction] =
        harness.try_execute_queued_behind_held_writer(holder, first, reaction);
    let held = held.unwrap();
    assert_eq!(
        committed_sequence(&held),
        committed_sequence(&duplicate.unwrap())
    );
    assert_eq!(
        clock.0.load(Ordering::Acquire),
        2,
        "the prefix audit must consume the injected fault"
    );
    assert_eq!(
        first.unwrap_err().kind(),
        CommandExecutionErrorKind::InternalDefect
    );
    assert_eq!(
        harness.executor.lifecycle_state(),
        riffdb_commit::CoordinatorLifecycleState::Stopped
    );
    assert_eq!(
        reaction
            .expect_err("stopped writer must not run the carried reaction")
            .kind(),
        CommandExecutionErrorKind::CoordinatorStopped
    );
    harness.coordinator.take().unwrap().shutdown().unwrap();
    let next = CommitSequence::new(committed_sequence(&held).get() + 1).unwrap();
    assert!(
        reads.read_commit(next).unwrap().is_none(),
        "the failed prefix and carried reaction must both be absent"
    );
}
