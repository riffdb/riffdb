// req: RAP-007
// ADR-0424 decision 4 and Amendment 1 on the published lane: a cascade
// predecessor read that finds hidden a delete binding its discovery showed is
// a visibility change between two reads. The attempt treats it as a changed
// decision and evaluates again from a fresh discovery, within the attempt
// budget; it never reports a storage failure.
use std::num::NonZeroU16;

use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizationClock, AuthorizationClockError,
    CommandExecutionClass, CurrentAuthorizer, Decision, NoopAuthorizationTelemetry,
    OperationRequest, UntrustedInvocationClaims, resolve_authorized_command_row_policy_context,
};
use riffdb_storage_api::{
    EntityObservationPosition, IndexRangeEntry, ReadSnapshotBuilder, SnapshotObservationDecider,
    SnapshotPolicyEvidence, SnapshotRowVisibility, StorageValueError,
    TransactionCurrentPolicyRequestV1, TransactionCurrentPolicyStateV1,
};
use riffdb_testkit::authorization::{
    AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
};
use riffdb_types::{
    ApplicationRoleHash, Audience, CapabilityGrantV1, CapabilityPermissionKindV1,
    CapabilityPermissionV1, CapabilityPermissionsV1, CapabilityPrincipalFactsV1,
    CapabilityRowPolicyBindingV1, CapabilityRowPolicyGrantV1, CapabilityRowPolicyOperationV1,
    IndexEpochPosition, PartitionScopeV1, RowPolicyName,
};

const DISCOVERY_SOURCE: &str = r#"
contract DiscoveryVisibility version 1 {
  entity Doc {
    key (org_id: uuid, doc_id: uuid)
    field open: bool
    delete_policy cascade {
      relationship Note.note_doc using Note.by_doc maximum 4
    }
  }
  entity Note {
    key (org_id: uuid, doc_id: uuid, note_id: uuid)
    field body: string<16>
    index by_doc (org_id, doc_id)
    reference note_doc (org_id, doc_id) -> Doc(org_id, doc_id)
    delete_policy no_inbound
  }
  aggregate Docs {
    root Doc
    child Note
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  row policy DocAccess on Doc {
    allow read when open == true
    allow delete when open == true
  }
  bulk command DeleteDoc {
    input request_key: string<128>
    input org_id: uuid
    input doc_ids: list<uuid, 1..1>
    idempotency_key request_key
    for doc_id in doc_ids {
      delete Doc(org_id, doc_id) as doc else Missing {}
        cascade TooManyNotes {}
    }
    return Deleted {}
  }
}
"#;

const ORG: [u8; 16] = [0x41; 16];
const DOC: [u8; 16] = [0x42; 16];
const NOTE: [u8; 16] = [0x43; 16];

struct FixedAuthorizationClock(Timestamp);

impl AuthorizationClock for FixedAuthorizationClock {
    fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
        Ok(self.0)
    }
}

/// The state one read sees: committed rows and index entries.
#[derive(Clone)]
struct World {
    rows: Vec<StoredEntityRecordV1>,
    entries: Vec<IndexRangeEntry>,
}

impl World {
    fn observe(&self, target: &EntityTarget) -> EntityObservation {
        self.rows
            .iter()
            .find(|row| row.target() == target)
            .map_or_else(
                || EntityObservation::Absent(target.clone()),
                |row| EntityObservation::Present(row.clone()),
            )
    }
}

struct NoEvidence;

impl SnapshotPolicyEvidence for NoEvidence {
    fn read_policy_evidence(
        &mut self,
        _: &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
        Err(StorageError::new(StorageErrorKind::InvariantViolation, None))
    }
}

fn invalid(_: StorageValueError) -> StorageError {
    StorageError::new(StorageErrorKind::InvariantViolation, None)
}

/// Serves each successive read from the next scheduled world, deciding
/// present binding rows in that read as a storage read view does.
struct WorldReader {
    worlds: Vec<World>,
    calls: Cell<usize>,
}

impl WorldReader {
    fn read_one(
        &self,
        request: &SnapshotRequest,
        mut decider: Option<&mut dyn SnapshotObservationDecider>,
    ) -> Result<ReadSnapshot, StorageError> {
        let call = self.calls.get();
        self.calls.set(call + 1);
        let world = self.worlds.get(call).expect("scheduled world");
        if let Some(decider) = decider.as_mut() {
            decider.begin(request)?;
        }
        let mut builder = ReadSnapshotBuilder::new(request, None).map_err(invalid)?;
        for (index, target) in request.binding_targets().iter().enumerate() {
            let observation = world.observe(target);
            let hidden = match (decider.as_mut(), &observation) {
                (Some(decider), EntityObservation::Present(record)) => {
                    decider.decide(EntityObservationPosition::Binding(index), record, &mut NoEvidence)?
                        == SnapshotRowVisibility::Hidden
                }
                _ => false,
            };
            if hidden {
                builder.push_hidden_binding(observation)
            } else {
                builder.push_binding(observation)
            }
            .map_err(invalid)?;
        }
        assert!(request.root_validation_targets().is_empty());
        for target in request.cascade_targets() {
            builder
                .push_cascade_predecessor(world.observe(target))
                .map_err(invalid)?;
        }
        for target in request.range_targets() {
            let mut range = builder
                .begin_range(target.clone(), IndexEpochPosition::BeforeFirst)
                .map_err(invalid)?;
            if decider
                .as_ref()
                .is_none_or(|decider| decider.reads_range_entries(target))
            {
                for entry in world
                    .entries
                    .iter()
                    .filter(|entry| entry.key().as_bytes().starts_with(target.prefix().as_bytes()))
                {
                    range.push_entry(entry.clone()).map_err(invalid)?;
                }
            }
            range.finish().map_err(invalid)?;
        }
        if let Some(decider) = decider.as_mut() {
            decider.finish(&mut NoEvidence)?;
        }
        builder.finish().map_err(invalid)
    }
}

impl SnapshotReader for WorldReader {
    fn read_snapshot(&self, request: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        self.read_one(&request, None)
    }

    fn read_decided_snapshot_group(
        &self,
        requests: Vec<(SnapshotRequest, Option<&mut dyn SnapshotObservationDecider>)>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        requests
            .into_iter()
            .map(|(request, decider)| self.read_one(&request, decider))
            .collect()
    }
}

struct DiscoveryFixture {
    bundle: ValidatedContractBundle,
    state: Option<PendingCommandAttempts>,
    open: World,
    closed: World,
}

impl DiscoveryFixture {
    fn new() -> Self {
        let compiled = compile_contract_source(DISCOVERY_SOURCE).expect("discovery contract");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("bundle");
        let plan = bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "DeleteDoc")
            .expect("DeleteDoc");
        let reference = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let stored = bundle.to_stored().expect("stored bundle");
        let repository = LineageRepository {
            active: ActiveCatalogPointerV1::from_bundle(&stored),
            bundles: vec![stored],
        };
        let resolved = resolve_executable_plan(&repository, &reference).expect("resolved");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_key",
                    CanonicalValue::string("discovery-flip").expect("key"),
                ),
                ("org_id", CanonicalValue::Uuid(ORG)),
                (
                    "doc_ids",
                    CanonicalValue::List(
                        riffdb_types::CanonicalList::new(vec![CanonicalValue::Uuid(DOC)])
                            .expect("doc list"),
                    ),
                ),
            ],
        );
        let facts = derive_input_command_facts(plan, input.clone()).expect("facts");
        let request = crate::command_admission::snapshot_request_for_test(&resolved, &facts);
        let context = Self::row_policy_context(&bundle, plan, facts.partition_key().clone());
        let mut state = pending_attempt(resolved, input, request.clone());
        state.core.row_policy = Some(context);

        let schema = bundle.bundle().schema();
        let entity = |name: &str| {
            schema
                .entities()
                .iter()
                .find(|entity| entity.name() == name)
                .expect("fixture entity")
        };
        let binding = DurableKeySchemaBindingV1::from_plan(request.plan());
        let note_binding = binding.clone();
        let doc_entity = entity("Doc");
        let doc = |open: bool| {
            let record = input_record(
                doc_entity.record(),
                [
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("doc_id", CanonicalValue::Uuid(DOC)),
                    ("open", CanonicalValue::Bool(open)),
                ],
            );
            StoredEntityRecordV1::new(
                request.binding_targets()[0].clone(),
                EntityVersion::first(),
                bundle.contract_version(),
                binding.clone(),
                record,
            )
            .expect("doc row")
        };
        let note_entity = entity("Note");
        let note_record = input_record(
            note_entity.record(),
            [
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("doc_id", CanonicalValue::Uuid(DOC)),
                ("note_id", CanonicalValue::Uuid(NOTE)),
                ("body", CanonicalValue::string("note").expect("body")),
            ],
        );
        let note_key = note_entity
            .primary_key()
            .encode_entity(&[
                CanonicalValue::Uuid(ORG),
                CanonicalValue::Uuid(DOC),
                CanonicalValue::Uuid(NOTE),
            ])
            .expect("note key");
        let index = note_entity
            .indexes()
            .iter()
            .find(|index| index.name() == "by_doc")
            .expect("by_doc");
        let values = riffdb_contract_ir::encode_operational_index_values_v1(index, &note_record)
            .expect("index values");
        let entry = IndexRangeEntry::new(
            index.id(),
            index
                .key_schema()
                .encode_index(&values, note_key.clone())
                .expect("entry key"),
            CanonicalRecord::new(vec![]).expect("cover"),
        )
        .expect("entry");
        let note = StoredEntityRecordV1::new(
            EntityTarget::new(note_entity.id(), note_key).expect("note target"),
            EntityVersion::first(),
            bundle.contract_version(),
            note_binding,
            note_record,
        )
        .expect("note row");
        let world = |open: bool| World {
            rows: vec![doc(open), note.clone()],
            entries: vec![entry.clone()],
        };
        Self {
            open: world(true),
            closed: world(false),
            bundle,
            state: Some(state),
        }
    }

    fn row_policy_context(
        bundle: &ValidatedContractBundle,
        plan: &CommandPlan,
        partition: riffdb_types::PartitionKey,
    ) -> riffdb_policy::AuthorizedCommandRowPolicyContextV1 {
        let lineage = bundle.lineage().clone();
        let role = ApplicationRoleHash::from_bytes([0x63; 32]);
        let doc = bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Doc")
            .expect("Doc")
            .id();
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(vec![
                CapabilityPermissionV1::InvokeCommand(lineage.clone(), plan.command_id()),
                CapabilityPermissionV1::ApplicationRoleIdentity(role),
                CapabilityPermissionV1::unparameterized(
                    CapabilityPermissionKindV1::AdministerCapabilities,
                )
                .expect("administer"),
            ])
            .expect("permissions"),
            Vec::new(),
            NonZeroU16::new(64).expect("row bound"),
            Vec::new(),
        )
        .expect("grant")
        .with_row_policy(
            CapabilityRowPolicyGrantV1::new(
                role,
                CapabilityPrincipalFactsV1::empty(),
                vec![
                    CapabilityRowPolicyBindingV1::new(
                        lineage,
                        RowPolicyName::new("DocAccess").expect("policy"),
                        doc,
                        vec![
                            CapabilityRowPolicyOperationV1::Read,
                            CapabilityRowPolicyOperationV1::Delete,
                        ],
                    )
                    .expect("binding"),
                ],
            )
            .expect("row policy grant"),
        )
        .expect("row policy capability");
        let environment = Environment::new("development").expect("environment");
        let fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
            database_id(),
            environment.clone(),
            ActorId::new(PRINCIPAL).expect("principal"),
            ActorKind::Service,
            Audience::new("riffdb-discovery-visibility").expect("audience"),
            AuthorizationFixtureTimes::new(
                Timestamp::new(100, 0).expect("issued"),
                Timestamp::new(300, 0).expect("expires"),
                Timestamp::new(150, 0).expect("authenticated"),
            ),
            grant,
        ))
        .expect("authorization fixture");
        let resolver = fixture.current_capability_resolver();
        let decision = CurrentAuthorizer::new(
            &resolver,
            &FixedAuthorizationClock(Timestamp::new(200, 0).expect("now")),
            &NoopAuthorizationTelemetry,
            database_id(),
            environment,
        )
        .authorize(
            fixture.authenticated_principal(),
            OperationRequest::execute_command(
                bundle.lineage().clone(),
                plan.contract_version(),
                plan.command_id(),
                CommandExecutionClass::Mutation,
                partition,
            ),
        )
        .expect("authorize");
        let Decision::Allow(proof) = decision else {
            panic!("the capability allows DeleteDoc");
        };
        let execution = proof
            .into_command_execution(
                UntrustedInvocationClaims::new(None, None, None, None, None),
                AgentSessionAdmissionPolicy::Discard,
            )
            .expect("command execution");
        resolve_authorized_command_row_policy_context(&execution, bundle.bundle())
            .expect("row policy context")
            .expect("protected context")
    }

    fn outcome_name(&self, attempt: &EvaluatedCommandAttempt) -> String {
        let outcome = attempt.evaluated().outcome().outcome_id();
        self.bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "DeleteDoc")
            .expect("DeleteDoc")
            .outcomes()
            .iter()
            .find(|candidate| candidate.id() == outcome)
            .expect("declared outcome")
            .name()
            .to_owned()
    }

    fn run(
        mut self,
        worlds: Vec<World>,
    ) -> (
        Self,
        Result<CommandAttemptResolution, CommandAttemptError>,
        usize,
    ) {
        let reader = WorldReader {
            worlds,
            calls: Cell::new(0),
        };
        let state = self.state.take().expect("one run per fixture");
        let repository = ScriptedRepository::new(
            state.lookup_candidates.clone(),
            AdmissionLookupResultV1::Found(Box::new(StoredAdmissionStateV1::Pending(
                state.commit_context.pending().clone(),
            ))),
            Rc::new(RefCell::new(Vec::new())),
        );
        let conflicts = manager();
        let result = runtime().block_on(evaluate_next_command_attempt(
            state,
            &repository,
            &reader,
            &conflicts,
        ));
        (self, result, reader.calls.get())
    }
}

#[test]
fn a_shown_delete_reads_its_cascade_predecessors_and_deletes() {
    let fixture = DiscoveryFixture::new();
    let worlds = vec![fixture.open.clone(), fixture.open.clone()];
    let (fixture, result, calls) = fixture.run(worlds);
    let Ok(CommandAttemptResolution::Evaluated(attempt)) = result else {
        panic!("a visible delete evaluates: {result:?}");
    };
    assert_eq!(calls, 2, "discovery and one cascade predecessor read");
    assert_eq!(fixture.outcome_name(&attempt), "Deleted");
    assert_eq!(attempt.state.completed_attempts, 1);
}

#[test]
fn a_cascade_reread_that_hides_a_shown_delete_evaluates_the_command_again() {
    let fixture = DiscoveryFixture::new();
    let worlds = vec![
        fixture.open.clone(),
        fixture.closed.clone(),
        fixture.closed.clone(),
    ];
    let (fixture, result, calls) = fixture.run(worlds);
    let Ok(CommandAttemptResolution::Evaluated(attempt)) = result else {
        panic!("a changed decision evaluates again, never a storage failure: {result:?}");
    };
    assert_eq!(calls, 3, "discovery, the changed reread, a fresh discovery");
    // The fresh discovery hides the row, so the delete answers as a missing
    // key and reads no cascade predecessors.
    assert_eq!(fixture.outcome_name(&attempt), "Missing");
    assert!(attempt.evaluated().mutations().is_empty());
    assert_eq!(
        attempt.state.completed_attempts, 2,
        "the changed decision spends one attempt"
    );
}

#[test]
fn a_visibility_that_keeps_changing_exhausts_the_attempt_budget() {
    let fixture = DiscoveryFixture::new();
    let worlds = (0..MAX_COMMAND_EVALUATION_ATTEMPTS_V1)
        .flat_map(|_| [fixture.open.clone(), fixture.closed.clone()])
        .collect();
    let (_, result, calls) = fixture.run(worlds);
    assert!(
        matches!(result, Err(CommandAttemptError::RetryBudgetExhausted)),
        "a visibility that changes on every attempt exhausts the budget: {result:?}"
    );
    assert_eq!(calls, 2 * MAX_COMMAND_EVALUATION_ATTEMPTS_V1);
}
