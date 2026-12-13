// req: RAP-007
// ADR-0424 decision 4 and Amendment 1 on the published lane: a cascade
// predecessor read that finds hidden a delete binding its discovery showed is
// a visibility change between two reads. The attempt treats it as a changed
// decision and evaluates again from a fresh discovery, within the attempt
// budget; it never reports a storage failure.
use std::num::NonZeroU16;

use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizationClock, AuthorizationClockError,
    CommandExecutionClass, CommandPolicyView, CurrentAuthorizer, Decision,
    NoopAuthorizationTelemetry, OperationRequest, UntrustedInvocationClaims,
    resolve_command_row_authorities,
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
    field body: string<4096>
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
    input doc_ids: list<uuid, 1..2>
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
/// Document and note ids.
const DOCS: [([u8; 16], [u8; 16]); 2] = [([0x42; 16], [0x43; 16]), ([0x44; 16], [0x45; 16])];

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

/// Evidence whose every relationship probe matches more entries than the
/// evidence bound, as a probe prefix shared by more than 4,096 rows does.
struct OverWideEvidence;

impl SnapshotPolicyEvidence for OverWideEvidence {
    fn read_policy_evidence(
        &mut self,
        _: &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
        Err(StorageError::new(StorageErrorKind::LimitExceeded, None))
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
            decider.begin(request, &mut OverWideEvidence)?;
        }
        let mut builder = ReadSnapshotBuilder::new(request, None).map_err(invalid)?;
        for (index, target) in request.binding_targets().iter().enumerate() {
            let observation = world.observe(target);
            let hidden = match (decider.as_mut(), &observation) {
                (Some(decider), EntityObservation::Present(record)) => {
                    decider.decide(EntityObservationPosition::Binding(index), record, &mut OverWideEvidence)?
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
            decider.finish(&mut OverWideEvidence)?;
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
    /// Per document: its row while open, its row while closed, its note
    /// and the note's `by_doc` entry.
    documents: Vec<[StoredEntityRecordV1; 3]>,
    entries: Vec<IndexRangeEntry>,
}

impl DiscoveryFixture {
    /// A `DeleteDoc` over the first `count` documents of [`DOCS`].
    fn new(count: usize) -> Self {
        Self::with_source(count, DISCOVERY_SOURCE)
    }

    fn with_source(count: usize, source: &str) -> Self {
        let compiled = compile_contract_source(source).expect("discovery contract");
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
        let documents = &DOCS[..count];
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
                        riffdb_types::CanonicalList::new(
                            documents
                                .iter()
                                .map(|(doc, _)| CanonicalValue::Uuid(*doc))
                                .collect(),
                        )
                        .expect("doc list"),
                    ),
                ),
            ],
        );
        let facts = derive_input_command_facts(plan, input.clone()).expect("facts");
        let request = crate::command_admission::snapshot_request_for_test(&resolved, &facts);
        let context = Self::row_policy_context(&bundle, plan, facts.partition_key().clone());
        let mut state = pending_attempt(resolved, input, request.clone());
        state.core.row_policy = context;

        let schema = bundle.bundle().schema();
        let entity = |name: &str| {
            schema
                .entities()
                .iter()
                .find(|entity| entity.name() == name)
                .expect("fixture entity")
        };
        let binding = DurableKeySchemaBindingV1::from_plan(request.plan());
        let doc_entity = entity("Doc");
        let note_entity = entity("Note");
        let index = note_entity
            .indexes()
            .iter()
            .find(|index| index.name() == "by_doc")
            .expect("by_doc");
        let stored = |entity: &riffdb_contract_ir::EntitySchema,
                      key: Vec<CanonicalValue>,
                      record: CanonicalRecord| {
            let key = entity.primary_key().encode_entity(&key).expect("key");
            StoredEntityRecordV1::new(
                EntityTarget::new(entity.id(), key).expect("target"),
                EntityVersion::first(),
                bundle.contract_version(),
                binding.clone(),
                record,
            )
            .expect("row")
        };
        let mut rows = Vec::new();
        let mut entries = Vec::new();
        for (doc, note) in documents {
            let doc_key = vec![CanonicalValue::Uuid(ORG), CanonicalValue::Uuid(*doc)];
            let doc_row = |open: bool| {
                stored(
                    doc_entity,
                    doc_key.clone(),
                    input_record(
                        doc_entity.record(),
                        [
                            ("org_id", CanonicalValue::Uuid(ORG)),
                            ("doc_id", CanonicalValue::Uuid(*doc)),
                            ("open", CanonicalValue::Bool(open)),
                            (
                                "body",
                                CanonicalValue::string("d".repeat(4096)).expect("body"),
                            ),
                        ],
                    ),
                )
            };
            let note_record = input_record(
                note_entity.record(),
                [
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("doc_id", CanonicalValue::Uuid(*doc)),
                    ("note_id", CanonicalValue::Uuid(*note)),
                    ("body", CanonicalValue::string("note").expect("body")),
                ],
            );
            let note_row = stored(
                note_entity,
                vec![
                    CanonicalValue::Uuid(ORG),
                    CanonicalValue::Uuid(*doc),
                    CanonicalValue::Uuid(*note),
                ],
                note_record.clone(),
            );
            let values = riffdb_contract_ir::encode_operational_index_values_v1(index, &note_record)
                .expect("index values");
            entries.push(
                IndexRangeEntry::new(
                    index.id(),
                    index
                        .key_schema()
                        .encode_index(&values, note_row.target().key().clone())
                        .expect("entry key"),
                    CanonicalRecord::new(vec![]).expect("cover"),
                )
                .expect("entry"),
            );
            rows.push([doc_row(true), doc_row(false), note_row]);
        }
        Self {
            bundle,
            state: Some(state),
            documents: rows,
            entries,
        }
    }

    /// The committed state with each document open or closed.
    fn world(&self, open: &[bool]) -> World {
        assert_eq!(open.len(), self.documents.len());
        let mut rows = Vec::new();
        for ([opened, closed, note], open) in self.documents.iter().zip(open) {
            rows.push(if *open { opened.clone() } else { closed.clone() });
            rows.push(note.clone());
        }
        World {
            rows,
            entries: self.entries.clone(),
        }
    }

    fn row_policy_context(
        bundle: &ValidatedContractBundle,
        plan: &CommandPlan,
        partition: riffdb_types::PartitionKey,
    ) -> CommandPolicyView {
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
        let (authorities, token) =
            resolve_command_row_authorities(&execution, bundle.bundle()).expect("row policy context");
        let view = CommandPolicyView::new(authorities, token);
        assert!(view.is_protected());
        view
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
    let fixture = DiscoveryFixture::new(1);
    let worlds = vec![fixture.world(&[true]), fixture.world(&[true])];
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
    let fixture = DiscoveryFixture::new(1);
    let worlds = vec![
        fixture.world(&[true]),
        fixture.world(&[false]),
        fixture.world(&[false]),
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
fn a_cascade_reread_that_shows_a_hidden_delete_evaluates_the_command_again() {
    // The first document is visible throughout, so discovery asks for its
    // note; the second is hidden at discovery and visible at the reread,
    // whose request does not hold that document's note.
    let fixture = DiscoveryFixture::new(2);
    let worlds = vec![
        fixture.world(&[true, false]),
        fixture.world(&[true, true]),
        fixture.world(&[true, true]),
        fixture.world(&[true, true]),
    ];
    let (fixture, result, calls) = fixture.run(worlds);
    let Ok(CommandAttemptResolution::Evaluated(attempt)) = result else {
        panic!("a changed decision evaluates again, never an integrity stop: {result:?}");
    };
    assert_eq!(
        calls, 4,
        "discovery, the changed reread, a fresh discovery and its predecessor read"
    );
    assert_eq!(fixture.outcome_name(&attempt), "Deleted");
    assert_eq!(
        attempt.evaluated().mutations().len(),
        4,
        "both documents and both notes are deleted"
    );
    assert_eq!(attempt.state.completed_attempts, 2);
}

#[test]
fn a_visibility_that_keeps_changing_exhausts_the_attempt_budget() {
    let fixture = DiscoveryFixture::new(1);
    let worlds = (0..MAX_COMMAND_EVALUATION_ATTEMPTS_V1)
        .flat_map(|_| [fixture.world(&[true]), fixture.world(&[false])])
        .collect();
    let (_, result, calls) = fixture.run(worlds);
    assert!(
        matches!(result, Err(CommandAttemptError::RetryBudgetExhausted)),
        "a visibility that changes on every attempt exhausts the budget: {result:?}"
    );
    assert_eq!(calls, 2 * MAX_COMMAND_EVALUATION_ATTEMPTS_V1);
}

// A relationship probe that matches more entries than the evidence bound
// proves nothing for a present row, exactly as no probe runs for a missing
// key: both answer the missing-key outcome, never a storage limit.
#[test]
fn an_over_wide_relationship_probe_answers_as_a_missing_key() {
    let source = DISCOVERY_SOURCE.replace(
        "allow read when open == true\n    allow delete when open == true",
        "allow read when exists Note.by_doc(org_id, doc_id)\n    allow delete when exists Note.by_doc(org_id, doc_id)",
    );
    assert_ne!(source, DISCOVERY_SOURCE);
    let fixture = DiscoveryFixture::with_source(1, &source);
    let worlds = vec![fixture.world(&[true])];
    let (fixture, result, calls) = fixture.run(worlds);
    let Ok(CommandAttemptResolution::Evaluated(present)) = result else {
        panic!("an unprovable row is hidden, never a limit: {result:?}");
    };
    assert_eq!(calls, 1, "a hidden delete reads no cascade predecessors");
    assert_eq!(fixture.outcome_name(&present), "Missing");

    let fixture = DiscoveryFixture::with_source(1, &source);
    let missing = World {
        rows: Vec::new(),
        entries: Vec::new(),
    };
    let (fixture, result, _) = fixture.run(vec![missing]);
    let Ok(CommandAttemptResolution::Evaluated(absent)) = result else {
        panic!("a missing key evaluates: {result:?}");
    };
    assert_eq!(fixture.outcome_name(&absent), "Missing");
    assert_eq!(
        present.evaluated().outcome(),
        absent.evaluated().outcome(),
        "the unprovable row and the missing key answer alike"
    );
}

/// A read view whose stored capability is gone and whose rows then exceed
/// the read-state bound.
struct StaleCapabilityOverLimitReader;

struct MissingCapability;

impl SnapshotPolicyEvidence for MissingCapability {
    fn read_policy_evidence(
        &mut self,
        request: &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
        TransactionCurrentPolicyStateV1::new(request, None, vec![false; request.lookups().len()])
            .map_err(invalid)
    }
}

impl SnapshotReader for StaleCapabilityOverLimitReader {
    fn read_snapshot(&self, _: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        Err(StorageError::new(StorageErrorKind::InvariantViolation, None))
    }

    fn read_decided_snapshot_group(
        &self,
        requests: Vec<(SnapshotRequest, Option<&mut dyn SnapshotObservationDecider>)>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        for (request, decider) in requests {
            decider
                .expect("a protected read is decided")
                .begin(&request, &mut MissingCapability)?;
        }
        Err(StorageError::new(StorageErrorKind::LimitExceeded, None))
    }
}

// ADR-0424 decision 5: the read-only lane proves the stored capability before
// any row is read, so a stale capability answers AuthorizationDenied even
// when the rows would then exceed the read-state bound.
#[test]
fn a_read_only_lane_refuses_a_stale_capability_before_any_read_limit() {
    let mut fixture = DiscoveryFixture::new(1);
    let state = fixture.state.take().expect("fixture state");
    let result = crate::read_only_execution::read_protected_snapshot(
        &StaleCapabilityOverLimitReader,
        &state.resolved_plan,
        &state.row_policy,
        state.snapshot_request.clone(),
    );
    assert!(
        matches!(
            result,
            Err(crate::read_only_execution::ProtectedReadError::Refused)
        ),
        "a stale capability is refused before any storage limit answers"
    );
}

// A decision retains only the fields its policy reads, never the row.
#[test]
fn a_decision_retains_only_the_fields_its_policy_reads() {
    let mut fixture = DiscoveryFixture::new(1);
    let state = fixture.state.take().expect("fixture state");
    let row = fixture.documents[0][0].clone();
    let mut decider = observation_decider(&state, None, &[]);
    decider
        .begin(&state.snapshot_request, &mut OverWideEvidence)
        .expect("begin");
    assert_eq!(
        decider
            .decide(EntityObservationPosition::Binding(0), &row, &mut OverWideEvidence)
            .expect("decide"),
        SnapshotRowVisibility::Visible
    );
    let crate::command_observation_policy::ObservationVerdict::Proceed(decisions) =
        decider.into_read().verdict
    else {
        panic!("a visible row proceeds");
    };
    let doc = fixture
        .bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Doc")
        .expect("Doc");
    let open = doc
        .record()
        .fields()
        .iter()
        .find(|field| field.name() == "open")
        .expect("open")
        .id();
    assert_eq!(decisions.retained_fields_for_test(), vec![vec![open]]);
}
