use super::*;

// ---------------------------------------------------------------------------
// Covering-index durability and the startup/read detection asymmetry.
//
// SPEC.md states that for a V14 covering index the coordinator MUST derive the
// exact canonical covered record from the entity post-image, and that
// "missing, stale, malformed, duplicate, wrong-lineage, or non-derivable
// coverage is corruption and MUST fail closed without entity-read fallback".
// The read path enforces exactly that: it hard-checks the stored cover
// field-ID set against the plan's and returns a backend-integrity error on any
// disagreement.
//
// Startup structural evidence does not. `inspect_index_row` checks key decode,
// value decode, and the schema-binding cross-link, and nothing else — it has
// no contract in scope, so it cannot know what an entry's cover should be.
// These two arms hold both halves of that asymmetry in place: a complete cover
// survives a full close and reopen and serves its covered read, and an
// incomplete cover survives every startup check and is caught only by the
// read. The second arm is the durable evidence that a database in this state
// reports healthy.
// ---------------------------------------------------------------------------

/// The live application contract: `by_board_project_status` covers three
/// fields and the board pages already compile to covered plans against it.
const COVERED_CONTRACT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/app-baseline/contracts/ticketdesk.riff"
));

/// A board page: a covered plan over `by_board_project_status`.
const COVERED_BOARD_QUERY: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../queries/ticketdesk/board_page_450.riffq"
));

const COVERED_ORGANIZATION: [u8; 16] = [0x11; 16];
const COVERED_PROJECT: [u8; 16] = [0x22; 16];

/// Which cover a fixture entry carries.
#[derive(Clone, Copy, Eq, PartialEq)]
enum FixtureCover {
    /// Exactly the declared cover, derived from the entity post-image.
    Complete,
    /// No covered fields at all — the shape a rebuild that skipped cover
    /// derivation leaves behind. Structurally valid, semantically corrupt.
    Empty,
}

fn covered_contract_bundle() -> &'static ValidatedContractBundle {
    static BUNDLE: OnceLock<ValidatedContractBundle> = OnceLock::new();
    BUNDLE.get_or_init(|| {
        ValidatedContractBundle::from_compiler_bundle(
            compile_contract_source(COVERED_CONTRACT).expect("compile covering-index contract"),
        )
        .expect("validate covering-index bundle")
    })
}

/// Builds one durable covering-index entry for a Ticket, with the requested
/// cover shape. Every component comes from the contract's own schema, so the
/// row is exactly what the engine would write for this contract.
fn covering_index_entry(ordinal: u8, cover: FixtureCover) -> StoredIndexEntryV2 {
    let bundle = covered_contract_bundle();
    let schema = bundle.bundle().schema();
    let ticket = schema
        .entities()
        .iter()
        .find(|entity| entity.name() == "Ticket")
        .expect("Ticket entity");
    let index = ticket
        .indexes()
        .iter()
        .find(|index| index.name() == "by_board_project_status")
        .expect("covering index");
    let status = schema
        .enums()
        .iter()
        .find(|enumeration| enumeration.name() == "TicketStatus")
        .expect("TicketStatus");
    let open = CanonicalValue::Enum {
        type_id: status.id(),
        variant_id: status
            .variants()
            .iter()
            .find(|variant| variant.name() == "Open")
            .expect("Open variant")
            .id(),
    };
    let organization = CanonicalValue::Uuid(COVERED_ORGANIZATION);
    let project = CanonicalValue::Uuid(COVERED_PROJECT);
    let ticket_id = CanonicalValue::Uuid(covered_uuid(ordinal));

    let entity_key = ticket
        .primary_key()
        .encode_entity(&[organization.clone(), ticket_id.clone()])
        .expect("Ticket entity key");
    let index_key = index
        .key_schema()
        .encode_index(
            &[organization.clone(), project, open, ticket_id],
            entity_key,
        )
        .expect("covering index key");
    let partition = schema
        .aggregates()
        .iter()
        .find(|aggregate| aggregate.name() == "Tickets")
        .expect("Tickets aggregate")
        .keys()
        .partition_schema()
        .encode_partition(std::slice::from_ref(&organization))
        .expect("Ticket partition key");

    let covered_values = match cover {
        FixtureCover::Complete => {
            let field = |name: &str| {
                ticket
                    .record()
                    .fields()
                    .iter()
                    .find(|field| field.name() == name)
                    .expect("covered field is declared on Ticket")
                    .id()
            };
            CanonicalRecord::new(vec![
                (
                    field("title"),
                    CanonicalValue::string(format!("covered board ticket {ordinal}"))
                        .expect("title"),
                ),
                (
                    field("reporter_id"),
                    CanonicalValue::Uuid(covered_uuid(0x40 | ordinal)),
                ),
                (
                    field("assignee_id"),
                    CanonicalValue::Uuid(covered_uuid(0x50 | ordinal)),
                ),
            ])
            .expect("complete canonical cover")
        }
        FixtureCover::Empty => CanonicalRecord::new(Vec::new()).expect("empty cover"),
    };

    StoredIndexEntryV2::new(
        index_key,
        bundle_index_binding(bundle, ticket.id(), index.id()),
        covered_values,
        partition,
    )
    .expect("durable covering-index entry")
}

fn covered_uuid(ordinal: u8) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[0] = ordinal;
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}

/// Activates the covering-index contract and installs the given durable
/// secondary-index rows behind the store, exactly as a rebuild would leave
/// them.
fn seed_covering_index_database(path: &Path, rows: &[(u8, FixtureCover)]) {
    let mut store = RedbStore::open_with_commit_profile(path, RedbCommitProfile::Standard)
        .expect("open covering-index database");
    store
        .initialize_database(database_id())
        .expect("initialize covering-index database");
    let mut ports = open_operational(store);
    let validated = covered_contract_bundle();
    let bundle = validated.to_stored().expect("stored covering-index bundle");
    let result = ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            bundle.clone(),
            RequestId::from_bytes(uuid_bytes(0x71)).expect("catalog request"),
            catalog_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog timestamp"),
            None,
        ))
        .expect("activate the covering-index catalog");
    assert!(
        matches!(
            &result,
            CatalogActivationResult::Activated { active, .. }
                if *active == riffdb_storage_api::ActiveCatalogPointerV1::from_bundle(&bundle)
        ),
        "unexpected covering-index activation result: {result:?}"
    );

    let schema = validated.bundle().schema();
    let ticket = schema
        .entities()
        .iter()
        .find(|entity| entity.name() == "Ticket")
        .expect("Ticket entity");
    let command = validated
        .bundle()
        .commands()
        .first()
        .expect("TicketDesk command");
    let ticket_plan = ExecutablePlanRef::new(
        validated.lineage().clone(),
        validated.contract_version(),
        validated.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    );
    let status = schema
        .enums()
        .iter()
        .find(|enumeration| enumeration.name() == "TicketStatus")
        .expect("TicketStatus");
    let open = CanonicalValue::Enum {
        type_id: status.id(),
        variant_id: status
            .variants()
            .iter()
            .find(|variant| variant.name() == "Open")
            .expect("Open variant")
            .id(),
    };
    let organization = CanonicalValue::Uuid(COVERED_ORGANIZATION);
    let project = CanonicalValue::Uuid(COVERED_PROJECT);
    let partition = schema
        .aggregates()
        .iter()
        .find(|aggregate| aggregate.name() == "Tickets")
        .expect("Tickets aggregate")
        .keys()
        .partition_schema()
        .encode_partition(std::slice::from_ref(&organization))
        .expect("Ticket partition key");
    let partition_hash = hash_partition_key(partition.as_bytes());
    let field_id = |name: &str| {
        ticket
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == name)
            .expect("Ticket field")
            .id()
    };
    let ts = Timestamp::new(1_700_000_001, 0).expect("ticket timestamp");
    let logical_time = LogicalTime::new(ts);
    let tenant_scope = TenantScope::Global;
    let principal = ActorId::new("covering-fixture").expect("principal");
    let actor = riffdb_types::AdmittedActorContext::new(
        principal.clone(),
        ActorKind::Human,
        tenant_scope.clone(),
        None,
    );
    let mut epoch_positions: std::collections::BTreeMap<IndexId, IndexEpochPosition> =
        std::collections::BTreeMap::new();
    let mut raw_overrides = Vec::new();

    for (idx, &(ordinal, cover)) in rows.iter().enumerate() {
        let sequence = CommitSequence::new(u64::try_from(idx + 1).unwrap()).expect("sequence");
        let ticket_id = CanonicalValue::Uuid(covered_uuid(ordinal));
        let reporter_id = CanonicalValue::Uuid(covered_uuid(0x40 | ordinal));
        let assignee_id = CanonicalValue::Uuid(covered_uuid(0x50 | ordinal));
        let title =
            CanonicalValue::string(format!("covered board ticket {ordinal}")).expect("title");
        let entity_key = ticket
            .primary_key()
            .encode_entity(&[organization.clone(), ticket_id.clone()])
            .expect("Ticket entity key");
        let target = EntityTarget::new(ticket.id(), entity_key.clone()).expect("Ticket target");
        let entity_fields = CanonicalRecord::new(vec![
            (field_id("organization_id"), organization.clone()),
            (field_id("ticket_id"), ticket_id),
            (field_id("project_id"), project.clone()),
            (field_id("reporter_id"), reporter_id),
            (field_id("assignee_id"), assignee_id),
            (field_id("status"), open.clone()),
            (field_id("title"), title),
            (field_id("created_at"), CanonicalValue::Timestamp(ts)),
            (field_id("updated_at"), CanonicalValue::Timestamp(ts)),
        ])
        .expect("Ticket entity fields");
        let identity = IdempotencyIdentity::new(
            database_id(),
            Environment::new("test").expect("environment"),
            tenant_scope.clone(),
            principal.clone(),
            ticket_plan.contract_lineage().clone(),
            ticket_plan.command_id(),
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key"),
                [0x80_u8.wrapping_add(ordinal); 32],
            ),
        );
        let request_id =
            RequestId::from_bytes(ordinal_uuid_bytes(0x81, u64::from(ordinal))).expect("req");
        let provenance_id =
            ProvenanceId::from_bytes(ordinal_uuid_bytes(0x82, u64::from(ordinal))).expect("prov");
        let pending = StoredPendingAdmissionV1::new(
            identity.clone(),
            CanonicalInputHash::from_bytes([0x83_u8.wrapping_add(ordinal); 32]),
            request_id,
            ticket_plan.clone(),
            logical_time,
            actor.clone(),
            partition.clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("pending");
        let snapshot_request = SnapshotRequest::new(
            ticket_plan.clone(),
            vec![target.clone()],
            Vec::new(),
            Vec::new(),
        )
        .expect("snapshot request");
        let snapshot = ReadSnapshot::new(
            &snapshot_request,
            None,
            vec![EntityObservation::Absent(target.clone())],
            Vec::new(),
            Vec::new(),
        )
        .expect("snapshot");
        let post_image = EntityPostImage::new(
            target.clone(),
            ticket_plan.contract_version(),
            entity_fields.clone(),
        )
        .expect("post image");
        let declared_outcome = DeclaredOutcome::new(
            OutcomeId::new(1).expect("outcome"),
            record(u64::from(ordinal)),
        )
        .expect("outcome");
        let evaluated = riffdb_storage_api::EvaluatedCommand::new(
            &snapshot,
            vec![EntityMutation::Create(post_image)],
            Vec::new(),
            declared_outcome.clone(),
            EvaluationBudget::v1(),
        )
        .expect("evaluated");
        let context = PreEvaluationCommitContext::new(pending.clone(), partition_hash, Vec::new())
            .expect("context");
        let candidates = IdempotencyLookupCandidatesV1::new(vec![identity.clone()]).expect("cands");
        let intent = riffdb_storage_api::CommitIntent::new_for_vacant_terminal_admission(
            context.clone(),
            candidates.clone(),
            evaluated,
            provenance_id,
        )
        .expect("intent");
        let stored_entity = StoredEntityRecordV1::new(
            target.clone(),
            EntityVersion::first(),
            ticket_plan.contract_version(),
            DurableKeySchemaBindingV1::from_plan(&ticket_plan),
            entity_fields.clone(),
        )
        .expect("stored entity");
        let entity_mutation = riffdb_storage_api::CommittedEntityMutationV1::new(
            ExpectedEntityState::Absent,
            stored_entity,
        )
        .expect("entity mutation");
        let mut index_mutations = Vec::new();
        let mut generations = Vec::new();
        let mut current_obs = Vec::new();
        let mut advances = Vec::new();
        for index in ticket.indexes() {
            let entry = if index.name() == "by_board_project_status" {
                let complete = covering_index_entry(ordinal, FixtureCover::Complete);
                if cover == FixtureCover::Empty {
                    let empty = covering_index_entry(ordinal, FixtureCover::Empty);
                    raw_overrides.push((
                        empty.key().clone(),
                        encode_index_entry_v2(&empty)
                            .expect("encode empty cover")
                            .as_bytes()
                            .to_vec(),
                    ));
                }
                complete
            } else {
                let values = match index.name() {
                    "by_project_status" => vec![
                        organization.clone(),
                        project.clone(),
                        open.clone(),
                        CanonicalValue::Uuid(covered_uuid(ordinal)),
                    ],
                    "by_assignee_status" => vec![
                        organization.clone(),
                        CanonicalValue::Uuid(covered_uuid(0x50 | ordinal)),
                        open.clone(),
                        CanonicalValue::Uuid(covered_uuid(ordinal)),
                    ],
                    other => panic!("unexpected Ticket index: {other}"),
                };
                let key = index
                    .key_schema()
                    .encode_index(&values, entity_key.clone())
                    .expect("encode ticket index key");
                StoredIndexEntryV2::new(
                    key,
                    bundle_index_binding(validated, ticket.id(), index.id()),
                    CanonicalRecord::new(Vec::new()).expect("empty cover"),
                    partition.clone(),
                )
                .expect("ticket index entry")
            };
            index_mutations.push(IndexEntryMutationV1::Put(entry));
            let generation = PartitionIndexTarget::new(partition.clone(), index.id());
            let prior_epoch = *epoch_positions
                .get(&index.id())
                .unwrap_or(&IndexEpochPosition::BeforeFirst);
            let advance = IndexEpochAdvanceV1::new(
                generation.clone(),
                DurableKeySchemaBindingV1::from_plan(&ticket_plan),
                prior_epoch,
            )
            .expect("epoch advance");
            epoch_positions.insert(index.id(), IndexEpochPosition::Value(advance.next()));
            generations.push(generation.clone());
            current_obs.push(CurrentIndexGenerationObservation::new(
                generation,
                prior_epoch,
            ));
            advances.push(advance);
        }
        index_mutations.sort_by(|left, right| left.key().cmp(right.key()));
        let first_index_key = index_mutations[0].key().clone();
        let affected_targets = AffectedIndexEpochTargets::new(generations).expect("targets");
        let affected_current =
            AffectedEpochCurrentState::new(&affected_targets, current_obs).expect("current");
        let upper_bound =
            match command_write_set_upper_bound_v1(&intent, &index_mutations, &advances)
                .expect("upper bound")
            {
                EncodedWriteSetUpperBoundResultV1::Fits(bound) => bound,
                EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_) => {
                    panic!("covering fixture write set must fit cap")
                }
            };
        let write_plan = CommandWriteSetPlanV1::new(
            &intent,
            affected_targets.clone(),
            affected_current,
            index_mutations,
            advances,
            upper_bound,
        )
        .expect("write plan");
        let assignment = AssignedCommandSequence::from_assigned(sequence);
        let stored_outcome = StoredOutcomeV1::new(
            identity.clone(),
            sequence,
            request_id,
            ticket_plan.clone(),
            pending.canonical_input_hash(),
            actor.clone(),
            logical_time,
            partition.clone(),
            partition_hash,
            Vec::new(),
            declared_outcome.clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
            provenance_id,
            DurabilityMode::Sync,
        )
        .expect("stored outcome");
        let mutations = vec![entity_mutation];
        let provenance = StoredProvenanceRecordV1::new(
            provenance_id,
            sequence,
            identity,
            request_id,
            ticket_plan.clone(),
            pending.canonical_input_hash(),
            actor.clone(),
            logical_time,
            partition_hash,
            Vec::new(),
            declared_outcome.outcome_id(),
            vec![AffectedEntityV1::from_record(mutations[0].post_image())],
            Vec::new(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("provenance");
        let commit = riffdb_storage_api::StoredCommitRecordV1::new(
            sequence,
            request_id,
            ticket_plan.clone(),
            pending.canonical_input_hash(),
            actor.clone(),
            logical_time,
            partition_hash,
            Vec::new(),
            StoredReadDependenciesV1::from_live(snapshot.read_dependencies()).expect("deps"),
            mutations
                .iter()
                .map(riffdb_storage_api::CommittedEntityReferenceV2::from_live_mutation)
                .collect::<Result<Vec<_>, _>>()
                .expect("refs")
                .into_iter()
                .flatten()
                .collect(),
            Vec::new(),
            declared_outcome,
            provenance_id,
            Vec::new(),
            DurabilityMode::Sync,
        )
        .expect("commit");
        let records = AtomicCommandRecordSet::new(
            assignment,
            mutations,
            write_plan.clone(),
            stored_outcome,
            provenance,
            commit,
        )
        .expect("record set");
        let range = IndexRangeTarget::new(
            partition.clone(),
            riffdb_storage_api::IndexRangePrefixBuilder::new(first_index_key.index_id()).finish(),
        );
        let fixture = CommandFixture {
            candidates,
            pending,
            context,
            intent,
            affected_targets,
            write_plan,
            snapshot,
            records,
            target,
            range,
            index_key: first_index_key,
        };
        commit_command_fixture(&ports, &fixture);
    }
    drop(ports);

    if !raw_overrides.is_empty() {
        let previous = write_raw_index_entries(path, &raw_overrides);
        assert!(
            previous.iter().all(Option::is_some),
            "empty-cover override must replace the committed covering row"
        );
    }
}

/// Compiles the board page and runs it against the reopened database.
fn execute_covered_board_page(
    ports: &RedbOperationalPorts,
) -> Result<riffdb_query_executor::QueryOwnedSnapshot, riffdb_query_executor::QueryExecutionError> {
    let bundle = covered_contract_bundle();
    let catalog = riffdb_query_ir::SymbolicCatalog::from_bundle(bundle.bundle())
        .expect("covering-index symbolic catalog");
    let program = riffdb_query_compiler::compile_query(
        &riffdb_riffql_syntax::parse_query(COVERED_BOARD_QUERY).expect("board page parses"),
        &catalog,
    )
    .expect("board page compiles");
    assert!(
        program.steps()[0].covered_result_layout().is_some(),
        "the board page must compile to a covered plan or these arms prove nothing"
    );
    let status = bundle
        .bundle()
        .schema()
        .enums()
        .iter()
        .find(|enumeration| enumeration.name() == "TicketStatus")
        .expect("TicketStatus");
    let parameters =
        riffdb_query_executor::QueryParameters::checked(std::collections::BTreeMap::from([
            (
                "organization_id".to_owned(),
                CanonicalValue::Uuid(COVERED_ORGANIZATION),
            ),
            (
                "project_id".to_owned(),
                CanonicalValue::Uuid(COVERED_PROJECT),
            ),
            (
                "status".to_owned(),
                CanonicalValue::Enum {
                    type_id: status.id(),
                    variant_id: status
                        .variants()
                        .iter()
                        .find(|variant| variant.name() == "Open")
                        .expect("Open variant")
                        .id(),
                },
            ),
        ]))
        .expect("board page parameters");
    let policy = riffdb_policy::PolicyScopedView::test_unprotected_fixture(
        program.steps().iter().map(|step| step.internal_entity_id()),
    );
    riffdb_query_executor::QueryExecutionPort::execute_query(
        &riffdb_query_executor::StorageQueryExecutor::new(ports),
        &program,
        &parameters,
        &policy,
    )
}

/// A complete cover must survive a full durable close and startup
/// revalidation and still satisfy the covered read that consumes it.
#[test]
fn a_complete_covering_index_cover_survives_reopen_and_serves_its_covered_read() {
    let path = TestDatabasePath::new("covering-index-complete-cover");
    seed_covering_index_database(
        &path.0,
        &[(1, FixtureCover::Complete), (2, FixtureCover::Complete)],
    );

    let ports =
        open_operational(RedbStore::open(&path.0).expect("reopen the covering-index database"));
    let snapshot = execute_covered_board_page(&ports).expect("the covered board page executes");
    let covered = snapshot
        .covered_result()
        .expect("the board page retains its positional covered result");
    assert_eq!(covered.entity(), "Ticket");
    assert_eq!(covered.rows().len(), 2, "both covered entries are visible");
    let title = covered
        .fields()
        .position(|field| field == "title")
        .expect("title is a covered field");
    assert_eq!(
        covered
            .rows()
            .iter()
            .map(|row| row[title].clone())
            .collect::<Vec<_>>(),
        vec![
            CanonicalValue::string("covered board ticket 1").expect("first title"),
            CanonicalValue::string("covered board ticket 2").expect("second title"),
        ],
        "the covered read serves the stored cover, in index order, without the entity table"
    );
}

/// An entry whose cover is empty passes EVERY startup structural check and is
/// caught only by the read that needs it.
///
/// This is the detection gap, held in place so it cannot close silently. A
/// database left in this state by a rebuild that skipped cover derivation
/// opens clean, reports no structural finding, validates its complete catalog
/// history — and then fails the board page closed with a backend-integrity
/// error. There is no startup signal, no statistic, and no repair path.
///
/// If a future change teaches startup to inspect covers, this arm fails on the
/// `findings.is_empty()` assertion inside the startup pass and must be
/// rewritten deliberately rather than deleted: a startup finding is fatal to
/// the whole database, not a warning, so making covers a structural finding
/// changes an affected installation from degraded to unopenable.
#[test]
fn an_empty_cover_passes_every_startup_check_and_fails_only_the_covered_read() {
    let path = TestDatabasePath::new("covering-index-empty-cover");
    let expected_empty = covering_index_entry(1, FixtureCover::Empty);
    seed_covering_index_database(&path.0, &[(1, FixtureCover::Empty)]);

    // Startup structural evidence reports nothing at all.
    assert_eq!(
        collect_structural_findings(
            RedbStore::open(&path.0).expect("reopen for structural evidence")
        ),
        Vec::new(),
        "an empty cover is invisible to startup structural evidence"
    );

    // The durable row is exactly what a cover-skipping rebuild leaves.
    let persisted = read_raw_index_entries(&path.0);
    let (_, covering_bytes) = persisted
        .iter()
        .find(|(key, _)| key.as_slice() == expected_empty.key().as_bytes())
        .expect("persisted covering-index row");
    assert!(
        decode_index_entry_v2(covering_bytes)
            .expect("the empty-cover entry decodes as a valid V2 row")
            .value()
            .covered_values()
            .fields()
            .is_empty(),
        "the fixture must persist an entry whose cover is empty"
    );

    // And the complete startup pass — structural drain plus catalog history —
    // opens the database as healthy.
    let ports =
        open_operational(RedbStore::open(&path.0).expect("reopen the empty-cover database"));

    // Only the covered read notices.
    assert_eq!(
        execute_covered_board_page(&ports).map(|_| ()),
        Err(riffdb_query_executor::QueryExecutionError::BackendIntegrity),
        "a covered plan must fail closed on an incomplete cover rather than \
         hydrating from the entity table"
    );
}
