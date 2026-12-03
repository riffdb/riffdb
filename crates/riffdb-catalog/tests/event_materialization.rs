//! Symbolic historical event materialization and redaction semantics.

use riffdb_catalog::{
    ActiveCatalogSnapshot, EventMaterializationErrorKind, EventReplayErrorKind,
    ValidatedContractBundle,
};
use riffdb_contract_compiler::{compile_contract_source, compile_contract_successor};
use riffdb_contract_ir::{ContractBundle, EventSchema};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AuthoritativePointReader, CatalogRepository, EncodedContentCharge,
    EncodedPageItem, EntityTarget, EventRoutePageLimit, EventRouteScanRequestV1, EventRouteScanV1,
    EventRouteUpperFenceV1, ExecutablePlanRef, IdempotencyIdentity, PartitionEventRouteReader,
    StorageError, StoredCommitRecordV1, StoredContractBundleV1, StoredDurableEventV1,
    StoredEntityRecordV1, StoredEventRouteV1, StoredOutcomeV1, StoredProvenanceRecordV1,
    derive_event_hash_v1,
};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, CommitSequence, ContractLineage, EventId, FieldId,
    PartitionKeyHash, ProvenanceId, hash_partition_key,
};
use std::num::NonZeroU16;

const EVENT_V1: &str = include_str!("fixtures/projection_event_v1.riff");
const EVENT_V2: &str = include_str!("fixtures/projection_event_v2.riff");
const EVENT_V3: &str = include_str!("fixtures/projection_event_v3.riff");

struct ReadRepository {
    active: ActiveCatalogPointerV1,
    bundles: Vec<StoredContractBundleV1>,
}

impl CatalogRepository for ReadRepository {
    fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
        Ok(Some(self.active.clone()))
    }

    fn read_contract_bundle(
        &self,
        lineage: &ContractLineage,
        contract_version: riffdb_types::ContractVersion,
    ) -> Result<Option<StoredContractBundleV1>, StorageError> {
        Ok(self
            .bundles
            .iter()
            .find(|bundle| {
                bundle.lineage() == lineage && bundle.contract_version() == contract_version
            })
            .cloned())
    }
}

fn compile_chain() -> (Vec<ValidatedContractBundle>, ReadRepository) {
    let mut compiled: Vec<ContractBundle> = Vec::new();
    for source in [EVENT_V1, EVENT_V2, EVENT_V3] {
        let next = compiled.last().map_or_else(
            || compile_contract_source(source),
            |parent| compile_contract_successor(source, parent),
        );
        compiled.push(next.expect("event evolution fixture compiles"));
    }
    let bundles = compiled
        .into_iter()
        .map(ValidatedContractBundle::from_compiler_bundle)
        .collect::<Result<Vec<_>, _>>()
        .expect("event evolution fixture validates");
    let stored = bundles
        .iter()
        .map(|bundle| bundle.to_stored().expect("stored bundle"))
        .collect::<Vec<_>>();
    let active = ActiveCatalogPointerV1::from_bundle(stored.last().expect("active bundle"));
    (
        bundles,
        ReadRepository {
            active,
            bundles: stored,
        },
    )
}

fn event_schema(bundle: &ValidatedContractBundle) -> &EventSchema {
    bundle
        .bundle()
        .schema()
        .events()
        .first()
        .expect("fixture event")
}

fn field_id(event: &EventSchema, name: &str) -> FieldId {
    event
        .payload()
        .fields()
        .iter()
        .find(|field| field.name() == name)
        .map(riffdb_contract_ir::FieldSchema::id)
        .expect("fixture field")
}

fn plan_reference(bundle: &ValidatedContractBundle) -> ExecutablePlanRef {
    let command = bundle.bundle().commands().first().expect("fixture command");
    ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    )
}

fn event(
    bundle: &ValidatedContractBundle,
    fields: Vec<(&str, CanonicalValue)>,
) -> StoredDurableEventV1 {
    let schema = event_schema(bundle);
    let payload = CanonicalRecord::new(
        fields
            .into_iter()
            .map(|(name, value)| (field_id(schema, name), value))
            .collect(),
    )
    .expect("canonical event payload");
    let event_id = EventId::new(CommitSequence::first(), 0);
    let event_hash = derive_event_hash_v1(event_id, schema.id(), &payload).expect("event hash");
    StoredDurableEventV1::new(event_id, schema.id(), payload, event_hash).expect("stored event")
}

fn route_for(
    bundle: &ValidatedContractBundle,
    event: &StoredDurableEventV1,
) -> (PartitionKeyHash, StoredEventRouteV1) {
    let schema = event_schema(bundle);
    let partition = schema.partition().expect("streamable fixture event");
    let values = partition
        .fields()
        .iter()
        .map(|field_id| {
            event
                .payload()
                .fields()
                .iter()
                .find(|(candidate, _)| candidate == field_id)
                .map(|(_, value)| value.clone())
                .expect("partition payload field")
        })
        .collect::<Vec<_>>();
    let key = partition
        .key_schema()
        .encode_partition(&values)
        .expect("partition key");
    (
        hash_partition_key(key.as_bytes()),
        StoredEventRouteV1::new(event.event_id(), event.event_type_id(), event.event_hash()),
    )
}

#[test]
fn symbolic_selection_normalizes_ancestors_and_hides_unselected_descendant_fields() {
    let (bundles, repository) = compile_chain();
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");
    let materializer = active
        .resolve_event_materializer("Changed", ["note", "id"])
        .expect("symbolic selection");
    let replay = active
        .resolve_event_replay(
            "Changed",
            [("id", CanonicalValue::Uuid([0x11; 16]))],
            ["id"],
        )
        .expect("symbolic event replay");
    assert_eq!(replay.event_name(), "Changed");
    assert_eq!(format!("{replay:?}"), "ResolvedEventReplay([CHECKED])");
    assert_eq!(materializer.event_name(), "Changed");
    assert_eq!(
        materializer.selected_field_names().collect::<Vec<_>>(),
        ["note", "id"]
    );

    let ancestor = event(&bundles[0], vec![("id", CanonicalValue::Uuid([0x11; 16]))]);
    let (partition_hash, route) = route_for(&bundles[0], &ancestor);
    let view = materializer
        .materialize_routed_event(
            &plan_reference(&bundles[0]),
            partition_hash,
            route,
            &ancestor,
        )
        .expect("compatible ancestor event");
    assert_eq!(view.event_id(), ancestor.event_id());
    assert_eq!(view.event_name(), "Changed");
    assert_eq!(view.command_name(), "Change");
    assert_eq!(
        view.writer_contract_version(),
        bundles[0].contract_version()
    );
    assert_eq!(view.fields().len(), 2);
    assert_eq!(view.fields()[0].name(), "note");
    assert_eq!(view.fields()[0].value(), &CanonicalValue::Null);
    assert_eq!(view.fields()[1].name(), "id");
    assert_eq!(view.fields()[1].value(), &CanonicalValue::Uuid([0x11; 16]));
    assert_eq!(format!("{view:?}"), "SymbolicEventView([REDACTED])");
    assert!(format!("{:?}", view.fields()[1]).contains("[REDACTED]"));
    assert!(!format!("{:?}", view.fields()[1]).contains("11"));

    let descendant = event(
        &bundles[2],
        vec![
            ("id", CanonicalValue::Uuid([0x22; 16])),
            ("note", CanonicalValue::Null),
            ("tag", CanonicalValue::I64(99)),
        ],
    );
    let (partition_hash, route) = route_for(&bundles[2], &descendant);
    let view = materializer
        .materialize_routed_event(
            &plan_reference(&bundles[2]),
            partition_hash,
            route,
            &descendant,
        )
        .expect("complete descendant event");
    assert_eq!(view.fields().len(), 2);
    assert!(view.fields().iter().all(|field| field.name() != "tag"));
}

#[test]
fn symbolic_resolution_and_historical_integrity_fail_closed() {
    let (bundles, repository) = compile_chain();
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");

    for result in [
        active.resolve_event_materializer("Missing", ["id"]),
        active.resolve_event_materializer("Changed", ["missing"]),
        active.resolve_event_materializer("Changed", ["id", "id"]),
    ] {
        assert_eq!(
            result.expect_err("invalid symbolic selection").kind(),
            EventMaterializationErrorKind::UnknownSymbol
        );
    }
    assert_eq!(
        active
            .resolve_event_materializer("Changed", std::iter::empty())
            .expect_err("empty selection")
            .kind(),
        EventMaterializationErrorKind::HardLimit
    );

    let materializer = active
        .resolve_event_materializer("Changed", ["id"])
        .expect("selection");
    let valid = event(&bundles[0], vec![("id", CanonicalValue::Uuid([0x44; 16]))]);
    let (partition_hash, route) = route_for(&bundles[0], &valid);
    assert_eq!(
        materializer
            .materialize_routed_event(
                &plan_reference(&bundles[0]),
                PartitionKeyHash::from_bytes([0xff; 32]),
                route,
                &valid,
            )
            .expect_err("route partition does not match the symbolic payload")
            .kind(),
        EventMaterializationErrorKind::Integrity
    );
    let wrong_route = StoredEventRouteV1::new(
        EventId::new(CommitSequence::first(), 1),
        valid.event_type_id(),
        valid.event_hash(),
    );
    assert_eq!(
        materializer
            .materialize_routed_event(
                &plan_reference(&bundles[0]),
                partition_hash,
                wrong_route,
                &valid,
            )
            .expect_err("route identity does not match the authoritative event")
            .kind(),
        EventMaterializationErrorKind::Integrity
    );
    let malformed = event(&bundles[1], vec![("id", CanonicalValue::Uuid([0x33; 16]))]);
    let (partition_hash, route) = route_for(&bundles[1], &malformed);
    assert_eq!(
        materializer
            .materialize_routed_event(
                &plan_reference(&bundles[1]),
                partition_hash,
                route,
                &malformed,
            )
            .expect_err("schema-incomplete event")
            .kind(),
        EventMaterializationErrorKind::Integrity
    );
}

#[test]
fn an_unpartitioned_event_is_not_application_streamable() {
    let source = EVENT_V1.replace("    partition_by (id)\n", "");
    let bundle = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_source(&source).expect("legacy unpartitioned event compiles"),
    )
    .expect("compiler bundle validates");
    let stored = bundle.to_stored().expect("stored bundle");
    let repository = ReadRepository {
        active: ActiveCatalogPointerV1::from_bundle(&stored),
        bundles: vec![stored],
    };
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");

    assert_eq!(
        active
            .resolve_event_materializer("Changed", ["id"])
            .expect_err("unpartitioned events remain internal")
            .kind(),
        EventMaterializationErrorKind::NotStreamable
    );
    assert_eq!(
        active
            .resolve_event_replay(
                "Changed",
                [("id", CanonicalValue::Uuid([0x11; 16]))],
                ["id"],
            )
            .expect_err("unpartitioned replay remains internal")
            .kind(),
        EventReplayErrorKind::Materialization(EventMaterializationErrorKind::NotStreamable)
    );
}

struct EventWithoutCommitReader {
    event: StoredDurableEventV1,
}

impl AuthoritativePointReader for EventWithoutCommitReader {
    fn read_entity(
        &self,
        _target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        Ok(None)
    }

    fn read_stored_outcome(
        &self,
        _identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        Ok(None)
    }

    fn read_commit(
        &self,
        _sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        Ok(None)
    }

    fn read_provenance(
        &self,
        _provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        Ok(None)
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        Ok((event_id == self.event.event_id()).then(|| self.event.clone()))
    }
}

impl PartitionEventRouteReader for EventWithoutCommitReader {
    fn scan_partition_event_routes(
        &self,
        request: EventRouteScanRequestV1,
    ) -> Result<EventRouteScanV1, StorageError> {
        let route = StoredEventRouteV1::new(
            self.event.event_id(),
            self.event.event_type_id(),
            self.event.event_hash(),
        );
        Ok(EventRouteScanV1::exact_end(
            request,
            EventRouteUpperFenceV1::Inclusive(self.event.event_id()),
            vec![EncodedPageItem::new(
                route,
                EncodedContentCharge::new(64).expect("bounded route charge"),
            )],
        )
        .expect("canonical one-route page"))
    }
}

#[test]
fn replay_requires_the_enclosing_commit_before_any_event_escapes() {
    let (bundles, repository) = compile_chain();
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");
    let replay = active
        .resolve_event_replay(
            "Changed",
            [("id", CanonicalValue::Uuid([0x55; 16]))],
            ["id"],
        )
        .expect("resolved replay");
    let event = event(&bundles[0], vec![("id", CanonicalValue::Uuid([0x55; 16]))]);
    let reader = EventWithoutCommitReader { event };
    let limit =
        EventRoutePageLimit::new(NonZeroU16::new(1).expect("nonzero")).expect("bounded limit");

    assert_eq!(
        replay
            .replay_page(
                &reader,
                riffdb_catalog::EventReplayPosition::Initial { after: None },
                limit,
                1,
            )
            .expect_err("orphan route/event cannot escape")
            .kind(),
        EventReplayErrorKind::Integrity
    );
}

struct HistoryPrunedEventReader {
    event: StoredDurableEventV1,
}

impl AuthoritativePointReader for HistoryPrunedEventReader {
    fn read_entity(
        &self,
        _target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        Ok(None)
    }

    fn read_stored_outcome(
        &self,
        _identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        Ok(None)
    }

    fn read_commit(
        &self,
        _sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        Err(StorageError::new(
            riffdb_storage_api::StorageErrorKind::HistoryPruned,
            None,
        ))
    }

    fn read_provenance(
        &self,
        _provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        Ok(None)
    }

    fn read_durable_event(
        &self,
        _event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        Err(StorageError::new(
            riffdb_storage_api::StorageErrorKind::HistoryPruned,
            None,
        ))
    }
}

impl PartitionEventRouteReader for HistoryPrunedEventReader {
    fn scan_partition_event_routes(
        &self,
        request: EventRouteScanRequestV1,
    ) -> Result<EventRouteScanV1, StorageError> {
        let route = StoredEventRouteV1::new(
            self.event.event_id(),
            self.event.event_type_id(),
            self.event.event_hash(),
        );
        Ok(EventRouteScanV1::exact_end(
            request,
            EventRouteUpperFenceV1::Inclusive(self.event.event_id()),
            vec![EncodedPageItem::new(
                route,
                EncodedContentCharge::new(64).expect("bounded route charge"),
            )],
        )
        .expect("canonical one-route page"))
    }
}

#[test]
fn history_pruned_storage_error_is_not_remapped_to_integrity() {
    // Storage(HistoryPruned) must surface as Storage, never Integrity.
    // Neutering this: remapping HistoryPruned → Integrity in event_replay would fail.
    let (bundles, repository) = compile_chain();
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");
    let replay = active
        .resolve_event_replay(
            "Changed",
            [("id", CanonicalValue::Uuid([0x77; 16]))],
            ["id"],
        )
        .expect("resolved replay");
    let event = event(&bundles[0], vec![("id", CanonicalValue::Uuid([0x77; 16]))]);
    let reader = HistoryPrunedEventReader { event };
    let limit =
        EventRoutePageLimit::new(NonZeroU16::new(1).expect("nonzero")).expect("bounded limit");

    assert_eq!(
        replay
            .replay_page(
                &reader,
                riffdb_catalog::EventReplayPosition::Initial { after: None },
                limit,
                1,
            )
            .expect_err("pruned history must not escape as integrity")
            .kind(),
        EventReplayErrorKind::Storage(riffdb_storage_api::StorageErrorKind::HistoryPruned)
    );
}

// The identity-only acknowledgement replay validates instead of
// materializing; every accepted and refused event must agree.
// req: CON-003
#[test]
fn identity_validation_accepts_and_refuses_exactly_as_materialization() {
    let (bundles, repository) = compile_chain();
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");
    let ancestor = event(&bundles[0], vec![("id", CanonicalValue::Uuid([0x11; 16]))]);
    let descendant = event(
        &bundles[2],
        vec![
            ("id", CanonicalValue::Uuid([0x22; 16])),
            ("note", CanonicalValue::Null),
            ("tag", CanonicalValue::I64(99)),
        ],
    );
    let malformed = event(&bundles[1], vec![("id", CanonicalValue::Uuid([0x33; 16]))]);
    let (ancestor_partition, ancestor_route) = route_for(&bundles[0], &ancestor);
    let (descendant_partition, descendant_route) = route_for(&bundles[2], &descendant);
    let (malformed_partition, malformed_route) = route_for(&bundles[1], &malformed);
    let foreign_partition = PartitionKeyHash::from_bytes([0xff; 32]);
    let misrouted = StoredEventRouteV1::new(
        EventId::new(CommitSequence::first(), 1),
        ancestor.event_type_id(),
        ancestor.event_hash(),
    );
    let cases = [
        (
            &bundles[0],
            ancestor_partition,
            ancestor_route,
            &ancestor,
            true,
        ),
        (
            &bundles[2],
            descendant_partition,
            descendant_route,
            &descendant,
            true,
        ),
        (
            &bundles[0],
            foreign_partition,
            ancestor_route,
            &ancestor,
            false,
        ),
        (&bundles[0], ancestor_partition, misrouted, &ancestor, false),
        (
            &bundles[1],
            malformed_partition,
            malformed_route,
            &malformed,
            false,
        ),
        (
            &bundles[2],
            ancestor_partition,
            ancestor_route,
            &ancestor,
            false,
        ),
    ];
    for selection in [&["id"][..], &["note", "id"][..], &["tag"][..]] {
        let materializer = active
            .resolve_event_materializer("Changed", selection.iter().copied())
            .expect("selection");
        for (writer, partition, route, event, accepted) in &cases {
            let materialized = materializer
                .materialize_routed_event(&plan_reference(writer), *partition, *route, event)
                .map(|_| ())
                .map_err(|error| error.kind());
            let validated = materializer
                .validate_routed_event(&plan_reference(writer), *partition, *route, event)
                .map_err(|error| error.kind());
            assert_eq!(validated, materialized, "selection {selection:?}");
            assert_eq!(validated.is_ok(), *accepted, "selection {selection:?}");
        }
    }
}

// The acknowledgement-prefix read over real reciprocal evidence, against
// the full window the consumer window adapter builds from `replay_page`.

const CHANGED_STREAM_MODULE: &str = "reactive ChangedActivity version 1 {
  stream ChangedRows($id: Row.id) {
    partition (id = $id);
    event Changed select (id);
  }
}";

const STREAM_ROW: [u8; 16] = [0x5c; 16];

fn uuid_bytes(fill: u8) -> [u8; 16] {
    let mut bytes = [fill; 16];
    bytes[6] = 0x70 | (fill & 0x0f);
    bytes[8] = 0x80 | (fill & 0x3f);
    bytes
}

fn sequence_event_id(sequence: u64) -> EventId {
    EventId::new(CommitSequence::new(sequence).expect("nonzero sequence"), 0)
}

/// One stream partition's history: `Changed` events, each committed alone
/// with its provenance, and routes of another event type the stream does
/// not select. A corrupt event's body is missing; a pruned continuation
/// fails every route page after it as pruned history.
struct StreamHistory {
    routes: Vec<StoredEventRouteV1>,
    events: Vec<StoredDurableEventV1>,
    commits: Vec<StoredCommitRecordV1>,
    provenance: Vec<StoredProvenanceRecordV1>,
    corrupt: Option<EventId>,
    pruned_after: Option<EventId>,
}

impl StreamHistory {
    /// `layout` lists each routed sequence and whether it is a stream event.
    fn new(writer: &ValidatedContractBundle, layout: &[(u64, bool)]) -> Self {
        let plan = plan_reference(writer);
        let principal = riffdb_types::ActorId::new("acknowledgement-prefix").expect("actor");
        let actor = riffdb_types::AdmittedActorContext::new(
            principal.clone(),
            riffdb_types::ActorKind::Service,
            riffdb_types::TenantScope::Global,
            None,
        );
        let logical_time = riffdb_types::LogicalTime::new(
            riffdb_types::Timestamp::new(1_700_000_000, 0).expect("logical time"),
        );
        let mut history = Self {
            routes: Vec::new(),
            events: Vec::new(),
            commits: Vec::new(),
            provenance: Vec::new(),
            corrupt: None,
            pruned_after: None,
        };
        for &(sequence, streamed) in layout {
            let event_id = sequence_event_id(sequence);
            if !streamed {
                history.routes.push(StoredEventRouteV1::new(
                    event_id,
                    riffdb_types::EventTypeId::new(99).expect("other event type"),
                    riffdb_types::EventHash::from_bytes([0x99; 32]),
                ));
                continue;
            }
            let schema = event_schema(writer);
            let payload = CanonicalRecord::new(vec![(
                field_id(schema, "id"),
                CanonicalValue::Uuid(STREAM_ROW),
            )])
            .expect("payload");
            let event_hash =
                derive_event_hash_v1(event_id, schema.id(), &payload).expect("event hash");
            let event = StoredDurableEventV1::new(event_id, schema.id(), payload, event_hash)
                .expect("stored event");
            let (partition_hash, route) = route_for(writer, &event);
            let fill = u8::try_from(sequence).expect("small fixture");
            let request_id =
                riffdb_types::RequestId::from_bytes(uuid_bytes(fill)).expect("request");
            let provenance_id =
                ProvenanceId::from_bytes(uuid_bytes(fill.wrapping_add(0x80))).expect("provenance");
            let input_hash = riffdb_types::CanonicalInputHash::from_bytes([fill; 32]);
            let outcome = riffdb_storage_api::DeclaredOutcome::new(
                riffdb_types::OutcomeId::first(),
                CanonicalRecord::new(Vec::new()).expect("outcome payload"),
            )
            .expect("outcome");
            let identity = IdempotencyIdentity::new(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                    1_700_000_000_000,
                    [0x71; 10],
                )
                .expect("database"),
                riffdb_types::Environment::new("test").expect("environment"),
                riffdb_types::TenantScope::Global,
                principal.clone(),
                plan.contract_lineage().clone(),
                plan.command_id(),
                riffdb_storage_api::IdempotencyKeyDigest::from_hmac_bytes(
                    riffdb_types::DigestKeyId::new(1).expect("digest key"),
                    [fill; 32],
                ),
            );
            history.provenance.push(
                StoredProvenanceRecordV1::new(
                    provenance_id,
                    event_id.commit_sequence(),
                    identity,
                    request_id,
                    plan.clone(),
                    input_hash,
                    actor.clone(),
                    logical_time,
                    partition_hash,
                    Vec::new(),
                    outcome.outcome_id(),
                    Vec::new(),
                    vec![event_id],
                    riffdb_storage_api::StoredAdmittedProvenanceClaimsV1::default(),
                )
                .expect("provenance record"),
            );
            history.commits.push(
                StoredCommitRecordV1::new(
                    event_id.commit_sequence(),
                    request_id,
                    plan.clone(),
                    input_hash,
                    actor.clone(),
                    logical_time,
                    partition_hash,
                    Vec::new(),
                    riffdb_storage_api::StoredReadDependenciesV1::from_live(
                        &riffdb_storage_api::ReadDependencies::new(Vec::new())
                            .expect("no dependencies"),
                    )
                    .expect("stored dependencies"),
                    Vec::new(),
                    vec![event.clone()],
                    outcome,
                    provenance_id,
                    vec![event_id],
                    riffdb_storage_api::DurabilityMode::Memory,
                )
                .expect("commit record"),
            );
            history.routes.push(route);
            history.events.push(event);
        }
        history
    }
}

impl AuthoritativePointReader for StreamHistory {
    fn read_entity(
        &self,
        _target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        Ok(None)
    }

    fn read_stored_outcome(
        &self,
        _identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        Ok(None)
    }

    fn read_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        Ok(self
            .commits
            .iter()
            .find(|commit| commit.commit_sequence() == sequence)
            .cloned())
    }

    fn read_provenance(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        Ok(self
            .provenance
            .iter()
            .find(|record| record.provenance_id() == provenance_id)
            .cloned())
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        if self.corrupt == Some(event_id) {
            return Ok(None);
        }
        Ok(self
            .events
            .iter()
            .find(|event| event.event_id() == event_id)
            .cloned())
    }
}

impl PartitionEventRouteReader for StreamHistory {
    fn scan_partition_event_routes(
        &self,
        request: EventRouteScanRequestV1,
    ) -> Result<EventRouteScanV1, StorageError> {
        if let (EventRouteScanRequestV1::Continue { continuation, .. }, Some(pruned_after)) =
            (request, self.pruned_after)
            && continuation.after() >= pruned_after
        {
            return Err(StorageError::new(
                riffdb_storage_api::StorageErrorKind::HistoryPruned,
                None,
            ));
        }
        let upper = self.routes.last().expect("fixture routes").event_id();
        let limit = usize::from(request.limit().get().get());
        let remaining = self
            .routes
            .iter()
            .filter(|route| request.after().is_none_or(|after| route.event_id() > after))
            .collect::<Vec<_>>();
        let items = remaining
            .iter()
            .take(limit)
            .map(|route| {
                EncodedPageItem::new(
                    **route,
                    EncodedContentCharge::new(64).expect("bounded route charge"),
                )
            })
            .collect::<Vec<_>>();
        Ok(if remaining.len() > limit {
            EventRouteScanV1::page(request, upper, items)
        } else {
            EventRouteScanV1::exact_end(request, EventRouteUpperFenceV1::Inclusive(upper), items)
        }
        .expect("canonical route page"))
    }
}

fn changed_stream() -> (
    Vec<ValidatedContractBundle>,
    riffdb_catalog::ResolvedReactiveEventStream,
) {
    let (bundles, repository) = compile_chain();
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("catalog read")
        .expect("active catalog");
    let module =
        riffdb_reactive_syntax::parse_module(CHANGED_STREAM_MODULE).expect("module parses");
    let plan =
        riffdb_query_compiler::compile_reactive_module(&module, active.bundle().bundle(), &[])
            .expect("module compiles");
    let operation = plan.operation("ChangedRows").expect("stream operation");
    let stream = active
        .resolve_reactive_event_stream(
            operation,
            [("id".to_owned(), CanonicalValue::Uuid(STREAM_ROW))].into(),
        )
        .expect("resolved stream");
    (bundles, stream)
}

type Answer = Result<Option<Vec<EventId>>, EventReplayErrorKind>;

/// The window read's answer: pages of `limit` routes until `limit` events
/// are selected or the scan ends, then the prefix through `target`.
fn window_answer(
    stream: &riffdb_catalog::ResolvedReactiveEventStream,
    reader: &StreamHistory,
    target: EventId,
    limit: u16,
) -> Answer {
    let page_limit =
        EventRoutePageLimit::new(NonZeroU16::new(limit).expect("nonzero")).expect("bounded limit");
    let mut position = riffdb_catalog::EventReplayPosition::Initial { after: None };
    let mut window = Vec::new();
    for _ in 0..256 {
        let page = stream
            .replay_page(reader, position, page_limit, 1)
            .map_err(|error| error.kind())?;
        let continuation = page.continuation();
        for item in page.into_items() {
            if window.len() < usize::from(limit) {
                window.push(item.event_id());
            }
        }
        match continuation {
            Some(continuation) if window.len() < usize::from(limit) => {
                position = riffdb_catalog::EventReplayPosition::Continue(continuation);
            }
            _ => break,
        }
    }
    Ok(window
        .iter()
        .position(|event_id| *event_id == target)
        .map(|position| window[..=position].to_vec()))
}

fn prefix_answer(
    stream: &riffdb_catalog::ResolvedReactiveEventStream,
    reader: &StreamHistory,
    target: EventId,
    limit: u16,
) -> Answer {
    stream
        .read_acknowledgement_prefix(
            reader,
            None,
            target,
            NonZeroU16::new(limit).expect("nonzero"),
            256,
        )
        .map(|prefix| prefix.map(|prefix| prefix.event_ids()))
        .map_err(|error| error.kind())
}

fn sequences(event_ids: &[u64]) -> Vec<EventId> {
    event_ids.iter().copied().map(sequence_event_id).collect()
}

// The admitted difference: an acknowledgement no longer reads an event past
// the one it acknowledges, so a corrupt event there fails only the full
// window, which the next pull still reads.
// req: CON-003
#[test]
fn a_corrupt_event_after_the_acknowledged_one_fails_only_the_full_window() {
    let (bundles, stream) = changed_stream();
    let mut history =
        StreamHistory::new(&bundles[0], &[(1, true), (2, true), (3, true), (4, true)]);
    let acknowledged = sequence_event_id(2);
    assert_eq!(
        window_answer(&stream, &history, acknowledged, 65),
        Ok(Some(sequences(&[1, 2])))
    );
    assert_eq!(
        prefix_answer(&stream, &history, acknowledged, 65),
        Ok(Some(sequences(&[1, 2])))
    );
    history.corrupt = Some(sequence_event_id(3));
    assert_eq!(
        window_answer(&stream, &history, acknowledged, 65),
        Err(EventReplayErrorKind::Integrity)
    );
    assert_eq!(
        prefix_answer(&stream, &history, acknowledged, 65),
        Ok(Some(sequences(&[1, 2])))
    );
    // Acknowledging the corrupt event, or one past it, still fails.
    for acknowledged in [3, 4] {
        assert_eq!(
            prefix_answer(&stream, &history, sequence_event_id(acknowledged), 65),
            Err(EventReplayErrorKind::Integrity)
        );
    }
}

// A page that ends at the acknowledged event, with room left in the
// window, is followed by one more route page, as the window read followed
// it: a pruned continuation there refuses both as pruned history.
// req: CON-003
#[test]
fn a_pruned_continuation_after_the_acknowledged_event_refuses_as_the_full_window() {
    let (bundles, stream) = changed_stream();
    let pruned = Err(EventReplayErrorKind::Storage(
        riffdb_storage_api::StorageErrorKind::HistoryPruned,
    ));
    // Four-route pages. The first ends at the acknowledged event with three
    // events selected.
    let mut one_page = StreamHistory::new(
        &bundles[0],
        &[
            (1, true),
            (2, false),
            (3, true),
            (4, true),
            (5, true),
            (6, true),
        ],
    );
    let acknowledged = sequence_event_id(4);
    let expected = Ok(Some(sequences(&[1, 3, 4])));
    assert_eq!(window_answer(&stream, &one_page, acknowledged, 4), expected);
    assert_eq!(prefix_answer(&stream, &one_page, acknowledged, 4), expected);
    one_page.pruned_after = Some(sequence_event_id(4));
    assert_eq!(window_answer(&stream, &one_page, acknowledged, 4), pruned);
    assert_eq!(prefix_answer(&stream, &one_page, acknowledged, 4), pruned);
    let failure = stream
        .read_acknowledgement_prefix(
            &one_page,
            None,
            acknowledged,
            NonZeroU16::new(4).expect("nonzero"),
            256,
        )
        .expect_err("the following page is pruned");
    assert!(failure.selected_any());

    // Across a page boundary: the prefix spans two pages and the second
    // ends at the acknowledged event.
    let mut two_pages = StreamHistory::new(
        &bundles[0],
        &[
            (1, true),
            (2, false),
            (3, true),
            (4, false),
            (5, false),
            (6, false),
            (7, false),
            (8, true),
            (9, true),
        ],
    );
    two_pages.pruned_after = Some(sequence_event_id(8));
    let acknowledged = sequence_event_id(8);
    assert_eq!(window_answer(&stream, &two_pages, acknowledged, 4), pruned);
    assert_eq!(prefix_answer(&stream, &two_pages, acknowledged, 4), pruned);

    // A window the acknowledged event fills reads no further page, and
    // neither does the prefix read.
    let mut full = StreamHistory::new(
        &bundles[0],
        &[(1, true), (2, true), (3, true), (4, true), (5, true)],
    );
    full.pruned_after = Some(sequence_event_id(4));
    let expected = Ok(Some(sequences(&[1, 2, 3, 4])));
    assert_eq!(
        window_answer(&stream, &full, sequence_event_id(4), 4),
        expected
    );
    assert_eq!(
        prefix_answer(&stream, &full, sequence_event_id(4), 4),
        expected
    );
}
