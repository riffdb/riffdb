//! Same-session exact-end historical catalog validation.

#[path = "history/read_only.rs"]
mod read_only;
pub use read_only::{
    ReadOnlyCatalogHistoryEvidenceV1, ReadOnlyCatalogHistoryValidationV1,
    ValidatedReadOnlyCatalogHistoryV1, validate_catalog_history_read_only_v1,
};

use std::collections::BTreeMap;
use std::fmt;

use riffdb_contract_ir::{
    CompatibilityClass, EntitySchema, IndexSchema, KeyPurpose, SchemaIr, UniqueKeySchema,
};
use riffdb_invariant::{EvaluationError, ExpressionValueSource, evaluate_expression};
use riffdb_storage_api::{
    EvidencePageLimit, HistoricalBundleEvidence, HistoricalEvidenceCursor, HistoricalEvidenceEnd,
    HistoricalEvidencePage, HistoricalPersistedKeyEvidenceV1, HistoricalSemanticEvidence,
    IndexMigrationRowEvidence, IndexMigrationSemanticRow, IndexRangePrefixBuilder,
    IrOpaquePersistedKeyV1, OpenSessionId, StorageError, StoredEntityRecordV1,
    StructuralEvidenceSession, UniqueIndexTarget, UniqueOccupancyKind,
};
use riffdb_types::{
    CanonicalValue, ContractBundleHash, ContractLineage, ContractVersion, DatabaseId, FieldId,
    IndexId, PartitionKey,
};

use crate::lineage::{LineageBudget, LineageMaterializationProof};
use crate::{
    CatalogError, CatalogErrorKind, ValidatedContractBundle, validate_capability_partition,
};

/// Process-local proof that every catalog history item was IR-validated to exact end.
///
/// Its constructor is private, it is not serializable, and it never crosses a
/// storage trait. WP-130 may only combine it with the matching structural handoff.
pub struct ValidatedCatalogHistory {
    database_id: DatabaseId,
    open_session_id: OpenSessionId,
    active: Option<ValidatedContractBundle>,
    lineage_proof: Option<riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>>,
    evidence_count: u64,
}

impl ValidatedCatalogHistory {
    /// Durable database identity bound to the exclusive startup session.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// Process-local startup session identity.
    #[must_use]
    pub const fn open_session_id(&self) -> OpenSessionId {
        self.open_session_id
    }

    /// Checked active bundle, or absence before first deployment.
    #[must_use]
    pub const fn active(&self) -> Option<&ValidatedContractBundle> {
        self.active.as_ref()
    }

    /// Clones the completely validated active lineage for migration planning.
    pub fn active_lineage_bundles(&self) -> Option<Vec<ValidatedContractBundle>> {
        self.lineage_proof
            .as_ref()
            .map(|proof| proof.bundles().to_vec())
    }

    pub(crate) fn lineage_proof(
        &self,
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>> {
        self.lineage_proof.clone()
    }

    /// Resolves one retained projection through this exact validated lineage.
    /// This is a pure replay plan, not catalog activation or readiness. The
    /// composition must bind this proof to its matching database/open session.
    pub fn resolve_projection(
        &self,
        identity: &riffdb_types::ProjectionIdentity,
    ) -> Result<crate::ResolvedProjectionPlan, CatalogError> {
        let proof = self
            .lineage_proof
            .as_ref()
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
        crate::projection_materialization::resolve_projection_from_lineage(proof, identity)
    }

    /// Number of bounded evidence items consumed before exact end.
    #[must_use]
    pub const fn evidence_count(&self) -> u64 {
        self.evidence_count
    }

    /// Checks the exact database/open-session pair for readiness composition.
    #[must_use]
    pub fn matches(&self, database_id: DatabaseId, open_session_id: OpenSessionId) -> bool {
        self.database_id == database_id && self.open_session_id == open_session_id
    }
}

impl fmt::Debug for ValidatedCatalogHistory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedCatalogHistory")
            .field("database_id", &self.database_id)
            .field("open_session_id", &self.open_session_id)
            .field("active", &self.active.as_ref().map(|_| "[CHECKED]"))
            .field(
                "lineage_proof",
                &self.lineage_proof.as_ref().map(|_| "[CHECKED]"),
            )
            .field("evidence_count", &self.evidence_count)
            .finish()
    }
}

/// Catalog proof paired with storage's unforgeable historical exact-end token.
///
/// Before 1.0 no index row is migrated at open (`ADR-0399`): a store holding a
/// legacy V1 index row is refused with the typed incompatible-format error,
/// so a completed validation is always readiness-bearing.
pub struct CatalogHistoryValidation<E> {
    history: ValidatedCatalogHistory,
    historical_end: E,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct HistoricalBindingRef {
    lineage: ContractLineage,
    version: ContractVersion,
    bundle_hash: ContractBundleHash,
}

#[derive(Default)]
struct HistoricalValidationState {
    active_seen: bool,
    active: Option<ValidatedContractBundle>,
    terminal_bundle: Option<ValidatedContractBundle>,
    lineage_bundles: Vec<ValidatedContractBundle>,
    migration_edges: crate::lineage::HistoricalMigrationEdges,
    lineage_budget: LineageBudget,
    lineage_proof: Option<riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>>,
    loaded_bundles: BTreeMap<HistoricalBindingRef, ValidatedContractBundle>,
}

impl<E> CatalogHistoryValidation<E> {
    /// Borrows the readiness-bearing catalog proof.
    #[must_use]
    pub const fn history(&self) -> &ValidatedCatalogHistory {
        &self.history
    }

    /// Consumes the pair for WP-130's exact startup-outcome join.
    #[must_use]
    pub fn into_parts(self) -> (ValidatedCatalogHistory, E) {
        (self.history, self.historical_end)
    }
}

/// Consumes every same-session historical page through an exact end marker.
pub fn validate_catalog_history<S: StructuralEvidenceSession>(
    session: &mut S,
) -> Result<CatalogHistoryValidation<S::HistoricalEnd>, CatalogError> {
    let mut reader = read_only::StructuralHistoryReaderV1::new(session);
    validate_catalog_history_reader_v1(&mut reader)
}

fn validate_catalog_history_reader_v1<S: ReadOnlyCatalogHistoryEvidenceV1>(
    session: &mut S,
) -> Result<CatalogHistoryValidation<S::HistoricalEnd>, CatalogError> {
    let database_id = session.database_id();
    let open_session_id = session.open_session_id();
    let mut cursor = HistoricalEvidenceCursor::start(database_id, open_session_id);
    let page_limit = EvidencePageLimit::new(500)
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    let mut last_order_key: Option<Vec<u8>> = None;
    let mut state = HistoricalValidationState::default();
    let mut evidence_count = 0u64;

    let historical_end = loop {
        match session.read_historical_evidence(cursor, page_limit)? {
            HistoricalEvidencePage::Page {
                start,
                evidence,
                next,
            } => {
                let amount = u64::try_from(evidence.len())
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
                if amount == 0 || amount > u64::from(page_limit.get()) {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
                let expected_next = cursor
                    .advanced(amount)
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
                if start != cursor || next == cursor || next != expected_next {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }

                for item in evidence {
                    let order_key = historical_order_key(&item);
                    if last_order_key
                        .as_ref()
                        .is_some_and(|prior| prior >= &order_key)
                    {
                        return Err(CatalogError::new(
                            CatalogErrorKind::InvalidHistoricalEvidence,
                        ));
                    }
                    validate_historical_item(session, item, &mut state)?;
                    last_order_key = Some(order_key);
                    evidence_count = evidence_count.checked_add(1).ok_or_else(|| {
                        CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence)
                    })?;
                }
                cursor = next;
            }
            HistoricalEvidencePage::ExactEnd(end) => {
                if end.cursor() != cursor {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
                break end;
            }
        }
    };

    if !state.active_seen
        || !active_matches_terminal(state.active.as_ref(), state.terminal_bundle.as_ref())
    {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }

    let history = ValidatedCatalogHistory {
        database_id,
        open_session_id,
        active: state.active,
        lineage_proof: state.lineage_proof,
        evidence_count,
    };
    Ok(CatalogHistoryValidation {
        history,
        historical_end,
    })
}

fn validate_historical_item<S: ReadOnlyCatalogHistoryEvidenceV1>(
    session: &mut S,
    item: HistoricalSemanticEvidence,
    state: &mut HistoricalValidationState,
) -> Result<(), CatalogError> {
    match item {
        HistoricalSemanticEvidence::Bundle(evidence) => {
            if state.lineage_proof.is_some() {
                return Err(CatalogError::new(
                    CatalogErrorKind::InvalidHistoricalEvidence,
                ));
            }
            state
                .lineage_budget
                .push_bundle(evidence.bytes().as_bytes().len())
                .map_err(map_history_lineage_error)?;
            let bundle = validate_bundle_evidence(&evidence)?;
            validate_historical_bundle_link(&bundle, state.terminal_bundle.as_ref())?;
            state.lineage_bundles.push(bundle.clone());
            state.terminal_bundle = Some(bundle);
        }
        HistoricalSemanticEvidence::ContractMigrationEdge(edge) => {
            if state.lineage_proof.is_some() {
                return Err(CatalogError::new(
                    CatalogErrorKind::InvalidHistoricalEvidence,
                ));
            }
            let artifacts = edge.retirement().artifacts();
            let pair = (artifacts.parent(), artifacts.candidate());
            if edge.migration().artifacts() != artifacts
                || state
                    .migration_edges
                    .insert(pair, artifacts.migration())
                    .is_some()
            {
                return Err(CatalogError::new(
                    CatalogErrorKind::InvalidHistoricalEvidence,
                ));
            }
        }
        HistoricalSemanticEvidence::PlanReference(reference) => {
            let proof = ensure_lineage_proof(
                session,
                &state.lineage_bundles,
                &state.migration_edges,
                &mut state.lineage_proof,
            )?;
            let (ordinal, bundle) = proof
                .exact_member(
                    reference.contract_version(),
                    reference.contract_bundle_hash(),
                )
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
            bundle.resolve_plan_with_proof(&reference, (proof).clone(), ordinal)?;
        }
        HistoricalSemanticEvidence::ActiveCatalog(observed) => {
            if state.active_seen {
                return Err(CatalogError::new(
                    CatalogErrorKind::InvalidHistoricalEvidence,
                ));
            }
            state.active_seen = true;
            state.active = match observed {
                Some(pointer) => {
                    let loaded = load_historical_bundle(
                        session,
                        &mut state.loaded_bundles,
                        pointer.lineage(),
                        pointer.version(),
                        pointer.bundle_hash(),
                    )?
                    .clone();
                    let proof = ensure_lineage_proof(
                        session,
                        &state.lineage_bundles,
                        &state.migration_edges,
                        &mut state.lineage_proof,
                    )?;
                    if proof
                        .exact_member(pointer.version(), pointer.bundle_hash())
                        .is_none()
                    {
                        return Err(CatalogError::new(
                            CatalogErrorKind::InvalidHistoricalEvidence,
                        ));
                    }
                    Some(loaded)
                }
                None => None,
            };
        }
        HistoricalSemanticEvidence::PersistedKey(evidence) => {
            let proof = ensure_lineage_proof(
                session,
                &state.lineage_bundles,
                &state.migration_edges,
                &mut state.lineage_proof,
            )?;
            validate_persisted_key(session, &mut state.loaded_bundles, proof, &evidence)?;
        }
        HistoricalSemanticEvidence::IndexMigrationRow(evidence) => {
            let proof = ensure_lineage_proof(
                session,
                &state.lineage_bundles,
                &state.migration_edges,
                &mut state.lineage_proof,
            )?;
            validate_index_row(session, &mut state.loaded_bundles, proof, &evidence)?;
        }
        HistoricalSemanticEvidence::CapabilityPartition(evidence) => {
            let active = state
                .active
                .as_ref()
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
            validate_capability_partition(active, evidence.scoped_partition())
                .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
        }
    }
    Ok(())
}

#[expect(
    clippy::mutable_key_type,
    reason = "Historical binding ordering uses immutable lineage text, version and bundle hash; accounting controls do not affect keys."
)]
fn validate_index_row<S: ReadOnlyCatalogHistoryEvidenceV1>(
    session: &mut S,
    loaded_bundles: &mut BTreeMap<HistoricalBindingRef, ValidatedContractBundle>,
    lineage_proof: &LineageMaterializationProof,
    evidence: &IndexMigrationRowEvidence,
) -> Result<(), CatalogError> {
    let bundle = match evidence.row() {
        // A legacy V1 index row is an encoding this release does not read.
        // Before 1.0 it is refused with that cause, never rewritten
        // (`ADR-0399`).
        IndexMigrationSemanticRow::V1(_) => {
            return Err(CatalogError::from(StorageError::incompatible_format(
                riffdb_storage_api::FormatRemedy::CreateNewDatabase,
                riffdb_storage_api::FormatRefusalCause::EarlierIndexRowEncoding,
            )));
        }
        IndexMigrationSemanticRow::V2(source) => {
            if let Some(legacy) = source.legacy_key_binding() {
                if lineage_proof.exact_binding_member(legacy).is_none() {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
                load_historical_bundle(
                    session,
                    loaded_bundles,
                    legacy.lineage(),
                    legacy.contract_version(),
                    legacy.bundle_hash(),
                )?
                .clone()
            } else {
                let binding = source.schema_binding();
                if binding.lineage() != lineage_proof.terminal().lineage()
                    || binding.index_id() != evidence.physical_key().index_id()
                {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
                let mut matched = None;
                for candidate in lineage_proof.bundles().iter().rev() {
                    let Some((entity, index)) =
                        find_index_owner(candidate.bundle().schema(), binding.index_id())
                    else {
                        continue;
                    };
                    if entity.id() != binding.entity_type_id() {
                        continue;
                    }
                    let Some(epoch) = candidate.index_layout_epoch(index.id()) else {
                        continue;
                    };
                    if epoch == binding.index_layout_epoch().as_non_zero() {
                        matched = Some(candidate.clone());
                        break;
                    }
                }
                let Some(matched) = matched else {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                };
                load_historical_bundle(
                    session,
                    loaded_bundles,
                    matched.lineage(),
                    matched.contract_version(),
                    matched.bundle_hash(),
                )?
                .clone()
            }
        }
    };
    let (entity, index) =
        find_index_owner(bundle.bundle().schema(), evidence.physical_key().index_id())
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
    let decoded = index
        .key_schema()
        .decode_index(evidence.physical_key())
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
    let partition =
        derive_historical_partition(bundle.bundle().schema(), entity, decoded.entity_key())?;
    if evidence
        .row()
        .stored_partition()
        .is_some_and(|stored| stored != &partition)
    {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }
    let target = riffdb_storage_api::EntityTarget::new(entity.id(), decoded.entity_key().clone())
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
    let record = session
        .read_integrity_entity(&target)?
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    let materialized_record = if record.schema_binding().bundle_hash() != bundle.bundle_hash() {
        let target_binding = riffdb_storage_api::DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        crate::materialization::materialize_derived_record(lineage_proof, &target_binding, record)
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?
    } else {
        record
    };
    if let Some(unique) = bundle
        .bundle()
        .schema()
        .unique_keys()
        .iter()
        .find(|unique| unique.index_id() == index.id())
    {
        let expected = derive_unique_target(
            bundle.bundle().schema(),
            entity,
            index,
            unique,
            &materialized_record,
        )?;
        if expected.expected_entry() != evidence.physical_key()
            || session.read_integrity_unique_occupancy(&expected)? != UniqueOccupancyKind::Owned
        {
            return Err(CatalogError::new(
                CatalogErrorKind::InvalidHistoricalEvidence,
            ));
        }
    } else {
        let values = riffdb_contract_ir::encode_operational_index_values_v1(
            index,
            materialized_record.fields(),
        )
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
        let expected = index
            .key_schema()
            .encode_index(&values, decoded.entity_key().clone())
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
        if &expected != evidence.physical_key() {
            return Err(CatalogError::new(
                CatalogErrorKind::InvalidHistoricalEvidence,
            ));
        }
    }
    Ok(())
}

pub(crate) fn derive_historical_partition(
    schema: &SchemaIr,
    entity: &EntitySchema,
    key: &riffdb_types::EntityKey,
) -> Result<PartitionKey, CatalogError> {
    let key_values = entity
        .primary_key()
        .decode_entity(key)
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
    derive_partition_from_key_values(schema, entity, &key_values)
}

/// Derives an entity's partition from its primary-key values, in key order.
///
/// The aggregate's partition expression reads the root entity's key fields.
/// A child entity's key begins with the root key's name and type sequence
/// (validated by `SchemaIr`), so the leading values are the root key values
/// whatever field IDs the child gives them. Evaluating the expression against
/// the child's own field IDs would read unrelated fields.
pub(crate) fn derive_partition_from_key_values(
    schema: &SchemaIr,
    entity: &EntitySchema,
    key_values: &[CanonicalValue],
) -> Result<PartitionKey, CatalogError> {
    let aggregate = schema
        .aggregate_for_entity(entity.id())
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    let root = schema
        .entity(aggregate.root())
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    let root_count = root.primary_key_fields().len();
    if key_values.len() < root_count {
        return Err(CatalogError::new(CatalogErrorKind::InvalidHistoricalKey));
    }
    let values = HistoricalRootKeyValues {
        entity_type: root.id(),
        fields: root.primary_key_fields(),
        values: &key_values[..root_count],
    };
    let component = evaluate_expression(
        aggregate.keys().expressions(),
        aggregate.keys().partition_expression(),
        &values,
    )
    .map_err(|error| match error {
        EvaluationError::Arithmetic
        | EvaluationError::InvalidInput
        | EvaluationError::Integrity => {
            CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence)
        }
    })?;
    aggregate
        .keys()
        .partition_schema()
        .encode_partition(&[component])
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))
}

struct HistoricalRootKeyValues<'a> {
    entity_type: riffdb_types::EntityTypeId,
    fields: &'a [FieldId],
    values: &'a [CanonicalValue],
}

impl ExpressionValueSource for HistoricalRootKeyValues<'_> {
    fn schema_field(
        &self,
        entity_type: riffdb_types::EntityTypeId,
        field: FieldId,
    ) -> Option<CanonicalValue> {
        if entity_type != self.entity_type {
            return None;
        }
        self.fields
            .iter()
            .position(|candidate| *candidate == field)
            .and_then(|position| self.values.get(position))
            .cloned()
    }
}

fn validate_historical_bundle_link(
    candidate: &ValidatedContractBundle,
    prior: Option<&ValidatedContractBundle>,
) -> Result<(), CatalogError> {
    let Some(prior) = prior else {
        if candidate.bundle().parent().is_some()
            || candidate.bundle().compatibility().overall() != CompatibilityClass::Compatible
            || !candidate.bundle().compatibility().entries().is_empty()
        {
            return Err(CatalogError::new(
                CatalogErrorKind::InvalidHistoricalEvidence,
            ));
        }
        return Ok(());
    };

    let Some(parent_reference) = candidate.bundle().parent() else {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    };
    if candidate.lineage() != prior.lineage()
        || parent_reference.contract_version() != prior.contract_version()
        || parent_reference.bundle_hash() != prior.bundle_hash()
    {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }
    Ok(())
}

fn active_matches_terminal(
    active: Option<&ValidatedContractBundle>,
    terminal: Option<&ValidatedContractBundle>,
) -> bool {
    match (active, terminal) {
        (None, None) => true,
        (Some(active), Some(terminal)) => {
            active.lineage() == terminal.lineage()
                && active.contract_version() == terminal.contract_version()
                && active.bundle_hash() == terminal.bundle_hash()
        }
        _ => false,
    }
}

#[expect(
    clippy::mutable_key_type,
    reason = "Historical binding ordering uses immutable lineage text, version and bundle hash; accounting controls do not affect keys."
)]
fn validate_persisted_key<S: ReadOnlyCatalogHistoryEvidenceV1>(
    session: &mut S,
    loaded_bundles: &mut BTreeMap<HistoricalBindingRef, ValidatedContractBundle>,
    lineage_proof: &LineageMaterializationProof,
    evidence: &HistoricalPersistedKeyEvidenceV1,
) -> Result<(), CatalogError> {
    let binding = evidence.schema();
    let bundle = load_historical_bundle(
        session,
        loaded_bundles,
        binding.lineage(),
        binding.contract_version(),
        binding.bundle_hash(),
    )?;
    if lineage_proof.exact_binding_member(binding).is_none() {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }

    let valid = match evidence.key() {
        IrOpaquePersistedKeyV1::Entity {
            entity_type_id,
            key,
        } => {
            let Some(entity) = bundle.bundle().schema().entity(*entity_type_id) else {
                return Err(CatalogError::new(CatalogErrorKind::InvalidHistoricalKey));
            };
            if entity.primary_key().decode_entity(key).is_err() {
                return Err(CatalogError::new(CatalogErrorKind::InvalidHistoricalKey));
            }
            let active_bundle = lineage_proof.terminal();
            let active_entity = active_bundle
                .bundle()
                .schema()
                .entity(*entity_type_id)
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
            if active_entity.indexes().is_empty() {
                return Ok(());
            }
            let target = riffdb_storage_api::EntityTarget::new(*entity_type_id, key.clone())
                .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
            let record = session
                .read_integrity_entity(&target)?
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
            if record.schema_binding() != binding {
                return Err(CatalogError::new(
                    CatalogErrorKind::InvalidHistoricalEvidence,
                ));
            }
            let materialized_record =
                if record.schema_binding().bundle_hash() != active_bundle.bundle_hash() {
                    let active_binding = riffdb_storage_api::DurableKeySchemaBindingV1::new(
                        active_bundle.lineage().clone(),
                        active_bundle.contract_version(),
                        active_bundle.bundle_hash(),
                    );
                    crate::materialization::materialize_derived_record(
                        lineage_proof,
                        &active_binding,
                        record,
                    )
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?
                } else {
                    record
                };
            let unique_keys = active_bundle
                .bundle()
                .schema()
                .unique_keys()
                .iter()
                .filter(|unique| unique.source_entity() == active_entity.id())
                .collect::<Vec<_>>();
            for unique in &unique_keys {
                let index = active_entity
                    .indexes()
                    .iter()
                    .find(|index| index.id() == unique.index_id())
                    .ok_or_else(|| {
                        CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence)
                    })?;
                let target = derive_unique_target(
                    active_bundle.bundle().schema(),
                    active_entity,
                    index,
                    unique,
                    &materialized_record,
                )?;
                if session.read_integrity_unique_occupancy(&target)? != UniqueOccupancyKind::Owned {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
            }
            for index in active_entity.indexes() {
                if unique_keys
                    .iter()
                    .any(|unique| unique.index_id() == index.id())
                {
                    continue;
                }
                let values = riffdb_contract_ir::encode_operational_index_values_v1(
                    index,
                    materialized_record.fields(),
                )
                .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
                let expected = index
                    .key_schema()
                    .encode_index(&values, key.clone())
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
                if !session.read_integrity_secondary_index_entry(&expected)? {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
            }
            true
        }
        IrOpaquePersistedKeyV1::IndexRangePrefix(prefix) => {
            find_index(bundle.bundle().schema().entities(), prefix.index_id()).is_some_and(
                |index| {
                    index
                        .key_schema()
                        .decode_index_prefix(prefix.as_bytes())
                        .is_ok()
                },
            )
        }
        IrOpaquePersistedKeyV1::PartitionIndex(target) => {
            find_index_owner(bundle.bundle().schema(), target.index_id())
                .and_then(|(entity, _)| bundle.bundle().schema().aggregate_for_entity(entity.id()))
                .is_some_and(|aggregate| {
                    aggregate
                        .keys()
                        .partition_schema()
                        .decode_partition(target.partition_key())
                        .is_ok()
                })
        }
    };
    if !valid {
        return Err(CatalogError::new(CatalogErrorKind::InvalidHistoricalKey));
    }
    Ok(())
}

fn derive_unique_target(
    schema: &SchemaIr,
    entity: &EntitySchema,
    index: &IndexSchema,
    unique: &UniqueKeySchema,
    record: &StoredEntityRecordV1,
) -> Result<UniqueIndexTarget, CatalogError> {
    if unique.source_entity() != entity.id()
        || unique.index_id() != index.id()
        || unique.fields() != index.fields()
        || record.target().entity_type_id() != entity.id()
    {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }
    let values = unique
        .fields()
        .iter()
        .map(|field| {
            record
                .fields()
                .fields()
                .binary_search_by_key(field, |(candidate, _)| *candidate)
                .ok()
                .map(|position| record.fields().fields()[position].1.clone())
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let ir_prefix = index
        .key_schema()
        .encode_index_prefix(&values)
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
    let mut prefix = IndexRangePrefixBuilder::new(index.id());
    for value in &values {
        push_unique_prefix_component(&mut prefix, value)?;
    }
    let prefix = prefix.finish();
    if prefix.as_bytes() != ir_prefix.as_bytes() {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }
    let expected = index
        .key_schema()
        .encode_index(&values, record.target().key().clone())
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalKey))?;
    let partition = derive_historical_partition(schema, entity, record.target().key())?;
    UniqueIndexTarget::new(
        riffdb_storage_api::IndexRangeTarget::new(partition, prefix),
        expected,
    )
    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))
}

fn push_unique_prefix_component(
    builder: &mut IndexRangePrefixBuilder,
    value: &CanonicalValue,
) -> Result<(), CatalogError> {
    let result = match value {
        CanonicalValue::Bool(value) => builder.push_bool(*value),
        CanonicalValue::I64(value) => builder.push_i64(*value),
        CanonicalValue::U64(value) => builder.push_u64(*value),
        CanonicalValue::String(value) => builder.push_str(value.as_str()),
        CanonicalValue::Bytes(value) => builder.push_bytes(value.as_bytes()),
        CanonicalValue::Timestamp(value) => builder.push_timestamp(*value),
        CanonicalValue::Date(value) => builder.push_date(*value),
        CanonicalValue::Uuid(value) => builder.push_uuid(value),
        CanonicalValue::Enum { variant_id, .. } => builder.push_enum_variant(*variant_id),
        CanonicalValue::Null
        | CanonicalValue::Decimal(_)
        | CanonicalValue::Money(_)
        | CanonicalValue::List(_)
        | CanonicalValue::Record(_)
        | CanonicalValue::Vector(_) => {
            return Err(CatalogError::new(
                CatalogErrorKind::InvalidHistoricalEvidence,
            ));
        }
    };
    result
        .map(|_| ())
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))
}

fn ensure_lineage_proof<'a, S: ReadOnlyCatalogHistoryEvidenceV1>(
    session: &mut S,
    bundles: &[ValidatedContractBundle],
    migration_edges: &crate::lineage::HistoricalMigrationEdges,
    proof: &'a mut Option<riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>>,
) -> Result<&'a riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>, CatalogError> {
    if proof.is_none() {
        // A migrated edge's acknowledgements are re-checked against the
        // migration this same immutable view retains. A storage failure
        // reading it stays a storage failure; any other refusal is invalid
        // historical evidence.
        let checked = LineageMaterializationProof::from_historical_bundles(
            bundles.to_vec(),
            migration_edges,
            &mut RetainedHistoryMigrations(session),
        )
        .map_err(|error| match error.kind() {
            CatalogErrorKind::Storage => error,
            _ => map_history_lineage_error(error),
        })?;
        *proof = Some(checked);
    }
    proof
        .as_ref()
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))
}

/// The migration bundles retained in the immutable view under validation.
struct RetainedHistoryMigrations<'a, S>(&'a mut S);

impl<S: ReadOnlyCatalogHistoryEvidenceV1> crate::lineage::RetainedMigrationSource
    for RetainedHistoryMigrations<'_, S>
{
    fn read_retained_migration(
        &mut self,
        migration: riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, CatalogError> {
        Ok(self.0.read_historical_migration_bundle(migration)?)
    }
}

fn map_history_lineage_error(_error: CatalogError) -> CatalogError {
    CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence)
}

fn find_index(
    entities: &[riffdb_contract_ir::EntitySchema],
    index_id: IndexId,
) -> Option<&IndexSchema> {
    entities
        .iter()
        .flat_map(riffdb_contract_ir::EntitySchema::indexes)
        .find(|index| index.id() == index_id)
}

fn find_index_owner(schema: &SchemaIr, index_id: IndexId) -> Option<(&EntitySchema, &IndexSchema)> {
    schema.entities().iter().find_map(|entity| {
        entity.indexes().iter().find_map(|index| {
            if index.id() != index_id {
                return None;
            }
            match index.key_schema().purpose() {
                KeyPurpose::Index {
                    entity_type,
                    index_id: owner,
                } if entity_type == entity.id() && owner == index_id => Some((entity, index)),
                _ => None,
            }
        })
    })
}

#[expect(
    clippy::mutable_key_type,
    reason = "Historical binding ordering uses immutable lineage text, version and bundle hash; accounting controls do not affect keys."
)]
fn load_historical_bundle<'a, S: ReadOnlyCatalogHistoryEvidenceV1>(
    session: &mut S,
    loaded_bundles: &'a mut BTreeMap<HistoricalBindingRef, ValidatedContractBundle>,
    lineage: &riffdb_types::ContractLineage,
    version: riffdb_types::ContractVersion,
    bundle_hash: riffdb_types::ContractBundleHash,
) -> Result<&'a ValidatedContractBundle, CatalogError> {
    let binding = HistoricalBindingRef {
        lineage: lineage.clone(),
        version,
        bundle_hash,
    };
    if !loaded_bundles.contains_key(&binding) {
        let evidence = session
            .read_historical_bundle(lineage, version, bundle_hash)?
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
        let bundle = validate_bundle_evidence(&evidence)?;
        loaded_bundles.insert(binding.clone(), bundle);
    }
    loaded_bundles
        .get(&binding)
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))
}

fn validate_bundle_evidence(
    evidence: &HistoricalBundleEvidence,
) -> Result<ValidatedContractBundle, CatalogError> {
    let bundle = ValidatedContractBundle::decode(evidence.bytes().as_bytes())?;
    if bundle.lineage() != evidence.lineage()
        || bundle.contract_version() != evidence.version()
        || bundle.bundle_hash() != evidence.bundle_hash()
    {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    }
    Ok(bundle)
}

fn historical_order_key(item: &HistoricalSemanticEvidence) -> Vec<u8> {
    let mut key = Vec::new();
    match item {
        HistoricalSemanticEvidence::Bundle(bundle) => {
            key.push(0x01);
            push_lineage(&mut key, bundle.lineage());
            key.extend_from_slice(&bundle.version().to_be_bytes());
            key.extend_from_slice(bundle.bundle_hash().as_bytes());
        }
        HistoricalSemanticEvidence::ContractMigrationEdge(edge) => {
            key.extend_from_slice(&[0x01, 0xff]);
            let artifacts = edge.retirement().artifacts();
            key.extend_from_slice(artifacts.parent().as_bytes());
            key.extend_from_slice(artifacts.candidate().as_bytes());
            key.extend_from_slice(edge.retirement().operation_id().as_bytes());
        }
        HistoricalSemanticEvidence::PlanReference(plan) => {
            key.push(0x02);
            push_lineage(&mut key, plan.contract_lineage());
            key.extend_from_slice(&plan.contract_version().to_be_bytes());
            key.extend_from_slice(plan.contract_bundle_hash().as_bytes());
            key.extend_from_slice(&plan.command_id().to_be_bytes());
            key.extend_from_slice(plan.command_plan_hash().as_bytes());
        }
        HistoricalSemanticEvidence::ActiveCatalog(None) => key.extend_from_slice(&[0x03, 0x00]),
        HistoricalSemanticEvidence::ActiveCatalog(Some(active)) => {
            key.extend_from_slice(&[0x03, 0x01]);
            push_lineage(&mut key, active.lineage());
            key.extend_from_slice(&active.version().to_be_bytes());
            key.extend_from_slice(active.bundle_hash().as_bytes());
        }
        HistoricalSemanticEvidence::PersistedKey(evidence) => {
            key.push(0x04);
            match evidence.key() {
                IrOpaquePersistedKeyV1::Entity {
                    key: entity_key, ..
                } => {
                    key.push(0x01);
                    key.extend_from_slice(entity_key.as_bytes());
                }
                IrOpaquePersistedKeyV1::IndexRangePrefix(prefix) => {
                    key.push(0x03);
                    key.extend_from_slice(prefix.as_bytes());
                }
                IrOpaquePersistedKeyV1::PartitionIndex(target) => {
                    key.push(0x03);
                    key.extend_from_slice(&target.to_key_bytes());
                }
            }
        }
        HistoricalSemanticEvidence::IndexMigrationRow(evidence) => {
            key.push(0x04);
            key.push(0x02);
            key.extend_from_slice(evidence.physical_key().as_bytes());
        }
        HistoricalSemanticEvidence::CapabilityPartition(evidence) => {
            key.push(0x05);
            key.extend_from_slice(evidence.capability_id().as_bytes());
            key.extend_from_slice(&evidence.entry_ordinal().to_be_bytes());
            push_lineage(&mut key, evidence.scoped_partition().lineage());
            let partition_key = evidence.scoped_partition().partition_key();
            key.extend_from_slice(&partition_key.aggregate_type_id().to_be_bytes());
            let length = u32::try_from(partition_key.as_bytes().len()).unwrap_or(u32::MAX);
            key.extend_from_slice(&length.to_be_bytes());
            key.extend_from_slice(partition_key.as_bytes());
        }
    }
    key
}

fn push_lineage(output: &mut Vec<u8>, lineage: &riffdb_types::ContractLineage) {
    let length = u32::try_from(lineage.as_bytes().len()).unwrap_or(u32::MAX);
    output.extend_from_slice(&length.to_be_bytes());
    output.extend_from_slice(lineage.as_bytes());
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use riffdb_storage_api::{
        CapabilityGrantV1, CapabilityPermissionKindV1, CapabilityPermissionV1,
        CapabilityPermissionsV1, CapabilityRequestedRecordV1,
        HistoricalCapabilityPartitionEvidenceV1, StoredCapabilityRecordV1,
    };
    use riffdb_types::{
        ActorId, ActorKind, AdministrationSequence, AggregateTypeId, Audience, CapabilityId,
        CapabilityTokenDigest, ContractLineage, DatabaseId, DigestKeyId, Environment,
        PartitionKeyBuilder, PartitionScopeV1, RequestId, ScopedPartitionV1, TenantScope,
        Timestamp,
    };

    use super::*;
    use crate::lineage::{MAX_ACTIVE_LINEAGE_BUNDLES_V1, MAX_ACTIVE_LINEAGE_CANONICAL_BYTES_V1};

    #[test]
    fn startup_maps_incremental_lineage_limits_to_invalid_history() {
        let mut count = LineageBudget::default();
        for _ in 0..MAX_ACTIVE_LINEAGE_BUNDLES_V1 {
            count.push_bundle(0).expect("exact candidate count");
        }
        let candidate_error = count.push_bundle(0).expect_err("candidate one over");
        assert_eq!(
            candidate_error.kind(),
            CatalogErrorKind::LineageBundleCountLimit
        );
        assert_eq!(
            map_history_lineage_error(candidate_error).kind(),
            CatalogErrorKind::InvalidHistoricalEvidence
        );

        let mut bytes = LineageBudget::default();
        bytes
            .push_bundle(MAX_ACTIVE_LINEAGE_CANONICAL_BYTES_V1)
            .expect("exact candidate bytes");
        let candidate_error = bytes.push_bundle(1).expect_err("candidate one byte over");
        assert_eq!(
            candidate_error.kind(),
            CatalogErrorKind::LineageCanonicalBytesLimit
        );
        assert_eq!(
            map_history_lineage_error(candidate_error).kind(),
            CatalogErrorKind::InvalidHistoricalEvidence
        );
    }

    #[test]
    fn capability_partition_history_order_matches_the_shared_golden_vector() {
        let mut first_key =
            PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("aggregate ID"));
        first_key.push_u64(1).expect("bounded component");
        let mut second_key =
            PartitionKeyBuilder::new(AggregateTypeId::new(2).expect("aggregate ID"));
        second_key.push_u64(2).expect("bounded component");
        let mut golden_key =
            PartitionKeyBuilder::new(AggregateTypeId::new(0x0102_0304).expect("aggregate ID"));
        golden_key
            .push_u64(0x0102_0304_0506_0708)
            .expect("bounded component");
        let scope = PartitionScopeV1::explicit(vec![
            ScopedPartitionV1::new(
                ContractLineage::new("a").expect("lineage"),
                first_key.finish().expect("first key"),
            ),
            ScopedPartitionV1::new(
                ContractLineage::new("budget").expect("lineage"),
                second_key.finish().expect("second key"),
            ),
            ScopedPartitionV1::new(
                ContractLineage::new("budget").expect("lineage"),
                golden_key.finish().expect("golden key"),
            ),
        ])
        .expect("canonical explicit scope");
        let permissions = CapabilityPermissionsV1::new(vec![
            CapabilityPermissionV1::unparameterized(
                CapabilityPermissionKindV1::AdministerCapabilities,
            )
            .expect("permission"),
        ])
        .expect("permissions");
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            scope,
            permissions,
            Vec::new(),
            NonZeroU16::MIN,
            Vec::new(),
        )
        .expect("grant");
        let uuid = [
            0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x01, 0x80, 0x02, 0x11, 0x22, 0x33, 0x44,
            0x55, 0x66,
        ];
        let requested = CapabilityRequestedRecordV1::new(
            DatabaseId::from_bytes([0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1])
                .expect("database"),
            Environment::new("test").expect("environment"),
            ActorId::new("operator").expect("actor"),
            ActorKind::Human,
            NonZeroU32::new(60).expect("duration"),
            vec![Audience::new("riffdb-test").expect("audience")],
            grant,
        )
        .expect("requested capability");
        let capability = StoredCapabilityRecordV1::active(
            CapabilityId::from_bytes(uuid).expect("capability UUIDv7"),
            CapabilityTokenDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key"),
                [0x31; 32],
            ),
            requested,
            Timestamp::new(10, 0).expect("issued at"),
            Timestamp::new(70, 0).expect("expires at"),
            AdministrationSequence::first(),
            RequestId::from_bytes([0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 2])
                .expect("request UUIDv7"),
        )
        .expect("stored capability");
        let evidence =
            HistoricalCapabilityPartitionEvidenceV1::from_capability_entry(&capability, 2)
                .expect("third explicit entry");
        let expected = vec![
            0x05, 0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x01, 0x80, 0x02, 0x11, 0x22, 0x33,
            0x44, 0x55, 0x66, 0x00, 0x02, 0x00, 0x00, 0x00, 0x06, b'b', b'u', b'd', b'g', b'e',
            b't', 0x01, 0x02, 0x03, 0x04, 0x00, 0x00, 0x00, 0x0e, 0x50, 0x01, 0x01, 0x02, 0x03,
            0x04, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
        ];

        assert_eq!(evidence.entry_ordinal(), 2);
        assert_eq!(evidence.semantic_bytes().expect("charge"), 51);
        assert_eq!(evidence.evidence_order_key(), expected);
        assert_eq!(
            historical_order_key(&HistoricalSemanticEvidence::CapabilityPartition(evidence)),
            expected
        );
    }
}
