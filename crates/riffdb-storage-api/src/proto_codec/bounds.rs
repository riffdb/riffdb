#![expect(
    clippy::expect_used,
    reason = "validated nonzero bounds and capped encoded lengths fit their destination integers"
)]

//! Canonical-envelope write-set accounting.

use prost::Message as _;
#[cfg(test)]
use riffdb_types::{CanonicalRecord, CanonicalValue};

use crate::{
    AtomicCommandRecordSet, CommandFrameBoundV1, CommandWriteClassBreakdownV1, CommitIntent,
    DurabilityMode, DurableKeySchemaBindingV1, EncodedWriteSetUpperBound, EntityMutation,
    IndexEntryMutationV1, IndexEpochAdvanceV1, MAX_COMMAND_WRITE_BYTES, MAX_SERVICE_AUDIT_BYTES,
    MAX_STAGED_WRITE_BYTES, StorageValueError, StoredReadDependenciesV1,
    VectorEvidenceIndexEntryV1, VectorEvidenceMutationV1, VectorEvidenceTransitionPlanV1,
};

use super::vector_evidence::{VECTOR_HEALTH_OBSERVATION, VECTOR_OBSERVATION};
use super::{
    COMMIT, CanonicalStoredEnvelopeV1, DurableCodecError, DurableCodecErrorKind, ENTITY, EVENT,
    EVENT_ROUTE, EVENT_V2, INDEX_ENTRY, INDEX_EPOCH, OUTCOME_V4, PROVENANCE_V2, binding_to_proto,
    causation_to_proto, claims_to_proto, dependencies_to_proto, durability_to_proto,
    encode_application_sequence_allocator_v1, encode_commit_record_v1, encode_durable_event_v1,
    encode_entity_record_v1, encode_event_route_v1, encode_index_entry_v2, encode_index_epoch_v1,
    encode_outbox_intent_v1, encode_provenance_record_v1, encode_stored_outcome_v1,
    encode_vector_evidence_index_v1, encode_vector_evidence_v1, entity_target_to_proto,
    event_policy_anchor_to_proto, identity_to_proto, plan_to_proto, storage_result,
    timestamp_to_proto,
};

const OUTBOX_INTENT: &str = "riffdb.storage.v1.StoredOutboxIntentV2";
const MAXIMUM_WIDTH_U64: u64 = u64::MAX;
const SIZING_EVENT_HASH: [u8; 32] = [0xff; 32];
/// Domain-separated entity-record hash charge (same width as event hashes).
const SIZING_ENTITY_RECORD_HASH: [u8; 32] = [0xff; 32];

const _: () = assert!(SIZING_EVENT_HASH.len() == 32);
// Couple to the real EntityRecordHash width (not a free-floating literal).
const _: () = assert!(
    SIZING_ENTITY_RECORD_HASH.len() == core::mem::size_of::<riffdb_types::EntityRecordHash>()
);
const _: () = assert!(SIZING_EVENT_HASH.len() == SIZING_ENTITY_RECORD_HASH.len());

/// Framing of one command capsule inside its segment row, at its maximum:
/// the capsule and base message tags and lengths, its ordinals and wire
/// version (ADR-0039 Amendment 2 decision 2).
pub const COMMAND_CAPSULE_FRAMING_BOUND_BYTES: usize = 512;
/// One segment manifest entry at its maximum: kind, member, the exact
/// derived key (at most 64 bytes) and its command, member and segment
/// ordinals with their framing.
pub const COMMAND_MANIFEST_ENTRY_BOUND_BYTES: usize = 128;
/// Framing a backend adds to one physical row's key beyond the command-prefix
/// key bytes (its table discriminant and length framing).
pub const PHYSICAL_KEY_FRAMING_BOUND_BYTES: usize = 16;

/// Codec-minted proof that complete sequence-free sizing exceeded only the
/// accepted per-command cap ([`MAX_COMMAND_WRITE_BYTES`], ADR-0039
/// Amendment 2 decision 1).
///
/// This witness has no public constructor or fields. Callers can receive and
/// consume it only through [`command_write_set_upper_bound_v1`].
///
/// ```compile_fail
/// use riffdb_storage_api::{
///     AggregateCapExceededOriginV1, EncodedWriteSetUpperBoundResultV1,
/// };
///
/// let _forged = EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(
///     AggregateCapExceededOriginV1 { _codec_origin: () },
/// );
/// ```
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct AggregateCapExceededOriginV1 {
    _codec_origin: (),
}

impl AggregateCapExceededOriginV1 {
    const fn from_final_comparison() -> Self {
        Self { _codec_origin: () }
    }
}

/// Closed result of complete sequence-free durable write-set sizing.
#[derive(Debug, Eq, PartialEq)]
pub enum EncodedWriteSetUpperBoundResultV1 {
    /// Every complete record and the checked aggregate fit the accepted cap.
    Fits(EncodedWriteSetUpperBound),
    /// Every record and checked addition succeeded, but the final aggregate exceeds the cap.
    ExceedsAcceptedAggregateCap(AggregateCapExceededOriginV1),
}

#[derive(Clone, Copy)]
struct RawWriteClassBreakdownV1 {
    allocator: usize,
    pending_resolution: usize,
    entities: usize,
    index_entries: usize,
    index_epochs: usize,
    outcome: usize,
    events: usize,
    outbox_intents: usize,
    provenance: usize,
    commit: usize,
}

impl RawWriteClassBreakdownV1 {
    fn total(self) -> Result<usize, DurableCodecError> {
        sum_sizes([
            Ok(self.allocator),
            Ok(self.pending_resolution),
            Ok(self.entities),
            Ok(self.index_entries),
            Ok(self.index_epochs),
            Ok(self.outcome),
            Ok(self.events),
            Ok(self.outbox_intents),
            Ok(self.provenance),
            Ok(self.commit),
        ])
    }

    fn checked(self) -> Result<CommandWriteClassBreakdownV1, DurableCodecError> {
        CommandWriteClassBreakdownV1::new(
            self.allocator,
            self.pending_resolution,
            self.entities,
            self.index_entries,
            self.index_epochs,
            self.outcome,
            self.events,
            self.outbox_intents,
            self.provenance,
            self.commit,
        )
        .map_err(|_| DurableCodecError::invariant())
    }
}

/// Canonical envelopes for one final command graph, ready for backend staging.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EncodedAtomicCommandRecordSetV1 {
    allocator: CanonicalStoredEnvelopeV1,
    entities: Vec<Option<CanonicalStoredEnvelopeV1>>,
    vector_evidence: Vec<Option<CanonicalStoredEnvelopeV1>>,
    index_entries: Vec<Option<CanonicalStoredEnvelopeV1>>,
    index_epochs: Vec<CanonicalStoredEnvelopeV1>,
    outcome: CanonicalStoredEnvelopeV1,
    events: Vec<CanonicalStoredEnvelopeV1>,
    event_routes: Vec<CanonicalStoredEnvelopeV1>,
    outbox_intents: Vec<CanonicalStoredEnvelopeV1>,
    provenance: CanonicalStoredEnvelopeV1,
    commit: CanonicalStoredEnvelopeV1,
    actual_charge: CommandWriteClassBreakdownV1,
}

/// Canonical envelopes shared by the successful-command capsule layout.
///
/// The segment path constructs envelopes only for entity/index state that is
/// stored independently. Outcome, provenance, commit, event, route, and outbox
/// facts are encoded once in the canonical command segment after audit members
/// have been allocated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EncodedCapsuleCommandRecordSetV1 {
    entities: Vec<Option<CanonicalStoredEnvelopeV1>>,
    vector_evidence: Vec<Option<CanonicalStoredEnvelopeV1>>,
    index_entries: Vec<Option<CanonicalStoredEnvelopeV1>>,
    index_epochs: Vec<CanonicalStoredEnvelopeV1>,
}

/// Move-only canonical entity/index preparation produced before sequence assignment.
///
/// Semantic members travel with their encoded envelopes until the complete
/// record graph constructor consumes them.  That constructor joins the index
/// members to the exact reserved write plan before retaining only the canonical
/// envelopes, preventing a caller from pairing equal-size bytes with another
/// command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedCapsuleCommandFragmentsV1 {
    entities: Vec<crate::CommittedEntityMutationV1>,
    index_entries: Vec<crate::IndexEntryMutationV1>,
    entity_references: Vec<crate::CommittedEntityReferenceV2>,
    encoded: PreparedCapsuleEnvelopesV1,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PreparedCapsuleEnvelopesV1 {
    entities: Vec<Option<CanonicalStoredEnvelopeV1>>,
    index_entries: Vec<Option<CanonicalStoredEnvelopeV1>>,
}

impl PreparedCapsuleCommandFragmentsV1 {
    /// Borrows canonical entity mutations retained with their envelopes.
    #[must_use]
    pub fn entities(&self) -> &[crate::CommittedEntityMutationV1] {
        &self.entities
    }

    /// Borrows exact post-image references proven by this preparation.
    #[must_use]
    pub fn entity_references(&self) -> &[crate::CommittedEntityReferenceV2] {
        &self.entity_references
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Vec<crate::CommittedEntityMutationV1>,
        Vec<crate::IndexEntryMutationV1>,
        Vec<crate::CommittedEntityReferenceV2>,
        PreparedCapsuleEnvelopesV1,
    ) {
        (
            self.entities,
            self.index_entries,
            self.entity_references,
            self.encoded,
        )
    }
}

/// Canonically encodes sequence-free entity and secondary-index postimages once.
pub fn prepare_capsule_command_fragments_v1(
    entities: Vec<crate::CommittedEntityMutationV1>,
    index_entries: Vec<crate::IndexEntryMutationV1>,
) -> Result<PreparedCapsuleCommandFragmentsV1, DurableCodecError> {
    let encoded_entities = entities
        .iter()
        .map(|value| {
            value
                .live_post_image()
                .map(encode_entity_record_v1)
                .transpose()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let encoded_index_entries = index_entries
        .iter()
        .map(|value| match value {
            crate::IndexEntryMutationV1::Delete(_) => Ok(None),
            crate::IndexEntryMutationV1::Put(value) => encode_index_entry_v2(value).map(Some),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let entity_references = entities
        .iter()
        .map(crate::CommittedEntityReferenceV2::from_live_mutation)
        .collect::<Result<Vec<_>, _>>()
        .map_err(DurableCodecError::from_storage_value)?
        .into_iter()
        .flatten()
        .collect();
    Ok(PreparedCapsuleCommandFragmentsV1 {
        entities,
        index_entries,
        entity_references,
        encoded: PreparedCapsuleEnvelopesV1 {
            entities: encoded_entities,
            index_entries: encoded_index_entries,
        },
    })
}

impl EncodedCapsuleCommandRecordSetV1 {
    /// Consumes the checked independently stored envelopes.
    #[allow(clippy::type_complexity)]
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        Vec<Option<CanonicalStoredEnvelopeV1>>,
        Vec<Option<CanonicalStoredEnvelopeV1>>,
        Vec<Option<CanonicalStoredEnvelopeV1>>,
        Vec<CanonicalStoredEnvelopeV1>,
    ) {
        (
            self.entities,
            self.vector_evidence,
            self.index_entries,
            self.index_epochs,
        )
    }
}

impl EncodedAtomicCommandRecordSetV1 {
    /// Returns allocator metadata to stage with the command graph.
    #[must_use]
    pub const fn allocator(&self) -> &CanonicalStoredEnvelopeV1 {
        &self.allocator
    }

    /// Returns entity envelopes aligned with the semantic mutation list.
    ///
    /// `None` is a checked deletion and therefore stores no current row.
    #[must_use]
    pub fn entities(&self) -> &[Option<CanonicalStoredEnvelopeV1>] {
        &self.entities
    }

    /// Returns vector-evidence changes aligned with the semantic mutation list.
    ///
    /// `None` is a checked deletion and therefore stores no current row.
    #[must_use]
    pub fn vector_evidence(&self) -> &[Option<CanonicalStoredEnvelopeV1>] {
        &self.vector_evidence
    }

    /// Returns index changes aligned with the semantic mutation list.
    ///
    /// `None` is a physical deletion and therefore has zero encoded-byte charge.
    #[must_use]
    pub fn index_entries(&self) -> &[Option<CanonicalStoredEnvelopeV1>] {
        &self.index_entries
    }

    /// Returns authoritative index-epoch post-image envelopes.
    #[must_use]
    pub fn index_epochs(&self) -> &[CanonicalStoredEnvelopeV1] {
        &self.index_epochs
    }

    /// Returns the sole terminal outcome envelope.
    #[must_use]
    pub const fn outcome(&self) -> &CanonicalStoredEnvelopeV1 {
        &self.outcome
    }

    /// Returns standalone event envelopes in ordinal order.
    #[must_use]
    pub fn events(&self) -> &[CanonicalStoredEnvelopeV1] {
        &self.events
    }

    /// Returns payload-free partition event-route envelopes in ordinal order.
    #[must_use]
    pub fn event_routes(&self) -> &[CanonicalStoredEnvelopeV1] {
        &self.event_routes
    }

    /// Returns reciprocal outbox-intent envelopes in event order.
    #[must_use]
    pub fn outbox_intents(&self) -> &[CanonicalStoredEnvelopeV1] {
        &self.outbox_intents
    }

    /// Returns the immutable provenance envelope.
    #[must_use]
    pub const fn provenance(&self) -> &CanonicalStoredEnvelopeV1 {
        &self.provenance
    }

    /// Returns the authoritative commit-log envelope.
    #[must_use]
    pub const fn commit(&self) -> &CanonicalStoredEnvelopeV1 {
        &self.commit
    }

    /// Returns exact complete-envelope bytes charged by record class.
    #[must_use]
    pub const fn actual_charge(&self) -> CommandWriteClassBreakdownV1 {
        self.actual_charge
    }

    /// Consumes the checked record set into its canonical envelopes.
    ///
    /// Storage backends use this after the complete write-set charge has been
    /// proven so the same owned byte buffers can be inserted into storage and
    /// retained by a durability frame without cloning every record payload.
    #[allow(clippy::type_complexity)]
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        CanonicalStoredEnvelopeV1,
        Vec<Option<CanonicalStoredEnvelopeV1>>,
        Vec<Option<CanonicalStoredEnvelopeV1>>,
        Vec<Option<CanonicalStoredEnvelopeV1>>,
        Vec<CanonicalStoredEnvelopeV1>,
        CanonicalStoredEnvelopeV1,
        Vec<CanonicalStoredEnvelopeV1>,
        Vec<CanonicalStoredEnvelopeV1>,
        Vec<CanonicalStoredEnvelopeV1>,
        CanonicalStoredEnvelopeV1,
        CanonicalStoredEnvelopeV1,
        CommandWriteClassBreakdownV1,
    ) {
        (
            self.allocator,
            self.entities,
            self.vector_evidence,
            self.index_entries,
            self.index_epochs,
            self.outcome,
            self.events,
            self.event_routes,
            self.outbox_intents,
            self.provenance,
            self.commit,
            self.actual_charge,
        )
    }
}

/// Computes a conservative sequence-free canonical-envelope reservation.
///
/// This creates private Protobuf sizing projections, not semantic records. The
/// projections cannot escape this function or enter decode/persistence APIs.
/// Every variable field is copied from the retained candidate, while future
/// sequence and entity-version varints use their maximum encoded width.
pub fn command_write_set_upper_bound_v1(
    intent: &CommitIntent,
    index_entries: &[IndexEntryMutationV1],
    index_epochs: &[IndexEpochAdvanceV1],
) -> Result<EncodedWriteSetUpperBoundResultV1, DurableCodecError> {
    command_write_set_upper_bound_with_vector_evidence_v1(intent, index_entries, index_epochs, &[])
}

/// Computes a conservative sequence-free reservation including vector evidence.
pub fn command_write_set_upper_bound_with_vector_evidence_v1(
    intent: &CommitIntent,
    index_entries: &[IndexEntryMutationV1],
    index_epochs: &[IndexEpochAdvanceV1],
    vector_evidence: &[VectorEvidenceTransitionPlanV1],
) -> Result<EncodedWriteSetUpperBoundResultV1, DurableCodecError> {
    command_write_set_upper_bound_with_cascade_reserve_v1(
        intent,
        index_entries,
        index_epochs,
        vector_evidence,
        &CascadeWithholdingV1::none(),
    )
}

/// One cascade relationship's children, reserved at its declared maximum in
/// place of the children discovered (ADR-0424 Amendment 7).
///
/// Every value comes from the plan and the schema: `maximum + 1` children,
/// the child entity's maximum primary-key bytes, each of its indexes' maximum
/// entry-key bytes and epoch target, and its vector productions. None
/// depends on a child the caller's policy hides.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CascadeDeleteReserveV1 {
    pub(crate) children: usize,
    pub(crate) entity_type: riffdb_types::EntityTypeId,
    pub(crate) key_bytes: usize,
    pub(crate) index_key_bytes: Vec<usize>,
    pub(crate) index_epochs: Vec<crate::PartitionIndexTarget>,
    pub(crate) vector_productions: usize,
    pub(crate) vector_fields: Vec<riffdb_types::FieldId>,
    pub(crate) partition: riffdb_types::PartitionKey,
    pub(crate) partition_key_bytes: usize,
}

impl CascadeDeleteReserveV1 {
    /// The reserved child entity.
    #[must_use]
    pub const fn entity_type(&self) -> riffdb_types::EntityTypeId {
        self.entity_type
    }

    /// The child's indexes, in the order of their reserved key bytes.
    pub fn index_ids(&self) -> impl Iterator<Item = riffdb_types::IndexId> + '_ {
        self.index_epochs
            .iter()
            .map(crate::PartitionIndexTarget::index_id)
    }

    /// Describes one relationship's reserved children: `vector_fields` are
    /// the child's vector fields, one production each, and `partition` the
    /// root's partition, which every child shares (`DEL-003`).
    #[must_use]
    pub fn new(
        children: usize,
        entity_type: riffdb_types::EntityTypeId,
        key_bytes: usize,
        index_key_bytes: Vec<usize>,
        index_epochs: Vec<crate::PartitionIndexTarget>,
        vector_fields: Vec<riffdb_types::FieldId>,
        partition: riffdb_types::PartitionKey,
    ) -> Self {
        Self {
            children,
            entity_type,
            key_bytes,
            index_key_bytes,
            index_epochs,
            vector_productions: vector_fields.len(),
            partition_key_bytes: partition.as_bytes().len(),
            vector_fields,
            partition,
        }
    }
}

/// A command's held hidden cascade children, withheld from its write-set
/// sizing and its semantic charge, and each relationship's reserve, charged
/// in every case (ADR-0424 Amendment 7).
///
/// `withheld_index_entries` marks, in `index_entries` order, each index
/// delete a held hidden child derived with the relationship and the position
/// of its index in that relationship's reserve. With no reserve, nothing is
/// withheld.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CascadeWithholdingV1 {
    reserve: Vec<CascadeDeleteReserveV1>,
    withheld_index_entries: Vec<Option<(usize, usize)>>,
}

impl CascadeWithholdingV1 {
    /// No cascade reserve: every write is charged where it is discovered.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            reserve: Vec::new(),
            withheld_index_entries: Vec::new(),
        }
    }

    /// Withholds a command's held hidden cascade children in favor of
    /// `reserve`.
    #[must_use]
    pub const fn new(
        reserve: Vec<CascadeDeleteReserveV1>,
        withheld_index_entries: Vec<Option<(usize, usize)>>,
    ) -> Self {
        Self {
            reserve,
            withheld_index_entries,
        }
    }

    pub(crate) fn reserve(&self) -> &[CascadeDeleteReserveV1] {
        &self.reserve
    }
}

/// Which records the held hidden cascade children stage, each checked
/// against its own relationship's reserve, so the reservation still
/// dominates every final encoding.
pub(crate) struct WithheldWrites {
    pub(crate) mutations: Vec<bool>,
    pub(crate) entries: Vec<bool>,
    pub(crate) epochs: Vec<bool>,
    pub(crate) vectors: Vec<bool>,
}

impl WithheldWrites {
    /// Marks the held hidden children's writes. Each withheld write must be
    /// one its own relationship reserves: a delete of the relationship's
    /// child entity within its maximum key bytes, an index delete within
    /// that index's maximum key bytes, and an evidence delete of one of its
    /// productions, and no relationship's withheld writes may exceed its
    /// reserve.
    pub(crate) fn check(
        intent: &CommitIntent,
        index_entries: &[IndexEntryMutationV1],
        index_epochs: &[IndexEpochAdvanceV1],
        vector_evidence: &[VectorEvidenceTransitionPlanV1],
        withholding: &CascadeWithholdingV1,
    ) -> Result<Self, StorageValueError> {
        let mutations = intent.evaluated().mutations();
        let reserve = withholding.reserve.as_slice();
        if reserve.is_empty() {
            if withholding
                .withheld_index_entries
                .iter()
                .any(Option::is_some)
            {
                return Err(StorageValueError::InvalidShape);
            }
            return Ok(Self {
                mutations: vec![false; mutations.len()],
                entries: vec![false; index_entries.len()],
                epochs: vec![false; index_epochs.len()],
                vectors: vec![false; vector_evidence.len()],
            });
        }
        if withholding.withheld_index_entries.len() != index_entries.len() {
            return Err(StorageValueError::InvalidShape);
        }
        // Only a held hidden child is withheld; a visible child is charged
        // where it is discovered, and the reserve covers it again.
        let hidden: std::collections::BTreeSet<&crate::EntityTarget> = intent
            .evaluated()
            .validation_request()
            .hidden_cascade_targets()
            .into_iter()
            .collect();
        // Relationships over one child entity share its children and its
        // key bound; each pool is charged at their summed reserve.
        let pool = |entity: riffdb_types::EntityTypeId| {
            reserve
                .iter()
                .filter(|relationship| relationship.entity_type == entity)
                .try_fold(
                    (0usize, 0usize, None),
                    |(children, productions, key), relationship| {
                        Some((
                            children.checked_add(relationship.children)?,
                            productions.checked_add(
                                relationship
                                    .children
                                    .checked_mul(relationship.vector_productions)?,
                            )?,
                            Some(relationship.key_bytes.min(key.unwrap_or(usize::MAX))),
                        ))
                    },
                )
        };
        let mut children_used = std::collections::BTreeMap::new();
        let mut withheld_mutations = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            let target = mutation.target();
            let withheld = hidden.contains(target);
            if withheld {
                let (children, _, key) =
                    pool(target.entity_type_id()).ok_or(StorageValueError::SizeOverflow)?;
                let used = children_used
                    .entry(target.entity_type_id())
                    .or_insert(0usize);
                *used += 1;
                if !mutation.is_delete()
                    || key.is_none_or(|key| target.key().as_bytes().len() > key)
                    || *used > children
                {
                    return Err(StorageValueError::InvalidShape);
                }
            }
            withheld_mutations.push(withheld);
        }
        let mut entries_used = std::collections::BTreeMap::new();
        let mut entries = Vec::with_capacity(index_entries.len());
        for (entry, slot) in index_entries
            .iter()
            .zip(&withholding.withheld_index_entries)
        {
            if let Some((relationship, index)) = *slot {
                let reserved = reserve
                    .get(relationship)
                    .ok_or(StorageValueError::InvalidShape)?;
                let key_bytes = reserved
                    .index_key_bytes
                    .get(index)
                    .ok_or(StorageValueError::InvalidShape)?;
                let (children, _, _) =
                    pool(reserved.entity_type).ok_or(StorageValueError::SizeOverflow)?;
                let used = entries_used
                    .entry((reserved.entity_type, index))
                    .or_insert(0usize);
                *used += 1;
                if !matches!(entry, IndexEntryMutationV1::Delete(_))
                    || entry.key().as_bytes().len() > *key_bytes
                    || *used > children
                {
                    return Err(StorageValueError::InvalidShape);
                }
            }
            entries.push(slot.is_some());
        }
        let mut epochs = Vec::with_capacity(index_epochs.len());
        for advance in index_epochs {
            epochs.push(reserve.iter().any(|relationship| {
                relationship
                    .index_epochs
                    .contains(advance.post_image().target())
            }));
        }
        let mut productions_used = std::collections::BTreeMap::new();
        let mut vectors = Vec::with_capacity(vector_evidence.len());
        for transition in vector_evidence {
            let target = transition.target();
            let withheld = hidden.contains(target);
            if withheld {
                let (_, productions, key) =
                    pool(target.entity_type_id()).ok_or(StorageValueError::SizeOverflow)?;
                let partition_bytes = reserve
                    .iter()
                    .filter(|relationship| relationship.entity_type == target.entity_type_id())
                    .map(|relationship| relationship.partition_key_bytes)
                    .min()
                    .unwrap_or(0);
                let used = productions_used
                    .entry(target.entity_type_id())
                    .or_insert(0usize);
                *used += 1;
                if key.is_none_or(|key| target.key().as_bytes().len() > key)
                    || *used > productions
                    || transition
                        .observation_target()
                        .partition_key()
                        .as_bytes()
                        .len()
                        > partition_bytes
                    || transition.observation_target().lineage().as_bytes().len()
                        > riffdb_types::MAX_CONTRACT_LINEAGE_BYTES
                {
                    return Err(StorageValueError::InvalidShape);
                }
            }
            vectors.push(withheld);
        }
        Ok(Self {
            mutations: withheld_mutations,
            entries,
            epochs,
            vectors,
        })
    }
}

/// Sizing lengths of one reserved child of a relationship, each at its
/// maximum, so the reserve dominates whatever a child stages.
struct ReservedChild {
    target_len: usize,
    dependency_len: usize,
}

impl ReservedChild {
    fn new(relationship: &CascadeDeleteReserveV1) -> Self {
        use riffdb_proto::storage::v1 as wire;
        let target = wire::EntityTargetV1 {
            entity_type_id: relationship.entity_type.get(),
            entity_key: vec![0; relationship.key_bytes],
        };
        let target_len = target.encoded_len();
        let dependency_len = sizing_present_dependency_len(target);
        Self {
            target_len,
            dependency_len,
        }
    }
}

fn sizing_present_dependency_len(target: riffdb_proto::storage::v1::EntityTargetV1) -> usize {
    use riffdb_proto::storage::v1 as wire;
    use wire::expected_entity_state_v1::State;
    use wire::stored_read_dependency_v1::Dependency;
    wire::StoredReadDependenciesV1 {
        dependencies: vec![wire::StoredReadDependencyV1 {
            dependency: Some(Dependency::EntityObservation(
                wire::EntityReadDependencyV1 {
                    target: Some(target),
                    expected: Some(wire::ExpectedEntityStateV1 {
                        state: Some(State::PresentEntityVersion(MAXIMUM_WIDTH_U64)),
                    }),
                },
            )),
        }],
    }
    .encoded_len()
}

fn repeat_reserved(
    reserve: &[CascadeDeleteReserveV1],
    each: impl Fn(&CascadeDeleteReserveV1) -> Result<usize, DurableCodecError>,
) -> impl Iterator<Item = Result<usize, DurableCodecError>> {
    reserve.iter().flat_map(move |relationship| {
        let len = each(relationship);
        std::iter::repeat_n(len, relationship.children)
    })
}

/// Computes a conservative sequence-free reservation with a command's held
/// hidden cascade children withheld and each relationship's reserve charged
/// (ADR-0424 Amendment 7): the visible writes plus a reserve fixed by the
/// plan and the schema, so no child the caller's policy hides moves it.
///
/// The frame bound charges the command's service audits at
/// [`CommandAuditChargeV1::unknown_maximum`]; the commit path passes its
/// audits' own charge to [`command_write_set_upper_bound_with_audits_v1`].
pub fn command_write_set_upper_bound_with_cascade_reserve_v1(
    intent: &CommitIntent,
    index_entries: &[IndexEntryMutationV1],
    index_epochs: &[IndexEpochAdvanceV1],
    vector_evidence: &[VectorEvidenceTransitionPlanV1],
    withholding: &CascadeWithholdingV1,
) -> Result<EncodedWriteSetUpperBoundResultV1, DurableCodecError> {
    command_write_set_upper_bound_with_audits_v1(
        intent,
        index_entries,
        index_epochs,
        vector_evidence,
        withholding,
        CommandAuditChargeV1::unknown_maximum(),
    )
}

/// The service-audit records one command writes in its frame, charged at
/// their encoded size (ADR-0039 Amendment 3 item 6).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommandAuditChargeV1 {
    bytes: usize,
}

/// A timestamp whose encoding is as wide as any timestamp's: its sint64
/// seconds and its nanoseconds both take their widest varint.
pub const MAXIMUM_WIDTH_AUDIT_TIMESTAMP_V1: riffdb_types::Timestamp =
    match riffdb_types::Timestamp::new(i64::MIN, riffdb_types::NANOS_PER_SECOND - 1) {
        Ok(timestamp) => timestamp,
        Err(_) => panic!("the widest timestamp is valid"),
    };

impl CommandAuditChargeV1 {
    /// A command that writes no service audit.
    #[must_use]
    pub const fn none() -> Self {
        Self { bytes: 0 }
    }

    /// The conservative charge for audits not known to the caller: a started
    /// and a terminal record, each at the per-record validation ceiling.
    #[must_use]
    pub const fn unknown_maximum() -> Self {
        Self {
            bytes: 2 * MAX_SERVICE_AUDIT_BYTES,
        }
    }

    /// The started and terminal records' charge. `started` is the started
    /// record as it will be written and `terminal` the terminal record, each
    /// stamped with [`MAXIMUM_WIDTH_AUDIT_TIMESTAMP_V1`] and, for the
    /// terminal, a `Command` link at the maximum commit sequence. Both are
    /// charged at their current encoding with the administration sequence at
    /// its maximum width, so the started charge equals its encoding and the
    /// terminal charge dominates any terminal that copies the started record.
    pub fn started_and_terminal(
        started: crate::ServiceAuditAppendIntentV1,
        terminal: crate::ServiceAuditAppendIntentV1,
    ) -> Result<Self, DurableCodecError> {
        let widest = riffdb_types::AdministrationSequence::new(u64::MAX)
            .ok_or_else(DurableCodecError::invariant)?;
        let charge = |intent| {
            super::encode_service_audit_record_current(
                &crate::StoredServiceAuditRecordV1::from_owned_intent(widest, intent),
            )
            .map(|encoded| encoded.as_bytes().len())
        };
        let bytes = charge(started)?
            .checked_add(charge(terminal)?)
            .ok_or_else(DurableCodecError::invariant)?;
        Ok(Self { bytes })
    }

    /// The charged bytes.
    #[must_use]
    pub const fn bytes(self) -> usize {
        self.bytes
    }
}

/// [`command_write_set_upper_bound_with_cascade_reserve_v1`] with the
/// command's service audits charged at `audits`.
pub fn command_write_set_upper_bound_with_audits_v1(
    intent: &CommitIntent,
    index_entries: &[IndexEntryMutationV1],
    index_epochs: &[IndexEpochAdvanceV1],
    vector_evidence: &[VectorEvidenceTransitionPlanV1],
    withholding: &CascadeWithholdingV1,
    audits: CommandAuditChargeV1,
) -> Result<EncodedWriteSetUpperBoundResultV1, DurableCodecError> {
    let withheld = WithheldWrites::check(
        intent,
        index_entries,
        index_epochs,
        vector_evidence,
        withholding,
    )
    .map_err(|_| DurableCodecError::invariant())?;
    let reserve = withholding.reserve.as_slice();
    let charged_mutations = || {
        intent
            .evaluated()
            .mutations()
            .iter()
            .zip(&withheld.mutations)
            .filter(|(_, withheld)| !**withheld)
            .map(|(mutation, _)| mutation)
    };
    let charged_vectors = || {
        vector_evidence
            .iter()
            .zip(&withheld.vectors)
            .filter(|(_, withheld)| !**withheld)
            .map(|(transition, _)| transition)
    };
    let evaluated = intent.evaluated();
    let pending = intent.pending();
    let plan = evaluated.plan();
    let schema_binding = binding_to_proto(&DurableKeySchemaBindingV1::from_plan(plan));
    let schema_binding_len = schema_binding.encoded_len();
    let read_dependencies = storage_result(StoredReadDependenciesV1::from_live(
        evaluated.read_dependencies(),
    ))?;
    let identity_len = identity_to_proto(pending.identity()).encoded_len();
    let plan_len = plan_to_proto(plan).encoded_len();
    let actor_len = super::actor_to_proto(pending.actor()).encoded_len();
    let logical_time_len = timestamp_to_proto(pending.logical_time().timestamp()).encoded_len();
    let claims_len = claims_to_proto(pending.provenance_claims()).encoded_len();
    let declared_outcome_len = sizing_declared_outcome_len(evaluated.outcome())?;
    let mut read_dependencies_wire = dependencies_to_proto(&read_dependencies);
    let validation = evaluated.validation_request();
    let selection_reserve = validation.selection_dependency_reserve();
    let selection_targets = selection_reserve
        .map(|_| validation.selection_only_targets())
        .unwrap_or_default();
    if !reserve.is_empty() || !selection_targets.is_empty() {
        use riffdb_proto::storage::v1::stored_read_dependency_v1::Dependency;
        let withheld_targets: std::collections::BTreeSet<(u32, &[u8])> =
            withheld_mutation_targets(intent, &withheld.mutations)
                .chain(selection_targets)
                .map(|target| (target.entity_type_id().get(), target.key().as_bytes()))
                .collect();
        read_dependencies_wire.dependencies.retain(|dependency| {
            !matches!(
                &dependency.dependency,
                Some(Dependency::EntityObservation(observation))
                    if observation.target.as_ref().is_some_and(|target| {
                        withheld_targets
                            .contains(&(target.entity_type_id, target.entity_key.as_slice()))
                    })
            )
        });
    }
    let read_dependencies_len = sum_sizes(
        std::iter::once(Ok(read_dependencies_wire.encoded_len()))
            .chain(repeat_reserved(reserve, |relationship| {
                Ok(ReservedChild::new(relationship).dependency_len)
            })),
    )?;
    let selection_dependency_bytes = selection_reserve
        .map(|reserve| {
            let dependency =
                sizing_present_dependency_len(riffdb_proto::storage::v1::EntityTargetV1 {
                    entity_type_id: reserve.entity.get(),
                    entity_key: vec![0; reserve.maximum_key_bytes],
                });
            dependency
                .checked_mul(crate::MAX_SELECTION_POLICY_INSPECTIONS_V1)
                // Includes growth of the enclosing dependency list and
                // commit payload length varints at their maximum widths.
                .and_then(|bytes| bytes.checked_add(32))
                .ok_or_else(DurableCodecError::invariant)
        })
        .transpose()?
        .unwrap_or_default();
    let admission_request_id_len = pending.admission_request_id().as_bytes().len();
    let canonical_input_hash_len = pending.canonical_input_hash().as_bytes().len();
    let partition_hash_len = intent.partition_hash().as_bytes().len();
    let provenance_id_len = intent.provenance_id().as_bytes().len();
    let outcome_len = sizing_outcome_len(
        identity_len,
        plan_len,
        actor_len,
        logical_time_len,
        claims_len,
        declared_outcome_len,
        admission_request_id_len,
        canonical_input_hash_len,
        partition_hash_len,
        provenance_id_len,
        pending.partition_key().as_bytes().len(),
        intent
            .conflict_hashes()
            .iter()
            .map(|hash| Ok(hash.as_bytes().len())),
    )?;
    let causation_len = pending
        .causation()
        .map(|value| causation_to_proto(value).encoded_len());
    let outcome_len = sizing_successor_len(outcome_len, causation_len)?;
    let service_values_len = riffdb_types::encode_canonical_record(pending.service_values())
        .map_err(|_| DurableCodecError::invariant())?
        .len();
    let outcome_len = sum_proto_fields([
        message_field_len(1, outcome_len),
        bytes_field_len(2, service_values_len),
    ])?;
    let outcome_len = sum_proto_fields([
        message_field_len(1, outcome_len),
        bytes_field_len(2, pending.lineage_id().as_bytes().len()),
        if let Some(cause) = pending
            .causation()
            .filter(|cause| cause.released_event_rank().is_some())
        {
            varint_field_len(3, cause.causing_event_id().event_ordinal())
        } else {
            Ok(0)
        },
    ])?;
    let provenance_len = sizing_provenance_len(
        identity_len,
        plan_len,
        actor_len,
        logical_time_len,
        claims_len,
        admission_request_id_len,
        canonical_input_hash_len,
        partition_hash_len,
        provenance_id_len,
        intent
            .conflict_hashes()
            .iter()
            .map(|hash| Ok(hash.as_bytes().len())),
        charged_mutations()
            .map(|mutation| sizing_affected_entity_len(mutation, MAXIMUM_WIDTH_U64))
            .chain(repeat_reserved(reserve, |relationship| {
                sum_proto_fields([
                    message_field_len(1, ReservedChild::new(relationship).target_len),
                    varint_field_len(2, MAXIMUM_WIDTH_U64),
                ])
            })),
        (0..evaluated.event_intents().len()).map(|ordinal| {
            let ordinal = u32::try_from(ordinal).map_err(|_| DurableCodecError::invariant())?;
            Ok(sizing_event_id_len(ordinal))
        }),
    )?;
    let provenance_len = sizing_successor_len(provenance_len, causation_len)?;
    let event_reference_lens = || {
        (0..evaluated.event_intents().len()).map(|ordinal| {
            let ordinal = u32::try_from(ordinal).map_err(|_| DurableCodecError::invariant())?;
            let event_id_len = sizing_event_id_len(ordinal);
            sum_proto_fields([
                message_field_len(1, event_id_len),
                bytes_field_len(2, SIZING_EVENT_HASH.len()),
            ])
        })
    };
    let commit_len = sizing_commit_len(
        plan_len,
        actor_len,
        logical_time_len,
        declared_outcome_len,
        read_dependencies_len,
        admission_request_id_len,
        canonical_input_hash_len,
        partition_hash_len,
        provenance_id_len,
        intent
            .conflict_hashes()
            .iter()
            .map(|hash| Ok(hash.as_bytes().len())),
        charged_mutations()
            .map(|mutation| {
                conservative_entity_reference_payload_len(mutation.post_image().target())
            })
            .chain(repeat_reserved(reserve, |relationship| {
                sum_proto_fields([
                    message_field_len(1, ReservedChild::new(relationship).target_len),
                    varint_field_len(2, MAXIMUM_WIDTH_U64),
                    bytes_field_len(3, SIZING_ENTITY_RECORD_HASH.len()),
                ])
            })),
        event_reference_lens(),
        (0..evaluated.event_intents().len()).map(|ordinal| {
            let ordinal = u32::try_from(ordinal).map_err(|_| DurableCodecError::invariant())?;
            Ok(sizing_event_id_len(ordinal))
        }),
    )?;

    let event_charge = sum_sizes(evaluated.event_intents().iter().enumerate().map(
        |(ordinal, event)| {
            let event_ordinal =
                u32::try_from(ordinal).map_err(|_| DurableCodecError::invariant())?;
            let payload_len = sizing_event_len(
                event.event_type_id().get(),
                event.payload_encoded_len(),
                event_ordinal,
                event.policy_anchor(),
            )?;
            sizing_charge_len(
                if event.policy_anchor().is_some() {
                    EVENT_V2
                } else {
                    EVENT
                },
                payload_len,
            )
        },
    ))?;
    let event_route_charge = sum_sizes(evaluated.event_intents().iter().enumerate().map(
        |(ordinal, event)| {
            let ordinal = u32::try_from(ordinal).map_err(|_| DurableCodecError::invariant())?;
            let route_len = sum_proto_fields([
                message_field_len(1, sizing_event_id_len(ordinal)),
                varint_field_len(2, event.event_type_id().get()),
                bytes_field_len(3, SIZING_EVENT_HASH.len()),
            ])?;
            sizing_charge_len(EVENT_ROUTE, route_len)
        },
    ))?;

    let maintained_rows = maintained_vector_rows(
        vector_evidence
            .iter()
            .zip(&withheld.vectors)
            .filter(|(_, withheld)| !**withheld)
            .map(|(transition, _)| transition),
        reserve,
    );
    let epoch_binding_len = binding_to_proto(evaluated.post_image_schema_binding()).encoded_len();
    let charged_epoch_payloads = || {
        index_epochs
            .iter()
            .zip(&withheld.epochs)
            .filter(|(_, withheld)| !**withheld)
            .map(|(value, _)| sizing_index_epoch_len(value.post_image()))
            .chain(reserve.iter().flat_map(|relationship| {
                relationship.index_epochs.iter().map(|target| {
                    sum_proto_fields([
                        bytes_field_len(1, target.partition_key().as_bytes().len()),
                        varint_field_len(2, target.index_id().get()),
                        message_field_len(3, epoch_binding_len),
                        varint_field_len(4, MAXIMUM_WIDTH_U64),
                    ])
                })
            }))
    };
    let mut raw = RawWriteClassBreakdownV1 {
        allocator: sizing_charge_len(
            super::metadata::APPLICATION,
            key_len(1, prost::encoding::WireType::Varint)
                .checked_add(prost::encoding::encoded_len_varint(MAXIMUM_WIDTH_U64))
                .ok_or_else(DurableCodecError::invariant)?,
        )?,
        pending_resolution: 0,
        entities: sum_sizes(charged_mutations().map(|mutation| {
            sizing_entity_len(mutation, schema_binding_len)
                .and_then(|len| sizing_charge_len(ENTITY, len))
        }))?
        .checked_add(sum_sizes(charged_mutations().map(|mutation| {
            sizing_chain_head_charge(
                entity_target_to_proto(mutation.target()).encoded_len(),
                post_image_version(mutation),
            )
        }))?)
        .ok_or_else(DurableCodecError::invariant)?
        .checked_add(sum_sizes(repeat_reserved(reserve, |relationship| {
            let target_len = ReservedChild::new(relationship).target_len;
            let entity = sum_proto_fields([
                message_field_len(1, target_len),
                varint_field_len(2, MAXIMUM_WIDTH_U64),
                varint_field_len(3, MAXIMUM_WIDTH_U64),
                message_field_len(4, schema_binding_len),
                bytes_field_len(5, 0),
            ])?;
            sizing_charge_len(ENTITY, entity)?
                .checked_add(sizing_chain_head_charge(target_len, None)?)
                .ok_or_else(DurableCodecError::invariant)
        }))?)
        .ok_or_else(DurableCodecError::invariant)?
        .checked_add(sum_sizes(charged_vectors().map(|transition| {
            match transition.materialize(
                riffdb_types::CommitSequence::new(MAXIMUM_WIDTH_U64)
                    .expect("maximum nonzero commit sequence is valid"),
            ) {
                Ok(VectorEvidenceMutationV1::Put(value)) => {
                    let primary = encode_vector_evidence_v1(&value)?
                        .encoded_content_charge()
                        .get();
                    let index = storage_result(VectorEvidenceIndexEntryV1::from_evidence(&value))?;
                    let index = encode_vector_evidence_index_v1(&index)?
                        .encoded_content_charge()
                        .get();
                    primary
                        .checked_add(index)
                        .ok_or_else(DurableCodecError::invariant)
                }
                Ok(VectorEvidenceMutationV1::Delete { .. }) => Ok(0),
                Err(error) => Err(DurableCodecError::from_storage_value(error)),
            }
        }))?)
        .and_then(|value| {
            // One put per maintained row per command, each at its type
            // maximum, never at a stored size (ADR-0039 Amendment 3
            // decisions 2 to 4).
            value.checked_add(
                maintained_rows
                    .len()
                    .checked_mul(maximum_vector_observation_charge().ok()?)?,
            )
        })
        .and_then(|value| {
            value.checked_add(if maintained_rows.is_empty() {
                0
            } else {
                maximum_vector_health_observation_charge().ok()?
            })
        })
        .ok_or_else(DurableCodecError::invariant)?,
        index_entries: sum_sizes(index_entries.iter().filter_map(|mutation| match mutation {
            IndexEntryMutationV1::Delete(_) => None,
            IndexEntryMutationV1::Put(value) => Some(
                sizing_index_entry_len(value).and_then(|len| sizing_charge_len(INDEX_ENTRY, len)),
            ),
        }))?,
        index_epochs: sum_sizes(
            charged_epoch_payloads().map(|payload| sizing_charge_len(INDEX_EPOCH, payload?)),
        )?,
        outcome: sizing_charge_len(OUTCOME_V4, outcome_len)?,
        events: event_charge
            .checked_add(event_route_charge)
            .ok_or_else(DurableCodecError::invariant)?,
        outbox_intents: sum_sizes(event_reference_lens().map(|event_reference_len| {
            message_field_len(1, event_reference_len?)
                .and_then(|len| sizing_charge_len(OUTBOX_INTENT, len))
        }))?,
        provenance: sizing_charge_len(PROVENANCE_V2, provenance_len)?,
        commit: sizing_charge_len(COMMIT, commit_len)?,
    };
    // V7 retains complete independent command post-images inside authority.
    // Charge both the physical rows above and their nested copies before any
    // sequence is assigned. Deletes still carry their exact keys/preconditions.
    let PrefixBound {
        bytes: prefix,
        items,
        key_bytes,
    } = command_prefix_payload_bound(
        intent,
        index_entries,
        index_epochs,
        vector_evidence,
        &withheld,
        reserve,
        raw,
    )?;
    raw.commit = raw
        .commit
        .checked_add(bytes_field_len(6, prefix)?)
        .ok_or_else(DurableCodecError::invariant)?;
    // The capsule separately contains the logical transitions. Neither a
    // physical post-image nor the command-prefix copy includes these messages.
    let capsule_transition_bytes = sum_sizes(
        charged_mutations()
            .map(|mutation| {
                sizing_capsule_entity_transition(
                    entity_target_to_proto(mutation.target()).encoded_len(),
                    mutation
                        .expected_version()
                        .map(riffdb_types::EntityVersion::get),
                    post_image_version(mutation),
                )
            })
            .chain(repeat_reserved(reserve, |relationship| {
                sizing_capsule_entity_transition(
                    ReservedChild::new(relationship).target_len,
                    Some(MAXIMUM_WIDTH_U64),
                    None,
                )
            }))
            .chain(charged_epoch_payloads().map(|payload| {
                let transition = sum_proto_fields([
                    message_field_len(1, payload?),
                    varint_field_len(2, MAXIMUM_WIDTH_U64),
                ])?;
                message_field_len(3, transition)
            })),
    )?;
    finish_upper_bound(
        raw,
        FrameInputs {
            prefix_items: items,
            prefix_key_bytes: key_bytes,
            capsule_transition_bytes,
            selection_dependency_bytes,
            events: intent.evaluated().event_intents().len(),
            audit_bytes: audits.bytes(),
        },
    )
}

/// The command-prefix payload bound, its item count and the key bytes of the
/// physical rows those items mirror.
struct PrefixBound {
    bytes: usize,
    items: usize,
    key_bytes: usize,
}

/// What the frame bound needs beyond the encoded classes.
#[derive(Clone, Copy)]
struct FrameInputs {
    prefix_items: usize,
    prefix_key_bytes: usize,
    capsule_transition_bytes: usize,
    /// Fixed durable space for a protected selector's private witnesses.
    selection_dependency_bytes: usize,
    events: usize,
    /// The started and terminal service-audit records' charge (ADR-0039
    /// Amendment 3 item 6).
    audit_bytes: usize,
}

/// One command's frame bound by construction (ADR-0039 Amendment 2
/// decision 2): one journal mutation per command-prefix item plus its
/// segment row; and the encoded bound plus every physical key with its
/// framing, the capsule framing and transitions, the manifest entries (six per command and
/// two per event) and the started and terminal service-audit records at
/// their charge (ADR-0039 Amendment 3 item 6).
fn command_frame_bound(
    encoded_total: usize,
    inputs: FrameInputs,
) -> Result<CommandFrameBoundV1, DurableCodecError> {
    let journal_mutations = inputs
        .prefix_items
        .checked_add(1)
        .ok_or_else(DurableCodecError::invariant)?;
    let manifest_entries = inputs
        .events
        .checked_mul(2)
        .and_then(|entries| entries.checked_add(6))
        .ok_or_else(DurableCodecError::invariant)?;
    let payload = sum_sizes([
        Ok(encoded_total),
        Ok(inputs.prefix_key_bytes),
        inputs
            .prefix_items
            .checked_mul(PHYSICAL_KEY_FRAMING_BOUND_BYTES)
            .ok_or_else(DurableCodecError::invariant),
        Ok(COMMAND_CAPSULE_FRAMING_BOUND_BYTES),
        Ok(inputs.capsule_transition_bytes),
        manifest_entries
            .checked_mul(COMMAND_MANIFEST_ENTRY_BOUND_BYTES)
            .ok_or_else(DurableCodecError::invariant),
        Ok(inputs.audit_bytes),
    ])?;
    CommandFrameBoundV1::new(journal_mutations, payload).map_err(|_| DurableCodecError::invariant())
}

fn post_image_version(mutation: &EntityMutation) -> Option<u64> {
    match mutation {
        EntityMutation::Create(_) => Some(riffdb_types::EntityVersion::first().get()),
        EntityMutation::Replace {
            expected_version, ..
        } => Some(expected_version.get().saturating_add(1)),
        EntityMutation::Delete { .. } => None,
    }
}

fn sizing_chain_state_len(version: Option<u64>) -> Result<usize, DurableCodecError> {
    match version {
        Some(version) => sum_proto_fields([
            varint_field_len(1, 2_u32),
            varint_field_len(2, version),
            bytes_field_len(3, SIZING_ENTITY_RECORD_HASH.len()),
        ]),
        // A deleted or never-existing state carries only its one-byte enum.
        None => varint_field_len(1, 3_u32),
    }
}

fn sizing_capsule_entity_transition(
    target_len: usize,
    prior_version: Option<u64>,
    next_version: Option<u64>,
) -> Result<usize, DurableCodecError> {
    let ordinal = u64::try_from(crate::MAX_ENTITY_MUTATIONS - 1)
        .map_err(|_| DurableCodecError::invariant())?;
    let transition = sum_proto_fields([
        varint_field_len(1, MAXIMUM_WIDTH_U64),
        varint_field_len(2, ordinal),
        message_field_len(3, target_len),
        message_field_len(4, sizing_chain_state_len(prior_version)?),
        // A create can reuse a deleted identity with a prior chain revision
        // and hash, even though there is no prior live entity version.
        varint_field_len(5, MAXIMUM_WIDTH_U64),
        bytes_field_len(6, 32),
        message_field_len(7, sizing_chain_state_len(next_version)?),
        bytes_field_len(8, 32),
    ])?;
    message_field_len(5, transition)
}

fn sizing_chain_head_charge(
    target_len: usize,
    version: Option<u64>,
) -> Result<usize, DurableCodecError> {
    let state = sizing_chain_state_len(version)?;
    let payload = sum_proto_fields([
        message_field_len(1, target_len),
        varint_field_len(2, MAXIMUM_WIDTH_U64),
        message_field_len(3, state),
        varint_field_len(4, MAXIMUM_WIDTH_U64),
        bytes_field_len(5, 32),
    ])?;
    sizing_charge_len("riffdb.storage.v1.StoredEntityChainHeadV1", payload)
}

fn withheld_mutation_targets<'a>(
    intent: &'a CommitIntent,
    withheld: &'a [bool],
) -> impl Iterator<Item = &'a crate::EntityTarget> {
    intent
        .evaluated()
        .mutations()
        .iter()
        .zip(withheld)
        .filter(|(_, withheld)| **withheld)
        .map(|(mutation, _)| mutation.target())
}

#[allow(clippy::too_many_arguments)]
fn command_prefix_payload_bound(
    intent: &CommitIntent,
    index_entries: &[IndexEntryMutationV1],
    index_epochs: &[IndexEpochAdvanceV1],
    vectors: &[VectorEvidenceTransitionPlanV1],
    withheld: &WithheldWrites,
    reserve: &[CascadeDeleteReserveV1],
    raw: RawWriteClassBreakdownV1,
) -> Result<PrefixBound, DurableCodecError> {
    let mut key_bytes = 0_usize;
    let mut bytes = sum_sizes([
        Ok(40),
        Ok(raw.entities),
        Ok(raw.index_entries),
        Ok(raw.index_epochs),
    ])?;
    let mut count = 0_usize;
    let mut add_key = |key_bytes_of_item: usize| -> Result<(), DurableCodecError> {
        count = count
            .checked_add(1)
            .ok_or_else(DurableCodecError::invariant)?;
        key_bytes = key_bytes
            .checked_add(key_bytes_of_item)
            .ok_or_else(DurableCodecError::invariant)?;
        bytes = bytes
            .checked_add(44)
            .and_then(|n| n.checked_add(key_bytes_of_item))
            .ok_or_else(DurableCodecError::invariant)?;
        Ok(())
    };
    for (mutation, _) in intent
        .evaluated()
        .mutations()
        .iter()
        .zip(&withheld.mutations)
        .filter(|(_, withheld)| !**withheld)
    {
        let key = mutation.post_image().target().key().as_bytes().len();
        add_key(key)?; // independent entity value or delete
        add_key(key)?; // delete-aware chain head
    }
    for (mutation, _) in index_entries
        .iter()
        .zip(&withheld.entries)
        .filter(|(_, withheld)| !**withheld)
    {
        add_key(mutation.key().as_bytes().len())?;
    }
    for (advance, _) in index_epochs
        .iter()
        .zip(&withheld.epochs)
        .filter(|(_, withheld)| !**withheld)
    {
        add_key(advance.post_image().target().to_key_bytes().len())?;
    }
    // These fixed framing widths follow the physical vector key grammar: an
    // evidence row and its index entry per transition, then one put per
    // maintained observation row and one for the lineage health row
    // (ADR-0039 Amendment 3 decision 2).
    let observation_key =
        |lineage: usize, partition: usize| sum_sizes([Ok(14), Ok(lineage), Ok(partition)]);
    let mut add_evidence_keys =
        |entity_key: usize, lineage: usize, partition: usize| -> Result<(), DurableCodecError> {
            add_key(
                entity_key
                    .checked_add(4)
                    .ok_or_else(DurableCodecError::invariant)?,
            )?;
            add_key(sum_sizes([
                Ok(4),
                observation_key(lineage, partition),
                Ok(entity_key),
            ])?)
        };
    let visible = || {
        vectors
            .iter()
            .zip(&withheld.vectors)
            .filter(|(_, withheld)| !**withheld)
            .map(|(transition, _)| transition)
    };
    let mut lineage = riffdb_types::MAX_CONTRACT_LINEAGE_BYTES;
    for transition in visible() {
        let target = transition.observation_target();
        lineage = target.lineage().as_bytes().len();
        add_evidence_keys(
            transition.target().key().as_bytes().len(),
            lineage,
            target.partition_key().as_bytes().len(),
        )?;
    }
    // Each relationship's reserved children, at their maxima (ADR-0424
    // Amendment 7).
    for relationship in reserve {
        for _ in 0..relationship
            .children
            .checked_mul(relationship.vector_productions)
            .ok_or_else(DurableCodecError::invariant)?
        {
            add_evidence_keys(
                relationship.key_bytes,
                riffdb_types::MAX_CONTRACT_LINEAGE_BYTES,
                relationship.partition_key_bytes,
            )?;
        }
    }
    drop(add_evidence_keys);
    let rows = maintained_vector_rows(visible(), reserve);
    for (_, _, partition) in &rows {
        add_key(observation_key(
            riffdb_types::MAX_CONTRACT_LINEAGE_BYTES,
            partition.len(),
        )?)?;
    }
    if !rows.is_empty() {
        add_key(
            lineage
                .max(riffdb_types::MAX_CONTRACT_LINEAGE_BYTES)
                .checked_add(7)
                .ok_or_else(DurableCodecError::invariant)?,
        )?;
    }
    for relationship in reserve {
        for _ in 0..relationship.children {
            add_key(relationship.key_bytes)?;
            add_key(relationship.key_bytes)?;
            for index_key in &relationship.index_key_bytes {
                add_key(*index_key)?;
            }
        }
        for target in &relationship.index_epochs {
            add_key(target.to_key_bytes().len())?;
        }
    }
    if matches!(
        intent.admission_expectation(),
        crate::CommandAdmissionExpectationV1::ExistingPending
    ) {
        let key = intent
            .pending()
            .identity()
            .storage_key()
            .map_err(|_| DurableCodecError::invariant())?;
        add_key(key.as_bytes().len())?;
    }
    // The existing byte-summing batch/epoch reservation must also dominate
    // the aggregate prefix item count. A per-item reservation floor converts
    // that fixed count ceiling into the same presequence capacity proof, even
    // for tiny deletes, without changing FIFO selection or adding a late gate.
    let per_item = MAX_STAGED_WRITE_BYTES.div_ceil(crate::MAX_CHANGELOG_FRAME_ENTRIES);
    let count_reservation = count
        .checked_mul(per_item)
        .ok_or_else(DurableCodecError::invariant)?;
    Ok(PrefixBound {
        bytes: bytes.max(count_reservation),
        items: count,
        key_bytes,
    })
}

/// The distinct observation rows a command puts once each: those its visible
/// transitions touch and those its cascade reserve covers, one per (child
/// type, vector field) in the root's partition (ADR-0039 Amendment 3
/// decisions 2 and 4). Fixed by the plan; no stored row is read.
fn maintained_vector_rows<'a>(
    visible: impl Iterator<Item = &'a VectorEvidenceTransitionPlanV1>,
    reserve: &[CascadeDeleteReserveV1],
) -> std::collections::BTreeSet<(riffdb_types::EntityTypeId, riffdb_types::FieldId, Vec<u8>)> {
    let mut rows = std::collections::BTreeSet::new();
    for transition in visible {
        let target = transition.observation_target();
        rows.insert((
            target.entity_type(),
            target.vector_field(),
            target.partition_key().as_bytes().to_vec(),
        ));
    }
    for relationship in reserve {
        for field in &relationship.vector_fields {
            rows.insert((
                relationship.entity_type,
                *field,
                relationship.partition.as_bytes().to_vec(),
            ));
        }
    }
    rows
}

fn finish_upper_bound(
    mut raw: RawWriteClassBreakdownV1,
    frame: FrameInputs,
) -> Result<EncodedWriteSetUpperBoundResultV1, DurableCodecError> {
    let total = raw.total()?;
    if total > MAX_COMMAND_WRITE_BYTES {
        return Ok(
            EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(
                AggregateCapExceededOriginV1::from_final_comparison(),
            ),
        );
    }
    // Durable witnesses stay in the commit envelope. Reserve their physical
    // bytes separately from the command's ordinary encoded write cap.
    raw.commit = raw
        .commit
        .checked_add(frame.selection_dependency_bytes)
        .ok_or_else(DurableCodecError::invariant)?;
    let classes = raw.checked()?;
    let physical_total = total
        .checked_add(frame.selection_dependency_bytes)
        .ok_or_else(DurableCodecError::invariant)?;
    let bound = EncodedWriteSetUpperBound::new_with_frame_and_selection_reserve(
        classes,
        command_frame_bound(physical_total, frame)?,
        frame.selection_dependency_bytes,
    )
    .map_err(|_| DurableCodecError::invariant())?;
    Ok(EncodedWriteSetUpperBoundResultV1::Fits(bound))
}

/// Encodes every final record and checks exact class charges before staging.
pub fn encode_atomic_command_record_set_v1(
    records: &AtomicCommandRecordSet,
) -> Result<EncodedAtomicCommandRecordSetV1, DurableCodecError> {
    let allocator = encode_application_sequence_allocator_v1(records.next_application_sequence())?;
    let entities = records
        .entities()
        .iter()
        .map(|value| {
            value
                .live_post_image()
                .map(encode_entity_record_v1)
                .transpose()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let vector_evidence = records
        .vector_evidence()
        .iter()
        .map(|value| match value {
            VectorEvidenceMutationV1::Delete { .. } => Ok(None),
            VectorEvidenceMutationV1::Put(value) => encode_vector_evidence_v1(value).map(Some),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let index_entries = records
        .index_entries()
        .iter()
        .map(|value| match value {
            IndexEntryMutationV1::Delete(_) => Ok(None),
            IndexEntryMutationV1::Put(value) => encode_index_entry_v2(value).map(Some),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let index_epochs = records
        .index_epochs()
        .iter()
        .map(|value| encode_index_epoch_v1(value.post_image()))
        .collect::<Result<Vec<_>, _>>()?;
    let outcome = encode_stored_outcome_v1(records.stored_outcome())?;
    let events = records
        .events()
        .iter()
        .map(encode_durable_event_v1)
        .collect::<Result<Vec<_>, _>>()?;
    let event_routes = records
        .events()
        .iter()
        .map(|event| {
            encode_event_route_v1(crate::StoredEventRouteV1::new(
                event.event_id(),
                event.event_type_id(),
                event.event_hash(),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let outbox_intents = records
        .outbox_intents()
        .iter()
        .map(encode_outbox_intent_v1)
        .collect::<Result<Vec<_>, _>>()?;
    let provenance = encode_provenance_record_v1(records.provenance())?;
    let commit = encode_commit_record_v1(records.commit())?;
    let actual_charge = CommandWriteClassBreakdownV1::new(
        allocator.encoded_content_charge().get(),
        0,
        sum_optional_envelope_charges(&entities)?
            .checked_add(sum_optional_envelope_charges(&vector_evidence)?)
            .ok_or_else(DurableCodecError::invariant)?,
        sum_optional_envelope_charges(&index_entries)?,
        sum_envelope_charges(&index_epochs)?,
        outcome.encoded_content_charge().get(),
        sum_envelope_charges(&events)?
            .checked_add(sum_envelope_charges(&event_routes)?)
            .ok_or_else(DurableCodecError::invariant)?,
        sum_envelope_charges(&outbox_intents)?,
        provenance.encoded_content_charge().get(),
        commit.encoded_content_charge().get(),
    )
    .map_err(DurableCodecError::from_storage_value)?;
    verify_actual_write_set_charge_v1(
        actual_charge,
        records.presequence_charge().encoded_upper_bound(),
    )?;
    Ok(EncodedAtomicCommandRecordSetV1 {
        allocator,
        entities,
        vector_evidence,
        index_entries,
        index_epochs,
        outcome,
        events,
        event_routes,
        outbox_intents,
        provenance,
        commit,
        actual_charge,
    })
}

/// Encodes only records stored independently by the command-segment layout.
///
/// Command-owned immutable facts remain in the retained
/// [`AtomicCommandRecordSet`] and are encoded once when the audit-complete
/// segment is constructed. The sequence-free sizing pass already proved their
/// conservative bound; the final bounded segment encoder remains the exact
/// canonical-byte gate before the transaction can commit.
pub fn encode_capsule_command_record_set_v1(
    records: &mut AtomicCommandRecordSet,
) -> Result<EncodedCapsuleCommandRecordSetV1, DurableCodecError> {
    let prepared = records.take_prepared_capsule_envelopes();
    let (entities, index_entries) = match prepared {
        Some(prepared) => (prepared.entities, prepared.index_entries),
        None => {
            let prepared = prepare_capsule_command_fragments_v1(
                records.entities().to_vec(),
                records.index_entries().to_vec(),
            )?;
            let (_, _, _, encoded) = prepared.into_parts();
            (encoded.entities, encoded.index_entries)
        }
    };
    let index_epochs = records
        .index_epochs()
        .iter()
        .map(|value| encode_index_epoch_v1(value.post_image()))
        .collect::<Result<Vec<_>, _>>()?;
    let vector_evidence = records
        .vector_evidence()
        .iter()
        .map(|value| match value {
            VectorEvidenceMutationV1::Delete { .. } => Ok(None),
            VectorEvidenceMutationV1::Put(value) => encode_vector_evidence_v1(value).map(Some),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let reserved = records.presequence_charge().encoded_upper_bound().classes();
    let fits = sum_optional_envelope_charges(&entities)?
        .checked_add(sum_optional_envelope_charges(&vector_evidence)?)
        .ok_or_else(DurableCodecError::invariant)?
        <= reserved.entities()
        && sum_optional_envelope_charges(&index_entries)? <= reserved.index_entries()
        && sum_envelope_charges(&index_epochs)? <= reserved.index_epochs();
    if !fits {
        return Err(DurableCodecError::new(
            DurableCodecErrorKind::ReservationExceeded,
        ));
    }

    Ok(EncodedCapsuleCommandRecordSetV1 {
        entities,
        vector_evidence,
        index_entries,
        index_epochs,
    })
}

/// Proves every actual record class and the aggregate fit the reservation.
pub fn verify_actual_write_set_charge_v1(
    actual: CommandWriteClassBreakdownV1,
    reserved: EncodedWriteSetUpperBound,
) -> Result<(), DurableCodecError> {
    let maximum = reserved.classes();
    let fits = actual.allocator() <= maximum.allocator()
        && actual.pending_resolution() <= maximum.pending_resolution()
        && actual.entities() <= maximum.entities()
        && actual.index_entries() <= maximum.index_entries()
        && actual.index_epochs() <= maximum.index_epochs()
        && actual.outcome() <= maximum.outcome()
        && actual.events() <= maximum.events()
        && actual.outbox_intents() <= maximum.outbox_intents()
        && actual.provenance() <= maximum.provenance()
        && actual.commit() <= maximum.commit()
        && actual
            .total()
            .map_err(DurableCodecError::from_storage_value)?
            <= reserved.total();
    if fits {
        Ok(())
    } else {
        Err(DurableCodecError::new(
            DurableCodecErrorKind::ReservationExceeded,
        ))
    }
}

fn sizing_entity_len(
    mutation: &EntityMutation,
    schema_binding_len: usize,
) -> Result<usize, DurableCodecError> {
    let post_image = mutation.post_image();
    sum_proto_fields([
        message_field_len(1, entity_target_to_proto(post_image.target()).encoded_len()),
        varint_field_len(2, MAXIMUM_WIDTH_U64),
        varint_field_len(3, post_image.written_by_contract().get()),
        message_field_len(4, schema_binding_len),
        bytes_field_len(5, post_image.fields_encoded_len()),
    ])
}

fn sizing_successor_len(
    base_len: usize,
    causation_len: Option<usize>,
) -> Result<usize, DurableCodecError> {
    let base = message_field_len(1, base_len)?;
    match causation_len {
        Some(causation_len) => base
            .checked_add(message_field_len(2, causation_len)?)
            .ok_or_else(DurableCodecError::invariant),
        None => Ok(base),
    }
}

/// Conservative protobuf payload length for one entity post-image reference.
///
/// Used by write-set reservation; tests assert this charge dominates real
/// encoded [`CommittedEntityReferenceV2`](crate::CommittedEntityReferenceV2) lengths.
pub fn conservative_entity_reference_payload_len(
    target: &crate::EntityTarget,
) -> Result<usize, DurableCodecError> {
    sum_proto_fields([
        message_field_len(1, entity_target_to_proto(target).encoded_len()),
        varint_field_len(2, MAXIMUM_WIDTH_U64),
        bytes_field_len(3, SIZING_ENTITY_RECORD_HASH.len()),
    ])
}

fn sizing_event_id_len(ordinal: u32) -> usize {
    // Both fields are deliberately charged even when ordinal zero would be
    // omitted by proto3. The reservation must dominate every final encoding.
    varint_field_len(1, MAXIMUM_WIDTH_U64)
        .and_then(|sequence| {
            varint_field_len(2, ordinal).and_then(|ordinal| {
                sequence
                    .checked_add(ordinal)
                    .ok_or_else(DurableCodecError::invariant)
            })
        })
        .expect("two bounded protobuf fields fit usize")
}

fn sizing_event_len(
    event_type_id: u32,
    payload_encoded_len: usize,
    ordinal: u32,
    policy_anchor: Option<&crate::StoredEventPolicyAnchorV1>,
) -> Result<usize, DurableCodecError> {
    let base = sum_proto_fields([
        message_field_len(1, sizing_event_id_len(ordinal)),
        varint_field_len(2, event_type_id),
        bytes_field_len(3, payload_encoded_len),
        bytes_field_len(4, SIZING_EVENT_HASH.len()),
    ])?;
    match policy_anchor {
        Some(anchor) => base
            .checked_add(message_field_len(
                5,
                event_policy_anchor_to_proto(anchor).encoded_len(),
            )?)
            .ok_or_else(DurableCodecError::invariant),
        None => Ok(base),
    }
}

fn sizing_declared_outcome_len(
    outcome: &crate::DeclaredOutcome,
) -> Result<usize, DurableCodecError> {
    sum_proto_fields([
        varint_field_len(1, outcome.outcome_id().get()),
        bytes_field_len(2, outcome.value_encoded_len()),
    ])
}

#[allow(clippy::too_many_arguments)]
fn sizing_outcome_len(
    identity_len: usize,
    plan_len: usize,
    actor_len: usize,
    logical_time_len: usize,
    claims_len: usize,
    declared_outcome_len: usize,
    admission_request_id_len: usize,
    canonical_input_hash_len: usize,
    partition_hash_len: usize,
    provenance_id_len: usize,
    partition_key_len: usize,
    conflict_hash_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    let fixed = sum_proto_fields([
        message_field_len(1, identity_len),
        varint_field_len(2, MAXIMUM_WIDTH_U64),
        bytes_field_len(3, admission_request_id_len),
        message_field_len(4, plan_len),
        bytes_field_len(5, canonical_input_hash_len),
        message_field_len(6, actor_len),
        message_field_len(7, logical_time_len),
        bytes_field_len(8, partition_hash_len),
        message_field_len(10, declared_outcome_len),
        message_field_len(11, claims_len),
        bytes_field_len(12, provenance_id_len),
        varint_field_len(13, durability_to_proto(DurabilityMode::Memory) as u64),
        bytes_field_len(14, partition_key_len),
    ])?;
    add_repeated_bytes(fixed, 9, conflict_hash_lens)
}

#[allow(clippy::too_many_arguments)]
fn sizing_provenance_len(
    identity_len: usize,
    plan_len: usize,
    actor_len: usize,
    logical_time_len: usize,
    claims_len: usize,
    admission_request_id_len: usize,
    canonical_input_hash_len: usize,
    partition_hash_len: usize,
    provenance_id_len: usize,
    conflict_hash_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
    affected_entity_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
    event_id_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    let mut total = sum_proto_fields([
        bytes_field_len(1, provenance_id_len),
        varint_field_len(2, MAXIMUM_WIDTH_U64),
        message_field_len(3, identity_len),
        bytes_field_len(4, admission_request_id_len),
        message_field_len(5, plan_len),
        bytes_field_len(6, canonical_input_hash_len),
        message_field_len(7, actor_len),
        message_field_len(8, logical_time_len),
        bytes_field_len(9, partition_hash_len),
        varint_field_len(11, 1_u64),
        message_field_len(14, claims_len),
    ])?;
    total = add_repeated_bytes(total, 10, conflict_hash_lens)?;
    total = add_repeated_messages(total, 12, affected_entity_lens)?;
    add_repeated_messages(total, 13, event_id_lens)
}

#[allow(clippy::too_many_arguments)]
fn sizing_commit_len(
    plan_len: usize,
    actor_len: usize,
    logical_time_len: usize,
    declared_outcome_len: usize,
    read_dependencies_len: usize,
    admission_request_id_len: usize,
    canonical_input_hash_len: usize,
    partition_hash_len: usize,
    provenance_id_len: usize,
    conflict_hash_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
    entity_reference_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
    event_reference_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
    event_id_lens: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    let mut total = sum_proto_fields([
        varint_field_len(1, MAXIMUM_WIDTH_U64),
        bytes_field_len(2, admission_request_id_len),
        message_field_len(3, plan_len),
        bytes_field_len(4, canonical_input_hash_len),
        message_field_len(5, actor_len),
        message_field_len(6, logical_time_len),
        bytes_field_len(7, partition_hash_len),
        message_field_len(9, read_dependencies_len),
        message_field_len(12, declared_outcome_len),
        bytes_field_len(13, provenance_id_len),
        varint_field_len(15, durability_to_proto(DurabilityMode::Memory) as u64),
    ])?;
    total = add_repeated_bytes(total, 8, conflict_hash_lens)?;
    total = add_repeated_messages(total, 10, entity_reference_lens)?;
    total = add_repeated_messages(total, 11, event_reference_lens)?;
    add_repeated_messages(total, 14, event_id_lens)
}

fn sizing_affected_entity_len(
    mutation: &EntityMutation,
    entity_version: u64,
) -> Result<usize, DurableCodecError> {
    sum_proto_fields([
        message_field_len(
            1,
            entity_target_to_proto(mutation.post_image().target()).encoded_len(),
        ),
        varint_field_len(2, entity_version),
    ])
}

fn sizing_index_entry_len(value: &crate::StoredIndexEntryV2) -> Result<usize, DurableCodecError> {
    let binding_field = match value.legacy_key_binding() {
        Some(legacy) => message_field_len(2, binding_to_proto(legacy).encoded_len()),
        None => {
            let binding = value.schema_binding();
            let binding_len = sum_proto_fields([
                bytes_field_len(1, binding.lineage().as_bytes().len()),
                varint_field_len(2, u64::from(binding.entity_type_id().get())),
                varint_field_len(3, u64::from(binding.index_id().get())),
                varint_field_len(4, binding.index_layout_epoch().get()),
            ])?;
            message_field_len(5, binding_len)
        }
    };
    sum_proto_fields([
        bytes_field_len(1, value.key().as_bytes().len()),
        binding_field,
        bytes_field_len(3, value.covered_values_encoded_len()),
        bytes_field_len(4, value.partition_key().as_bytes().len()),
    ])
}

fn sizing_index_epoch_len(value: &crate::StoredIndexEpochV1) -> Result<usize, DurableCodecError> {
    sum_proto_fields([
        bytes_field_len(1, value.target().partition_key().as_bytes().len()),
        varint_field_len(2, value.target().index_id().get()),
        message_field_len(3, binding_to_proto(value.schema_binding()).encoded_len()),
        varint_field_len(4, value.epoch().get()),
    ])
}

fn sizing_charge_len(
    record_type: &'static str,
    payload_len: usize,
) -> Result<usize, DurableCodecError> {
    let schema = riffdb_proto::durable::current_record_schema(record_type)
        .ok_or_else(DurableCodecError::invariant)?;
    riffdb_proto::envelope::maximum_encoded_compact_record_bytes(schema, payload_len)
        .map_err(DurableCodecError::from_encode_envelope)
}

/// Maximum canonical envelope charge for one maintained vector-observation
/// row. The row is rewritten atomically with evidence, so its full bounded
/// post-image belongs to the pre-sequence reservation even when this command
/// changes only one model count.
fn maximum_vector_observation_charge() -> Result<usize, DurableCodecError> {
    let model_count = sum_proto_fields([
        bytes_field_len(1, riffdb_types::EmbeddingMetadata::MAX_MODEL_STRING_LEN),
        bytes_field_len(2, riffdb_types::EmbeddingMetadata::MAX_MODEL_STRING_LEN),
        varint_field_len(3, MAXIMUM_WIDTH_U64),
    ])?;
    let repeated_models =
        (0..crate::MAX_VECTOR_MODELS_PER_OBSERVATION).map(|_| message_field_len(7, model_count));
    let fixed = sum_proto_fields([
        bytes_field_len(1, riffdb_types::MAX_CONTRACT_LINEAGE_BYTES),
        bytes_field_len(2, riffdb_types::MAX_KEY_BYTES),
        varint_field_len(3, u32::MAX),
        varint_field_len(4, u32::MAX),
        varint_field_len(5, MAXIMUM_WIDTH_U64),
        varint_field_len(6, MAXIMUM_WIDTH_U64),
        varint_field_len(8, MAXIMUM_WIDTH_U64),
    ])?;
    let payload = fixed
        .checked_add(sum_sizes(repeated_models)?)
        .ok_or_else(DurableCodecError::invariant)?;
    sizing_charge_len(VECTOR_OBSERVATION, payload)
}

fn maximum_vector_health_observation_charge() -> Result<usize, DurableCodecError> {
    let field = sum_proto_fields([
        varint_field_len(1, u32::MAX),
        varint_field_len(2, u32::MAX),
        varint_field_len(3, MAXIMUM_WIDTH_U64),
        varint_field_len(4, MAXIMUM_WIDTH_U64),
        varint_field_len(5, MAXIMUM_WIDTH_U64),
    ])?;
    let repeated_fields =
        (0..crate::MAX_VECTOR_FIELDS_PER_HEALTH_OBSERVATION).map(|_| message_field_len(2, field));
    let payload = bytes_field_len(1, riffdb_types::MAX_CONTRACT_LINEAGE_BYTES)?
        .checked_add(sum_sizes(repeated_fields)?)
        .and_then(|value| value.checked_add(varint_field_len(3, MAXIMUM_WIDTH_U64).ok()?))
        .ok_or_else(DurableCodecError::invariant)?;
    sizing_charge_len(VECTOR_HEALTH_OBSERVATION, payload)
}

fn key_len(field_number: u32, wire_type: prost::encoding::WireType) -> usize {
    prost::encoding::encoded_len_varint(u64::from(field_number << 3 | wire_type as u32))
}

fn varint_field_len(field_number: u32, value: impl Into<u64>) -> Result<usize, DurableCodecError> {
    key_len(field_number, prost::encoding::WireType::Varint)
        .checked_add(prost::encoding::encoded_len_varint(value.into()))
        .ok_or_else(DurableCodecError::invariant)
}

fn bytes_field_len(field_number: u32, len: usize) -> Result<usize, DurableCodecError> {
    length_delimited_field_len(field_number, len)
}

fn message_field_len(field_number: u32, len: usize) -> Result<usize, DurableCodecError> {
    length_delimited_field_len(field_number, len)
}

fn length_delimited_field_len(field_number: u32, len: usize) -> Result<usize, DurableCodecError> {
    key_len(field_number, prost::encoding::WireType::LengthDelimited)
        .checked_add(prost::encoding::encoded_len_varint(
            u64::try_from(len).map_err(|_| DurableCodecError::invariant())?,
        ))
        .and_then(|value| value.checked_add(len))
        .ok_or_else(DurableCodecError::invariant)
}

fn sum_proto_fields(
    values: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    sum_sizes(values)
}

fn add_repeated_bytes(
    initial: usize,
    field_number: u32,
    values: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    values.into_iter().try_fold(initial, |total, len| {
        total
            .checked_add(bytes_field_len(field_number, len?)?)
            .ok_or_else(DurableCodecError::invariant)
    })
}

fn add_repeated_messages(
    initial: usize,
    field_number: u32,
    values: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    values.into_iter().try_fold(initial, |total, len| {
        total
            .checked_add(message_field_len(field_number, len?)?)
            .ok_or_else(DurableCodecError::invariant)
    })
}

#[cfg(test)]
fn canonical_record_len(value: &CanonicalRecord) -> Result<usize, DurableCodecError> {
    canonical_record_payload_len(value, 0)?
        .checked_add(1)
        .filter(|len| *len <= riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES)
        .ok_or_else(DurableCodecError::invariant)
}

#[cfg(test)]
fn canonical_record_payload_len(
    value: &CanonicalRecord,
    depth: usize,
) -> Result<usize, DurableCodecError> {
    if depth > riffdb_types::MAX_NESTING_DEPTH {
        return Err(DurableCodecError::invariant());
    }
    let mut total = 5usize;
    let mut previous = None;
    for (field_id, field) in value.fields() {
        if previous.is_some_and(|prior| prior >= field_id.get()) {
            return Err(DurableCodecError::invariant());
        }
        previous = Some(field_id.get());
        total = total
            .checked_add(4)
            .and_then(|value| {
                canonical_value_len(field, depth + 1)
                    .ok()
                    .and_then(|field| value.checked_add(field))
            })
            .ok_or_else(DurableCodecError::invariant)?;
    }
    Ok(total)
}

#[cfg(test)]
fn canonical_value_len(value: &CanonicalValue, depth: usize) -> Result<usize, DurableCodecError> {
    if depth > riffdb_types::MAX_NESTING_DEPTH {
        return Err(DurableCodecError::invariant());
    }
    if let CanonicalValue::Record(record) = value {
        return canonical_record_payload_len(record, depth)?
            .checked_add(1)
            .filter(|len| *len <= riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES)
            .ok_or_else(DurableCodecError::invariant);
    }
    let payload = match value {
        CanonicalValue::Null => 0,
        CanonicalValue::Bool(_) => 1,
        CanonicalValue::I64(_) | CanonicalValue::U64(_) => 8,
        CanonicalValue::Decimal(_) => 18,
        CanonicalValue::Money(_) => 21,
        CanonicalValue::String(value) => 4usize
            .checked_add(value.as_str().len())
            .ok_or_else(DurableCodecError::invariant)?,
        CanonicalValue::Bytes(value) => 4usize
            .checked_add(value.as_bytes().len())
            .ok_or_else(DurableCodecError::invariant)?,
        CanonicalValue::Timestamp(_) => 12,
        CanonicalValue::Date(_) => 4,
        CanonicalValue::Uuid(_) => 16,
        CanonicalValue::Enum { .. } => 8,
        CanonicalValue::List(values) => {
            values.values().iter().try_fold(4usize, |total, value| {
                total
                    .checked_add(canonical_value_len(value, depth + 1)?)
                    .ok_or_else(DurableCodecError::invariant)
            })?
        }
        CanonicalValue::Record(_) => unreachable!("record sizing returns above"),
        CanonicalValue::Vector(vector) => 4usize
            .checked_add(vector.byte_size())
            .ok_or_else(DurableCodecError::invariant)?,
    };
    payload
        .checked_add(2)
        .filter(|len| *len <= riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES)
        .ok_or_else(DurableCodecError::invariant)
}

fn sum_sizes(
    values: impl IntoIterator<Item = Result<usize, DurableCodecError>>,
) -> Result<usize, DurableCodecError> {
    values.into_iter().try_fold(0usize, |total, value| {
        total
            .checked_add(value?)
            .ok_or_else(|| DurableCodecError::new(DurableCodecErrorKind::LimitExceeded))
    })
}

fn sum_envelope_charges(values: &[CanonicalStoredEnvelopeV1]) -> Result<usize, DurableCodecError> {
    sum_sizes(
        values
            .iter()
            .map(|value| Ok(value.encoded_content_charge().get())),
    )
}

fn sum_optional_envelope_charges(
    values: &[Option<CanonicalStoredEnvelopeV1>],
) -> Result<usize, DurableCodecError> {
    sum_sizes(values.iter().filter_map(|value| {
        value
            .as_ref()
            .map(|value| Ok(value.encoded_content_charge().get()))
    }))
}

#[cfg(test)]
mod aggregate_classification_tests {
    use super::*;
    use riffdb_types::{
        CanonicalBytes, CanonicalList, CanonicalString, CommandId, CommitSequence,
        ContractBundleHash, ContractLineage, ContractVersion, EntityKeyBuilder, EntityTypeId,
        EventId, EventTypeId, FieldId, PlanHash, RowPolicyName, encode_canonical_record,
    };

    use crate::{
        DurableKeySchemaBindingV1, EntityTarget, ExecutablePlanRef, StoredDurableEventV1,
        StoredEventPolicyAnchorV1, derive_event_hash_v2,
    };

    const FRAME: FrameInputs = FrameInputs {
        prefix_items: 3,
        prefix_key_bytes: 60,
        capsule_transition_bytes: 300,
        selection_dependency_bytes: 0,
        events: 1,
        audit_bytes: 2 * MAX_SERVICE_AUDIT_BYTES,
    };

    // req: TXN-041
    #[test]
    fn only_a_successful_final_comparison_produces_the_aggregate_cap_variant() {
        let exact = raw(MAX_COMMAND_WRITE_BYTES);
        assert!(matches!(
            finish_upper_bound(exact, FRAME),
            Ok(EncodedWriteSetUpperBoundResultV1::Fits(bound))
                if bound.total() == MAX_COMMAND_WRITE_BYTES
                    && bound.frame().journal_mutations() == 4
                    && bound.frame().payload_bytes()
                        == MAX_COMMAND_WRITE_BYTES + 60 + 3 * PHYSICAL_KEY_FRAMING_BOUND_BYTES
                            + COMMAND_CAPSULE_FRAMING_BOUND_BYTES
                            + FRAME.capsule_transition_bytes
                            + 8 * COMMAND_MANIFEST_ENTRY_BOUND_BYTES
                            + 2 * MAX_SERVICE_AUDIT_BYTES
        ));

        let over = raw(MAX_COMMAND_WRITE_BYTES + 1);
        assert!(matches!(
            finish_upper_bound(over, FRAME),
            Ok(EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_))
        ));

        let overflow = RawWriteClassBreakdownV1 {
            allocator: usize::MAX,
            pending_resolution: 1,
            ..raw(0)
        };
        assert_eq!(
            finish_upper_bound(overflow, FRAME)
                .expect_err("checked aggregate overflow remains a codec error")
                .kind(),
            DurableCodecErrorKind::LimitExceeded
        );
    }

    #[test]
    fn structural_canonical_sizing_matches_the_canonical_encoder() {
        let nested = CanonicalRecord::new(vec![
            (
                FieldId::new(1).expect("field"),
                CanonicalValue::String(CanonicalString::new("hello".to_owned()).expect("string")),
            ),
            (
                FieldId::new(2).expect("field"),
                CanonicalValue::List(
                    CanonicalList::new(vec![
                        CanonicalValue::U64(u64::MAX),
                        CanonicalValue::Bytes(
                            CanonicalBytes::new(vec![0, 1, 2, 3]).expect("bytes"),
                        ),
                    ])
                    .expect("list"),
                ),
            ),
        ])
        .expect("nested record");
        let nested_expected = nested.clone();
        let record = CanonicalRecord::new(vec![
            (
                FieldId::new(1).expect("field"),
                CanonicalValue::Record(nested),
            ),
            (FieldId::new(2).expect("field"), CanonicalValue::Bool(true)),
        ])
        .expect("record");

        assert_eq!(
            canonical_record_len(&nested_expected).expect("nested structural length"),
            encode_canonical_record(&nested_expected)
                .expect("nested canonical encoding")
                .len()
        );
        assert_eq!(
            canonical_record_len(&record).expect("structural length"),
            encode_canonical_record(&record)
                .expect("canonical encoding")
                .len()
        );
    }

    // req: TXN-042
    #[test]
    fn adversarial_anchored_event_v2_reservation_dominates_its_canonical_envelope() {
        let event_type = EventTypeId::new(u32::MAX).expect("maximum event type");
        let plan = ExecutablePlanRef::new(
            ContractLineage::new("l".repeat(256)).expect("maximum lineage"),
            ContractVersion::new(u64::MAX).expect("maximum contract version"),
            ContractBundleHash::from_bytes([0xff; 32]),
            CommandId::new(u32::MAX).expect("maximum command ID"),
            PlanHash::from_bytes([0xff; 32]),
        );
        let entity_type = EntityTypeId::new(u32::MAX).expect("maximum entity type");
        let mut key = EntityKeyBuilder::new(entity_type);
        key.push_str(&"k".repeat(4_000)).expect("large bounded key");
        let target = EntityTarget::new(entity_type, key.finish().expect("entity key"))
            .expect("entity target");
        let anchor = StoredEventPolicyAnchorV1::new(
            DurableKeySchemaBindingV1::from_plan(&plan),
            event_type,
            target,
            RowPolicyName::new("p".repeat(256)).expect("maximum policy name"),
        );
        let payload = CanonicalRecord::new(vec![(
            FieldId::new(u32::MAX).expect("maximum field ID"),
            CanonicalValue::Bytes(CanonicalBytes::new(vec![0xff; 4_096]).expect("payload")),
        )])
        .expect("canonical payload");
        let event_id = EventId::new(
            CommitSequence::new(u64::MAX).expect("maximum sequence"),
            u32::MAX,
        );
        let event = StoredDurableEventV1::new_anchored(
            event_id,
            event_type,
            payload.clone(),
            derive_event_hash_v2(event_id, event_type, &payload, &anchor).expect("event hash"),
            anchor.clone(),
        )
        .expect("anchored event");
        let encoded = encode_durable_event_v1(&event).expect("canonical V2 envelope");
        let payload_len = sizing_event_len(
            event_type.get(),
            event.payload_encoded_len(),
            u32::MAX,
            Some(&anchor),
        )
        .expect("anchored sizing payload");
        let reserved = sizing_charge_len(EVENT_V2, payload_len).expect("anchored reservation");

        assert!(reserved >= encoded.encoded_content_charge().get());
        assert!(
            payload_len
                > sizing_event_len(
                    event_type.get(),
                    event.payload_encoded_len(),
                    u32::MAX,
                    None,
                )
                .expect("unanchored sizing payload")
        );
    }

    const fn raw(allocator: usize) -> RawWriteClassBreakdownV1 {
        RawWriteClassBreakdownV1 {
            allocator,
            pending_resolution: 0,
            entities: 0,
            index_entries: 0,
            index_epochs: 0,
            outcome: 0,
            events: 0,
            outbox_intents: 0,
            provenance: 0,
            commit: 0,
        }
    }
}
