//! Borrowed structural framing and native constructor workspace admission.
// req: OQ-040, PRJ-004
use super::*;
use crate::schema::*;
use riffdb_types::exact_provider_budget_v1::{
    BudgetUnavailable, ProviderAllocationOwner, ProviderBudget,
};
use workflow_admission::allocation;

fn add(total: &mut u64, bytes: u64) -> Result<(), BudgetUnavailable> {
    *total = total.checked_add(bytes).ok_or(BudgetUnavailable)?;
    Ok(())
}
fn grow(count: usize) -> Result<usize, BudgetUnavailable> {
    count
        .checked_mul(2)
        .map(|count| count.max(4))
        .ok_or(BudgetUnavailable)
}

#[derive(Default)]
struct Walk {
    heap: u64,
    constructors: u64,
    indexes: usize,
    invariants: usize,
    largest_arena: usize,
}
impl Walk {
    fn name(
        &mut self,
        reader: &mut Reader<'_>,
        maximum: usize,
    ) -> Result<(), ProviderBundleEncodingErrorV1> {
        let bytes = reader.bytes(maximum)?;
        std::str::from_utf8(bytes).map_err(|_| IrValidationError::InvalidText { kind: "IR" })?;
        add(&mut self.heap, allocation::<u8>(bytes.len())?)?;
        Ok(())
    }
    fn vector<T>(&mut self, count: usize) -> Result<(), BudgetUnavailable> {
        add(&mut self.heap, allocation::<T>(count)?)
    }
    fn extension<T>(
        &mut self,
        reader: &mut Reader<'_>,
        marker: u32,
        kind: &'static str,
    ) -> Result<Option<usize>, ProviderBundleEncodingErrorV1> {
        if reader.remaining() < 4 || reader.peek_u32()? != marker {
            return Ok(None);
        }
        reader.u32()?;
        let count = decode_len(reader, kind, crate::MAX_DECLARATIONS_PER_KIND)?;
        // Empty Vec::reserve may round a small request up to its native minimum.
        self.vector::<T>(if count == 0 { 0 } else { count.max(4) })?;
        Ok(Some(count))
    }
    fn fields<T>(
        &mut self,
        reader: &mut Reader<'_>,
        kind: &'static str,
        maximum: usize,
        width: usize,
    ) -> Result<usize, ProviderBundleEncodingErrorV1> {
        let count = decode_len(reader, kind, maximum)?;
        self.vector::<T>(count)?;
        reader.read(count.checked_mul(width).ok_or(BudgetUnavailable)?)?;
        Ok(count)
    }
    fn field_set(&mut self, count: usize) -> Result<(), BudgetUnavailable> {
        add(
            &mut self.constructors,
            plan_hash_admission::tree_bound::<FieldId>(count)?,
        )
    }
    // One whole-schema attachment keeps all definition keys and their own
    // projected-field Vec clones while one partition-route walk is active.
    fn columnar_definitions(&mut self, count: usize) -> Result<(), BudgetUnavailable> {
        if count == 0 {
            return Ok(());
        }
        add(
            &mut self.constructors,
            plan_hash_admission::tree_bound::<(EntityTypeId, FieldId, Vec<FieldId>)>(count)?,
        )?;
        self.partition_route_workspace()
    }
    fn partition_route_workspace(&mut self) -> Result<(), BudgetUnavailable> {
        self.field_set(1024)?;
        add(
            &mut self.constructors,
            plan_hash_admission::tree_bound::<ExprId>(self.largest_arena)?,
        )?;
        add(
            &mut self.constructors,
            allocation::<ExprId>(grow(
                self.largest_arena
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(1))
                    .ok_or(BudgetUnavailable)?,
            )?)?,
        )?;
        add(&mut self.constructors, allocation::<FieldId>(grow(1024)?)?)?;
        Ok(())
    }
    fn names(&mut self, count: usize) -> Result<(), BudgetUnavailable> {
        add(
            &mut self.constructors,
            plan_hash_admission::tree_bound::<&str>(count)?,
        )
    }
    pub(super) fn record(
        &mut self,
        reader: &mut Reader<'_>,
    ) -> Result<(), ProviderBundleEncodingErrorV1> {
        decode_record_ref(reader)?;
        let count = decode_len(reader, "record fields", crate::MAX_DECLARATIONS_PER_KIND)?;
        self.vector::<FieldSchema>(count)?;
        self.names(count)?;
        for _ in 0..count {
            reader.u32()?;
            self.name(reader, 256)?;
            add(&mut self.heap, row_policy_admission::type_heap(reader, 0)?)?;
        }
        Ok(())
    }
    fn key(&mut self, reader: &mut Reader<'_>) -> Result<(), ProviderBundleEncodingErrorV1> {
        add(&mut self.heap, term_admission::key_bound(reader, 0)?.heap)?;
        Ok(())
    }
    fn arena(&mut self, reader: &mut Reader<'_>) -> Result<(), ProviderBundleEncodingErrorV1> {
        let count = reader.peek_u32()? as usize;
        let bound = term_admission::expression_bound(reader, EXECUTABLE_IR_VERSION_V1)?;
        self.largest_arena = self.largest_arena.max(count);
        add(&mut self.heap, bound.heap)?;
        add(&mut self.constructors, bound.constructors)?;
        // Reachability validates one arena with at most 1,025 roots. Each
        // visited node pushes at most two children; vector growth is explicit.
        add(&mut self.constructors, allocation::<bool>(count)?)?;
        let pending = count
            .checked_mul(2)
            .and_then(|count| count.checked_add(1025))
            .ok_or(BudgetUnavailable)?;
        add(
            &mut self.constructors,
            allocation::<ExprId>(grow(pending)?)?,
        )?;
        add(&mut self.constructors, allocation::<ExprId>(grow(1025)?)?)?;
        Ok(())
    }
    fn invariants(
        &mut self,
        reader: &mut Reader<'_>,
        kind: &'static str,
    ) -> Result<(), ProviderBundleEncodingErrorV1> {
        let count = decode_len(reader, kind, crate::MAX_DECLARATIONS_PER_KIND)?;
        self.invariants = self
            .invariants
            .checked_add(count)
            .ok_or(BudgetUnavailable)?;
        self.vector::<InvariantPlan>(count)?;
        self.names(count)?;
        for _ in 0..count {
            reader.u32()?;
            self.name(reader, 256)?;
            self.arena(reader)?;
            reader.u32()?;
        }
        Ok(())
    }
    fn entity(&mut self, reader: &mut Reader<'_>) -> Result<(), ProviderBundleEncodingErrorV1> {
        reader.u32()?;
        self.name(reader, 256)?;
        self.record(reader)?;
        let count = self.fields::<FieldId>(reader, "primary-key fields", 1024, 4)?;
        self.field_set(count)?;
        self.key(reader)?;
        self.invariants(reader, "entity invariants")?;
        let count = decode_len(reader, "entity indexes", crate::MAX_DECLARATIONS_PER_KIND)?;
        self.indexes = self.indexes.checked_add(count).ok_or(BudgetUnavailable)?;
        self.vector::<IndexSchema>(count)?;
        self.names(count)?;
        for _ in 0..count {
            reader.u32()?;
            self.name(reader, 256)?;
            let fields = self.fields::<FieldId>(reader, "index fields", 1024, 4)?;
            self.field_set(fields)?;
            self.key(reader)?;
            if reader.remaining() >= 4 && reader.peek_u32()? == INDEX_FIELD_ENCODING_EXTENSION {
                reader.u32()?;
                let encodings = decode_len(reader, "index field encodings", 1024)?;
                if encodings != fields {
                    return Err(IrValidationError::InvalidKey {
                        reason: "index field encoding arity mismatch",
                    }
                    .into());
                }
                // Result collection can grow; bound its temporary output capacity.
                self.vector::<IndexFieldEncodingV1>(grow(encodings)?)?;
                reader.read(encodings)?;
            } else {
                self.vector::<IndexFieldEncodingV1>(fields)?;
            }
            if reader.remaining() >= 4 && reader.peek_u32()? == INDEX_COVER_FIELDS_EXTENSION {
                reader.u32()?;
                let cover = self.fields::<FieldId>(reader, "index cover fields", 1024, 4)?;
                // The same constructor set keeps index fields while inserting
                // covered fields. Summed node bounds cover their joint tree.
                self.field_set(cover)?;
            }
        }
        Ok(())
    }
    fn event(&mut self, reader: &mut Reader<'_>) -> Result<(), ProviderBundleEncodingErrorV1> {
        reader.u32()?;
        self.name(reader, 256)?;
        self.record(reader)?;
        if reader.remaining() >= 8 && reader.peek_u64()? == EVENT_PARTITION_SCHEMA_EXTENSION {
            reader.u64()?;
            let count = self.fields::<FieldId>(reader, "event partition fields", 1024, 4)?;
            self.field_set(count)?;
            self.key(reader)?;
        }
        if reader.remaining() >= 8 && reader.peek_u64()? == EVENT_POLICY_ANCHOR_SCHEMA_EXTENSION {
            reader.u64()?;
            reader.u32()?;
            self.name(reader, 256)?;
            let count = self.fields::<EventPolicyAnchorFieldV1>(
                reader,
                "event policy anchor fields",
                1024,
                8,
            )?;
            self.field_set(count)?;
        }
        Ok(())
    }
    fn enumeration(
        &mut self,
        reader: &mut Reader<'_>,
    ) -> Result<(), ProviderBundleEncodingErrorV1> {
        reader.u32()?;
        self.name(reader, 256)?;
        let count = decode_len(reader, "enum variants", crate::MAX_DECLARATIONS_PER_KIND)?;
        self.vector::<EnumVariantSchema>(count)?;
        self.names(count)?;
        // Schema validation regenerates one enum's expected variant IDs.
        add(
            &mut self.constructors,
            allocation::<EnumVariantId>(grow(count)?)?,
        )?;
        for _ in 0..count {
            reader.u32()?;
            self.name(reader, 256)?;
        }
        Ok(())
    }
    fn aggregate(&mut self, reader: &mut Reader<'_>) -> Result<(), ProviderBundleEncodingErrorV1> {
        reader.u32()?;
        self.name(reader, 256)?;
        reader.u32()?;
        self.fields::<EntityTypeId>(
            reader,
            "aggregate children",
            crate::MAX_DECLARATIONS_PER_KIND,
            4,
        )?;
        self.arena(reader)?;
        reader.u32()?;
        self.fields::<ExprId>(reader, "aggregate conflict expressions", 1024, 4)?;
        self.key(reader)?;
        self.key(reader)?;
        self.invariants(reader, "aggregate invariants")?;
        Ok(())
    }
}

pub(super) struct SchemaSectionBound {
    pub(super) heap: u64,
    pub(super) constructors: u64,
}
impl SchemaSectionBound {
    // Reuse the exact existing fragment walk. This is a numerical construction
    // quote over actual frozen bytes, not an authenticated schema/plan owner.
    pub(super) fn inspect_record_from(
        reader: &mut Reader<'_>,
    ) -> Result<Self, ProviderBundleEncodingErrorV1> {
        let mut walk = Walk::default();
        walk.record(reader)?;
        Ok(Self {
            heap: walk.heap,
            constructors: walk.constructors,
        })
    }

    pub(super) fn inspect_entity_from(
        reader: &mut Reader<'_>,
    ) -> Result<Self, ProviderBundleEncodingErrorV1> {
        let mut walk = Walk::default();
        walk.entity(reader)?;
        Ok(Self {
            heap: walk.heap,
            constructors: walk.constructors,
        })
    }

    pub(super) fn inspect_event_from(
        reader: &mut Reader<'_>,
    ) -> Result<Self, ProviderBundleEncodingErrorV1> {
        let mut walk = Walk::default();
        walk.event(reader)?;
        Ok(Self {
            heap: walk.heap,
            constructors: walk.constructors,
        })
    }

    pub(super) fn inspect_aggregate_from(
        reader: &mut Reader<'_>,
    ) -> Result<Self, ProviderBundleEncodingErrorV1> {
        let mut walk = Walk::default();
        walk.aggregate(reader)?;
        Ok(Self {
            heap: walk.heap,
            constructors: walk.constructors,
        })
    }

    pub(super) fn inspect(bytes: &[u8]) -> Result<Self, ProviderBundleEncodingErrorV1> {
        let mut reader = Reader::new(bytes);
        let (walk, entities, relationships, unique_keys) = Self::walk_from(&mut reader)?;
        reader.finish()?;
        Self::finish_bound(walk, entities, relationships, unique_keys)
    }

    pub(super) fn inspect_from(
        reader: &mut Reader<'_>,
    ) -> Result<Self, ProviderBundleEncodingErrorV1> {
        let (walk, entities, relationships, unique_keys) = Self::walk_from(reader)?;
        Self::finish_bound(walk, entities, relationships, unique_keys)
    }

    // Sole existing bounded borrowed grammar. Its scalar Walk is not another IR.
    fn walk_from(
        reader: &mut Reader<'_>,
    ) -> Result<(Walk, usize, usize, usize), ProviderBundleEncodingErrorV1> {
        let mut walk = Walk::default();
        let entities = decode_len(reader, "entities", crate::MAX_DECLARATIONS_PER_KIND)?;
        walk.vector::<EntitySchema>(entities)?;
        walk.names(entities)?;
        for _ in 0..entities {
            walk.entity(reader)?;
        }
        let events = decode_len(reader, "events", crate::MAX_DECLARATIONS_PER_KIND)?;
        walk.vector::<EventSchema>(events)?;
        walk.names(events)?;
        for _ in 0..events {
            walk.event(reader)?;
        }
        let enums = decode_len(reader, "enums", crate::MAX_DECLARATIONS_PER_KIND)?;
        walk.vector::<EnumSchema>(enums)?;
        walk.names(enums)?;
        for _ in 0..enums {
            walk.enumeration(reader)?;
        }
        let aggregates = decode_len(reader, "aggregates", crate::MAX_DECLARATIONS_PER_KIND)?;
        walk.vector::<AggregateSchema>(aggregates)?;
        walk.names(aggregates)?;
        for _ in 0..aggregates {
            walk.aggregate(reader)?;
        }
        let relationships = walk
            .extension::<RelationshipSchema>(
                reader,
                RELATIONSHIP_SCHEMA_EXTENSION,
                "relationships",
            )?
            .unwrap_or(0);
        for _ in 0..relationships {
            walk.name(reader, 256)?;
            reader.u32()?;
            let source = walk.fields::<FieldId>(reader, "relationship source fields", 1024, 4)?;
            walk.field_set(source)?;
            reader.u32()?;
            let target = walk.fields::<FieldId>(reader, "relationship target fields", 1024, 4)?;
            walk.field_set(target)?;
        }
        let unique_keys = walk
            .extension::<UniqueKeySchema>(reader, UNIQUE_KEY_SCHEMA_EXTENSION, "unique keys")?
            .unwrap_or(0);
        for _ in 0..unique_keys {
            walk.name(reader, 256)?;
            reader.read(8)?;
            let count = walk.fields::<FieldId>(reader, "unique key fields", 1024, 4)?;
            walk.field_set(count)?;
        }
        if let Some(count) = walk.extension::<DeletePolicySchemaV1>(
            reader,
            DELETE_POLICY_SCHEMA_EXTENSION,
            "delete policies",
        )? {
            for _ in 0..count {
                reader.u32()?;
                match reader.u8()? {
                    crate::format_registry::delete_policy_mode::NO_INBOUND => {}
                    crate::format_registry::delete_policy_mode::RESTRICT => {
                        reader.read(8)?;
                    }
                    crate::format_registry::delete_policy_mode::CASCADE => {
                        let count = decode_len(reader, "cascade relationships", 32)?;
                        walk.vector::<CascadeRelationshipSpecV1>(count)?;
                        for _ in 0..count {
                            reader.u32()?;
                            walk.name(reader, 256)?;
                            reader.read(8)?;
                        }
                    }
                    tag => {
                        return Err(IrValidationError::UnknownTag {
                            kind: "delete policy mode",
                            tag,
                        }
                        .into());
                    }
                }
            }
        }
        let extended =
            reader.remaining() >= 4 && reader.peek_u32()? == VECTOR_LIMITS_SCHEMA_EXTENSION;
        if let Some(count) = walk.extension::<VectorFieldSpecV1>(
            reader,
            if extended {
                VECTOR_LIMITS_SCHEMA_EXTENSION
            } else {
                VECTOR_FIELD_SPEC_SCHEMA_EXTENSION
            },
            "vector field specs",
        )? {
            for _ in 0..count {
                reader.read(9)?;
                walk.fields::<FieldId>(
                    reader,
                    "vector spec source fields",
                    crate::schema::MAX_VECTOR_SOURCE_FIELDS,
                    4,
                )?;
                reader.u64()?;
                if extended {
                    for _ in 0..2 {
                        if reader.bool()? {
                            reader.u64()?;
                        }
                    }
                }
            }
        }
        if let Some(count) = walk.extension::<SecretFieldSpecV1>(
            reader,
            SECRET_FIELD_SPEC_SCHEMA_EXTENSION,
            "secret field specs",
        )? {
            reader.read(count.checked_mul(8).ok_or(BudgetUnavailable)?)?;
        }
        if let Some(count) = walk.extension::<VectorAnnSpecV1>(
            reader,
            VECTOR_ANN_SPEC_SCHEMA_EXTENSION,
            "vector ANN specs",
        )? {
            reader.read(count.checked_mul(16).ok_or(BudgetUnavailable)?)?;
        }
        if let Some(count) = walk.extension::<VectorProductionSpecV1>(
            reader,
            VECTOR_PRODUCTION_SPEC_SCHEMA_EXTENSION,
            "vector production specs",
        )? {
            for _ in 0..count {
                reader.read(8)?;
                walk.name(
                    reader,
                    riffdb_types::EmbeddingMetadata::MAX_MODEL_STRING_LEN,
                )?;
                walk.name(
                    reader,
                    riffdb_types::EmbeddingMetadata::MAX_MODEL_STRING_LEN,
                )?;
                reader.read(24)?;
            }
        }
        if let Some(count) = walk.extension::<TextIndexSpecV1>(
            reader,
            TEXT_INDEX_SPEC_SCHEMA_EXTENSION,
            "text index specs",
        )? {
            for _ in 0..count {
                reader.read(9)?;
                walk.fields::<TextIndexSourceV1>(
                    reader,
                    "text index source fields",
                    crate::MAX_TEXT_INDEX_SOURCE_FIELDS,
                    8,
                )?;
                reader.read(4 + 24 + 1 + 12)?;
            }
        }
        if let Some(count) = walk.extension::<LongPatternSpecV1>(
            reader,
            LONG_PATTERN_SPEC_SCHEMA_EXTENSION,
            "long pattern specs",
        )? {
            for _ in 0..count {
                reader.read(8)?;
                walk.name(reader, 256)?;
                reader.read(5)?;
                walk.fields::<riffdb_types::LongPatternOperatorV1>(
                    reader,
                    "long pattern operators",
                    9,
                    1,
                )?;
                reader.read(10 * 4 + 4 * 8 + 3 * 8 + 2 * 4)?;
            }
        }
        if let Some(count) = walk.extension::<ColumnarProjectionSchemaV1>(
            reader,
            COLUMNAR_PROJECTION_SPEC_SCHEMA_EXTENSION,
            "columnar projection specs",
        )? {
            for _ in 0..count {
                walk.name(reader, 256)?;
                reader.read(8)?;
                let fields = walk.fields::<FieldId>(
                    reader,
                    "columnar projected fields",
                    crate::MAX_COLUMNAR_PROJECTED_FIELDS,
                    4,
                )?;
                walk.field_set(fields)?;
                // `with_columnar_projection_specs` retains a distinct clone in
                // its definition set; the decoded field Vec remains live too.
                add(&mut walk.constructors, allocation::<FieldId>(fields)?)?;
            }
            walk.columnar_definitions(count)?;
        }
        if let Some(count) =
            walk.extension::<RoleSchemaV1>(reader, ROLE_SPEC_SCHEMA_EXTENSION, "role specs")?
        {
            for _ in 0..count {
                walk.name(reader, 256)?;
                let commands = walk.fields::<CommandId>(
                    reader,
                    "role commands",
                    crate::MAX_DECLARATIONS_PER_KIND,
                    4,
                )?;
                add(&mut walk.constructors, allocation::<CommandId>(commands)?)?;
            }
        }
        if let Some(count) =
            walk.extension::<SagaPlanV1>(reader, SAGA_SPEC_SCHEMA_EXTENSION, "saga plans")?
        {
            for _ in 0..count {
                reader.read(32)?;
                walk.name(reader, 256)?;
                reader.read(8)?;
                let input_count = decode_len(reader, "saga inputs", crate::MAX_SAGA_INPUT_FIELDS)?;
                walk.vector::<FieldSchema>(input_count)?;
                for _ in 0..input_count {
                    reader.u32()?;
                    walk.name(reader, 256)?;
                    add(&mut walk.heap, row_policy_admission::type_heap(reader, 0)?)?;
                }
                walk.arena(reader)?;
                reader.u32()?;
                walk.name(reader, 256)?;
                let step_count = decode_len(reader, "saga steps", crate::MAX_SAGA_STEPS)?;
                walk.vector::<SagaStepPlanV1>(step_count)?;
                walk.names(step_count)?;
                for _ in 0..step_count {
                    reader.read(4)?;
                    walk.name(reader, 256)?;
                    reader.u32()?;
                    let _ = walk.fields::<FieldExpression>(
                        reader,
                        "saga command arguments",
                        crate::MAX_SAGA_INPUT_FIELDS,
                        8,
                    )?;
                    if reader.bool()? {
                        reader.u32()?;
                        let _ = walk.fields::<FieldExpression>(
                            reader,
                            "saga command arguments",
                            crate::MAX_SAGA_INPUT_FIELDS,
                            8,
                        )?;
                    }
                    let branch_count =
                        decode_len(reader, "saga step branches", crate::MAX_SAGA_STEP_BRANCHES)?;
                    walk.vector::<SagaOutcomeBranchPlanV1>(branch_count)?;
                    for _ in 0..branch_count {
                        reader.read(5)?;
                        match reader.u8()? {
                            1 => {
                                reader.read(4)?;
                            }
                            2..=5 => {
                                walk.name(reader, 256)?;
                                let field_count = decode_len(
                                    reader,
                                    "saga outcome fields",
                                    crate::MAX_SAGA_OUTCOME_FIELDS,
                                )?;
                                walk.vector::<SagaOutcomeFieldPlanV1>(field_count)?;
                                walk.names(field_count)?;
                                for _ in 0..field_count {
                                    walk.name(reader, 256)?;
                                    reader.u32()?;
                                }
                            }
                            tag => {
                                return Err(IrValidationError::UnknownTag {
                                    kind: "saga branch transition",
                                    tag,
                                }
                                .into());
                            }
                        }
                    }
                }
            }
        }
        Ok((walk, entities, relationships, unique_keys))
    }

    fn finish_bound(
        mut walk: Walk,
        entities: usize,
        relationships: usize,
        unique_keys: usize,
    ) -> Result<Self, ProviderBundleEncodingErrorV1> {
        // The ordinary whole-schema constructor retains these forests while
        // checking ownership, relationships, delete policies and enum registries.
        add(
            &mut walk.constructors,
            plan_hash_admission::tree_bound::<IndexId>(walk.indexes)?,
        )?;
        add(
            &mut walk.constructors,
            plan_hash_admission::tree_bound::<InvariantId>(walk.invariants)?,
        )?;
        add(
            &mut walk.constructors,
            plan_hash_admission::tree_layout_bound::<EntityTypeId, &EntitySchema>(entities)?,
        )?;
        add(
            &mut walk.constructors,
            allocation::<(EntityTypeId, &EntitySchema)>(grow(entities)?)?,
        )?;
        add(
            &mut walk.constructors,
            plan_hash_admission::tree_layout_bound::<EntityTypeId, AggregateTypeId>(entities)?,
        )?;
        // One root's primary-key set (including collection-builder input).
        walk.field_set(1024)?;
        add(&mut walk.constructors, allocation::<FieldId>(grow(1024)?)?)?;
        // Delete validation can retain all inbound references; route validation
        // retains a field set, visited arena and growing pending/route vectors.
        add(
            &mut walk.constructors,
            allocation::<&RelationshipSchema>(grow(relationships)?)?,
        )?;
        if relationships > 0 || unique_keys > 0 {
            walk.partition_route_workspace()?;
        }
        if relationships > 0 {
            // Pair traversal may visit a product of DAG nodes. The ordinary
            // insert precedes its limit check, so also admit the rejecting node.
            let pairs = walk
                .largest_arena
                .checked_mul(walk.largest_arena)
                .ok_or(BudgetUnavailable)?
                .min(crate::MAX_EXPRESSION_NODES + 1);
            add(
                &mut walk.constructors,
                plan_hash_admission::tree_bound::<(ExprId, ExprId)>(pairs)?,
            )?;
            add(
                &mut walk.constructors,
                allocation::<(ExprId, ExprId)>(grow(
                    pairs
                        .checked_mul(2)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(BudgetUnavailable)?,
                )?)?,
            )?;
        }
        // Text attachment builds a second ordinary-index set after the initial
        // constructor returns; summing both is conservative and layout-derived.
        add(
            &mut walk.constructors,
            plan_hash_admission::tree_bound::<IndexId>(walk.indexes)?,
        )?;
        add(
            &mut walk.constructors,
            allocation::<IndexId>(grow(walk.indexes)?)?,
        )?;
        Ok(Self {
            heap: walk.heap,
            constructors: walk.constructors,
        })
    }
    pub(super) fn maximum(&self, encoded_len: usize) -> Result<u64, BudgetUnavailable> {
        term_admission::TermBound {
            heap: self.heap,
            constructors: self.constructors,
        }
        .maximum(encoded_len)
    }
}

pub(super) const STRUCTURAL_SCHEMA_SIZING_WORK_BYTES: u64 = 32 * 1024;

/// First-party structural fragment admission, preserving all ordinary schema
/// checks. Input ownership, executable plans and complete identity are separate.
#[doc(hidden)]
pub fn decode_provider_structural_schema_admitted_v1(
    bytes: &[u8],
    budget: &ProviderBudget,
) -> Result<ProviderAllocationOwner<SchemaIr>, ProviderBundleEncodingErrorV1> {
    checked_len("canonical contract bundle", bytes.len(), MAX_BUNDLE_BYTES)?;
    let sizing = budget.reserve(STRUCTURAL_SCHEMA_SIZING_WORK_BYTES)?;
    let bound = SchemaSectionBound::inspect(bytes)?;
    let work = budget.reserve(bound.maximum(bytes.len())?)?;
    drop(sizing);
    let mut reader = Reader::new(bytes);
    let value = decode_schema(&mut reader)?;
    reader.finish()?;
    {
        let mut writer = Writer::with_capacity(bytes.len(), bytes.len());
        encode_schema(&mut writer, &value)?;
        if writer.finish() != bytes {
            return Err(IrValidationError::NonCanonicalOrder {
                kind: "canonical contract bundle bytes",
            }
            .into());
        }
    }
    work.settle_owned_value(value).map_err(Into::into)
}

#[cfg(test)]
mod columnar_workspace_tests {
    use super::*;

    // req: OQ-040, PRJ-004
    #[test]
    fn columnar_definition_workspace_covers_actual_clone_forest_and_route() {
        let budget = ProviderBudget::new();
        let mut census = budget
            .reserve(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
            .unwrap();
        for count in [1_usize, 8, 128] {
            let fields = (1..=32)
                .map(|id| FieldId::new(id).unwrap())
                .collect::<Vec<_>>();
            let definitions = (1..=count)
                .map(|id| {
                    (
                        EntityTypeId::new(id as u32).unwrap(),
                        FieldId::first(),
                        fields.clone(),
                    )
                })
                .collect::<BTreeSet<_>>();
            let dependencies = (1..=32)
                .map(|id| FieldId::new(id).unwrap())
                .collect::<BTreeSet<_>>();
            let visited = (0..1024).map(ExprId::new).collect::<BTreeSet<_>>();
            let pending = Vec::<ExprId>::with_capacity(2049);
            let route = fields.clone();
            // Keep every actual definition clone plus one route graph live.
            let physical = (definitions, (dependencies, (visited, (pending, route))));
            let observed = riffdb_types::OwnedCapacityInspectionV1::preview_with(
                census.inspection_scope().unwrap(),
                |inspection| {
                    // Use the same retained BTreeSet node census with the ACTUAL
                    // triple key layout, then walk every actual cloned Vec.
                    inspection.prospective_btree::<(EntityTypeId, FieldId, Vec<FieldId>), ()>(
                        physical.0.len(),
                    )?;
                    for (entity, partition, fields) in &physical.0 {
                        inspection.visit(entity)?;
                        inspection.visit(partition)?;
                        inspection.visit(fields)?;
                    }
                    inspection.visit(&physical.1)
                },
            )
            .unwrap()
            .unshared_bytes();
            let mut walk = Walk {
                largest_arena: 1024,
                ..Walk::default()
            };
            for _ in 0..count {
                add(
                    &mut walk.constructors,
                    allocation::<FieldId>(fields.len()).unwrap(),
                )
                .unwrap();
            }
            walk.columnar_definitions(count).unwrap();
            assert!(observed > 0);
            assert!(observed <= walk.constructors);
        }
        let mut empty = Walk::default();
        empty.columnar_definitions(0).unwrap();
        assert_eq!(empty.constructors, 0);
        assert!(empty.columnar_definitions(usize::MAX).is_err());
    }
}
