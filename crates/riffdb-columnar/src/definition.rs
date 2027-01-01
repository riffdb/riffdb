//! Projection definition registration, validation, and fingerprinting (D2).

use std::fmt;

use riffdb_contract_ir::{ContractBundle, KeySchema, ValueType, ValueTypeTag};
pub use riffdb_types::DefinitionFingerprint;
use riffdb_types::{
    EntityTypeId, FieldId, HashDomain, ProjectionProviderCapabilitiesV1,
    ProjectionProviderDescriptorV1, ProjectionProviderKindV1, ProjectionProviderPolicyModeV1,
    ProjectionProviderPostureV1, ProjectionProviderStateIdentityV1,
    ProjectionProviderStaticBoundsV1, ProjectionProviderValidationError, hash,
};
use std::num::NonZeroU32;

/// Production row-framed columnar layout identity.
pub const COLUMNAR_LAYOUT_VERSION_V1: u32 = 1;
/// Inactive typed columnar candidate layout identity.
pub const COLUMNAR_LAYOUT_VERSION_V2: u32 = 2;
/// Layout selected by the production engine until WP-711 activation succeeds.
pub const LAYOUT_VERSION: u32 = COLUMNAR_LAYOUT_VERSION_V1;

/// Author-facing columnar projection definition before contract validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColumnarProjectionDefinition {
    /// Stable projection name (engine-local; not a public catalog ID in CP1).
    pub name: String,
    /// Entity type name from the contract schema.
    pub entity_name: String,
    /// Ordered projected field IDs (must exist on the entity).
    pub projected_fields: Vec<FieldId>,
    /// Organization scope field (must exist on the entity).
    pub org_scope_field: FieldId,
}

/// Definition validated against a contract bundle and ready for engine open.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisteredDefinition {
    name: String,
    entity_type_id: EntityTypeId,
    entity_name: String,
    projected_fields: Vec<FieldId>,
    projected_types: Vec<ValueType>,
    org_scope_field: FieldId,
    org_scope_type: ValueType,
    primary_key_fields: Vec<FieldId>,
    primary_key_types: Vec<ValueType>,
    /// Entity primary-key codec used to decode [`crate::PrimaryKeyBytes`].
    primary_key_schema: KeySchema,
    vector_ann: std::collections::BTreeMap<FieldId, VectorAnnConfig>,
    lineage_rule: Option<riffdb_query_ir::QueryEntityLineageRuleV1>,
    fingerprint: DefinitionFingerprint,
}

/// Compiler-owned ANN routing and quality contract for one vector field.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VectorAnnConfig {
    row_threshold: u32,
    recall_target_bps: u32,
}

/// Compiler-selected vector execution posture.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VectorProviderProfileV1 {
    /// Exact reference KNN.
    Exact,
    /// Declared ANN using the contract's recall target.
    Approximate,
}

impl VectorAnnConfig {
    /// Per-organization admitted vector count above which ANN engages.
    #[must_use]
    pub const fn row_threshold(self) -> u32 {
        self.row_threshold
    }
    /// Required recall in integer basis points.
    #[must_use]
    pub const fn recall_target_bps(self) -> u32 {
        self.recall_target_bps
    }
}

impl RegisteredDefinition {
    /// Validates `definition` against `bundle` and computes the fingerprint.
    pub fn register(
        definition: ColumnarProjectionDefinition,
        bundle: &ContractBundle,
    ) -> Result<Self, DefinitionError> {
        if definition.name.is_empty() || definition.name.len() > 256 {
            return Err(DefinitionError::InvalidName);
        }
        if definition.projected_fields.is_empty() {
            return Err(DefinitionError::EmptyProjectedFields);
        }
        let schema = bundle.schema();
        let entity = schema
            .entities()
            .iter()
            .find(|entity| entity.name() == definition.entity_name)
            .ok_or(DefinitionError::UnknownEntity {
                name: definition.entity_name.clone(),
            })?;
        let record = entity.record();
        let mut projected_types = Vec::with_capacity(definition.projected_fields.len());
        let mut seen = std::collections::BTreeSet::new();
        for field_id in &definition.projected_fields {
            if !seen.insert(*field_id) {
                return Err(DefinitionError::DuplicateProjectedField {
                    field_id: *field_id,
                });
            }
            let field = record
                .field(*field_id)
                .ok_or(DefinitionError::UnknownField {
                    field_id: *field_id,
                })?;
            if !is_supported_column_type(field.value_type()) {
                return Err(DefinitionError::UnsupportedColumnType {
                    field_id: *field_id,
                    tag: field.value_type().tag(),
                });
            }
            projected_types.push(field.value_type().clone());
        }
        let org_field = record.field(definition.org_scope_field).ok_or(
            DefinitionError::OrgFieldNotOnEntity {
                field_id: definition.org_scope_field,
            },
        )?;
        if org_field.value_type().tag() == ValueTypeTag::Optional {
            // Every row must carry a definite org partition; an absent org
            // scope would make the row unreachable from any query.
            return Err(DefinitionError::OptionalOrgScope {
                field_id: definition.org_scope_field,
            });
        }
        if org_field.value_type().tag() == ValueTypeTag::Vector {
            // Vectors are stored as entity field values, not as org-scope
            // keys: a 16 KiB partition key with bitwise ordering is neither
            // a tenant identifier nor safely comparable.
            return Err(DefinitionError::UnsupportedColumnType {
                field_id: definition.org_scope_field,
                tag: ValueTypeTag::Vector,
            });
        }
        if !is_supported_column_type(org_field.value_type()) {
            return Err(DefinitionError::UnsupportedColumnType {
                field_id: definition.org_scope_field,
                tag: org_field.value_type().tag(),
            });
        }
        let vector_ann = definition
            .projected_fields
            .iter()
            .filter_map(|field| {
                schema.vector_ann_spec(entity.id(), *field).map(|spec| {
                    (
                        *field,
                        VectorAnnConfig {
                            row_threshold: spec.row_threshold(),
                            recall_target_bps: spec.recall_target_bps(),
                        },
                    )
                })
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        let fingerprint = compute_fingerprint(
            entity.id(),
            &definition.projected_fields,
            &projected_types,
            definition.org_scope_field,
            org_field.value_type(),
            &vector_ann,
        );
        let primary_key_fields = entity.primary_key_fields().to_vec();
        let primary_key_types: Vec<ValueType> = entity
            .primary_key()
            .components()
            .iter()
            .map(|component| component.value_type().clone())
            .collect();
        Ok(Self {
            name: definition.name,
            entity_type_id: entity.id(),
            entity_name: definition.entity_name,
            projected_fields: definition.projected_fields,
            projected_types,
            org_scope_field: definition.org_scope_field,
            org_scope_type: org_field.value_type().clone(),
            primary_key_fields,
            primary_key_types,
            primary_key_schema: entity.primary_key().clone(),
            vector_ann,
            lineage_rule: None,
            fingerprint,
        })
    }

    /// Attaches the catalog-proved lineage null-fill rule for historical writer
    /// versions of this entity (`ADR-0428` decision 6).
    #[must_use]
    pub fn with_lineage_rule(mut self, rule: riffdb_query_ir::QueryEntityLineageRuleV1) -> Self {
        if rule.entity_id() == self.entity_type_id {
            self.lineage_rule = Some(rule);
        }
        self
    }

    /// Resolves the lineage-proven absent-field null-fill slice for a stored
    /// row's writer binding, or `&[]` when no historical lineage rule is
    /// attached (single-version registration).
    #[must_use]
    pub fn null_fill_for_writer(
        &self,
        writer_version: riffdb_types::ContractVersion,
        writer_bundle_hash: riffdb_types::ContractBundleHash,
    ) -> &[FieldId] {
        self.lineage_rule
            .as_ref()
            .and_then(|rule| rule.null_fill_for_writer(writer_version, writer_bundle_hash))
            .unwrap_or(&[])
    }

    /// Projection name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Projected entity type id.
    #[must_use]
    pub const fn entity_type_id(&self) -> EntityTypeId {
        self.entity_type_id
    }

    /// Entity type name.
    #[must_use]
    pub fn entity_name(&self) -> &str {
        &self.entity_name
    }

    /// Ordered projected field ids.
    #[must_use]
    pub fn projected_fields(&self) -> &[FieldId] {
        &self.projected_fields
    }

    /// Ordered projected value types (aligned with [`Self::projected_fields`]).
    #[must_use]
    pub fn projected_types(&self) -> &[ValueType] {
        &self.projected_types
    }

    /// Organization scope field id.
    #[must_use]
    pub const fn org_scope_field(&self) -> FieldId {
        self.org_scope_field
    }

    /// Organization scope value type (never `Optional` — rejected at registration).
    #[must_use]
    pub const fn org_scope_type(&self) -> &ValueType {
        &self.org_scope_type
    }

    /// Primary key field ids on the entity.
    #[must_use]
    pub fn primary_key_fields(&self) -> &[FieldId] {
        &self.primary_key_fields
    }

    /// Primary key component types aligned with [`Self::primary_key_fields`].
    #[must_use]
    pub fn primary_key_types(&self) -> &[ValueType] {
        &self.primary_key_types
    }

    /// Entity primary-key schema used to decode map keys into field values.
    #[must_use]
    pub const fn primary_key_schema(&self) -> &KeySchema {
        &self.primary_key_schema
    }

    /// Returns the compiler-owned ANN contract for a projected vector field.
    #[must_use]
    pub fn vector_ann_config(&self, field: FieldId) -> Option<VectorAnnConfig> {
        self.vector_ann.get(&field).copied()
    }

    pub(crate) fn vector_ann_configs(
        &self,
    ) -> impl ExactSizeIterator<Item = (FieldId, VectorAnnConfig)> + '_ {
        self.vector_ann
            .iter()
            .map(|(field, config)| (*field, *config))
    }

    /// Definition fingerprint.
    #[must_use]
    pub const fn fingerprint(&self) -> DefinitionFingerprint {
        self.fingerprint
    }

    /// Builds the exact columnar provider descriptor from this registered definition.
    pub fn columnar_provider_descriptor_v1(
        &self,
        policy_mode: ProjectionProviderPolicyModeV1,
        bounds: ProjectionProviderStaticBoundsV1,
    ) -> Result<ProjectionProviderDescriptorV1, ProviderDescriptorError> {
        ProjectionProviderDescriptorV1::new(
            ProjectionProviderKindV1::Columnar,
            ProjectionProviderPostureV1::Exact,
            ProjectionProviderCapabilitiesV1::CANDIDATE
                | ProjectionProviderCapabilitiesV1::FILTER
                | ProjectionProviderCapabilitiesV1::ORDER
                | ProjectionProviderCapabilitiesV1::MEASURE
                | ProjectionProviderCapabilitiesV1::FACET
                | ProjectionProviderCapabilitiesV1::WINDOW
                | ProjectionProviderCapabilitiesV1::OUTPUT,
            policy_mode,
            bounds,
            ProjectionProviderStateIdentityV1::new(
                NonZeroU32::new(LAYOUT_VERSION).expect("layout version is nonzero"),
                *self.fingerprint.as_bytes(),
            ),
        )
        .map_err(ProviderDescriptorError::InvalidDescriptor)
    }

    /// Builds an exact or contract-declared ANN vector provider descriptor.
    pub fn vector_provider_descriptor_v1(
        &self,
        vector_field: FieldId,
        profile: VectorProviderProfileV1,
        policy_mode: ProjectionProviderPolicyModeV1,
        bounds: ProjectionProviderStaticBoundsV1,
    ) -> Result<ProjectionProviderDescriptorV1, ProviderDescriptorError> {
        let position = self
            .projected_fields
            .iter()
            .position(|field| *field == vector_field)
            .ok_or(ProviderDescriptorError::NotProjectedVector)?;
        if self.projected_types[position].tag() != ValueTypeTag::Vector {
            return Err(ProviderDescriptorError::NotProjectedVector);
        }
        let posture = match profile {
            VectorProviderProfileV1::Exact => ProjectionProviderPostureV1::Exact,
            VectorProviderProfileV1::Approximate => {
                let config = self
                    .vector_ann_config(vector_field)
                    .ok_or(ProviderDescriptorError::ApproximationUndeclared)?;
                ProjectionProviderPostureV1::approximate(
                    u16::try_from(config.recall_target_bps())
                        .map_err(|_| ProviderDescriptorError::ApproximationUndeclared)?,
                )
                .map_err(ProviderDescriptorError::InvalidDescriptor)?
            }
        };
        ProjectionProviderDescriptorV1::new(
            ProjectionProviderKindV1::Vector,
            posture,
            ProjectionProviderCapabilitiesV1::CANDIDATE
                | ProjectionProviderCapabilitiesV1::FILTER
                | ProjectionProviderCapabilitiesV1::RANK
                | ProjectionProviderCapabilitiesV1::WINDOW
                | ProjectionProviderCapabilitiesV1::OUTPUT,
            policy_mode,
            ProjectionProviderStaticBoundsV1 {
                max_measures: 0,
                ..bounds
            },
            ProjectionProviderStateIdentityV1::new(
                NonZeroU32::new(LAYOUT_VERSION).expect("layout version is nonzero"),
                *self.fingerprint.as_bytes(),
            ),
        )
        .map_err(ProviderDescriptorError::InvalidDescriptor)
    }
}

/// Real-engine descriptor adapter failures.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProviderDescriptorError {
    /// Field is not a projected vector.
    NotProjectedVector,
    /// Approximation was requested without a compiler-declared ANN contract.
    ApproximationUndeclared,
    /// Descriptor bounds or capabilities are invalid.
    InvalidDescriptor(ProjectionProviderValidationError),
}

impl fmt::Display for ProviderDescriptorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid columnar provider descriptor: {self:?}")
    }
}

impl std::error::Error for ProviderDescriptorError {}

/// Registration rejection classes (D2).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DefinitionError {
    /// Empty or oversized projection name.
    InvalidName,
    /// No projected fields were supplied.
    EmptyProjectedFields,
    /// Entity name is not in the contract schema.
    UnknownEntity {
        /// Requested entity name.
        name: String,
    },
    /// Field id is not on the entity record.
    UnknownField {
        /// Missing field.
        field_id: FieldId,
    },
    /// Projected field list contained a duplicate id.
    DuplicateProjectedField {
        /// Duplicate field.
        field_id: FieldId,
    },
    /// Column type is outside the CP1 scalar set (List/Record nested, etc.).
    UnsupportedColumnType {
        /// Field with unsupported type.
        field_id: FieldId,
        /// Observed type tag.
        tag: ValueTypeTag,
    },
    /// Org scope field is not present on the entity.
    OrgFieldNotOnEntity {
        /// Missing org field.
        field_id: FieldId,
    },
    /// Org scope field is `Optional`; every row must carry a definite org.
    OptionalOrgScope {
        /// Optional org field.
        field_id: FieldId,
    },
}

impl fmt::Display for DefinitionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName => f.write_str("invalid projection name"),
            Self::EmptyProjectedFields => f.write_str("projected field list is empty"),
            Self::UnknownEntity { name } => write!(f, "unknown entity {name}"),
            Self::UnknownField { field_id } => write!(f, "unknown field {}", field_id.get()),
            Self::DuplicateProjectedField { field_id } => {
                write!(f, "duplicate projected field {}", field_id.get())
            }
            Self::UnsupportedColumnType { field_id, tag } => {
                write!(
                    f,
                    "unsupported column type {:?} for field {}",
                    tag,
                    field_id.get()
                )
            }
            Self::OrgFieldNotOnEntity { field_id } => {
                write!(f, "org scope field {} is not on entity", field_id.get())
            }
            Self::OptionalOrgScope { field_id } => {
                write!(f, "org scope field {} must not be optional", field_id.get())
            }
        }
    }
}

impl std::error::Error for DefinitionError {}

fn is_supported_column_type(value_type: &ValueType) -> bool {
    match value_type.tag() {
        ValueTypeTag::Bool
        | ValueTypeTag::I64
        | ValueTypeTag::U64
        | ValueTypeTag::String
        | ValueTypeTag::Uuid
        | ValueTypeTag::Enum
        | ValueTypeTag::Timestamp
        | ValueTypeTag::Date
        | ValueTypeTag::Decimal
        | ValueTypeTag::Money
        | ValueTypeTag::Bytes => true,
        ValueTypeTag::Optional => value_type
            .optional_inner()
            .is_some_and(is_supported_column_type),
        ValueTypeTag::List | ValueTypeTag::Record | ValueTypeTag::Patch => false,
        ValueTypeTag::Vector => true,
    }
}

fn compute_fingerprint(
    entity_type_id: EntityTypeId,
    projected_fields: &[FieldId],
    projected_types: &[ValueType],
    org_scope_field: FieldId,
    org_type: &ValueType,
    vector_ann: &std::collections::BTreeMap<FieldId, VectorAnnConfig>,
) -> DefinitionFingerprint {
    let mut payload = Vec::new();
    payload.extend_from_slice(&LAYOUT_VERSION.to_be_bytes());
    payload.extend_from_slice(&entity_type_id.to_be_bytes());
    payload.extend_from_slice(&(projected_fields.len() as u32).to_be_bytes());
    for (field_id, value_type) in projected_fields.iter().zip(projected_types.iter()) {
        payload.extend_from_slice(&field_id.get().to_be_bytes());
        encode_type_fingerprint(value_type, &mut payload);
    }
    payload.extend_from_slice(&org_scope_field.get().to_be_bytes());
    encode_type_fingerprint(org_type, &mut payload);
    // Preserve the exact pre-ANN fingerprint when the optional extension is
    // absent, so opening an unchanged projection never spuriously invalidates
    // its checkpoint. The marker makes the additive payload unambiguous.
    if !vector_ann.is_empty() {
        payload.extend_from_slice(b"ANN\0");
        payload.extend_from_slice(&(vector_ann.len() as u32).to_be_bytes());
        for (field, config) in vector_ann {
            payload.extend_from_slice(&field.get().to_be_bytes());
            payload.extend_from_slice(&config.row_threshold.to_be_bytes());
            payload.extend_from_slice(&config.recall_target_bps.to_be_bytes());
        }
    }
    // Domain-separated SHA-256; CanonicalValue domain is acceptable for a
    // private engine fingerprint (not a public wire identity).
    let digest = hash(HashDomain::CanonicalValue, &payload);
    DefinitionFingerprint::from_bytes(*digest.as_bytes())
}

fn encode_type_fingerprint(value_type: &ValueType, out: &mut Vec<u8>) {
    out.push(value_type.tag() as u8);
    match value_type.tag() {
        ValueTypeTag::Optional => {
            if let Some(inner) = value_type.optional_inner() {
                encode_type_fingerprint(inner, out);
            }
        }
        ValueTypeTag::String | ValueTypeTag::Bytes => {
            let bound = value_type.byte_bound().unwrap_or(0) as u32;
            out.extend_from_slice(&bound.to_be_bytes());
        }
        ValueTypeTag::Decimal => {
            if let Some(spec) = value_type.decimal_spec() {
                out.push(spec.precision());
                out.push(spec.scale());
            }
        }
        ValueTypeTag::Money => {
            if let Some(currency) = value_type.currency() {
                out.extend_from_slice(currency.as_bytes());
            }
        }
        ValueTypeTag::Enum => {
            if let Some(type_id) = value_type.enum_type_id() {
                out.extend_from_slice(&type_id.get().to_be_bytes());
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_contract_compiler::compile_contract_source;

    const CONTRACT: &str = r#"
contract ColumnarDef version 1 {
  entity Ticket {
    key (organization_id: uuid, ticket_id: u64)
    field status: u64
    field title: string<200>
    field nested: optional<list<i64,4>>
    field alt_org: optional<uuid>
  }

  event TicketCreated {
    organization_id: uuid
    ticket_id: u64
  }

  aggregate Tickets {
    root Ticket
    partition_by organization_id
    conflict_key (organization_id, ticket_id)
  }

  command CreateTicket {
    input idempotency_key: string<128>
    input organization_id: uuid
    input ticket_id: u64
    input status: u64
    input title: string<200>

    idempotency_key idempotency_key
    create Ticket(organization_id, ticket_id) as ticket
      else AlreadyExists { ticket_id: ticket_id }

    set ticket.status = status
    set ticket.title = title

    emit TicketCreated { organization_id: organization_id, ticket_id: ticket_id }
    return Created { ticket: ticket }
  }
}
"#;

    fn field_id(bundle: &ContractBundle, entity: &str, name: &str) -> FieldId {
        let entity = bundle
            .schema()
            .entities()
            .iter()
            .find(|e| e.name() == entity)
            .expect("entity");
        entity
            .record()
            .fields()
            .iter()
            .find(|f| f.name() == name)
            .map(|f| f.id())
            .expect("field")
    }

    #[test]
    fn registers_supported_scalar_projection() {
        let bundle = compile_contract_source(CONTRACT).expect("compile");
        let org = field_id(&bundle, "Ticket", "organization_id");
        let status = field_id(&bundle, "Ticket", "status");
        let title = field_id(&bundle, "Ticket", "title");
        let registered = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Ticket".into(),
                projected_fields: vec![status, title],
                org_scope_field: org,
            },
            &bundle,
        )
        .expect("register");
        assert_eq!(registered.name(), "board");
        assert_eq!(registered.projected_fields(), &[status, title]);
        let again = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Ticket".into(),
                projected_fields: vec![status, title],
                org_scope_field: org,
            },
            &bundle,
        )
        .expect("register again");
        assert_eq!(registered.fingerprint(), again.fingerprint());
        assert_eq!(
            registered.fingerprint().to_string(),
            "51ace753d7352e880810b8671e66b49eafe4e382872dd616e64ef8f85f897561",
            "an ANN-free definition must retain its pre-V12 fingerprint"
        );
    }

    #[test]
    fn rejects_unknown_entity() {
        let bundle = compile_contract_source(CONTRACT).expect("compile");
        let org = field_id(&bundle, "Ticket", "organization_id");
        let status = field_id(&bundle, "Ticket", "status");
        let err = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Missing".into(),
                projected_fields: vec![status],
                org_scope_field: org,
            },
            &bundle,
        )
        .expect_err("unknown entity");
        assert!(matches!(err, DefinitionError::UnknownEntity { .. }));
    }

    #[test]
    fn rejects_unknown_field() {
        let bundle = compile_contract_source(CONTRACT).expect("compile");
        let org = field_id(&bundle, "Ticket", "organization_id");
        let bogus = FieldId::new(9_999).expect("id");
        let err = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Ticket".into(),
                projected_fields: vec![bogus],
                org_scope_field: org,
            },
            &bundle,
        )
        .expect_err("unknown field");
        assert!(matches!(err, DefinitionError::UnknownField { .. }));
    }

    #[test]
    fn rejects_list_column_type() {
        let bundle = compile_contract_source(CONTRACT).expect("compile");
        let org = field_id(&bundle, "Ticket", "organization_id");
        let nested = field_id(&bundle, "Ticket", "nested");
        let err = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Ticket".into(),
                projected_fields: vec![nested],
                org_scope_field: org,
            },
            &bundle,
        )
        .expect_err("list unsupported");
        assert!(matches!(err, DefinitionError::UnsupportedColumnType { .. }));
    }

    #[test]
    fn rejects_optional_org_scope_field() {
        let bundle = compile_contract_source(CONTRACT).expect("compile");
        let status = field_id(&bundle, "Ticket", "status");
        let alt_org = field_id(&bundle, "Ticket", "alt_org");
        let err = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Ticket".into(),
                projected_fields: vec![status],
                org_scope_field: alt_org,
            },
            &bundle,
        )
        .expect_err("optional org scope rejected");
        assert!(matches!(err, DefinitionError::OptionalOrgScope { .. }));
    }

    #[test]
    fn rejects_org_field_not_on_entity() {
        let bundle = compile_contract_source(CONTRACT).expect("compile");
        let status = field_id(&bundle, "Ticket", "status");
        let bogus = FieldId::new(9_999).expect("id");
        let err = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "board".into(),
                entity_name: "Ticket".into(),
                projected_fields: vec![status],
                org_scope_field: bogus,
            },
            &bundle,
        )
        .expect_err("org missing");
        assert!(matches!(err, DefinitionError::OrgFieldNotOnEntity { .. }));
    }
}
