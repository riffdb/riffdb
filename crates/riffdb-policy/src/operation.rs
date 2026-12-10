//! Closed typed facts for the 22 application-service operations.

use std::{error::Error, fmt, num::NonZeroU16};

use riffdb_types::{
    ActorId, CanonicalValue, CapabilityPermissionKindV1, CapabilityPermissionV1, CommandId,
    CommitSequence, ContractBundleHash, ContractLineage, ContractVersion, EntityTypeId,
    EventConsumerName, FieldId, IndexId, MAX_CAPABILITY_FIELD_VISIBILITY,
    MAX_PROJECTION_GROUP_COMPONENTS, PartitionKey, ProjectionGeneration,
    ProjectionGroupPrefixBuilder, ProjectionId, ProjectionIdentity, ProvenanceId,
    QueryCostVectorV1, QueryModuleHash, QueryOperationName, QueryParameterHash, QueryPlanHash,
    ReactiveModuleHash, ReactiveOperationName, ScopedPartitionV1, ServiceIngressKindV1,
    ServiceOperationV1, TenantScope,
};

use crate::{
    AbsentCapabilityRevokeTargetFacts, AuditClass, CapabilityCreateTargetFacts,
    CapabilityMutationRequest, CapabilityRevokeTargetFacts, OutputClassification,
    RevocationReasonCodeV1,
};

/// Whether an execute target is a command mutation or an unjournaled command read.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CommandExecutionClass {
    /// The checked plan is read-only.
    ReadOnly,
    /// The checked plan may produce authoritative mutations.
    Mutation,
}

/// Checked static tenant scope supplied by the POC grammar or a service schema.
///
/// This is not an authorization decision. It is a policy-owned proof that the
/// operation's static semantics require the retained scope. Grammar v1 has no
/// tenant mapping, so its only constructible command scope is global. A future
/// mapped scope requires a separately reviewed constructor and lowering.
#[derive(Clone, Eq, PartialEq)]
pub struct OperationTenantScope(TenantScope);

static GLOBAL_ONLY_OPERATION_SCOPE: OperationTenantScope = OperationTenantScope::global_only();

impl OperationTenantScope {
    /// Constructs the exact global scope required by grammar-v1 commands.
    #[must_use]
    pub const fn grammar_v1_global() -> Self {
        Self(TenantScope::Global)
    }

    /// Constructs the fail-closed global scope used by current POC data reads.
    ///
    /// Command paths should prefer [`Self::grammar_v1_global`] so the source of
    /// the static scope remains explicit at the service boundary.
    #[must_use]
    pub const fn global_only() -> Self {
        Self::grammar_v1_global()
    }

    /// Borrows the exact tenant scope required by this static proof.
    #[must_use]
    pub const fn tenant_scope(&self) -> &TenantScope {
        &self.0
    }
}

impl fmt::Debug for OperationTenantScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OperationTenantScope::GlobalOnly")
    }
}

/// The one selector accepted by provenance tracing.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum ProvenanceSelector {
    /// Trace from one exact application commit.
    Commit(CommitSequence),
    /// Trace from one exact provenance record.
    Provenance(ProvenanceId),
}

impl fmt::Debug for ProvenanceSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProvenanceSelector([REDACTED])")
    }
}

/// One resource candidate checked independently during policy-filtered discovery.
#[derive(Clone, Eq, PartialEq)]
pub enum DiscoveryResource {
    /// Active contract metadata.
    ActiveContract,
    /// One historical contract version.
    ContractVersion {
        /// Exact contract lineage.
        lineage: ContractLineage,
        /// Exact nonzero contract version.
        version: ContractVersion,
    },
    /// One compiled command plan.
    CommandPlan {
        /// Exact contract lineage.
        lineage: ContractLineage,
        /// Exact lineage-scoped command identity.
        command_id: CommandId,
    },
    /// Generated documentation for one compiled command.
    CommandDocumentation {
        /// Exact contract lineage.
        lineage: ContractLineage,
        /// Exact lineage-scoped command identity.
        command_id: CommandId,
    },
    /// One command outcome resource.
    CommandOutcome {
        /// Exact contract lineage.
        lineage: ContractLineage,
        /// Exact lineage-scoped command identity.
        command_id: CommandId,
    },
    /// One checked entity-schema resource and its complete non-key field set.
    EntitySchema(EntitySchemaCandidate),
    /// One projection status resource.
    ProjectionStatus {
        /// Exact contract lineage.
        lineage: ContractLineage,
        /// Exact lineage-scoped projection.
        projection_id: ProjectionId,
    },
    /// One commit resource class.
    Commit,
    /// One provenance resource class.
    Provenance,
    /// Server health metadata.
    Health,
    /// Opaque reactive-change wakeup metadata.
    ReactiveWakeup,
}

impl fmt::Debug for DiscoveryResource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::ActiveContract => "ActiveContract",
            Self::ContractVersion { .. } => "ContractVersion",
            Self::CommandPlan { .. } => "CommandPlan",
            Self::CommandDocumentation { .. } => "CommandDocumentation",
            Self::CommandOutcome { .. } => "CommandOutcome",
            Self::EntitySchema(_) => "EntitySchema",
            Self::ProjectionStatus { .. } => "ProjectionStatus",
            Self::Commit => "Commit",
            Self::Provenance => "Provenance",
            Self::Health => "Health",
            Self::ReactiveWakeup => "ReactiveWakeup",
        };
        write!(formatter, "DiscoveryResource::{name}([REDACTED])")
    }
}

/// Target-bound checked fields for one entity-schema discovery candidate.
#[derive(Clone, Eq, PartialEq)]
pub struct EntitySchemaCandidate(FieldRequest);

impl EntitySchemaCandidate {
    /// Constructs one bounded canonical schema-field candidate.
    pub fn new(
        lineage: ContractLineage,
        entity_type_id: EntityTypeId,
        non_key_fields: Vec<FieldId>,
    ) -> Result<Self, OperationRequestError> {
        FieldRequest::new(lineage, entity_type_id, non_key_fields).map(Self)
    }

    /// Returns the exact candidate lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.0.lineage
    }

    /// Returns the exact entity type.
    #[must_use]
    pub const fn entity_type_id(&self) -> EntityTypeId {
        self.0.entity_type_id
    }

    /// Returns every declared non-key field in increasing stable-ID order.
    #[must_use]
    pub fn non_key_fields(&self) -> &[FieldId] {
        &self.0.non_key_fields
    }

    /// Declares the entity's schema-declared secret-classified fields
    /// (ADR-0118). Keep them OUT of `non_key_fields`: discovery classifies
    /// them against the grant's dedicated secret naming instead of the
    /// ordinary visibility list.
    pub fn with_secret_classified_fields(
        mut self,
        secret_fields: Vec<FieldId>,
    ) -> Result<Self, OperationRequestError> {
        self.0.set_secret_fields(secret_fields)?;
        Ok(self)
    }

    /// Returns the declared secret-classified fields in increasing order.
    #[must_use]
    pub fn secret_fields(&self) -> &[FieldId] {
        &self.0.secret_fields
    }
}

impl fmt::Debug for EntitySchemaCandidate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EntitySchemaCandidate([REDACTED])")
    }
}

/// One SPEC POC fixed MCP tool considered for policy-filtered discovery.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum FixedToolCandidate {
    /// `riffdb_contract_validate`.
    ValidateContract,
    /// `riffdb_contract_get_active`.
    GetActiveContract,
    /// `riffdb_contract_explain_command`.
    ExplainCommand,
    /// `riffdb_contract_deploy`.
    DeployContract,
    /// `riffdb_command_get_outcome`.
    ResolveCommandOutcome,
    /// `riffdb_entity_get`.
    GetEntity,
    /// `riffdb_entity_scan_index`.
    ScanIndex,
    /// `riffdb_commit_get`.
    GetCommit,
    /// `riffdb_commit_scan`.
    ScanCommits,
    /// `riffdb_provenance_trace`.
    TraceProvenance,
    /// `riffdb_projection_query`.
    QueryProjection,
    /// `riffdb_projection_status`.
    GetProjectionStatus,
    /// `riffdb_outbox_list_pending`.
    ListPendingOutboxDeliveries,
    /// `riffdb_server_health`.
    GetHealth,
    /// `riffdb_contract_describe`.
    DescribeContract,
    /// `riffdb_query_check`.
    CheckQuery,
    /// `riffdb_query_explain`.
    ExplainQuery,
    /// `riffdb.query`.
    ExecuteQuery,
    /// `riffdb_command_run`.
    RunCommand,
    /// `riffdb_event_next`.
    EventNext,
    /// `riffdb_event_ack`.
    EventAck,
    /// `riffdb_event_nack`.
    EventNack,
    /// `riffdb_event_seek`.
    EventSeek,
    /// `riffdb_event_status`.
    EventStatus,
    /// `riffdb_query_watch`.
    QueryWatch,
    /// `riffdb_contextual_next`.
    ContextualNext,
    /// `riffdb_contextual_ack`.
    ContextualAck,
    /// `riffdb_contextual_nack`.
    ContextualNack,
    /// `riffdb_contextual_status`.
    ContextualStatus,
    /// `riffdb_contextual_react`.
    ContextualReact,
    /// `riffdb_vector_inspect`.
    InspectVectorState,
}

impl FixedToolCandidate {
    /// The exact SPEC POC fixed-tool inventory in stable presentation order.
    pub const ALL: [Self; 31] = [
        Self::ValidateContract,
        Self::GetActiveContract,
        Self::ExplainCommand,
        Self::DeployContract,
        Self::ResolveCommandOutcome,
        Self::GetEntity,
        Self::ScanIndex,
        Self::GetCommit,
        Self::ScanCommits,
        Self::TraceProvenance,
        Self::QueryProjection,
        Self::GetProjectionStatus,
        Self::ListPendingOutboxDeliveries,
        Self::GetHealth,
        Self::DescribeContract,
        Self::CheckQuery,
        Self::ExplainQuery,
        Self::ExecuteQuery,
        Self::RunCommand,
        Self::EventNext,
        Self::EventAck,
        Self::EventNack,
        Self::EventSeek,
        Self::EventStatus,
        Self::QueryWatch,
        Self::ContextualNext,
        Self::ContextualAck,
        Self::ContextualNack,
        Self::ContextualStatus,
        Self::ContextualReact,
        Self::InspectVectorState,
    ];
}

/// One compiled command considered for tool discovery.
#[derive(Clone, Eq, PartialEq)]
pub struct CommandToolCandidate {
    lineage: ContractLineage,
    command_id: CommandId,
}

impl CommandToolCandidate {
    /// Constructs one exact lineage-scoped command candidate.
    #[must_use]
    pub const fn new(lineage: ContractLineage, command_id: CommandId) -> Self {
        Self {
            lineage,
            command_id,
        }
    }

    /// Returns the exact candidate lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Returns the exact candidate command identity.
    #[must_use]
    pub const fn command_id(&self) -> CommandId {
        self.command_id
    }
}

impl fmt::Debug for CommandToolCandidate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandToolCandidate([REDACTED])")
    }
}

/// One deployed named query considered for application-tool discovery.
#[derive(Clone, Eq, PartialEq)]
pub struct NamedQueryToolCandidate {
    lineage: ContractLineage,
    module_hash: QueryModuleHash,
    query_name: QueryOperationName,
}

impl NamedQueryToolCandidate {
    /// Constructs one exact lineage-, module-, and query-scoped candidate.
    #[must_use]
    pub const fn new(
        lineage: ContractLineage,
        module_hash: QueryModuleHash,
        query_name: QueryOperationName,
    ) -> Self {
        Self {
            lineage,
            module_hash,
            query_name,
        }
    }

    /// Returns the exact candidate lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Returns the exact deployed module identity.
    #[must_use]
    pub const fn module_hash(&self) -> QueryModuleHash {
        self.module_hash
    }

    /// Returns the exact named-query identity.
    #[must_use]
    pub const fn query_name(&self) -> &QueryOperationName {
        &self.query_name
    }
}

impl fmt::Debug for NamedQueryToolCandidate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NamedQueryToolCandidate([REDACTED])")
    }
}

/// One deployed named query and its complete compiler-derived catalog obligations.
#[derive(Clone, Eq, PartialEq)]
pub struct ApplicationCatalogQueryCandidate {
    operation: NamedQueryToolCandidate,
    accesses: Vec<ApplicationQueryAccessRequirement>,
}

impl ApplicationCatalogQueryCandidate {
    /// Binds one exact operation to every field/row obligation that may be
    /// disclosed through its catalog symbols.
    pub fn new(
        operation: NamedQueryToolCandidate,
        accesses: Vec<ApplicationQueryAccessRequirement>,
    ) -> Result<Self, OperationRequestError> {
        if accesses.is_empty() || accesses.len() > 64 {
            return Err(OperationRequestError::TooManyQueryAccesses);
        }
        Ok(Self {
            operation,
            accesses,
        })
    }

    /// Exact named operation candidate.
    #[must_use]
    pub const fn operation(&self) -> &NamedQueryToolCandidate {
        &self.operation
    }

    /// Complete compiler-derived field and row obligations.
    #[must_use]
    pub fn accesses(&self) -> &[ApplicationQueryAccessRequirement] {
        &self.accesses
    }
}

impl fmt::Debug for ApplicationCatalogQueryCandidate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ApplicationCatalogQueryCandidate([REDACTED])")
    }
}

/// Safe failure to construct checked field-selection facts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperationRequestError {
    /// The same stable field ID was supplied more than once.
    DuplicateField,
    /// The field selection exceeds the capability hard bound.
    TooManyFields,
    /// A projection selector exceeds the checked foundational component bound.
    TooManyProjectionComponents,
    /// A projection selector is not a bounded canonical scalar prefix.
    InvalidProjectionSelector,
    /// An application query contains too many independently authorized accesses.
    TooManyQueryAccesses,
    /// The named permission and compiler-derived target name different contracts.
    ApplicationQueryContractMismatch,
    /// A secret-classification declaration was attached to an operation kind
    /// that carries no field request.
    UnsupportedOperation,
}

impl fmt::Display for OperationRequestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::DuplicateField => "operation field selection contains a duplicate",
            Self::TooManyFields => "operation field selection exceeds the hard limit",
            Self::TooManyProjectionComponents => {
                "projection selector exceeds the hard component limit"
            }
            Self::InvalidProjectionSelector => {
                "projection selector is not a bounded canonical prefix"
            }
            Self::TooManyQueryAccesses => "application query access set exceeds the hard limit",
            Self::ApplicationQueryContractMismatch => {
                "application query permission and target contracts do not match"
            }
            Self::UnsupportedOperation => {
                "secret classification applies only to entity reads and index scans"
            }
        })
    }
}

impl Error for OperationRequestError {}

#[derive(Clone, Eq, PartialEq)]
struct FieldRequest {
    lineage: ContractLineage,
    entity_type_id: EntityTypeId,
    non_key_fields: Vec<FieldId>,
    /// Schema-declared secret-classified fields for the target entity
    /// (ADR-0118), supplied by the service from the compiled bundle. The
    /// authorizer denies requested secrets absent explicit secret visibility
    /// and derives reveal authority only from the grant's secret naming.
    secret_fields: Vec<FieldId>,
}

impl FieldRequest {
    fn new(
        lineage: ContractLineage,
        entity_type_id: EntityTypeId,
        mut non_key_fields: Vec<FieldId>,
    ) -> Result<Self, OperationRequestError> {
        if non_key_fields.len() > MAX_CAPABILITY_FIELD_VISIBILITY {
            return Err(OperationRequestError::TooManyFields);
        }
        non_key_fields.sort_unstable();
        if non_key_fields.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(OperationRequestError::DuplicateField);
        }
        Ok(Self {
            lineage,
            entity_type_id,
            non_key_fields,
            secret_fields: Vec::new(),
        })
    }

    fn set_secret_fields(
        &mut self,
        mut secret_fields: Vec<FieldId>,
    ) -> Result<(), OperationRequestError> {
        if secret_fields.len() > MAX_CAPABILITY_FIELD_VISIBILITY {
            return Err(OperationRequestError::TooManyFields);
        }
        secret_fields.sort_unstable();
        if secret_fields.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(OperationRequestError::DuplicateField);
        }
        self.secret_fields = secret_fields;
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq)]
struct ExactDataScope {
    tenant_scope: OperationTenantScope,
    partition: ScopedPartitionV1,
}

#[derive(Clone, Eq, PartialEq)]
struct QueryDataScope {
    tenant_scope: OperationTenantScope,
    partitions: Vec<ScopedPartitionV1>,
}

/// One compiler-derived storage requirement retained inside an application-query proof.
#[derive(Clone, Eq, PartialEq)]
pub struct ApplicationQueryAccessRequirement {
    entity_type_id: EntityTypeId,
    index_id: Option<IndexId>,
    non_key_fields: Vec<FieldId>,
    maximum_rows: NonZeroU16,
    maximum_partitions: NonZeroU16,
    /// Secret-classified fields this access PROJECTS into results
    /// (ADR-0118). Predicate-only secret use is deliberately excluded: the
    /// value is compared, never returned, so it needs no read visibility.
    projected_secret_fields: Vec<FieldId>,
}

impl ApplicationQueryAccessRequirement {
    /// Constructs one canonical bounded access requirement.
    pub fn new(
        entity_type_id: EntityTypeId,
        index_id: Option<IndexId>,
        mut non_key_fields: Vec<FieldId>,
        maximum_rows: NonZeroU16,
    ) -> Result<Self, OperationRequestError> {
        if non_key_fields.len() > MAX_CAPABILITY_FIELD_VISIBILITY {
            return Err(OperationRequestError::TooManyFields);
        }
        non_key_fields.sort_unstable();
        if non_key_fields.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(OperationRequestError::DuplicateField);
        }
        Ok(Self {
            entity_type_id,
            index_id,
            non_key_fields,
            maximum_rows,
            maximum_partitions: NonZeroU16::MIN,
            projected_secret_fields: Vec::new(),
        })
    }

    /// Constructs one partition-set access with independent per-partition rows.
    #[doc(hidden)]
    pub fn new_partition_set(
        entity_type_id: EntityTypeId,
        index_id: Option<IndexId>,
        non_key_fields: Vec<FieldId>,
        maximum_rows: NonZeroU16,
        maximum_partitions: NonZeroU16,
    ) -> Result<Self, OperationRequestError> {
        let mut access = Self::new(entity_type_id, index_id, non_key_fields, maximum_rows)?;
        access.maximum_partitions = maximum_partitions;
        Ok(access)
    }

    /// Declares which secret-classified fields this access projects into
    /// results (ADR-0118). Each must require explicit secret visibility.
    pub fn with_projected_secret_fields(
        mut self,
        mut projected_secret_fields: Vec<FieldId>,
    ) -> Result<Self, OperationRequestError> {
        if projected_secret_fields.len() > MAX_CAPABILITY_FIELD_VISIBILITY {
            return Err(OperationRequestError::TooManyFields);
        }
        projected_secret_fields.sort_unstable();
        if projected_secret_fields
            .windows(2)
            .any(|pair| pair[0] == pair[1])
        {
            return Err(OperationRequestError::DuplicateField);
        }
        self.projected_secret_fields = projected_secret_fields;
        Ok(self)
    }

    /// Secret-classified fields this access projects, in increasing order.
    #[must_use]
    pub fn projected_secret_fields(&self) -> &[FieldId] {
        &self.projected_secret_fields
    }

    /// Returns the compiler-resolved entity identity.
    #[must_use]
    pub const fn entity_type_id(&self) -> EntityTypeId {
        self.entity_type_id
    }

    /// Returns the compiler-selected index, when this is an index access.
    #[must_use]
    pub const fn index_id(&self) -> Option<IndexId> {
        self.index_id
    }

    /// Returns every non-key field the plan may observe or return.
    #[must_use]
    pub fn non_key_fields(&self) -> &[FieldId] {
        &self.non_key_fields
    }

    /// Returns the plan's hard maximum row count for this access.
    #[must_use]
    pub const fn maximum_rows(&self) -> NonZeroU16 {
        self.maximum_rows
    }

    /// Maximum compiler-declared selected partitions for this access.
    #[must_use]
    pub const fn maximum_partitions(&self) -> NonZeroU16 {
        self.maximum_partitions
    }
}

impl fmt::Debug for ApplicationQueryAccessRequirement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ApplicationQueryAccessRequirement([REDACTED])")
    }
}

/// Complete compiler-derived target for one authorized application-query execution.
#[derive(Clone, Eq, PartialEq)]
pub struct ApplicationQueryTarget {
    lineage: ContractLineage,
    version: ContractVersion,
    bundle_hash: ContractBundleHash,
    plan_hash: QueryPlanHash,
    ingress: ServiceIngressKindV1,
    scope: QueryDataScope,
    accesses: Vec<ApplicationQueryAccessRequirement>,
    cost: QueryCostVectorV1,
    bounded_candidate_sources: bool,
    partition_set_authority: bool,
}

impl ApplicationQueryTarget {
    /// Constructs a complete bounded target. Empty query plans are rejected.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        plan_hash: QueryPlanHash,
        ingress: ServiceIngressKindV1,
        tenant_scope: OperationTenantScope,
        partition: PartitionKey,
        accesses: Vec<ApplicationQueryAccessRequirement>,
        cost: QueryCostVectorV1,
    ) -> Result<Self, OperationRequestError> {
        if accesses.is_empty()
            || accesses.len() > 64
            || cost.access_steps() != accesses.len() as u64
        {
            return Err(OperationRequestError::TooManyQueryAccesses);
        }
        let scope = QueryDataScope::new(tenant_scope, lineage.clone(), vec![partition])?;
        Ok(Self {
            lineage,
            version,
            bundle_hash,
            plan_hash,
            ingress,
            scope,
            accesses,
            cost,
            bounded_candidate_sources: false,
            partition_set_authority: false,
        })
    }

    /// Constructs a query target over one canonical explicit finite route set.
    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    pub fn new_partition_set(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        plan_hash: QueryPlanHash,
        ingress: ServiceIngressKindV1,
        tenant_scope: OperationTenantScope,
        partitions: Vec<PartitionKey>,
        accesses: Vec<ApplicationQueryAccessRequirement>,
        cost: QueryCostVectorV1,
    ) -> Result<Self, OperationRequestError> {
        if accesses.is_empty()
            || accesses.len() > 64
            || cost.access_steps() != accesses.len() as u64
        {
            return Err(OperationRequestError::TooManyQueryAccesses);
        }
        let scope = QueryDataScope::new(tenant_scope, lineage.clone(), partitions)?;
        Ok(Self {
            lineage,
            version,
            bundle_hash,
            plan_hash,
            ingress,
            scope,
            accesses,
            cost,
            bounded_candidate_sources: false,
            partition_set_authority: true,
        })
    }

    /// Marks a compiler-proved candidate pipeline whose independent index
    /// sources each use the grant's per-access scan ceiling. The service sets
    /// this only from sealed candidate IR; callers cannot select the shape.
    #[doc(hidden)]
    #[must_use]
    pub fn with_bounded_candidate_sources(mut self) -> Self {
        self.bounded_candidate_sources = true;
        self
    }

    /// Marks a compiler-proved `PartitionSetIndex` query over an exact partition route.
    #[doc(hidden)]
    #[must_use]
    pub fn with_partition_set_authority(mut self) -> Self {
        self.partition_set_authority = true;
        self
    }

    /// Exact contract lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Exact contract version.
    #[must_use]
    pub const fn version(&self) -> ContractVersion {
        self.version
    }

    /// Exact contract bundle identity.
    #[must_use]
    pub const fn bundle_hash(&self) -> ContractBundleHash {
        self.bundle_hash
    }

    /// Exact compiler plan identity.
    #[must_use]
    pub const fn plan_hash(&self) -> QueryPlanHash {
        self.plan_hash
    }

    /// Exact API-neutral ingress classification.
    #[must_use]
    pub const fn ingress(&self) -> ServiceIngressKindV1 {
        self.ingress
    }

    /// Exact routed partition.
    #[must_use]
    pub fn partition(&self) -> Option<&ScopedPartitionV1> {
        let [partition] = self.scope.partitions.as_slice() else {
            return None;
        };
        Some(partition)
    }

    /// Canonically ordered complete submitted route set.
    #[must_use]
    pub fn partitions(&self) -> &[ScopedPartitionV1] {
        &self.scope.partitions
    }

    /// Exact compiler-declared tenant scope.
    #[doc(hidden)]
    #[must_use]
    pub const fn tenant_scope(&self) -> &TenantScope {
        self.scope.tenant_scope.tenant_scope()
    }

    /// Complete ordered compiler access requirements.
    #[must_use]
    pub fn accesses(&self) -> &[ApplicationQueryAccessRequirement] {
        &self.accesses
    }

    /// Complete compiler-derived whole-request cost.
    #[must_use]
    pub const fn cost(&self) -> QueryCostVectorV1 {
        self.cost
    }

    /// Whether scan authority is the checked sum of independent candidate
    /// source ceilings rather than the ordinary whole-request row ceiling.
    #[doc(hidden)]
    #[must_use]
    pub const fn has_bounded_candidate_sources(&self) -> bool {
        self.bounded_candidate_sources
    }

    /// Whether this exact target uses ADR-0175 finite partition-set authority.
    #[doc(hidden)]
    #[must_use]
    pub fn has_partition_set(&self) -> bool {
        self.partition_set_authority
            || self
                .accesses
                .iter()
                .any(|access| access.maximum_partitions().get() > 1)
    }
}

impl fmt::Debug for ApplicationQueryTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ApplicationQueryTarget([REDACTED])")
    }
}

/// Complete policy identity for one exact durable event consumer operation.
#[derive(Clone, Eq, PartialEq)]
pub struct EventConsumerOperationTarget {
    lineage: ContractLineage,
    version: ContractVersion,
    bundle_hash: ContractBundleHash,
    module_hash: ReactiveModuleHash,
    operation_name: ReactiveOperationName,
    parameter_hash: QueryParameterHash,
    consumer_name: EventConsumerName,
    scope: ExactDataScope,
}

impl EventConsumerOperationTarget {
    /// Constructs one exact consumer target and its checked data scope.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        module_hash: ReactiveModuleHash,
        operation_name: ReactiveOperationName,
        parameter_hash: QueryParameterHash,
        consumer_name: EventConsumerName,
        tenant_scope: OperationTenantScope,
        partition: PartitionKey,
    ) -> Self {
        let scope = ExactDataScope::new(tenant_scope, lineage.clone(), partition);
        Self {
            lineage,
            version,
            bundle_hash,
            module_hash,
            operation_name,
            parameter_hash,
            consumer_name,
            scope,
        }
    }

    /// Borrows the exact contract lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Returns the exact contract version.
    #[must_use]
    pub const fn version(&self) -> ContractVersion {
        self.version
    }

    /// Returns the exact contract artifact identity.
    #[must_use]
    pub const fn bundle_hash(&self) -> ContractBundleHash {
        self.bundle_hash
    }

    /// Returns the immutable reactive module identity.
    #[must_use]
    pub const fn module_hash(&self) -> ReactiveModuleHash {
        self.module_hash
    }

    /// Borrows the exact symbolic operation name.
    #[must_use]
    pub const fn operation_name(&self) -> &ReactiveOperationName {
        &self.operation_name
    }

    /// Returns the canonical parameter identity.
    #[must_use]
    pub const fn parameter_hash(&self) -> QueryParameterHash {
        self.parameter_hash
    }

    /// Borrows the bounded application-selected consumer name.
    #[must_use]
    pub const fn consumer_name(&self) -> &EventConsumerName {
        &self.consumer_name
    }

    /// Borrows the exact routed partition.
    #[must_use]
    pub const fn partition(&self) -> &ScopedPartitionV1 {
        &self.scope.partition
    }
}

impl fmt::Debug for EventConsumerOperationTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EventConsumerOperationTarget([REDACTED])")
    }
}

impl ExactDataScope {
    fn new(
        tenant_scope: OperationTenantScope,
        lineage: ContractLineage,
        partition: PartitionKey,
    ) -> Self {
        Self {
            tenant_scope,
            partition: ScopedPartitionV1::new(lineage, partition),
        }
    }
}

impl QueryDataScope {
    fn new(
        tenant_scope: OperationTenantScope,
        lineage: ContractLineage,
        partitions: Vec<PartitionKey>,
    ) -> Result<Self, OperationRequestError> {
        if partitions.len() > usize::from(u16::MAX) {
            return Err(OperationRequestError::TooManyQueryAccesses);
        }
        let mut partitions = partitions
            .into_iter()
            .map(|partition| ScopedPartitionV1::new(lineage.clone(), partition))
            .collect::<Vec<_>>();
        partitions.sort_by_key(ScopedPartitionV1::canonical_key);
        if partitions
            .windows(2)
            .any(|pair| pair[0].canonical_key() == pair[1].canonical_key())
        {
            return Err(OperationRequestError::TooManyQueryAccesses);
        }
        Ok(Self {
            tenant_scope,
            partitions,
        })
    }
}

#[derive(Clone, Eq, PartialEq)]
enum OperationKind {
    ValidateContract,
    ExplainCommand {
        lineage: ContractLineage,
        version: ContractVersion,
        command_id: CommandId,
    },
    DeployContract {
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        expected_active_version: Option<ContractVersion>,
    },
    GetActiveContract,
    GetContractVersion {
        lineage: ContractLineage,
        version: ContractVersion,
    },
    ExecuteCommand {
        lineage: ContractLineage,
        version: ContractVersion,
        command_id: CommandId,
        class: CommandExecutionClass,
        scope: ExactDataScope,
    },
    ResolveCommandOutcomePreLookup {
        lineage: ContractLineage,
        command_id: CommandId,
        tenant_scope: OperationTenantScope,
        recovery: bool,
    },
    ExecuteSaga {
        lineage: ContractLineage,
        saga_name: riffdb_types::SagaName,
        tenant_scope: OperationTenantScope,
    },
    ResolveCommandOutcome {
        lineage: ContractLineage,
        version: ContractVersion,
        command_id: CommandId,
        owner_principal_id: ActorId,
        owner_tenant_scope: TenantScope,
        scope: ExactDataScope,
        recovery: bool,
    },
    GetEntity {
        lineage: ContractLineage,
        version: ContractVersion,
        entity_type_id: EntityTypeId,
        scope: ExactDataScope,
        fields: FieldRequest,
    },
    ScanIndex {
        lineage: ContractLineage,
        version: ContractVersion,
        index_id: IndexId,
        tenant_scope: OperationTenantScope,
        fields: FieldRequest,
        requested_rows: NonZeroU16,
    },
    QueryProjection {
        version: ContractVersion,
        identity: ProjectionIdentity,
        leading_components: Vec<CanonicalValue>,
        tenant_scope: OperationTenantScope,
        requested_rows: NonZeroU16,
    },
    GetProjectionStatus {
        lineage: ContractLineage,
        version: ContractVersion,
        projection_id: ProjectionId,
    },
    GetCommit {
        sequence: CommitSequence,
    },
    ScanCommits {
        requested_rows: NonZeroU16,
    },
    SubscribeToCommits,
    TraceProvenance {
        selector: ProvenanceSelector,
    },
    GetHealth,
    GetStatistics,
    /// `ADR-0379` decision 11: the operator acknowledgement of a retired
    /// promotion's lost external receipt. It names no target: the store's own
    /// retired promotion is the only one it can bind.
    AcknowledgePromotionReceiptLoss,
    /// `ADR-0387` decision 12: the control plane's applied membership.
    GetClusterStatus,
    /// `ADR-0387` decisions 8 and 12: one membership or policy change. It
    /// names members by node id; the control log records them.
    ChangeCluster,
    CreateCapability {
        target: CapabilityCreateTargetFacts,
    },
    RevokeCapability {
        target: CapabilityRevokeTargetFacts,
        reason: RevocationReasonCodeV1,
    },
    RevokeAbsentCapability {
        target: AbsentCapabilityRevokeTargetFacts,
        reason: RevocationReasonCodeV1,
    },
    ListPendingOutboxDeliveries {
        requested_rows: NonZeroU16,
    },
    DiscoverCommandTools,
    DiscoverResources,
    GetReactiveWakeup,
    DescribeContract,
    CheckAdHocQuery,
    ExplainAdHocQuery,
    ExecuteAdHocQuery {
        target: ApplicationQueryTarget,
    },
    ExecuteProjectedQuery {
        target: ApplicationQueryTarget,
    },
    ExplainNamedQuery {
        lineage: ContractLineage,
        module_hash: QueryModuleHash,
        query_name: QueryOperationName,
    },
    ExecuteNamedQuery {
        lineage: ContractLineage,
        module_hash: QueryModuleHash,
        query_name: QueryOperationName,
        target: ApplicationQueryTarget,
    },
    DeployQueryModule {
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    },
    DeployReactiveModule {
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    },
    ConsumeEventStream {
        target: EventConsumerOperationTarget,
        requested_rows: NonZeroU16,
    },
    AcknowledgeEventStream {
        target: EventConsumerOperationTarget,
    },
    NegativeAcknowledgeEventStream {
        target: EventConsumerOperationTarget,
    },
    SeekEventStreamConsumer {
        target: EventConsumerOperationTarget,
    },
    RetireEventStreamConsumer {
        target: EventConsumerOperationTarget,
    },
    GetEventStreamConsumerStatus {
        target: EventConsumerOperationTarget,
    },
    WatchNamedQuery {
        lineage: ContractLineage,
        module_hash: ReactiveModuleHash,
        operation_name: ReactiveOperationName,
        target: ApplicationQueryTarget,
    },
    ConsumeContextualSubscription {
        target: EventConsumerOperationTarget,
        requested_rows: NonZeroU16,
    },
    AcknowledgeContextualSubscription {
        target: EventConsumerOperationTarget,
    },
    NegativeAcknowledgeContextualSubscription {
        target: EventConsumerOperationTarget,
    },
    GetContextualSubscriptionStatus {
        target: EventConsumerOperationTarget,
    },
    ExecuteContextualReaction {
        target: EventConsumerOperationTarget,
    },
    DescribeEvent {
        lineage: ContractLineage,
        version: ContractVersion,
    },
    ReplayEvents {
        lineage: ContractLineage,
        version: ContractVersion,
        requested_rows: NonZeroU16,
    },
    TailEvents {
        lineage: ContractLineage,
        version: ContractVersion,
        requested_rows: NonZeroU16,
    },
    StartApplicationInstallation {
        lineage: ContractLineage,
    },
    GetApplicationInstallation {
        lineage: ContractLineage,
    },
    InspectVectorState {
        lineage: ContractLineage,
        entity_type_id: EntityTypeId,
        field_id: FieldId,
        scope: ExactDataScope,
        requested_rows: NonZeroU16,
        counts_requested: bool,
    },
}

/// Checked policy facts for exactly one closed application-service operation.
#[derive(Clone, Eq, PartialEq)]
pub struct OperationRequest(OperationKind);

impl OperationRequest {
    /// Constructs a contract-validation request.
    #[must_use]
    pub const fn validate_contract() -> Self {
        Self(OperationKind::ValidateContract)
    }

    /// Constructs an exact command-explanation request.
    #[must_use]
    pub const fn explain_command(
        lineage: ContractLineage,
        version: ContractVersion,
        command_id: CommandId,
    ) -> Self {
        Self(OperationKind::ExplainCommand {
            lineage,
            version,
            command_id,
        })
    }

    /// Constructs an exact contract-deployment request.
    #[must_use]
    pub const fn deploy_contract(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        expected_active_version: Option<ContractVersion>,
    ) -> Self {
        Self(OperationKind::DeployContract {
            lineage,
            version,
            bundle_hash,
            expected_active_version,
        })
    }

    /// Constructs an active-contract metadata request.
    #[must_use]
    pub const fn get_active_contract() -> Self {
        Self(OperationKind::GetActiveContract)
    }

    /// Constructs an exact historical-contract request.
    #[must_use]
    pub const fn get_contract_version(lineage: ContractLineage, version: ContractVersion) -> Self {
        Self(OperationKind::GetContractVersion { lineage, version })
    }

    /// Constructs a classified exact command invocation.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn execute_command(
        lineage: ContractLineage,
        version: ContractVersion,
        command_id: CommandId,
        class: CommandExecutionClass,
        partition: PartitionKey,
    ) -> Self {
        let scope = ExactDataScope::new(
            OperationTenantScope::grammar_v1_global(),
            lineage.clone(),
            partition,
        );
        Self(OperationKind::ExecuteCommand {
            lineage,
            version,
            command_id,
            class,
            scope,
        })
    }

    /// Constructs the authorization request required before outcome lookup.
    ///
    /// An allow decision for this request permits only the bounded internal
    /// lookup. A present outcome must be authorized again with
    /// [`Self::resolve_command_outcome`] and every exact stored fact before any
    /// protected result is returned.
    #[must_use]
    pub const fn resolve_command_outcome_pre_lookup(
        lineage: ContractLineage,
        command_id: CommandId,
    ) -> Self {
        Self(OperationKind::ResolveCommandOutcomePreLookup {
            lineage,
            command_id,
            tenant_scope: OperationTenantScope::grammar_v1_global(),
            recovery: false,
        })
    }

    /// Constructs a saga admission/inspection authorization request requiring
    /// `ExecuteSaga(lineage, saga_name)` without requiring direct `InvokeCommand`
    /// on the saga's internal execution-role commands.
    #[must_use]
    pub const fn execute_saga(lineage: ContractLineage, saga_name: riffdb_types::SagaName) -> Self {
        Self(OperationKind::ExecuteSaga {
            lineage,
            saga_name,
            tenant_scope: OperationTenantScope::grammar_v1_global(),
        })
    }

    /// Constructs an exact historical outcome-resolution request.
    #[must_use]
    pub fn resolve_command_outcome(
        lineage: ContractLineage,
        version: ContractVersion,
        command_id: CommandId,
        owner_principal_id: ActorId,
        owner_tenant_scope: TenantScope,
        partition: PartitionKey,
    ) -> Self {
        let scope = ExactDataScope::new(
            OperationTenantScope::grammar_v1_global(),
            lineage.clone(),
            partition,
        );
        Self(OperationKind::ResolveCommandOutcome {
            lineage,
            version,
            command_id,
            owner_principal_id,
            owner_tenant_scope,
            scope,
            recovery: false,
        })
    }

    /// Marks an outcome authorization request as belonging to an input-bound
    /// recovery. The permission and the stored facts it checks are unchanged;
    /// only the audited service operation becomes `RecoverCommandOutcome`.
    #[must_use]
    pub fn for_recovery(self) -> Self {
        match self.0 {
            OperationKind::ResolveCommandOutcomePreLookup {
                lineage,
                command_id,
                tenant_scope,
                ..
            } => Self(OperationKind::ResolveCommandOutcomePreLookup {
                lineage,
                command_id,
                tenant_scope,
                recovery: true,
            }),
            OperationKind::ResolveCommandOutcome {
                lineage,
                version,
                command_id,
                owner_principal_id,
                owner_tenant_scope,
                scope,
                ..
            } => Self(OperationKind::ResolveCommandOutcome {
                lineage,
                version,
                command_id,
                owner_principal_id,
                owner_tenant_scope,
                scope,
                recovery: true,
            }),
            other => Self(other),
        }
    }

    /// Constructs an exact entity read with requested non-key fields.
    #[allow(clippy::too_many_arguments)]
    pub fn get_entity(
        lineage: ContractLineage,
        version: ContractVersion,
        entity_type_id: EntityTypeId,
        tenant_scope: OperationTenantScope,
        partition: PartitionKey,
        non_key_fields: Vec<FieldId>,
    ) -> Result<Self, OperationRequestError> {
        let scope = ExactDataScope::new(tenant_scope, lineage.clone(), partition);
        let fields = FieldRequest::new(lineage.clone(), entity_type_id, non_key_fields)?;
        Ok(Self(OperationKind::GetEntity {
            lineage,
            version,
            entity_type_id,
            scope,
            fields,
        }))
    }

    /// Constructs an index scan and its exact returned entity-field request.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_index(
        lineage: ContractLineage,
        version: ContractVersion,
        index_id: IndexId,
        result_entity_type_id: EntityTypeId,
        tenant_scope: OperationTenantScope,
        non_key_fields: Vec<FieldId>,
        requested_rows: NonZeroU16,
    ) -> Result<Self, OperationRequestError> {
        let fields = FieldRequest::new(lineage.clone(), result_entity_type_id, non_key_fields)?;
        Ok(Self(OperationKind::ScanIndex {
            lineage,
            version,
            index_id,
            tenant_scope,
            fields,
            requested_rows,
        }))
    }

    /// Constructs a bounded projection query.
    pub fn query_projection(
        version: ContractVersion,
        identity: ProjectionIdentity,
        leading_components: Vec<CanonicalValue>,
        requested_rows: NonZeroU16,
    ) -> Result<Self, OperationRequestError> {
        if leading_components.len() > MAX_PROJECTION_GROUP_COMPONENTS {
            return Err(OperationRequestError::TooManyProjectionComponents);
        }
        let mut selector =
            ProjectionGroupPrefixBuilder::new(identity.clone(), ProjectionGeneration::first());
        for component in leading_components {
            selector
                .push_component(component)
                .map_err(|_| OperationRequestError::InvalidProjectionSelector)?;
        }
        // Generation one is used only to reuse the foundational prefix bound
        // validator. No generation is retained as an authorization fact.
        let leading_components = selector.finish().components().to_vec();
        Ok(Self(OperationKind::QueryProjection {
            version,
            identity,
            leading_components,
            tenant_scope: OperationTenantScope::global_only(),
            requested_rows,
        }))
    }

    /// Constructs an exact projection-status request.
    #[must_use]
    pub const fn get_projection_status(
        lineage: ContractLineage,
        version: ContractVersion,
        projection_id: ProjectionId,
    ) -> Self {
        Self(OperationKind::GetProjectionStatus {
            lineage,
            version,
            projection_id,
        })
    }

    /// Constructs a single-commit request.
    #[must_use]
    pub const fn get_commit(sequence: CommitSequence) -> Self {
        Self(OperationKind::GetCommit { sequence })
    }

    /// Constructs a bounded commit scan.
    #[must_use]
    pub const fn scan_commits(requested_rows: NonZeroU16) -> Self {
        Self(OperationKind::ScanCommits { requested_rows })
    }

    /// Constructs a commit-subscription establishment request.
    #[must_use]
    pub const fn subscribe_to_commits() -> Self {
        Self(OperationKind::SubscribeToCommits)
    }

    /// Constructs an exact provenance trace request.
    #[must_use]
    pub const fn trace_provenance(selector: ProvenanceSelector) -> Self {
        Self(OperationKind::TraceProvenance { selector })
    }

    /// Constructs a server-health request.
    #[must_use]
    pub const fn get_health() -> Self {
        Self(OperationKind::GetHealth)
    }

    /// Constructs a server-statistics request.
    #[must_use]
    pub const fn get_statistics() -> Self {
        Self(OperationKind::GetStatistics)
    }

    /// Constructs the operator acknowledgement of a retired promotion's lost
    /// external receipt (`ADR-0379` decision 11).
    #[must_use]
    pub const fn acknowledge_promotion_receipt_loss() -> Self {
        Self(OperationKind::AcknowledgePromotionReceiptLoss)
    }

    /// Constructs the read of the control plane's applied membership
    /// (`ADR-0387` decision 12).
    #[must_use]
    pub const fn get_cluster_status() -> Self {
        Self(OperationKind::GetClusterStatus)
    }

    /// Constructs one control-plane membership or policy change (`ADR-0387`
    /// decisions 8 and 12).
    #[must_use]
    pub const fn change_cluster() -> Self {
        Self(OperationKind::ChangeCluster)
    }

    /// Constructs a capability-create authorization request with complete target facts.
    #[must_use]
    pub const fn create_capability(target: CapabilityCreateTargetFacts) -> Self {
        Self(OperationKind::CreateCapability { target })
    }

    /// Constructs a capability-revoke request with complete target facts and reason.
    #[must_use]
    pub const fn revoke_capability(
        target: CapabilityRevokeTargetFacts,
        reason: RevocationReasonCodeV1,
    ) -> Self {
        Self(OperationKind::RevokeCapability { target, reason })
    }

    /// Constructs a capability-revoke request whose exact target is absent.
    #[must_use]
    pub const fn revoke_absent_capability(
        target: AbsentCapabilityRevokeTargetFacts,
        reason: RevocationReasonCodeV1,
    ) -> Self {
        Self(OperationKind::RevokeAbsentCapability { target, reason })
    }

    /// Constructs a bounded outbox-status request.
    #[must_use]
    pub const fn list_pending_outbox_deliveries(requested_rows: NonZeroU16) -> Self {
        Self(OperationKind::ListPendingOutboxDeliveries { requested_rows })
    }

    /// Constructs one command-tool discovery snapshot check.
    #[must_use]
    pub const fn discover_command_tools() -> Self {
        Self(OperationKind::DiscoverCommandTools)
    }

    /// Constructs one resource-discovery snapshot check.
    #[must_use]
    pub const fn discover_resources() -> Self {
        Self(OperationKind::DiscoverResources)
    }

    /// Constructs one opaque reactive-wakeup observation.
    #[must_use]
    pub const fn get_reactive_wakeup() -> Self {
        Self(OperationKind::GetReactiveWakeup)
    }

    /// Constructs one symbolic contract-description request.
    #[must_use]
    pub const fn describe_contract() -> Self {
        Self(OperationKind::DescribeContract)
    }

    /// Constructs one symbolic query-check request.
    #[must_use]
    pub const fn check_ad_hoc_query() -> Self {
        Self(OperationKind::CheckAdHocQuery)
    }

    /// Constructs one symbolic query-explanation request.
    #[must_use]
    pub const fn explain_ad_hoc_query() -> Self {
        Self(OperationKind::ExplainAdHocQuery)
    }

    /// Constructs one symbolic query-execution lifecycle request.
    ///
    /// The shared service additionally authorizes every compiler-derived
    /// entity, field, index, partition, and row requirement before execution
    /// and again before release.
    #[must_use]
    pub const fn execute_ad_hoc_query(target: ApplicationQueryTarget) -> Self {
        Self(OperationKind::ExecuteAdHocQuery { target })
    }

    /// Constructs one projected columnar query-execution request.
    ///
    /// Target synthesis reuses the application-query access requirement shape
    /// (entity, non-key fields, partition, row limit, cost with access_steps==1).
    /// Permission checks reuse the ad-hoc query kind so projected reads remain
    /// principal-scoped without a separate capability permission registry entry.
    #[must_use]
    pub const fn execute_projected_query(target: ApplicationQueryTarget) -> Self {
        Self(OperationKind::ExecuteProjectedQuery { target })
    }

    /// Constructs one exact named-query explanation request.
    #[must_use]
    pub const fn explain_named_query(
        lineage: ContractLineage,
        module_hash: QueryModuleHash,
        query_name: QueryOperationName,
    ) -> Self {
        Self(OperationKind::ExplainNamedQuery {
            lineage,
            module_hash,
            query_name,
        })
    }

    /// Constructs one exact named-query execution request.
    pub fn execute_named_query(
        lineage: ContractLineage,
        module_hash: QueryModuleHash,
        query_name: QueryOperationName,
        target: ApplicationQueryTarget,
    ) -> Result<Self, OperationRequestError> {
        if target.lineage != lineage {
            return Err(OperationRequestError::ApplicationQueryContractMismatch);
        }
        Ok(Self(OperationKind::ExecuteNamedQuery {
            lineage,
            module_hash,
            query_name,
            target,
        }))
    }

    /// Constructs one exact-contract immutable query-module deployment request.
    #[must_use]
    pub const fn deploy_query_module(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    ) -> Self {
        Self(OperationKind::DeployQueryModule {
            lineage,
            version,
            bundle_hash,
        })
    }

    /// Constructs one active symbolic event-description request.
    #[must_use]
    pub const fn describe_event(lineage: ContractLineage, version: ContractVersion) -> Self {
        Self(OperationKind::DescribeEvent { lineage, version })
    }

    /// Constructs one bounded operator event-replay request.
    #[must_use]
    pub const fn replay_events(
        lineage: ContractLineage,
        version: ContractVersion,
        requested_rows: NonZeroU16,
    ) -> Self {
        Self(OperationKind::ReplayEvents {
            lineage,
            version,
            requested_rows,
        })
    }

    /// Constructs one bounded operator event-tail request.
    #[must_use]
    pub const fn tail_events(
        lineage: ContractLineage,
        version: ContractVersion,
        requested_rows: NonZeroU16,
    ) -> Self {
        Self(OperationKind::TailEvents {
            lineage,
            version,
            requested_rows,
        })
    }

    /// Constructs one exact immutable reactive-module deployment request.
    #[must_use]
    pub const fn deploy_reactive_module(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    ) -> Self {
        Self(OperationKind::DeployReactiveModule {
            lineage,
            version,
            bundle_hash,
        })
    }

    /// Constructs one bounded pull or stream-establishment request.
    #[must_use]
    pub const fn consume_event_stream(
        target: EventConsumerOperationTarget,
        requested_rows: NonZeroU16,
    ) -> Self {
        Self(OperationKind::ConsumeEventStream {
            target,
            requested_rows,
        })
    }

    /// Constructs one exact acknowledgement request.
    #[must_use]
    pub const fn acknowledge_event_stream(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::AcknowledgeEventStream { target })
    }

    /// Constructs one exact negative-acknowledgement request.
    #[must_use]
    pub const fn negative_acknowledge_event_stream(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::NegativeAcknowledgeEventStream { target })
    }

    /// Constructs one authorized consumer seek request.
    #[must_use]
    pub const fn seek_event_stream_consumer(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::SeekEventStreamConsumer { target })
    }

    /// Constructs one authorized consumer retirement request.
    #[must_use]
    pub const fn retire_event_stream_consumer(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::RetireEventStreamConsumer { target })
    }

    /// Constructs one exact consumer status request.
    #[must_use]
    pub const fn get_event_stream_consumer_status(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::GetEventStreamConsumerStatus { target })
    }

    /// Constructs one exact live named-query watch request.
    pub fn watch_named_query(
        lineage: ContractLineage,
        module_hash: ReactiveModuleHash,
        operation_name: ReactiveOperationName,
        target: ApplicationQueryTarget,
    ) -> Result<Self, OperationRequestError> {
        if target.lineage != lineage {
            return Err(OperationRequestError::ApplicationQueryContractMismatch);
        }
        Ok(Self(OperationKind::WatchNamedQuery {
            lineage,
            module_hash,
            operation_name,
            target,
        }))
    }

    /// Constructs one bounded contextual pull request.
    #[must_use]
    pub const fn consume_contextual_subscription(
        target: EventConsumerOperationTarget,
        requested_rows: NonZeroU16,
    ) -> Self {
        Self(OperationKind::ConsumeContextualSubscription {
            target,
            requested_rows,
        })
    }

    /// Constructs one contextual acknowledgement request.
    #[must_use]
    pub const fn acknowledge_contextual_subscription(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::AcknowledgeContextualSubscription { target })
    }

    /// Constructs one contextual negative acknowledgement request.
    #[must_use]
    pub const fn negative_acknowledge_contextual_subscription(
        target: EventConsumerOperationTarget,
    ) -> Self {
        Self(OperationKind::NegativeAcknowledgeContextualSubscription { target })
    }

    /// Constructs one contextual consumer-status request.
    #[must_use]
    pub const fn get_contextual_subscription_status(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::GetContextualSubscriptionStatus { target })
    }

    /// Constructs one causal-reaction admission request.
    #[must_use]
    pub const fn execute_contextual_reaction(target: EventConsumerOperationTarget) -> Self {
        Self(OperationKind::ExecuteContextualReaction { target })
    }

    /// Constructs one exact application installation start-or-resume request.
    #[must_use]
    pub const fn start_application_installation(lineage: ContractLineage) -> Self {
        Self(OperationKind::StartApplicationInstallation { lineage })
    }

    /// Constructs one exact application installation observation request.
    #[must_use]
    pub const fn get_application_installation(lineage: ContractLineage) -> Self {
        Self(OperationKind::GetApplicationInstallation { lineage })
    }

    /// Constructs one bounded exact production-vector inspection request.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn inspect_vector_state(
        lineage: ContractLineage,
        entity_type_id: EntityTypeId,
        field_id: FieldId,
        tenant_scope: OperationTenantScope,
        partition: PartitionKey,
        requested_rows: NonZeroU16,
        counts_requested: bool,
    ) -> Self {
        let scope = ExactDataScope::new(tenant_scope, lineage.clone(), partition);
        Self(OperationKind::InspectVectorState {
            lineage,
            entity_type_id,
            field_id,
            scope,
            requested_rows,
            counts_requested,
        })
    }

    /// Returns the exact closed service operation.
    #[must_use]
    pub const fn operation(&self) -> ServiceOperationV1 {
        match &self.0 {
            OperationKind::ValidateContract => ServiceOperationV1::ValidateContract,
            OperationKind::ExplainCommand { .. } => ServiceOperationV1::ExplainCommand,
            OperationKind::DeployContract { .. } => ServiceOperationV1::DeployContract,
            OperationKind::GetActiveContract => ServiceOperationV1::GetActiveContract,
            OperationKind::GetContractVersion { .. } => ServiceOperationV1::GetContractVersion,
            OperationKind::ExecuteCommand { .. } | OperationKind::ExecuteSaga { .. } => {
                ServiceOperationV1::ExecuteCommand
            }
            OperationKind::ResolveCommandOutcomePreLookup { recovery, .. }
            | OperationKind::ResolveCommandOutcome { recovery, .. } => {
                if *recovery {
                    ServiceOperationV1::RecoverCommandOutcome
                } else {
                    ServiceOperationV1::ResolveCommandOutcome
                }
            }
            OperationKind::GetEntity { .. } => ServiceOperationV1::GetEntity,
            OperationKind::ScanIndex { .. } => ServiceOperationV1::ScanIndex,
            OperationKind::QueryProjection { .. } => ServiceOperationV1::QueryProjection,
            OperationKind::GetProjectionStatus { .. } => ServiceOperationV1::GetProjectionStatus,
            OperationKind::GetCommit { .. } => ServiceOperationV1::GetCommit,
            OperationKind::ScanCommits { .. } => ServiceOperationV1::ScanCommits,
            OperationKind::SubscribeToCommits => ServiceOperationV1::SubscribeToCommits,
            OperationKind::TraceProvenance { .. } => ServiceOperationV1::TraceProvenance,
            OperationKind::GetHealth => ServiceOperationV1::GetHealth,
            OperationKind::GetStatistics => ServiceOperationV1::GetStatistics,
            OperationKind::AcknowledgePromotionReceiptLoss => {
                ServiceOperationV1::AcknowledgePromotionReceiptLoss
            }
            OperationKind::GetClusterStatus => ServiceOperationV1::GetClusterStatus,
            OperationKind::ChangeCluster => ServiceOperationV1::ChangeCluster,
            OperationKind::CreateCapability { .. } => ServiceOperationV1::CreateCapability,
            OperationKind::RevokeCapability { .. }
            | OperationKind::RevokeAbsentCapability { .. } => ServiceOperationV1::RevokeCapability,
            OperationKind::ListPendingOutboxDeliveries { .. } => {
                ServiceOperationV1::ListPendingOutboxDeliveries
            }
            OperationKind::DiscoverCommandTools => ServiceOperationV1::DiscoverCommandTools,
            OperationKind::DiscoverResources => ServiceOperationV1::DiscoverResources,
            OperationKind::GetReactiveWakeup => ServiceOperationV1::GetReactiveWakeup,
            OperationKind::DescribeContract => ServiceOperationV1::DescribeContract,
            OperationKind::CheckAdHocQuery => ServiceOperationV1::CheckQuery,
            OperationKind::ExplainAdHocQuery | OperationKind::ExplainNamedQuery { .. } => {
                ServiceOperationV1::ExplainQuery
            }
            OperationKind::ExecuteAdHocQuery { .. } | OperationKind::ExecuteNamedQuery { .. } => {
                ServiceOperationV1::ExecuteQuery
            }
            OperationKind::ExecuteProjectedQuery { .. } => {
                ServiceOperationV1::ExecuteProjectedQuery
            }
            OperationKind::DeployQueryModule { .. } => ServiceOperationV1::DeployQueryModule,
            OperationKind::DescribeEvent { .. } => ServiceOperationV1::DescribeEvent,
            OperationKind::ReplayEvents { .. } => ServiceOperationV1::ReplayEvents,
            OperationKind::TailEvents { .. } => ServiceOperationV1::TailEvents,
            OperationKind::DeployReactiveModule { .. } => ServiceOperationV1::DeployReactiveModule,
            OperationKind::ConsumeEventStream { .. } => ServiceOperationV1::ConsumeEventStream,
            OperationKind::AcknowledgeEventStream { .. } => {
                ServiceOperationV1::AcknowledgeEventStream
            }
            OperationKind::NegativeAcknowledgeEventStream { .. } => {
                ServiceOperationV1::NegativeAcknowledgeEventStream
            }
            OperationKind::SeekEventStreamConsumer { .. } => {
                ServiceOperationV1::SeekEventStreamConsumer
            }
            OperationKind::RetireEventStreamConsumer { .. } => {
                ServiceOperationV1::RetireEventStreamConsumer
            }
            OperationKind::GetEventStreamConsumerStatus { .. } => {
                ServiceOperationV1::GetEventStreamConsumerStatus
            }
            OperationKind::WatchNamedQuery { .. } => ServiceOperationV1::WatchNamedQuery,
            OperationKind::ConsumeContextualSubscription { .. } => {
                ServiceOperationV1::ConsumeContextualSubscription
            }
            OperationKind::AcknowledgeContextualSubscription { .. } => {
                ServiceOperationV1::AcknowledgeContextualSubscription
            }
            OperationKind::NegativeAcknowledgeContextualSubscription { .. } => {
                ServiceOperationV1::NegativeAcknowledgeContextualSubscription
            }
            OperationKind::GetContextualSubscriptionStatus { .. } => {
                ServiceOperationV1::GetContextualSubscriptionStatus
            }
            OperationKind::ExecuteContextualReaction { .. } => {
                ServiceOperationV1::ExecuteContextualReaction
            }
            OperationKind::StartApplicationInstallation { .. } => {
                ServiceOperationV1::StartApplicationInstallation
            }
            OperationKind::GetApplicationInstallation { .. } => {
                ServiceOperationV1::GetApplicationInstallation
            }
            OperationKind::InspectVectorState { .. } => ServiceOperationV1::InspectVectorState,
        }
    }

    pub(crate) fn into_catalog_deployment_parts(
        self,
    ) -> Option<(
        ContractLineage,
        ContractVersion,
        ContractBundleHash,
        Option<ContractVersion>,
    )> {
        match self.0 {
            OperationKind::DeployContract {
                lineage,
                version,
                bundle_hash,
                expected_active_version,
            } => Some((lineage, version, bundle_hash, expected_active_version)),
            OperationKind::DeployQueryModule {
                lineage,
                version,
                bundle_hash,
            } => Some((lineage, version, bundle_hash, Some(version))),
            OperationKind::DeployReactiveModule {
                lineage,
                version,
                bundle_hash,
            } => Some((lineage, version, bundle_hash, Some(version))),
            _ => None,
        }
    }

    pub(crate) fn into_application_installation_parts(
        self,
    ) -> Option<(ServiceOperationV1, ContractLineage)> {
        match self.0 {
            OperationKind::StartApplicationInstallation { lineage } => {
                Some((ServiceOperationV1::StartApplicationInstallation, lineage))
            }
            OperationKind::GetApplicationInstallation { lineage } => {
                Some((ServiceOperationV1::GetApplicationInstallation, lineage))
            }
            _ => None,
        }
    }

    pub(crate) fn permission_requirement(&self) -> Option<PermissionRequirement> {
        use CapabilityPermissionKindV1 as Kind;
        let requirement = match &self.0 {
            OperationKind::ValidateContract => PermissionRequirement::Kind(Kind::ValidateContract),
            OperationKind::ExplainCommand {
                lineage,
                command_id,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ExplainCommand(
                lineage.clone(),
                *command_id,
            )),
            OperationKind::DeployContract { .. }
            | OperationKind::DeployQueryModule { .. }
            | OperationKind::DeployReactiveModule { .. } => {
                PermissionRequirement::Kind(Kind::DeployContract)
            }
            OperationKind::GetActiveContract
            | OperationKind::GetContractVersion { .. }
            | OperationKind::DescribeContract
            | OperationKind::DescribeEvent { .. } => {
                PermissionRequirement::Kind(Kind::ReadContract)
            }
            OperationKind::CheckAdHocQuery => PermissionRequirement::Kind(Kind::CheckAdHocQuery),
            OperationKind::ExplainAdHocQuery => {
                PermissionRequirement::Kind(Kind::ExplainAdHocQuery)
            }
            OperationKind::ExecuteAdHocQuery { .. }
            | OperationKind::ExecuteProjectedQuery { .. } => {
                PermissionRequirement::Kind(Kind::ExecuteAdHocQuery)
            }
            OperationKind::ExplainNamedQuery {
                lineage,
                module_hash,
                query_name,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ExplainNamedQuery(
                lineage.clone(),
                *module_hash,
                query_name.clone(),
            )),
            OperationKind::ExecuteNamedQuery {
                lineage,
                module_hash,
                query_name,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ExecuteNamedQuery(
                lineage.clone(),
                *module_hash,
                query_name.clone(),
            )),
            OperationKind::WatchNamedQuery {
                lineage,
                module_hash,
                operation_name,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::WatchNamedQuery(
                lineage.clone(),
                *module_hash,
                operation_name.clone(),
            )),
            OperationKind::ExecuteCommand {
                lineage,
                command_id,
                ..
            }
            | OperationKind::ResolveCommandOutcomePreLookup {
                lineage,
                command_id,
                ..
            }
            | OperationKind::ResolveCommandOutcome {
                lineage,
                command_id,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::InvokeCommand(
                lineage.clone(),
                *command_id,
            )),
            OperationKind::ExecuteSaga {
                lineage, saga_name, ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ExecuteSaga(
                lineage.clone(),
                saga_name.clone(),
            )),
            OperationKind::GetEntity {
                lineage,
                entity_type_id,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ReadEntity(
                lineage.clone(),
                *entity_type_id,
            )),
            OperationKind::ScanIndex {
                lineage, index_id, ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ScanIndex(
                lineage.clone(),
                *index_id,
            )),
            OperationKind::QueryProjection { identity, .. } => {
                PermissionRequirement::Exact(CapabilityPermissionV1::QueryProjection(
                    identity.contract_lineage().clone(),
                    identity.projection_id(),
                ))
            }
            OperationKind::GetProjectionStatus {
                lineage,
                projection_id,
                ..
            } => PermissionRequirement::Exact(CapabilityPermissionV1::ReadProjectionStatus(
                lineage.clone(),
                *projection_id,
            )),
            OperationKind::GetCommit { .. } => PermissionRequirement::Kind(Kind::ReadCommit),
            OperationKind::ScanCommits { .. } => PermissionRequirement::Kind(Kind::ScanCommits),
            OperationKind::SubscribeToCommits => {
                PermissionRequirement::Kind(Kind::SubscribeCommits)
            }
            OperationKind::ReplayEvents { .. } | OperationKind::TailEvents { .. } => {
                PermissionRequirement::Kind(Kind::ReadCommit)
            }
            OperationKind::ConsumeEventStream { target, .. }
            | OperationKind::AcknowledgeEventStream { target }
            | OperationKind::NegativeAcknowledgeEventStream { target }
            | OperationKind::GetEventStreamConsumerStatus { target } => {
                PermissionRequirement::Exact(CapabilityPermissionV1::ConsumeEventStream(
                    target.lineage.clone(),
                    target.module_hash,
                    target.operation_name.clone(),
                ))
            }
            OperationKind::ConsumeContextualSubscription { target, .. }
            | OperationKind::AcknowledgeContextualSubscription { target }
            | OperationKind::NegativeAcknowledgeContextualSubscription { target }
            | OperationKind::GetContextualSubscriptionStatus { target }
            | OperationKind::ExecuteContextualReaction { target } => {
                PermissionRequirement::Exact(CapabilityPermissionV1::ConsumeContextualSubscription(
                    target.lineage.clone(),
                    target.module_hash,
                    target.operation_name.clone(),
                ))
            }
            OperationKind::SeekEventStreamConsumer { target }
            | OperationKind::RetireEventStreamConsumer { target } => {
                PermissionRequirement::Exact(CapabilityPermissionV1::SeekEventStreamConsumer(
                    target.lineage.clone(),
                    target.module_hash,
                    target.operation_name.clone(),
                ))
            }
            OperationKind::TraceProvenance { .. } => {
                PermissionRequirement::Kind(Kind::ReadProvenance)
            }
            OperationKind::GetHealth => PermissionRequirement::Kind(Kind::ReadHealth),
            OperationKind::GetStatistics => PermissionRequirement::Kind(Kind::ReadStatistics),
            // Promotion's own administration authority (`ADR-0379` decision 11).
            OperationKind::AcknowledgePromotionReceiptLoss
            | OperationKind::GetClusterStatus
            | OperationKind::ChangeCluster => {
                PermissionRequirement::Kind(Kind::AdministerCapabilities)
            }
            OperationKind::CreateCapability { .. } => {
                PermissionRequirement::Either(Kind::CreateCapability, Kind::AdministerCapabilities)
            }
            OperationKind::RevokeCapability { .. } => {
                PermissionRequirement::Either(Kind::RevokeCapability, Kind::AdministerCapabilities)
            }
            OperationKind::RevokeAbsentCapability { .. } => {
                PermissionRequirement::Kind(Kind::AdministerCapabilities)
            }
            OperationKind::ListPendingOutboxDeliveries { .. } => {
                PermissionRequirement::Kind(Kind::InspectOutbox)
            }
            OperationKind::GetReactiveWakeup => PermissionRequirement::AnyKind([
                Kind::WatchNamedQuery,
                Kind::ConsumeEventStream,
                Kind::ConsumeContextualSubscription,
            ]),
            OperationKind::StartApplicationInstallation { lineage }
            | OperationKind::GetApplicationInstallation { lineage } => {
                PermissionRequirement::Exact(CapabilityPermissionV1::InstallApplication(
                    lineage.clone(),
                ))
            }
            OperationKind::InspectVectorState { .. } => {
                PermissionRequirement::Kind(Kind::InspectVectorState)
            }
            OperationKind::DiscoverCommandTools | OperationKind::DiscoverResources => return None,
        };
        Some(requirement)
    }

    pub(crate) const fn tenant_requirement(&self) -> Option<&OperationTenantScope> {
        match &self.0 {
            OperationKind::ExecuteCommand { scope, .. }
            | OperationKind::ResolveCommandOutcome { scope, .. }
            | OperationKind::GetEntity { scope, .. }
            | OperationKind::InspectVectorState { scope, .. } => Some(&scope.tenant_scope),
            OperationKind::ResolveCommandOutcomePreLookup { tenant_scope, .. }
            | OperationKind::ExecuteSaga { tenant_scope, .. }
            | OperationKind::ScanIndex { tenant_scope, .. }
            | OperationKind::QueryProjection { tenant_scope, .. } => Some(tenant_scope),
            OperationKind::GetCommit { .. }
            | OperationKind::ScanCommits { .. }
            | OperationKind::SubscribeToCommits
            | OperationKind::ReplayEvents { .. }
            | OperationKind::TailEvents { .. }
            | OperationKind::TraceProvenance { .. }
            | OperationKind::GetStatistics
            | OperationKind::AcknowledgePromotionReceiptLoss
            | OperationKind::GetClusterStatus
            | OperationKind::ChangeCluster
            | OperationKind::ListPendingOutboxDeliveries { .. } => {
                Some(&GLOBAL_ONLY_OPERATION_SCOPE)
            }
            OperationKind::StartApplicationInstallation { .. }
            | OperationKind::GetApplicationInstallation { .. } => {
                Some(&GLOBAL_ONLY_OPERATION_SCOPE)
            }
            OperationKind::ExecuteAdHocQuery { target }
            | OperationKind::ExecuteNamedQuery { target, .. }
            | OperationKind::WatchNamedQuery { target, .. }
            | OperationKind::ExecuteProjectedQuery { target } => Some(&target.scope.tenant_scope),
            OperationKind::ConsumeEventStream { target, .. }
            | OperationKind::AcknowledgeEventStream { target }
            | OperationKind::NegativeAcknowledgeEventStream { target }
            | OperationKind::SeekEventStreamConsumer { target }
            | OperationKind::RetireEventStreamConsumer { target }
            | OperationKind::GetEventStreamConsumerStatus { target } => {
                Some(&target.scope.tenant_scope)
            }
            OperationKind::ConsumeContextualSubscription { target, .. }
            | OperationKind::AcknowledgeContextualSubscription { target }
            | OperationKind::NegativeAcknowledgeContextualSubscription { target }
            | OperationKind::GetContextualSubscriptionStatus { target }
            | OperationKind::ExecuteContextualReaction { target } => {
                Some(&target.scope.tenant_scope)
            }
            _ => None,
        }
    }

    pub(crate) const fn outcome_owner_requirement(&self) -> Option<OutcomeOwnerRequirement<'_>> {
        match &self.0 {
            OperationKind::ResolveCommandOutcome {
                owner_principal_id,
                owner_tenant_scope,
                ..
            } => Some(OutcomeOwnerRequirement {
                principal_id: owner_principal_id,
                tenant_scope: owner_tenant_scope,
            }),
            _ => None,
        }
    }

    pub(crate) const fn partition_requirement(&self) -> PartitionRequirement<'_> {
        match &self.0 {
            OperationKind::ExecuteCommand { scope, .. }
            | OperationKind::ResolveCommandOutcome { scope, .. }
            | OperationKind::GetEntity { scope, .. }
            | OperationKind::InspectVectorState { scope, .. } => {
                PartitionRequirement::Exact(&scope.partition)
            }
            OperationKind::ExecuteAdHocQuery { target }
            | OperationKind::ExecuteNamedQuery { target, .. }
            | OperationKind::WatchNamedQuery { target, .. }
            | OperationKind::ExecuteProjectedQuery { target } => {
                match target.scope.partitions.as_slice() {
                    [partition] => PartitionRequirement::Exact(partition),
                    partitions => PartitionRequirement::Explicit(partitions),
                }
            }
            OperationKind::ConsumeEventStream { target, .. }
            | OperationKind::AcknowledgeEventStream { target }
            | OperationKind::NegativeAcknowledgeEventStream { target }
            | OperationKind::SeekEventStreamConsumer { target }
            | OperationKind::RetireEventStreamConsumer { target }
            | OperationKind::GetEventStreamConsumerStatus { target } => {
                PartitionRequirement::Exact(&target.scope.partition)
            }
            OperationKind::ConsumeContextualSubscription { target, .. }
            | OperationKind::AcknowledgeContextualSubscription { target }
            | OperationKind::NegativeAcknowledgeContextualSubscription { target }
            | OperationKind::GetContextualSubscriptionStatus { target }
            | OperationKind::ExecuteContextualReaction { target } => {
                PartitionRequirement::Exact(&target.scope.partition)
            }
            OperationKind::ScanIndex { .. } | OperationKind::QueryProjection { .. } => {
                if matches!(&self.0, OperationKind::QueryProjection { .. }) {
                    PartitionRequirement::AllOnly
                } else {
                    PartitionRequirement::Filter
                }
            }
            OperationKind::GetCommit { .. }
            | OperationKind::ScanCommits { .. }
            | OperationKind::SubscribeToCommits
            | OperationKind::ReplayEvents { .. }
            | OperationKind::TailEvents { .. }
            | OperationKind::TraceProvenance { .. }
            | OperationKind::AcknowledgePromotionReceiptLoss
            | OperationKind::GetClusterStatus
            | OperationKind::ChangeCluster
            | OperationKind::ListPendingOutboxDeliveries { .. } => PartitionRequirement::AllOnly,
            _ => PartitionRequirement::None,
        }
    }

    pub(crate) fn field_requirement(&self) -> Option<FieldRequirement<'_>> {
        match &self.0 {
            OperationKind::GetEntity { fields, .. } | OperationKind::ScanIndex { fields, .. } => {
                Some(FieldRequirement {
                    lineage: &fields.lineage,
                    entity_type_id: fields.entity_type_id,
                    non_key_fields: &fields.non_key_fields,
                    secret_fields: &fields.secret_fields,
                })
            }
            OperationKind::InspectVectorState {
                lineage,
                entity_type_id,
                field_id,
                ..
            } => Some(FieldRequirement {
                lineage,
                entity_type_id: *entity_type_id,
                non_key_fields: std::slice::from_ref(field_id),
                secret_fields: &[],
            }),
            _ => None,
        }
    }

    pub(crate) const fn vector_inspection_requirement(
        &self,
    ) -> Option<VectorInspectionRequirement<'_>> {
        match &self.0 {
            OperationKind::InspectVectorState {
                lineage,
                entity_type_id,
                field_id,
                counts_requested,
                ..
            } => Some(VectorInspectionRequirement {
                lineage,
                entity_type_id: *entity_type_id,
                field_id: *field_id,
                counts_requested: *counts_requested,
            }),
            _ => None,
        }
    }

    /// Declares the target entity's schema-declared secret-classified fields
    /// (ADR-0118) on an entity read or index scan.
    ///
    /// Only the service supplies this, from the compiled bundle; without it
    /// the authorizer treats the entity as having no secret fields, which is
    /// exact for every pre-ADR-0118 contract. Any other operation kind
    /// rejects the declaration.
    pub fn with_secret_classified_fields(
        mut self,
        secret_fields: Vec<FieldId>,
    ) -> Result<Self, OperationRequestError> {
        match &mut self.0 {
            OperationKind::GetEntity { fields, .. } | OperationKind::ScanIndex { fields, .. } => {
                fields.set_secret_fields(secret_fields)?;
                Ok(self)
            }
            _ => Err(OperationRequestError::UnsupportedOperation),
        }
    }

    pub(crate) const fn requested_rows(&self) -> Option<NonZeroU16> {
        match &self.0 {
            OperationKind::ScanIndex { requested_rows, .. }
            | OperationKind::QueryProjection { requested_rows, .. }
            | OperationKind::ScanCommits { requested_rows }
            | OperationKind::ReplayEvents { requested_rows, .. }
            | OperationKind::TailEvents { requested_rows, .. }
            | OperationKind::ListPendingOutboxDeliveries { requested_rows } => {
                Some(*requested_rows)
            }
            OperationKind::ConsumeEventStream { requested_rows, .. } => Some(*requested_rows),
            OperationKind::ConsumeContextualSubscription { requested_rows, .. } => {
                Some(*requested_rows)
            }
            OperationKind::InspectVectorState { requested_rows, .. } => Some(*requested_rows),
            _ => None,
        }
    }

    pub(crate) const fn audit_obligation(&self) -> Option<AuditClass> {
        match &self.0 {
            OperationKind::ExecuteCommand {
                class: CommandExecutionClass::Mutation,
                ..
            } => Some(AuditClass::CommandMutation),
            OperationKind::DeployContract { .. }
            | OperationKind::DeployQueryModule { .. }
            | OperationKind::DeployReactiveModule { .. }
            | OperationKind::CreateCapability { .. }
            | OperationKind::RevokeCapability { .. }
            | OperationKind::RevokeAbsentCapability { .. } => {
                Some(AuditClass::ControlPlaneMutation)
            }
            OperationKind::AcknowledgeEventStream { .. }
            | OperationKind::NegativeAcknowledgeEventStream { .. }
            | OperationKind::SeekEventStreamConsumer { .. }
            | OperationKind::RetireEventStreamConsumer { .. } => {
                Some(AuditClass::ControlPlaneMutation)
            }
            OperationKind::AcknowledgeContextualSubscription { .. }
            | OperationKind::NegativeAcknowledgeContextualSubscription { .. }
            | OperationKind::ExecuteContextualReaction { .. } => {
                Some(AuditClass::ControlPlaneMutation)
            }
            OperationKind::ConsumeEventStream { .. }
            | OperationKind::GetEventStreamConsumerStatus { .. } => {
                Some(AuditClass::AdministrativeRead)
            }
            OperationKind::ConsumeContextualSubscription { .. }
            | OperationKind::GetContextualSubscriptionStatus { .. } => {
                Some(AuditClass::AdministrativeRead)
            }
            OperationKind::GetReactiveWakeup => Some(AuditClass::AdministrativeRead),
            OperationKind::StartApplicationInstallation { .. } => {
                Some(AuditClass::ControlPlaneMutation)
            }
            OperationKind::AcknowledgePromotionReceiptLoss | OperationKind::ChangeCluster => {
                Some(AuditClass::ControlPlaneMutation)
            }
            OperationKind::GetClusterStatus => Some(AuditClass::AdministrativeRead),
            OperationKind::GetApplicationInstallation { .. } => {
                Some(AuditClass::AdministrativeRead)
            }
            OperationKind::GetCommit { .. }
            | OperationKind::ScanCommits { .. }
            | OperationKind::SubscribeToCommits
            | OperationKind::ReplayEvents { .. }
            | OperationKind::TailEvents { .. }
            | OperationKind::TraceProvenance { .. }
            | OperationKind::GetStatistics
            | OperationKind::ListPendingOutboxDeliveries { .. } => {
                Some(AuditClass::AdministrativeRead)
            }
            _ => None,
        }
    }

    pub(crate) const fn output_classification(&self) -> OutputClassification {
        match &self.0 {
            OperationKind::ExecuteCommand { .. }
            | OperationKind::ExecuteSaga { .. }
            | OperationKind::ResolveCommandOutcomePreLookup { .. }
            | OperationKind::ResolveCommandOutcome { .. }
            | OperationKind::GetEntity { .. }
            | OperationKind::ScanIndex { .. }
            | OperationKind::QueryProjection { .. }
            | OperationKind::ExecuteAdHocQuery { .. }
            | OperationKind::ExecuteNamedQuery { .. }
            | OperationKind::WatchNamedQuery { .. }
            | OperationKind::ExecuteProjectedQuery { .. } => {
                OutputClassification::PolicyFilteredApplicationData
            }
            OperationKind::ConsumeEventStream { .. } => {
                OutputClassification::PolicyFilteredApplicationData
            }
            OperationKind::ConsumeContextualSubscription { .. }
            | OperationKind::ExecuteContextualReaction { .. } => {
                OutputClassification::PolicyFilteredApplicationData
            }
            OperationKind::InspectVectorState { .. } => {
                OutputClassification::PolicyFilteredApplicationData
            }
            OperationKind::GetReactiveWakeup => OutputClassification::PublicMetadata,
            OperationKind::DeployContract { .. }
            | OperationKind::DeployQueryModule { .. }
            | OperationKind::DeployReactiveModule { .. }
            | OperationKind::GetCommit { .. }
            | OperationKind::ScanCommits { .. }
            | OperationKind::SubscribeToCommits
            | OperationKind::ReplayEvents { .. }
            | OperationKind::TailEvents { .. }
            | OperationKind::TraceProvenance { .. }
            | OperationKind::GetStatistics
            | OperationKind::CreateCapability { .. }
            | OperationKind::RevokeCapability { .. }
            | OperationKind::RevokeAbsentCapability { .. }
            | OperationKind::AcknowledgePromotionReceiptLoss
            | OperationKind::GetClusterStatus
            | OperationKind::ChangeCluster
            | OperationKind::ListPendingOutboxDeliveries { .. } => {
                OutputClassification::AdministrativeRedactedData
            }
            OperationKind::StartApplicationInstallation { .. }
            | OperationKind::GetApplicationInstallation { .. } => {
                OutputClassification::AdministrativeRedactedData
            }
            OperationKind::AcknowledgeEventStream { .. }
            | OperationKind::NegativeAcknowledgeEventStream { .. }
            | OperationKind::SeekEventStreamConsumer { .. }
            | OperationKind::RetireEventStreamConsumer { .. }
            | OperationKind::GetEventStreamConsumerStatus { .. } => {
                OutputClassification::AdministrativeRedactedData
            }
            OperationKind::AcknowledgeContextualSubscription { .. }
            | OperationKind::NegativeAcknowledgeContextualSubscription { .. }
            | OperationKind::GetContextualSubscriptionStatus { .. } => {
                OutputClassification::AdministrativeRedactedData
            }
            _ => OutputClassification::PublicMetadata,
        }
    }

    pub(crate) fn into_capability_mutation(self) -> Option<CapabilityMutationRequest> {
        match self.0 {
            OperationKind::CreateCapability { target } => {
                Some(CapabilityMutationRequest::Create(target))
            }
            OperationKind::RevokeCapability { target, reason } => {
                Some(CapabilityMutationRequest::Revoke { target, reason })
            }
            OperationKind::RevokeAbsentCapability { target, reason } => {
                Some(CapabilityMutationRequest::RevokeAbsent { target, reason })
            }
            _ => None,
        }
    }

    pub(crate) fn into_command_execution(self) -> Option<CommandOperationBinding> {
        match self.0 {
            OperationKind::ExecuteCommand {
                lineage,
                version,
                command_id,
                class,
                scope,
            } => Some(CommandOperationBinding {
                lineage,
                version,
                command_id,
                class,
                partition: scope.partition,
            }),
            _ => None,
        }
    }

    pub(crate) const fn application_query_target(&self) -> Option<&ApplicationQueryTarget> {
        match &self.0 {
            OperationKind::ExecuteAdHocQuery { target }
            | OperationKind::ExecuteNamedQuery { target, .. }
            | OperationKind::WatchNamedQuery { target, .. }
            | OperationKind::ExecuteProjectedQuery { target } => Some(target),
            _ => None,
        }
    }

    pub(crate) const fn contextual_subscription_target(
        &self,
    ) -> Option<&EventConsumerOperationTarget> {
        match &self.0 {
            OperationKind::ConsumeContextualSubscription { target, .. } => Some(target),
            _ => None,
        }
    }

    pub(crate) const fn event_delivery_target(&self) -> Option<&EventConsumerOperationTarget> {
        match &self.0 {
            OperationKind::ConsumeEventStream { target, .. }
            | OperationKind::AcknowledgeEventStream { target }
            | OperationKind::NegativeAcknowledgeEventStream { target }
            | OperationKind::SeekEventStreamConsumer { target }
            | OperationKind::ConsumeContextualSubscription { target, .. }
            | OperationKind::AcknowledgeContextualSubscription { target }
            | OperationKind::NegativeAcknowledgeContextualSubscription { target }
            | OperationKind::ExecuteContextualReaction { target } => Some(target),
            _ => None,
        }
    }

    pub(crate) const fn event_replay_contract(
        &self,
    ) -> Option<(&ContractLineage, ContractVersion)> {
        match &self.0 {
            OperationKind::ReplayEvents {
                lineage, version, ..
            }
            | OperationKind::TailEvents {
                lineage, version, ..
            } => Some((lineage, *version)),
            _ => None,
        }
    }
}

impl fmt::Debug for OperationRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "OperationRequest::{:?}([REDACTED])",
            self.operation()
        )
    }
}

pub(crate) enum PermissionRequirement {
    Kind(CapabilityPermissionKindV1),
    Exact(CapabilityPermissionV1),
    Either(CapabilityPermissionKindV1, CapabilityPermissionKindV1),
    AnyKind([CapabilityPermissionKindV1; 3]),
}

pub(crate) enum PartitionRequirement<'a> {
    None,
    Exact(&'a ScopedPartitionV1),
    Explicit(&'a [ScopedPartitionV1]),
    Filter,
    AllOnly,
}

pub(crate) struct FieldRequirement<'a> {
    pub(crate) lineage: &'a ContractLineage,
    pub(crate) entity_type_id: EntityTypeId,
    pub(crate) non_key_fields: &'a [FieldId],
    /// Schema-declared secret-classified fields for the entity (ADR-0118),
    /// in increasing order.
    pub(crate) secret_fields: &'a [FieldId],
}

pub(crate) struct VectorInspectionRequirement<'a> {
    pub(crate) lineage: &'a ContractLineage,
    pub(crate) entity_type_id: EntityTypeId,
    pub(crate) field_id: FieldId,
    pub(crate) counts_requested: bool,
}

pub(crate) struct OutcomeOwnerRequirement<'a> {
    pub(crate) principal_id: &'a ActorId,
    pub(crate) tenant_scope: &'a TenantScope,
}

pub(crate) struct CommandOperationBinding {
    pub(crate) lineage: ContractLineage,
    pub(crate) version: ContractVersion,
    pub(crate) command_id: CommandId,
    pub(crate) class: CommandExecutionClass,
    pub(crate) partition: ScopedPartitionV1,
}

pub(crate) fn command_tool_permission(candidate: &CommandToolCandidate) -> PermissionRequirement {
    PermissionRequirement::Exact(CapabilityPermissionV1::InvokeCommand(
        candidate.lineage.clone(),
        candidate.command_id,
    ))
}

pub(crate) fn named_query_tool_permission(
    candidate: &NamedQueryToolCandidate,
) -> PermissionRequirement {
    PermissionRequirement::Exact(CapabilityPermissionV1::ExecuteNamedQuery(
        candidate.lineage.clone(),
        candidate.module_hash,
        candidate.query_name.clone(),
    ))
}

pub(crate) fn resource_permission(candidate: &DiscoveryResource) -> PermissionRequirement {
    use CapabilityPermissionKindV1 as Kind;
    match candidate {
        DiscoveryResource::ActiveContract | DiscoveryResource::ContractVersion { .. } => {
            PermissionRequirement::Kind(Kind::ReadContract)
        }
        DiscoveryResource::CommandPlan {
            lineage,
            command_id,
        }
        | DiscoveryResource::CommandDocumentation {
            lineage,
            command_id,
        } => PermissionRequirement::Exact(CapabilityPermissionV1::ExplainCommand(
            lineage.clone(),
            *command_id,
        )),
        DiscoveryResource::CommandOutcome {
            lineage,
            command_id,
        } => PermissionRequirement::Exact(CapabilityPermissionV1::InvokeCommand(
            lineage.clone(),
            *command_id,
        )),
        DiscoveryResource::EntitySchema(candidate) => {
            PermissionRequirement::Exact(CapabilityPermissionV1::ReadEntity(
                candidate.lineage().clone(),
                candidate.entity_type_id(),
            ))
        }
        DiscoveryResource::ProjectionStatus {
            lineage,
            projection_id,
        } => PermissionRequirement::Exact(CapabilityPermissionV1::ReadProjectionStatus(
            lineage.clone(),
            *projection_id,
        )),
        DiscoveryResource::Commit => PermissionRequirement::Kind(Kind::ReadCommit),
        DiscoveryResource::Provenance => PermissionRequirement::Kind(Kind::ReadProvenance),
        DiscoveryResource::Health => PermissionRequirement::Kind(Kind::ReadHealth),
        DiscoveryResource::ReactiveWakeup => PermissionRequirement::AnyKind([
            Kind::WatchNamedQuery,
            Kind::ConsumeEventStream,
            Kind::ConsumeContextualSubscription,
        ]),
    }
}

pub(crate) const fn fixed_tool_permission_kind(
    candidate: FixedToolCandidate,
) -> CapabilityPermissionKindV1 {
    use CapabilityPermissionKindV1 as Kind;
    match candidate {
        FixedToolCandidate::ValidateContract => Kind::ValidateContract,
        FixedToolCandidate::GetActiveContract => Kind::ReadContract,
        FixedToolCandidate::ExplainCommand => Kind::ExplainCommand,
        FixedToolCandidate::DeployContract => Kind::DeployContract,
        FixedToolCandidate::ResolveCommandOutcome => Kind::InvokeCommand,
        FixedToolCandidate::GetEntity => Kind::ReadEntity,
        FixedToolCandidate::ScanIndex => Kind::ScanIndex,
        FixedToolCandidate::GetCommit => Kind::ReadCommit,
        FixedToolCandidate::ScanCommits => Kind::ScanCommits,
        FixedToolCandidate::TraceProvenance => Kind::ReadProvenance,
        FixedToolCandidate::QueryProjection => Kind::QueryProjection,
        FixedToolCandidate::GetProjectionStatus => Kind::ReadProjectionStatus,
        FixedToolCandidate::ListPendingOutboxDeliveries => Kind::InspectOutbox,
        FixedToolCandidate::GetHealth => Kind::ReadHealth,
        FixedToolCandidate::DescribeContract => Kind::ReadContract,
        FixedToolCandidate::CheckQuery => Kind::CheckAdHocQuery,
        FixedToolCandidate::ExplainQuery => Kind::ExplainAdHocQuery,
        FixedToolCandidate::ExecuteQuery => Kind::ExecuteAdHocQuery,
        FixedToolCandidate::RunCommand => Kind::InvokeCommand,
        FixedToolCandidate::EventNext
        | FixedToolCandidate::EventAck
        | FixedToolCandidate::EventNack
        | FixedToolCandidate::EventStatus => Kind::ConsumeEventStream,
        FixedToolCandidate::EventSeek => Kind::SeekEventStreamConsumer,
        FixedToolCandidate::QueryWatch => Kind::WatchNamedQuery,
        FixedToolCandidate::ContextualNext
        | FixedToolCandidate::ContextualAck
        | FixedToolCandidate::ContextualNack
        | FixedToolCandidate::ContextualStatus
        | FixedToolCandidate::ContextualReact => Kind::ConsumeContextualSubscription,
        FixedToolCandidate::InspectVectorState => Kind::InspectVectorState,
    }
}

pub(crate) fn resource_field_requirement(
    candidate: &DiscoveryResource,
) -> Option<FieldRequirement<'_>> {
    match candidate {
        DiscoveryResource::EntitySchema(candidate) => Some(FieldRequirement {
            lineage: candidate.lineage(),
            entity_type_id: candidate.entity_type_id(),
            non_key_fields: candidate.non_key_fields(),
            secret_fields: candidate.secret_fields(),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;

    use riffdb_types::{
        ActorKind, AggregateTypeId, Audience, CanonicalValue, CapabilityGrantV1, CapabilityId,
        CapabilityPermissionsV1, DatabaseId, Environment, MAX_KEY_BYTES, PartitionKeyBuilder,
        PartitionScopeV1, ProjectionPlanHash, RequestId, Timestamp,
    };

    use super::*;

    fn lineage() -> ContractLineage {
        ContractLineage::new("example.contract").expect("valid lineage")
    }

    fn version() -> ContractVersion {
        ContractVersion::new(1).expect("nonzero version")
    }

    fn command() -> CommandId {
        CommandId::first()
    }

    fn partition() -> PartitionKey {
        let mut builder = PartitionKeyBuilder::new(AggregateTypeId::first());
        builder.push_u64(7).expect("bounded component");
        builder.finish().expect("valid partition")
    }

    fn capability_id() -> CapabilityId {
        CapabilityId::from_unix_milliseconds_and_random(1, [2; 10]).expect("valid UUIDv7")
    }

    fn create_target() -> CapabilityCreateTargetFacts {
        let request_id =
            RequestId::from_unix_milliseconds_and_random(1, [3; 10]).expect("valid UUIDv7");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1, [4; 10]).expect("valid UUIDv7");
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(Vec::new()).expect("empty permission set"),
            Vec::new(),
            NonZeroU16::new(1).expect("nonzero rows"),
            Vec::new(),
        )
        .expect("valid grant");
        let requested_record = crate::NormalizedCapabilityCreateRecord::new(
            database_id,
            Environment::new("dev").expect("valid environment"),
            actor_id(),
            ActorKind::Service,
            NonZeroU32::new(60).expect("nonzero duration"),
            vec![Audience::new("grpc").expect("valid audience")],
            grant,
        )
        .expect("valid requested record");
        CapabilityCreateTargetFacts::new(request_id, capability_id(), requested_record)
    }

    fn revoke_target() -> CapabilityRevokeTargetFacts {
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(Vec::new()).expect("empty permission set"),
            Vec::new(),
            NonZeroU16::new(1).expect("nonzero rows"),
            Vec::new(),
        )
        .expect("valid grant");
        CapabilityRevokeTargetFacts::new(
            RequestId::from_unix_milliseconds_and_random(1, [5; 10]).expect("valid UUIDv7"),
            capability_id(),
            std::num::NonZeroU64::MIN,
            crate::CapabilityActivity::Active,
            DatabaseId::from_unix_milliseconds_and_random(1, [4; 10]).expect("valid UUIDv7"),
            Environment::new("dev").expect("valid environment"),
            actor_id(),
            ActorKind::Service,
            vec![Audience::new("grpc").expect("valid audience")],
            Timestamp::new(1, 0).expect("valid timestamp"),
            Timestamp::new(2, 0).expect("valid timestamp"),
            grant,
        )
        .expect("valid revoke target")
    }

    fn absent_revoke_target() -> AbsentCapabilityRevokeTargetFacts {
        AbsentCapabilityRevokeTargetFacts::new(
            RequestId::from_unix_milliseconds_and_random(1, [6; 10]).expect("valid UUIDv7"),
            capability_id(),
            DatabaseId::from_unix_milliseconds_and_random(1, [4; 10]).expect("valid UUIDv7"),
            Environment::new("dev").expect("valid environment"),
        )
    }

    fn actor_id() -> ActorId {
        ActorId::new("principal-1").expect("valid actor")
    }

    fn bundle_hash(byte: u8) -> ContractBundleHash {
        ContractBundleHash::from_bytes([byte; 32])
    }

    fn query_module_hash() -> QueryModuleHash {
        QueryModuleHash::from_bytes([7; 32])
    }

    fn query_name() -> QueryOperationName {
        QueryOperationName::new("TicketPage").expect("valid query operation name")
    }

    fn application_query_target() -> ApplicationQueryTarget {
        ApplicationQueryTarget::new(
            lineage(),
            version(),
            bundle_hash(3),
            QueryPlanHash::from_bytes([8; 32]),
            ServiceIngressKindV1::InProcessTestComparison,
            OperationTenantScope::global_only(),
            partition(),
            vec![
                ApplicationQueryAccessRequirement::new(
                    EntityTypeId::first(),
                    None,
                    vec![FieldId::first()],
                    NonZeroU16::new(1).expect("nonzero"),
                )
                .expect("valid access"),
            ],
            QueryCostVectorV1::new(1, 0, 1, 0, 1, 1, 256).expect("valid cost"),
        )
        .expect("valid target")
    }

    fn event_consumer_target() -> EventConsumerOperationTarget {
        EventConsumerOperationTarget::new(
            lineage(),
            version(),
            bundle_hash(4),
            ReactiveModuleHash::from_bytes([10; 32]),
            ReactiveOperationName::new("WorkspaceEvents").expect("operation"),
            QueryParameterHash::from_bytes([11; 32]),
            EventConsumerName::new("worker-1").expect("consumer"),
            OperationTenantScope::global_only(),
            partition(),
        )
    }

    fn projection_identity() -> ProjectionIdentity {
        ProjectionIdentity::new(
            lineage(),
            ProjectionId::first(),
            ProjectionPlanHash::from_bytes([9; 32]),
        )
    }

    fn requests() -> Vec<OperationRequest> {
        let lineage = lineage();
        vec![
            OperationRequest::validate_contract(),
            OperationRequest::explain_command(lineage.clone(), version(), command()),
            OperationRequest::deploy_contract(lineage.clone(), version(), bundle_hash(1), None),
            OperationRequest::get_active_contract(),
            OperationRequest::get_contract_version(lineage.clone(), version()),
            OperationRequest::execute_command(
                lineage.clone(),
                version(),
                command(),
                CommandExecutionClass::Mutation,
                partition(),
            ),
            OperationRequest::resolve_command_outcome(
                lineage.clone(),
                version(),
                command(),
                actor_id(),
                TenantScope::Global,
                partition(),
            ),
            OperationRequest::resolve_command_outcome_pre_lookup(lineage.clone(), command())
                .for_recovery(),
            OperationRequest::get_entity(
                lineage.clone(),
                version(),
                EntityTypeId::first(),
                OperationTenantScope::global_only(),
                partition(),
                vec![FieldId::first()],
            )
            .expect("valid fields"),
            OperationRequest::scan_index(
                lineage.clone(),
                version(),
                IndexId::first(),
                EntityTypeId::first(),
                OperationTenantScope::global_only(),
                vec![FieldId::first()],
                NonZeroU16::new(10).expect("nonzero"),
            )
            .expect("valid fields"),
            OperationRequest::query_projection(
                version(),
                projection_identity(),
                Vec::new(),
                NonZeroU16::new(10).expect("nonzero"),
            )
            .expect("valid projection selector"),
            OperationRequest::get_projection_status(
                lineage.clone(),
                version(),
                ProjectionId::first(),
            ),
            OperationRequest::get_commit(CommitSequence::first()),
            OperationRequest::scan_commits(NonZeroU16::new(10).expect("nonzero")),
            OperationRequest::subscribe_to_commits(),
            OperationRequest::trace_provenance(ProvenanceSelector::Commit(CommitSequence::first())),
            OperationRequest::get_health(),
            OperationRequest::get_statistics(),
            OperationRequest::acknowledge_promotion_receipt_loss(),
            OperationRequest::get_cluster_status(),
            OperationRequest::change_cluster(),
            OperationRequest::create_capability(create_target()),
            OperationRequest::revoke_capability(revoke_target(), RevocationReasonCodeV1::Requested),
            OperationRequest::list_pending_outbox_deliveries(NonZeroU16::new(10).expect("nonzero")),
            OperationRequest::discover_command_tools(),
            OperationRequest::discover_resources(),
            OperationRequest::get_reactive_wakeup(),
            OperationRequest::describe_contract(),
            OperationRequest::check_ad_hoc_query(),
            OperationRequest::explain_ad_hoc_query(),
            OperationRequest::execute_ad_hoc_query(application_query_target()),
            OperationRequest::execute_projected_query(application_query_target()),
            OperationRequest::explain_named_query(
                lineage.clone(),
                query_module_hash(),
                query_name(),
            ),
            OperationRequest::execute_named_query(
                lineage.clone(),
                query_module_hash(),
                query_name(),
                application_query_target(),
            )
            .expect("matching query target"),
            OperationRequest::deploy_query_module(lineage.clone(), version(), bundle_hash(2)),
            OperationRequest::describe_event(lineage.clone(), version()),
            OperationRequest::replay_events(
                lineage.clone(),
                version(),
                NonZeroU16::new(10).expect("nonzero"),
            ),
            OperationRequest::tail_events(
                lineage.clone(),
                version(),
                NonZeroU16::new(10).expect("nonzero"),
            ),
            OperationRequest::deploy_reactive_module(lineage.clone(), version(), bundle_hash(4)),
            OperationRequest::start_application_installation(lineage.clone()),
            OperationRequest::get_application_installation(lineage.clone()),
            OperationRequest::consume_event_stream(
                event_consumer_target(),
                NonZeroU16::new(10).expect("nonzero"),
            ),
            OperationRequest::acknowledge_event_stream(event_consumer_target()),
            OperationRequest::negative_acknowledge_event_stream(event_consumer_target()),
            OperationRequest::seek_event_stream_consumer(event_consumer_target()),
            OperationRequest::retire_event_stream_consumer(event_consumer_target()),
            OperationRequest::get_event_stream_consumer_status(event_consumer_target()),
            OperationRequest::watch_named_query(
                lineage.clone(),
                ReactiveModuleHash::from_bytes([10; 32]),
                ReactiveOperationName::new("WorkspaceBoard").expect("operation"),
                application_query_target(),
            )
            .expect("matching live query target"),
            OperationRequest::consume_contextual_subscription(
                event_consumer_target(),
                NonZeroU16::new(8).expect("nonzero"),
            ),
            OperationRequest::acknowledge_contextual_subscription(event_consumer_target()),
            OperationRequest::negative_acknowledge_contextual_subscription(event_consumer_target()),
            OperationRequest::get_contextual_subscription_status(event_consumer_target()),
            OperationRequest::execute_contextual_reaction(event_consumer_target()),
            OperationRequest::inspect_vector_state(
                lineage,
                EntityTypeId::first(),
                FieldId::first(),
                OperationTenantScope::global_only(),
                partition(),
                NonZeroU16::new(10).expect("nonzero"),
                true,
            ),
        ]
    }

    #[test]
    fn request_inventory_covers_every_shared_operation() {
        let requests = requests();
        assert_eq!(requests.len(), 54);
        // Migration, export, reimport, follower lifecycle and saga abandon
        // (authorized in-service as an unscoped orchestrator) have dedicated
        // current-policy request types:
        // they must not be representable through the ordinary permission
        // registry or an `OperationRequest` fallback.
        let policy_operations = ServiceOperationV1::ALL
            .into_iter()
            .filter(|operation| {
                !matches!(
                    operation,
                    ServiceOperationV1::ApplyContractMigration
                        | ServiceOperationV1::StartApplicationExport
                        | ServiceOperationV1::GetApplicationExportPage
                        | ServiceOperationV1::GetApplicationExport
                        | ServiceOperationV1::CancelApplicationExport
                        | ServiceOperationV1::StartApplicationReimport
                        | ServiceOperationV1::ApplyApplicationReimportPage
                        | ServiceOperationV1::GetApplicationReimport
                        | ServiceOperationV1::CancelApplicationReimport
                        | ServiceOperationV1::RegisterFollower
                        | ServiceOperationV1::RetireFollower
                        | ServiceOperationV1::FenceReplicationPrimary
                        | ServiceOperationV1::PromoteFollower
                        | ServiceOperationV1::StreamChangelog
                        | ServiceOperationV1::AbandonSaga
                )
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            requests
                .iter()
                .map(OperationRequest::operation)
                .collect::<BTreeSet<_>>(),
            policy_operations
        );
    }

    #[test]
    fn permission_mapping_reaches_every_closed_permission_kind() {
        let mut kinds = BTreeSet::new();
        for request in requests() {
            let Some(requirement) = request.permission_requirement() else {
                continue;
            };
            match requirement {
                PermissionRequirement::Kind(kind) => {
                    kinds.insert(kind);
                }
                PermissionRequirement::Exact(permission) => {
                    kinds.insert(permission.kind());
                }
                PermissionRequirement::Either(left, right) => {
                    kinds.insert(left);
                    kinds.insert(right);
                }
                PermissionRequirement::AnyKind(candidates) => {
                    kinds.extend(candidates);
                }
            }
        }
        assert_eq!(kinds.len(), 30);
        assert_eq!(
            kinds
                .into_iter()
                .map(CapabilityPermissionKindV1::tag)
                .collect::<Vec<_>>(),
            (1..=24)
                .chain([0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20])
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn named_query_permission_cannot_be_bound_to_another_contract_target() {
        let other = ContractLineage::new("other.contract").expect("lineage");
        assert_eq!(
            OperationRequest::execute_named_query(
                other,
                query_module_hash(),
                query_name(),
                application_query_target(),
            ),
            Err(OperationRequestError::ApplicationQueryContractMismatch)
        );
    }

    #[test]
    fn absent_revoke_request_maps_only_to_capability_administration() {
        let request = OperationRequest::revoke_absent_capability(
            absent_revoke_target(),
            RevocationReasonCodeV1::Requested,
        );
        assert_eq!(request.operation(), ServiceOperationV1::RevokeCapability);
        assert!(matches!(
            request.permission_requirement(),
            Some(PermissionRequirement::Kind(
                CapabilityPermissionKindV1::AdministerCapabilities
            ))
        ));
        assert_eq!(
            request.audit_obligation(),
            Some(AuditClass::ControlPlaneMutation)
        );
        assert_eq!(
            request.output_classification(),
            OutputClassification::AdministrativeRedactedData
        );
        assert!(format!("{request:?}").contains("[REDACTED]"));
    }

    #[test]
    fn discovery_is_candidate_specific_instead_of_blanket_authority() {
        let command_discovery = OperationRequest::discover_command_tools();
        assert!(command_discovery.permission_requirement().is_none());
        assert!(matches!(
            command_tool_permission(&CommandToolCandidate::new(lineage(), command())),
            PermissionRequirement::Exact(CapabilityPermissionV1::InvokeCommand(..))
        ));

        let health = OperationRequest::discover_resources();
        assert!(health.permission_requirement().is_none());
        assert!(matches!(
            resource_permission(&DiscoveryResource::Health),
            PermissionRequirement::Kind(CapabilityPermissionKindV1::ReadHealth)
        ));
    }

    #[test]
    fn field_requests_are_canonical_and_reject_duplicates() {
        let result = OperationRequest::get_entity(
            lineage(),
            version(),
            EntityTypeId::first(),
            OperationTenantScope::global_only(),
            partition(),
            vec![FieldId::first(), FieldId::first()],
        );
        assert_eq!(result, Err(OperationRequestError::DuplicateField));
    }

    #[test]
    fn grammar_v1_tenant_scope_is_an_explicit_global_proof() {
        let scope = OperationTenantScope::grammar_v1_global();

        assert_eq!(scope.tenant_scope(), &TenantScope::Global);
        assert_eq!(scope, OperationTenantScope::global_only());
        assert_eq!(format!("{scope:?}"), "OperationTenantScope::GlobalOnly");
    }

    // An input-bound recovery is authorized exactly as a key lookup: the same
    // permission requirement, audited under its own operation.
    // req: DRV-001, SEC-001
    #[test]
    fn recovery_requires_exactly_the_outcome_lookup_permission() {
        let lookup = OperationRequest::resolve_command_outcome_pre_lookup(lineage(), command());
        let recovery = lookup.clone().for_recovery();
        assert_eq!(
            recovery.operation(),
            ServiceOperationV1::RecoverCommandOutcome
        );
        for request in [&lookup, &recovery] {
            assert!(matches!(
                request.permission_requirement(),
                Some(PermissionRequirement::Exact(
                    CapabilityPermissionV1::InvokeCommand(required_lineage, required_command)
                )) if required_lineage == lineage() && required_command == command()
            ));
        }
    }

    #[test]
    fn outcome_pre_lookup_authorizes_no_fabricated_stored_facts() {
        let request = OperationRequest::resolve_command_outcome_pre_lookup(lineage(), command());

        assert_eq!(
            request.operation(),
            ServiceOperationV1::ResolveCommandOutcome
        );
        assert!(matches!(
            request.permission_requirement(),
            Some(PermissionRequirement::Exact(
                CapabilityPermissionV1::InvokeCommand(required_lineage, required_command)
            )) if required_lineage == lineage() && required_command == command()
        ));
        assert_eq!(
            request
                .tenant_requirement()
                .expect("grammar-v1 scope")
                .tenant_scope(),
            &TenantScope::Global
        );
        assert!(request.outcome_owner_requirement().is_none());
        assert!(matches!(
            request.partition_requirement(),
            PartitionRequirement::None
        ));
        assert_eq!(request.audit_obligation(), None);
        assert_eq!(
            request.output_classification(),
            OutputClassification::PolicyFilteredApplicationData
        );
    }

    #[test]
    fn request_debug_redacts_typed_targets() {
        let request = OperationRequest::discover_command_tools();
        let debug = format!("{request:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("example.contract"));
    }

    #[test]
    fn projection_request_binds_a_bounded_canonical_selector() {
        let oversized =
            CanonicalValue::string("x".repeat(MAX_KEY_BYTES)).expect("bounded canonical string");
        let result = OperationRequest::query_projection(
            version(),
            projection_identity(),
            vec![oversized],
            NonZeroU16::new(10).expect("nonzero rows"),
        );
        assert_eq!(
            result,
            Err(OperationRequestError::InvalidProjectionSelector)
        );

        let value = CanonicalValue::Bool(true);
        let request = OperationRequest::query_projection(
            version(),
            projection_identity(),
            vec![value.clone()],
            NonZeroU16::new(10).expect("nonzero rows"),
        )
        .expect("bounded selector");
        let OperationKind::QueryProjection {
            leading_components, ..
        } = request.0
        else {
            panic!("query constructor must retain query facts");
        };
        assert_eq!(leading_components, vec![value]);
    }

    #[test]
    fn outcome_resolution_proof_binds_the_stored_contract_version() {
        let first = OperationRequest::resolve_command_outcome(
            lineage(),
            ContractVersion::new(1).expect("nonzero version"),
            command(),
            actor_id(),
            TenantScope::Global,
            partition(),
        );
        let second = OperationRequest::resolve_command_outcome(
            lineage(),
            ContractVersion::new(2).expect("nonzero version"),
            command(),
            actor_id(),
            TenantScope::Global,
            partition(),
        );
        assert_ne!(first, second);
    }

    #[test]
    fn deployment_proof_binds_bundle_and_expected_active_version() {
        let first = OperationRequest::deploy_contract(lineage(), version(), bundle_hash(1), None);
        let different_bundle =
            OperationRequest::deploy_contract(lineage(), version(), bundle_hash(2), None);
        let different_expectation = OperationRequest::deploy_contract(
            lineage(),
            version(),
            bundle_hash(1),
            Some(version()),
        );
        assert_ne!(first, different_bundle);
        assert_ne!(first, different_expectation);
    }

    #[test]
    fn consumer_authority_separates_delivery_from_seek_and_retirement() {
        let consume = OperationRequest::consume_event_stream(
            event_consumer_target(),
            NonZeroU16::new(10).expect("nonzero"),
        );
        let seek = OperationRequest::seek_event_stream_consumer(event_consumer_target());
        let retire = OperationRequest::retire_event_stream_consumer(event_consumer_target());

        assert!(matches!(
            consume.permission_requirement(),
            Some(PermissionRequirement::Exact(
                CapabilityPermissionV1::ConsumeEventStream(..)
            ))
        ));
        for request in [seek, retire] {
            assert!(matches!(
                request.permission_requirement(),
                Some(PermissionRequirement::Exact(
                    CapabilityPermissionV1::SeekEventStreamConsumer(..)
                ))
            ));
        }
    }

    #[test]
    fn consumer_target_binds_parameters_name_and_partition() {
        let baseline = event_consumer_target();
        let different_parameter = EventConsumerOperationTarget::new(
            lineage(),
            version(),
            bundle_hash(4),
            ReactiveModuleHash::from_bytes([10; 32]),
            ReactiveOperationName::new("WorkspaceEvents").expect("operation"),
            QueryParameterHash::from_bytes([12; 32]),
            EventConsumerName::new("worker-1").expect("consumer"),
            OperationTenantScope::global_only(),
            partition(),
        );
        let different_name = EventConsumerOperationTarget::new(
            lineage(),
            version(),
            bundle_hash(4),
            ReactiveModuleHash::from_bytes([10; 32]),
            ReactiveOperationName::new("WorkspaceEvents").expect("operation"),
            QueryParameterHash::from_bytes([11; 32]),
            EventConsumerName::new("worker-2").expect("consumer"),
            OperationTenantScope::global_only(),
            partition(),
        );

        assert_ne!(baseline, different_parameter);
        assert_ne!(baseline, different_name);
    }
}
