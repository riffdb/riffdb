#![forbid(unsafe_code)]

//! Closed declarative inventory for every public RiffDB operation.
//!
//! This leaf crate is data only: declarations grant no authority and perform
//! no validation or I/O. Offline generators consume the inventory and emit
//! adapters into their owning crates.

use riffdb_types::{
    CapabilityPermissionKindV1, CutoverHoldClassV1, ServiceIngressKindV1, ServiceOperationV1,
};

/// Registry schema version. Advance only with a reviewed generator change.
pub const OPERATION_REGISTRY_VERSION: u32 = 1;

/// Closed idempotency classification used by generated adapters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdempotencyClass {
    /// A nonmutating operation safe to repeat.
    ReadOnly,
    /// A mutation carrying a stable replay identity.
    IdempotentMutation,
    /// A bounded subscription or server-streaming read.
    StreamingRead,
}

/// Closed audience vocabulary for public operations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperationAudience {
    /// Application-authored code and application SDKs.
    Application,
    /// Database operators and administrative tooling.
    Operator,
    /// Authorized agent-facing discovery or invocation.
    Agent,
}

/// ADR-0118 output-redaction classification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutputRedactionClass {
    /// Safe after the service has applied its semantic redaction policy.
    ServiceRedacted,
    /// Operational output requiring operator authorization.
    OperatorProtected,
    /// Opaque token or secret material that adapters must never print.
    Secret,
}

/// Closed field-mapping vocabulary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldMappingKind {
    /// The checked DTO and Protobuf value have the same scalar representation.
    Identity,
    /// A semantic newtype owns construction and validation.
    Newtype,
    /// Bytes cross a textual surface as canonical base64.
    Base64,
    /// A closed enumeration crosses as its stable tag.
    EnumTag,
    /// A nested checked record is mapped recursively.
    NestedRecord,
    /// A repeated value is checked against a declared bound.
    BoundedRepeated,
}

/// One named bound consumed by generated validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BoundDeclaration {
    /// Closed message boundary to which the maximum applies.
    pub target: BoundTarget,
    /// Inclusive maximum.
    pub maximum: usize,
}

/// Closed message boundaries that every operation must declare.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum BoundTarget {
    /// Maximum encoded Protobuf request bytes.
    EncodedRequestBytes,
    /// Maximum encoded Protobuf response or stream-item bytes.
    EncodedResponseBytes,
}

/// One closed root mapping between a Protobuf message and its checked DTO.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FieldMapping {
    /// Protobuf field path, with `$request` or `$response` as the root.
    pub proto_path: &'static str,
    /// Checked DTO field path.
    pub dto_path: &'static str,
    /// Required conversion kind.
    pub kind: FieldMappingKind,
}

/// Complete registry declaration for one public semantic operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OperationDeclaration {
    /// Closed semantic operation identity.
    pub operation: ServiceOperationV1,
    /// Fully qualified Protobuf request message.
    pub proto_request: &'static str,
    /// Fully qualified Protobuf response message or stream item.
    pub proto_response: &'static str,
    /// Checked service request DTO path.
    pub dto_request: &'static str,
    /// Checked service result DTO path.
    pub dto_result: &'static str,
    /// Every bound enforced by the generated public-message exchange.
    pub bounds: &'static [BoundDeclaration],
    /// Trusted ingress kinds permitted to reach the shared service path.
    pub ingress: &'static [ServiceIngressKindV1],
    /// Capability permission checked by the shared authorizer.
    pub permission: CapabilityPermissionKindV1,
    /// Replay classification.
    pub idempotency: IdempotencyClass,
    /// Redaction class of released output.
    pub output_redaction: OutputRedactionClass,
    /// Intended public audiences.
    pub audiences: &'static [OperationAudience],
    /// Closed message-root mappings; field expansion is descriptor-driven.
    pub field_map: &'static [FieldMapping],
    /// How the operation meets an open cutover proposal (`ADR-0380`
    /// decision 3); generated into `ServiceOperationV1::cutover_hold_class`.
    pub cutover_hold: CutoverHoldClassV1,
}

const ALL_INGRESS: &[ServiceIngressKindV1] = &ServiceIngressKindV1::ALL;
const APP_AUDIENCE: &[OperationAudience] = &[OperationAudience::Application];
const OPERATOR_AUDIENCE: &[OperationAudience] = &[OperationAudience::Operator];
const AGENT_AUDIENCE: &[OperationAudience] =
    &[OperationAudience::Application, OperationAudience::Agent];
const STANDARD_EXCHANGE_BOUNDS: &[BoundDeclaration] = &[
    BoundDeclaration {
        target: BoundTarget::EncodedRequestBytes,
        maximum: 1_048_576,
    },
    BoundDeclaration {
        target: BoundTarget::EncodedResponseBytes,
        maximum: 4_194_304,
    },
];
const COMMAND_EXCHANGE_BOUNDS: &[BoundDeclaration] = &[
    BoundDeclaration {
        target: BoundTarget::EncodedRequestBytes,
        maximum: 8_388_608,
    },
    BoundDeclaration {
        target: BoundTarget::EncodedResponseBytes,
        maximum: 4_194_304,
    },
];
const CONTRACT_MIGRATION_EXCHANGE_BOUNDS: &[BoundDeclaration] = &[
    BoundDeclaration {
        target: BoundTarget::EncodedRequestBytes,
        maximum: 33_554_432,
    },
    BoundDeclaration {
        target: BoundTarget::EncodedResponseBytes,
        maximum: 4_194_304,
    },
];
const APPLICATION_BUNDLE_EXCHANGE_BOUNDS: &[BoundDeclaration] = &[
    BoundDeclaration {
        target: BoundTarget::EncodedRequestBytes,
        maximum: 4_325_376,
    },
    BoundDeclaration {
        target: BoundTarget::EncodedResponseBytes,
        maximum: 4_194_304,
    },
];
const REPLICATION_EXCHANGE_BOUNDS: &[BoundDeclaration] = &[
    BoundDeclaration {
        target: BoundTarget::EncodedRequestBytes,
        maximum: 1024,
    },
    BoundDeclaration {
        target: BoundTarget::EncodedResponseBytes,
        maximum: 32 * 1024 * 1024 + 1024,
    },
];
const ROOT_FIELD_MAP: &[FieldMapping] = &[
    FieldMapping {
        proto_path: "$request",
        dto_path: "request",
        kind: FieldMappingKind::NestedRecord,
    },
    FieldMapping {
        proto_path: "$response",
        dto_path: "result",
        kind: FieldMappingKind::NestedRecord,
    },
];

macro_rules! declaration_with_types_and_bounds {
    ($operation:ident, $package:literal, $request:literal, $response:literal,
     $dto_request:expr, $dto_result:expr, $bounds:ident,
     $permission:ident, $idempotency:ident, $redaction:ident, $audience:ident,
     $hold:ident) => {
        OperationDeclaration {
            operation: ServiceOperationV1::$operation,
            proto_request: concat!($package, ".", $request),
            proto_response: concat!($package, ".", $response),
            dto_request: $dto_request,
            dto_result: $dto_result,
            bounds: $bounds,
            ingress: ALL_INGRESS,
            permission: CapabilityPermissionKindV1::$permission,
            idempotency: IdempotencyClass::$idempotency,
            output_redaction: OutputRedactionClass::$redaction,
            audiences: $audience,
            field_map: ROOT_FIELD_MAP,
            cutover_hold: CutoverHoldClassV1::$hold,
        }
    };
}

macro_rules! declaration_with_types {
    ($operation:ident, $package:literal, $request:literal, $response:literal,
     $dto_request:expr, $dto_result:expr,
     $permission:ident, $idempotency:ident, $redaction:ident, $audience:ident,
     $hold:ident) => {
        declaration_with_types_and_bounds!(
            $operation,
            $package,
            $request,
            $response,
            $dto_request,
            $dto_result,
            STANDARD_EXCHANGE_BOUNDS,
            $permission,
            $idempotency,
            $redaction,
            $audience,
            $hold
        )
    };
}

macro_rules! declaration {
    ($operation:ident, $package:literal, $request:literal, $response:literal,
     $permission:ident, $idempotency:ident, $redaction:ident, $audience:ident,
     $hold:ident) => {
        declaration_with_types!(
            $operation,
            $package,
            $request,
            $response,
            concat!("riffdb_service::", $request),
            concat!("riffdb_service::", stringify!($operation), "Result"),
            $permission,
            $idempotency,
            $redaction,
            $audience,
            $hold
        )
    };
}

/// Exactly one declaration per [`ServiceOperationV1`], in stable tag order.
pub const OPERATIONS: [OperationDeclaration; 67] = [
    declaration_with_types!(
        ValidateContract,
        "riffdb.v1",
        "ValidateContractRequest",
        "ValidateContractResponse",
        "riffdb_service::ValidateContractRequest",
        "riffdb_service::ContractValidationResult",
        ValidateContract,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        ExplainCommand,
        "riffdb.v1",
        "ExplainCommandRequest",
        "ExplainCommandResponse",
        ExplainCommand,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        DeployContract,
        "riffdb.v1",
        "DeployContractRequest",
        "DeployContractResponse",
        DeployContract,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        GetActiveContract,
        "riffdb.v1",
        "GetActiveContractRequest",
        "GetActiveContractResponse",
        ReadContract,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        GetContractVersion,
        "riffdb.v1",
        "GetContractVersionRequest",
        "GetContractVersionResponse",
        ReadContract,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration_with_types_and_bounds!(
        ExecuteCommand,
        "riffdb.v1",
        "ExecuteCommandRequest",
        "ExecuteCommandResponse",
        "riffdb_service::ExecuteCommandRequest",
        "riffdb_service::ExecuteCommandResult",
        COMMAND_EXCHANGE_BOUNDS,
        InvokeCommand,
        IdempotentMutation,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        ResolveCommandOutcome,
        "riffdb.v1",
        "GetOutcomeRequest",
        "GetOutcomeResponse",
        "riffdb_service::ResolveCommandOutcomeRequest",
        "riffdb_service::ResolveCommandOutcomeResult",
        InvokeCommand,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        GetEntity,
        "riffdb.v1",
        "GetEntityRequest",
        "GetEntityResponse",
        ReadEntity,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        ScanIndex,
        "riffdb.v1",
        "ScanIndexRequest",
        "ScanIndexResponse",
        ScanIndex,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        QueryProjection,
        "riffdb.v1",
        "QueryProjectionRequest",
        "QueryProjectionResponse",
        QueryProjection,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        GetProjectionStatus,
        "riffdb.v1",
        "GetProjectionStatusRequest",
        "GetProjectionStatusResponse",
        ReadProjectionStatus,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        GetCommit,
        "riffdb.v1",
        "GetCommitRequest",
        "GetCommitResponse",
        ReadCommit,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration!(
        ScanCommits,
        "riffdb.v1",
        "ScanCommitsRequest",
        "ScanCommitsResponse",
        ScanCommits,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        SubscribeToCommits,
        "riffdb.v1",
        "SubscribeCommitsRequest",
        "CommitNotification",
        "riffdb_service::SubscribeToCommitsRequest",
        "riffdb_service::SubscribeToCommitsResult",
        SubscribeCommits,
        StreamingRead,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration!(
        TraceProvenance,
        "riffdb.v1",
        "TraceProvenanceRequest",
        "TraceProvenanceResponse",
        ReadProvenance,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetHealth,
        "riffdb.v1",
        "HealthRequest",
        "HealthResponse",
        "riffdb_service::HealthRequest",
        "riffdb_service::HealthResult",
        ReadHealth,
        ReadOnly,
        ServiceRedacted,
        OPERATOR_AUDIENCE,
        Read
    ),
    declaration_with_types!(
        GetStatistics,
        "riffdb.v1",
        "StatsRequest",
        "StatsResponse",
        "riffdb_service::StatisticsRequest",
        "riffdb_service::StatisticsResult",
        ReadStatistics,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        CreateCapability,
        "riffdb.v1",
        "CreateCapabilityRequest",
        "CreateCapabilityResponse",
        "riffdb_service::CreateCapabilityInvocation",
        "riffdb_service::CreateCapabilityResult",
        CreateCapability,
        IdempotentMutation,
        Secret,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        RevokeCapability,
        "riffdb.v1",
        "RevokeCapabilityRequest",
        "RevokeCapabilityResponse",
        RevokeCapability,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        ListPendingOutboxDeliveries,
        "riffdb.v1",
        "ListPendingOutboxDeliveriesRequest",
        "ListPendingOutboxDeliveriesResponse",
        InspectOutbox,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        DiscoverCommandTools,
        "riffdb.v1",
        "DiscoverCommandToolsRequest",
        "DiscoverCommandToolsResponse",
        ReadContract,
        ReadOnly,
        ServiceRedacted,
        AGENT_AUDIENCE,
        Read
    ),
    declaration!(
        DiscoverResources,
        "riffdb.v1",
        "DiscoverResourcesRequest",
        "DiscoverResourcesResponse",
        ReadContract,
        ReadOnly,
        ServiceRedacted,
        AGENT_AUDIENCE,
        Read
    ),
    declaration_with_types!(
        DescribeContract,
        "riffdb.app.v1",
        "DescribeContractRequest",
        "DescribeContractResponse",
        "riffdb_service::SymbolicContractSelector",
        "riffdb_service::DescribeSymbolicContractResult",
        ReadContract,
        ReadOnly,
        ServiceRedacted,
        AGENT_AUDIENCE,
        Read
    ),
    declaration_with_types!(
        CheckQuery,
        "riffdb.app.v1",
        "CheckQueryRequest",
        "CheckQueryResponse",
        "riffdb_service::CompileSymbolicQueryRequest",
        "riffdb_service::CheckSymbolicQueryResult",
        CheckAdHocQuery,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration_with_types!(
        ExplainQuery,
        "riffdb.app.v1",
        "ExplainQueryRequest",
        "ExplainQueryResponse",
        "riffdb_service::CompileSymbolicQueryRequest",
        "riffdb_service::ExplainSymbolicQueryResult",
        ExplainAdHocQuery,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration_with_types!(
        ExecuteQuery,
        "riffdb.app.v1",
        "ExecuteQueryRequest",
        "ExecuteQueryResponse",
        "riffdb_service::ExecuteSymbolicQueryRequest",
        "riffdb_service::ExecuteSymbolicQueryResult",
        ExecuteAdHocQuery,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        DeployQueryModule,
        "riffdb.app.v1",
        "DeployQueryModuleRequest",
        "DeployQueryModuleResponse",
        DeployContract,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types_and_bounds!(
        ApplyContractMigration,
        "riffdb.v1",
        "ApplyContractMigrationRequest",
        "ApplyContractMigrationResponse",
        "riffdb_service::ApplyContractMigrationRequest",
        "riffdb_service::ContractMigrationStartResult",
        CONTRACT_MIGRATION_EXCHANGE_BOUNDS,
        MigrateContract,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        DescribeEvent,
        "riffdb.v1",
        "DescribeEventRequest",
        "DescribeEventResponse",
        ConsumeEventStream,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        ReplayEvents,
        "riffdb.v1",
        "ReplayEventsRequest",
        "ReplayEventsResponse",
        ConsumeEventStream,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration!(
        TailEvents,
        "riffdb.v1",
        "TailEventsRequest",
        "TailEventsResponse",
        ConsumeEventStream,
        StreamingRead,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration!(
        ExecuteProjectedQuery,
        "riffdb.app.v1",
        "ExecuteProjectedQueryRequest",
        "ExecuteProjectedQueryResponse",
        ExecuteNamedQuery,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        DeployReactiveModule,
        "riffdb.app.v1",
        "DeployReactiveModuleRequest",
        "DeployReactiveModuleResponse",
        DeployContract,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        ConsumeEventStream,
        "riffdb.v1",
        "ConsumeEventStreamRequest",
        "ConsumeEventStreamResponse",
        ConsumeEventStream,
        StreamingRead,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        AcknowledgeEventStream,
        "riffdb.v1",
        "AcknowledgeEventStreamRequest",
        "AcknowledgeEventStreamResponse",
        "riffdb_service::AcknowledgeEventStreamRequest",
        "riffdb_service::AcknowledgeEventStreamResult",
        ConsumeEventStream,
        IdempotentMutation,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        NegativeAcknowledgeEventStream,
        "riffdb.v1",
        "NegativeAcknowledgeEventStreamRequest",
        "EventConsumerMutationResponse",
        "riffdb_service::NegativeAcknowledgeEventStreamRequest",
        "riffdb_service::EventConsumerMutationResult",
        ConsumeEventStream,
        IdempotentMutation,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        SeekEventStreamConsumer,
        "riffdb.v1",
        "SeekEventStreamConsumerRequest",
        "EventConsumerMutationResponse",
        "riffdb_service::SeekEventStreamConsumerRequest",
        "riffdb_service::EventConsumerMutationResult",
        SeekEventStreamConsumer,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        RetireEventStreamConsumer,
        "riffdb.v1",
        "RetireEventStreamConsumerRequest",
        "EventConsumerMutationResponse",
        "riffdb_service::EventConsumerSelection",
        "riffdb_service::EventConsumerMutationResult",
        SeekEventStreamConsumer,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetEventStreamConsumerStatus,
        "riffdb.v1",
        "GetEventStreamConsumerStatusRequest",
        "GetEventStreamConsumerStatusResponse",
        "riffdb_service::EventConsumerSelection",
        "core::option::Option<riffdb_service::EventConsumerPublicStatus>",
        ConsumeEventStream,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        WatchNamedQuery,
        "riffdb.v1",
        "WatchNamedQueryRequest",
        "LiveQueryUpdate",
        "riffdb_service::WatchLiveNamedQueryRequest",
        "riffdb_service::WatchLiveNamedQueryResult",
        WatchNamedQuery,
        StreamingRead,
        ServiceRedacted,
        APP_AUDIENCE,
        Read
    ),
    declaration!(
        ConsumeContextualSubscription,
        "riffdb.v1",
        "ConsumeContextualSubscriptionRequest",
        "ConsumeContextualSubscriptionResponse",
        ConsumeContextualSubscription,
        StreamingRead,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        AcknowledgeContextualSubscription,
        "riffdb.v1",
        "AcknowledgeContextualSubscriptionRequest",
        "EventConsumerMutationResponse",
        "riffdb_service::EventConsumerLeaseSelection",
        "riffdb_service::EventConsumerMutationResult",
        ConsumeContextualSubscription,
        IdempotentMutation,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        NegativeAcknowledgeContextualSubscription,
        "riffdb.v1",
        "NegativeAcknowledgeContextualSubscriptionRequest",
        "EventConsumerMutationResponse",
        "riffdb_service::NegativeAcknowledgeEventStreamRequest",
        "riffdb_service::EventConsumerMutationResult",
        ConsumeContextualSubscription,
        IdempotentMutation,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetContextualSubscriptionStatus,
        "riffdb.v1",
        "GetContextualSubscriptionStatusRequest",
        "GetEventStreamConsumerStatusResponse",
        "riffdb_service::EventConsumerSelection",
        "core::option::Option<riffdb_service::EventConsumerPublicStatus>",
        ConsumeContextualSubscription,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types_and_bounds!(
        ExecuteContextualReaction,
        "riffdb.v1",
        "ExecuteContextualReactionRequest",
        "ExecuteCommandResponse",
        "riffdb_service::ExecuteContextualReactionRequest",
        "riffdb_service::ExecuteCommandResult",
        COMMAND_EXCHANGE_BOUNDS,
        ConsumeContextualSubscription,
        IdempotentMutation,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetReactiveWakeup,
        "riffdb.v1",
        "GetReactiveWakeupRequest",
        "GetReactiveWakeupResponse",
        "()",
        "riffdb_service::GetReactiveWakeupResult",
        WatchNamedQuery,
        ReadOnly,
        ServiceRedacted,
        APP_AUDIENCE,
        Write
    ),
    declaration_with_types_and_bounds!(
        StartApplicationInstallation,
        "riffdb.v1",
        "StartApplicationInstallationRequest",
        "StartApplicationInstallationResponse",
        "riffdb_service::StartApplicationInstallationRequest",
        "riffdb_service::ApplicationInstallationOperationResult",
        APPLICATION_BUNDLE_EXCHANGE_BOUNDS,
        InstallApplication,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        GetApplicationInstallation,
        "riffdb.v1",
        "GetApplicationInstallationRequest",
        "GetApplicationInstallationResponse",
        InstallApplication,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        StartApplicationExport,
        "riffdb.v1",
        "StartApplicationExportRequest",
        "StartApplicationExportResponse",
        "riffdb_service::StartApplicationExportRequest",
        "riffdb_service::ApplicationExportStartResultV1",
        InstallApplication,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetApplicationExportPage,
        "riffdb.v1",
        "GetApplicationExportPageRequest",
        "GetApplicationExportPageResponse",
        "riffdb_service::GetApplicationExportPageRequest",
        "riffdb_service::ApplicationExportPageV1",
        InstallApplication,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetApplicationExport,
        "riffdb.v1",
        "GetApplicationExportRequest",
        "GetApplicationExportResponse",
        "riffdb_service::ApplicationExportOperationRequest",
        "riffdb_service::GetApplicationExportResultV1",
        InstallApplication,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        CancelApplicationExport,
        "riffdb.v1",
        "CancelApplicationExportRequest",
        "CancelApplicationExportResponse",
        "riffdb_service::ApplicationExportOperationRequest",
        "riffdb_service::GetApplicationExportResultV1",
        InstallApplication,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        StartApplicationReimport,
        "riffdb.v1",
        "StartApplicationReimportRequest",
        "StartApplicationReimportResponse",
        "riffdb_service::StartApplicationReimportRequestV1",
        "riffdb_service::ApplicationReimportOperationResultV1",
        InstallApplication,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types_and_bounds!(
        ApplyApplicationReimportPage,
        "riffdb.v1",
        "ApplyApplicationReimportPageRequest",
        "ApplyApplicationReimportPageResponse",
        "riffdb_service::ApplyApplicationReimportPageRequestV1",
        "riffdb_service::ApplicationReimportOperationResultV1",
        APPLICATION_BUNDLE_EXCHANGE_BOUNDS,
        InstallApplication,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        GetApplicationReimport,
        "riffdb.v1",
        "GetApplicationReimportRequest",
        "GetApplicationReimportResponse",
        "riffdb_service::ApplicationReimportOperationRequestV1",
        "riffdb_service::GetApplicationReimportResultV1",
        InstallApplication,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration_with_types!(
        CancelApplicationReimport,
        "riffdb.v1",
        "CancelApplicationReimportRequest",
        "CancelApplicationReimportResponse",
        "riffdb_service::ApplicationReimportOperationRequestV1",
        "riffdb_service::GetApplicationReimportResultV1",
        InstallApplication,
        IdempotentMutation,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Write
    ),
    declaration!(
        InspectVectorState,
        "riffdb.app.v1",
        "InspectVectorStateRequest",
        "InspectVectorStateResponse",
        InspectVectorState,
        ReadOnly,
        OperatorProtected,
        OPERATOR_AUDIENCE,
        Read
    ),
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            RegisterFollower,
            "riffdb.v1",
            "RegisterFollowerRequest",
            "RegisterFollowerResponse",
            AdministerCapabilities,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Write
        )
    },
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            RetireFollower,
            "riffdb.v1",
            "RetireFollowerRequest",
            "RetireFollowerResponse",
            AdministerCapabilities,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Write
        )
    },
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            FenceReplicationPrimary,
            "riffdb.v1",
            "FenceReplicationPrimaryRequest",
            "FenceReplicationPrimaryResponse",
            FenceReplicationPrimary,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Control
        )
    },
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration_with_types_and_bounds!(
            StreamChangelog,
            "riffdb.v1",
            "ReplicationStreamRequest",
            "StreamChangelogResponse",
            "riffdb_service::ReplicationRequest",
            "riffdb_service::ReplicationSubscription",
            REPLICATION_EXCHANGE_BOUNDS,
            ReplicateChangelog,
            StreamingRead,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Control
        )
    },
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            PromoteFollower,
            "riffdb.v1",
            "PromoteFollowerRequest",
            "PromoteFollowerResponse",
            AdministerCapabilities,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Control
        )
    },
    // Input-bound outcome recovery: the request is the original command
    // submission, so it carries the command bounds. It is an SDK transport
    // call, never an MCP or REST surface.
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration_with_types_and_bounds!(
            RecoverCommandOutcome,
            "riffdb.v1",
            "ExecuteCommandRequest",
            "GetOutcomeResponse",
            "riffdb_service::ExecuteCommandRequest",
            "riffdb_service::ResolveCommandOutcomeResult",
            COMMAND_EXCHANGE_BOUNDS,
            InvokeCommand,
            ReadOnly,
            ServiceRedacted,
            APP_AUDIENCE,
            Write
        )
    },
    // Operator abandon of one stuck saga (`ADR-0381` decision 9): the
    // administration gRPC surface and the CLI only, never MCP or the
    // application SDK surface. The service authorizes it as an unscoped
    // full-role orchestrator of the saga's role (`ExecuteSaga`).
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration_with_types!(
            AbandonSaga,
            "riffdb.v1",
            "AbandonSagaRequest",
            "AbandonSagaResponse",
            "riffdb_service::AbandonSagaRequest",
            "riffdb_service::GetSagaResult",
            ExecuteSaga,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Write
        )
    },
    // Operator acknowledgement of a retired promotion's lost external receipt
    // (`ADR-0379` decision 11): the administration gRPC surface and the CLI
    // only, never MCP or the application SDK surface. It reuses promotion's
    // administration authority and only quiets the standing finding.
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            AcknowledgePromotionReceiptLoss,
            "riffdb.v1",
            "AcknowledgePromotionReceiptLossRequest",
            "AcknowledgePromotionReceiptLossResponse",
            AdministerCapabilities,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Write
        )
    },
    // The cluster operator surface (`ADR-0387` decision 12): the
    // administration gRPC surface and the CLI only, never MCP or the
    // application SDK surface, under promotion's administration authority.
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            GetClusterStatus,
            "riffdb.v1",
            "GetClusterStatusRequest",
            "GetClusterStatusResponse",
            AdministerCapabilities,
            ReadOnly,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Write
        )
    },
    OperationDeclaration {
        ingress: &[
            ServiceIngressKindV1::Grpc,
            ServiceIngressKindV1::InProcessTestComparison,
        ],
        ..declaration!(
            ChangeCluster,
            "riffdb.v1",
            "ChangeClusterRequest",
            "ChangeClusterResponse",
            AdministerCapabilities,
            IdempotentMutation,
            OperatorProtected,
            OPERATOR_AUDIENCE,
            Control
        )
    },
];

/// Complete registry declaration for one public receipted offline-maintenance
/// RPC (ADR-0203 Decision 2, Amendment 1).
///
/// It is keyed only by its fully qualified service/method identity and is
/// deliberately distinct from [`ServiceOperationV1`]: these operations add no
/// durable audit operation or tag, because the external maintenance receipt
/// is their sole audit record. The declaration is not an exemption from
/// generation or coverage, and it admits exactly gRPC ingress: the CLI is a
/// gRPC client, and MCP and in-process comparison are never public ingress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MaintenanceOperationDeclaration {
    /// Fully qualified `package.Service/Method` identity.
    pub method: &'static str,
    /// Fully qualified Protobuf request message.
    pub proto_request: &'static str,
    /// Fully qualified Protobuf response message.
    pub proto_response: &'static str,
    /// Checked service request DTO path.
    pub dto_request: &'static str,
    /// Checked service result DTO path.
    pub dto_result: &'static str,
    /// Every bound enforced by the generated public-message exchange.
    pub bounds: &'static [BoundDeclaration],
    /// Trusted ingress kinds permitted to reach the shared service path.
    pub ingress: &'static [ServiceIngressKindV1],
    /// Capability permission checked by the shared authorizer.
    pub permission: CapabilityPermissionKindV1,
    /// Replay classification.
    pub idempotency: IdempotencyClass,
    /// Redaction class of released output.
    pub output_redaction: OutputRedactionClass,
    /// Intended public audiences.
    pub audiences: &'static [OperationAudience],
    /// Closed message-root mappings; field expansion is descriptor-driven.
    pub field_map: &'static [FieldMapping],
}

const GRPC_INGRESS: &[ServiceIngressKindV1] = &[ServiceIngressKindV1::Grpc];

macro_rules! maintenance_declaration {
    ($method:literal, $dto_request:literal, $dto_result:literal, $permission:ident, $idempotency:ident) => {
        MaintenanceOperationDeclaration {
            method: concat!("riffdb.v1.AdminService/", $method),
            proto_request: concat!("riffdb.v1.", $method, "Request"),
            proto_response: concat!("riffdb.v1.", $method, "Response"),
            dto_request: concat!("riffdb_service::", $dto_request),
            dto_result: concat!("riffdb_service::", $dto_result),
            bounds: STANDARD_EXCHANGE_BOUNDS,
            ingress: GRPC_INGRESS,
            permission: CapabilityPermissionKindV1::$permission,
            idempotency: IdempotencyClass::$idempotency,
            output_redaction: OutputRedactionClass::OperatorProtected,
            audiences: OPERATOR_AUDIENCE,
            field_map: ROOT_FIELD_MAP,
        }
    };
}

/// Exactly one declaration per public receipted maintenance, online-migration
/// control, or planned replication demotion RPC, in `AdminService` method order.
pub const MAINTENANCE_OPERATIONS: [MaintenanceOperationDeclaration; 10] = [
    maintenance_declaration!(
        "CreateOfflineBackup",
        "CreateOfflineBackupRequest",
        "OfflineMaintenanceStartResult",
        AdministerCapabilities,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "RestoreOfflineBackup",
        "RestoreOfflineBackupRequest",
        "OfflineMaintenanceStartResult",
        AdministerCapabilities,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "RestoreArchivedBackup",
        "RestoreArchivedBackupRequest",
        "OfflineMaintenanceStartResult",
        AdministerCapabilities,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "RetireOfflineBackup",
        "RetireOfflineBackupRequest",
        "OfflineMaintenanceStartResult",
        AdministerCapabilities,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "GetOfflineMaintenanceOperation",
        "GetOfflineMaintenanceOperationRequest",
        "GetOfflineMaintenanceOperationResult",
        AdministerCapabilities,
        ReadOnly
    ),
    maintenance_declaration!(
        "StartOfflineStorageScrub",
        "StartOfflineStorageScrubRequest",
        "OfflineMaintenanceStartResult",
        AdministerCapabilities,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "PauseContractMigration",
        "PauseContractMigrationRequest",
        "ControlContractMigrationResult",
        MigrateContract,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "ResumeContractMigration",
        "ResumeContractMigrationRequest",
        "ControlContractMigrationResult",
        MigrateContract,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "AbortContractMigration",
        "AbortContractMigrationRequest",
        "ControlContractMigrationResult",
        MigrateContract,
        IdempotentMutation
    ),
    maintenance_declaration!(
        "DemotePrimaryToFollower",
        "DemotePrimaryToFollowerRequest",
        "DemotePrimaryToFollowerResult",
        FenceReplicationPrimary,
        IdempotentMutation
    ),
];

/// Looks up one maintenance declaration by its fully qualified method.
#[must_use]
pub fn maintenance_declaration(method: &str) -> Option<&'static MaintenanceOperationDeclaration> {
    MAINTENANCE_OPERATIONS
        .iter()
        .find(|entry| entry.method == method)
}

/// Looks up one declaration by its stable semantic operation.
#[must_use]
pub fn declaration(operation: ServiceOperationV1) -> &'static OperationDeclaration {
    &OPERATIONS[usize::from(operation.tag() - 1)]
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    // req: REP-005
    #[test]
    fn promotion_is_operator_only_and_reuses_administration_authority() {
        let entry = declaration(ServiceOperationV1::PromoteFollower);
        assert_eq!(entry.operation.tag(), 0x3e);
        assert_eq!(
            entry.permission,
            CapabilityPermissionKindV1::AdministerCapabilities
        );
        assert_eq!(entry.idempotency, IdempotencyClass::IdempotentMutation);
        assert_eq!(entry.audiences, OPERATOR_AUDIENCE);
        assert_eq!(
            entry.output_redaction,
            OutputRedactionClass::OperatorProtected
        );
        assert_eq!(
            entry.ingress,
            &[
                ServiceIngressKindV1::Grpc,
                ServiceIngressKindV1::InProcessTestComparison
            ]
        );
        assert_eq!(entry.proto_request, "riffdb.v1.PromoteFollowerRequest");
        assert_eq!(entry.proto_response, "riffdb.v1.PromoteFollowerResponse");
    }

    // req: PRT-005
    #[test]
    fn receipt_loss_acknowledgement_is_operator_only_grpc_administration() {
        let entry = declaration(ServiceOperationV1::AcknowledgePromotionReceiptLoss);
        assert_eq!(entry.operation.tag(), 0x41);
        assert_eq!(
            entry.permission,
            CapabilityPermissionKindV1::AdministerCapabilities
        );
        assert_eq!(entry.idempotency, IdempotencyClass::IdempotentMutation);
        assert_eq!(entry.audiences, OPERATOR_AUDIENCE);
        assert_eq!(
            entry.output_redaction,
            OutputRedactionClass::OperatorProtected
        );
        assert!(!entry.ingress.contains(&ServiceIngressKindV1::McpHttp));
        assert_eq!(
            entry.proto_request,
            "riffdb.v1.AcknowledgePromotionReceiptLossRequest"
        );
    }

    // req: CPC-010
    #[test]
    fn cluster_operations_are_operator_only_grpc_administration() {
        for (operation, tag, idempotency) in [
            (
                ServiceOperationV1::GetClusterStatus,
                0x42,
                IdempotencyClass::ReadOnly,
            ),
            (
                ServiceOperationV1::ChangeCluster,
                0x43,
                IdempotencyClass::IdempotentMutation,
            ),
        ] {
            let entry = declaration(operation);
            assert_eq!(entry.operation.tag(), tag);
            assert_eq!(
                entry.permission,
                CapabilityPermissionKindV1::AdministerCapabilities
            );
            assert_eq!(entry.idempotency, idempotency);
            assert_eq!(entry.audiences, OPERATOR_AUDIENCE);
            assert!(!entry.ingress.contains(&ServiceIngressKindV1::McpHttp));
            assert!(!entry.ingress.contains(&ServiceIngressKindV1::RestHttp));
        }
    }

    // req: REP-003, REP-005
    #[test]
    fn replication_stream_has_its_own_auditable_service_operation() {
        let entry = OPERATIONS
            .iter()
            .find(|entry| entry.proto_request == "riffdb.v1.ReplicationStreamRequest")
            .expect(
                "authenticated administrative replication needs its own service-audit identity",
            );
        assert_eq!(entry.proto_response, "riffdb.v1.StreamChangelogResponse");
        assert_eq!(
            entry.permission,
            CapabilityPermissionKindV1::ReplicateChangelog
        );
        assert_eq!(entry.idempotency, IdempotencyClass::StreamingRead);
        assert_eq!(entry.operation.tag(), 0x3d);
        assert_eq!(entry.bounds, REPLICATION_EXCHANGE_BOUNDS);
        assert!(!entry.ingress.contains(&ServiceIngressKindV1::McpHttp));
        assert_eq!(entry.audiences, OPERATOR_AUDIENCE);
        assert_eq!(
            entry.output_redaction,
            OutputRedactionClass::OperatorProtected
        );
    }

    // req: REC-008
    #[test]
    fn maintenance_declarations_are_grpc_only_operator_protected_and_unique() {
        let methods = MAINTENANCE_OPERATIONS
            .iter()
            .map(|entry| entry.method)
            .collect::<BTreeSet<_>>();
        assert_eq!(methods.len(), MAINTENANCE_OPERATIONS.len());
        for entry in MAINTENANCE_OPERATIONS {
            assert_eq!(maintenance_declaration(entry.method), Some(&entry));
            assert_eq!(entry.ingress, &[ServiceIngressKindV1::Grpc]);
            let expected_permission = if entry.method.ends_with("ContractMigration") {
                CapabilityPermissionKindV1::MigrateContract
            } else if entry.method.ends_with("DemotePrimaryToFollower") {
                CapabilityPermissionKindV1::FenceReplicationPrimary
            } else {
                CapabilityPermissionKindV1::AdministerCapabilities
            };
            assert_eq!(entry.permission, expected_permission);
            assert_eq!(entry.audiences, OPERATOR_AUDIENCE);
            assert_eq!(
                entry.output_redaction,
                OutputRedactionClass::OperatorProtected
            );
            assert_eq!(entry.bounds, STANDARD_EXCHANGE_BOUNDS);
            // Audit-exempt: no semantic service operation shares its messages.
            assert!(OPERATIONS.iter().all(|operation| {
                operation.proto_request != entry.proto_request
                    && operation.proto_response != entry.proto_response
            }));
        }
        assert_eq!(
            maintenance_declaration("riffdb.v1.AdminService/StartOfflineStorageScrub")
                .map(|entry| entry.idempotency),
            Some(IdempotencyClass::IdempotentMutation)
        );
        assert_eq!(
            maintenance_declaration("riffdb.v1.AdminService/GetOfflineMaintenanceOperation")
                .map(|entry| entry.idempotency),
            Some(IdempotencyClass::ReadOnly)
        );
        assert_eq!(
            maintenance_declaration("riffdb.v1.AdminService/Health"),
            None
        );
    }

    #[test]
    fn registry_inventory_is_exact_complete_and_bounded() {
        assert_eq!(OPERATIONS.len(), ServiceOperationV1::ALL.len());
        let operations = OPERATIONS
            .iter()
            .map(|entry| entry.operation)
            .collect::<BTreeSet<_>>();
        assert_eq!(operations.len(), ServiceOperationV1::ALL.len());
        for operation in ServiceOperationV1::ALL {
            let entry = declaration(operation);
            assert_eq!(entry.operation, operation);
            assert!(!entry.proto_request.is_empty());
            assert!(!entry.proto_response.is_empty());
            assert!(!entry.dto_request.is_empty());
            assert!(!entry.dto_result.is_empty());
            assert!(!entry.bounds.is_empty());
            assert!(!entry.ingress.is_empty());
            assert!(!entry.audiences.is_empty());
            assert!(!entry.field_map.is_empty());
            assert!(entry.bounds.iter().all(|bound| bound.maximum > 0));
            assert!(
                entry
                    .field_map
                    .iter()
                    .all(|field| !field.proto_path.contains('*'))
            );
        }
    }

    #[test]
    fn registry_is_a_leaf_with_closed_bounded_mapping_values() {
        assert_eq!(OPERATION_REGISTRY_VERSION, 1);
        for entry in OPERATIONS {
            let lifecycle = matches!(
                entry.operation,
                ServiceOperationV1::RegisterFollower
                    | ServiceOperationV1::RetireFollower
                    | ServiceOperationV1::FenceReplicationPrimary
                    | ServiceOperationV1::StreamChangelog
                    | ServiceOperationV1::PromoteFollower
                    | ServiceOperationV1::RecoverCommandOutcome
                    | ServiceOperationV1::AbandonSaga
                    | ServiceOperationV1::AcknowledgePromotionReceiptLoss
                    | ServiceOperationV1::GetClusterStatus
                    | ServiceOperationV1::ChangeCluster
            );
            assert_eq!(
                entry.ingress,
                if lifecycle {
                    &[
                        ServiceIngressKindV1::Grpc,
                        ServiceIngressKindV1::InProcessTestComparison,
                    ][..]
                } else {
                    ALL_INGRESS
                }
            );
        }
        for entry in OPERATIONS {
            let bound_targets = entry
                .bounds
                .iter()
                .map(|bound| bound.target)
                .collect::<BTreeSet<_>>();
            assert_eq!(bound_targets.len(), entry.bounds.len());
            assert_eq!(
                bound_targets,
                BTreeSet::from([
                    BoundTarget::EncodedRequestBytes,
                    BoundTarget::EncodedResponseBytes,
                ])
            );
            let paths = entry
                .field_map
                .iter()
                .map(|mapping| mapping.proto_path)
                .collect::<BTreeSet<_>>();
            assert_eq!(paths.len(), entry.field_map.len());
        }
    }

    // req: MIG-022
    #[test]
    fn every_operation_has_its_declared_cutover_hold_class_generated_and_no_mutation_passes() {
        for entry in OPERATIONS {
            assert_eq!(
                entry.operation.cutover_hold_class(),
                entry.cutover_hold,
                "generated class of {:?} is stale; run scripts/generate-operation-adapters",
                entry.operation
            );
            if entry.idempotency == IdempotencyClass::IdempotentMutation {
                assert_ne!(
                    entry.cutover_hold,
                    CutoverHoldClassV1::Read,
                    "{:?} mutates and must not pass an open proposal",
                    entry.operation
                );
            }
        }
        // ADR-0380 decisions 4 and 17: the primary fence and the replication
        // stream never park; writes and quorum-audited reads always do.
        for (operation, class) in [
            (
                ServiceOperationV1::FenceReplicationPrimary,
                CutoverHoldClassV1::Control,
            ),
            (
                ServiceOperationV1::StreamChangelog,
                CutoverHoldClassV1::Control,
            ),
            (
                ServiceOperationV1::ExecuteCommand,
                CutoverHoldClassV1::Write,
            ),
            (ServiceOperationV1::GetCommit, CutoverHoldClassV1::Write),
            (ServiceOperationV1::GetStatistics, CutoverHoldClassV1::Write),
            (
                ServiceOperationV1::AcknowledgeEventStream,
                CutoverHoldClassV1::Write,
            ),
            (ServiceOperationV1::GetEntity, CutoverHoldClassV1::Read),
            (
                ServiceOperationV1::GetActiveContract,
                CutoverHoldClassV1::Read,
            ),
            (ServiceOperationV1::GetHealth, CutoverHoldClassV1::Read),
        ] {
            assert_eq!(operation.cutover_hold_class(), class, "{operation:?}");
        }
    }
}
