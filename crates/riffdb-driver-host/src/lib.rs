//! Long-lived, application-only host for RiffDB target-language drivers.

#![forbid(unsafe_code)]

mod catalog;
mod config;
mod host;
mod operator_config;
mod operator_host;
mod operator_protocol;
mod operator_socket;
mod protocol;
mod protocol_core;
mod socket;

pub use catalog::{
    ApplicationCatalog, CatalogError, OperationKind, OperationSpec, ReactionSpec, ReactiveKind,
    VectorInspectionKind, VectorInspectionSpec,
};
pub use config::{DriverRuntime, DriverRuntimeError};
pub use host::{
    DRIVER_ERROR_REGISTRY_HASH, DRIVER_IDENTITY, DRIVER_VALUE_REGISTRY_HASH, DriverErrorCode,
    DriverHost, DriverHostError, DriverPool, HandshakeIdentityField, HandshakeMismatch,
    HandshakeRefusal,
};
pub use operator_config::{OperatorDriverRuntime, OperatorRuntimeError};
pub use operator_host::OperatorDriverHost;
pub use operator_protocol::{
    MAX_OPERATOR_DRIVER_FRAME_BYTES, OPERATOR_DRIVER_PROTOCOL_VERSION, OperatorDriverRequest,
    OperatorDriverResponse, OperatorFrameCodec, OperatorProtocolError, OperatorReimportOperation,
};
pub use operator_socket::{OperatorDriverSocket, OperatorSocketError};
pub use protocol::{
    DRIVER_PROTOCOL_VERSION, DriverBatchItem, DriverBatchOutcome, DriverDecimal, DriverMoney,
    DriverPackedColumn, DriverQueryConsistency, DriverRequest, DriverResponse, DriverTimestamp,
    DriverValue, DriverVector, FrameCodec, InvokeOptions, MAX_DRIVER_FRAME_BYTES, ProtocolError,
};
pub use protocol_core::{
    BindingError, DriverSocketState, InProcessCommand, InProcessQuery,
    OUTCOME_RECOVERY_UNSUPPORTED_CODE, ProtocolCoreError, QueryDispatchResult,
    VerifiedSocketSession, application_value_to_python_json, classify_application_client_error,
    classify_client_error, classify_driver_error_response, dispatch_command, dispatch_named_query,
    lower_driver_value, normalize_python_value, normalize_python_value_request,
    parse_in_process_command, parse_in_process_query, raise_driver_value,
    validate_driver_role_name,
};
pub use socket::{
    DriverSocket, IgnoreSocketRejections, SocketError, SocketRejection, SocketRejectionObserver,
    SocketRejectionReason,
};

/// Transport-free in-process types retained for the self-contained Python
/// wheel and Node.js N-API native addon (`ADR-0454`). Bindings consume them
/// through this protocol-core module rather than depending on the lower client
/// crate directly.
#[doc(hidden)]
pub mod in_process {
    pub use riffdb_client_rust::{
        ActiveContractIdentity, ApplicationCardinality, ApplicationClientError, ApplicationCommand,
        ApplicationCommandResult, ApplicationContextualBatch, ApplicationContextualReaction,
        ApplicationContract, ApplicationError, ApplicationErrorCode,
        ApplicationEventAcknowledgement, ApplicationEventBatch, ApplicationEventCheckpoint,
        ApplicationEventConsumer, ApplicationEventConsumerPublicStatus,
        ApplicationEventConsumerStatus, ApplicationEventId, ApplicationEventLeaseEvidence,
        ApplicationEventMutationResult, ApplicationEventProgressCursor,
        ApplicationEventPullDisposition, ApplicationLiveQueryStream, ApplicationLiveQueryUpdate,
        ApplicationReactiveOperation, ApplicationRecord, ApplicationValue, AttemptBudget,
        BearerCredential, CallMetadata, ClientError, DatabaseAlias, DetailsFreeStatus,
        EventConsumerOptions, LiveQueryCursor, LiveQueryPatchOperation, NamedQuery,
        NamedQueryResult, PublicError, QueryOptions, StableApplicationClient, TraceParent,
        VectorStateInspection, VectorStateInspectionKind, VectorStateInspectionResult, app_v1,
        load_protected_bearer_credential, raise_query_result, raise_value,
    };

    pub use crate::config::compute_remote_identity_hash;
    pub use crate::host::{
        acknowledgements as raise_event_acknowledgements,
        application_error_response as application_error_to_driver_response,
        command_result_to_driver_response, local_error as local_driver_error,
        mutation_result as raise_event_mutation_result, parse_checkpoint as parse_event_checkpoint,
        query_dispatch_to_driver_response, raise_consumer_public_status, raise_contextual_batch,
        raise_event_batch, raise_live_update, take_lease as parse_event_lease,
        take_leases as parse_event_leases,
        vector_inspection_response as vector_inspection_to_driver_response,
    };
    pub use crate::protocol_core::is_saga_by_identity_input;
}
