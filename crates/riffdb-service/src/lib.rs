#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

//! API-neutral application-service contracts and orchestration.

#[cfg(test)]
extern crate self as riffdb_service;
#[cfg(test)]
#[path = "../../../tests/service/support/mod.rs"]
mod primary_admission_test_support;

mod administration_operations;
mod application;
mod application_error;
mod application_head_wait;
mod audit;
mod columnar_notification;
mod command_census;
pub use command_census::{COMMAND_SERVICE_STAGE_LABELS_V1, command_service_stage_census_v1};
mod cluster_operations;
mod command_operations;
mod commit_operations;
mod consumer_operations;
mod context;
mod contextual;
mod contract_operations;
mod cursor;
mod demotion_operations;
mod dto;
mod enum_coexistence;
mod event_operations;
mod export;
mod export_operations;
mod failure;
mod initial_native_dependency;
mod installation;
mod installation_operations;
mod live_query;
mod maintenance_operations;
mod migration_operations;
mod orchestration;
mod ports;
mod primary_fence;
mod primary_fence_operations;
mod projected_query;
mod promotion;
mod promotion_operations;
mod promotion_receipt_operations;
mod promotion_retry;
mod proposal_audit;
mod query_discovery_operations;
mod read_retry;
mod reimport;
mod reimport_operations;
mod replication_administration;
mod replication_administration_operations;
mod response;
mod saga;
mod saga_operations;
#[cfg(feature = "test-fixtures")]
pub mod saga_test_probe;
mod service;
mod storage_capacity;
pub use storage_capacity::{
    StorageCapacityRefusal, StorageCapacityRefusalReporter, storage_capacity_public_error,
};
mod submitted;
mod symbolic_query;
mod symbolic_query_continuation;
mod wait;

pub use application::*;
pub use application_error::*;
pub use application_head_wait::*;
pub use audit::*;
pub use cluster_operations::*;
pub use columnar_notification::*;
pub use consumer_operations::*;
pub use context::*;
pub use contextual::*;
pub use cursor::*;
pub use demotion_operations::*;
pub use dto::*;
pub use event_operations::*;
pub use export::*;
pub use failure::*;
pub use initial_native_dependency::*;
pub use installation::*;
pub use live_query::*;
pub use maintenance_operations::{
    RecoveryOfflineMaintenanceService, RestoreRetryOfflineMaintenanceService,
};
pub use ports::*;
pub use primary_fence::*;
pub use projected_query::*;
pub use promotion::*;
pub use promotion_operations::*;
pub use promotion_receipt_operations::*;
pub use promotion_retry::SourcePromotionRetryService;
pub use proposal_audit::{
    ProposalAuditDiversion, ProposalAuditDiverted, ProposalAuditPort, ProposalAuditRoute,
    ProposalAuditTicket,
};
pub use reimport::*;
pub use replication_administration::*;
pub use response::*;
pub use saga::*;
mod replication;
pub use replication::*;
pub use riffdb_query_executor::{QueryParameters, QueryResultValue, QueryRow};
pub use service::*;
pub use submitted::*;
pub use symbolic_query::*;
pub use symbolic_query_continuation::{
    HYBRID_RRF_K_CONSTANT_V1, HYBRID_RRF_SCALE_MICRO_V1, HybridRrfCandidateV1,
    HybridRrfRankedRowV1, fuse_vector_and_bm25_rrf_v1,
    join_vector_nearest_with_related_entities_v1,
};

// Process-local observation carrier shared with transport assembly.
pub use riffdb_observability::RequestSpanParent;
