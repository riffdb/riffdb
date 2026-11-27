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

//! Engine-neutral semantic storage contracts for RiffDB.

pub use riffdb_types::IndexEpochPosition;

pub mod admission;
pub mod application_export;
mod application_export_compact;
mod application_export_ledger;
pub mod application_installation;
pub mod archive;
pub mod archive_manifest;
pub mod archive_restore_selection;
pub mod audit;
pub mod authoritative;
pub mod authoritative_catalog;
pub mod authoritative_catalog_v2;
pub mod authoritative_catalog_v3;
pub mod backup;
pub mod bounds;
pub mod capability;
pub mod catalog;
pub mod changelog;
pub mod changelog_v2;
pub mod changelog_v3;
pub mod columnar_control;
pub mod command;
pub mod command_capsule;
pub mod command_prefix;
mod command_prefix_codec;
pub mod command_segment;
pub mod command_txn;
pub mod composite_view;
pub mod consumer;
pub mod contract_migration;
pub mod control_store;
pub mod durable_format;
pub mod entity_snapshot;
pub mod entity_transition;
pub mod error;
pub mod event_policy_admission;
pub mod event_route;
pub mod identity;
pub mod integrity;
mod local_outbox_archive;
mod locator_segment_admission;
#[doc(hidden)]
pub use locator_segment_admission::{
    locator_segment_decode_work_bound_v1, projection_source_command_decode_work_bound_v1,
};
pub mod migration;
pub mod online_migration;
pub mod outbox;
mod outbox_claim_group;
mod outbox_success_group;
pub mod owned_snapshot;
pub mod plan;
pub mod projection;
pub mod projection_mean;
pub mod projection_schema;
mod source_row_root;
pub use source_row_root::*;

pub mod projection_source;
pub mod proto_codec;
pub mod query_module;
pub mod reactive_module;
pub mod records;
pub mod replication_administration;
mod replication_epoch_step;
mod replication_follower_acknowledgement;
pub mod replication_primary_admission;
mod replication_primary_fence_evidence;
pub mod replication_promotion;
#[cfg(any(test, feature = "test-fixtures"))]
mod reserved_catalogs;
pub mod retention;
pub mod saga;
pub mod schema_binding;
pub mod sequence;
pub mod snapshot;
pub mod startup;
pub mod validated_prefix_checkpoint;
pub mod vector_evidence;

pub use admission::*;
pub use application_export::*;
pub use application_export_compact::*;
pub use application_export_ledger::*;
pub use application_installation::*;
pub use archive::*;
pub use archive_manifest::*;
pub use archive_restore_selection::*;
pub use audit::*;
pub use authoritative::*;
pub use authoritative_catalog::*;
pub use authoritative_catalog_v2::*;
pub use authoritative_catalog_v3::*;
pub use backup::*;
pub use bounds::*;
pub use capability::*;
pub use catalog::*;
pub use changelog::*;
pub use changelog_v2::*;
pub use changelog_v3::*;
pub use columnar_control::*;
pub use command::*;
pub use command_capsule::*;
pub use command_prefix::*;
pub use command_segment::*;
pub use command_txn::*;
pub use composite_view::*;
pub use consumer::*;
pub use contract_migration::*;
pub use durable_format::*;
pub use entity_snapshot::*;
pub use entity_transition::*;
pub use error::*;
pub use event_policy_admission::*;
pub use event_route::*;
pub use identity::*;
pub use integrity::*;
pub use local_outbox_archive::*;
pub use migration::*;
pub use online_migration::*;
pub use outbox::*;
pub use outbox_claim_group::*;
pub use outbox_success_group::*;
pub use owned_snapshot::*;
pub use plan::*;
pub use projection::*;
pub use projection_mean::*;
pub use projection_schema::*;
pub use projection_source::*;
pub use proto_codec::*;
pub use query_module::*;
pub use reactive_module::*;
pub use records::*;
pub use replication_administration::*;
pub use replication_epoch_step::{
    EpochStepOutcomeV1, EpochStepPort, EpochStepRefusalV1, EpochStepRequestV1,
    StoredEpochStepAdministrationV1, epoch_step_designation_digest_v1,
};
pub use replication_primary_admission::*;
pub use replication_primary_fence_evidence::{
    PrimaryFenceSourceEvidenceV1, PrimaryFenceSourceEvidenceV2,
};
pub use replication_promotion::*;
pub use retention::*;
pub use saga::*;
pub use schema_binding::*;
pub use sequence::*;
pub use snapshot::*;
pub use startup::*;
pub use validated_prefix_checkpoint::*;
pub use vector_evidence::*;

#[doc(hidden)]
pub use replication_follower_acknowledgement::ReplicationFollowerAcknowledgementV3;

mod native_catalog_transition;
mod native_transition_audit;
mod native_transition_bytes;
mod source_inheritance;
pub use native_catalog_transition::*;
pub use native_transition_audit::*;
pub use native_transition_bytes::*;
pub use source_inheritance::*;
#[cfg(test)]
mod native_transition_tests;
