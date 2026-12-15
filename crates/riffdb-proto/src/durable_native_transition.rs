//! Additive catalog-origin/inheritance roles; predecessor entries remain frozen.
use super::*;

pub(super) const AUTHORITATIVE_CATALOG_TRANSITION_V1_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-authoritative-catalog-transition-v1-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-authoritative-catalog-transition-v1-record-bound.bin"
            );
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-authoritative-catalog-transition-v1-record-bound.bin"
            );
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<121>,
        validate_payload::<121, v1::StoredAuthoritativeCatalogTransitionV1>,
    )
    .with_compact_identity(85, 1);
readable_message!(
    v1::StoredAuthoritativeCatalogTransitionV1,
    AUTHORITATIVE_CATALOG_TRANSITION_V1_RECORD_SCHEMA
);
writable_message!(v1::StoredAuthoritativeCatalogTransitionV1);

pub(super) const SOURCE_INHERITANCE_ADMINISTRATION_V1_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredSourceInheritanceAdministrationV1",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-source-inheritance-administration-v1-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-source-inheritance-administration-v1-record-bound.bin"
            );
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-source-inheritance-administration-v1-record-bound.bin"
            );
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<122>,
        validate_payload::<122, v1::StoredSourceInheritanceAdministrationV1>,
    )
    .with_compact_identity(86, 1);
readable_message!(
    v1::StoredSourceInheritanceAdministrationV1,
    SOURCE_INHERITANCE_ADMINISTRATION_V1_RECORD_SCHEMA
);
writable_message!(v1::StoredSourceInheritanceAdministrationV1);

pub(super) const EVENT_CONSUMER_V2_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredEventConsumerV2",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-event-consumer-v2-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-event-consumer-v2-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-event-consumer-v2-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<123>,
        validate_payload::<123, v1::StoredEventConsumerV2>,
    )
    .with_compact_identity(45, 2);
readable_message!(v1::StoredEventConsumerV2, EVENT_CONSUMER_V2_RECORD_SCHEMA);
writable_message!(v1::StoredEventConsumerV2);

pub(super) const SERVICE_AUDIT_V4_RECORD_SCHEMA: RecordSchema<'static> = RecordSchema::new_current(
    "riffdb.storage.v1.ServiceAuditRecordV4",
    SchemaHash::from_bytes(*include_bytes!(
        "../fixtures/durable-service-audit-v4-schema-hash.bin"
    )),
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-service-audit-v4-record-bound.bin");
        [bounds[0], bounds[1], bounds[2], bounds[3]]
    }) as usize,
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-service-audit-v4-record-bound.bin");
        [bounds[4], bounds[5], bounds[6], bounds[7]]
    }) as usize,
    preflight_payload::<124>,
    validate_payload::<124, v1::ServiceAuditRecordV4>,
)
.with_compact_identity(22, 4);
readable_message!(v1::ServiceAuditRecordV4, SERVICE_AUDIT_V4_RECORD_SCHEMA);
writable_message!(v1::ServiceAuditRecordV4);

pub(super) const PROJECTION_STATE_V2_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredProjectionStateV2",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-projection-state-v2-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-projection-state-v2-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-projection-state-v2-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<125>,
        validate_payload::<125, v1::StoredProjectionStateV2>,
    )
    .with_compact_identity(24, 2);
readable_message!(
    v1::StoredProjectionStateV2,
    PROJECTION_STATE_V2_RECORD_SCHEMA
);
writable_message!(v1::StoredProjectionStateV2);

/// The service-audit record that carries a saga target (`ADR-0381`
/// decisions 9 and 10); only a catalog V3 store writes it.
pub(super) const SERVICE_AUDIT_V5_RECORD_SCHEMA: RecordSchema<'static> = RecordSchema::new_current(
    "riffdb.storage.v1.ServiceAuditRecordV5",
    SchemaHash::from_bytes(*include_bytes!(
        "../fixtures/durable-service-audit-v5-schema-hash.bin"
    )),
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-service-audit-v5-record-bound.bin");
        [bounds[0], bounds[1], bounds[2], bounds[3]]
    }) as usize,
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-service-audit-v5-record-bound.bin");
        [bounds[4], bounds[5], bounds[6], bounds[7]]
    }) as usize,
    preflight_payload::<126>,
    validate_payload::<126, v1::ServiceAuditRecordV5>,
)
.with_compact_identity(22, 5);
readable_message!(v1::ServiceAuditRecordV5, SERVICE_AUDIT_V5_RECORD_SCHEMA);
writable_message!(v1::ServiceAuditRecordV5);

/// The command capsule that adds only the compensation audit discriminator
/// (`ADR-0381` decision 10); only a catalog V3 store writes it, and only for a
/// compensating commit that ran under a pinned grant.
pub(super) const COMMAND_CAPSULE_V8_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredCommandCapsuleV8",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-command-capsule-v8-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-capsule-v8-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-capsule-v8-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<127>,
        validate_payload::<127, v1::StoredCommandCapsuleV8>,
    )
    .with_compact_identity(54, 7);
readable_message!(v1::StoredCommandCapsuleV8, COMMAND_CAPSULE_V8_RECORD_SCHEMA);
writable_message!(v1::StoredCommandCapsuleV8);

/// The command segment whose members are V8 capsules (`ADR-0381` decision 10).
pub(super) const COMMAND_SEGMENT_V7_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredCommandSegmentV7",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-command-segment-v7-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-segment-v7-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-segment-v7-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<128>,
        validate_payload::<128, v1::StoredCommandSegmentV7>,
    )
    .with_compact_identity(55, 7);
readable_message!(v1::StoredCommandSegmentV7, COMMAND_SEGMENT_V7_RECORD_SCHEMA);
writable_message!(v1::StoredCommandSegmentV7);

pub(super) const PROMOTION_RETIREMENT_ADMINISTRATION_V1_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredPromotionRetirementAdministrationV1",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-promotion-retirement-administration-v1-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-promotion-retirement-administration-v1-record-bound.bin"
            );
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-promotion-retirement-administration-v1-record-bound.bin"
            );
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<129>,
        validate_payload::<129, v1::StoredPromotionRetirementAdministrationV1>,
    )
    .with_compact_identity(87, 1);
readable_message!(
    v1::StoredPromotionRetirementAdministrationV1,
    PROMOTION_RETIREMENT_ADMINISTRATION_V1_RECORD_SCHEMA
);
writable_message!(v1::StoredPromotionRetirementAdministrationV1);

pub(super) const EPOCH_STEP_ADMINISTRATION_V1_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredEpochStepAdministrationV1",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-epoch-step-administration-v1-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-epoch-step-administration-v1-record-bound.bin"
            );
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!(
                "../fixtures/durable-epoch-step-administration-v1-record-bound.bin"
            );
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<130>,
        validate_payload::<130, v1::StoredEpochStepAdministrationV1>,
    )
    .with_compact_identity(88, 1);
readable_message!(
    v1::StoredEpochStepAdministrationV1,
    EPOCH_STEP_ADMINISTRATION_V1_RECORD_SCHEMA
);
writable_message!(v1::StoredEpochStepAdministrationV1);

pub(super) const CAPABILITY_V9_RECORD_SCHEMA: RecordSchema<'static> = RecordSchema::new_current(
    "riffdb.storage.v1.CapabilityRecordV9",
    SchemaHash::from_bytes(*include_bytes!(
        "../fixtures/durable-capability-v9-schema-hash.bin"
    )),
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-capability-v9-record-bound.bin");
        [bounds[0], bounds[1], bounds[2], bounds[3]]
    }) as usize,
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-capability-v9-record-bound.bin");
        [bounds[4], bounds[5], bounds[6], bounds[7]]
    }) as usize,
    preflight_payload::<131>,
    validate_payload::<131, v1::CapabilityRecordV9>,
)
.with_compact_identity(18, 10);
readable_message!(v1::CapabilityRecordV9, CAPABILITY_V9_RECORD_SCHEMA);
writable_message!(v1::CapabilityRecordV9);

pub(super) const PENDING_ADMISSION_V4_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredPendingAdmissionV4",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-pending-admission-v4-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-pending-admission-v4-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-pending-admission-v4-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<132>,
        validate_payload::<132, v1::StoredPendingAdmissionV4>,
    )
    .with_compact_identity(11, 4);
readable_message!(
    v1::StoredPendingAdmissionV4,
    PENDING_ADMISSION_V4_RECORD_SCHEMA
);
writable_message!(v1::StoredPendingAdmissionV4);

pub(super) const EXECUTION_FAILED_V4_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredExecutionFailedV4",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-execution-failed-v4-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-execution-failed-v4-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-execution-failed-v4-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<133>,
        validate_payload::<133, v1::StoredExecutionFailedV4>,
    )
    .with_compact_identity(12, 4);
readable_message!(
    v1::StoredExecutionFailedV4,
    EXECUTION_FAILED_V4_RECORD_SCHEMA
);
writable_message!(v1::StoredExecutionFailedV4);

pub(super) const OUTCOME_V4_RECORD_SCHEMA: RecordSchema<'static> = RecordSchema::new_current(
    "riffdb.storage.v1.StoredOutcomeV4",
    SchemaHash::from_bytes(*include_bytes!(
        "../fixtures/durable-outcome-v4-schema-hash.bin"
    )),
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-outcome-v4-record-bound.bin");
        [bounds[0], bounds[1], bounds[2], bounds[3]]
    }) as usize,
    u32::from_be_bytes({
        let bounds = *include_bytes!("../fixtures/durable-outcome-v4-record-bound.bin");
        [bounds[4], bounds[5], bounds[6], bounds[7]]
    }) as usize,
    preflight_payload::<134>,
    validate_payload::<134, v1::StoredOutcomeV4>,
)
.with_compact_identity(13, 4);
readable_message!(v1::StoredOutcomeV4, OUTCOME_V4_RECORD_SCHEMA);
writable_message!(v1::StoredOutcomeV4);

pub(super) const COMMAND_CAPSULE_V9_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredCommandCapsuleV9",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-command-capsule-v9-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-capsule-v9-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-capsule-v9-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<135>,
        validate_payload::<135, v1::StoredCommandCapsuleV9>,
    )
    .with_compact_identity(54, 8);
readable_message!(v1::StoredCommandCapsuleV9, COMMAND_CAPSULE_V9_RECORD_SCHEMA);
writable_message!(v1::StoredCommandCapsuleV9);

pub(super) const COMMAND_SEGMENT_V8_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredCommandSegmentV8",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-command-segment-v8-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-segment-v8-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds = *include_bytes!("../fixtures/durable-command-segment-v8-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<136>,
        validate_payload::<136, v1::StoredCommandSegmentV8>,
    )
    .with_compact_identity(55, 8);
readable_message!(v1::StoredCommandSegmentV8, COMMAND_SEGMENT_V8_RECORD_SCHEMA);
writable_message!(v1::StoredCommandSegmentV8);

/// The projection control record that adds `SourceUnavailable` (`ADR-0392` D7).
pub(super) const PROJECTION_CONTROL_V2_RECORD_SCHEMA: RecordSchema<'static> =
    RecordSchema::new_current(
        "riffdb.storage.v1.StoredProjectionControlV2",
        SchemaHash::from_bytes(*include_bytes!(
            "../fixtures/durable-projection-control-v2-schema-hash.bin"
        )),
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-projection-control-v2-record-bound.bin");
            [bounds[0], bounds[1], bounds[2], bounds[3]]
        }) as usize,
        u32::from_be_bytes({
            let bounds =
                *include_bytes!("../fixtures/durable-projection-control-v2-record-bound.bin");
            [bounds[4], bounds[5], bounds[6], bounds[7]]
        }) as usize,
        preflight_payload::<137>,
        validate_payload::<137, v1::StoredProjectionControlV2>,
    )
    .with_compact_identity(26, 2);
readable_message!(
    v1::StoredProjectionControlV2,
    PROJECTION_CONTROL_V2_RECORD_SCHEMA
);
writable_message!(v1::StoredProjectionControlV2);
