#![forbid(unsafe_code)]
// req: SGC-011, WF-015

//! Frozen saga row encodings (`ADR-0381` decision 11).
//!
//! The V2 rows (`riffdb.saga.instance/v2`) are golden: every pin form, the
//! stuck reason and the abandon record must round-trip byte-identically. The
//! V1 row stays a frozen reserved identity (`ADR-0399` decision 5), and a
//! store that holds V2 rows (catalog V3) refuses it with the typed format
//! error, never as "not a saga". Regenerate the files only with an accepted format change:
//! `RIFFDB_REGENERATE_SAGA_ROW_GOLDEN=1 cargo test -p riffdb-types --test saga_row_golden`.

use std::num::NonZeroU64;
use std::path::PathBuf;

use riffdb_types::{
    ActorId, ActorKind, Audience, CapabilityId, CommittedSagaStepRecordV1, ContractBundleHash,
    ContractLineage, ContractVersion, DatabaseId, Environment, IdempotencyKey, OutcomeId, PlanHash,
    SagaAbandonRecordV1, SagaCompensationStuckReasonV1, SagaFencingToken, SagaId,
    SagaInstanceErrorV1, SagaLifecycleStatusV1, SagaRetainedAuthorityV1, SagaRevision,
    SagaRowFormatV1, SagaStepDirectionV1, SagaStepEffectDispositionV1, StepAuthorityPinV1,
    StoredSagaInstanceV2, TenantScope, Timestamp, format_saga_delegated_actor_id,
    is_encoded_saga_instance, is_encoded_saga_instance_v1, is_encoded_saga_instance_v2,
};

fn uuid(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (seed & 0x0f);
    bytes[8] = 0x80 | (seed & 0x3f);
    bytes
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).expect("timestamp")
}

fn forward(step: u16) -> CommittedSagaStepRecordV1 {
    CommittedSagaStepRecordV1::new(
        step,
        SagaStepDirectionV1::Forward,
        OutcomeId::new(1).expect("outcome"),
        SagaStepEffectDispositionV1::Effectful,
        vec![0xa0 + u8::try_from(step).expect("small step")],
    )
    .expect("ledger entry")
}

/// A V1 row parked `Compensating` after two effectful forward steps.
fn v1_row() -> StoredSagaInstanceV2 {
    let lineage = ContractLineage::new("OrderDesk").expect("lineage");
    let authority = SagaRetainedAuthorityV1::new(
        CapabilityId::from_bytes(uuid(0x21)).expect("capability"),
        NonZeroU64::new(3).expect("revision"),
        ActorId::new("customer").expect("actor"),
        ActorKind::Human,
        Audience::new("riffdb:OrderDesk").expect("audience"),
        TenantScope::Global,
        at(1_700_000_000),
    );
    StoredSagaInstanceV2::new(
        SagaId::from_bytes(uuid(0x22)).expect("saga"),
        DatabaseId::from_bytes(uuid(0x23)).expect("database"),
        Environment::new("prod").expect("environment"),
        TenantScope::Global,
        lineage.clone(),
        ContractVersion::new(1).expect("version"),
        ContractBundleHash::from_bytes([0x11; 32]),
        PlanHash::from_bytes([0x22; 32]),
        "PlaceOrder",
        "CheckoutService",
        format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutService")
            .expect("delegated actor"),
        10,
        IdempotencyKey::new("order-1").expect("idempotency key"),
        authority,
        SagaRevision::first(),
        SagaFencingToken::first(),
        SagaLifecycleStatusV1::Compensating,
        1,
        true,
        0,
        at(1_700_000_010),
        None,
        vec![1, 2, 3],
        None,
        vec![forward(0), forward(1)],
        None,
        None,
        at(1_700_000_000),
        at(1_700_000_010),
    )
    .expect("v1 row")
}

/// [`v1_row`] in the V2 layout: step 0 pinned, step 1 underivable, parked
/// with `AuthorityUnderivable` after an orchestrator replaces retained authority.
fn v2_stuck_row() -> StoredSagaInstanceV2 {
    let v1 = v1_row();
    let mut parts = v1.to_parts();
    parts.step_ledger = v1
        .step_ledger()
        .iter()
        .map(|entry| {
            entry
                .clone()
                .with_authority_pin(if entry.step_index() == 0 {
                    StepAuthorityPinV1::Pinned {
                        capability_id: CapabilityId::from_bytes(uuid(0x21)).expect("capability"),
                        capability_revision: NonZeroU64::new(3).expect("revision"),
                    }
                } else {
                    StepAuthorityPinV1::Underivable
                })
        })
        .collect();
    parts.row_format = SagaRowFormatV1::V2;
    let converted = parts.build().expect("v2 row");
    let mut parts = converted.to_parts();
    parts.retained_authority = SagaRetainedAuthorityV1::new(
        CapabilityId::from_bytes(uuid(0x25)).expect("recovery capability"),
        NonZeroU64::MIN,
        ActorId::new("recovery-orchestrator").expect("recovery principal"),
        ActorKind::Human,
        Audience::new("riffdb:OrderDesk").expect("audience"),
        TenantScope::Global,
        at(1_700_000_010),
    );
    parts.revision = converted.revision().checked_next().expect("revision");
    parts.lifecycle_status = SagaLifecycleStatusV1::CompensationFailed;
    parts.stuck_reason = Some(SagaCompensationStuckReasonV1::AuthorityUnderivable);
    parts.diagnostic_reason = Some("compensation of step 1 cannot proceed".to_owned());
    parts.build().expect("stuck row")
}

/// [`v2_stuck_row`] abandoned by an operator.
fn v2_abandoned_row() -> StoredSagaInstanceV2 {
    let stuck = v2_stuck_row();
    let mut parts = stuck.to_parts();
    parts.revision = stuck.revision().checked_next().expect("revision");
    parts.fencing_token = stuck.fencing_token().checked_next().expect("token");
    parts.lifecycle_status = SagaLifecycleStatusV1::AbortedUncompensated;
    parts.stuck_reason = None;
    parts.diagnostic_reason = None;
    parts.abandon = Some(
        SagaAbandonRecordV1::new(
            ActorId::new("operator").expect("operator"),
            CapabilityId::from_bytes(uuid(0x24)).expect("operator capability"),
            "effects accepted by finance",
            at(1_700_000_100),
            stuck.uncompensated_effectful_steps(),
        )
        .expect("abandon record"),
    );
    parts.updated_at = at(1_700_000_100);
    parts.build().expect("abandoned row")
}

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/storage")
        .join(name)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn check_golden(name: &str, row: &StoredSagaInstanceV2) {
    let encoded = row.encode_canonical_bytes();
    let path = fixture(name);
    if std::env::var_os("RIFFDB_REGENERATE_SAGA_ROW_GOLDEN").is_some() {
        std::fs::write(&path, format!("{}\n", hex(&encoded))).expect("write golden");
    }
    let golden = std::fs::read_to_string(&path).expect("golden fixture");
    assert_eq!(hex(&encoded), golden.trim(), "{name} drifted");
    let decoded = StoredSagaInstanceV2::decode_canonical_bytes(&encoded).expect("decode");
    assert_eq!(
        decoded.encode_canonical_bytes(),
        encoded,
        "{name} round trip"
    );
}

#[test]
fn v2_saga_rows_round_trip_their_golden_fixtures() {
    let stuck = v2_stuck_row();
    assert_eq!(stuck.row_format(), SagaRowFormatV1::V2);
    check_golden("saga-instance-v2-stuck.hex", &stuck);
    let decoded = StoredSagaInstanceV2::decode_for_format(
        &stuck.encode_canonical_bytes(),
        SagaRowFormatV1::V2,
    )
    .expect("decode on a V2 store");
    assert_eq!(
        decoded.stuck_reason(),
        Some(SagaCompensationStuckReasonV1::AuthorityUnderivable)
    );
    let pins: Vec<_> = decoded
        .step_ledger()
        .iter()
        .map(CommittedSagaStepRecordV1::authority_pin)
        .collect();
    assert_eq!(
        pins,
        vec![
            Some(StepAuthorityPinV1::Pinned {
                capability_id: CapabilityId::from_bytes(uuid(0x21)).expect("capability"),
                capability_revision: NonZeroU64::new(3).expect("revision"),
            }),
            Some(StepAuthorityPinV1::Underivable),
        ]
    );

    let abandoned = v2_abandoned_row();
    check_golden("saga-instance-v2-abandoned.hex", &abandoned);
    let record = StoredSagaInstanceV2::decode_canonical_bytes(&abandoned.encode_canonical_bytes())
        .expect("decode abandoned")
        .abandon_record()
        .cloned()
        .expect("abandon record");
    assert_eq!(record.uncompensated_steps(), &[0, 1]);
    assert_eq!(record.reason(), "effects accepted by finance");
}

#[test]
fn v1_saga_row_is_a_frozen_identity_refused_on_a_v2_store() {
    let v1 = v1_row();
    assert_eq!(v1.row_format(), SagaRowFormatV1::V1);
    check_golden("saga-instance-v1.hex", &v1);
    let bytes = v1.encode_canonical_bytes();
    assert!(is_encoded_saga_instance_v1(&bytes));
    assert!(!is_encoded_saga_instance_v2(&bytes));
    assert!(is_encoded_saga_instance(&bytes), "a V1 row is still a saga");
    assert_eq!(
        StoredSagaInstanceV2::decode_for_format(&bytes, SagaRowFormatV1::V2).err(),
        Some(SagaInstanceErrorV1::LegacyFormatUnsupported),
        "a catalog V3 store refuses a V1 row with the typed format error"
    );
    // A catalog V2 store keeps reading its V1 rows, and never a V2 row.
    assert!(StoredSagaInstanceV2::decode_for_format(&bytes, SagaRowFormatV1::V1).is_ok());
    let v2 = v2_stuck_row().encode_canonical_bytes();
    assert!(StoredSagaInstanceV2::decode_for_format(&v2, SagaRowFormatV1::V1).is_err());
}
