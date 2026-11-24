#![forbid(unsafe_code)]
// req: SGC-006, WF-015

//! `ADR-0381` decision 1: a capability's grant, audiences, issue and expiry
//! times, actor kind, tenant and principal are immutable for the life of its
//! capability id. The durable record admits exactly two forms, the active
//! record it is created as and the irreversible revoked post-image, and a
//! second create under the same id is an idempotent replay only when it
//! requests exactly the stored facts (otherwise the store answers
//! `CapabilityIdConflict` and writes nothing). A pinned saga compensation
//! relies on this: it reads the pinned record's grant and principal facts
//! long after the capability was revoked or expired.

use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};

use riffdb_storage_api::{
    CapabilityGrantV1, CapabilityLifecycleV1, CapabilityPermissionKindV1, CapabilityPermissionV1,
    CapabilityPermissionsV1, CapabilityRequestedRecordV1, StoredCapabilityRecordV1,
    decode_capability_record_v1, encode_capability_record_v1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, Audience, CapabilityId, CapabilityTokenDigest,
    DatabaseId, DigestKeyId, Environment, PartitionScopeV1, RequestId, RevocationReasonCodeV1,
    TenantId, TenantScope, Timestamp,
};

fn uuid(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (seed & 0x0f);
    bytes[8] = 0x80 | (seed & 0x3f);
    bytes
}

fn requested(scan_rows: u16) -> CapabilityRequestedRecordV1 {
    let permissions = CapabilityPermissionsV1::new(vec![
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::ReadHealth)
            .expect("permission"),
    ])
    .expect("permissions");
    let grant = CapabilityGrantV1::new(
        TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant")),
        PartitionScopeV1::All,
        permissions,
        Vec::new(),
        NonZeroU16::new(scan_rows).expect("scan rows"),
        Vec::new(),
    )
    .expect("grant");
    CapabilityRequestedRecordV1::new(
        DatabaseId::from_bytes(uuid(0x11)).expect("database"),
        Environment::new("test").expect("environment"),
        ActorId::new("starter").expect("principal"),
        ActorKind::Human,
        NonZeroU32::new(60).expect("duration"),
        vec![Audience::new("riffdb-test").expect("audience")],
        grant,
    )
    .expect("requested capability")
}

fn active() -> StoredCapabilityRecordV1 {
    StoredCapabilityRecordV1::active(
        CapabilityId::from_bytes(uuid(0x12)).expect("capability"),
        CapabilityTokenDigest::from_hmac_bytes(DigestKeyId::new(1).expect("key"), [0x61; 32]),
        requested(100),
        Timestamp::new(1_000, 0).expect("issued"),
        Timestamp::new(1_060, 0).expect("expires"),
        AdministrationSequence::first(),
        RequestId::from_bytes(uuid(0x13)).expect("request"),
    )
    .expect("active capability")
}

/// Every fact a pinned compensation reads, which no transition may change.
fn principal_facts(record: &StoredCapabilityRecordV1) -> impl PartialEq + std::fmt::Debug {
    (
        record.capability_id(),
        record.token_digest(),
        record.database_id(),
        record.environment().clone(),
        record.principal_id().clone(),
        record.actor_kind(),
        record.audiences().to_vec(),
        record.issued_at(),
        record.expires_at(),
        record.creation_sequence(),
        record.creation_request_id(),
        record.grant().clone(),
    )
}

#[test]
fn revocation_changes_only_lifecycle_and_revision() {
    let active = active();
    let revoked = active
        .revoked(
            NonZeroU64::MIN,
            Timestamp::new(1_030, 0).expect("revoked at"),
            AdministrationSequence::first()
                .checked_next()
                .expect("sequence"),
            RevocationReasonCodeV1::Replaced,
        )
        .expect("revocation");
    assert_eq!(principal_facts(&revoked), principal_facts(&active));
    assert_eq!(revoked.revision().get(), active.revision().get() + 1);
    assert!(matches!(active.lifecycle(), CapabilityLifecycleV1::Active));
    assert!(matches!(
        revoked.lifecycle(),
        CapabilityLifecycleV1::Revoked { .. }
    ));
    // Revocation is irreversible and happens once: no second post-image.
    assert!(
        revoked
            .revoked(
                revoked.revision(),
                Timestamp::new(1_040, 0).expect("later"),
                AdministrationSequence::first(),
                RevocationReasonCodeV1::Requested,
            )
            .is_err()
    );
    // The stored facts survive the durable round trip unchanged.
    let decoded = decode_capability_record_v1(
        encode_capability_record_v1(&revoked)
            .expect("encode")
            .as_bytes(),
    )
    .expect("decode");
    assert_eq!(principal_facts(decoded.value()), principal_facts(&active));
}

#[test]
fn a_second_create_under_one_id_never_changes_the_stored_facts() {
    let stored = active();
    // An exact replay is recognised as the same create.
    assert!(stored.matches_requested(&requested(100)));
    // Any other grant under the same id is a conflict, never an overwrite.
    assert!(!stored.matches_requested(&requested(101)));
}
