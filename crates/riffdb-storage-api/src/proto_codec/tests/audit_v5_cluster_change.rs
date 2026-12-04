//! ADR-0387 Amendment 6: a `ChangeCluster` audit names its change in a V5
//! record; V2..V4 refuse the target, a malformed target is corrupt, and the
//! canonical vector is fixed.
// req: CPC-013

use super::{super::*, sample};
use crate::StoredServiceAuditRecordV1;
use riffdb_types::{
    ClusterChangeAuditTargetV1, ServiceAuditPhaseV1, ServiceAuditTargetV1, ServiceAuditTargetsV1,
    ServiceOperationV1,
};

fn target(arm: u32, node: u64, second: u64, accept_loss: bool) -> ServiceAuditTargetV1 {
    ServiceAuditTargetV1::ClusterChange(
        ClusterChangeAuditTargetV1::new(arm, node, second, accept_loss).unwrap(),
    )
}

fn record(change: ServiceAuditTargetV1) -> StoredServiceAuditRecordV1 {
    let base = sample::service_audit_record();
    StoredServiceAuditRecordV1::from_stored_parts(
        base.administration_sequence(),
        base.request_id(),
        base.timestamp(),
        ServiceOperationV1::ChangeCluster,
        ServiceAuditPhaseV1::Started,
        base.principal().cloned(),
        base.ingress(),
        ServiceAuditTargetsV1::new([change]).unwrap(),
        base.approval_id().cloned(),
        base.link(),
    )
    .unwrap()
}

#[test]
fn a_cluster_change_target_is_checked_and_keyed_by_its_whole_change() {
    // Only `replace` names a second node and only `promote` accepts loss.
    assert!(ClusterChangeAuditTargetV1::new(1, 2, 0, false).is_err());
    assert!(ClusterChangeAuditTargetV1::new(11, 2, 0, false).is_err());
    assert!(ClusterChangeAuditTargetV1::new(8, 2, 3, false).is_err());
    assert!(ClusterChangeAuditTargetV1::new(8, 2, 0, true).is_err());
    assert!(ClusterChangeAuditTargetV1::new(5, 2, 3, false).is_ok());
    assert!(ClusterChangeAuditTargetV1::new(10, 2, 0, true).is_ok());
    // The key is the tag and the four fields big-endian.
    let mut expected = vec![0x0e];
    expected.extend_from_slice(&8_u32.to_be_bytes());
    expected.extend_from_slice(&2_u64.to_be_bytes());
    expected.extend_from_slice(&0_u64.to_be_bytes());
    expected.push(0);
    assert_eq!(target(8, 2, 0, false).canonical_key(), expected);
    // Every field tells two changes apart.
    let base = target(10, 2, 0, false);
    for other in [
        target(9, 2, 0, false),
        target(10, 3, 0, false),
        target(10, 2, 0, true),
    ] {
        assert_ne!(base.canonical_key(), other.canonical_key());
    }
    assert_ne!(
        target(5, 2, 3, false).canonical_key(),
        target(5, 2, 4, false).canonical_key()
    );
    // A cluster change carries exactly one target; cluster status none.
    let targets = ServiceAuditTargetsV1::new([base]).unwrap();
    assert!(targets.is_valid_for_operation(ServiceOperationV1::ChangeCluster));
    assert!(!targets.is_valid_for_operation(ServiceOperationV1::GetClusterStatus));
    assert!(
        !ServiceAuditTargetsV1::empty().is_valid_for_operation(ServiceOperationV1::ChangeCluster)
    );
}

#[test]
fn a_cluster_change_audit_is_written_only_as_v5_and_round_trips() {
    let value = record(target(5, 2, 3, false));
    let encoded = encode_service_audit_record_current(&value).unwrap();
    let decoded = decode_service_audit_record(encoded.as_bytes()).unwrap();
    assert_eq!(decoded.value(), &value);
    assert_eq!(
        encoded.as_bytes(),
        encode_service_audit_record_v5(&value).unwrap().as_bytes()
    );
    // The frozen versions refuse it rather than drop it.
    assert!(encode_service_audit_record_v2(&value).is_err());
    assert!(encode_service_audit_record_v3(&value).is_err());
    assert!(encode_service_audit_record_v4(&value).is_err());
    for offset in 0..encoded.as_bytes().len() {
        let mut corrupted = encoded.as_bytes().to_vec();
        corrupted[offset] ^= 0x80;
        assert!(
            decode_service_audit_record(&corrupted).is_err(),
            "offset {offset}"
        );
    }
}

#[test]
fn a_cluster_change_v5_canonical_vector_is_fixed() {
    let value = record(target(10, 3, 0, true));
    let hex = encode_service_audit_record_v5(&value)
        .unwrap()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
        + "\n";
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/proto/durable-service-audit-v5-cluster-change.hex");
    if std::env::var_os("RIFFDB_UPDATE_AUDIT_V5_FIXTURES").is_some() {
        std::fs::write(&path, &hex).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), hex);
}
