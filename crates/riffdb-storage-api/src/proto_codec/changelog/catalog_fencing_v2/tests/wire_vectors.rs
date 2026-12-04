// req: REP-005, STO-012, REC-001, CPC-011, CPC-013
use super::*;

#[test]
fn catalog_bound_fencing_canonical_wire_vectors_preserve_both_framings() {
    let (_, _, source) = evidence(2, 7, false);
    let cases = [
        (
            "admission-active",
            encode_replication_primary_admission_v2(
                &Admission::active_catalog_bound(source.source_history().lineage()).unwrap(),
            )
            .unwrap(),
        ),
        (
            "admission-fenced",
            encode_replication_primary_admission_v2(&Admission::fenced(source.fence().clone()))
                .unwrap(),
        ),
        (
            "fence",
            encode_primary_fence_administration_v2(source.fence()).unwrap(),
        ),
        (
            "promotion",
            encode_promotion_administration_v2(&promotion(false)).unwrap(),
        ),
        // ADR-0395 decision 4: the one revision-2 switchover vector.
        (
            "promotion-switchover",
            encode_promotion_administration_v2(&switchover(false)).unwrap(),
        ),
        // ADR-0405 decision 10: the one revision-2 designation vector.
        (
            "promotion-designation",
            encode_promotion_administration_v2(&designated(false)).unwrap(),
        ),
        // ADR-0405 Amendment 1 item 4: a switchover's `Continue`, field 17
        // beside field 18.
        (
            "promotion-designation-switchover",
            encode_promotion_administration_v2(&designated_switchover(false)).unwrap(),
        ),
        // ADR-0387 Amendment 4 item 3: `Active` with one accepted-loss
        // permission, and the hand-off.
        (
            "admission-active-permission",
            encode_replication_primary_admission_v2(&permitted(&source)).unwrap(),
        ),
        (
            "admission-handed-off",
            encode_replication_primary_admission_v2(&handed_off(&source, false)).unwrap(),
        ),
        // ADR-0387 Amendment 7 item 4: the hand-off with the one entry of
        // the `Active` row it replaced.
        (
            "admission-handed-off-permission",
            encode_replication_primary_admission_v2(&handed_off(&source, true)).unwrap(),
        ),
    ];
    fn hex(bytes: &[u8]) -> String {
        let mut result = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            use std::fmt::Write;
            write!(&mut result, "{byte:02x}").unwrap();
        }
        result
    }
    let mut fixture = format!(
        "riffdb-catalog-bound-fencing-wire-vectors-v2\nrecords {}\n",
        cases.len()
    );
    for (name, compact) in cases {
        let decoded = readable_record_registry()
            .decode(compact.as_bytes())
            .unwrap();
        let schema = readable_record_schema(decoded.record_type()).unwrap();
        let legacy = riffdb_proto::envelope::encode_v1(schema, decoded.payload()).unwrap();
        match name {
            "admission-active"
            | "admission-fenced"
            | "admission-active-permission"
            | "admission-handed-off"
            | "admission-handed-off-permission" => {
                let compact_value =
                    decode_replication_primary_admission(compact.as_bytes()).unwrap();
                assert_eq!(
                    decode_replication_primary_admission(&legacy)
                        .unwrap()
                        .value(),
                    compact_value.value()
                );
            }
            "fence" => assert_eq!(
                decode_primary_fence_administration(&legacy)
                    .unwrap()
                    .value(),
                source.fence()
            ),
            "promotion" => assert_eq!(
                decode_promotion_administration(&legacy).unwrap().value(),
                &promotion(false)
            ),
            "promotion-switchover" => assert_eq!(
                decode_promotion_administration(&legacy).unwrap().value(),
                &switchover(false)
            ),
            "promotion-designation" => assert_eq!(
                decode_promotion_administration(&legacy).unwrap().value(),
                &designated(false)
            ),
            "promotion-designation-switchover" => assert_eq!(
                decode_promotion_administration(&legacy).unwrap().value(),
                &designated_switchover(false)
            ),
            _ => unreachable!("closed synthetic case inventory"),
        }
        fixture.push_str(&format!(
            "{name}\t{}\t{}\t{}\t{}\n",
            decoded.record_type(),
            hex(decoded.payload()),
            hex(compact.as_bytes()),
            hex(&legacy)
        ));
    }
    // Only designated-host generation produces concrete bytes for human review.
    if let Some(path) = std::env::var_os("RIFFDB_CATALOG_FENCING_WIRE_VECTOR_OUTPUT") {
        std::fs::write(path, fixture).unwrap();
        return;
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/proto/durable-catalog-bound-fencing-v2-wire-vectors.txt");
    assert_eq!(fixture, std::fs::read_to_string(path).unwrap());
}

fn permitted(source: &crate::PrimaryFenceSourceEvidenceV1) -> Admission {
    let lineage = source.source_history().lineage();
    Admission::active_with_permissions(
        lineage,
        vec![crate::AcceptedLossPermissionV1::new(
            std::num::NonZeroU64::new(3).unwrap(),
            std::num::NonZeroU64::new(1),
            lineage.leadership_epoch(),
        )],
    )
    .unwrap()
}

fn handed_off(source: &crate::PrimaryFenceSourceEvidenceV1, permitted_entry: bool) -> Admission {
    let history = source.source_history();
    let entries = if permitted_entry {
        permitted(source).accepted_loss_permissions().to_vec()
    } else {
        Vec::new()
    };
    Admission::handed_off(
        crate::ControlHandoffV1::new(history.lineage(), history.tail(), entries).unwrap(),
    )
}
