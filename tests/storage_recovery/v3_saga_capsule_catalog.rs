//! `ADR-0381` decisions 1 and 10 on a catalog V2 store: the V8 command
//! capsule, which only the compensation audit discriminator selects, is never
//! written. A catalog V2 store keeps its V1 saga behaviour, so a commit whose
//! audit lifecycle carries the discriminator is refused and nothing is written.
// req: SGC-011

use super::*;
use riffdb_types::{SagaCompensationAuditTargetV1, SagaId, ServiceAuditTargetV1};

fn compensation_audit(
    fixture: &CommandFixture,
) -> riffdb_storage_api::CommandServiceAuditTransitionV1 {
    let discriminator = SagaCompensationAuditTargetV1::new(
        SagaId::from_bytes(uuid_bytes(0x72)).unwrap(),
        0,
        CapabilityId::from_bytes(uuid_bytes(0x71)).unwrap(),
        NonZeroU64::new(2).unwrap(),
    );
    let (started, terminal) = command_audit_intents(fixture);
    let retarget = |intent: ServiceAuditAppendIntentV1, phase, link| {
        ServiceAuditAppendIntentV1::new(
            intent.request_id(),
            intent.timestamp(),
            ServiceOperationV1::ExecuteCommand,
            phase,
            catalog_principal(),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::SagaCompensation(discriminator)])
                .unwrap(),
            None,
            link,
        )
        .unwrap()
    };
    let link = terminal.link();
    riffdb_storage_api::CommandServiceAuditTransitionV1::started_and_terminal(
        retarget(
            started,
            ServiceAuditPhaseV1::Started,
            ServiceAuditLinkV1::None,
        ),
        retarget(terminal, ServiceAuditPhaseV1::Succeeded, link),
    )
    .unwrap()
}

#[test]
fn a_catalog_v2_store_refuses_the_v8_compensation_capsule() {
    let path = TestDatabasePath::new("saga-capsule-catalog-v2");
    install_fixture(&path.0);
    let fixture = command_fixture_at(1);
    let sequence = fixture.records.commit().commit_sequence();
    {
        let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
        let refused =
            try_commit_command_fixture_with_audit(&ports, &fixture, compensation_audit(&fixture))
                .expect_err("a catalog V2 store never writes the V8 capsule");
        assert_eq!(
            refused.kind(),
            riffdb_storage_api::StorageErrorKind::InvariantViolation
        );
        assert!(ports.read_commit(sequence).unwrap().is_none());
    }
    // Nothing reached the store: the same command with its ordinary audit
    // lifecycle commits as the first command after a reopen.
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
    assert!(ports.read_commit(sequence).unwrap().is_none());
    let (started, terminal) = command_audit_intents(&fixture);
    commit_command_fixture_with_audit(
        &ports,
        &fixture,
        riffdb_storage_api::CommandServiceAuditTransitionV1::started_and_terminal(
            started, terminal,
        )
        .unwrap(),
    );
    assert!(ports.read_commit(sequence).unwrap().is_some());
}
