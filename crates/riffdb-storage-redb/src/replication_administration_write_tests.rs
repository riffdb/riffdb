// Atomic lifecycle writes through the closed transaction port.
// req: REP-006, REC-001, STO-012
use super::*;
use riffdb_storage_api::{
    FollowerHoldBudget, LeadershipEpochV1,
    ReplicationAdministrationAwaitingDecision, ReplicationAdministrationCandidateTransaction,
    ReplicationAdministrationCandidateV1, ReplicationAdministrationIntentV1,
    ReplicationAdministrationRequestV1 as Request, ReplicationAdministrationResultV1 as ResultV1,
    ReplicationAdministrationTransactionPort, ReplicationSourceHoldIdV1,
};
use riffdb_types::ReplicationFollowerAuditTargetV1;

fn reopen_operational(path: &std::path::Path) -> RedbOperationalPorts {
    let store = crate::RedbStore::open(path).unwrap();
    crate::store::RedbDormantPorts {
        shared: store.shared,
    }
    .into_operational_after_catalog_validation()
    .unwrap()
}

#[test]
fn lifecycle_service_result_links_exact_action_and_target_on_new_request_replay() {
    let (_scope, mut ports, selected) = fixture();
    let ResultV1::Applied(registration) = execute(
        &ports,
        Request::register(
            request_id(30),
            selected,
            FollowerHoldBudget::new(3).unwrap(),
            None,
        ),
    ) else {
        panic!("registration");
    };
    let other = ReplicationFollowerAuditTargetV1::new(
        selected.database_id(),
        selected.history_incarnation(),
        selected.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap(),
    )
    .unwrap();
    for (index, (operation, target, sequence, expected)) in [
        (
            ServiceOperationV1::RegisterFollower,
            selected,
            registration.administration_sequence(),
            true,
        ),
        (
            ServiceOperationV1::RetireFollower,
            selected,
            registration.administration_sequence(),
            false,
        ),
        (
            ServiceOperationV1::RegisterFollower,
            other,
            registration.administration_sequence(),
            false,
        ),
        (
            ServiceOperationV1::RegisterFollower,
            selected,
            AdministrationSequence::new(2).unwrap(),
            false,
        ),
        (
            ServiceOperationV1::RegisterFollower,
            selected,
            AdministrationSequence::new(999).unwrap(),
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let request = request_id(40 + u8::try_from(index).unwrap());
        let targets =
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::ReplicationFollower(target)])
                .unwrap();
        let audit = |phase, link| {
            ServiceAuditAppendIntentV1::new(
                request,
                Timestamp::new(20, 0).unwrap(),
                operation,
                phase,
                principal(capability_id(3)),
                ServiceIngressKindV1::Grpc,
                targets.clone(),
                None,
                link,
            )
            .unwrap()
        };
        assert!(matches!(
            ports
                .append_service_audit_group(&[audit(
                    ServiceAuditPhaseV1::Started,
                    ServiceAuditLinkV1::None
                )])
                .unwrap()
                .as_slice(),
            [ServiceAuditAppendResult::Appended(_)]
        ));
        let result = ports
            .append_service_audit_group(&[audit(
                ServiceAuditPhaseV1::Succeeded,
                ServiceAuditLinkV1::ControlPlane {
                    administration_sequence: sequence,
                },
            )])
            .unwrap();
        assert_eq!(
            matches!(result.as_slice(), [ServiceAuditAppendResult::Appended(_)]),
            expected
        );
    }
}

fn fixture() -> (
    TestPath,
    RedbOperationalPorts,
    ReplicationFollowerAuditTargetV1,
) {
    // A Fresh V3 source records the capability bootstrap in its history.
    let (path, mut ports) = initialized_ports("follower-lifecycle-writes");
    ports
        .bootstrap_capability(&bootstrap_intent(20, capability_id(3), digest(1), 10))
        .unwrap();
    // Give the source the genuine operational startup handoff before indexed
    // reads or closed administration writes; manually constructed ports would
    // leave its admitted command directory pending.
    drop(ports);
    let ports = reopen_operational(&path.0);
    let target = ReplicationFollowerAuditTargetV1::new(
        database_id(),
        1,
        LeadershipEpochV1::initial(),
        ReplicationSourceHoldIdV1::new([0x71; 16]).unwrap(),
    )
    .unwrap();
    (path, ports, target)
}

fn execute(ports: &RedbOperationalPorts, request: Request) -> ResultV1 {
    let candidate = ReplicationAdministrationCandidateV1::new(request, principal(capability_id(3)));
    let transaction = ports
        .begin_replication_administration(candidate.clone())
        .unwrap();
    let (awaiting, current) = transaction.read_transaction_current().unwrap();
    assert_eq!(current.unwrap().capability_id(), capability_id(3));
    awaiting
        .commit(ReplicationAdministrationIntentV1::new(
            candidate,
            Timestamp::new(15, 0).unwrap(),
        ))
        .unwrap()
}

// req: TXN-042, STO-032, REC-001
#[test]
fn control_publication_preserves_complete_locator_for_both_source_views() {
    let (_scope, ports, target) = fixture();
    let before = ports.begin_composite_read().unwrap();
    let predecessor = before.locator_capability();
    let generation = predecessor.require_complete().unwrap();
    assert!(!generation.has_command_at(riffdb_types::CommitSequence::first()).unwrap());
    let previous = crate::changelog_v3_cursor::history(&before).unwrap();
    let count = audit_count(&ports);

    assert!(matches!(execute(&ports, register(target)), ResultV1::Applied(_)));

    let after = ports.begin_composite_read().unwrap();
    let successor = after.locator_capability();
    assert!(!predecessor.same_construction(successor));
    let current = successor.require_complete().unwrap();
    assert!(generation.owner_handle().same_owner(&current.owner_handle()));
    assert!(!current.has_command_at(riffdb_types::CommitSequence::first()).unwrap());
    assert_eq!(crate::changelog_v3_cursor::history(&before).unwrap(), previous);
    assert_ne!(crate::changelog_v3_cursor::history(&after).unwrap(), previous);
    assert_eq!(audit_count(&ports), count + 1);
}

#[test]
fn registration_and_retirement_are_atomic_and_replay_the_original_receipt() {
    let (_scope, ports, target) = fixture();
    let register = |request| {
        Request::register(
            request_id(request),
            target,
            FollowerHoldBudget::new(3).unwrap(),
            None,
        )
    };
    let ResultV1::Applied(original) = execute(&ports, register(30)) else {
        panic!("new registration");
    };
    assert_eq!(
        original.administration_sequence(),
        AdministrationSequence::new(4).unwrap()
    );
    assert_eq!(
        original.after().phase(),
        riffdb_storage_api::FollowerRegistrationPhaseV1::AwaitingBootstrap
    );
    let epoch = ports.shared.durable_commit_epoch();
    assert_eq!(
        execute(&ports, register(31)),
        ResultV1::Replayed(original.clone())
    );
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);
    let retire = |request| Request::retire(request_id(request), target, original.generation());
    let ResultV1::Applied(released) = execute(&ports, retire(32)) else {
        panic!("retirement");
    };
    assert_eq!(
        released.administration_sequence(),
        AdministrationSequence::new(5).unwrap()
    );
    assert_eq!(
        released.before(),
        Some(riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(original.after()))
    );
    assert_eq!(
        released.after().phase(),
        riffdb_storage_api::FollowerRegistrationPhaseV1::Retired
    );
    let epoch = ports.shared.durable_commit_epoch();
    assert_eq!(execute(&ports, retire(33)), ResultV1::Replayed(released));
    assert_eq!(execute(&ports, register(34)), ResultV1::Replayed(original));
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);
    assert_eq!(audit_count(&ports), 4);
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap();
    assert!(!ports.bootstrap_id_is_held(target.hold_id()).unwrap());
}

/// ADR-0403 decisions 1 and 8: a registration made before an epoch step,
/// for a follower that never acknowledged on the stepped chain (a dead
/// follower, the usual reason to retire one), is retired by an operator who
/// names the source's current epoch. The hold keeps the lineage it was
/// registered under, which the current one continues; a target below the
/// hold's epoch, or above the source's, is still refused.
// req: CPC-027, REP-006
#[test]
fn a_registration_made_before_an_epoch_step_is_retired_at_the_stepped_epoch() {
    use riffdb_storage_api::{EpochStepOutcomeV1, EpochStepRequestV1};
    let (_scope, ports, target) = fixture();
    let ResultV1::Applied(original) = execute(&ports, register(target)) else {
        panic!("registration");
    };
    let before = history(&ports);
    let to = LeadershipEpochV1::new(before.lineage().leadership_epoch().get() + 2).unwrap();
    assert!(matches!(
        ports
            .step_epoch(EpochStepRequestV1 {
                to_epoch: to,
                history_incarnation: before.lineage().history_incarnation(),
                anchor_sequence: before.tail().sequence(),
                anchor_hash: before.tail().history_hash(),
                designation_digest: [0x6d; 32],
            })
            .unwrap(),
        EpochStepOutcomeV1::Stepped(_)
    ));
    let at = |epoch| {
        ReplicationFollowerAuditTargetV1::new(
            target.database_id(),
            target.history_incarnation(),
            epoch,
            target.hold_id(),
        )
        .unwrap()
    };
    let stepped = at(to);
    // The pre-step target names an epoch the source has left.
    assert!(matches!(
        execute(
            &ports,
            Request::retire(request_id(31), target, original.generation())
        ),
        ResultV1::Refused(_)
    ));
    let ResultV1::Applied(released) = execute(
        &ports,
        Request::retire(request_id(32), stepped, original.generation()),
    ) else {
        panic!("retirement at the stepped epoch");
    };
    assert_eq!(
        released.after().phase(),
        riffdb_storage_api::FollowerRegistrationPhaseV1::Retired
    );
    assert_eq!(released.after().hold().lineage(), before.lineage());
    assert_eq!(
        execute(
            &ports,
            Request::retire(request_id(33), stepped, original.generation())
        ),
        ResultV1::Replayed(released)
    );
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap();
}

fn history(ports: &RedbOperationalPorts) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap()
}
fn register(target: ReplicationFollowerAuditTargetV1) -> Request {
    Request::register(
        request_id(30),
        target,
        FollowerHoldBudget::new(3).unwrap(),
        None,
    )
}

#[test]
fn lifecycle_refusals_and_abandonment_preserve_history_and_original_generation() {
    use riffdb_storage_api::{
        ChangelogTransactionSequence, ReplicationAdministrationRefusalV1 as Refused,
    };
    let (_scope, ports, target) = fixture();
    let before = history(&ports);
    let candidate =
        ReplicationAdministrationCandidateV1::new(register(target), principal(capability_id(3)));
    let transaction = ports
        .begin_replication_administration(candidate.clone())
        .unwrap();
    let (awaiting, _) = transaction.read_transaction_current().unwrap();
    awaiting.abandon();
    assert_eq!(history(&ports), before);
    let transaction = ports
        .begin_replication_administration(candidate.clone())
        .unwrap();
    let (awaiting, _) = transaction.read_transaction_current().unwrap();
    let substitute = ReplicationAdministrationCandidateV1::new(
        Request::register(
            request_id(31),
            target,
            FollowerHoldBudget::new(4).unwrap(),
            None,
        ),
        principal(capability_id(3)),
    );
    assert!(
        awaiting
            .commit(ReplicationAdministrationIntentV1::new(
                substitute,
                Timestamp::new(15, 0).unwrap()
            ))
            .is_err()
    );
    assert_eq!(history(&ports), before);
    let missing = Request::retire(request_id(32), target, before.tail().sequence());
    assert_eq!(
        execute(&ports, missing),
        ResultV1::Refused(Refused::RegistrationMissingOrStale)
    );
    let foreign = ReplicationFollowerAuditTargetV1::new(
        target.database_id(),
        2,
        target.leadership_epoch(),
        target.hold_id(),
    )
    .unwrap();
    assert_eq!(
        execute(&ports, register(foreign)),
        ResultV1::Refused(Refused::LineageMismatch)
    );
    assert_eq!(history(&ports), before);
    let ResultV1::Applied(original) = execute(&ports, register(target)) else {
        panic!("created");
    };
    let before = history(&ports);
    assert_eq!(
        execute(
            &ports,
            Request::retire(
                request_id(33),
                target,
                ChangelogTransactionSequence::new(original.generation().get() + 1).unwrap()
            )
        ),
        ResultV1::Refused(Refused::RegistrationMissingOrStale)
    );
    assert_eq!(
        execute(
            &ports,
            Request::register(
                request_id(34),
                target,
                FollowerHoldBudget::new(4).unwrap(),
                None
            )
        ),
        ResultV1::Refused(Refused::RegistrationConflict)
    );
    assert_eq!(history(&ports), before);
    assert_eq!(audit_count(&ports), 3);
}

#[test]
fn lifecycle_adopts_legacy_fence_and_retirement_releases_only_matching_bootstrap_custody() {
    use riffdb_storage_api::{
        FollowerRegistrationPhaseV1 as Phase, ReplicationSourceHoldKindV1 as Kind,
        ReplicationSourceHoldV1 as Hold,
    };
    let (_scope, ports, target) = fixture();
    let before = history(&ports);
    let legacy = Hold::new(
        target.hold_id(),
        Kind::FollowerAcknowledgement,
        before.lineage(),
        before.tail(),
    );
    let mut source = ports.replication_source_control();
    source.register(legacy).unwrap();
    let ResultV1::Applied(original) = execute(&ports, register(target)) else {
        panic!("adopted");
    };
    assert_eq!(original.after().hold(), legacy);
    assert_eq!(original.after().phase(), Phase::Attached);
    assert_eq!(
        execute(&ports, register(target)),
        ResultV1::Replayed(original)
    );

    let pending = ReplicationFollowerAuditTargetV1::new(
        target.database_id(),
        1,
        target.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x72; 16]).unwrap(),
    )
    .unwrap();
    let ResultV1::Applied(original) = execute(&ports, register(pending)) else {
        panic!("pending");
    };
    let before = history(&ports);
    let job = Hold::new(
        pending.hold_id(),
        Kind::Bootstrap,
        before.lineage(),
        before.tail(),
    );
    let archive = Hold::new(
        pending.hold_id(),
        Kind::ArchiveAcknowledgement,
        before.lineage(),
        before.tail(),
    );
    source.register(job).unwrap();
    source.register(archive).unwrap();
    execute(
        &ports,
        Request::retire(request_id(40), pending, original.generation()),
    );
    let pin = ports.shared.database.begin_read().unwrap();
    let holds = pin
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .unwrap();
    assert!(holds.get(job.storage_key().as_slice()).unwrap().is_none());
    assert!(
        holds
            .get(archive.storage_key().as_slice())
            .unwrap()
            .is_some()
    );
    assert!(
        ports.bootstrap_id_is_held(pending.hold_id()).unwrap(),
        "independent archive custody"
    );
    assert!(source.attach_bootstrap(job).is_err());
    history(&ports);
}

#[test]
fn lifecycle_drains_published_journal_audit_before_assigning_its_sequence() {
    use riffdb_storage_api::ServiceAuditGroupAppend;
    let (_scope, mut ports, target) = fixture();
    let ServiceAuditGroupAppend::Submitted(fence) = ports
        .submit_service_audit_group(&[denied_audit(50)])
        .unwrap()
    else {
        panic!("journaled audit");
    };
    fence.wait().unwrap();
    let ResultV1::Applied(record) = execute(&ports, register(target)) else {
        panic!("registered");
    };
    assert_eq!(
        record.observed().frontier().administration(),
        AdministrationSequence::new(4)
    );
    assert_eq!(
        record.administration_sequence(),
        AdministrationSequence::new(5).unwrap()
    );
    assert_eq!(audit_count(&ports), 4);
    history(&ports);
}

#[test]
fn registration_capacity_refuses_new_identity_but_preserves_legacy_adoption() {
    use riffdb_storage_api::{
        MAX_REPLICATION_SOURCE_HOLDS_V1, ReplicationAdministrationRefusalV1 as Refused,
        ReplicationSourceHoldKindV1 as Kind, ReplicationSourceHoldV1 as Hold,
        proto_codec::encode_replication_source_hold_v1,
    };
    let (_scope, ports, target) = fixture();
    let before = history(&ports);
    let write = ports.shared.database.begin_write().unwrap();
    {
        let mut holds = write
            .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
            .unwrap();
        for id in 1..=MAX_REPLICATION_SOURCE_HOLDS_V1 {
            let hold = Hold::new(
                ReplicationSourceHoldIdV1::new(u128::from(id).to_be_bytes()).unwrap(),
                Kind::FollowerAcknowledgement,
                before.lineage(),
                before.tail(),
            );
            let bytes = encode_replication_source_hold_v1(hold).unwrap();
            holds
                .insert(hold.storage_key().as_slice(), bytes.as_bytes())
                .unwrap();
        }
    }
    ports.shared.commit_durable(write).unwrap();
    assert_eq!(
        execute(&ports, register(target)),
        ResultV1::Refused(Refused::CapacityExhausted)
    );
    assert_eq!(history(&ports), before);
    let existing = ReplicationFollowerAuditTargetV1::new(
        target.database_id(),
        1,
        target.leadership_epoch(),
        ReplicationSourceHoldIdV1::new(1_u128.to_be_bytes()).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        execute(&ports, register(existing)),
        ResultV1::Applied(_)
    ));
    history(&ports);
}

#[test]
fn replication_administration_crash_child() {
    let Some(path) = std::env::var_os("RIFFDB_REPLICATION_ADMIN_PATH") else {
        return;
    };
    let ports = reopen_operational(std::path::Path::new(&path));
    let history = history(&ports);
    let target = ReplicationFollowerAuditTargetV1::new(
        database_id(),
        1,
        LeadershipEpochV1::initial(),
        ReplicationSourceHoldIdV1::new([0x71; 16]).unwrap(),
    )
    .unwrap();
    let request = if std::env::var("RIFFDB_REPLICATION_ADMIN_RETIRE").unwrap() == "1" {
        Request::retire(request_id(32), target, history.tail().sequence())
    } else {
        register(target)
    };
    execute(&ports, request);
    panic!("selected crash edge was not reached");
}

#[test]
fn lifecycle_process_crashes_recover_complete_receipt_hold_and_allocator_or_neither() {
    use std::process::{Command, Stdio};
    for retire in [false, true] {
        for edge in [
            "administration-audit",
            "administration-hold",
            "administration-receipted",
            "administration-committed",
        ] {
            let (scope, ports, target) = fixture();
            let original = if retire {
                let ResultV1::Applied(record) = execute(&ports, register(target)) else {
                    panic!("registered");
                };
                Some(record)
            } else {
                None
            };
            let before = history(&ports);
            let count = audit_count(&ports);
            drop(ports);
            let status = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "administration::tests::replication_writes::replication_administration_crash_child"])
                .env("RIFFDB_REPLICATION_ADMIN_PATH", &scope.0)
                .env("RIFFDB_REPLICATION_ADMIN_RETIRE", if retire { "1" } else { "0" })
                .env("RIFFDB_V3_SOURCE_CONTROL_EDGE", edge)
                .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).status().unwrap();
            assert_eq!(status.code(), Some(93), "{edge}, retire={retire}");
            let committed = edge == "administration-committed";
            for _ in 0..2 {
                let ports = reopen_operational(&scope.0);
                let after = history(&ports);
                assert_eq!(
                    after.tail().sequence().get(),
                    before.tail().sequence().get() + u64::from(committed)
                );
                assert_eq!(
                    after.tail().frontier().application(),
                    before.tail().frontier().application()
                );
                assert_eq!(audit_count(&ports), count + usize::from(committed));
                assert_eq!(
                    ports.bootstrap_id_is_held(target.hold_id()).unwrap(),
                    if retire { !committed } else { committed }
                );
            }
            let ports = reopen_operational(&scope.0);
            let request = original.map_or_else(
                || register(target),
                |record| Request::retire(request_id(33), target, record.generation()),
            );
            assert_eq!(
                matches!(execute(&ports, request), ResultV1::Replayed(_)),
                committed,
                "recovery replay"
            );
        }
    }
}

/// The control plane's fixed service principal, with capability `seed`.
fn control_principal(seed: u8) -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        riffdb_types::ActorId::new("riffdb-control-plane").unwrap(),
        riffdb_types::ActorKind::Service,
        capability_id(seed),
        std::num::NonZeroU64::MIN,
    )
}

fn control_request(
    hold: u8,
    placement: riffdb_storage_api::ControlRegistrationPlacementV1,
) -> riffdb_storage_api::ControlRegistrationRequestV1 {
    riffdb_storage_api::ControlRegistrationRequestV1::new(
        ReplicationSourceHoldIdV1::new([hold; 16]).unwrap(),
        placement,
        FollowerHoldBudget::new(1 << 20).unwrap(),
        control_principal(hold),
    )
}

/// The stored hold row of `hold`.
fn hold_row(
    ports: &RedbOperationalPorts,
    hold: u8,
) -> Option<riffdb_storage_api::ReplicationSourceHoldStateV1> {
    let key = riffdb_storage_api::ReplicationSourceHoldV1::storage_key_for(
        ReplicationSourceHoldIdV1::new([hold; 16]).unwrap(),
        riffdb_storage_api::ReplicationSourceHoldKindV1::FollowerAcknowledgement,
    );
    let pin = ports.shared.database.begin_read().unwrap();
    let holds = pin
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .unwrap();
    holds.get(key.as_slice()).unwrap().map(|row| {
        *riffdb_storage_api::proto_codec::decode_replication_source_hold(row.value())
            .unwrap()
            .value()
    })
}

/// ADR-0410 decision 4 and Amendment 1 (CPC-012): a control-plane
/// registration is asked for its authority inside its write transaction at
/// the store's epoch, writes nothing when refused, and otherwise writes the
/// registration row, its hold and one audit record naming the control
/// plane's service principal and the designation epoch, atomically; a repeat
/// by hold id writes nothing, also after a restart.
// req: CPC-012
#[test]
fn control_registration_is_authorized_atomic_and_idempotent_by_hold_id() {
    use riffdb_storage_api::{
        ControlRegistrationOutcomeV1 as Outcome, ControlRegistrationPlacementV1 as Placement,
        ControlRegistrationPort as _, ControlRegistrationRefusalV1 as Refusal,
        FollowerRegistrationPhaseV1, ReplicationAdministrationOriginV1,
        ReplicationSourceHoldStateV1,
    };
    let (scope, ports, _) = fixture();
    let before = history(&ports);
    let audits = audit_count(&ports);
    let epoch = ports.shared.durable_commit_epoch();
    let at = Timestamp::new(40, 0).unwrap();

    // Refused authority: asked at the store's epoch, nothing written.
    let mut asked = Vec::new();
    assert_eq!(
        ports
            .register_control_member(control_request(0x51, Placement::Anchor), at, &mut |e| {
                asked.push(e);
                false
            })
            .unwrap(),
        Outcome::Refused(Refusal::NotAuthorized)
    );
    assert_eq!(asked, [before.lineage().leadership_epoch()]);
    assert_eq!(audit_count(&ports), audits);
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);
    assert_eq!(history(&ports), before);
    assert_eq!(hold_row(&ports, 0x51), None);

    // Authorized at the anchor: row, hold and audit record together.
    let Outcome::Registered(record) = ports
        .register_control_member(control_request(0x51, Placement::Anchor), at, &mut |_| true)
        .unwrap()
    else {
        panic!("registered");
    };
    assert_eq!(audit_count(&ports), audits + 1);
    assert_eq!(record.before(), None);
    let after = record.after();
    assert_eq!(after.phase(), FollowerRegistrationPhaseV1::Attached);
    assert_eq!(after.hold().fence(), before.anchor());
    assert_eq!(after.hold().lineage(), before.lineage());
    let ReplicationAdministrationOriginV1::ControlPlane {
        principal,
        designation_epoch,
    } = record.origin()
    else {
        panic!("a control-plane origin");
    };
    assert_eq!(principal.principal_id().as_str(), "riffdb-control-plane");
    assert_eq!(principal.actor_kind(), riffdb_types::ActorKind::Service);
    assert_eq!(*designation_epoch, before.lineage().leadership_epoch());
    assert_eq!(
        hold_row(&ports, 0x51),
        Some(ReplicationSourceHoldStateV1::Registered(after))
    );

    // Idempotent by hold id, under a fresh capability and either placement.
    let epoch = ports.shared.durable_commit_epoch();
    for placement in [Placement::Anchor, Placement::Bootstrap] {
        assert_eq!(
            ports
                .register_control_member(control_request(0x51, placement), at, &mut |_| true)
                .unwrap(),
            Outcome::AlreadyRegistered
        );
    }
    assert_eq!(audit_count(&ports), audits + 1);
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);

    // A learner added under this primary awaits its bootstrap at the tail
    // the registration found.
    let tail = history(&ports).tail();
    let Outcome::Registered(learner) = ports
        .register_control_member(control_request(0x52, Placement::Bootstrap), at, &mut |_| true)
        .unwrap()
    else {
        panic!("registered");
    };
    assert_eq!(
        learner.after().phase(),
        FollowerRegistrationPhaseV1::AwaitingBootstrap
    );
    assert_eq!(learner.after().hold().fence(), tail);
    assert!(learner.administration_sequence() > record.administration_sequence());

    // A restart finds both, and writes nothing.
    drop(ports);
    let ports = reopen_operational(&scope.0);
    let epoch = ports.shared.durable_commit_epoch();
    for hold in [0x51, 0x52] {
        assert_eq!(
            ports
                .register_control_member(control_request(hold, Placement::Anchor), at, &mut |_| true)
                .unwrap(),
            Outcome::AlreadyRegistered
        );
    }
    assert_eq!(audit_count(&ports), audits + 2);
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap();
}

/// ADR-0410 Amendment 2: a control-plane registration places its hold at the
/// anchor, or at the tail awaiting bootstrap, for retention only. Neither
/// counts as an acknowledgement in the source progress a release, the
/// voter-removal barrier or a cutover count reads, until the member
/// acknowledges a position past the anchor under the store's epoch.
// req: CPC-012, REP-006
#[test]
fn a_control_registration_counts_as_no_acknowledgement_until_the_member_acknowledges() {
    use riffdb_storage_api::{
        ControlRegistrationOutcomeV1 as Outcome, ControlRegistrationPlacementV1 as Placement,
        ControlRegistrationPort as _,
    };
    let (_scope, ports, _) = fixture();
    let at = Timestamp::new(40, 0).unwrap();
    let mut registered = Vec::new();
    for (hold, placement) in [(0x51, Placement::Anchor), (0x52, Placement::Bootstrap)] {
        let Outcome::Registered(record) = ports
            .register_control_member(control_request(hold, placement), at, &mut |_| true)
            .unwrap()
        else {
            panic!("registered");
        };
        registered.push(record.after().hold());
    }
    let progress = |ports: &RedbOperationalPorts| {
        ports
            .published_changelog_snapshot_v3()
            .unwrap()
            .replication_source_progress_v3()
            .unwrap()
    };
    let observed = progress(&ports);
    // Both pin retention ...
    assert_eq!(observed.follower_count(), 2);
    assert_eq!(observed.oldest_acknowledged(), Some(history(&ports).anchor()));
    // ... and neither is an acknowledgement.
    assert_eq!(
        observed.kth_follower_acknowledged(std::num::NonZeroU32::MIN),
        None,
        "a registration at the anchor or awaiting bootstrap acknowledges nothing"
    );

    // The anchored member acknowledges the tail under the store's epoch: it
    // counts there, and only it does.
    let tail = history(&ports).tail();
    let anchored = registered[0];
    let acknowledged = riffdb_storage_api::ReplicationSourceHoldV1::new(
        anchored.id(),
        anchored.kind(),
        anchored.lineage(),
        tail,
    );
    assert!(
        ports
            .replication_source_control()
            .advance_acknowledgement(acknowledged)
            .unwrap()
    );
    let observed = progress(&ports);
    assert_eq!(observed.follower_count(), 2);
    assert_eq!(
        observed.kth_follower_acknowledged(std::num::NonZeroU32::MIN),
        Some(tail)
    );
    assert_eq!(
        observed.kth_follower_acknowledged(std::num::NonZeroU32::new(2).unwrap()),
        None
    );
}

/// A control-plane registration never revives a retired registration of
/// the same hold id: it is refused as a conflict and writes nothing.
// req: CPC-012
#[test]
fn control_registration_of_a_retired_hold_is_a_conflict() {
    use riffdb_storage_api::{
        ControlRegistrationOutcomeV1 as Outcome, ControlRegistrationPlacementV1 as Placement,
        ControlRegistrationPort as _, ControlRegistrationRefusalV1 as Refusal,
    };
    let (_scope, ports, target) = fixture();
    let ResultV1::Applied(original) = execute(&ports, register(target)) else {
        panic!("registration");
    };
    assert!(matches!(
        execute(
            &ports,
            Request::retire(request_id(31), target, original.generation())
        ),
        ResultV1::Applied(_)
    ));
    let audits = audit_count(&ports);
    let row = hold_row(&ports, 0x71);
    assert_eq!(
        ports
            .register_control_member(
                control_request(0x71, Placement::Anchor),
                Timestamp::new(40, 0).unwrap(),
                &mut |_| true
            )
            .unwrap(),
        Outcome::Refused(Refusal::Conflict)
    );
    assert_eq!(audit_count(&ports), audits);
    assert_eq!(hold_row(&ports, 0x71), row);
}

/// ADR-0410 Amendment 3 (CPC-029): a bootstrap hold for an attached
/// registration still at the anchor returns it to awaiting bootstrap in the
/// same transaction, keeping its hold and registration point, and it counts
/// toward nothing; one bootstrap hold per hold id. A registration that
/// acknowledged past the anchor is refused as not permitted and nothing is
/// written. A restart validates both and the retained history.
// req: CPC-029
#[test]
fn a_bootstrap_returns_only_an_anchor_registration_to_awaiting_bootstrap() {
    use riffdb_storage_api::{
        ChangelogCursorErrorV3, ControlRegistrationOutcomeV1 as Outcome,
        ControlRegistrationPlacementV1 as Placement, ControlRegistrationPort as _,
        FollowerRegistrationPhaseV1 as Phase, ReplicationSourceHoldKindV1 as Kind,
        ReplicationSourceHoldStateV1 as State, ReplicationSourceHoldV1 as Hold,
    };
    let (scope, ports, _) = fixture();
    let at = Timestamp::new(40, 0).unwrap();
    let mut registered = Vec::new();
    for hold in [0x51, 0x53] {
        let Outcome::Registered(record) = ports
            .register_control_member(control_request(hold, Placement::Anchor), at, &mut |_| true)
            .unwrap()
        else {
            panic!("registered");
        };
        registered.push(record.after());
    }
    // 0x53 acknowledges past the anchor.
    let tail = history(&ports).tail();
    let progressed = registered[1].hold();
    assert!(
        ports
            .replication_source_control()
            .advance_acknowledgement(Hold::new(
                progressed.id(),
                progressed.kind(),
                progressed.lineage(),
                tail,
            ))
            .unwrap()
    );
    let progressed_row = hold_row(&ports, 0x53);
    let current = history(&ports);
    let bootstrap =
        |id: ReplicationSourceHoldIdV1, fence| Hold::new(id, Kind::Bootstrap, current.lineage(), fence);

    // Refused as not permitted: nothing written.
    let before = history(&ports);
    assert!(matches!(
        ports
            .replication_source_control()
            .register(bootstrap(progressed.id(), current.tail())),
        Err(ChangelogCursorErrorV3::BootstrapNotPermitted)
    ));
    assert_eq!(history(&ports), before);
    assert_eq!(hold_row(&ports, 0x53), progressed_row);

    // The anchor registration returns to awaiting bootstrap with its hold.
    let anchored = registered[0];
    assert_eq!(anchored.hold().fence(), current.anchor());
    let cut = current.tail();
    assert!(
        ports
            .replication_source_control()
            .register(bootstrap(anchored.hold().id(), cut))
            .unwrap()
    );
    let Some(State::Registered(awaiting)) = hold_row(&ports, 0x51) else {
        panic!("a registration");
    };
    assert_eq!(awaiting.phase(), Phase::AwaitingBootstrap);
    assert_eq!(awaiting.hold(), anchored.hold());
    assert_eq!(awaiting.registered_at(), anchored.registered_at());
    assert_eq!(awaiting.generation(), anchored.generation());
    assert_eq!(awaiting.budget(), anchored.budget());
    // A resume at the same cut writes nothing; a second begin at another
    // fence is refused.
    let resumed = history(&ports);
    assert!(
        !ports
            .replication_source_control()
            .register(bootstrap(anchored.hold().id(), cut))
            .unwrap()
    );
    assert_eq!(history(&ports), resumed);
    assert!(
        ports
            .replication_source_control()
            .register(bootstrap(anchored.hold().id(), resumed.tail()))
            .is_err()
    );
    // It counts toward nothing; only the progressed member counts.
    let observed = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .replication_source_progress_v3()
        .unwrap();
    assert_eq!(observed.follower_count(), 2);
    assert_eq!(
        observed.kth_follower_acknowledged(std::num::NonZeroU32::MIN),
        Some(tail)
    );
    assert_eq!(
        observed.kth_follower_acknowledged(std::num::NonZeroU32::new(2).unwrap()),
        None
    );
    // Its acknowledgements are refused while it awaits bootstrap.
    assert!(
        ports
            .replication_source_control()
            .advance_acknowledgement(Hold::new(
                anchored.hold().id(),
                Kind::FollowerAcknowledgement,
                anchored.hold().lineage(),
                resumed.tail(),
            ))
            .is_err()
    );

    // A restart validates the returned registration and the history.
    drop(ports);
    let ports = reopen_operational(&scope.0);
    assert_eq!(hold_row(&ports, 0x51), Some(State::Registered(awaiting)));
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap();
}

/// ADR-0410 Amendment 12 decision 1 (proposed), as WP-984 implements it: a
/// `Continue` epoch step of the same primary keeps its outstanding
/// accepted-loss permissions, each re-stamped to the stepped epoch, and the
/// stepped store reopens with them.
// req: CPC-011
#[test]
fn an_epoch_step_keeps_outstanding_permissions_at_the_stepped_epoch() {
    use riffdb_storage_api::{
        AcceptedLossPermissionV1, AuthoritativeNamespaceV2, EpochStepOutcomeV1,
        EpochStepRequestV1, ReplicationPrimaryAdmissionReadPort as _,
        ReplicationPrimaryAdmissionV1,
    };
    let (scope, ports, _) = fixture();
    let before = history(&ports);
    let lineage = before.lineage();
    let permission = |epoch| {
        AcceptedLossPermissionV1::new(
            std::num::NonZeroU64::new(7).unwrap(),
            std::num::NonZeroU64::new(1),
            epoch,
        )
    };
    {
        let write = ports.shared.database.begin_write().unwrap();
        {
            let mut meta = write.open_table(crate::layout::META).unwrap();
            meta.insert(
                AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
                    .metadata_key()
                    .unwrap(),
                riffdb_storage_api::proto_codec::encode_replication_primary_admission(
                    &ReplicationPrimaryAdmissionV1::active_with_permissions(
                        lineage,
                        vec![permission(lineage.leadership_epoch())],
                    )
                    .unwrap(),
                )
                .unwrap()
                .as_bytes(),
            )
            .unwrap();
        }
        write.commit().unwrap();
    }
    let to = LeadershipEpochV1::new(lineage.leadership_epoch().get() + 2).unwrap();
    let outcome = ports
        .step_epoch(EpochStepRequestV1 {
            to_epoch: to,
            history_incarnation: lineage.history_incarnation(),
            anchor_sequence: before.tail().sequence(),
            anchor_hash: before.tail().history_hash(),
            designation_digest: [0x6e; 32],
        })
        .unwrap();
    assert!(
        matches!(outcome, EpochStepOutcomeV1::Stepped(_)),
        "{outcome:?}"
    );
    let admission = ports.read_replication_primary_admission().unwrap();
    assert_eq!(admission.lineage().leadership_epoch(), to);
    assert_eq!(admission.accepted_loss_permissions(), &[permission(to)]);
    drop(ports);
    let reopened = reopen_operational(&scope.0);
    assert_eq!(
        reopened
            .read_replication_primary_admission()
            .unwrap()
            .accepted_loss_permissions(),
        &[permission(to)]
    );
}
