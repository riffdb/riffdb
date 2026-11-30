// The drain of a proposal's write-ahead audit intents (`ADR-0380` decision
// 6): grouped commits keep sidecar order and exactly-once by identity, and
// the largest log, 4,096 intents, fits the swap budget.
// req: CQA-006
use super::*;
use crate::RedbOperationalPorts;
use riffdb_storage_api::{
    AuditPrincipalV1, ServiceAuditAppendIntentV1, ServiceAuditAppendRepository,
};
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, Timestamp,
};
use std::num::NonZeroU64;

/// The proposal audit log's intent bound.
const INTENTS: usize = riffdb_storage_api::MAX_PROPOSAL_AUDIT_INTENTS;

fn intent(request: u64, phase: ServiceAuditPhaseV1) -> ProposalAuditIntentV1 {
    let random = {
        let mut random = [0_u8; 10];
        random[..8].copy_from_slice(&request.to_be_bytes());
        random
    };
    ProposalAuditIntentV1::new(
        ServiceAuditAppendIntentV1::new(
            RequestId::from_unix_milliseconds_and_random(1_700_000_000_000, random).unwrap(),
            Timestamp::new(1_700_000_000, 0).unwrap(),
            ServiceOperationV1::SubscribeToCommits,
            phase,
            AuditPrincipalV1::new(
                ActorId::new("stream-reader").unwrap(),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(31, [0x32; 10]).unwrap(),
                NonZeroU64::MIN,
            ),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .unwrap(),
    )
}

/// A full log as stream audits leave it: each stream's open, and its
/// terminal some streams later, so a request repeats inside any window.
fn full_log() -> Vec<ProposalAuditIntentV1> {
    let streams = u64::try_from(INTENTS / 2).unwrap();
    let mut intents = Vec::with_capacity(INTENTS);
    for stream in 0..streams {
        intents.push(intent(stream, ServiceAuditPhaseV1::Started));
        if stream >= 3 {
            intents.push(intent(stream - 3, ServiceAuditPhaseV1::Succeeded));
        }
    }
    for stream in streams.saturating_sub(3)..streams {
        intents.push(intent(stream, ServiceAuditPhaseV1::Succeeded));
    }
    assert_eq!(intents.len(), INTENTS);
    intents
}

/// A store under the production-default commit profile.
fn standard_store() -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    Vec<riffdb_storage_api::ChangelogHistoryStateV3>,
) {
    crate::changelog_v3_control_tests::fixture_with_commit_profile(
        crate::RedbCommitProfile::Standard,
    )
}

#[test]
fn grouped_intents_commit_in_order_and_exactly_once() {
    let (_scope, mut ports, _states) = standard_store();
    let intents = full_log();
    let tail = |ports: &RedbOperationalPorts| {
        ports
            .shared_ports()
            .changelog_history_tail_v3()
            .unwrap()
            .sequence()
            .get()
    };
    let before = tail(&ports);
    // Every terminal is appended only after its open committed, so all
    // 4,096 appending proves the order held across groups.
    assert_eq!(
        commit_audit_intents_grouped(&mut ports, &intents).unwrap(),
        INTENTS
    );
    let groups = tail(&ports) - before;
    let per_group = u64::try_from(riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS).unwrap();
    assert_eq!(
        groups,
        u64::try_from(INTENTS).unwrap().div_ceil(per_group),
        "{groups} transactions for {INTENTS} intents: they were not grouped"
    );
    // A drain repeated after a crash appends nothing and commits nothing.
    assert_eq!(
        commit_audit_intents_grouped(&mut ports, &intents).unwrap(),
        0
    );
    assert_eq!(tail(&ports) - before, groups);
}

// The measurement recorded in release/evidence/wp-958/cutover-write-park.json
// under audit_intent_drain: the largest log drained grouped and, for
// comparison, one transaction per intent, on a fresh store each.
#[test]
#[ignore = "measurement: recorded in release/evidence/wp-958/cutover-write-park.json"]
fn measure_audit_intent_drain() {
    let intents = full_log();
    let (_grouped_scope, mut grouped, _) = standard_store();
    let started = std::time::Instant::now();
    assert_eq!(
        commit_audit_intents_grouped(&mut grouped, &intents).unwrap(),
        INTENTS
    );
    let grouped_us = started.elapsed().as_micros();
    let (_single_scope, mut single, _) = standard_store();
    let started = std::time::Instant::now();
    for intent in &intents {
        single.append_service_audit(intent.intent()).unwrap();
    }
    let single_us = started.elapsed().as_micros();
    println!(
        "audit_intent_drain intents={INTENTS} grouped_us={grouped_us} single_transaction_us={single_us}"
    );
}
