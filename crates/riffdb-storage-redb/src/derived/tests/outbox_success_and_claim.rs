//! `ADR-0418` Amendment 2 at the storage boundary: a success group and the
//! next page's claim group commit as one frame, successes first and claims
//! against the view including them; a refused or wholly changed claim group
//! leaves a frame of the success group alone, and nothing applying leaves no
//! frame. Standard and Hardened derive identical receipts.
// req: EFF-002, EFF-003, CON-004, REC-001
use super::*;
use riffdb_storage_api::{
    AuthoritativeNamespaceV1, AuthoritativeTransactionV3, OutboxClaimGroupResultV1,
    OutboxClaimGroupV1, OutboxSucceedGroupResultV1, OutboxSucceedGroupV1, PublishedDurableSnapshot,
};

const GROUP: u32 = 64;

fn history(ports: &RedbOperationalPorts) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap()
}

/// Receipts after `point` in the published composite view.
fn receipts_after(
    ports: &RedbOperationalPorts,
    point: riffdb_storage_api::ChangelogHistoryPointV3,
) -> Vec<AuthoritativeTransactionV3> {
    let snapshot =
        crate::changelog::RedbPublishedSnapshot::new(ports.begin_composite_read().unwrap());
    let mut receipts = snapshot
        .changelog_receipts_v3(history(ports).lineage(), point)
        .unwrap();
    let mut all = Vec::new();
    while let Some(receipt) = receipts.next_receipt().unwrap() {
        all.push(receipt);
    }
    all
}

fn claim(event_id: EventId) -> OutboxClaimV1 {
    OutboxClaimV1::new(
        event_id,
        OutboxStatusObservationV1::AbsentInitialPending,
        destination(),
        timestamp(30),
        timestamp(40),
    )
    .unwrap()
}

fn claims(ids: &[EventId]) -> OutboxClaimGroupV1 {
    OutboxClaimGroupV1::new(ids.iter().copied().map(claim).collect()).unwrap()
}

/// Claims `ids` as one group and returns their success group.
fn delivered(ports: &mut RedbOperationalPorts, ids: &[EventId]) -> OutboxSucceedGroupV1 {
    let OutboxClaimGroupResultV1::Complete(completion) =
        ports.claim_outbox_group(&claims(ids)).unwrap()
    else {
        panic!("fixture authority must exist");
    };
    OutboxSucceedGroupV1::new(
        completion
            .results()
            .iter()
            .map(|result| {
                let OutboxTransitionResultV1::Applied(delivering) = result else {
                    panic!("fresh events must be claimed: {result:?}");
                };
                OutboxSucceedV1::new(delivering.clone(), timestamp(35)).unwrap()
            })
            .collect(),
    )
    .unwrap()
}

/// Two pages of `GROUP` pending events: page n claimed, page n+1 pending.
fn pages(ports: &mut RedbOperationalPorts) -> (OutboxSucceedGroupV1, Vec<EventId>) {
    let first = seed_command(ports, CommitSequence::first(), GROUP)
        .iter()
        .map(StoredDurableEventV1::event_id)
        .collect::<Vec<_>>();
    let second = seed_command(ports, CommitSequence::new(2).unwrap(), GROUP)
        .iter()
        .map(StoredDurableEventV1::event_id)
        .collect::<Vec<_>>();
    (delivered(ports, &first), second)
}

fn all_applied<'a>(results: impl IntoIterator<Item = &'a OutboxTransitionResultV1>) -> bool {
    results
        .into_iter()
        .all(|result| matches!(result, OutboxTransitionResultV1::Applied(_)))
}

fn status(ports: &RedbOperationalPorts, event_id: EventId) -> OutboxStatusObservationV1 {
    let OutboxStatusReadResultV1::Status(status) = ports.read_outbox_status(event_id).unwrap()
    else {
        panic!("fixture authority must exist");
    };
    status
}

fn combined(ports: &mut RedbOperationalPorts) -> Vec<AuthoritativeTransactionV3> {
    let (successes, next) = pages(ports);
    let before = history(ports).tail();
    let (succeeded, claimed) = ports
        .succeed_and_claim_outbox(&successes, &claims(&next))
        .unwrap();
    let OutboxSucceedGroupResultV1::Complete(succeeded) = succeeded else {
        panic!("fixture authority must exist");
    };
    let OutboxClaimGroupResultV1::Complete(claimed) = claimed else {
        panic!("fixture authority must exist");
    };
    assert!(all_applied(succeeded.results()));
    assert!(all_applied(claimed.results()));
    for transition in successes.transitions() {
        assert_eq!(
            status(ports, transition.event_id()),
            OutboxStatusObservationV1::Present(transition.updated().clone())
        );
    }
    for claim in claims(&next).claims() {
        assert_eq!(
            status(ports, claim.event_id()),
            OutboxStatusObservationV1::Present(claim.updated().clone())
        );
    }
    if ports.standard_writer_journal_enabled() {
        ports.shared.checkpoint_offline_source_for_test().unwrap();
    }
    receipts_after(ports, before)
}

#[test]
fn a_success_group_and_the_next_claim_group_commit_as_one_frame() {
    let (_standard_path, mut standard) = operational("outbox-success-and-claim-standard");
    let (_hardened_path, mut hardened) = operational_hardened("outbox-success-and-claim-hardened");
    let journaled = combined(&mut standard);
    let direct = combined(&mut hardened);
    // One frame, one receipt: 64 successes then 64 claims.
    assert_eq!(journaled.len(), 1);
    let receipt = &journaled[0];
    assert_eq!(
        receipt.attribution(),
        riffdb_storage_api::ChangelogAttributionV3::OutboxTransition
    );
    let outbox = receipt
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == AuthoritativeNamespaceV1::OutboxStatus)
        .collect::<Vec<_>>();
    assert_eq!(outbox.len(), 2 * GROUP as usize);
    assert_eq!(
        journaled, direct,
        "Standard and Hardened derive the same receipt"
    );
    assert_eq!(
        standard.shared.outbox_stage_census.snapshot(),
        [[0; 3]; crate::OUTBOX_NATIVE_STAGES_V1],
        "a journaled combined frame makes no direct commit"
    );
}

#[test]
fn a_refused_claim_group_leaves_a_frame_of_the_success_group_alone() {
    let (_path, mut ports) = operational("outbox-success-and-refused-claim");
    let (successes, next) = pages(&mut ports);
    // Page n+1 was claimed elsewhere first: every claim observes a change.
    let raced = claims(&next);
    let OutboxClaimGroupResultV1::Complete(_) = ports.claim_outbox_group(&raced).unwrap() else {
        panic!("fixture authority must exist");
    };
    let before = history(&ports).tail();
    let (succeeded, claimed) = ports.succeed_and_claim_outbox(&successes, &raced).unwrap();
    let OutboxSucceedGroupResultV1::Complete(succeeded) = succeeded else {
        panic!("fixture authority must exist");
    };
    let OutboxClaimGroupResultV1::Complete(claimed) = claimed else {
        panic!("fixture authority must exist");
    };
    assert!(all_applied(succeeded.results()));
    assert!(
        claimed
            .results()
            .iter()
            .all(|result| matches!(result, OutboxTransitionResultV1::StateChanged(_)))
    );
    let receipts = receipts_after(&ports, before);
    assert_eq!(receipts.len(), 1, "one frame of the success group alone");
    assert_eq!(receipts[0].mutations().len(), GROUP as usize);
    for transition in successes.transitions() {
        assert_eq!(
            status(&ports, transition.event_id()),
            OutboxStatusObservationV1::Present(transition.updated().clone())
        );
    }

    // Neither group applying leaves no frame.
    let after = history(&ports).tail();
    let (succeeded, claimed) = ports.succeed_and_claim_outbox(&successes, &raced).unwrap();
    for results in [
        match &succeeded {
            OutboxSucceedGroupResultV1::Complete(completion) => completion.results().to_vec(),
            OutboxSucceedGroupResultV1::AuthoritativeIntentMissing => panic!("authority exists"),
        },
        match &claimed {
            OutboxClaimGroupResultV1::Complete(completion) => completion.results().to_vec(),
            OutboxClaimGroupResultV1::AuthoritativeIntentMissing => panic!("authority exists"),
        },
    ] {
        assert!(
            results
                .iter()
                .all(|result| matches!(result, OutboxTransitionResultV1::StateChanged(_)))
        );
    }
    assert_eq!(history(&ports).tail(), after, "no frame");
}

#[test]
fn a_claim_group_missing_its_intent_leaves_the_success_group_alone() {
    let (_path, mut ports) = operational("outbox-success-and-missing-claim");
    let (successes, mut next) = pages(&mut ports);
    // An event with no authoritative intent refuses the whole claim group.
    next[GROUP as usize - 1] = EventId::new(CommitSequence::new(99).unwrap(), 0);
    let before = history(&ports).tail();
    let (succeeded, claimed) = ports
        .succeed_and_claim_outbox(&successes, &claims(&next))
        .unwrap();
    assert!(matches!(
        claimed,
        OutboxClaimGroupResultV1::AuthoritativeIntentMissing
    ));
    let OutboxSucceedGroupResultV1::Complete(succeeded) = succeeded else {
        panic!("fixture authority must exist");
    };
    assert!(all_applied(succeeded.results()));
    let receipts = receipts_after(&ports, before);
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].mutations().len(), GROUP as usize);
    for event_id in &next[..GROUP as usize - 1] {
        assert_eq!(
            status(&ports, *event_id),
            OutboxStatusObservationV1::AbsentInitialPending,
            "no claim of a refused group applies"
        );
    }
}

#[test]
fn a_claim_is_evaluated_against_the_successes_before_it() {
    let (_path, mut ports) = operational("outbox-success-then-claim-view");
    let (successes, next) = pages(&mut ports);
    // A claim on an event this frame delivers observes it Delivered.
    let first = successes.transitions()[0].event_id();
    let overlapping = OutboxClaimGroupV1::new(vec![claim(first), claim(next[0])]).unwrap();
    let before = history(&ports).tail();
    let (succeeded, claimed) = ports
        .succeed_and_claim_outbox(&successes, &overlapping)
        .unwrap();
    let OutboxSucceedGroupResultV1::Complete(succeeded) = succeeded else {
        panic!("fixture authority must exist");
    };
    assert!(all_applied(succeeded.results()));
    let OutboxClaimGroupResultV1::Complete(claimed) = claimed else {
        panic!("fixture authority must exist");
    };
    assert_eq!(
        claimed.results()[0],
        OutboxTransitionResultV1::StateChanged(OutboxStatusObservationV1::Present(
            successes.transitions()[0].updated().clone()
        ))
    );
    assert!(matches!(
        claimed.results()[1],
        OutboxTransitionResultV1::Applied(_)
    ));
    let receipts = receipts_after(&ports, before);
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].mutations().len(), GROUP as usize + 1);
}
