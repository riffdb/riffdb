//! `ADR-0418` decisions 6 to 9 at the storage boundary: a journaled outbox or
//! event-consumer transition derives the receipt a Hardened direct commit
//! writes, its checkpoint refuses a changed before-image as typed
//! corruption, the Standard direct attribution is refused, and neither kind
//! moves the `ADR-0416` qualification epoch.
// req: CON-004, REC-001, REC-002, REP-002, EFF-002
use super::*;
use crate::consumer_view::ConsumerWrite;
use crate::journal::transition_kill::TransitionLabel;
use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogAttributionV3, EventConsumerIdentityV1,
    EventConsumerSnapshotV1, OutboxDeadLetterV1, OutboxRenewV1, OutboxSafeErrorV1,
    PublishedDurableSnapshot, StoredEventConsumerV1,
};
use riffdb_types::{
    EventConsumerName, PartitionKeyHash, QueryParameterHash, ReactiveModuleHash,
    ReactiveOperationName,
};

fn consumer(seed: u8) -> EventConsumerSnapshotV1 {
    let identity = EventConsumerIdentityV1::new(
        database_id(),
        ReactiveModuleHash::from_bytes([seed; 32]),
        ReactiveOperationName::new("JournaledEvents").expect("operation"),
        QueryParameterHash::from_bytes([seed.wrapping_add(1); 32]),
        EventConsumerName::new(format!("journaled-{seed}")).expect("consumer"),
    );
    EventConsumerSnapshotV1::new(
        StoredEventConsumerV1::initial(identity, PartitionKeyHash::from_bytes([seed; 32]), 1)
            .expect("initial consumer"),
        Vec::new(),
    )
    .expect("consumer snapshot")
}

fn applied(result: OutboxTransitionResultV1) -> StoredOutboxStatusV1 {
    let OutboxTransitionResultV1::Applied(status) = result else {
        panic!("the transition must apply: {result:?}");
    };
    status
}

/// Claims, renews, succeeds, retries and dead-letters outbox events, then
/// creates and retires a consumer: one of every journaled transition shape.
/// Returns the history point the transitions follow.
fn transitions(ports: &mut RedbOperationalPorts) -> riffdb_storage_api::ChangelogHistoryPointV3 {
    let events = seed_command(ports, CommitSequence::first(), 3);
    let seeded = crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap())
        .unwrap()
        .tail();
    let claim = |event: &StoredDurableEventV1| {
        OutboxClaimV1::new(
            event.event_id(),
            OutboxStatusObservationV1::AbsentInitialPending,
            destination(),
            timestamp(10),
            timestamp(20),
        )
        .unwrap()
    };
    let delivering = applied(ports.claim_outbox(&claim(&events[0])).unwrap());
    let renewed = applied(
        ports
            .renew_outbox(&OutboxRenewV1::new(delivering, timestamp(30)).unwrap())
            .unwrap(),
    );
    applied(
        ports
            .succeed_outbox(&OutboxSucceedV1::new(renewed, timestamp(31)).unwrap())
            .unwrap(),
    );
    let failing = applied(ports.claim_outbox(&claim(&events[1])).unwrap());
    applied(
        ports
            .retry_outbox(
                &OutboxRetryV1::new(
                    failing,
                    Some(timestamp(40)),
                    Some(OutboxSafeErrorV1::new("refused").unwrap()),
                )
                .unwrap(),
            )
            .unwrap(),
    );
    applied(
        ports
            .dead_letter_outbox(
                &OutboxDeadLetterV1::new(
                    events[2].event_id(),
                    OutboxStatusObservationV1::AbsentInitialPending,
                    Some(destination()),
                    timestamp(50),
                    None,
                )
                .unwrap(),
            )
            .unwrap(),
    );
    let created = consumer(7);
    let write = ConsumerWrite::begin(ports).unwrap();
    write.replace(None, &created).unwrap();
    write.commit(TransitionLabel::Seek).unwrap();
    let write = ConsumerWrite::begin(ports).unwrap();
    write
        .remove(
            Some(&created),
            created.consumer().identity().identity_hash(),
        )
        .unwrap();
    write.commit(TransitionLabel::Seek).unwrap();
    seeded
}

/// Every receipt after `seeded`, read back from a materialized store: the
/// journaled frames are checkpointed first.
fn receipts_after(
    ports: &RedbOperationalPorts,
    seeded: riffdb_storage_api::ChangelogHistoryPointV3,
) -> Vec<AuthoritativeTransactionV3> {
    if ports.standard_writer_journal_enabled() {
        ports.shared.checkpoint_offline_source_for_test().unwrap();
        assert_eq!(
            ports.shared.journal_suffix_activity().unwrap().1,
            0,
            "the transitions are materialized"
        );
    }
    let snapshot =
        crate::changelog::RedbPublishedSnapshot::new(ports.begin_composite_read().unwrap());
    let history =
        crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap();
    let mut receipts = snapshot
        .changelog_receipts_v3(history.lineage(), seeded)
        .unwrap();
    let mut all = Vec::new();
    while let Some(receipt) = receipts.next_receipt().unwrap() {
        all.push(receipt);
    }
    all
}

#[test]
fn standard_and_hardened_transitions_derive_identical_receipts() {
    let (_standard_path, mut standard) = operational("journaled-receipts-standard");
    let (_hardened_path, mut hardened) = operational_hardened("journaled-receipts-hardened");
    let standard_seed = transitions(&mut standard);
    let hardened_seed = transitions(&mut hardened);
    assert_eq!(standard_seed, hardened_seed);
    let journaled = receipts_after(&standard, standard_seed);
    let direct = receipts_after(&hardened, hardened_seed);
    assert_eq!(
        journaled
            .iter()
            .map(AuthoritativeTransactionV3::attribution)
            .collect::<Vec<_>>(),
        [
            [ChangelogAttributionV3::OutboxTransition; 6].as_slice(),
            &[ChangelogAttributionV3::EventConsumerTransition; 2],
        ]
        .concat()
    );
    assert_eq!(
        journaled, direct,
        "a checkpointed transition frame derives the direct commit's receipt"
    );
    // Hardened kept its Immediate commit; Standard committed none.
    assert!(
        hardened.shared.outbox_stage_census.snapshot()
            [crate::outbox_stage_census::Stage::CommitFinish as usize][0]
            > 0
    );
    assert_eq!(
        standard.shared.outbox_stage_census.snapshot(),
        [[0; 3]; crate::OUTBOX_NATIVE_STAGES_V1]
    );
}

#[test]
fn standard_refuses_a_direct_transition_and_hardened_admits_it() {
    let (_standard_path, standard) = operational("journaled-direct-refusal-standard");
    let (_hardened_path, hardened) = operational_hardened("journaled-direct-refusal-hardened");
    for attribution in [
        ChangelogAttributionV3::OutboxTransition,
        ChangelogAttributionV3::EventConsumerTransition,
    ] {
        let refused = standard.begin_attributed_write(attribution).err().unwrap();
        assert_eq!(refused.kind(), StorageErrorKind::InvariantViolation);
        assert!(
            !standard
                .shared
                .write_fenced
                .load(std::sync::atomic::Ordering::Acquire),
            "a refused attribution writes and fences nothing"
        );
        hardened
            .begin_attributed_write(attribution)
            .unwrap()
            .abort()
            .unwrap();
    }
}

#[test]
fn a_checkpoint_refuses_a_changed_before_image_as_corruption() {
    let (_path, mut ports) = operational("journaled-before-image-refusal");
    let events = seed_command(&ports, CommitSequence::first(), 1);
    ports.shared.checkpoint_offline_source_for_test().unwrap();
    let claim = OutboxClaimV1::new(
        events[0].event_id(),
        OutboxStatusObservationV1::AbsentInitialPending,
        destination(),
        timestamp(10),
        timestamp(20),
    )
    .unwrap();
    applied(ports.claim_outbox(&claim).unwrap());
    // redb's row changes under the journaled claim, whose frame expects the
    // initial pending event's absence.
    {
        let _lease = ports.shared.mutation_gate.acquire().unwrap();
        let raw = ports.shared.database.begin_write().unwrap();
        raw.open_table(OUTBOX_STATUS)
            .unwrap()
            .insert(
                encode_event_key(events[0].event_id()).as_slice(),
                encode_outbox_status_v1(claim.updated()).unwrap().as_bytes(),
            )
            .unwrap();
        ports.shared.commit_durable(raw).unwrap();
    }
    // The ordinary asynchronous checkpoint materializes the frame.
    let refused = ports.shared.checkpoint_in_place_for_test().unwrap_err();
    assert_eq!(refused.kind(), StorageErrorKind::CorruptData);
    assert!(
        ports
            .shared
            .write_fenced
            .load(std::sync::atomic::Ordering::Acquire),
        "a mismatched before-image fences, never skips"
    );
    // The fenced store refuses the next transition.
    let retry = OutboxRetryV1::new(claim.updated().clone(), None, None).unwrap();
    assert_eq!(
        ports.retry_outbox(&retry).unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
}

/// `ADR-0418` decision 7 under `ADR-0416` Amendment 1: `OutboxStatus`,
/// `EventConsumers` and `EventConsumerDeliveries` are `Independent`, so a
/// journaled transition of either kind, and the checkpoint that materializes
/// it, keep the qualification epoch and a completed validation.
mod an_independent_write_keeps_the_qualification_epoch {
    use super::*;
    use crate::changelog_v3_retained_validation::RetainedHistoryValidation;

    fn epoch(ports: &RedbOperationalPorts) -> u64 {
        ports
            .shared
            .source_continuation_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// A seeded event, materialized, and a validation qualified at the
    /// epoch that follows it.
    fn qualified(
        label: &str,
    ) -> (
        TestDatabasePath,
        RedbOperationalPorts,
        Vec<StoredDurableEventV1>,
        RetainedHistoryValidation,
    ) {
        let (path, ports) = operational(label);
        let events = seed_command(&ports, CommitSequence::first(), 1);
        ports.shared.checkpoint_offline_source_for_test().unwrap();
        let walk = {
            let _lease = ports.shared.mutation_gate.acquire().unwrap();
            let mut walk =
                RetainedHistoryValidation::new(ports.shared.capture_checkpoint_root().unwrap())
                    .unwrap()
                    .unwrap();
            walk.bind_qualification(epoch(&ports));
            walk
        };
        (path, ports, events, walk)
    }

    /// Journals `transition`, checks it rode the journal and kept the epoch,
    /// then materializes it in place and checks again.
    fn keeps_the_epoch(
        ports: &RedbOperationalPorts,
        walk: &RetainedHistoryValidation,
        transition: impl FnOnce(),
    ) {
        let before = epoch(ports);
        let frames = ports.shared.journal_suffix_activity().unwrap().1;
        transition();
        assert!(
            ports.shared.journal_suffix_activity().unwrap().1 > frames,
            "the transition is a journal frame"
        );
        assert_eq!(epoch(ports), before, "a journaled transition keeps it");
        ports.shared.checkpoint_in_place_for_test().unwrap();
        assert_eq!(
            ports.shared.journal_suffix_activity().unwrap().1,
            0,
            "the checkpoint materialized it"
        );
        assert_eq!(epoch(ports), before, "its materialization keeps it");
        assert!(walk.qualifies(epoch(ports)));
    }

    // req: REP-006, STO-030
    #[test]
    fn on_a_journaled_outbox_transition() {
        let (_path, mut ports, events, walk) = qualified("independent-outbox-transition");
        let observer = RedbOperationalPorts {
            shared: std::sync::Arc::clone(&ports.shared),
        };
        keeps_the_epoch(&observer, &walk, || {
            let claim = OutboxClaimV1::new(
                events[0].event_id(),
                OutboxStatusObservationV1::AbsentInitialPending,
                destination(),
                timestamp(10),
                timestamp(20),
            )
            .unwrap();
            applied(ports.claim_outbox(&claim).unwrap());
        });
    }

    /// Every outbox and consumer frame shape keeps the epoch: a claim
    /// group, a combined success-and-claim frame (`ADR-0418` Amendment 2), a
    /// success group alone and a consumer transition, each journaled and then
    /// materialized in place (`ADR-0418` Amendment 3, OBL-0418-4).
    // req: REP-006, STO-030
    #[test]
    fn every_transition_frame_kind_keeps_the_qualification_epoch() {
        use riffdb_storage_api::{
            OutboxClaimGroupCompletionV1, OutboxClaimGroupResultV1, OutboxClaimGroupV1,
            OutboxSucceedGroupResultV1, OutboxSucceedGroupV1,
        };
        let (_path, mut ports) = operational("independent-every-frame-kind");
        let ids = |events: Vec<StoredDurableEventV1>| {
            events
                .iter()
                .map(StoredDurableEventV1::event_id)
                .collect::<Vec<_>>()
        };
        let first = ids(seed_command(&ports, CommitSequence::first(), 2));
        let second = ids(seed_command(&ports, CommitSequence::new(2).unwrap(), 2));
        ports.shared.checkpoint_offline_source_for_test().unwrap();
        let walk = {
            let _lease = ports.shared.mutation_gate.acquire().unwrap();
            let mut walk =
                RetainedHistoryValidation::new(ports.shared.capture_checkpoint_root().unwrap())
                    .unwrap()
                    .unwrap();
            walk.bind_qualification(epoch(&ports));
            walk
        };
        let observer = RedbOperationalPorts {
            shared: std::sync::Arc::clone(&ports.shared),
        };
        let group = |ids: &[EventId]| {
            OutboxClaimGroupV1::new(
                ids.iter()
                    .map(|event_id| {
                        OutboxClaimV1::new(
                            *event_id,
                            OutboxStatusObservationV1::AbsentInitialPending,
                            destination(),
                            timestamp(10),
                            timestamp(20),
                        )
                        .unwrap()
                    })
                    .collect(),
            )
            .unwrap()
        };
        let succeed = |completion: &OutboxClaimGroupCompletionV1| {
            OutboxSucceedGroupV1::new(
                completion
                    .results()
                    .iter()
                    .map(|result| OutboxSucceedV1::new(applied(result.clone()), timestamp(15)))
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
            )
            .unwrap()
        };
        let mut claimed = None;
        keeps_the_epoch(&observer, &walk, || {
            let OutboxClaimGroupResultV1::Complete(completion) =
                ports.claim_outbox_group(&group(&first)).unwrap()
            else {
                panic!("fixture authority must exist");
            };
            claimed = Some(completion);
        });
        let successes = succeed(claimed.as_ref().unwrap());
        let mut next = None;
        keeps_the_epoch(&observer, &walk, || {
            let (succeeded, claimed) = ports
                .succeed_and_claim_outbox(&successes, &group(&second))
                .unwrap();
            assert!(matches!(succeeded, OutboxSucceedGroupResultV1::Complete(_)));
            let OutboxClaimGroupResultV1::Complete(completion) = claimed else {
                panic!("fixture authority must exist");
            };
            next = Some(completion);
        });
        let last = succeed(next.as_ref().unwrap());
        keeps_the_epoch(&observer, &walk, || {
            assert!(matches!(
                ports.succeed_outbox_group(&last).unwrap(),
                OutboxSucceedGroupResultV1::Complete(_)
            ));
        });
        keeps_the_epoch(&observer, &walk, || {
            let write = ConsumerWrite::begin(&observer).unwrap();
            write.replace(None, &consumer(9)).unwrap();
            write.commit(TransitionLabel::Lease).unwrap();
        });
    }

    // req: REP-006, STO-030
    #[test]
    fn on_a_journaled_event_consumer_transition() {
        let (_path, ports, _, walk) = qualified("independent-consumer-transition");
        keeps_the_epoch(&ports, &walk, || {
            let write = ConsumerWrite::begin(&ports).unwrap();
            write.replace(None, &consumer(9)).unwrap();
            write.commit(TransitionLabel::Lease).unwrap();
        });
    }
}
