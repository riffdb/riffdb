//! `ADR-0418` decision 7: a follower has no journal. It applies the receipts
//! a primary derives from outbox and event-consumer transition frames through
//! its one applier, as ordinary history, and refuses the transitions
//! themselves `Unavailable`.
// req: REP-002, CON-004
use super::*;
use riffdb_storage_api::{
    EventConsumerRepository, EventConsumerTransitionV1, OutboxClaimV1, OutboxRepository,
    OutboxStatusObservationV1,
};

/// One frame whose receipts carry the given attributions and mutations.
fn transition_frame(
    history: ChangelogHistoryStateV3,
    receipts: Vec<(ChangelogAttributionV3, Vec<Mutation>)>,
) -> Vec<u8> {
    let mut successor = history;
    let receipts = receipts
        .into_iter()
        .map(|(attribution, mutations)| {
            let tail = successor.tail();
            let receipt = AuthoritativeTransactionV3::new(
                AuthoritativeTransactionBindingV3 {
                    database_id: history.lineage().database_id(),
                    history_incarnation: 1,
                    predecessor: Some(tail.sequence()),
                    sequence: tail.sequence().checked_next().unwrap(),
                    predecessor_frontier: tail.frontier(),
                    covered_frontier: tail.frontier(),
                    prior_history_hash: tail.history_hash(),
                },
                attribution,
                mutations,
            )
            .unwrap();
            successor = successor.advance(&receipt).unwrap();
            receipt
        })
        .collect();
    ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            history.lineage().database_id(),
            1,
            1,
            history.lineage().catalog_digest(),
            history.tail().history_hash(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap()
}

#[test]
fn a_follower_applies_transition_receipts_through_its_one_applier() {
    let scope = crate::test_path::ScopedDirectory::new("follower-journaled-transitions");
    let path = scope.join("db.redb");
    let history = fixture(&path);
    let bytes = transition_frame(
        history,
        vec![
            (
                ChangelogAttributionV3::OutboxTransition,
                vec![Mutation::put(N::OutboxStatus, b"event", None, b"claimed").unwrap()],
            ),
            (
                ChangelogAttributionV3::EventConsumerTransition,
                vec![
                    Mutation::put(N::EventConsumers, b"consumer", None, b"leased").unwrap(),
                    Mutation::put(N::EventConsumerDeliveries, b"delivery", None, b"lease").unwrap(),
                ],
            ),
            (
                ChangelogAttributionV3::EventConsumerTransition,
                vec![
                    Mutation::replace(N::EventConsumers, b"consumer", b"leased", b"acknowledged")
                        .unwrap(),
                    Mutation::delete_matching(N::EventConsumerDeliveries, b"delivery", b"lease")
                        .unwrap(),
                ],
            ),
        ],
    );
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    let point = applier.apply_frame(&bytes).unwrap();
    assert_eq!(point.sequence().get(), history.tail().sequence().get() + 3);
    assert_eq!(point.frontier(), history.tail().frontier());
    applier.drain_journal().unwrap();
    let read = applier.shared.database.begin_read().unwrap();
    let value = |table: redb::TableDefinition<&'static [u8], &'static [u8]>, key: &[u8]| {
        read.open_table(table)
            .unwrap()
            .get(key)
            .unwrap()
            .map(|value| value.value().to_vec())
    };
    assert_eq!(
        value(OUTBOX_STATUS, b"event").as_deref(),
        Some(b"claimed".as_slice())
    );
    assert_eq!(
        value(crate::layout::EVENT_CONSUMERS, b"consumer").as_deref(),
        Some(b"acknowledged".as_slice())
    );
    assert_eq!(
        value(crate::layout::EVENT_CONSUMER_DELIVERIES, b"delivery"),
        None
    );
    drop(read);
    // Reapplying the same frame is read-only.
    assert_eq!(applier.apply_frame(&bytes).unwrap(), point);
    applier.close().unwrap();
}

#[test]
fn follower_mode_refuses_outbox_and_consumer_transitions_unavailable() {
    let scope = crate::test_path::ScopedDirectory::new("follower-refuses-transitions");
    let path = scope.join("db.redb");
    fixture(&path);
    let follower = RedbFollowerStore::open(&path).unwrap();
    // A follower never releases operational ports; the transition writers
    // refuse even one assembled around its shared store.
    let mut ports = RedbOperationalPorts {
        shared: follower.0.shared,
    };
    let event_id = riffdb_types::EventId::new(riffdb_types::CommitSequence::first(), 0);
    let claim = OutboxClaimV1::new(
        event_id,
        OutboxStatusObservationV1::AbsentInitialPending,
        riffdb_storage_api::OutboxDestinationIdV1::new("primary").unwrap(),
        riffdb_types::Timestamp::new(10, 0).unwrap(),
        riffdb_types::Timestamp::new(20, 0).unwrap(),
    )
    .unwrap();
    assert_eq!(
        ports.claim_outbox(&claim).unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
    let identity = riffdb_storage_api::EventConsumerIdentityV1::new(
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x76; 10]).unwrap(),
        riffdb_types::ReactiveModuleHash::from_bytes([1; 32]),
        riffdb_types::ReactiveOperationName::new("FollowerEvents").unwrap(),
        riffdb_types::QueryParameterHash::from_bytes([2; 32]),
        riffdb_types::EventConsumerName::new("follower").unwrap(),
    );
    assert_eq!(
        ports
            .transition_event_consumer(EventConsumerTransitionV1::Retire {
                consumer_identity_hash: identity.identity_hash(),
                expected_revision: riffdb_types::EventConsumerRevision::first(),
            })
            .unwrap_err()
            .kind(),
        StorageErrorKind::Unavailable
    );
    assert_eq!(
        ports.shared.durable_commit_epoch(),
        0,
        "nothing was written"
    );
}
