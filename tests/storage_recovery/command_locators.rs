//! ADR-0420 Amendment 1: durable pending-outbox rows over the shared fixtures.
use super::*;
use riffdb_storage_api::{
    OutboxClaimV1, OutboxSucceedV1, OutboxTransitionResultV1, UndeliveredOutboxStatusScanRequestV1,
    UndeliveredOutboxStatusScanV1,
};

/// Commands per committed segment.
const GROUP: u64 = 4;
/// Whole segments committed before the reopen.
const GROUPS: u64 = 3;

fn page_limit() -> OutboxPageLimit {
    OutboxPageLimit::new(NonZeroU16::new(64).expect("page limit")).expect("outbox limit")
}

fn pending_events(ports: &RedbOperationalPorts) -> Vec<(EventId, OutboxStatusObservationV1)> {
    let PendingOutboxScanV1::ExactEnd { items } = ports
        .scan_pending_outbox(None, page_limit())
        .expect("scan pending outbox")
    else {
        panic!("the backlog fits one exact-end page");
    };
    items
        .iter()
        .map(|item| (item.value().event_id(), item.value().status().clone()))
        .collect()
}

fn undelivered_events(ports: &RedbOperationalPorts) -> Vec<EventId> {
    let UndeliveredOutboxStatusScanV1::ExactEnd { items, .. } = ports
        .scan_undelivered_outbox_statuses(UndeliveredOutboxStatusScanRequestV1::initial(
            None,
            page_limit(),
        ))
        .expect("scan undelivered outbox")
    else {
        panic!("the backlog fits one exact-end page");
    };
    items.iter().map(|item| item.value().event_id()).collect()
}

fn raw_table_len(path: &Path, name: &str) -> u64 {
    let database = Database::open(path).expect("open the closed store raw");
    let read = database.begin_read().expect("raw read");
    read.open_table(TableDefinition::<&[u8], &[u8]>::new(name))
        .unwrap_or_else(|error| panic!("open raw table {name}: {error}"))
        .len()
        .expect("raw table length")
}

/// OBL-0420-9: a backlog of undelivered events is listed after a reopen in
/// event order; delivering it through the public transition API leaves zero
/// pending and undelivered, an empty `OUTBOX_PENDING` and every
/// `OUTBOX_STATUS` row; a later reopen lists nothing.
// req: STO-031, REC-005
#[test]
fn a_reopen_after_delivering_a_backlog_enumerates_only_the_backlog() {
    let path = TestDatabasePath::new("outbox-pending-backlog");
    prepare_command_database(&path.0);
    let mut expected = Vec::new();
    {
        let ports = open_operational_completed_fixture(
            RedbStore::open(&path.0).expect("open the backlog source"),
        );
        for group in 0..GROUPS {
            let batch = (1..=GROUP)
                .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
                .collect::<Vec<_>>();
            commit_command_group(&ports, &batch);
            expected.extend(
                batch
                    .iter()
                    .flat_map(|fixture| fixture.records.events())
                    .map(StoredDurableEventV1::event_id),
            );
        }
    }
    assert_eq!(expected.len() as u64, GROUP * GROUPS);
    assert!(expected.is_sorted());

    let mut ports = open_operational(RedbStore::open(&path.0).expect("reopen the backlog"));
    let pending = pending_events(&ports);
    assert_eq!(
        pending.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected,
        "the reopened store lists exactly the backlog, in event order"
    );
    assert_eq!(undelivered_events(&ports), expected);
    assert_eq!(
        ports
            .shared_ports()
            .pending_outbox_delivery_count()
            .expect("undelivered count"),
        expected.len() as u64
    );

    let destination = OutboxDestinationIdV1::new("backlog-destination").expect("destination");
    for (event_id, status) in pending {
        let claim = OutboxClaimV1::new(
            event_id,
            status,
            destination.clone(),
            Timestamp::new(1_700_000_010, 0).expect("claimed at"),
            Timestamp::new(1_700_000_070, 0).expect("lease deadline"),
        )
        .expect("claim");
        let OutboxTransitionResultV1::Applied(delivering) =
            ports.claim_outbox(&claim).expect("claim the event")
        else {
            panic!("a fresh claim applies");
        };
        let success = OutboxSucceedV1::new(
            delivering,
            Timestamp::new(1_700_000_020, 0).expect("delivered at"),
        )
        .expect("success");
        assert!(matches!(
            ports.succeed_outbox(&success).expect("deliver the event"),
            OutboxTransitionResultV1::Applied(_)
        ));
    }
    assert!(pending_events(&ports).is_empty());
    assert!(undelivered_events(&ports).is_empty());
    assert!(!ports.has_undelivered_outbox().expect("has undelivered"));
    assert_eq!(
        ports
            .shared_ports()
            .pending_outbox_delivery_count()
            .expect("undelivered count"),
        0
    );
    // The graceful close barrier drains the journaled transitions into redb,
    // so the raw tables below are the materialized result.
    assert_eq!(
        ports.complete_graceful_close().lifecycle(),
        riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
    );
    drop(ports);

    assert_eq!(
        raw_table_len(&path.0, "outbox_pending"),
        0,
        "a delivered event keeps no pending-outbox row"
    );
    assert_eq!(
        raw_table_len(&path.0, "outbox_status"),
        expected.len() as u64,
        "every delivered status row remains"
    );

    let ports = open_operational(RedbStore::open(&path.0).expect("reopen after delivery"));
    assert!(pending_events(&ports).is_empty());
    assert!(undelivered_events(&ports).is_empty());
    assert_eq!(
        ports
            .shared_ports()
            .pending_outbox_delivery_count()
            .expect("undelivered count"),
        0
    );
}
