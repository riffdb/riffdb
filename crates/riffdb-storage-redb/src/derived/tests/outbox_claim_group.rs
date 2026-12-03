// req: EFF-002, EFF-003, REC-001, END-008
use super::*;
use riffdb_storage_api::{
    OutboxClaimGroupResultV1, OutboxClaimGroupV1, PendingOutboxScanV1, PublishedDurableSnapshot,
};

/// The history the published composite view holds: journaled transitions
/// advance it before any checkpoint (`ADR-0418` decision 1).
fn history(ports: &RedbOperationalPorts) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap()
}

fn claim(event_id: EventId, expected: OutboxStatusObservationV1) -> OutboxClaimV1 {
    OutboxClaimV1::new(
        event_id,
        expected,
        destination(),
        timestamp(30),
        timestamp(40),
    )
    .unwrap()
}

fn claim_group(
    ports: &mut RedbOperationalPorts,
    claims: Vec<OutboxClaimV1>,
) -> OutboxClaimGroupResultV1 {
    ports
        .claim_outbox_group(&OutboxClaimGroupV1::new(claims).unwrap())
        .unwrap()
}

#[test]
fn outbox_claim_group_preserves_exact_status_cas_and_atomic_receipt() {
    let (_path, mut ports) = operational("outbox-claim-group");
    let events = seed_command(&ports, CommitSequence::first(), 16);
    let ids = events
        .iter()
        .map(|event| event.event_id())
        .collect::<Vec<_>>();
    // Event 3 has an explicit pending status from an earlier retried attempt.
    let OutboxTransitionResultV1::Applied(delivering) = ports
        .claim_outbox(
            &OutboxClaimV1::new(
                ids[3],
                OutboxStatusObservationV1::AbsentInitialPending,
                destination(),
                timestamp(10),
                timestamp(20),
            )
            .unwrap(),
        )
        .unwrap()
    else {
        panic!("fresh event must be claimed");
    };
    let OutboxTransitionResultV1::Applied(pending) = ports
        .retry_outbox(&OutboxRetryV1::new(delivering, Some(timestamp(12)), None).unwrap())
        .unwrap()
    else {
        panic!("claimed event must retry");
    };
    // Event 7 is claimed elsewhere first, so the group's absent observation is stale.
    let OutboxTransitionResultV1::Applied(raced) = ports
        .claim_outbox(&claim(
            ids[7],
            OutboxStatusObservationV1::AbsentInitialPending,
        ))
        .unwrap()
    else {
        panic!("fresh event must be claimed");
    };
    let claims = ids
        .iter()
        .enumerate()
        .map(|(index, &event_id)| {
            claim(
                event_id,
                if index == 3 {
                    OutboxStatusObservationV1::Present(pending.clone())
                } else {
                    OutboxStatusObservationV1::AbsentInitialPending
                },
            )
        })
        .collect::<Vec<_>>();
    let commits_before = ports.shared.outbox_stage_census.snapshot()
        [crate::outbox_stage_census::Stage::CommitFinish as usize][0];
    let prior_history = history(&ports);
    let OutboxClaimGroupResultV1::Complete(completion) = claim_group(&mut ports, claims.clone())
    else {
        panic!("fixture authority must exist");
    };
    for (index, (claim, result)) in claims.iter().zip(completion.results()).enumerate() {
        if index == 7 {
            assert_eq!(
                result,
                &OutboxTransitionResultV1::StateChanged(OutboxStatusObservationV1::Present(
                    raced.clone()
                ))
            );
            continue;
        }
        assert_eq!(
            result,
            &OutboxTransitionResultV1::Applied(claim.updated().clone())
        );
        assert_eq!(
            ports.read_outbox_status(claim.event_id()).unwrap(),
            OutboxStatusReadResultV1::Status(OutboxStatusObservationV1::Present(
                claim.updated().clone()
            ))
        );
    }
    // One transaction, one receipt, one primary commit for fifteen claims.
    assert_eq!(
        ports.shared.outbox_stage_census.snapshot()
            [crate::outbox_stage_census::Stage::CommitFinish as usize][0]
            - commits_before,
        0,
        "a journaled transition makes no direct commit (ADR-0418 decision 1)"
    );
    let next_history = history(&ports);
    assert_eq!(
        next_history.tail().sequence().get(),
        prior_history.tail().sequence().get() + 1
    );
    let snapshot =
        crate::changelog::RedbPublishedSnapshot::new(ports.begin_composite_read().unwrap());
    let mut receipts = snapshot
        .changelog_receipts_v3(prior_history.lineage(), prior_history.tail())
        .unwrap();
    let receipt = receipts.next_receipt().unwrap().unwrap();
    assert!(receipts.next_receipt().unwrap().is_none());
    assert_eq!(
        receipt.attribution(),
        riffdb_storage_api::ChangelogAttributionV3::OutboxTransition
    );
    let applied = claims
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 7)
        .map(|(_, claim)| claim)
        .collect::<Vec<_>>();
    assert_eq!(receipt.mutations().len(), applied.len());
    for (mutation, claim) in receipt.mutations().iter().zip(&applied) {
        assert_eq!(mutation.key(), claim.event_id().to_be_bytes());
        // An initial event inserts; the explicit pending one replaces its bytes.
        let prior = match claim.expected() {
            OutboxStatusObservationV1::AbsentInitialPending => None,
            OutboxStatusObservationV1::Present(status) => {
                Some(encode_outbox_status_v1(status).unwrap())
            }
        };
        assert!(mutation.matches_prior(prior.as_ref().map(|bytes| bytes.as_bytes())));
        assert_eq!(
            mutation.value(),
            Some(encode_outbox_status_v1(claim.updated()).unwrap().as_bytes())
        );
    }
    // Claimed events leave the pending scan; they stay undelivered.
    let page = ports
        .scan_pending_outbox(
            None,
            OutboxPageLimit::new(std::num::NonZeroU16::new(32).unwrap()).unwrap(),
        )
        .unwrap();
    let (PendingOutboxScanV1::Page { items, .. } | PendingOutboxScanV1::ExactEnd { items }) = page;
    assert!(items.is_empty());
    assert!(ports.has_undelivered_outbox().unwrap());
    // A repeat matches nothing and writes no receipt.
    let OutboxClaimGroupResultV1::Complete(repeated) = claim_group(&mut ports, claims) else {
        panic!("fixture authority must exist");
    };
    assert!(
        repeated
            .results()
            .iter()
            .all(|result| matches!(result, OutboxTransitionResultV1::StateChanged(_)))
    );
    assert_eq!(history(&ports), next_history);
}

/// Sixteen single-event commands in one command segment, the shape the
/// commit coordinator writes, each event pending delivery.
fn seed_segment(ports: &RedbOperationalPorts, count: u64) -> Vec<EventId> {
    use super::follower_indexes::{capsule, segment};
    let commands = (1..=count)
        .map(|sequence| capsule(CommitSequence::new(sequence).unwrap()))
        .collect::<Vec<_>>();
    let ids = commands
        .iter()
        .flat_map(|command| command.base().commit().outbox_event_ids().to_vec())
        .collect::<Vec<_>>();
    let (_, encoded) = segment(commands, None);
    let access = ports.begin_write().unwrap();
    let transaction = access.transaction().unwrap();
    {
        let mut commits = transaction.open_table(COMMITS).unwrap();
        commits
            .insert(
                encode_application_sequence_key(CommitSequence::first()).as_slice(),
                encoded.as_bytes(),
            )
            .unwrap();
        let next = CommitSequence::new(count + 1).unwrap();
        let allocator = encode_application_sequence_allocator_v1(
            riffdb_storage_api::ApplicationSequenceAllocator::Next(next),
        )
        .unwrap();
        let mut meta = transaction.open_table(META).unwrap();
        meta.insert(META_APPLICATION_SEQUENCE, allocator.as_bytes())
            .unwrap();
    }
    access
        .commit_for_with_delta(
            RedbTestOperation::CommandBatch,
            Some(TransientIndexDelta::PendingOutboxInserted(ids.clone())),
        )
        .unwrap();
    ids
}

/// A pending page of sixteen events from one command segment decodes that
/// segment once, not once per event. Claim and success groups resolve their
/// events through the same reciprocal read with one memo per write. The
/// delivery worker's drain was bounded by these decodes; `ADR-0418`
/// decision 3's reciprocal check is unchanged, only a repeated decode of
/// identical row bytes is saved.
// req: EFF-002, REC-001
#[test]
fn a_pending_page_decodes_its_command_segment_once() {
    let (_path, ports) = operational("outbox-segment-once");
    let ids = seed_segment(&ports, 16);
    let decodes = || crate::history_stub::SEGMENT_DECODES.with(std::cell::Cell::get);
    let before = decodes();
    let page = ports
        .scan_pending_outbox(
            None,
            OutboxPageLimit::new(std::num::NonZeroU16::new(16).unwrap()).unwrap(),
        )
        .unwrap();
    let scanned = decodes() - before;
    let (PendingOutboxScanV1::Page { items, .. } | PendingOutboxScanV1::ExactEnd { items }) = page;
    assert_eq!(
        items
            .iter()
            .map(|item| item.value().event().event_id())
            .collect::<Vec<_>>(),
        ids
    );
    assert_eq!(scanned, 1, "segment decodes for a page of sixteen events");
}

/// A reactive event window reads each event and then its commit. Through one
/// `RedbSegmentMemo` the event and commit reads of sixteen commands in one
/// segment decode it once and return exactly what the unremembered reads
/// return; without it each read decodes the segment again.
// req: REC-007
#[test]
fn a_window_of_event_and_commit_reads_decodes_its_segment_once() {
    use riffdb_storage_api::AuthoritativePointReader;
    let (_path, ports) = operational("segment-memo-window");
    let ids = seed_segment(&ports, 16);
    let decodes = || crate::history_stub::SEGMENT_DECODES.with(std::cell::Cell::get);
    let memo = crate::RedbSegmentMemo::default();
    let before = decodes();
    let remembered = ids
        .iter()
        .map(|&event_id| {
            (
                ports
                    .read_durable_event_remembering(event_id, &memo)
                    .unwrap()
                    .expect("segment-owned event"),
                ports
                    .read_commit_remembering(event_id.commit_sequence(), &memo)
                    .unwrap()
                    .expect("segment-owned commit"),
            )
        })
        .collect::<Vec<_>>();
    let window = decodes() - before;
    for (&event_id, (event, commit)) in ids.iter().zip(remembered) {
        assert_eq!(Some(event), ports.read_durable_event(event_id).unwrap());
        assert_eq!(
            Some(commit),
            ports.read_commit(event_id.commit_sequence()).unwrap()
        );
    }
    assert_eq!(
        window, 1,
        "segment decodes for a window of sixteen commands"
    );
}

#[test]
fn claim_group_missing_authority_aborts_every_match() {
    let (_path, mut ports) = operational("outbox-claim-group-refusal");
    let events = seed_command(&ports, CommitSequence::first(), 2);
    let missing = EventId::new(CommitSequence::new(2).unwrap(), 0);
    let before = history(&ports);
    assert_eq!(
        claim_group(
            &mut ports,
            vec![
                claim(
                    events[0].event_id(),
                    OutboxStatusObservationV1::AbsentInitialPending
                ),
                claim(missing, OutboxStatusObservationV1::AbsentInitialPending),
            ],
        ),
        OutboxClaimGroupResultV1::AuthoritativeIntentMissing
    );
    assert_eq!(history(&ports), before);
    assert_eq!(
        ports.read_outbox_status(events[0].event_id()).unwrap(),
        OutboxStatusReadResultV1::Status(OutboxStatusObservationV1::AbsentInitialPending)
    );
}

#[test]
fn owned_outbox_port_preserves_atomic_claim_group_receipt() {
    let (_path, ports) = operational("owned-outbox-claim-group");
    let events = seed_command(&ports, CommitSequence::first(), 2);
    let claims = events
        .iter()
        .map(|event| {
            claim(
                event.event_id(),
                OutboxStatusObservationV1::AbsentInitialPending,
            )
        })
        .collect::<Vec<_>>();
    let before = history(&ports);
    let commits_before = ports.shared.outbox_stage_census.snapshot()
        [crate::outbox_stage_census::Stage::CommitFinish as usize][0];
    let mut dispatcher = ports.outbox_ports();
    assert!(dispatcher.supports_outbox_claim_groups());
    let OutboxClaimGroupResultV1::Complete(completion) = dispatcher
        .claim_outbox_group(&OutboxClaimGroupV1::new(claims.clone()).unwrap())
        .unwrap()
    else {
        panic!("fixture authority must exist");
    };
    for (claim, result) in claims.iter().zip(completion.results()) {
        assert_eq!(
            result,
            &OutboxTransitionResultV1::Applied(claim.updated().clone())
        );
        assert_eq!(
            dispatcher.read_outbox_status(claim.event_id()).unwrap(),
            OutboxStatusReadResultV1::Status(OutboxStatusObservationV1::Present(
                claim.updated().clone()
            ))
        );
    }
    assert_eq!(
        ports.shared.outbox_stage_census.snapshot()
            [crate::outbox_stage_census::Stage::CommitFinish as usize][0]
            - commits_before,
        0,
        "a journaled transition makes no direct commit (ADR-0418 decision 1)"
    );
    assert_eq!(
        history(&ports).tail().sequence().get(),
        before.tail().sequence().get() + 1
    );
    assert!(dispatcher.has_undelivered_outbox().unwrap());
}

/// A dispatch page's memo (`ADR-0418` decision 3): its scan, claim and
/// success re-read the rows of up to sixteen segments, and each row decodes
/// once while its bytes are unchanged. A segment is served only for its own
/// exact bytes; a refused decode drops every entry and is refused again on
/// the next lookup; a row beyond the page's sixteen drops the memo first.
// req: EFF-002, REC-001
#[test]
fn a_dispatch_page_memo_decodes_each_segment_row_once() {
    use super::follower_indexes::{capsule, segment};
    use crate::command_authority::{PAGE_SEGMENTS, SegmentMemo};
    let rows = (0..=PAGE_SEGMENTS as u64)
        .map(|index| {
            let first = 1 + index * 4;
            let commands = (first..first + 4)
                .map(|sequence| capsule(CommitSequence::new(sequence).unwrap()))
                .collect::<Vec<_>>();
            segment(commands, None).1.as_bytes().to_vec()
        })
        .collect::<Vec<_>>();
    let decodes = || crate::history_stub::SEGMENT_DECODES.with(std::cell::Cell::get);
    let page = SegmentMemo::page();
    let before = decodes();
    // A page's scan, claim group and success group each look up every row.
    let mut decoded = Vec::new();
    for _ in 0..3 {
        decoded = rows[..PAGE_SEGMENTS]
            .iter()
            .map(|row| page.decode(row).unwrap())
            .collect::<Vec<_>>();
    }
    assert_eq!(decodes() - before, PAGE_SEGMENTS);
    assert_eq!(page.decodes(), PAGE_SEGMENTS);
    for (row, segment) in rows.iter().zip(&decoded) {
        let fresh = crate::history_stub::decode_segment_value(row)
            .unwrap()
            .into_parts()
            .0;
        assert_eq!(**segment, fresh, "a remembered segment is its own row's");
    }
    // A changed row is never served a remembered segment: it is refused,
    // the memo drops, and the refusal repeats.
    let mut changed = rows[0].clone();
    let last = changed.len() - 1;
    changed[last] ^= 0xff;
    assert!(page.decode(&changed).is_err());
    assert!(page.decode(&changed).is_err());
    let after_refusal = page.decodes();
    page.decode(&rows[0]).unwrap();
    assert_eq!(
        page.decodes(),
        after_refusal + 1,
        "a refusal drops the memo"
    );
    // Sixteen rows fill the page; a seventeenth drops it before it is kept.
    for row in &rows[1..PAGE_SEGMENTS] {
        page.decode(row).unwrap();
    }
    let full = page.decodes();
    page.decode(&rows[PAGE_SEGMENTS]).unwrap();
    page.decode(&rows[PAGE_SEGMENTS]).unwrap();
    assert_eq!(page.decodes(), full + 1);
    page.decode(&rows[0]).unwrap();
    assert_eq!(page.decodes(), full + 2, "a full page drops before keeping");
}

/// Replaces, or with `None` removes, the `COMMITS` row of the segment
/// [`seed_segment`] wrote.
fn rewrite_segment_row(ports: &RedbOperationalPorts, row: Option<&[u8]>) {
    let access = ports.begin_write().unwrap();
    let transaction = access.transaction().unwrap();
    {
        let mut commits = transaction.open_table(COMMITS).unwrap();
        let key = encode_application_sequence_key(CommitSequence::first());
        match row {
            Some(row) => {
                commits.insert(key.as_slice(), row).unwrap();
            }
            None => {
                commits.remove(key.as_slice()).unwrap();
            }
        }
    }
    access.commit_for(RedbTestOperation::CommandBatch).unwrap();
}

/// What one reciprocal observation of `event_id` yields, comparably.
fn observed(
    ports: &RedbOperationalPorts,
    event_id: EventId,
    segments: &SegmentMemo,
) -> Result<Option<(StoredDurableEventV1, OutboxStatusObservationV1)>, StorageErrorKind> {
    let view = ports.begin_composite_read().unwrap();
    reciprocal_outbox_item_access(&view, event_id, segments)
        .map(|item| item.map(|item| (item.event, item.status)))
        .map_err(|error| error.kind())
}

/// A dispatch page's claim observes its event through the page memo; when
/// the segment's row then changes (corrupted) or is reclaimed (removed)
/// before the success re-reads it, the success's observation misses the
/// memo, decodes or reads the new bytes afresh, and yields exactly the
/// refusal an observation without any memo yields (`ADR-0418` decision 3:
/// every observation validates the bytes it re-reads, never a remembered
/// decode of other bytes).
// req: EFF-002, REC-001
#[test]
fn a_changed_or_reclaimed_segment_misses_the_page_memo_and_is_refused_as_before() {
    let (_path, ports) = operational("outbox-page-memo-changed");
    let ids = seed_segment(&ports, 4);
    let original = {
        let view = ports.begin_composite_read().unwrap();
        let start = encode_application_sequence_key(CommitSequence::first());
        let mut end = start.to_vec();
        end.push(0);
        view.read_range_reverse(JournalTable::Commits, &start, &end, 1)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .1
    };
    let decodes = || crate::history_stub::SEGMENT_DECODES.with(std::cell::Cell::get);

    // Changed: the row's bytes differ after the claim.
    let page = SegmentMemo::page();
    let claimed = observed(&ports, ids[0], &page).unwrap().unwrap();
    assert_eq!(claimed.1, OutboxStatusObservationV1::AbsentInitialPending);
    let mut changed = original.clone();
    let last = changed.len() - 1;
    changed[last] ^= 0xff;
    rewrite_segment_row(&ports, Some(&changed));
    let before = decodes();
    let success = observed(&ports, ids[1], &page);
    assert_eq!(decodes() - before, 1, "the changed row misses the memo");
    assert_eq!(success, observed(&ports, ids[1], &SegmentMemo::default()));
    assert!(success.is_err(), "a corrupted row is refused: {success:?}");
    // The refusal dropped the page memo: the original bytes decode afresh.
    rewrite_segment_row(&ports, Some(&original));
    let before = decodes();
    assert_eq!(
        observed(&ports, ids[0], &page).unwrap().unwrap().0,
        claimed.0
    );
    assert_eq!(decodes() - before, 1);

    // Reclaimed: the row is gone after the claim.
    let page = SegmentMemo::page();
    observed(&ports, ids[2], &page).unwrap().unwrap();
    rewrite_segment_row(&ports, None);
    let success = observed(&ports, ids[3], &page);
    assert_eq!(success, observed(&ports, ids[3], &SegmentMemo::default()));
    assert!(
        !matches!(success, Ok(Some(_))),
        "a reclaimed segment's event is never observed from the memo"
    );
}
