// req: CON-002, CON-003
use super::*;
use riffdb_storage_api::{
    EncodedContentCharge, EncodedPageItem, EventRouteScanV1, StorageErrorKind, StoredEventRouteV1,
};
use riffdb_types::{CommitSequence, EventHash, PartitionKeyHash};

fn event_id(sequence: u64) -> EventId {
    EventId::new(CommitSequence::new(sequence).expect("nonzero sequence"), 0)
}

fn identity(sequence: u64) -> ReplayedEventIdentity {
    ReplayedEventIdentity {
        event_id: event_id(sequence),
        event_type_id: EventTypeId::new(1).expect("event type"),
        policy_anchor: None,
    }
}

/// A checked continuation; the synthetic pages below ignore its contents.
fn continuation() -> EventRouteContinuationV1 {
    let limit = EventRoutePageLimit::new(NonZeroU16::new(1).expect("nonzero")).expect("limit");
    EventRouteScanV1::page(
        EventRouteScanRequestV1::initial(PartitionKeyHash::from_bytes([7; 32]), None, limit),
        event_id(2),
        vec![EncodedPageItem::new(
            StoredEventRouteV1::new(
                event_id(1),
                EventTypeId::new(1).expect("event type"),
                EventHash::from_bytes([1; 32]),
            ),
            EncodedContentCharge::new(80).expect("charge"),
        )],
    )
    .expect("page")
    .continuation()
    .expect("continuation")
}

/// How reading one synthetic route ends.
#[derive(Clone, Copy, Debug)]
enum Route {
    /// Joins, checks and is selected.
    Selected,
    /// Joins and checks, and the stream does not select it.
    Unselected,
    /// Fails its join, check or predicate.
    Corrupt,
}

use Route::{Corrupt, Selected, Unselected};

/// One synthetic route page: whether its route scan fails as pruned
/// history, and its ascending routes.
#[derive(Clone, Debug)]
struct Page {
    pruned: bool,
    routes: Vec<(u64, Route)>,
}

fn page(routes: &[(u64, Route)]) -> Page {
    Page {
        pruned: false,
        routes: routes.to_vec(),
    }
}

fn pruned() -> Page {
    Page {
        pruned: true,
        routes: Vec::new(),
    }
}

fn history_pruned() -> EventReplayErrorKind {
    EventReplayErrorKind::Storage(StorageErrorKind::HistoryPruned)
}

/// An acknowledgement's answer: the prefix through the acknowledged event,
/// none, or the failure that refuses it.
type Answer = Result<Option<Vec<u64>>, EventReplayErrorKind>;

/// The window read's answer: build the whole bounded window the way the
/// consumer window adapter does (at most `limit` selected items from at most
/// `max_pages` pages, reading every route of each page and stopping at the
/// scan's end or a full window), then take the prefix through `target` when
/// the window holds it. Any failure on the way fails the answer.
///
/// With `forgive_past_target`, failures from the first route past `target`
/// that is reached with `target` selected or the window not full are
/// ignored: the prefix scan stops there and reads none of them.
fn window_prefix(
    pages: &[Page],
    target: u64,
    limit: usize,
    max_pages: usize,
    forgive_past_target: bool,
) -> Answer {
    let mut window = Vec::new();
    let mut forgiven = false;
    for (index, page) in pages.iter().enumerate().take(max_pages) {
        if page.pruned && !forgiven {
            return Err(history_pruned());
        }
        for &(sequence, route) in &page.routes {
            if forgive_past_target
                && !forgiven
                && sequence > target
                && (window.contains(&target) || window.len() < limit)
            {
                forgiven = true;
            }
            match route {
                Corrupt if !forgiven => return Err(EventReplayErrorKind::Integrity),
                Selected if window.len() < limit => window.push(sequence),
                Corrupt | Selected | Unselected => {}
            }
        }
        if index + 1 == pages.len() || window.len() == limit {
            break;
        }
    }
    Ok(window
        .iter()
        .position(|sequence| *sequence == target)
        .map(|position| window[..=position].to_vec()))
}

/// The prefix scan's answer over the same pages, and the route pages it
/// read.
fn prefix_scan(pages: &[Page], target: u64, limit: u16, max_pages: u16) -> (Answer, usize) {
    let continuation = continuation();
    let mut next_page = 0_usize;
    let answer = drive_acknowledgement_scan(
        AcknowledgementPrefixScan::new(event_id(target), NonZeroU16::new(limit).expect("limit")),
        EventReplayPosition::Initial { after: None },
        max_pages,
        |_, scan| {
            let page = &pages[next_page];
            next_page += 1;
            if page.pruned {
                return Err(EventReplayError {
                    kind: history_pruned(),
                });
            }
            for &(sequence, route) in &page.routes {
                let record = match scan.admits(event_id(sequence)) {
                    RouteAdmission::Record => true,
                    RouteAdmission::Check => false,
                    RouteAdmission::Stop => return Ok(None),
                };
                match route {
                    Corrupt => return Err(EventReplayError::integrity()),
                    Selected if record => scan.record(identity(sequence)),
                    Selected | Unselected => {}
                }
            }
            Ok((next_page < pages.len()).then_some(continuation))
        },
    )
    .map(|prefix| {
        prefix.map(|prefix| {
            prefix
                .event_ids()
                .into_iter()
                .map(|id| id.commit_sequence().get())
                .collect()
        })
    })
    .map_err(|error| error.kind());
    (answer, next_page)
}

/// Deterministic xorshift64* so the exploration is reproducible.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

#[test]
fn the_prefix_scan_answers_every_acknowledgement_as_the_full_window() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut found, mut absent, mut failed, mut forgiven) = (0_u32, 0_u32, 0_u32, 0_u32);
    for _ in 0..40_000 {
        let limit = 1 + rng.below(5) as u16;
        let max_pages = 1 + rng.below(4) as u16;
        let page_count = 1 + rng.below(6) as usize;
        let mut next = 1 + rng.below(3);
        let mut pages = Vec::with_capacity(page_count);
        for page_index in 0..page_count {
            // A non-final page holds 1..=limit routes; the final page may be
            // empty, as an exact end can be. A later page's route scan may
            // fail as pruned history.
            if page_index > 0 && rng.below(12) == 0 {
                pages.push(pruned());
                break;
            }
            let low = u64::from(page_index + 1 < page_count);
            let routes = low + rng.below(u64::from(limit) + 1 - low);
            let mut routes_on_page = Vec::new();
            for _ in 0..routes {
                let route = match rng.below(20) {
                    0 => Corrupt,
                    1..=11 => Selected,
                    _ => Unselected,
                };
                routes_on_page.push((next, route));
                next += 1 + rng.below(3);
            }
            pages.push(page(&routes_on_page));
        }
        let routes = pages
            .iter()
            .flat_map(|page| &page.routes)
            .map(|(sequence, _)| *sequence)
            .collect::<Vec<_>>();
        // A routed event, an identifier between or before routes, or one
        // past the partition head.
        let target = match rng.below(4) {
            0 | 1 if !routes.is_empty() => routes[rng.below(routes.len() as u64) as usize],
            2 => 1 + rng.below(next + 1),
            _ => next + 1 + rng.below(4),
        };
        let (limit_items, page_bound) = (usize::from(limit), usize::from(max_pages));
        let expected = window_prefix(&pages, target, limit_items, page_bound, true);
        let (actual, _) = prefix_scan(&pages, target, limit, max_pages);
        assert_eq!(
            actual, expected,
            "pages {pages:?} target {target} limit {limit} max_pages {max_pages}"
        );
        match expected {
            Ok(Some(_)) => found += 1,
            Ok(None) => absent += 1,
            Err(_) => failed += 1,
        }
        if window_prefix(&pages, target, limit_items, page_bound, false) != actual {
            forgiven += 1;
        }
    }
    // Every answer, and the admitted difference, is explored in quantity.
    assert!(
        found > 2_000 && absent > 2_000 && failed > 2_000 && forgiven > 500,
        "found {found} absent {absent} failed {failed} forgiven {forgiven}"
    );
}

#[test]
fn the_prefix_scan_reads_no_route_past_the_acknowledged_event() {
    let pages = [
        vec![(1, true), (2, false), (3, true)],
        vec![(4, true), (5, true), (6, true)],
        vec![(7, true)],
    ];
    let continuation = continuation();
    let mut visited = Vec::new();
    let mut next_page = 0_usize;
    let prefix = drive_acknowledgement_scan(
        AcknowledgementPrefixScan::new(event_id(4), NonZeroU16::new(65).expect("limit")),
        EventReplayPosition::Initial { after: None },
        256,
        |_, scan| {
            let page = &pages[next_page];
            next_page += 1;
            for (sequence, selected) in page {
                if scan.admits(event_id(*sequence)) == RouteAdmission::Stop {
                    return Ok(None);
                }
                visited.push(*sequence);
                if *selected {
                    scan.record(identity(*sequence));
                }
            }
            Ok((next_page < pages.len()).then_some(continuation))
        },
    )
    .expect("synthetic pages never fail")
    .expect("the acknowledged event is selected");
    assert_eq!(prefix.event_ids(), [event_id(1), event_id(3), event_id(4)]);
    assert_eq!(prefix.selected().event_id(), event_id(4));
    assert_eq!(visited, [1, 2, 3, 4]);
    assert_eq!(next_page, 2);
}

// A page that ends at the acknowledged event, with room left in the window,
// is followed by one more route page, as the window read followed it: a
// pruned continuation there refuses the acknowledgement as pruned history.
#[test]
fn a_pruned_page_after_one_ending_at_the_acknowledged_event_fails_as_the_window_did() {
    let ends_at_target = [
        page(&[(1, Selected), (2, Unselected), (3, Selected)]),
        pruned(),
    ];
    assert_eq!(
        window_prefix(&ends_at_target, 3, 65, 256, false),
        Err(history_pruned())
    );
    assert_eq!(
        prefix_scan(&ends_at_target, 3, 65, 256),
        (Err(history_pruned()), 2)
    );

    // Across a page boundary: the prefix spans two pages and the second
    // ends at the acknowledged event.
    let spans_two_pages = [
        page(&[(1, Selected), (2, Unselected), (3, Selected)]),
        page(&[(4, Unselected), (5, Unselected), (6, Selected)]),
        pruned(),
    ];
    assert_eq!(
        window_prefix(&spans_two_pages, 6, 65, 256, false),
        Err(history_pruned())
    );
    assert_eq!(
        prefix_scan(&spans_two_pages, 6, 65, 256),
        (Err(history_pruned()), 3)
    );
    let failure = drive_acknowledgement_scan(
        AcknowledgementPrefixScan::new(event_id(6), NonZeroU16::new(65).expect("limit")),
        EventReplayPosition::Initial { after: None },
        256,
        {
            let continuation = continuation();
            let mut pages = 0;
            move |_, scan| {
                pages += 1;
                match pages {
                    1 => {
                        assert_eq!(scan.admits(event_id(3)), RouteAdmission::Record);
                        scan.record(identity(3));
                        Ok(Some(continuation))
                    }
                    2 => {
                        assert_eq!(scan.admits(event_id(6)), RouteAdmission::Record);
                        scan.record(identity(6));
                        Ok(Some(continuation))
                    }
                    _ => Err(EventReplayError {
                        kind: history_pruned(),
                    }),
                }
            }
        },
    )
    .expect_err("the following page is pruned");
    assert!(failure.selected_any());

    // A window that the acknowledged event fills reads no further page, and
    // neither does the scan.
    assert_eq!(
        window_prefix(&ends_at_target, 3, 2, 256, false),
        Ok(Some(vec![1, 3]))
    );
    assert_eq!(
        prefix_scan(&ends_at_target, 3, 2, 256),
        (Ok(Some(vec![1, 3])), 1)
    );
    // Nor does a scan whose page bound the acknowledged event's page uses up.
    assert_eq!(
        window_prefix(&ends_at_target, 3, 65, 1, false),
        Ok(Some(vec![1, 3]))
    );
    assert_eq!(
        prefix_scan(&ends_at_target, 3, 65, 1),
        (Ok(Some(vec![1, 3])), 1)
    );
}

// The admitted difference: the scan reads nothing past the first route after
// the acknowledged event, so a failure there no longer refuses the
// acknowledgement. The window read failed on it; the next pull still does.
#[test]
fn a_corrupt_event_after_the_acknowledged_one_fails_only_the_full_window() {
    let corrupt_after = [page(&[(1, Selected), (2, Selected), (3, Corrupt)])];
    assert_eq!(
        window_prefix(&corrupt_after, 2, 65, 256, false),
        Err(EventReplayErrorKind::Integrity)
    );
    assert_eq!(
        prefix_scan(&corrupt_after, 2, 65, 256),
        (Ok(Some(vec![1, 2])), 1)
    );

    // The one following page is still read, and nothing after it.
    let pruned_later = [
        page(&[(1, Selected), (2, Selected)]),
        page(&[(3, Selected), (4, Corrupt)]),
        pruned(),
    ];
    assert_eq!(
        window_prefix(&pruned_later, 2, 65, 256, false),
        Err(EventReplayErrorKind::Integrity)
    );
    assert_eq!(
        prefix_scan(&pruned_later, 2, 65, 256),
        (Ok(Some(vec![1, 2])), 2)
    );

    // A window that fills before the acknowledged event still reads the
    // rest of its page, so a corrupt route there still refuses.
    let full_first = [page(&[
        (1, Selected),
        (2, Selected),
        (3, Corrupt),
        (4, Selected),
    ])];
    assert_eq!(
        window_prefix(&full_first, 4, 2, 256, false),
        Err(EventReplayErrorKind::Integrity)
    );
    assert_eq!(
        prefix_scan(&full_first, 4, 2, 256),
        (Err(EventReplayErrorKind::Integrity), 1)
    );
}

#[test]
fn a_failed_page_reports_whether_an_event_was_already_selected() {
    let pruned = || EventReplayError {
        kind: history_pruned(),
    };
    let first = drive_acknowledgement_scan(
        AcknowledgementPrefixScan::new(event_id(9), NonZeroU16::new(65).expect("limit")),
        EventReplayPosition::Initial { after: None },
        256,
        |_, _| Err(pruned()),
    )
    .expect_err("the first page fails");
    assert_eq!(first.kind(), history_pruned());
    assert!(!first.selected_any());

    // A page that selects an event and then fails contributes nothing.
    let mid_page = drive_acknowledgement_scan(
        AcknowledgementPrefixScan::new(event_id(9), NonZeroU16::new(65).expect("limit")),
        EventReplayPosition::Initial { after: None },
        256,
        |_, scan| {
            assert_eq!(scan.admits(event_id(1)), RouteAdmission::Record);
            scan.record(identity(1));
            Err(pruned())
        },
    )
    .expect_err("the first page fails after a selection");
    assert!(!mid_page.selected_any());

    let continuation = continuation();
    let mut pages = 0;
    let later = drive_acknowledgement_scan(
        AcknowledgementPrefixScan::new(event_id(9), NonZeroU16::new(65).expect("limit")),
        EventReplayPosition::Initial { after: None },
        256,
        |_, scan| {
            pages += 1;
            if pages == 1 {
                assert_eq!(scan.admits(event_id(1)), RouteAdmission::Record);
                scan.record(identity(1));
                Ok(Some(continuation))
            } else {
                Err(pruned())
            }
        },
    )
    .expect_err("the second page fails");
    assert!(later.selected_any());
}
