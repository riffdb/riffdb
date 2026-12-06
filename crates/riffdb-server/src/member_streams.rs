//! The designated primary's member streams (`ADR-0387` Amendment 8): which
//! are established now, the latest acknowledgement each carried, and their
//! `RDB-LOG-0313` (opened) and `RDB-LOG-0314` (ended) records.
//!
//! A member stream appends no service audit; these records are its trace.
//! Each (member, code, reason) is written at most once a minute, and the
//! next record for it carries the number it suppressed. A record names the
//! member's node id, the stream's phase and, when it ended, a closed reason:
//! no hold, position, hash, address, certificate, credential or principal.
//!
//! A switchover closes admission only for a target that holds an
//! established stream whose latest acknowledgement names the primary's
//! durable tail or was accepted less than one lease ago (item 4).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use riffdb_api_grpc::{MemberStreamEnd, MemberStreamPhase};
use riffdb_service::ReplicationFailure;
use riffdb_storage_api::control_store::MAX_CONTROL_MEMBERS_V1;

use crate::replication_follower_refusal::SourceRefusalReason;

/// The least interval between two records of one member, code and reason.
pub(crate) const REPEAT_INTERVAL: Duration = Duration::from_secs(60);

/// The most streams tracked at once. The source serves at most 16; a stream
/// past this bound is served but not tracked, so a switchover to its member
/// is refused `TARGET_BEHIND` rather than closing admission blind.
const MAX_STREAMS: usize = 256;

/// The opened record's key plus every ended reason: the four ends and one
/// per typed refusal.
const KEYS: usize = 1 + 4 + 17;

/// At most one rate-limit entry per member a membership can hold and key.
const TRACKED: usize = MAX_CONTROL_MEMBERS_V1 * KEYS;

/// One established stream.
struct Stream {
    node: u64,
    acknowledged: Option<(Instant, u64)>,
    close: Arc<tokio::sync::Notify>,
}

struct Streams {
    next: u64,
    open: BTreeMap<u64, Stream>,
}

static STREAMS: Mutex<Streams> = Mutex::new(Streams {
    next: 0,
    open: BTreeMap::new(),
});

/// When each (member, key) was last written, and how many records were
/// suppressed since.
type Written = BTreeMap<(u64, &'static str), (Instant, u64)>;

static WRITTEN: Mutex<Written> = Mutex::new(BTreeMap::new());

/// An established member stream's place in the registry, held by its guard.
pub(crate) struct Registered {
    id: u64,
    node: u64,
    phase: MemberStreamPhase,
    close: Arc<tokio::sync::Notify>,
}

impl Registered {
    /// Completes when the primary closes this stream.
    pub(crate) fn close_signal(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.close)
    }
}

pub(crate) const fn phase_name(phase: MemberStreamPhase) -> &'static str {
    match phase {
        MemberStreamPhase::Follower => "follower",
        MemberStreamPhase::Bootstrap => "bootstrap",
        MemberStreamPhase::Attach => "attach",
        MemberStreamPhase::Tail => "tail",
    }
}

/// The record's closed `reason` for `end`.
pub(crate) const fn end_name(end: MemberStreamEnd) -> &'static str {
    match end {
        MemberStreamEnd::SourceEnded => "source_ended",
        MemberStreamEnd::Lifetime => "lifetime",
        MemberStreamEnd::SourceClosed => "source_closed",
        MemberStreamEnd::Transport => "transport",
        MemberStreamEnd::Refused(failure) => refusal_name(failure),
    }
}

const fn refusal_name(failure: ReplicationFailure) -> &'static str {
    match failure {
        // The source's own unavailability, not a transport failure.
        ReplicationFailure::Unavailable => "unavailable",
        failure => SourceRefusalReason::of(failure).as_str(),
    }
}

fn streams() -> std::sync::MutexGuard<'static, Streams> {
    STREAMS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Registers member `node`'s stream, established in `phase`, and records it.
/// `None` when the registry is full.
pub(crate) fn established(node: u64, phase: MemberStreamPhase) -> Option<Registered> {
    let registered = {
        let mut streams = streams();
        if streams.open.len() >= MAX_STREAMS {
            None
        } else {
            let id = streams.next;
            streams.next = streams.next.wrapping_add(1);
            let close = Arc::new(tokio::sync::Notify::new());
            streams.open.insert(
                id,
                Stream {
                    node,
                    acknowledged: None,
                    close: Arc::clone(&close),
                },
            );
            Some(Registered {
                id,
                node,
                phase,
                close,
            })
        }
    };
    if let Some(suppressed) = admit(&WRITTEN, node, "opened", Instant::now()) {
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::MemberStreamOpened {
                node_id: node,
                phase: phase_name(phase),
                suppressed,
            },
        );
    }
    registered
}

/// The member's acknowledgement of `sequence` was accepted on `stream`.
pub(crate) fn acknowledged(stream: &Registered, sequence: u64) {
    if let Some(open) = streams().open.get_mut(&stream.id) {
        open.acknowledged = Some((Instant::now(), sequence));
    }
}

/// `stream` ended for `end`: it leaves the registry and is recorded.
pub(crate) fn ended(stream: Registered, end: MemberStreamEnd) {
    streams().open.remove(&stream.id);
    let reason = end_name(end);
    if let Some(suppressed) = admit(&WRITTEN, stream.node, reason, Instant::now()) {
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::MemberStreamEnded {
                node_id: stream.node,
                phase: phase_name(stream.phase),
                reason,
                suppressed,
            },
        );
    }
}

/// Whether member `node` holds an established stream whose latest
/// acknowledgement names `tail` or later, or was accepted less than
/// `lease` before `now` (ADR-0387 Amendment 8 item 4).
pub(crate) fn attached_and_acknowledging(
    node: u64,
    tail: Option<u64>,
    lease: Duration,
    now: Instant,
) -> bool {
    streams().open.values().any(|stream| {
        stream.node == node
            && stream.acknowledged.is_some_and(|(at, sequence)| {
                tail.is_some_and(|tail| sequence >= tail)
                    || now.saturating_duration_since(at) < lease
            })
    })
}

/// Closes every established stream of member `node`, which leaves the
/// registry at once; returns how many.
#[cfg(feature = "test-fixtures")]
pub(crate) fn close_streams_of(node: u64) -> usize {
    let mut streams = streams();
    let mut closed = 0;
    streams.open.retain(|_, stream| {
        if stream.node != node {
            return true;
        }
        stream.close.notify_one();
        closed += 1;
        false
    });
    closed
}

/// Whether a record of member `node_id` under `key` at `now` is written,
/// with the number suppressed since the last one. The map stays within
/// [`TRACKED`] entries: expired entries go first, then the oldest, which can
/// only shorten a departed member's interval.
fn admit(written: &Mutex<Written>, node_id: u64, key: &'static str, now: Instant) -> Option<u64> {
    let mut written = written.lock().unwrap_or_else(PoisonError::into_inner);
    let key = (node_id, key);
    if let Some((at, suppressed)) = written.get_mut(&key)
        && now.saturating_duration_since(*at) < REPEAT_INTERVAL
    {
        *suppressed = suppressed.saturating_add(1);
        return None;
    }
    let suppressed = written.get(&key).map_or(0, |(_, suppressed)| *suppressed);
    if !written.contains_key(&key) && written.len() >= TRACKED {
        written.retain(|_, (at, _)| now.saturating_duration_since(*at) < REPEAT_INTERVAL);
        while written.len() >= TRACKED {
            let Some(oldest) = written
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(key, _)| *key)
            else {
                break;
            };
            written.remove(&oldest);
        }
    }
    written.insert(key, (now, 0));
    Some(suppressed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ADR-0387 Amendment 8 item 2: each member, code and reason is
    /// written at most once a minute; the next record carries the number
    /// suppressed; the tracked set stays bounded.
    // req: CPC-005
    #[test]
    fn each_member_stream_line_is_logged_at_most_once_a_minute() {
        let written = Mutex::new(Written::new());
        let start = Instant::now();
        assert_eq!(admit(&written, 2, "opened", start), Some(0));
        assert_eq!(admit(&written, 2, "opened", start), None);
        assert_eq!(
            admit(&written, 2, "opened", start + Duration::from_secs(1)),
            None
        );
        // Another member, and another reason, have their own limits.
        assert_eq!(admit(&written, 3, "opened", start), Some(0));
        assert_eq!(admit(&written, 2, "source_ended", start), Some(0));
        let almost = start + REPEAT_INTERVAL - Duration::from_millis(1);
        assert_eq!(admit(&written, 2, "opened", almost), None);
        assert_eq!(
            admit(&written, 2, "opened", start + REPEAT_INTERVAL),
            Some(3),
            "the record names the three it suppressed"
        );
        assert_eq!(
            admit(&written, 2, "opened", start + 2 * REPEAT_INTERVAL),
            Some(0)
        );
        // Bounded: far more members than a membership holds.
        let all = u64::try_from(TRACKED).unwrap() + 8;
        let later = start + 3 * REPEAT_INTERVAL;
        for (offset, node) in (100..100 + all).enumerate() {
            let now = later + Duration::from_millis(u64::try_from(offset).unwrap());
            assert_eq!(admit(&written, node, "transport", now), Some(0));
            assert!(written.lock().unwrap().len() <= TRACKED);
        }
    }

    /// Every end has a distinct reason, within the counted keys.
    // req: CPC-005
    #[test]
    fn every_end_names_a_closed_reason() {
        use riffdb_service::ReplicationStreamErrorV3 as Source;
        let failures = [
            ReplicationFailure::AuthorizationDenied,
            ReplicationFailure::Unavailable,
            ReplicationFailure::NotMember,
            ReplicationFailure::NotDesignee(std::num::NonZeroU64::MIN),
            ReplicationFailure::BootstrapNotPermitted,
            ReplicationFailure::BehindForkAnchor,
            ReplicationFailure::TruncateSuffix,
            ReplicationFailure::HistoryDiverged,
            ReplicationFailure::Source(Source::ForeignLineage),
            ReplicationFailure::Source(Source::StaleEpoch),
            ReplicationFailure::Source(Source::HistoryPruned),
            ReplicationFailure::Source(Source::UnsupportedFormat),
            ReplicationFailure::Source(Source::UnsupportedCatalog),
            ReplicationFailure::Source(Source::UnsupportedBounds),
            ReplicationFailure::Source(Source::InvalidPosition),
            ReplicationFailure::Source(Source::CorruptHistory),
            ReplicationFailure::Source(Source::Unavailable),
        ];
        let mut names = std::collections::BTreeSet::from(["opened"]);
        for end in [
            MemberStreamEnd::SourceEnded,
            MemberStreamEnd::Lifetime,
            MemberStreamEnd::SourceClosed,
            MemberStreamEnd::Transport,
        ]
        .into_iter()
        .chain(failures.map(MemberStreamEnd::Refused))
        {
            names.insert(end_name(end));
        }
        assert!(names.len() <= KEYS, "{names:?}");
    }

    /// Item 4's precondition: an established stream whose acknowledgement
    /// names the tail, or is recent, attaches its member; none otherwise.
    // req: CPC-013
    #[test]
    fn a_target_is_attached_only_by_an_acknowledging_stream() {
        let lease = Duration::from_millis(1_500);
        let node = 0x7a7a_0001;
        assert!(!attached_and_acknowledging(
            node,
            Some(5),
            lease,
            Instant::now()
        ));
        let stream = established(node, MemberStreamPhase::Follower).unwrap();
        // Established, but nothing acknowledged yet.
        assert!(!attached_and_acknowledging(
            node,
            Some(5),
            lease,
            Instant::now()
        ));
        acknowledged(&stream, 3);
        let now = Instant::now();
        assert!(attached_and_acknowledging(node, Some(5), lease, now));
        // Old, but at the tail.
        assert!(attached_and_acknowledging(
            node,
            Some(3),
            lease,
            now + 2 * lease
        ));
        // Old and behind.
        assert!(!attached_and_acknowledging(
            node,
            Some(5),
            lease,
            now + 2 * lease
        ));
        ended(stream, MemberStreamEnd::SourceEnded);
        assert!(!attached_and_acknowledging(node, Some(3), lease, now));
    }
}
