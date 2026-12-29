//! The `RDB-LOG-0312` daemon event (`ADR-0410` Amendment 3 decision 6): the
//! designated primary could not register a member's or learner's hold, so
//! that member's streams are refused as `not_member` until it is
//! registered. The registrar retries every round; the record is written at
//! most once a minute per member and reason, so every stalled member is
//! named. It names the member's node id and the closed reason, nothing else.

use riffdb_commit::seam_ports::{self, SeamInstant as Instant};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use riffdb_storage_api::ControlRegistrationRefusalV1 as Refusal;
use riffdb_storage_api::control_store::MAX_CONTROL_MEMBERS_V1;

/// The least interval between two `RDB-LOG-0312` records of one member and
/// reason.
pub(crate) const REPEAT_INTERVAL: Duration = Duration::from_secs(60);

const REASONS: usize = 6;

/// At most one entry per member a membership can hold and reason.
const TRACKED: usize = MAX_CONTROL_MEMBERS_V1 * REASONS;

/// When each (member, reason) was last written.
type Written = BTreeMap<(u64, usize), Instant>;

const fn slot(reason: Refusal) -> usize {
    match reason {
        Refusal::NotAuthorized => 0,
        Refusal::Conflict => 1,
        Refusal::CapacityExhausted => 2,
        Refusal::NotPermitted => 3,
        Refusal::InProgress => 4,
        Refusal::RequestReused => 5,
    }
}

/// The record's closed `reason` and `fix` for `reason`.
pub(crate) const fn describe(reason: Refusal) -> (&'static str, &'static str) {
    match reason {
        Refusal::NotAuthorized => (
            "not_authorized",
            "check_with_riffdb_cluster_status_that_this_node_is_the_designated_primary",
        ),
        Refusal::Conflict => (
            "conflict",
            "remove_the_member_and_add_it_again_to_give_it_a_new_registration",
        ),
        Refusal::CapacityExhausted => (
            "capacity_exhausted",
            "remove_departed_members_or_retire_unused_follower_registrations",
        ),
        Refusal::NotPermitted => (
            "not_permitted",
            "remove_the_member_and_add_it_again_to_give_it_a_new_registration",
        ),
        Refusal::InProgress => (
            "in_progress",
            "remove_the_member_and_add_it_again_to_give_it_a_new_registration",
        ),
        Refusal::RequestReused => (
            "request_reused",
            "remove_the_member_and_add_it_again_to_give_it_a_new_registration",
        ),
    }
}

/// Per-node rate-limit state for member registration refusal logging.
pub(crate) struct State {
    last: Mutex<Written>,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            last: Mutex::new(BTreeMap::new()),
        }
    }
}

/// Whether a refusal of member `node_id`'s registration for `reason` at
/// `now` writes a record. The map stays within [`TRACKED`] entries: expired
/// entries go first, then the oldest, which can only shorten a departed
/// member's interval.
fn admit(last: &Mutex<Written>, node_id: u64, reason: Refusal, now: Instant) -> bool {
    let mut last = last
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let key = (node_id, slot(reason));
    if last
        .get(&key)
        .is_some_and(|written| now.saturating_duration_since(*written) < REPEAT_INTERVAL)
    {
        return false;
    }
    if !last.contains_key(&key) && last.len() >= TRACKED {
        last.retain(|_, written| now.saturating_duration_since(*written) < REPEAT_INTERVAL);
        while last.len() >= TRACKED {
            let Some(oldest) = last
                .iter()
                .min_by_key(|(_, written)| **written)
                .map(|(key, _)| *key)
            else {
                break;
            };
            last.remove(&oldest);
        }
    }
    last.insert(key, now);
    true
}

/// Records that the registrar's registration of member `node_id`'s hold
/// was refused for `reason`.
pub(crate) fn refused(node_id: u64, reason: Refusal) {
    let state = crate::seam_node_state::current_database();
    if admit(
        &state.member_registration_log.last,
        node_id,
        reason,
        seam_ports::now(),
    ) {
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::MemberRegistrationRefused {
                node_id,
                reason,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CPC-024
    #[test]
    fn each_member_and_reason_is_logged_at_most_once_a_minute() {
        let last = Mutex::new(Written::new());
        let start = Instant::now();
        assert!(admit(&last, 2, Refusal::CapacityExhausted, start));
        assert!(!admit(&last, 2, Refusal::CapacityExhausted, start));
        // Another member stalled for the same reason is named too.
        assert!(admit(&last, 3, Refusal::CapacityExhausted, start));
        // Another reason has its own limit.
        assert!(admit(&last, 2, Refusal::Conflict, start));
        let almost = start + REPEAT_INTERVAL - Duration::from_millis(1);
        assert!(!admit(&last, 2, Refusal::CapacityExhausted, almost));
        assert!(admit(
            &last,
            2,
            Refusal::CapacityExhausted,
            start + REPEAT_INTERVAL
        ));
    }

    // req: CPC-024
    #[test]
    fn the_tracked_members_stay_bounded() {
        let last = Mutex::new(Written::new());
        let start = Instant::now();
        let all = u64::try_from(TRACKED).unwrap() + 8;
        for (offset, node) in (0..all).enumerate() {
            let now = start + Duration::from_millis(u64::try_from(offset).unwrap());
            assert!(admit(&last, node, Refusal::CapacityExhausted, now));
            assert!(last.lock().unwrap().len() <= TRACKED);
        }
        // The newest member is still limited; the evicted oldest is not.
        let later = start + Duration::from_millis(all);
        assert!(!admit(&last, all - 1, Refusal::CapacityExhausted, later));
        assert!(admit(&last, 0, Refusal::CapacityExhausted, later));
    }

    // req: CPC-024
    #[test]
    fn every_reason_names_a_distinct_reason_and_a_fix() {
        let all = [
            Refusal::NotAuthorized,
            Refusal::Conflict,
            Refusal::CapacityExhausted,
            Refusal::NotPermitted,
            Refusal::InProgress,
            Refusal::RequestReused,
        ];
        let mut reasons = std::collections::BTreeSet::new();
        for reason in all {
            let (name, fix) = describe(reason);
            assert!(reasons.insert(name), "{name} is named twice");
            assert!(!fix.is_empty());
            assert_eq!(slot(reason), reasons.len() - 1);
        }
        assert_eq!(reasons.len(), REASONS);
    }
}
