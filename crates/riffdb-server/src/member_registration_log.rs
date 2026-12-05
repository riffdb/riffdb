//! The `RDB-LOG-0312` daemon event (`ADR-0410` Amendment 3 decision 6): the
//! designated primary could not register a member's or learner's hold, so
//! that member's streams are refused as `not_member` until it is
//! registered. The registrar retries every round; the record is written at
//! most once a minute per reason. It names the member's node id and the
//! closed reason, nothing else.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use riffdb_storage_api::ControlRegistrationRefusalV1 as Refusal;

/// The least interval between two `RDB-LOG-0312` records of one reason.
pub(crate) const REPEAT_INTERVAL: Duration = Duration::from_secs(60);

const REASONS: usize = 6;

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

static LAST: Mutex<[Option<Instant>; REASONS]> = Mutex::new([None; REASONS]);

/// Whether a refusal for `reason` at `now` writes a record.
fn admit(last: &Mutex<[Option<Instant>; REASONS]>, reason: Refusal, now: Instant) -> bool {
    let mut last = last
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = &mut last[slot(reason)];
    if entry.is_some_and(|written| now.saturating_duration_since(written) < REPEAT_INTERVAL) {
        return false;
    }
    *entry = Some(now);
    true
}

/// Records that the registrar's registration of member `node_id`'s hold
/// was refused for `reason`.
pub(crate) fn refused(node_id: u64, reason: Refusal) {
    if admit(&LAST, reason, Instant::now()) {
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
    fn each_reason_is_logged_at_most_once_a_minute() {
        let last = Mutex::new([None; REASONS]);
        let start = Instant::now();
        assert!(admit(&last, Refusal::CapacityExhausted, start));
        assert!(!admit(&last, Refusal::CapacityExhausted, start));
        // Another reason has its own limit.
        assert!(admit(&last, Refusal::Conflict, start));
        let almost = start + REPEAT_INTERVAL - Duration::from_millis(1);
        assert!(!admit(&last, Refusal::CapacityExhausted, almost));
        assert!(admit(
            &last,
            Refusal::CapacityExhausted,
            start + REPEAT_INTERVAL
        ));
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
