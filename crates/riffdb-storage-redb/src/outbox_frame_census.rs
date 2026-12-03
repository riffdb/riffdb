//! Process-wide, diagnostic-only shape and writer-lease cost of journaled
//! outbox transition frames (`ADR-0418` decisions 2 and 3). Counts and
//! microsecond sums only; no payload, identity or authority.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// The number of outbox transition frame census fields.
#[doc(hidden)]
pub const OUTBOX_FRAME_CENSUS_FIELDS_V1: usize = 12;

/// Closed field labels, in snapshot order: claim frames and the transitions
/// they carry, success frames and theirs, every other outbox frame (renew,
/// retry, dead letter) and theirs, then microseconds summed over every
/// outbox frame for staging under the writer lease, sealing (encode, hash
/// and composite successor), the lane submission and publication
/// registration that end the lease, and the off-lease wait for durability
/// and publication, and of the staging time, the part spent observing each
/// event, intent and status through the sequenced view, and the full command
/// segment decodes those observations made under the lease.
#[doc(hidden)]
pub const OUTBOX_FRAME_CENSUS_LABELS_V1: [&str; OUTBOX_FRAME_CENSUS_FIELDS_V1] = [
    "claim_frames",
    "claim_transitions",
    "success_frames",
    "success_transitions",
    "other_frames",
    "other_transitions",
    "stage_us",
    "seal_us",
    "submit_us",
    "wait_us",
    "observe_us",
    "observe_decodes",
];

pub(crate) static FRAMES: Census = Census::new();

pub(crate) struct Census {
    values: [AtomicU64; OUTBOX_FRAME_CENSUS_FIELDS_V1],
}

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    Stage = 6,
    Seal = 7,
    Submit = 8,
    Wait = 9,
    Observe = 10,
}

impl Census {
    const fn new() -> Self {
        Self {
            values: [const { AtomicU64::new(0) }; OUTBOX_FRAME_CENSUS_FIELDS_V1],
        }
    }

    pub(crate) fn snapshot(&self) -> [u64; OUTBOX_FRAME_CENSUS_FIELDS_V1] {
        std::array::from_fn(|field| self.values[field].load(Ordering::Relaxed))
    }

    fn add(&self, field: usize, value: u64) {
        let _ = self.values[field].try_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
            Some(old.saturating_add(value))
        });
    }

    /// Counts one committed outbox frame of `transitions` transitions.
    pub(crate) fn frame(
        &self,
        label: crate::journal::transition_kill::TransitionLabel,
        transitions: usize,
    ) {
        use crate::journal::transition_kill::TransitionLabel;
        let base = match label {
            TransitionLabel::Claim => 0,
            TransitionLabel::Success => 2,
            _ => 4,
        };
        self.add(base, 1);
        self.add(base + 1, u64::try_from(transitions).unwrap_or(u64::MAX));
    }

    /// Counts `decodes` full command segment decodes made under the lease.
    pub(crate) fn observe_decodes(&self, decodes: usize) {
        self.add(11, u64::try_from(decodes).unwrap_or(u64::MAX));
    }

    /// Adds the time from `from` to `to` to `phase`.
    pub(crate) fn span(&self, phase: Phase, from: Instant, to: Instant) {
        self.add(
            phase as usize,
            u64::try_from(to.saturating_duration_since(from).as_micros()).unwrap_or(u64::MAX),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::transition_kill::TransitionLabel;

    #[test]
    fn frames_count_by_label_and_phases_accumulate() {
        let census = Census::new();
        census.frame(TransitionLabel::Claim, 3);
        census.frame(TransitionLabel::Success, 16);
        census.frame(TransitionLabel::Renew, 1);
        let now = Instant::now();
        census.span(Phase::Stage, now, now);
        let values = census.snapshot();
        assert_eq!(&values[..6], &[1, 3, 1, 16, 1, 1]);
        assert_eq!(&values[7..], &[0, 0, 0, 0, 0]);
        assert_eq!(
            OUTBOX_FRAME_CENSUS_LABELS_V1.len(),
            OUTBOX_FRAME_CENSUS_FIELDS_V1
        );
    }
}
