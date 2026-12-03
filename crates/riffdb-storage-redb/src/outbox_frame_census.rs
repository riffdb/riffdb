//! Process-wide, diagnostic-only shape and writer-lease cost of journaled
//! outbox transition frames (`ADR-0418` decisions 2 and 3). Counts and
//! microsecond sums only; no payload, identity or authority.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// The number of outbox transition frame census fields.
#[doc(hidden)]
pub const OUTBOX_FRAME_CENSUS_FIELDS_V1: usize = 22;

/// Closed field labels, in snapshot order: claim frames and the transitions
/// they carry, success frames and theirs, every other outbox frame (renew,
/// retry, dead letter) and theirs, then microseconds summed over every
/// outbox frame for staging under the writer lease, sealing (encode, hash
/// and composite successor), the lane submission and publication
/// registration that end the lease, and the off-lease wait for durability
/// and publication, and of the staging time, the part spent observing each
/// event, intent and status through the sequenced view, and the full command
/// segment decodes those observations made under the lease. Then the
/// journal lane's group syncs: all of them, those whose group carried a
/// command, those whose group carried only transition frames, the commands
/// those syncs carried, and the commands that arrived while a
/// transition-only sync was in flight with the microseconds they waited for
/// it to finish. Then the groups of transition frames alone that waited for
/// an active ordered writer's command, and the microseconds they waited.
/// Last, the outbox or event-consumer transition frames that met a journal
/// suffix, overlay or checkpoint ceiling and took its bounded backpressure
/// before admission (`ADR-0418` Amendment 1). Then the combined frames of a
/// success group and the next page's claim group (`ADR-0418` Amendment 2),
/// whose successes and claims also count as success and claim transitions.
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
    "lane_syncs",
    "command_syncs",
    "transition_only_syncs",
    "synced_commands",
    "commands_behind_transition_sync",
    "behind_transition_sync_us",
    "transition_holds",
    "transition_hold_us",
    "ceiling_waits",
    "combined_frames",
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

    /// Counts one combined frame of `successes` then `claims` (`ADR-0418`
    /// Amendment 2): a combined frame, and its transitions as success and
    /// claim transitions.
    pub(crate) fn combined(&self, successes: usize, claims: usize) {
        self.add(21, 1);
        self.add(1, u64::try_from(claims).unwrap_or(u64::MAX));
        self.add(3, u64::try_from(successes).unwrap_or(u64::MAX));
    }

    /// Counts `decodes` full command segment decodes made under the lease.
    pub(crate) fn observe_decodes(&self, decodes: usize) {
        self.add(11, u64::try_from(decodes).unwrap_or(u64::MAX));
    }

    /// Counts one journal lane group sync: whether its group carried a
    /// command frame or only transition frames, and its commands.
    pub(crate) fn lane_sync(&self, command_bearing: bool, transition_only: bool, commands: usize) {
        self.add(12, 1);
        if command_bearing {
            self.add(13, 1);
        }
        if transition_only {
            self.add(14, 1);
        }
        self.add(15, u64::try_from(commands).unwrap_or(u64::MAX));
    }

    /// Counts one command that arrived while a transition-only sync was in
    /// flight and waited `waited` for it to finish.
    pub(crate) fn behind_transition_sync(&self, waited: std::time::Duration) {
        self.add(16, 1);
        self.add(17, u64::try_from(waited.as_micros()).unwrap_or(u64::MAX));
    }

    /// Counts one group of transition frames alone that waited `waited` for
    /// an active ordered writer's command.
    pub(crate) fn transition_hold(&self, waited: std::time::Duration) {
        self.add(18, 1);
        self.add(19, u64::try_from(waited.as_micros()).unwrap_or(u64::MAX));
    }

    /// Counts one outbox or event-consumer transition frame that met a
    /// journal ceiling and took its bounded backpressure before admission.
    pub(crate) fn ceiling_wait(&self) {
        self.add(20, 1);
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
        census.combined(64, 63);
        let now = Instant::now();
        census.span(Phase::Stage, now, now);
        let values = census.snapshot();
        assert_eq!(&values[..6], &[1, 66, 1, 80, 1, 1]);
        assert_eq!(&values[7..12], &[0, 0, 0, 0, 0]);
        census.lane_sync(true, false, 2);
        census.lane_sync(false, true, 0);
        census.behind_transition_sync(std::time::Duration::from_micros(7));
        census.transition_hold(std::time::Duration::from_micros(900));
        census.ceiling_wait();
        assert_eq!(&census.snapshot()[12..], &[2, 1, 1, 2, 1, 7, 1, 900, 1, 1]);
        assert_eq!(
            OUTBOX_FRAME_CENSUS_LABELS_V1.len(),
            OUTBOX_FRAME_CENSUS_FIELDS_V1
        );
    }
}
