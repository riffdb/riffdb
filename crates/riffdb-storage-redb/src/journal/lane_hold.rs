//! Transition frames share the ordered writer's group sync (`ADR-0418`
//! decision 1): a group of transition frames alone, gathered while an
//! ordered writer is active, waits a bounded time for that writer's next
//! command and syncs with it. A writer is active when a group carrying a
//! command finished its sync within the bound: the writer was answered then,
//! and its next command follows within a client round trip. (Measured from
//! the command's submission instead, the hold never fired: the writer's own
//! sync takes a flush, so its last submission is always older than one.)
//! This is PostgreSQL's `commit_delay` with `commit_siblings`, fixed rather
//! than adaptive. A command is never held: its arrival ends the wait, and a
//! group that holds one syncs at once.

use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The longest a group of transition frames alone waits for a command, and
/// how recently a command must have synced for it to wait at all: one
/// device flush (1.1 ms on a consumer NVMe drive) plus the ordered writer's
/// round trip to its next command. At 1 client beside a 10 ms emitter, 1 ms
/// still left 4 to 5 percent of commands behind a transition-only sync and
/// 2 ms left 1.3 percent, against 26 percent with no hold. A transition's
/// delivery waits at most this long.
pub(super) const TRANSITION_HOLD: Duration = Duration::from_millis(2);

/// When the lane last finished syncing a group that carried a command.
#[derive(Debug, Default)]
pub(super) struct TransitionHold {
    last_command: Option<Instant>,
}

impl TransitionHold {
    /// Records a group carrying a command whose sync finished at `at`.
    pub(super) fn note_command(&mut self, at: Instant) {
        self.last_command = Some(self.last_command.map_or(at, |last| last.max(at)));
    }

    /// The deadline a group of transition frames alone gathered at `now`
    /// waits until, or `None` to sync at once: an ordered writer is active
    /// only when its last command synced within the bound.
    pub(super) fn deadline(&self, now: Instant) -> Option<Instant> {
        self.last_command
            .filter(|last| now.saturating_duration_since(*last) <= TRANSITION_HOLD)
            .map(|_| now + TRANSITION_HOLD)
    }
}

/// What the group did with one submission received while it waited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Admitted {
    /// A transition frame joined the group; keep waiting.
    Transition,
    /// A command joined the group, or the submission would overfill it and
    /// was deferred to the next group: sync now.
    SyncNow,
}

/// Waits until `deadline` for submissions, handing each to `admit`, and
/// returns how long it waited. It stops at the deadline, when the lane
/// closes, or when `admit` answers [`Admitted::SyncNow`]. `now` and
/// `receive` are the clock and the channel, explicit so a test drives both.
pub(super) fn hold_for_command<T>(
    deadline: Instant,
    mut now: impl FnMut() -> Instant,
    mut receive: impl FnMut(Duration) -> Result<T, mpsc::RecvTimeoutError>,
    mut admit: impl FnMut(T) -> Admitted,
) -> Duration {
    let started = now();
    loop {
        let current = now();
        let Some(remaining) = deadline
            .checked_duration_since(current)
            .filter(|remaining| !remaining.is_zero())
        else {
            return current.saturating_duration_since(started);
        };
        match receive(remaining) {
            Ok(submission) => {
                if admit(submission) == Admitted::SyncNow {
                    return now().saturating_duration_since(started);
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                return now().saturating_duration_since(started);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::VecDeque;

    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Frame {
        Transition,
        Command,
    }

    fn admit_into(group: &mut Vec<Frame>) -> impl FnMut(Frame) -> Admitted + '_ {
        |frame| {
            group.push(frame);
            match frame {
                Frame::Transition => Admitted::Transition,
                Frame::Command => Admitted::SyncNow,
            }
        }
    }

    #[test]
    fn no_recent_command_means_no_hold() {
        let start = Instant::now();
        let mut hold = TransitionHold::default();
        assert_eq!(hold.deadline(start), None);
        hold.note_command(start);
        assert_eq!(
            hold.deadline(start + TRANSITION_HOLD),
            Some(start + 2 * TRANSITION_HOLD)
        );
        assert_eq!(
            hold.deadline(start + TRANSITION_HOLD + Duration::from_nanos(1)),
            None
        );
        // An older sync never moves the last command back.
        hold.note_command(start - TRANSITION_HOLD);
        assert!(hold.deadline(start + TRANSITION_HOLD).is_some());
    }

    #[test]
    fn a_command_arriving_within_the_bound_joins_the_transition_group() {
        let start = Instant::now();
        let mut arrivals = VecDeque::from([Frame::Transition, Frame::Command, Frame::Transition]);
        let mut group = vec![Frame::Transition];
        let waited = hold_for_command(
            start + TRANSITION_HOLD,
            || start,
            |_| arrivals.pop_front().ok_or(mpsc::RecvTimeoutError::Timeout),
            admit_into(&mut group),
        );
        // One sync carries the transitions and the command; the frame after
        // the command waits for the next group.
        assert_eq!(
            group,
            [Frame::Transition, Frame::Transition, Frame::Command]
        );
        assert_eq!(arrivals, [Frame::Transition]);
        assert_eq!(waited, Duration::ZERO);
    }

    #[test]
    fn without_a_command_the_group_syncs_once_the_bound_passes() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut asked = Vec::new();
        let mut group = vec![Frame::Transition];
        let waited = hold_for_command(
            start + TRANSITION_HOLD,
            || clock.get(),
            |remaining| {
                asked.push(remaining);
                // The receive times out: the clock reaches the deadline.
                clock.set(clock.get() + remaining);
                Err::<Frame, _>(mpsc::RecvTimeoutError::Timeout)
            },
            admit_into(&mut group),
        );
        assert_eq!(asked, [TRANSITION_HOLD]);
        assert_eq!(waited, TRANSITION_HOLD);
        assert_eq!(group, [Frame::Transition]);
    }

    #[test]
    fn transitions_alone_keep_waiting_only_until_the_deadline() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut asked = Vec::new();
        let mut group = vec![Frame::Transition];
        let step = TRANSITION_HOLD / 2;
        let waited = hold_for_command(
            start + TRANSITION_HOLD,
            || clock.get(),
            |remaining| {
                asked.push(remaining);
                clock.set(clock.get() + step);
                Ok(Frame::Transition)
            },
            admit_into(&mut group),
        );
        assert_eq!(asked, [TRANSITION_HOLD, TRANSITION_HOLD - step]);
        assert_eq!(group.len(), 3);
        assert_eq!(waited, TRANSITION_HOLD);
    }

    #[test]
    fn a_past_deadline_or_a_closed_lane_never_waits() {
        let start = Instant::now();
        let mut group = vec![Frame::Transition];
        let mut received = 0;
        let waited = hold_for_command(
            start,
            || start,
            |_| {
                received += 1;
                Ok(Frame::Command)
            },
            admit_into(&mut group),
        );
        assert_eq!((received, waited), (0, Duration::ZERO));
        let waited = hold_for_command(
            start + TRANSITION_HOLD,
            || start,
            |_| Err::<Frame, _>(mpsc::RecvTimeoutError::Disconnected),
            admit_into(&mut group),
        );
        assert_eq!(waited, Duration::ZERO);
        assert_eq!(group, [Frame::Transition]);
    }
}
