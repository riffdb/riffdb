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

    /// The deadline a gathered group waits until, or `None` to sync at
    /// once. Only a group of transition frames alone, with nothing deferred
    /// to the next group, is ever held; a group holding a command never is.
    /// `transitions` says, per frame, whether it is a transition frame.
    pub(super) fn group_deadline(
        &self,
        transitions: impl IntoIterator<Item = bool>,
        deferred: bool,
        now: Instant,
    ) -> Option<Instant> {
        let mut transitions = transitions.into_iter();
        let alone = !deferred && transitions.all(|transition| transition);
        alone.then(|| self.deadline(now)).flatten()
    }
}

/// How a held group takes one more frame that fits it: a command ends the
/// hold so it syncs at once, and a transition frame keeps it waiting.
pub(super) const fn admission(transition: bool) -> Admitted {
    if transition {
        Admitted::Transition
    } else {
        Admitted::SyncNow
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
            admission(frame == Frame::Transition)
        }
    }

    /// One group the simulated lane synced: its frames with their arrival
    /// times, when it began waiting to sync (gathered) and when its sync
    /// began.
    #[derive(Debug)]
    struct Synced {
        frames: Vec<(Duration, Frame)>,
        gathered: Duration,
        sync_began: Duration,
    }

    /// The journal lane's group loop over an explicit schedule of arrivals
    /// (offset from the start, frame), with a virtual clock and a fixed sync
    /// time: a group takes its first frame (waiting for it if none is
    /// queued), every frame already queued, then the hold the lane applies
    /// through [`TransitionHold::group_deadline`], [`hold_for_command`] and
    /// [`admission`], and syncs.
    fn simulate(schedule: &[(Duration, Frame)], sync: Duration) -> Vec<Synced> {
        let start = Instant::now();
        let clock = Cell::new(Duration::ZERO);
        let mut queue = schedule.iter().copied().collect::<VecDeque<_>>();
        let mut hold = TransitionHold::default();
        let mut groups = Vec::new();
        while let Some(first) = queue.pop_front() {
            clock.set(clock.get().max(first.0));
            let mut frames = vec![first];
            while queue.front().is_some_and(|next| next.0 <= clock.get()) {
                frames.extend(queue.pop_front());
            }
            let gathered = clock.get();
            let deadline = hold.group_deadline(
                frames.iter().map(|(_, frame)| *frame == Frame::Transition),
                false,
                start + clock.get(),
            );
            if let Some(deadline) = deadline {
                hold_for_command(
                    deadline,
                    || start + clock.get(),
                    |remaining| match queue.front() {
                        Some(next) if next.0 <= clock.get() + remaining => {
                            clock.set(clock.get().max(next.0));
                            Ok(queue.pop_front().expect("a queued frame"))
                        }
                        _ => {
                            clock.set(clock.get() + remaining);
                            Err(mpsc::RecvTimeoutError::Timeout)
                        }
                    },
                    |frame| {
                        frames.push(frame);
                        admission(frame.1 == Frame::Transition)
                    },
                );
            }
            let sync_began = clock.get();
            clock.set(sync_began + sync);
            if frames.iter().any(|(_, frame)| *frame == Frame::Command) {
                hold.note_command(start + clock.get());
            }
            groups.push(Synced {
                frames,
                gathered,
                sync_began,
            });
        }
        groups
    }

    /// The hold decision over an explicit schedule: an ordered writer
    /// commits every 1.5 ms, each answered after a 1 ms sync, beside
    /// transition frames arriving alone, between commands, together with
    /// them and in bursts. No command's sync ever begins later than its
    /// arrival or its group's gathering, whichever is later (a command is
    /// never held); a group of transition frames alone is held at most
    /// `TRANSITION_HOLD`; and a command arriving during a hold ends it, its
    /// sync beginning at its arrival.
    #[test]
    fn a_command_is_never_held_and_a_transition_group_is_held_at_most_the_bound() {
        let ms = |tenths: u64| Duration::from_micros(tenths * 100);
        let mut schedule = Vec::new();
        for writer in 0..40_u64 {
            schedule.push((ms(15 * writer), Frame::Command));
        }
        for (at, frame) in [
            (ms(3), Frame::Transition),
            (ms(31), Frame::Transition),
            (ms(45), Frame::Transition),
            (ms(46), Frame::Transition),
            (ms(47), Frame::Transition),
            (ms(150), Frame::Transition),
            (ms(400), Frame::Transition),
            (ms(700), Frame::Transition),
            (ms(701), Frame::Transition),
        ] {
            schedule.push((at, frame));
        }
        schedule.sort_by_key(|(at, frame)| (*at, *frame == Frame::Transition));
        let groups = simulate(&schedule, ms(10));
        let mut held = 0;
        let mut ended_by_a_command = 0;
        for group in &groups {
            let has_command = group
                .frames
                .iter()
                .any(|(_, frame)| *frame == Frame::Command);
            let gathered_with_command = group
                .frames
                .iter()
                .any(|(at, frame)| *frame == Frame::Command && *at <= group.gathered);
            for (arrived, frame) in &group.frames {
                if *frame == Frame::Command {
                    assert_eq!(
                        group.sync_began,
                        group.gathered.max(*arrived),
                        "a command waited behind a hold: {group:?}"
                    );
                }
            }
            let hold = group.sync_began - group.gathered;
            assert!(hold <= TRANSITION_HOLD, "held past the bound: {group:?}");
            if gathered_with_command {
                assert_eq!(hold, Duration::ZERO, "a group with a command was held");
            }
            if hold > Duration::ZERO {
                held += 1;
                if has_command {
                    ended_by_a_command += 1;
                    let last = group.frames.last().expect("a frame");
                    assert_eq!(last.1, Frame::Command, "the command ends the hold");
                    assert_eq!(group.sync_began, last.0);
                }
            }
        }
        assert!(held > 0, "the schedule exercised the hold: {groups:?}");
        assert!(ended_by_a_command > 0, "a command ended a hold: {groups:?}");
        assert_eq!(
            groups.iter().map(|group| group.frames.len()).sum::<usize>(),
            schedule.len()
        );
    }

    /// With no ordered writer active the transition frames sync at once,
    /// and a group holding a command or followed by a deferred frame is
    /// never held even when a writer is active.
    #[test]
    fn only_a_transition_group_alone_after_recent_command_activity_is_held() {
        let start = Instant::now();
        let mut hold = TransitionHold::default();
        assert_eq!(hold.group_deadline([true, true], false, start), None);
        hold.note_command(start);
        assert_eq!(
            hold.group_deadline([true, true], false, start),
            Some(start + TRANSITION_HOLD)
        );
        assert_eq!(hold.group_deadline([true, false], false, start), None);
        assert_eq!(hold.group_deadline([false], false, start), None);
        assert_eq!(hold.group_deadline([true], true, start), None);
        assert_eq!(admission(false), Admitted::SyncNow);
        assert_eq!(admission(true), Admitted::Transition);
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
