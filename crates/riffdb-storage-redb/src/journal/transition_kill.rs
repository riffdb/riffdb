//! Process kill points for journaled outbox and event-consumer transitions
//! (`ADR-0418` Checks). Each is armed by
//! `RIFFDB_TEST_JOURNALED_TRANSITION_KILL=<transition>:<step>` and, before
//! aborting, writes that same text to the file `RIFFDB_TEST_KILL_MARKER`
//! names. Without `test-fixtures` every function here does nothing.

/// One journaled transition, as its kill points name it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TransitionLabel {
    /// An outbox claim or claim group.
    Claim,
    /// An outbox lease renewal.
    Renew,
    /// An outbox success or success group.
    Success,
    /// One frame of a success group and the next page's claim group
    /// (`ADR-0418` Amendment 2).
    SuccessAndClaim,
    /// An outbox retry.
    Retry,
    /// An outbox dead letter.
    DeadLetter,
    /// A consumer lease hand-out.
    Lease,
    /// A consumer acknowledgement or other resolution.
    Acknowledge,
    /// A consumer seek, reset or other administrative transition.
    Seek,
}

impl TransitionLabel {
    #[cfg(feature = "test-fixtures")]
    const fn name(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Renew => "renew",
            Self::Success => "success",
            Self::SuccessAndClaim => "success_and_claim",
            Self::Retry => "retry",
            Self::DeadLetter => "dead_letter",
            Self::Lease => "lease",
            Self::Acknowledge => "acknowledge",
            Self::Seek => "seek",
        }
    }
}

/// Where a transition is when its armed kill point fires.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TransitionKillStep {
    /// The frame is staged and encoded; nothing is appended.
    AfterStaging,
    /// The frame is handed to the journal lane, not yet group-synced.
    AfterLaneAppend,
    /// The frame is durable; its successor is not yet published.
    AfterGroupSync,
    /// The transition returned to its caller.
    AfterReturn,
    /// A checkpoint covering the frame staged it in redb, uncommitted.
    DuringCheckpointCommit,
    /// A checkpoint covering the frame committed.
    AfterCheckpointCommit,
}

impl TransitionKillStep {
    #[cfg(feature = "test-fixtures")]
    const fn name(self) -> &'static str {
        match self {
            Self::AfterStaging => "after_staging",
            Self::AfterLaneAppend => "after_lane_append",
            Self::AfterGroupSync => "after_group_sync",
            Self::AfterReturn => "after_return",
            Self::DuringCheckpointCommit => "during_checkpoint_commit",
            Self::AfterCheckpointCommit => "after_checkpoint_commit",
        }
    }
}

#[cfg(feature = "test-fixtures")]
fn armed() -> Option<&'static str> {
    static ARMED: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    ARMED
        .get_or_init(|| std::env::var("RIFFDB_TEST_JOURNALED_TRANSITION_KILL").ok())
        .as_deref()
}

/// Frame hashes of transitions whose armed label reached the lane, so a
/// checkpoint step fires only for a checkpoint that covers one of them.
#[cfg(feature = "test-fixtures")]
static ARMED_FRAMES: std::sync::Mutex<Vec<[u8; 32]>> = std::sync::Mutex::new(Vec::new());

#[cfg(feature = "test-fixtures")]
fn kill(point: &str) -> ! {
    if let Some(marker) = std::env::var_os("RIFFDB_TEST_KILL_MARKER") {
        let _ = std::fs::write(marker, point);
    }
    crate::hooks::abort_without_core_dump()
}

#[cfg(feature = "test-fixtures")]
fn armed_for(label: TransitionLabel) -> Option<&'static str> {
    let armed = armed()?;
    let (transition, step) = armed.split_once(':')?;
    (transition == label.name()).then_some(step)
}

/// Notes that a transition labelled `label` appended the frame hashing to
/// `frame_hash`, so a checkpoint covering it reaches the checkpoint steps.
pub(crate) fn note_appended(label: TransitionLabel, frame_hash: [u8; 32]) {
    #[cfg(feature = "test-fixtures")]
    if armed_for(label).is_some()
        && let Ok(mut frames) = ARMED_FRAMES.lock()
    {
        frames.push(frame_hash);
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = (label, frame_hash);
}

/// Reaches `step` of a transition labelled `label`, aborting if that point
/// is armed.
pub(crate) fn reach(label: TransitionLabel, step: TransitionKillStep) {
    #[cfg(feature = "test-fixtures")]
    if armed_for(label).is_some_and(|armed_step| armed_step == step.name()) {
        kill(&format!("{}:{}", label.name(), step.name()));
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = (label, step);
}

/// Reaches a checkpoint step for a batch of `frames`, aborting if the armed
/// step is this one and the batch covers an armed transition's frame.
pub(crate) fn reach_checkpoint(step: TransitionKillStep, frames: impl Iterator<Item = [u8; 32]>) {
    #[cfg(feature = "test-fixtures")]
    {
        let Some(armed) = armed() else {
            return;
        };
        let Some((_, armed_step)) = armed.split_once(':') else {
            return;
        };
        if armed_step != step.name() {
            return;
        }
        let covered = ARMED_FRAMES
            .lock()
            .is_ok_and(|armed_frames| frames.into_iter().any(|hash| armed_frames.contains(&hash)));
        if covered {
            kill(armed);
        }
    }
    #[cfg(not(feature = "test-fixtures"))]
    {
        let _ = step;
        drop(frames);
    }
}
