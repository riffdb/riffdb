//! Fixture-only schedule point between a projection validation's recovery
//! checkpoint read and the replay scan that follows it, and observation of how
//! each validation attempt ended; normal builds contain no probe or hook.

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use riffdb_storage_redb::OnlineRetentionStep;
use riffdb_types::CommitSequence;

use crate::storage::SharedRedbOperationalPorts;

/// One completed recovery checkpoint read by the projection worker, observed
/// on the worker thread before the read's result is returned to validation.
pub struct ProjectionCheckpointRead<'a> {
    ordinal: u64,
    checkpoint: Option<CommitSequence>,
    storage: &'a SharedRedbOperationalPorts,
}

/// What one fixture-requested online retention step did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectionProbeRetentionStep {
    /// The watermark advanced to `through`, removing `sequences` sequences.
    Advanced {
        /// Inclusive new watermark.
        through: u64,
        /// Sequences the step removed.
        sequences: u64,
    },
    /// The step pruned nothing, for this closed reason.
    Held(String),
    /// The step refused with a storage error.
    Refused,
}

impl ProjectionCheckpointRead<'_> {
    /// One-based ordinal of this read within the process.
    #[must_use]
    pub const fn ordinal(&self) -> u64 {
        self.ordinal
    }

    /// Frontier of the checkpoint the read returned, if it returned one.
    #[must_use]
    pub fn checkpoint_frontier(&self) -> Option<u64> {
        self.checkpoint.map(CommitSequence::get)
    }

    /// Runs one real online retention step on the daemon's own store, through
    /// the same lane handle the retention worker uses, before validation
    /// continues from the checkpoint it has just read.
    #[must_use]
    pub fn online_retention_step(
        &self,
        retain_sequences: NonZeroU64,
        max_sequences: NonZeroU64,
    ) -> ProjectionProbeRetentionStep {
        let step = self
            .storage
            .online_retention_lane()
            .and_then(|lane| lane.step_timed(retain_sequences, max_sequences, true));
        match step {
            Ok((OnlineRetentionStep::Advanced { through, sequences }, _)) => {
                ProjectionProbeRetentionStep::Advanced { through, sequences }
            }
            Ok((OnlineRetentionStep::Held(hold), _)) => {
                ProjectionProbeRetentionStep::Held(format!("{hold:?}"))
            }
            Err(_) => ProjectionProbeRetentionStep::Refused,
        }
    }
}

type Probe = dyn Fn(&ProjectionCheckpointRead<'_>) + Send + Sync;
static PROBE: OnceLock<Box<Probe>> = OnceLock::new();

/// Installs one process fixture observer before starting the daemon.
pub fn install_projection_checkpoint_read_probe(
    probe: impl Fn(&ProjectionCheckpointRead<'_>) + Send + Sync + 'static,
) -> bool {
    PROBE.set(Box::new(probe)).is_ok()
}

/// How the projection worker's validation of one projection ended in a pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProjectionValidationEvent {
    /// Validation settled: every retained generation validated clean, or the
    /// projection is Invalid and has nothing left to validate. The worker
    /// does not validate this projection again unless it degrades.
    Validated,
    /// Replay history was pruned and no recovery checkpoint covered it; the
    /// projection goes on applying forward and is validated on a later pass.
    Deferred,
}

type ValidationProbe = dyn Fn(ProjectionValidationEvent) + Send + Sync;
static VALIDATION_PROBE: OnceLock<Box<ValidationProbe>> = OnceLock::new();

/// Installs one process fixture observer of validation results before
/// starting the daemon.
pub fn install_projection_validation_probe(
    probe: impl Fn(ProjectionValidationEvent) + Send + Sync + 'static,
) -> bool {
    VALIDATION_PROBE.set(Box::new(probe)).is_ok()
}

pub(crate) fn observe_validation(event: ProjectionValidationEvent) {
    if let Some(probe) = VALIDATION_PROBE.get() {
        probe(event);
    }
}

pub(crate) type CheckpointReadObserver = Arc<dyn Fn(Option<CommitSequence>) + Send + Sync>;

/// The observer one projection worker carries, or none when no fixture
/// installed a probe.
pub(crate) fn observer_for(storage: SharedRedbOperationalPorts) -> Option<CheckpointReadObserver> {
    let probe = PROBE.get()?;
    let ordinal = AtomicU64::new(0);
    Some(Arc::new(move |checkpoint| {
        probe(&ProjectionCheckpointRead {
            ordinal: ordinal.fetch_add(1, Ordering::AcqRel) + 1,
            checkpoint,
            storage: &storage,
        });
    }))
}
