//! Fixture-only schedule and fault points for durable saga step execution;
//! normal builds contain no probe or hook.
//!
//! A process-level proof installs one observer before starting the daemon. The
//! observer may block at a point to hold a saga step in flight, or answer with
//! a closed fault action. Every action other than [`SagaStepProbeAction::Continue`]
//! is honoured only at the point that documents it and ignored elsewhere.

use std::sync::OnceLock;

use riffdb_types::{PendingStepInvocationV1, SagaId, SagaStepDirectionV1};

/// Closed deterministic points in saga step execution (`ADR-0334`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaStepTestPoint {
    /// The executor holds the saga and its persisted pending invocation and is
    /// about to execute or resolve it. Blocking here holds the step in flight
    /// inside the executor's pass. Honours [`SagaStepProbeAction::DeferStep`].
    BeforeStepExecution,
    /// A freshly prepared forward step command committed and `AdvanceSagaStep`
    /// has not been written. Honours
    /// [`SagaStepProbeAction::RecordBlockedAuthority`].
    ForwardStepCommitted,
    /// The durable outcome of a pending invocation is about to be looked up.
    /// Honours [`SagaStepProbeAction::OutcomeLookupUnavailable`].
    OutcomeLookup,
    /// A freshly prepared step command, fully authorized and carrying its saga
    /// step fence, is about to be handed to the commit coordinator. Honours
    /// [`SagaStepProbeAction::DetachSubmission`].
    StepCommandPrepared,
    /// A detached step command is about to be submitted. Blocking here holds
    /// it unsubmitted: a command its executor no longer waits for and that
    /// has left no durable trace.
    DetachedStepCommandRelease,
    /// A step command's result reached its submitter. The event carries the
    /// result class; the action is ignored.
    StepCommandCompleted,
    /// `cancel_saga` read a `BlockedAuthority` saga with a pending forward
    /// step and is about to issue the atomic drop. Blocking here holds cancel
    /// between its read and its drop. Honours
    /// [`SagaStepProbeAction::DropUnavailable`].
    BlockedStepDrop,
    /// A compensating step command committed and `AdvanceSagaStep` has not
    /// been written. The action is ignored; a fixture may end the process
    /// here to cut between the commit and the ledger advance.
    CompensatingStepCommitted,
    /// `AbandonSaga`'s fenced transition is durable and its terminal audit
    /// row has not been appended. Saga-level: the step fields are zero and
    /// `Forward`. The action is ignored; a fixture may end the process here.
    AbandonApplied,
}

/// What the fixture observer asks the executor to do at a point.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaStepProbeAction {
    /// Proceed exactly as a normal build does.
    Continue,
    /// Report the outcome read as not admitted, the fault a saturated or
    /// stopped authoritative read port produces.
    OutcomeLookupUnavailable,
    /// Record the saga `BlockedAuthority` with the committed invocation still
    /// pending: the durable state a superseding executor leaves when it is
    /// denied while the superseded executor's command is still committing.
    RecordBlockedAuthority,
    /// Report the atomic drop as not completed, the fault unavailable saga
    /// storage produces. Nothing is written.
    DropUnavailable,
    /// Hand the prepared command to a detached submitter, which submits it
    /// once [`SagaStepTestPoint::DetachedStepCommandRelease`] returns, and
    /// record the saga `BlockedAuthority` with the invocation still pending.
    /// This is the durable state two executors sharing one fencing token
    /// leave when one is denied while the other's command is still queued.
    DetachSubmission,
    /// End the executor's pass before the step executes, writing nothing: the
    /// prepared invocation stays pending and the saga stays claimed until its
    /// lease expires, as when an executor stops between two steps. The pass,
    /// and any writer turn around it, ends; a later claim drives the step.
    DeferStep,
}

/// Result class of one submitted step command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaStepCommandOutcome {
    /// The command committed, or replayed a committed outcome.
    Committed,
    /// The writer refused the command because the saga no longer carries the
    /// fence it was submitted under (`ADR-0378`).
    Superseded,
    /// Any other result.
    Other,
}

/// One observed point of one saga step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SagaStepProbeEvent {
    /// Which point was reached.
    pub point: SagaStepTestPoint,
    /// The saga instance being executed.
    pub saga_id: SagaId,
    /// Index of the step in the compiled saga plan.
    pub step_index: u16,
    /// Whether the invocation is the forward or the compensating command.
    pub direction: SagaStepDirectionV1,
    /// Set only at [`SagaStepTestPoint::StepCommandCompleted`].
    pub command_outcome: Option<SagaStepCommandOutcome>,
}

type Probe = dyn Fn(&SagaStepProbeEvent) -> SagaStepProbeAction + Send + Sync;
static PROBE: OnceLock<Box<Probe>> = OnceLock::new();

/// Installs one process fixture observer before starting the daemon.
pub fn install_saga_step_probe(
    probe: impl Fn(&SagaStepProbeEvent) -> SagaStepProbeAction + Send + Sync + 'static,
) -> bool {
    PROBE.set(Box::new(probe)).is_ok()
}

pub(crate) fn observe(
    point: SagaStepTestPoint,
    saga_id: SagaId,
    invocation: &PendingStepInvocationV1,
) -> SagaStepProbeAction {
    PROBE.get().map_or(SagaStepProbeAction::Continue, |probe| {
        probe(&SagaStepProbeEvent {
            point,
            saga_id,
            step_index: invocation.step_index(),
            direction: invocation.direction(),
            command_outcome: None,
        })
    })
}

/// Observes a saga-level point that names no step.
pub(crate) fn observe_saga(point: SagaStepTestPoint, saga_id: SagaId) {
    if let Some(probe) = PROBE.get() {
        probe(&SagaStepProbeEvent {
            point,
            saga_id,
            step_index: 0,
            direction: SagaStepDirectionV1::Forward,
            command_outcome: None,
        });
    }
}

pub(crate) fn observe_completion(
    saga_id: SagaId,
    invocation: &PendingStepInvocationV1,
    outcome: SagaStepCommandOutcome,
) {
    if let Some(probe) = PROBE.get() {
        probe(&SagaStepProbeEvent {
            point: SagaStepTestPoint::StepCommandCompleted,
            saga_id,
            step_index: invocation.step_index(),
            direction: invocation.direction(),
            command_outcome: Some(outcome),
        });
    }
}
