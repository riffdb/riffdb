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
    /// about to execute or resolve it. Blocking here holds the step in flight.
    BeforeStepExecution,
    /// A freshly prepared forward step command committed and `AdvanceSagaStep`
    /// has not been written. Honours
    /// [`SagaStepProbeAction::RecordBlockedAuthority`].
    ForwardStepCommitted,
    /// The durable outcome of a pending invocation is about to be looked up.
    /// Honours [`SagaStepProbeAction::OutcomeLookupUnavailable`].
    OutcomeLookup,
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
        })
    })
}
