//! Writes that wait for checkpoint headroom, in coordinator order
//! (`ADR-0420` decision 8).
//!
//! The sole writer waits for headroom before it runs a write, off the storage
//! mutation lease, and keeps running units in formation order: nothing is set
//! aside and nothing overtakes the waiting unit. While no headroom exists no
//! write can commit anyway. The waiting unit's members are each refused at
//! their own deadline or request cancellation, and the rest keep waiting in
//! their order.
//!
//! Every other wait a write on the writer's thread makes for an in-flight
//! checkpoint (a direct audit's own begin, a control-plane write's, even
//! under the lease) reports through the same observer, which the writer
//! installs on its thread. While the writer waits, the intake keeps reading
//! messages. It refuses each queued, not yet started, unit whose own request
//! deadline passes or whose request is cancelled, removing it without
//! reordering the rest; a queued unit no request bounds stays queued. A
//! graceful shutdown keeps waiting and drains in order; a fence or stop ends
//! the writer's wait at once, and the intake then answers every queued unit.

use super::*;

/// How often the intake looks for a queued request's cancellation while the
/// writer waits for headroom.
pub(super) const QUEUED_CANCELLATION_SLICE: Duration = Duration::from_millis(20);

/// The sole writer's wait for headroom, shared by the writer, storage and
/// the intake.
pub(super) struct HeadroomWait {
    lifecycle: Arc<AtomicU8>,
    /// The writer is waiting for an in-flight checkpoint.
    waiting: std::sync::atomic::AtomicBool,
    /// Wakes the intake when the writer starts waiting.
    started: tokio::sync::Notify,
}

impl HeadroomWait {
    pub(super) fn new(lifecycle: Arc<AtomicU8>) -> Self {
        Self {
            lifecycle,
            waiting: std::sync::atomic::AtomicBool::new(false),
            started: tokio::sync::Notify::new(),
        }
    }

    /// Whether the writer waits for headroom now.
    pub(super) fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::Acquire)
    }

    /// Resolves once the writer has started a wait since the last call.
    pub(super) async fn started(&self) {
        self.started.notified().await;
    }
}

impl riffdb_storage_api::WriteAdmissionObserver for HeadroomWait {
    fn waiting(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::Release);
        if waiting {
            self.started.notify_one();
        }
    }

    /// A fence or stop ends every wait at once. A graceful shutdown
    /// (`Draining`) does not: each waiting unit stays bounded by its own
    /// deadline, and the coordinator drains in order.
    fn ended(&self) -> bool {
        wait_ended(lifecycle_state(&self.lifecycle))
    }
}

/// Whether the coordinator's lifecycle ends every wait for headroom at once.
pub(super) const fn wait_ended(state: CoordinatorLifecycleState) -> bool {
    matches!(
        state,
        CoordinatorLifecycleState::Fenced | CoordinatorLifecycleState::Stopped
    )
}

/// How a unit reaches storage, if it writes through a path that may wait
/// for headroom. A control-plane write commits directly, so it waits off the
/// lease while a checkpoint is in flight, as a direct audit does.
pub(super) fn admission_lane(unit: &WorkUnit) -> Option<riffdb_storage_api::WriteAdmissionLane> {
    use riffdb_storage_api::WriteAdmissionLane::{Direct, Journaled};
    match unit {
        WorkUnit::CommandGroup(_) | WorkUnit::Single(CoordinatorMessage::Command { .. }) => {
            Some(Journaled)
        }
        WorkUnit::AuditGroup(group) => Some(match group.as_slice() {
            [(AdministrationAuditSubmission::FusedPair { .. }, _)] => Direct,
            _ => Journaled,
        }),
        WorkUnit::Single(
            CoordinatorMessage::AdministrationAudit { .. }
            | CoordinatorMessage::CatalogDeployment { .. }
            | CoordinatorMessage::QueryModuleDeployment { .. }
            | CoordinatorMessage::ReactiveModulePublication { .. }
            | CoordinatorMessage::CapabilityCreate { .. }
            | CoordinatorMessage::CapabilityRevoke { .. }
            | CoordinatorMessage::CapabilityBootstrap { .. }
            | CoordinatorMessage::CapabilityBootstrapTerminal { .. },
        ) => Some(Direct),
        WorkUnit::Single(_) | WorkUnit::Shutdown => None,
    }
}

/// One audit input's wait: its request's deadline, or the compiled bound
/// for unrequested writes from `since` when no request bounds it.
fn audit_input_wait(
    input: &dyn AdministrationAuditInputView,
    since: Instant,
) -> riffdb_storage_api::WriteAdmissionWait {
    match input.admission_deadline() {
        Some(deadline) => riffdb_storage_api::WriteAdmissionWait::until(deadline.0),
        None => riffdb_storage_api::WriteAdmissionWait::until(
            since
                .checked_add(riffdb_storage_api::UNREQUESTED_WRITE_ADMISSION_WAIT)
                .and_then(|end| end.checked_add(riffdb_storage_api::WRITE_ADMISSION_REFUSAL_LEAD))
                .unwrap_or(since),
        ),
    }
}

/// An audit submission's wait: its earliest input's.
fn audit_wait(
    submission: &AdministrationAuditSubmission,
    since: Instant,
) -> riffdb_storage_api::WriteAdmissionWait {
    match submission {
        AdministrationAuditSubmission::Single(input) => audit_input_wait(input.as_ref(), since),
        AdministrationAuditSubmission::FusedPair { started, terminal } => {
            audit_input_wait(started.as_ref(), since)
                .earliest(audit_input_wait(terminal.as_ref(), since))
        }
    }
}

/// When a queued audit's own wait ends, if a request deadline bounds it.
/// An audit no request bounds is never refused while queued.
fn queued_audit_end(submission: &AdministrationAuditSubmission) -> Option<Instant> {
    let end = |input: &dyn AdministrationAuditInputView| {
        input
            .admission_deadline()
            .map(|deadline| riffdb_storage_api::WriteAdmissionWait::until(deadline.0).ends_at())
    };
    match submission {
        AdministrationAuditSubmission::Single(input) => end(input.as_ref()),
        AdministrationAuditSubmission::FusedPair { started, terminal } => {
            match (end(started.as_ref()), end(terminal.as_ref())) {
                (Some(first), Some(second)) => Some(first.min(second)),
                (first, second) => first.or(second),
            }
        }
    }
}

/// The wait of every member of `unit`: until its earliest member's end; any
/// member's cancellation ends it.
pub(super) fn unit_wait(unit: &WorkUnit, since: Instant) -> riffdb_storage_api::WriteAdmissionWait {
    let waits: Vec<riffdb_storage_api::WriteAdmissionWait> = match unit {
        WorkUnit::CommandGroup(group) => group
            .iter()
            .map(|(preparation, ..)| preparation.write_admission_wait())
            .collect(),
        WorkUnit::Single(CoordinatorMessage::Command { preparation, .. }) => {
            vec![preparation.write_admission_wait()]
        }
        WorkUnit::AuditGroup(group) => group
            .iter()
            .map(|(submission, _)| audit_wait(submission, since))
            .collect(),
        WorkUnit::Single(CoordinatorMessage::AdministrationAudit { submission, .. }) => {
            vec![audit_wait(submission, since)]
        }
        WorkUnit::Single(_) | WorkUnit::Shutdown => Vec::new(),
    };
    waits
        .into_iter()
        .reduce(riffdb_storage_api::WriteAdmissionWait::earliest)
        .unwrap_or_else(riffdb_storage_api::WriteAdmissionWait::unrequested)
}

/// Whether `error` is the refusal of a wait for headroom that ended.
pub(super) fn is_headroom_refusal(error: &StorageError) -> bool {
    error.capacity_refusal() == Some(riffdb_storage_api::StorageCapacityRefusal::OverlayCeiling)
}

fn audit_capacity_refusal() -> AdministrationAuditExecutionError {
    AdministrationAuditExecutionError::Storage(StorageError::capacity_refused(
        riffdb_storage_api::StorageCapacityRefusal::OverlayCeiling,
    ))
}

/// The refusal of a command whose own wait is over at `now`: its request
/// was cancelled, or its deadline passed. `None` keeps it waiting. A dropped
/// receipt is not a cancellation: accepted work stays accepted.
fn command_refusal(
    preparation: &CommandExecutionPreparation,
    now: Instant,
) -> Option<CommandExecutionError> {
    CommandExecutionError::lapsed_awaiting_headroom(&preparation.write_admission_wait(), now)
}

/// Refuses the members of `unit` whose own wait is over at `now` and
/// returns the rest, in their order, with whether any was refused. A
/// member's refusal never depends on a peer's deadline or cancellation.
pub(super) fn refuse_lapsed_members(
    unit: WorkUnit,
    since: Instant,
    now: Instant,
) -> (Option<WorkUnit>, bool) {
    let mut refused = false;
    let rest = match unit {
        WorkUnit::CommandGroup(group) => {
            let waiting = group
                .into_iter()
                .filter_map(|item| match command_refusal(&item.0, now) {
                    Some(refusal) => {
                        refused = true;
                        let _receiver_may_be_dropped = item.4.send(Err(refusal));
                        None
                    }
                    None => Some(item),
                })
                .collect::<Vec<_>>();
            (!waiting.is_empty()).then_some(WorkUnit::CommandGroup(waiting))
        }
        WorkUnit::AuditGroup(group) => {
            let waiting = group
                .into_iter()
                .filter_map(|(submission, completion)| {
                    if now >= audit_wait(&submission, since).ends_at() {
                        refused = true;
                        let _receiver_may_be_dropped =
                            completion.send(Err(audit_capacity_refusal()));
                        None
                    } else {
                        Some((submission, completion))
                    }
                })
                .collect::<Vec<_>>();
            (!waiting.is_empty()).then_some(WorkUnit::AuditGroup(waiting))
        }
        WorkUnit::Single(message) => match refuse_lapsed_message(message, now, Some(since)) {
            Some(message) => Some(WorkUnit::Single(message)),
            None => {
                refused = true;
                None
            }
        },
        WorkUnit::Shutdown => Some(WorkUnit::Shutdown),
    };
    (rest, refused)
}

/// Refuses `message` when a request bounds it and its own wait is over at
/// `now`; otherwise returns it. A queued audit no request bounds (`since` is
/// `None`), and every message without a request deadline or cancellation,
/// is never refused here.
fn refuse_lapsed_message(
    message: CoordinatorMessage,
    now: Instant,
    since: Option<Instant>,
) -> Option<CoordinatorMessage> {
    match message {
        CoordinatorMessage::Command {
            preparation,
            command_id,
            ingress,
            enqueued_at,
            completion,
            _retained_byte_permit,
        } => match command_refusal(&preparation, now) {
            Some(refusal) => {
                let _receiver_may_be_dropped = completion.send(Err(refusal));
                None
            }
            None => Some(CoordinatorMessage::Command {
                preparation,
                command_id,
                ingress,
                enqueued_at,
                completion,
                _retained_byte_permit,
            }),
        },
        CoordinatorMessage::AdministrationAudit {
            submission,
            completion,
        } => {
            let end = match since {
                Some(since) => Some(audit_wait(&submission, since).ends_at()),
                None => queued_audit_end(&submission),
            };
            if end.is_some_and(|end| now >= end) {
                let _receiver_may_be_dropped = completion.send(Err(audit_capacity_refusal()));
                None
            } else {
                Some(CoordinatorMessage::AdministrationAudit {
                    submission,
                    completion,
                })
            }
        }
        CoordinatorMessage::ReadOnlyCommand {
            preparation,
            command_id,
            ingress,
            enqueued_at,
            completion,
            _retained_byte_permit,
        } => match CommandExecutionError::lapsed_awaiting_headroom(&preparation.queued_wait(), now)
        {
            Some(refusal) => {
                let _receiver_may_be_dropped = completion.send(Err(refusal));
                None
            }
            None => Some(CoordinatorMessage::ReadOnlyCommand {
                preparation,
                command_id,
                ingress,
                enqueued_at,
                completion,
                _retained_byte_permit,
            }),
        },
        other => Some(other),
    }
}

/// While the writer waits for headroom: refuses every queued unit a request
/// bounds whose own wait is over at `now`, keeping the rest of `pending` in
/// its order, and returns when the next such unit's wait may end, if any is
/// queued.
pub(super) fn expire_queued(
    pending: &mut VecDeque<CoordinatorMessage>,
    now: Instant,
) -> Option<Instant> {
    let mut next: Option<Instant> = None;
    let mut cancellable = false;
    for message in std::mem::take(pending) {
        let Some(message) = refuse_lapsed_message(message, now, None) else {
            continue;
        };
        let end = match &message {
            CoordinatorMessage::Command { preparation, .. } => {
                cancellable = true;
                Some(preparation.write_admission_wait().ends_at())
            }
            CoordinatorMessage::ReadOnlyCommand { preparation, .. } => {
                cancellable = true;
                Some(preparation.queued_wait().ends_at())
            }
            CoordinatorMessage::AdministrationAudit { submission, .. } => {
                queued_audit_end(submission)
            }
            _ => None,
        };
        if let Some(end) = end {
            next = Some(next.map_or(end, |next| next.min(end)));
        }
        pending.push_back(message);
    }
    if cancellable {
        let slice = now.checked_add(QUEUED_CANCELLATION_SLICE).unwrap_or(now);
        next = Some(next.map_or(slice, |next| next.min(slice)));
    }
    next
}

impl CommandWriter {
    /// Waits, off the storage lease, until the unit's write would find
    /// headroom. Each member whose own wait ends first is refused, the rest
    /// keep waiting in their order; `None` when no member is left to run. A
    /// wait a fence or stop ends refuses the unit as the lifecycle requires,
    /// and the intake then answers every queued unit. A graceful shutdown
    /// keeps the wait: the unit is still bounded by its members' own waits.
    pub(super) fn await_unit_headroom(&mut self, unit: WorkUnit) -> Option<WorkUnit> {
        let Some(lane) = admission_lane(&unit) else {
            return Some(unit);
        };
        let since = Instant::now();
        let mut unit = unit;
        loop {
            let mut wait = unit_wait(&unit, since);
            if let Some(observer) = self.lifecycle.write_admission_observer() {
                wait = wait.observed_by(observer);
            }
            match self.operations.await_write_headroom(lane, &wait) {
                Err(error) if is_headroom_refusal(&error) => {
                    if wait_ended(lifecycle_state(&self.lifecycle.lifecycle)) {
                        reject_work_unit(unit, &self.lifecycle);
                        return None;
                    }
                    match refuse_lapsed_members(unit, since, Instant::now()) {
                        (None, _) => return None,
                        // No member's own wait is over: the refusal is the
                        // write's own, which its begin reports with its cause.
                        (Some(rest), false) => return Some(rest),
                        (Some(rest), true) => unit = rest,
                    }
                }
                // Headroom, or a failure the write's own begin reports.
                Ok(()) | Err(_) => return Some(unit),
            }
        }
    }
}
