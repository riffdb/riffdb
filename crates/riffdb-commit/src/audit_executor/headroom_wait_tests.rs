//! Deterministic schedules of the sole writer's wait for checkpoint headroom
//! against its intake (`ADR-0420` decision 8).
//!
//! A test-owned gate stands in for storage's headroom: the writer's wait
//! blocks on it, reports itself to the intake exactly as storage does, and
//! ends only when the test grants headroom, the waiting unit's own wait is
//! over, or the coordinator's lifecycle ends it. The test orders every step
//! by an observed event (a wait started, a receipt answered), never by a
//! sleep, and checks every schedule for the same invariants: each unit is
//! answered exactly once, a refused unit never runs, and what runs runs in
//! submission order.
// req: TXN-042, REC-001

use std::sync::mpsc as std_mpsc;
use std::sync::{Condvar, Mutex};

use super::form_next_unit_tests::command_preparation_until;
use super::*;
use crate::ControlPlaneExecutionErrorKind;
use crate::command_preparation::CommandExecutionPreparation;

/// Bounds every observed event; reaching it fails the test, it never orders it.
const EVENT_BOUND: Duration = Duration::from_secs(30);
/// How often a blocked fake wait looks at its own end, as storage looks at a
/// cancellable wait's every 20 ms.
const FAKE_WAIT_SLICE: Duration = Duration::from_millis(2);

/// What the fake writer ran, in order: a command by its deadline, which
/// each test makes unique, or a replication maintenance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ran {
    Command(Instant),
    Maintenance,
}

#[derive(Default)]
struct GateState {
    /// Headroom grants left: each admits one wait.
    grants: usize,
    /// Waits the writer has started for headroom.
    waits: usize,
    ran: Vec<Ran>,
}

/// Storage's headroom, as the test grants it.
#[derive(Default)]
struct HeadroomGate {
    state: Mutex<GateState>,
    changed: Condvar,
}

impl HeadroomGate {
    fn grant(&self, grants: usize) {
        self.state.lock().expect("gate").grants += grants;
        self.changed.notify_all();
    }

    /// Blocks until the writer has started `count` waits.
    fn await_waits(&self, count: usize) {
        let state = self.state.lock().expect("gate");
        let (state, timeout) = self
            .changed
            .wait_timeout_while(state, EVENT_BOUND, |state| state.waits < count)
            .expect("gate");
        assert!(
            !timeout.timed_out(),
            "the writer started {} of {count} waits",
            state.waits
        );
    }

    fn ran(&self) -> Vec<Ran> {
        self.state.lock().expect("gate").ran.clone()
    }

    fn record(&self, ran: Ran) {
        self.state.lock().expect("gate").ran.push(ran);
    }

    /// The writer's wait: admitted at once while a grant is left; otherwise
    /// reported to the intake and held until a grant, or until the wait is
    /// over, which is refused as storage refuses it.
    fn wait(&self, wait: &riffdb_storage_api::WriteAdmissionWait) -> Result<(), StorageError> {
        let mut state = self.state.lock().expect("gate");
        if state.grants > 0 {
            state.grants -= 1;
            return Ok(());
        }
        let _awaiting = wait.awaiting();
        state.waits += 1;
        self.changed.notify_all();
        loop {
            if state.grants > 0 {
                state.grants -= 1;
                return Ok(());
            }
            if wait.is_over() {
                return Err(StorageError::capacity_refused(
                    riffdb_storage_api::StorageCapacityRefusal::OverlayCeiling,
                ));
            }
            state = self
                .changed
                .wait_timeout(state, FAKE_WAIT_SLICE)
                .expect("gate")
                .0;
        }
    }
}

struct HeadroomOperations {
    gate: Arc<HeadroomGate>,
}

/// The marker every run command and maintenance answers with: the run log,
/// not the answer, is what the tests read.
fn ran_marker() -> CommandExecutionError {
    CommandExecutionError::storage_unavailable()
}

impl CoordinatorActorOperations for HeadroomOperations {
    fn await_write_headroom(
        &mut self,
        _lane: riffdb_storage_api::WriteAdmissionLane,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<(), StorageError> {
        self.gate.wait(wait)
    }

    fn append_audit(
        &mut self,
        _: &dyn AdministrationAuditInputView,
    ) -> Result<(), AdministrationAuditExecutionError> {
        Err(AdministrationAuditExecutionError::CoordinatorStopped)
    }

    fn drive_command(
        &mut self,
        preparation: CommandExecutionPreparation,
    ) -> LocalCommandFuture<'_> {
        self.gate
            .record(Ran::Command(preparation.write_admission_wait().ends_at()));
        Box::pin(async { Err(ran_marker()) })
    }

    fn inspect_idempotency(
        &mut self,
        _: PreparedCommandIdempotencyInspection,
    ) -> Result<InspectedCommandIdempotency, CommandIdempotencyInspectionError> {
        Err(CommandIdempotencyInspectionError::coordinator_stopped())
    }

    fn drive_read_only(
        &mut self,
        _: ReadOnlyExecutionPreparation,
    ) -> Result<ReadOnlyExecutionResult, CommandExecutionError> {
        Err(CommandExecutionError::coordinator_stopped())
    }

    fn deploy_catalog(
        &mut self,
        _: CatalogDeploymentPreparation,
    ) -> Result<CatalogDeploymentResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn deploy_query_module(
        &mut self,
        _: QueryModuleDeploymentPreparation,
    ) -> Result<QueryModuleDeploymentResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn publish_reactive_module(
        &mut self,
        _: ReactiveModulePublicationPreparation,
    ) -> Result<ReactiveModulePublicationExecutionResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn create_capability(
        &mut self,
        _: CapabilityCreatePreparation,
    ) -> Result<CapabilityCreateExecutionResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn fence_primary(
        &mut self,
        _: AuthorizedPrimaryFencePreparation,
    ) -> Result<PrimaryFenceExecutionResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn administer_replication(
        &mut self,
        _: AuthorizedReplicationAdministrationPreparation,
    ) -> Result<ReplicationAdministrationExecutionResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn maintain_replication(
        &mut self,
    ) -> Result<ReplicationRegistrationMaintenanceResultV1, ControlPlaneExecutionError> {
        self.gate.record(Ran::Maintenance);
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn revoke_capability(
        &mut self,
        _: CapabilityRevokePreparation,
    ) -> Result<CapabilityRevokeExecutionResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn bootstrap_capability(
        &mut self,
        _: CapabilityBootstrapPreparation,
    ) -> Result<CapabilityBootstrapExecutionResult, ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }

    fn append_bootstrap_terminal(
        &mut self,
        _: CapabilityBootstrapTerminalPreparation,
    ) -> Result<(), ControlPlaneExecutionError> {
        Err(ControlPlaneExecutionError::coordinator_stopped())
    }
}

fn block_on<Output>(future: impl Future<Output = Output>) -> Output {
    runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("test runtime")
        .block_on(future)
}

/// One submitted command: its run-log identity, its cancellation and its
/// answer.
struct Submitted {
    ran: Ran,
    cancel: crate::CommandCancellationHandle,
    receipt: CommandExecutionReceipt,
}

impl Submitted {
    /// The answer's kind; `None` for the fake's run marker.
    fn answer(self) -> Option<crate::CommandExecutionErrorKind> {
        let kind = block_on(async {
            tokio::time::timeout(EVENT_BOUND, self.receipt.completion())
                .await
                .expect("every unit is answered")
        })
        .expect_err("the fake answers every unit with an error")
        .kind();
        (kind != ran_marker().kind()).then_some(kind)
    }
}

const OVERLOAD: crate::CommandExecutionErrorKind =
    crate::CommandExecutionErrorKind::StorageCapacity(
        riffdb_storage_api::StorageCapacityRefusal::OverlayCeiling,
    );

struct Harness {
    running: Option<RunningCommandCoordinator>,
    gate: Arc<HeadroomGate>,
    base: Instant,
    next: u8,
}

impl Harness {
    fn new() -> Self {
        let gate = Arc::new(HeadroomGate::default());
        let operations_gate = Arc::clone(&gate);
        let running = RunningCommandCoordinator::spawn_with_operations(
            CoordinatorWorkloadCapacity::new(8).expect("capacity"),
            false,
            PrimaryAdmissionGate::new(),
            Arc::new(DiscardApplicationCommitNotifications),
            Arc::new(NoopCommitTelemetry),
            move |_| {
                Box::new(HeadroomOperations {
                    gate: operations_gate,
                })
            },
        )
        .expect("coordinator");
        Self {
            running: Some(running),
            gate,
            // Far enough that no wait in these schedules ends by its deadline
            // unless the test gives it a near one.
            base: Instant::now() + Duration::from_secs(600),
            next: 0,
        }
    }

    fn running(&self) -> &RunningCommandCoordinator {
        self.running.as_ref().expect("running")
    }

    /// Submits a command with its own unique deadline, `deadline` when
    /// given.
    fn submit(&mut self, deadline: Option<Instant>) -> Submitted {
        self.next += 1;
        let seed = self.next;
        let deadline =
            deadline.unwrap_or_else(|| self.base + Duration::from_millis(u64::from(seed)));
        let (preparation, cancel) =
            command_preparation_until(seed, &format!("headroom-{seed}"), seed, deadline);
        let ran = Ran::Command(preparation.write_admission_wait().ends_at());
        let executor = self.running().command_executor();
        let receipt = block_on(executor.reserve_capacity())
            .expect("capacity")
            .submit(preparation)
            .expect("accepted");
        Submitted {
            ran,
            cancel,
            receipt,
        }
    }

    fn submit_maintenance(&self) -> ReplicationRegistrationMaintenanceReceipt {
        let control = self.running().control_plane_executor();
        block_on(control.reserve_capacity())
            .expect("capacity")
            .submit_replication_maintenance()
            .expect("accepted")
    }

    /// Shuts the coordinator down; the writer's wait must end for the join
    /// to return.
    fn shutdown(&mut self) {
        let running = self.running.take().expect("running");
        let (joined_tx, joined) = std_mpsc::channel();
        thread::spawn(move || {
            let _ = joined_tx.send(running.shutdown());
        });
        joined
            .recv_timeout(EVENT_BOUND)
            .expect("shutdown ends the writer's wait promptly")
            .expect("clean shutdown");
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        // Ends any wait left open by a failed assertion.
        self.gate.grant(usize::MAX / 2);
        drop(self.running.take());
    }
}

fn maintenance_answered(
    receipt: ReplicationRegistrationMaintenanceReceipt,
) -> ControlPlaneExecutionErrorKind {
    block_on(async {
        tokio::time::timeout(EVENT_BOUND, receipt.completion())
            .await
            .expect("the maintenance is answered")
    })
    .expect_err("the fake answers every maintenance with an error")
    .kind()
}

/// Expiry against the writer taking the head. A queued write whose request
/// is cancelled, or whose deadline passes, while the head waits is refused
/// by the intake before it ever runs; the head and the later write still
/// run, in order, once headroom exists.
// req: TXN-042, REC-001
#[test]
fn a_queued_write_lapses_while_the_head_waits() {
    let mut h = Harness::new();
    let head = h.submit(None);
    h.gate.await_waits(1);
    let cancelled = h.submit(None);
    let near = h.submit(Some(Instant::now() + Duration::from_millis(200)));
    let later = h.submit(None);
    cancelled.cancel.cancel();
    assert_eq!(
        cancelled.answer(),
        Some(crate::CommandExecutionErrorKind::Cancelled)
    );
    let near_ran = near.ran;
    assert_eq!(near.answer(), Some(OVERLOAD));
    // Both were refused by the intake: the writer still waits for the head.
    assert_eq!(h.gate.ran(), Vec::new());
    let (head_ran, later_ran) = (head.ran, later.ran);
    h.gate.grant(2);
    assert_eq!(head.answer(), None);
    assert_eq!(later.answer(), None);
    assert_eq!(h.gate.ran(), vec![head_ran, later_ran]);
    assert!(!h.gate.ran().contains(&near_ran));
    h.shutdown();
}

/// The writer takes a write that lapses only once it is the head: the head
/// runs, the next two writes form one waiting group, and the cancelled
/// member is refused alone while its peer keeps waiting and then runs.
// req: TXN-042, REC-001
#[test]
fn a_waiting_group_member_lapses_alone() {
    let mut h = Harness::new();
    let head = h.submit(None);
    h.gate.await_waits(1);
    let first = h.submit(None);
    let second = h.submit(None);
    let (head_ran, second_ran) = (head.ran, second.ran);
    // Completion of the head's wait: the queued writes become the head.
    h.gate.grant(1);
    assert_eq!(head.answer(), None);
    h.gate.await_waits(2);
    first.cancel.cancel();
    assert_eq!(
        first.answer(),
        Some(crate::CommandExecutionErrorKind::Cancelled)
    );
    assert_eq!(h.gate.ran(), vec![head_ran]);
    h.gate.grant(1);
    assert_eq!(second.answer(), None);
    assert_eq!(h.gate.ran(), vec![head_ran, second_ran]);
    h.shutdown();
}

/// Completion racing expiry: the head's headroom and a queued write's
/// cancellation arrive together, unsynchronized. Whichever the writer and
/// intake observe first, the head runs, the cancelled write never does, and
/// each is answered once.
// req: TXN-042, REC-001
#[test]
fn completion_racing_expiry_answers_each_write_once() {
    for _ in 0..16 {
        let mut h = Harness::new();
        let head = h.submit(None);
        h.gate.await_waits(1);
        let queued = h.submit(None);
        let (head_ran, queued_ran) = (head.ran, queued.ran);
        // One grant: only the head can find headroom.
        let cancel = queued.cancel.clone();
        let gate = Arc::clone(&h.gate);
        let racer = thread::spawn(move || gate.grant(1));
        cancel.cancel();
        racer.join().expect("grant");
        assert_eq!(head.answer(), None);
        assert_eq!(
            queued.answer(),
            Some(crate::CommandExecutionErrorKind::Cancelled)
        );
        assert_eq!(h.gate.ran(), vec![head_ran]);
        assert!(!h.gate.ran().contains(&queued_ran));
        h.shutdown();
    }
}

/// Shutdown during the writer's wait ends it at once and answers every
/// queued unit as stopped; nothing runs.
// req: TXN-042, REC-001
#[test]
fn shutdown_during_a_headroom_wait_answers_every_queued_unit() {
    let mut h = Harness::new();
    let head = h.submit(None);
    h.gate.await_waits(1);
    let queued = h.submit(None);
    let maintenance = h.submit_maintenance();
    h.shutdown();
    assert_eq!(
        head.answer(),
        Some(crate::CommandExecutionErrorKind::CoordinatorStopped)
    );
    assert_eq!(
        queued.answer(),
        Some(crate::CommandExecutionErrorKind::CoordinatorStopped)
    );
    assert_eq!(
        maintenance_answered(maintenance),
        ControlPlaneExecutionErrorKind::CoordinatorStopped
    );
    assert_eq!(h.gate.ran(), Vec::new());
}

/// A fence during the writer's wait ends it at once and answers every
/// queued unit as fenced; nothing runs.
// req: TXN-042, REC-001
#[test]
fn a_fence_during_a_headroom_wait_answers_every_queued_unit() {
    let mut h = Harness::new();
    let head = h.submit(None);
    h.gate.await_waits(1);
    let queued = h.submit(None);
    let maintenance = h.submit_maintenance();
    h.running().fence_handle().fence();
    assert_eq!(
        head.answer(),
        Some(crate::CommandExecutionErrorKind::CoordinatorFenced)
    );
    assert_eq!(
        queued.answer(),
        Some(crate::CommandExecutionErrorKind::CoordinatorFenced)
    );
    assert_eq!(
        maintenance_answered(maintenance),
        ControlPlaneExecutionErrorKind::CoordinatorFenced
    );
    assert_eq!(h.gate.ran(), Vec::new());
    h.shutdown();
}

/// Coordinator order is unchanged: a lane-free message queued behind a
/// write awaiting headroom never takes effect before it. The intake has read
/// both the message and a later cancelled write (it refused the write), yet
/// the message runs only after the waiting write commits.
// req: TXN-042, REC-001
#[test]
fn a_lane_free_message_never_overtakes_a_write_awaiting_headroom() {
    let mut h = Harness::new();
    let head = h.submit(None);
    h.gate.await_waits(1);
    let maintenance = h.submit_maintenance();
    let probe = h.submit(None);
    probe.cancel.cancel();
    assert_eq!(
        probe.answer(),
        Some(crate::CommandExecutionErrorKind::Cancelled)
    );
    assert_eq!(h.gate.ran(), Vec::new());
    let head_ran = head.ran;
    h.gate.grant(1);
    assert_eq!(head.answer(), None);
    assert_eq!(
        maintenance_answered(maintenance),
        ControlPlaneExecutionErrorKind::CoordinatorStopped
    );
    assert_eq!(h.gate.ran(), vec![head_ran, Ran::Maintenance]);
    h.shutdown();
}
