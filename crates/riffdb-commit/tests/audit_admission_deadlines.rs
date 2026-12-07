#![cfg(feature = "simulation")]
#![forbid(unsafe_code)]

//! Coordinator receipts for audit groups that encounter late overlay pressure.

use std::future::Future;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use riffdb_commit::{
    AdministrationAuditExecutionError, AdministrationAuditInputView, AdministrationClock,
    AdministrationClockError, AuditAdmissionDeadline, CoordinatorMonotonicClock,
    CoordinatorWorkloadCapacity, RunningCommandCoordinator,
};
use riffdb_storage_api::{
    ServiceAuditAppendIntentV1, ServiceAuditAppendRepository, ServiceAuditAppendResult,
    ServiceAuditGroupAppend, StorageCapacityRefusal, StorageError, StoredServiceAuditRecordV1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, ApprovalId, CapabilityId, RequestId,
    ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1, ServiceIngressKindV1,
    ServiceOperationV1, Timestamp,
};

const WATCHDOG: Duration = Duration::from_secs(10);

// req: TXN-042, REC-001
#[tokio::test]
async fn journaled_audits_keep_their_own_deadlines_at_actual_admission() {
    exercise_audit_wait(false).await;
}

// req: TXN-042, REC-001
#[tokio::test]
async fn journaled_audits_do_not_retry_a_live_peer_after_the_writer_fences() {
    exercise_audit_wait(true).await;
}

async fn exercise_audit_wait(fence: bool) {
    let short = request_id(2);
    let long = request_id(3);
    let (entered, first_entered) = mpsc::channel();
    let (release_first, first_release) = mpsc::channel();
    let (group_entered, wait_entered) = mpsc::channel();
    let (release_group, group_release) = mpsc::channel();
    let (release_long, long_release) = mpsc::channel();
    let coordinator = RunningCommandCoordinator::start_audit_simulation(
        CoordinatorWorkloadCapacity::new(8).expect("positive capacity"),
        HeldAuditRepository {
            entered,
            first_release,
            group_entered,
            group_release,
            long_release,
            short,
            long,
        },
        FixedClock,
        Arc::new(TestMonotonicClock),
    )
    .expect("start coordinator");
    let executor = coordinator.administration_audit_executor();
    let submit = |input: AuditInput| async {
        executor
            .reserve_capacity()
            .await
            .expect("audit capacity")
            .submit(Box::new(input))
            .expect("submit audit")
    };

    let first = submit(AuditInput::new(request_id(1), None)).await;
    first_entered
        .recv_timeout(WATCHDOG)
        .expect("first audit is held");
    let short_receipt = submit(AuditInput::new(short, Some(Instant::now()))).await;
    let long_receipt = submit(AuditInput::new(long, Some(Instant::now() + WATCHDOG * 2))).await;
    release_first.send(()).expect("release first audit");
    first.completion().await.expect("first audit completes");
    wait_entered
        .recv_timeout(WATCHDOG)
        .expect("group reaches admission");
    if fence {
        coordinator.fence_handle().fence();
    }
    release_group.send(()).expect("release grouped admission");

    let short_result = tokio::time::timeout(WATCHDOG, short_receipt.completion()).await;
    let _ = release_long.send(());
    let long_result = long_receipt.completion().await;
    if fence {
        assert_eq!(
            short_result.expect("short receipt"),
            Err(AdministrationAuditExecutionError::CoordinatorFenced),
        );
        assert_eq!(
            long_result,
            Err(AdministrationAuditExecutionError::CoordinatorFenced),
            "the live peer must retain the fence cause",
        );
    } else {
        assert!(
            matches!(short_result, Ok(Err(AdministrationAuditExecutionError::Storage(error)))
            if error.capacity_refusal() == Some(StorageCapacityRefusal::OverlayCeiling))
        );
        assert_eq!(long_result, Ok(()), "the live peer keeps its own deadline");
    }
    coordinator.shutdown().expect("coordinator shuts down");
}

struct HeldAuditRepository {
    entered: mpsc::Sender<()>,
    first_release: mpsc::Receiver<()>,
    group_entered: mpsc::Sender<()>,
    group_release: mpsc::Receiver<()>,
    long_release: mpsc::Receiver<()>,
    short: RequestId,
    long: RequestId,
}

impl ServiceAuditAppendRepository for HeldAuditRepository {
    fn append_service_audit(
        &mut self,
        intent: &ServiceAuditAppendIntentV1,
    ) -> Result<ServiceAuditAppendResult, StorageError> {
        assert_eq!(
            intent.request_id(),
            request_id(1),
            "peers must form a group"
        );
        self.entered.send(()).expect("harness is waiting");
        self.first_release
            .recv_timeout(WATCHDOG)
            .expect("release first audit");
        Ok(ServiceAuditAppendResult::Appended(
            StoredServiceAuditRecordV1::from_intent(AdministrationSequence::first(), intent),
        ))
    }

    fn submit_service_audit_group(
        &mut self,
        intents: &[ServiceAuditAppendIntentV1],
    ) -> Result<ServiceAuditGroupAppend, StorageError> {
        if intents
            .iter()
            .any(|intent| intent.request_id() == self.short)
        {
            assert_eq!(intents.len(), 2);
            assert_eq!(intents[1].request_id(), self.long);
            self.group_entered
                .send(())
                .expect("harness is waiting for group");
            self.group_release
                .recv_timeout(WATCHDOG)
                .expect("release group");
            return Err(StorageError::capacity_refused(
                StorageCapacityRefusal::OverlayCeiling,
            ));
        }
        let [remaining] = intents else {
            panic!("expected the single surviving member")
        };
        assert_eq!(remaining.request_id(), self.long);
        self.long_release
            .recv_timeout(WATCHDOG)
            .expect("short audit completes before the longer wait");
        Ok(ServiceAuditGroupAppend::Complete(vec![
            ServiceAuditAppendResult::Appended(StoredServiceAuditRecordV1::from_intent(
                AdministrationSequence::new(2).expect("sequence"),
                remaining,
            )),
        ]))
    }
}

struct AuditInput {
    request: RequestId,
    principal: ActorId,
    capability: CapabilityId,
    targets: ServiceAuditTargetsV1,
    deadline: Option<AuditAdmissionDeadline>,
}

impl AuditInput {
    fn new(request: RequestId, deadline: Option<Instant>) -> Self {
        Self {
            request,
            principal: ActorId::new("audit-deadline-probe").expect("principal"),
            capability: CapabilityId::from_bytes(uuid_bytes(4)).expect("capability"),
            targets: ServiceAuditTargetsV1::empty(),
            deadline: deadline.map(AuditAdmissionDeadline::new),
        }
    }
}

impl AdministrationAuditInputView for AuditInput {
    fn request_id(&self) -> &RequestId {
        &self.request
    }
    fn operation(&self) -> &ServiceOperationV1 {
        &ServiceOperationV1::ExecuteCommand
    }
    fn phase(&self) -> &ServiceAuditPhaseV1 {
        &ServiceAuditPhaseV1::Started
    }
    fn principal_id(&self) -> &ActorId {
        &self.principal
    }
    fn actor_kind(&self) -> &ActorKind {
        &ActorKind::Agent
    }
    fn capability_id(&self) -> &CapabilityId {
        &self.capability
    }
    fn capability_revision(&self) -> &NonZeroU64 {
        &NonZeroU64::MIN
    }
    fn ingress(&self) -> &ServiceIngressKindV1 {
        &ServiceIngressKindV1::Grpc
    }
    fn targets(&self) -> &ServiceAuditTargetsV1 {
        &self.targets
    }
    fn approval_id(&self) -> Option<&ApprovalId> {
        None
    }
    fn link(&self) -> &ServiceAuditLinkV1 {
        &ServiceAuditLinkV1::None
    }
    fn admission_deadline(&self) -> Option<&AuditAdmissionDeadline> {
        self.deadline.as_ref()
    }
}

fn uuid_bytes(last: u8) -> [u8; 16] {
    [1, 2, 3, 4, 5, 6, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, last]
}

fn request_id(last: u8) -> RequestId {
    RequestId::from_bytes(uuid_bytes(last)).expect("request")
}

struct FixedClock;

impl AdministrationClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AdministrationClockError> {
        Ok(Timestamp::new(1_700_000_000, 0).expect("fixture timestamp"))
    }
}

struct TestMonotonicClock;

impl CoordinatorMonotonicClock for TestMonotonicClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
            deadline,
        )))
    }
}
