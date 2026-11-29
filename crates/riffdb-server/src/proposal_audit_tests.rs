use std::num::NonZeroU64;

use riffdb_commit::AdministrationClockError;
use riffdb_types::{
    ActorId, ActorKind, ApprovalId, CapabilityId, RequestId, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    Timestamp,
};

use super::*;

struct FixedClock;

impl AdministrationClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AdministrationClockError> {
        Ok(Timestamp::new(1_785_000_000, 0).expect("timestamp"))
    }
}

struct StreamOpen {
    request_id: RequestId,
    principal: ActorId,
    capability: CapabilityId,
    targets: ServiceAuditTargetsV1,
}

impl StreamOpen {
    fn new() -> Self {
        Self {
            request_id: RequestId::from_unix_milliseconds_and_random(2, [0x44; 10]).unwrap(),
            principal: ActorId::new("follower").unwrap(),
            capability: CapabilityId::from_unix_milliseconds_and_random(2, [0x45; 10]).unwrap(),
            targets: ServiceAuditTargetsV1::empty(),
        }
    }
}

impl AdministrationAuditInputView for StreamOpen {
    fn request_id(&self) -> &RequestId {
        &self.request_id
    }
    fn operation(&self) -> &ServiceOperationV1 {
        &ServiceOperationV1::StreamChangelog
    }
    fn phase(&self) -> &ServiceAuditPhaseV1 {
        &ServiceAuditPhaseV1::Started
    }
    fn principal_id(&self) -> &ActorId {
        &self.principal
    }
    fn actor_kind(&self) -> &ActorKind {
        &ActorKind::Service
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
}

fn diversion() -> ProposalAuditDiversion {
    ProposalAuditDiversion::new(Arc::new(FixedClock))
}

// A freeze waits for the stream audits already routed to the coordinator,
// so none of them commits after `P`.
#[tokio::test]
async fn a_freeze_drains_the_audits_already_routed_to_the_coordinator() {
    let diversion = diversion();
    let ProposalAuditRoute::Coordinator(ticket) = diversion.route(&StreamOpen::new()) else {
        panic!("outside a freeze an audit goes to the coordinator");
    };
    let _freeze = diversion.freeze();
    let mut drained = Box::pin(diversion.drain_in_flight());
    assert!(
        futures_util::poll!(drained.as_mut()).is_pending(),
        "the drain waits for the routed audit"
    );
    drop(ticket);
    drained.await;
}

// While frozen an audit never reaches the coordinator: it waits for the
// sidecar, and is routed again once the freeze ends without one.
#[tokio::test]
async fn a_frozen_audit_waits_for_the_sidecar_and_is_rerouted_when_the_freeze_ends() {
    let diversion = diversion();
    let freeze = diversion.freeze();
    let ProposalAuditRoute::Divert(write) = diversion.route(&StreamOpen::new()) else {
        panic!("a frozen audit is diverted");
    };
    let mut write = tokio::spawn(write);
    assert!(
        futures_util::poll!(&mut write).is_pending(),
        "the audit waits while the log is pending"
    );
    drop(freeze);
    assert_eq!(write.await.unwrap(), ProposalAuditDiverted::Thawed);
    assert!(matches!(
        diversion.route(&StreamOpen::new()),
        ProposalAuditRoute::Coordinator(_)
    ));
}
