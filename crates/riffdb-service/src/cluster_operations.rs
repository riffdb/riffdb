//! The cluster operator surface of a control-plane member (`ADR-0387`
//! decision 12): the applied membership, and one explicit membership or
//! policy change (decision 8, annex 4.4 and 4.8).
//!
//! Both operations are authenticated, authorized as capability
//! administration (promotion's authority) and audited before and after
//! through the ordinary service-audit lifecycle, on the primary. The
//! control-plane leader serving `cluster promote` hosts no primary store, so
//! on a follower `ChangeCluster` admits that arm alone, authenticated and
//! authorized exactly as the others but with no service audit; its promotion
//! receipt names the operator instead (ADR-0387 Amendment 3 item 6). No request
//! names an epoch, term, vote or designation, forces membership or unfences:
//! the server-private port walks the control plane's explicit phases and
//! answers every refusal as a typed outcome that changed nothing. They are
//! reachable from the administration gRPC surface and the CLI only.

use std::num::NonZeroU64;
use std::sync::Arc;

use riffdb_errors::PublicError;
use riffdb_policy::{
    AuditClass, AuthorizedOperation, OperationRequest, OutputClassification, PartitionConstraint,
};
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, PartitionScopeV1, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, TenantScope,
};

use crate::orchestration::{AuditScope, BegunInvocation};
use crate::service::{MaintenanceInternalDefect, RiffDbServiceInner};
use crate::wait::{ControlledWaitError, wait_with_control};
use crate::{
    PortFuture, RequestContext, RiffDbService, ServiceFailure, ServiceFuture, ServiceResult,
};

/// Longest member endpoint or TLS identity a request may carry, in bytes.
pub const MAX_CLUSTER_MEMBER_TEXT_BYTES: usize = 253;

/// Most member records one status carries: twice the voter limit.
pub const MAX_CLUSTER_MEMBERS: usize = riffdb_types::MAX_CLUSTER_MEMBERS_V1;

/// The acknowledgement mode of a replicated policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterAcknowledgementMode {
    /// A release waits for the primary's own durability.
    Local,
    /// A release waits for K follower acknowledgements per configuration.
    Quorum,
}

/// The replicated policy (`ADR-0387` annex 4.8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClusterPolicy {
    /// The acknowledgement mode.
    pub mode: ClusterAcknowledgementMode,
    /// K; 0 under local acknowledgement.
    pub acknowledgement_count: u32,
    /// Automatic failover; only under quorum acknowledgement.
    pub auto_failover: bool,
}

/// One member record of the applied membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterMember {
    /// The node id its control store minted.
    pub node_id: NonZeroU64,
    /// Its cluster listener.
    pub endpoint: String,
    /// The identity its member leaf is valid for.
    pub tls_identity: String,
    /// The primary's registration hold for it, once recorded.
    pub registration_hold: Option<[u8; 16]>,
    /// A voter of the current configuration; otherwise a learner.
    pub voter: bool,
}

/// The membership as the answering node has applied it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterStatus {
    /// The cluster id.
    pub cluster_id: [u8; 16],
    /// The answering node.
    pub node_id: NonZeroU64,
    /// Every member record, in node id order, at most [`MAX_CLUSTER_MEMBERS`].
    pub members: Vec<ClusterMember>,
    /// A joint configuration is applied.
    pub membership_changing: bool,
    /// The node the latest applied designation names.
    pub designated_node_id: Option<NonZeroU64>,
    /// The latest applied policy.
    pub policy: Option<ClusterPolicy>,
    /// The database id and history incarnation the answering node's own
    /// store records, which a join file carries (ADR-0414 Amendment 2);
    /// `None` without an open store.
    pub lineage: Option<([u8; 16], NonZeroU64)>,
}

/// Why a cluster operation was refused; nothing changed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterRefusal {
    /// No control plane is configured or running on this node.
    NotConfigured,
    /// This node does not lead the control plane.
    NotLeader,
    /// Another membership or policy change is in flight.
    InProgress,
    /// The node is already a member, or already a voter.
    AlreadyMember,
    /// The record is invalid or its identity is in use.
    InvalidRecord,
    /// The node is not a member.
    UnknownMember,
    /// A new voter must first join as a learner.
    NotLearner,
    /// The node is not a voter.
    NotVoter,
    /// The learner has not caught up.
    LearnerBehind,
    /// The designated primary cannot be removed.
    RemovesDesignatedPrimary,
    /// K would leave ceil(N/2) − 1 to N − 1.
    AcknowledgementOutOfRange,
    /// The voter or member limit would be exceeded.
    LimitExceeded,
    /// An open contract cutover was not settled (annex 4.10).
    CutoverUnsettled,
    /// The new configuration did not cover the barrier target (annex 4.4).
    BarrierNotCovered,
    /// The policy is malformed.
    InvalidPolicy,
    /// `cluster init` on a node that already holds a control store, seeds or
    /// joins a cluster, or was initialised since it started.
    AlreadyInitialised,
    /// `cluster promote`: this term already holds a designation of another
    /// node (ADR-0387 Amendment 3 item 2).
    Designated,
    /// `cluster promote`: frontier reports from a majority of every voter
    /// configuration could not be collected.
    NoMajority,
    /// `cluster promote`: another reporter's frontier ranks above the
    /// target's.
    TargetNotFrontier,
    /// `cluster promote`: the promotion can lose a write acknowledged under
    /// local acknowledgement, and the request does not accept it.
    LossNotAccepted,
    /// `cluster switchover`: the target did not acknowledge the hand-off
    /// point within the lease duration; nothing was written (ADR-0387
    /// Amendment 2 item 4).
    TargetBehind,
}

/// One explicit membership or policy change.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClusterChange {
    /// `member add`: a learner, whose node id and registration hold the
    /// designated primary mints (ADR-0414 decision 1).
    AddLearner {
        /// Its cluster listener, an https URL.
        endpoint: String,
        /// The identity its member leaf is valid for.
        tls_identity: String,
    },
    /// `member promote`: a caught-up learner becomes a voter.
    PromoteLearner(NonZeroU64),
    /// `member remove`.
    RemoveMember(NonZeroU64),
    /// `member replace`: a caught-up learner takes a voter's place.
    ReplaceVoter {
        /// The voter that leaves.
        voter: NonZeroU64,
        /// The learner that takes its place.
        learner: NonZeroU64,
    },
    /// `cluster policy`.
    SetPolicy(ClusterPolicy),
    /// `cluster init`: a one-voter cluster of the answering node under a new
    /// cluster id, with this policy, which must fit one voter.
    Initialize(ClusterPolicy),
    /// `cluster promote --target [--accept-loss]` (ADR-0387 decision 12 and
    /// Amendment 3): designates the target, which must rank highest.
    Promote {
        /// The voter to designate.
        target: NonZeroU64,
        /// Accepts the loss of writes acknowledged under local
        /// acknowledgement; recorded only when such a loss is possible.
        accept_loss: bool,
    },
    /// `follower rebootstrap <node>` (ADR-0410 Amendment 8 decision 10):
    /// commits an audited accepted-loss permission for a member answered
    /// `HISTORY_DIVERGED`, which its next open past its fork point consumes.
    RebootstrapMember(NonZeroU64),
    /// `cluster switchover --target <node>` (ADR-0387 Amendment 2 item 4):
    /// the designated primary hands leadership to another voter that holds
    /// its whole history, losslessly, keeping the incarnation.
    SwitchoverTo(NonZeroU64),
}

/// The audit target naming `change` (ADR-0387 Amendment 6 item 1): its
/// `ChangeClusterRequest` field number, the node it names, `replace`'s
/// learner and `promote`'s `accept_loss`; cluster status names none.
fn cluster_audit_targets(
    service: &RiffDbServiceInner,
    change: Option<&ClusterChange>,
) -> ServiceResult<ServiceAuditTargetsV1> {
    let Some(change) = change else {
        return Ok(ServiceAuditTargetsV1::empty());
    };
    let (arm, node, second, accept_loss) = match change {
        ClusterChange::AddLearner { .. } => (2, 0, 0, false),
        ClusterChange::PromoteLearner(node) => (3, node.get(), 0, false),
        ClusterChange::RemoveMember(node) => (4, node.get(), 0, false),
        ClusterChange::ReplaceVoter { voter, learner } => (5, voter.get(), learner.get(), false),
        ClusterChange::SetPolicy(_) => (6, 0, 0, false),
        ClusterChange::Initialize(_) => (7, 0, 0, false),
        ClusterChange::SwitchoverTo(node) => (8, node.get(), 0, false),
        ClusterChange::RebootstrapMember(node) => (9, node.get(), 0, false),
        ClusterChange::Promote {
            target,
            accept_loss,
        } => (10, target.get(), 0, *accept_loss),
    };
    riffdb_types::ClusterChangeAuditTargetV1::new(arm, node, second, accept_loss)
        .ok()
        .and_then(|target| {
            ServiceAuditTargetsV1::new([riffdb_types::ServiceAuditTargetV1::ClusterChange(target)])
                .ok()
        })
        .ok_or_else(|| {
            service
                .maintenance_internal_failure(MaintenanceInternalDefect::ProofMismatch)
                .into()
        })
}

/// A checked `ChangeCluster` request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangeClusterRequest {
    change: ClusterChange,
}

/// A request field out of its bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClusterRequestError;

impl ChangeClusterRequest {
    /// Checks the change's text bounds.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterRequestError`] for an empty or oversized endpoint
    /// or identity.
    pub fn new(change: ClusterChange) -> Result<Self, ClusterRequestError> {
        if let ClusterChange::AddLearner {
            endpoint,
            tls_identity,
            ..
        } = &change
        {
            for text in [endpoint, tls_identity] {
                if text.is_empty() || text.len() > MAX_CLUSTER_MEMBER_TEXT_BYTES {
                    return Err(ClusterRequestError);
                }
            }
        }
        Ok(Self { change })
    }

    /// The change.
    #[must_use]
    pub const fn change(&self) -> &ClusterChange {
        &self.change
    }
}

/// The `GetClusterStatus` request; the request identity travels in the
/// [`RequestContext`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GetClusterStatusRequest;

/// A cluster operation's answer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClusterResult {
    /// The applied membership: now, or the one the change ended at.
    Status(ClusterStatus),
    /// Refused; nothing changed.
    Refused(ClusterRefusal),
}

/// The authenticated operator a change is made for, and the request's own
/// ingress. A `cluster promote` designation's promotion receipt records it
/// in place of the control plane's service principal (ADR-0387 Amendment 3
/// item 6); every other arm is audited by the service and ignores it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterOperator {
    /// The principal's actor id.
    pub principal_id: ActorId,
    /// The principal's actor kind.
    pub actor_kind: ActorKind,
    /// The capability it authenticated with.
    pub capability_id: CapabilityId,
    /// That capability's revision when it authenticated.
    pub capability_revision: NonZeroU64,
    /// The ingress the request arrived by.
    pub ingress: ServiceIngressKindV1,
    /// The request's id, a permission's replay key.
    pub request_id: riffdb_types::RequestId,
}

impl ClusterOperator {
    fn of(context: &RequestContext) -> Self {
        let principal = context.principal();
        Self {
            principal_id: principal.principal_id().clone(),
            actor_kind: principal.actor_kind(),
            capability_id: principal.capability_id(),
            capability_revision: principal.capability_revision(),
            ingress: context.ingress(),
            request_id: context.request_id(),
        }
    }
}

/// Server-private failures of the cluster port.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterAdministrationPortError {
    /// Nothing was changed.
    Unavailable,
    /// A change may have been appended.
    OutcomeUnknown,
    /// The request id names an earlier change of another content: nothing
    /// was changed (`IDEMPOTENCY_KEY_REUSE`, ADR-0387 Amendment 6).
    RequestReused,
}

/// Server-private owner of the control plane's operator surface.
pub trait ClusterAdministrationPort: Send + Sync {
    /// The applied membership and policy.
    fn status(&self) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError>;

    /// Runs one change to completion, whether or not the caller waits, for
    /// `operator`.
    fn change(
        &self,
        change: ClusterChange,
        operator: ClusterOperator,
    ) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError>;
}

impl RiffDbService {
    pub(crate) fn get_cluster_status_operation(
        &self,
        context: RequestContext,
        _request: GetClusterStatusRequest,
    ) -> ServiceFuture<'_, ClusterResult> {
        // ADR-0387 Amendment 5 item 4: a primary closed for a switchover
        // hand-off answers status with no service audit.
        if self
            .inner
            .executors
            .serves_unaudited_for_handoff(ServiceOperationV1::GetClusterStatus)
        {
            return self.follower_promotion(context, None);
        }
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::GetClusterStatus,
            ingress,
            async move { run(service, context, None).await },
        )
    }

    pub(crate) fn change_cluster_operation(
        &self,
        context: RequestContext,
        request: ChangeClusterRequest,
    ) -> ServiceFuture<'static, ClusterResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        // ADR-0387 Amendment 3 item 6: a follower serves the `promote` arm
        // alone, unaudited; every other arm answers `FollowerMode` there.
        // ADR-0387 Amendment 2 item 10: a follower authorizes `switchover`
        // as it does `promote`, unaudited, and refuses it `NOT_LEADER`.
        // ADR-0387 Amendment 5 item 4: a primary closed for a switchover
        // hand-off serves a switchover retry the same way, writing nothing.
        if (matches!(
            request.change,
            ClusterChange::Promote { .. } | ClusterChange::SwitchoverTo(_)
        ) && service.executors.is_follower())
            || (matches!(request.change, ClusterChange::SwitchoverTo(_))
                && service
                    .executors
                    .serves_unaudited_for_handoff(ServiceOperationV1::ChangeCluster))
        {
            return self.follower_promotion(context, Some(request.change));
        }
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ChangeCluster,
            ingress,
            async move { run(service, context, Some(request.change)).await },
        )
    }

    /// `cluster promote` on a follower, the control-plane leader that hosts
    /// no primary store (ADR-0387 Amendment 3 items 4 and 6). Authentication
    /// and authorization run as an operation of this graph, with no service
    /// audit; the promotion then runs, and is awaited, holding nothing of
    /// this graph, since promoting this node takes it offline and reopens
    /// its store.
    ///
    /// The same path serves cluster status (`change` `None`) and a
    /// switchover retry on a primary closed for a hand-off (ADR-0387
    /// Amendment 5 item 4), with no service audit.
    fn follower_promotion(
        &self,
        context: RequestContext,
        change: Option<ClusterChange>,
    ) -> ServiceFuture<'static, ClusterResult> {
        let service = Arc::clone(&self.inner);
        let control = context.control().fork();
        let ingress = context.ingress();
        let operator = ClusterOperator::of(&context);
        let scheduler = Arc::clone(&self.inner.providers.deadline_scheduler);
        let operation = if change.is_some() {
            ServiceOperationV1::ChangeCluster
        } else {
            ServiceOperationV1::GetClusterStatus
        };
        let checked = change.clone();
        let admitted = self.spawn_follower_unaudited_operation(
            context.control().fork(),
            operation,
            ingress,
            async move { authorize_follower_promotion(service, context, checked.as_ref()).await },
        );
        Box::pin(async move {
            let port = match admitted.await? {
                ClusterPromotionAdmission::Admitted(port) => port.0,
                ClusterPromotionAdmission::Refused(refusal) => {
                    return Ok(ClusterResult::Refused(refusal));
                }
            };
            let work = match change {
                Some(change) => port.change(change, operator),
                None => port.status(),
            };
            match wait_with_control(&control, scheduler.as_ref(), work).await {
                Ok(Ok(result)) => Ok(result),
                Ok(Err(ClusterAdministrationPortError::Unavailable)) => {
                    Err(PublicError::storage_unavailable().into())
                }
                Ok(Err(ClusterAdministrationPortError::RequestReused)) => {
                    Err(PublicError::idempotency_key_reuse().into())
                }
                // The port runs a promotion to completion on its own task:
                // a caller that stopped waiting does not know its outcome.
                Ok(Err(ClusterAdministrationPortError::OutcomeUnknown))
                | Err(ControlledWaitError::Cancelled | ControlledWaitError::DeadlineExceeded) => {
                    Err(PublicError::outcome_unknown().into())
                }
            }
        })
    }
}

/// The control plane's port, held past the graph that authorized its use.
pub(crate) struct AdmittedClusterPort(Arc<dyn ClusterAdministrationPort>);

/// What authorizing `cluster promote` on a follower found.
pub(crate) enum ClusterPromotionAdmission {
    /// Authorized; the promotion runs on this port.
    Admitted(AdmittedClusterPort),
    /// No control plane serves the port; nothing changed.
    Refused(ClusterRefusal),
}

/// Authenticates and authorizes `cluster promote` exactly as the other
/// arms, on a follower without a service audit, re-checking current
/// authority immediately before the control plane is asked.
async fn authorize_follower_promotion(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    change: Option<&ClusterChange>,
) -> ServiceResult<ClusterPromotionAdmission> {
    let status = change.is_none();
    if context.control().is_cancelled() {
        return Err(ServiceFailure::Cancelled);
    }
    if context.control().is_deadline_exceeded() {
        return Err(ServiceFailure::DeadlineExceeded);
    }
    let (policy, class) = if status {
        (
            OperationRequest::get_cluster_status(),
            AuditClass::AdministrativeRead,
        )
    } else {
        (
            OperationRequest::change_cluster(),
            AuditClass::ControlPlaneMutation,
        )
    };
    let targets = cluster_audit_targets(&service, change)?;
    let begun = service
        .begin_follower_unaudited_invocation(&context, policy.clone(), targets)
        .await?;
    validate_authorization(&service, begun.initial_authorization(), &policy, class)?;
    let Some(port) = service
        .providers
        .cluster_administration
        .as_ref()
        .map(Arc::clone)
    else {
        return Ok(ClusterPromotionAdmission::Refused(
            ClusterRefusal::NotConfigured,
        ));
    };
    let authorization = begun.reauthorize(&service, &context).await?;
    validate_authorization(&service, &authorization, &policy, class)?;
    Ok(ClusterPromotionAdmission::Admitted(AdmittedClusterPort(
        port,
    )))
}

async fn run(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    change: Option<ClusterChange>,
) -> ServiceResult<ClusterResult> {
    if context.control().is_cancelled() {
        return Err(ServiceFailure::Cancelled);
    }
    if context.control().is_deadline_exceeded() {
        return Err(ServiceFailure::DeadlineExceeded);
    }
    let (policy, class) = match change {
        None => (
            OperationRequest::get_cluster_status(),
            AuditClass::AdministrativeRead,
        ),
        Some(_) => (
            OperationRequest::change_cluster(),
            AuditClass::ControlPlaneMutation,
        ),
    };
    // ADR-0410 Amendment 8 decision 10.5: a `follower rebootstrap` whose
    // `Started` row is already durable (a retry after outcome_unknown or a
    // crash) is replayed under that row; its permission is idempotent by
    // request id, so the replay re-derives the recorded outcome.
    // ADR-0387 Amendment 2 item 4: a `switchover` is replayed the same way,
    // so a retry on the target, which holds the request's `Started` row in
    // the history it continued, answers the switchover done.
    let replayable = matches!(
        change,
        Some(ClusterChange::RebootstrapMember(_) | ClusterChange::SwitchoverTo(_))
    );
    let switchover = matches!(change, Some(ClusterChange::SwitchoverTo(_)));
    // ADR-0387 Amendment 6: the audit names the change, so a replay matches
    // its `Started` row only under the same change, and a reused
    // `request_id` with another change is refused `IDEMPOTENCY_KEY_REUSE`.
    let targets = cluster_audit_targets(&service, change.as_ref())?;
    let begun = if replayable {
        service
            .begin_replayable_invocation(&context, policy.clone(), targets)
            .await?
    } else {
        service
            .begin_invocation(&context, policy.clone(), targets, AuditScope::Intrinsic)
            .await?
    };
    let mutation = change.is_some();
    let (result, submitted) = attempt(&service, &context, &policy, class, &begun, change).await;
    let phase = match (&result, submitted) {
        (Ok(ClusterResult::Status(_)), _) => ServiceAuditPhaseV1::Succeeded,
        (Ok(ClusterResult::Refused(_)), _) => ServiceAuditPhaseV1::Failed,
        (Err(_), true) if mutation => ServiceAuditPhaseV1::OutcomeUncertain,
        (Err(ServiceFailure::Cancelled | ServiceFailure::DeadlineExceeded), _) => {
            ServiceAuditPhaseV1::Cancelled
        }
        (Err(_), _) => ServiceAuditPhaseV1::Failed,
    };
    // A switchover that handed off writes nothing more here: from its
    // hand-off record this primary admits no write at its epoch (Amendment 2
    // item 1) and, once designated away, writes no history frame (CPC-011).
    // Its `Started` row is in the history the target continued, and a retry
    // there, which replays it, settles it below.
    let finished =
        if switchover && !begun.replayed() && matches!(result, Ok(ClusterResult::Status(_))) {
            begun.leave_replayed_start_open();
            Ok(())
        } else if begun.replayed() {
            // Only a found permission settles the replayed request's row; any
            // other answer leaves it to the request it replays.
            if matches!(result, Ok(ClusterResult::Status(_))) {
                begun.finish_replay(&service, &context, phase).await
            } else {
                begun.leave_replayed_start_open();
                Ok(())
            }
        } else {
            begun
                .finish(&service, &context, phase, ServiceAuditLinkV1::None)
                .await
        };
    if let Err(audit_failure) = finished {
        service.note_audit_failure_with_cause(begun.operation(), audit_failure.cause());
        return Err(if submitted && mutation {
            PublicError::outcome_unknown().into()
        } else {
            PublicError::storage_unavailable().into()
        });
    }
    result
}

/// Authorizes, re-authorizes and submits; returns whether the port accepted
/// the work.
async fn attempt(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    policy: &OperationRequest,
    class: AuditClass,
    begun: &BegunInvocation,
    change: Option<ClusterChange>,
) -> (ServiceResult<ClusterResult>, bool) {
    if let Err(failure) =
        validate_authorization(service, begun.initial_authorization(), policy, class)
    {
        return (Err(failure), false);
    }
    let Some(port) = service
        .providers
        .cluster_administration
        .as_ref()
        .map(Arc::clone)
    else {
        return (
            Ok(ClusterResult::Refused(ClusterRefusal::NotConfigured)),
            false,
        );
    };
    // Current authority is re-checked immediately before the control plane
    // is asked, so a revocation in between is honoured.
    let authorization = match begun.reauthorize(service, context).await {
        Ok(authorization) => authorization,
        Err(failure) => return (Err(failure), false),
    };
    if let Err(failure) = validate_authorization(service, &authorization, policy, class) {
        return (Err(failure), false);
    }
    let mutation = change.is_some();
    // A replayed switchover whose target is already designated is done.
    if begun.replayed()
        && let Some(ClusterChange::SwitchoverTo(target)) = &change
        && let Ok(Ok(ClusterResult::Status(status))) = wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            port.status(),
        )
        .await
        && status.designated_node_id == Some(*target)
        && status.node_id == *target
    {
        return (Ok(ClusterResult::Status(status)), true);
    }
    let work = match change {
        None => port.status(),
        Some(change) => port.change(change, ClusterOperator::of(context)),
    };
    let result = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        work,
    )
    .await
    {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(ClusterAdministrationPortError::Unavailable)) => {
            return (Err(PublicError::storage_unavailable().into()), false);
        }
        Ok(Err(ClusterAdministrationPortError::RequestReused)) => {
            return (Err(PublicError::idempotency_key_reuse().into()), false);
        }
        Ok(Err(ClusterAdministrationPortError::OutcomeUnknown)) => {
            Err(PublicError::outcome_unknown().into())
        }
        // The port runs a change to completion on its own task; the caller
        // stopped waiting, so whether it was appended is unknown.
        Err(ControlledWaitError::Cancelled) if mutation => {
            Err(PublicError::outcome_unknown().into())
        }
        Err(ControlledWaitError::DeadlineExceeded) if mutation => {
            Err(PublicError::outcome_unknown().into())
        }
        Err(ControlledWaitError::Cancelled) => Err(ServiceFailure::Cancelled),
        Err(ControlledWaitError::DeadlineExceeded) => Err(ServiceFailure::DeadlineExceeded),
    };
    (result, true)
}

fn validate_authorization(
    service: &RiffDbServiceInner,
    authorization: &AuthorizedOperation,
    request: &OperationRequest,
    class: AuditClass,
) -> ServiceResult<()> {
    let obligations = authorization.obligations();
    if authorization.database_id() != service.identity.database_id()
        || authorization.environment() != service.identity.environment()
        || authorization.request() != request
        || obligations.effective_tenant_scope() != &TenantScope::Global
        || obligations.partition_constraint()
            != Some(&PartitionConstraint::Filter(PartitionScopeV1::All))
        || obligations.field_mask().is_some()
        || obligations.row_limit().is_some()
        || obligations.audit_class() != Some(class)
        || obligations.output_classification() != OutputClassification::AdministrativeRedactedData
    {
        return Err(service.maintenance_internal_failure(MaintenanceInternalDefect::ProofMismatch));
    }
    Ok(())
}
