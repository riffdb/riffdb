//! The cluster operator surface of a control-plane member (`ADR-0387`
//! decision 12): the applied membership, and one explicit membership or
//! policy change (decision 8, annex 4.4 and 4.8).
//!
//! Both operations are authenticated, authorized as capability
//! administration (promotion's authority) and audited before and after
//! through the ordinary service-audit lifecycle, on the primary. No request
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
    PartitionScopeV1, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceOperationV1, TenantScope,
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
pub const MAX_CLUSTER_MEMBERS: usize = 2 * riffdb_types::MAX_REPLICATION_VOTERS_V1;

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

/// Server-private failures of the cluster port.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterAdministrationPortError {
    /// Nothing was changed.
    Unavailable,
    /// A change may have been appended.
    OutcomeUnknown,
}

/// Server-private owner of the control plane's operator surface.
pub trait ClusterAdministrationPort: Send + Sync {
    /// The applied membership and policy.
    fn status(&self) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError>;

    /// Runs one change to completion, whether or not the caller waits.
    fn change(
        &self,
        change: ClusterChange,
    ) -> PortFuture<'_, ClusterResult, ClusterAdministrationPortError>;
}

impl RiffDbService {
    pub(crate) fn get_cluster_status_operation(
        &self,
        context: RequestContext,
        _request: GetClusterStatusRequest,
    ) -> ServiceFuture<'_, ClusterResult> {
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
    ) -> ServiceFuture<'_, ClusterResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ChangeCluster,
            ingress,
            async move { run(service, context, Some(request.change)).await },
        )
    }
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
    let begun = service
        .begin_invocation(
            &context,
            policy.clone(),
            ServiceAuditTargetsV1::empty(),
            AuditScope::Intrinsic,
        )
        .await?;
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
    if let Err(audit_failure) = begun
        .finish(&service, &context, phase, ServiceAuditLinkV1::None)
        .await
    {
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
    let work = match change {
        None => port.status(),
        Some(change) => port.change(change),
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
