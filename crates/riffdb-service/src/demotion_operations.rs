//! Coordinated lossless primary demotion admission and orchestration (`ADR-0353` Decision 3).
//!
//! Mirrors `FollowerPromotionService`: authorization runs synchronously under the
//! live primary's policy port (`FenceReplicationPrimary`), and the returned
//! `ServiceFuture<'static, DemotePrimaryToFollowerResult>` holds zero references
//! to the old `RiffDbService`, authentication reader, or `RunningProductionGraph`
//! so the daemon demotion owner can drain and convert the primary in place.

use std::sync::Arc;

use riffdb_auth::{
    AuthenticatedPrincipal, ChangelogHistoryPointV3, ChangelogTransactionSequence,
    PrimaryFenceRequestV1,
};
use riffdb_errors::PublicError;
use riffdb_policy::{AuthorizedPrimaryFencePreparation, PrimaryFenceDecision};
use riffdb_types::{
    DatabaseId, Environment, LeadershipEpochV1, ReplicationFenceOperationId,
    ReplicationFollowerAuditTargetV1, ReplicationSourceHoldIdV1, RequestId, ServiceIngressKindV1,
};

use crate::{
    CurrentPolicyPort, PortAdmissionError, PortReceipt, PrimaryFenceRefusal, RequestContext,
    ServiceFailure, ServiceFuture, ensure_response_budget,
};

/// Selected phase of coordinated lossless primary demotion.
#[derive(Clone, Eq, PartialEq)]
pub enum DemotePrimaryPhase {
    /// Phase 1: activate `CutoverHoldGate`, commit `PrimaryFence` at `S_handoff`,
    /// wait for the target follower to acknowledge `S_handoff` (`RPO = 0`), and
    /// persist `DemotedStandby`.
    PrepareHandoff,
    /// Phase 2: shut down the drained primary graph, apply the promoted target's
    /// anchor receipt onto `S_handoff`, convert the store in place to an attached
    /// follower at `S_handoff + 1`, persist `AttachedFollower`, and start follower
    /// replication.
    CompleteAttachment {
        /// New primary HTTPS endpoint.
        new_source_endpoint: String,
        /// New primary TLS server name.
        new_source_server_name: String,
        /// Registered follower hold ID on the new primary.
        new_follower_hold_id: ReplicationSourceHoldIdV1,
        /// Promoted primary leadership epoch: the designated one, above
        /// `target.leadership_epoch` (ADR-0403 decision 8).
        new_leadership_epoch: LeadershipEpochV1,
        /// Canonical `AuthoritativeTransactionV3` promotion anchor receipt bytes.
        handoff_promotion_receipt: Vec<u8>,
        /// Optional override for the TLS trust root file path on the demoted node.
        new_source_trust_root_path: Option<String>,
        /// Optional override for the replication credential file path on the demoted node.
        new_source_credential_path: Option<String>,
    },
}

/// Checked API-neutral request for `DemotePrimaryToFollower`.
#[derive(Clone, Eq, PartialEq)]
pub struct DemotePrimaryToFollowerRequest {
    fence_operation_id: ReplicationFenceOperationId,
    target: ReplicationFollowerAuditTargetV1,
    generation: ChangelogTransactionSequence,
    phase: DemotePrimaryPhase,
}

impl DemotePrimaryToFollowerRequest {
    /// Constructs a checked `DemotePrimaryToFollowerRequest`.
    #[must_use]
    pub const fn new(
        fence_operation_id: ReplicationFenceOperationId,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
        phase: DemotePrimaryPhase,
    ) -> Self {
        Self {
            fence_operation_id,
            target,
            generation,
            phase,
        }
    }

    /// Stable primary-fence operation identity shared across Phase 1 and Phase 2.
    #[must_use]
    pub const fn fence_operation_id(&self) -> ReplicationFenceOperationId {
        self.fence_operation_id
    }

    /// Target follower in the predecessor primary's lineage.
    #[must_use]
    pub const fn target(&self) -> ReplicationFollowerAuditTargetV1 {
        self.target
    }

    /// Target follower's registration generation on the predecessor primary.
    #[must_use]
    pub const fn generation(&self) -> ChangelogTransactionSequence {
        self.generation
    }

    /// Selected demotion phase.
    #[must_use]
    pub const fn phase(&self) -> &DemotePrimaryPhase {
        &self.phase
    }
}

impl std::fmt::Debug for DemotePrimaryToFollowerRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DemotePrimaryToFollowerRequest([REDACTED])")
    }
}

/// Bounded summary of a prepared or completed lossless primary demotion.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct DemotedPrimaryReceipt {
    fence_operation_id: ReplicationFenceOperationId,
    target: ReplicationFollowerAuditTargetV1,
    generation: ChangelogTransactionSequence,
    handoff_position: ChangelogHistoryPointV3,
    new_leadership_epoch: Option<LeadershipEpochV1>,
    attached_as_follower: bool,
}

impl DemotedPrimaryReceipt {
    /// Constructs a checked `DemotedPrimaryReceipt`.
    #[must_use]
    pub const fn new(
        fence_operation_id: ReplicationFenceOperationId,
        target: ReplicationFollowerAuditTargetV1,
        generation: ChangelogTransactionSequence,
        handoff_position: ChangelogHistoryPointV3,
        new_leadership_epoch: Option<LeadershipEpochV1>,
        attached_as_follower: bool,
    ) -> Self {
        Self {
            fence_operation_id,
            target,
            generation,
            handoff_position,
            new_leadership_epoch,
            attached_as_follower,
        }
    }

    /// Stable fence operation ID.
    #[must_use]
    pub const fn fence_operation_id(self) -> ReplicationFenceOperationId {
        self.fence_operation_id
    }

    /// Target follower identity in the predecessor lineage.
    #[must_use]
    pub const fn target(self) -> ReplicationFollowerAuditTargetV1 {
        self.target
    }

    /// Target follower registration generation.
    #[must_use]
    pub const fn generation(self) -> ChangelogTransactionSequence {
        self.generation
    }

    /// Exact handoff position (`S_handoff` on Phase 1, `P_anchor` on Phase 2).
    #[must_use]
    pub const fn handoff_position(self) -> ChangelogHistoryPointV3 {
        self.handoff_position
    }

    /// Successor leadership epoch once attached as follower (`None` in Phase 1).
    #[must_use]
    pub const fn new_leadership_epoch(self) -> Option<LeadershipEpochV1> {
        self.new_leadership_epoch
    }

    /// True once Phase 2 has converted the local store to an attached follower.
    #[must_use]
    pub const fn attached_as_follower(self) -> bool {
        self.attached_as_follower
    }
}

impl std::fmt::Debug for DemotedPrimaryReceipt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DemotedPrimaryReceipt([REDACTED])")
    }
}

/// API-neutral result of `DemotePrimaryToFollower`.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum DemotePrimaryToFollowerResult {
    /// This invocation performed the requested demotion phase.
    Applied(DemotedPrimaryReceipt),
    /// An identical earlier invocation already completed this phase.
    Replayed(DemotedPrimaryReceipt),
    /// Explicit lineage, registration, or conflicting-fence refusal.
    Refused(PrimaryFenceRefusal),
}

impl DemotePrimaryToFollowerResult {
    pub(crate) fn matches_request(self, request: &DemotePrimaryToFollowerRequest) -> bool {
        match self {
            Self::Applied(receipt) | Self::Replayed(receipt) => {
                let completing = matches!(
                    request.phase(),
                    DemotePrimaryPhase::CompleteAttachment { .. }
                );
                receipt.fence_operation_id() == request.fence_operation_id()
                    && receipt.target() == request.target()
                    && receipt.generation() == request.generation()
                    && receipt.attached_as_follower() == completing
            }
            Self::Refused(_) => true,
        }
    }
}

impl std::fmt::Debug for DemotePrimaryToFollowerResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DemotePrimaryToFollowerResult([REDACTED])")
    }
}

/// Initial policy disposition for `DemotePrimaryToFollower`.
pub enum PrimaryDemotionAdmission {
    /// Current `FenceReplicationPrimary` authority verified.
    Authorized(Box<AuthorizedPrimaryFencePreparation>),
    /// Explicit policy or ingress denial.
    Denied,
    /// Current authority could not be resolved.
    Unavailable,
}

impl std::fmt::Debug for PrimaryDemotionAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrimaryDemotionAdmission([REDACTED])")
    }
}

/// Graph-independent demotion submission delivered to the daemon demotion owner.
pub struct PrimaryDemotionSubmission {
    request: DemotePrimaryToFollowerRequest,
    request_id: RequestId,
    principal: AuthenticatedPrincipal,
    ingress: ServiceIngressKindV1,
    admission: PrimaryDemotionAdmission,
}

impl PrimaryDemotionSubmission {
    /// Borrows the requested demotion phase before unpacking.
    #[must_use]
    pub fn request_phase(&self) -> &DemotePrimaryPhase {
        self.request.phase()
    }

    /// Unpacks the submission for the exclusive daemon demotion owner.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        DemotePrimaryToFollowerRequest,
        RequestId,
        AuthenticatedPrincipal,
        ServiceIngressKindV1,
        PrimaryDemotionAdmission,
    ) {
        (
            self.request,
            self.request_id,
            self.principal,
            self.ingress,
            self.admission,
        )
    }
}

impl std::fmt::Debug for PrimaryDemotionSubmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrimaryDemotionSubmission([REDACTED])")
    }
}

/// Process-local completion failures from the daemon demotion owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimaryDemotionPortError {
    /// Caller lacks `FenceReplicationPrimary` authority.
    AuthorizationDenied,
    /// Conflicting operation reuse.
    SelectionConflict,
    /// Target follower lag / storage / transport temporarily unavailable.
    Unavailable,
    /// Demotion cutover outcome uncertain after drain began.
    OutcomeUnknown,
}

/// Narrow admission port into the daemon's exclusive demotion owner.
pub trait PrimaryDemotionCoordinatorPort: Send + Sync {
    /// Synchronously accepts one bounded demotion invocation.
    fn submit(
        &self,
        submission: PrimaryDemotionSubmission,
    ) -> Result<
        PortReceipt<DemotePrimaryToFollowerResult, PrimaryDemotionPortError>,
        PortAdmissionError,
    >;
}

/// Operator-only service boundary for `DemotePrimaryToFollower`.
pub trait PrimaryDemotionApplication: Send + Sync {
    /// Authorizes synchronously and returns a graph-independent completion future.
    fn demote_primary_to_follower(
        &self,
        context: RequestContext,
        request: DemotePrimaryToFollowerRequest,
    ) -> ServiceFuture<'static, DemotePrimaryToFollowerResult>;
}

/// Shared policy + coordinator implementation of [`PrimaryDemotionApplication`].
pub struct PrimaryDemotionService {
    database_id: DatabaseId,
    environment: Environment,
    policy: Arc<dyn CurrentPolicyPort>,
    coordinator: Arc<dyn PrimaryDemotionCoordinatorPort>,
}

impl PrimaryDemotionService {
    /// Composes `CurrentPolicyPort` (`FenceReplicationPrimary`) with the daemon demotion owner.
    #[must_use]
    pub fn new(
        database_id: DatabaseId,
        environment: Environment,
        policy: Arc<dyn CurrentPolicyPort>,
        coordinator: Arc<dyn PrimaryDemotionCoordinatorPort>,
    ) -> Self {
        Self {
            database_id,
            environment,
            policy,
            coordinator,
        }
    }
}

impl std::fmt::Debug for PrimaryDemotionService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrimaryDemotionService([REDACTED])")
    }
}

impl PrimaryDemotionApplication for PrimaryDemotionService {
    fn demote_primary_to_follower(
        &self,
        context: RequestContext,
        request: DemotePrimaryToFollowerRequest,
    ) -> ServiceFuture<'static, DemotePrimaryToFollowerResult> {
        if context.control().is_cancelled() {
            return Box::pin(async { Err(ServiceFailure::Cancelled) });
        }
        if context.control().is_deadline_exceeded() {
            return Box::pin(async { Err(ServiceFailure::DeadlineExceeded) });
        }
        let fence_request = PrimaryFenceRequestV1::new(
            context.request_id(),
            request.fence_operation_id(),
            request.target(),
            request.generation(),
        );
        let admission = if context.ingress() != ServiceIngressKindV1::Grpc
            || request.target().database_id() != self.database_id
        {
            PrimaryDemotionAdmission::Denied
        } else {
            match self
                .policy
                .authorize_primary_fence(context.principal(), fence_request)
            {
                Ok(PrimaryFenceDecision::Allow(preparation))
                    if preparation.request() == fence_request
                        && preparation.principal() == context.principal()
                        && preparation.environment() == &self.environment =>
                {
                    PrimaryDemotionAdmission::Authorized(preparation)
                }
                Ok(PrimaryFenceDecision::Deny(_)) => PrimaryDemotionAdmission::Denied,
                Ok(PrimaryFenceDecision::Allow(_)) | Err(_) => {
                    PrimaryDemotionAdmission::Unavailable
                }
            }
        };
        if context.control().is_cancelled() {
            return Box::pin(async { Err(ServiceFailure::Cancelled) });
        }
        if context.control().is_deadline_exceeded() {
            return Box::pin(async { Err(ServiceFailure::DeadlineExceeded) });
        }
        match admission {
            PrimaryDemotionAdmission::Denied => {
                return Box::pin(async { Err(PublicError::authorization_denied().into()) });
            }
            PrimaryDemotionAdmission::Unavailable => {
                return Box::pin(async { Err(PublicError::storage_unavailable().into()) });
            }
            PrimaryDemotionAdmission::Authorized(_) => {}
        }
        let expected_request = request.clone();
        let submission = PrimaryDemotionSubmission {
            request,
            request_id: context.request_id(),
            principal: context.principal().clone(),
            ingress: context.ingress(),
            admission,
        };
        let receipt = self.coordinator.submit(submission);
        Box::pin(async move {
            let receipt = receipt.map_err(|_| PublicError::storage_unavailable())?;
            let result = receipt
                .completion()
                .await
                .map_err(|_| PublicError::outcome_unknown())?
                .map_err(|error| match error {
                    PrimaryDemotionPortError::AuthorizationDenied => {
                        PublicError::authorization_denied()
                    }
                    PrimaryDemotionPortError::SelectionConflict => {
                        PublicError::idempotency_key_reuse()
                    }
                    PrimaryDemotionPortError::Unavailable => PublicError::storage_unavailable(),
                    PrimaryDemotionPortError::OutcomeUnknown => PublicError::outcome_unknown(),
                })?;
            if !result.matches_request(&expected_request) {
                return Err(PublicError::outcome_unknown().into());
            }
            ensure_response_budget(&result)?;
            Ok(result)
        })
    }
}
