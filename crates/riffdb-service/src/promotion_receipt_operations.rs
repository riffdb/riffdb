//! Operator acknowledgement of a retired promotion's lost external receipt
//! (`ADR-0379` decision 11).
//!
//! The command is authenticated, authorized as capability administration and
//! audited before and after through the ordinary service-audit lifecycle. It
//! names no target: the only promotion it can bind is the store's own retired
//! promotion, which the server-private port re-joins with the external ledger
//! before writing, so a contradictory receipt still fences and an
//! acknowledgement for another promotion is never matched. It is reachable
//! from the administration gRPC surface and the CLI only.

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
    BoxPortCapacityPermit, PortAdmissionError, PortDriverStopped, PortFuture, RequestContext,
    RequestControl, RiffDbService, ServiceFailure, ServiceFuture, ServiceResult,
};

const OPERATION: ServiceOperationV1 = ServiceOperationV1::AcknowledgePromotionReceiptLoss;

/// The acknowledgement request. It carries no target: the store's own retired
/// promotion is the only one it can bind, and the request identity travels in
/// the [`RequestContext`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AcknowledgePromotionReceiptLossRequest;

impl AcknowledgePromotionReceiptLossRequest {
    /// Creates the only valid request.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

/// What the acknowledgement found and did. Every variant is a success: the
/// command is idempotent, and only a written or already present
/// acknowledgement changes what health reports.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcknowledgePromotionReceiptLossResult {
    /// This request wrote the acknowledgement.
    Acknowledged,
    /// A matching acknowledgement was already present.
    AlreadyAcknowledged,
    /// The promotion's exact receipt is present: nothing is lost.
    ReceiptPresent,
    /// The store holds no retired promotion.
    NoRetiredPromotion,
}

/// Server-private failures of the acknowledgement port.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptLossAcknowledgementPortError {
    /// Storage was temporarily unavailable; nothing was acknowledged.
    Unavailable,
    /// The retired ledger join refused: a contradictory receipt, another
    /// unresolved attempt or a temporary fences the store, and the
    /// acknowledgement does not lift it.
    Fenced,
}

/// Permit for one acknowledgement on the exclusive maintenance owner.
pub type PromotionReceiptLossAcknowledgementPermit = BoxPortCapacityPermit<
    (),
    AcknowledgePromotionReceiptLossResult,
    PromotionReceiptLossAcknowledgementPortError,
>;

/// Server-private owner of the external acknowledgement record.
pub trait PromotionReceiptLossAcknowledgementPort: Send + Sync {
    /// Reserves bounded capacity for one acknowledgement.
    fn reserve_acknowledgement(
        &self,
        control: &RequestControl,
    ) -> PortFuture<'_, PromotionReceiptLossAcknowledgementPermit, PortAdmissionError>;
}

impl RiffDbService {
    pub(crate) fn acknowledge_promotion_receipt_loss_operation(
        &self,
        context: RequestContext,
        _request: AcknowledgePromotionReceiptLossRequest,
    ) -> ServiceFuture<'_, AcknowledgePromotionReceiptLossResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(context.control().fork(), OPERATION, ingress, async move {
            acknowledge(service, context).await
        })
    }
}

async fn acknowledge(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
) -> ServiceResult<AcknowledgePromotionReceiptLossResult> {
    ensure_control_open(&context)?;
    let policy = OperationRequest::acknowledge_promotion_receipt_loss();
    let begun = service
        .begin_invocation(
            &context,
            policy.clone(),
            ServiceAuditTargetsV1::empty(),
            AuditScope::Intrinsic,
        )
        .await?;
    let result = acknowledge_after_begin(&service, &context, &policy, &begun).await;
    let phase = match &result {
        Ok(_) => ServiceAuditPhaseV1::Succeeded,
        Err(ServiceFailure::Cancelled | ServiceFailure::DeadlineExceeded) => {
            ServiceAuditPhaseV1::Cancelled
        }
        Err(
            ServiceFailure::Public(_)
            | ServiceFailure::ResponseTooLarge
            | ServiceFailure::EmergencyInternal(_),
        ) => ServiceAuditPhaseV1::Failed,
    };
    if let Err(audit_failure) = begun
        .finish(&service, &context, phase, ServiceAuditLinkV1::None)
        .await
    {
        service.note_audit_failure_with_cause(OPERATION, audit_failure.cause());
        return Err(PublicError::storage_unavailable().into());
    }
    result
}

async fn acknowledge_after_begin(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    policy: &OperationRequest,
    begun: &BegunInvocation,
) -> ServiceResult<AcknowledgePromotionReceiptLossResult> {
    validate_authorization(service, begun.initial_authorization(), policy)?;
    let port = service
        .providers
        .promotion_receipt_loss_acknowledgement
        .as_ref()
        .map(Arc::clone)
        .ok_or_else(|| ServiceFailure::from(PublicError::storage_unavailable()))?;
    let permit = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.reserve_acknowledgement(context.control()),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(error)) => return Err(admission_failure(error)),
        Err(error) => return Err(controlled_failure(error)),
    };
    // Current authority is re-checked after capacity is reserved and before
    // the record is written, so a revocation in between is honoured.
    let authorization = begun.reauthorize(service, context).await?;
    validate_authorization(service, &authorization, policy)?;
    let receipt = permit.submit(()).map_err(admission_failure)?;
    match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        receipt,
    )
    .await
    {
        Ok(Ok(Ok(result))) => Ok(result),
        Ok(Ok(Err(PromotionReceiptLossAcknowledgementPortError::Unavailable))) => {
            Err(PublicError::storage_unavailable().into())
        }
        // The fence stands: the store would refuse to start, so readiness is
        // withdrawn here too rather than reporting an acknowledgement.
        Ok(Ok(Err(PromotionReceiptLossAcknowledgementPortError::Fenced))) => {
            Err(service.maintenance_internal_failure(MaintenanceInternalDefect::LowerIntegrity))
        }
        // The write may have landed; a retry reports it as already acknowledged.
        Ok(Err(PortDriverStopped)) | Err(_) => Err(PublicError::outcome_unknown().into()),
    }
}

fn validate_authorization(
    service: &RiffDbServiceInner,
    authorization: &AuthorizedOperation,
    request: &OperationRequest,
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
        || obligations.audit_class() != Some(AuditClass::ControlPlaneMutation)
        || obligations.output_classification() != OutputClassification::AdministrativeRedactedData
    {
        return Err(service.maintenance_internal_failure(MaintenanceInternalDefect::ProofMismatch));
    }
    Ok(())
}

fn ensure_control_open(context: &RequestContext) -> ServiceResult<()> {
    if context.control().is_cancelled() {
        Err(ServiceFailure::Cancelled)
    } else if context.control().is_deadline_exceeded() {
        Err(ServiceFailure::DeadlineExceeded)
    } else {
        Ok(())
    }
}

fn admission_failure(error: PortAdmissionError) -> ServiceFailure {
    match error {
        PortAdmissionError::Cancelled => ServiceFailure::Cancelled,
        PortAdmissionError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
        PortAdmissionError::Unavailable | PortAdmissionError::Stopped => {
            ServiceFailure::Public(PublicError::storage_unavailable())
        }
    }
}

fn controlled_failure(error: ControlledWaitError) -> ServiceFailure {
    match error {
        ControlledWaitError::Cancelled => ServiceFailure::Cancelled,
        ControlledWaitError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
    }
}
