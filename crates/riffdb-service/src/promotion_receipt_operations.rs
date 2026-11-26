//! Operator acknowledgement of a retired promotion's lost external receipt
//! (`ADR-0379` decision 11).
//!
//! The command is authenticated, authorized as capability administration and
//! audited before and after through the ordinary service-audit lifecycle. It
//! names no target: the only promotion it can bind is the store's own retired
//! promotion, which the server-private port re-joins with the external ledger
//! as it stands before writing. A ledger that cannot be joined is a typed
//! refusal that changes nothing, so the acknowledgement never lifts a fence
//! and never lowers readiness, and an acknowledgement for another promotion is
//! never matched. It is reachable from the administration gRPC surface and the
//! CLI only.

use std::sync::Arc;

use riffdb_errors::PublicError;
use riffdb_policy::{
    AuditClass, AuthorizedOperation, OperationRequest, OutputClassification, PartitionConstraint,
};
use riffdb_types::{
    PartitionScopeV1, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceOperationV1, TenantScope,
};

use crate::orchestration::BegunInvocation;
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

/// What the acknowledgement found and did. The command is idempotent, and
/// only a written or already present acknowledgement, or a joined present
/// receipt, changes what health reports. A refusal is a typed outcome, not a
/// readiness failure (`ADR-0379` decision 11: the finding never lowers
/// readiness).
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
    /// The receipt ledger as it stands cannot be joined to the retired
    /// promotion: it holds a contradictory or unresolved receipt, or its
    /// directory fails custody. Nothing was written, and readiness and the
    /// standing finding are unchanged; the next start applies the
    /// contradictory-receipt rule. A retry acknowledges once the ledger is
    /// joinable again.
    RefusedLedgerConflict,
}

/// Server-private failures of the acknowledgement port.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptLossAcknowledgementPortError {
    /// The owner was busy or storage was temporarily unavailable; nothing
    /// was acknowledged.
    Unavailable,
    /// The record was renamed into place but its durability or custody could
    /// not be confirmed: it may be durable.
    OutcomeUnknown,
    /// A replay found nothing recorded: the replayed request wrote nothing.
    NotRecorded,
}

/// What one acknowledgement submission may do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionReceiptLossAcknowledgementMode {
    /// A new request: write the acknowledgement when the receipt is missing.
    Acknowledge,
    /// A replay of this caller's request whose `Started` audit row is
    /// already durable: it takes no custody or join, reports whether the
    /// acknowledgement is recorded, and marks a recorded one on the finding.
    Replay,
}

/// Permit for one acknowledgement on the exclusive maintenance owner.
pub type PromotionReceiptLossAcknowledgementPermit = BoxPortCapacityPermit<
    PromotionReceiptLossAcknowledgementMode,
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
    // A request whose `Started` row is already durable (a retry after
    // outcome_unknown or a crash) is replayed under that row: it re-derives
    // the recorded outcome and appends its missing terminal row exactly once.
    let begun = service
        .begin_replayable_invocation(&context, policy.clone(), ServiceAuditTargetsV1::empty())
        .await?;
    let replayed = begun.replayed();
    let mode = if replayed {
        PromotionReceiptLossAcknowledgementMode::Replay
    } else {
        PromotionReceiptLossAcknowledgementMode::Acknowledge
    };
    let attempt = acknowledge_after_begin(&service, &context, &policy, &begun, mode).await;
    let phase = attempt.phase();
    let submitted = attempt.submitted;
    let finished = if replayed && !attempt.settles_replay() {
        // The request it replays may still be running and may yet write:
        // leave its `Started` row open for that request, as AbandonSaga
        // does, and append nothing.
        begun.leave_replayed_start_open();
        Ok(())
    } else if replayed {
        begun.finish_replay(&service, &context, phase).await
    } else {
        begun
            .finish(&service, &context, phase, ServiceAuditLinkV1::None)
            .await
    };
    if let Err(audit_failure) = finished {
        service.note_audit_failure_with_cause(OPERATION, audit_failure.cause());
        // Once the owner accepted the work the record may be durable even
        // though its terminal audit row is not: report the uncertainty, which
        // a retry resolves, rather than a plain unavailability.
        return Err(if submitted {
            PublicError::outcome_unknown().into()
        } else {
            PublicError::storage_unavailable().into()
        });
    }
    attempt.result
}

/// One attempt's result, whether the exclusive owner accepted it, and whether
/// the owner may have written, which together decide the terminal phase.
struct Attempt {
    result: ServiceResult<AcknowledgePromotionReceiptLossResult>,
    submitted: bool,
    uncertain: bool,
}

impl Attempt {
    /// Whether a replay may settle the replayed request's `Started` row: only
    /// a found acknowledgement record or a failure after which the record may
    /// be durable. Anything else (nothing recorded, a refusal, an
    /// unavailable owner) leaves it to the request it replays.
    const fn settles_replay(&self) -> bool {
        match &self.result {
            Ok(AcknowledgePromotionReceiptLossResult::Acknowledged) => true,
            Ok(_) => false,
            Err(_) => self.uncertain,
        }
    }

    const fn before_submit(result: ServiceResult<AcknowledgePromotionReceiptLossResult>) -> Self {
        Self {
            result,
            submitted: false,
            uncertain: false,
        }
    }

    /// The terminal phase. A refusal or a failure that wrote nothing records
    /// `Failed`; any failure after which the record may be durable records
    /// `OutcomeUncertain`.
    const fn phase(&self) -> ServiceAuditPhaseV1 {
        match (&self.result, self.submitted, self.uncertain) {
            (Ok(AcknowledgePromotionReceiptLossResult::RefusedLedgerConflict), _, _) => {
                ServiceAuditPhaseV1::Failed
            }
            (Ok(_), _, _) => ServiceAuditPhaseV1::Succeeded,
            (Err(_), _, true) => ServiceAuditPhaseV1::OutcomeUncertain,
            (Err(ServiceFailure::Cancelled | ServiceFailure::DeadlineExceeded), false, _) => {
                ServiceAuditPhaseV1::Cancelled
            }
            (Err(_), _, false) => ServiceAuditPhaseV1::Failed,
        }
    }
}

async fn acknowledge_after_begin(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    policy: &OperationRequest,
    begun: &BegunInvocation,
    mode: PromotionReceiptLossAcknowledgementMode,
) -> Attempt {
    let permit = match reserve(service, context, policy, begun).await {
        Ok(permit) => permit,
        Err(failure) => return Attempt::before_submit(Err(failure)),
    };
    let receipt = match permit.submit(mode) {
        Ok(receipt) => receipt,
        Err(error) => return Attempt::before_submit(Err(admission_failure(error))),
    };
    let (result, uncertain) = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        receipt,
    )
    .await
    {
        Ok(Ok(Ok(result))) => (Ok(result), false),
        // Nothing was written: the owner was busy or storage unavailable.
        Ok(Ok(Err(PromotionReceiptLossAcknowledgementPortError::Unavailable))) => {
            (Err(PublicError::storage_unavailable().into()), false)
        }
        // A replay found nothing recorded. The request it replays may still
        // be running, so its outcome is unknown; this replay wrote nothing.
        Ok(Ok(Err(PromotionReceiptLossAcknowledgementPortError::NotRecorded))) => {
            (Err(PublicError::outcome_unknown().into()), false)
        }
        // The record was renamed into place and may be durable.
        Ok(Ok(Err(PromotionReceiptLossAcknowledgementPortError::OutcomeUnknown))) => {
            (Err(PublicError::outcome_unknown().into()), true)
        }
        // The owner accepted the work and may have written the record; a
        // retry reports it.
        Ok(Err(PortDriverStopped)) | Err(_) => (Err(PublicError::outcome_unknown().into()), true),
    };
    Attempt {
        result,
        submitted: true,
        uncertain,
    }
}

async fn reserve(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    policy: &OperationRequest,
    begun: &BegunInvocation,
) -> ServiceResult<PromotionReceiptLossAcknowledgementPermit> {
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
    // the record is written, so a revocation in between is honoured. A
    // replay writes nothing and must not close the replayed request's
    // `Started` row, which a refused re-check would do, so it relies on the
    // authorization taken at its begin.
    if !begun.replayed() {
        let authorization = begun.reauthorize(service, context).await?;
        validate_authorization(service, &authorization, policy)?;
    }
    Ok(permit)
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

#[cfg(test)]
#[path = "promotion_receipt_operations_tests.rs"]
mod tests;
