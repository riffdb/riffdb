// The audited lost promotion-receipt acknowledgement (`ADR-0379` decision 11)
// at the service boundary: every terminal row matches what the exclusive
// owner may have done. A refusal is a typed result audited as failed, and any
// failure after the owner accepted the work is audited as uncertain and
// reported as outcome_unknown, never as a plain failure.
// req: PRT-005
use super::*;
use crate::primary_admission_test_support::{ServiceHarness, run_async};
use crate::{AdministrationApplication, PortCompletionSender, port_completion_channel};
use riffdb_errors::PublicErrorKind;
use tokio::sync::mpsc;

type Sender = PortCompletionSender<
    AcknowledgePromotionReceiptLossResult,
    PromotionReceiptLossAcknowledgementPortError,
>;
type Accepted = (PromotionReceiptLossAcknowledgementMode, Sender);

/// An owner that hands every accepted acknowledgement to the test, which
/// then completes it, drops it (a stopped driver) or leaves it pending.
struct Owner {
    accepted: mpsc::UnboundedSender<Accepted>,
}

struct Permit {
    accepted: mpsc::UnboundedSender<Accepted>,
}

impl
    crate::PortCapacityPermit<
        PromotionReceiptLossAcknowledgementMode,
        AcknowledgePromotionReceiptLossResult,
        PromotionReceiptLossAcknowledgementPortError,
    > for Permit
{
    fn submit(
        self: Box<Self>,
        mode: PromotionReceiptLossAcknowledgementMode,
    ) -> Result<
        crate::PortReceipt<
            AcknowledgePromotionReceiptLossResult,
            PromotionReceiptLossAcknowledgementPortError,
        >,
        PortAdmissionError,
    > {
        let (sender, receipt) = port_completion_channel();
        self.accepted
            .send((mode, sender))
            .map_err(|_| PortAdmissionError::Stopped)?;
        Ok(receipt)
    }
}

impl PromotionReceiptLossAcknowledgementPort for Owner {
    fn reserve_acknowledgement(
        &self,
        _control: &RequestControl,
    ) -> PortFuture<'_, PromotionReceiptLossAcknowledgementPermit, PortAdmissionError> {
        let permit: PromotionReceiptLossAcknowledgementPermit = Box::new(Permit {
            accepted: self.accepted.clone(),
        });
        Box::pin(async move { Ok(permit) })
    }
}

fn owner() -> (Arc<Owner>, mpsc::UnboundedReceiver<Accepted>) {
    let (accepted, receiver) = mpsc::unbounded_channel();
    (Arc::new(Owner { accepted }), receiver)
}

fn kind(failure: &ServiceFailure) -> Option<PublicErrorKind> {
    match failure {
        ServiceFailure::Public(public) => Some(public.kind()),
        _ => None,
    }
}

#[test]
fn completed_and_refused_acknowledgements_audit_their_exact_terminal_phase() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let mut expected = Vec::new();
        for (seed, result, terminal) in [
            (
                40,
                AcknowledgePromotionReceiptLossResult::Acknowledged,
                ServiceAuditPhaseV1::Succeeded,
            ),
            (
                41,
                AcknowledgePromotionReceiptLossResult::RefusedLedgerConflict,
                ServiceAuditPhaseV1::Failed,
            ),
        ] {
            let (context, _cancel) = h.context(seed);
            let call = service.acknowledge_promotion_receipt_loss(
                context,
                AcknowledgePromotionReceiptLossRequest::new(),
            );
            let (completed, ()) = tokio::join!(call, async {
                accepted.recv().await.unwrap().1.complete(Ok(result));
            });
            assert_eq!(completed.unwrap(), result);
            expected.push((seed, terminal));
        }
        drop(service);
        h.stop_coordinator();
        for (seed, terminal) in expected {
            assert_eq!(
                h.audit_phases(seed),
                [ServiceAuditPhaseV1::Started, terminal]
            );
        }
    });
}

#[test]
fn a_stopped_owner_after_acceptance_is_audited_as_uncertain() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let (context, _cancel) = h.context(42);
        let call = service.acknowledge_promotion_receipt_loss(
            context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        // The owner accepted the work and then stopped: the record may be
        // durable, so the outcome is unknown and a retry resolves it.
        let (completed, ()) = tokio::join!(call, async {
            drop(accepted.recv().await.unwrap().1);
        });
        let failure = completed.unwrap_err();
        assert_eq!(kind(&failure), Some(PublicErrorKind::OutcomeUnknown));
        drop(service);
        h.stop_coordinator();
        assert_eq!(
            h.audit_phases(42),
            [
                ServiceAuditPhaseV1::Started,
                ServiceAuditPhaseV1::OutcomeUncertain
            ]
        );
    });
}

#[test]
fn cancellation_after_acceptance_is_audited_as_uncertain() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let (context, cancel) = h.context(43);
        let call = service.acknowledge_promotion_receipt_loss(
            context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        let (completed, pending) = tokio::join!(call, async {
            let pending = accepted.recv().await.unwrap().1;
            cancel.cancel();
            pending
        });
        let failure = completed.unwrap_err();
        assert_eq!(kind(&failure), Some(PublicErrorKind::OutcomeUnknown));
        drop(pending);
        drop(service);
        h.stop_coordinator();
        assert_eq!(
            h.audit_phases(43),
            [
                ServiceAuditPhaseV1::Started,
                ServiceAuditPhaseV1::OutcomeUncertain
            ]
        );
    });
}

#[test]
fn a_failure_after_the_rename_is_audited_as_uncertain() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let (context, _cancel) = h.context(44);
        let call = service.acknowledge_promotion_receipt_loss(
            context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        // The owner renamed the record into place and then could not confirm
        // it: neither a retryable unavailability nor a refusal.
        let (completed, ()) = tokio::join!(call, async {
            accepted.recv().await.unwrap().1.complete(Err(
                PromotionReceiptLossAcknowledgementPortError::OutcomeUnknown,
            ));
        });
        assert_eq!(
            kind(&completed.unwrap_err()),
            Some(PublicErrorKind::OutcomeUnknown)
        );
        drop(service);
        h.stop_coordinator();
        assert_eq!(
            h.audit_phases(44),
            [
                ServiceAuditPhaseV1::Started,
                ServiceAuditPhaseV1::OutcomeUncertain
            ]
        );
    });
}

#[test]
fn a_replayed_request_rederives_its_outcome_without_a_second_terminal_row() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let mut modes = Vec::new();
        for _ in 0..2 {
            let (context, _cancel) = h.context(45);
            let call = service.acknowledge_promotion_receipt_loss(
                context,
                AcknowledgePromotionReceiptLossRequest::new(),
            );
            let (completed, ()) = tokio::join!(call, async {
                let (mode, sender) = accepted.recv().await.unwrap();
                modes.push(mode);
                sender.complete(Ok(AcknowledgePromotionReceiptLossResult::Acknowledged));
            });
            assert_eq!(
                completed.unwrap(),
                AcknowledgePromotionReceiptLossResult::Acknowledged
            );
        }
        // The second submission is a read-only replay under the first
        // request's `Started` row, which is already closed.
        assert_eq!(
            modes,
            [
                PromotionReceiptLossAcknowledgementMode::Acknowledge,
                PromotionReceiptLossAcknowledgementMode::Replay
            ]
        );
        drop(service);
        h.stop_coordinator();
        assert_eq!(
            h.audit_phases(45),
            [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded]
        );
    });
}
