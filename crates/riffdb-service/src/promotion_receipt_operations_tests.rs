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

#[test]
fn a_duplicate_of_an_in_flight_request_leaves_its_start_open() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let (original_context, _original_cancel) = h.context(46);
        let original = service.acknowledge_promotion_receipt_loss(
            original_context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        // The original's job runs on its own: the owner accepts it and holds
        // it there.
        let (mode, held) = accepted.recv().await.unwrap();
        assert_eq!(mode, PromotionReceiptLossAcknowledgementMode::Acknowledge);
        // A duplicate replays under the original's open start and finds
        // nothing recorded yet.
        let (duplicate_context, _duplicate_cancel) = h.context(46);
        let duplicate = service.acknowledge_promotion_receipt_loss(
            duplicate_context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        let (duplicate, ()) = tokio::join!(duplicate, async {
            let (mode, replay) = accepted.recv().await.unwrap();
            assert_eq!(mode, PromotionReceiptLossAcknowledgementMode::Replay);
            replay.complete(Err(
                PromotionReceiptLossAcknowledgementPortError::NotRecorded,
            ));
        });
        assert_eq!(
            kind(&duplicate.unwrap_err()),
            Some(PublicErrorKind::OutcomeUnknown),
            "the original may still write"
        );
        // The original then writes the record and appends the only terminal
        // row.
        held.complete(Ok(AcknowledgePromotionReceiptLossResult::Acknowledged));
        assert_eq!(
            original.await.unwrap(),
            AcknowledgePromotionReceiptLossResult::Acknowledged
        );
        // A later replay reports the recorded outcome and appends nothing.
        let (context, _cancel) = h.context(46);
        let call = service.acknowledge_promotion_receipt_loss(
            context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        let (completed, ()) = tokio::join!(call, async {
            let (mode, sender) = accepted.recv().await.unwrap();
            assert_eq!(mode, PromotionReceiptLossAcknowledgementMode::Replay);
            sender.complete(Ok(AcknowledgePromotionReceiptLossResult::Acknowledged));
        });
        assert_eq!(
            completed.unwrap(),
            AcknowledgePromotionReceiptLossResult::Acknowledged
        );
        drop(service);
        h.stop_coordinator();
        assert_eq!(
            h.audit_phases(46),
            [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded]
        );
    });
}

#[test]
fn an_unavailable_or_refused_replay_leaves_the_in_flight_start_open() {
    for (seed, replayed, expected) in [
        (
            47,
            Err(PromotionReceiptLossAcknowledgementPortError::Unavailable),
            Err(PublicErrorKind::StorageUnavailable),
        ),
        (
            48,
            Ok(AcknowledgePromotionReceiptLossResult::RefusedLedgerConflict),
            Ok(AcknowledgePromotionReceiptLossResult::RefusedLedgerConflict),
        ),
    ] {
        run_async(async move {
            let mut h = ServiceHarness::operations();
            let (port, mut accepted) = owner();
            let service = h.promotion_receipt_owner(port);
            let (context, _cancel) = h.context(seed);
            let original = service.acknowledge_promotion_receipt_loss(
                context,
                AcknowledgePromotionReceiptLossRequest::new(),
            );
            let (mode, held) = accepted.recv().await.unwrap();
            assert_eq!(mode, PromotionReceiptLossAcknowledgementMode::Acknowledge);
            let (context, _cancel) = h.context(seed);
            let duplicate = service.acknowledge_promotion_receipt_loss(
                context,
                AcknowledgePromotionReceiptLossRequest::new(),
            );
            let (duplicate, ()) = tokio::join!(duplicate, async {
                let (mode, replay) = accepted.recv().await.unwrap();
                assert_eq!(mode, PromotionReceiptLossAcknowledgementMode::Replay);
                replay.complete(replayed);
            });
            assert_eq!(
                duplicate.map_err(|failure| kind(&failure).unwrap()),
                expected
            );
            held.complete(Ok(AcknowledgePromotionReceiptLossResult::Acknowledged));
            assert_eq!(
                original.await.unwrap(),
                AcknowledgePromotionReceiptLossResult::Acknowledged
            );
            drop(service);
            h.stop_coordinator();
            assert_eq!(
                h.audit_phases(seed),
                [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
                "the replay appended nothing; the original closed its own start"
            );
        });
    }
}

#[test]
fn another_principal_reusing_a_request_id_is_refused_without_reading_state() {
    run_async(async {
        let mut h = ServiceHarness::operations();
        let (port, mut accepted) = owner();
        let service = h.promotion_receipt_owner(port);
        let (context, _cancel) = h.context(49);
        let original = service.acknowledge_promotion_receipt_loss(
            context,
            AcknowledgePromotionReceiptLossRequest::new(),
        );
        let (mode, held) = accepted.recv().await.unwrap();
        assert_eq!(mode, PromotionReceiptLossAcknowledgementMode::Acknowledge);

        let other = h.policy.install_second_principal(Vec::new());
        let (context, _cancel) = h.context_as(
            49,
            std::time::Instant::now() + std::time::Duration::from_secs(2),
            other,
        );
        let reused = service
            .acknowledge_promotion_receipt_loss(
                context,
                AcknowledgePromotionReceiptLossRequest::new(),
            )
            .await;
        assert_eq!(
            reused.map_err(|failure| kind(&failure)),
            Err(Some(PublicErrorKind::IdempotencyKeyReuse))
        );
        assert!(
            accepted.try_recv().is_err(),
            "the owner was never asked to read or change anything"
        );

        held.complete(Ok(AcknowledgePromotionReceiptLossResult::Acknowledged));
        assert_eq!(
            original.await.unwrap(),
            AcknowledgePromotionReceiptLossResult::Acknowledged
        );
        drop(service);
        h.stop_coordinator();
        assert_eq!(
            h.audit_phases(49),
            [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
            "the reuse wrote no row and left the original's start to it"
        );
    });
}
