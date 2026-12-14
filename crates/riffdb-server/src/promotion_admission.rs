//! Bounded, graph-independent handoff to the exclusive daemon promotion owner.
//!
//! Admission persists only external audit. It cannot drain a receiver, validate
//! TLS proof, mutate a database, or publish source readiness.

use std::sync::Arc;

use riffdb_policy::AuthorizedReplicationPromotionPreparation;
use riffdb_service::{
    FollowerPromotionAdmission, FollowerPromotionCoordinatorPort, FollowerPromotionPortError,
    FollowerPromotionSubmission, PortAdmissionError, PortCompletionSender, PortReceipt,
    PromoteFollowerResult, port_completion_channel,
};
use riffdb_storage_api::{
    AuditPrincipalV1, ReplicationPromotionFailureV1 as Failure,
    ReplicationPromotionReceiptV1 as Receipt, ReplicationPromotionStepV1 as Step, StorageError,
    StorageErrorKind,
};
#[cfg(test)]
use riffdb_storage_redb::RedbMaintenanceStorage;
use riffdb_types::{Environment, ReplicationFollowerAuditTargetV1, ServiceIngressKindV1};
use tokio::sync::mpsc;

type Completion = PortCompletionSender<PromoteFollowerResult, FollowerPromotionPortError>;

/// Contains only a bounded sender; it cannot keep a reader or old graph alive.
pub(crate) struct PromotionController {
    sender: mpsc::Sender<PromotionTrigger>,
}

impl PromotionController {
    pub(crate) fn channel() -> (Arc<Self>, mpsc::Receiver<PromotionTrigger>) {
        let (sender, receiver) = mpsc::channel(1);
        (Arc::new(Self { sender }), receiver)
    }
}

impl FollowerPromotionCoordinatorPort for PromotionController {
    fn submit(
        &self,
        submission: FollowerPromotionSubmission,
    ) -> Result<PortReceipt<PromoteFollowerResult, FollowerPromotionPortError>, PortAdmissionError>
    {
        let permit = self.sender.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => PortAdmissionError::Unavailable,
            mpsc::error::TrySendError::Closed(_) => PortAdmissionError::Stopped,
        })?;
        let (completion, receipt) = port_completion_channel();
        permit.send(PromotionTrigger::Explicit {
            submission: Box::new(submission),
            completion,
        });
        Ok(receipt)
    }
}

impl PromotionController {
    /// Submits a control-plane designation promotion (ADR-0405 decision 5).
    /// The owner admits one promotion at a time; a busy or stopped owner
    /// refuses, and the control plane gives its term up.
    pub(crate) fn submit_designation(
        &self,
        designated: DesignatedPromotion,
    ) -> Result<tokio::sync::oneshot::Receiver<bool>, PortAdmissionError> {
        let permit = self.sender.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => PortAdmissionError::Unavailable,
            mpsc::error::TrySendError::Closed(_) => PortAdmissionError::Stopped,
        })?;
        let (completion, receiver) = tokio::sync::oneshot::channel();
        permit.send(PromotionTrigger::Designated {
            designated: Box::new(designated),
            completion,
        });
        Ok(receiver)
    }

    /// Submits a prepared-cutover drain before control-plane designation
    /// (`ADR-0380` decision 14, `ADR-0387` annex 4.2): stops the follower,
    /// commits `C` from its durable `RDBOMPV1` marker, renames (retaining the
    /// marker), restarts silent-at-`C`, and returns the drained frontier at
    /// `C`.
    pub(crate) fn submit_prepared_cutover_drain(
        &self,
    ) -> Result<
        tokio::sync::oneshot::Receiver<Option<riffdb_replication::ControlFrontierPosition>>,
        PortAdmissionError,
    > {
        let permit = self.sender.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => PortAdmissionError::Unavailable,
            mpsc::error::TrySendError::Closed(_) => PortAdmissionError::Stopped,
        })?;
        let (completion, receiver) = tokio::sync::oneshot::channel();
        permit.send(PromotionTrigger::DrainPreparedCutover { completion });
        Ok(receiver)
    }
}

/// This node's own applied latest `Fork` and every frontier report its
/// ranking used, held by the control plane for the term (ADR-0405).
pub(crate) struct DesignatedPromotion {
    pub(crate) cluster_id: riffdb_storage_api::control_store::ControlClusterIdV1,
    pub(crate) designation: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
    pub(crate) reports: std::collections::BTreeMap<
        riffdb_storage_api::control_store::ControlNodeIdV1,
        riffdb_storage_api::control_store::ControlReportDigestInputV1,
    >,
    /// Whom the attempt receipt names (ADR-0387 Amendment 3 item 6).
    pub(crate) initiator: riffdb_replication::ControlPromotionInitiator,
}

pub(crate) enum PromotionTrigger {
    Explicit {
        submission: Box<FollowerPromotionSubmission>,
        completion: Completion,
    },
    /// A control-plane designation promotion; it completes with whether the
    /// cutover committed and the primary graph was installed.
    Designated {
        designated: Box<DesignatedPromotion>,
        completion: tokio::sync::oneshot::Sender<bool>,
    },
    /// A prepared designee's pre-designation drain (`ADR-0380` decision 14,
    /// `ADR-0387` annex 4.2 / U11): commits `C` from the durable `RDBOMPV1`
    /// marker, renames (retaining the marker), and restarts silent-at-`C`.
    DrainPreparedCutover {
        completion:
            tokio::sync::oneshot::Sender<Option<riffdb_replication::ControlFrontierPosition>>,
    },
}

/// Freshly allowed request plus durable external Attempted evidence. The daemon
/// must still obtain authenticated fence proof before drain, reauthorize from
/// drained current capability facts, and freeze the exact checked selection.
pub(crate) struct AuditedPromotion {
    pub(crate) attempt: Receipt,
    pub(crate) authorization: Box<AuthorizedReplicationPromotionPreparation>,
    pub(crate) ingress: ServiceIngressKindV1,
    pub(crate) completion: Completion,
}

impl PromotionTrigger {
    /// Returns the explicit promotion operation identifier when this trigger
    /// carries an operator promotion submission.
    #[must_use]
    pub(crate) fn explicit_operation_id(
        &self,
    ) -> Option<riffdb_types::ReplicationPromotionOperationId> {
        match self {
            Self::Explicit { submission, .. } => Some(submission.request().operation_id()),
            Self::Designated { .. } | Self::DrainPreparedCutover { .. } => None,
        }
    }

    /// Called by the sole lifecycle owner before changing ordinary admission.
    /// A storage error requires quarantine: even an initial receipt publication
    /// may be uncertain. No receiver or reader has been changed by this method.
    pub(crate) fn audit(
        self,
        storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
        expected_target: ReplicationFollowerAuditTargetV1,
        environment: &Environment,
    ) -> Result<Option<AuditedPromotion>, StorageError> {
        self.audit_scoped(storage, expected_target, environment, None)
    }

    pub(crate) fn audit_retry(
        self,
        storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
        request: riffdb_service::PromoteFollowerRequest,
        environment: &Environment,
    ) -> Result<Option<AuditedPromotion>, StorageError> {
        self.audit_scoped(storage, request.target(), environment, Some(request))
    }

    fn audit_scoped(
        self,
        storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
        expected_target: ReplicationFollowerAuditTargetV1,
        environment: &Environment,
        retry: Option<riffdb_service::PromoteFollowerRequest>,
    ) -> Result<Option<AuditedPromotion>, StorageError> {
        let Self::Explicit {
            submission,
            completion,
        } = self
        else {
            // A designation is never audited as an operator attempt. Here an
            // operator attempt is pending, so no second attempt starts
            // (ADR-0405 decision 6); the dropped completion answers that it
            // did not promote, and the control plane gives its term up.
            return Ok(None);
        };
        let (request, request_id, principal, ingress, admission) = submission.into_parts();
        let admission =
            if request.is_designation() || retry.is_some_and(|expected| expected != request) {
                // ADR-0405 decision 2: the designation convention (a fence
                // operation id equal to the operation id) is never an operator
                // request, whatever the principal; it is denied and audited.
                // This host admits fresh authentication solely for the frozen
                // operation. Record other invocations without reserving a second
                // operation or revealing the frozen selection.
                FollowerPromotionAdmission::Denied
            } else {
                admission
            };
        let mut attempt = Receipt::attempted(
            request,
            request_id,
            AuditPrincipalV1::new(
                principal.principal_id().clone(),
                principal.actor_kind(),
                principal.capability_id(),
                principal.capability_revision(),
            ),
            // Required approval is refused by the accepted current policy model;
            // untrusted caller claims cannot create an approval identity here.
            None,
            principal.authenticated_at(),
        );
        let prepared = (|| {
            let inventory = storage.ordinary_ref().promotion_receipts()?;
            // A transport request ID cannot acquire a second actor or lifecycle.
            // Its retained row is not replaced by newly authenticated facts.
            if inventory
                .receipts()
                .iter()
                .any(|row| row.request_id() == request_id)
            {
                return Ok((
                    None,
                    Some((
                        Step::Denied(Failure::SelectionConflict),
                        FollowerPromotionPortError::SelectionConflict,
                    )),
                ));
            }
            let (authorization, terminal) = match admission {
                FollowerPromotionAdmission::Denied => (
                    None,
                    Some((
                        Step::Denied(Failure::AuthorizationDenied),
                        FollowerPromotionPortError::AuthorizationDenied,
                    )),
                ),
                FollowerPromotionAdmission::Unavailable => (
                    None,
                    Some((
                        if inventory
                            .request_for(request.operation_id())
                            .is_some_and(|original| original != request)
                        {
                            // Retain the conflicting authenticated attempt without
                            // exposing selection facts when current policy failed.
                            Step::Denied(Failure::SelectionConflict)
                        } else {
                            Step::FailedClosed(Failure::StorageUnavailable)
                        },
                        FollowerPromotionPortError::Unavailable,
                    )),
                ),
                FollowerPromotionAdmission::Authorized(authorization) => {
                    if authorization.request() != request
                        || authorization.principal() != &principal
                        || authorization.environment() != environment
                        || !matches!(
                            ingress,
                            ServiceIngressKindV1::Grpc
                                | ServiceIngressKindV1::InProcessTestComparison
                        )
                    {
                        (
                            None,
                            Some((
                                Step::FailedClosed(Failure::StorageUnavailable),
                                FollowerPromotionPortError::Unavailable,
                            )),
                        )
                    } else if inventory
                        .request_for(request.operation_id())
                        .is_some_and(|original| original != request)
                    {
                        (
                            None,
                            Some((
                                Step::Denied(Failure::SelectionConflict),
                                FollowerPromotionPortError::SelectionConflict,
                            )),
                        )
                    } else if request.target() != expected_target {
                        (
                            None,
                            Some((
                                Step::FailedClosed(Failure::FenceInvalid),
                                FollowerPromotionPortError::Unavailable,
                            )),
                        )
                    } else {
                        (Some(authorization), None)
                    }
                }
            };
            if let Some((step, _)) = terminal {
                if matches!(step, Step::FailedClosed(_)) {
                    // The existing ledger permits a new terminal denial in one
                    // publication. A failed attempt must first durably exist;
                    // terminal failure monotonically extends that original row.
                    storage.persist_promotion_receipt(&attempt)?;
                }
                attempt
                    .advance(step)
                    .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
            }
            // A conflicting request enters atomically with Denied. Its bare
            // Attempted phase must never replace the frozen operation request.
            storage.persist_promotion_receipt(&attempt)?;
            Ok((authorization, terminal))
        })();
        match prepared {
            Ok((Some(authorization), None)) => Ok(Some(AuditedPromotion {
                attempt,
                authorization,
                ingress,
                completion,
            })),
            Ok((None, Some((_, failure)))) => {
                completion.complete(Err(failure));
                Ok(None)
            }
            Ok(_) => {
                completion.complete(Err(FollowerPromotionPortError::Unavailable));
                Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ))
            }
            Err(error) => {
                completion.complete(Err(FollowerPromotionPortError::Unavailable));
                Err(error)
            }
        }
    }
}

#[cfg(test)]
#[path = "promotion_admission_tests.rs"]
mod tests;
