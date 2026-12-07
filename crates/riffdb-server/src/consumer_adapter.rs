//! Production adapter for the service-owned durable consumer coordinator.

use std::sync::Arc;

use riffdb_commit::{AdministrationClock, prepare_write_ahead_audit_intent};
use riffdb_service::{
    BoxPortCapacityPermit, EventConsumerCheckpoint, EventConsumerLeaseValidation,
    EventConsumerMutationResult, EventConsumerPort, EventConsumerPortError,
    EventConsumerPortIdentity, EventConsumerPortLease, EventConsumerPortRequest,
    EventConsumerPortResponse, EventConsumerStatus, PortAdmissionError, PortFuture, RequestControl,
};
use riffdb_storage_api::{
    ConsumerAcknowledgementLeaseV1, ConsumerCheckpointV1, CoordinateConsumerAcknowledgementBatchV1,
    CoordinateConsumerAcknowledgementV1, CoordinateConsumerLeaseV1,
    CoordinateConsumerNegativeAcknowledgementV1, CoordinatedConsumerLeaseValidationV1,
    CoordinatedConsumerStatusV1, EventConsumerIdentityV1, EventConsumerTransitionResultV1,
    StorageErrorKind, coordinate_consumer_acknowledgement, coordinate_consumer_lease,
    coordinate_consumer_lease_validation, coordinate_consumer_negative_acknowledgement,
    coordinate_consumer_retire, coordinate_consumer_seek, coordinate_consumer_status,
};
use riffdb_storage_redb::{
    EventConsumerAcknowledgementBatchV1, EventConsumerAcknowledgementEvaluationV1,
    ProtectedEventConsumerLeaseV1, ProtectedEventConsumerLeaseValidationResultV1,
    ProtectedEventConsumerLeaseValidationV1, ProtectedEventConsumerResolutionV1,
};
use riffdb_types::DatabaseId;

use crate::port_driver::{BlockingPortDriver, BlockingPortExecutor};
use crate::storage::SharedRedbOperationalPorts;

/// Bounded blocking adapter over the one activated storage bundle.
pub(crate) struct ServerEventConsumerPort {
    executor: BlockingPortExecutor<
        EventConsumerPortRequest,
        EventConsumerPortResponse,
        EventConsumerPortError,
    >,
}

impl ServerEventConsumerPort {
    pub(crate) fn new(
        storage: SharedRedbOperationalPorts,
        database_id: DatabaseId,
        administration_clock: Arc<dyn AdministrationClock>,
        driver: &BlockingPortDriver,
    ) -> Self {
        let executor = driver.executor(move |request| {
            coordinate_request(
                storage.clone(),
                database_id,
                administration_clock.as_ref(),
                request,
            )
        });
        Self { executor }
    }
}

impl EventConsumerPort for ServerEventConsumerPort {
    fn reserve_event_consumer<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            EventConsumerPortRequest,
            EventConsumerPortResponse,
            EventConsumerPortError,
        >,
        PortAdmissionError,
    > {
        Box::pin(self.executor.reserve_async(control))
    }
}

impl std::fmt::Debug for ServerEventConsumerPort {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ServerEventConsumerPort([REDACTED])")
    }
}

fn coordinate_request(
    mut storage: SharedRedbOperationalPorts,
    database_id: DatabaseId,
    administration_clock: &dyn AdministrationClock,
    request: EventConsumerPortRequest,
) -> Result<EventConsumerPortResponse, EventConsumerPortError> {
    match request {
        EventConsumerPortRequest::Inspect { identity } => {
            let identity = storage_identity(database_id, identity);
            coordinate_consumer_status(&storage, &identity)
                .map(|status| EventConsumerPortResponse::Status(status.map(service_status)))
                .map_err(map_storage)
        }
        EventConsumerPortRequest::ValidateLease {
            identity,
            partition_hash,
            event_id,
            attempt,
            token,
            history_incarnation,
            observed_at,
        } => coordinate_consumer_lease_validation(
            &storage,
            &storage_identity(database_id, identity),
            partition_hash,
            event_id,
            attempt,
            token,
            history_incarnation,
            observed_at,
        )
        .map(|result| EventConsumerPortResponse::LeaseValidation(service_lease_validation(result)))
        .map_err(map_storage),
        EventConsumerPortRequest::ProtectedValidateLease {
            identity,
            partition_hash,
            event_id,
            attempt,
            token,
            history_incarnation,
            observed_at,
            policy,
        } => {
            let admission = storage
                .query_executor()
                .authorize_event_candidates(&[event_id], observed_at, &policy)
                .map_err(map_query_execution)?;
            let riffdb_query_executor::EventCandidateAuthorizationV1::Authorized(admission) =
                admission
            else {
                return Ok(EventConsumerPortResponse::LeaseValidation(
                    EventConsumerLeaseValidation::Denied,
                ));
            };
            storage
                .validate_protected_event_consumer_lease(ProtectedEventConsumerLeaseValidationV1 {
                    identity: storage_identity(database_id, identity),
                    partition_hash,
                    event_id,
                    attempt,
                    token,
                    history_incarnation,
                    observed_at,
                    admission: *admission,
                })
                .map(|result| {
                    EventConsumerPortResponse::LeaseValidation(match result {
                        ProtectedEventConsumerLeaseValidationResultV1::Validation(validation) => {
                            service_lease_validation(validation)
                        }
                        ProtectedEventConsumerLeaseValidationResultV1::Denied => {
                            EventConsumerLeaseValidation::Denied
                        }
                    })
                })
                .map_err(map_storage)
        }
        EventConsumerPortRequest::Lease {
            identity,
            partition_hash,
            history_incarnation,
            observed_at,
            expires_at,
            selected_events,
            scanned_upper,
            tokens,
            batch_limit,
            in_flight_limit,
        } => {
            let result = coordinate_consumer_lease(
                &mut storage,
                CoordinateConsumerLeaseV1 {
                    identity: storage_identity(database_id, identity),
                    partition_hash,
                    history_incarnation,
                    observed_at,
                    expires_at,
                    selected_events,
                    scanned_upper,
                    tokens,
                    batch_limit,
                    in_flight_limit,
                },
            )
            .map_err(map_storage)?;
            Ok(EventConsumerPortResponse::Leased {
                result: mutation_result(result.transition),
                leases: result
                    .leases
                    .into_iter()
                    .map(|lease| EventConsumerPortLease {
                        event_id: lease.event_id,
                        attempt: lease.attempt,
                        token: lease.token,
                        expires_at: lease.expires_at,
                    })
                    .collect(),
                status: result.status.map(service_status),
            })
        }
        EventConsumerPortRequest::ProtectedLease {
            identity,
            partition_hash,
            history_incarnation,
            observed_at,
            expires_at,
            selected_events,
            scanned_upper,
            tokens,
            batch_limit,
            in_flight_limit,
            policy,
        } => {
            let admission = storage
                .query_executor()
                .authorize_event_candidates(&selected_events, observed_at, &policy)
                .map_err(map_query_execution)?;
            let riffdb_query_executor::EventCandidateAuthorizationV1::Authorized(admission) =
                admission
            else {
                let identity = storage_identity(database_id, identity);
                let status = coordinate_consumer_status(&storage, &identity)
                    .map_err(map_storage)?
                    .map(service_status);
                return Ok(EventConsumerPortResponse::Leased {
                    result: EventConsumerMutationResult::StateChanged,
                    leases: Vec::new(),
                    status,
                });
            };
            let result = storage
                .coordinate_protected_event_consumer_lease(ProtectedEventConsumerLeaseV1 {
                    identity: storage_identity(database_id, identity),
                    partition_hash,
                    history_incarnation,
                    observed_at,
                    expires_at,
                    selected_events,
                    scanned_upper,
                    tokens,
                    batch_limit,
                    in_flight_limit,
                    admission: *admission,
                })
                .map_err(map_storage)?;
            Ok(EventConsumerPortResponse::Leased {
                result: mutation_result(result.transition),
                leases: result
                    .leases
                    .into_iter()
                    .map(|lease| EventConsumerPortLease {
                        event_id: lease.event_id,
                        attempt: lease.attempt,
                        token: lease.token,
                        expires_at: lease.expires_at,
                    })
                    .collect(),
                status: result.status.map(service_status),
            })
        }
        EventConsumerPortRequest::ProtectedAcknowledge {
            identity,
            event_id,
            token,
            history_incarnation,
            observed_at,
            selected_prefix,
            policy,
        } => {
            let admission = storage
                .query_executor()
                .authorize_event_candidates(&[event_id], observed_at, &policy)
                .map_err(map_query_execution)?;
            let riffdb_query_executor::EventCandidateAuthorizationV1::Authorized(admission) =
                admission
            else {
                return Ok(EventConsumerPortResponse::Mutated(
                    EventConsumerMutationResult::StateChanged,
                ));
            };
            storage
                .coordinate_protected_event_consumer_resolution(
                    ProtectedEventConsumerResolutionV1 {
                        acknowledgement: CoordinateConsumerAcknowledgementV1 {
                            identity: storage_identity(database_id, identity),
                            event_id,
                            token,
                            history_incarnation,
                            observed_at,
                            selected_prefix,
                        },
                        retry_at: None,
                        admission: *admission,
                    },
                )
                .map(|result| EventConsumerPortResponse::Mutated(mutation_result(result)))
                .map_err(map_storage)
        }
        EventConsumerPortRequest::ProtectedNegativeAcknowledge {
            identity,
            event_id,
            token,
            observed_at,
            eligible_at,
            selected_prefix,
            policy,
        } => {
            let admission = storage
                .query_executor()
                .authorize_event_candidates(&[event_id], observed_at, &policy)
                .map_err(map_query_execution)?;
            let riffdb_query_executor::EventCandidateAuthorizationV1::Authorized(admission) =
                admission
            else {
                return Ok(EventConsumerPortResponse::Mutated(
                    EventConsumerMutationResult::StateChanged,
                ));
            };
            storage
                .coordinate_protected_event_consumer_resolution(
                    ProtectedEventConsumerResolutionV1 {
                        acknowledgement: CoordinateConsumerAcknowledgementV1 {
                            identity: storage_identity(database_id, identity),
                            event_id,
                            token,
                            history_incarnation: 0,
                            observed_at,
                            selected_prefix,
                        },
                        retry_at: Some(eligible_at),
                        admission: *admission,
                    },
                )
                .map(|result| EventConsumerPortResponse::Mutated(mutation_result(result)))
                .map_err(map_storage)
        }
        EventConsumerPortRequest::Acknowledge {
            identity,
            event_id,
            token,
            history_incarnation,
            observed_at,
            selected_prefix,
        } => coordinate_consumer_acknowledgement(
            &mut storage,
            CoordinateConsumerAcknowledgementV1 {
                identity: storage_identity(database_id, identity),
                event_id,
                token,
                history_incarnation,
                observed_at,
                selected_prefix,
            },
        )
        .map(|result| EventConsumerPortResponse::Mutated(mutation_result(result)))
        .map_err(map_storage),
        EventConsumerPortRequest::AcknowledgeBatch {
            identity,
            consumer_found,
            leases,
            history_incarnation,
            observed_at,
            prefix_after,
            selected_prefix,
            policy,
            started_audit,
            succeeded_audit,
        } => {
            let started_intent =
                prepare_write_ahead_audit_intent(administration_clock, started_audit.as_ref())
                    .map_err(|error| match error {
                        riffdb_commit::AdministrationAuditExecutionError::Clock(_) => {
                            EventConsumerPortError::Unavailable
                        }
                        _ => EventConsumerPortError::Integrity,
                    })?;
            let succeeded_intent =
                prepare_write_ahead_audit_intent(administration_clock, succeeded_audit.as_ref())
                    .map_err(|error| match error {
                        riffdb_commit::AdministrationAuditExecutionError::Clock(_) => {
                            EventConsumerPortError::Unavailable
                        }
                        _ => EventConsumerPortError::Integrity,
                    })?;
            let prefix_after = storage_checkpoint(prefix_after);
            // A protected consumer's leases above the prefix's checkpoint are
            // authorized under current row policy; storage re-checks the
            // admission inside its writer-lease fence.
            let evaluation = if !consumer_found {
                EventConsumerAcknowledgementEvaluationV1::NotFound
            } else {
                match policy {
                    None => EventConsumerAcknowledgementEvaluationV1::Evaluate { admission: None },
                    Some(policy) => {
                        let above = leases
                            .iter()
                            .map(|lease| lease.event_id())
                            .filter(|event_id| prefix_after.precedes(*event_id))
                            .collect::<Vec<_>>();
                        if above.is_empty() {
                            EventConsumerAcknowledgementEvaluationV1::Evaluate { admission: None }
                        } else {
                            let admission = storage
                                .query_executor()
                                .authorize_event_candidates(&above, observed_at, &policy)
                                .map_err(map_query_execution)?;
                            match admission {
                                riffdb_query_executor::EventCandidateAuthorizationV1::Authorized(
                                    admission,
                                ) => EventConsumerAcknowledgementEvaluationV1::Evaluate {
                                    admission: Some(admission),
                                },
                                _ => EventConsumerAcknowledgementEvaluationV1::PolicyStateChanged,
                            }
                        }
                    }
                }
            };
            storage
                .coordinate_event_consumer_acknowledgement_batch(
                    EventConsumerAcknowledgementBatchV1 {
                        acknowledgement: CoordinateConsumerAcknowledgementBatchV1 {
                            identity: storage_identity(database_id, identity),
                            leases: leases
                                .iter()
                                .map(|lease| ConsumerAcknowledgementLeaseV1 {
                                    event_id: lease.event_id(),
                                    token: lease.token(),
                                })
                                .collect(),
                            history_incarnation,
                            observed_at,
                            prefix_after,
                            selected_prefix,
                        },
                        evaluation,
                        started_audit: started_intent,
                        succeeded_audit: succeeded_intent,
                    },
                )
                .map(|results| {
                    EventConsumerPortResponse::Acknowledged(
                        results.into_iter().map(mutation_result).collect(),
                    )
                })
                .map_err(map_storage)
        }
        EventConsumerPortRequest::NegativeAcknowledge {
            identity,
            event_id,
            token,
            observed_at,
            eligible_at,
            selected_prefix,
        } => coordinate_consumer_negative_acknowledgement(
            &mut storage,
            CoordinateConsumerNegativeAcknowledgementV1 {
                identity: storage_identity(database_id, identity),
                event_id,
                token,
                observed_at,
                eligible_at,
                selected_prefix,
            },
        )
        .map(|result| EventConsumerPortResponse::Mutated(mutation_result(result)))
        .map_err(map_storage),
        EventConsumerPortRequest::Seek {
            identity,
            checkpoint,
        } => coordinate_consumer_seek(
            &mut storage,
            &storage_identity(database_id, identity),
            storage_checkpoint(checkpoint),
        )
        .map(|result| EventConsumerPortResponse::Mutated(mutation_result(result)))
        .map_err(map_storage),
        EventConsumerPortRequest::Retire { identity } => {
            coordinate_consumer_retire(&mut storage, &storage_identity(database_id, identity))
                .map(|result| EventConsumerPortResponse::Mutated(mutation_result(result)))
                .map_err(map_storage)
        }
    }
}

fn storage_identity(
    database_id: DatabaseId,
    identity: EventConsumerPortIdentity,
) -> EventConsumerIdentityV1 {
    match identity.principal {
        Some(principal) => EventConsumerIdentityV1::new_for_principal(
            database_id,
            identity.module_hash,
            identity.operation_name,
            identity.parameter_hash,
            identity.consumer_name,
            principal,
        ),
        None => EventConsumerIdentityV1::new(
            database_id,
            identity.module_hash,
            identity.operation_name,
            identity.parameter_hash,
            identity.consumer_name,
        ),
    }
}

const fn storage_checkpoint(checkpoint: EventConsumerCheckpoint) -> ConsumerCheckpointV1 {
    match checkpoint {
        EventConsumerCheckpoint::BeforeFirst => ConsumerCheckpointV1::BeforeFirst,
        EventConsumerCheckpoint::After(event_id) => ConsumerCheckpointV1::After(event_id),
    }
}

fn service_status(status: CoordinatedConsumerStatusV1) -> EventConsumerStatus {
    EventConsumerStatus::new(
        status.revision,
        match status.checkpoint {
            ConsumerCheckpointV1::BeforeFirst => EventConsumerCheckpoint::BeforeFirst,
            ConsumerCheckpointV1::After(event_id) => EventConsumerCheckpoint::After(event_id),
        },
        status.history_incarnation,
        status.live_leases,
        status.retries,
        status.dead_letters,
    )
}

const fn service_lease_validation(
    result: CoordinatedConsumerLeaseValidationV1,
) -> EventConsumerLeaseValidation {
    match result {
        CoordinatedConsumerLeaseValidationV1::Live => EventConsumerLeaseValidation::Live,
        CoordinatedConsumerLeaseValidationV1::NotFound => EventConsumerLeaseValidation::NotFound,
        CoordinatedConsumerLeaseValidationV1::Stale => EventConsumerLeaseValidation::Stale,
        CoordinatedConsumerLeaseValidationV1::Expired => EventConsumerLeaseValidation::Expired,
    }
}

const fn mutation_result(result: EventConsumerTransitionResultV1) -> EventConsumerMutationResult {
    match result {
        EventConsumerTransitionResultV1::Applied => EventConsumerMutationResult::Applied,
        EventConsumerTransitionResultV1::StateChanged => EventConsumerMutationResult::StateChanged,
        EventConsumerTransitionResultV1::NotFound => EventConsumerMutationResult::NotFound,
        EventConsumerTransitionResultV1::OutstandingLease => {
            EventConsumerMutationResult::OutstandingLease
        }
        EventConsumerTransitionResultV1::StaleLease => EventConsumerMutationResult::StaleLease,
        EventConsumerTransitionResultV1::LeaseExpired => EventConsumerMutationResult::LeaseExpired,
        EventConsumerTransitionResultV1::AlreadyResolved => {
            EventConsumerMutationResult::AlreadyResolved
        }
    }
}

fn map_storage(error: riffdb_storage_api::StorageError) -> EventConsumerPortError {
    // A refusal before durability for storage capacity keeps its cause
    // (`ADR-0420` decision 8); an uncertain commit stays uncertain.
    if let Some(reason) = error.capacity_refusal()
        && error.kind() == StorageErrorKind::Unavailable
    {
        return EventConsumerPortError::StorageCapacity(reason);
    }
    match error.kind() {
        StorageErrorKind::Unavailable | StorageErrorKind::LimitExceeded => {
            EventConsumerPortError::Unavailable
        }
        StorageErrorKind::RequestConflict => EventConsumerPortError::RequestConflict,
        StorageErrorKind::CommitStatusUnknown => EventConsumerPortError::OutcomeUnknown,
        _ => EventConsumerPortError::Integrity,
    }
}

fn map_query_execution(
    error: riffdb_query_executor::QueryExecutionError,
) -> EventConsumerPortError {
    match error {
        riffdb_query_executor::QueryExecutionError::BackendUnavailable => {
            EventConsumerPortError::Unavailable
        }
        _ => EventConsumerPortError::Integrity,
    }
}

#[cfg(test)]
mod tests {
    use riffdb_storage_api::{StorageCapacityRefusal, StorageError};

    use super::*;

    /// A consumer transition storage refuses for capacity keeps its cause
    /// through the port: never the bare `Unavailable` the service answers as
    /// `StorageUnavailable` (`ADR-0420` decision 8).
    // req: TXN-042
    #[test]
    fn a_capacity_refusal_keeps_its_cause_through_the_consumer_port() {
        for reason in [
            StorageCapacityRefusal::OverlayCeiling,
            StorageCapacityRefusal::StorageExhausted,
        ] {
            let mapped = map_storage(StorageError::capacity_refused(reason));
            assert_eq!(mapped, EventConsumerPortError::StorageCapacity(reason));
        }
        assert_eq!(
            map_storage(StorageError::new(StorageErrorKind::Unavailable, None)),
            EventConsumerPortError::Unavailable
        );
    }
}
