//! Production adapter for the service-owned durable consumer coordinator.

use std::sync::Arc;

use riffdb_commit::{AdministrationClock, prepare_write_ahead_audit_intent};
use riffdb_query_executor::EventRankHiddenObservations;
use riffdb_service::{
    BoxPortCapacityPermit, EventConsumerAcknowledgementObservation, EventConsumerCheckpoint,
    EventConsumerLeaseValidation, EventConsumerMutationResult, EventConsumerPort,
    EventConsumerPortError, EventConsumerPortIdentity, EventConsumerPortLease,
    EventConsumerPortRequest, EventConsumerPortResponse, EventConsumerStatus, PortAdmissionError,
    PortFuture, RequestControl,
};
use riffdb_storage_api::{
    ConsumerAcknowledgementLeaseV1, ConsumerCheckpointV1, CoordinateConsumerAcknowledgementBatchV1,
    CoordinateConsumerAcknowledgementV1, CoordinateConsumerLeaseV1,
    CoordinateConsumerNegativeAcknowledgementV1, CoordinatedConsumerLeaseValidationV1,
    CoordinatedConsumerStatusV1, EventConsumerIdentityV1, EventConsumerRepository,
    EventConsumerTransitionResultV1, EventPolicyAdmissionFenceV1, StorageErrorKind,
    coordinate_consumer_acknowledgement, coordinate_consumer_lease,
    coordinate_consumer_lease_validation, coordinate_consumer_negative_acknowledgement,
    coordinate_consumer_retire, coordinate_consumer_seek, coordinate_consumer_status,
    status_from_snapshot,
};
use riffdb_storage_redb::{
    EventConsumerAcknowledgementBatchV1, EventConsumerAcknowledgementEvaluationV1,
    ProtectedEventConsumerLeaseV1, ProtectedEventConsumerLeaseValidationResultV1,
    ProtectedEventConsumerLeaseValidationV1, ProtectedEventConsumerResolutionV1,
};
use riffdb_types::{DatabaseId, EVENT_HIDDEN_WORK_CEILING, EventId, Timestamp};

use crate::port_driver::{BlockingPortDriver, BlockingPortExecutor};
use crate::storage::SharedRedbOperationalPorts;

#[cfg(feature = "test-fixtures")]
static AFTER_PROTECTED_LEASE_VALIDATION: std::sync::OnceLock<Box<dyn Fn(EventId) + Send + Sync>> =
    std::sync::OnceLock::new();

/// Observes a successful protected reaction lease validation in the fixture daemon.
#[cfg(feature = "test-fixtures")]
pub fn install_protected_lease_validation_probe(
    probe: impl Fn(EventId) + Send + Sync + 'static,
) -> bool {
    AFTER_PROTECTED_LEASE_VALIDATION
        .set(Box::new(probe))
        .is_ok()
}

#[cfg(feature = "test-fixtures")]
static CONTEXTUAL_LEASE_PREPARED: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>> =
    std::sync::OnceLock::new();

/// Observes a protected contextual candidate after preparation has released its writer.
#[cfg(feature = "test-fixtures")]
pub fn install_contextual_lease_prepared_probe(probe: impl Fn() + Send + Sync + 'static) -> bool {
    CONTEXTUAL_LEASE_PREPARED.set(Box::new(probe)).is_ok()
}
#[cfg(feature = "test-fixtures")]
static EXPIRE_HYDRATED_LEASE: std::sync::OnceLock<Box<dyn Fn(bool) -> bool + Send + Sync>> =
    std::sync::OnceLock::new();

/// Lets the daemon fixture observe the exact proposed lease deadline in the writer.
#[cfg(feature = "test-fixtures")]
pub fn install_hydrated_lease_expiry_probe(
    probe: impl Fn(bool) -> bool + Send + Sync + 'static,
) -> bool {
    EXPIRE_HYDRATED_LEASE.set(Box::new(probe)).is_ok()
}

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
        EventConsumerPortRequest::MapVisiblePositions {
            identity: _,
            partition_hash,
            positions,
            observed_at,
            policy,
        } => {
            use riffdb_query_executor::{EventPositionInputV1, EventPositionMappingV1};
            #[cfg(feature = "test-fixtures")]
            let event_ceiling = riffdb_policy::ceiling_fixture::effective_event_hidden_ceiling(
                EVENT_HIDDEN_WORK_CEILING,
            );
            #[cfg(not(feature = "test-fixtures"))]
            let event_ceiling = EVENT_HIDDEN_WORK_CEILING;
            match storage
                .query_executor()
                .map_event_positions(
                    &positions,
                    EventPositionInputV1::VisibleRank,
                    partition_hash,
                    observed_at,
                    &policy,
                    event_ceiling,
                )
                .map_err(map_query_execution)?
            {
                EventPositionMappingV1::Mapped {
                    positions,
                    hidden_observations,
                } => Ok(EventConsumerPortResponse::MappedPositions {
                    positions,
                    hidden_observations,
                }),
                EventPositionMappingV1::AuthorizationChanged => {
                    Ok(EventConsumerPortResponse::PositionAuthorizationChanged)
                }
                EventPositionMappingV1::HiddenWorkCeiling => {
                    Err(EventConsumerPortError::HiddenWorkCeiling)
                }
            }
        }
        EventConsumerPortRequest::ValidateLease {
            identity,
            partition_hash,
            event_id,
            attempt,
            token,
            history_incarnation,
            observed_at,
            policy,
        } => {
            if policy.has_row_policy_grant() {
                let admission = storage
                    .query_executor()
                    .authorize_contextual_trigger(event_id, partition_hash, observed_at, &policy)
                    .map_err(map_query_execution)?;
                let riffdb_query_executor::EventCandidateAuthorizationV1::Authorized(admission) =
                    admission
                else {
                    return Ok(EventConsumerPortResponse::LeaseValidation(
                        EventConsumerLeaseValidation::Denied,
                    ));
                };
                storage
                    .validate_protected_event_consumer_lease(
                        ProtectedEventConsumerLeaseValidationV1 {
                            identity: storage_identity(database_id, identity),
                            partition_hash,
                            event_id,
                            attempt,
                            token,
                            history_incarnation,
                            observed_at,
                            admission: *admission,
                        },
                    )
                    .map(|result| {
                        EventConsumerPortResponse::LeaseValidation(match result {
                            ProtectedEventConsumerLeaseValidationResultV1::Live(released) => {
                                #[cfg(feature = "test-fixtures")]
                                if let Some(probe) = AFTER_PROTECTED_LEASE_VALIDATION.get() {
                                    probe(released);
                                }
                                EventConsumerLeaseValidation::ProtectedLive(
                                    released.event_ordinal(),
                                )
                            }
                            ProtectedEventConsumerLeaseValidationResultV1::Validation(
                                validation,
                            ) => service_lease_validation(validation),
                            ProtectedEventConsumerLeaseValidationResultV1::Denied => {
                                EventConsumerLeaseValidation::Denied
                            }
                        })
                    })
                    .map_err(map_storage)
            } else {
                if policy.has_protected_entity() {
                    return Err(EventConsumerPortError::Integrity);
                }
                coordinate_consumer_lease_validation(
                    &storage,
                    &storage_identity(database_id, identity),
                    partition_hash,
                    event_id,
                    attempt,
                    token,
                    history_incarnation,
                    observed_at,
                )
                .map(|result| {
                    EventConsumerPortResponse::LeaseValidation(service_lease_validation(result))
                })
                .map_err(map_storage)
            }
        }
        EventConsumerPortRequest::Lease {
            identity,
            partition_hash,
            history_incarnation,
            observed_at,
            expires_at,
            mut selected_events,
            scan_after,
            progress,
            scanned_upper,
            remaining_hidden,
            tokens,
            batch_limit,
            in_flight_limit,
            prepare_contextual,
            policy,
        } => {
            #[cfg(feature = "test-fixtures")]
            if riffdb_policy::defect_fixture::fire_request_defect_for_view(&policy) {
                return Err(EventConsumerPortError::Integrity);
            }
            if policy.has_row_policy_grant() {
                let identity = storage_identity(database_id, identity);
                let current = storage
                    .inspect_event_consumer(identity.identity_hash())
                    .map_err(map_storage)?;
                let status = current.as_ref().map(status_from_snapshot);
                let available_leases = usize::from(
                    batch_limit
                        .min(in_flight_limit.saturating_sub(
                            status.as_ref().map_or(0, |status| status.live_leases),
                        )),
                );
                let admission = storage
                    .query_executor()
                    .authorize_ranked_event_consumer_candidates(
                        &selected_events,
                        partition_hash,
                        progress,
                        observed_at,
                        &policy,
                        remaining_hidden,
                        current.as_ref(),
                        available_leases,
                    )
                    .map_err(map_query_execution)?;
                let Some(admission) = admission else {
                    return Ok(EventConsumerPortResponse::Leased {
                        preparation: None,
                        result: EventConsumerMutationResult::StateChanged,
                        leases: Vec::new(),
                        hidden_candidates: 0,
                        progress: Default::default(),
                        status: status.map(service_status),
                    });
                };
                let hidden_candidates = admission.hidden_work;
                let rank_prefix = progress.delivery;
                let progress = admission.progress;
                selected_events.truncate(admission.selected);
                let request = ProtectedEventConsumerLeaseV1 {
                    identity,
                    expected_consumer: current,
                    partition_hash,
                    history_incarnation,
                    observed_at,
                    expires_at,
                    selected_events: selected_events
                        .into_iter()
                        .map(|(event, _)| event)
                        .collect(),
                    scan_after,
                    rank_prefix,
                    scanned_upper,
                    tokens,
                    batch_limit,
                    in_flight_limit,
                    admission: admission.fence,
                };
                let (result, preparation) = if prepare_contextual {
                    storage.prepare_protected_contextual_lease(request)
                } else {
                    storage
                        .coordinate_protected_event_consumer_lease(request)
                        .map(|result| (result, None))
                }
                .map_err(map_storage)?;
                #[cfg(feature = "test-fixtures")]
                if let (Some(_), Some(probe)) = (&preparation, CONTEXTUAL_LEASE_PREPARED.get()) {
                    probe();
                }
                Ok(EventConsumerPortResponse::Leased {
                    preparation: preparation
                        .map(|plan| Box::new(plan) as Box<dyn std::any::Any + Send>),
                    result: mutation_result(result.transition),
                    hidden_candidates,
                    progress,
                    leases: result
                        .leases
                        .into_iter()
                        .map(|lease| {
                            let causing_event_id = admission
                                .released_causes
                                .get(&lease.event_id)
                                .copied()
                                .ok_or(EventConsumerPortError::Integrity)?;
                            Ok(EventConsumerPortLease {
                                event_id: lease.event_id,
                                released_id: lease.released_id,
                                causing_event_id,
                                attempt: lease.attempt,
                                token: lease.token,
                                expires_at: lease.expires_at,
                            })
                        })
                        .collect::<Result<_, EventConsumerPortError>>()?,
                    status: result.status.map(service_status),
                })
            } else {
                if policy.has_protected_entity() {
                    return Err(EventConsumerPortError::Integrity);
                }
                let request = CoordinateConsumerLeaseV1 {
                    identity: storage_identity(database_id, identity),
                    partition_hash,
                    history_incarnation,
                    observed_at,
                    expires_at,
                    selected_events: selected_events
                        .into_iter()
                        .map(|(event, _)| event)
                        .collect(),
                    scanned_upper,
                    tokens,
                    batch_limit,
                    in_flight_limit,
                };
                let (result, preparation) = if prepare_contextual {
                    riffdb_storage_api::prepare_contextual_consumer_lease(&mut storage, request)
                } else {
                    coordinate_consumer_lease(&mut storage, request).map(|result| (result, None))
                }
                .map_err(map_storage)?;
                Ok(EventConsumerPortResponse::Leased {
                    preparation: preparation
                        .map(|plan| Box::new(plan) as Box<dyn std::any::Any + Send>),
                    result: mutation_result(result.transition),
                    hidden_candidates: 0,
                    progress: Default::default(),
                    leases: result
                        .leases
                        .into_iter()
                        .map(|lease| EventConsumerPortLease {
                            event_id: lease.event_id,
                            released_id: lease.released_id,
                            causing_event_id: None,
                            attempt: lease.attempt,
                            token: lease.token,
                            expires_at: lease.expires_at,
                        })
                        .collect(),
                    status: result.status.map(service_status),
                })
            }
        }
        EventConsumerPortRequest::CommitHydratedLease { identity, proof } => {
            let prepared = proof
                .prepared
                .downcast::<riffdb_storage_api::PreparedEventConsumerLeaseV1>()
                .map_err(|_| EventConsumerPortError::Integrity)?;
            if prepared.lease.event_id != proof.hydrated_event_id
                || prepared.lease.token != proof.hydrated_token
            {
                return Err(EventConsumerPortError::Integrity);
            }
            let read_set = riffdb_storage_api::HydrationReadSetV1::new(proof.read_scopes)
                .ok_or(EventConsumerPortError::Integrity)?;
            #[cfg(feature = "test-fixtures")]
            let expires_at = prepared.lease.expires_at;
            #[cfg(feature = "test-fixtures")]
            let mut rechecking = false;
            storage
                .commit_hydrated_contextual_lease(
                    storage_identity(database_id, identity),
                    riffdb_storage_api::HydratedEventConsumerLeaseV1 {
                        prepared: *prepared,
                        context_head: proof.context_head,
                        catalog_hash: proof.catalog_hash,
                        serving_version: proof.serving_version,
                        capability_id: proof.capability_id,
                        capability_revision: proof.capability_revision,
                        read_set,
                    },
                    || {
                        #[cfg(feature = "test-fixtures")]
                        if let Some(expire) = EXPIRE_HYDRATED_LEASE.get()
                            && expire(std::mem::replace(&mut rechecking, true))
                        {
                            return Ok(expires_at);
                        }
                        administration_clock.now().map_err(|_| {
                            riffdb_storage_api::StorageError::new(
                                StorageErrorKind::Unavailable,
                                None,
                            )
                        })
                    },
                )
                .map(|result| EventConsumerPortResponse::HydratedLeaseCommitted {
                    result: mutation_result(result.transition),
                    status: result.status.map(service_status),
                })
                .map_err(map_storage)
        }
        EventConsumerPortRequest::Acknowledge {
            identity,
            event_id,
            token,
            history_incarnation,
            observed_at,
            selected_prefix,
            rank_observations,
            policy,
        } => {
            if policy.has_row_policy_grant() {
                let rank_observations =
                    rank_observations.ok_or(EventConsumerPortError::Integrity)?;
                let Some(admission) = authorize_acknowledgement(
                    &storage,
                    &selected_prefix,
                    observed_at,
                    &policy,
                    rank_observations,
                )?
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
            } else {
                if policy.has_protected_entity() || rank_observations.is_some() {
                    return Err(EventConsumerPortError::Integrity);
                }
                coordinate_consumer_acknowledgement(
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
                .map_err(map_storage)
            }
        }
        EventConsumerPortRequest::AcknowledgeBatch {
            identity,
            observation,
            leases,
            history_incarnation,
            observed_at,
            prefix_after,
            selected_prefix,
            rank_observations,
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
            let evaluation = match observation {
                EventConsumerAcknowledgementObservation::Absent => {
                    EventConsumerAcknowledgementEvaluationV1::NotFound
                }
                EventConsumerAcknowledgementObservation::PolicyChanged => {
                    EventConsumerAcknowledgementEvaluationV1::PolicyStateChanged
                }
                EventConsumerAcknowledgementObservation::Present => {
                    if !policy.has_row_policy_grant() {
                        if policy.has_protected_entity() {
                            return Err(EventConsumerPortError::Integrity);
                        }
                        EventConsumerAcknowledgementEvaluationV1::Evaluate { admission: None }
                    } else {
                        let above = leases
                            .iter()
                            .map(|lease| lease.event_id())
                            .filter(|event_id| prefix_after.precedes(*event_id))
                            .collect::<Vec<_>>();
                        if above.is_empty() {
                            EventConsumerAcknowledgementEvaluationV1::Evaluate { admission: None }
                        } else {
                            let ranks =
                                rank_observations.ok_or(EventConsumerPortError::Integrity)?;
                            match authorize_acknowledgement(
                                &storage,
                                &selected_prefix,
                                observed_at,
                                &policy,
                                ranks,
                            )? {
                                Some(admission) => {
                                    EventConsumerAcknowledgementEvaluationV1::Evaluate {
                                        admission: Some(admission),
                                    }
                                }
                                None => {
                                    EventConsumerAcknowledgementEvaluationV1::PolicyStateChanged
                                }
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
            rank_observations,
            policy,
        } => {
            if policy.has_row_policy_grant() {
                let rank_observations =
                    rank_observations.ok_or(EventConsumerPortError::Integrity)?;
                let Some(admission) = authorize_acknowledgement(
                    &storage,
                    &selected_prefix,
                    observed_at,
                    &policy,
                    rank_observations,
                )?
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
            } else {
                if policy.has_protected_entity() || rank_observations.is_some() {
                    return Err(EventConsumerPortError::Integrity);
                }
                coordinate_consumer_negative_acknowledgement(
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
                .map_err(map_storage)
            }
        }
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
        StorageErrorKind::CorruptData => EventConsumerPortError::StorageCorruption(
            riffdb_service::StorageCorruption::StoredRecordCorruption,
        ),
        _ => EventConsumerPortError::Integrity,
    }
}

fn authorize_acknowledgement(
    storage: &SharedRedbOperationalPorts,
    selected_prefix: &[EventId],
    observed_at: Timestamp,
    policy: &riffdb_policy::PolicyScopedView,
    rank_observations: EventRankHiddenObservations,
) -> Result<Option<Box<EventPolicyAdmissionFenceV1>>, EventConsumerPortError> {
    use riffdb_query_executor::EventCandidateAuthorizationV1;
    match storage
        .query_executor()
        .authorize_event_consumer_candidates(
            selected_prefix,
            observed_at,
            policy,
            rank_observations,
        )
        .map_err(map_query_execution)?
    {
        EventCandidateAuthorizationV1::Authorized(admission)
            if admission.covers(selected_prefix) =>
        {
            Ok(Some(admission))
        }
        EventCandidateAuthorizationV1::Authorized(_) => Err(EventConsumerPortError::Unavailable),
        EventCandidateAuthorizationV1::AuthorizationChanged => Ok(None),
        EventCandidateAuthorizationV1::HiddenWorkCeiling => {
            Err(EventConsumerPortError::HiddenWorkCeiling)
        }
    }
}

fn map_query_execution(
    error: riffdb_query_executor::QueryExecutionError,
) -> EventConsumerPortError {
    match error {
        riffdb_query_executor::QueryExecutionError::BackendUnavailable => {
            EventConsumerPortError::Unavailable
        }
        riffdb_query_executor::QueryExecutionError::StorageCorruption(cause) => {
            EventConsumerPortError::StorageCorruption(cause)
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
