//! Durable redb persistence for backend-neutral event-consumer transitions.

use redb::ReadableTable;
use riffdb_storage_api::{
    AuthoritativePointReader, CapabilityLifecycleV1, ConsumerDeliveryStateV1,
    ConsumerLeaseCandidateV1, ConsumerStateError, CoordinateConsumerAcknowledgementBatchV1,
    CoordinateConsumerAcknowledgementV1, CoordinateConsumerLeaseResultV1,
    CoordinatedConsumerLeaseV1, EntityTarget, EvaluatedEventConsumerTransitionV1,
    EventConsumerIdentityV1, EventConsumerRepository, EventConsumerSnapshotV1,
    EventConsumerTransitionResultV1, EventConsumerTransitionV1, EventPolicyAdmissionFenceV1,
    EventPolicyAdmissionObservationV1, EventRouteContinuationV1, EventRoutePageLimit,
    EventRouteScanRequestV1, EventRouteScanV1, EventRouteUpperFenceV1, ExpectedConsumerDeliveryV1,
    IdempotencyIdentity, MAX_CONSUMER_BATCH_ITEMS, MAX_CONSUMER_DELIVERY_RECORDS,
    MAX_CONSUMER_IN_FLIGHT, MAX_EVENT_CONSUMERS, MAX_EVENT_POLICY_ADMISSION_OBSERVATIONS_V1,
    PartitionEventRouteReader, PolicyAuthorizedEventReplayItemV1, PreparedConsumerResolutionV1,
    PreparedEventConsumerLeaseV1, ProtectedEventReplayCutoffV1, ProtectedEventReplayWork,
    StorageError, StorageErrorKind, StoredCommitRecordV1, StoredDurableEventV1,
    StoredEntityRecordV1, StoredEventConsumerDeliveryV1, StoredEventConsumerV1, StoredOutcomeV1,
    StoredProvenanceRecordV1, evaluate_consumer_lease_validation,
    evaluate_event_consumer_transition, normalize_consumer_recovery,
    prepare_consumer_acknowledgement_batch, prepare_consumer_resolution,
    resolve_policy_hidden_state, status_from_snapshot,
};
use riffdb_types::{
    CommitSequence, DatabaseId, EventConsumerIdentityHash, EventDeliveryAttempt, EventId,
    EventLeaseToken, EventRankPrefixV1, PartitionKeyHash, ProvenanceId, Timestamp,
};

use crate::codec::{
    decode_command_locator_v1, decode_database_identity_v1, decode_durable_event_v1,
    decode_entity_record_v1, decode_event_consumer_delivery_v1, decode_event_consumer_v1,
    decode_index_entry_v2, decode_provenance_record_v1,
};
use crate::command_authority::CommandAuthorityMember;
use crate::consumer_view::{ConsumerView, ConsumerWrite};
use crate::error::{precommit_storage_error, storage_error};
use crate::journal::JournalTable;
use crate::journal::transition_kill::TransitionLabel;
use crate::keys::{
    decode_event_consumer_delivery_key, decode_event_consumer_key, decode_index_entry_key,
    encode_entity_key, encode_event_consumer_key, encode_event_key, encode_event_route_key,
    encode_provenance_key,
};
use crate::layout::META_DATABASE_ID;
use crate::store::RedbOperationalPorts;

/// Move-only protected replay request evaluated at one redb safe point.
pub struct ProtectedEventReplayV1 {
    /// Exact first or continuing storage route selected by the catalog.
    pub scan_request: EventRouteScanRequestV1,
    /// Exact work state used to authorize the same scan prefix.
    pub work: ProtectedEventReplayWork,
    /// Checked extent of the route scan and its shared causal work.
    pub cutoff: ProtectedEventReplayCutoffV1,
    /// Maximum visible events returned.
    pub return_limit: EventRoutePageLimit,
    /// Current durable history incarnation.
    pub history_incarnation: u64,
    /// Service-owned authorization instant.
    pub observed_at: Timestamp,
    /// Executor-produced neutral observations rechecked at the release safe point.
    pub admission: std::sync::Arc<EventPolicyAdmissionFenceV1>,
    /// Optional upper fence captured during the initial candidate scan so
    /// concurrent appends cannot cause a false integrity failure.
    pub candidate_upper_fence: Option<EventRouteUpperFenceV1>,
}

/// Closed result class for one protected replay scan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectedEventReplayDispositionV1 {
    /// Visible limit or the frozen route end was reached normally.
    Page,
    /// The fixed hidden work ceiling was reached.
    BoundedProgress,
}

/// Policy-filtered symbolic page and its inference-safe work disposition.
pub struct ProtectedEventReplayPageV1 {
    items: Vec<PolicyAuthorizedEventReplayItemV1>,
    released_ids: Vec<EventId>,
    continuation: Option<EventRouteContinuationV1>,
    inclusive_upper: EventRouteUpperFenceV1,
    disposition: ProtectedEventReplayDispositionV1,
    hidden_work: u16,
}

/// Closed transaction-current protected replay outcome.
pub enum ProtectedEventReplayResultV1 {
    /// Policy remained current and produced one checked page.
    Page(ProtectedEventReplayPageV1),
    /// Capability revision, lifecycle, validity, or role binding changed.
    AuthorizationChanged,
}

impl ProtectedEventReplayPageV1 {
    /// Consumes the checked protected result.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        Vec<PolicyAuthorizedEventReplayItemV1>,
        Vec<EventId>,
        Option<EventRouteContinuationV1>,
        EventRouteUpperFenceV1,
        ProtectedEventReplayDispositionV1,
        u16,
    ) {
        (
            self.items,
            self.released_ids,
            self.continuation,
            self.inclusive_upper,
            self.disposition,
            self.hidden_work,
        )
    }
}

impl std::fmt::Debug for ProtectedEventReplayV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProtectedEventReplayV1([REDACTED])")
    }
}

/// One protected consumer selection whose policy context was reconstructed by
/// the shared service from a fresh current authorization proof.
pub struct ProtectedEventConsumerLeaseV1 {
    /// Complete exact durable consumer identity.
    pub identity: EventConsumerIdentityV1,
    /// Exact consumer snapshot used to determine the lease and scan bounds.
    pub expected_consumer: Option<EventConsumerSnapshotV1>,
    /// Catalog-proven selected partition.
    pub partition_hash: PartitionKeyHash,
    /// Current durable history incarnation.
    pub history_incarnation: u64,
    /// Coordinator-observed current instant.
    pub observed_at: Timestamp,
    /// Exclusive expiry for newly leased visible events.
    pub expires_at: Timestamp,
    /// Complete catalog-selected event window in exact order.
    pub selected_events: Vec<EventId>,
    /// Actual exclusive scan position, including an opaque continuation.
    pub scan_after: Option<EventId>,
    /// Rank prefix retained from the same opaque resume position.
    pub rank_prefix: Option<EventRankPrefixV1>,
    /// Verified upper bound of an empty scanned prefix for bounded progress (F-123).
    pub scanned_upper: Option<EventId>,
    /// Fresh opaque tokens for every possible visible lease.
    pub tokens: Vec<EventLeaseToken>,
    /// Maximum events returned by this call.
    pub batch_limit: u8,
    /// Maximum concurrent live leases.
    pub in_flight_limit: u8,
    /// Executor-produced neutral observations rechecked at the mutation safe point.
    pub admission: EventPolicyAdmissionFenceV1,
}

/// One exact reaction lease validated together with current event authority.
pub struct ProtectedEventConsumerLeaseValidationV1 {
    /// Complete exact durable consumer identity.
    pub identity: EventConsumerIdentityV1,
    /// Catalog-resolved stream partition.
    pub partition_hash: PartitionKeyHash,
    /// Leased trigger event.
    pub event_id: EventId,
    /// Exact delivery attempt.
    pub attempt: EventDeliveryAttempt,
    /// Attempt-specific opaque token.
    pub token: EventLeaseToken,
    /// Restore fence.
    pub history_incarnation: u64,
    /// Service-owned current instant.
    pub observed_at: Timestamp,
    /// Executor-produced neutral observations rechecked at the validation safe point.
    pub admission: EventPolicyAdmissionFenceV1,
}

/// Inference-safe protected reaction-lease validation result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectedEventConsumerLeaseValidationResultV1 {
    /// Exact live lease with the cause's currently releasable event rank.
    Live(EventId),
    /// Current event authority passed and the exact lease state was evaluated.
    Validation(riffdb_storage_api::CoordinatedConsumerLeaseValidationV1),
    /// Capability or current-row authority no longer permits the event.
    Denied,
}

/// One protected acknowledgement or negative acknowledgement whose policy is
/// re-evaluated inside the same redb mutation fence as consumer resolution.
pub struct ProtectedEventConsumerResolutionV1 {
    /// Ordinary checked acknowledgement intent.
    pub acknowledgement: CoordinateConsumerAcknowledgementV1,
    /// Retry/dead-letter eligibility for a negative acknowledgement.
    pub retry_at: Option<Timestamp>,
    /// Executor-produced neutral observations rechecked at the mutation safe point.
    pub admission: EventPolicyAdmissionFenceV1,
}

/// Closed pre-admission evaluation mode for a batched acknowledgement
/// (`ADR-0421` decisions 3 to 5).
pub enum EventConsumerAcknowledgementEvaluationV1 {
    /// Pre-admission inspection observed no consumer row; commits the fused
    /// `Started` + `Succeeded` audit pair alone and answers `NotFound` for
    /// every entry.
    NotFound,
    /// Pre-admission row-policy evaluation observed a changed anchor or policy
    /// state; commits the fused `Started` + `Succeeded` audit pair alone and
    /// answers `StateChanged` for every entry.
    PolicyStateChanged,
    /// Evaluates the batch against the sequenced consumer snapshot under the
    /// writer lease.
    Evaluate {
        /// For a protected consumer, executor-produced observations of exactly
        /// the leases above the prefix's checkpoint, in ascending order;
        /// `None` for an unprotected consumer or when no lease lies above it.
        admission: Option<Box<EventPolicyAdmissionFenceV1>>,
    },
}

/// One batched acknowledgement (`ADR-0421`), committing its `Started` and
/// `Succeeded` service-audit pair in the same transition frame when consumer
/// rows change, or as one fused audit pair alone when no entry applies.
pub struct EventConsumerAcknowledgementBatchV1 {
    /// Checked batched acknowledgement intent.
    pub acknowledgement: CoordinateConsumerAcknowledgementBatchV1,
    /// Pre-admission evaluation mode and optional row-policy fence.
    pub evaluation: EventConsumerAcknowledgementEvaluationV1,
    /// Prepared `Started` service-audit intent for this acknowledgement.
    pub started_audit: riffdb_storage_api::ServiceAuditAppendIntentV1,
    /// Prepared `Succeeded` service-audit intent for this acknowledgement.
    pub succeeded_audit: riffdb_storage_api::ServiceAuditAppendIntentV1,
}

impl std::fmt::Debug for EventConsumerAcknowledgementBatchV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EventConsumerAcknowledgementBatchV1([REDACTED])")
    }
}

impl std::fmt::Debug for ProtectedEventConsumerResolutionV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProtectedEventConsumerResolutionV1([REDACTED])")
    }
}

impl std::fmt::Debug for ProtectedEventConsumerLeaseV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProtectedEventConsumerLeaseV1([REDACTED])")
    }
}

impl std::fmt::Debug for ProtectedEventConsumerLeaseValidationV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ProtectedEventConsumerLeaseValidationV1([REDACTED])")
    }
}

impl RedbOperationalPorts {
    /// Filters one symbolic replay before visible limiting and cursor release.
    ///
    /// The read-only operation evaluates at one published composite view, so
    /// capability revision, current entity rows, relationship indexes,
    /// events, commits, and provenance are one consistent state. Partition
    /// routes are the exception: a command capsule writes no physical route
    /// row, so they come from the operational route reader, which merges
    /// capsule-derived and physical routes. That reader's candidate fence was
    /// observed before the view opened, and the view only advances, so every
    /// route at or below the fence names an event the view holds; a route the
    /// view cannot resolve is corrupt. It writes nothing (`ADR-0418`
    /// decision 1).
    pub fn replay_protected_events(
        &mut self,
        request: ProtectedEventReplayV1,
    ) -> Result<ProtectedEventReplayResultV1, StorageError> {
        if request.history_incarnation == 0 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let access = self.begin_composite_read()?;
        let database_id = read_database_id(&access)?;
        if request.admission.observed_at() != request.observed_at
            || !revalidate_event_policy_admission(&access, database_id, &request.admission)?
        {
            return Ok(ProtectedEventReplayResultV1::AuthorizationChanged);
        }

        let reader = ProtectedEventReplayReader {
            view: &access,
            routes: &*self,
        };
        let maximum_visible = usize::from(request.return_limit.get().get());
        let mut work = request.work;
        let partition_hash = request.scan_request.partition_hash();
        let mut scan_request = request.scan_request;
        let mut visible = Vec::with_capacity(maximum_visible);
        let mut released_ids = Vec::with_capacity(maximum_visible);
        let mut continuation = None;
        let mut inclusive_upper = None;
        let disposition = if request.cutoff.bounded {
            ProtectedEventReplayDispositionV1::BoundedProgress
        } else {
            ProtectedEventReplayDispositionV1::Page
        };
        if let Some(EventRouteUpperFenceV1::BeforeFirst) = request.candidate_upper_fence {
            return Ok(ProtectedEventReplayResultV1::Page(
                ProtectedEventReplayPageV1 {
                    items: visible,
                    released_ids,
                    continuation: None,
                    inclusive_upper: EventRouteUpperFenceV1::BeforeFirst,
                    disposition: ProtectedEventReplayDispositionV1::Page,
                    hidden_work: 0,
                },
            ));
        }
        let candidate_upper = match request.candidate_upper_fence {
            Some(EventRouteUpperFenceV1::Inclusive(upper)) => Some(upper),
            _ => None,
        };

        if let Some(upper) = candidate_upper {
            scan_request = scan_request.freeze_upper(upper).map_err(|_| corrupt())?;
        }

        let mut remaining = MAX_EVENT_POLICY_ADMISSION_OBSERVATIONS_V1;
        let stop_after = request.cutoff.scanned_through;
        let mut reached = stop_after.is_none();
        'scan: while remaining != 0 && !reached {
            let batch = u16::try_from(remaining.min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES))
                .ok()
                .and_then(std::num::NonZeroU16::new)
                .ok_or_else(corrupt)?;
            let batch = EventRoutePageLimit::new(batch).map_err(|_| corrupt())?;
            scan_request = scan_request.with_limit(batch);
            let page = reader.scan_partition_event_routes(scan_request)?;
            remaining -= page.items().len();
            if inclusive_upper
                .replace(page.inclusive_upper())
                .is_some_and(|prior| prior != page.inclusive_upper())
            {
                return Err(corrupt());
            }
            continuation = page.continuation();
            for encoded_route in page.items() {
                let route = *encoded_route.value();
                if Some(route.event_id()) > stop_after {
                    return Err(corrupt());
                }
                // Revalidation already matched the observation to its event in this view.
                let observation = admission_observation(&request.admission, route.event_id())
                    .ok_or_else(corrupt)?;
                let event = observation.event();
                if event.event_type_id() != route.event_type_id()
                    || event.event_hash() != route.event_hash()
                {
                    return Err(corrupt());
                }
                let (complete, released) = work.charge(observation);
                if let Some(released_id) = released {
                    released_ids.push(released_id);
                    let commit = reader
                        .read_commit(route.event_id().commit_sequence())?
                        .ok_or_else(corrupt)?;
                    let provenance = commit_provenance(&access, &reader, &commit)?;
                    visible.push(
                        PolicyAuthorizedEventReplayItemV1::new(
                            partition_hash,
                            route,
                            event.clone(),
                            commit,
                            provenance,
                        )
                        .map_err(|_| corrupt())?,
                    );
                }
                if Some(route.event_id()) == stop_after {
                    reached = true;
                    continuation = if request.cutoff.bounded
                        || page.inclusive_upper()
                            != EventRouteUpperFenceV1::Inclusive(route.event_id())
                    {
                        Some(
                            page.resume_after(scan_request, route.event_id())
                                .map_err(|_| corrupt())?,
                        )
                    } else {
                        None
                    };
                    break 'scan;
                }
                if complete {
                    return Err(corrupt());
                }
            }
            let Some(next) = continuation else {
                break;
            };
            scan_request = EventRouteScanRequestV1::continuing(next, batch);
        }

        if !reached {
            return Err(corrupt());
        }
        if stop_after.is_none()
            && let Some(before) = request.cutoff.paused_before
        {
            continuation = Some(
                EventRouteContinuationV1::paused(scan_request, before).map_err(|_| corrupt())?,
            );
        }

        let inclusive_upper = match (candidate_upper, inclusive_upper) {
            (Some(upper), _) => EventRouteUpperFenceV1::Inclusive(upper),
            (None, Some(upper)) => upper,
            (None, None) => EventRouteUpperFenceV1::BeforeFirst,
        };
        let (visible_rank, pending_seek) = work.position();
        Ok(ProtectedEventReplayResultV1::Page(
            ProtectedEventReplayPageV1 {
                items: visible,
                released_ids,
                continuation: continuation
                    .map(|value| {
                        value
                            .with_pending_cause(request.cutoff.pending_cause)
                            .with_visible_prefix(visible_rank, pending_seek)
                    })
                    .transpose()
                    .map_err(|_| corrupt())?,
                inclusive_upper,
                disposition,
                hidden_work: request.cutoff.hidden_work,
            },
        ))
    }

    /// Validates one reaction lease and its trigger event at one safe point.
    pub fn validate_protected_event_consumer_lease(
        &mut self,
        request: ProtectedEventConsumerLeaseValidationV1,
    ) -> Result<ProtectedEventConsumerLeaseValidationResultV1, StorageError> {
        if request.history_incarnation == 0 {
            return Err(corrupt());
        }
        // One published composite view; nothing is written (`ADR-0418`
        // decision 1).
        let access = self.begin_composite_read()?;
        let database_id = read_database_id(&access)?;
        if request.identity.database_id() != database_id {
            return Err(corrupt());
        }
        let snapshot = read_snapshot(&access, database_id, request.identity.identity_hash())?;
        if request.admission.observed_at() != request.observed_at
            || !revalidate_event_policy_admission(&access, database_id, &request.admission)?
        {
            return Ok(ProtectedEventConsumerLeaseValidationResultV1::Denied);
        }
        let Some(released) = request
            .admission
            .release_position_from(request.event_id, None)
            .ok_or_else(corrupt)?
        else {
            return Ok(ProtectedEventConsumerLeaseValidationResultV1::Denied);
        };
        let validation = evaluate_consumer_lease_validation(
            snapshot.as_ref(),
            &request.identity,
            request.partition_hash,
            request.event_id,
            request.attempt,
            request.token,
            request.history_incarnation,
            request.observed_at,
        )?;
        Ok(match validation {
            riffdb_storage_api::CoordinatedConsumerLeaseValidationV1::Live => {
                ProtectedEventConsumerLeaseValidationResultV1::Live(released)
            }
            other => ProtectedEventConsumerLeaseValidationResultV1::Validation(other),
        })
    }

    /// Evaluates current event authority and publishes hidden resolutions plus
    /// visible leases in one redb mutation fence.
    pub fn coordinate_protected_event_consumer_lease(
        &mut self,
        request: ProtectedEventConsumerLeaseV1,
    ) -> Result<CoordinateConsumerLeaseResultV1, StorageError> {
        self.coordinate_protected_event_consumer_lease_inner(request, None)
    }

    /// Retains the exact protected delivery transition without applying it.
    #[doc(hidden)]
    pub fn prepare_protected_contextual_lease(
        &mut self,
        request: ProtectedEventConsumerLeaseV1,
    ) -> Result<
        (
            CoordinateConsumerLeaseResultV1,
            Option<PreparedEventConsumerLeaseV1>,
        ),
        StorageError,
    > {
        let mut prepared = None;
        let result =
            self.coordinate_protected_event_consumer_lease_inner(request, Some(&mut prepared))?;
        Ok((result, prepared))
    }

    fn coordinate_protected_event_consumer_lease_inner(
        &mut self,
        request: ProtectedEventConsumerLeaseV1,
        prepared: Option<&mut Option<PreparedEventConsumerLeaseV1>>,
    ) -> Result<CoordinateConsumerLeaseResultV1, StorageError> {
        validate_protected_request(&request)?;
        let write = ConsumerWrite::begin(self)?;
        let view = write.view()?;
        let database_id = read_database_id(view)?;
        if request.identity.database_id() != database_id {
            return Err(corrupt());
        }
        let identity_hash = request.identity.identity_hash();
        let current = read_snapshot(view, database_id, identity_hash)?;
        if let Some(snapshot) = current.as_ref()
            && (snapshot.consumer().identity() != &request.identity
                || snapshot.consumer().partition_hash() != request.partition_hash
                || snapshot.consumer().history_incarnation() != request.history_incarnation)
        {
            return Err(corrupt());
        }

        if current != request.expected_consumer {
            write.abort()?;
            return Ok(CoordinateConsumerLeaseResultV1 {
                transition: EventConsumerTransitionResultV1::StateChanged,
                leases: Vec::new(),
                status: current.as_ref().map(status_from_snapshot),
            });
        }

        if current.as_ref().is_some_and(|snapshot| {
            snapshot.deliveries().iter().any(|delivery| {
                matches!(
                    delivery.state(),
                    ConsumerDeliveryStateV1::Leased { expires_at, .. }
                        if request.observed_at >= expires_at
                )
            })
        }) {
            let snapshot = current.as_ref().ok_or_else(corrupt)?;
            let (replacement_consumer, replacement_deliveries) = normalize_consumer_recovery(
                snapshot,
                request.observed_at,
                request.history_incarnation,
                false,
            )?;
            let transition = EventConsumerTransitionV1::Recover {
                expected_revision: snapshot.consumer().revision(),
                observed_at: request.observed_at,
                replacement_consumer,
                replacement_deliveries,
            };
            let evaluated = evaluate_event_consumer_transition(current.clone(), transition)
                .map_err(state_error)?;
            let EvaluatedEventConsumerTransitionV1::Replace(replacement) = evaluated else {
                write.abort()?;
                return Ok(CoordinateConsumerLeaseResultV1 {
                    transition: EventConsumerTransitionResultV1::StateChanged,
                    leases: Vec::new(),
                    status: current.as_ref().map(status_from_snapshot),
                });
            };
            write.replace(current.as_ref(), replacement.as_ref())?;
            write.commit(TransitionLabel::Lease)?;
            return Ok(CoordinateConsumerLeaseResultV1 {
                transition: EventConsumerTransitionResultV1::StateChanged,
                leases: Vec::new(),
                status: Some(status_from_snapshot(replacement.as_ref())),
            });
        }

        if request.admission.observed_at() != request.observed_at
            || request
                .selected_events
                .iter()
                .any(|id| admission_observation(&request.admission, *id).is_none())
            || !revalidate_event_policy_admission(view, database_id, &request.admission)?
        {
            write.abort()?;
            return Ok(CoordinateConsumerLeaseResultV1 {
                transition: EventConsumerTransitionResultV1::StateChanged,
                leases: Vec::new(),
                status: current.as_ref().map(status_from_snapshot),
            });
        }

        let visible_events = request
            .selected_events
            .iter()
            .copied()
            .filter(|id| admission_decision(&request.admission, *id) == Some(true))
            .collect::<Vec<_>>();
        let live = current.as_ref().map_or(0, |snapshot| {
            snapshot
                .deliveries()
                .iter()
                .filter(|row| matches!(row.state(), ConsumerDeliveryStateV1::Leased { .. }))
                .count()
        });
        let available = usize::from(request.batch_limit)
            .min(usize::from(request.in_flight_limit).saturating_sub(live));
        let mut candidates = Vec::with_capacity(available);
        let mut leases = Vec::with_capacity(available);
        for event_id in &visible_events {
            if candidates.len() == available {
                break;
            }
            let Some(expected) = current
                .as_ref()
                .map_or(Some(ExpectedConsumerDeliveryV1::Absent), |snapshot| {
                    snapshot.eligible_lease(*event_id, request.observed_at)
                })
            else {
                continue;
            };
            let attempt = match expected {
                ExpectedConsumerDeliveryV1::Absent => EventDeliveryAttempt::first(),
                ExpectedConsumerDeliveryV1::Retry {
                    failed_attempts, ..
                } => failed_attempts.checked_next().ok_or_else(corrupt)?,
            };
            let token = request.tokens[candidates.len()];
            let replacement = StoredEventConsumerDeliveryV1::new(
                identity_hash,
                *event_id,
                request.history_incarnation,
                ConsumerDeliveryStateV1::Leased {
                    attempt,
                    token,
                    expires_at: request.expires_at,
                },
            )
            .map_err(state_error)?;
            candidates
                .push(ConsumerLeaseCandidateV1::new(expected, replacement).map_err(state_error)?);
            leases.push(CoordinatedConsumerLeaseV1 {
                event_id: *event_id,
                released_id: request
                    .admission
                    .release_position_from(*event_id, request.rank_prefix)
                    .flatten()
                    .ok_or_else(corrupt)?,
                attempt,
                token,
                expires_at: request.expires_at,
            });
        }

        let base = match current.as_ref() {
            Some(snapshot) => snapshot.consumer().clone(),
            None => StoredEventConsumerV1::initial(
                request.identity.clone(),
                request.partition_hash,
                request.history_incarnation,
            )
            .map_err(state_error)?,
        };
        let covers_checkpoint = request
            .scan_after
            .is_none_or(|after| !base.checkpoint().precedes(after));
        let empty_prefix_target =
            if covers_checkpoint && candidates.is_empty() && request.selected_events.is_empty() {
                request.scanned_upper.filter(|&upper| {
                    current.as_ref().is_none_or(|snapshot| {
                        snapshot.consumer().checkpoint().precedes(upper)
                            && !snapshot.deliveries().iter().any(|row| {
                                row.event_id() <= upper
                                    && matches!(
                                        row.state(),
                                        ConsumerDeliveryStateV1::Leased { .. }
                                            | ConsumerDeliveryStateV1::Retry { .. }
                                    )
                            })
                    })
                })
            } else {
                None
            };
        if let Some(upper) = empty_prefix_target
            && !verify_empty_prefix_anchor(view, request.partition_hash, upper)?
        {
            write.abort()?;
            return Ok(CoordinateConsumerLeaseResultV1 {
                transition: EventConsumerTransitionResultV1::StateChanged,
                leases: Vec::new(),
                status: current.as_ref().map(status_from_snapshot),
            });
        }

        let (checkpoint, sparse) = if let Some(upper) = empty_prefix_target {
            let retained = base
                .sparse_resolutions()
                .iter()
                .copied()
                .filter(|res| res.event_id() > upper)
                .collect();
            (
                riffdb_storage_api::ConsumerCheckpointV1::After(upper),
                retained,
            )
        } else if covers_checkpoint {
            resolve_policy_hidden_state(&base, &request.selected_events, &visible_events)
                .map_err(state_error)?
        } else {
            (base.checkpoint(), base.sparse_resolutions().to_vec())
        };
        if current.is_some()
            && candidates.is_empty()
            && checkpoint == base.checkpoint()
            && sparse == base.sparse_resolutions()
        {
            write.abort()?;
            return Ok(CoordinateConsumerLeaseResultV1 {
                transition: EventConsumerTransitionResultV1::Applied,
                leases,
                status: current.as_ref().map(status_from_snapshot),
            });
        }
        let replacement_consumer = match current.as_ref() {
            Some(snapshot) => snapshot
                .consumer()
                .advance(checkpoint, sparse)
                .map_err(state_error)?,
            None => StoredEventConsumerV1::checked(
                request.identity,
                request.partition_hash,
                request.history_incarnation,
                riffdb_types::EventConsumerRevision::first(),
                checkpoint,
                sparse,
            )
            .map_err(state_error)?,
        };
        // The resumed scan can lease later events while an earlier lease is
        // unresolved. It cannot advance the durable checkpoint across the gap.
        let transition = if empty_prefix_target.is_some() || !covers_checkpoint {
            match current.as_ref() {
                None => EventConsumerTransitionV1::CreateAndLease {
                    consumer: replacement_consumer,
                    candidates,
                },
                Some(snapshot) => EventConsumerTransitionV1::Lease {
                    consumer_identity_hash: identity_hash,
                    expected_revision: snapshot.consumer().revision(),
                    replacement_consumer,
                    candidates,
                },
            }
        } else {
            EventConsumerTransitionV1::PolicySelect {
                consumer_identity_hash: identity_hash,
                expected_revision: current
                    .as_ref()
                    .map(|snapshot| snapshot.consumer().revision()),
                replacement_consumer,
                candidates,
                examined_events: request.selected_events,
                visible_events,
            }
        };
        let proposed = prepared
            .as_ref()
            .filter(|_| !leases.is_empty())
            .map(|_| transition.clone());
        let evaluated =
            evaluate_event_consumer_transition(current.clone(), transition).map_err(state_error)?;
        let replacement = match evaluated {
            EvaluatedEventConsumerTransitionV1::Replace(replacement) => replacement,
            EvaluatedEventConsumerTransitionV1::NoChange(result) => {
                write.abort()?;
                leases.clear();
                return Ok(CoordinateConsumerLeaseResultV1 {
                    transition: result,
                    leases,
                    status: current.as_ref().map(status_from_snapshot),
                });
            }
            EvaluatedEventConsumerTransitionV1::Retire(_) => return Err(corrupt()),
        };
        if let (Some(prepared), Some(transition)) = (prepared, proposed) {
            let [lease] = leases.as_slice() else {
                return Err(corrupt());
            };
            let admission_head = consumer_application_head(view)?.ok_or_else(corrupt)?;
            write.abort()?;
            *prepared = Some(PreparedEventConsumerLeaseV1 {
                expected: current,
                transition,
                lease: *lease,
                admission: Some(request.admission),
                admission_head: Some(admission_head),
            });
            return Ok(CoordinateConsumerLeaseResultV1 {
                transition: EventConsumerTransitionResultV1::Applied,
                leases,
                status: Some(status_from_snapshot(replacement.as_ref())),
            });
        }
        write.replace(current.as_ref(), replacement.as_ref())?;
        write.commit(TransitionLabel::Lease)?;
        Ok(CoordinateConsumerLeaseResultV1 {
            transition: EventConsumerTransitionResultV1::Applied,
            leases,
            status: Some(status_from_snapshot(replacement.as_ref())),
        })
    }

    /// Confirms a successfully hydrated lease in the current writer view.
    #[doc(hidden)]
    pub fn commit_hydrated_contextual_lease(
        &mut self,
        identity: EventConsumerIdentityV1,
        proof: riffdb_storage_api::HydratedEventConsumerLeaseV1,
        mut observe_time: impl FnMut() -> Result<Timestamp, StorageError>,
    ) -> Result<CoordinateConsumerLeaseResultV1, StorageError> {
        let PreparedEventConsumerLeaseV1 {
            expected,
            transition,
            lease,
            admission,
            admission_head,
        } = proof.prepared;
        let (consumer, candidates) = match &transition {
            EventConsumerTransitionV1::CreateAndLease {
                consumer,
                candidates,
            }
            | EventConsumerTransitionV1::Lease {
                replacement_consumer: consumer,
                candidates,
                ..
            }
            | EventConsumerTransitionV1::PolicySelect {
                replacement_consumer: consumer,
                candidates,
                ..
            } => (consumer, candidates),
            _ => return Err(corrupt()),
        };
        let [candidate] = candidates.as_slice() else {
            return Err(corrupt());
        };
        let leased = candidate.replacement();
        if consumer.identity() != &identity
            || leased.event_id() != lease.event_id
            || leased.state()
                != (ConsumerDeliveryStateV1::Leased {
                    attempt: lease.attempt,
                    token: lease.token,
                    expires_at: lease.expires_at,
                })
            || proof.context_head < lease.event_id.commit_sequence()
            || (matches!(transition, EventConsumerTransitionV1::PolicySelect { .. })
                && admission.is_none())
        {
            return Err(corrupt());
        }
        let write = ConsumerWrite::begin(self)?;
        let view = write.view()?;
        let observed_at = observe_time()?;
        let database_id = read_database_id(view)?;
        if database_id != identity.database_id() {
            return Err(corrupt());
        }
        let current = read_snapshot(view, database_id, identity.identity_hash())?;
        let metadata = |key: &str| {
            view.point(JournalTable::Meta, key.as_bytes())?
                .ok_or_else(corrupt)
        };
        let incarnation = *crate::codec::decode_history_incarnation_v1(&metadata(
            crate::layout::META_HISTORY_INCARNATION,
        )?)?
        .value();
        let capability = view.capability(database_id, proof.capability_id)?;
        let authorized = capability.as_ref().is_some_and(|capability| {
            capability.revision() == proof.capability_revision
                && matches!(capability.lifecycle(), CapabilityLifecycleV1::Active)
                && admission
                    .as_ref()
                    .is_none_or(|fence| fence.capability() == capability)
        });
        let live_at = |time| {
            time < lease.expires_at
                && capability.as_ref().is_some_and(|capability| {
                    capability.issued_at() <= time && time < capability.expires_at()
                })
        };
        let state_changed = || CoordinateConsumerLeaseResultV1 {
            transition: EventConsumerTransitionResultV1::StateChanged,
            leases: Vec::new(),
            status: current.as_ref().map(status_from_snapshot),
        };
        if current != expected
            || incarnation != consumer.history_incarnation()
            || !authorized
            || !live_at(observed_at)
            || admission_head.is_some_and(|head| head != proof.context_head)
            || !hydrated_reads_unchanged(view, proof.context_head, &proof.read_set)?
            || !view.serves_hydration_catalog(proof.catalog_hash, proof.serving_version)?
            || !verify_empty_prefix_anchor(view, consumer.partition_hash(), lease.event_id)?
            || match admission.as_ref() {
                Some(fence) => {
                    admission_decision(fence, lease.event_id) != Some(true)
                        || !revalidate_event_policy_admission(view, database_id, fence)?
                }
                None => false,
            }
        {
            write.abort()?;
            return Ok(state_changed());
        }
        let evaluated =
            evaluate_event_consumer_transition(current.clone(), transition).map_err(state_error)?;
        let EvaluatedEventConsumerTransitionV1::Replace(replacement) = evaluated else {
            return Err(corrupt());
        };
        // Bounded evidence work can cross the original lease or capability
        // deadline. Sample again at the final writer safe point before staging.
        if !live_at(observe_time()?) {
            write.abort()?;
            return Ok(state_changed());
        }
        write.replace(current.as_ref(), replacement.as_ref())?;
        write.commit(TransitionLabel::Lease)?;
        Ok(CoordinateConsumerLeaseResultV1 {
            transition: EventConsumerTransitionResultV1::Applied,
            leases: vec![lease],
            status: Some(status_from_snapshot(replacement.as_ref())),
        })
    }

    /// Revalidates current event authority and resolves one lease atomically.
    pub fn coordinate_protected_event_consumer_resolution(
        &mut self,
        mut request: ProtectedEventConsumerResolutionV1,
    ) -> Result<EventConsumerTransitionResultV1, StorageError> {
        let write = ConsumerWrite::begin(self)?;
        let view = write.view()?;
        let database_id = read_database_id(view)?;
        if request.acknowledgement.identity.database_id() != database_id {
            return Err(corrupt());
        }
        let identity = request.acknowledgement.identity.identity_hash();
        let current = read_snapshot(view, database_id, identity)?;
        let Some(snapshot) = current.as_ref() else {
            write.abort()?;
            return Ok(EventConsumerTransitionResultV1::NotFound);
        };
        if request.admission.observed_at() != request.acknowledgement.observed_at
            || !request
                .admission
                .covers(&request.acknowledgement.selected_prefix)
            || !revalidate_event_policy_admission(view, database_id, &request.admission)?
            || admission_decision(&request.admission, request.acknowledgement.event_id)
                != Some(true)
        {
            write.abort()?;
            return Ok(EventConsumerTransitionResultV1::StateChanged);
        }
        retain_checkpoint_members(
            &mut request.acknowledgement.selected_prefix,
            snapshot,
            &request.admission,
        );
        let transition = match prepare_consumer_resolution(
            snapshot,
            &request.acknowledgement,
            request.retry_at,
        )? {
            PreparedConsumerResolutionV1::NoChange(result) => {
                write.abort()?;
                return Ok(result);
            }
            PreparedConsumerResolutionV1::Transition(transition) => transition,
        };
        let evaluated =
            evaluate_event_consumer_transition(current.clone(), transition).map_err(state_error)?;
        let replacement = match evaluated {
            EvaluatedEventConsumerTransitionV1::Replace(replacement) => replacement,
            EvaluatedEventConsumerTransitionV1::NoChange(result) => {
                write.abort()?;
                return Ok(result);
            }
            EvaluatedEventConsumerTransitionV1::Retire(_) => return Err(corrupt()),
        };
        write.replace(current.as_ref(), replacement.as_ref())?;
        write.commit(TransitionLabel::Acknowledge)?;
        Ok(EventConsumerTransitionResultV1::Applied)
    }
}

impl RedbOperationalPorts {
    /// Evaluates a batched acknowledgement under the writer lease against the
    /// composite view and commits its one net transition together with its
    /// `Started` and `Succeeded` service-audit pair (`ADR-0421` decisions 2 to
    /// 5). Returns one answer per lease in request order.
    pub fn coordinate_event_consumer_acknowledgement_batch(
        &mut self,
        mut request: EventConsumerAcknowledgementBatchV1,
    ) -> Result<Vec<EventConsumerTransitionResultV1>, StorageError> {
        let leases = request.acknowledgement.leases.len();
        if leases == 0 || leases > riffdb_storage_api::MAX_CONSUMER_BATCH_ITEMS {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let wait = riffdb_storage_api::service_audit_admission_wait(&[
            request.started_audit.clone(),
            request.succeeded_audit.clone(),
        ]);
        let write = ConsumerWrite::begin_within(self, &wait)?;
        let database_id = {
            let view = write.view()?;
            read_database_id(view)?
        };
        if request.acknowledgement.identity.database_id() != database_id {
            return Err(corrupt());
        }
        let audits = match write.prepare_fused_acknowledgement_audits(
            &request.acknowledgement.identity,
            &request.started_audit,
            &request.succeeded_audit,
        ) {
            Ok(audits) => audits,
            Err(error) if error.kind() == StorageErrorKind::RequestConflict => {
                write.abort()?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };

        let admission = match request.evaluation {
            EventConsumerAcknowledgementEvaluationV1::NotFound => {
                write.commit_audit_pair_only(
                    self,
                    &request.started_audit,
                    &request.succeeded_audit,
                    audits,
                )?;
                return Ok(vec![EventConsumerTransitionResultV1::NotFound; leases]);
            }
            EventConsumerAcknowledgementEvaluationV1::PolicyStateChanged => {
                write.commit_audit_pair_only(
                    self,
                    &request.started_audit,
                    &request.succeeded_audit,
                    audits,
                )?;
                return Ok(vec![EventConsumerTransitionResultV1::StateChanged; leases]);
            }
            EventConsumerAcknowledgementEvaluationV1::Evaluate { admission } => admission,
        };

        let (current, invalid_policy) = {
            let view = write.view()?;
            let identity = request.acknowledgement.identity.identity_hash();
            let current = read_snapshot(view, database_id, identity)?;
            let invalid_policy = match (current.as_ref(), admission.as_deref()) {
                (Some(_), Some(admission)) => {
                    let above = request
                        .acknowledgement
                        .leases
                        .iter()
                        .map(|lease| lease.event_id)
                        .filter(|event_id| request.acknowledgement.prefix_after.precedes(*event_id))
                        .collect::<Vec<_>>();
                    admission.observed_at() != request.acknowledgement.observed_at
                        || !admission.covers(&request.acknowledgement.selected_prefix)
                        || !revalidate_event_policy_admission(view, database_id, admission)?
                        || above
                            .iter()
                            .any(|event_id| admission_decision(admission, *event_id) != Some(true))
                }
                _ => false,
            };
            (current, invalid_policy)
        };

        let Some(snapshot) = current.as_ref() else {
            write.commit_audit_pair_only(
                self,
                &request.started_audit,
                &request.succeeded_audit,
                audits,
            )?;
            return Ok(vec![EventConsumerTransitionResultV1::NotFound; leases]);
        };
        if invalid_policy {
            write.commit_audit_pair_only(
                self,
                &request.started_audit,
                &request.succeeded_audit,
                audits,
            )?;
            return Ok(vec![EventConsumerTransitionResultV1::StateChanged; leases]);
        }
        if let Some(admission) = admission.as_deref() {
            retain_checkpoint_members(
                &mut request.acknowledgement.selected_prefix,
                snapshot,
                admission,
            );
        }
        let prepared = prepare_consumer_acknowledgement_batch(snapshot, &request.acknowledgement)?;
        if admission.is_none()
            && request.acknowledgement.identity.principal().is_some()
            && prepared.transition.is_some()
        {
            // A protected consumer's lease applies only under re-evaluated
            // current-row policy.
            return Err(corrupt());
        }
        let Some(transition) = prepared.transition else {
            write.commit_audit_pair_only(
                self,
                &request.started_audit,
                &request.succeeded_audit,
                audits,
            )?;
            return Ok(prepared.answers);
        };
        let evaluated =
            evaluate_event_consumer_transition(current.clone(), transition).map_err(state_error)?;
        let replacement = match evaluated {
            EvaluatedEventConsumerTransitionV1::Replace(replacement) => replacement,
            EvaluatedEventConsumerTransitionV1::NoChange(result) => {
                write.commit_audit_pair_only(
                    self,
                    &request.started_audit,
                    &request.succeeded_audit,
                    audits,
                )?;
                return Ok(vec![result; leases]);
            }
            EvaluatedEventConsumerTransitionV1::Retire(_) => return Err(corrupt()),
        };

        write.stage_fused_started_audit(&audits)?;
        write.replace(current.as_ref(), replacement.as_ref())?;
        write.stage_fused_succeeded_audit_and_allocator(&audits)?;
        write.commit_fused_acknowledgement(TransitionLabel::Acknowledge, audits)?;
        Ok(prepared.answers)
    }
}

fn retain_checkpoint_members(
    selected: &mut Vec<EventId>,
    snapshot: &EventConsumerSnapshotV1,
    admission: &EventPolicyAdmissionFenceV1,
) {
    selected.retain(|event_id| {
        admission_decision(admission, *event_id) == Some(true)
            || snapshot
                .deliveries()
                .binary_search_by_key(event_id, StoredEventConsumerDeliveryV1::event_id)
                .is_ok()
            || snapshot
                .consumer()
                .sparse_resolutions()
                .binary_search_by_key(event_id, |resolution| resolution.event_id())
                .is_ok()
    });
}

fn validate_protected_request(request: &ProtectedEventConsumerLeaseV1) -> Result<(), StorageError> {
    if request.history_incarnation == 0
        || request.observed_at >= request.expires_at
        || request.batch_limit == 0
        || usize::from(request.batch_limit) > MAX_CONSUMER_BATCH_ITEMS
        || request.in_flight_limit == 0
        || usize::from(request.in_flight_limit) > MAX_CONSUMER_IN_FLIGHT
        || request.selected_events.len() > riffdb_storage_api::MAX_PROTECTED_CONSUMER_WINDOW_ITEMS
        || request.tokens.len() < usize::from(request.batch_limit)
        || !strict_event_order(&request.selected_events)
        || request
            .rank_prefix
            .is_some_and(|prefix| Some(prefix.after()) != request.scan_after)
    {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    Ok(())
}

/// The protected replay reader: event, commit, and provenance rows at the
/// composite view, and partition routes from the operational route reader.
///
/// A command capsule owns its events' routes and writes no physical route row,
/// so the view's route table alone omits them. The operational reader is the
/// one every replay route scan uses: it merges capsule-derived and physical
/// routes. Its upper fence was observed before the view opened, so each route
/// at or below the fence names an event the view holds; a route the view
/// cannot resolve is corrupt.
struct ProtectedEventReplayReader<'a> {
    view: &'a dyn ConsumerView,
    routes: &'a dyn PartitionEventRouteReader,
}

impl PartitionEventRouteReader for ProtectedEventReplayReader<'_> {
    fn scan_partition_event_routes(
        &self,
        request: EventRouteScanRequestV1,
    ) -> Result<EventRouteScanV1, StorageError> {
        self.routes.scan_partition_event_routes(request)
    }
}

impl AuthoritativePointReader for ProtectedEventReplayReader<'_> {
    fn read_entity(
        &self,
        target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        let Some(row) = self
            .view
            .point(JournalTable::Entities, encode_entity_key(target.key()))?
        else {
            return Ok(None);
        };
        let record = decode_entity_record_v1(&row)?.into_parts().0;
        if record.target() != target {
            return Err(corrupt());
        }
        Ok(Some(record))
    }

    fn read_stored_outcome(
        &self,
        _identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        Err(storage_error(StorageErrorKind::InvariantViolation))
    }

    fn read_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        self.view.commit(sequence)
    }

    fn read_provenance(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        let key = encode_provenance_key(provenance_id);
        let Some(row) = self.view.point(JournalTable::Provenance, key.as_slice())? else {
            return Ok(None);
        };
        let record = match decode_command_locator_v1(&row) {
            Ok(locator) => {
                let locator = locator.into_parts().0;
                let command = self
                    .view
                    .command_member(locator.commit_sequence())?
                    .ok_or_else(corrupt)?;
                if command.base().commit_sequence() != locator.commit_sequence() {
                    return Err(corrupt());
                }
                command.base().provenance().clone()
            }
            Err(_) => decode_provenance_record_v1(&row)?.into_parts().0,
        };
        if record.provenance_id() != provenance_id {
            return Err(corrupt());
        }
        Ok(Some(record))
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        current_event(self.view, event_id)
    }
}

/// The provenance of `commit` at `view`: from the command capsule that owns
/// the commit when one does, since a capsule writes no physical provenance
/// row, else from the physical provenance row.
fn commit_provenance(
    view: &dyn ConsumerView,
    reader: &ProtectedEventReplayReader<'_>,
    commit: &StoredCommitRecordV1,
) -> Result<StoredProvenanceRecordV1, StorageError> {
    let record = match view.command_member(commit.commit_sequence())? {
        Some(command) => {
            if command.base().commit_sequence() != commit.commit_sequence() {
                return Err(corrupt());
            }
            command.base().provenance().clone()
        }
        None => reader
            .read_provenance(commit.provenance_id())?
            .ok_or_else(corrupt)?,
    };
    if record.provenance_id() != commit.provenance_id() {
        return Err(corrupt());
    }
    Ok(record)
}

/// The event `event_id` names: from its command capsule when one owns it,
/// else from its physical event row.
fn current_event(
    view: &dyn ConsumerView,
    event_id: EventId,
) -> Result<Option<StoredDurableEventV1>, StorageError> {
    if let Some(CommandAuthorityMember::CapsuleV2(capsule)) =
        view.command_member(event_id.commit_sequence())?
    {
        let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
        let event = capsule.events().get(ordinal).ok_or_else(corrupt)?;
        if event.event_id() != event_id {
            return Err(corrupt());
        }
        return Ok(Some(event.clone()));
    }
    let Some(row) = view.point(JournalTable::Events, encode_event_key(event_id).as_slice())? else {
        return Ok(None);
    };
    let event = decode_durable_event_v1(&row)?.into_parts().0;
    if event.event_id() != event_id {
        return Err(corrupt());
    }
    Ok(Some(event))
}

fn retention_watermark(view: &dyn ConsumerView) -> Result<u64, StorageError> {
    Ok(
        match view.point(
            JournalTable::Meta,
            crate::layout::META_RETENTION_WATERMARK.as_bytes(),
        )? {
            Some(encoded) => {
                riffdb_storage_api::proto_codec::decode_retention_watermark_v1(&encoded)
                    .map_err(crate::error::codec_error)?
                    .value()
                    .watermark_sequence()
            }
            None => 0,
        },
    )
}

fn admission_decision(admission: &EventPolicyAdmissionFenceV1, event_id: EventId) -> Option<bool> {
    admission_observation(admission, event_id).map(EventPolicyAdmissionObservationV1::admitted)
}

fn admission_observation(
    admission: &EventPolicyAdmissionFenceV1,
    event_id: EventId,
) -> Option<&EventPolicyAdmissionObservationV1> {
    admission
        .observations()
        .binary_search_by_key(&event_id, |observation| observation.event().event_id())
        .ok()
        .map(|index| &admission.observations()[index])
}

fn revalidate_event_policy_admission(
    view: &dyn ConsumerView,
    database_id: DatabaseId,
    admission: &EventPolicyAdmissionFenceV1,
) -> Result<bool, StorageError> {
    let Some(current_capability) =
        view.capability(database_id, admission.capability().capability_id())?
    else {
        return Ok(false);
    };
    if &current_capability != admission.capability()
        || !matches!(
            current_capability.lifecycle(),
            CapabilityLifecycleV1::Active
        )
        || current_capability.issued_at() > admission.observed_at()
        || admission.observed_at() >= current_capability.expires_at()
    {
        return Ok(false);
    }

    // Observations are in event order. Reuse the decoded command capsule
    // for consecutive members without retaining a second commit in memory.
    let mut command = None;
    for observation in admission.observations() {
        let event_id = observation.event().event_id();
        let sequence = event_id.commit_sequence();
        if command.as_ref().is_none_or(|(prior, _)| *prior != sequence) {
            drop(command.take());
            command = Some((sequence, view.command_member(sequence)?));
        }
        let current_event = match command.as_ref().and_then(|(_, member)| member.as_ref()) {
            Some(CommandAuthorityMember::CapsuleV2(capsule)) => {
                let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
                capsule.events().get(ordinal).cloned().ok_or_else(corrupt)?
            }
            Some(CommandAuthorityMember::CapsuleV1(_)) | None => {
                let Some(row) =
                    view.point(JournalTable::Events, encode_event_key(event_id).as_slice())?
                else {
                    return Ok(false);
                };
                decode_durable_event_v1(&row)?.into_parts().0
            }
        };
        if &current_event != observation.event() {
            return Ok(false);
        }
        let current_record = match observation.event().policy_anchor() {
            None => None,
            Some(anchor) => view
                .point(
                    JournalTable::Entities,
                    encode_entity_key(anchor.source().key()),
                )?
                .map(|row| decode_entity_record_v1(&row).map(|item| item.into_parts().0))
                .transpose()?,
        };
        if current_record.as_ref() != observation.current() {
            return Ok(false);
        }
        for relationship in observation.relationships() {
            let exists = indexed_relationship_exists(
                view,
                relationship.index_prefix(),
                relationship.partition(),
            )?;
            if exists != relationship.exists() {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Index rows one relationship probe reads per page.
const RELATIONSHIP_PAGE_ROWS: usize = 256;

fn indexed_relationship_exists(
    view: &dyn ConsumerView,
    index_prefix: &[u8],
    partition: &riffdb_types::PartitionKey,
) -> Result<bool, StorageError> {
    event_relationship_exists_from_range(index_prefix, partition, |start, end, max| {
        view.range(JournalTable::SecondaryIndexes, start, Some(end), max)
    })
}

pub(crate) fn event_relationship_exists_from_range<B: AsRef<[u8]>>(
    index_prefix: &[u8],
    partition: &riffdb_types::PartitionKey,
    read_range: impl Fn(&[u8], &[u8], usize) -> Result<Vec<(B, B)>, StorageError>,
) -> Result<bool, StorageError> {
    let upper = exclusive_prefix_end(index_prefix)
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    let maximum =
        usize::try_from(riffdb_types::MAX_APPLICATION_QUERY_SCANNED_ROWS).unwrap_or(usize::MAX);
    let mut inspected = 0usize;
    let mut start = index_prefix.to_vec();
    loop {
        let rows = read_range(&start, &upper, RELATIONSHIP_PAGE_ROWS)?;
        let complete = rows.len() < RELATIONSHIP_PAGE_ROWS;
        let Some((last, _)) = rows.last() else {
            return Ok(false);
        };
        let mut next = last.as_ref().to_vec();
        next.push(0);
        for (key, value) in rows {
            if inspected == maximum {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            inspected = inspected.saturating_add(1);
            let key = decode_index_entry_key(key.as_ref()).map_err(|_| corrupt())?;
            let entry = decode_index_entry_v2(value.as_ref())?.into_parts().0;
            if entry.key() != &key {
                return Err(corrupt());
            }
            if entry.partition_key() == partition {
                return Ok(true);
            }
        }
        if complete {
            return Ok(false);
        }
        start = next;
    }
}
fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    let position = upper.iter().rposition(|byte| *byte != u8::MAX)?;
    upper[position] = upper[position].saturating_add(1);
    upper.truncate(position + 1);
    Some(upper)
}

fn strict_event_order(events: &[EventId]) -> bool {
    events.windows(2).all(|pair| pair[0] < pair[1])
}

impl EventConsumerRepository for RedbOperationalPorts {
    fn inspect_event_consumer(
        &self,
        identity: EventConsumerIdentityHash,
    ) -> Result<Option<EventConsumerSnapshotV1>, StorageError> {
        // The published composite view: a transition is visible once its
        // frame is durable and published (`ADR-0418` decision 4).
        let access = self.begin_composite_read()?;
        let database_id = read_database_id(&access)?;
        read_snapshot(&access, database_id, identity)
    }

    fn transition_event_consumer(
        &mut self,
        transition: EventConsumerTransitionV1,
    ) -> Result<EventConsumerTransitionResultV1, StorageError> {
        let write = ConsumerWrite::begin(self)?;
        let view = write.view()?;
        let database_id = read_database_id(view)?;
        let identity = transition.consumer_identity_hash();
        let label = transition_label(&transition);
        let current = read_snapshot(view, database_id, identity)?;
        let empty_prefix_anchor = match &transition {
            EventConsumerTransitionV1::CreateAndLease {
                consumer,
                candidates,
            } if candidates.is_empty() => match consumer.checkpoint() {
                riffdb_storage_api::ConsumerCheckpointV1::After(upper) => {
                    Some((consumer.partition_hash(), upper))
                }
                riffdb_storage_api::ConsumerCheckpointV1::BeforeFirst => None,
            },
            EventConsumerTransitionV1::Lease {
                replacement_consumer,
                candidates,
                ..
            } if candidates.is_empty()
                && current.as_ref().is_some_and(|snapshot| {
                    snapshot.consumer().checkpoint() != replacement_consumer.checkpoint()
                }) =>
            {
                match replacement_consumer.checkpoint() {
                    riffdb_storage_api::ConsumerCheckpointV1::After(upper) => {
                        Some((replacement_consumer.partition_hash(), upper))
                    }
                    riffdb_storage_api::ConsumerCheckpointV1::BeforeFirst => None,
                }
            }
            _ => None,
        };
        if let Some((partition_hash, upper)) = empty_prefix_anchor
            && !verify_empty_prefix_anchor(view, partition_hash, upper)?
        {
            write.abort()?;
            return Ok(EventConsumerTransitionResultV1::StateChanged);
        }
        let evaluated =
            evaluate_event_consumer_transition(current.clone(), transition).map_err(state_error)?;
        match evaluated {
            EvaluatedEventConsumerTransitionV1::NoChange(result) => {
                write.abort()?;
                Ok(result)
            }
            EvaluatedEventConsumerTransitionV1::Replace(replacement) => {
                write.replace(current.as_ref(), replacement.as_ref())?;
                write.commit(label)?;
                Ok(EventConsumerTransitionResultV1::Applied)
            }
            EvaluatedEventConsumerTransitionV1::Retire(identity) => {
                write.remove(current.as_ref(), identity)?;
                write.commit(label)?;
                Ok(EventConsumerTransitionResultV1::Applied)
            }
        }
    }

    fn inspect_event_consumer_inventory(
        &self,
    ) -> Result<Vec<EventConsumerSnapshotV1>, StorageError> {
        let access = self.begin_composite_read()?;
        let database_id = read_database_id(&access)?;
        read_consumers(&access, database_id)?
            .into_iter()
            .map(|consumer| {
                let rows = read_deliveries(&access, consumer.identity().identity_hash())?;
                EventConsumerSnapshotV1::new(consumer, rows).map_err(state_error)
            })
            .collect()
    }

    fn event_consumer_retention_low_water(&self) -> Result<Option<u64>, StorageError> {
        retention_low_water_from_view(&self.begin_composite_read()?)
    }
}

/// The kill-point label of a consumer transition (`ADR-0418` Checks).
const fn transition_label(transition: &EventConsumerTransitionV1) -> TransitionLabel {
    match transition {
        EventConsumerTransitionV1::CreateAndLease { .. }
        | EventConsumerTransitionV1::Lease { .. }
        | EventConsumerTransitionV1::PolicySelect { .. } => TransitionLabel::Lease,
        EventConsumerTransitionV1::Acknowledge { .. }
        | EventConsumerTransitionV1::AcknowledgeBatch { .. }
        | EventConsumerTransitionV1::NegativeAcknowledge { .. } => TransitionLabel::Acknowledge,
        EventConsumerTransitionV1::Seek { .. }
        | EventConsumerTransitionV1::Retire { .. }
        | EventConsumerTransitionV1::Recover { .. } => TransitionLabel::Seek,
    }
}

/// Verifies in O(1) that an empty-prefix `scanned_upper` checkpoint names an
/// authoritative event on `partition_hash` (`F-123`), at the state the
/// transition evaluates against. Returns `Ok(false)` when the anchor was
/// concurrently pruned below `META_RETENTION_WATERMARK` (so the caller aborts
/// with `StateChanged`), and fails closed with `InvalidShape` if the anchor
/// never existed.
fn verify_empty_prefix_anchor(
    view: &dyn ConsumerView,
    partition_hash: PartitionKeyHash,
    upper: EventId,
) -> Result<bool, StorageError> {
    let anchor_present = match view.command_member(upper.commit_sequence())? {
        Some(CommandAuthorityMember::CapsuleV2(capsule)) => {
            capsule.base().commit().partition_hash() == partition_hash
                && capsule
                    .events()
                    .iter()
                    .any(|event| event.event_id() == upper)
        }
        Some(CommandAuthorityMember::CapsuleV1(capsule)) => {
            capsule.commit().partition_hash() == partition_hash
                && capsule
                    .commit()
                    .events()
                    .iter()
                    .any(|event| event.event_id() == upper)
        }
        None => {
            view.point(
                JournalTable::EventRoutes,
                encode_event_route_key(partition_hash, upper).as_slice(),
            )?
            .is_some()
                && view
                    .point(JournalTable::Events, encode_event_key(upper).as_slice())?
                    .is_some()
        }
    };
    if anchor_present {
        return Ok(true);
    }
    if upper.commit_sequence().get() <= retention_watermark(view)? {
        return Ok(false);
    }
    Err(state_error(ConsumerStateError::InvalidShape))
}

/// Maximum later commits a hydrated lease may validate instead of refusing.
const MAX_HYDRATED_LEASE_VALIDATION_COMMITS: u64 = 64;

/// Whether no command after the hydration view changed an entity it read.
///
/// Every command in `(context_head, head]` must carry exact entity
/// transitions, which include deletes. Anything that cannot be decided within
/// the bound, including a non-command sequence or a legacy capsule without
/// transitions, answers `false` so the pull refuses and is retried.
fn hydrated_reads_unchanged(
    view: &dyn ConsumerView,
    context_head: CommitSequence,
    read_set: &riffdb_storage_api::HydrationReadSetV1,
) -> Result<bool, StorageError> {
    let head = consumer_application_head(view)?.ok_or_else(corrupt)?;
    if head < context_head {
        return Err(corrupt());
    }
    if head.get() - context_head.get() > MAX_HYDRATED_LEASE_VALIDATION_COMMITS {
        return Ok(false);
    }
    for raw in context_head.get() + 1..=head.get() {
        let sequence = CommitSequence::new(raw).ok_or_else(corrupt)?;
        let Some(CommandAuthorityMember::CapsuleV2(command)) = view.command_member(sequence)?
        else {
            return Ok(false);
        };
        if command.entity_transitions().is_empty()
            && !command.base().commit().entity_references().is_empty()
        {
            return Ok(false);
        }
        if command
            .entity_transitions()
            .iter()
            .any(|transition| read_set.covers(transition.target()))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn consumer_application_head(
    view: &dyn ConsumerView,
) -> Result<Option<CommitSequence>, StorageError> {
    let row = view
        .point(
            JournalTable::Meta,
            crate::layout::META_APPLICATION_SEQUENCE.as_bytes(),
        )?
        .ok_or_else(corrupt)?;
    let allocator = *crate::codec::decode_application_sequence_allocator_v1(&row)?.value();
    Ok(crate::reads::snapshot_head_from_allocator(allocator))
}

fn read_database_id(view: &dyn ConsumerView) -> Result<DatabaseId, StorageError> {
    let row = view
        .point(JournalTable::Meta, META_DATABASE_ID.as_bytes())?
        .ok_or_else(corrupt)?;
    Ok(*decode_database_identity_v1(&row)?.value())
}

/// The consumer `identity` and its delivery rows, at `view`.
pub(crate) fn read_snapshot(
    view: &dyn ConsumerView,
    database_id: DatabaseId,
    identity: EventConsumerIdentityHash,
) -> Result<Option<EventConsumerSnapshotV1>, StorageError> {
    let key = encode_event_consumer_key(identity);
    let Some(row) = view.point(JournalTable::EventConsumers, key.as_slice())? else {
        return Ok(None);
    };
    let consumer = decode_event_consumer_v1(&row)?.into_parts().0;
    validate_consumer_key(database_id, key.as_slice(), &consumer)?;
    let delivery_rows = read_deliveries(view, identity)?;
    EventConsumerSnapshotV1::new(consumer, delivery_rows)
        .map(Some)
        .map_err(state_error)
}

fn read_deliveries(
    view: &dyn ConsumerView,
    identity: EventConsumerIdentityHash,
) -> Result<Vec<StoredEventConsumerDeliveryV1>, StorageError> {
    let (lower, end) = delivery_bounds(identity);
    let entries = view.range(
        JournalTable::EventConsumerDeliveries,
        lower.as_slice(),
        Some(end.as_slice()),
        MAX_CONSUMER_DELIVERY_RECORDS.saturating_add(1),
    )?;
    if entries.len() > MAX_CONSUMER_DELIVERY_RECORDS {
        return Err(corrupt());
    }
    let mut rows = Vec::with_capacity(entries.len());
    for (key, value) in entries {
        let (key_identity, event_id) =
            decode_event_consumer_delivery_key(&key).map_err(|_| corrupt())?;
        let delivery = decode_event_consumer_delivery_v1(&value)?.into_parts().0;
        if key_identity != identity
            || delivery.consumer_identity_hash() != identity
            || delivery.event_id() != event_id
        {
            return Err(corrupt());
        }
        rows.push(delivery);
    }
    Ok(rows)
}

/// Every consumer row at `view`, checked against its key and database.
fn read_consumers(
    view: &dyn ConsumerView,
    database_id: DatabaseId,
) -> Result<Vec<StoredEventConsumerV1>, StorageError> {
    let entries = view.range(
        JournalTable::EventConsumers,
        &[],
        None,
        MAX_EVENT_CONSUMERS.saturating_add(1),
    )?;
    if entries.len() > MAX_EVENT_CONSUMERS {
        return Err(corrupt());
    }
    entries
        .into_iter()
        .map(|(key, value)| {
            let consumer = decode_event_consumer_v1(&value)?.into_parts().0;
            validate_consumer_key(database_id, &key, &consumer)?;
            Ok(consumer)
        })
        .collect()
}

/// The lowest retention frontier of every consumer at `view`: the published
/// composite view for an online retention step (`ADR-0418` decision 4).
pub(crate) fn retention_low_water_from_view(
    view: &dyn ConsumerView,
) -> Result<Option<u64>, StorageError> {
    let database_id = read_database_id(view)?;
    Ok(read_consumers(view, database_id)?
        .iter()
        .map(|consumer| consumer.checkpoint().retention_frontier())
        .min())
}

#[cfg(test)]
#[allow(
    clippy::items_after_test_module,
    reason = "the local proof is adjacent to the private replacement helper it exercises"
)]
mod tests {
    use super::*;
    use crate::{RedbDormantPorts, RedbStore};
    use riffdb_storage_api::EventConsumerSnapshotV1;
    use riffdb_types::{
        EventConsumerName, QueryParameterHash, ReactiveModuleHash, ReactiveOperationName,
    };
    use std::path::PathBuf;

    /// A writer view with only an application head. The flag forbids reading
    /// command members, to prove a refusal precedes them; `commands` serves
    /// commands that change no entity.
    struct HeadOnlyView(CommitSequence, bool);

    struct UnrelatedCommandsView(CommitSequence);

    impl ConsumerView for HeadOnlyView {
        fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            assert!(
                table == JournalTable::Meta
                    && key == crate::layout::META_APPLICATION_SEQUENCE.as_bytes()
            );
            let next = self.0.checked_next().expect("next sequence");
            Ok(Some(
                crate::codec::encode_application_sequence_allocator_v1(
                    riffdb_storage_api::ApplicationSequenceAllocator::Next(next),
                )
                .expect("allocator")
                .as_bytes()
                .to_vec(),
            ))
        }
        fn range(
            &self,
            _: JournalTable,
            _: &[u8],
            _: Option<&[u8]>,
            _: usize,
        ) -> Result<Vec<crate::consumer_view::ViewRow>, StorageError> {
            unreachable!("read-set validation reads no ranges")
        }
        fn command_member(
            &self,
            _: CommitSequence,
        ) -> Result<Option<CommandAuthorityMember>, StorageError> {
            assert!(self.1, "a refusal must precede reading command members");
            Ok(None)
        }
        fn commit(
            &self,
            _: CommitSequence,
        ) -> Result<Option<riffdb_storage_api::StoredCommitRecordV1>, StorageError> {
            unreachable!("read-set validation reads command members")
        }
        fn capability(
            &self,
            _: DatabaseId,
            _: riffdb_types::CapabilityId,
        ) -> Result<Option<riffdb_storage_api::StoredCapabilityRecordV1>, StorageError> {
            unreachable!("read-set validation reads no capability")
        }
        fn serves_hydration_catalog(
            &self,
            _: riffdb_types::ContractBundleHash,
            _: riffdb_types::ContractVersion,
        ) -> Result<bool, StorageError> {
            unreachable!("read-set validation reads no catalog")
        }
    }

    impl ConsumerView for UnrelatedCommandsView {
        fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            HeadOnlyView(self.0, false).point(table, key)
        }
        fn range(
            &self,
            _: JournalTable,
            _: &[u8],
            _: Option<&[u8]>,
            _: usize,
        ) -> Result<Vec<crate::consumer_view::ViewRow>, StorageError> {
            unreachable!("read-set validation reads no ranges")
        }
        fn command_member(
            &self,
            sequence: CommitSequence,
        ) -> Result<Option<CommandAuthorityMember>, StorageError> {
            Ok(Some(CommandAuthorityMember::CapsuleV2(
                crate::derived::follower_indexes::capsule(sequence),
            )))
        }
        fn commit(
            &self,
            _: CommitSequence,
        ) -> Result<Option<riffdb_storage_api::StoredCommitRecordV1>, StorageError> {
            unreachable!("read-set validation reads command members")
        }
        fn capability(
            &self,
            _: DatabaseId,
            _: riffdb_types::CapabilityId,
        ) -> Result<Option<riffdb_storage_api::StoredCapabilityRecordV1>, StorageError> {
            unreachable!("read-set validation reads no capability")
        }
        fn serves_hydration_catalog(
            &self,
            _: riffdb_types::ContractBundleHash,
            _: riffdb_types::ContractVersion,
        ) -> Result<bool, StorageError> {
            unreachable!("read-set validation reads no catalog")
        }
    }

    fn nothing_read() -> riffdb_storage_api::HydrationReadSetV1 {
        riffdb_storage_api::HydrationReadSetV1::new(Vec::new()).expect("empty read set")
    }

    // req: CTX-002
    #[test]
    fn a_hydrated_lease_refuses_more_than_64_later_commits_and_any_non_command() {
        let at = |raw| CommitSequence::new(raw).expect("sequence");
        // No later commit: nothing to validate.
        assert!(
            hydrated_reads_unchanged(&HeadOnlyView(at(10), false), at(10), &nothing_read())
                .unwrap()
        );
        // 65 later commits refuse before any member is read, even if none
        // touched the read set.
        assert!(
            !hydrated_reads_unchanged(&HeadOnlyView(at(75), false), at(10), &nothing_read())
                .unwrap()
        );
        // A later sequence with no command member cannot be validated.
        assert!(
            !hydrated_reads_unchanged(&HeadOnlyView(at(11), true), at(10), &nothing_read())
                .unwrap()
        );
        // Exactly 64 later commands that change no entity are validated and
        // accepted; the 65th refuses above.
        assert!(
            hydrated_reads_unchanged(&UnrelatedCommandsView(at(74)), at(10), &nothing_read())
                .unwrap()
        );
        // A head behind the hydration view is corruption.
        assert!(
            hydrated_reads_unchanged(&HeadOnlyView(at(9), false), at(10), &nothing_read()).is_err()
        );
    }

    struct TestDatabasePath(
        PathBuf,
        #[expect(
            dead_code,
            reason = "RAII guard keeps scoped test directory alive until Drop"
        )]
        crate::test_path::ScopedDirectory,
    );

    impl TestDatabasePath {
        fn new(name: &str) -> Self {
            let scope = crate::test_path::ScopedDirectory::new(name);
            Self(scope.join("database.redb"), scope)
        }
    }

    fn test_database_id() -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1, [0x77; 10]).expect("database")
    }

    fn replacement() -> EventConsumerSnapshotV1 {
        let identity = EventConsumerIdentityV1::new(
            test_database_id(),
            ReactiveModuleHash::from_bytes([1; 32]),
            ReactiveOperationName::new("WorkspaceEvents").expect("operation"),
            QueryParameterHash::from_bytes([2; 32]),
            EventConsumerName::new("worker-1").expect("consumer"),
        );
        EventConsumerSnapshotV1::new(
            StoredEventConsumerV1::initial(identity, PartitionKeyHash::from_bytes([3; 32]), 1)
                .expect("initial consumer"),
            Vec::new(),
        )
        .expect("replacement snapshot")
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn every_consumer_replacement_uses_one_closed_request_derived_permit() {
        let path = TestDatabasePath::new("fresh-locator-consumer-replacement-permit");
        let mut store = RedbStore::open(&path.0).expect("open store");
        store
            .initialize_database(test_database_id())
            .expect("initialize store");
        drop(store);
        let store = RedbStore::open(&path.0).expect("reopen fresh process");
        let ports = RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .expect("activate ports");

        let write = ConsumerWrite::begin(&ports).expect("begin consumer write");
        let replacement = replacement();
        write
            .replace(None, &replacement)
            .expect("typed replacement stages exact mutation set");
        write
            .commit(TransitionLabel::Seek)
            .expect("consumer replacement preserves coverage");

        let continuation = ports.begin_write().expect("begin continuation");
        continuation.abort().expect("abort continuation");
    }

    // req: OUT-001, OUT-002, TXN-042, REC-001
    #[test]
    fn restored_consumer_recovery_commits_metadata_without_waiting_for_locators() {
        let path = TestDatabasePath::new("pending-restored-consumer-recovery");
        // A restore stamps a materialized backup, so the seed commits directly.
        let mut store =
            RedbStore::open_with_commit_profile(&path.0, crate::RedbCommitProfile::Hardened)
                .unwrap();
        store.initialize_database(test_database_id()).unwrap();
        let ports = RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        let original = replacement();
        let identity = original.consumer().identity().identity_hash();
        let write = ConsumerWrite::begin(&ports).unwrap();
        write.replace(None, &original).unwrap();
        write.commit(TransitionLabel::Seek).unwrap();
        assert_eq!(
            ports.inspect_event_consumer(identity).unwrap(),
            Some(original.clone())
        );
        drop(ports);

        // Use the native offline restore-incarnation transition. Command
        // locators are redb rows (ADR-0420), so the reopened store needs no
        // locator construction before a journaled consumer transition.
        crate::stamp_history_incarnation(
            &path.0,
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
        let store = RedbStore::open(&path.0).unwrap();
        let mut ports = RedbOperationalPorts {
            shared: store.shared,
        };
        let source = ports.begin_composite_read().unwrap();
        let before = crate::changelog_v3_cursor::history(&source).unwrap();
        assert_eq!(before.lineage().history_incarnation(), 2);
        let observed_at = Timestamp::new(10, 0).unwrap();
        riffdb_storage_api::recover_event_consumers(&mut ports, observed_at, 2)
            .expect("incarnation-only consumer recovery does not require command membership");
        let recovered = ports.inspect_event_consumer(identity).unwrap().unwrap();
        assert_eq!(
            recovered.consumer().identity(),
            original.consumer().identity()
        );
        assert_eq!(recovered.consumer().history_incarnation(), 2);
        assert_eq!(
            recovered.consumer().revision(),
            original.consumer().revision().checked_next().unwrap()
        );
        assert_eq!(
            recovered.consumer().checkpoint(),
            original.consumer().checkpoint()
        );
        assert_eq!(recovered.deliveries(), original.deliveries());
        let current = ports.begin_composite_read().unwrap();
        let after = crate::changelog_v3_cursor::history(&current).unwrap();
        assert!(after.lineage() == before.lineage());
        assert_eq!(
            after.tail().sequence(),
            before.tail().sequence().checked_next().unwrap()
        );
        assert_eq!(after.tail().frontier(), before.tail().frontier());
    }
    // req: TXN-042, REC-001, STO-032
    #[test]
    fn pending_consumer_transition_refuses_incoherent_history_identity_before_durability() {
        // The direct consumer commit exists only under Hardened (`ADR-0418`
        // decision 8).
        let path = TestDatabasePath::new("pending-metadata-history-identity-refusal");
        let hardened = crate::RedbCommitProfile::Hardened;
        let mut store = RedbStore::open_with_commit_profile(&path.0, hardened).unwrap();
        store.initialize_database(test_database_id()).unwrap();
        drop(store);
        let store = RedbStore::open_with_commit_profile(&path.0, hardened).unwrap();
        let ports = RedbOperationalPorts {
            shared: store.shared,
        };
        let source = ports.begin_composite_read().unwrap();
        let before_history = crate::changelog_v3_cursor::history(&source).unwrap();
        let before_incarnation = source
            .read_value(
                crate::journal::JournalTable::Meta,
                crate::layout::META_HISTORY_INCARNATION.as_bytes(),
            )
            .unwrap()
            .unwrap();
        let access = ports
            .begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition,
            )
            .unwrap();
        let altered = crate::codec::encode_history_incarnation_v1(2).unwrap();
        access
            .transaction()
            .unwrap()
            .open_table(crate::layout::META)
            .unwrap()
            .insert(crate::layout::META_HISTORY_INCARNATION, altered.as_bytes())
            .unwrap();
        let error = access
            .commit_for(crate::hooks::RedbTestOperation::EventConsumerTransition)
            .unwrap_err();
        assert_eq!(
            error.kind(),
            StorageErrorKind::CorruptData,
            "metadata attribution cannot bypass coherent history identity checks"
        );
        let current = ports.begin_composite_read().unwrap();
        assert!(crate::changelog_v3_cursor::history(&current).unwrap() == before_history);
        assert_eq!(
            current
                .read_value(
                    crate::journal::JournalTable::Meta,
                    crate::layout::META_HISTORY_INCARNATION.as_bytes(),
                )
                .unwrap()
                .unwrap(),
            before_incarnation
        );
    }
}

/// The consumer `identity` and its delivery rows in a materialized store's
/// tables, for startup's structural inspection.
pub(crate) fn read_snapshot_from_tables<C, D>(
    consumers: &C,
    deliveries: &D,
    database_id: DatabaseId,
    identity: EventConsumerIdentityHash,
) -> Result<Option<EventConsumerSnapshotV1>, StorageError>
where
    C: ReadableTable<&'static [u8], &'static [u8]>,
    D: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_event_consumer_key(identity);
    let Some(row) = consumers
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let consumer = decode_event_consumer_v1(row.value())?.into_parts().0;
    validate_consumer_key(database_id, key.as_slice(), &consumer)?;
    let (lower, end) = delivery_bounds(identity);
    let mut rows = Vec::new();
    for entry in deliveries
        .range(lower.as_slice()..end.as_slice())
        .map_err(precommit_storage_error)?
    {
        if rows.len() == MAX_CONSUMER_DELIVERY_RECORDS {
            return Err(corrupt());
        }
        let (key, value) = entry.map_err(precommit_storage_error)?;
        let (key_identity, event_id) =
            decode_event_consumer_delivery_key(key.value()).map_err(|_| corrupt())?;
        let delivery = decode_event_consumer_delivery_v1(value.value())?
            .into_parts()
            .0;
        if key_identity != identity
            || delivery.consumer_identity_hash() != identity
            || delivery.event_id() != event_id
        {
            return Err(corrupt());
        }
        rows.push(delivery);
    }
    EventConsumerSnapshotV1::new(consumer, rows)
        .map(Some)
        .map_err(state_error)
}

pub(crate) fn retention_low_water_from_table<T>(
    consumers: &T,
    database_id: DatabaseId,
) -> Result<Option<u64>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let mut minimum = None;
    for (count, entry) in consumers
        .iter()
        .map_err(precommit_storage_error)?
        .enumerate()
    {
        if count == MAX_EVENT_CONSUMERS {
            return Err(corrupt());
        }
        let (key, value) = entry.map_err(precommit_storage_error)?;
        let consumer = decode_event_consumer_v1(value.value())?.into_parts().0;
        validate_consumer_key(database_id, key.value(), &consumer)?;
        minimum = Some(minimum.map_or_else(
            || consumer.checkpoint().retention_frontier(),
            |current: u64| current.min(consumer.checkpoint().retention_frontier()),
        ));
    }
    Ok(minimum)
}

fn validate_consumer_key(
    database_id: DatabaseId,
    key: &[u8],
    consumer: &StoredEventConsumerV1,
) -> Result<(), StorageError> {
    let identity = decode_event_consumer_key(key).map_err(|_| corrupt())?;
    if consumer.identity().database_id() != database_id
        || consumer.identity().identity_hash() != identity
    {
        return Err(corrupt());
    }
    Ok(())
}

/// The first delivery key of `identity`, and the exclusive end past its
/// last: delivery keys are 44 bytes, so the largest one then a zero byte.
fn delivery_bounds(identity: EventConsumerIdentityHash) -> ([u8; 44], [u8; 45]) {
    let mut lower = [0_u8; 44];
    lower[..32].copy_from_slice(identity.as_bytes());
    let mut end = [u8::MAX; 45];
    end[..32].copy_from_slice(identity.as_bytes());
    end[44] = 0;
    (lower, end)
}

fn state_error(error: ConsumerStateError) -> StorageError {
    let kind = match error {
        ConsumerStateError::LimitExceeded => StorageErrorKind::LimitExceeded,
        ConsumerStateError::InvalidShape | ConsumerStateError::RevisionExhausted => {
            StorageErrorKind::CorruptData
        }
    };
    storage_error(kind)
}

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}
