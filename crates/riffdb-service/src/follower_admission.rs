//! Closed admission at the shared service boundary, before any operation future
//! or durable audit starts. New operation variants require an explicit decision.
use super::*;

impl ServiceExecutors {
    pub(super) fn admit_operation(&self, operation: ServiceOperationV1) -> ServiceResult<()> {
        if self.is_follower() && requires_primary(operation) {
            return Err(PublicError::follower_mode().into());
        }
        Ok(())
    }

    /// Admission of the one request a follower serves without a service
    /// audit: `ChangeCluster`'s `promote` arm, on the control-plane leader,
    /// whose service is a follower (ADR-0387 Amendment 3 item 6). The caller
    /// admits by this only for that arm; every other arm, and every other
    /// operation, is admitted exactly as [`Self::admit_operation`].
    pub(super) fn admit_follower_unaudited(
        &self,
        operation: ServiceOperationV1,
    ) -> ServiceResult<()> {
        if self.is_follower() && follower_serves_unaudited(operation) {
            return Ok(());
        }
        self.admit_operation(operation)
    }

    /// Whether this primary's writer is closed for a switchover hand-off, in
    /// which case it serves `GetClusterStatus` and `ChangeCluster`'s
    /// `switchover` arm with no service audit (ADR-0387 Amendment 5 item
    /// 4): an audit row would be a frame at the handed-off epoch.
    pub(crate) fn serves_unaudited_for_handoff(&self, operation: ServiceOperationV1) -> bool {
        matches!(
            operation,
            ServiceOperationV1::GetClusterStatus | ServiceOperationV1::ChangeCluster
        ) && !self.is_follower()
            && self
                .writer()
                .is_ok_and(|writer| writer.audit.closed_for_handoff())
    }

    /// Admission of a member stream, which appends no service audit
    /// (ADR-0387 Amendment 8 item 3): served while the writer admits, or is
    /// closed for a switchover hand-off; refused retryably as storage
    /// unavailable, before it starts, while closed for any other reason.
    pub(super) fn admit_member_stream(&self) -> ServiceResult<()> {
        let Ok(writer) = self.writer() else {
            return Ok(());
        };
        member_stream_admission(
            writer.audit.admits_audits(),
            writer.audit.closed_for_handoff(),
        )
    }

    /// A node that cannot audit admits no audited operation (ADR-0387
    /// Amendment 1): while the writer's control admission is closed
    /// (decision 5), the writer refuses every audit, so an operation that
    /// appends one is refused here, retryably as storage unavailable, before
    /// its future, authorization or audit begins. The refusal runs no audit,
    /// so it neither counts toward nor resets ADR-0070's consecutive count;
    /// an audit refused because admission closed after this check is
    /// classified `AdmissionClosed` and never counts either.
    pub(super) fn admit_audited(&self, operation: ServiceOperationV1) -> ServiceResult<()> {
        let Ok(writer) = self.writer() else {
            return Ok(());
        };
        closed_admission_refusal(operation, writer.audit.admits_audits())
    }
}

/// A member stream's admission on a primary whose writer `admits_audits`
/// and is, or is not, `closed_for_handoff` (ADR-0387 Amendment 8 item 3).
fn member_stream_admission(admits_audits: bool, closed_for_handoff: bool) -> ServiceResult<()> {
    if admits_audits || closed_for_handoff {
        Ok(())
    } else {
        Err(PublicError::storage_unavailable().into())
    }
}

/// How an operation is admitted at the shared service boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OperationAdmission {
    /// As its operation's classification states.
    Classified,
    /// `ChangeCluster`'s `promote` arm on a follower (ADR-0387 Amendment 3
    /// item 6), and the arms a primary closed for a hand-off serves
    /// unaudited (Amendment 5 item 4).
    FollowerUnaudited,
    /// A member stream, which appends no service audit (Amendment 8).
    MemberStream,
}

/// The refusal a primary whose writer `admits_audits` gives `operation`:
/// storage unavailable exactly when the operation appends a service audit
/// and the writer's admission is closed.
fn closed_admission_refusal(
    operation: ServiceOperationV1,
    admits_audits: bool,
) -> ServiceResult<()> {
    if audits_on_primary(operation) && !admits_audits {
        return Err(PublicError::storage_unavailable().into());
    }
    Ok(())
}

/// Whether `operation` appends a service audit on a primary through
/// `AdministrationAuditExecutor` (ADR-0387 Amendment 1 item 1): every
/// operation a follower refuses, and statistics, which a primary audits.
/// `requires_primary` is an exhaustive match, so a new operation needs a
/// decision.
fn audits_on_primary(operation: ServiceOperationV1) -> bool {
    requires_primary(operation) || operation == ServiceOperationV1::GetStatistics
}

impl RiffDbServiceInner {
    pub(super) fn admit_operation(
        &self,
        operation: ServiceOperationV1,
        ingress: riffdb_types::ServiceIngressKindV1,
    ) -> ServiceResult<()> {
        self.admit_operation_on(operation, ingress, OperationAdmission::Classified)
    }

    /// [`Self::admit_operation`] under `admission`: `FollowerUnaudited`
    /// admits `ChangeCluster`'s `promote` arm on a follower (ADR-0387
    /// Amendment 3 item 6); `MemberStream` admits a member stream without a
    /// service audit (Amendment 8 item 3).
    pub(super) fn admit_operation_on(
        &self,
        operation: ServiceOperationV1,
        ingress: riffdb_types::ServiceIngressKindV1,
        admission: OperationAdmission,
    ) -> ServiceResult<()> {
        if admission == OperationAdmission::FollowerUnaudited {
            self.executors.admit_follower_unaudited(operation)?;
        } else {
            self.executors.admit_operation(operation)?;
        }
        let closed = match admission {
            OperationAdmission::Classified => self.executors.admit_audited(operation),
            OperationAdmission::FollowerUnaudited
                if self.executors.serves_unaudited_for_handoff(operation) =>
            {
                Ok(())
            }
            OperationAdmission::FollowerUnaudited => self.executors.admit_audited(operation),
            OperationAdmission::MemberStream => self.executors.admit_member_stream(),
        };
        if let Err(failure) = closed {
            let result: ServiceResult<()> = Err(failure);
            self.providers
                .telemetry
                .record(ServiceTelemetryEvent::OperationTerminal {
                    operation,
                    ingress,
                    terminal: super::service_terminal_class(&result),
                    elapsed: std::time::Duration::ZERO,
                });
            return result;
        }
        if !operation_is_exempt_from_resource_limits(operation)
            && let Some(resource_admission) = &self.providers.resource_admission
            && let Err(error) = resource_admission.admit_operation(operation)
        {
            let failure = ServiceFailure::from(error);
            let result: ServiceResult<()> = Err(failure);
            self.providers
                .telemetry
                .record(ServiceTelemetryEvent::OperationTerminal {
                    operation,
                    ingress,
                    terminal: super::service_terminal_class(&result),
                    elapsed: std::time::Duration::ZERO,
                });
            return result;
        }
        Ok(())
    }
}

/// Returns whether an operation is exempt from tenant rate and storage ceilings.
///
/// Health and statistics probes remain available under tenant saturation so
/// operator supervision reflects process readiness rather than tenant traffic.
#[must_use]
pub const fn operation_is_exempt_from_resource_limits(operation: ServiceOperationV1) -> bool {
    matches!(
        operation,
        ServiceOperationV1::GetHealth | ServiceOperationV1::GetStatistics
    )
}

/// Returns whether an operation appends new authoritative application or schema state.
///
/// Reads, uncertainty recovery (`ResolveCommandOutcome`), application data
/// exports (`StartApplicationExport`, `GetApplicationExportPage`,
/// `GetApplicationExport`, `CancelApplicationExport`), capability revocation,
/// and consumer retirement never grow authoritative storage and must remain
/// admissible when a database reaches its `max_storage_bytes` ceiling.
#[must_use]
pub const fn operation_grows_authoritative_storage(operation: ServiceOperationV1) -> bool {
    use ServiceOperationV1::*;
    match operation {
        ExecuteCommand
        | DeployContract
        | DeployQueryModule
        | DeployReactiveModule
        | StartApplicationInstallation
        | ApplyContractMigration
        | StartApplicationReimport
        | ApplyApplicationReimportPage => true,
        ValidateContract
        | ExplainCommand
        | GetActiveContract
        | GetContractVersion
        | GetEntity
        | ScanIndex
        | QueryProjection
        | GetProjectionStatus
        | GetHealth
        | GetStatistics
        | DiscoverCommandTools
        | DiscoverResources
        | DescribeContract
        | CheckQuery
        | ExplainQuery
        | ExecuteQuery
        | DescribeEvent
        | ExecuteProjectedQuery
        | WatchNamedQuery
        | InspectVectorState
        | ResolveCommandOutcome
        | RecoverCommandOutcome
        | GetCommit
        | ScanCommits
        | SubscribeToCommits
        | TraceProvenance
        | CreateCapability
        | RevokeCapability
        | ListPendingOutboxDeliveries
        | ReplayEvents
        | TailEvents
        | ConsumeEventStream
        | AcknowledgeEventStream
        | NegativeAcknowledgeEventStream
        | SeekEventStreamConsumer
        | RetireEventStreamConsumer
        | GetEventStreamConsumerStatus
        | ConsumeContextualSubscription
        | AcknowledgeContextualSubscription
        | NegativeAcknowledgeContextualSubscription
        | GetContextualSubscriptionStatus
        | ExecuteContextualReaction
        | GetReactiveWakeup
        | GetApplicationInstallation
        | StartApplicationExport
        | GetApplicationExportPage
        | GetApplicationExport
        | CancelApplicationExport
        | GetApplicationReimport
        | CancelApplicationReimport
        | RegisterFollower
        | RetireFollower
        | AbandonSaga
        | AcknowledgePromotionReceiptLoss
        | GetClusterStatus
        | ChangeCluster
        | FenceReplicationPrimary
        | StreamChangelog
        | PromoteFollower => false,
    }
}

/// Returns whether an operation charges the per-database write rate bucket
/// rather than the read/query rate bucket.
#[must_use]
pub const fn operation_uses_write_rate_bucket(operation: ServiceOperationV1) -> bool {
    use ServiceOperationV1::*;
    match operation {
        ExecuteCommand
        | DeployContract
        | DeployQueryModule
        | DeployReactiveModule
        | StartApplicationInstallation
        | ApplyContractMigration
        | StartApplicationReimport
        | ApplyApplicationReimportPage
        | CreateCapability
        | RevokeCapability
        | ConsumeEventStream
        | AcknowledgeEventStream
        | NegativeAcknowledgeEventStream
        | SeekEventStreamConsumer
        | RetireEventStreamConsumer
        | ConsumeContextualSubscription
        | AcknowledgeContextualSubscription
        | NegativeAcknowledgeContextualSubscription
        | ExecuteContextualReaction
        | CancelApplicationExport
        | CancelApplicationReimport
        | RegisterFollower
        | RetireFollower
        | AbandonSaga
        | AcknowledgePromotionReceiptLoss
        | ChangeCluster
        | FenceReplicationPrimary
        | PromoteFollower => true,
        ValidateContract
        | ExplainCommand
        | GetActiveContract
        | GetContractVersion
        | GetEntity
        | ScanIndex
        | QueryProjection
        | GetProjectionStatus
        | GetHealth
        | GetStatistics
        | DiscoverCommandTools
        | DiscoverResources
        | DescribeContract
        | CheckQuery
        | ExplainQuery
        | ExecuteQuery
        | DescribeEvent
        | ExecuteProjectedQuery
        | WatchNamedQuery
        | InspectVectorState
        | ResolveCommandOutcome
        | RecoverCommandOutcome
        | GetCommit
        | ScanCommits
        | SubscribeToCommits
        | TraceProvenance
        | ListPendingOutboxDeliveries
        | ReplayEvents
        | TailEvents
        | GetEventStreamConsumerStatus
        | GetContextualSubscriptionStatus
        | GetReactiveWakeup
        | GetApplicationInstallation
        | StartApplicationExport
        | GetApplicationExportPage
        | GetApplicationExport
        | GetApplicationReimport
        | GetClusterStatus
        | StreamChangelog => false,
    }
}

/// Whether a follower may serve one arm of `operation` authenticated and
/// authorized but without a service audit (ADR-0387 Amendment 3 item 6). An
/// exhaustive match, so a new operation needs a decision.
fn follower_serves_unaudited(operation: ServiceOperationV1) -> bool {
    use ServiceOperationV1::*;
    match operation {
        // `cluster promote` alone; the caller checks the arm.
        ChangeCluster => true,
        ValidateContract
        | ExplainCommand
        | GetActiveContract
        | GetContractVersion
        | GetEntity
        | ScanIndex
        | QueryProjection
        | GetProjectionStatus
        | GetHealth
        | GetStatistics
        | DiscoverCommandTools
        | DiscoverResources
        | DescribeContract
        | CheckQuery
        | ExplainQuery
        | ExecuteQuery
        | DescribeEvent
        | ExecuteProjectedQuery
        | WatchNamedQuery
        | InspectVectorState
        | DeployContract
        | ExecuteCommand
        | ResolveCommandOutcome
        | RecoverCommandOutcome
        | GetCommit
        | ScanCommits
        | SubscribeToCommits
        | TraceProvenance
        | CreateCapability
        | RevokeCapability
        | ListPendingOutboxDeliveries
        | DeployQueryModule
        | ApplyContractMigration
        | ReplayEvents
        | TailEvents
        | DeployReactiveModule
        | ConsumeEventStream
        | AcknowledgeEventStream
        | NegativeAcknowledgeEventStream
        | SeekEventStreamConsumer
        | RetireEventStreamConsumer
        | GetEventStreamConsumerStatus
        | ConsumeContextualSubscription
        | AcknowledgeContextualSubscription
        | NegativeAcknowledgeContextualSubscription
        | GetContextualSubscriptionStatus
        | ExecuteContextualReaction
        | GetReactiveWakeup
        | StartApplicationInstallation
        | GetApplicationInstallation
        | StartApplicationExport
        | GetApplicationExportPage
        | GetApplicationExport
        | CancelApplicationExport
        | StartApplicationReimport
        | ApplyApplicationReimportPage
        | GetApplicationReimport
        | CancelApplicationReimport
        | RegisterFollower
        | RetireFollower
        | AbandonSaga
        | AcknowledgePromotionReceiptLoss
        | GetClusterStatus
        | FenceReplicationPrimary
        | StreamChangelog
        | PromoteFollower => false,
    }
}

fn requires_primary(operation: ServiceOperationV1) -> bool {
    use ServiceOperationV1::*;
    match operation {
        ValidateContract
        | ExplainCommand
        | GetActiveContract
        | GetContractVersion
        | GetEntity
        | ScanIndex
        | QueryProjection
        | GetProjectionStatus
        | GetHealth
        | GetStatistics
        | DiscoverCommandTools
        | DiscoverResources
        | DescribeContract
        | CheckQuery
        | ExplainQuery
        | ExecuteQuery
        | DescribeEvent
        | ExecuteProjectedQuery
        | WatchNamedQuery
        | InspectVectorState => false,
        // Commands include grammar read-only invocation and outcome resolution.
        // Administrative reads other than Health/Statistics require durable audit.
        DeployContract
        | ExecuteCommand
        | ResolveCommandOutcome
        | RecoverCommandOutcome
        | GetCommit
        | ScanCommits
        | SubscribeToCommits
        | TraceProvenance
        | CreateCapability
        | RevokeCapability
        | ListPendingOutboxDeliveries
        | DeployQueryModule
        | ApplyContractMigration
        | ReplayEvents
        | TailEvents
        | DeployReactiveModule
        | ConsumeEventStream
        | AcknowledgeEventStream
        | NegativeAcknowledgeEventStream
        | SeekEventStreamConsumer
        | RetireEventStreamConsumer
        | GetEventStreamConsumerStatus
        | ConsumeContextualSubscription
        | AcknowledgeContextualSubscription
        | NegativeAcknowledgeContextualSubscription
        | GetContextualSubscriptionStatus
        | ExecuteContextualReaction
        | GetReactiveWakeup
        | StartApplicationInstallation
        | GetApplicationInstallation
        | StartApplicationExport
        | GetApplicationExportPage
        | GetApplicationExport
        | CancelApplicationExport
        | StartApplicationReimport
        | ApplyApplicationReimportPage
        | GetApplicationReimport
        | CancelApplicationReimport
        | RegisterFollower
        | RetireFollower
        | AbandonSaga
        | AcknowledgePromotionReceiptLoss
        | GetClusterStatus
        | ChangeCluster
        | FenceReplicationPrimary
        | StreamChangelog
        | PromoteFollower => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ADR-0387 Amendment 1 item 9: a closed writer refuses exactly the
    /// operations that append a service audit on a primary (every operation
    /// a follower refuses, and statistics), retryably, and no other; an open
    /// writer refuses none. Amendment 8 item 3: a member stream is not an
    /// audited operation; it is refused only while closed for a reason other
    /// than a hand-off, and an unbound `StreamChangelog` stays audited.
    // req: CPC-005
    #[test]
    fn a_closed_writer_refuses_exactly_the_audited_operations() {
        assert!(member_stream_admission(false, true).is_ok());
        assert!(member_stream_admission(false, false).is_err());
        let follower = ServiceExecutors::follower();
        for operation in ServiceOperationV1::ALL {
            let audited = follower.admit_operation(operation).is_err()
                || operation == ServiceOperationV1::GetStatistics;
            assert_eq!(audits_on_primary(operation), audited, "{operation:?}");
            match closed_admission_refusal(operation, false) {
                Ok(()) => assert!(!audited, "{operation:?} admitted while closed"),
                Err(failure) => {
                    assert!(audited, "{operation:?} refused while closed");
                    assert_eq!(
                        failure.public_error().unwrap().kind(),
                        PublicErrorKind::StorageUnavailable
                    );
                }
            }
            assert!(closed_admission_refusal(operation, true).is_ok());
            // A follower has no writer and is never refused here.
            assert!(follower.admit_audited(operation).is_ok());
        }
    }
    // req: REP-002, PERF-007
    #[test]
    fn follower_has_no_writer_and_rejects_every_intrinsically_mutating_or_audited_family() {
        use ServiceOperationV1::*;
        let follower = ServiceExecutors::follower();
        assert_eq!(
            follower
                .writer()
                .err()
                .unwrap()
                .public_error()
                .unwrap()
                .kind(),
            PublicErrorKind::FollowerMode
        );
        for operation in [
            ExecuteCommand,
            ResolveCommandOutcome,
            RecoverCommandOutcome,
            DeployContract,
            DeployQueryModule,
            DeployReactiveModule,
            CreateCapability,
            RevokeCapability,
            ApplyContractMigration,
            ConsumeEventStream,
            AcknowledgeEventStream,
            NegativeAcknowledgeEventStream,
            SeekEventStreamConsumer,
            RetireEventStreamConsumer,
            ConsumeContextualSubscription,
            AcknowledgeContextualSubscription,
            NegativeAcknowledgeContextualSubscription,
            ExecuteContextualReaction,
            StartApplicationInstallation,
            GetApplicationInstallation,
            StartApplicationExport,
            GetApplicationExportPage,
            GetApplicationExport,
            CancelApplicationExport,
            StartApplicationReimport,
            ApplyApplicationReimportPage,
            GetApplicationReimport,
            CancelApplicationReimport,
            RegisterFollower,
            RetireFollower,
            FenceReplicationPrimary,
            StreamChangelog,
            PromoteFollower,
        ] {
            assert_eq!(
                follower
                    .admit_operation(operation)
                    .unwrap_err()
                    .public_error()
                    .unwrap()
                    .kind(),
                PublicErrorKind::FollowerMode,
                "{operation:?}"
            );
        }
    }

    /// ADR-0387 Amendment 8 items 1, 3 and 8: through `RiffDbService`, a
    /// member-bound stream (`stream_member_changelog`) is admitted and appends
    /// no service audit while the writer's admission is open or closed for a
    /// switchover hand-off; the same open is refused retryably before the
    /// source opens while admission is closed for any other reason; an unbound
    /// `stream_changelog` appends `Started` and `Succeeded` while open and is
    /// refused before starting whenever admission is closed (including for a
    /// hand-off); and a follower refuses both before starting.
    // req: CPC-005
    #[test]
    fn a_member_stream_is_admitted_unaudited_only_while_closed_for_a_hand_off() {
        for (admits, handoff, admitted) in [
            (true, false, true),
            (false, true, true),
            (true, true, true),
            (false, false, false),
        ] {
            match member_stream_admission(admits, handoff) {
                Ok(()) => assert!(admitted, "admits={admits} handoff={handoff}"),
                Err(failure) => {
                    assert!(!admitted, "admits={admits} handoff={handoff}");
                    assert_eq!(
                        failure.public_error().unwrap().kind(),
                        PublicErrorKind::StorageUnavailable
                    );
                }
            }
        }
        assert!(audits_on_primary(ServiceOperationV1::StreamChangelog));
        assert!(closed_admission_refusal(ServiceOperationV1::StreamChangelog, false).is_err());

        member_stream_harness::run_admission_and_audit_proof();
    }

    /// ADR-0387 Amendment 8 item 1, ADR-0403 decision 6 (`CPC-027`, `CPC-005`):
    /// `stream_member_changelog` enforces pre-start cancellation/deadline and
    /// `checked_audit_targets()` (`CutoverStreamReportsV1::admissible_on`,
    /// `after_page` bounds, and manifest lineage/epoch bounds) before opening
    /// the replication source, writing zero service-audit rows.
    // req: CPC-027, CPC-005
    #[test]
    fn member_stream_validates_request_and_cancellation_before_opening_the_source() {
        member_stream_harness::run_pre_source_validation_proof();
    }

    mod member_stream_harness {
        use super::*;
        use crate::primary_admission_test_support::{
            IncrementingAdministrationClock, ReadCommitMode, ServiceHarness, environment,
            request_id, run_async,
        };
        use crate::{
            CutoverStreamReportsV1, ReplicationApplication, ReplicationFailure, ReplicationFuture,
            ReplicationItem, ReplicationItemSource, ReplicationPhase, ReplicationRequest,
            ReplicationService, ReplicationSourcePort, ReplicationStreamErrorV3, RequestContext,
            RequestControl,
        };
        use riffdb_auth::{AuthenticatedPrincipal, ReplicationBootstrapManifestV1};
        use riffdb_commit::{
            AdmissionAuthorityCell, AuthorityInstant, ControlAdmission, ControlVoteCell,
            CoordinatorMonotonicClock, CoordinatorWorkloadCapacity, MonotonicLeaseClock,
            RunningCommandCoordinator,
        };
        use riffdb_policy::{
            AuthorizationClock, AuthorizationClockError, AuthorizationError, CurrentAuthorizer,
            Decision, NoopAuthorizationTelemetry, OperationRequest, ReplicationDecision,
        };
        use riffdb_storage_api::{
            ChangelogHistoryStateV3, ChangelogLineageV3, ServiceAuditAppendIntentV1,
            ServiceAuditAppendRepository, ServiceAuditAppendResult, StorageError,
            StoredServiceAuditRecordV1,
        };
        use riffdb_testkit::authorization::{
            AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
        };
        use riffdb_types::{
            ActorId, ActorKind, AdministrationSequence, Audience, CapabilityGrantV1,
            CapabilityPermissionKindV1, CapabilityPermissionV1, CapabilityPermissionsV1,
            ContractMigrationOperationId, DatabaseId, DualFrontier, LeadershipEpochV1,
            PartitionScopeV1, ServiceAuditPhaseV1, TenantScope, Timestamp,
        };
        use std::future::Future;
        use std::num::NonZeroU16;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::{Duration, Instant};

        fn ts(seconds: i64) -> Timestamp {
            Timestamp::new(seconds, 0).unwrap()
        }

        struct Policy {
            database: DatabaseId,
            fixture: AuthorizationFixture,
        }

        impl Policy {
            fn new(database: DatabaseId) -> Arc<Self> {
                let grant = CapabilityGrantV1::new(
                    TenantScope::Global,
                    PartitionScopeV1::All,
                    CapabilityPermissionsV1::new(vec![
                        CapabilityPermissionV1::unparameterized(
                            CapabilityPermissionKindV1::ReplicateChangelog,
                        )
                        .unwrap(),
                    ])
                    .unwrap(),
                    vec![],
                    NonZeroU16::MIN,
                    vec![],
                )
                .unwrap();
                Arc::new(Self {
                    database,
                    fixture: AuthorizationFixture::new(AuthorizationFixtureConfig::new(
                        database,
                        environment(),
                        ActorId::new("replication-administrator").unwrap(),
                        ActorKind::Service,
                        Audience::new("grpc").unwrap(),
                        AuthorizationFixtureTimes::new(ts(100), ts(200), ts(150)),
                        grant,
                    ))
                    .unwrap(),
                })
            }

            fn principal(&self) -> AuthenticatedPrincipal {
                self.fixture.authenticated_principal().clone()
            }
        }

        impl AuthorizationClock for Policy {
            fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
                Ok(ts(150))
            }
        }

        impl crate::CurrentPolicyPort for Policy {
            fn authorize(
                &self,
                _: &AuthenticatedPrincipal,
                _: OperationRequest,
            ) -> Result<Decision, AuthorizationError> {
                Err(AuthorizationError::CurrentCapabilityUnavailable)
            }

            fn authorize_replication(
                &self,
                principal: &AuthenticatedPrincipal,
            ) -> Result<ReplicationDecision, AuthorizationError> {
                CurrentAuthorizer::new(
                    &self.fixture.current_capability_resolver(),
                    self,
                    &NoopAuthorizationTelemetry,
                    self.database,
                    environment(),
                )
                .authorize_replication(principal)
            }
        }

        #[derive(Default)]
        struct RecordedAudits(Mutex<Vec<StoredServiceAuditRecordV1>>);

        impl RecordedAudits {
            fn phases(&self) -> Vec<ServiceAuditPhaseV1> {
                self.0
                    .lock()
                    .unwrap()
                    .iter()
                    .map(StoredServiceAuditRecordV1::phase)
                    .collect()
            }
        }

        #[derive(Clone)]
        struct AuditRepo(Arc<RecordedAudits>);

        impl ServiceAuditAppendRepository for AuditRepo {
            fn append_service_audit(
                &mut self,
                intent: &ServiceAuditAppendIntentV1,
            ) -> Result<ServiceAuditAppendResult, StorageError> {
                let mut rows = self.0.0.lock().unwrap();
                let seq = AdministrationSequence::new((rows.len() + 1) as u64).unwrap();
                let stored = StoredServiceAuditRecordV1::from_intent(seq, intent);
                rows.push(stored.clone());
                Ok(ServiceAuditAppendResult::Appended(stored))
            }

            fn append_service_audit_fused_pair(
                &mut self,
                started: &ServiceAuditAppendIntentV1,
                terminal: &ServiceAuditAppendIntentV1,
            ) -> Result<ServiceAuditAppendResult, StorageError> {
                let _ = self.append_service_audit(started)?;
                self.append_service_audit(terminal)
            }
        }

        struct SimClock;

        impl CoordinatorMonotonicClock for SimClock {
            fn now(&self) -> Instant {
                Instant::now()
            }

            fn sleep_until(
                &self,
                deadline: Instant,
            ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
                    deadline,
                )))
            }
        }

        struct EmptyItems;

        impl ReplicationItemSource for EmptyItems {
            fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
                Box::pin(async { Ok(None) })
            }

            fn take_acknowledgements(
                &mut self,
            ) -> Option<Box<dyn crate::ReplicationAcknowledgementSink>> {
                None
            }
        }

        #[derive(Default)]
        struct CountingSource {
            opens: AtomicUsize,
        }

        impl ReplicationSourcePort for CountingSource {
            fn open(
                &self,
                _request: ReplicationRequest,
            ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
                self.opens.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(Box::new(EmptyItems) as Box<dyn ReplicationItemSource>) })
            }
        }

        fn manifest_bytes() -> Vec<u8> {
            include_str!("../../../fixtures/replication/bootstrap-manifest-v1.hex")
                .trim()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect()
        }

        fn base_request() -> (ReplicationBootstrapManifestV1, ReplicationRequest) {
            let bytes = manifest_bytes();
            let manifest = ReplicationBootstrapManifestV1::decode(&bytes).unwrap();
            let history = manifest.fence().history();
            let lineage = history.lineage();
            let request = ReplicationRequest {
                database_id: lineage.database_id(),
                phase: ReplicationPhase::Follower {
                    hold_id: *manifest.fence().hold_id().as_bytes(),
                },
                history_incarnation: lineage.history_incarnation(),
                leadership_epoch: lineage.leadership_epoch().get(),
                after_sequence: history.tail().sequence().get(),
                after_hash: history.tail().history_hash(),
                after_frontier: history.tail().frontier(),
                readable_format: "riffdb-changelog-v3".into(),
                catalog_digest: lineage.catalog_digest(),
                maximum_frame_bytes: 32 * 1024 * 1024,
                maximum_transitions: 256,
                cutover_reports: CutoverStreamReportsV1::NONE,
                replication_protocol: crate::REPLICATION_PROTOCOL_REVISION,
            };
            (manifest, request)
        }

        fn fresh_context(policy: &Policy, seed: u8) -> RequestContext {
            let (control, _cancel) = RequestControl::new(Instant::now() + Duration::from_secs(30));
            RequestContext::from_authenticated_grpc(
                request_id(seed),
                policy.principal(),
                control,
                None,
            )
        }

        pub(super) fn run_admission_and_audit_proof() {
            run_async(async {
                let (manifest, request) = base_request();
                let epoch = manifest.fence().history().lineage().leadership_epoch();
                let database = request.database_id;
                let mut harness = ServiceHarness::new(ReadCommitMode::ImmediateNotFound, false);
                let policy = Policy::new(database);
                let template = harness.replication_owner(database, environment(), policy.clone());
                let primary_template = template.inner.executors.writer().unwrap();

                let audits = Arc::new(RecordedAudits::default());
                let actor = RunningCommandCoordinator::start_audit_simulation(
                    CoordinatorWorkloadCapacity::new(8).unwrap(),
                    AuditRepo(Arc::clone(&audits)),
                    IncrementingAdministrationClock::new(),
                    Arc::new(SimClock),
                )
                .unwrap();
                let authority = Arc::new(AdmissionAuthorityCell::closed());
                let writer = authority.try_claim_writer().unwrap();
                let vote = Arc::new(ControlVoteCell::new());
                vote.publish(epoch);
                writer.open(epoch, AuthorityInstant::UNBOUNDED);
                let admission = Arc::new(ControlAdmission::new(
                    Arc::clone(&authority),
                    vote,
                    Arc::new(MonotonicLeaseClock::new()),
                    Some(epoch),
                ));
                assert!(actor.bind_control_admission(Arc::clone(&admission)));

                let executors = ServiceExecutors::new(
                    actor.administration_audit_executor(),
                    actor.control_plane_executor(),
                    primary_template.command.clone(),
                    primary_template.idempotency.clone(),
                );
                let owner = RiffDbService::new(
                    template.inner.identity.clone(),
                    template.inner.process.clone(),
                    executors,
                    template.inner.providers.clone(),
                );
                let source = Arc::new(CountingSource::default());
                let service = ReplicationService::new(owner, Arc::clone(&source) as _);

                // 1. Open admission: member stream opens with zero audit rows;
                //    unbound stream opens and appends Started + Succeeded.
                let _member = service
                    .stream_member_changelog(fresh_context(&policy, 1), request.clone())
                    .await
                    .expect("an open writer serves a member stream");
                assert_eq!(source.opens.load(Ordering::SeqCst), 1);
                assert!(audits.phases().is_empty(), "a member stream wrote an audit");

                let mut unbound = request.clone();
                unbound.phase = ReplicationPhase::Tail;
                let _audited = service
                    .stream_changelog(fresh_context(&policy, 2), unbound.clone())
                    .await
                    .expect("an open writer serves and audits an unbound stream");
                assert_eq!(source.opens.load(Ordering::SeqCst), 2);
                assert_eq!(
                    audits.phases(),
                    vec![ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded]
                );

                // 2. Closed for a switchover hand-off: member stream is admitted
                //    with zero new audit rows; unbound stream is refused before
                //    the source opens.
                writer.close();
                admission.close_for_handoff(epoch);
                assert!(!actor.administration_audit_executor().admits_audits());
                assert!(actor.administration_audit_executor().closed_for_handoff());

                let _handoff_member = service
                    .stream_member_changelog(fresh_context(&policy, 3), request.clone())
                    .await
                    .expect("a writer closed for a hand-off serves a member stream");
                assert_eq!(source.opens.load(Ordering::SeqCst), 3);
                assert_eq!(
                    audits.phases().len(),
                    2,
                    "a member stream during a hand-off wrote an audit"
                );

                assert_eq!(
                    service
                        .stream_changelog(fresh_context(&policy, 4), unbound.clone())
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );
                assert_eq!(source.opens.load(Ordering::SeqCst), 3);
                assert_eq!(audits.phases().len(), 2);

                // 3. Closed for any other reason (authority closed, not handed off):
                //    both member stream and unbound stream are refused before starting.
                admission.reopen_after_handoff(epoch);
                assert!(!actor.administration_audit_executor().admits_audits());
                assert!(!actor.administration_audit_executor().closed_for_handoff());

                assert_eq!(
                    service
                        .stream_member_changelog(fresh_context(&policy, 5), request.clone())
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );
                assert_eq!(
                    service
                        .stream_changelog(fresh_context(&policy, 6), unbound.clone())
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );
                assert_eq!(
                    source.opens.load(Ordering::SeqCst),
                    3,
                    "a member stream closed for a non-handoff reason reached the source"
                );
                assert_eq!(audits.phases().len(), 2);

                // 4. Follower service refuses both before starting.
                let follower_owner = RiffDbService::new(
                    template.inner.identity.clone(),
                    template.inner.process.clone(),
                    ServiceExecutors::follower(),
                    template.inner.providers.clone(),
                );
                let follower_service =
                    ReplicationService::new(follower_owner, Arc::clone(&source) as _);
                assert_eq!(
                    follower_service
                        .stream_member_changelog(fresh_context(&policy, 7), request)
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );
                assert_eq!(
                    follower_service
                        .stream_changelog(fresh_context(&policy, 8), unbound)
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );
                assert_eq!(source.opens.load(Ordering::SeqCst), 3);

                let _ = actor.shutdown();
                harness.stop_coordinator();
            });
        }

        pub(super) fn run_pre_source_validation_proof() {
            run_async(async {
                let (manifest, valid) = base_request();
                let database = valid.database_id;
                let mut harness = ServiceHarness::new(ReadCommitMode::ImmediateNotFound, false);
                let policy = Policy::new(database);
                let template = harness.replication_owner(database, environment(), policy.clone());
                let primary_template = template.inner.executors.writer().unwrap();

                let audits = Arc::new(RecordedAudits::default());
                let actor = RunningCommandCoordinator::start_audit_simulation(
                    CoordinatorWorkloadCapacity::new(8).unwrap(),
                    AuditRepo(Arc::clone(&audits)),
                    IncrementingAdministrationClock::new(),
                    Arc::new(SimClock),
                )
                .unwrap();
                let executors = ServiceExecutors::new(
                    actor.administration_audit_executor(),
                    actor.control_plane_executor(),
                    primary_template.command.clone(),
                    primary_template.idempotency.clone(),
                );
                let owner = RiffDbService::new(
                    template.inner.identity.clone(),
                    template.inner.process.clone(),
                    executors,
                    template.inner.providers.clone(),
                );
                let source = Arc::new(CountingSource::default());
                let service = ReplicationService::new(owner, Arc::clone(&source) as _);

                // Pre-cancelled and expired-deadline requests stop before source.open.
                let (cancelled_control, cancel) =
                    RequestControl::new(Instant::now() + Duration::from_secs(30));
                cancel.cancel();
                let cancelled_ctx = RequestContext::from_authenticated_grpc(
                    request_id(10),
                    policy.principal(),
                    cancelled_control,
                    None,
                );
                assert_eq!(
                    service
                        .stream_member_changelog(cancelled_ctx, valid.clone())
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );

                let (expired_control, _expired_cancel) =
                    RequestControl::new(Instant::now() - Duration::from_secs(1));
                let expired_ctx = RequestContext::from_authenticated_grpc(
                    request_id(11),
                    policy.principal(),
                    expired_control,
                    None,
                );
                assert_eq!(
                    service
                        .stream_member_changelog(expired_ctx, valid.clone())
                        .await
                        .err(),
                    Some(ReplicationFailure::Unavailable)
                );
                assert_eq!(source.opens.load(Ordering::SeqCst), 0);

                // Invalid requests rejected by `checked_audit_targets()` before `source.open`.
                let invalid_pos = Some(ReplicationFailure::Source(
                    ReplicationStreamErrorV3::InvalidPosition,
                ));
                let hold_bytes = *manifest.fence().hold_id().as_bytes();
                let encoded = manifest.encode().unwrap();

                let mut cutover_on_bootstrap = valid.clone();
                cutover_on_bootstrap.after_sequence = 0;
                cutover_on_bootstrap.after_hash = [0; 32];
                cutover_on_bootstrap.after_frontier = DualFrontier::INITIAL;
                cutover_on_bootstrap.phase = ReplicationPhase::Bootstrap {
                    hold_id: hold_bytes,
                    resume_manifest: Vec::new(),
                    after_page: 0,
                };
                cutover_on_bootstrap.cutover_reports = CutoverStreamReportsV1 {
                    stage_ready: Some(
                        ContractMigrationOperationId::from_unix_milliseconds_and_random(1, [2; 10])
                            .unwrap(),
                    ),
                    ..Default::default()
                };

                let mut wrapping_after_page = valid.clone();
                wrapping_after_page.after_sequence = 0;
                wrapping_after_page.after_hash = [0; 32];
                wrapping_after_page.after_frontier = DualFrontier::INITIAL;
                wrapping_after_page.phase = ReplicationPhase::Bootstrap {
                    hold_id: hold_bytes,
                    resume_manifest: encoded.clone(),
                    after_page: u32::MAX,
                };

                let mut stale_manifest_resume = valid.clone();
                stale_manifest_resume.leadership_epoch += 1;
                stale_manifest_resume.after_sequence = 0;
                stale_manifest_resume.after_hash = [0; 32];
                stale_manifest_resume.after_frontier = DualFrontier::INITIAL;
                stale_manifest_resume.phase = ReplicationPhase::Bootstrap {
                    hold_id: hold_bytes,
                    resume_manifest: encoded.clone(),
                    after_page: 0,
                };

                let history = manifest.fence().history();
                let lineage = history.lineage();
                let stepped_lineage = ChangelogLineageV3::new_with_catalog(
                    lineage.database_id(),
                    lineage.history_incarnation(),
                    lineage
                        .leadership_epoch()
                        .checked_next()
                        .and_then(LeadershipEpochV1::checked_next)
                        .unwrap(),
                    lineage.catalog_digest(),
                )
                .unwrap();
                let stepped_manifest = manifest
                    .with_history_for_test(
                        ChangelogHistoryStateV3::new_unstepped_for_test(
                            stepped_lineage,
                            history.anchor(),
                            history.tail(),
                            history.minimum_resume(),
                        )
                        .unwrap(),
                    )
                    .encode()
                    .unwrap();

                let mut attach_above_request_epoch = valid.clone();
                attach_above_request_epoch.phase = ReplicationPhase::Attach {
                    manifest: stepped_manifest,
                };

                let mut attach_substituted_incarnation = valid.clone();
                attach_substituted_incarnation.history_incarnation += 1;
                attach_substituted_incarnation.phase =
                    ReplicationPhase::Attach { manifest: encoded };

                let mut bad_format = valid.clone();
                bad_format.readable_format = "x".repeat(129);

                for (idx, bad) in [
                    cutover_on_bootstrap,
                    wrapping_after_page,
                    stale_manifest_resume,
                    attach_above_request_epoch,
                    attach_substituted_incarnation,
                    bad_format,
                ]
                .into_iter()
                .enumerate()
                {
                    let seed = u8::try_from(20 + idx).unwrap();
                    assert_eq!(
                        service
                            .stream_member_changelog(fresh_context(&policy, seed), bad)
                            .await
                            .err(),
                        invalid_pos,
                        "bad case {idx}"
                    );
                }
                assert_eq!(
                    source.opens.load(Ordering::SeqCst),
                    0,
                    "no invalid member stream may reach source.open"
                );
                assert!(
                    audits.phases().is_empty(),
                    "no member stream refusal may append a service audit"
                );

                let _ = actor.shutdown();
                harness.stop_coordinator();
            });
        }
    }

    /// ADR-0387 Amendment 3 item 6: a follower admits `ChangeCluster`
    /// unaudited only when the caller names its `promote` arm, and no other
    /// operation that way; a primary admits exactly as before.
    // req: CPC-013, REP-005
    #[test]
    fn a_follower_admits_only_change_cluster_unaudited() {
        let follower = ServiceExecutors::follower();
        for operation in ServiceOperationV1::ALL {
            let unaudited = follower.admit_follower_unaudited(operation).is_ok();
            let admitted = follower.admit_operation(operation).is_ok();
            assert_eq!(
                unaudited,
                admitted || operation == ServiceOperationV1::ChangeCluster,
                "{operation:?}"
            );
        }
        assert!(
            follower
                .admit_operation(ServiceOperationV1::ChangeCluster)
                .is_err()
        );
    }

    // req: NET-005, PERF-007
    #[test]
    fn storage_growth_and_rate_classification_preserve_reads_uncertainty_recovery_and_exports() {
        use ServiceOperationV1::*;
        assert!(operation_is_exempt_from_resource_limits(GetHealth));
        assert!(operation_is_exempt_from_resource_limits(GetStatistics));
        assert!(!operation_is_exempt_from_resource_limits(ExecuteCommand));
        assert!(!operation_is_exempt_from_resource_limits(ExecuteQuery));

        for growing in [
            ExecuteCommand,
            DeployContract,
            DeployQueryModule,
            DeployReactiveModule,
            StartApplicationInstallation,
            ApplyContractMigration,
            StartApplicationReimport,
            ApplyApplicationReimportPage,
        ] {
            assert!(
                operation_grows_authoritative_storage(growing),
                "{growing:?}"
            );
            assert!(operation_uses_write_rate_bucket(growing), "{growing:?}");
        }

        for non_growing_read_or_recovery in [
            ResolveCommandOutcome,
            RecoverCommandOutcome,
            GetEntity,
            ScanIndex,
            QueryProjection,
            ExecuteQuery,
            ExecuteProjectedQuery,
            StartApplicationExport,
            GetApplicationExportPage,
            GetApplicationExport,
            GetCommit,
            ScanCommits,
            ReplayEvents,
            TailEvents,
        ] {
            assert!(
                !operation_grows_authoritative_storage(non_growing_read_or_recovery),
                "{non_growing_read_or_recovery:?}"
            );
            assert!(
                !operation_uses_write_rate_bucket(non_growing_read_or_recovery),
                "{non_growing_read_or_recovery:?}"
            );
        }

        for non_growing_control in [
            RevokeCapability,
            RetireEventStreamConsumer,
            CancelApplicationExport,
            CancelApplicationReimport,
        ] {
            assert!(
                !operation_grows_authoritative_storage(non_growing_control),
                "{non_growing_control:?}"
            );
            assert!(
                operation_uses_write_rate_bucket(non_growing_control),
                "{non_growing_control:?}"
            );
        }
    }
}
