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
        self.admit_operation_on(operation, ingress, false)
    }

    /// [`Self::admit_operation`]; `follower_unaudited` admits `ChangeCluster`'s
    /// `promote` arm on a follower (ADR-0387 Amendment 3 item 6).
    pub(super) fn admit_operation_on(
        &self,
        operation: ServiceOperationV1,
        ingress: riffdb_types::ServiceIngressKindV1,
        follower_unaudited: bool,
    ) -> ServiceResult<()> {
        if follower_unaudited {
            self.executors.admit_follower_unaudited(operation)?;
        } else {
            self.executors.admit_operation(operation)?;
        }
        let handoff_unaudited =
            follower_unaudited && self.executors.serves_unaudited_for_handoff(operation);
        if !handoff_unaudited && let Err(failure) = self.executors.admit_audited(operation) {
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
    /// writer refuses none.
    // req: CPC-005
    #[test]
    fn a_closed_writer_refuses_exactly_the_audited_operations() {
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
