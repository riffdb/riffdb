//! Primary replication observations run on the bounded read workers, never on
//! the async caller or an authoritative write path.
use super::*;
use crate::port_driver::{BlockingPortDriver, BlockingPortExecutor};
use crate::replication_publication::ReplicationPublishedSnapshots;
use riffdb_service::ReplicationStatistics;
use riffdb_storage_api::{
    ChangelogLineageV3, ReplicationPrimaryAdmissionReadPort, ReplicationSourceHoldIdV1,
};

pub(crate) struct ReplicationOperationalStatus {
    health: BlockingPortExecutor<(), OperationalHealthSnapshot, OperationalStatusError>,
    statistics: BlockingPortExecutor<(), OperationalStatisticsSnapshot, OperationalStatusError>,
}
impl ProductionOperationalStatusPort {
    /// `voters` reads the voter population: the control plane's applied
    /// voters (ADR-0387 decision 8), read at each observation. When present,
    /// the replication health component counts followers, acknowledgements,
    /// lag, and degraded registrations over those voters only, the
    /// population the quorum waits and the retirement gate use (`ADR-0377`
    /// decision 9); without a control plane it counts every follower
    /// registration. Statistics always count every retained registration.
    /// Without counted points, lag is read from persisted holds only.
    #[cfg(test)]
    pub(crate) fn with_replication(
        self,
        publications: Option<ReplicationPublishedSnapshots>,
        voters: Option<crate::control_plane_host::VoterPopulation>,
        driver: &BlockingPortDriver,
    ) -> ReplicationOperationalStatus {
        self.with_replication_counting(publications, voters, None, driver)
    }

    /// The replication health and statistics members over `voters` as
    /// described above, reporting each follower's lag from the
    /// point this primary process counted in memory once it acknowledged
    /// here, and from its persisted hold before that (`ADR-0413` Amendment 1
    /// decision 5).
    pub(crate) fn with_replication_counting(
        self,
        publications: Option<ReplicationPublishedSnapshots>,
        voters: Option<crate::control_plane_host::VoterPopulation>,
        counted: Option<CountedPoints>,
        driver: &BlockingPortDriver,
    ) -> ReplicationOperationalStatus {
        let base = self.clone();
        let outbox_storage = self.vector_storage.clone();
        let source = publications.clone();
        let health_counted = counted.clone();
        let health = driver.executor(move |()| {
            let snapshot = required_health_snapshot(
                base.allocator_capacity,
                base.runtime.stop_reason(),
                base.outbox.readiness(),
                base.projection.readiness(),
                base.columnar.readiness(),
                base.vector_storage.as_ref().map_or(
                    VectorStalenessReadiness::NotApplicable,
                    vector_staleness_readiness,
                ),
            )?;
            let mut components = snapshot.into_components();
            // Read checked source admission on this bounded blocking worker.
            // Durable fencing closes command readiness without stopping the
            // independent audit lane or treating a receipt as remote proof.
            if base.vector_storage.as_ref().is_some_and(|storage| {
                !storage
                    .read_replication_primary_admission()
                    .is_ok_and(|admission| admission.fence().is_none())
            }) {
                for component in &mut components {
                    if component.component() == HealthComponentKind::CommitCoordinator {
                        *component = ComponentHealth::new(
                            HealthComponentKind::CommitCoordinator,
                            HealthComponentStatus::Unavailable,
                        );
                    }
                }
            }

            let observation = if base.runtime.stop_reason().is_some() {
                Err(OperationalStatusError::Unavailable)
            } else {
                let voters = voters.as_ref().map(|population| population());
                observe(source.as_ref(), voters.as_deref(), health_counted.as_ref()).and_then(
                    |(progress, degraded, lineage)| {
                        ComponentHealth::replication_with_retention_degradation(progress, degraded)
                            .map(|component| (component, lineage))
                            .map_err(|_| OperationalStatusError::Integrity)
                    },
                )
            };
            let lineage = match observation {
                Ok((component, lineage)) => {
                    components.push(component);
                    Some(lineage)
                }
                Err(_) => {
                    components.push(ComponentHealth::new(
                        HealthComponentKind::Replication,
                        HealthComponentStatus::Unavailable,
                    ));
                    None
                }
            };
            let snapshot = OperationalHealthSnapshot::new(components)
                .map_err(|_| OperationalStatusError::Integrity)?;
            // ADR-0406 decision 5: the live collector status on every request.
            let snapshot = attach_archive(snapshot, base.archive_status.as_ref())?;
            let snapshot = attach_promotion_receipt(
                snapshot,
                base.promotion_receipt
                    .as_ref()
                    .and_then(riffdb_storage_redb::PromotionReceiptFindingV1::receipt),
            )?;
            let snapshot = attach_storage_scrub(
                snapshot,
                base.storage_scrub
                    .as_ref()
                    .and_then(crate::scrub_worker::BackgroundScrubStatus::health),
            )?;
            let snapshot =
                attach_projection_source_findings(snapshot, base.source_worker.as_ref())?;
            Ok(match lineage {
                Some(lineage) => snapshot.with_database_lineage(
                    lineage.database_id(),
                    lineage.history_incarnation(),
                    lineage.leadership_epoch(),
                ),
                None => snapshot,
            })
        });
        let statistics = driver.executor(move |()| {
            // Preserve the existing stopped-cache refusal and use one durable
            // publication for local head and replication counters. Outbox
            // cardinality is a separate current committed-index observation;
            // it is not labeled as a count at the earlier publication frontier.
            self.notifications
                .latest_sequence()
                .map_err(map_notification_status_error)?;
            let (progress, _, _) = observe(publications.as_ref(), None, counted.as_ref())?;
            let pending_outbox = outbox_storage
                .as_ref()
                .map(|storage| storage.pending_outbox_delivery_count())
                .transpose();
            let pending_outbox = match pending_outbox {
                Ok(count) => count,
                Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable => {
                    None
                }
                Err(_) => return Err(OperationalStatusError::Integrity),
            };
            Ok(OperationalStatisticsSnapshot::new(
                progress.applied_frontier().application(),
                pending_outbox,
                None,
            )
            .with_replication(progress))
        });
        ReplicationOperationalStatus { health, statistics }
    }
}

/// The shared read handle and the points the source counts in memory.
pub(crate) type CountedPoints = (
    riffdb_storage_redb::RedbSharedPorts,
    std::sync::Arc<crate::replication_source::AcknowledgedPoints>,
);

fn observe(
    source: Option<&ReplicationPublishedSnapshots>,
    voters: Option<&[ReplicationSourceHoldIdV1]>,
    counted: Option<&CountedPoints>,
) -> Result<(ReplicationStatistics, bool, ChangelogLineageV3), OperationalStatusError> {
    let mut source = source.cloned().ok_or(OperationalStatusError::Unavailable)?;
    let pin = source
        .latest()
        .map_err(|_| OperationalStatusError::Unavailable)?
        .ok_or(OperationalStatusError::Unavailable)?;
    let progress = pin
        .replication_source_progress_for_voters_v3(voters)
        .map_err(|error| match error {
            riffdb_storage_api::ChangelogCursorErrorV3::Storage(error)
                if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable =>
            {
                OperationalStatusError::Unavailable
            }
            _ => OperationalStatusError::Integrity,
        })?;
    // `ADR-0413` Amendment 1 decision 5: lag from the in-memory point once
    // the follower acknowledged to this process, never past this pin's head.
    // Budget health is judged from the same in-memory point, so a lazily
    // persisted hold never degrades a caught-up follower.
    let health = counted.and_then(|(shared, points)| {
        shared
            .observe_replication_source_health_progress_v3(voters, &points.counted())
            .ok()
            .filter(|health| health.follower_count() == progress.follower_count())
    });
    let oldest = health
        .and_then(|health| health.oldest_acknowledged())
        .filter(|point| point.sequence() <= progress.history().tail().sequence())
        .or(progress.oldest_acknowledged());
    let degraded = health.map_or(progress.degraded_followers(), |health| {
        health.degraded_followers()
    });
    ReplicationStatistics::primary(
        progress.history().tail().frontier(),
        progress.follower_count(),
        oldest.map(|point| point.frontier()),
    )
    .map(|statistics| (statistics, degraded > 0, progress.history().lineage()))
    .map_err(|_| OperationalStatusError::Integrity)
}

impl OperationalStatusPort for ReplicationOperationalStatus {
    fn reserve_health<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<(), OperationalHealthSnapshot, OperationalStatusError>,
        PortAdmissionError,
    > {
        Box::pin(self.health.reserve_async(control))
    }
    fn reserve_statistics<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<(), OperationalStatisticsSnapshot, OperationalStatusError>,
        PortAdmissionError,
    > {
        Box::pin(self.statistics.reserve_async(control))
    }
}

#[cfg(test)]
#[path = "replication_operational_status_tests.rs"]
mod native_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Waker};
    use std::time::{Duration, Instant};

    #[tokio::test]
    // req: REP-004
    async fn replication_operational_reads_wait_for_worker_capacity() {
        let driver = BlockingPortDriver::new(RuntimeRoutingState::new()).unwrap();
        let provider = ReplicationOperationalStatus {
            health: driver.executor(|()| {
                OperationalHealthSnapshot::new(vec![])
                    .map_err(|_| OperationalStatusError::Integrity)
            }),
            statistics: driver
                .executor(|()| Ok(OperationalStatisticsSnapshot::new(None, None, None))),
        };
        let (control, _) = RequestControl::new(Instant::now() + Duration::from_secs(30));
        for statistics in [false, true] {
            let mut held = Vec::new();
            for _ in 0..crate::port_driver::P1_MAX_BLOCKING_PORT_OPERATIONS {
                held.push(provider.health.reserve(&control).unwrap());
            }
            let request = async {
                if statistics {
                    drop(provider.reserve_statistics(&control).await?);
                } else {
                    drop(provider.reserve_health(&control).await?);
                }
                Ok::<(), PortAdmissionError>(())
            };
            let mut request = pin!(request);
            let mut context = Context::from_waker(Waker::noop());
            assert!(
                request.as_mut().poll(&mut context).is_pending(),
                "read admission must wait while capacity is held"
            );
            drop(held);
            request.await.unwrap();
        }
        driver.shutdown_and_drain().unwrap();
    }
}
