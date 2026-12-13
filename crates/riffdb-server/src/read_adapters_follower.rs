//! Least-authority follower composition of shared semantic read operations.
use super::*;
use crate::replication_bootstrap::FollowerReadSnapshots;
use riffdb_storage_api::SnapshotFenceReader;

impl ServerAuthoritativeReadPort {
    pub(crate) fn follower(reads: FollowerReadSnapshots, driver: &BlockingPortDriver) -> Self {
        let source = reads.clone();
        let application_head = driver.executor(move |()| {
            source
                .latest()
                .map_err(map_storage_error)?
                .snapshot()
                .application_frontier()
                .map(|head| {
                    head.map_or(
                        FrontierPosition::BeforeFirst,
                        FrontierPosition::AppliedThrough,
                    )
                })
                .map_err(map_storage_error)
        });
        let source = reads.clone();
        let entity = driver.executor(
            move |((request, _authority), _probe): ProbedRequest<(
                AuthoritativeEntityRequest,
                riffdb_policy::AdministrativeReadAuthorityV1,
            )>| {
                read_entity(
                    source.latest().map_err(map_storage_error)?.snapshot(),
                    request,
                )
            },
        );
        let source = reads;
        let index = driver.executor(
            move |((request, _authority), _probe): ProbedRequest<(
                AuthoritativeIndexRequest,
                riffdb_policy::AdministrativeReadAuthorityV1,
            )>| {
                scan_index(
                    source.latest().map_err(map_storage_error)?.snapshot(),
                    request,
                )
            },
        );
        // These families require durable audit or primary admission and are
        // refused by the shared follower service before any provider reservation.
        // Keeping their lower ports closed prevents accidental future bypasses.
        Self {
            application_head,
            entity,
            index,
            event_replay: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            reactive_event_window: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            reactive_acknowledgement_prefix: driver
                .executor(|_| Err(AuthoritativeReadError::Unavailable)),
            outcome: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            commit: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            commit_metadata: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            commit_scan: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            subscription: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            provenance: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            revoke_target: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
        }
    }
}
