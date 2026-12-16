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
        let source = reads.clone();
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
        // Non-payload commit metadata (sequence, logical timestamp, partition,
        // affected keys) for internal bounded-lag freshness checks on follower
        // projected/vector queries. Public `ReadCommit` (`self.commit`) stays
        // closed on followers.
        let metadata_source = reads;
        let commit_metadata = driver.executor(move |sequence| {
            use riffdb_storage_api::AuthoritativePointReader as _;
            let view = metadata_source.latest().map_err(map_storage_error)?;
            let Some(record) = view
                .snapshot()
                .read_commit(sequence)
                .map_err(map_storage_error)?
            else {
                return Ok(None);
            };
            Ok(Some(riffdb_service::AuthoritativeCommitMetadata::new(
                record.commit_sequence(),
                record.logical_time(),
                record.partition_hash(),
                record
                    .entity_references()
                    .iter()
                    .map(|reference| reference.target().key().clone())
                    .collect(),
            )))
        });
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
            commit_metadata,
            commit_scan: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            subscription: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            provenance: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
            revoke_target: driver.executor(|_| Err(AuthoritativeReadError::Unavailable)),
        }
    }
}
