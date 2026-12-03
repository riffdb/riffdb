//! A transaction-local serial group whose writer batch is refused re-drives its
//! peers one by one. The group holds one union conflict lease, shared by every
//! member; the refused first attempt must give up its share before the peers
//! retry, or each peer waits on that lease until its request deadline.

use std::cell::Cell;
use std::convert::Infallible;
use std::marker::PhantomData;

use riffdb_conflict::{ConflictManagerConfig, ShardedConflictManager};
use riffdb_storage_api::{
    AbandonedCandidate, AdmissionRequestV1, AdmissionResultV1, AffectedEpochCurrentState,
    AffectedIndexEpochTargets, AssignedCommandSequence, AtomicCommandRecordSet,
    AuditedCommittedBatchV1, CandidateAdmissionResult, CandidateCapacityResult,
    CandidateStartResult, CandidateValidationRejection, CommandServiceAuditTransitionV1,
    CommandWriteSetPlanV1, CommitIntent, CommittedBatchV1, DeferredCommandFence,
    DetachedCommandRecordV1, DetachedCommandReservationV1, ExecutionFailureAdmissionRechecked,
    ExecutionFailureAdmissionResult, ExecutionFailureAwaitingDecision,
    ExecutionFailureTransitionRequestV1, IdempotencyLookupCandidatesV1, SnapshotRequest,
    StagedBatchMetrics, StoredExecutionFailedV1, TransactionCurrentState,
};
use riffdb_types::{ProvenanceId, Timestamp};

use super::*;
use crate::command_attempt::tests::serial_group_attempt;

/// Where the fake writer refuses the group.
#[derive(Clone, Copy, Debug)]
enum Refusal {
    /// `begin_deferred_command_epoch` or `begin_empty_batch` fails.
    BatchOpen,
    /// The batch opens, and the first attempt's transaction-local snapshot
    /// read fails.
    FirstSnapshot,
}

/// A writer port that refuses the group at one point and refuses every
/// public snapshot read, counting the reads. A peer reaches its snapshot
/// read only after it has acquired its own conflict lease.
struct RefusingPort {
    refusal: Refusal,
    deferred: bool,
    opens: Cell<u32>,
    snapshot_reads: Cell<u32>,
}

impl RefusingPort {
    fn new(refusal: Refusal, deferred: bool) -> Self {
        Self {
            refusal,
            deferred,
            opens: Cell::new(0),
            snapshot_reads: Cell::new(0),
        }
    }

    fn open(&self) -> Result<RefusingBatch, StorageError> {
        self.opens.set(self.opens.get() + 1);
        match self.refusal {
            Refusal::BatchOpen => Err(unavailable()),
            Refusal::FirstSnapshot => Ok(RefusingBatch),
        }
    }
}

fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

impl AdmissionRepository for RefusingPort {
    fn admit_or_resolve(
        &self,
        _request: AdmissionRequestV1,
    ) -> Result<AdmissionResultV1, StorageError> {
        Err(unavailable())
    }

    fn lookup_admission(
        &self,
        _candidates: IdempotencyLookupCandidatesV1,
    ) -> Result<AdmissionLookupResultV1, StorageError> {
        self.snapshot_reads.set(self.snapshot_reads.get() + 1);
        Err(unavailable())
    }
}

impl SnapshotReader for RefusingPort {
    fn read_snapshot(&self, _request: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        self.snapshot_reads.set(self.snapshot_reads.get() + 1);
        Err(unavailable())
    }
}

impl ApplicationCommandTransactionPort for RefusingPort {
    type EmptyBatch = RefusingBatch;

    fn begin_empty_batch(&self) -> Result<Self::EmptyBatch, StorageError> {
        assert!(!self.deferred, "a deferred group opens through its epoch");
        self.open()
    }
}

impl DeferredCommandEpochPort for RefusingPort {
    type Epoch = RefusingEpoch<'static>;

    fn begin_deferred_command_epoch_within(
        &self,
        _wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<Self::Epoch, StorageError> {
        assert!(self.deferred, "an immediate group opens no epoch");
        // The epoch owns the outcome of the open it was started for.
        Ok(RefusingEpoch {
            batch: self.open(),
            _port: PhantomData,
        })
    }
}

impl ExecutionFailureTransitionPort for RefusingPort {
    type Rechecked = Never<()>;

    fn begin_execution_failure(
        &self,
        _request: ExecutionFailureTransitionRequestV1,
    ) -> Result<ExecutionFailureAdmissionResult<Self::Rechecked>, StorageError> {
        Err(unavailable())
    }
}

struct RefusingEpoch<'a> {
    batch: Result<RefusingBatch, StorageError>,
    _port: PhantomData<&'a ()>,
}

impl DeferredCommandEpoch for RefusingEpoch<'static> {
    type EmptyBatch = RefusingBatch;
    type Fence = Never<()>;

    fn begin_empty_batch(self) -> Result<Self::EmptyBatch, StorageError> {
        self.batch
    }

    fn seal(self) -> Result<Self::Fence, StorageError> {
        Err(unavailable())
    }
}

/// An opened empty batch whose transaction-local reads are refused.
struct RefusingBatch;

impl EmptyCommandBatch for RefusingBatch {
    type Candidate = Never<Self>;

    fn begin_candidate(self, _intent: Box<CommitIntent>) -> Result<Self::Candidate, StorageError> {
        Err(unavailable())
    }

    fn rollback(self) {}
}

impl TransactionLocalCommandBatch for RefusingBatch {
    fn read_transaction_local_snapshot(
        &self,
        _request: SnapshotRequest,
    ) -> Result<ReadSnapshot, StorageError> {
        Err(unavailable())
    }
}

impl DetachedCommandGroupBatch for RefusingBatch {
    type Staged = Never<()>;

    fn stage_detached_group(
        self,
        _commands: Vec<DetachedCommandRecordV1>,
    ) -> Result<Self::Staged, StorageError> {
        Err(unavailable())
    }
}

/// A storage stage the refusing writer never reaches. `P` is the batch the
/// stage would return to; `Never<()>` stands for the staged batch itself.
struct Never<P> {
    never: Infallible,
    _prior: PhantomData<P>,
}

/// The prior of a staged-batch stage: the staged batch itself.
type StagedPrior = Never<()>;

macro_rules! never_candidate_stages {
    ($prior:ty) => {
        impl CommandCandidateAdmission for Never<$prior> {
            type Prior = $prior;
            type StateRead = Self;

            fn recheck_admission(
                self,
            ) -> Result<CandidateAdmissionResult<Self::Prior, Self::StateRead>, StorageError> {
                match self.never {}
            }
        }

        impl CommandCandidateStateRead for Never<$prior> {
            type Prior = $prior;
            type AwaitingValidation = Self;

            fn read_transaction_current(
                self,
            ) -> Result<(Self::AwaitingValidation, TransactionCurrentState), StorageError> {
                match self.never {}
            }
        }

        impl CommandCandidateAwaitingValidation for Never<$prior> {
            type Prior = $prior;
            type AffectedEpochRead = Self;

            fn plan_validated(
                self,
                _affected_targets: AffectedIndexEpochTargets,
            ) -> Self::AffectedEpochRead {
                match self.never {}
            }

            fn reject(
                self,
                _reason: CandidateValidationRejection,
            ) -> AbandonedCandidate<Self::Prior> {
                match self.never {}
            }
        }

        impl CommandCandidateAffectedEpochRead for Never<$prior> {
            type Prior = $prior;
            type AwaitingCapacity = Self;

            fn read_affected_epoch_current(self) -> Result<Self::AwaitingCapacity, StorageError> {
                match self.never {}
            }
        }

        impl CommandCandidateAwaitingCapacity for Never<$prior> {
            type Prior = $prior;
            type CapacityReserved = Self;

            fn intent(&self) -> &CommitIntent {
                match self.never {}
            }

            fn affected_targets(&self) -> &AffectedIndexEpochTargets {
                match self.never {}
            }

            fn affected_current(&self) -> &AffectedEpochCurrentState {
                match self.never {}
            }

            fn reject(
                self,
                _reason: CandidateValidationRejection,
            ) -> AbandonedCandidate<Self::Prior> {
                match self.never {}
            }

            fn reserve_capacity(
                self,
                _write_plan: CommandWriteSetPlanV1,
            ) -> Result<CandidateCapacityResult<Self::Prior, Self::CapacityReserved>, StorageError>
            {
                match self.never {}
            }
        }

        impl CommandCandidateCapacityReserved for Never<$prior> {
            type Prior = $prior;
            type SequenceAssigned = Self;

            fn intent(&self) -> &CommitIntent {
                match self.never {}
            }

            fn write_plan(&self) -> &CommandWriteSetPlanV1 {
                match self.never {}
            }

            fn assign_sequence(self) -> Result<Self::SequenceAssigned, StorageError> {
                match self.never {}
            }
        }

        impl CommandCandidateSequenceAssigned for Never<$prior> {
            type Prior = $prior;
            type Staged = StagedPrior;

            fn assignment(&self) -> AssignedCommandSequence {
                match self.never {}
            }

            fn intent(&self) -> &CommitIntent {
                match self.never {}
            }

            fn write_plan(&self) -> &CommandWriteSetPlanV1 {
                match self.never {}
            }

            fn detach(self) -> Result<(Self::Prior, DetachedCommandReservationV1), StorageError> {
                match self.never {}
            }

            fn stage(self, _records: AtomicCommandRecordSet) -> Result<Self::Staged, StorageError> {
                match self.never {}
            }
        }
    };
}

never_candidate_stages!(RefusingBatch);
never_candidate_stages!(StagedPrior);

impl NonEmptyCommandBatch for StagedPrior {
    type Candidate = Never<StagedPrior>;

    fn metrics(&self) -> StagedBatchMetrics {
        match self.never {}
    }

    fn begin_candidate(
        self,
        _intent: Box<CommitIntent>,
    ) -> Result<CandidateStartResult<Self, Self::Candidate>, StorageError> {
        match self.never {}
    }

    fn commit(self, _durability: DurabilityMode) -> Result<CommittedBatchV1, StorageError> {
        match self.never {}
    }

    fn rollback(self) {
        match self.never {}
    }
}

impl TransactionLocalCommandBatch for StagedPrior {
    fn read_transaction_local_snapshot(
        &self,
        _request: SnapshotRequest,
    ) -> Result<ReadSnapshot, StorageError> {
        match self.never {}
    }
}

impl DeferredNonEmptyCommandBatch for StagedPrior {
    type Epoch = RefusingEpoch<'static>;

    fn apply_unpublished_with_service_audit_transitions(
        self,
        _durability: DurabilityMode,
        _transitions: Vec<CommandServiceAuditTransitionV1>,
    ) -> Result<Self::Epoch, StorageError> {
        match self.never {}
    }
}

impl DeferredCommandFence for StagedPrior {
    fn requires_pipeline_drain(&self) -> bool {
        match self.never {}
    }

    fn try_wait(&mut self) -> Result<Option<Vec<AuditedCommittedBatchV1>>, StorageError> {
        match self.never {}
    }

    fn wait(self) -> Result<Vec<AuditedCommittedBatchV1>, StorageError> {
        match self.never {}
    }
}

impl ExecutionFailureAdmissionRechecked for StagedPrior {
    type AwaitingDecision = Self;

    fn read_transaction_current(
        self,
    ) -> Result<(Self::AwaitingDecision, TransactionCurrentState), StorageError> {
        match self.never {}
    }
}

impl ExecutionFailureAwaitingDecision for StagedPrior {
    fn terminalize(self) -> Result<StoredExecutionFailedV1, StorageError> {
        match self.never {}
    }

    fn abandon(self) {
        match self.never {}
    }
}

#[derive(Default)]
struct CountingLifecycle {
    fences: Cell<u32>,
    stops: Cell<u32>,
}

impl CommandExecutionLifecycle for CountingLifecycle {
    fn fence(&self, _cause: Option<riffdb_storage_api::StorageCapacityRefusal>) {
        self.fences.set(self.fences.get() + 1);
    }

    fn stop(&self) {
        self.stops.set(self.stops.get() + 1);
    }
}

struct FixedTime;

impl crate::AdministrationClock for FixedTime {
    fn now(&self) -> Result<Timestamp, crate::AdministrationClockError> {
        Ok(Timestamp::new(100, 0).expect("timestamp"))
    }
}

impl ProvenanceIdSource for FixedTime {
    fn next_provenance_id(&self) -> Result<ProvenanceId, ProvenanceIdSourceError> {
        Err(ProvenanceIdSourceError)
    }
}

/// Group members: the first attempt and two peers, all on the same keys.
const GROUP: usize = 3;
/// Far below the fixture's 30 s request deadline: a peer that waits on the
/// first attempt's lease runs into it.
const PEER_BOUND: Duration = Duration::from_secs(5);

// req: PERF-008
#[test]
fn refused_batch_open_releases_the_first_lease_before_re_driving_peers() {
    for (refusal, deferred) in [
        (Refusal::BatchOpen, true),
        (Refusal::BatchOpen, false),
        (Refusal::FirstSnapshot, true),
        (Refusal::FirstSnapshot, false),
    ] {
        let port = RefusingPort::new(refusal, deferred);
        let conflicts = ShardedConflictManager::new(ConflictManagerConfig::default())
            .expect("conflict manager");
        let lifecycle = CountingLifecycle::default();
        let pending = (0..GROUP)
            .map(|index| (index, serial_group_attempt()))
            .collect::<Vec<_>>();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("current-thread runtime");
        let started = Instant::now();
        let driven = runtime.block_on(async {
            tokio::time::timeout(
                PEER_BOUND,
                drive_transaction_local_serial_pending_group(
                    &port,
                    &conflicts,
                    &FixedTime,
                    &FixedTime,
                    CoordinatorDurability::Group,
                    &lifecycle,
                    &crate::NoopCommitTelemetry,
                    None,
                    false,
                    deferred,
                    CommandEvaluationFrontier::Published,
                    pending,
                ),
            )
            .await
        });
        let Ok(IndexedCommandGroupDriveResult::Complete(results)) = driven else {
            panic!(
                "{refusal:?} (deferred {deferred}): a peer waited on the refused first \
                 attempt's lease for {:?}",
                started.elapsed()
            );
        };
        assert_eq!(
            port.opens.get(),
            1,
            "{refusal:?}: the group opened one batch"
        );
        let mut indices = results.iter().map(|(index, _)| *index).collect::<Vec<_>>();
        indices.sort_unstable();
        assert_eq!(indices, (0..GROUP).collect::<Vec<_>>());
        for (index, result) in &results {
            let kind = result
                .as_ref()
                .map(|_| ())
                .expect_err("every member is refused")
                .kind();
            assert_eq!(
                kind,
                CommandExecutionErrorKind::StorageUnavailable,
                "{refusal:?} (deferred {deferred}): member {index} was not refused by storage"
            );
        }
        // Each peer acquired its own lease on the same keys and reached its
        // own read; none waited for a deadline.
        assert_eq!(
            port.snapshot_reads.get(),
            u32::try_from(GROUP - 1).expect("small group"),
            "{refusal:?} (deferred {deferred}): not every peer reached its read"
        );
        assert_eq!(lifecycle.fences.get(), 0, "a refused open never fences");
        assert_eq!(lifecycle.stops.get(), 0, "a refused open never stops");
    }
}
