//! Delta catch-up types, stage delta port, and follower replication sync records
//! (`OnlineMigrationPrepareV1`, `ContractMigrationCutoverV1`, `OnlineMigrationAbortV1`)
//! for `ADR-0352` (`MIG-022`, `MIG-023`).

use std::num::NonZeroU64;

use riffdb_types::{
    AdministrationSequence, CommitSequence, ContractBundleHash, ContractMigrationInputHash,
    ContractMigrationOperationId, DatabaseId, IndexEntryKey, MigrationBundleHash, ProjectionId,
};

use super::{
    ByteReader, ChangelogHistoryPointV3, ContractMigrationArtifactsV1,
    ContractMigrationReceiptFailureV1, EntityTarget, StorageValueError, crc32c, decode_failure,
    encode_failure, write_bytes, write_opt_v3_point,
};
use crate::{
    AuthoritativeTransactionV3, EntityChainHeadV1, MigrationStageError, MigrationStagePort,
    StoredEntityRecordV1, StoredIndexEntryV2,
};

/// Maximum `live_seq - stage_seq` lag at which `CatchingUp` enters `CuttingOver` (`ADR-0352`).
pub const CUTOVER_MAX_LAG_COMMITS: u64 = 32;

/// Maximum `Changelog V3` transactions replayed per `MigrationDeltaCatchUpApplier` batch (`ADR-0352`).
pub const MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH: usize = 64;

/// Consecutive non-converging full batches (`lag > 32` and `lag >= prev_lag`) before surfacing `CatchUpLagging`.
pub const CATCH_UP_LAGGING_NONCONVERGING_BATCH_THRESHOLD: u32 = 4;

/// Maximum concurrent callers parked in `CutoverHoldGate` (`ADR-0352` Decision 1.4).
pub const CUTOVER_HOLD_MAX_WAITERS: usize = 4_096;

/// Maximum duration (`3s`) a caller may stay parked in `CutoverHoldGate` before receiving retryable `StorageUnavailable`.
pub const CUTOVER_HOLD_MAX_DURATION_MS: u64 = 3_000;

/// Maximum byte length of a replicated candidate or migration bundle inside `OnlineMigrationPrepareV1`.
pub const MAX_ONLINE_MIGRATION_SYNC_BUNDLE_BYTES: usize = 2 * 1024 * 1024;

/// Maximum encoded size of `OnlineMigrationReplicationEventV1`.
pub const MAX_ONLINE_MIGRATION_SYNC_EVENT_BYTES: usize =
    (2 * MAX_ONLINE_MIGRATION_SYNC_BUNDLE_BYTES) + 4096;

const SYNC_EVENT_V1_MAGIC: [u8; 8] = *b"RDBOMSV1";
const SYNC_EVENT_V1_FORMAT_VERSION: u16 = 1;
/// Sync event format 2 (`ADR-0380` decisions 12 and 18): a `Prepare` whose
/// proposed attempt was withdrawn. Prepare, Cutover and Abort rows without a
/// withdrawal keep their format 1 bytes.
const SYNC_EVENT_V2_FORMAT_VERSION: u16 = 2;

/// Replicated `Changelog V3` prepare record (`MIG-023`) binding `MigrationBundleV1`,
/// `candidate_bundle`, and `anchor_v3_point` so attached followers stage in parallel.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnlineMigrationPrepareV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    input_hash: ContractMigrationInputHash,
    artifacts: ContractMigrationArtifactsV1,
    anchor_v3_point: ChangelogHistoryPointV3,
    candidate_bundle: Vec<u8>,
    migration_bundle: Vec<u8>,
    withdrawn_attempt: Option<NonZeroU64>,
}

impl OnlineMigrationPrepareV1 {
    /// Constructs a validated `OnlineMigrationPrepareV1` payload.
    pub fn new(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        input_hash: ContractMigrationInputHash,
        artifacts: ContractMigrationArtifactsV1,
        anchor_v3_point: ChangelogHistoryPointV3,
        candidate_bundle: Vec<u8>,
        migration_bundle: Vec<u8>,
    ) -> Result<Self, StorageValueError> {
        if candidate_bundle.is_empty()
            || migration_bundle.is_empty()
            || candidate_bundle.len() > MAX_ONLINE_MIGRATION_SYNC_BUNDLE_BYTES
            || migration_bundle.len() > MAX_ONLINE_MIGRATION_SYNC_BUNDLE_BYTES
        {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            database_id,
            operation_id,
            input_hash,
            artifacts,
            anchor_v3_point,
            candidate_bundle,
            migration_bundle,
            withdrawn_attempt: None,
        })
    }

    /// Records that cutover attempt `attempt` was withdrawn (`ADR-0380`
    /// decision 12). Attempts only advance: a later withdrawal names a
    /// greater attempt than any earlier one.
    pub fn with_withdrawn_attempt(
        mut self,
        attempt: NonZeroU64,
    ) -> Result<Self, StorageValueError> {
        if self
            .withdrawn_attempt
            .is_some_and(|withdrawn| withdrawn >= attempt)
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.withdrawn_attempt = Some(attempt);
        Ok(self)
    }

    /// Returns the last withdrawn cutover attempt, if any was withdrawn.
    #[must_use]
    pub const fn withdrawn_attempt(&self) -> Option<NonZeroU64> {
        self.withdrawn_attempt
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the migration operation identity.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the semantic input hash.
    #[must_use]
    pub const fn input_hash(&self) -> ContractMigrationInputHash {
        self.input_hash
    }
    /// Returns the parent/candidate/migration artifact hashes.
    #[must_use]
    pub const fn artifacts(&self) -> ContractMigrationArtifactsV1 {
        self.artifacts
    }
    /// Returns the primary `anchor_seq` V3 history point.
    #[must_use]
    pub const fn anchor_v3_point(&self) -> ChangelogHistoryPointV3 {
        self.anchor_v3_point
    }
    /// Borrows the canonical candidate contract bundle bytes.
    #[must_use]
    pub fn candidate_bundle(&self) -> &[u8] {
        &self.candidate_bundle
    }
    /// Borrows the canonical migration bundle bytes.
    #[must_use]
    pub fn migration_bundle(&self) -> &[u8] {
        &self.migration_bundle
    }
}

/// Replicated `Changelog V3` cutover record (`MIG-023`) emitted inside the atomic
/// `ContractMigrationCutover` administration commit at `final_seq`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContractMigrationCutoverV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    artifacts: ContractMigrationArtifactsV1,
    administration_sequence: AdministrationSequence,
    final_application_frontier: Option<CommitSequence>,
}

impl ContractMigrationCutoverV1 {
    /// Constructs a `ContractMigrationCutoverV1` payload.
    #[must_use]
    pub const fn new(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        artifacts: ContractMigrationArtifactsV1,
        administration_sequence: AdministrationSequence,
        final_application_frontier: Option<CommitSequence>,
    ) -> Self {
        Self {
            database_id,
            operation_id,
            artifacts,
            administration_sequence,
            final_application_frontier,
        }
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the migration operation identity.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the parent/candidate/migration artifact hashes.
    #[must_use]
    pub const fn artifacts(&self) -> ContractMigrationArtifactsV1 {
        self.artifacts
    }
    /// Returns the assigned cutover `AdministrationSequence`.
    #[must_use]
    pub const fn administration_sequence(&self) -> AdministrationSequence {
        self.administration_sequence
    }
    /// Returns the frozen application commit sequence covered by cutover.
    #[must_use]
    pub const fn final_application_frontier(&self) -> Option<CommitSequence> {
        self.final_application_frontier
    }
}

/// Replicated `Changelog V3` abort record (`MIG-023`) instructing attached followers
/// to discard any parallel migration stage cleanly while continuing `v1` reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OnlineMigrationAbortV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    failure: Option<ContractMigrationReceiptFailureV1>,
}

impl OnlineMigrationAbortV1 {
    /// Constructs an `OnlineMigrationAbortV1` payload.
    ///
    /// An operator abort carries no class, so `OperatorAborted` is refused
    /// (ADR-0388).
    pub fn new(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        failure: Option<ContractMigrationReceiptFailureV1>,
    ) -> Result<Self, StorageValueError> {
        if failure == Some(ContractMigrationReceiptFailureV1::OperatorAborted) {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            database_id,
            operation_id,
            failure,
        })
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the migration operation identity.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the failure classification (`None` for operator abort).
    #[must_use]
    pub const fn failure(&self) -> Option<ContractMigrationReceiptFailureV1> {
        self.failure
    }
}

/// Canonical CRC32C-verified lifecycle event replicated in `CONTRACT_MIGRATION_JOURNAL`
/// under `ONLINE_MIGRATION_SYNC_KEY_TAG` (`MIG-023`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OnlineMigrationReplicationEventV1 {
    /// Phase 1 start: followers clone and stage in parallel.
    Prepare(OnlineMigrationPrepareV1),
    /// Phase 4 atomic cutover: followers swap their parallel stage at `final_seq`.
    Cutover(ContractMigrationCutoverV1),
    /// Clean abort / fail-closed: followers discard their parallel stage.
    Abort(OnlineMigrationAbortV1),
}

impl OnlineMigrationReplicationEventV1 {
    /// Returns the operation identity for key cross-checking.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        match self {
            Self::Prepare(p) => p.operation_id,
            Self::Cutover(c) => c.operation_id,
            Self::Abort(a) => a.operation_id,
        }
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        match self {
            Self::Prepare(p) => p.database_id,
            Self::Cutover(c) => c.database_id,
            Self::Abort(a) => a.database_id,
        }
    }

    /// Encodes the event with `RDBOMSV1` magic and trailing `CRC32C`.
    pub fn encode_canonical(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = Vec::with_capacity(256);
        out.extend_from_slice(&SYNC_EVENT_V1_MAGIC);
        let withdrawn = match self {
            Self::Prepare(prepare) => prepare.withdrawn_attempt,
            Self::Cutover(_) | Self::Abort(_) => None,
        };
        out.extend_from_slice(
            &(if withdrawn.is_some() {
                SYNC_EVENT_V2_FORMAT_VERSION
            } else {
                SYNC_EVENT_V1_FORMAT_VERSION
            })
            .to_be_bytes(),
        );
        match self {
            Self::Prepare(prepare) => {
                out.push(1);
                out.extend_from_slice(prepare.database_id.as_bytes());
                out.extend_from_slice(prepare.operation_id.as_bytes());
                out.extend_from_slice(prepare.input_hash.as_bytes());
                out.extend_from_slice(prepare.artifacts.parent().as_bytes());
                out.extend_from_slice(prepare.artifacts.candidate().as_bytes());
                out.extend_from_slice(prepare.artifacts.migration().as_bytes());
                write_opt_v3_point(&mut out, Some(prepare.anchor_v3_point));
                write_bytes(&mut out, &prepare.candidate_bundle)?;
                write_bytes(&mut out, &prepare.migration_bundle)?;
                if let Some(attempt) = prepare.withdrawn_attempt {
                    out.extend_from_slice(&attempt.get().to_be_bytes());
                }
            }
            Self::Cutover(cutover) => {
                out.push(2);
                out.extend_from_slice(cutover.database_id.as_bytes());
                out.extend_from_slice(cutover.operation_id.as_bytes());
                out.extend_from_slice(cutover.artifacts.parent().as_bytes());
                out.extend_from_slice(cutover.artifacts.candidate().as_bytes());
                out.extend_from_slice(cutover.artifacts.migration().as_bytes());
                out.extend_from_slice(&cutover.administration_sequence.get().to_be_bytes());
                match cutover.final_application_frontier {
                    None => out.push(0),
                    Some(seq) => {
                        out.push(1);
                        out.extend_from_slice(&seq.get().to_be_bytes());
                    }
                }
            }
            Self::Abort(abort) => {
                out.push(3);
                out.extend_from_slice(abort.database_id.as_bytes());
                out.extend_from_slice(abort.operation_id.as_bytes());
                match abort.failure {
                    None => out.push(0),
                    Some(reason) => {
                        out.push(1);
                        out.push(encode_failure(reason)?);
                    }
                }
            }
        }
        if out.len() + 4 > MAX_ONLINE_MIGRATION_SYNC_EVENT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    /// Decodes and validates a canonical `OnlineMigrationReplicationEventV1`.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, StorageValueError> {
        if bytes.len() < 8 + 2 + 1 + 32 + 4 || bytes.len() > MAX_ONLINE_MIGRATION_SYNC_EVENT_BYTES {
            return Err(StorageValueError::InvalidShape);
        }
        let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
        let expected_crc =
            u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        if crc32c(body) != expected_crc {
            return Err(StorageValueError::IdentityMismatch);
        }
        let mut reader = ByteReader::new(body);
        if reader.read_fixed::<8>()? != SYNC_EVENT_V1_MAGIC {
            return Err(StorageValueError::InvalidShape);
        }
        let format_version = reader.read_u16()?;
        if format_version != SYNC_EVENT_V1_FORMAT_VERSION
            && format_version != SYNC_EVENT_V2_FORMAT_VERSION
        {
            return Err(StorageValueError::InvalidShape);
        }
        let tag = reader.read_u8()?;
        // Format 2 is only a withdrawn `Prepare`.
        if format_version == SYNC_EVENT_V2_FORMAT_VERSION && tag != 1 {
            return Err(StorageValueError::InvalidShape);
        }
        let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let operation_id = ContractMigrationOperationId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let event = match tag {
            1 => {
                let input_hash = ContractMigrationInputHash::from_bytes(reader.read_fixed::<32>()?);
                let artifacts = ContractMigrationArtifactsV1::new(
                    ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
                    ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
                    MigrationBundleHash::from_bytes(reader.read_fixed::<32>()?),
                );
                let anchor_v3_point = reader
                    .read_opt_v3_point()?
                    .ok_or(StorageValueError::InvalidShape)?;
                let candidate_bundle = reader.read_vec(MAX_ONLINE_MIGRATION_SYNC_BUNDLE_BYTES)?;
                let migration_bundle = reader.read_vec(MAX_ONLINE_MIGRATION_SYNC_BUNDLE_BYTES)?;
                let prepare = OnlineMigrationPrepareV1::new(
                    database_id,
                    operation_id,
                    input_hash,
                    artifacts,
                    anchor_v3_point,
                    candidate_bundle,
                    migration_bundle,
                )?;
                if format_version == SYNC_EVENT_V2_FORMAT_VERSION {
                    let attempt = NonZeroU64::new(reader.read_u64()?)
                        .ok_or(StorageValueError::InvalidShape)?;
                    Self::Prepare(prepare.with_withdrawn_attempt(attempt)?)
                } else {
                    Self::Prepare(prepare)
                }
            }
            2 => {
                let artifacts = ContractMigrationArtifactsV1::new(
                    ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
                    ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
                    MigrationBundleHash::from_bytes(reader.read_fixed::<32>()?),
                );
                let administration_sequence = AdministrationSequence::new(reader.read_u64()?)
                    .ok_or(StorageValueError::InvalidShape)?;
                let final_application_frontier = match reader.read_u8()? {
                    0 => None,
                    1 => Some(
                        CommitSequence::new(reader.read_u64()?)
                            .ok_or(StorageValueError::InvalidShape)?,
                    ),
                    _ => return Err(StorageValueError::InvalidShape),
                };
                Self::Cutover(ContractMigrationCutoverV1::new(
                    database_id,
                    operation_id,
                    artifacts,
                    administration_sequence,
                    final_application_frontier,
                ))
            }
            3 => {
                let failure = match reader.read_u8()? {
                    0 => None,
                    1 => Some(decode_failure(reader.read_u8()?)?),
                    _ => return Err(StorageValueError::InvalidShape),
                };
                Self::Abort(OnlineMigrationAbortV1::new(
                    database_id,
                    operation_id,
                    failure,
                )?)
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        reader.finish()?;
        Ok(event)
    }
}

/// One raw `v1` entity transition extracted from an `AuthoritativeTransactionV3` delta receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OnlineMigrationDeltaEntityChangeV1 {
    /// Entity created or replaced in `v1` at this transaction.
    Upsert {
        /// Predecessor `v1` target key.
        target: EntityTarget,
        /// Decoded `v1` post-image record.
        v1_record: StoredEntityRecordV1,
        /// Decoded `v1` entity chain head at this commit.
        v1_chain_head: EntityChainHeadV1,
    },
    /// Entity deleted in `v1` at this transaction.
    Delete {
        /// Deleted `v1` target key.
        target: EntityTarget,
        /// Decoded `v1` `Deleted` entity chain head at this commit.
        v1_deleted_chain_head: EntityChainHeadV1,
    },
}

impl OnlineMigrationDeltaEntityChangeV1 {
    /// Borrows the predecessor `v1` entity target.
    #[must_use]
    pub const fn target(&self) -> &EntityTarget {
        match self {
            Self::Upsert { target, .. } | Self::Delete { target, .. } => target,
        }
    }
}

/// One `AuthoritativeTransactionV3` receipt paired with its decoded `v1` entity changes.
#[derive(Clone, Eq, PartialEq)]
pub struct OnlineMigrationDeltaTransactionV1 {
    receipt: AuthoritativeTransactionV3,
    entity_changes: Vec<OnlineMigrationDeltaEntityChangeV1>,
}

impl std::fmt::Debug for OnlineMigrationDeltaTransactionV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OnlineMigrationDeltaTransactionV1")
            .field("attribution", &self.receipt.attribution())
            .field("entity_changes", &self.entity_changes.len())
            .finish_non_exhaustive()
    }
}

impl OnlineMigrationDeltaTransactionV1 {
    /// Constructs one delta transaction entry.
    #[must_use]
    pub const fn new(
        receipt: AuthoritativeTransactionV3,
        entity_changes: Vec<OnlineMigrationDeltaEntityChangeV1>,
    ) -> Self {
        Self {
            receipt,
            entity_changes,
        }
    }

    /// Borrows the underlying `AuthoritativeTransactionV3` receipt.
    #[must_use]
    pub const fn receipt(&self) -> &AuthoritativeTransactionV3 {
        &self.receipt
    }

    /// Borrows the `v1` entity changes inside this transaction.
    #[must_use]
    pub fn entity_changes(&self) -> &[OnlineMigrationDeltaEntityChangeV1] {
        &self.entity_changes
    }
}

/// Bounded `<= 64`-transaction slice read from `(stage_seq .. live_seq]` for delta catch-up (`MIG-022`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnlineMigrationDeltaSliceV1 {
    stage_point_before: ChangelogHistoryPointV3,
    live_point: ChangelogHistoryPointV3,
    transactions: Vec<OnlineMigrationDeltaTransactionV1>,
}

impl OnlineMigrationDeltaSliceV1 {
    /// Constructs a bounded delta slice (`<= 64` transactions).
    pub fn new(
        stage_point_before: ChangelogHistoryPointV3,
        live_point: ChangelogHistoryPointV3,
        transactions: Vec<OnlineMigrationDeltaTransactionV1>,
    ) -> Result<Self, MigrationStageError> {
        if transactions.len() > MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH {
            return Err(MigrationStageError::LimitExceeded);
        }
        Ok(Self {
            stage_point_before,
            live_point,
            transactions,
        })
    }

    /// Returns the stage V3 point before applying this slice.
    #[must_use]
    pub const fn stage_point_before(&self) -> ChangelogHistoryPointV3 {
        self.stage_point_before
    }

    /// Returns the live V3 tail point observed when reading this slice.
    #[must_use]
    pub const fn live_point(&self) -> ChangelogHistoryPointV3 {
        self.live_point
    }

    /// Borrows the ordered delta transactions in this slice.
    #[must_use]
    pub fn transactions(&self) -> &[OnlineMigrationDeltaTransactionV1] {
        &self.transactions
    }
}

/// Cleanup instructions derived from a prior stage `v1` row before applying a newer delta mutation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnlineMigrationDeltaPriorCleanupV1 {
    /// Stage entity target to remove from `ENTITIES` (if the prior row was live in `v2`).
    pub remove_stage_entity: Option<EntityTarget>,
    /// Stage rekeyed destination chain head to delete from `ENTITY_CHAIN_HEADS` if rekey target moved.
    pub remove_rekeyed_chain_head: Option<EntityTarget>,
    /// Stage `v2` secondary index keys to point-remove from `SECONDARY_INDEXES` in $O(\text{entity\_indexes})$.
    pub obsolete_stage_indexes: Vec<IndexEntryKey>,
}

/// Coordinator-validated `v2` stage action for one `v1` delta entity transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OnlineMigrationDeltaResolvedActionV1 {
    /// Row is transformed (`post_image` written to `ENTITIES`, `v1_source` archived in `RETIRED_ENTITIES`).
    Transformed {
        /// Exact `v1` entity record at this commit (archived in `RETIRED_ENTITIES`).
        v1_source: StoredEntityRecordV1,
        /// Transformed `v2` entity post-image.
        post_image: StoredEntityRecordV1,
        /// Complete `v2` secondary index entries for `post_image`.
        rebuilt_indexes: Vec<StoredIndexEntryV2>,
        /// `v1` chain head at this commit (advanced via `apply_contract_migration`).
        v1_chain_head: EntityChainHeadV1,
    },
    /// Entity is retired in `v2` (`v1_source` archived in `RETIRED_ENTITIES`, absent from `ENTITIES`).
    Retired {
        /// Exact `v1` entity record at this commit.
        v1_source: StoredEntityRecordV1,
        /// `v1` chain head at this commit (advanced to `Deleted` via `apply_contract_migration`).
        v1_chain_head: EntityChainHeadV1,
    },
    /// Row record bytes are unchanged in `v2` (`v1_record` stored in `ENTITIES`, no `RETIRED_ENTITIES` entry).
    Unchanged {
        /// Unchanged `v1` entity record.
        v1_record: StoredEntityRecordV1,
        /// Complete `v2` secondary index entries for `v1_record`.
        rebuilt_indexes: Vec<StoredIndexEntryV2>,
        /// Pure `v1` chain head at this commit.
        v1_chain_head: EntityChainHeadV1,
    },
    /// Row was deleted in `v1` (`RETIRED_ENTITIES` entry removed if any, pure `v1` `Deleted` chain head stored).
    Deleted {
        /// Deleted `v1` target.
        target: EntityTarget,
        /// Pure `v1` `Deleted` chain head at this commit.
        v1_deleted_chain_head: EntityChainHeadV1,
    },
}

/// One `AuthoritativeTransactionV3` paired with coordinator-resolved `v2` entity actions.
#[derive(Clone, Eq, PartialEq)]
pub struct OnlineMigrationDeltaResolvedTransactionV1 {
    receipt: AuthoritativeTransactionV3,
    actions: Vec<OnlineMigrationDeltaResolvedActionV1>,
}

impl std::fmt::Debug for OnlineMigrationDeltaResolvedTransactionV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OnlineMigrationDeltaResolvedTransactionV1")
            .field("attribution", &self.receipt.attribution())
            .field("actions", &self.actions.len())
            .finish_non_exhaustive()
    }
}

impl OnlineMigrationDeltaResolvedTransactionV1 {
    /// Constructs one coordinator-resolved delta transaction.
    #[must_use]
    pub const fn new(
        receipt: AuthoritativeTransactionV3,
        actions: Vec<OnlineMigrationDeltaResolvedActionV1>,
    ) -> Self {
        Self { receipt, actions }
    }

    /// Borrows the authoritative V3 receipt.
    #[must_use]
    pub const fn receipt(&self) -> &AuthoritativeTransactionV3 {
        &self.receipt
    }

    /// Borrows the resolved `v2` entity actions.
    #[must_use]
    pub fn actions(&self) -> &[OnlineMigrationDeltaResolvedActionV1] {
        &self.actions
    }
}

/// Pre-commit integrity checks executed inside the same stage write transaction
/// as `apply_resolved_delta_slice` so an invalid delta slice is never durably
/// committed on crash (F-73).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OnlineMigrationDeltaPostChecksV1 {
    /// Deleted targets paired with inbound successor relationship index prefixes
    /// that must be empty if the target remains deleted after the slice.
    pub inbound_delete_checks: Vec<(
        EntityTarget,
        Vec<(
            riffdb_types::EntityTypeId,
            crate::StructurallyDecodedIndexRangePrefixV1,
        )>,
    )>,
    /// Outbound successor relationship checks `(source_target, source_entity_type, required_target)`
    /// that must exist if `source_target` remains live after the slice.
    pub outbound_relationship_checks: Vec<(EntityTarget, riffdb_types::EntityTypeId, EntityTarget)>,
    /// Successor unique-key checks `(owner_target, entity_type, prefix, expected_entry_key)`
    /// that must have exactly `expected_entry_key` under `prefix` if `owner_target` remains live.
    pub unique_checks: Vec<(
        EntityTarget,
        riffdb_types::EntityTypeId,
        crate::StructurallyDecodedIndexRangePrefixV1,
        riffdb_types::IndexEntryKey,
    )>,
}

/// Sealed storage-port extension for `MigrationDeltaCatchUpApplier` (`ADR-0352`, `MIG-022`).
pub trait OnlineMigrationDeltaStagePort: MigrationStagePort {
    /// Returns the stage's current `ChangelogHistoryPointV3`.
    fn stage_delta_v3_point(&self) -> Result<ChangelogHistoryPointV3, MigrationStageError>;

    /// Returns the cumulative number of delta application commits applied so far.
    fn delta_commits_applied(&self) -> Result<u64, MigrationStageError>;

    /// Checks in $O(1)$ whether any secondary index entry exists on the stage under `prefix`
    /// (used to verify inbound `v2` relationships when a `v1` delta transaction deletes a target row).
    fn migration_index_prefix_has_any_entry(
        &self,
        prefix: &crate::StructurallyDecodedIndexRangePrefixV1,
    ) -> Result<bool, MigrationStageError>;

    /// Resolves how a prior `v1` source record currently materialized on the stage
    /// must be cleaned up before applying a newer delta mutation on the same `v1` target.
    ///
    /// Storage calls `derive_cleanup` when a prior `v1` row exists for `v1_target`
    /// (either archived in `RETIRED_ENTITIES` or unchanged in `ENTITIES`).
    fn apply_resolved_delta_slice<F>(
        &mut self,
        transactions: Vec<OnlineMigrationDeltaResolvedTransactionV1>,
        post_checks: &OnlineMigrationDeltaPostChecksV1,
        derive_cleanup: F,
    ) -> Result<(ChangelogHistoryPointV3, u64), MigrationStageError>
    where
        F: FnMut(
            &StoredEntityRecordV1,
        ) -> Result<OnlineMigrationDeltaPriorCleanupV1, MigrationStageError>;

    /// Refreshes `<stage>.locator.riffsnapshot` and records the required successor
    /// projections on `StoredContractMigrationJournalV2` once catch-up converges (`lag <= 32`).
    fn refresh_online_ready_for_cutover(
        &mut self,
        required_projections: &[ProjectionId],
    ) -> Result<(), MigrationStageError>;
}
