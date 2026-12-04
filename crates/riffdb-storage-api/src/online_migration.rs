//! Durable stage-local journal (`StoredContractMigrationJournalV2`), incremental
//! structural/semantic witness (`IncrementalMigrationWitnessV1`), and external
//! operation receipt (`OnlineContractMigrationReceiptV1`) for online catch-up
//! contract migrations (`ADR-0352`).

use std::num::NonZeroU64;

use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, ApprovalId, BackupNameV1, CapabilityId,
    CommitSequence, ContractBundleHash, ContractMigrationInputHash, ContractMigrationJournalHash,
    ContractMigrationOperationId, DatabaseId, DualFrontier, EntityKey, EntityTypeId,
    MigrationBundleHash, ProjectionId, ReplicationSourceHoldIdV1, RequestId, ServiceIngressKindV1,
    Timestamp,
};
use sha2::{Digest, Sha256};

use crate::{
    AuditPrincipalV1, BackupIntegrityChecksumV1, ChangelogHistoryPointV3, ChangelogLineageV3,
    ChangelogTransactionSequence, ContractMigrationAdmissionV1, ContractMigrationArtifactFileV1,
    ContractMigrationArtifactsV1, ContractMigrationJournalStepV1,
    ContractMigrationOperationArtifactsV1, ContractMigrationReceiptFailureV1, EntityTarget,
    LeadershipEpochV1, MAX_CONTRACT_MIGRATION_PROJECTIONS_V1, MigrationScanCursor,
    OfflineBackupManifestIdentityV1, StorageValueError,
};

#[path = "online_migration_delta.rs"]
mod delta;
pub use delta::*;

#[path = "online_migration_cutover.rs"]
mod cutover;
pub use cutover::*;

const JOURNAL_V2_MAGIC: [u8; 8] = *b"RDBMGJV2";
const JOURNAL_V2_FORMAT_VERSION: u16 = 1;
const MAX_JOURNAL_V2_BYTES: usize = 512 * 1_024;

const ONLINE_RECEIPT_V1_MAGIC: [u8; 8] = *b"RDBOMRV1";
/// Format 1 receipts are read only when terminal (ADR-0380 decision 19,
/// ADR-0399); every receipt this binary writes is format 2.
const ONLINE_RECEIPT_V1_FORMAT_VERSION: u16 = 1;
const ONLINE_RECEIPT_V2_FORMAT_VERSION: u16 = 2;
const MAX_ONLINE_RECEIPT_V1_BYTES: usize = 64 * 1_024;
const MAX_FINDING_CODE_BYTES: usize = 64;

/// Four-phase online migration lifecycle plus operator pause and terminal outcomes (`ADR-0352`).
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum OnlineMigrationPhaseV1 {
    /// Pinning `ReplicationSourceHoldIdV1` at `anchor_seq` and streaming MVCC `checkpoint_root`.
    Snapshotting,
    /// Executing bounded 256-row scan / 64-mutation backfill batches on the private stage.
    Backfilling,
    /// Operator-paused between bounded batches while retaining the V3 source hold.
    Paused,
    /// Iteratively replaying committed `ChangelogFrameV3` deltas `(stage_seq .. live_seq]`.
    CatchingUp,
    /// Draining behind `CutoverHoldGate`, replaying final delta, and swapping generation.
    CuttingOver,
    /// Online migration completed and `v2` generation is serving.
    Complete,
    /// Failed closed with zero disruption to live `v1` state.
    FailedClosed,
    /// Operator-aborted cleanly with zero disruption to live `v1` state.
    Aborted,
    /// A composed cutover is proposed to the followers and not yet held
    /// (`ADR-0380` decision 7). Stored only by receipt format 2.
    Proposed,
    /// The proposed cutover is held and the primary is activating it
    /// (`ADR-0380` decision 10). Stored only by receipt format 2.
    Activating,
}

impl OnlineMigrationPhaseV1 {
    /// Returns whether the migration operation has reached a terminal outcome.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::FailedClosed | Self::Aborted)
    }

    const fn to_tag(self) -> u8 {
        match self {
            Self::Snapshotting => 1,
            Self::Backfilling => 2,
            Self::Paused => 3,
            Self::CatchingUp => 4,
            Self::CuttingOver => 5,
            Self::Complete => 6,
            Self::FailedClosed => 7,
            Self::Aborted => 8,
            Self::Proposed => 9,
            Self::Activating => 10,
        }
    }

    const fn from_tag(tag: u8) -> Result<Self, StorageValueError> {
        match tag {
            1 => Ok(Self::Snapshotting),
            2 => Ok(Self::Backfilling),
            3 => Ok(Self::Paused),
            4 => Ok(Self::CatchingUp),
            5 => Ok(Self::CuttingOver),
            6 => Ok(Self::Complete),
            7 => Ok(Self::FailedClosed),
            8 => Ok(Self::Aborted),
            9 => Ok(Self::Proposed),
            10 => Ok(Self::Activating),
            _ => Err(StorageValueError::InvalidShape),
        }
    }
}

/// Why the last proposed cutover attempt was withdrawn (`ADR-0380`
/// decisions 5, 12, 13 and 16). Stored only by receipt format 2.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OnlineMigrationWithdrawalReasonV1 {
    /// The proposal was not held by its deadline.
    Deadline,
    /// A follower refused to prepare the composed cutover.
    PrepareRefused,
    /// An operator paused the migration while it was proposed.
    Paused,
    /// An operator aborted the migration while it was proposed.
    Aborted,
    /// A membership command needed the proposal withdrawn.
    MembershipChange,
    /// The primary restarted, or shut down gracefully, while proposed.
    Restart,
    /// The predecessor committed a transaction after `P` that the proposal
    /// did not hold, so `C` no longer extends its tail (`ADR-0380` decision
    /// 1). Never recorded as a membership change.
    Superseded,
}

impl OnlineMigrationWithdrawalReasonV1 {
    const fn to_tag(self) -> u8 {
        match self {
            Self::Deadline => 1,
            Self::PrepareRefused => 2,
            Self::Paused => 3,
            Self::Aborted => 4,
            Self::MembershipChange => 5,
            Self::Restart => 6,
            Self::Superseded => 7,
        }
    }

    const fn from_tag(tag: u8) -> Result<Self, StorageValueError> {
        match tag {
            1 => Ok(Self::Deadline),
            2 => Ok(Self::PrepareRefused),
            3 => Ok(Self::Paused),
            4 => Ok(Self::Aborted),
            5 => Ok(Self::MembershipChange),
            6 => Ok(Self::Restart),
            7 => Ok(Self::Superseded),
            _ => Err(StorageValueError::InvalidShape),
        }
    }
}

/// Incremental structural and semantic stage witness maintained across bounded batches
/// so cutover requires zero `O(DB)` full-database scans (`ADR-0352`, `MIG-021`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IncrementalMigrationWitnessV1 {
    anchor_v3_point: Option<ChangelogHistoryPointV3>,
    stage_v3_point: Option<ChangelogHistoryPointV3>,
    live_entity_count: u64,
    secondary_index_count: u64,
    retired_entity_count: u64,
    mutation_accumulator_hash: [u8; 32],
    locator_snapshot_sha256: Option<[u8; 32]>,
}

impl IncrementalMigrationWitnessV1 {
    /// Initializes the witness at the cloned stage's `anchor_seq` table cardinalities.
    #[must_use]
    pub fn initial(
        anchor_v3_point: Option<ChangelogHistoryPointV3>,
        live_entity_count: u64,
        secondary_index_count: u64,
        retired_entity_count: u64,
    ) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"riffdb-incremental-migration-witness-v1");
        match anchor_v3_point {
            None => digest.update([0_u8]),
            Some(point) => {
                digest.update([1_u8]);
                digest.update(point.sequence().get().to_be_bytes());
                digest.update(point.history_hash());
            }
        }
        digest.update(live_entity_count.to_be_bytes());
        digest.update(secondary_index_count.to_be_bytes());
        digest.update(retired_entity_count.to_be_bytes());
        Self {
            anchor_v3_point,
            stage_v3_point: anchor_v3_point,
            live_entity_count,
            secondary_index_count,
            retired_entity_count,
            mutation_accumulator_hash: digest.finalize().into(),
            locator_snapshot_sha256: None,
        }
    }

    /// Reconstructs a stored witness from canonical decoded components.
    #[must_use]
    pub const fn from_stored_parts(
        anchor_v3_point: Option<ChangelogHistoryPointV3>,
        stage_v3_point: Option<ChangelogHistoryPointV3>,
        live_entity_count: u64,
        secondary_index_count: u64,
        retired_entity_count: u64,
        mutation_accumulator_hash: [u8; 32],
        locator_snapshot_sha256: Option<[u8; 32]>,
    ) -> Self {
        Self {
            anchor_v3_point,
            stage_v3_point,
            live_entity_count,
            secondary_index_count,
            retired_entity_count,
            mutation_accumulator_hash,
            locator_snapshot_sha256,
        }
    }

    /// Returns a successor witness updated for one committed backfill or delta batch.
    #[must_use]
    pub fn advance_counts_and_digest(
        self,
        live_entity_count: u64,
        secondary_index_count: u64,
        retired_entity_count: u64,
        batch_digest: [u8; 32],
    ) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"riffdb-incremental-migration-witness-step-v1");
        digest.update(self.mutation_accumulator_hash);
        digest.update(live_entity_count.to_be_bytes());
        digest.update(secondary_index_count.to_be_bytes());
        digest.update(retired_entity_count.to_be_bytes());
        digest.update(batch_digest);
        Self {
            anchor_v3_point: self.anchor_v3_point,
            stage_v3_point: self.stage_v3_point,
            live_entity_count,
            secondary_index_count,
            retired_entity_count,
            mutation_accumulator_hash: digest.finalize().into(),
            locator_snapshot_sha256: None,
        }
    }

    /// Returns a copy with an advanced stage `Changelog V3` delta replay position.
    #[must_use]
    pub const fn with_stage_v3_point(mut self, point: ChangelogHistoryPointV3) -> Self {
        self.stage_v3_point = Some(point);
        self
    }

    /// Returns a copy with the retired locator-snapshot digest slot set. Since
    /// ADR-0420 no sidecar exists and writers record `None`.
    #[must_use]
    pub const fn with_locator_snapshot_sha256(mut self, sha256: Option<[u8; 32]>) -> Self {
        self.locator_snapshot_sha256 = sha256;
        self
    }

    /// Returns the pinned `anchor_seq` V3 point, if V3 roots are active.
    #[must_use]
    pub const fn anchor_v3_point(self) -> Option<ChangelogHistoryPointV3> {
        self.anchor_v3_point
    }

    /// Returns the stage's current replayed V3 point.
    #[must_use]
    pub const fn stage_v3_point(self) -> Option<ChangelogHistoryPointV3> {
        self.stage_v3_point
    }

    /// Returns the exact expected `ENTITIES` row cardinality.
    #[must_use]
    pub const fn live_entity_count(self) -> u64 {
        self.live_entity_count
    }

    /// Returns the exact expected `SECONDARY_INDEXES` row cardinality.
    #[must_use]
    pub const fn secondary_index_count(self) -> u64 {
        self.secondary_index_count
    }

    /// Returns the exact expected `RETIRED_ENTITIES` row cardinality.
    #[must_use]
    pub const fn retired_entity_count(self) -> u64 {
        self.retired_entity_count
    }

    /// Returns the rolling SHA-256 mutation accumulator across all committed stage batches.
    #[must_use]
    pub const fn mutation_accumulator_hash(self) -> [u8; 32] {
        self.mutation_accumulator_hash
    }

    /// Returns the retired locator-snapshot digest slot, `None` since ADR-0420
    /// removed the sidecar; the field remains in the versioned encoding.
    #[must_use]
    pub const fn locator_snapshot_sha256(self) -> Option<[u8; 32]> {
        self.locator_snapshot_sha256
    }
}

/// Parameters constructing a `StoredContractMigrationJournalV2`.
pub struct StoredContractMigrationJournalV2Parts {
    /// Permanent database identity.
    pub database_id: DatabaseId,
    /// Caller-stable migration operation identity.
    pub operation_id: ContractMigrationOperationId,
    /// Canonical semantic migration input hash.
    pub input_hash: ContractMigrationInputHash,
    /// Parent, candidate, and migration bundle hashes.
    pub artifacts: ContractMigrationArtifactsV1,
    /// Current online migration phase.
    pub online_phase: OnlineMigrationPhaseV1,
    /// Inner coordinator step.
    pub step: ContractMigrationJournalStepV1,
    /// Optional V3 retention hold identity.
    pub source_hold_id: Option<ReplicationSourceHoldIdV1>,
    /// Exclusive ordered entity scan cursor.
    pub cursor: MigrationScanCursor,
    /// Cumulative checked rows.
    pub checked_rows: u64,
    /// Cumulative mutated/retired rows.
    pub changed_rows: u64,
    /// Committed backfill batch count.
    pub batch_count: u64,
    /// Committed delta catch-up frames applied (`WP-939`).
    pub delta_commits_applied: u64,
    /// Frozen or current stage application frontier.
    pub frozen_application_frontier: Option<CommitSequence>,
    /// Canonical sorted projection IDs rebuilt for the successor.
    pub required_projections: Vec<ProjectionId>,
    /// Incremental structural and semantic witness.
    pub witness: IncrementalMigrationWitnessV1,
    /// Chained predecessor journal hash.
    pub previous_hash: Option<ContractMigrationJournalHash>,
}

/// Stage-local durable journal committed atomically with stage mutations without
/// advancing primary or stage `Changelog V3` sequences (`ADR-0352`, `MIG-021`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredContractMigrationJournalV2 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    input_hash: ContractMigrationInputHash,
    artifacts: ContractMigrationArtifactsV1,
    online_phase: OnlineMigrationPhaseV1,
    step: ContractMigrationJournalStepV1,
    source_hold_id: Option<ReplicationSourceHoldIdV1>,
    cursor: MigrationScanCursor,
    checked_rows: u64,
    changed_rows: u64,
    batch_count: u64,
    delta_commits_applied: u64,
    frozen_application_frontier: Option<CommitSequence>,
    required_projections: Vec<ProjectionId>,
    witness: IncrementalMigrationWitnessV1,
    previous_hash: Option<ContractMigrationJournalHash>,
    journal_hash: ContractMigrationJournalHash,
}

impl StoredContractMigrationJournalV2 {
    /// Constructs a validated V2 stage journal and computes its chained SHA-256 hash.
    pub fn new(parts: StoredContractMigrationJournalV2Parts) -> Result<Self, StorageValueError> {
        let mut journal = Self {
            database_id: parts.database_id,
            operation_id: parts.operation_id,
            input_hash: parts.input_hash,
            artifacts: parts.artifacts,
            online_phase: parts.online_phase,
            step: parts.step,
            source_hold_id: parts.source_hold_id,
            cursor: parts.cursor,
            checked_rows: parts.checked_rows,
            changed_rows: parts.changed_rows,
            batch_count: parts.batch_count,
            delta_commits_applied: parts.delta_commits_applied,
            frozen_application_frontier: parts.frozen_application_frontier,
            required_projections: parts.required_projections,
            witness: parts.witness,
            previous_hash: parts.previous_hash,
            journal_hash: ContractMigrationJournalHash::from_bytes([0; 32]),
        };
        journal.validate_shape()?;
        journal.journal_hash = journal.computed_hash()?;
        Ok(journal)
    }

    fn validate_shape(&self) -> Result<(), StorageValueError> {
        if self.changed_rows > self.checked_rows
            || self.required_projections.len() > MAX_CONTRACT_MIGRATION_PROJECTIONS_V1
            || self
                .required_projections
                .windows(2)
                .any(|ids| ids[0] >= ids[1])
            || (self.checked_rows == 0 && self.cursor.exclusive_lower_bound().is_some())
            || (self.checked_rows != 0 && self.cursor.exclusive_lower_bound().is_none())
        {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(())
    }

    /// Recomputes the domain-separated SHA-256 journal hash.
    pub fn computed_hash(&self) -> Result<ContractMigrationJournalHash, StorageValueError> {
        let mut payload = Vec::with_capacity(512);
        self.encode_body_without_hash(&mut payload)?;
        let digest: [u8; 32] = Sha256::digest(&payload).into();
        Ok(ContractMigrationJournalHash::from_bytes(digest))
    }

    /// Encodes the V2 stage journal with `RDBMGJV2` magic, chained SHA-256 hash, and trailing `CRC32C`.
    pub fn encode_canonical(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = Vec::with_capacity(512);
        out.extend_from_slice(&JOURNAL_V2_MAGIC);
        out.extend_from_slice(&JOURNAL_V2_FORMAT_VERSION.to_be_bytes());
        self.encode_body_without_hash(&mut out)?;
        out.extend_from_slice(self.journal_hash.as_bytes());
        if out.len() + 4 > MAX_JOURNAL_V2_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    /// Decodes and verifies a canonical V2 stage journal (`CRC32C`, shape, and chained SHA-256).
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, StorageValueError> {
        if bytes.len() < 8 + 2 + 32 + 4 || bytes.len() > MAX_JOURNAL_V2_BYTES {
            return Err(StorageValueError::InvalidShape);
        }
        let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
        let expected_crc =
            u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        if crc32c(body) != expected_crc {
            return Err(StorageValueError::IdentityMismatch);
        }
        let mut reader = ByteReader::new(body);
        if reader.read_fixed::<8>()? != JOURNAL_V2_MAGIC {
            return Err(StorageValueError::InvalidShape);
        }
        if reader.read_u16()? != JOURNAL_V2_FORMAT_VERSION {
            return Err(StorageValueError::InvalidShape);
        }
        let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let operation_id = ContractMigrationOperationId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let input_hash = ContractMigrationInputHash::from_bytes(reader.read_fixed::<32>()?);
        let artifacts = ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
            ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
            MigrationBundleHash::from_bytes(reader.read_fixed::<32>()?),
        );
        let online_phase = OnlineMigrationPhaseV1::from_tag(reader.read_u8()?)?;
        let step = decode_step(reader.read_u8()?)?;
        let source_hold_id = match reader.read_u8()? {
            0 => None,
            1 => Some(
                ReplicationSourceHoldIdV1::new(reader.read_fixed::<16>()?)
                    .ok_or(StorageValueError::InvalidShape)?,
            ),
            _ => return Err(StorageValueError::InvalidShape),
        };
        let cursor = match reader.read_u8()? {
            0 => MigrationScanCursor::start(),
            1 => {
                let entity_type_id =
                    EntityTypeId::new(reader.read_u32()?).ok_or(StorageValueError::InvalidShape)?;
                let key_bytes = reader.read_vec(4_096)?;
                let key = EntityKey::from_bytes(key_bytes)
                    .map_err(|_| StorageValueError::InvalidShape)?;
                MigrationScanCursor::after(EntityTarget::new(entity_type_id, key)?)
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        let checked_rows = reader.read_u64()?;
        let changed_rows = reader.read_u64()?;
        let batch_count = reader.read_u64()?;
        let delta_commits_applied = reader.read_u64()?;
        let frozen_application_frontier = match reader.read_u8()? {
            0 => None,
            1 => Some(
                CommitSequence::new(reader.read_u64()?).ok_or(StorageValueError::InvalidShape)?,
            ),
            _ => return Err(StorageValueError::InvalidShape),
        };
        let proj_len =
            usize::try_from(reader.read_u32()?).map_err(|_| StorageValueError::LimitExceeded)?;
        if proj_len > MAX_CONTRACT_MIGRATION_PROJECTIONS_V1 {
            return Err(StorageValueError::LimitExceeded);
        }
        let mut required_projections = Vec::with_capacity(proj_len);
        for _ in 0..proj_len {
            required_projections.push(
                ProjectionId::new(reader.read_u32()?).ok_or(StorageValueError::InvalidShape)?,
            );
        }
        let anchor_v3_point = reader.read_opt_v3_point()?;
        let stage_v3_point = reader.read_opt_v3_point()?;
        let live_entity_count = reader.read_u64()?;
        let secondary_index_count = reader.read_u64()?;
        let retired_entity_count = reader.read_u64()?;
        let mutation_accumulator_hash = reader.read_fixed::<32>()?;
        let locator_snapshot_sha256 = reader.read_opt_hash32()?;
        let witness = IncrementalMigrationWitnessV1::from_stored_parts(
            anchor_v3_point,
            stage_v3_point,
            live_entity_count,
            secondary_index_count,
            retired_entity_count,
            mutation_accumulator_hash,
            locator_snapshot_sha256,
        );
        let previous_hash = reader
            .read_opt_hash32()?
            .map(ContractMigrationJournalHash::from_bytes);
        let journal_hash = ContractMigrationJournalHash::from_bytes(reader.read_fixed::<32>()?);
        reader.finish()?;

        let decoded = Self {
            database_id,
            operation_id,
            input_hash,
            artifacts,
            online_phase,
            step,
            source_hold_id,
            cursor,
            checked_rows,
            changed_rows,
            batch_count,
            delta_commits_applied,
            frozen_application_frontier,
            required_projections,
            witness,
            previous_hash,
            journal_hash,
        };
        decoded.validate_shape()?;
        if decoded.computed_hash()? != journal_hash {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(decoded)
    }

    fn encode_body_without_hash(&self, out: &mut Vec<u8>) -> Result<(), StorageValueError> {
        out.extend_from_slice(self.database_id.as_bytes());
        out.extend_from_slice(self.operation_id.as_bytes());
        out.extend_from_slice(self.input_hash.as_bytes());
        out.extend_from_slice(self.artifacts.parent().as_bytes());
        out.extend_from_slice(self.artifacts.candidate().as_bytes());
        out.extend_from_slice(self.artifacts.migration().as_bytes());
        out.push(self.online_phase.to_tag());
        out.push(encode_step(self.step));
        match self.source_hold_id {
            None => out.push(0),
            Some(hold_id) => {
                out.push(1);
                out.extend_from_slice(hold_id.as_bytes());
            }
        }
        match self.cursor.exclusive_lower_bound() {
            None => out.push(0),
            Some(target) => {
                out.push(1);
                out.extend_from_slice(&target.entity_type_id().get().to_be_bytes());
                write_bytes(out, target.key().as_bytes())?;
            }
        }
        out.extend_from_slice(&self.checked_rows.to_be_bytes());
        out.extend_from_slice(&self.changed_rows.to_be_bytes());
        out.extend_from_slice(&self.batch_count.to_be_bytes());
        out.extend_from_slice(&self.delta_commits_applied.to_be_bytes());
        match self.frozen_application_frontier {
            None => out.push(0),
            Some(frontier) => {
                out.push(1);
                out.extend_from_slice(&frontier.get().to_be_bytes());
            }
        }
        let proj_len = u32::try_from(self.required_projections.len())
            .map_err(|_| StorageValueError::LimitExceeded)?;
        out.extend_from_slice(&proj_len.to_be_bytes());
        for projection in &self.required_projections {
            out.extend_from_slice(&projection.get().to_be_bytes());
        }
        write_opt_v3_point(out, self.witness.anchor_v3_point);
        write_opt_v3_point(out, self.witness.stage_v3_point);
        out.extend_from_slice(&self.witness.live_entity_count.to_be_bytes());
        out.extend_from_slice(&self.witness.secondary_index_count.to_be_bytes());
        out.extend_from_slice(&self.witness.retired_entity_count.to_be_bytes());
        out.extend_from_slice(&self.witness.mutation_accumulator_hash);
        write_opt_hash32(out, self.witness.locator_snapshot_sha256);
        write_opt_hash32(out, self.previous_hash.map(|hash| *hash.as_bytes()));
        Ok(())
    }

    /// Returns the permanent database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the operation identity.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the semantic input hash.
    #[must_use]
    pub const fn input_hash(&self) -> ContractMigrationInputHash {
        self.input_hash
    }
    /// Returns the artifact triple.
    #[must_use]
    pub const fn artifacts(&self) -> ContractMigrationArtifactsV1 {
        self.artifacts
    }
    /// Returns the current online phase.
    #[must_use]
    pub const fn online_phase(&self) -> OnlineMigrationPhaseV1 {
        self.online_phase
    }
    /// Returns the current coordinator step.
    #[must_use]
    pub const fn step(&self) -> ContractMigrationJournalStepV1 {
        self.step
    }
    /// Returns the optional V3 source hold identity.
    #[must_use]
    pub const fn source_hold_id(&self) -> Option<ReplicationSourceHoldIdV1> {
        self.source_hold_id
    }
    /// Borrows the exclusive ordered scan cursor.
    #[must_use]
    pub const fn cursor(&self) -> &MigrationScanCursor {
        &self.cursor
    }
    /// Returns cumulative checked rows.
    #[must_use]
    pub const fn checked_rows(&self) -> u64 {
        self.checked_rows
    }
    /// Returns cumulative mutated/retired rows.
    #[must_use]
    pub const fn changed_rows(&self) -> u64 {
        self.changed_rows
    }
    /// Returns committed backfill batch count.
    #[must_use]
    pub const fn batch_count(&self) -> u64 {
        self.batch_count
    }
    /// Returns cumulative replayed delta commits (`WP-939`).
    #[must_use]
    pub const fn delta_commits_applied(&self) -> u64 {
        self.delta_commits_applied
    }
    /// Returns the stage's application frontier.
    #[must_use]
    pub const fn frozen_application_frontier(&self) -> Option<CommitSequence> {
        self.frozen_application_frontier
    }
    /// Borrows required successor projection IDs.
    #[must_use]
    pub fn required_projections(&self) -> &[ProjectionId] {
        &self.required_projections
    }
    /// Returns the incremental structural/semantic witness.
    #[must_use]
    pub const fn witness(&self) -> IncrementalMigrationWitnessV1 {
        self.witness
    }
    /// Returns the preceding journal hash, if any.
    #[must_use]
    pub const fn previous_hash(&self) -> Option<ContractMigrationJournalHash> {
        self.previous_hash
    }
    /// Returns this journal's chained SHA-256 hash.
    #[must_use]
    pub const fn journal_hash(&self) -> ContractMigrationJournalHash {
        self.journal_hash
    }
}

/// External crash-resumable operation receipt persisted under `.maintenance/online_migrations/` (`ADR-0352`).
///
/// Receipt format 2 (`ADR-0380` decision 18) adds the proposal phases, the
/// count of proposal attempts and the last withdrawal reason. A format 1
/// receipt decodes only when terminal and re-encodes byte for byte; equality
/// ignores the stored format.
#[derive(Clone, Debug)]
pub struct OnlineContractMigrationReceiptV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    input_hash: ContractMigrationInputHash,
    artifacts: ContractMigrationArtifactsV1,
    operation_artifacts: ContractMigrationOperationArtifactsV1,
    admission: ContractMigrationAdmissionV1,
    source_hold_id: ReplicationSourceHoldIdV1,
    anchor_lineage: Option<ChangelogLineageV3>,
    anchor_v3_point: Option<ChangelogHistoryPointV3>,
    backup_name: Option<BackupNameV1>,
    backup_manifest: Option<OfflineBackupManifestIdentityV1>,
    stage_identity: Option<[u8; 32]>,
    phase: OnlineMigrationPhaseV1,
    checked_rows: u64,
    changed_rows: u64,
    delta_commits_applied: u64,
    lag_commits: u64,
    catch_up_lagging: bool,
    failure: Option<ContractMigrationReceiptFailureV1>,
    failure_finding_code: Option<String>,
    cutover_administration_sequence: Option<AdministrationSequence>,
    proposal_attempts: u64,
    last_withdrawal: Option<OnlineMigrationWithdrawalReasonV1>,
    format_version: u16,
}

impl PartialEq for OnlineContractMigrationReceiptV1 {
    fn eq(&self, other: &Self) -> bool {
        self.database_id == other.database_id
            && self.operation_id == other.operation_id
            && self.input_hash == other.input_hash
            && self.artifacts == other.artifacts
            && self.operation_artifacts == other.operation_artifacts
            && self.admission == other.admission
            && self.source_hold_id == other.source_hold_id
            && self.anchor_lineage == other.anchor_lineage
            && self.anchor_v3_point == other.anchor_v3_point
            && self.backup_name == other.backup_name
            && self.backup_manifest == other.backup_manifest
            && self.stage_identity == other.stage_identity
            && self.phase == other.phase
            && self.checked_rows == other.checked_rows
            && self.changed_rows == other.changed_rows
            && self.delta_commits_applied == other.delta_commits_applied
            && self.lag_commits == other.lag_commits
            && self.catch_up_lagging == other.catch_up_lagging
            && self.failure == other.failure
            && self.failure_finding_code == other.failure_finding_code
            && self.cutover_administration_sequence == other.cutover_administration_sequence
            && self.proposal_attempts == other.proposal_attempts
            && self.last_withdrawal == other.last_withdrawal
    }
}

impl Eq for OnlineContractMigrationReceiptV1 {}

impl OnlineContractMigrationReceiptV1 {
    /// Deterministic `ReplicationSourceHoldIdV1` derived from `operation_id`.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "forcing byte 0 nonzero when the 16-byte SHA-256 prefix is all zeros guarantees a valid ReplicationSourceHoldIdV1"
    )]
    pub fn derive_source_hold_id(
        operation_id: ContractMigrationOperationId,
    ) -> ReplicationSourceHoldIdV1 {
        let mut digest = Sha256::new();
        digest.update(b"riffdb-online-migration-source-hold-v1");
        digest.update(operation_id.as_bytes());
        let hash: [u8; 32] = digest.finalize().into();
        let mut bytes = [0_u8; 16];
        bytes.copy_from_slice(&hash[..16]);
        if bytes == [0_u8; 16] {
            bytes[0] = 1;
        }
        ReplicationSourceHoldIdV1::new(bytes).expect("nonzero hold id")
    }

    /// Constructs a newly accepted online migration receipt in `Snapshotting`.
    #[must_use]
    pub fn accept(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        input_hash: ContractMigrationInputHash,
        artifacts: ContractMigrationArtifactsV1,
        operation_artifacts: ContractMigrationOperationArtifactsV1,
        admission: ContractMigrationAdmissionV1,
    ) -> Self {
        let source_hold_id = Self::derive_source_hold_id(operation_id);
        Self {
            database_id,
            operation_id,
            input_hash,
            artifacts,
            operation_artifacts,
            admission,
            source_hold_id,
            anchor_lineage: None,
            anchor_v3_point: None,
            backup_name: None,
            backup_manifest: None,
            stage_identity: None,
            phase: OnlineMigrationPhaseV1::Snapshotting,
            checked_rows: 0,
            changed_rows: 0,
            delta_commits_applied: 0,
            lag_commits: 0,
            catch_up_lagging: false,
            failure: None,
            failure_finding_code: None,
            cutover_administration_sequence: None,
            proposal_attempts: 0,
            last_withdrawal: None,
            format_version: ONLINE_RECEIPT_V2_FORMAT_VERSION,
        }
    }

    /// Records the pinned V3 anchor lineage and point during `Snapshotting`.
    pub fn with_pinned_anchor(
        mut self,
        lineage: Option<ChangelogLineageV3>,
        point: Option<ChangelogHistoryPointV3>,
    ) -> Result<Self, StorageValueError> {
        if self.phase != OnlineMigrationPhaseV1::Snapshotting
            || lineage.is_some() != point.is_some()
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.anchor_lineage = lineage;
        self.anchor_v3_point = point;
        Ok(self)
    }

    /// Records the immutable `pre-migration-<operation-id>` backup manifest during `Snapshotting`.
    pub fn with_backup(
        mut self,
        backup_name: BackupNameV1,
        backup_manifest: OfflineBackupManifestIdentityV1,
    ) -> Result<Self, StorageValueError> {
        if self.phase != OnlineMigrationPhaseV1::Snapshotting
            || backup_manifest.database_id() != self.database_id
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.backup_name = Some(backup_name);
        self.backup_manifest = Some(backup_manifest);
        Ok(self)
    }

    /// Transitions from `Snapshotting` to `Backfilling` once the sibling stage is initialized.
    pub fn begin_backfilling(
        mut self,
        stage_identity: [u8; 32],
    ) -> Result<Self, StorageValueError> {
        if self.phase != OnlineMigrationPhaseV1::Snapshotting
            || self.backup_name.is_none()
            || self.backup_manifest.is_none()
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.stage_identity = Some(stage_identity);
        self.phase = OnlineMigrationPhaseV1::Backfilling;
        Ok(self)
    }

    /// Transitions an active online migration to `Paused`, `Snapshotting`, `Backfilling`, `CatchingUp`, or `CuttingOver`.
    pub fn transition_phase(
        mut self,
        next: OnlineMigrationPhaseV1,
    ) -> Result<Self, StorageValueError> {
        let valid = matches!(
            (self.phase, next),
            (
                OnlineMigrationPhaseV1::Snapshotting
                    | OnlineMigrationPhaseV1::Backfilling
                    | OnlineMigrationPhaseV1::CatchingUp,
                OnlineMigrationPhaseV1::Paused
            ) | (
                OnlineMigrationPhaseV1::Paused,
                OnlineMigrationPhaseV1::Snapshotting
                    | OnlineMigrationPhaseV1::Backfilling
                    | OnlineMigrationPhaseV1::CatchingUp
            ) | (
                OnlineMigrationPhaseV1::Backfilling,
                OnlineMigrationPhaseV1::CatchingUp
            ) | (
                OnlineMigrationPhaseV1::CatchingUp,
                OnlineMigrationPhaseV1::CuttingOver
            )
        );
        if !valid {
            return Err(StorageValueError::InvalidShape);
        }
        if matches!(
            next,
            OnlineMigrationPhaseV1::Backfilling
                | OnlineMigrationPhaseV1::CatchingUp
                | OnlineMigrationPhaseV1::CuttingOver
        ) && self.stage_identity.is_none()
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.phase = next;
        Ok(self)
    }

    /// Updates live `Backfilling` row telemetry (`ADR-0352` Decision 3, `MIG-024`).
    pub fn with_backfill_progress(
        mut self,
        checked_rows: u64,
        changed_rows: u64,
    ) -> Result<Self, StorageValueError> {
        if self.phase.is_terminal()
            || checked_rows < self.checked_rows
            || changed_rows < self.changed_rows
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.checked_rows = checked_rows;
        self.changed_rows = changed_rows;
        Ok(self)
    }

    /// Updates live `CatchingUp` delta progress and the structured `CatchUpLagging`
    /// warning flag (`ADR-0352` Decision 1.3, `MIG-022`).
    pub fn with_catch_up_progress(
        mut self,
        delta_commits_applied: u64,
        lag_commits: u64,
        catch_up_lagging: bool,
    ) -> Result<Self, StorageValueError> {
        if self.phase.is_terminal() || delta_commits_applied < self.delta_commits_applied {
            return Err(StorageValueError::InvalidShape);
        }
        self.delta_commits_applied = delta_commits_applied;
        self.lag_commits = lag_commits;
        self.catch_up_lagging = catch_up_lagging;
        Ok(self)
    }

    /// Proposes the next cutover attempt from `CatchingUp` or `CuttingOver`
    /// (`ADR-0380` decision 7): the phase becomes `Proposed` and the attempt
    /// count advances by one, so two attempts never share a number.
    pub fn propose(mut self) -> Result<Self, StorageValueError> {
        if !matches!(
            self.phase,
            OnlineMigrationPhaseV1::CatchingUp | OnlineMigrationPhaseV1::CuttingOver
        ) || self.stage_identity.is_none()
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.proposal_attempts = self
            .proposal_attempts
            .checked_add(1)
            .ok_or(StorageValueError::SizeOverflow)?;
        self.phase = OnlineMigrationPhaseV1::Proposed;
        Ok(self)
    }

    /// Withdraws the proposed attempt (`ADR-0380` decision 12): `Proposed`
    /// returns to `CatchingUp`, keeping the attempt count and the stage.
    pub fn withdraw(
        mut self,
        reason: OnlineMigrationWithdrawalReasonV1,
    ) -> Result<Self, StorageValueError> {
        if self.phase != OnlineMigrationPhaseV1::Proposed {
            return Err(StorageValueError::InvalidShape);
        }
        self.phase = OnlineMigrationPhaseV1::CatchingUp;
        self.last_withdrawal = Some(reason);
        Ok(self)
    }

    /// Pauses a `CatchingUp` migration after ten consecutive cutover attempts
    /// ended before activating (`ADR-0380` Amendment 3 item 6), as an
    /// operator's pause does, keeping the stage, with `reason` the last
    /// attempt's cause. An attempt that ended at its deadline before
    /// `Proposed` counts as well, so `Deadline`, and only `Deadline`, may
    /// stand with no attempt ever proposed.
    pub fn pause_after_ended_attempts(
        mut self,
        reason: OnlineMigrationWithdrawalReasonV1,
    ) -> Result<Self, StorageValueError> {
        if self.phase != OnlineMigrationPhaseV1::CatchingUp
            || (self.proposal_attempts == 0
                && reason != OnlineMigrationWithdrawalReasonV1::Deadline)
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.phase = OnlineMigrationPhaseV1::Paused;
        self.last_withdrawal = Some(reason);
        Ok(self)
    }

    /// Moves a held proposal to `Activating` (`ADR-0380` decision 10). Only a
    /// `Proposed` receipt activates, and nothing withdraws after this.
    pub fn activate(mut self) -> Result<Self, StorageValueError> {
        if self.phase != OnlineMigrationPhaseV1::Proposed {
            return Err(StorageValueError::InvalidShape);
        }
        self.phase = OnlineMigrationPhaseV1::Activating;
        Ok(self)
    }

    /// Marks the migration terminal `Complete` with its assigned `AdministrationSequence`.
    ///
    /// A `Proposed` receipt never completes: its cutover is not held.
    pub fn mark_complete(
        mut self,
        sequence: AdministrationSequence,
    ) -> Result<Self, StorageValueError> {
        if self.phase.is_terminal() || self.phase == OnlineMigrationPhaseV1::Proposed {
            return Err(StorageValueError::InvalidShape);
        }
        self.phase = OnlineMigrationPhaseV1::Complete;
        self.lag_commits = 0;
        self.catch_up_lagging = false;
        self.cutover_administration_sequence = Some(sequence);
        Ok(self)
    }

    /// Marks the migration terminal `FailedClosed` with redacted value-free failure classification.
    pub fn mark_failed_closed(
        mut self,
        failure: ContractMigrationReceiptFailureV1,
        finding_code: Option<&str>,
    ) -> Result<Self, StorageValueError> {
        // An operator abort is the `Aborted` phase, never a stored class
        // (ADR-0388).
        if self.phase.is_terminal()
            || self.is_proposing()
            || failure == ContractMigrationReceiptFailureV1::OperatorAborted
        {
            return Err(StorageValueError::InvalidShape);
        }
        let code = match finding_code {
            None => None,
            Some(text) => {
                if text.is_empty()
                    || text.len() > MAX_FINDING_CODE_BYTES
                    || !text
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
                {
                    return Err(StorageValueError::InvalidShape);
                }
                Some(text.to_owned())
            }
        };
        self.phase = OnlineMigrationPhaseV1::FailedClosed;
        self.failure = Some(failure);
        self.failure_finding_code = code;
        Ok(self)
    }

    /// Marks the migration terminal `Aborted` by operator request.
    ///
    /// A `Proposed` receipt is withdrawn first, and an `Activating` one never
    /// aborts (`ADR-0380` decisions 12 and 17).
    pub fn mark_aborted(mut self) -> Result<Self, StorageValueError> {
        if self.phase.is_terminal() || self.is_proposing() {
            return Err(StorageValueError::InvalidShape);
        }
        self.phase = OnlineMigrationPhaseV1::Aborted;
        Ok(self)
    }

    /// Marks the migration terminal `Aborted` by operator request and names
    /// the `pre-migration-<operation-id>` backup the operation published
    /// before its receipt recorded it, such as when the process stopped
    /// between publication and the receipt write (ADR-0388 decision 4).
    ///
    /// The receipt must not already name a backup, and the backup must be
    /// this operation's and this database's.
    pub fn mark_aborted_keeping_published_backup(
        mut self,
        backup_name: BackupNameV1,
        backup_manifest: OfflineBackupManifestIdentityV1,
    ) -> Result<Self, StorageValueError> {
        if self.phase.is_terminal()
            || self.is_proposing()
            || self.backup_name.is_some()
            || self.backup_manifest.is_some()
            || backup_manifest.database_id() != self.database_id
            || backup_name.as_str() != format!("pre-migration-{}", self.operation_id)
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.backup_name = Some(backup_name);
        self.backup_manifest = Some(backup_manifest);
        self.phase = OnlineMigrationPhaseV1::Aborted;
        Ok(self)
    }

    /// Encodes the receipt with `RDBOMRV1` magic and trailing `CRC32C`.
    pub fn encode_canonical(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = Vec::with_capacity(512);
        out.extend_from_slice(&ONLINE_RECEIPT_V1_MAGIC);
        let legacy = self.format_version == ONLINE_RECEIPT_V1_FORMAT_VERSION;
        // A format 1 receipt is terminal and never rewritten; it re-encodes
        // only as it was read and cannot carry format 2 state.
        if legacy
            && (!self.phase.is_terminal()
                || self.proposal_attempts != 0
                || self.last_withdrawal.is_some())
        {
            return Err(StorageValueError::InvalidShape);
        }
        out.extend_from_slice(&self.format_version.to_be_bytes());
        out.extend_from_slice(self.database_id.as_bytes());
        out.extend_from_slice(self.operation_id.as_bytes());
        out.extend_from_slice(self.input_hash.as_bytes());
        out.extend_from_slice(self.artifacts.parent().as_bytes());
        out.extend_from_slice(self.artifacts.candidate().as_bytes());
        out.extend_from_slice(self.artifacts.migration().as_bytes());
        out.extend_from_slice(&self.operation_artifacts.candidate().length().to_be_bytes());
        out.extend_from_slice(&self.operation_artifacts.candidate().sha256());
        out.extend_from_slice(&self.operation_artifacts.migration().length().to_be_bytes());
        out.extend_from_slice(&self.operation_artifacts.migration().sha256());
        write_bytes(
            &mut out,
            self.admission
                .principal()
                .principal_id()
                .as_str()
                .as_bytes(),
        )?;
        out.push(encode_actor_kind(self.admission.principal().actor_kind()));
        out.extend_from_slice(self.admission.principal().capability_id().as_bytes());
        out.extend_from_slice(
            &self
                .admission
                .principal()
                .capability_revision()
                .get()
                .to_be_bytes(),
        );
        match self.admission.approval_id() {
            None => out.push(0),
            Some(approval) => {
                out.push(1);
                write_bytes(&mut out, approval.as_str().as_bytes())?;
            }
        }
        out.extend_from_slice(self.admission.request_id().as_bytes());
        out.extend_from_slice(&self.admission.accepted_at().seconds().to_be_bytes());
        out.extend_from_slice(&self.admission.accepted_at().nanos().to_be_bytes());
        out.push(self.admission.ingress().tag());
        out.extend_from_slice(self.source_hold_id.as_bytes());
        match self.anchor_lineage {
            None => out.push(0),
            Some(lineage) => {
                out.push(1);
                out.extend_from_slice(lineage.database_id().as_bytes());
                out.extend_from_slice(&lineage.history_incarnation().to_be_bytes());
                out.extend_from_slice(&lineage.leadership_epoch().get().to_be_bytes());
                out.extend_from_slice(&lineage.catalog_digest());
            }
        }
        write_opt_v3_point(&mut out, self.anchor_v3_point);
        match &self.backup_name {
            None => out.push(0),
            Some(name) => {
                out.push(1);
                write_bytes(&mut out, name.as_str().as_bytes())?;
            }
        }
        match &self.backup_manifest {
            None => out.push(0),
            Some(manifest) => {
                out.push(1);
                write_bytes(&mut out, manifest.manifest_checksum().as_bytes())?;
                out.extend_from_slice(manifest.database_id().as_bytes());
                match manifest.included_application_frontier() {
                    None => out.push(0),
                    Some(seq) => {
                        out.push(1);
                        out.extend_from_slice(&seq.get().to_be_bytes());
                    }
                }
            }
        }
        write_opt_hash32(&mut out, self.stage_identity);
        out.push(self.phase.to_tag());
        match self.failure {
            None => out.push(0),
            Some(failure) => {
                out.push(1);
                out.push(encode_failure(failure)?);
            }
        }
        match &self.failure_finding_code {
            None => out.push(0),
            Some(code) => {
                out.push(1);
                write_bytes(&mut out, code.as_bytes())?;
            }
        }
        match self.cutover_administration_sequence {
            None => out.push(0),
            Some(seq) => {
                out.push(1);
                out.extend_from_slice(&seq.get().to_be_bytes());
            }
        }
        out.extend_from_slice(&self.checked_rows.to_be_bytes());
        out.extend_from_slice(&self.changed_rows.to_be_bytes());
        out.extend_from_slice(&self.delta_commits_applied.to_be_bytes());
        out.extend_from_slice(&self.lag_commits.to_be_bytes());
        out.push(u8::from(self.catch_up_lagging));
        if !legacy {
            out.extend_from_slice(&self.proposal_attempts.to_be_bytes());
            out.push(
                self.last_withdrawal
                    .map_or(0, OnlineMigrationWithdrawalReasonV1::to_tag),
            );
        }
        if out.len() + 4 > MAX_ONLINE_RECEIPT_V1_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    /// Decodes and validates a canonical `OnlineContractMigrationReceiptV1`.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, StorageValueError> {
        if bytes.len() < 8 + 2 + 16 + 16 + 4 || bytes.len() > MAX_ONLINE_RECEIPT_V1_BYTES {
            return Err(StorageValueError::InvalidShape);
        }
        let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
        let expected_crc =
            u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        if crc32c(body) != expected_crc {
            return Err(StorageValueError::IdentityMismatch);
        }
        let mut reader = ByteReader::new(body);
        if reader.read_fixed::<8>()? != ONLINE_RECEIPT_V1_MAGIC {
            return Err(StorageValueError::InvalidShape);
        }
        let format_version = reader.read_u16()?;
        if format_version != ONLINE_RECEIPT_V1_FORMAT_VERSION
            && format_version != ONLINE_RECEIPT_V2_FORMAT_VERSION
        {
            return Err(StorageValueError::InvalidShape);
        }
        let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let operation_id = ContractMigrationOperationId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let input_hash = ContractMigrationInputHash::from_bytes(reader.read_fixed::<32>()?);
        let artifacts = ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
            ContractBundleHash::from_bytes(reader.read_fixed::<32>()?),
            MigrationBundleHash::from_bytes(reader.read_fixed::<32>()?),
        );
        let cand_len = reader.read_u64()?;
        let cand_sha = reader.read_fixed::<32>()?;
        let mig_len = reader.read_u64()?;
        let mig_sha = reader.read_fixed::<32>()?;
        let operation_artifacts = ContractMigrationOperationArtifactsV1::new(
            ContractMigrationArtifactFileV1::new(cand_len, cand_sha)?,
            ContractMigrationArtifactFileV1::new(mig_len, mig_sha)?,
        );
        let actor_str = String::from_utf8(reader.read_vec(512)?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let actor_id = ActorId::new(actor_str).map_err(|_| StorageValueError::InvalidShape)?;
        let actor_kind = decode_actor_kind(reader.read_u8()?)?;
        let capability_id = CapabilityId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let capability_revision =
            NonZeroU64::new(reader.read_u64()?).ok_or(StorageValueError::InvalidShape)?;
        let principal =
            AuditPrincipalV1::new(actor_id, actor_kind, capability_id, capability_revision);
        let approval_id = match reader.read_u8()? {
            0 => None,
            1 => {
                let text = String::from_utf8(reader.read_vec(512)?)
                    .map_err(|_| StorageValueError::InvalidShape)?;
                Some(ApprovalId::new(text).map_err(|_| StorageValueError::InvalidShape)?)
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        let request_id = RequestId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let accepted_secs = reader.read_i64()?;
        let accepted_nanos = reader.read_u32()?;
        let accepted_at = Timestamp::new(accepted_secs, accepted_nanos)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let ingress = ServiceIngressKindV1::from_tag(reader.read_u8()?)
            .ok_or(StorageValueError::InvalidShape)?;
        let admission = ContractMigrationAdmissionV1::new(
            principal,
            approval_id,
            request_id,
            accepted_at,
            ingress,
        );
        let source_hold_id = ReplicationSourceHoldIdV1::new(reader.read_fixed::<16>()?)
            .ok_or(StorageValueError::InvalidShape)?;
        let anchor_lineage = match reader.read_u8()? {
            0 => None,
            1 => {
                let db = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
                    .map_err(|_| StorageValueError::InvalidShape)?;
                let inc = reader.read_u64()?;
                let epoch = LeadershipEpochV1::new(reader.read_u64()?)
                    .ok_or(StorageValueError::InvalidShape)?;
                let digest = reader.read_fixed::<32>()?;
                Some(
                    ChangelogLineageV3::new_with_catalog(db, inc, epoch, digest)
                        .map_err(|_| StorageValueError::InvalidShape)?,
                )
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        let anchor_v3_point = reader.read_opt_v3_point()?;
        if anchor_lineage.is_some() != anchor_v3_point.is_some() {
            return Err(StorageValueError::InvalidShape);
        }
        let backup_name = match reader.read_u8()? {
            0 => None,
            1 => {
                let text = String::from_utf8(reader.read_vec(256)?)
                    .map_err(|_| StorageValueError::InvalidShape)?;
                Some(BackupNameV1::new(text).map_err(|_| StorageValueError::InvalidShape)?)
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        let backup_manifest = match reader.read_u8()? {
            0 => None,
            1 => {
                let checksum = BackupIntegrityChecksumV1::new(reader.read_vec(128)?)?;
                let db = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
                    .map_err(|_| StorageValueError::InvalidShape)?;
                let frontier = match reader.read_u8()? {
                    0 => None,
                    1 => Some(
                        CommitSequence::new(reader.read_u64()?)
                            .ok_or(StorageValueError::InvalidShape)?,
                    ),
                    _ => return Err(StorageValueError::InvalidShape),
                };
                if db != database_id {
                    return Err(StorageValueError::IdentityMismatch);
                }
                Some(OfflineBackupManifestIdentityV1::new(checksum, db, frontier))
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        let stage_identity = reader.read_opt_hash32()?;
        let phase = OnlineMigrationPhaseV1::from_tag(reader.read_u8()?)?;
        let failure = match reader.read_u8()? {
            0 => None,
            1 => Some(decode_failure(reader.read_u8()?)?),
            _ => return Err(StorageValueError::InvalidShape),
        };
        let failure_finding_code = match reader.read_u8()? {
            0 => None,
            1 => {
                let text = String::from_utf8(reader.read_vec(MAX_FINDING_CODE_BYTES)?)
                    .map_err(|_| StorageValueError::InvalidShape)?;
                if text.is_empty()
                    || !text
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
                {
                    return Err(StorageValueError::InvalidShape);
                }
                Some(text)
            }
            _ => return Err(StorageValueError::InvalidShape),
        };
        let cutover_administration_sequence = match reader.read_u8()? {
            0 => None,
            1 => Some(
                AdministrationSequence::new(reader.read_u64()?)
                    .ok_or(StorageValueError::InvalidShape)?,
            ),
            _ => return Err(StorageValueError::InvalidShape),
        };
        let checked_rows = reader.read_u64()?;
        let changed_rows = reader.read_u64()?;
        let delta_commits_applied = reader.read_u64()?;
        let lag_commits = reader.read_u64()?;
        let catch_up_lagging = match reader.read_u8()? {
            0 => false,
            1 => true,
            _ => return Err(StorageValueError::InvalidShape),
        };
        let (proposal_attempts, last_withdrawal) =
            if format_version == ONLINE_RECEIPT_V2_FORMAT_VERSION {
                let attempts = reader.read_u64()?;
                let withdrawal = match reader.read_u8()? {
                    0 => None,
                    tag => Some(OnlineMigrationWithdrawalReasonV1::from_tag(tag)?),
                };
                (attempts, withdrawal)
            } else {
                // ADR-0380 decision 19 with ADR-0399: an earlier build's
                // receipt is read only when terminal; an in-flight one, or
                // one naming a proposal phase, is refused.
                if !phase.is_terminal() {
                    return Err(StorageValueError::InvalidShape);
                }
                (0, None)
            };
        reader.finish()?;
        if matches!(
            phase,
            OnlineMigrationPhaseV1::Backfilling
                | OnlineMigrationPhaseV1::CatchingUp
                | OnlineMigrationPhaseV1::CuttingOver
                | OnlineMigrationPhaseV1::Proposed
                | OnlineMigrationPhaseV1::Activating
        ) && stage_identity.is_none()
        {
            return Err(StorageValueError::InvalidShape);
        }
        if matches!(
            phase,
            OnlineMigrationPhaseV1::Proposed | OnlineMigrationPhaseV1::Activating
        ) && proposal_attempts == 0
        {
            return Err(StorageValueError::InvalidShape);
        }
        // A cause may stand with no attempt proposed only when it is the
        // hold deadline: a migration paused after its attempts all ended at
        // their deadline before `Proposed` (`ADR-0380` Amendment 3 item 6).
        // Every other cause names a withdrawn proposal.
        if proposal_attempts == 0
            && last_withdrawal
                .is_some_and(|reason| reason != OnlineMigrationWithdrawalReasonV1::Deadline)
        {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            database_id,
            operation_id,
            input_hash,
            artifacts,
            operation_artifacts,
            admission,
            source_hold_id,
            anchor_lineage,
            anchor_v3_point,
            backup_name,
            backup_manifest,
            stage_identity,
            phase,
            checked_rows,
            changed_rows,
            delta_commits_applied,
            lag_commits,
            catch_up_lagging,
            failure,
            failure_finding_code,
            cutover_administration_sequence,
            proposal_attempts,
            last_withdrawal,
            format_version,
        })
    }

    /// Returns cumulative base-snapshot rows checked during `Backfilling`.
    #[must_use]
    pub const fn checked_rows(&self) -> u64 {
        self.checked_rows
    }
    /// Returns cumulative base-snapshot rows mutated or retired during `Backfilling`.
    #[must_use]
    pub const fn changed_rows(&self) -> u64 {
        self.changed_rows
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the operation identity.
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
    /// Returns the external file lengths and SHA-256 checksums.
    #[must_use]
    pub const fn operation_artifacts(&self) -> ContractMigrationOperationArtifactsV1 {
        self.operation_artifacts
    }
    /// Borrows the authenticated admission record.
    #[must_use]
    pub const fn admission(&self) -> &ContractMigrationAdmissionV1 {
        &self.admission
    }
    /// Returns the `ReplicationSourceHoldIdV1` pinned on `Changelog V3`.
    #[must_use]
    pub const fn source_hold_id(&self) -> ReplicationSourceHoldIdV1 {
        self.source_hold_id
    }
    /// Returns the pinned V3 lineage, if captured.
    #[must_use]
    pub const fn anchor_lineage(&self) -> Option<ChangelogLineageV3> {
        self.anchor_lineage
    }
    /// Returns the pinned V3 anchor point, if captured.
    #[must_use]
    pub const fn anchor_v3_point(&self) -> Option<ChangelogHistoryPointV3> {
        self.anchor_v3_point
    }
    /// Borrows the `pre-migration-<operation-id>` backup name, once published.
    #[must_use]
    pub const fn backup_name(&self) -> Option<&BackupNameV1> {
        self.backup_name.as_ref()
    }
    /// Borrows the backup manifest identity, once published.
    #[must_use]
    pub const fn backup_manifest(&self) -> Option<&OfflineBackupManifestIdentityV1> {
        self.backup_manifest.as_ref()
    }
    /// Returns the private stage identity digest, once initialized.
    #[must_use]
    pub const fn stage_identity(&self) -> Option<[u8; 32]> {
        self.stage_identity
    }
    /// Returns the current online migration phase.
    #[must_use]
    pub const fn current_phase(&self) -> OnlineMigrationPhaseV1 {
        self.phase
    }
    /// Returns the cumulative number of delta commits replayed onto the stage.
    #[must_use]
    pub const fn delta_commits_applied(&self) -> u64 {
        self.delta_commits_applied
    }
    /// Returns the latest observed commit lag (`live_seq - stage_seq`) during catch-up.
    #[must_use]
    pub const fn lag_commits(&self) -> u64 {
        self.lag_commits
    }
    /// Returns whether live write saturation has prevented catch-up lag from converging (`ADR-0352`).
    #[must_use]
    pub const fn catch_up_lagging(&self) -> bool {
        self.catch_up_lagging
    }
    /// Returns the redacted failure classification, if `FailedClosed`.
    #[must_use]
    pub const fn failure(&self) -> Option<ContractMigrationReceiptFailureV1> {
        self.failure
    }
    /// Returns the redacted diagnostic finding code (e.g., `RDB-M105`), if `FailedClosed`.
    #[must_use]
    pub fn failure_finding_code(&self) -> Option<&str> {
        self.failure_finding_code.as_deref()
    }
    /// Returns the cutover `AdministrationSequence`, once `Complete`.
    #[must_use]
    pub const fn cutover_administration_sequence(&self) -> Option<AdministrationSequence> {
        self.cutover_administration_sequence
    }
    /// Returns how many cutover attempts this operation has proposed.
    #[must_use]
    pub const fn proposal_attempts(&self) -> u64 {
        self.proposal_attempts
    }
    /// Returns the current or last proposed attempt, once one was proposed.
    #[must_use]
    pub const fn proposal_attempt(&self) -> Option<NonZeroU64> {
        NonZeroU64::new(self.proposal_attempts)
    }
    /// Returns why the last proposed attempt was withdrawn, if one was.
    #[must_use]
    pub const fn last_withdrawal(&self) -> Option<OnlineMigrationWithdrawalReasonV1> {
        self.last_withdrawal
    }
    /// Returns the stored receipt format: 1 only for a terminal receipt
    /// decoded from an earlier build, otherwise 2.
    #[must_use]
    pub const fn format_version(&self) -> u16 {
        self.format_version
    }
    const fn is_proposing(&self) -> bool {
        matches!(
            self.phase,
            OnlineMigrationPhaseV1::Proposed | OnlineMigrationPhaseV1::Activating
        )
    }
}

const fn encode_step(step: ContractMigrationJournalStepV1) -> u8 {
    match step {
        ContractMigrationJournalStepV1::Transforming => 1,
        ContractMigrationJournalStepV1::RebuildingProjections => 2,
        ContractMigrationJournalStepV1::Validating => 3,
        ContractMigrationJournalStepV1::ReadyForCutover => 4,
        ContractMigrationJournalStepV1::Complete => 5,
    }
}

const fn decode_step(tag: u8) -> Result<ContractMigrationJournalStepV1, StorageValueError> {
    match tag {
        1 => Ok(ContractMigrationJournalStepV1::Transforming),
        2 => Ok(ContractMigrationJournalStepV1::RebuildingProjections),
        3 => Ok(ContractMigrationJournalStepV1::Validating),
        4 => Ok(ContractMigrationJournalStepV1::ReadyForCutover),
        5 => Ok(ContractMigrationJournalStepV1::Complete),
        _ => Err(StorageValueError::InvalidShape),
    }
}

const fn encode_actor_kind(kind: ActorKind) -> u8 {
    match kind {
        ActorKind::Human => 1,
        ActorKind::Service => 2,
        ActorKind::Agent => 3,
    }
}

const fn decode_actor_kind(tag: u8) -> Result<ActorKind, StorageValueError> {
    match tag {
        1 => Ok(ActorKind::Human),
        2 => Ok(ActorKind::Service),
        3 => Ok(ActorKind::Agent),
        _ => Err(StorageValueError::InvalidShape),
    }
}

/// Encodes a stored failure class. `OperatorAborted` is derived on read and
/// never stored, so it is refused as an invalid shape (ADR-0388 decision 2).
const fn encode_failure(
    failure: ContractMigrationReceiptFailureV1,
) -> Result<u8, StorageValueError> {
    Ok(match failure {
        ContractMigrationReceiptFailureV1::ArtifactMismatch => 1,
        ContractMigrationReceiptFailureV1::InvalidPredecessor => 2,
        ContractMigrationReceiptFailureV1::PendingAdmission => 3,
        ContractMigrationReceiptFailureV1::CapacityExhausted => 4,
        ContractMigrationReceiptFailureV1::DiskUnavailable => 5,
        ContractMigrationReceiptFailureV1::StageCorrupt => 6,
        ContractMigrationReceiptFailureV1::PublicationUncertain => 7,
        ContractMigrationReceiptFailureV1::PublishedValidationFailed => 8,
        ContractMigrationReceiptFailureV1::RollbackFailed => 9,
        ContractMigrationReceiptFailureV1::OperatorAborted => {
            return Err(StorageValueError::InvalidShape);
        }
    })
}

const fn decode_failure(tag: u8) -> Result<ContractMigrationReceiptFailureV1, StorageValueError> {
    match tag {
        1 => Ok(ContractMigrationReceiptFailureV1::ArtifactMismatch),
        2 => Ok(ContractMigrationReceiptFailureV1::InvalidPredecessor),
        3 => Ok(ContractMigrationReceiptFailureV1::PendingAdmission),
        4 => Ok(ContractMigrationReceiptFailureV1::CapacityExhausted),
        5 => Ok(ContractMigrationReceiptFailureV1::DiskUnavailable),
        6 => Ok(ContractMigrationReceiptFailureV1::StageCorrupt),
        7 => Ok(ContractMigrationReceiptFailureV1::PublicationUncertain),
        8 => Ok(ContractMigrationReceiptFailureV1::PublishedValidationFailed),
        9 => Ok(ContractMigrationReceiptFailureV1::RollbackFailed),
        _ => Err(StorageValueError::InvalidShape),
    }
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), StorageValueError> {
    let len = u32::try_from(bytes.len()).map_err(|_| StorageValueError::LimitExceeded)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn write_opt_hash32(out: &mut Vec<u8>, hash: Option<[u8; 32]>) {
    match hash {
        None => out.push(0),
        Some(bytes) => {
            out.push(1);
            out.extend_from_slice(&bytes);
        }
    }
}

fn write_opt_v3_point(out: &mut Vec<u8>, point: Option<ChangelogHistoryPointV3>) {
    match point {
        None => out.push(0),
        Some(point) => {
            out.push(1);
            out.extend_from_slice(&point.sequence().get().to_be_bytes());
            out.extend_from_slice(&point.history_hash());
            match point.frontier().application() {
                None => out.push(0),
                Some(seq) => {
                    out.push(1);
                    out.extend_from_slice(&seq.get().to_be_bytes());
                }
            }
            match point.frontier().administration() {
                None => out.push(0),
                Some(seq) => {
                    out.push(1);
                    out.extend_from_slice(&seq.get().to_be_bytes());
                }
            }
        }
    }
}

struct ByteReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> ByteReader<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], StorageValueError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or(StorageValueError::InvalidShape)?;
        let slice = self
            .bytes
            .get(self.offset..end)
            .ok_or(StorageValueError::InvalidShape)?;
        self.offset = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, StorageValueError> {
        Ok(self.read_slice(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, StorageValueError> {
        let slice = self.read_slice(2)?;
        Ok(u16::from_be_bytes([slice[0], slice[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, StorageValueError> {
        let slice = self.read_slice(4)?;
        Ok(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, StorageValueError> {
        let slice = self.read_slice(8)?;
        Ok(u64::from_be_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    fn read_i64(&mut self) -> Result<i64, StorageValueError> {
        let slice = self.read_slice(8)?;
        Ok(i64::from_be_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    fn read_fixed<const N: usize>(&mut self) -> Result<[u8; N], StorageValueError> {
        let slice = self.read_slice(N)?;
        let mut array = [0_u8; N];
        array.copy_from_slice(slice);
        Ok(array)
    }

    fn read_vec(&mut self, max_len: usize) -> Result<Vec<u8>, StorageValueError> {
        let len =
            usize::try_from(self.read_u32()?).map_err(|_| StorageValueError::LimitExceeded)?;
        if len > max_len {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(self.read_slice(len)?.to_vec())
    }

    fn read_opt_hash32(&mut self) -> Result<Option<[u8; 32]>, StorageValueError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_fixed::<32>()?)),
            _ => Err(StorageValueError::InvalidShape),
        }
    }

    fn read_opt_v3_point(&mut self) -> Result<Option<ChangelogHistoryPointV3>, StorageValueError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => {
                let seq = ChangelogTransactionSequence::new(self.read_u64()?)
                    .ok_or(StorageValueError::InvalidShape)?;
                let hash = self.read_fixed::<32>()?;
                let application = match self.read_u8()? {
                    0 => None,
                    1 => Some(
                        CommitSequence::new(self.read_u64()?)
                            .ok_or(StorageValueError::InvalidShape)?,
                    ),
                    _ => return Err(StorageValueError::InvalidShape),
                };
                let administration = match self.read_u8()? {
                    0 => None,
                    1 => Some(
                        AdministrationSequence::new(self.read_u64()?)
                            .ok_or(StorageValueError::InvalidShape)?,
                    ),
                    _ => return Err(StorageValueError::InvalidShape),
                };
                Ok(Some(ChangelogHistoryPointV3::new(
                    seq,
                    hash,
                    DualFrontier::new(application, administration),
                )))
            }
            _ => Err(StorageValueError::InvalidShape),
        }
    }

    fn finish(self) -> Result<(), StorageValueError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(StorageValueError::InvalidShape)
        }
    }
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
        }
    }
    !crc
}
