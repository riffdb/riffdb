//! Cutover proposal encodings of `ADR-0380` decisions 7 and 18: the composed
//! cutover, the proposal sidecar with its audit intents (`RDBOMXV1`), the
//! follower prepared marker (`RDBOMPV1`), the stage format sidecar
//! (`RDBOMFV1`) and the held-cutover fence evidence envelope (`RDBOMHV1`).
//!
//! Every encoding is bounded, versioned and CRC32C-checked, and every decoder
//! refuses unknown versions, trailing bytes and inconsistent fields.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use riffdb_types::{
    AdministrationSequence, ContractMigrationOperationId, DatabaseId, RequestId,
    ServiceAuditPhaseV1,
};

use super::{ByteReader, crc32c, write_bytes, write_opt_v3_point};
use crate::{
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogHistoryPointV3,
    ChangelogLineageV3, LeadershipEpochV1, ServiceAuditAppendIntentV1, StorageValueError,
    StoredServiceAuditRecordV1,
};

/// Maximum encoded size of a prepared marker, `C`'s bytes included
/// (`ADR-0380` decision 8).
pub const MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES: usize = 1024 * 1024;

/// Maximum encoded size of a composed cutover transaction, leaving room for
/// the marker and sidecar headers inside their bounds.
pub const MAX_COMPOSED_CUTOVER_BYTES: usize = MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES - 4096;

/// Maximum audit intents one proposal sidecar holds (`ADR-0380` decision 6).
pub const MAX_PROPOSAL_AUDIT_INTENTS: usize = 4_096;

/// Maximum total encoded bytes of one proposal's audit intents
/// (`ADR-0380` decision 6).
pub const MAX_PROPOSAL_AUDIT_INTENT_LOG_BYTES: usize = 4 * 1024 * 1024;

/// Maximum encoded bytes of one audit intent record in the sidecar.
pub const MAX_PROPOSAL_AUDIT_INTENT_BYTES: usize = 64 * 1024 + 1024;

/// Maximum encoded size of a whole proposal sidecar file.
pub const MAX_PROPOSAL_SIDECAR_BYTES: usize = MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES
    + MAX_PROPOSAL_AUDIT_INTENT_LOG_BYTES
    + MAX_PROPOSAL_AUDIT_INTENTS * PROPOSAL_INTENT_FRAME_OVERHEAD;

/// The replication protocol revision that introduced the cutover proposal
/// (`ADR-0380` decisions 18 and 19).
pub const ONLINE_MIGRATION_REPLICATION_PROTOCOL: u16 = 2;

const PREPARED_MARKER_MAGIC: [u8; 8] = *b"RDBOMPV1";
const PREPARED_MARKER_FORMAT_VERSION: u16 = 1;
const PROPOSAL_SIDECAR_MAGIC: [u8; 8] = *b"RDBOMXV1";
const PROPOSAL_SIDECAR_FORMAT_VERSION: u16 = 1;
const STAGE_FORMAT_MAGIC: [u8; 8] = *b"RDBOMFV1";
const STAGE_FORMAT_VERSION: u16 = 1;
const HELD_CUTOVER_MAGIC: [u8; 8] = *b"RDBOMHV1";
const HELD_CUTOVER_FORMAT_VERSION: u16 = 1;
/// The frame header of one sidecar intent: its length and a `CRC32C` over
/// its ordinal and length.
const PROPOSAL_INTENT_FRAME_HEADER: usize = 8;
/// Header and trailing payload checksum of one sidecar intent frame.
const PROPOSAL_INTENT_FRAME_OVERHEAD: usize = PROPOSAL_INTENT_FRAME_HEADER + 4;
const MAX_STAGE_FORMAT_BYTES: usize = 128;
const MAX_HELD_CUTOVER_BYTES: usize = 256;

/// The cutover transaction `C` composed on a stage and bound to the exact
/// predecessor tail `P` (`ADR-0380` decisions 1 and 7). It exists only as
/// bytes until a held proposal commits it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ComposedCutoverV1 {
    predecessor: ChangelogHistoryPointV3,
    position: ChangelogHistoryPointV3,
    receipt: AuthoritativeTransactionV3,
    encoded: Vec<u8>,
}

impl ComposedCutoverV1 {
    /// Binds a composed `ContractMigrationCutover` receipt to `P`.
    pub fn from_receipt(
        predecessor: ChangelogHistoryPointV3,
        receipt: AuthoritativeTransactionV3,
    ) -> Result<Self, StorageValueError> {
        let encoded = receipt
            .encode()
            .map_err(|_| StorageValueError::InvalidShape)?;
        Self::checked(predecessor, receipt, encoded)
    }

    /// Decodes canonical receipt bytes and binds them to `P`.
    pub fn decode(
        predecessor: ChangelogHistoryPointV3,
        encoded: &[u8],
    ) -> Result<Self, StorageValueError> {
        if encoded.len() > MAX_COMPOSED_CUTOVER_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let receipt = AuthoritativeTransactionV3::decode(encoded)
            .map_err(|_| StorageValueError::InvalidShape)?;
        if receipt
            .encode()
            .map_err(|_| StorageValueError::InvalidShape)?
            != encoded
        {
            return Err(StorageValueError::InvalidShape);
        }
        Self::checked(predecessor, receipt, encoded.to_vec())
    }

    fn checked(
        predecessor: ChangelogHistoryPointV3,
        receipt: AuthoritativeTransactionV3,
        encoded: Vec<u8>,
    ) -> Result<Self, StorageValueError> {
        if encoded.len() > MAX_COMPOSED_CUTOVER_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let binding = receipt.binding();
        if receipt.attribution() != ChangelogAttributionV3::ContractMigrationCutover
            || binding.predecessor != Some(predecessor.sequence())
            || binding.predecessor_frontier != predecessor.frontier()
            || binding.prior_history_hash != predecessor.history_hash()
            || predecessor.sequence().checked_next() != Some(binding.sequence)
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let position = ChangelogHistoryPointV3::from_receipt(&receipt)
            .map_err(|_| StorageValueError::InvalidShape)?;
        Ok(Self {
            predecessor,
            position,
            receipt,
            encoded,
        })
    }

    /// Returns `P`, the exact predecessor tail `C` is bound to.
    #[must_use]
    pub const fn predecessor(&self) -> ChangelogHistoryPointV3 {
        self.predecessor
    }

    /// Returns the history position `C` reaches: its sequence, hash and frontier.
    #[must_use]
    pub const fn position(&self) -> ChangelogHistoryPointV3 {
        self.position
    }

    /// Borrows the composed receipt.
    #[must_use]
    pub const fn receipt(&self) -> &AuthoritativeTransactionV3 {
        &self.receipt
    }

    /// Borrows `C`'s canonical bytes.
    #[must_use]
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }
}

/// The held notice `cutover_held { attempt, C }` a primary sends once it
/// knows the cutover is held (`ADR-0380` decision 10). A prepared follower
/// commits `C` from its marker only against a notice that names it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CutoverHeldNoticeV1 {
    operation_id: ContractMigrationOperationId,
    attempt: NonZeroU64,
    cutover: ChangelogHistoryPointV3,
}

impl CutoverHeldNoticeV1 {
    /// Names the held attempt and the exact position of its `C`.
    #[must_use]
    pub const fn new(
        operation_id: ContractMigrationOperationId,
        attempt: NonZeroU64,
        cutover: ChangelogHistoryPointV3,
    ) -> Self {
        Self {
            operation_id,
            attempt,
            cutover,
        }
    }

    /// Returns the migration operation.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }

    /// Returns the held attempt.
    #[must_use]
    pub const fn attempt(&self) -> NonZeroU64 {
        self.attempt
    }

    /// Returns the position and hash of the held `C`.
    #[must_use]
    pub const fn cutover(&self) -> ChangelogHistoryPointV3 {
        self.cutover
    }
}

/// A follower's durable prepared marker `online-prepared-v1` (`RDBOMPV1`,
/// format 1, `ADR-0380` decision 8): the operation, lineage, epoch, attempt,
/// `P`, `C`'s position and hash, and `C`'s bytes, at most 1 MiB. A marker is
/// not an acknowledgement of `C`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnlineMigrationPreparedMarkerV1 {
    operation_id: ContractMigrationOperationId,
    lineage: ChangelogLineageV3,
    epoch: LeadershipEpochV1,
    attempt: NonZeroU64,
    cutover: ComposedCutoverV1,
}

impl OnlineMigrationPreparedMarkerV1 {
    /// Builds a marker for `cutover`, which must belong to `lineage`, under
    /// `epoch`, which must be the lineage's own primary epoch.
    pub fn new(
        operation_id: ContractMigrationOperationId,
        lineage: ChangelogLineageV3,
        epoch: LeadershipEpochV1,
        attempt: NonZeroU64,
        cutover: ComposedCutoverV1,
    ) -> Result<Self, StorageValueError> {
        let binding = cutover.receipt().binding();
        if binding.database_id != lineage.database_id()
            || binding.history_incarnation != lineage.history_incarnation()
            || epoch != lineage.leadership_epoch()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            operation_id,
            lineage,
            epoch,
            attempt,
            cutover,
        })
    }

    /// Returns the migration operation.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the lineage the marker's store follows.
    #[must_use]
    pub const fn lineage(&self) -> ChangelogLineageV3 {
        self.lineage
    }
    /// Returns the primary epoch the proposal was received under.
    #[must_use]
    pub const fn epoch(&self) -> LeadershipEpochV1 {
        self.epoch
    }
    /// Returns the prepared attempt.
    #[must_use]
    pub const fn attempt(&self) -> NonZeroU64 {
        self.attempt
    }
    /// Borrows the prepared cutover, `P` and `C` together.
    #[must_use]
    pub const fn cutover(&self) -> &ComposedCutoverV1 {
        &self.cutover
    }

    /// Returns whether a held notice names exactly this marker's attempt and `C`.
    #[must_use]
    pub fn is_named_by(&self, notice: &CutoverHeldNoticeV1) -> bool {
        notice.operation_id == self.operation_id
            && notice.attempt == self.attempt
            && notice.cutover == self.cutover.position()
    }

    /// Encodes the marker with `RDBOMPV1` magic and a trailing `CRC32C`.
    pub fn encode_canonical(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = Vec::with_capacity(self.cutover.encoded().len() + 512);
        out.extend_from_slice(&PREPARED_MARKER_MAGIC);
        out.extend_from_slice(&PREPARED_MARKER_FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(self.operation_id.as_bytes());
        write_lineage(&mut out, self.lineage);
        out.extend_from_slice(&self.epoch.get().to_be_bytes());
        out.extend_from_slice(&self.attempt.get().to_be_bytes());
        write_opt_v3_point(&mut out, Some(self.cutover.predecessor()));
        write_opt_v3_point(&mut out, Some(self.cutover.position()));
        write_bytes(&mut out, self.cutover.encoded())?;
        seal(out, MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES)
    }

    /// Decodes and validates a canonical marker.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, StorageValueError> {
        let mut reader = open(
            bytes,
            MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES,
            PREPARED_MARKER_MAGIC,
            PREPARED_MARKER_FORMAT_VERSION,
        )?;
        let operation_id = read_operation(&mut reader)?;
        let lineage = read_lineage(&mut reader)?;
        let epoch =
            LeadershipEpochV1::new(reader.read_u64()?).ok_or(StorageValueError::InvalidShape)?;
        let attempt = read_attempt(&mut reader)?;
        let predecessor = read_point(&mut reader)?;
        let position = read_point(&mut reader)?;
        let encoded = reader.read_vec(MAX_COMPOSED_CUTOVER_BYTES)?;
        reader.finish()?;
        let cutover = ComposedCutoverV1::decode(predecessor, &encoded)?;
        if cutover.position() != position {
            return Err(StorageValueError::IdentityMismatch);
        }
        Self::new(operation_id, lineage, epoch, attempt, cutover)
    }
}

/// One stream-open or stream-terminal audit admitted while a proposal is
/// open (`ADR-0380` decision 6). It commits after the withdrawal record or
/// after `C`, exactly once by its request and phase.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProposalAuditIntentV1(ServiceAuditAppendIntentV1);

impl ProposalAuditIntentV1 {
    /// Wraps a checked append intent carrying its coordinator timestamp.
    #[must_use]
    pub const fn new(intent: ServiceAuditAppendIntentV1) -> Self {
        Self(intent)
    }

    /// Borrows the append intent.
    #[must_use]
    pub const fn intent(&self) -> &ServiceAuditAppendIntentV1 {
        &self.0
    }

    /// Returns the identity that makes the intent commit exactly once.
    #[must_use]
    pub const fn identity(&self) -> (RequestId, ServiceAuditPhaseV1) {
        (self.0.request_id(), self.0.phase())
    }

    /// Encodes one sidecar frame: a length, a `CRC32C` over the 1-based
    /// position and the length, the intent lowered to the current
    /// service-audit record with that position as the record's sequence, and
    /// a `CRC32C` over the position and record.
    pub fn encode_frame(&self, ordinal: NonZeroU64) -> Result<Vec<u8>, StorageValueError> {
        let sequence =
            AdministrationSequence::new(ordinal.get()).ok_or(StorageValueError::InvalidShape)?;
        let record = StoredServiceAuditRecordV1::from_intent(sequence, &self.0);
        let encoded = crate::proto_codec::encode_service_audit_record_current(&record)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let payload = encoded.as_bytes();
        if payload.is_empty() || payload.len() > MAX_PROPOSAL_AUDIT_INTENT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let length = u32::try_from(payload.len()).map_err(|_| StorageValueError::LimitExceeded)?;
        let mut frame = Vec::with_capacity(payload.len() + PROPOSAL_INTENT_FRAME_OVERHEAD);
        frame.extend_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(&frame_header_checksum(ordinal, length).to_be_bytes());
        frame.extend_from_slice(payload);
        frame.extend_from_slice(&frame_checksum(ordinal, payload).to_be_bytes());
        Ok(frame)
    }

    fn decode_payload(ordinal: NonZeroU64, payload: &[u8]) -> Result<Self, StorageValueError> {
        let record = crate::proto_codec::decode_service_audit_record(payload)
            .map_err(|_| StorageValueError::InvalidShape)?
            .into_parts()
            .0;
        if record.administration_sequence().get() != ordinal.get() {
            return Err(StorageValueError::IdentityMismatch);
        }
        // The caller re-encodes the frame and refuses any non-canonical one.
        Ok(Self(ServiceAuditAppendIntentV1::from_lowered_record(
            &record,
        )?))
    }
}

/// The source's synced proposal sidecar (`RDBOMXV1`, format 1, `ADR-0380`
/// decisions 6 and 7): the attempt, `P`, `C` and the audit intents admitted
/// while the proposal is open. The header is written once; each intent is
/// one appended frame, so an append that never synced can tear only the
/// final frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnlineMigrationProposalSidecarV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    attempt: NonZeroU64,
    cutover: ComposedCutoverV1,
    intents: Vec<ProposalAuditIntentV1>,
    intent_bytes: usize,
    identities: BTreeSet<(RequestId, u8)>,
}

/// A decoded sidecar and whether a torn final append was dropped.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedProposalSidecarV1 {
    /// The sidecar through its last whole intent.
    pub sidecar: OnlineMigrationProposalSidecarV1,
    /// Bytes of the file that hold the header and whole intents. After a
    /// torn tail, the next append MUST first truncate the file to this
    /// length and sync it, so the new frame never follows torn bytes.
    pub valid_len: usize,
    /// Whether bytes after `valid_len` were a torn, never-synced append.
    pub torn_tail: bool,
}

impl OnlineMigrationProposalSidecarV1 {
    /// Starts the sidecar for attempt `attempt` of `operation_id`.
    pub fn new(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        attempt: NonZeroU64,
        cutover: ComposedCutoverV1,
    ) -> Result<Self, StorageValueError> {
        if cutover.receipt().binding().database_id != database_id {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            database_id,
            operation_id,
            attempt,
            cutover,
            intents: Vec::new(),
            intent_bytes: 0,
            identities: BTreeSet::new(),
        })
    }

    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the migration operation.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the proposed attempt.
    #[must_use]
    pub const fn attempt(&self) -> NonZeroU64 {
        self.attempt
    }
    /// Borrows the composed cutover, `P` and `C` together.
    #[must_use]
    pub const fn cutover(&self) -> &ComposedCutoverV1 {
        &self.cutover
    }
    /// Borrows the audit intents in the order they commit.
    #[must_use]
    pub fn intents(&self) -> &[ProposalAuditIntentV1] {
        &self.intents
    }

    /// Adds one intent and returns its frame, the exact bytes to append and
    /// sync. A full log or a repeated identity is refused and leaves the
    /// sidecar unchanged. On a sidecar recovered with a torn tail, the file
    /// is truncated to [`DecodedProposalSidecarV1::valid_len`] before the
    /// frame is appended.
    pub fn push_intent(
        &mut self,
        intent: ProposalAuditIntentV1,
    ) -> Result<Vec<u8>, StorageValueError> {
        if self.intents.len() >= MAX_PROPOSAL_AUDIT_INTENTS {
            return Err(StorageValueError::LimitExceeded);
        }
        let ordinal = u64::try_from(self.intents.len())
            .ok()
            .and_then(|count| count.checked_add(1))
            .and_then(NonZeroU64::new)
            .ok_or(StorageValueError::SizeOverflow)?;
        let frame = intent.encode_frame(ordinal)?;
        let next_bytes = self
            .intent_bytes
            .checked_add(frame.len())
            .ok_or(StorageValueError::SizeOverflow)?;
        if next_bytes > MAX_PROPOSAL_AUDIT_INTENT_LOG_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let (request, phase) = intent.identity();
        if !self.identities.insert((request, phase.tag())) {
            return Err(StorageValueError::Duplicate);
        }
        self.intent_bytes = next_bytes;
        self.intents.push(intent);
        Ok(frame)
    }

    /// Encodes the header: magic, format, identities, attempt, `P`, `C`'s
    /// position and bytes, and a `CRC32C`.
    pub fn encode_header(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = Vec::with_capacity(self.cutover.encoded().len() + 512);
        out.extend_from_slice(&PROPOSAL_SIDECAR_MAGIC);
        out.extend_from_slice(&PROPOSAL_SIDECAR_FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(self.database_id.as_bytes());
        out.extend_from_slice(self.operation_id.as_bytes());
        out.extend_from_slice(&self.attempt.get().to_be_bytes());
        write_opt_v3_point(&mut out, Some(self.cutover.predecessor()));
        write_opt_v3_point(&mut out, Some(self.cutover.position()));
        write_bytes(&mut out, self.cutover.encoded())?;
        seal(out, MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES)
    }

    /// Encodes the whole sidecar: the header followed by every intent frame.
    pub fn encode_canonical(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = self.encode_header()?;
        for (index, intent) in self.intents.iter().enumerate() {
            let ordinal = u64::try_from(index)
                .ok()
                .and_then(|index| index.checked_add(1))
                .and_then(NonZeroU64::new)
                .ok_or(StorageValueError::SizeOverflow)?;
            out.extend_from_slice(&intent.encode_frame(ordinal)?);
        }
        Ok(out)
    }

    /// Decodes a whole sidecar and refuses any torn or damaged byte.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, StorageValueError> {
        let decoded = Self::decode_recovering(bytes)?;
        if decoded.torn_tail {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(decoded.sidecar)
    }

    /// Decodes a sidecar as written by appends. Only a final frame cut short
    /// is a torn append that never synced, so its request was never
    /// answered: it is reported as torn and dropped, and `valid_len` names
    /// where it began. A final frame is cut short when its checksummed
    /// header is intact and its payload runs past the end of the file or is
    /// followed only by zeros, when fewer bytes than a frame header remain,
    /// or when everything after the last whole frame is zero (a file
    /// extended before its data was written). No synced frame can be all
    /// zeros, since a zero length is invalid. A frame header is
    /// checked, including its length bound, before the length is trusted,
    /// so damage to a synced frame is refused and never drops an intent.
    pub fn decode_recovering(bytes: &[u8]) -> Result<DecodedProposalSidecarV1, StorageValueError> {
        if bytes.len() > MAX_PROPOSAL_SIDECAR_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let header_len = sidecar_header_len(bytes)?;
        let (header, frames) = bytes.split_at(header_len);
        let mut reader = open(
            header,
            MAX_ONLINE_MIGRATION_PREPARED_MARKER_BYTES,
            PROPOSAL_SIDECAR_MAGIC,
            PROPOSAL_SIDECAR_FORMAT_VERSION,
        )?;
        let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let operation_id = read_operation(&mut reader)?;
        let attempt = read_attempt(&mut reader)?;
        let predecessor = read_point(&mut reader)?;
        let position = read_point(&mut reader)?;
        let encoded = reader.read_vec(MAX_COMPOSED_CUTOVER_BYTES)?;
        reader.finish()?;
        let cutover = ComposedCutoverV1::decode(predecessor, &encoded)?;
        if cutover.position() != position {
            return Err(StorageValueError::IdentityMismatch);
        }
        let mut sidecar = Self::new(database_id, operation_id, attempt, cutover)?;
        let mut offset = 0_usize;
        let mut torn_tail = false;
        while offset < frames.len() {
            let remaining = &frames[offset..];
            let ordinal = u64::try_from(sidecar.intents.len())
                .ok()
                .and_then(|count| count.checked_add(1))
                .and_then(NonZeroU64::new)
                .ok_or(StorageValueError::SizeOverflow)?;
            match next_frame(remaining, ordinal)? {
                FrameRead::Whole(payload, frame_len) => {
                    if !frame_matches(remaining, ordinal, payload) {
                        return Err(StorageValueError::IdentityMismatch);
                    }
                    let intent = ProposalAuditIntentV1::decode_payload(ordinal, payload)?;
                    let frame = sidecar.push_intent(intent)?;
                    if frame.as_slice() != &remaining[..frame_len] {
                        return Err(StorageValueError::InvalidShape);
                    }
                    offset += frame_len;
                }
                FrameRead::Torn => {
                    torn_tail = true;
                    break;
                }
            }
        }
        Ok(DecodedProposalSidecarV1 {
            sidecar,
            valid_len: header_len + offset,
            torn_tail,
        })
    }
}

enum FrameRead<'a> {
    Whole(&'a [u8], usize),
    Torn,
}

fn next_frame(remaining: &[u8], ordinal: NonZeroU64) -> Result<FrameRead<'_>, StorageValueError> {
    // A file extended before its data was written leaves zeros. No synced
    // frame is all zeros: its length is nonzero.
    if remaining.iter().all(|byte| *byte == 0) {
        return Ok(FrameRead::Torn);
    }
    let Some(header) = remaining
        .get(..PROPOSAL_INTENT_FRAME_HEADER)
        .and_then(|header| <[u8; PROPOSAL_INTENT_FRAME_HEADER]>::try_from(header).ok())
    else {
        // Too few bytes for any frame header, and so for any synced frame.
        return Ok(FrameRead::Torn);
    };
    let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let checksum = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    if checksum != frame_header_checksum(ordinal, length) {
        return Err(StorageValueError::InvalidShape);
    }
    let length = usize::try_from(length).map_err(|_| StorageValueError::LimitExceeded)?;
    if length == 0 || length > MAX_PROPOSAL_AUDIT_INTENT_BYTES {
        return Err(StorageValueError::LimitExceeded);
    }
    // An intact final header followed only by zeros is the same extended,
    // never-written append; a synced payload starts with a record magic.
    if remaining[PROPOSAL_INTENT_FRAME_HEADER..]
        .iter()
        .all(|byte| *byte == 0)
    {
        return Ok(FrameRead::Torn);
    }
    let frame_len = length
        .checked_add(PROPOSAL_INTENT_FRAME_OVERHEAD)
        .ok_or(StorageValueError::SizeOverflow)?;
    if frame_len > remaining.len() {
        // An intact, bounded header whose payload runs past the end of the
        // file is the final append, cut short before it synced.
        return Ok(FrameRead::Torn);
    }
    Ok(FrameRead::Whole(
        &remaining[PROPOSAL_INTENT_FRAME_HEADER..PROPOSAL_INTENT_FRAME_HEADER + length],
        frame_len,
    ))
}

fn frame_header_checksum(ordinal: NonZeroU64, length: u32) -> u32 {
    let mut material = [0_u8; 12];
    material[..8].copy_from_slice(&ordinal.get().to_be_bytes());
    material[8..].copy_from_slice(&length.to_be_bytes());
    crc32c(&material)
}

fn frame_matches(frame: &[u8], ordinal: NonZeroU64, payload: &[u8]) -> bool {
    let end = PROPOSAL_INTENT_FRAME_HEADER + payload.len();
    frame
        .get(end..end + 4)
        .and_then(|tail| <[u8; 4]>::try_from(tail).ok())
        .is_some_and(|tail| u32::from_be_bytes(tail) == frame_checksum(ordinal, payload))
}

fn frame_checksum(ordinal: NonZeroU64, payload: &[u8]) -> u32 {
    let mut material = Vec::with_capacity(payload.len() + 8);
    material.extend_from_slice(&ordinal.get().to_be_bytes());
    material.extend_from_slice(payload);
    crc32c(&material)
}

/// Reads the self-delimiting header length without trusting its checksum.
fn sidecar_header_len(bytes: &[u8]) -> Result<usize, StorageValueError> {
    let mut reader = ByteReader::new(bytes);
    if reader.read_fixed::<8>()? != PROPOSAL_SIDECAR_MAGIC {
        return Err(StorageValueError::InvalidShape);
    }
    let _ = reader.read_u16()?;
    let _ = reader.read_fixed::<16>()?;
    let _ = reader.read_fixed::<16>()?;
    let _ = reader.read_u64()?;
    let _ = reader.read_opt_v3_point()?;
    let _ = reader.read_opt_v3_point()?;
    let _ = reader.read_vec(MAX_COMPOSED_CUTOVER_BYTES)?;
    let _ = reader.read_u32()?;
    Ok(reader.offset)
}

/// Which kind of store a stage is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OnlineMigrationStageKindV1 {
    /// The primary's source stage.
    Source,
    /// An attached follower's stage.
    Follower,
}

/// The stage format sidecar (`RDBOMFV1`, format 1, `ADR-0380` decisions 18
/// and 19): which operation and kind of stage it is, and the replication
/// protocol revision it was built under. A stage without one, or with
/// another revision, is an old-format stage and is discarded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OnlineMigrationStageFormatV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    kind: OnlineMigrationStageKindV1,
}

impl OnlineMigrationStageFormatV1 {
    /// Describes a stage built under this binary's protocol revision.
    #[must_use]
    pub const fn new(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        kind: OnlineMigrationStageKindV1,
    ) -> Self {
        Self {
            database_id,
            operation_id,
            kind,
        }
    }
    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the migration operation.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the stage kind.
    #[must_use]
    pub const fn kind(&self) -> OnlineMigrationStageKindV1 {
        self.kind
    }

    /// Encodes the sidecar with `RDBOMFV1` magic and a trailing `CRC32C`.
    pub fn encode_canonical(&self) -> Result<Vec<u8>, StorageValueError> {
        let mut out = Vec::with_capacity(64);
        out.extend_from_slice(&STAGE_FORMAT_MAGIC);
        out.extend_from_slice(&STAGE_FORMAT_VERSION.to_be_bytes());
        out.extend_from_slice(self.database_id.as_bytes());
        out.extend_from_slice(self.operation_id.as_bytes());
        out.push(match self.kind {
            OnlineMigrationStageKindV1::Source => 1,
            OnlineMigrationStageKindV1::Follower => 2,
        });
        out.extend_from_slice(&ONLINE_MIGRATION_REPLICATION_PROTOCOL.to_be_bytes());
        seal(out, MAX_STAGE_FORMAT_BYTES)
    }

    /// Decodes a stage format sidecar, refusing any other protocol revision.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, StorageValueError> {
        let mut reader = open(
            bytes,
            MAX_STAGE_FORMAT_BYTES,
            STAGE_FORMAT_MAGIC,
            STAGE_FORMAT_VERSION,
        )?;
        let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
            .map_err(|_| StorageValueError::InvalidShape)?;
        let operation_id = read_operation(&mut reader)?;
        let kind = match reader.read_u8()? {
            1 => OnlineMigrationStageKindV1::Source,
            2 => OnlineMigrationStageKindV1::Follower,
            _ => return Err(StorageValueError::InvalidShape),
        };
        if reader.read_u16()? != ONLINE_MIGRATION_REPLICATION_PROTOCOL {
            return Err(StorageValueError::InvalidShape);
        }
        reader.finish()?;
        Ok(Self::new(database_id, operation_id, kind))
    }
}

/// The fenced primary's latest held cutover (`ADR-0380` decision 15), as
/// carried by `PrimaryFenceSourceEvidenceV2`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeldCutoverV1 {
    database_id: DatabaseId,
    operation_id: ContractMigrationOperationId,
    attempt: NonZeroU64,
    cutover: ChangelogHistoryPointV3,
}

impl HeldCutoverV1 {
    /// Names a held attempt and the exact position of its `C`.
    #[must_use]
    pub const fn new(
        database_id: DatabaseId,
        operation_id: ContractMigrationOperationId,
        attempt: NonZeroU64,
        cutover: ChangelogHistoryPointV3,
    ) -> Self {
        Self {
            database_id,
            operation_id,
            attempt,
            cutover,
        }
    }
    /// Returns the database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    /// Returns the migration operation.
    #[must_use]
    pub const fn operation_id(&self) -> ContractMigrationOperationId {
        self.operation_id
    }
    /// Returns the held attempt.
    #[must_use]
    pub const fn attempt(&self) -> NonZeroU64 {
        self.attempt
    }
    /// Returns the position and hash of the held `C`.
    #[must_use]
    pub const fn cutover(&self) -> ChangelogHistoryPointV3 {
        self.cutover
    }
}

/// Encodes the `RDBOMHV1` envelope: the latest held cutover, or none.
pub fn encode_held_cutover_envelope_v1(
    held: Option<&HeldCutoverV1>,
) -> Result<Vec<u8>, StorageValueError> {
    let mut out = Vec::with_capacity(128);
    out.extend_from_slice(&HELD_CUTOVER_MAGIC);
    out.extend_from_slice(&HELD_CUTOVER_FORMAT_VERSION.to_be_bytes());
    match held {
        None => out.push(0),
        Some(held) => {
            out.push(1);
            out.extend_from_slice(held.database_id.as_bytes());
            out.extend_from_slice(held.operation_id.as_bytes());
            out.extend_from_slice(&held.attempt.get().to_be_bytes());
            write_opt_v3_point(&mut out, Some(held.cutover));
        }
    }
    seal(out, MAX_HELD_CUTOVER_BYTES)
}

/// Decodes an `RDBOMHV1` envelope.
pub fn decode_held_cutover_envelope_v1(
    bytes: &[u8],
) -> Result<Option<HeldCutoverV1>, StorageValueError> {
    let mut reader = open(
        bytes,
        MAX_HELD_CUTOVER_BYTES,
        HELD_CUTOVER_MAGIC,
        HELD_CUTOVER_FORMAT_VERSION,
    )?;
    let held = match reader.read_u8()? {
        0 => None,
        1 => {
            let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
                .map_err(|_| StorageValueError::InvalidShape)?;
            let operation_id = read_operation(&mut reader)?;
            let attempt = read_attempt(&mut reader)?;
            let cutover = read_point(&mut reader)?;
            Some(HeldCutoverV1::new(
                database_id,
                operation_id,
                attempt,
                cutover,
            ))
        }
        _ => return Err(StorageValueError::InvalidShape),
    };
    reader.finish()?;
    Ok(held)
}

fn seal(mut out: Vec<u8>, max: usize) -> Result<Vec<u8>, StorageValueError> {
    if out.len() + 4 > max {
        return Err(StorageValueError::LimitExceeded);
    }
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

/// Checks size, checksum, magic and version, and returns a reader over the
/// body after the version.
fn open(
    bytes: &[u8],
    max: usize,
    magic: [u8; 8],
    version: u16,
) -> Result<ByteReader<'_>, StorageValueError> {
    if bytes.len() < 8 + 2 + 4 {
        return Err(StorageValueError::InvalidShape);
    }
    if bytes.len() > max {
        return Err(StorageValueError::LimitExceeded);
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let expected = u32::from_be_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
    if crc32c(body) != expected {
        return Err(StorageValueError::IdentityMismatch);
    }
    let mut reader = ByteReader::new(body);
    if reader.read_fixed::<8>()? != magic || reader.read_u16()? != version {
        return Err(StorageValueError::InvalidShape);
    }
    Ok(reader)
}

fn write_lineage(out: &mut Vec<u8>, lineage: ChangelogLineageV3) {
    out.extend_from_slice(lineage.database_id().as_bytes());
    out.extend_from_slice(&lineage.history_incarnation().to_be_bytes());
    out.extend_from_slice(&lineage.leadership_epoch().get().to_be_bytes());
    out.extend_from_slice(&lineage.catalog_digest());
}

fn read_lineage(reader: &mut ByteReader<'_>) -> Result<ChangelogLineageV3, StorageValueError> {
    let database_id = DatabaseId::from_bytes(reader.read_fixed::<16>()?)
        .map_err(|_| StorageValueError::InvalidShape)?;
    let incarnation = reader.read_u64()?;
    let epoch =
        LeadershipEpochV1::new(reader.read_u64()?).ok_or(StorageValueError::InvalidShape)?;
    let digest = reader.read_fixed::<32>()?;
    ChangelogLineageV3::new_with_catalog(database_id, incarnation, epoch, digest)
        .map_err(|_| StorageValueError::InvalidShape)
}

fn read_operation(
    reader: &mut ByteReader<'_>,
) -> Result<ContractMigrationOperationId, StorageValueError> {
    ContractMigrationOperationId::from_bytes(reader.read_fixed::<16>()?)
        .map_err(|_| StorageValueError::InvalidShape)
}

fn read_attempt(reader: &mut ByteReader<'_>) -> Result<NonZeroU64, StorageValueError> {
    NonZeroU64::new(reader.read_u64()?).ok_or(StorageValueError::InvalidShape)
}

fn read_point(reader: &mut ByteReader<'_>) -> Result<ChangelogHistoryPointV3, StorageValueError> {
    reader
        .read_opt_v3_point()?
        .ok_or(StorageValueError::InvalidShape)
}
