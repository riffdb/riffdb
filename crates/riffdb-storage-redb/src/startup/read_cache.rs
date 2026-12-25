//! Pre-opened read-only table handles and immutable snapshot facts shared across
//! structural row inspection.
//!
//! Purely internal to one pinned `ReadTransaction`: every helper returns the
//! exact same result as reopening the table and re-reading metadata per row,
//! avoiding millions of redundant `open_table` calls and watermark decodes on
//! large pruned stores during promotion validation and full startup walks.

use super::*;

pub(super) struct StructuralReadCache {
    pub(super) retention_watermark: u64,
    pub(super) commits_first_seq: Option<u64>,
    pub(super) idempotency_pending_empty: bool,
    pub(super) commits: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) events: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) idempotency: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) idempotency_pending: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) provenance: ReadOnlyTable<&'static [u8], &'static [u8]>,
}

impl StructuralReadCache {
    pub(super) fn open(
        transaction: &ReadTransaction,
        idempotency_pending_empty: bool,
    ) -> Result<Self, StorageError> {
        let retention_watermark = retention_watermark_sequence(transaction)?;
        let commits = transaction.open_table(COMMITS).map_err(table_error)?;
        // COMMITS keys are big-endian u64 commit sequences; a segment is keyed
        // by its smallest commit sequence, so any sequence strictly below the
        // first key cannot be matched by `commits.range(..=seq).next_back()`.
        // If the first key is malformed, fall back to `Some(0)` so every lookup
        // still consults the table directly.
        let commits_first_seq =
            commits
                .first()
                .map_err(precommit_storage_error)?
                .map(|(key, _)| {
                    keys::decode_application_sequence_key(key.value())
                        .map_or(0, CommitSequence::get)
                });
        let events = transaction.open_table(EVENTS).map_err(table_error)?;
        let idempotency = transaction.open_table(IDEMPOTENCY).map_err(table_error)?;
        let idempotency_pending = transaction
            .open_table(IDEMPOTENCY_PENDING)
            .map_err(table_error)?;
        let provenance = transaction.open_table(PROVENANCE).map_err(table_error)?;
        Ok(Self {
            retention_watermark,
            commits_first_seq,
            idempotency_pending_empty,
            commits,
            events,
            idempotency,
            idempotency_pending,
            provenance,
        })
    }

    pub(super) fn idempotency_pending_exists(&self, key: &[u8]) -> Result<bool, StorageError> {
        if self.idempotency_pending_empty {
            return Ok(false);
        }
        Ok(self
            .idempotency_pending
            .get(key)
            .map_err(precommit_storage_error)?
            .is_some())
    }

    fn get_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<riffdb_storage_api::StoredCommitRecordV1>, StorageError> {
        if self
            .commits_first_seq
            .is_none_or(|first| sequence.get() < first)
        {
            return Ok(None);
        }
        match commit_at(&self.commits, &self.events, sequence) {
            Ok(value) => Ok(value),
            Err(error) if error.kind() == StorageErrorKind::CorruptData => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn get_command_capsule(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<riffdb_storage_api::StoredCommandCapsuleV1>, StorageError> {
        if self
            .commits_first_seq
            .is_none_or(|first| sequence.get() < first)
        {
            return Ok(None);
        }
        match command_member_at(&self.commits, &self.events, sequence) {
            Ok(member) => Ok(member.map(|value| value.into_base())),
            Err(error) if error.kind() == StorageErrorKind::CorruptData => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn get_provenance(
        &self,
        id: riffdb_types::ProvenanceId,
    ) -> Result<Option<riffdb_storage_api::StoredProvenanceRecordV1>, StorageError> {
        let key = keys::encode_provenance_key(id);
        let Some(raw) = self
            .provenance
            .get(key.as_slice())
            .map_err(precommit_storage_error)?
        else {
            return Ok(None);
        };
        let bytes = raw.value();
        match decoded(codec::decode_provenance_record_v1(bytes)) {
            Ok(record) => Ok((record.provenance_id() == id).then_some(record)),
            Err(_) => {
                let locator = match decoded(codec::decode_command_locator_v1(bytes)) {
                    Ok(locator) => locator,
                    Err(_) => return Ok(None),
                };
                Ok(self
                    .get_command_capsule(locator.commit_sequence())?
                    .map(|capsule| capsule.provenance().clone())
                    .filter(|record| record.provenance_id() == id))
            }
        }
    }

    fn get_terminal(
        &self,
        identity: &riffdb_storage_api::IdempotencyIdentity,
    ) -> Result<Option<IdempotencyRecordV1>, StorageError> {
        let key = identity.storage_key().map_err(|_| corrupt())?;
        let Some(raw) = self
            .idempotency
            .get(key.as_bytes())
            .map_err(precommit_storage_error)?
        else {
            return Ok(None);
        };
        match decoded(codec::decode_idempotency_record_v1(raw.value())) {
            Ok(IdempotencyRecordV1::CommandLocator(locator)) => Ok(self
                .get_command_capsule(locator.commit_sequence())?
                .map(|capsule| IdempotencyRecordV1::StoredOutcome(capsule.outcome().clone()))
                .filter(|record| {
                    matches!(record, IdempotencyRecordV1::StoredOutcome(outcome)
                        if outcome.identity() == identity)
                })),
            Ok(value) => Ok(Some(value)),
            Err(_) => Ok(None),
        }
    }

    pub(super) fn outcome_graph_is_reciprocal(
        &self,
        outcome: &riffdb_storage_api::StoredOutcomeV1,
    ) -> Result<bool, StorageError> {
        let Some(commit) = self.get_commit(outcome.commit_sequence())? else {
            if crate::retention::sequence_covered_by_watermark(
                outcome.commit_sequence().get(),
                self.retention_watermark,
            ) {
                return Ok(self.get_provenance(outcome.provenance_id())?.is_some_and(
                    |provenance| {
                        provenance.commit_sequence() == outcome.commit_sequence()
                            && provenance.identity() == outcome.identity()
                    },
                ));
            }
            return Ok(false);
        };
        let Some(provenance) = self.get_provenance(outcome.provenance_id())? else {
            return Ok(false);
        };
        Ok(outcome_matches_commit(outcome, &commit)
            && provenance_matches(outcome, &commit, &provenance))
    }

    pub(super) fn provenance_graph_is_reciprocal(
        &self,
        provenance: &riffdb_storage_api::StoredProvenanceRecordV1,
    ) -> Result<bool, StorageError> {
        let Some(commit) = self.get_commit(provenance.commit_sequence())? else {
            if crate::retention::sequence_covered_by_watermark(
                provenance.commit_sequence().get(),
                self.retention_watermark,
            ) {
                return Ok(self
                    .get_terminal(provenance.identity())?
                    .is_some_and(|record| {
                        matches!(record, IdempotencyRecordV1::StoredOutcome(_))
                    }));
            }
            return Ok(false);
        };
        let Some(IdempotencyRecordV1::StoredOutcome(outcome)) =
            self.get_terminal(provenance.identity())?
        else {
            return Ok(false);
        };
        Ok(provenance_matches(&outcome, &commit, provenance))
    }
}
