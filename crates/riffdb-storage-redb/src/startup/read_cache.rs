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
    pub(super) audit: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) audit_by_request: ReadOnlyTable<&'static [u8], &'static [u8]>,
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
        let audit = transaction.open_table(AUDIT).map_err(table_error)?;
        let audit_by_request = transaction
            .open_table(AUDIT_BY_REQUEST)
            .map_err(table_error)?;
        Ok(Self {
            retention_watermark,
            commits_first_seq,
            idempotency_pending_empty,
            commits,
            events,
            idempotency,
            idempotency_pending,
            provenance,
            audit,
            audit_by_request,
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

    fn decode_audit_bytes(
        &self,
        segments: &SegmentMemo,
        encoded: &[u8],
    ) -> Result<
        riffdb_storage_api::EncodedPageItem<riffdb_storage_api::StoredAdministrationAuditRecordV1>,
        StorageError,
    > {
        codec::decode_administration_audit_with_segment_decoder(
            encoded,
            &self.commits,
            &self.events,
            |row| segments.decode(row),
        )
    }

    fn service_audit_request_index_exists(
        &self,
        request_id: riffdb_types::RequestId,
        sequence: riffdb_types::AdministrationSequence,
    ) -> Result<bool, StorageError> {
        let key = keys::encode_audit_by_request_key(request_id, sequence);
        let Some(value) = self
            .audit_by_request
            .get(key.as_slice())
            .map_err(precommit_storage_error)?
        else {
            return Ok(false);
        };
        let index = match decoded(codec::decode_service_audit_request_index_v1(value.value())) {
            Ok(value) => value,
            Err(_) => return Ok(false),
        };
        Ok(index.request_id() == request_id && index.administration_sequence() == sequence)
    }

    fn service_link_is_valid(
        &self,
        transaction: &ReadTransaction,
        segments: &SegmentMemo,
        record: &riffdb_storage_api::StoredServiceAuditRecordV1,
    ) -> Result<bool, StorageError> {
        if let riffdb_types::ServiceAuditLinkV1::Command {
            commit_sequence,
            provenance_id,
        } = record.link()
            && self
                .commits_first_seq
                .is_none_or(|first| commit_sequence.get() < first)
        {
            if record.phase() != riffdb_types::ServiceAuditPhaseV1::Succeeded
                || !matches!(
                    record.operation(),
                    riffdb_types::ServiceOperationV1::ExecuteCommand
                        | riffdb_types::ServiceOperationV1::ResolveCommandOutcome
                        | riffdb_types::ServiceOperationV1::RecoverCommandOutcome
                )
            {
                return Ok(false);
            }
            if !crate::retention::sequence_covered_by_watermark(
                commit_sequence.get(),
                self.retention_watermark,
            ) {
                return Ok(false);
            }
            let prov_key = keys::encode_provenance_key(provenance_id);
            let Some(raw) = self
                .provenance
                .get(prov_key.as_slice())
                .map_err(precommit_storage_error)?
            else {
                return Ok(false);
            };
            return match decoded(codec::decode_provenance_record_v1(raw.value())) {
                Ok(provenance) => Ok(provenance.provenance_id() == provenance_id
                    && provenance.commit_sequence() == commit_sequence),
                Err(_) => Ok(
                    get_provenance_remembering(transaction, segments, provenance_id)?
                        .is_some_and(|provenance| provenance.commit_sequence() == commit_sequence),
                ),
            };
        }
        service_link_is_valid(transaction, segments, record)
    }

    fn service_lifecycle_is_reciprocal(
        &self,
        transaction: &ReadTransaction,
        segments: &SegmentMemo,
        target: &riffdb_storage_api::StoredServiceAuditRecordV1,
    ) -> Result<bool, StorageError> {
        let prefix = keys::encode_audit_by_request_prefix(target.request_id());
        let mut lifecycle = None;
        let mut target_seen = false;
        let mut retirement_seen = false;
        let mut terminal_control_link = None;
        let scan = self
            .audit_by_request
            .range((Included(prefix.as_slice()), Unbounded))
            .map_err(precommit_storage_error)?;
        for (visited, entry) in scan.enumerate() {
            let (physical_key, index_value) = entry.map_err(precommit_storage_error)?;
            if !physical_key.value().starts_with(prefix.as_slice()) {
                break;
            }
            if visited == crate::promotion_cutover::MAX_PROMOTION_REQUEST_INDEX_ROWS {
                return Ok(false);
            }
            let Ok((request_id, sequence)) =
                keys::decode_audit_by_request_key(physical_key.value())
            else {
                return Ok(false);
            };
            if request_id != target.request_id() {
                return Ok(false);
            }
            let Ok(index_row) = decoded(codec::decode_service_audit_request_index_v1(
                index_value.value(),
            )) else {
                return Ok(false);
            };
            if index_row.request_id() != request_id
                || index_row.administration_sequence() != sequence
            {
                return Ok(false);
            }
            let record = if sequence == target.administration_sequence() {
                // `target` was just decoded from `AUDIT` at `sequence` on this
                // exact pinned ReadTransaction; avoid a redundant lookup + decode.
                riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(target.clone())
            } else {
                let audit_key = keys::encode_audit_key(sequence);
                let Some(audit_value) = self
                    .audit
                    .get(audit_key.as_slice())
                    .map_err(precommit_storage_error)?
                else {
                    return Ok(false);
                };
                let Ok(record) = decoded(self.decode_audit_bytes(segments, audit_value.value()))
                else {
                    return Ok(false);
                };
                record
            };
            if record.administration_sequence() != sequence {
                return Ok(false);
            }
            if let riffdb_storage_api::StoredAdministrationAuditRecordV1::PromotionRetirement(
                retirement,
            ) = &record
            {
                if retirement_seen
                    || retirement.request_id() != target.request_id()
                    || terminal_control_link != Some(retirement.control_sequence())
                    || !crate::promotion_cutover::retirement_is_exact(
                        retirement,
                        &self.audit,
                        &self.audit_by_request,
                    )?
                {
                    return Ok(false);
                }
                retirement_seen = true;
                continue;
            }
            let riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(record) = record
            else {
                return Ok(false);
            };
            if record.request_id() != target.request_id() || retirement_seen {
                return Ok(false);
            }
            if record.phase() == riffdb_types::ServiceAuditPhaseV1::Succeeded
                && record.operation() == riffdb_types::ServiceOperationV1::PromoteFollower
                && let riffdb_types::ServiceAuditLinkV1::ControlPlane {
                    administration_sequence,
                } = record.link()
            {
                terminal_control_link = Some(administration_sequence);
            }
            target_seen |= record.administration_sequence() == target.administration_sequence()
                && record == *target;
            if !self.service_link_is_valid(transaction, segments, &record)? {
                return Ok(false);
            }
            lifecycle = Some(match lifecycle {
                None if record.phase() == riffdb_types::ServiceAuditPhaseV1::Started => {
                    ObservedServiceLifecycle::Started {
                        started: record,
                        terminal_seen: false,
                    }
                }
                None if record.principal().is_some()
                    && record.link() == riffdb_types::ServiceAuditLinkV1::None
                    && matches!(
                        record.phase(),
                        riffdb_types::ServiceAuditPhaseV1::Denied
                            | riffdb_types::ServiceAuditPhaseV1::Cancelled
                            | riffdb_types::ServiceAuditPhaseV1::Failed
                    ) =>
                {
                    ObservedServiceLifecycle::Standalone
                }
                None if record.principal().is_some()
                    && record.operation()
                        == riffdb_types::ServiceOperationV1::ApplyContractMigration
                    && record.phase() == riffdb_types::ServiceAuditPhaseV1::Succeeded
                    && matches!(
                        record.link(),
                        riffdb_types::ServiceAuditLinkV1::ControlPlane {
                            administration_sequence
                        } if administration_sequence == record.administration_sequence()
                    ) =>
                {
                    ObservedServiceLifecycle::Standalone
                }
                Some(ObservedServiceLifecycle::Started {
                    started,
                    terminal_seen: false,
                }) if record.administration_sequence() > started.administration_sequence()
                    && record.phase() != riffdb_types::ServiceAuditPhaseV1::Started
                    && service_audit_common_matches(&started, &record) =>
                {
                    ObservedServiceLifecycle::Started {
                        started,
                        terminal_seen: true,
                    }
                }
                Some(ObservedServiceLifecycle::Standalone)
                | Some(ObservedServiceLifecycle::Started {
                    terminal_seen: true,
                    ..
                })
                | Some(ObservedServiceLifecycle::Started {
                    terminal_seen: false,
                    ..
                })
                | None => return Ok(false),
            });
        }
        Ok(target_seen && lifecycle.is_some())
    }

    pub(super) fn inspect_audit_row_cached<O: EvidenceAuditReadOwnerV1>(
        &self,
        transaction: &ReadTransaction,
        context: &StructuralInspectContext<'_, O>,
        index: u64,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<StructuralFinding>, StorageError> {
        let Ok(sequence) = keys::decode_audit_key(key) else {
            return Ok(Some(authoritative(StructuralFindingCode::MalformedRecord)));
        };
        if context
            .engine
            .checked_native_origin_row(transaction, key, value)?
        {
            return Ok(
                if index
                    .checked_add(1)
                    .and_then(riffdb_types::AdministrationSequence::new)
                    == Some(sequence)
                {
                    None
                } else {
                    Some(authoritative(StructuralFindingCode::SequenceDiscontinuity))
                },
            );
        }
        let record = match decoded(self.decode_audit_bytes(context.segments, value)) {
            Ok(value) => value,
            Err(code) => return Ok(Some(authoritative(code))),
        };
        if index
            .checked_add(1)
            .and_then(riffdb_types::AdministrationSequence::new)
            != Some(sequence)
            || record.administration_sequence() != sequence
        {
            return Ok(Some(authoritative(
                StructuralFindingCode::SequenceDiscontinuity,
            )));
        }
        if let riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(record) = record {
            let finding =
                if !self.service_audit_request_index_exists(record.request_id(), sequence)? {
                    Some(authoritative(StructuralFindingCode::MissingCrossLink))
                } else if !self.service_lifecycle_is_reciprocal(
                    transaction,
                    context.segments,
                    &record,
                )? {
                    Some(authoritative(StructuralFindingCode::CrossLinkMismatch))
                } else {
                    None
                };
            return Ok(finding);
        }
        inspect_audit_row_with_owner(
            transaction,
            context.publication_audits,
            context.segments,
            index,
            key,
            value,
            context.engine,
        )
    }

    pub(super) fn inspect_audit_by_request_row_cached(
        &self,
        transaction: &ReadTransaction,
        segments: &SegmentMemo,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<StructuralFinding>, StorageError> {
        let Ok((request_id, sequence)) = keys::decode_audit_by_request_key(key) else {
            return Ok(Some(authoritative(StructuralFindingCode::MalformedRecord)));
        };
        let index = match decoded(codec::decode_service_audit_request_index_v1(value)) {
            Ok(value) => value,
            Err(code) => return Ok(Some(authoritative(code))),
        };
        if index.request_id() != request_id || index.administration_sequence() != sequence {
            return Ok(Some(authoritative(
                StructuralFindingCode::CrossLinkMismatch,
            )));
        }
        let audit_key = keys::encode_audit_key(sequence);
        let audit = match self
            .audit
            .get(audit_key.as_slice())
            .map_err(precommit_storage_error)?
        {
            Some(raw) => decoded(self.decode_audit_bytes(segments, raw.value())).map(Some),
            None => Ok(None),
        };
        let record = match audit {
            Ok(Some(riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(record)))
                if record.request_id() == request_id
                    && record.administration_sequence() == sequence =>
            {
                record
            }
            Ok(Some(
                riffdb_storage_api::StoredAdministrationAuditRecordV1::PromotionRetirement(record),
            )) if record.request_id() == request_id
                && record.administration_sequence() == sequence =>
            {
                return Ok((!crate::promotion_cutover::retirement_is_exact(
                    &record,
                    &self.audit,
                    &self.audit_by_request,
                )?)
                .then(|| authoritative(StructuralFindingCode::CrossLinkMismatch)));
            }
            Ok(Some(_)) => {
                return Ok(Some(authoritative(
                    StructuralFindingCode::CrossLinkMismatch,
                )));
            }
            Ok(None) | Err(_) => {
                return Ok(Some(authoritative(StructuralFindingCode::MissingCrossLink)));
            }
        };
        Ok(
            (!self.service_link_is_valid(transaction, segments, &record)?)
                .then(|| authoritative(StructuralFindingCode::CrossLinkMismatch)),
        )
    }
}
