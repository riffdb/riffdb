//! Snapshot-bound access to disposable decoded command payloads.
use super::*;
use crate::command_locator_read;
use crate::transient::CommandDerivedLocator;
#[cfg(test)]
use crate::transient::TransientIndexes;
use riffdb_storage_api::{
    CommandDerivedIndexKindV1, StoredCommandCapsuleV2, StoredCommandSegmentV1,
    StoredServiceAuditRecordV1,
};

impl RedbOperationalPorts {
    pub(crate) fn database_path(&self) -> &Path {
        &self.shared.path
    }

    pub(crate) fn pending_outbox_delivery_count(&self) -> Result<u64, StorageError> {
        let _lease = self.acquire_indexed_read_lease()?;
        let indexes = self
            .shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        match &*indexes {
            TransientIndexState::Ready(indexes) => indexes
                .undelivered_outbox_count()
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable)),
            _ => Err(storage_error(StorageErrorKind::Unavailable)),
        }
    }

    fn locator_scope(&self) -> Option<u64> {
        Some(self.shared.locator_cache_scope)
    }

    /// One exact command locator in a freshly pinned composite view
    /// (ADR-0420 decision 4). Absence answers for that view.
    pub(crate) fn command_derived_member(
        &self,
        kind: CommandDerivedIndexKindV1,
        key: &[u8],
    ) -> Result<Option<(Arc<StoredCommandSegmentV1>, CommandDerivedLocator)>, StorageError> {
        let access = self.begin_composite_read()?;
        command_locator_read::command_member(&access, self.locator_scope(), kind, key)
    }

    pub(crate) fn indexed_command_at(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommandCapsuleV2>, StorageError> {
        let access = self.begin_composite_read()?;
        command_locator_read::command_at(&access, self.locator_scope(), sequence)
    }

    pub(crate) fn indexed_command_audit(
        &self,
        sequence: AdministrationSequence,
    ) -> Result<Option<StoredServiceAuditRecordV1>, StorageError> {
        let access = self.begin_composite_read()?;
        command_locator_read::command_audit(&access, self.locator_scope(), sequence)
    }

    pub(crate) fn indexed_command_audit_at_access(
        &self,
        access: &RedbReadAccess,
        sequence: AdministrationSequence,
    ) -> Result<Option<StoredServiceAuditRecordV1>, StorageError> {
        command_locator_read::command_audit(access, self.locator_scope(), sequence)
    }
}

impl RedbWriteAccess {
    /// One exact command locator in this writer's own view: its staged
    /// suffix, the published overlay and its redb root.
    pub(crate) fn command_derived_member(
        &self,
        kind: riffdb_storage_api::CommandDerivedIndexKindV1,
        exact_key: &[u8],
    ) -> Result<Option<(Arc<StoredCommandSegmentV1>, CommandDerivedLocator)>, StorageError> {
        command_locator_read::command_member(
            self,
            Some(self.shared.locator_cache_scope),
            kind,
            exact_key,
        )
    }

    pub(crate) fn command_audit_record(
        &self,
        sequence: riffdb_types::AdministrationSequence,
    ) -> Result<Option<riffdb_storage_api::StoredServiceAuditRecordV1>, StorageError> {
        command_locator_read::command_audit(self, Some(self.shared.locator_cache_scope), sequence)
    }
}

#[cfg(test)]
impl RedbOperationalPorts {
    fn install_payload_fixture(&self, segment: &Arc<StoredCommandSegmentV1>, encoded: &[u8]) {
        // One direct receipt covers the planted segment, its derived locator
        // rows and its allocator.
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &self.shared.database,
            crate::RedbCommitProfile::Standard,
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )
        .unwrap();
        let key = crate::keys::encode_application_sequence_key(segment.first_commit_sequence());
        write
            .open_table(crate::layout::COMMITS)
            .unwrap()
            .insert(key.as_slice(), encoded)
            .unwrap();
        crate::command_locators::insert_segment_rows(
            write.command_locator_transaction(),
            &crate::command_locators::segment_rows(segment).unwrap(),
        )
        .unwrap();
        let allocator = crate::codec::encode_application_sequence_allocator_v1(
            riffdb_storage_api::ApplicationSequenceAllocator::Next(
                segment.last_commit_sequence().checked_next().unwrap(),
            ),
        )
        .unwrap();
        write
            .open_table(crate::layout::META)
            .unwrap()
            .insert(
                crate::layout::META_APPLICATION_SEQUENCE,
                allocator.as_bytes(),
            )
            .unwrap();
        write.finish().unwrap().commit_for_test().unwrap();
        self.shared.republish_test_root().unwrap();
    }

    pub(crate) fn assert_private_epoch_resolves_every_command_audit(
        &self,
        published: Arc<StoredCommandSegmentV1>,
        encoded: &[u8],
        staged: Arc<StoredCommandSegmentV1>,
        staged_encoded: riffdb_storage_api::CanonicalStoredEnvelopeV1,
    ) {
        self.install_payload_fixture(&published, encoded);
        let epoch = self.begin_deferred_epoch().unwrap();
        let access = epoch.begin_write().unwrap();
        let raw = staged_encoded.as_bytes().len();
        assert!(
            access
                .put_command_segment_value(
                    crate::keys::encode_application_sequence_key(staged.first_commit_sequence())
                        .to_vec(),
                    staged_encoded,
                    crate::history_stub::SegmentSummary::of(&staged).unwrap(),
                    &crate::command_locators::manifest_rows(&staged),
                    staged.commands().len(),
                    raw,
                )
                .unwrap()
        );
        // Query the tail first, then every earlier audit in the same newest
        // private segment. No durable publication supplies these records.
        let expected = staged
            .commands()
            .iter()
            .rev()
            .flat_map(|command| {
                [
                    command.base().terminal_audit(),
                    command.base().started_audit(),
                ]
            })
            .cloned()
            .collect::<Vec<_>>();
        let actual = expected
            .iter()
            .map(|audit| access.command_audit_record(audit.administration_sequence()))
            .collect::<Vec<_>>();
        let absent = access
            .command_audit_record(riffdb_types::AdministrationSequence::new(u64::MAX).unwrap());
        let predecessor = published.commands()[0].base().started_audit();
        let prior = access.command_audit_record(predecessor.administration_sequence());
        let _ = access.abort();
        assert_eq!(absent.unwrap(), None, "an absent audit stays absent");
        assert_eq!(
            prior.unwrap(),
            Some(predecessor.clone()),
            "published predecessor authority is preserved"
        );
        for (found, expected) in actual.into_iter().zip(expected) {
            assert_eq!(
                found.unwrap(),
                Some(expected),
                "every private command-owned audit remains exactly resolvable"
            );
        }
    }

    pub(crate) fn assert_locator_reads_resolve_the_installed_segment(
        &self,
        segment: Arc<StoredCommandSegmentV1>,
        encoded: &[u8],
    ) {
        self.install_payload_fixture(&segment, encoded);
        for _ in 0..2 {
            assert_eq!(
                self.indexed_command_at(segment.first_commit_sequence())
                    .unwrap(),
                Some(segment.commands()[0].clone())
            );
        }
        let entry = segment
            .manifest()
            .entries()
            .iter()
            .find(|entry| entry.kind() == CommandDerivedIndexKindV1::Provenance)
            .unwrap();
        let (found, _) = self
            .command_derived_member(entry.kind(), entry.exact_key())
            .unwrap()
            .unwrap();
        assert_eq!(found.segment_digest(), segment.segment_digest());
        let audit = segment.commands()[0].base().started_audit();
        assert_eq!(
            self.indexed_command_audit(audit.administration_sequence())
                .unwrap(),
            Some(audit.clone())
        );
        let pin = self.begin_composite_read().unwrap();
        assert_eq!(
            self.indexed_command_audit_at_access(&pin, audit.administration_sequence())
                .unwrap(),
            Some(audit.clone())
        );
    }

    /// A seeded payload whose bytes differ from the view's durable row is
    /// never served: the lookup decodes the durable row itself.
    pub(crate) fn assert_foreign_seed_is_never_served(
        &self,
        durable: Arc<StoredCommandSegmentV1>,
        encoded: &[u8],
        foreign: Arc<StoredCommandSegmentV1>,
        foreign_bytes: Arc<[u8]>,
    ) {
        self.install_payload_fixture(&durable, encoded);
        let first = durable.first_commit_sequence();
        assert_eq!(foreign.first_commit_sequence(), first);
        command_locator_read::seed_payload(self.shared.locator_cache_scope, foreign, foreign_bytes)
            .unwrap();
        assert_eq!(
            self.indexed_command_at(first).unwrap(),
            Some(durable.commands()[0].clone())
        );
        let entry = &durable.manifest().entries()[0];
        let (found, _) = self
            .command_derived_member(entry.kind(), entry.exact_key())
            .unwrap()
            .unwrap();
        assert_eq!(found.segment_digest(), durable.segment_digest());
    }

    /// A pinned view keeps its original segment while a later root holds a
    /// corrupt successor, which no cache hit may hide from a new pin.
    pub(crate) fn assert_cached_payload_never_hides_successor_corruption(
        &self,
        segment: Arc<StoredCommandSegmentV1>,
        encoded: &[u8],
    ) {
        self.install_payload_fixture(&segment, encoded);
        let first = segment.first_commit_sequence();
        assert_eq!(
            self.indexed_command_at(first).unwrap(),
            Some(segment.commands()[0].clone())
        );
        let pinned = self.begin_composite_read().unwrap();
        let write = self.shared.database.begin_write().unwrap();
        let key = crate::keys::encode_application_sequence_key(first);
        write
            .open_table(crate::layout::COMMITS)
            .unwrap()
            .insert(key.as_slice(), b"corrupt successor".as_slice())
            .unwrap();
        self.shared.commit_durable(write).unwrap();
        self.shared.republish_test_root().unwrap();
        assert_eq!(
            command_locator_read::command_at(&pinned, self.locator_scope(), first).unwrap(),
            Some(segment.commands()[0].clone()),
            "the pinned view keeps its original row"
        );
        assert_eq!(
            self.indexed_command_at(first).unwrap_err().kind(),
            StorageErrorKind::CorruptData,
            "cached old payload must not hide successor corruption"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: END-007, END-008
    #[test]
    fn delivery_cardinality_never_rebuilds_or_turns_an_unknown_index_into_zero() {
        let directory = crate::test_path::ScopedDirectory::new("outbox-count-only");
        let store = RedbStore::open(directory.join("db.redb")).unwrap();
        let ports = RedbOperationalPorts {
            shared: store.shared,
        };
        assert_eq!(
            ports
                .shared_ports()
                .pending_outbox_delivery_count()
                .unwrap_err()
                .kind(),
            StorageErrorKind::Unavailable
        );
        assert!(matches!(
            *ports.shared.transient_indexes.read().unwrap(),
            TransientIndexState::Dormant
        ));
        *ports.shared.transient_indexes.write().unwrap() =
            TransientIndexState::Ready(TransientIndexes::default());
        assert_eq!(
            ports
                .shared_ports()
                .pending_outbox_delivery_count()
                .unwrap(),
            0
        );
        *ports.shared.transient_indexes.write().unwrap() = TransientIndexState::Invalid;
        assert_eq!(
            ports
                .shared_ports()
                .pending_outbox_delivery_count()
                .unwrap_err()
                .kind(),
            StorageErrorKind::Unavailable
        );
        assert!(matches!(
            *ports.shared.transient_indexes.read().unwrap(),
            TransientIndexState::Invalid
        ));
    }
}
