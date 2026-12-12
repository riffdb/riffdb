//! Budgeted provider input from the same immutable captured source root.
// req: OQ-040
use super::RedbOwnedSnapshot;
use crate::journal::JournalTable;
use crate::store::ProviderSourceBytesV1;
use riffdb_storage_api::{EntityTarget, StorageError};
use riffdb_types::exact_provider_budget_v1::ProviderBudget;

impl RedbOwnedSnapshot {
    /// Admit an immutable encoded provider input before copying storage bytes.
    /// The ordinary durable semantic decoder remains required; this does not
    /// grant writer authority or reopen a newer read view.
    #[doc(hidden)]
    pub fn read_provider_entity_bytes_v1(
        &self,
        target: &EntityTarget,
        budget: &ProviderBudget,
    ) -> Result<Option<ProviderSourceBytesV1>, StorageError> {
        self.verify_snapshot_custody()?;
        self.access
            .read_provider_value_v1(JournalTable::Entities, target.key().as_bytes(), budget)
    }
}

impl RedbOwnedSnapshot {
    /// Admit encoded partition input at the original bounded scan ceiling.
    /// Decoding, identity checks and page semantics remain required separately.
    #[doc(hidden)]
    pub fn read_provider_entity_partition_bytes_v1(
        &self,
        request: &riffdb_storage_api::AuthoritativeEntityPartitionScanRequest,
        budget: &ProviderBudget,
    ) -> Result<crate::store::ProviderSourcePageBytesV1, StorageError> {
        self.verify_snapshot_custody()?;
        // Prefix and range metadata are scratch, separate from retained rows.
        let scratch = budget
            .reserve(32 * 1024)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        let upper = super::exclusive_prefix_end(request.prefix()).ok_or_else(super::corrupt)?;
        let start = request
            .after()
            .map_or(request.prefix(), riffdb_types::EntityKey::as_bytes);
        let result = self.access.read_provider_range_v1(
            JournalTable::Entities,
            (start, &upper),
            usize::from(request.limit().get()) + 2,
            budget,
        );
        drop(upper);
        drop(scratch);
        result
    }

    /// Admit encoded index input at the existing inspected-entry ceiling.
    /// Normal partition, semantic and canonical-key verification remain required.
    #[doc(hidden)]
    pub fn read_provider_index_scan_bytes_v1(
        &self,
        request: &riffdb_storage_api::AuthoritativeIndexScanRequest,
        budget: &ProviderBudget,
    ) -> Result<crate::store::ProviderSourcePageBytesV1, StorageError> {
        self.verify_snapshot_custody()?;
        let scratch = budget
            .reserve(32 * 1024)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        let prefix = request.target().prefix().as_bytes();
        let upper = super::exclusive_prefix_end(prefix).ok_or_else(super::corrupt)?;
        let start = request
            .after()
            .map_or(prefix, riffdb_types::IndexEntryKey::as_bytes);
        let result = self.access.read_provider_range_v1(
            JournalTable::SecondaryIndexes,
            (start, &upper),
            riffdb_storage_api::MAX_INDEX_SCAN_INSPECTED_ENTRIES + 1,
            budget,
        );
        drop(upper);
        drop(scratch);
        result
    }
}

impl RedbOwnedSnapshot {
    /// Reconstruct one admitted provider entity from this same captured root.
    /// Normal target identity and durable semantic validation remain mandatory.
    #[doc(hidden)]
    pub fn read_provider_entity_record_v1(
        &self,
        target: &EntityTarget,
        budget: &ProviderBudget,
    ) -> Result<Option<riffdb_storage_api::AdmittedProviderEntityRecordV1>, StorageError> {
        self.verify_snapshot_custody()?;
        #[cfg(feature = "test-fixtures")]
        crate::owned_snapshot::observe_entity_materialization(target, None);
        let Some(bytes) = self.read_provider_entity_bytes_v1(target, budget)? else {
            return Ok(None);
        };
        let record = riffdb_storage_api::decode_provider_entity_record_admitted_v1(&bytes, budget)
            .map_err(provider_decode_error)?;
        if record.target() != target {
            return Err(super::corrupt());
        }
        Ok(Some(record))
    }
}

impl RedbOwnedSnapshot {
    /// Reconstruct and validate the existing bounded entity page on this root.
    /// Page metadata and semantic copies are admitted before construction. The
    /// caller must have validated this captured root's frontier through the
    /// ordinary source capture; an uninitialized frontier cache is refused.
    #[doc(hidden)]
    pub fn read_provider_entity_partition_records_v1(
        &self,
        request: &riffdb_storage_api::AuthoritativeEntityPartitionScanRequest,
        budget: &ProviderBudget,
    ) -> Result<riffdb_storage_api::AdmittedProviderEntityPartitionPageV1, StorageError> {
        self.verify_snapshot_custody()?;
        use riffdb_storage_api::{
            AuthoritativeEntityPartitionScanPage, EncodedContentCharge, EncodedPageItem,
            StoredEntityRecordV1,
        };
        let wanted = usize::from(request.limit().get());
        // Each copied row has a bounded entity key and lineage plus inline
        // record/item storage. The extra per-row slack covers allocator headers
        // and temporary identity/page-validation metadata; canonical payloads
        // retain their separately admitted original data owners.
        let per_row = 2 * riffdb_types::MAX_KEY_BYTES
            + 4096
            + 4 * std::mem::size_of::<EncodedPageItem<StoredEntityRecordV1>>();
        let maximum = wanted
            .checked_mul(per_row)
            .and_then(|bytes| bytes.checked_add(32 * 1024))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(super::corrupt)?;
        let work = budget
            .reserve(maximum)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        let validated_head = match &self.access {
            crate::store::RedbReadAccess::Current(root)
            | crate::store::RedbReadAccess::Durable(root) => {
                root.cached_provider_snapshot_head_v1()
            }
            crate::store::RedbReadAccess::Composite(view) => {
                view.cached_provider_snapshot_head_v1()
            }
        }
        .ok_or_else(|| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        let application_head = validated_head.map_or(
            riffdb_types::FrontierPosition::BeforeFirst,
            riffdb_types::FrontierPosition::AppliedThrough,
        );
        let bytes = self.read_provider_entity_partition_bytes_v1(request, budget)?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(wanted)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        let mut encoded_bytes = 0usize;
        let mut has_more = false;
        for row in bytes.iter() {
            let (physical_key, encoded) = &**row;
            if request
                .after()
                .is_some_and(|after| physical_key.as_ref() == after.as_bytes())
            {
                continue;
            }
            if records.len() == wanted {
                has_more = true;
                break;
            }
            let record =
                riffdb_storage_api::decode_provider_entity_record_admitted_v1(encoded, budget)
                    .map_err(provider_decode_error)?;
            if record.target().key().as_bytes() != physical_key.as_ref() {
                return Err(super::corrupt());
            }
            let charge = EncodedContentCharge::new(encoded.len()).ok_or_else(super::corrupt)?;
            let next_bytes = encoded_bytes
                .checked_add(charge.get())
                .ok_or_else(super::corrupt)?;
            if next_bytes > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
                if records.is_empty() {
                    return Err(super::storage_error(
                        riffdb_storage_api::StorageErrorKind::LimitExceeded,
                    ));
                }
                has_more = true;
                break;
            }
            encoded_bytes = next_bytes;
            records.push(EncodedPageItem::new((*record).clone(), charge));
        }
        drop(bytes);
        let page =
            AuthoritativeEntityPartitionScanPage::new(request, application_head, records, has_more)
                .map_err(super::value_error)?;
        work.commit_value(page)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))
    }
}

/// One budget-owned page of candidate keys; no entity payload is copied.
#[doc(hidden)]
type ProviderEntityKeyPageV1 = riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<(
    Vec<riffdb_types::EntityKey>,
    bool,
)>;

impl RedbOwnedSnapshot {
    /// Enumerates only bounded entity keys on the same captured root used for
    /// authority evaluation. The boolean indicates another key after the page.
    #[doc(hidden)]
    pub fn read_provider_entity_partition_keys_v1(
        &self,
        request: &riffdb_storage_api::AuthoritativeEntityPartitionScanRequest,
        budget: &ProviderBudget,
    ) -> Result<ProviderEntityKeyPageV1, StorageError> {
        self.verify_snapshot_custody()?;
        use riffdb_storage_api::StorageErrorKind;
        use riffdb_types::EntityKey;
        let unavailable = || super::storage_error(StorageErrorKind::Unavailable);
        let wanted = usize::from(request.limit().get());
        let per_key = 2 * riffdb_types::MAX_KEY_BYTES + std::mem::size_of::<EntityKey>() + 128;
        let allowance = (wanted * per_key + 32 * 1024) as u64;
        let work = budget.reserve(allowance).map_err(|_| unavailable())?;
        let upper = super::exclusive_prefix_end(request.prefix()).ok_or_else(super::corrupt)?;
        let after = request.after().map(EntityKey::as_bytes);
        let mut keys = Vec::with_capacity(wanted);
        let mut has_next = false;
        self.access.visit_provider_range_v1(
            JournalTable::Entities,
            (after.unwrap_or(request.prefix()), &upper),
            wanted + 2,
            |physical, _| {
                if after == Some(physical) {
                    return Ok(true);
                }
                if keys.len() == wanted {
                    has_next = true;
                    return Ok(false);
                }
                if physical.len() > riffdb_types::MAX_KEY_BYTES
                    || !physical.starts_with(request.prefix())
                {
                    return Err(super::corrupt());
                }
                let key = EntityKey::from_bytes(physical.to_vec()).map_err(|_| super::corrupt())?;
                if key.entity_type_id() != request.entity() {
                    return Err(super::corrupt());
                }
                keys.push(key);
                Ok(true)
            },
        )?;
        drop(upper);
        work.commit_value((keys, has_next))
            .map_err(|_| unavailable())
    }
}

pub(super) fn provider_decode_error(
    error: riffdb_storage_api::ProviderRecordDecodeErrorV1,
) -> StorageError {
    match error {
        riffdb_storage_api::ProviderRecordDecodeErrorV1::AdmissionUnavailable => {
            super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable)
        }
        riffdb_storage_api::ProviderRecordDecodeErrorV1::Codec(error) => {
            crate::error::codec_error(error)
        }
    }
}

impl RedbOwnedSnapshot {
    pub(super) fn with_borrowed_entity_v1<T>(
        &self,
        target: &EntityTarget,
        decode: impl FnOnce(&[u8]) -> Result<T, StorageError>,
    ) -> Result<Option<T>, StorageError> {
        self.verify_snapshot_custody()?;
        #[cfg(feature = "test-fixtures")]
        crate::owned_snapshot::consume_transient_io_entity_read(target)?;
        let key = target.key().as_bytes();
        // The exact single-key interval in the pinned checkpoint/overlay view.
        let mut upper = key.to_vec();
        upper.push(0);
        let mut result = None;
        let mut decode = Some(decode);
        self.access.visit_provider_range_v1(
            JournalTable::Entities,
            (key, &upper),
            1,
            |physical, encoded| {
                if physical != key {
                    return Err(super::corrupt());
                }
                result = Some(decode.take().ok_or_else(super::corrupt)?(encoded)?);
                Ok(false)
            },
        )?;
        Ok(result)
    }
}

impl riffdb_storage_api::ProviderPolicySourceReaderV1 for RedbOwnedSnapshot {
    fn read_provider_policy_fields_v1(
        &self,
        target: &EntityTarget,
        requested: &[riffdb_types::FieldId],
        budget: &ProviderBudget,
    ) -> Result<Option<riffdb_storage_api::AdmittedProviderPolicyFieldsV1>, StorageError> {
        let _work = budget
            .reserve(16 * 1024)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        self.with_borrowed_entity_v1(target, |encoded| {
            #[cfg(feature = "test-fixtures")]
            crate::owned_snapshot::observe_entity_materialization(target, Some(requested));
            riffdb_storage_api::decode_provider_policy_fields_admitted_v1(
                encoded, target, requested, budget,
            )
            .map_err(provider_decode_error)
        })
    }

    fn read_provider_policy_index_range_v1(
        &self,
        request: &riffdb_storage_api::SnapshotIndexRangeRequestV1,
        budget: &ProviderBudget,
    ) -> Result<
        riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
            riffdb_storage_api::ProviderPolicyIndexRangePageV1,
        >,
        StorageError,
    > {
        self.verify_snapshot_custody()?;
        use riffdb_storage_api::{
            EncodedContentCharge, EncodedPageItem, MAX_SCAN_PAGE_BYTES,
            ProviderPolicyIndexRangePageV1, SnapshotIndexDirectionV1,
        };
        // This private policy primitive has only forward callers. Refuse any
        // unsupported direction before reading or allocating.
        if request.direction() != SnapshotIndexDirectionV1::Forward {
            return Err(super::storage_error(
                riffdb_storage_api::StorageErrorKind::Unavailable,
            ));
        }
        let wanted = usize::from(request.limit().get());
        let maximum = (wanted + 2)
            .checked_mul(32 * 1024)
            .and_then(|bytes| bytes.checked_add(32 * 1024))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(super::corrupt)?;
        let work = budget
            .reserve(maximum)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))?;
        let mut upper = request.upper().to_vec();
        if request.upper_inclusive() {
            upper.push(0);
        }
        let mut entries = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        let mut has_more = false;
        self.access.visit_provider_range_v1(
            JournalTable::SecondaryIndexes,
            (request.after().unwrap_or(request.lower()), &upper),
            wanted + 2,
            |physical, encoded| {
                if request.after() == Some(physical)
                    || (!request.lower_inclusive() && physical == request.lower())
                    || (!request.upper_inclusive() && physical == request.upper())
                {
                    return Ok(true);
                }
                let decoded = riffdb_storage_api::decode_provider_policy_index_entry_admitted_v1(
                    encoded, budget,
                )
                .map_err(provider_decode_error)?;
                if decoded.key().as_bytes() != physical {
                    return Err(super::corrupt());
                }
                let next_bytes = encoded_bytes
                    .checked_add(encoded.len())
                    .ok_or_else(super::corrupt)?;
                if entries.len() == wanted || next_bytes > MAX_SCAN_PAGE_BYTES {
                    if entries.is_empty() {
                        return Err(super::storage_error(
                            riffdb_storage_api::StorageErrorKind::LimitExceeded,
                        ));
                    }
                    has_more = true;
                    return Ok(false);
                }
                let charge = EncodedContentCharge::new(encoded.len()).ok_or_else(super::corrupt)?;
                entries.push(EncodedPageItem::new((*decoded).clone(), charge));
                encoded_bytes = next_bytes;
                Ok(true)
            },
        )?;
        let page = ProviderPolicyIndexRangePageV1::new_policy(request, entries, has_more)
            .map_err(super::value_error)?;
        work.commit_value(page)
            .map_err(|_| super::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable))
    }
}
