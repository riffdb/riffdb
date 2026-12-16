//! Composite authoritative read view for ADR-0422 decision 3 pre-sync follower
//! checks: resolves in-flight batch mutations, over the committed journaled
//! suffix overlay, over redb's materialized `ReadTransaction`. Never exposed to
//! follower application reads.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use redb::{
    ReadOnlyTable, ReadTransaction, ReadableTable, TableDefinition, TableHandle, WriteTransaction,
};
use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N, MAX_CHANGELOG_FRAME_BYTES,
    StorageError, StorageErrorKind,
};

use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::layout::META;

/// Key into the follower's private unmaterialized suffix overlay.
/// Metadata keys (`namespace.metadata_key().is_some()`) are stored under
/// `META.name()` with their physical metadata key bytes; all other namespaces
/// use `(namespace.table(), mutation.key())`.
pub(crate) type OverlayKey = (&'static str, Box<[u8]>);
pub(crate) type OverlayMap = BTreeMap<OverlayKey, Option<Box<[u8]>>>;

/// Read-only view over authoritative physical tables used by follower receive
/// validation (`validate_received_prefixes`, `application_export_ledger`,
/// `check_predecessor`) across both `WriteTransaction` (Hardened/recovery) and
/// `FollowerOverlayView` (Standard pre-sync).
pub(crate) trait AuthoritativeReadView {
    fn get_table_row(
        &self,
        table: &'static str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError>;
    fn get_meta_row(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError>;
    fn has_any_in_range(
        &self,
        table: &'static str,
        start: &[u8],
        end: &[u8],
    ) -> Result<bool, StorageError>;
}

impl AuthoritativeReadView for WriteTransaction {
    fn get_table_row(
        &self,
        table: &'static str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(table);
        let opened = self.open_table(definition).map_err(table_error)?;
        Ok(opened
            .get(key)
            .map_err(precommit_storage_error)?
            .map(|row| row.value().to_vec()))
    }

    fn get_meta_row(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        let opened = self.open_table(META).map_err(table_error)?;
        Ok(opened
            .get(key)
            .map_err(precommit_storage_error)?
            .map(|row| row.value().to_vec()))
    }

    fn has_any_in_range(
        &self,
        table: &'static str,
        start: &[u8],
        end: &[u8],
    ) -> Result<bool, StorageError> {
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(table);
        let opened = self.open_table(definition).map_err(table_error)?;
        let found = opened
            .range(start..end)
            .map_err(precommit_storage_error)?
            .next()
            .transpose()
            .map_err(precommit_storage_error)?
            .is_some();
        Ok(found)
    }
}

type CachedByteTables = BTreeMap<&'static str, ReadOnlyTable<&'static [u8], &'static [u8]>>;

/// Three-layer composite view for Standard follower pre-sync validation:
/// `staged` (current in-flight batch) -> `suffix` (synced unmaterialized
/// journal suffix) -> `base` (materialized redb `ReadTransaction`).
pub(crate) struct FollowerOverlayView<'a> {
    base: &'a ReadTransaction,
    suffix: &'a OverlayMap,
    staged: &'a OverlayMap,
    byte_tables: RefCell<CachedByteTables>,
    meta_table: RefCell<Option<ReadOnlyTable<&'static str, &'static [u8]>>>,
}

impl<'a> FollowerOverlayView<'a> {
    pub(crate) fn new(
        base: &'a ReadTransaction,
        suffix: &'a OverlayMap,
        staged: &'a OverlayMap,
    ) -> Self {
        Self {
            base,
            suffix,
            staged,
            byte_tables: RefCell::new(BTreeMap::new()),
            meta_table: RefCell::new(None),
        }
    }

    fn lookup_overlay(&self, table: &'static str, key: &[u8]) -> Option<Option<&[u8]>> {
        let probe = (table, key.to_vec().into_boxed_slice());
        if let Some(value) = self.staged.get(&probe) {
            return Some(value.as_deref());
        }
        if let Some(value) = self.suffix.get(&probe) {
            return Some(value.as_deref());
        }
        None
    }
}

impl AuthoritativeReadView for FollowerOverlayView<'_> {
    fn get_table_row(
        &self,
        table: &'static str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if let Some(found) = self.lookup_overlay(table, key) {
            return Ok(found.map(<[u8]>::to_vec));
        }
        let mut tables = self.byte_tables.borrow_mut();
        let opened = match tables.entry(table) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(table);
                entry.insert(self.base.open_table(definition).map_err(table_error)?)
            }
        };
        Ok(opened
            .get(key)
            .map_err(precommit_storage_error)?
            .map(|row| row.value().to_vec()))
    }

    fn get_meta_row(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        if let Some(found) = self.lookup_overlay(META.name(), key.as_bytes()) {
            return Ok(found.map(<[u8]>::to_vec));
        }
        let mut slot = self.meta_table.borrow_mut();
        let opened = match slot.as_mut() {
            Some(table) => table,
            None => slot.insert(self.base.open_table(META).map_err(table_error)?),
        };
        Ok(opened
            .get(key)
            .map_err(precommit_storage_error)?
            .map(|row| row.value().to_vec()))
    }

    fn has_any_in_range(
        &self,
        table: &'static str,
        start: &[u8],
        end: &[u8],
    ) -> Result<bool, StorageError> {
        let range_start = (table, start.to_vec().into_boxed_slice());
        let range_end = (table, end.to_vec().into_boxed_slice());
        // Collect live/deleted overlay keys in [start, end) so deletes shadow base rows.
        let mut shadowed: BTreeMap<&[u8], bool> = BTreeMap::new();
        for ((_, k), v) in self.suffix.range(range_start.clone()..range_end.clone()) {
            shadowed.insert(k.as_ref(), v.is_some());
        }
        for ((_, k), v) in self.staged.range(range_start..range_end) {
            shadowed.insert(k.as_ref(), v.is_some());
        }
        if shadowed.values().any(|&live| live) {
            return Ok(true);
        }
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(table);
        let opened = self.base.open_table(definition).map_err(table_error)?;
        for entry in opened.range(start..end).map_err(precommit_storage_error)? {
            let (k, _) = entry.map_err(precommit_storage_error)?;
            if shadowed.get(k.value()) != Some(&false) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Physical table inventory from a read transaction (matches
/// `changelog_v3_write::table_inventory` on `WriteTransaction`).
pub(crate) fn table_inventory_read(
    transaction: &ReadTransaction,
) -> Result<BTreeSet<&'static str>, StorageError> {
    let mut existing = BTreeSet::new();
    for handle in transaction.list_tables().map_err(precommit_storage_error)? {
        if let Some(known) = riffdb_storage_api::AuthoritativeStateCatalogV3
            .namespaces()
            .filter(|namespace| !namespace.is_retired_locator_table())
            .map(|namespace| namespace.table())
            .find(|table| *table == handle.name())
        {
            existing.insert(known);
        }
    }
    Ok(existing)
}

/// Checks one received mutation's predecessor expectation against `view`, with
/// identical semantics to `changelog_v3_write::check_predecessor`.
pub(crate) fn check_predecessor_on_view(
    view: &dyn AuthoritativeReadView,
    mutation: &AuthoritativeMutationV3,
) -> Result<(), StorageError> {
    if mutation.namespace().is_retired_locator_table() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let check = |before: Option<&[u8]>| {
        if before.is_some_and(|bytes| bytes.len() > MAX_CHANGELOG_FRAME_BYTES) {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        if !mutation.matches_prior(before) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(())
    };
    if let Some(key) = mutation.namespace().metadata_key() {
        let before = view.get_meta_row(key)?;
        check(before.as_deref())
    } else {
        let before = view.get_table_row(mutation.namespace().table(), mutation.key())?;
        match before.as_deref() {
            Some(stored) if mutation.namespace() == N::Commits => {
                check(Some(&crate::history_stub::resolve_commits_value(stored)?))
            }
            before => check(before),
        }
    }
}

/// Converts an authoritative mutation into its canonical overlay key and value.
pub(crate) fn mutation_to_overlay_entry(
    mutation: &AuthoritativeMutationV3,
) -> (OverlayKey, Option<Box<[u8]>>) {
    let key = if let Some(meta_key) = mutation.namespace().metadata_key() {
        (META.name(), meta_key.as_bytes().to_vec().into_boxed_slice())
    } else {
        (
            mutation.namespace().table(),
            mutation.key().to_vec().into_boxed_slice(),
        )
    };
    let value = mutation.value().map(|v| v.to_vec().into_boxed_slice());
    (key, value)
}

/// Exact byte charge of one overlay entry (key + optional value + map overhead).
pub(crate) fn overlay_entry_bytes(key: &OverlayKey, value: &Option<Box<[u8]>>) -> usize {
    key.1
        .len()
        .saturating_add(value.as_ref().map_or(0, |v| v.len()))
        .saturating_add(64)
}

/// Validates every derived-index invariant that `changelog_v3_write::apply_mutation`
/// enforces at materialization (`COMMITS` segment decode, `OUTBOX` and `OUTBOX_STATUS`
/// pending-outbox transitions) against `view` before a follower journal sync
/// (`ADR-0422` decision 3). Also updates `pending_segment_events` for any segment
/// event keys inserted/removed in the current unmaterialized suffix/batch.
pub(crate) fn validate_derived_index_mutation_on_view_with_segments(
    view: &dyn AuthoritativeReadView,
    mutation: &AuthoritativeMutationV3,
    pending_segment_events: &mut BTreeMap<Box<[u8]>, bool>,
    decoded_segments: &[(&[u8], riffdb_storage_api::StoredCommandSegmentV1)],
) -> Result<(), StorageError> {
    let table = mutation.namespace().table();
    if table == crate::layout::COMMITS.name() {
        let prior = if mutation.expected_hash().is_none() {
            None
        } else {
            view.get_table_row(crate::layout::COMMITS.name(), mutation.key())?
        };
        let before = prior
            .as_deref()
            .map(crate::command_locators::commits_value_rows)
            .transpose()?
            .flatten();
        let after = if let Some((_, predecoded)) =
            decoded_segments.iter().find(|(k, _)| *k == mutation.key())
        {
            Some(crate::command_locators::segment_rows(predecoded)?)
        } else {
            mutation
                .value()
                .map(crate::command_locators::commits_value_rows)
                .transpose()?
                .flatten()
        };
        if before == after {
            return Ok(());
        }
        if let Some(rows) = before {
            for event_key in crate::outbox_pending::segment_event_keys(&rows) {
                pending_segment_events.insert(event_key.into_boxed_slice(), false);
            }
        }
        if let Some(rows) = after {
            for event_key in crate::outbox_pending::segment_event_keys(&rows) {
                let status =
                    view.get_table_row(crate::layout::OUTBOX_STATUS.name(), event_key.as_slice())?;
                crate::outbox_pending::prior_state(status.as_deref())?;
                pending_segment_events.insert(event_key.into_boxed_slice(), true);
            }
        }
        return Ok(());
    }
    if table == crate::layout::OUTBOX.name() {
        let prior = view.get_table_row(crate::layout::OUTBOX.name(), mutation.key())?;
        if prior.is_none() && mutation.value().is_some() {
            let status = view.get_table_row(crate::layout::OUTBOX_STATUS.name(), mutation.key())?;
            crate::outbox_pending::prior_state(status.as_deref())?;
        }
        return Ok(());
    }
    if table == crate::layout::OUTBOX_STATUS.name() {
        let Some(next) = mutation.value() else {
            return Ok(());
        };
        let has_segment_intent = match pending_segment_events.get(mutation.key()) {
            Some(&live) => live,
            None => {
                let locator_key = crate::command_locators::encode_key(
                    riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox,
                    mutation.key(),
                );
                view.get_table_row(
                    crate::layout::COMMAND_LOCATORS.name(),
                    locator_key.as_slice(),
                )?
                .is_some()
            }
        };
        let has_intent = has_segment_intent
            || view
                .get_table_row(crate::layout::OUTBOX.name(), mutation.key())?
                .is_some();
        if !has_intent {
            return Ok(());
        }
        let prior = view.get_table_row(crate::layout::OUTBOX_STATUS.name(), mutation.key())?;
        crate::outbox_pending::status_change(prior.as_deref(), Some(next))?;
    }
    Ok(())
}
