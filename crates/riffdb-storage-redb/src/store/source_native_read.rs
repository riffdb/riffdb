//! Closed native read resources charged to the actual originating Source ledger.
//! Numerical custody grants no Original, catalog, Source or publication evidence.
//! Implemented as first-party bounded wrappers over unmodified upstream `redb`
//! (ADR-0451).
#![cfg_attr(not(test), allow(dead_code))]
use super::RedbReadAccess;
use super::source_original_retention::{OriginalCapturedRead, OriginalPrefixRetentionLease};
use crate::error::{
    database_error, precommit_storage_error, storage_error, table_error, transaction_error,
};
use crate::native_file_custody::LegacyFileCustody;
use redb::{ReadableDatabase, ReadableTable};
use riffdb_storage_api::{StorageError, StorageErrorKind};
use riffdb_types::ProjectionSourceWorkReservationV1;
use std::fs::File;
use std::marker::PhantomData;
use std::sync::Arc;

/// Conservative per-read-context working envelope charged when opening a
/// bounded read transaction against the authoritative engine or a read-only
/// reopen handle (ADR-0451).
const SOURCE_READ_CONTEXT_ENVELOPE_BYTES: u64 = 64 * 1024;
const DEFAULT_REOPEN_CACHE_BYTES: usize = 64 * 1024;
const DEFAULT_REOPEN_MAX_KEY_BYTES: usize = 4096;
const DEFAULT_REOPEN_MAX_VALUE_BYTES: usize = 64 * 1024;

/// Closed first-party error classification for native read operations over
/// upstream `redb` (ADR-0451). Native diagnostics are stripped at the boundary
/// in `native_read_error`.
pub(crate) enum NativeReadError {
    Native(redb::DatabaseError),
    Table(redb::TableError),
    Transaction(redb::TransactionError),
    Storage(redb::StorageError),
    Capacity,
    Stale,
    Unsupported,
    Overflow,
}

#[derive(Clone, Copy)]
struct SourceNativeReadLimits {
    max_key_bytes: usize,
    max_value_bytes: usize,
}

impl SourceNativeReadLimits {
    const fn bounded(max_key_bytes: usize, max_value_bytes: usize) -> Self {
        Self {
            max_key_bytes,
            max_value_bytes,
        }
    }

    const fn unbounded() -> Self {
        Self {
            max_key_bytes: usize::MAX,
            max_value_bytes: usize::MAX,
        }
    }

    fn check_key(self, len: usize) -> Result<(), StorageError> {
        if len > self.max_key_bytes {
            Err(native_read_error(NativeReadError::Capacity))
        } else {
            Ok(())
        }
    }

    fn check_value(self, len: usize) -> Result<(), StorageError> {
        if len > self.max_value_bytes {
            Err(native_read_error(NativeReadError::Capacity))
        } else {
            Ok(())
        }
    }
}

/// First-party file-custody handoff for bounded read-only reopen over upstream
/// `redb::ReadOnlyDatabase` (ADR-0451). Retains exclusive whole-file custody
/// across planning, admission refusal, and read-only reopen.
pub(crate) struct SourceReadOnlyHandoff {
    custody: LegacyFileCustody,
    cache_bytes: usize,
    limits: SourceNativeReadLimits,
    peak_bytes: u64,
}

impl SourceReadOnlyHandoff {
    pub(crate) fn from_file(file: File) -> Result<Self, StorageError> {
        Self::from_file_with_limits(
            file,
            DEFAULT_REOPEN_CACHE_BYTES,
            DEFAULT_REOPEN_MAX_KEY_BYTES,
            DEFAULT_REOPEN_MAX_VALUE_BYTES,
        )
    }

    pub(crate) fn from_file_with_limits(
        file: File,
        cache_bytes: usize,
        max_key_bytes: usize,
        max_value_bytes: usize,
    ) -> Result<Self, StorageError> {
        let custody = LegacyFileCustody::acquire(file).map_err(|_| unavailable())?;
        let peak_bytes = u64::try_from(cache_bytes)
            .map_err(|_| unavailable())?
            .checked_add(SOURCE_READ_CONTEXT_ENVELOPE_BYTES)
            .ok_or_else(unavailable)?;
        Ok(Self {
            custody,
            cache_bytes,
            limits: SourceNativeReadLimits::bounded(max_key_bytes, max_value_bytes),
            peak_bytes,
        })
    }

    pub(crate) fn peak_bytes(&self) -> u64 {
        self.peak_bytes
    }
}

// Data-only ownership: no EngineOwner, Source lease, callback or authority.
struct NumericAdmission {
    _reservation: ProjectionSourceWorkReservationV1,
}

// Match the existing qualified native SharedPageAllocation protocol. Every
// strong owner uses this private wrapper, with no Weak or raw Arc escape.
struct NumericOwner(Option<Arc<NumericAdmission>>);
impl NumericOwner {
    fn new(reservation: ProjectionSourceWorkReservationV1) -> Self {
        Self(Some(Arc::new(NumericAdmission {
            _reservation: reservation,
        })))
    }
    fn share(&self) -> Result<Self, StorageError> {
        let owner = self.0.as_ref().ok_or_else(invariant)?;
        Ok(Self(Some(Arc::clone(owner))))
    }
    fn aliases(&self) -> Result<usize, StorageError> {
        self.0.as_ref().map(Arc::strong_count).ok_or_else(invariant)
    }
}
impl Drop for NumericOwner {
    fn drop(&mut self) {
        if let Some(owner) = self.0.take() {
            // The sole final into_inner deallocates the Arc control before
            // returning the payload; only then can its reservation refund.
            drop(Arc::into_inner(owner));
        }
    }
}

struct OwnedReadOnlyHandle {
    // Database drops first, then whole-file custody releases range lock + flock.
    database: redb::ReadOnlyDatabase,
    _custody: LegacyFileCustody,
}

// Physical data owner is deliberately separate from reservation-only NumericOwner.
#[allow(clippy::large_enum_variant)]
enum ActualBaseAccess {
    Existing {
        _access: RedbReadAccess,
    },
    Current {
        _engine:
            riffdb_types::OwnedCapacitySharedV1<crate::engine_owner::EngineOwner<redb::Database>>,
    },
    Reopen {
        _handle: Arc<OwnedReadOnlyHandle>,
    },
}
struct ActualBaseReadData {
    _access: ActualBaseAccess,

    // Acts as the root token for checkpoint/current reads, preserving the same
    // read/table/range fanout counts. For Reopen reads, SourceOwnedNativeRead
    // already owns the root NumericOwner, so this slot is None.
    _numeric: Option<NumericOwner>,
}
struct ActualBaseReadCustody(Option<Arc<ActualBaseReadData>>);
impl ActualBaseReadCustody {
    fn new(access: RedbReadAccess, numeric: NumericOwner) -> Self {
        Self(Some(Arc::new(ActualBaseReadData {
            _access: ActualBaseAccess::Existing { _access: access },
            _numeric: Some(numeric),
        })))
    }
    fn reopen(handle: Arc<OwnedReadOnlyHandle>) -> Self {
        Self(Some(Arc::new(ActualBaseReadData {
            _access: ActualBaseAccess::Reopen { _handle: handle },
            _numeric: None,
        })))
    }
    fn share(&self) -> Result<Self, StorageError> {
        Ok(Self(Some(Arc::clone(
            self.0.as_ref().ok_or_else(invariant)?,
        ))))
    }
}
impl Drop for ActualBaseReadCustody {
    fn drop(&mut self) {
        if let Some(owner) = self.0.take() {
            drop(Arc::into_inner(owner));
        }
    }
}
fn share_base(
    base: &Option<ActualBaseReadCustody>,
) -> Result<Option<ActualBaseReadCustody>, StorageError> {
    base.as_ref().map(ActualBaseReadCustody::share).transpose()
}

enum NativeReadTxn<'owner> {
    Owned(redb::ReadTransaction),
    Borrowed(&'owner redb::ReadTransaction),
}

impl NativeReadTxn<'_> {
    fn as_ref(&self) -> &redb::ReadTransaction {
        match self {
            Self::Owned(txn) => txn,
            Self::Borrowed(txn) => txn,
        }
    }
}

pub(crate) struct SourceOwnedNativeRead<'source> {
    // Every native table/value/range exclusively borrows this facade. Native
    // data, cache, and file custody disappear before numeric refund.
    handle: Arc<OwnedReadOnlyHandle>,
    limits: SourceNativeReadLimits,
    // Keeps the actual one-worker claim, original engine and Source ledger live.
    _source: &'source OriginalPrefixRetentionLease,
    _numeric: NumericOwner,
}

struct PendingSourceRead<'source> {
    // Refused admission/open destroys the remaining handoff before its allowance.
    handoff: Option<SourceReadOnlyHandoff>,
    source: &'source OriginalPrefixRetentionLease,
    numeric: Option<NumericOwner>,
}

impl<'source> SourceOwnedNativeRead<'source> {
    pub(crate) fn handoff_from_file(file: File) -> Result<SourceReadOnlyHandoff, StorageError> {
        SourceReadOnlyHandoff::from_file(file)
    }

    pub(crate) fn open(
        source: &'source OriginalPrefixRetentionLease,
        handoff: SourceReadOnlyHandoff,
    ) -> Result<Self, StorageError> {
        let mut pending = PendingSourceRead {
            handoff: Some(handoff),
            source,
            numeric: None,
        };
        let peak = pending.handoff.as_ref().ok_or_else(invariant)?.peak_bytes();
        // Actual inline controls and shared handles coexist during construction.
        // Charge the full handoff envelope plus every closed first-party wrapper
        // and Arc allocation before opening the read-only redb handle.
        let control = source_control_bytes()?;
        let numeric_bound = shared_owner_bound::<NumericAdmission>()?;
        let handle_bound = shared_owner_bound::<OwnedReadOnlyHandle>()?;
        let base_bound = shared_owner_bound::<ActualBaseReadData>()?;
        let required = peak
            .checked_add(control)
            .and_then(|bytes| bytes.checked_add(numeric_bound))
            .and_then(|bytes| bytes.checked_add(handle_bound))
            .and_then(|bytes| bytes.checked_add(base_bound))
            .ok_or_else(unavailable)?;
        let reservation = pending
            .source
            .originating_budget()
            .reserve(required)
            .map_err(|_| unavailable())?;
        pending.numeric = Some(NumericOwner::new(reservation));
        let handoff = pending.handoff.take().ok_or_else(invariant)?;
        let cloned_file = handoff
            .custody
            .file()
            .try_clone()
            .map_err(|_| unavailable())?;
        let backend = redb::backends::FileBackend::new(cloned_file);
        // Open directly on the custody-owned file descriptor so the same
        // open-file description retains exclusion through reopen and teardown.
        let database = redb::Database::builder()
            .set_cache_size(handoff.cache_bytes)
            .open_read_only_with_backend(backend)
            .map_err(|error| native_read_error(NativeReadError::Native(error)))?;
        let handle = Arc::new(OwnedReadOnlyHandle {
            database,
            _custody: handoff.custody,
        });
        let numeric = pending.numeric.take().ok_or_else(invariant)?;
        Ok(Self {
            handle,
            limits: handoff.limits,
            _source: source,
            _numeric: numeric,
        })
    }

    pub(crate) fn begin_read(&mut self) -> Result<SourceNativeReadTransaction<'_>, StorageError> {
        require_aliases(&self._numeric, 1)?;
        let numeric = self._numeric.share()?;
        let base = ActualBaseReadCustody::reopen(Arc::clone(&self.handle));
        self.handle
            .database
            .begin_read()
            .map(|txn| SourceNativeReadTransaction {
                inner: NativeReadTxn::Owned(txn),
                limits: self.limits,
                _source: None,
                _base: Some(base),
                _numeric: numeric,
            })
            .map_err(|error| native_read_error(NativeReadError::Transaction(error)))
    }
}

// Preserve the originating ledger/worker borrow through actual native destructor
// execution. Numeric Arc aliases have no engine backreference or callable API.
// Every native child stores its inner data first and the same numeric owner last,
// so forgotten children leak their actual numerical charge with their native data.
impl Drop for SourceOwnedNativeRead<'_> {
    fn drop(&mut self) {}
}

/// Native errors are destroyed inside every first-party call while the actual
/// Source owner/allowance is borrowed. Only source-free StorageError escapes.
pub(crate) struct SourceNativeReadTransaction<'owner> {
    inner: NativeReadTxn<'owner>,
    limits: SourceNativeReadLimits,
    _source: Option<&'owner OriginalPrefixRetentionLease>,
    _base: Option<ActualBaseReadCustody>,
    _numeric: NumericOwner,
}
pub(crate) struct SourceNativeBytesTable<'owner> {
    inner: redb::ReadOnlyTable<&'static [u8], &'static [u8]>,
    limits: SourceNativeReadLimits,
    _owner: PhantomData<&'owner ()>,
    _base: Option<ActualBaseReadCustody>,
    _numeric: NumericOwner,
}
pub(crate) struct SourceNativeStrTable<'owner> {
    inner: redb::ReadOnlyTable<&'static str, &'static [u8]>,
    limits: SourceNativeReadLimits,
    _owner: PhantomData<&'owner ()>,
    _base: Option<ActualBaseReadCustody>,
    _numeric: NumericOwner,
}
pub(crate) struct SourceNativeByteRange<'owner> {
    inner: redb::Range<'owner, &'static [u8], &'static [u8]>,
    limits: SourceNativeReadLimits,
    _base: Option<ActualBaseReadCustody>,
    _numeric: NumericOwner,
}
pub(crate) struct SourceNativeKeyValue<'owner> {
    key: redb::AccessGuard<'owner, &'static [u8]>,
    value: redb::AccessGuard<'owner, &'static [u8]>,
    _base: Option<ActualBaseReadCustody>,
    _numeric: NumericOwner,
}
pub(crate) struct SourceNativeValue<'owner> {
    inner: redb::AccessGuard<'owner, &'static [u8]>,
    _base: Option<ActualBaseReadCustody>,
    _numeric: NumericOwner,
}

fn non_empty_table_definition<'a, K: redb::Key + 'static, V: redb::Value + 'static>(
    name: &'a str,
) -> Result<redb::TableDefinition<'a, K, V>, StorageError> {
    if name.is_empty() {
        return Err(native_read_error(NativeReadError::Unsupported));
    }
    Ok(redb::TableDefinition::new(name))
}

impl SourceNativeReadTransaction<'_> {
    pub(crate) fn optional_bytes_table(
        &mut self,
        name: &str,
    ) -> Result<Option<SourceNativeBytesTable<'_>>, StorageError> {
        require_aliases(&self._numeric, 2)?;
        let definition = non_empty_table_definition::<&'static [u8], &'static [u8]>(name)?;
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        match self.inner.as_ref().open_table(definition) {
            Ok(inner) => Ok(Some(SourceNativeBytesTable {
                inner,
                limits: self.limits,
                _owner: PhantomData,
                _base: base,
                _numeric: numeric,
            })),
            Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
            Err(error) => Err(native_read_error(NativeReadError::Table(error))),
        }
    }

    pub(crate) fn open_bytes_table(
        &mut self,
        name: &str,
    ) -> Result<SourceNativeBytesTable<'_>, StorageError> {
        require_aliases(&self._numeric, 2)?;
        let definition = non_empty_table_definition::<&'static [u8], &'static [u8]>(name)?;
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        self.inner
            .as_ref()
            .open_table(definition)
            .map(|inner| SourceNativeBytesTable {
                inner,
                limits: self.limits,
                _owner: PhantomData,
                _base: base,
                _numeric: numeric,
            })
            .map_err(|error| native_read_error(NativeReadError::Table(error)))
    }
    pub(crate) fn open_str_table(
        &mut self,
        name: &str,
    ) -> Result<SourceNativeStrTable<'_>, StorageError> {
        require_aliases(&self._numeric, 2)?;
        let definition = non_empty_table_definition::<&'static str, &'static [u8]>(name)?;
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        self.inner
            .as_ref()
            .open_table(definition)
            .map(|inner| SourceNativeStrTable {
                inner,
                limits: self.limits,
                _owner: PhantomData,
                _base: base,
                _numeric: numeric,
            })
            .map_err(|error| native_read_error(NativeReadError::Table(error)))
    }
}
impl SourceNativeBytesTable<'_> {
    pub(crate) fn get(
        &mut self,
        key: &[u8],
    ) -> Result<Option<SourceNativeValue<'_>>, StorageError> {
        require_aliases(&self._numeric, 3)?;
        self.limits.check_key(key.len())?;
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        let value = self
            .inner
            .get(key)
            .map_err(|error| native_read_error(NativeReadError::Storage(error)))?;
        match value {
            Some(inner) => {
                self.limits.check_value(inner.value().len())?;
                Ok(Some(SourceNativeValue {
                    inner,
                    _base: base,
                    _numeric: numeric,
                }))
            }
            None => Ok(None),
        }
    }
    pub(crate) fn range_from(
        &mut self,
        start: Option<&[u8]>,
    ) -> Result<SourceNativeByteRange<'_>, StorageError> {
        require_aliases(&self._numeric, 3)?;
        if let Some(start_key) = start {
            self.limits.check_key(start_key.len())?;
        }
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        let inner = match start {
            Some(start_key) => self.inner.range(start_key..),
            None => self.inner.range(..),
        }
        .map_err(|error| native_read_error(NativeReadError::Storage(error)))?;
        Ok(SourceNativeByteRange {
            inner,
            limits: self.limits,
            _base: base,
            _numeric: numeric,
        })
    }
}
impl SourceNativeStrTable<'_> {
    pub(crate) fn get(&mut self, key: &str) -> Result<Option<SourceNativeValue<'_>>, StorageError> {
        require_aliases(&self._numeric, 3)?;
        self.limits.check_key(key.len())?;
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        let value = self
            .inner
            .get(key)
            .map_err(|error| native_read_error(NativeReadError::Storage(error)))?;
        match value {
            Some(inner) => {
                self.limits.check_value(inner.value().len())?;
                Ok(Some(SourceNativeValue {
                    inner,
                    _base: base,
                    _numeric: numeric,
                }))
            }
            None => Ok(None),
        }
    }
}
impl SourceNativeByteRange<'_> {
    pub(crate) fn next(&mut self) -> Result<Option<SourceNativeKeyValue<'_>>, StorageError> {
        require_aliases(&self._numeric, 4)?;
        let numeric = self._numeric.share()?;
        let base = share_base(&self._base)?;
        let Some(row) = self.inner.next() else {
            return Ok(None);
        };
        let (key, value) =
            row.map_err(|error| native_read_error(NativeReadError::Storage(error)))?;
        self.limits.check_key(key.value().len())?;
        self.limits.check_value(value.value().len())?;
        Ok(Some(SourceNativeKeyValue {
            key,
            value,
            _base: base,
            _numeric: numeric,
        }))
    }
}
impl SourceNativeKeyValue<'_> {
    pub(crate) fn key(&self) -> &[u8] {
        self.key.value()
    }
    pub(crate) fn value(&self) -> &[u8] {
        self.value.value()
    }
}
impl SourceNativeValue<'_> {
    pub(crate) fn value(&self) -> &[u8] {
        self.inner.value()
    }
}
// Explicit destructors retain each exclusive parent borrow through physical
// native destruction even when the caller never otherwise uses the wrapper.
impl Drop for SourceNativeReadTransaction<'_> {
    fn drop(&mut self) {}
}
impl Drop for SourceNativeBytesTable<'_> {
    fn drop(&mut self) {}
}
impl Drop for SourceNativeStrTable<'_> {
    fn drop(&mut self) {}
}
impl Drop for SourceNativeByteRange<'_> {
    fn drop(&mut self) {}
}
impl Drop for SourceNativeKeyValue<'_> {
    fn drop(&mut self) {}
}
impl Drop for SourceNativeValue<'_> {
    fn drop(&mut self) {}
}
impl Drop for PendingSourceRead<'_> {
    fn drop(&mut self) {}
}

pub(crate) fn native_read_error(error: NativeReadError) -> StorageError {
    match error {
        NativeReadError::Native(error) => database_error(error),
        NativeReadError::Table(error) => table_error(error),
        NativeReadError::Transaction(error) => transaction_error(error),
        NativeReadError::Storage(error) => precommit_storage_error(error),
        // Capacity/profile/staleness are typed refusal, never successful absence.
        NativeReadError::Capacity
        | NativeReadError::Stale
        | NativeReadError::Unsupported
        | NativeReadError::Overflow => unavailable(),
    }
}
// Exclusive Rust borrows bound normal live children. Safe forget can terminate
// that borrow without destruction; an extra numeric alias therefore refuses
// further native construction rather than growing an unbounded leaked graph.
fn shared_owner_bound<T>() -> Result<u64, StorageError> {
    let bytes = std::mem::size_of::<T>()
        .checked_add(2 * std::mem::size_of::<usize>())
        .ok_or_else(unavailable)?;
    riffdb_types::owned_allocation_capacity_bound_v1(bytes, std::mem::align_of::<T>())
        .map_err(|_| unavailable())
}
fn source_control_bytes() -> Result<u64, StorageError> {
    let mut control = 0_u64;
    for bytes in [
        std::mem::size_of::<SourceOwnedNativeRead<'static>>(),
        std::mem::size_of::<PendingSourceRead<'static>>(),
        std::mem::size_of::<SourceNativeReadTransaction<'static>>(),
        std::mem::size_of::<SourceNativeBytesTable<'static>>(),
        std::mem::size_of::<SourceNativeStrTable<'static>>(),
        std::mem::size_of::<SourceNativeByteRange<'static>>(),
        std::mem::size_of::<SourceNativeKeyValue<'static>>(),
        std::mem::size_of::<SourceNativeValue<'static>>(),
        // Additional same-ledger allowance temporarily coexists during absorb.
        // NumericAdmission's Arc bound already prices the retained allowance.
        std::mem::size_of::<ProjectionSourceWorkReservationV1>(),
    ] {
        control = control
            .checked_add(u64::try_from(bytes).map_err(|_| unavailable())?)
            .ok_or_else(unavailable)?;
    }
    Ok(control)
}

impl OriginalCapturedRead<'_, '_> {
    /// Numerical checkpoint-only reads; Composite overlay semantics remain with
    /// the existing logical Source reader. This grants no Source completeness.
    pub(crate) fn open_native_checkpoint_read<'read>(
        &'read self,
        prefix: &'read OriginalPrefixRetentionLease,
    ) -> Result<SourceNativeReadTransaction<'read>, StorageError> {
        let access = self.checked_existing_native_access(prefix)?;
        let checkpoint = match access {
            RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => root.transaction(),
            RedbReadAccess::Composite(view) => view.checkpoint_root().transaction(),
        };
        let fixed = source_control_bytes()?
            .checked_add(shared_owner_bound::<NumericAdmission>()?)
            .and_then(|bytes| bytes.checked_add(shared_owner_bound::<ActualBaseReadData>().ok()?))
            .ok_or_else(unavailable)?;
        let required = fixed
            .checked_add(SOURCE_READ_CONTEXT_ENVELOPE_BYTES)
            .ok_or_else(unavailable)?;
        let reservation = prefix
            .originating_budget()
            .reserve(required)
            .map_err(|_| unavailable())?;
        let numeric = NumericOwner::new(reservation);
        // Derived Clone for RedbReadAccess clones only its actual Arc variant.
        // The SAME actual composite/base/root/engine survives forgotten children.
        let base = ActualBaseReadCustody::new(access.clone(), numeric.share()?);
        Ok(SourceNativeReadTransaction {
            inner: NativeReadTxn::Borrowed(checkpoint),
            limits: SourceNativeReadLimits::unbounded(),
            _source: Some(prefix),
            _base: Some(base),
            _numeric: numeric,
        })
    }
}

fn require_aliases(owner: &NumericOwner, expected: usize) -> Result<(), StorageError> {
    if owner.aliases()? == expected {
        Ok(())
    } else {
        Err(unavailable())
    }
}
fn unavailable() -> StorageError {
    storage_error(StorageErrorKind::Unavailable)
}
fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

#[path = "source_native_read/first_entry.rs"]
mod first_entry;
pub(in crate::store) use first_entry::OriginalNativeBase;

#[cfg(test)]
#[path = "source_native_read/error_tests.rs"]
mod tests;
