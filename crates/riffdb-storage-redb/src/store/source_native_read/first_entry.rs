//! Source-private FIRST capture; no checkpoint-cache publication or raw read escape.
use super::super::source_original_retention::OriginalSourceReadContext;
use super::*;

pub(in crate::store) struct OriginalNativeBase<'context, 'ports> {
    access: Option<RedbReadAccess>,
    context: &'context OriginalSourceReadContext<'ports>,
    _control: ProjectionSourceWorkReservationV1,
}
impl Drop for OriginalNativeBase<'_, '_> {
    fn drop(&mut self) {}
}
impl<'ports> OriginalSourceReadContext<'ports> {
    pub(in crate::store) fn begin_native_base(
        &self,
    ) -> Result<OriginalNativeBase<'_, 'ports>, StorageError> {
        if !self.ports().shared.source_native_file_backend
            || !self.ports().shared.is_source_mode()
            || self
                .ports()
                .shared
                .write_fenced
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(unavailable());
        }
        let inline = std::mem::size_of::<OriginalNativeBase<'_, '_>>()
            .checked_add(std::mem::size_of::<
                crate::store::OriginalLogicalRead<'_, '_, '_>,
            >())
            .ok_or_else(unavailable)?;
        let control = self
            .budget()
            .reserve(u64::try_from(inline).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let access = self.ports().shared.try_clone_published_source_base()?;
        Ok(OriginalNativeBase {
            access,
            context: self,
            _control: control,
        })
    }
}
impl OriginalNativeBase<'_, '_> {
    pub(in crate::store) fn context(&self) -> &OriginalSourceReadContext<'_> {
        self.context
    }
    pub(in crate::store) fn composite(
        &self,
    ) -> Option<&crate::composite_view::RedbCompositeReadView> {
        match self.access.as_ref() {
            Some(RedbReadAccess::Composite(view)) => Some(view),
            _ => None,
        }
    }
    pub(in crate::store) fn read_access(&self) -> Option<&RedbReadAccess> {
        self.access.as_ref()
    }
    pub(in crate::store) fn open(&self) -> Result<SourceNativeReadTransaction<'_>, StorageError> {
        let fixed = source_control_bytes()?
            .checked_add(shared_owner_bound::<NumericAdmission>()?)
            .and_then(|n| n.checked_add(shared_owner_bound::<ActualBaseReadData>().ok()?))
            .ok_or_else(unavailable)?;
        let required = fixed
            .checked_add(SOURCE_READ_CONTEXT_ENVELOPE_BYTES)
            .ok_or_else(unavailable)?;
        let reservation = self
            .context
            .budget()
            .reserve(required)
            .map_err(|_| unavailable())?;
        match self.access.as_ref() {
            Some(access) => {
                let checkpoint = match access {
                    RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => {
                        root.transaction()
                    }
                    RedbReadAccess::Composite(view) => view.checkpoint_root().transaction(),
                };
                let numeric = NumericOwner::new(reservation);
                let base = ActualBaseReadCustody::new(access.clone(), numeric.share()?);
                Ok(SourceNativeReadTransaction {
                    inner: NativeReadTxn::Borrowed(checkpoint),
                    limits: SourceNativeReadLimits::unbounded(),
                    _source: None,
                    _base: Some(base),
                    _numeric: numeric,
                })
            }
            None => {
                let engine = &self.context.ports().shared.database;
                let txn = engine
                    .begin_read()
                    .map_err(|err| native_read_error(NativeReadError::Transaction(err)))?;
                let numeric = NumericOwner::new(reservation);
                let base = ActualBaseReadCustody(Some(Arc::new(ActualBaseReadData {
                    _access: ActualBaseAccess::Current {
                        _engine: engine.clone(),
                    },
                    _numeric: Some(numeric.share()?),
                })));
                Ok(SourceNativeReadTransaction {
                    inner: NativeReadTxn::Owned(txn),
                    limits: SourceNativeReadLimits::unbounded(),
                    _source: None,
                    _base: Some(base),
                    _numeric: numeric,
                })
            }
        }
    }
}
