//! Closed pre-admission yield for the background retention writer.

use super::*;

#[expect(
    clippy::large_enum_variant,
    reason = "The existing write and its lease stay inline; boxing adds fallible allocation after admission"
)]
pub(crate) enum RetentionWriteBegin {
    Ready(RedbWriteAccess),
    CheckpointInFlight,
}

impl RedbOperationalPorts {
    /// A retention-only closed yield; other direct writers keep their
    /// original checkpoint Option semantics.
    pub(crate) fn begin_retention_write_unless_checkpointing(
        &self,
        checkpoint_first: bool,
        timing: &mut WriteBeginTiming,
    ) -> Result<RetentionWriteBegin, StorageError> {
        let access = self.begin_attributed_write_inner(
            riffdb_storage_api::ChangelogAttributionV3::RetentionPrune,
            checkpoint_first,
            true,
            Some(timing),
            false,
        )?;
        Ok(match access {
            Some(access) => RetentionWriteBegin::Ready(access),
            None => RetentionWriteBegin::CheckpointInFlight,
        })
    }

    pub(crate) fn begin_deferred_retention_write(
        &self,
        timing: &mut WriteBeginTiming,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_deferred_maintenance_write_inner(
            timing,
            false,
            &riffdb_storage_api::WriteAdmissionWait::unrequested(),
        )
    }
}
