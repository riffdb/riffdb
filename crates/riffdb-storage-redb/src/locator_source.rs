//! History-stub resolution of command authority bytes for one read view.

use riffdb_storage_api::StorageError;

use crate::store::RedbReadAccess;

impl RedbReadAccess {
    pub(crate) fn resolve_command_segment_value<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Result<std::borrow::Cow<'a, [u8]>, StorageError> {
        let root = match self {
            Self::Current(root) | Self::Durable(root) => root.as_ref(),
            Self::Composite(view) => view.checkpoint_root(),
        };
        root.resolve_command_segment_value(bytes)
    }
}
