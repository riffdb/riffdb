//! `test-fixtures` hooks that reach the storage capacity refusals of
//! `ADR-0420` decision 8 through a real daemon. No other build reads them.
//!
//! - `RIFFDB_TEST_OVERLAY_CEILING_ARM=<path>`: while `<path>` exists the
//!   overlay admission bound is zero, a checkpoint started meanwhile waits
//!   a second before materializing, and a write's wait for that checkpoint
//!   is [`ARMED_OVERLAY_WAIT`].
//! - `RIFFDB_TEST_STORAGE_EXHAUSTED_ARM=<path>`: while `<path>` exists a
//!   checkpoint's redb transaction fails as the file system reports a full
//!   device, before it writes anything.

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

const OVERLAY_CEILING_ARM: &str = "RIFFDB_TEST_OVERLAY_CEILING_ARM";
const STORAGE_EXHAUSTED_ARM: &str = "RIFFDB_TEST_STORAGE_EXHAUSTED_ARM";

/// A write's bounded wait for the in-flight checkpoint while the overlay
/// ceiling fixture is armed.
pub(crate) const ARMED_OVERLAY_WAIT: Duration = Duration::from_millis(250);

/// How long one checkpoint is held while the overlay ceiling fixture is
/// armed, in 20 ms polls (one second).
const ARMED_CHECKPOINT_HOLD_POLLS: u32 = 50;

fn armed(variable: &'static str, slot: &'static OnceLock<Option<PathBuf>>) -> bool {
    slot.get_or_init(|| std::env::var_os(variable).map(PathBuf::from))
        .as_deref()
        .is_some_and(std::path::Path::exists)
}

/// Whether the overlay ceiling fixture is armed now.
pub(crate) fn overlay_ceiling_armed() -> bool {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    armed(OVERLAY_CEILING_ARM, &PATH)
}

/// Whether the storage exhaustion fixture is armed now.
pub(crate) fn storage_exhaustion_armed() -> bool {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    armed(STORAGE_EXHAUSTED_ARM, &PATH)
}

/// Holds a checkpoint before it materializes while the overlay ceiling
/// fixture is armed, for at most one second: longer than a
/// write's armed admission wait, so the wait expires, yet short, since the
/// refused write's terminal audit is a direct write that waits for it.
pub(crate) fn hold_checkpoint_while_overlay_armed() {
    for _ in 0..ARMED_CHECKPOINT_HOLD_POLLS {
        if !overlay_ceiling_armed() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The failure a checkpoint's redb transaction reports while the storage
/// exhaustion fixture is armed: the file system's full-device error,
/// classified by the production redb error boundary.
pub(crate) fn exhausted_checkpoint_error() -> Option<riffdb_storage_api::StorageError> {
    storage_exhaustion_armed().then(|| {
        crate::error::precommit_storage_error(redb::StorageError::Io(std::io::Error::from(
            std::io::ErrorKind::StorageFull,
        )))
    })
}
