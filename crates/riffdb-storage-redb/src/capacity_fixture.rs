//! `test-fixtures` hooks that reach the storage capacity refusals of
//! `ADR-0420` decision 8 through a real daemon. No other build reads them.
//!
//! - `RIFFDB_TEST_OVERLAY_CEILING_ARM=<path>`: while `<path>` exists the
//!   overlay admission bound is zero.
//! - `RIFFDB_TEST_CHECKPOINT_HOLD=<fifo>`: while the named pipe `<fifo>`
//!   exists, a checkpoint that starts blocks before it materializes until the
//!   test opens the pipe for writing and closes it. The test, not a timer,
//!   decides how long the checkpoint is held. A held checkpoint first creates
//!   `<fifo>.held`, so the test can tell that one is in flight.
//! - `RIFFDB_TEST_STORAGE_EXHAUSTED_ARM=<path>`: while `<path>` exists every
//!   redb commit fails as the file system reports a full device, writing
//!   nothing.

use std::path::PathBuf;
use std::sync::OnceLock;

const OVERLAY_CEILING_ARM: &str = "RIFFDB_TEST_OVERLAY_CEILING_ARM";
const CHECKPOINT_HOLD: &str = "RIFFDB_TEST_CHECKPOINT_HOLD";
const STORAGE_EXHAUSTED_ARM: &str = "RIFFDB_TEST_STORAGE_EXHAUSTED_ARM";
const STANDARD_OVERLAY_CEILING_BYTES: &str = "RIFFDB_TEST_STANDARD_OVERLAY_CEILING_BYTES";
const STANDARD_FOLD_START_ENTRIES: &str = "RIFFDB_TEST_STANDARD_FOLD_START_ENTRIES";

fn armed_path(
    variable: &'static str,
    slot: &'static OnceLock<Option<PathBuf>>,
) -> Option<&'static std::path::Path> {
    slot.get_or_init(|| std::env::var_os(variable).map(PathBuf::from))
        .as_deref()
        .filter(|path| path.exists())
}

/// Whether the overlay ceiling fixture is armed now.
pub(crate) fn overlay_ceiling_armed() -> bool {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    armed_path(OVERLAY_CEILING_ARM, &PATH).is_some()
}

/// Whether the storage exhaustion fixture is armed now.
pub(crate) fn storage_exhaustion_armed() -> bool {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    armed_path(STORAGE_EXHAUSTED_ARM, &PATH).is_some()
}

/// Holds a checkpoint before it materializes while the hold pipe exists:
/// it creates the `.held` marker beside the pipe, then opening the pipe's
/// read end blocks until the test opens the write end, and reading blocks
/// until the test closes it.
pub(crate) fn hold_checkpoint_while_requested() {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    let Some(path) = armed_path(CHECKPOINT_HOLD, &PATH) else {
        return;
    };
    let mut held = path.as_os_str().to_owned();
    held.push(".held");
    let _ = std::fs::write(held, b"");
    if let Ok(mut pipe) = std::fs::File::open(path) {
        let mut released = Vec::new();
        let _ = std::io::Read::read_to_end(&mut pipe, &mut released);
    }
}

/// The failure a redb commit reports while the storage exhaustion fixture is
/// armed: the file system's full-device error, as redb returns it.
pub(crate) fn exhausted_commit_error() -> Option<redb::CommitError> {
    storage_exhaustion_armed().then(|| {
        redb::CommitError::Storage(redb::StorageError::Io(std::io::Error::from(
            std::io::ErrorKind::StorageFull,
        )))
    })
}

/// Optional lowered 256-MiB overlay ceiling for `test-fixtures` daemons.
pub(crate) fn standard_overlay_ceiling_bytes() -> Option<usize> {
    static BYTES: OnceLock<Option<usize>> = OnceLock::new();
    *BYTES.get_or_init(|| {
        std::env::var(STANDARD_OVERLAY_CEILING_BYTES)
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|&value| {
                (4096..=riffdb_storage_api::MAX_COMPOSITE_OVERLAY_BYTES).contains(&value)
            })
    })
}

/// Optional lowered Standard fold-start entry threshold for `test-fixtures` daemons.
pub(crate) fn standard_fold_start_entries() -> Option<usize> {
    static ENTRIES: OnceLock<Option<usize>> = OnceLock::new();
    *ENTRIES.get_or_init(|| {
        std::env::var(STANDARD_FOLD_START_ENTRIES)
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|&value| {
                (1..=crate::deferred_rows::STANDARD_FOLD_START_ENTRIES).contains(&value)
            })
    })
}
