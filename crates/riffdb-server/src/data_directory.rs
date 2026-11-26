//! One daemon and one store per data directory (`ADR-0353` decision 4).
//!
//! The runtime role state, `<data_dir>/replication-role-state-v1.json`, is
//! keyed by the database alias inside the directory that holds the database
//! file, so it belongs to exactly one store only when no other daemon's store
//! shares that directory. Two checks enforce that before a daemon writes
//! anything:
//!
//! - **Ownership.** The daemon takes a non-blocking exclusive advisory lock
//!   (`flock`) on each data directory and keeps it for its lifetime, as
//!   `etcd` and `PostgreSQL` hold their data directory. The kernel releases it
//!   when the process exits, so a crash leaves nothing to clean up. The lock
//!   is on the directory itself: no file is created. A second daemon whose
//!   database file is in a held directory is refused.
//! - **Binding.** A role state is applied only to the store whose database
//!   identity it records. Every role variant already records its
//!   `database_id`, so no role-state format changes. The store's identity is
//!   read from its journal header, or for a journal-less store (a follower's)
//!   from a read-only engine open, after the crash repair any open performs.
//!
//! Neither check has a bypass. Several databases of one daemon may share a
//! directory, since their role states are keyed by distinct aliases.

use std::fs::File;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::config::{DatabaseConfig, ServerConfigError};
use crate::replication_role_state::load_verified_role_state;

/// One held data directory, identified by device and inode so a second path
/// to the same directory (a symlink or a relative spelling) is the same one.
struct OwnedDataDirectory {
    device: u64,
    inode: u64,
    /// Holds the `flock` until the process exits.
    _lock: File,
}

/// Every data directory this process owns. A process serves at most
/// `MAX_DATABASES_PER_PROCESS` databases, which bounds it.
static OWNED: Mutex<Vec<OwnedDataDirectory>> = Mutex::new(Vec::new());

fn resolved_database_path(database: &DatabaseConfig, current_directory: &Path) -> PathBuf {
    if database.database_path().is_absolute() {
        database.database_path().to_path_buf()
    } else {
        current_directory.join(database.database_path())
    }
}

/// The directory holding the database file, the directory role state and
/// attachment intent paths are derived from.
fn data_directory_of(database_path: &Path) -> &Path {
    database_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// Takes ownership of every database's data directory for the rest of the
/// process, then refuses any role state that was not written for its store.
/// Returns before anything is written; a refusal leaves every byte as it was.
pub(crate) fn claim_and_verify<'a>(
    databases: impl IntoIterator<Item = &'a DatabaseConfig> + Clone,
    current_directory: &Path,
) -> Result<(), ServerConfigError> {
    for database in databases.clone() {
        claim(database, current_directory)?;
    }
    for database in databases {
        verify_role_state_binding(database, current_directory)?;
    }
    Ok(())
}

fn claim(database: &DatabaseConfig, current_directory: &Path) -> Result<(), ServerConfigError> {
    let database_path = resolved_database_path(database, current_directory);
    let directory = data_directory_of(&database_path);
    let handle = match File::open(directory) {
        Ok(handle) => handle,
        // Nothing can own a directory that does not exist; storage refuses
        // the missing parent itself, as it always has.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(ServerConfigError::InvalidPath),
    };
    let metadata = handle
        .metadata()
        .map_err(|_| ServerConfigError::InvalidPath)?;
    if !metadata.is_dir() {
        return Err(ServerConfigError::InvalidPath);
    }
    let mut owned = OWNED.lock().map_err(|_| ServerConfigError::InvalidPath)?;
    if owned
        .iter()
        .any(|held| held.device == metadata.dev() && held.inode == metadata.ino())
    {
        return Ok(());
    }
    match handle.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(ServerConfigError::DataDirectoryInUse {
                alias: database.alias().clone(),
            });
        }
        Err(std::fs::TryLockError::Error(_)) => return Err(ServerConfigError::InvalidPath),
    }
    owned.push(OwnedDataDirectory {
        device: metadata.dev(),
        inode: metadata.ino(),
        _lock: handle,
    });
    Ok(())
}

fn verify_role_state_binding(
    database: &DatabaseConfig,
    current_directory: &Path,
) -> Result<(), ServerConfigError> {
    let database_path = resolved_database_path(database, current_directory);
    let Some(role) = load_verified_role_state(&database_path, database.alias())? else {
        return Ok(());
    };
    let refused = || ServerConfigError::RoleStateOfAnotherStore {
        alias: database.alias().clone(),
    };
    let recorded = role.database_id().ok_or_else(refused)?;
    match riffdb_storage_redb::probe_store_database_id(&database_path) {
        Ok(Some(store)) if store == recorded => Ok(()),
        // A role state with no store beside it, a store of another database,
        // or a store whose identity cannot be read: none can be bound.
        Ok(Some(_) | None) | Err(_) => Err(refused()),
    }
}
