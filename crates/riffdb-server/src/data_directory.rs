//! One daemon and one store per data directory (`ADR-0353` decision 4).
//!
//! The runtime role state, `<data_dir>/replication-role-state-v1.json`, is
//! keyed by the database alias inside the directory that holds the database
//! file, so it belongs to exactly one store only when no other daemon's store
//! shares that directory. Before a daemon writes anything, and before a
//! reload provisions an added database:
//!
//! 1. **Ownership.** The daemon takes a non-blocking exclusive advisory lock
//!    (`flock`) on the data directory itself (no file is created) and keeps
//!    it while it serves a database there. The kernel releases it when the
//!    process exits, so a crash leaves nothing to clean up. A second daemon
//!    whose database file is in a held directory is refused.
//! 2. **Format.** Under that lock, and before anything reads a store's
//!    engine, every configured store at startup, and every added store on a
//!    reload, whose markers another release wrote, or whose markers do not
//!    decode, is refused with `RDB-FORMAT-0101` (AFC-015). Only markers are
//!    read.
//! 3. **Binding.** Under that lock each role state is read exactly once and
//!    applied only if it names the store beside it: the same database and the
//!    same store instance (`ADR-0398` decision 5). Every role variant records
//!    its `database_id` and the role state records the instance identity of
//!    the store it was written for; the store's are read without writing a
//!    byte (`riffdb_storage_redb::probe_store_identity`). A role state of
//!    another store, of another database, of a store with no identity, or of
//!    the earlier schema, which records no identity, is refused. A follower
//!    role state with no store beside it re-bootstraps, adopting the recorded
//!    identity, since bootstrap admits only a source serving the recorded
//!    database; a primary or demoted-standby role state with no store is
//!    refused, since a start would create a new database under it.
//!
//! Neither check has a bypass. Several databases of one daemon may share a
//! directory, since their role states are keyed by distinct aliases.

use std::collections::BTreeSet;
use std::fs::File;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use riffdb_types::DatabaseAlias;

use crate::config::{DatabaseConfig, ServerConfig, ServerConfigError};
use crate::replication_role_state::{
    PersistedReplicationRoleV1, RoleStateReadError, VerifiedRoleState,
    apply_persisted_role_overrides, data_directory_of, load_role_state_with_store_instance,
};

/// A data directory by device and inode, so a second path to the same
/// directory (a symlink or a relative spelling) is the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DirectoryKey {
    device: u64,
    inode: u64,
}

/// One held data directory and the databases this process serves from it.
struct OwnedDataDirectory {
    key: DirectoryKey,
    aliases: Vec<DatabaseAlias>,
    /// Holds the `flock` until the last database here is released.
    _lock: File,
}

/// Every data directory this process owns. An entry lives exactly as long as
/// a configured database is served from it, so both the entries and their
/// aliases are bounded by the databases one process serves.
static OWNED: Mutex<Vec<OwnedDataDirectory>> = Mutex::new(Vec::new());

fn owned() -> MutexGuard<'static, Vec<OwnedDataDirectory>> {
    // The registry holds no invariant a panic can break mid-update: every
    // mutation is a single push, retain, or alias edit.
    OWNED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The claims one startup or reload batch took. Dropping it without
/// [`Self::keep`] releases them, and with the last database of a directory
/// its lock, so a refused batch leaves the registry as it found it.
#[must_use]
#[derive(Debug, Default)]
pub(crate) struct DirectoryClaims {
    claimed: Vec<(DirectoryKey, DatabaseAlias)>,
}

impl DirectoryClaims {
    /// The batch was installed: its databases now hold their directories.
    pub(crate) fn keep(mut self) {
        self.claimed.clear();
    }
}

impl Drop for DirectoryClaims {
    fn drop(&mut self) {
        if self.claimed.is_empty() {
            return;
        }
        let mut owned = owned();
        for (key, alias) in &self.claimed {
            if let Some(entry) = owned.iter_mut().find(|entry| entry.key == *key) {
                entry.aliases.retain(|held| held != alias);
            }
        }
        owned.retain(|entry| !entry.aliases.is_empty());
    }
}

/// The database `alias` is no longer served: drop it from its directory, and
/// the directory's lock with its last database.
pub(crate) fn release(alias: &DatabaseAlias) {
    let mut owned = owned();
    for entry in owned.iter_mut() {
        entry.aliases.retain(|held| held != alias);
    }
    owned.retain(|entry| !entry.aliases.is_empty());
}

/// At startup, before anything is written: owns every database's data
/// directory for as long as the process serves it. The claims are released
/// when dropped unless [`bind_at_startup`] keeps them.
pub(crate) fn own_at_startup(
    config: &ServerConfig,
    current_directory: &Path,
) -> Result<DirectoryClaims, ServerConfigError> {
    let mut claims = DirectoryClaims::default();
    for database in config.databases() {
        let database_path = resolved_database_path(database, current_directory);
        claim(database.alias(), &database_path, &mut claims)?;
    }
    Ok(claims)
}

/// AFC-015: the storage-format decision comes first. Under the directory
/// locks, and before role-state binding probes a store's engine or demotion
/// reconciliation writes the data directory, every configured store whose
/// markers decode as another release's, or do not decode, is refused with
/// the ordinary `RDB-FORMAT-0101` refusal. It reads markers only and writes
/// nothing. An ambiguous or unavailable inventory may be this release's own
/// interrupted publication and passes to reconciliation as before.
pub(crate) fn refuse_foreign_formats_at_startup(
    config: &ServerConfig,
    current_directory: &Path,
) -> Result<(), crate::startup::RedbStartupError> {
    for database in config.databases() {
        let database_path = resolved_database_path(database, current_directory);
        crate::startup::refuse_foreign_format_before_role_recovery(&database_path)?;
    }
    Ok(())
}

/// At startup, after [`own_at_startup`] and the format decision: reads,
/// binds, and applies every role state once, then keeps `claims`. A refusal
/// changes nothing on disk.
pub(crate) fn bind_at_startup(
    config: &mut ServerConfig,
    current_directory: &Path,
    claims: DirectoryClaims,
) -> Result<(), ServerConfigError> {
    let roles = read_role_states(config, current_directory, |_| true)?;
    apply_persisted_role_overrides(config, &roles)?;
    claims.keep();
    Ok(())
}

/// Why a reload could not own and bind an added database.
#[derive(Debug)]
pub(crate) enum ReloadOwnershipError {
    /// Ownership or role-state binding refused it.
    Configuration(ServerConfigError),
    /// AFC-015: another release's format wrote the added store, or its
    /// markers do not decode. Decided from markers before its role state is
    /// bound; nothing was written. It names the added database's alias.
    UnsupportedFormat {
        database: DatabaseAlias,
        refusal: crate::startup::StartupFormatFailure,
    },
}

impl From<ServerConfigError> for ReloadOwnershipError {
    fn from(error: ServerConfigError) -> Self {
        Self::Configuration(error)
    }
}

/// For an inventory reload: owns the data directories of the `added`
/// databases, refuses any added store another release's format wrote, binds
/// their role states to their stores, and applies every candidate database's
/// role state once. As at startup the format decision comes first: under the
/// directory locks and before a role state is bound, so a newer store is
/// refused as newer, never as a role state of another store. Retained
/// databases already hold their directories and serve their open stores, so
/// their role states are read but not probed again. Blocking: run it off the
/// async workers.
pub(crate) fn own_and_bind_for_reload(
    candidate: &mut ServerConfig,
    added: &BTreeSet<DatabaseAlias>,
    current_directory: &Path,
) -> Result<DirectoryClaims, ReloadOwnershipError> {
    let mut claims = DirectoryClaims::default();
    for database in candidate.databases() {
        if added.contains(database.alias()) {
            let database_path = resolved_database_path(database, current_directory);
            claim(database.alias(), &database_path, &mut claims)?;
        }
    }
    for database in candidate.databases() {
        if added.contains(database.alias()) {
            let database_path = resolved_database_path(database, current_directory);
            if let Some(refusal) = crate::startup::foreign_format_refusal(&database_path) {
                return Err(ReloadOwnershipError::UnsupportedFormat {
                    database: database.alias().clone(),
                    refusal,
                });
            }
        }
    }
    let roles = read_role_states(candidate, current_directory, |database| {
        added.contains(database.alias())
    })?;
    apply_persisted_role_overrides(candidate, &roles)?;
    Ok(claims)
}

fn resolved_database_path(database: &DatabaseConfig, current_directory: &Path) -> PathBuf {
    if database.database_path().is_absolute() {
        database.database_path().to_path_buf()
    } else {
        current_directory.join(database.database_path())
    }
}

fn claim(
    alias: &DatabaseAlias,
    database_path: &Path,
    claims: &mut DirectoryClaims,
) -> Result<(), ServerConfigError> {
    let handle = match File::open(data_directory_of(database_path)) {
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
    let key = DirectoryKey {
        device: metadata.dev(),
        inode: metadata.ino(),
    };
    let mut owned = owned();
    if let Some(entry) = owned.iter_mut().find(|entry| entry.key == key) {
        if !entry.aliases.contains(alias) {
            entry.aliases.push(alias.clone());
            claims.claimed.push((key, alias.clone()));
        }
        return Ok(());
    }
    match handle.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(ServerConfigError::DataDirectoryInUse {
                alias: alias.clone(),
            });
        }
        Err(std::fs::TryLockError::Error(_)) => return Err(ServerConfigError::InvalidPath),
    }
    owned.push(OwnedDataDirectory {
        key,
        aliases: vec![alias.clone()],
        _lock: handle,
    });
    claims.claimed.push((key, alias.clone()));
    Ok(())
}

/// Reads each database's role state once, in configuration order, binding
/// those `bind` selects to the store beside them.
fn read_role_states(
    config: &ServerConfig,
    current_directory: &Path,
    bind: impl Fn(&DatabaseConfig) -> bool,
) -> Result<Vec<Option<VerifiedRoleState>>, ServerConfigError> {
    let mut roles = Vec::with_capacity(config.databases().len());
    for database in config.databases() {
        let database_path = resolved_database_path(database, current_directory);
        // An invalid role state, including one of the earlier v1 schema, is
        // refused with or without a store (ADR-0399 decision 11).
        let verified = load_role_state_with_store_instance(&database_path, database.alias())
            .map_err(|RoleStateReadError::Invalid| {
                ServerConfigError::InvalidFollowerConfiguration
            })?;
        if let Some(verified) = &verified
            && bind(database)
        {
            bind_to_store(database, verified, &database_path)?;
        }
        roles.push(verified);
    }
    Ok(roles)
}

fn bind_to_store(
    database: &DatabaseConfig,
    verified: &VerifiedRoleState,
    database_path: &Path,
) -> Result<(), ServerConfigError> {
    let another_store = || ServerConfigError::RoleStateOfAnotherStore {
        alias: database.alias().clone(),
    };
    let role = &verified.role;
    let recorded = role.database_id().ok_or_else(another_store)?;
    match riffdb_storage_redb::probe_store_identity(database_path) {
        Ok(Some(store))
            if store.database_id == recorded
                && store.store_instance == Some(verified.store_instance) =>
        {
            Ok(())
        }
        // A follower re-bootstraps a missing store from a source that must
        // serve the recorded database, and the new store takes the recorded
        // identity.
        Ok(None) if matches!(role, PersistedReplicationRoleV1::AttachedFollower { .. }) => Ok(()),
        Ok(None) => Err(ServerConfigError::RoleStateWithoutStore {
            alias: database.alias().clone(),
        }),
        // Another store, of this database or another, a store with no
        // identity, or one whose identities cannot be read.
        Ok(Some(_)) | Err(_) => Err(another_store()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "riffdb-data-directory-{name}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn database(directory: &Path, alias: &str) -> (DatabaseAlias, PathBuf) {
        (
            DatabaseAlias::new(alias.to_owned()).unwrap(),
            directory.join(format!("{alias}.redb")),
        )
    }

    /// Whether another open file description can lock `directory` now.
    fn lockable(directory: &Path) -> bool {
        File::open(directory).unwrap().try_lock().is_ok()
    }

    fn held_entries(directory: &Path) -> usize {
        let metadata = std::fs::metadata(directory).unwrap();
        owned()
            .iter()
            .filter(|entry| entry.key.device == metadata.dev() && entry.key.inode == metadata.ino())
            .map(|entry| entry.aliases.len())
            .sum()
    }

    // A directory is locked while any of its databases is served, released
    // with its last one, and a dropped batch releases exactly what it took.
    // Churn leaves the registry bounded by the databases still served.
    // req: REP-011
    #[test]
    fn directory_claims_release_with_the_last_database_and_with_a_refused_batch() {
        let scratch = Scratch::new("claims");
        let shared = scratch.0.join("shared");
        std::fs::create_dir_all(&shared).unwrap();
        let first = database(&shared, "dirfirst");
        let second = database(&shared, "dirsecond");

        let mut startup = DirectoryClaims::default();
        claim(&first.0, &first.1, &mut startup).unwrap();
        startup.keep();
        assert!(!lockable(&shared));

        let mut refused = DirectoryClaims::default();
        claim(&second.0, &second.1, &mut refused).unwrap();
        assert_eq!(held_entries(&shared), 2);
        drop(refused);
        assert_eq!(held_entries(&shared), 1);
        assert!(!lockable(&shared));

        for _ in 0..64 {
            let mut added = DirectoryClaims::default();
            claim(&second.0, &second.1, &mut added).unwrap();
            added.keep();
            release(&second.0);
        }
        assert_eq!(held_entries(&shared), 1);

        release(&first.0);
        assert_eq!(held_entries(&shared), 0);
        assert!(lockable(&shared));
    }
}
