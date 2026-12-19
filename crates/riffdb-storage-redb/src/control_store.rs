//! `<database>.control.redb`: the node-local control store (ADR-0387 decision 11).
//!
//! The store has its own redb file and writer, separate from the database,
//! its journal, backups and archives; the commit coordinator never writes it.
//! Every mutation commits with immediate durability before it returns. It is
//! reachable only through [`crate::RedbMaintenanceStorage`], the exclusive
//! maintenance owner, and refuses every operation once that owner is released,
//! so restore, bootstrap and every other owner-taking operation exclude a live
//! control store (premise U7).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
};
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlCodecError, ControlInitialMembershipV1, ControlLogEntryV1,
    ControlLogIdV1, ControlLogStateV1, ControlNodeEntropyV1, ControlNodeIdV1,
    ControlPeerHighWaterV1, ControlSnapshotV1, ControlStateMachineV1, ControlStoreGenesisV1,
    ControlStoreIdentityV1, ControlStorePort, ControlVoteV1, MAX_CONTROL_BATCH_ENTRIES_V1,
    MAX_CONTROL_MEMBERS_V1, MAX_CONTROL_RETAINED_ENTRIES_V1, decode_control_identity,
    decode_control_initial_membership, decode_control_log_entry, decode_control_log_id,
    decode_control_peer_high_water, decode_control_rollback_counter, decode_control_snapshot,
    decode_control_state_machine, decode_control_vote, encode_control_identity,
    encode_control_initial_membership, encode_control_log_entry, encode_control_log_id,
    encode_control_peer_high_water, encode_control_rollback_counter, encode_control_snapshot,
    encode_control_state_machine, encode_control_vote,
};
use riffdb_storage_api::{StorageError, StorageErrorKind};

use crate::error::{
    commit_error, database_error, precommit_storage_error, storage_error, table_error,
    transaction_error,
};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("riffdb_control_meta_v1");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("riffdb_control_log_v1");

const KEY_FORMAT: &str = "format";
const KEY_IDENTITY: &str = "identity";
const KEY_VOTE: &str = "vote";
const KEY_COMMITTED: &str = "committed";
const KEY_PURGED: &str = "purged";
const KEY_STATE: &str = "state";
const KEY_SNAPSHOT: &str = "snapshot";
const KEY_INITIAL_MEMBERSHIP: &str = "initial_membership";
const KEY_ROLLBACK_COUNTER: &str = "rollback_counter";
const KEY_PEER_HIGH_WATER: &str = "peer_high_water";
const FORMAT_V1: &[u8] = b"riffdb-control-store-v1";

/// File-name suffix appended to the configured database path.
pub const CONTROL_STORE_SUFFIX: &str = ".control.redb";

/// Suffix of the staging file a creation writes before publishing it.
const STAGING_SUFFIX: &str = ".creating";

fn staging_path(path: &Path) -> PathBuf {
    let mut staging = path.as_os_str().to_os_string();
    staging.push(STAGING_SUFFIX);
    PathBuf::from(staging)
}

/// The control store path of `database_file`.
#[must_use]
pub fn control_store_path(database_file: &Path) -> PathBuf {
    let mut path = database_file.as_os_str().to_os_string();
    path.push(CONTROL_STORE_SUFFIX);
    PathBuf::from(path)
}

/// Lifetime of the exclusive maintenance owner, shared with its control store.
///
/// The owner declares this field first, so it drops before the ownership
/// lock: once the owner is released no control store operation runs.
#[derive(Debug)]
pub(crate) struct ControlStoreCustody {
    live: Arc<RwLock<bool>>,
    /// Serializes creating and opening the store's files (review N3).
    files: Arc<std::sync::Mutex<()>>,
    /// Serializes all reads and atomic durable writes of
    /// `control-rollback*.v1` across `RedbControlStore`,
    /// `ControlRollbackWriter`, and `RedbMaintenanceStorage` so concurrent
    /// counter mirroring and acknowledged-tail updates never collide on the
    /// `.tmp` staging file.
    rollback_marker: Arc<std::sync::Mutex<()>>,
}

impl ControlStoreCustody {
    pub(crate) fn new() -> Self {
        Self {
            live: Arc::new(RwLock::new(true)),
            files: Arc::new(std::sync::Mutex::new(())),
            rollback_marker: Arc::new(std::sync::Mutex::new(())),
        }
    }

    /// Holds the creation lock while a store file is created or opened.
    pub(crate) fn lock_files(&self) -> std::sync::MutexGuard<'_, ()> {
        self.files
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Holds the rollback-marker lock while reading or atomically rewriting
    /// `control-rollback*.v1`.
    pub(crate) fn lock_rollback_marker(&self) -> std::sync::MutexGuard<'_, ()> {
        self.rollback_marker
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    pub(crate) fn share(&self) -> Arc<RwLock<bool>> {
        self.live.clone()
    }

    pub(crate) fn share_rollback_marker(&self) -> Arc<std::sync::Mutex<()>> {
        self.rollback_marker.clone()
    }
}

impl Drop for ControlStoreCustody {
    fn drop(&mut self) {
        // Waits for any operation in flight, then refuses every later one.
        let mut live = self
            .live
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        *live = false;
    }
}

/// A control durability boundary, for the process-kill matrix.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlDurabilityBoundary {
    /// `save_vote`.
    SaveVote,
    /// `append`.
    Append,
    /// `truncate_after`.
    Truncate,
    /// `purge_through`.
    Purge,
    /// `save_committed`.
    SaveCommitted,
    /// `save_state_machine`.
    Apply,
    /// `save_snapshot`.
    SaveSnapshot,
    /// `install_snapshot`.
    InstallSnapshot,
    /// `save_initial_membership`.
    SaveInitialMembership,
    /// `merge_peer_high_water` / `prune_peer_high_water`.
    PeerHighWater,
    /// Store creation.
    Create,
}

/// Whether a kill lands before the commit or after it, before the return.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlKillPhase {
    /// The transaction is written but not committed.
    BeforeCommit,
    /// The transaction is durable; the caller has not seen it.
    AfterCommit,
    /// Creation only: the store is linked under its final name and the
    /// staging name both.
    AfterLink,
    /// Creation only: the store is published under its final name.
    AfterPublish,
}

/// Aborts the process at the `occurrence`-th crossing of one boundary.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlKillPoint {
    /// The boundary.
    pub boundary: ControlDurabilityBoundary,
    /// Before or after the commit.
    pub phase: ControlKillPhase,
    /// One-based crossing to abort at.
    pub occurrence: u32,
}

/// The armed creation kill phase; creation has no store to arm yet.
#[cfg(feature = "test-fixtures")]
static CREATE_KILL: std::sync::Mutex<Option<ControlKillPhase>> = std::sync::Mutex::new(None);

/// Arms one process kill inside the next control store creation.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn arm_control_store_create_kill(phase: ControlKillPhase) {
    *CREATE_KILL
        .lock()
        .unwrap_or_else(|poison| poison.into_inner()) = Some(phase);
}

/// Entropy for a rival creation the next creation runs at its race window.
#[cfg(feature = "test-fixtures")]
static CREATE_RACE: std::sync::Mutex<Option<ControlNodeEntropyV1>> = std::sync::Mutex::new(None);

/// Arms a rival creation: the next creation, between finding no store and
/// publishing its own, first creates and publishes a store with `entropy`
/// (review N3). Within one process the owner's lock already serializes
/// creations; this drives the publish step's own refusal to replace a store.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn arm_control_store_create_race(entropy: ControlNodeEntropyV1) {
    *CREATE_RACE
        .lock()
        .unwrap_or_else(|poison| poison.into_inner()) = Some(entropy);
}

fn cross_create(phase: ControlKillPhase) {
    #[cfg(feature = "test-fixtures")]
    if *CREATE_KILL
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        == Some(phase)
    {
        std::process::abort();
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = phase;
}

#[derive(Debug, Default)]
struct KillState {
    point: Option<ControlKillPoint>,
    crossings: u32,
}

/// The redb control store of one database.
pub struct RedbControlStore {
    /// The control store's own redb engine, never the database's.
    engine: Database,
    identity: ControlStoreIdentityV1,
    custody: Arc<RwLock<bool>>,
    kill: std::sync::Mutex<KillState>,
    /// Optional path to `<backup_root>/.maintenance/control-rollback.v1`
    /// updated after every rollback-counter-advancing durable mutation and
    /// before returning (ADR-0387 Amendment 10 item 1).
    rollback_mirror: Option<PathBuf>,
    /// Serializes mirror updates with `ControlRollbackWriter` and
    /// `RedbMaintenanceStorage` so monotonic writes to `control-rollback.v1`
    /// never race each other on its `.tmp` staging file.
    mirror_lock: Arc<std::sync::Mutex<()>>,
}

impl std::fmt::Debug for RedbControlStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedbControlStore")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

fn codec(error: ControlCodecError) -> StorageError {
    storage_error(match error {
        ControlCodecError::IncompatibleVersion => StorageErrorKind::IncompatibleFormat,
        ControlCodecError::LimitExceeded => StorageErrorKind::LimitExceeded,
        ControlCodecError::Invalid => StorageErrorKind::CorruptData,
    })
}

fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

fn unavailable() -> StorageError {
    storage_error(StorageErrorKind::Unavailable)
}

fn get_meta<T>(
    engine: &Database,
    key: &str,
    decode: impl FnOnce(&[u8]) -> Result<T, ControlCodecError>,
) -> Result<Option<T>, StorageError> {
    let read = engine.begin_read().map_err(transaction_error)?;
    let table = read.open_table(META).map_err(table_error)?;
    let value = table.get(key).map_err(precommit_storage_error)?;
    value
        .map(|value| decode(value.value()).map_err(codec))
        .transpose()
}

/// A checked, encoded [`ControlStoreGenesisV1`].
enum Genesis {
    Seed {
        entries: Vec<(u64, Vec<u8>)>,
        committed: Vec<u8>,
        vote: Vec<u8>,
    },
    Initial(Vec<u8>),
}

impl Genesis {
    /// Checks `genesis` against the new store's identity: a seed's entries
    /// run from index 0 without a hole, are all committed and name this
    /// node's vote; an initial membership is this cluster's and records this
    /// node.
    fn encode(
        genesis: &ControlStoreGenesisV1,
        node_id: riffdb_storage_api::control_store::ControlNodeIdV1,
        cluster_id: ControlClusterIdV1,
    ) -> Result<Self, StorageError> {
        match genesis {
            ControlStoreGenesisV1::Seed {
                entries,
                committed,
                vote,
            } => {
                let contiguous = entries.iter().enumerate().all(|(position, entry)| {
                    u64::try_from(position).is_ok_and(|position| entry.log_id.index == position)
                });
                if entries.is_empty()
                    || entries.len() > MAX_CONTROL_BATCH_ENTRIES_V1
                    || !contiguous
                    || entries.last().map(|entry| entry.log_id) != Some(*committed)
                    || vote.node_id != node_id
                    || !vote.committed
                {
                    return Err(invariant());
                }
                Ok(Self::Seed {
                    entries: entries
                        .iter()
                        .map(|entry| {
                            Ok((
                                entry.log_id.index,
                                encode_control_log_entry(entry).map_err(codec)?,
                            ))
                        })
                        .collect::<Result<_, StorageError>>()?,
                    committed: encode_control_log_id(*committed).map_err(codec)?,
                    vote: encode_control_vote(vote).map_err(codec)?,
                })
            }
            ControlStoreGenesisV1::Initial(initial) => {
                if initial.cluster_id != cluster_id
                    || !initial.membership.members().contains_key(&node_id)
                {
                    return Err(storage_error(StorageErrorKind::RequestConflict));
                }
                Ok(Self::Initial(
                    encode_control_initial_membership(initial).map_err(codec)?,
                ))
            }
        }
    }
}

impl RedbControlStore {
    /// Creates the store at `path` with the node id `node_entropy` denotes,
    /// durably and atomically: the store is built and committed under a
    /// staging name in the same directory, then hard-linked into place, which
    /// never replaces an existing store. A crash leaves either no store, and
    /// creation may run again, or the complete store. The caller holds the
    /// owner's creation lock. `genesis` is written in the store's first
    /// transaction (ADR-0414 decision 4(c) and 5), so a published store
    /// always holds its seed or initial membership; only tests create one
    /// without.
    pub(crate) fn create(
        path: &Path,
        node_entropy: ControlNodeEntropyV1,
        cluster_id: ControlClusterIdV1,
        genesis: Option<&ControlStoreGenesisV1>,
        custody: &ControlStoreCustody,
        rollback_mirror: Option<PathBuf>,
    ) -> Result<Self, StorageError> {
        // The caller supplies the entropy (ADR-0018: this crate holds no
        // entropy source); bytes that denote no node id are refused before
        // any file is written.
        let node_id = node_entropy.node_id().ok_or_else(invariant)?;
        let genesis = genesis
            .map(|genesis| Genesis::encode(genesis, node_id, cluster_id))
            .transpose()?;
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => return Err(storage_error(StorageErrorKind::RequestConflict)),
            Err(_) => return Err(unavailable()),
        }
        #[cfg(feature = "test-fixtures")]
        {
            let rival = CREATE_RACE
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .take();
            if let Some(rival) = rival {
                drop(Self::create(path, rival, cluster_id, None, custody, None)?);
            }
        }
        let staging = staging_path(path);
        // Under the exclusive owner, with no store published, a staging file
        // is an abandoned creation that never recorded a vote.
        match fs::symlink_metadata(&staging) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Ok(metadata) if metadata.file_type().is_file() => {
                fs::remove_file(&staging).map_err(|_| unavailable())?;
                crate::backup::sync_parent(path)?;
            }
            Ok(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
            Err(_) => return Err(unavailable()),
        }
        let identity = ControlStoreIdentityV1 {
            node_id,
            cluster_id,
        };
        let encoded = encode_control_identity(&identity).map_err(codec)?;
        {
            let engine = Database::builder()
                .create(&staging)
                .map_err(database_error)?;
            let mut write = engine.begin_write().map_err(transaction_error)?;
            write
                .set_durability(Durability::Immediate)
                .map_err(|_| invariant())?;
            {
                let mut meta = write.open_table(META).map_err(table_error)?;
                meta.insert(KEY_FORMAT, FORMAT_V1)
                    .map_err(precommit_storage_error)?;
                meta.insert(KEY_IDENTITY, encoded.as_slice())
                    .map_err(precommit_storage_error)?;
                let initial_counter = encode_control_rollback_counter(1);
                meta.insert(KEY_ROLLBACK_COUNTER, initial_counter.as_slice())
                    .map_err(precommit_storage_error)?;
                let mut log = write.open_table(LOG).map_err(table_error)?;
                match &genesis {
                    None => {}
                    Some(Genesis::Seed {
                        entries,
                        committed,
                        vote,
                    }) => {
                        for (index, bytes) in entries {
                            log.insert(*index, bytes.as_slice())
                                .map_err(precommit_storage_error)?;
                        }
                        meta.insert(KEY_COMMITTED, committed.as_slice())
                            .map_err(precommit_storage_error)?;
                        meta.insert(KEY_VOTE, vote.as_slice())
                            .map_err(precommit_storage_error)?;
                    }
                    Some(Genesis::Initial(initial)) => {
                        meta.insert(KEY_INITIAL_MEMBERSHIP, initial.as_slice())
                            .map_err(precommit_storage_error)?;
                    }
                }
            }
            cross_create(ControlKillPhase::BeforeCommit);
            write.commit().map_err(commit_error)?;
            cross_create(ControlKillPhase::AfterCommit);
        }
        // Publish without replacing (review N3): a hard link fails if a store
        // appeared at `path` since the check, where a rename would silently
        // replace it and strand its owner on an unlinked file.
        if let Err(error) = fs::hard_link(&staging, path) {
            let _ = fs::remove_file(&staging);
            return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
                storage_error(StorageErrorKind::RequestConflict)
            } else {
                unavailable()
            });
        }
        cross_create(ControlKillPhase::AfterLink);
        fs::remove_file(&staging).map_err(|_| unavailable())?;
        crate::backup::sync_parent(path)?;
        cross_create(ControlKillPhase::AfterPublish);
        let store = Self::open(path, custody, rollback_mirror)?;
        if store.identity != identity {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        store.mirror_counter(1)?;
        Ok(store)
    }

    /// Opens the existing store at `path`; a missing store is refused.
    pub(crate) fn open(
        path: &Path,
        custody: &ControlStoreCustody,
        rollback_mirror: Option<PathBuf>,
    ) -> Result<Self, StorageError> {
        let metadata = fs::symlink_metadata(path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                storage_error(StorageErrorKind::InvariantViolation)
            } else {
                unavailable()
            }
        })?;
        if !metadata.file_type().is_file() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        // With the store published and the owner's creation lock held, a
        // staging file is left by a creation that stopped after linking the
        // store or after losing the race to publish; neither holds a vote.
        let staging = staging_path(path);
        match fs::symlink_metadata(&staging) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Ok(staged) if staged.file_type().is_file() => {
                fs::remove_file(&staging).map_err(|_| unavailable())?;
                crate::backup::sync_parent(path)?;
            }
            Ok(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
            Err(_) => return Err(unavailable()),
        }
        let engine = Database::builder().open(path).map_err(database_error)?;
        let format = get_meta(&engine, KEY_FORMAT, |bytes| Ok(bytes.to_vec()))?;
        if format.as_deref() != Some(FORMAT_V1) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let identity = get_meta(&engine, KEY_IDENTITY, decode_control_identity)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        Ok(Self {
            engine,
            identity,
            custody: custody.share(),
            kill: std::sync::Mutex::default(),
            rollback_mirror,
            mirror_lock: custody.share_rollback_marker(),
        })
    }

    /// Creates a real redb control store backed by an injected
    /// [`redb::StorageBackend`] (such as `SimBackend`) for deterministic
    /// simulation (ADR-0423 decision 3). Test-fixtures only.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn create_with_backend(
        backend: Box<dyn redb::StorageBackend>,
        node_entropy: ControlNodeEntropyV1,
        cluster_id: ControlClusterIdV1,
        genesis: Option<&ControlStoreGenesisV1>,
    ) -> Result<Self, StorageError> {
        let node_id = node_entropy.node_id().ok_or_else(invariant)?;
        let genesis = genesis
            .map(|genesis| Genesis::encode(genesis, node_id, cluster_id))
            .transpose()?;
        let identity = ControlStoreIdentityV1 {
            node_id,
            cluster_id,
        };
        let encoded = encode_control_identity(&identity).map_err(codec)?;
        let engine = Database::builder()
            .create_with_backend(crate::media::DynStorageBackend(backend))
            .map_err(database_error)?;
        let mut write = engine.begin_write().map_err(transaction_error)?;
        write
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;
        {
            let mut meta = write.open_table(META).map_err(table_error)?;
            meta.insert(KEY_FORMAT, FORMAT_V1)
                .map_err(precommit_storage_error)?;
            meta.insert(KEY_IDENTITY, encoded.as_slice())
                .map_err(precommit_storage_error)?;
            let initial_counter = encode_control_rollback_counter(1);
            meta.insert(KEY_ROLLBACK_COUNTER, initial_counter.as_slice())
                .map_err(precommit_storage_error)?;
            let mut log = write.open_table(LOG).map_err(table_error)?;
            match &genesis {
                None => {}
                Some(Genesis::Seed {
                    entries,
                    committed,
                    vote,
                }) => {
                    for (index, bytes) in entries {
                        log.insert(*index, bytes.as_slice())
                            .map_err(precommit_storage_error)?;
                    }
                    meta.insert(KEY_COMMITTED, committed.as_slice())
                        .map_err(precommit_storage_error)?;
                    meta.insert(KEY_VOTE, vote.as_slice())
                        .map_err(precommit_storage_error)?;
                }
                Some(Genesis::Initial(initial)) => {
                    meta.insert(KEY_INITIAL_MEMBERSHIP, initial.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
        }
        write.commit().map_err(commit_error)?;
        Ok(Self {
            engine,
            identity,
            custody: Arc::new(RwLock::new(true)),
            kill: std::sync::Mutex::default(),
            rollback_mirror: None,
            mirror_lock: Arc::new(std::sync::Mutex::new(())),
        })
    }

    /// Reopens an existing redb control store backed by an injected
    /// [`redb::StorageBackend`] (such as `SimBackend`) after a simulated crash
    /// or restart (ADR-0423 decision 3). Test-fixtures only.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn open_with_backend(backend: Box<dyn redb::StorageBackend>) -> Result<Self, StorageError> {
        let engine = Database::builder()
            .create_with_backend(crate::media::DynStorageBackend(backend))
            .map_err(database_error)?;
        let format = get_meta(&engine, KEY_FORMAT, |bytes| Ok(bytes.to_vec()))?;
        if format.as_deref() != Some(FORMAT_V1) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let identity = get_meta(&engine, KEY_IDENTITY, decode_control_identity)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        Ok(Self {
            engine,
            identity,
            custody: Arc::new(RwLock::new(true)),
            kill: std::sync::Mutex::default(),
            rollback_mirror: None,
            mirror_lock: Arc::new(std::sync::Mutex::new(())),
        })
    }

    /// Bumps `KEY_ROLLBACK_COUNTER` atomically inside `write` and returns the
    /// new counter value.
    fn bump_rollback_counter(write: &redb::WriteTransaction) -> Result<u64, StorageError> {
        let mut meta = write.open_table(META).map_err(table_error)?;
        let current = meta
            .get(KEY_ROLLBACK_COUNTER)
            .map_err(precommit_storage_error)?
            .map(|value| decode_control_rollback_counter(value.value()).map_err(codec))
            .transpose()?
            .unwrap_or(0);
        let next = current.saturating_add(1);
        let encoded = encode_control_rollback_counter(next);
        meta.insert(KEY_ROLLBACK_COUNTER, encoded.as_slice())
            .map_err(precommit_storage_error)?;
        Ok(next)
    }

    /// Mirrors `counter` to `<backup_root>/.maintenance/control-rollback.v1`
    /// after `<database>.control.redb` commits and before returning (ADR-0387
    /// Amendment 10 item 1).
    fn mirror_counter(&self, counter: u64) -> Result<(), StorageError> {
        let Some(path) = &self.rollback_mirror else {
            return Ok(());
        };
        self.with_custody(|| {
            let _guard = self
                .mirror_lock
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            crate::maintenance::advance_control_rollback_marker_at(
                path,
                self.identity,
                counter,
                0,
                0,
            )
        })
    }

    /// Arms one process kill at a durability boundary.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn arm_kill_point(&self, point: ControlKillPoint) {
        let mut kill = self
            .kill
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        kill.point = Some(point);
        kill.crossings = 0;
    }

    fn cross(&self, boundary: ControlDurabilityBoundary, phase: ControlKillPhase) {
        let mut kill = self
            .kill
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let Some(point) = kill.point else {
            return;
        };
        if point.boundary != boundary {
            return;
        }
        if phase == ControlKillPhase::BeforeCommit {
            kill.crossings = kill.crossings.saturating_add(1);
        }
        if point.phase == phase && kill.crossings == point.occurrence {
            std::process::abort();
        }
    }

    fn with_custody<T>(
        &self,
        operation: impl FnOnce() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let live = self.custody.read().map_err(|_| unavailable())?;
        if !*live {
            return Err(unavailable());
        }
        let result = operation();
        drop(live);
        result
    }

    fn write(
        &self,
        boundary: ControlDurabilityBoundary,
        body: impl FnOnce(&redb::WriteTransaction) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.with_custody(|| {
            let mut write = self.engine.begin_write().map_err(transaction_error)?;
            write
                .set_durability(Durability::Immediate)
                .map_err(|_| invariant())?;
            body(&write)?;
            self.cross(boundary, ControlKillPhase::BeforeCommit);
            write.commit().map_err(commit_error)?;
            self.cross(boundary, ControlKillPhase::AfterCommit);
            Ok(())
        })
    }

    fn put_meta(
        write: &redb::WriteTransaction,
        key: &str,
        value: &[u8],
    ) -> Result<(), StorageError> {
        let mut meta = write.open_table(META).map_err(table_error)?;
        meta.insert(key, value).map_err(precommit_storage_error)?;
        Ok(())
    }

    fn meta<T>(
        &self,
        key: &str,
        decode: impl FnOnce(&[u8]) -> Result<T, ControlCodecError>,
    ) -> Result<Option<T>, StorageError> {
        self.with_custody(|| get_meta(&self.engine, key, decode))
    }

    /// Whether `state` applies a membership that records this node: the
    /// point at which the initial membership is deleted for good.
    fn records_me(&self, state: &ControlStateMachineV1) -> bool {
        state.membership_log_id.is_some()
            && state
                .membership
                .members()
                .contains_key(&self.identity.node_id)
    }

    /// Writes the applied state and, when it records this node, deletes the
    /// initial membership in the same transaction (ADR-0393 decision 5).
    fn put_state(
        &self,
        write: &redb::WriteTransaction,
        state: &ControlStateMachineV1,
        encoded: &[u8],
    ) -> Result<(), StorageError> {
        let mut meta = write.open_table(META).map_err(table_error)?;
        meta.insert(KEY_STATE, encoded)
            .map_err(precommit_storage_error)?;
        if self.records_me(state) {
            meta.remove(KEY_INITIAL_MEMBERSHIP)
                .map_err(precommit_storage_error)?;
        }
        // ADR-0387 Amendment 10 item 2: prune removed members from peer
        // high-water marks when committed membership changes.
        if state.membership_log_id.is_some() {
            let existing = meta
                .get(KEY_PEER_HIGH_WATER)
                .map_err(precommit_storage_error)?
                .map(|value| decode_control_peer_high_water(value.value()).map_err(codec))
                .transpose()?;
            if let Some(existing) = existing {
                let members = state.membership.members();
                if existing.keys().any(|id| !members.contains_key(id)) {
                    let pruned: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1> = existing
                        .into_iter()
                        .filter(|(id, _)| members.contains_key(id))
                        .collect();
                    let bytes = encode_control_peer_high_water(&pruned).map_err(codec)?;
                    meta.insert(KEY_PEER_HIGH_WATER, bytes.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
        }
        Ok(())
    }

    fn last_entry(&self) -> Result<Option<ControlLogIdV1>, StorageError> {
        let read = self.engine.begin_read().map_err(transaction_error)?;
        let table = read.open_table(LOG).map_err(table_error)?;
        let last = table.last().map_err(precommit_storage_error)?;
        last.map(|(_, value)| {
            decode_control_log_entry(value.value())
                .map(|entry| entry.log_id)
                .map_err(codec)
        })
        .transpose()
    }
}

impl ControlStorePort for RedbControlStore {
    fn identity(&self) -> ControlStoreIdentityV1 {
        self.identity
    }

    fn read_vote(&self) -> Result<Option<ControlVoteV1>, StorageError> {
        self.meta(KEY_VOTE, decode_control_vote)
    }

    fn save_vote(&self, vote: &ControlVoteV1) -> Result<(), StorageError> {
        let encoded = encode_control_vote(vote).map_err(codec)?;
        let mut counter = 0;
        self.write(ControlDurabilityBoundary::SaveVote, |write| {
            Self::put_meta(write, KEY_VOTE, &encoded)?;
            counter = Self::bump_rollback_counter(write)?;
            Ok(())
        })?;
        self.mirror_counter(counter)
    }

    fn log_state(&self) -> Result<ControlLogStateV1, StorageError> {
        self.with_custody(|| {
            let last_purged = get_meta(&self.engine, KEY_PURGED, decode_control_log_id)?;
            let last = self.last_entry()?.or(last_purged);
            Ok(ControlLogStateV1 { last_purged, last })
        })
    }

    fn read_entries(&self, start: u64, end: u64) -> Result<Vec<ControlLogEntryV1>, StorageError> {
        self.with_custody(|| {
            let read = self.engine.begin_read().map_err(transaction_error)?;
            let table = read.open_table(LOG).map_err(table_error)?;
            let mut entries = Vec::new();
            if start >= end {
                return Ok(entries);
            }
            for item in table.range(start..end).map_err(precommit_storage_error)? {
                if entries.len() == MAX_CONTROL_BATCH_ENTRIES_V1 {
                    break;
                }
                let (index, value) = item.map_err(precommit_storage_error)?;
                let entry = decode_control_log_entry(value.value()).map_err(codec)?;
                if entry.log_id.index != index.value() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                entries.push(entry);
            }
            Ok(entries)
        })
    }

    fn append(&self, entries: &[ControlLogEntryV1]) -> Result<(), StorageError> {
        if entries.len() > MAX_CONTROL_BATCH_ENTRIES_V1 {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        if entries
            .windows(2)
            .any(|pair| Some(pair[1].log_id.index) != pair[0].log_id.index.checked_add(1))
        {
            return Err(invariant());
        }
        let encoded = entries
            .iter()
            .map(|entry| {
                Ok((
                    entry.log_id.index,
                    encode_control_log_entry(entry).map_err(codec)?,
                ))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        let mut counter = 0;
        self.write(ControlDurabilityBoundary::Append, |write| {
            let purged = {
                let meta = write.open_table(META).map_err(table_error)?;
                let value = meta.get(KEY_PURGED).map_err(precommit_storage_error)?;
                value
                    .map(|value| decode_control_log_id(value.value()).map_err(codec))
                    .transpose()?
            };
            {
                let mut log = write.open_table(LOG).map_err(table_error)?;
                // The log never has a hole and never keeps a stale tail: an
                // append starts exactly after the last entry, after the last
                // purged one when the log is empty, or at 0 in a new log.
                let tail = log
                    .last()
                    .map_err(precommit_storage_error)?
                    .map(|(index, _)| index.value());
                let expected = match (tail, purged) {
                    (Some(last), _) => last.checked_add(1),
                    (None, Some(purged)) => purged.index.checked_add(1),
                    (None, None) => Some(0),
                };
                if let Some((first, _)) = encoded.first()
                    && expected != Some(*first)
                {
                    return Err(invariant());
                }
                for (index, bytes) in &encoded {
                    log.insert(*index, bytes.as_slice())
                        .map_err(precommit_storage_error)?;
                }
                if log.len().map_err(precommit_storage_error)? > MAX_CONTROL_RETAINED_ENTRIES_V1 {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
            }
            if !encoded.is_empty() {
                counter = Self::bump_rollback_counter(write)?;
            }
            Ok(())
        })?;
        if counter > 0 {
            self.mirror_counter(counter)?;
        }
        Ok(())
    }

    fn truncate_after(&self, last_kept: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        let first_removed = match last_kept {
            Some(id) => id.index.checked_add(1),
            None => Some(0),
        };
        self.write(ControlDurabilityBoundary::Truncate, |write| {
            let Some(first_removed) = first_removed else {
                return Ok(());
            };
            let mut log = write.open_table(LOG).map_err(table_error)?;
            log.retain_in(first_removed.., |_, _| false)
                .map_err(precommit_storage_error)?;
            Ok(())
        })
    }

    fn purge_through(&self, through: ControlLogIdV1) -> Result<(), StorageError> {
        let encoded = encode_control_log_id(through).map_err(codec)?;
        self.write(ControlDurabilityBoundary::Purge, |write| {
            {
                let mut log = write.open_table(LOG).map_err(table_error)?;
                log.retain_in(..=through.index, |_, _| false)
                    .map_err(precommit_storage_error)?;
            }
            Self::put_meta(write, KEY_PURGED, &encoded)
        })
    }

    fn save_committed(&self, committed: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        let encoded = committed
            .map(|id| encode_control_log_id(id).map_err(codec))
            .transpose()?;
        self.write(ControlDurabilityBoundary::SaveCommitted, |write| {
            let mut meta = write.open_table(META).map_err(table_error)?;
            match &encoded {
                Some(bytes) => {
                    meta.insert(KEY_COMMITTED, bytes.as_slice())
                        .map_err(precommit_storage_error)?;
                }
                None => {
                    meta.remove(KEY_COMMITTED)
                        .map_err(precommit_storage_error)?;
                }
            }
            Ok(())
        })
    }

    fn read_committed(&self) -> Result<Option<ControlLogIdV1>, StorageError> {
        self.meta(KEY_COMMITTED, decode_control_log_id)
    }

    fn read_state_machine(&self) -> Result<ControlStateMachineV1, StorageError> {
        Ok(self
            .meta(KEY_STATE, decode_control_state_machine)?
            .unwrap_or_default())
    }

    fn save_state_machine(&self, state: &ControlStateMachineV1) -> Result<(), StorageError> {
        let encoded = encode_control_state_machine(state).map_err(codec)?;
        self.write(ControlDurabilityBoundary::Apply, |write| {
            self.put_state(write, state, &encoded)
        })
    }

    fn read_snapshot(&self) -> Result<Option<ControlSnapshotV1>, StorageError> {
        self.meta(KEY_SNAPSHOT, decode_control_snapshot)
    }

    fn save_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        let encoded = encode_control_snapshot(snapshot).map_err(codec)?;
        self.write(ControlDurabilityBoundary::SaveSnapshot, |write| {
            Self::put_meta(write, KEY_SNAPSHOT, &encoded)
        })
    }

    fn install_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        let encoded = encode_control_snapshot(snapshot).map_err(codec)?;
        let state = encode_control_state_machine(&snapshot.state).map_err(codec)?;
        let mut counter = 0;
        self.write(ControlDurabilityBoundary::InstallSnapshot, |write| {
            Self::put_meta(write, KEY_SNAPSHOT, &encoded)?;
            self.put_state(write, &snapshot.state, &state)?;
            counter = Self::bump_rollback_counter(write)?;
            Ok(())
        })?;
        self.mirror_counter(counter)
    }

    fn read_initial_membership(&self) -> Result<Option<ControlInitialMembershipV1>, StorageError> {
        self.meta(KEY_INITIAL_MEMBERSHIP, decode_control_initial_membership)
    }

    fn save_initial_membership(
        &self,
        initial: &ControlInitialMembershipV1,
    ) -> Result<bool, StorageError> {
        if initial.cluster_id != self.identity.cluster_id
            || !initial
                .membership
                .members()
                .contains_key(&self.identity.node_id)
        {
            return Err(storage_error(StorageErrorKind::RequestConflict));
        }
        let encoded = encode_control_initial_membership(initial).map_err(codec)?;
        let mut stored = false;
        self.write(ControlDurabilityBoundary::SaveInitialMembership, |write| {
            let mut meta = write.open_table(META).map_err(table_error)?;
            // Read in the writing transaction: once a membership recording
            // this node is applied, the record is gone for good.
            let state = meta
                .get(KEY_STATE)
                .map_err(precommit_storage_error)?
                .map(|value| decode_control_state_machine(value.value()).map_err(codec))
                .transpose()?
                .unwrap_or_default();
            if self.records_me(&state) {
                return Ok(());
            }
            meta.insert(KEY_INITIAL_MEMBERSHIP, encoded.as_slice())
                .map_err(precommit_storage_error)?;
            stored = true;
            Ok(())
        })?;
        Ok(stored)
    }

    fn read_rollback_counter(&self) -> Result<u64, StorageError> {
        Ok(self
            .meta(KEY_ROLLBACK_COUNTER, decode_control_rollback_counter)?
            .unwrap_or(0))
    }

    fn read_peer_high_water(
        &self,
    ) -> Result<BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>, StorageError> {
        Ok(self
            .meta(KEY_PEER_HIGH_WATER, decode_control_peer_high_water)?
            .unwrap_or_default())
    }

    fn merge_peer_high_water(
        &self,
        updates: &BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
    ) -> Result<bool, StorageError> {
        if updates.is_empty() {
            return Ok(false);
        }
        let mut changed = false;
        self.write(ControlDurabilityBoundary::PeerHighWater, |write| {
            let mut meta = write.open_table(META).map_err(table_error)?;
            let mut current = meta
                .get(KEY_PEER_HIGH_WATER)
                .map_err(precommit_storage_error)?
                .map(|value| decode_control_peer_high_water(value.value()).map_err(codec))
                .transpose()?
                .unwrap_or_default();
            for (&node_id, &update) in updates {
                if update.is_empty() {
                    continue;
                }
                if let Some(existing) = current.get_mut(&node_id) {
                    if existing.merge_from(update) {
                        changed = true;
                    }
                } else {
                    if current.len() >= MAX_CONTROL_MEMBERS_V1 {
                        return Err(storage_error(StorageErrorKind::LimitExceeded));
                    }
                    current.insert(node_id, update);
                    changed = true;
                }
            }
            if changed {
                let encoded = encode_control_peer_high_water(&current).map_err(codec)?;
                meta.insert(KEY_PEER_HIGH_WATER, encoded.as_slice())
                    .map_err(precommit_storage_error)?;
            }
            Ok(())
        })?;
        Ok(changed)
    }

    fn prune_peer_high_water(&self, keep: &BTreeSet<ControlNodeIdV1>) -> Result<(), StorageError> {
        self.write(ControlDurabilityBoundary::PeerHighWater, |write| {
            let mut meta = write.open_table(META).map_err(table_error)?;
            let existing = meta
                .get(KEY_PEER_HIGH_WATER)
                .map_err(precommit_storage_error)?
                .map(|value| decode_control_peer_high_water(value.value()).map_err(codec))
                .transpose()?;
            let Some(existing) = existing else {
                return Ok(());
            };
            if existing.keys().any(|id| !keep.contains(id)) {
                let pruned: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1> = existing
                    .into_iter()
                    .filter(|(id, _)| keep.contains(id))
                    .collect();
                let encoded = encode_control_peer_high_water(&pruned).map_err(codec)?;
                meta.insert(KEY_PEER_HIGH_WATER, encoded.as_slice())
                    .map_err(precommit_storage_error)?;
            }
            Ok(())
        })
    }
}
