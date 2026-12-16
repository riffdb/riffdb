//! Same-filesystem follower replacement. The private candidate survives retries;
//! the engine lock excludes startup until marker-last publication is durable.
use super::*;
use crate::maintenance::path_guard::check_current_marker;
use std::ffi::OsString;

/// Published file with its engine lock still held. This is not readiness: the
/// server must release it and run unchanged follower startup before tail apply.
pub struct RedbPublishedBootstrapCandidate {
    database: Database,
    candidate: RedbValidatedBootstrapCandidate,
    parent: PinnedDirectory,
    name: OsString,
    marker_name: OsString,
    marker: File,
}

impl RedbPublishedBootstrapCandidate {
    /// Exact source identity, unchanged by physical publication.
    pub fn manifest(&self) -> Manifest {
        self.candidate.manifest()
    }

    /// Checks the durable namespace once more before releasing engine exclusion.
    /// This grants no serving port and cannot skip the subsequent startup proof.
    pub fn release_for_startup(self) -> Result<Manifest, StorageError> {
        self.verify()?;
        self.parent.sync()?;
        self.verify()?;
        let manifest = self.manifest();
        drop(self);
        Ok(manifest)
    }

    fn verify(&self) -> Result<(), StorageError> {
        self.parent.verify()?;
        self.candidate.owner.verify()?;
        if !self
            .parent
            .regular_file_matches(&self.name, &self.candidate.owner.file)?
            || !self
                .parent
                .regular_file_matches(&self.marker_name, &self.marker)?
        {
            return Err(corrupt());
        }
        // Retain and exercise the actual engine owner, not an auxiliary lock
        // that ordinary follower startup would fail to consult.
        drop(self.database.begin_read().map_err(unavailable)?);
        Ok(())
    }
}

impl RedbValidatedBootstrapCandidate {
    /// The predecessor lineage named by the inheritance fact that minted this
    /// validated candidate's history incarnation, read from its own Audit rows
    /// at its history anchor with each named fact checked by its exact digest
    /// (ADR-0410 Amendment 4 decision 2); `None` when a catalog origin minted
    /// it. Reads only; the candidate stays private.
    pub fn minting_predecessor(
        &self,
    ) -> Result<Option<riffdb_storage_api::ChangelogLineageV3>, StorageError> {
        Ok(self
            .minting_predecessor_history()?
            .map(|history| history.lineage()))
    }

    /// As [`Self::minting_predecessor`], with the exact predecessor tail the
    /// minting fact binds: a store of that lineage at or below it is a prefix
    /// of this candidate's history (ADR-0410 decision 1).
    pub fn minting_predecessor_history(
        &self,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
        self.owner.verify()?;
        let database = Database::builder()
            .set_cache_size(CACHE_BYTES)
            .create_with_backend(redb::backends::FileBackend::new(
                self.owner.file.try_clone().map_err(unavailable)?,
            ))
            .map_err(unavailable)?;
        let read = database.begin_read().map_err(unavailable)?;
        let audit = read
            .open_table(crate::layout::AUDIT)
            .map_err(crate::error::table_error)?;
        let row = |sequence: riffdb_types::AdministrationSequence| {
            audit
                .get(crate::keys::encode_audit_key(sequence).as_slice())
                .map_err(crate::error::precommit_storage_error)?
                .map(|value| value.value().to_vec())
                .ok_or_else(corrupt)
        };
        let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
        let predecessor =
            crate::native_source_fresh::inheritance::read_minting_predecessor_history(
                &row,
                self.manifest().fence().history().anchor(),
                &budget,
            )?;
        drop(audit);
        drop(read);
        drop(database);
        self.owner.verify()?;
        Ok(predecessor)
    }

    /// Publishes one already scrubbed physical candidate without changing its
    /// lineage or adding a source journal. Production server composition must
    /// first finish its sealed semantic projection rebuild. Only absent/empty
    /// targets or a closed, non-regressing follower of this database qualify.
    /// Existing private candidate links remain for crash retry; no full-file copy
    /// or population scan occurs at this boundary. Requires a shared filesystem.
    pub fn publish(self, path: &Path) -> Result<RedbPublishedBootstrapCandidate, StorageError> {
        self.publish_replacing(path, None)
    }

    /// As [`Self::publish`], replacing a deposed primary's closed store whose
    /// history is `primary` (ADR-0410 Amendment 9 decision 4): the target
    /// must be that primary store, not a follower, and the primary's journal
    /// sidecars, sealed extents and locator snapshot are retired once the
    /// replacement is durable. A crash before they are retired leaves the
    /// attached follower beside them, which its next open retires
    /// (`finalize_demoted_follower_post_commit_cleanup`). The caller has
    /// already proved the primary's history a prefix of this candidate's.
    pub fn publish_over_deposed_primary(
        self,
        path: &Path,
        primary: riffdb_storage_api::ChangelogHistoryStateV3,
    ) -> Result<RedbPublishedBootstrapCandidate, StorageError> {
        self.publish_replacing(path, Some(primary))
    }

    fn publish_replacing(
        self,
        path: &Path,
        primary: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
    ) -> Result<RedbPublishedBootstrapCandidate, StorageError> {
        self.owner.verify()?;
        let parent = PinnedDirectory::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        let name = path.file_name().ok_or_else(corrupt)?.to_os_string();
        let marker_path = crate::durable_format_marker_path(path);
        let marker_name = marker_path.file_name().ok_or_else(corrupt)?.to_os_string();
        let target_exists = parent.regular_file_length(&name)?.is_some();
        if primary.is_none() && !target_exists {
            reject_source_sidecars(&parent, path)?;
        }
        let mut marker = self
            .owner
            .directory
            .open_file(
                crate::durable_format_marker_path(&self.owner.path)
                    .file_name()
                    .ok_or_else(corrupt)?,
            )?
            .into_std();
        check_current_marker(&mut marker)?;
        let database = Database::builder()
            .set_cache_size(CACHE_BYTES)
            .create_with_backend(redb::backends::FileBackend::new(
                self.owner.file.try_clone().map_err(unavailable)?,
            ))
            .map_err(unavailable)?;
        self.owner.verify()?;
        let read = database.begin_read().map_err(unavailable)?;
        if crate::changelog_v3_roots::read_checkpoint_roots(&read)?
            != Some(self.manifest().fence().history())
        {
            return Err(corrupt());
        }
        drop(read);
        // The candidate directory was private, but the configured parent may
        // be readable. Restrict the retained inode before linking it there.
        make_private(&self.owner.file)?;
        self.owner.file.sync_all().map_err(unavailable)?;
        let suffix: String = self
            .manifest()
            .fence()
            .hold_id()
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let temporary = OsString::from(format!(".riffdb-bootstrap-{suffix}.redb"));
        let marker_temporary = OsString::from(format!(".riffdb-bootstrap-{suffix}.format"));
        if name == temporary
            || name == marker_temporary
            || marker_name == temporary
            || marker_name == marker_temporary
        {
            return Err(corrupt());
        }
        let recovering = parent.regular_file_matches(&temporary, &self.owner.file)?
            && parent.regular_file_matches(&marker_temporary, &marker)?;
        let same = parent.regular_file_matches(&name, &self.owner.file)?;
        let old = if same {
            None
        } else {
            match primary {
                None => lock_target(&parent, path, self.manifest(), recovering)?,
                Some(primary) => Some(lock_primary_target(&parent, path, primary)?),
            }
        };
        let old_marker = if parent.regular_file_length(&marker_name)?.is_some() {
            Some(parent.open_file(&marker_name)?.into_std())
        } else {
            None
        };
        // CVT-013: the published store carries this release's fence marker,
        // written before its v2 marker exists (`ADR-0399` decision 5). An
        // existing target already carries it; any other fence refuses.
        parent.ensure_current_fence(path).map_err(invalid)?;
        ensure_link(
            &self.owner.directory,
            OsStr::new(FILE),
            &parent,
            &temporary,
            &self.owner.file,
        )?;
        let source_marker = crate::durable_format_marker_path(&self.owner.path);
        ensure_link(
            &self.owner.directory,
            source_marker.file_name().ok_or_else(corrupt)?,
            &parent,
            &marker_temporary,
            &marker,
        )?;
        parent.sync()?;
        publication_edge("publication-prepared");
        parent.verify()?;
        self.owner.verify()?;
        if primary.is_none() && old.is_none() && !same {
            reject_source_sidecars(&parent, path)?;
        }
        let target_matches = if same {
            parent.regular_file_matches(&name, &self.owner.file)?
        } else {
            match &old {
                Some(old) => parent.regular_file_matches(&name, &old.file)?,
                None => parent.regular_file_length(&name)?.is_none(),
            }
        };
        let marker_matches = match &old_marker {
            Some(old) => parent.regular_file_matches(&marker_name, old)?,
            None => parent.regular_file_length(&marker_name)?.is_none(),
        };
        if !target_matches
            || !marker_matches
            || !parent.regular_file_matches(&temporary, &self.owner.file)?
            || !parent.regular_file_matches(&marker_temporary, &marker)?
        {
            return Err(corrupt());
        }
        // Absence is durable before the replacement bytes become visible.
        parent.remove_file_if_present(&marker_name)?;
        parent.sync()?;
        publication_edge("publication-marker-removed");
        if same {
            // POSIX rename between two names of the same inode is a no-op and
            // leaves both names. Remove only our proven temporary alias.
            parent.remove_file_if_present(&temporary)?;
        } else {
            parent.rename(&temporary, &name)?;
        }
        publication_edge("publication-database-renamed");
        parent.rename(&marker_temporary, &marker_name)?;
        publication_edge("publication-marker-renamed");
        parent.sync()?;
        if primary.is_some() || old.is_some() {
            // ADR-0422 decision 8: a rebootstrap discards the old follower's
            // journal with the old store (and primary demotion retires source
            // sidecars).
            retire_primary_sidecars(&parent, path)?;
        }
        publish_candidate_derived_sidecar(&self.owner, &parent, path, &suffix)?;
        let published = RedbPublishedBootstrapCandidate {
            database,
            candidate: self,
            parent,
            name,
            marker_name,
            marker,
        };
        published.verify()?;
        publication_edge("publication-parent-synced");
        drop(old);
        Ok(published)
    }
}

enum OldTargetEngine {
    ReadOnly(redb::ReadOnlyDatabase),
    Repairing(Database),
}

impl OldTargetEngine {
    fn begin_read(&self) -> Result<redb::ReadTransaction, StorageError> {
        match self {
            Self::ReadOnly(database) => database.begin_read().map_err(unavailable),
            Self::Repairing(database) => database.begin_read().map_err(unavailable),
        }
    }
}

struct OldTarget {
    // Hold any old follower/primary engine (or the empty-file lock) through publication.
    _database: Option<OldTargetEngine>,
    _legacy_custody: Option<crate::native_file_custody::LegacyFileCustody>,
    file: File,
}

fn lock_target(
    parent: &PinnedDirectory,
    path: &Path,
    manifest: Manifest,
    recovering: bool,
) -> Result<Option<OldTarget>, StorageError> {
    let name = path.file_name().ok_or_else(corrupt)?;
    let Some(length) = parent.regular_file_length(name)? else {
        if parent
            .regular_file_length(
                crate::durable_format_marker_path(path)
                    .file_name()
                    .ok_or_else(corrupt)?,
            )?
            .is_some()
        {
            return Err(corrupt());
        }
        return Ok(None);
    };
    let file = parent.open_file_read_write(name)?.into_std();
    if length == 0 {
        let custody = crate::native_file_custody::LegacyFileCustody::acquire(
            file.try_clone().map_err(unavailable)?,
        )
        .map_err(unavailable)?;
        return Ok(Some(OldTarget {
            _database: None,
            _legacy_custody: Some(custody),
            file,
        }));
    }
    if !recovering
        && crate::preflight_durable_format_path(path).map_err(invalid)?
            != crate::RedbDurableFormatPreflight::OpenCurrent
    {
        return Err(corrupt());
    }
    let database = read_only_target(&file)?;
    crate::store::validate_follower_open(
        &database,
        path,
        &crate::media::RealJournalMedia,
        crate::RedbCommitProfile::Standard,
    )?;
    let read = database.begin_read().map_err(unavailable)?;
    let redb_old = crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?;
    // ADR-0422 decision 8: rebootstrap permission is decided against the
    // existing follower's journal tail (which also rejects non-follower sidecars).
    let old = crate::RedbFollowerStore::journal_tail_history_from_disk(path, redb_old)?;
    let new = manifest.fence().history();
    // Within one incarnation the target may be at an earlier epoch: a
    // follower stopped behind a lossless switchover anchor, which keeps the
    // incarnation and steps the epoch, is rebuilt from the target (ADR-0387
    // Amendment 2 item 6, ADR-0410 Amendment 5 decision 3), as
    // `rebuilds_a_prefix` already admitted.
    if old.lineage().database_id() != new.lineage().database_id()
        || old.lineage().history_incarnation() > new.lineage().history_incarnation()
        || old.lineage().leadership_epoch() > new.lineage().leadership_epoch()
        || (old.lineage().history_incarnation() == new.lineage().history_incarnation()
            && (old.lineage().catalog_digest() != new.lineage().catalog_digest()
                || !old.tail().precedes_or_equals(new.tail())))
    {
        return Err(corrupt());
    }
    drop(read);
    if !parent.regular_file_matches(name, &file)? {
        return Err(corrupt());
    }
    Ok(Some(OldTarget {
        _database: Some(OldTargetEngine::ReadOnly(database)),
        _legacy_custody: None,
        file,
    }))
}

/// Locks a deposed primary's closed store as the target a rebuild replaces
/// (ADR-0410 Amendment 9 decision 4): a store of this database that is not an
/// attached follower, whose history roots are exactly `primary`. Uses
/// [`super::inspection_engine::InspectionEngine`] so a deposed primary crashed
/// mid-transaction (`RepairAborted` on read-only open) can still be verified
/// and replaced cleanly.
fn lock_primary_target(
    parent: &PinnedDirectory,
    path: &Path,
    primary: riffdb_storage_api::ChangelogHistoryStateV3,
) -> Result<OldTarget, StorageError> {
    let name = path.file_name().ok_or_else(corrupt)?;
    let file = parent.open_file_read_write(name)?.into_std();
    let database = open_primary_target_engine(&file)?;
    let read = database.begin_read()?;
    // A deposed primary's checkpointed tail may be a history stub over its
    // active or sealed journal extents (matching `recover_primary_history_state`).
    let _resolver = crate::history_stub::HistoryResolver::register_beside(path, &read);
    if crate::follower_lifecycle::is_attached(&read)?
        || crate::changelog_v3_roots::read_checkpoint_roots(&read)? != Some(primary)
    {
        return Err(corrupt());
    }
    drop(read);
    if !parent.regular_file_matches(name, &file)? {
        return Err(corrupt());
    }
    Ok(OldTarget {
        _database: Some(database),
        _legacy_custody: None,
        file,
    })
}

/// Retires the replaced primary's journal sidecars and sealed extents beside
/// the published follower store, then syncs.
fn retire_primary_sidecars(parent: &PinnedDirectory, path: &Path) -> Result<(), StorageError> {
    let mut names = Vec::new();
    for sidecar in [
        crate::journal::journal_path(path),
        crate::journal::checkpoint_journal_path(path),
        crate::journal::spare_journal_path(path),
        crate::journal::sealing_journal_path(path),
        crate::journal::recycled_journal_path(path),
        crate::journal::preparing_spare_journal_path(path),
        crate::store::derived_store_path(path),
    ] {
        names.push(sidecar.file_name().ok_or_else(corrupt)?.to_os_string());
    }
    for (_, extent) in crate::backup::sealed_extents_beside(path)? {
        names.push(extent.file_name().ok_or_else(corrupt)?.to_os_string());
    }
    for name in names {
        let _ = parent.remove_file_if_present(&name)?;
    }
    crate::maintenance::store::online_migration_store::discard_deposed_primary_stage_files_beside(
        path,
    )?;
    parent.sync()
}

/// Publishes `<candidate>.derived` to `<target>.derived` if the candidate built
/// derived projection state, or removes any stale `<target>.derived` otherwise
/// (`ADR-0392` decision 10).
fn publish_candidate_derived_sidecar(
    owner: &ConstructionOwner,
    parent: &PinnedDirectory,
    target_path: &Path,
    suffix: &str,
) -> Result<(), StorageError> {
    let candidate_derived_path = crate::store::derived_store_path(&owner.path);
    let candidate_derived_name = candidate_derived_path
        .file_name()
        .ok_or_else(corrupt)?
        .to_os_string();
    let target_derived_path = crate::store::derived_store_path(target_path);
    let target_derived_name = target_derived_path
        .file_name()
        .ok_or_else(corrupt)?
        .to_os_string();
    if owner
        .directory
        .regular_file_length(&candidate_derived_name)?
        .is_none()
    {
        let _ = parent.remove_file_if_present(&target_derived_name)?;
        parent.sync()?;
        return Ok(());
    }
    let derived_file = owner
        .directory
        .open_file(&candidate_derived_name)?
        .into_std();
    make_private(&derived_file)?;
    derived_file.sync_all().map_err(unavailable)?;
    let derived_temporary = OsString::from(format!(".riffdb-bootstrap-{suffix}.redb.derived"));
    if parent.regular_file_matches(&target_derived_name, &derived_file)? {
        let _ = parent.remove_file_if_present(&derived_temporary)?;
    } else {
        ensure_link(
            &owner.directory,
            &candidate_derived_name,
            parent,
            &derived_temporary,
            &derived_file,
        )?;
        parent.rename(&derived_temporary, &target_derived_name)?;
    }
    parent.sync()
}

fn ensure_link(
    source: &PinnedDirectory,
    name: &OsStr,
    target: &PinnedDirectory,
    temporary: &OsStr,
    file: &File,
) -> Result<(), StorageError> {
    if !source.regular_file_matches(name, file)? {
        return Err(corrupt());
    }
    match target.regular_file_length(temporary)? {
        Some(_) if target.regular_file_matches(temporary, file)? => {}
        Some(_) => return Err(corrupt()),
        None => source.hard_link_to(name, target, temporary)?,
    }
    if !target.regular_file_matches(temporary, file)? {
        return Err(corrupt());
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn read_only_target(file: &File) -> Result<redb::ReadOnlyDatabase, StorageError> {
    use std::os::fd::AsRawFd;
    // redb's read-only constructor accepts a path, not a retained File. The
    // kernel descriptor path binds it to this exact capability-opened inode,
    // even if the ambient name is replaced. Its shared engine lock excludes
    // every writer while classification and replacement run. A refused primary
    // therefore receives no redb repair or writable-open bookkeeping changes.
    #[cfg(target_os = "linux")]
    let fd_path = format!("/proc/self/fd/{}", file.as_raw_fd());
    #[cfg(target_os = "macos")]
    let fd_path = format!("/dev/fd/{}", file.as_raw_fd());
    Database::builder()
        .set_cache_size(CACHE_BYTES)
        .open_read_only(fd_path)
        .map_err(unavailable)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn open_primary_target_engine(file: &File) -> Result<OldTargetEngine, StorageError> {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "linux")]
    let fd_path = format!("/proc/self/fd/{}", file.as_raw_fd());
    #[cfg(target_os = "macos")]
    let fd_path = format!("/dev/fd/{}", file.as_raw_fd());
    match Database::builder()
        .set_cache_size(CACHE_BYTES)
        .open_read_only(fd_path)
    {
        Ok(database) => Ok(OldTargetEngine::ReadOnly(database)),
        Err(redb::DatabaseError::RepairAborted) => Database::builder()
            .set_cache_size(CACHE_BYTES)
            .create_with_backend(redb::backends::FileBackend::new(
                file.try_clone().map_err(unavailable)?,
            ))
            .map(OldTargetEngine::Repairing)
            .map_err(unavailable),
        Err(error) => Err(unavailable(error)),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn read_only_target(_: &File) -> Result<redb::ReadOnlyDatabase, StorageError> {
    Err(storage_error(StorageErrorKind::IncompatibleFormat))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn open_primary_target_engine(_: &File) -> Result<OldTargetEngine, StorageError> {
    Err(storage_error(StorageErrorKind::IncompatibleFormat))
}

fn reject_source_sidecars(parent: &PinnedDirectory, path: &Path) -> Result<(), StorageError> {
    for sidecar in [
        crate::journal::journal_path(path),
        crate::journal::checkpoint_journal_path(path),
        crate::journal::spare_journal_path(path),
        crate::journal::sealing_journal_path(path),
        crate::journal::recycled_journal_path(path),
        crate::journal::preparing_spare_journal_path(path),
    ] {
        if parent
            .regular_file_length(sidecar.file_name().ok_or_else(corrupt)?)?
            .is_some()
        {
            return Err(corrupt());
        }
    }
    Ok(())
}

#[cfg(unix)]
fn make_private(file: &File) -> Result<(), StorageError> {
    use std::os::unix::fs::PermissionsExt;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(unavailable)
}
#[cfg(not(unix))]
fn make_private(_: &File) -> Result<(), StorageError> {
    Err(storage_error(StorageErrorKind::IncompatibleFormat))
}

fn publication_edge(_edge: &str) {
    #[cfg(test)]
    if std::env::var("RIFFDB_BOOTSTRAP_PUBLICATION_EDGE")
        .ok()
        .as_deref()
        == Some(_edge)
    {
        std::process::exit(93);
    }
}
