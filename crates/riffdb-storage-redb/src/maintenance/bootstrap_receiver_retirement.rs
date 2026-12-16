//! Retirement is authorized by an attached receiver and bound to its actual
//! validated engine owner. Candidate links go first; transfer evidence goes last.
use super::*;
use crate::maintenance::FollowerNamespace;
use riffdb_storage_api::ChangelogHistoryStateV3;
use std::fs::File;

impl RedbBootstrapReceiverRepository {
    /// Recovers the original attachment manifest after validated live-follower
    /// startup. Partial retirement can leave only an empty transfer directory;
    /// that means attachment already succeeded and the normal follower report
    /// is required. This method grants no publication or serving authority.
    pub fn attachment_manifest(&self) -> Result<Option<Manifest>, StorageError> {
        let _guard = self.inner.admission.lock().map_err(|_| unavailable())?;
        self.inner.attachment_manifest()
    }

    /// Retires a pending attachment's bootstrap scratch before the closed
    /// follower store at `path`, whose validated history is `history`, crosses
    /// a `Fork` designee's anchor in place (ADR-0410 decision 2). The anchor
    /// was answered at exactly that history's tail, and the designee
    /// registered this member's hold at its anchor (`CPC-012`), so the
    /// attachment to the predecessor lineage is settled: the crossed store
    /// attaches under the designee's registration, and a manifest of the
    /// predecessor incarnation can never continue into the crossed lineage.
    /// The history must still continue the manifest, as for any retirement.
    pub fn retire_before_fork_crossing(
        &self,
        path: &std::path::Path,
        history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        let mut namespace = FollowerNamespace::open(path)?;
        self.retire_attached(history, &mut namespace)
    }

    pub(crate) fn retire_attached(
        &self,
        history: ChangelogHistoryStateV3,
        namespace: &mut FollowerNamespace,
    ) -> Result<(), StorageError> {
        let _guard = self.inner.admission.lock().map_err(|_| unavailable())?;
        let manifest = self.inner.attachment_manifest()?;
        namespace.verify()?;
        let candidate = self
            .inner
            .directory
            .child_directory(OsStr::new(CANDIDATE))?;
        let transfer = self.inner.directory.child_directory(OsStr::new(TRANSFER))?;
        if let Some(manifest) = manifest {
            let fence = manifest.fence().history();
            // The live history is the fence's or continues it: the same
            // database, incarnation and catalog, at the fence's epoch or one
            // it applied a step to (ADR-0403 decision 1). A follower
            // bootstrapped before its source stepped attaches on the stepped
            // chain.
            if !fence.lineage().continues_into(history.lineage())
                || history.tail().sequence() < fence.tail().sequence()
                || (history.tail().sequence() == fence.tail().sequence()
                    && history.tail() != fence.tail())
            {
                return Err(corrupt());
            }
        }
        // Preflight BOTH inventories and acquire exclusion before any unlink.
        let transfer = transfer
            .map(|directory| Scratch::prepare(directory, false))
            .transpose()?;
        let candidate = candidate
            .map(|directory| Scratch::prepare(directory, true))
            .transpose()?;
        if let Some(candidate) = &candidate {
            namespace.verify_scratch(&candidate.directory)?;
        }
        if let Some(candidate) = candidate {
            candidate.remove(&self.inner, namespace, true)?;
        }
        if let Some(transfer) = transfer {
            transfer.remove(&self.inner, namespace, false)?;
        }
        // An absent entry can be the result of a previously uncertain unlink.
        self.inner.directory.sync()?;
        namespace.verify()?;
        self.inner.verify()
    }
}

impl ReceiverRepositoryInner {
    fn attachment_manifest(self: &Arc<Self>) -> Result<Option<Manifest>, StorageError> {
        self.verify()?;
        for name in [TRANSFER_CREATING, CANDIDATE_CREATING] {
            if self.directory.child_directory(OsStr::new(name))?.is_some() {
                return Err(corrupt());
            }
        }
        if let Some(directory) = self.directory.child_directory(OsStr::new(TRANSFER))? {
            directory.verify_private()?;
            if directory
                .regular_file_length(OsStr::new(TRANSFER_FILES[0]))?
                .is_some()
            {
                let stage = self.open_stage(None)?;
                let progress = stage.progress();
                if progress.page_count() != progress.manifest().page_count() {
                    return Err(corrupt());
                }
                return Ok(Some(progress.manifest()));
            }
            if !directory.bounded_entries(1)?.is_empty() {
                return Err(corrupt());
            }
        }
        if self
            .directory
            .child_directory(OsStr::new(CANDIDATE))?
            .is_some()
        {
            return Err(corrupt());
        }
        Ok(None)
    }
}

struct Scratch {
    directory: PinnedDirectory,
    files: Vec<(&'static str, File)>,
    _custody: Vec<crate::native_file_custody::LegacyFileCustody>,
}
impl Scratch {
    fn prepare(directory: PinnedDirectory, candidate: bool) -> Result<Self, StorageError> {
        directory.verify_private()?;
        // The construction lock is removed last and remains held through rmdir.
        // The v2 marker goes before the fence that precedes it (CVT-013).
        const CANDIDATE_ORDER: &[&str] = &[
            "follower.redb",
            "follower.redb.derived",
            "follower.redb.riffdb-format-v2",
            "follower.redb.riffdb-format-v1",
            "construction.lock",
        ];
        let allowed = if candidate {
            CANDIDATE_ORDER
        } else {
            TRANSFER_FILES
        };
        let entries = directory.bounded_entries(allowed.len())?;
        if entries.iter().any(|(name, is_dir)| {
            *is_dir || !allowed.iter().any(|allowed| name == OsStr::new(allowed))
        }) {
            return Err(corrupt());
        }
        let mut files = Vec::with_capacity(entries.len());
        let mut custody = Vec::with_capacity(entries.len());
        for &name in allowed {
            if entries.iter().any(|(entry, _)| entry == OsStr::new(name)) {
                let file = directory.open_file(OsStr::new(name))?.into_std();
                if !candidate || name == "construction.lock" {
                    custody.push(
                        crate::native_file_custody::LegacyFileCustody::acquire(
                            file.try_clone().map_err(|_| unavailable())?,
                        )
                        .map_err(|_| unavailable())?,
                    );
                }
                files.push((name, file));
            }
        }
        if candidate
            && !files.is_empty()
            && directory.regular_file_length(OsStr::new("construction.lock"))? != Some(0)
        {
            return Err(corrupt());
        }
        Ok(Self {
            directory,
            files,
            _custody: custody,
        })
    }

    fn remove(
        self,
        root: &ReceiverRepositoryInner,
        namespace: &mut FollowerNamespace,
        candidate: bool,
    ) -> Result<(), StorageError> {
        for (name, file) in &self.files {
            root.verify()?;
            namespace.verify()?;
            self.directory.verify_private()?;
            if candidate {
                namespace.verify_scratch(&self.directory)?;
            }
            if !self
                .directory
                .regular_file_matches(OsStr::new(name), file)?
            {
                return Err(corrupt());
            }
            self.directory.remove_file_if_present(OsStr::new(name))?;
            crash_edge(match *name {
                "follower.redb" => "retiring-candidate-file",
                "follower.redb.derived" => "retiring-candidate-derived",
                "follower.redb.riffdb-format-v2" => "retiring-candidate-marker",
                "follower.redb.riffdb-format-v1" => "retiring-candidate-fence",
                "construction.lock" => "retiring-candidate-lock",
                _ => "retiring-transfer-file",
            });
            // Persist each unlink before removing the lock that proves its
            // predecessor files are gone on a crash retry.
            self.directory.sync()?;
            crash_edge(match *name {
                "follower.redb" => "retired-candidate-file",
                "follower.redb.derived" => "retired-candidate-derived",
                "follower.redb.riffdb-format-v2" => "retired-candidate-marker",
                "follower.redb.riffdb-format-v1" => "retired-candidate-fence",
                "construction.lock" => "retired-candidate-lock",
                _ => "retired-transfer-file",
            });
        }
        self.directory.sync()?;
        self.directory.remove_self_empty()?;
        crash_edge(if candidate {
            "retired-candidate-directory"
        } else {
            "retired-transfer-directory"
        });
        root.directory.sync()?;
        namespace.verify()?;
        root.verify()
    }
}
