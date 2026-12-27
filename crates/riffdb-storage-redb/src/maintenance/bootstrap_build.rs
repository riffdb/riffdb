//! Source construction never exposes unheld bytes. Each step owns at most one
//! bounded copy or verification; dropping the owner releases its source pin.
use super::*;
use riffdb_storage_api::{
    AuthoritativeStateCursorV3, ReplicationBootstrapFenceV3 as Fence,
    ReplicationBootstrapPageCursorV3 as Cursor, ReplicationSourceHoldIdV1 as HoldId,
};

pub(in crate::maintenance) struct SourceBuild {
    state: Option<State>,
    build_commits: u64,
}

enum State {
    Copy(Box<CopySource>),
    Verify(Box<RedbBootstrapVerification>),
    Complete(Box<RedbVerifiedBootstrapTransfer>),
}

struct CopySource {
    database: Database,
    file: File,
    directory: PinnedDirectory,
    source: Cursor,
    transcript: Transcript,
}

impl SourceBuild {
    pub(in crate::maintenance) fn begin(
        path: &Path,
        fence: Fence,
        input: Box<dyn AuthoritativeStateCursorV3>,
    ) -> Result<Self, StorageError> {
        let source = Cursor::new(fence, input).map_err(invalid)?;
        let (database, file, directory) = create_database(path)?;
        Ok(Self {
            state: Some(State::Copy(Box::new(CopySource {
                database,
                file,
                directory,
                source,
                transcript: Transcript::new(fence),
            }))),
            build_commits: 0,
        })
    }

    pub(in crate::maintenance) fn resume(path: &Path, id: HoldId) -> Result<Self, StorageError> {
        let stage = RedbBootstrapStage::open_checked(path, None)?;
        if stage.manifest.fence().hold_id() != id {
            return Err(corrupt());
        }
        Ok(Self {
            state: Some(State::Verify(Box::new(stage.begin_verification()?))),
            build_commits: 0,
        })
    }

    pub(in crate::maintenance) const fn build_commits(&self) -> u64 {
        self.build_commits
    }

    pub(in crate::maintenance) fn resumed_manifest(&self) -> Option<Manifest> {
        match self.state.as_ref()? {
            State::Copy(_) => None,
            State::Verify(verification) => Some(verification.stage.manifest),
            State::Complete(transfer) => Some(transfer.manifest()),
        }
    }

    pub(in crate::maintenance) fn advance(&mut self) -> Result<bool, StorageError> {
        // Take before doing work: a failed step drops all non-durable owners
        // and leaves a fused handle, including when a commit is uncertain.
        let state = self.state.take().ok_or_else(corrupt)?;
        let state = match state {
            State::Copy(mut copy) => {
                copy.verify_identity()?;
                match copy.source.next_page().map_err(invalid)? {
                    Some(page) => {
                        copy.transcript.observe(&page).map_err(invalid)?;
                        let bytes = page.encode().map_err(invalid)?;
                        let mut write = copy.database.begin_write().map_err(unavailable)?;
                        write.set_two_phase_commit(true);
                        write
                            .set_durability(Durability::Immediate)
                            .map_err(unavailable)?;
                        if write
                            .open_table(PAGES)
                            .map_err(unavailable)?
                            .insert(page.ordinal(), bytes.as_slice())
                            .map_err(unavailable)?
                            .is_some()
                        {
                            return Err(corrupt());
                        }
                        copy.verify_identity()?;
                        write.commit().map_err(unavailable)?;
                        self.build_commits = self.build_commits.saturating_add(1);
                        crash_edge("source-page-committed");
                        copy.verify_identity()?;
                        State::Copy(copy)
                    }
                    None => {
                        let verified = copy.seal()?.begin_verification()?;
                        self.build_commits = self.build_commits.saturating_add(1);
                        State::Verify(Box::new(verified))
                    }
                }
            }
            State::Verify(mut verification) => {
                if verification.advance()? {
                    State::Complete(Box::new(verification.finish()?))
                } else {
                    State::Verify(verification)
                }
            }
            State::Complete(transfer) => {
                transfer.stage.verify_identity()?;
                State::Complete(transfer)
            }
        };
        let complete = matches!(state, State::Complete(_));
        self.state = Some(state);
        Ok(complete)
    }

    /// Copies or verifies up to `max_pages` consecutive pages inside one
    /// bounded durable transaction or read transaction.
    pub(in crate::maintenance) fn advance_batch(
        &mut self,
        max_pages: usize,
    ) -> Result<bool, StorageError> {
        let limit = max_pages.clamp(1, MAX_BOOTSTRAP_BATCH_PAGES);
        let state = self.state.take().ok_or_else(corrupt)?;
        let state = match state {
            State::Copy(mut copy) => {
                copy.verify_identity()?;
                let mut write = copy.database.begin_write().map_err(unavailable)?;
                write.set_two_phase_commit(true);
                write
                    .set_durability(Durability::Immediate)
                    .map_err(unavailable)?;
                let mut copied = 0usize;
                let mut batch_bytes = 0usize;
                let mut reached_eof = false;
                {
                    let mut pages = write.open_table(PAGES).map_err(unavailable)?;
                    while copied < limit && batch_bytes < MAX_BOOTSTRAP_BATCH_BYTES {
                        match copy.source.next_page().map_err(invalid)? {
                            Some(page) => {
                                copy.transcript.observe(&page).map_err(invalid)?;
                                let bytes = page.encode().map_err(invalid)?;
                                batch_bytes = batch_bytes.saturating_add(bytes.len());
                                if pages
                                    .insert(page.ordinal(), bytes.as_slice())
                                    .map_err(unavailable)?
                                    .is_some()
                                {
                                    return Err(corrupt());
                                }
                                copied += 1;
                            }
                            None => {
                                reached_eof = true;
                                break;
                            }
                        }
                    }
                }
                if copied > 0 {
                    copy.verify_identity()?;
                    write.commit().map_err(unavailable)?;
                    self.build_commits = self.build_commits.saturating_add(1);
                    crash_edge("source-page-committed");
                    copy.verify_identity()?;
                } else {
                    drop(write);
                }
                if reached_eof {
                    let verified = copy.seal()?.begin_verification()?;
                    self.build_commits = self.build_commits.saturating_add(1);
                    State::Verify(Box::new(verified))
                } else {
                    State::Copy(copy)
                }
            }
            State::Verify(mut verification) => {
                if verification.advance_batch(limit)? {
                    State::Complete(Box::new(verification.finish()?))
                } else {
                    State::Verify(verification)
                }
            }
            State::Complete(transfer) => {
                transfer.stage.verify_identity()?;
                State::Complete(transfer)
            }
        };
        let complete = matches!(state, State::Complete(_));
        self.state = Some(state);
        Ok(complete)
    }

    pub(in crate::maintenance) fn finish(
        self,
    ) -> Result<RedbVerifiedBootstrapTransfer, StorageError> {
        let Some(State::Complete(transfer)) = self.state else {
            return Err(corrupt());
        };
        transfer.stage.verify_identity()?;
        Ok(*transfer)
    }
}

impl CopySource {
    fn verify_identity(&self) -> Result<(), StorageError> {
        self.directory.verify_private()?;
        if !self
            .directory
            .regular_file_matches(OsStr::new(FILE), &self.file)?
        {
            return Err(corrupt());
        }
        Ok(())
    }

    fn seal(self) -> Result<RedbBootstrapStage, StorageError> {
        let manifest = self.source.manifest().map_err(invalid)?;
        let progress = self.transcript.checkpoint(manifest).map_err(invalid)?;
        let bytes = progress.encode().map_err(invalid)?;
        let mut write = self.database.begin_write().map_err(unavailable)?;
        write.set_two_phase_commit(true);
        write
            .set_durability(Durability::Immediate)
            .map_err(unavailable)?;
        write
            .open_table(RECEIPT)
            .map_err(unavailable)?
            .insert(0, bytes.as_slice())
            .map_err(unavailable)?;
        self.verify_identity()?;
        write.commit().map_err(unavailable)?;
        self.directory.sync()?;
        crash_edge("source-manifest-committed");
        self.verify_identity()?;
        // The source snapshot is no longer needed once exact EOF and the
        // manifest are durable. Verification reads only the private artifact.
        drop(self.source);
        Ok(RedbBootstrapStage {
            database: self.database,
            file: self.file,
            directory: self.directory,
            manifest,
            progress,
            transcript: self.transcript,
            failed: false,
            receiver_repository: None,
        })
    }
}
