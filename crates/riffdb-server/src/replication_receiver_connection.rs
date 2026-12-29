//! One bounded connection owns receiver capacity and an exact durable transfer.
use super::*;
use riffdb_service::{
    ReplicationFailure as Failure, ReplicationItem as Item, ReplicationItemSource,
    ReplicationPhase, ReplicationRequest, ReplicationSourcePort,
};
use riffdb_storage_api::{ChangelogCursorErrorV3, ReplicationHandshakeV3};
use riffdb_types::DualFrontier;

impl BootstrapReceiverJobs {
    /// Receives a manifest under one reserved construction slot. The peer port
    /// must already own confidential transport and its administrative credential.
    /// Only server-configured paths and expected source identity belong here.
    /// Resume derives its manifest and ordinal from local durable progress.
    pub async fn connect(
        &self,
        peer: &dyn ReplicationSourcePort,
        path: PathBuf,
        request: ReplicationRequest,
        resume: bool,
    ) -> Result<BootstrapReceiverConnection, Failure> {
        if self.repository.is_some() {
            return Err(busy());
        }
        self.connect_inner(peer, Some(path), request, resume).await
    }

    /// Recovers the fixed managed transfer before contacting the peer. Caller
    /// supplies only expected source identity and its stable bootstrap hold ID.
    pub async fn connect_managed(
        &self,
        peer: &dyn ReplicationSourcePort,
        request: ReplicationRequest,
    ) -> Result<BootstrapReceiverConnection, Failure> {
        if self.repository.is_none() {
            return Err(busy());
        }
        self.connect_inner(peer, None, request, true).await
    }

    async fn connect_inner(
        &self,
        peer: &dyn ReplicationSourcePort,
        path: Option<PathBuf>,
        mut request: ReplicationRequest,
        resume: bool,
    ) -> Result<BootstrapReceiverConnection, Failure> {
        let ReplicationPhase::Bootstrap {
            hold_id,
            resume_manifest,
            after_page,
        } = &request.phase
        else {
            return Err(invalid());
        };
        if *hold_id == [0; 16]
            || !resume_manifest.is_empty()
            || *after_page != 0
            || request.after_sequence != 0
            || request.after_hash != [0; 32]
            || request.after_frontier != DualFrontier::INITIAL
        {
            return Err(invalid());
        }
        let owner = Custody {
            value: (),
            repository: self.repository.clone(),
            permit: Arc::clone(&self.capacity)
                .try_acquire_owned()
                .map_err(|_| busy())?,
            cancellation: Arc::new(AtomicBool::new(false)),
            deadline: seam_ports::now() + LIFETIME,
        };
        let deadline = owner.deadline;
        let recovery_path = path.clone();
        let repository = self.repository.clone();
        let owner = run_step(owner, move |(), _| match (repository, recovery_path) {
            (Some(repository), None) => repository.recover_transfer(),
            (None, Some(path)) if resume => RedbBootstrapStage::recover(&path).map(Some),
            (None, Some(_)) => Ok(None),
            _ => Err(unavailable()),
        })
        .await
        .map_err(storage)?;
        let expected = owner
            .value
            .as_ref()
            .map(|stage| stage.progress().manifest());
        // The pre-contact check of a recovered transfer runs only the request
        // and manifest checks (ADR-0410 Amendment 6 decision 3 step 5 and
        // decision 6): no epoch judges it before a sender states its lineage,
        // and nothing is discarded here.
        if let Some(manifest) = expected {
            validate_manifest(&request, manifest)?;
            // The resumed transfer's durable page count, which a test
            // compares across a refused resume.
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe(&format!(
                "bootstrap-resumed\t{}",
                owner
                    .value
                    .as_ref()
                    .map_or(0, |stage| stage.progress().page_count())
            ));
            request.phase = ReplicationPhase::Bootstrap {
                hold_id: *manifest.fence().hold_id().as_bytes(),
                resume_manifest: manifest.encode().map_err(|_| corrupt())?,
                after_page: owner
                    .value
                    .as_ref()
                    .ok_or_else(busy)?
                    .progress()
                    .page_count(),
            };
        }
        let opened = async {
            let mut stream = seam_ports::timeout_at(deadline, peer.open(request.clone()))
                .await
                .map_err(|_| busy())??;
            let first = seam_ports::timeout_at(deadline, stream.next_item())
                .await
                .map_err(|_| busy())??;
            Ok::<_, Failure>((stream, first))
        }
        .await;
        let (stream, first) = match opened {
            Ok(opened) => opened,
            // ADR-0410 Amendment 6 decision 6: a member serving the bootstrap
            // that does not hold the artifact a resume names answers it
            // `INVALID_POSITION`, as a new designee does after a `Fork`. The
            // sibling is discarded, writing nothing else, and the next
            // attempt begins again (Amendment 3 decision 1). No other answer
            // discards it.
            Err(Failure::Source(riffdb_errors::ReplicationStreamErrorV3::InvalidPosition))
                if expected.is_some() && self.repository.is_some() =>
            {
                let repo = self.repository.clone();
                run_step(owner, move |stage, _| {
                    if let (Some(repo), Some(stage)) = (repo, stage) {
                        repo.discard_transfer(stage)?;
                    }
                    Ok(())
                })
                .await
                .map_err(storage)?;
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("bootstrap-sibling-discarded");
                return Err(Failure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::Unavailable,
                ));
            }
            Err(error) => return Err(error),
        };
        let Some(Item::BootstrapManifest {
            manifest: bytes,
            sender,
        }) = first
        else {
            return Err(corrupt());
        };
        if bytes.is_empty() || bytes.len() > 512 {
            return Err(corrupt());
        }
        let manifest = Manifest::decode(&bytes).map_err(|_| corrupt())?;
        // A test holds a resume here, after the sender stated its lineage
        // and before the receiver judges it, and again after a refusal.
        #[cfg(feature = "test-fixtures")]
        if expected.is_some() {
            crate::control_plane_host::fixture::hold_bootstrap_step("stated").await;
        }
        let judged = judge_sender(&request, manifest, sender, expected);
        #[cfg(feature = "test-fixtures")]
        if judged.is_err() {
            crate::control_plane_host::fixture::hold_bootstrap_step("refused").await;
        }
        let stated = judged?;
        // The statement a test reads: the stated epoch, the artifact's own,
        // and whether this stream resumed a recovered transfer.
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&format!(
            "bootstrap-stated\t{}\t{}\t{}",
            stated.leadership_epoch().get(),
            manifest
                .fence()
                .history()
                .lineage()
                .leadership_epoch()
                .get(),
            u8::from(expected.is_some()),
        ));
        let repository = self.repository.clone();
        let owner = run_step(owner, move |stage, _| match (stage, repository, path) {
            (Some(stage), _, _) => Ok(stage),
            (None, Some(repository), None) => repository.begin_transfer(manifest),
            (None, None, Some(path)) => RedbBootstrapStage::create(&path, manifest),
            _ => Err(unavailable()),
        })
        .await
        .map_err(storage)?;
        Ok(BootstrapReceiverConnection {
            transfer: Some(BootstrapReceiverTransferJob {
                owner: Some(owner),
                requested: Some(crate::replication_source::request_lineage(&request)?),
                stated: Some(stated),
                commit_profile: self.commit_profile,
                extent_profile: self.extent_profile,
                cache_profile: self.cache_profile,
            }),
            stream: Some(stream),
            stated,
            deadline,
            eof: false,
        })
    }
}

/// The receiver's checks of a bootstrap stream's manifest item, in ADR-0410
/// Amendment 6 decision 3's order, after the transport authenticated the
/// member: format (decision 2, at the wire), catalog, database, sender,
/// request and manifest, manifest and sender, and on a resume the recovered
/// manifest. Each runs before anything is written. Returns the stated
/// lineage, which holds for this stream only and is never persisted.
fn judge_sender(
    request: &ReplicationRequest,
    manifest: Manifest,
    sender: riffdb_service::ReplicationSenderLineage,
    expected: Option<Manifest>,
) -> Result<riffdb_storage_api::ChangelogLineageV3, Failure> {
    use riffdb_errors::ReplicationStreamErrorV3 as R;
    // 2. Catalog: the stated digest is this binary's catalog V3.
    if sender.catalog_digest != riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
        return Err(Failure::Source(R::UnsupportedCatalog));
    }
    // 3. Database: the stated database is the request's.
    if sender.database_id != request.database_id {
        return Err(Failure::Source(R::ForeignLineage));
    }
    let stated = riffdb_storage_api::LeadershipEpochV1::new(sender.leadership_epoch)
        .and_then(|epoch| {
            riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
                sender.database_id,
                sender.history_incarnation,
                epoch,
                sender.catalog_digest,
            )
            .ok()
        })
        .ok_or_else(corrupt)?;
    // 4. Sender: under a control plane the vote admits the stated epoch.
    // Not terminal: the transfer is kept, and the answer is unavailable, so
    // the receiver moves to the next member or retries with backoff.
    if !vote_admits_stated(stated) {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe("bootstrap-sender-not-admitted");
        return Err(Failure::Source(R::Unavailable));
    }
    // 5. Request and manifest, and the hold id, as before; the manifest's
    // own epoch is no longer judged against the vote.
    validate_manifest(request, manifest)?;
    // 6. Manifest and sender: the artifact continues into the stated
    // lineage, or the statement comes from a faulty source.
    if !manifest.fence().history().lineage().continues_into(stated) {
        return Err(corrupt());
    }
    // 7. On a resume, the manifest is the recovered one.
    if expected.is_some_and(|expected| expected != manifest) {
        return Err(corrupt());
    }
    Ok(stated)
}

/// Whether this member's persisted vote, when a control plane keeps one,
/// admits the epoch a sender stated (ADR-0410 Amendment 6 decision 3 step 4).
pub(super) fn vote_admits_stated(stated: riffdb_storage_api::ChangelogLineageV3) -> bool {
    crate::control_plane_host::vote_cell()
        .is_none_or(|vote| vote.admits_frame_epoch(stated.leadership_epoch()))
}

/// Move-only network/transfer custody. Losing any receive wait requires durable
/// resume. A complete page count still cannot bypass the source's exact EOF.
pub struct BootstrapReceiverConnection {
    transfer: Option<BootstrapReceiverTransferJob>,
    stream: Option<Box<dyn ReplicationItemSource>>,
    /// The lineage this stream's sender stated (ADR-0410 Amendment 6).
    stated: riffdb_storage_api::ChangelogLineageV3,
    deadline: SeamInstant,
    eof: bool,
}
impl BootstrapReceiverConnection {
    /// Locally durable page progress; never an attachment acknowledgement.
    pub fn progress(&self) -> Result<Progress, Failure> {
        self.transfer
            .as_ref()
            .ok_or_else(busy)?
            .progress()
            .map_err(storage)
    }
    /// Receives and persists one page, or proves complete source EOF. No page is
    /// buffered across a second receive. Failure or cancellation fuses custody.
    pub async fn receive_next(&mut self) -> Result<bool, Failure> {
        let mut transfer = self.transfer.take().ok_or_else(busy)?;
        if seam_ports::now() >= self.deadline {
            return Err(busy());
        }
        if self.eof {
            self.transfer = Some(transfer);
            return Ok(true);
        }
        let mut stream = self.stream.take().ok_or_else(busy)?;
        let progress = transfer.progress().map_err(storage)?;
        // ADR-0410 Amendment 6 decision 4: before each page, the vote still
        // admits the stated epoch. Otherwise the stream ends, its durable
        // pages kept, and the resume states the lineage again.
        if !vote_admits_stated(self.stated) {
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe("bootstrap-sender-not-admitted");
            return Err(Failure::Source(
                riffdb_errors::ReplicationStreamErrorV3::Unavailable,
            ));
        }
        let next = seam_ports::timeout_at(self.deadline, stream.next_item())
            .await
            .map_err(|_| busy())??;
        if seam_ports::now() >= self.deadline {
            return Err(busy());
        }
        match next {
            Some(Item::BootstrapPage(bytes)) => {
                if progress.page_count() >= progress.manifest().page_count() {
                    return Err(corrupt());
                }
                let advanced = transfer.append(bytes).await.map_err(storage)?;
                if advanced.page_count() != progress.page_count() + 1 {
                    return Err(corrupt());
                }
            }
            None if progress.page_count() == progress.manifest().page_count() => self.eof = true,
            _ => return Err(corrupt()),
        }
        if !self.eof {
            self.stream = Some(stream);
        }
        self.transfer = Some(transfer);
        Ok(self.eof)
    }
    /// Receives up to `max_pages` consecutive pages (bounded by bytes and
    /// deadline, rechecking vote admission before every page) and persists them
    /// atomically in one `Durability::Immediate` two-phase commit, or proves
    /// exact source EOF. Failure or cancellation fuses custody.
    pub async fn receive_batch(&mut self, max_pages: usize) -> Result<bool, Failure> {
        let mut transfer = self.transfer.take().ok_or_else(busy)?;
        if seam_ports::now() >= self.deadline {
            return Err(busy());
        }
        if self.eof {
            self.transfer = Some(transfer);
            return Ok(true);
        }
        #[cfg(feature = "test-fixtures")]
        let limit = if crate::control_plane_host::fixture::bootstrap_hold_active("transfer") {
            1
        } else {
            max_pages.clamp(1, 256)
        };
        #[cfg(not(feature = "test-fixtures"))]
        let limit = max_pages.clamp(1, 256);
        const MAX_RECEIVE_BATCH_BYTES: usize = 32 * 1024 * 1024;
        let mut stream = self.stream.take().ok_or_else(busy)?;
        let initial_progress = transfer.progress().map_err(storage)?;
        let manifest_pages = initial_progress.manifest().page_count();
        let mut expected_pages = initial_progress.page_count();
        let mut batch: Vec<Vec<u8>> = Vec::new();
        let mut batch_bytes = 0usize;
        while batch.len() < limit && batch_bytes < MAX_RECEIVE_BATCH_BYTES {
            if seam_ports::now() >= self.deadline {
                return Err(busy());
            }
            if !vote_admits_stated(self.stated) {
                #[cfg(feature = "test-fixtures")]
                crate::control_plane_host::fixture::observe("bootstrap-sender-not-admitted");
                return Err(Failure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::Unavailable,
                ));
            }
            let next = seam_ports::timeout_at(self.deadline, stream.next_item())
                .await
                .map_err(|_| busy())??;
            if seam_ports::now() >= self.deadline {
                return Err(busy());
            }
            match next {
                Some(Item::BootstrapPage(bytes)) => {
                    if expected_pages >= manifest_pages {
                        return Err(corrupt());
                    }
                    batch_bytes = batch_bytes.saturating_add(bytes.len());
                    expected_pages += 1;
                    batch.push(bytes);
                    if expected_pages == manifest_pages {
                        break;
                    }
                }
                None if expected_pages == manifest_pages => {
                    self.eof = true;
                    break;
                }
                _ => return Err(corrupt()),
            }
        }
        if !batch.is_empty() {
            let advanced = transfer.append_batch(batch).await.map_err(storage)?;
            if advanced.page_count() != expected_pages {
                return Err(corrupt());
            }
        }
        if !self.eof {
            self.stream = Some(stream);
        }
        self.transfer = Some(transfer);
        Ok(self.eof)
    }
    /// Releases a complete transfer to the existing offline materializer. This
    /// provides neither follower readiness nor source attachment authority.
    pub fn finish(mut self) -> Result<BootstrapReceiverTransferJob, Failure> {
        if !self.eof || seam_ports::now() >= self.deadline {
            return Err(busy());
        }
        self.transfer.take().ok_or_else(busy)
    }
}
pub(super) fn validate_manifest(
    request: &ReplicationRequest,
    manifest: Manifest,
) -> Result<(), Failure> {
    use riffdb_errors::ReplicationStreamErrorV3 as R;
    let history = manifest.fence().history();
    let lineage = crate::replication_source::request_lineage(request)?;
    ReplicationHandshakeV3::new(
        lineage,
        history.tail(),
        &request.readable_format,
        request.catalog_digest,
        request.maximum_frame_bytes,
        request.maximum_transitions,
    )
    .map_err(Failure::Source)?;
    // A source may cut the artifact on the incarnation that a `Fork` minted
    // after the one this request names (ADR-0410 Amendment 4 decisions 1 and
    // 2): its predecessor is checked against the validated store's own
    // minting fact before publication. Any other incarnation is foreign.
    let forked = history.lineage().history_incarnation() > lineage.history_incarnation();
    if history.lineage().database_id() != lineage.database_id()
        || (history.lineage().history_incarnation() != lineage.history_incarnation() && !forked)
    {
        return Err(Failure::Source(R::ForeignLineage));
    }
    // A bootstrap installs the source's current state, at an epoch a
    // continued designation stepped to since this receiver's lineage was
    // configured, never below that lineage (ADR-0403 decision 6). The
    // artifact's own epoch is not judged against the vote: the sender's
    // stated lineage is (ADR-0410 Amendment 6 decision 3, as Raft's
    // InstallSnapshot carries the leader's term).
    let epoch = history.lineage().leadership_epoch();
    if !forked && epoch < lineage.leadership_epoch() {
        return Err(Failure::Source(R::StaleEpoch));
    }
    if history.lineage().catalog_digest() != lineage.catalog_digest() {
        return Err(Failure::Source(R::UnsupportedCatalog));
    }
    if !matches!(request.phase, ReplicationPhase::Bootstrap { hold_id, .. }
        if &hold_id == manifest.fence().hold_id().as_bytes())
    {
        return Err(invalid());
    }
    Ok(())
}
fn storage(error: StorageError) -> Failure {
    Failure::Source(ChangelogCursorErrorV3::from(error).into())
}
fn busy() -> Failure {
    Failure::Unavailable
}
fn corrupt() -> Failure {
    Failure::Source(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)
}
fn invalid() -> Failure {
    Failure::Source(riffdb_errors::ReplicationStreamErrorV3::InvalidPosition)
}
