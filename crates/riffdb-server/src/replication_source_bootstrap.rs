//! One held immutable transfer per connection, with fresh source fencing.
use super::*;
use crate::replication_bootstrap::{BootstrapSourceJob, HeldBootstrapSourceJob};
use riffdb_commit::seam_ports::{self, SeamInstant};
use riffdb_service::{ReplicationItem, ReplicationPhase};
use riffdb_storage_api::{
    ChangelogCursorErrorV3, ReplicationBootstrapManifestV1 as Manifest,
    ReplicationSourceHoldIdV1 as HoldId,
};

pub(super) fn storage_failure(error: ChangelogCursorErrorV3) -> ReplicationFailure {
    match error {
        // Typed on the member replication protocol (ADR-0410 Amendment 3
        // decision 6).
        ChangelogCursorErrorV3::BootstrapNotPermitted => ReplicationFailure::BootstrapNotPermitted,
        other => ReplicationFailure::Source(other.into()),
    }
}
fn invalid() -> ReplicationFailure {
    ReplicationFailure::Source(riffdb_errors::ReplicationStreamErrorV3::InvalidPosition)
}
pub(super) fn handshake(
    request: &ReplicationRequest,
    lineage: ChangelogLineageV3,
    after: ChangelogHistoryPointV3,
) -> Result<ReplicationHandshakeV3, ReplicationFailure> {
    // REP-010 (ADR-0384 decision 4, ADR-0399): catalog V3 is a constant of
    // this binary. A peer offering any other catalog is refused, typed, and no
    // catalog version is negotiated.
    if request.catalog_digest != riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
        return Err(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::UnsupportedCatalog,
        ));
    }
    ReplicationHandshakeV3::new(
        lineage,
        after,
        &request.readable_format,
        request.catalog_digest,
        request.maximum_frame_bytes,
        request.maximum_transitions,
    )
    .map_err(ReplicationFailure::Source)
}
impl PublishedReplicationSource {
    pub(super) async fn open_bootstrap(
        &self,
        request: ReplicationRequest,
        lineage: ChangelogLineageV3,
        permit: Arc<OwnedSemaphorePermit>,
        expires: SeamInstant,
    ) -> Result<Box<dyn ReplicationItemSource>, ReplicationFailure> {
        let ReplicationPhase::Bootstrap {
            hold_id,
            resume_manifest,
            after_page,
        } = &request.phase
        else {
            return Err(invalid());
        };
        let id = HoldId::new(*hold_id).ok_or_else(invalid)?;
        let expected = if resume_manifest.is_empty() {
            if *after_page != 0 {
                return Err(invalid());
            }
            None
        } else {
            let manifest = Manifest::decode(resume_manifest).map_err(|_| invalid())?;
            if manifest.fence().hold_id() != id || *after_page > manifest.page_count() {
                return Err(invalid());
            }
            Some(manifest)
        };
        let mut publications = self.publications.clone();
        let pin = publications
            .latest()
            .map_err(ReplicationFailure::Source)?
            .ok_or(ReplicationFailure::Unavailable)?;
        // Opening the authoritative cursor reads only bounded root metadata;
        // no authority rows are scanned to negotiate this source's current tail.
        // A request naming the one predecessor this incarnation's inheritance
        // fact names is admitted as a request for this lineage (ADR-0410
        // Amendment 4 decisions 1 and 2): one Audit walk, at begin and at
        // resume. Any other incarnation stays a foreign lineage.
        let requested = request.clone();
        let (lineage, current) = bounded_read(Arc::clone(&permit), move || {
            let history = pin
                .authoritative_state_v3()
                .map_err(storage_failure)?
                .history();
            let current = history.lineage();
            let lineage = if lineage.database_id() == current.database_id()
                && lineage.history_incarnation() == current.history_incarnation()
            {
                lineage
            } else if lineage.catalog_digest() == current.catalog_digest()
                && pin
                    .fork_predecessor_v3()
                    .map_err(storage_failure)?
                    .is_some_and(|predecessor| lineage.continues_into(predecessor))
            {
                current
            } else {
                return Err(ReplicationFailure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::ForeignLineage,
                ));
            };
            let handshake = handshake(&requested, lineage, history.tail())?;
            ChangelogFrameCursorV3::open(pin.as_ref(), handshake)
                .map_err(ReplicationFailure::Source)?;
            Ok((lineage, current))
        })
        .await
        .map_err(|_| ReplicationFailure::Unavailable)??;
        if expected
            .is_some_and(|manifest| !manifest.fence().history().lineage().continues_into(current))
        {
            return Err(invalid());
        }
        let build_started = std::time::Instant::now();
        let build = if expected.is_some() {
            self.bootstrap.resume_managed(id).await
        } else {
            self.bootstrap.begin_managed(id).await
        }
        .map_err(storage_failure)?;
        if let Some(expected_manifest) = expected
            && build
                .resumed_manifest()
                .is_some_and(|manifest| manifest != expected_manifest)
        {
            return Err(invalid());
        }
        let after_page = *after_page;
        Ok(Box::new(BootstrapItems {
            publications,
            state: Some(BootstrapState::Building(Box::new(PendingBootstrapBuild {
                build,
                request,
                lineage,
                current,
                expected,
                after_page,
                build_started,
            }))),
            stated: None,
            permit,
            expires,
        }))
    }
}
struct PendingBootstrapBuild {
    build: BootstrapSourceJob,
    request: ReplicationRequest,
    lineage: ChangelogLineageV3,
    current: ChangelogLineageV3,
    expected: Option<Manifest>,
    after_page: u32,
    build_started: std::time::Instant,
}
struct StreamingBootstrap {
    held: HeldBootstrapSourceJob,
    manifest: Manifest,
    handshake: ReplicationHandshakeV3,
    next_page: u32,
}
enum BootstrapState {
    Building(Box<PendingBootstrapBuild>),
    Streaming(Box<StreamingBootstrap>),
}
struct BootstrapItems {
    publications: ReplicationPublishedSnapshots,
    state: Option<BootstrapState>,
    /// The lineage this stream stated with its manifest (ADR-0410 Amendment
    /// 6 decision 1); `None` until the first `check_current` reads one.
    stated: Option<ChangelogLineageV3>,
    permit: Arc<OwnedSemaphorePermit>,
    expires: SeamInstant,
}
impl BootstrapItems {
    /// Checks the published snapshot still serves this transfer, and returns
    /// its lineage: the sender's current lineage. Once the stream stated a
    /// lineage, a published lineage that moved ends the stream unavailable,
    /// writing nothing (ADR-0410 Amendment 6 decision 4); the receiver
    /// resumes and the resume states the lineage again.
    async fn check_current(
        &mut self,
        handshake: ReplicationHandshakeV3,
    ) -> Result<ChangelogLineageV3, ReplicationFailure> {
        if seam_ports::now() >= self.expires {
            return Err(ReplicationFailure::Unavailable);
        }
        let pin = self
            .publications
            .latest()
            .map_err(ReplicationFailure::Source)?
            .ok_or(ReplicationFailure::Unavailable)?;
        let current = bounded_read(Arc::clone(&self.permit), move || {
            ChangelogFrameCursorV3::open(pin.as_ref(), handshake)
                .map_err(ReplicationFailure::Source)?;
            Ok::<_, ReplicationFailure>(
                pin.authoritative_state_v3()
                    .map_err(storage_failure)?
                    .history()
                    .lineage(),
            )
        })
        .await
        .map_err(|_| ReplicationFailure::Unavailable)??;
        let stated = *self.stated.get_or_insert(current);
        if stated != current {
            return Err(ReplicationFailure::Unavailable);
        }
        Ok(current)
    }
}
impl ReplicationItemSource for BootstrapItems {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        // No acknowledgement half: this stream never carries one.
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        Box::pin(async move {
            // Move the sole artifact owner out before any wait; failure or
            // cancellation fuses this handle and releases it after actual work.
            let Some(state) = self.state.take() else {
                return Ok(None);
            };
            match state {
                BootstrapState::Building(mut pending) => {
                    loop {
                        if seam_ports::now() >= self.expires {
                            return Err(ReplicationFailure::Unavailable);
                        }
                        if pending
                            .build
                            .advance_batch(512)
                            .await
                            .map_err(storage_failure)?
                        {
                            break;
                        }
                    }
                    let build_commits = pending.build.build_commits();
                    let mut held = pending.build.finish().await.map_err(storage_failure)?;
                    let manifest = held.manifest().await.map_err(storage_failure)?;
                    crate::operational_logging::diagnostics::emit(
                        crate::operational_logging::diagnostics::Diagnostic::BootstrapSource {
                            pages: manifest.page_count(),
                            build_commits,
                            build_ms: u64::try_from(pending.build_started.elapsed().as_millis())
                                .unwrap_or(u64::MAX),
                        },
                    );
                    // The artifact is cut on the source's lineage when its bootstrap hold
                    // was written (ADR-0410 Amendment 4 decision 2). A continued
                    // designation may have stepped the source's epoch since, including
                    // across a restart that resumed the artifact: the artifact's lineage
                    // then continues into the stepped one, and the receiver attaches at
                    // the later point (ADR-0403 decision 6, Amendment 4 decision 7). The
                    // request was admitted against the current lineage above.
                    if pending
                        .expected
                        .is_some_and(|expected| expected != manifest)
                        || !manifest
                            .fence()
                            .history()
                            .lineage()
                            .continues_into(pending.current)
                        || pending.after_page > manifest.page_count()
                    {
                        return Err(invalid());
                    }
                    let handshake = handshake(
                        &pending.request,
                        pending.lineage,
                        manifest.fence().history().tail(),
                    )?;
                    let current = self.check_current(handshake).await?;
                    // ADR-0410 Amendment 6 decision 1: the lineage this item's
                    // check read, the sender's current lineage.
                    let item = ReplicationItem::BootstrapManifest {
                        manifest: manifest.encode().map_err(|_| invalid())?,
                        sender: riffdb_service::ReplicationSenderLineage {
                            database_id: current.database_id(),
                            history_incarnation: current.history_incarnation(),
                            leadership_epoch: current.leadership_epoch().get(),
                            catalog_digest: current.catalog_digest(),
                        },
                    };
                    self.check_current(handshake).await?;
                    self.state = Some(BootstrapState::Streaming(Box::new(StreamingBootstrap {
                        held,
                        manifest,
                        handshake,
                        next_page: pending.after_page + 1,
                    })));
                    Ok(Some(item))
                }
                BootstrapState::Streaming(mut streaming) => {
                    if streaming.next_page > streaming.manifest.page_count() {
                        return Ok(None);
                    }
                    self.check_current(streaming.handshake).await?;
                    let page = streaming
                        .held
                        .read_page(streaming.next_page)
                        .await
                        .map_err(storage_failure)?;
                    streaming.next_page += 1;
                    let encoded = bounded_read(Arc::clone(&self.permit), move || page.encode())
                        .await
                        .map_err(|_| ReplicationFailure::Unavailable)?
                        .map_err(|_| invalid())?;
                    self.check_current(streaming.handshake).await?;
                    self.state = Some(BootstrapState::Streaming(streaming));
                    Ok(Some(ReplicationItem::BootstrapPage(encoded)))
                }
            }
        })
    }
}
