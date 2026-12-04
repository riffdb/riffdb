//! Test-only stores and plants for the one-fence-per-chain rule (ADR-0397,
//! WP-996). Absent from default builds.
//!
//! Two genuine stores: a fenced former primary, fenced by the closed fence
//! transaction after its follower registered and attached, and a source
//! promoted by the physical promotion cutover, so its chain is at a later
//! epoch than the first. Each plant is one canonical fence receipt committed at
//! the tail of such a store; no writer commits it, because a fenced admission
//! refuses a second fence and every lineage change re-anchors the chain.
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::{Arc, atomic::AtomicBool};

use redb::{Database, ReadableDatabase};
use riffdb_storage_api::{
    AuditPrincipalV1, AuthoritativeStateCatalogV3, AuthoritativeTransactionBindingV3,
    AuthoritativeTransactionV3, BootstrapDigestCandidatesV1, BootstrapServiceAuditStartV1,
    CapabilityBootstrapAdministrationRepository, CapabilityBootstrapIntentV1,
    CapabilityRequestedRecordV1, ChangelogHistoryPointV3, ChangelogHistoryStateV3,
    ChangelogLineageV3, EvidencePageLimit, FollowerHoldBudget, NoChangelogPublicationPort,
    PrimaryFenceAwaitingDecision, PrimaryFenceCandidateTransaction, PrimaryFenceCandidateV1,
    PrimaryFenceIntentV1, PrimaryFenceRequestV1, PrimaryFenceResultV1,
    PrimaryFenceSourceEvidenceV1, PrimaryFenceTransactionPort, ReadableCapabilityDigestInventory,
    ReadableDigestKey, ReadableIdempotencyDigestInventory,
    ReplicationAdministrationAwaitingDecision, ReplicationAdministrationCandidateTransaction,
    ReplicationAdministrationCandidateV1, ReplicationAdministrationIntentV1,
    ReplicationAdministrationRequestV1, ReplicationAdministrationResultV1,
    ReplicationAdministrationTransactionPort, ReplicationFollowerStateV3,
    ReplicationPromotionPhaseV1, ReplicationPromotionReceiptV1, ReplicationPromotionRequestV1,
    ReplicationPromotionSelectionV1, ReplicationPromotionStepV1,
    ReplicationSourceHoldKindV1 as HoldKind, ReplicationSourceHoldV1 as Hold,
    StartupValidationInputs, StorageError, StorageErrorKind, StoredPrimaryFenceAdministrationV1,
    StoredPromotionAdministrationV1, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, Audience, CapabilityGrantV1, CapabilityId,
    CapabilityPermissionKindV1, CapabilityPermissionV1, CapabilityPermissionsV1,
    CapabilityTokenDigest, DatabaseId, DigestKeyId, DualFrontier, Environment, LeadershipEpochV1,
    PartitionScopeV1, ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1,
    ReplicationPromotionOperationId, ReplicationSourceHoldIdV1, RequestId, ServiceAuditTargetV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, TenantScope, Timestamp,
};

use crate::error::{database_error, storage_error, transaction_error};
use crate::promotion_retirement_fixtures::commit_receipt;

/// Which canonical fence receipt the fixture commits at the store's tail.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimaryFenceLineagePlantFixture {
    /// Nothing: the store stays as its genuine writer left it.
    None,
    /// A second fence of the chain's own lineage, by its canonical receipt.
    /// Plant on a fenced former primary, whose chain already holds one.
    SecondOwnLineageFence,
    /// A fence of the chain's incarnation one epoch earlier, by its canonical
    /// receipt. Plant on a promoted source, whose chain is past the first
    /// epoch.
    EarlierEpochFence,
    /// A fence of the incarnation before the chain's, at the chain's epoch.
    /// Its canonical receipt binds that incarnation, which no receipt of this
    /// chain can, so its canonical mutations are bound into the chain instead.
    EarlierIncarnationFence,
}

fn invalid() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

fn uuid(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (seed & 0x0f);
    bytes[8] = 0x80 | (seed & 0x3f);
    bytes
}

fn database_id() -> Result<DatabaseId, StorageError> {
    DatabaseId::from_bytes(uuid(0x41)).map_err(|_| invalid())
}

fn capability_id() -> Result<CapabilityId, StorageError> {
    CapabilityId::from_bytes(uuid(0x43)).map_err(|_| invalid())
}

fn request_id(seed: u8) -> Result<RequestId, StorageError> {
    RequestId::from_bytes(uuid(seed)).map_err(|_| invalid())
}

fn principal() -> Result<AuditPrincipalV1, StorageError> {
    Ok(AuditPrincipalV1::new(
        ActorId::new("fence-lineage-fixture").map_err(|_| invalid())?,
        ActorKind::Human,
        capability_id()?,
        NonZeroU64::MIN,
    ))
}

/// The start-up inputs the fixtures validate their stores with.
fn inputs() -> Result<StartupValidationInputs, StorageError> {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).ok_or_else(invalid)?);
    Ok(StartupValidationInputs::new(
        Timestamp::new(20, 0).map_err(|_| invalid())?,
        ReadableCapabilityDigestInventory::new(vec![key]).map_err(|_| invalid())?,
        ReadableIdempotencyDigestInventory::new(vec![key]).map_err(|_| invalid())?,
    ))
}

/// The complete start-up proof join of a source store into its operational
/// ports, refusing any finding.
fn validated_ports(store: crate::RedbStore) -> Result<crate::RedbOperationalPorts, StorageError> {
    let mut session = store.begin_structural_evidence(inputs()?)?;
    let limit = EvidencePageLimit::new(64).ok_or_else(invalid)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session.read_structural_evidence(cursor, limit)? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                if !findings.is_empty() {
                    return Err(invalid());
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let historical_end = session.ready_catalog_history_fixture()?;
    let opened = session.finish(structural_end, historical_end)?;
    let (_, _, _, dormant) = opened.into_parts();
    dormant.into_operational_after_catalog_validation()
}

fn history(ports: &crate::RedbOperationalPorts) -> Result<ChangelogHistoryStateV3, StorageError> {
    Ok(ports
        .published_changelog_snapshot_v3()?
        .authoritative_state_v3()
        .map_err(|_| invalid())?
        .history())
}

fn bootstrap_intent(database: DatabaseId) -> Result<CapabilityBootstrapIntentV1, StorageError> {
    let issued_at = Timestamp::new(10, 0).map_err(|_| invalid())?;
    let digest = CapabilityTokenDigest::from_hmac_bytes(
        DigestKeyId::new(1).ok_or_else(invalid)?,
        [0x44; 32],
    );
    let permissions = CapabilityPermissionsV1::new(vec![
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::AdministerCapabilities)
            .map_err(|_| invalid())?,
    ])
    .map_err(|_| invalid())?;
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        permissions,
        Vec::new(),
        NonZeroU16::MIN,
        Vec::new(),
    )
    .map_err(|_| invalid())?;
    let requested = CapabilityRequestedRecordV1::new(
        database,
        Environment::new("test").map_err(|_| invalid())?,
        ActorId::new("fence-lineage-fixture").map_err(|_| invalid())?,
        ActorKind::Human,
        NonZeroU32::new(60).ok_or_else(invalid)?,
        vec![Audience::new("riffdb-test").map_err(|_| invalid())?],
        grant,
    )
    .map_err(|_| invalid())?;
    let start = BootstrapServiceAuditStartV1::new(
        request_id(0x45)?,
        issued_at,
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(capability_id()?)])
            .map_err(|_| invalid())?,
        None,
    )
    .map_err(|_| invalid())?;
    CapabilityBootstrapIntentV1::new(
        capability_id()?,
        requested,
        BootstrapDigestCandidatesV1::new(vec![digest], digest).map_err(|_| invalid())?,
        issued_at,
        Timestamp::new(70, 0).map_err(|_| invalid())?,
        start,
    )
    .map_err(|_| invalid())
}

/// Creates at `path` a genuine fenced former primary of this build's recipe:
/// a source whose follower registered and attached its bootstrap hold, fenced
/// by the closed fence transaction (`PrimaryFenceTransactionPort`). Its one
/// retained chain holds that fence's receipt, of the chain's own lineage.
#[doc(hidden)]
pub fn fenced_former_primary_fixture(path: &Path) -> Result<(), StorageError> {
    let database = database_id()?;
    let mut store = crate::RedbStore::open(path)?;
    store.initialize_database(database)?;
    drop(store);
    let mut ports = validated_ports(crate::RedbStore::open(path)?)?;
    ports.bootstrap_capability(&bootstrap_intent(database)?)?;
    let source = history(&ports)?.lineage();
    let target = ReplicationFollowerAuditTargetV1::new(
        source.database_id(),
        source.history_incarnation(),
        source.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x46; 16]).ok_or_else(invalid)?,
    )
    .ok_or_else(invalid)?;
    let candidate = ReplicationAdministrationCandidateV1::new(
        ReplicationAdministrationRequestV1::register(
            request_id(0x47)?,
            target,
            FollowerHoldBudget::new(100).ok_or_else(invalid)?,
            None,
        ),
        principal()?,
    );
    let (awaiting, _) = ports
        .begin_replication_administration(candidate.clone())?
        .read_transaction_current()?;
    let ReplicationAdministrationResultV1::Applied(registration) =
        awaiting.commit(ReplicationAdministrationIntentV1::new(
            candidate,
            Timestamp::new(15, 0).map_err(|_| invalid())?,
        ))?
    else {
        return Err(invalid());
    };
    let bootstrap = Hold::new(
        target.hold_id(),
        HoldKind::Bootstrap,
        source,
        history(&ports)?.tail(),
    );
    let mut control = ports.replication_source_control();
    control.register(bootstrap).map_err(|_| invalid())?;
    control.attach_bootstrap(bootstrap).map_err(|_| invalid())?;
    drop(control);
    let candidate = PrimaryFenceCandidateV1::new(
        PrimaryFenceRequestV1::new(
            request_id(0x48)?,
            ReplicationFenceOperationId::from_bytes(uuid(0x49)).map_err(|_| invalid())?,
            target,
            registration.generation(),
        ),
        principal()?,
    );
    let (awaiting, _) = ports
        .begin_primary_fence_transaction(candidate.clone())?
        .read_transaction_current()?;
    let PrimaryFenceResultV1::Applied(_) = awaiting.commit(PrimaryFenceIntentV1::new(
        candidate,
        Timestamp::new(16, 0).map_err(|_| invalid())?,
    ))?
    else {
        return Err(invalid());
    };
    drop(ports);
    Ok(())
}

/// The cutover-pending promotion attempt of a follower of `history`'s
/// lineage, failing over from a fence of that lineage.
fn promotion_attempt(
    history: ChangelogHistoryStateV3,
    follower: riffdb_types::StoreInstanceId,
) -> Result<ReplicationPromotionReceiptV1, StorageError> {
    let lineage = history.lineage();
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x51; 16]).ok_or_else(invalid)?,
    )
    .ok_or_else(invalid)?;
    // The fence observes the follower's administration frontier and is the
    // next administration fact after it.
    let observed_administration = history
        .tail()
        .frontier()
        .administration()
        .unwrap_or(AdministrationSequence::first());
    let observed = ChangelogHistoryPointV3::new(
        history
            .tail()
            .sequence()
            .checked_next()
            .ok_or_else(invalid)?,
        [0x52; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(observed_administration),
        ),
    );
    let parts = (
        observed_administration.checked_next().ok_or_else(invalid)?,
        Timestamp::new(1234, 0).map_err(|_| invalid())?,
        ReplicationFenceOperationId::from_bytes(uuid(0x53)).map_err(|_| invalid())?,
        request_id(0x54)?,
        principal()?,
    );
    // Every store is catalog V3 (ADR-0399); a revision-1 fence is a frozen
    // vector only, never planted.
    if lineage.catalog_digest() != AuthoritativeStateCatalogV3.digest() {
        return Err(invalid());
    }
    let fence = StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        lineage,
        parts.0,
        parts.1,
        parts.2,
        parts.3,
        parts.4,
        None,
        target,
        history.anchor().sequence(),
        observed,
    )
    .map_err(|_| invalid())?;
    let fenced = ChangelogHistoryPointV3::new(
        observed.sequence().checked_next().ok_or_else(invalid)?,
        [0x55; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(fence.administration_sequence()),
        ),
    );
    let source = ChangelogHistoryStateV3::new(
        lineage,
        history.anchor(),
        fenced,
        history.minimum_resume(),
        history.minimum_resume_epoch(),
    )
    .map_err(|_| invalid())?;
    let request = ReplicationPromotionRequestV1::new(
        ReplicationPromotionOperationId::from_bytes(uuid(0x56)).map_err(|_| invalid())?,
        fence.operation_id(),
        target,
        fence.generation(),
    );
    let selection = ReplicationPromotionSelectionV1::new_at_next_epoch(
        request,
        ReplicationFollowerStateV3::attached(
            follower,
            lineage,
            history.tail(),
            Some(history.anchor()),
        )
        .map_err(|_| invalid())?,
        PrimaryFenceSourceEvidenceV1::new(fence, history.tail(), source).map_err(|_| invalid())?,
    )
    .map_err(|_| invalid())?;
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        request,
        request_id(0x57)?,
        principal()?,
        None,
        Timestamp::new(1234, 1).map_err(|_| invalid())?,
    );
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .map_err(|_| invalid())?;
    }
    attempt.record_selection(selection).map_err(|_| invalid())?;
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .map_err(|_| invalid())?;
    Ok(attempt)
}

/// The fixture identity of the bootstrapped follower store, `follower.redb`,
/// which its seal and its promotion selection both record.
fn follower_store_instance(
    database: riffdb_types::DatabaseId,
) -> Result<riffdb_types::StoreInstanceId, StorageError> {
    crate::store::fixture_store_instance_id(database, Path::new("follower.redb"))
}

/// Creates under `directory` a genuine source promoted by failover from a
/// follower bootstrapped off a fresh source of this build's recipe: the
/// physical promotion cutover stamps the next incarnation and epoch, and the
/// committed promotion is reconciled. Returns the promoted database's path.
/// Its retained chain is at the second epoch and holds no fence.
#[doc(hidden)]
pub fn promoted_source_fixture(directory: &Path) -> Result<PathBuf, StorageError> {
    let mut source = crate::RedbStore::open(directory.join("source.redb"))?;
    source.initialize_projection_source_fixture(database_id()?)?;
    let ports = crate::RedbOperationalPorts {
        shared: source.shared,
    };
    let held = ports
        .prepare_replication_bootstrap_v3(
            &directory.join("source-transfer"),
            ReplicationSourceHoldIdV1::new([0x51; 16]).ok_or_else(invalid)?,
        )
        .map_err(|_| invalid())?;
    let mut receiver =
        crate::RedbBootstrapStage::create(&directory.join("receiver-transfer"), held.manifest())?;
    for ordinal in 1..=held.manifest().page_count() {
        receiver.append(&held.read_page(ordinal)?.encode().map_err(|_| invalid())?)?;
    }
    let transfer = receiver.into_materialization_input()?;
    drop(held);
    drop(ports);
    let history = transfer.manifest().fence().history();
    let candidate = directory.join("candidate");
    let mut materializer = crate::RedbBootstrapMaterializer::create(&candidate, transfer)?;
    while materializer.copy_next_page()?.is_some() {}
    drop(
        materializer
            .finish(follower_store_instance(history.lineage().database_id())?)?
            .validate(inputs()?)?,
    );
    let path = candidate.join("follower.redb");
    promote_follower_fixture(
        &path,
        &directory.join("backups"),
        history,
        follower_store_instance(history.lineage().database_id())?,
        inputs()?,
    )?;
    Ok(path)
}

/// Promotes by failover, through the physical promotion cutover and its
/// reconciliation, the closed attached follower at `path` whose store
/// instance is `follower`, bootstrapped from a source at `history` that was
/// then fenced. The promoted store is closed again on return.
#[doc(hidden)]
pub fn promote_follower_fixture(
    path: &Path,
    backups: &Path,
    history: ChangelogHistoryStateV3,
    follower: riffdb_types::StoreInstanceId,
    inputs: riffdb_storage_api::StartupValidationInputs,
) -> Result<(), StorageError> {
    let mut owner = crate::RedbMaintenanceStorage::open_for_promotion_recovery(path, backups)?;
    let attempt = promotion_attempt(history, follower)?;
    let mut published = ReplicationPromotionReceiptV1::attempted(
        attempt.request(),
        attempt.request_id(),
        attempt.principal().clone(),
        attempt.approval_id().cloned(),
        attempt.timestamp(),
    );
    owner.persist_promotion_receipt(&published)?;
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        published
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .map_err(|_| invalid())?;
        owner.persist_promotion_receipt(&published)?;
    }
    published
        .record_selection(attempt.selection().ok_or_else(invalid)?.clone())
        .map_err(|_| invalid())?;
    owner.persist_promotion_receipt(&published)?;
    published
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .map_err(|_| invalid())?;
    owner.persist_promotion_receipt(&published)?;
    let record = StoredPromotionAdministrationV1::new(
        attempt,
        Timestamp::new(1234, 2).map_err(|_| invalid())?,
        ServiceIngressKindV1::Grpc,
    )
    .map_err(|_| invalid())?;
    owner.apply_promotion_cutover(&record)?;
    let store = owner.reconcile_committed_promotion(
        &record,
        inputs,
        Arc::new(AtomicBool::new(false)),
        crate::RedbCommitProfile::Standard,
        Arc::new(NoChangelogPublicationPort),
    )?;
    drop(store);
    drop(owner);
    Ok(())
}

/// Commits the chosen canonical fence receipt at the tail of the stopped,
/// valid store at `path`.
#[doc(hidden)]
pub fn plant_primary_fence_lineage_fixture(
    path: &Path,
    plant: PrimaryFenceLineagePlantFixture,
) -> Result<(), StorageError> {
    let database = Database::open(path).map_err(database_error)?;
    let history = {
        let read = database.begin_read().map_err(transaction_error)?;
        crate::changelog_v3_roots::validate_retained_history(&read)?.ok_or_else(invalid)?
    };
    let chain = history.lineage();
    let fenced = match plant {
        PrimaryFenceLineagePlantFixture::None => return Ok(()),
        PrimaryFenceLineagePlantFixture::SecondOwnLineageFence => chain,
        PrimaryFenceLineagePlantFixture::EarlierEpochFence => ChangelogLineageV3::new_with_catalog(
            chain.database_id(),
            chain.history_incarnation(),
            LeadershipEpochV1::new(chain.leadership_epoch().get() - 1).ok_or_else(invalid)?,
            chain.catalog_digest(),
        )
        .map_err(|_| invalid())?,
        PrimaryFenceLineagePlantFixture::EarlierIncarnationFence => {
            ChangelogLineageV3::new_with_catalog(
                chain.database_id(),
                chain
                    .history_incarnation()
                    .checked_sub(1)
                    .filter(|incarnation| *incarnation > 0)
                    .ok_or_else(invalid)?,
                chain.leadership_epoch(),
                chain.catalog_digest(),
            )
            .map_err(|_| invalid())?
        }
    };
    let tail = history.tail();
    let target = ReplicationFollowerAuditTargetV1::new(
        fenced.database_id(),
        fenced.history_incarnation(),
        fenced.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x61; 16]).ok_or_else(invalid)?,
    )
    .ok_or_else(invalid)?;
    let parts = (
        tail.frontier()
            .administration()
            .ok_or_else(invalid)?
            .checked_next()
            .ok_or_else(invalid)?,
        Timestamp::new(1234, 0).map_err(|_| invalid())?,
        ReplicationFenceOperationId::from_bytes(uuid(0x62)).map_err(|_| invalid())?,
        request_id(0x63)?,
        principal()?,
        history.anchor().sequence(),
    );
    // Observed at the chain's tail, so its canonical receipt extends the chain.
    if chain.catalog_digest() != AuthoritativeStateCatalogV3.digest() {
        return Err(invalid());
    }
    let record = StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        fenced, parts.0, parts.1, parts.2, parts.3, parts.4, None, target, parts.5, tail,
    )
    .map_err(|_| invalid())?;
    let canonical = crate::primary_fence_write::canonical_receipt(&record)?;
    let receipt = if canonical.binding().history_incarnation == chain.history_incarnation() {
        canonical
    } else {
        AuthoritativeTransactionV3::new_for_catalog(
            AuthoritativeTransactionBindingV3 {
                history_incarnation: chain.history_incarnation(),
                ..canonical.binding()
            },
            canonical.attribution(),
            canonical.mutations().to_vec(),
            chain.catalog_digest(),
        )
        .map_err(|_| invalid())?
    };
    commit_receipt(&database, history, &receipt, false)?;
    Ok(())
}
