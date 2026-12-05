//! Test fixtures only: a Fresh V3 store holding prunable application
//! history, for process tests of offline retention.
//!
//! The rows are the startup tests' planted history (one single-entity commit
//! per sequence, with its catalog activation, entity chain heads, outcome and
//! provenance), planted on a store created by the production Fresh V3 recipe
//! in one direct receipted transaction, so the retained V3 history covers
//! them exactly as it covers ordinary writes and an offline prune can delete
//! them under tombstones.

use std::num::NonZeroU64;
use std::path::Path;

use riffdb_storage_api::{
    ActiveCatalogPointerV1, AdministrationSequenceAllocator, AffectedEntityV1,
    ApplicationSequenceAllocator, AuditPrincipalV1, ChangelogAttributionV3,
    CommittedEntityReferenceV2, DeclaredOutcome, DurabilityMode, DurableKeySchemaBindingV1,
    EntityChainHeadV1, EntityChainStateV1, EntityTarget, ExecutablePlanRef, IdempotencyIdentity,
    IdempotencyKeyDigest, ReadDependencies, ReadDependency, StorageError, StorageErrorKind,
    StoredAdministrationAuditRecordV1, StoredAdmittedProvenanceClaimsV1,
    StoredCatalogAdministrationV1, StoredCommitRecordV1, StoredContractBundleV1,
    StoredEntityRecordV1, StoredOutcomeV1, StoredProvenanceRecordV1, StoredReadDependenciesV1,
    derive_entity_record_hash_v1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, AdmittedActorContext, AggregateTypeId,
    CanonicalInputHash, CanonicalRecord, CanonicalValue, CapabilityId, CommandId, CommitSequence,
    ContractLineage, ContractVersion, DatabaseId, DigestKeyId, EntityKeyBuilder,
    EntityTransitionHash, EntityTypeId, EntityVersion, Environment, FieldId, LogicalTime,
    OutcomeId, PartitionKeyBuilder, PlanHash, ProvenanceId, RequestId, TenantScope, Timestamp,
    hash_contract_bundle, hash_partition_key,
};

use crate::changelog_v3_write::CapturedImmediateWrite;
use crate::codec;
use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::keys;
use crate::layout::{
    AUDIT, CATALOG_ACTIVE, CATALOG_ACTIVE_KEY, COMMITS, CONTRACT_BUNDLES, ENTITIES,
    ENTITY_CHAIN_HEADS, IDEMPOTENCY, META, META_ADMINISTRATION_SEQUENCE, META_APPLICATION_SEQUENCE,
    PROVENANCE,
};

/// Creates a Fresh V3 store at `path` for `database_id` holding `commits`
/// (1 to 250) committed single-entity commands at sequences 1 to `commits`,
/// all covered by its retained V3 history, and closes it. The store has had
/// no validated open.
#[doc(hidden)]
pub fn prunable_history_store_fixture(
    path: &Path,
    database_id: DatabaseId,
    commits: u64,
) -> Result<(), StorageError> {
    if !(1..=250).contains(&commits) {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    let mut store = crate::RedbStore::open(path)?;
    // The production Fresh V3 recipe (ADR-0399 decision 2).
    match store.initialize_database(database_id)? {
        riffdb_storage_api::DatabaseInitializationResult::Installed(_) => {}
        riffdb_storage_api::DatabaseInitializationResult::ConcurrentWinner(_) => {
            return Err(invalid());
        }
    }
    let bundle = StoredContractBundleV1::new(
        ContractLineage::new("checkpoint-history").fx()?,
        ContractVersion::new(1).fx()?,
        hash_contract_bundle(b"checkpoint-history-bundle"),
        b"checkpoint-history-bundle".to_vec(),
    )
    .fx()?;
    let plan = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        CommandId::first(),
        PlanHash::from_bytes([0x4b; 32]),
    );
    let mut entities = Vec::new();
    let mut records = Vec::new();
    for sequence in 1..=commits {
        let entity = history_entity(sequence, &bundle)?;
        let sequence = CommitSequence::new(sequence).fx()?;
        records.push(history_commit(sequence, plan.clone(), &entity)?);
        entities.push(entity);
    }
    // The ordinary attributed write path: its commit appends the receipt
    // that covers the rows in the retained V3 history.
    let ports = crate::RedbDormantPorts {
        shared: std::sync::Arc::clone(&store.shared),
    }
    .into_operational_after_catalog_validation()?;
    drop(store);
    let access = ports
        .begin_attributed_write(ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup)?;
    stage(
        access.transaction()?,
        database_id,
        &bundle,
        &entities,
        &records,
    )?;
    access.commit()
}

fn invalid() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

/// A fixture value that could not be built is an invariant violation of the
/// fixture, never a panic.
trait Fixture<T> {
    fn fx(self) -> Result<T, StorageError>;
}
impl<T, E> Fixture<T> for Result<T, E> {
    fn fx(self) -> Result<T, StorageError> {
        self.map_err(|_| invalid())
    }
}
impl<T> Fixture<T> for Option<T> {
    fn fx(self) -> Result<T, StorageError> {
        self.ok_or_else(invalid)
    }
}

fn put(
    write: &CapturedImmediateWrite,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    key: &[u8],
    value: &[u8],
) -> Result<(), StorageError> {
    write
        .open_table(table)
        .map_err(table_error)?
        .insert(key, value)
        .map_err(precommit_storage_error)?;
    Ok(())
}

fn put_meta(write: &CapturedImmediateWrite, key: &str, value: &[u8]) -> Result<(), StorageError> {
    write
        .open_table(META)
        .map_err(table_error)?
        .insert(key, value)
        .map_err(precommit_storage_error)?;
    Ok(())
}

fn uuid_bytes(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = 0x70 | (seed & 0x0f);
    bytes[8] = 0x80 | (seed & 0x3f);
    bytes
}

fn history_entity(
    seed: u64,
    bundle: &StoredContractBundleV1,
) -> Result<StoredEntityRecordV1, StorageError> {
    let entity_type = EntityTypeId::new(7).fx()?;
    let mut key = EntityKeyBuilder::new(entity_type);
    key.push_u64(seed).fx()?;
    let target = EntityTarget::new(entity_type, key.finish().fx()?).fx()?;
    let binding = DurableKeySchemaBindingV1::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
    );
    let record = CanonicalRecord::new(vec![(
        FieldId::new(1).fx()?,
        CanonicalValue::bytes(b"history".to_vec()).fx()?,
    )])
    .fx()?;
    StoredEntityRecordV1::new(
        target,
        EntityVersion::first(),
        bundle.contract_version(),
        binding,
        record,
    )
    .fx()
}

fn history_commit(
    sequence: CommitSequence,
    plan: ExecutablePlanRef,
    image: &StoredEntityRecordV1,
) -> Result<StoredCommitRecordV1, StorageError> {
    let sequence_byte = u8::try_from(sequence.get()).fx()?;
    let actor = AdmittedActorContext::new(
        ActorId::new("history-actor").fx()?,
        ActorKind::Human,
        TenantScope::Global,
        None,
    );
    let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
    partition.push_u64(1).fx()?;
    let partition_hash = hash_partition_key(partition.finish().fx()?.as_bytes());
    let observations = vec![ReadDependency::EntityObservation {
        target: image.target().clone(),
        expected: CommittedEntityReferenceV2::expected_from_version(image.entity_version()),
    }];
    let read_dependencies =
        StoredReadDependenciesV1::from_live(&ReadDependencies::new(observations).fx()?).fx()?;
    StoredCommitRecordV1::new(
        sequence,
        RequestId::from_bytes(uuid_bytes(sequence_byte.wrapping_add(0x20))).fx()?,
        plan,
        CanonicalInputHash::from_bytes([sequence_byte; 32]),
        actor,
        LogicalTime::new(Timestamp::new(i64::from(sequence_byte), 0).fx()?),
        partition_hash,
        Vec::new(),
        read_dependencies,
        vec![CommittedEntityReferenceV2::from_post_image(image).fx()?],
        Vec::new(),
        DeclaredOutcome::new(OutcomeId::first(), CanonicalRecord::new(Vec::new()).fx()?).fx()?,
        ProvenanceId::from_bytes(uuid_bytes(sequence_byte.wrapping_add(0x40))).fx()?,
        Vec::new(),
        DurabilityMode::Sync,
    )
    .fx()
}

fn genesis_head(
    entity: &StoredEntityRecordV1,
    sequence: CommitSequence,
    ordinal: u64,
) -> Result<EntityChainHeadV1, StorageError> {
    let mut transition_hash = [0_u8; 32];
    transition_hash[..8].copy_from_slice(&sequence.get().to_be_bytes());
    transition_hash[8..16].copy_from_slice(&ordinal.to_be_bytes());
    EntityChainHeadV1::from_stored_parts(
        entity.target().clone(),
        1,
        EntityChainStateV1::Live {
            version: entity.entity_version(),
            value_hash: derive_entity_record_hash_v1(entity).fx()?,
        },
        sequence,
        EntityTransitionHash::from_bytes(transition_hash),
    )
    .fx()
}

fn stage(
    write: &CapturedImmediateWrite,
    id: DatabaseId,
    bundle: &StoredContractBundleV1,
    entities: &[StoredEntityRecordV1],
    commits: &[StoredCommitRecordV1],
) -> Result<(), StorageError> {
    // The FreshV3 catalog origin holds administration sequence 1.
    let activation_sequence = AdministrationSequence::new(2).fx()?;
    let key = keys::encode_contract_bundle_key(bundle.lineage(), bundle.contract_version()).fx()?;
    put(
        write,
        CONTRACT_BUNDLES,
        key.as_slice(),
        codec::encode_contract_bundle_v1(bundle)?.as_bytes(),
    )?;
    let pointer = ActiveCatalogPointerV1::from_bundle(bundle);
    let activation = StoredCatalogAdministrationV1::from_stored_parts(
        activation_sequence,
        RequestId::from_bytes(uuid_bytes(0xe1)).fx()?,
        Timestamp::new(1, 0).fx()?,
        AuditPrincipalV1::new(
            ActorId::new("operator").fx()?,
            ActorKind::Human,
            CapabilityId::from_bytes(uuid_bytes(0xe2)).fx()?,
            NonZeroU64::MIN,
        ),
        None,
        pointer.clone(),
        None,
    );
    put(
        write,
        CATALOG_ACTIVE,
        CATALOG_ACTIVE_KEY.as_slice(),
        codec::encode_active_catalog_pointer_v1(&pointer)?.as_bytes(),
    )?;
    put(
        write,
        AUDIT,
        keys::encode_audit_key(activation_sequence).as_slice(),
        codec::encode_administration_audit_record_v1(&StoredAdministrationAuditRecordV1::Catalog(
            activation,
        ))?
        .as_bytes(),
    )?;
    for ((ordinal, entity), commit) in (0_u64..).zip(entities).zip(commits) {
        put(
            write,
            ENTITIES,
            entity.target().key().as_bytes(),
            codec::encode_entity_record_v1(entity)?.as_bytes(),
        )?;
        let head = genesis_head(entity, commit.commit_sequence(), ordinal)?;
        put(
            write,
            ENTITY_CHAIN_HEADS,
            entity.target().key().as_bytes(),
            riffdb_storage_api::encode_entity_chain_head_v1(&head)
                .fx()?
                .as_bytes(),
        )?;
        put(
            write,
            COMMITS,
            keys::encode_application_sequence_key(commit.commit_sequence()).as_slice(),
            codec::encode_commit_record_v1(commit)?.as_bytes(),
        )?;
        let mut seed = [0x31_u8; 32];
        seed[0] = u8::try_from(ordinal + 1).fx()?;
        let identity = IdempotencyIdentity::new(
            id,
            Environment::new("test").fx()?,
            TenantScope::Global,
            commit.actor().principal_id().clone(),
            commit.plan().contract_lineage().clone(),
            commit.plan().command_id(),
            IdempotencyKeyDigest::from_hmac_bytes(DigestKeyId::new(1).fx()?, seed),
        );
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_u64(1).fx()?;
        let outcome = StoredOutcomeV1::new(
            identity.clone(),
            commit.commit_sequence(),
            commit.admission_request_id(),
            commit.plan().clone(),
            commit.canonical_input_hash(),
            commit.actor().clone(),
            commit.logical_time(),
            partition.finish().fx()?,
            commit.partition_hash(),
            commit.conflict_hashes().to_vec(),
            commit.declared_outcome().clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
            commit.provenance_id(),
            commit.durability_mode(),
        )
        .fx()?;
        let affected = commit
            .entity_references()
            .iter()
            .map(|reference| {
                AffectedEntityV1::from_stored_parts(
                    reference.target().clone(),
                    reference.entity_version(),
                )
            })
            .collect();
        let provenance = StoredProvenanceRecordV1::new(
            commit.provenance_id(),
            commit.commit_sequence(),
            identity,
            commit.admission_request_id(),
            commit.plan().clone(),
            commit.canonical_input_hash(),
            commit.actor().clone(),
            commit.logical_time(),
            commit.partition_hash(),
            commit.conflict_hashes().to_vec(),
            commit.declared_outcome().outcome_id(),
            affected,
            commit.outbox_event_ids().to_vec(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .fx()?;
        put(
            write,
            IDEMPOTENCY,
            outcome.identity().storage_key().fx()?.as_bytes(),
            codec::encode_stored_outcome_v1(&outcome)?.as_bytes(),
        )?;
        put(
            write,
            PROVENANCE,
            keys::encode_provenance_key(commit.provenance_id()).as_slice(),
            codec::encode_provenance_record_v1(&provenance)?.as_bytes(),
        )?;
    }
    if let Some(next) = commits
        .last()
        .and_then(|last| last.commit_sequence().checked_next())
    {
        put_meta(
            write,
            META_APPLICATION_SEQUENCE,
            codec::encode_application_sequence_allocator_v1(ApplicationSequenceAllocator::Next(
                next,
            ))?
            .as_bytes(),
        )?;
    }
    let next = activation_sequence.checked_next().fx()?;
    put_meta(
        write,
        META_ADMINISTRATION_SEQUENCE,
        codec::encode_administration_sequence_allocator_v1(AdministrationSequenceAllocator::Next(
            next,
        ))?
        .as_bytes(),
    )
}
