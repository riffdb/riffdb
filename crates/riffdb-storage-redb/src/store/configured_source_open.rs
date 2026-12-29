//! One unchanged current-format open path, with optional closed startup funding.
use super::*;

pub(crate) fn open_configured_current(
    path: &Path,
    profile: RedbCommitProfile,
    source_domain: crate::source_working_domain::SourceWorkingDomain,
) -> Result<RedbStore, StorageError> {
    open_with_repair_policy_and_extent_profile(
        path,
        profile,
        crate::journal::JournalExtentProfile::Standard,
        None,
        default_changelog_port(),
        None,
        engine_open::EngineRepairPolicy::Recover,
        Some(source_domain),
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn open_with_repair_policy_and_extent_profile(
    path: &Path,
    application_commit_profile: RedbCommitProfile,
    extent_profile: crate::journal::JournalExtentProfile,
    test_controller: Option<RedbTestController>,
    changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    media: Option<RedbStorageMedia>,
    repair_policy: engine_open::EngineRepairPolicy,
    source_domain: Option<crate::source_working_domain::SourceWorkingDomain>,
) -> Result<RedbStore, StorageError> {
    open_with_repair_policy_and_profiles(
        path,
        application_commit_profile,
        extent_profile,
        crate::RedbCacheProfile::Standard,
        test_controller,
        changelog_port,
        media,
        repair_policy,
        source_domain,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn open_with_repair_policy_and_profiles(
    path: &Path,
    application_commit_profile: RedbCommitProfile,
    extent_profile: crate::journal::JournalExtentProfile,
    cache_profile: crate::RedbCacheProfile,
    test_controller: Option<RedbTestController>,
    changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    media: Option<RedbStorageMedia>,
    repair_policy: engine_open::EngineRepairPolicy,
    source_domain: Option<crate::source_working_domain::SourceWorkingDomain>,
) -> Result<RedbStore, StorageError> {
    let path = path.to_path_buf();
    let (engine_backend, journal_media) = match media {
        Some(media) => (Some(media.engine), media.journal),
        None => (None, Arc::new(RealJournalMedia) as Arc<dyn JournalMedia>),
    };
    // ADR-0399 decision 2: only no store or the exact release pair passes;
    // no marker is advanced at open.
    let format_preflight = preflight_durable_format_path_with_media(journal_media.as_ref(), &path)
        .map_err(format_preflight_storage_error)?;
    if !matches!(
        format_preflight,
        RedbDurableFormatPreflight::InitializeCurrent | RedbDurableFormatPreflight::OpenCurrent
    ) {
        return Err(StorageError::incompatible_format(
            riffdb_storage_api::FormatRemedy::CreateNewDatabase,
            riffdb_storage_api::FormatRefusalCause::EarlierRelease,
        ));
    }
    RedbStore::open_after_format_preflight_with_source_domain_and_profiles(
        OpenMode::Source,
        &path,
        application_commit_profile,
        extent_profile,
        cache_profile,
        test_controller,
        changelog_port,
        (format_preflight == RedbDurableFormatPreflight::InitializeCurrent)
            .then_some(format_preflight),
        engine_backend,
        journal_media,
        repair_policy,
        source_domain,
    )
}

#[cfg(test)]
impl RedbStore {}

pub(crate) fn read_identity_from_read_transaction(
    transaction: &redb::ReadTransaction,
) -> Result<DatabaseId, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    validate_and_read_identity(&table)
}

pub(super) fn read_identity_from_read_transaction_for_recovery(
    transaction: &redb::ReadTransaction,
) -> Result<DatabaseId, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    validate_and_read_identity_with_admission(&table, IdentityRegistryAdmissionV1::SourceRecovery)
}

pub(super) fn read_identity_from_write_transaction(
    transaction: &redb::WriteTransaction,
) -> Result<DatabaseId, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    validate_and_read_identity_with_admission(&table, IdentityRegistryAdmissionV1::SourceRecovery)
}

/// No arbitrary registry digest or caller-defined admission can enter here.
enum IdentityRegistryAdmissionV1<'owner> {
    Current(std::marker::PhantomData<&'owner ()>),
    SourceRecovery,
}
impl IdentityRegistryAdmissionV1<'_> {
    fn accepts(&self, observed: &SchemaHash) -> bool {
        match self {
            // Before 1.0 an earlier release's registry is refused (`ADR-0399`).
            Self::Current(_) | Self::SourceRecovery => {
                observed == &riffdb_storage_api::proto_codec::current_record_registry_digest()
                    || observed == &crate::changelog_v3_activation::PRE_V3_REGISTRY
            }
        }
    }
}

fn validate_and_read_identity<T>(table: &T) -> Result<DatabaseId, StorageError>
where
    T: ReadableTable<&'static str, &'static [u8]>,
{
    validate_and_read_identity_with_admission(
        table,
        IdentityRegistryAdmissionV1::Current(std::marker::PhantomData),
    )
}

fn validate_and_read_identity_with_admission<T>(
    table: &T,
    admission: IdentityRegistryAdmissionV1<'_>,
) -> Result<DatabaseId, StorageError>
where
    T: ReadableTable<&'static str, &'static [u8]>,
{
    let mut seen = BTreeSet::new();
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        let key = key.value();
        if !META_KEYS.contains(&key) {
            if crate::changelog_v3_roots::validate_metadata_entry(key, value.value())? {
                continue;
            }
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        if !seen.insert(key.to_owned()) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        match key {
            META_FORMAT_VERSION => {
                decode_storage_format_version_v1(value.value())
                    .map_err(crate::error::codec_error)?;
            }
            META_DATABASE_ID => {
                decode_database_identity_v1(value.value()).map_err(crate::error::codec_error)?;
            }
            META_APPLICATION_SEQUENCE => {
                decode_application_sequence_allocator_v1(value.value())
                    .map_err(crate::error::codec_error)?;
            }
            META_ADMINISTRATION_SEQUENCE => {
                decode_administration_sequence_allocator_v1(value.value())
                    .map_err(crate::error::codec_error)?;
            }
            META_CAPABILITY_BOOTSTRAP => {
                riffdb_storage_api::proto_codec::decode_capability_bootstrap_marker_v1(
                    value.value(),
                )
                .map_err(crate::error::codec_error)?;
            }
            META_RECORD_REGISTRY => {
                let observed = decode_record_registry_digest(value.value())
                    .map_err(crate::error::codec_error)?;
                // The marker pair matched this release and no release writes
                // another registry under it: a mismatch is corruption (`AFC-003`
                // leaves another release's typed refusal to the marker preflight).
                if !admission.accepts(observed.value()) {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            }
            META_HISTORY_INCARNATION => {
                decode_history_incarnation_v1(value.value()).map_err(crate::error::codec_error)?;
            }
            META_INDEX_EPOCH_ROWS_REPAIRED => {
                if value.value() != [1u8].as_slice() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            }
            META_VALIDATED_PREFIX_CHECKPOINT => {
                // Optional proof-carrying checkpoint. Decode failures are NOT open
                // errors: startup ignores an invalid checkpoint and runs full
                // validation (fail-closed = full validation, never blocks open).
                let _ = riffdb_storage_api::proto_codec::decode_validated_prefix_checkpoint_v2(
                    value.value(),
                );
            }
            META_RETENTION_WATERMARK => {
                // Optional; invalid payloads re-validated fail-closed at startup.
                let _ =
                    riffdb_storage_api::proto_codec::decode_retention_watermark_v1(value.value());
            }
            META_RETENTION_HOLDS => {
                let _ = riffdb_storage_api::proto_codec::decode_retention_holds_v1(value.value());
            }
            META_CHANGELOG_V2_ROTATION_RECEIPT => {
                riffdb_storage_api::decode_changelog_v2_rotation_receipt_v1(value.value())
                    .map_err(crate::error::codec_error)?;
            }
            META_CLEAN_CLOSE_LIFECYCLE => {
                // Invalid lifecycle evidence falls back to complete startup;
                // identity reads must not turn it into an open refusal.
                let _ = crate::clean_close::CleanCloseLifecycle::decode(value.value());
            }
            _ => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
    }

    for required in [
        META_FORMAT_VERSION,
        META_DATABASE_ID,
        META_APPLICATION_SEQUENCE,
        META_ADMINISTRATION_SEQUENCE,
        META_RECORD_REGISTRY,
    ] {
        if !seen.contains(required) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    if seen.len() > META_KEYS.len() {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }

    let identity = table
        .get(META_DATABASE_ID)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    Ok(*decode_database_identity_v1(identity.value())
        .map_err(crate::error::codec_error)?
        .value())
}

#[cfg(test)]
mod paired_derived_tests {
    use super::*;
    use crate::source_execution_domain::{
        ConfiguredSourceExecutionDomainV1, SourceExecutionBootstrapV1,
    };
    use riffdb_types::exact_provider_budget_v1::PROJECTION_SOURCE_WORKING_MEMORY_BYTES;

    fn open(path: &Path, domain: &ConfiguredSourceExecutionDomainV1) -> RedbStore {
        let source_domain =
            crate::source_working_domain::SourceWorkingDomain::from_configured(domain).unwrap();
        open_configured_current(path, RedbCommitProfile::Standard, source_domain).unwrap()
    }

    // req: STO-020, STO-032, PRJ-004
    #[test]
    fn configured_primary_empty_and_derived_owners_share_ledger_through_reopen_and_final_alias() {
        let directory = crate::test_path::ScopedDirectory::new("paired-derived-ledger");
        let path = directory.join("db.redb");
        let bootstrap = SourceExecutionBootstrapV1::try_new().unwrap();
        let budget = bootstrap.numerical_budget().clone();
        let domain = bootstrap.into_configured();
        let baseline = budget.observation().unwrap().reserved_bytes;
        let mut store = open(&path, &domain);
        store
            .initialize_database(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1, [51; 10]).unwrap(),
            )
            .unwrap();
        let ports = store.into_contract_migration_ports().unwrap();
        let empty_read = ports.begin_derived_read().unwrap();
        assert!(
            !derived_store_path(&path).exists(),
            "an absent ordinary read creates no sibling"
        );
        let empty = ports.shared.empty_derived.get().unwrap();
        assert!(empty.source_working_budget().shares_owner_with(&budget));
        let worker = budget.try_acquire_worker().unwrap();
        assert!(empty.source_working_budget().try_acquire_worker().is_err());
        drop(worker);
        ports.shared.derived_database().unwrap();
        let (read, owner) = ports.shared.captured_derived_read().unwrap();
        let derived_read = ports.begin_derived_read().unwrap();
        assert!(owner.source_working_budget().shares_owner_with(&budget));
        let free = {
            let observation = budget.observation().unwrap();
            PROJECTION_SOURCE_WORKING_MEMORY_BYTES
                - observation.fixed_owner_bytes
                - observation.owned_bytes
                - observation.reserved_bytes
        };
        let pressure = owner.source_working_budget().reserve(free).unwrap();
        assert!(budget.reserve(1).is_err());
        drop(pressure);
        drop(ports);
        assert!(budget.observation().unwrap().reserved_bytes > baseline);
        assert!(matches!(
            redb::ReadOnlyDatabase::open(derived_store_path(&path)),
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
        ));
        drop(read);
        assert!(
            budget.observation().unwrap().reserved_bytes > baseline,
            "the final closed engine alias still owns its original domain control"
        );
        drop(owner);
        // Both actual wrappers outlive every ports/shared owner. Each opens
        // its real namespace/table through the fixed bounded semantic method.
        let limit = riffdb_storage_api::ProjectionRecoveryPageLimit::new(
            std::num::NonZeroU16::new(1).unwrap(),
        )
        .unwrap();
        assert!(
            matches!(empty_read.scan_projection_controls(None, limit).unwrap(),
            riffdb_storage_api::ProjectionControlScanV1::ExactEnd { controls } if controls.is_empty())
        );
        assert!(
            matches!(derived_read.scan_projection_controls(None, limit).unwrap(),
            riffdb_storage_api::ProjectionControlScanV1::ExactEnd { controls } if controls.is_empty())
        );
        assert!(budget.observation().unwrap().reserved_bytes > baseline);
        assert!(matches!(
            redb::ReadOnlyDatabase::open(derived_store_path(&path)),
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
        ));
        drop(derived_read);
        drop(redb::ReadOnlyDatabase::open(derived_store_path(&path)).unwrap());
        assert!(
            budget.observation().unwrap().reserved_bytes > baseline,
            "the surviving empty read independently retains its paired Source domain"
        );
        drop(empty_read);
        assert_eq!(budget.observation().unwrap().reserved_bytes, baseline);
        let reopened = open(&path, &domain);
        let (read, owner) = reopened.shared.captured_derived_read().unwrap();
        assert!(owner.source_working_budget().shares_owner_with(&budget));
        drop(read);
        drop(owner);
        drop(reopened);
        assert_eq!(budget.observation().unwrap().reserved_bytes, baseline);
        drop(domain);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: STO-020, STO-032, PRJ-004
    #[test]
    fn ordinary_derived_native_open_failure_releases_construction_exclusion_for_same_owner_retry() {
        let directory = crate::test_path::ScopedDirectory::new("paired-derived-error");
        let path = directory.join("db.redb");
        let bootstrap = SourceExecutionBootstrapV1::try_new().unwrap();
        let domain = bootstrap.into_configured();
        let budget = domain.budget().clone();
        let store = open(&path, &domain);
        let sidecar = derived_store_path(&path);
        std::fs::create_dir(&sidecar).unwrap();
        let before = budget.observation().unwrap();
        assert_eq!(
            store.shared.derived_database().err().unwrap().kind(),
            StorageErrorKind::Unavailable
        );
        assert!(store.shared.derived.get().is_none());
        assert_eq!(
            budget.observation().unwrap().reserved_bytes,
            before.reserved_bytes
        );
        assert!(budget.try_acquire_worker().is_ok());
        assert!(domain.require_idle().is_ok());
        std::fs::remove_dir(&sidecar).unwrap();
        store.shared.derived_database().unwrap();
        assert!(
            store
                .shared
                .derived
                .get()
                .unwrap()
                .source_working_budget()
                .shares_owner_with(&budget)
        );
        drop(store);
        drop(domain);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }
}
