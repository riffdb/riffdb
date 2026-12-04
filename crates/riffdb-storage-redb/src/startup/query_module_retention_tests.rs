//! Cold module metadata reads over genuine command history and online pruning.
use super::*;
use crate::RedbOperationalPorts;
use riffdb_storage_api::{
    AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
    AuthoritativePointReader, CatalogActivationResult, CatalogRepository, OwnedSnapshotReader,
    QueryModuleActivationIntentV1, QueryModuleActivationResult, QueryModuleActiveExpectationV1,
    QueryModuleAdministrationRepository, QueryModuleRepository, StorageScanLimit,
    StoredQueryModuleV1,
};

const SUCCESSOR: &str = r#"
contract StorageRecovery version 2 {
  entity Row {
    key (id: u64)
    field value: u64
    index ByValue(value)
  }
  event RowCreated {
    partition_by (id)
    policy_anchor current Row(id: id)
    id: u64
    value: u64
  }
  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }
  row policy RowAccess on Row {
    allow read when true
  }
  command CreateRow {
    input idempotency_key: string<128>
    input id: u64
    input value: u64
    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }
    set row.value = value
    emit RowCreated { id: id, value: value }
    return RowCreatedOutcome { row: row }
  }
}
"#;

fn successor_fixture() -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    StoredContractBundleV1,
) {
    let (scope, mut ports) = super::native_source_admission::fixture();
    super::native_source_admission::complete_first_event(&mut ports);
    let current = ports.read_active_catalog().unwrap().unwrap();
    let contract = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_source(SUCCESSOR).expect("compile the additive version-two contract"),
    )
    .unwrap()
    .to_stored()
    .unwrap();
    assert_eq!(contract.lineage(), current.lineage());
    assert_eq!(current.contract_version().get(), 1);
    assert!(matches!(
        ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                Some(current.contract_version()),
                contract.clone(),
                request_id(0xb1),
                audit_principal(0xb2),
                Timestamp::new(1_700_000_001, 0).unwrap(),
                None,
            ))
            .unwrap(),
        CatalogActivationResult::Activated { .. }
    ));
    (scope, ports, contract)
}

fn all_audits(ports: &RedbOperationalPorts) -> Vec<StoredAdministrationAuditRecordV1> {
    let AdministrationAuditScan::ExactEnd { records } = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(64).unwrap(),
        ))
        .unwrap()
    else {
        panic!("the two-command fixture must have a bounded complete audit stream");
    };
    records
        .into_iter()
        .map(|record| record.value().clone())
        .collect()
}

struct PrunedSnapshotFixture {
    pinned: crate::RedbOwnedSnapshot,
    current: crate::RedbOwnedSnapshot,
    contract: StoredContractBundleV1,
    outcome: StoredOutcomeV1,
    provenance: StoredProvenanceRecordV1,
    // Source custody outlives every snapshot and its retained engine.
    _scope: crate::test_path::ScopedDirectory,
}

fn pruned_snapshot_fixture() -> PrunedSnapshotFixture {
    let (scope, ports, contract) = successor_fixture();
    // Materialize the actual rebuildable sidecar so lifetime tests exercise
    // both real engines, rather than the process-owned empty derived reader.
    ports.begin_derived_write().unwrap().abort().unwrap();
    let pinned = ports.open_owned_snapshot().unwrap();
    assert_eq!(
        pinned
            .read_active_query_module(
                contract.lineage(),
                contract.contract_version(),
                contract.bundle_hash(),
            )
            .unwrap(),
        None,
        "cold absence is valid before the concurrent maintenance publication"
    );
    let before = all_audits(&ports);
    let access = ports.begin_composite_read().unwrap();
    let command = crate::command_authority::command_member_at_access(
        &access,
        CommitSequence::new(1).unwrap(),
    )
    .unwrap()
    .expect("the genuine fixture contains command one");
    let expected_outcome = command.base().outcome().clone();
    let expected_provenance = command.base().provenance().clone();
    assert_eq!(
        pinned
            .read_stored_outcome(expected_outcome.identity())
            .unwrap(),
        Some(expected_outcome.clone())
    );
    assert_eq!(
        pinned
            .read_provenance(expected_provenance.provenance_id())
            .unwrap(),
        Some(expected_provenance.clone())
    );
    let started = command.base().started_audit().clone();
    let terminal = command.base().terminal_audit().clone();
    drop(command);
    drop(access);
    let audit_key = keys::encode_audit_key(started.administration_sequence());
    assert!(
        pinned
            .complete_logical_access_for_test()
            .read_value(crate::journal::JournalTable::Audit, &audit_key)
            .unwrap()
            .is_none(),
        "current command service audits are owned by their command segment"
    );
    // The accepted owned read holds its immutable pin before the real writer
    // publishes retention. This explicit order needs no sleeps or private
    // mutation/index lock, and does not manufacture a missing audit row.
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::MIN)
            .unwrap(),
        crate::OnlineRetentionStep::Advanced {
            through: 1,
            sequences: 1
        }
    ));
    let current = ports.begin_composite_read().unwrap();
    for audit in [&started, &terminal] {
        let key = keys::encode_audit_key(audit.administration_sequence());
        assert!(
            current
                .read_value(crate::journal::JournalTable::Audit, &key)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            crate::administration::read_administration_record_access(
                &ports,
                &current,
                audit.administration_sequence(),
            )
            .unwrap(),
            StoredAdministrationAuditRecordV1::Service(audit.clone()),
            "retention preserves the complete original audit, rather than creating a hole"
        );
        assert!(
            ports
                .indexed_command_audit(audit.administration_sequence())
                .unwrap()
                .is_none(),
            "the current command-derived locator retires with the pruned segment"
        );
    }
    for audit in before {
        assert_eq!(
            crate::administration::read_administration_record_access(
                &ports,
                &current,
                audit.administration_sequence(),
            )
            .unwrap(),
            audit,
            "every historical administration record survives the genuine prune"
        );
    }
    PrunedSnapshotFixture {
        _scope: scope,
        pinned,
        current: ports.open_owned_snapshot().unwrap(),
        contract,
        outcome: expected_outcome,
        provenance: expected_provenance,
    }
}

// req: TXN-042, STO-032, QRY-003
#[test]
fn cold_query_module_absence_survives_online_retention_after_read_pin() {
    let fixture = pruned_snapshot_fixture();
    for snapshot in [&fixture.pinned, &fixture.current] {
        assert_eq!(
            snapshot
                .read_active_query_module(
                    fixture.contract.lineage(),
                    fixture.contract.contract_version(),
                    fixture.contract.bundle_hash(),
                )
                .unwrap(),
            None,
            "both immutable views preserve legitimate version-two module absence"
        );
    }
}

// req: OUT-001, TXN-042, STO-032
#[test]
fn owned_snapshot_outcome_survives_retention_of_original_command() {
    let fixture = pruned_snapshot_fixture();
    for snapshot in [&fixture.pinned, &fixture.current] {
        assert_eq!(
            snapshot
                .read_stored_outcome(fixture.outcome.identity())
                .unwrap(),
            Some(fixture.outcome.clone()),
            "old and current pins retain the original persisted outcome"
        );
    }
}

// req: TXN-042, STO-032
#[test]
fn owned_snapshot_provenance_survives_retention_of_original_command() {
    let fixture = pruned_snapshot_fixture();
    for snapshot in [&fixture.pinned, &fixture.current] {
        assert_eq!(
            snapshot
                .read_provenance(fixture.provenance.provenance_id())
                .unwrap(),
            Some(fixture.provenance.clone()),
            "old and current pins retain the original provenance"
        );
    }
}

// req: OUT-001, OUT-002, TXN-042, REC-001, STO-032
#[test]
fn cold_query_module_read_still_refuses_substituted_activation_audit() {
    let (_scope, mut ports, contract) = successor_fixture();
    let module = StoredQueryModuleV1::new(
        riffdb_types::QueryModuleName::new("retention_probe").unwrap(),
        riffdb_types::QueryModuleVersion::new(1).unwrap(),
        riffdb_types::QueryModuleHash::from_bytes([0xb3; 32]),
        contract.lineage().clone(),
        contract.contract_version(),
        contract.bundle_hash(),
        vec![0xb3, 1, 2, 3],
    )
    .unwrap();
    let QueryModuleActivationResult::Activated {
        administration_sequence,
        ..
    } = ports
        .activate_query_module(&QueryModuleActivationIntentV1::new(
            QueryModuleActiveExpectationV1::Absent,
            module,
            request_id(0xb4),
            audit_principal(0xb2),
            Timestamp::new(1_700_000_002, 0).unwrap(),
            None,
        ))
        .unwrap()
    else {
        panic!("the new version has no active query module");
    };
    assert!(
        ports
            .open_owned_snapshot()
            .unwrap()
            .read_active_query_module(
                contract.lineage(),
                contract.contract_version(),
                contract.bundle_hash(),
            )
            .unwrap()
            .is_some()
    );
    let write = ports.shared.database.begin_write().unwrap();
    let mut audit = write.open_table(AUDIT).unwrap();
    let replacement = audit.first().unwrap().unwrap().1.value().to_vec();
    audit
        .insert(
            keys::encode_audit_key(administration_sequence).as_slice(),
            replacement.as_slice(),
        )
        .unwrap();
    drop(audit);
    ports.shared.commit_durable(write).unwrap();
    // The fixture's journaled outbox transitions (`ADR-0418`) put the store
    // in durable-epoch reads: advance the frontier to the corrupted root.
    ports.shared.refresh_durable_read_frontier().unwrap();
    // Deliberate below-port corruption is outside composite publication. Pin
    // the newly corrupted engine root explicitly rather than asking the live
    // composite owner to replace its already captured valid historical view.
    let corrupted = crate::RedbOwnedSnapshot::from_read_access(ports.begin_read().unwrap());
    let error = corrupted
        .read_active_query_module(
            contract.lineage(),
            contract.contract_version(),
            contract.bundle_hash(),
        )
        .expect_err("a valid module body cannot authorize a substituted activation audit");
    assert_eq!(error.kind(), StorageErrorKind::CorruptData);
}

// req: TXN-042, STO-032, REC-004
#[test]
fn locator_reads_never_splice_two_source_views() {
    // The helper captures an immutable source before genuine online retention,
    // then captures its successor after the single publication. The retained
    // old pin deliberately survives the intervening physical membership cut.
    let fixture = pruned_snapshot_fixture();
    let old = fixture.pinned.complete_logical_access_for_test();
    let new = fixture.current.complete_logical_access_for_test();
    let one = CommitSequence::first();
    let two = one.checked_next().unwrap();
    for (access, command_one_present) in [(old, true), (new, false)] {
        assert_eq!(
            crate::command_locator_read::command_at(access, None, one)
                .unwrap()
                .is_some(),
            command_one_present
        );
        assert_eq!(
            access
                .read_value(
                    crate::journal::JournalTable::Commits,
                    &keys::encode_application_sequence_key(one)
                )
                .unwrap()
                .is_some(),
            command_one_present,
            "a captured directory describes its own exact command source"
        );
        assert!(
            crate::command_locator_read::command_at(access, None, two)
                .unwrap()
                .is_some()
        );
        assert!(
            crate::command_authority::command_member_at_access(access, two)
                .unwrap()
                .is_some(),
            "the retained command resolves through the same captured segment source"
        );
        let identity_key = fixture.outcome.identity().storage_key().unwrap();
        let identity = keys::encode_idempotency_key(&identity_key);
        assert_eq!(
            crate::command_locator_read::command_member(
                access,
                None,
                riffdb_storage_api::CommandDerivedIndexKindV1::Idempotency,
                identity,
            )
            .unwrap()
            .is_some(),
            command_one_present
        );
    }
    assert_eq!(
        fixture
            .pinned
            .read_stored_outcome(fixture.outcome.identity())
            .unwrap(),
        Some(fixture.outcome.clone())
    );
    assert_eq!(
        fixture
            .current
            .read_stored_outcome(fixture.outcome.identity())
            .unwrap(),
        Some(fixture.outcome)
    );
}

// req: TXN-042, STO-032, REC-004
#[test]
fn native_snapshot_keeps_primary_and_derived_engines_locked_after_ports_close() {
    let PrunedSnapshotFixture {
        pinned,
        current,
        outcome,
        provenance,
        _scope: scope,
        ..
    } = pruned_snapshot_fixture();
    // The fixture's operational ports have already closed. Both captured views
    // must still own their actual primary engine, rather than only its pages.
    let derived_path = crate::store::derived_store_path(&scope.join("db.redb"));
    assert!(redb::Database::open(scope.join("db.redb")).is_err());
    assert!(redb::Database::open(&derived_path).is_err());
    assert_eq!(
        pinned.read_stored_outcome(outcome.identity()).unwrap(),
        Some(outcome.clone())
    );
    assert_eq!(
        pinned.read_provenance(provenance.provenance_id()).unwrap(),
        Some(provenance.clone())
    );
    assert!(pinned.derived_transaction().unwrap().list_tables().is_ok());
    let final_pin = pinned.clone();
    drop(pinned);
    drop(current);
    assert!(redb::Database::open(scope.join("db.redb")).is_err());
    assert!(redb::Database::open(&derived_path).is_err());
    assert_eq!(
        final_pin.read_stored_outcome(outcome.identity()).unwrap(),
        Some(outcome)
    );
    assert_eq!(
        final_pin
            .read_provenance(provenance.provenance_id())
            .unwrap(),
        Some(provenance)
    );
    assert!(
        final_pin
            .derived_transaction()
            .unwrap()
            .list_tables()
            .is_ok()
    );
    drop(final_pin);
    let reopened = redb::Database::open(scope.join("db.redb")).unwrap();
    let derived = redb::Database::open(&derived_path).unwrap();
    drop(derived);
    drop(reopened);
}

// req: TXN-042, STO-032, REC-004, OQ-040, OUT-001
#[test]
fn published_retention_preserves_thirty_two_provider_source_pins() {
    use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};

    const RETAINED_SOURCES: usize = 32;
    let (_scope, ports, _) = successor_fixture();
    let budget = ProviderBudget::new();
    let original = ports.begin_composite_read().unwrap();
    let one = CommitSequence::first();
    let command_key = keys::encode_application_sequence_key(one);
    let original_bytes = original
        .read_value(crate::journal::JournalTable::Commits, &command_key)
        .unwrap()
        .expect("the acknowledged original command is present");
    let command = crate::command_authority::command_member_at_access(&original, one)
        .unwrap()
        .unwrap();
    let outcome = command.base().outcome().clone();
    let provenance = command.base().provenance().clone();
    let outcome_bytes = codec::encode_stored_outcome_v1(&outcome).unwrap();
    let provenance_bytes = codec::encode_provenance_record_v1(&provenance).unwrap();
    let identity_key = outcome.identity().storage_key().unwrap();
    let identity = keys::encode_idempotency_key(&identity_key);
    drop(command);
    let before = crate::changelog_v3_cursor::history(&original).unwrap();
    let mut retained = Vec::with_capacity(RETAINED_SOURCES);
    for _ in 0..RETAINED_SOURCES {
        let previously_admitted = budget.observation().unwrap().owned_bytes;
        // Separate admissions exercise each source's engine/control allowance;
        // their immutable generation's data ownership is shared honestly.
        retained.push(
            ports
                .open_owned_snapshot()
                .unwrap()
                .with_provider_ownership_admitted_v1(&budget)
                .unwrap(),
        );
        assert!(
            budget.observation().unwrap().owned_bytes > previously_admitted,
            "each distinct snapshot retains admitted source/control ownership"
        );
    }
    let admitted = budget.observation().unwrap().owned_bytes;
    assert!(admitted <= EXACT_PROVIDER_BUDGET_BYTES);

    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::MIN)
            .unwrap(),
        crate::OnlineRetentionStep::Advanced {
            through: 1,
            sequences: 1
        }
    ));
    let current = ports.open_owned_snapshot().unwrap();
    let access = current.complete_logical_access_for_test();
    let after = crate::changelog_v3_cursor::history(access).unwrap();
    assert_eq!(after.lineage(), before.lineage());
    assert_eq!(after.tail().frontier(), before.tail().frontier());
    assert_eq!(
        after.tail().sequence().get(),
        before.tail().sequence().get() + 1
    );
    assert!(
        access
            .read_value(crate::journal::JournalTable::Commits, &command_key)
            .unwrap()
            .is_none()
    );
    assert!(
        crate::command_locator_read::command_at(access, None, one)
            .unwrap()
            .is_none()
    );
    assert!(
        crate::command_locator_read::command_member(
            access,
            None,
            riffdb_storage_api::CommandDerivedIndexKindV1::Idempotency,
            identity,
        )
        .unwrap()
        .is_none()
    );

    for snapshot in &retained {
        let access = snapshot.complete_logical_access_for_test();
        assert_eq!(
            access
                .read_value(crate::journal::JournalTable::Commits, &command_key)
                .unwrap(),
            Some(original_bytes.clone()),
            "a real published prune cannot splice the current source into an old pin"
        );
        assert!(
            crate::command_locator_read::command_at(access, None, one)
                .unwrap()
                .is_some()
        );
        assert!(
            crate::command_locator_read::command_member(
                access,
                None,
                riffdb_storage_api::CommandDerivedIndexKindV1::Idempotency,
                identity,
            )
            .unwrap()
            .is_some()
        );
    }
    // Retention preserves these first-party authoritative records in its new
    // source too; current locator absence is not outcome/provenance loss.
    for snapshot in retained.iter().chain(std::iter::once(&current)) {
        let actual_outcome = snapshot
            .read_stored_outcome(outcome.identity())
            .unwrap()
            .unwrap();
        let actual_provenance = snapshot
            .read_provenance(provenance.provenance_id())
            .unwrap()
            .unwrap();
        assert_eq!(actual_outcome, outcome);
        assert_eq!(actual_provenance, provenance);
        assert_eq!(
            codec::encode_stored_outcome_v1(&actual_outcome).unwrap(),
            outcome_bytes
        );
        assert_eq!(
            codec::encode_provenance_record_v1(&actual_provenance).unwrap(),
            provenance_bytes
        );
    }
    assert_eq!(budget.observation().unwrap().owned_bytes, admitted);
    drop(current);
    drop(original);
    drop(ports);
    drop(retained);
    // Advance the real bounded reaper explicitly, without sleeps or relying on
    // its scheduling. Each call retains the production 256-item work ceiling.
    let pool = crate::locator_memory::NativeLocatorPool::global();
    for _ in 0..4096 {
        if budget.observation().unwrap().owned_bytes == 0 {
            break;
        }
        pool.drain_retired_step();
    }
    assert_eq!(budget.observation().unwrap().owned_bytes, 0);
}

// req: STO-030, STO-031, STO-032, REC-001, END-008
#[test]
fn eligible_prune_advances_without_waiting_for_locator_construction() {
    // Command locators are redb rows (ADR-0420): retention never holds for a
    // locator directory, and the pruned command's locator rows go with it.
    let (_scope, ports, _contract) = successor_fixture();
    let prepared =
        crate::retention::prepared::PreparedPrune::prepare(&ports, NonZeroU64::MIN, 1).unwrap();
    assert!(
        prepared.is_ok(),
        "the genuine first command is eligible for pruning"
    );
    drop(prepared);
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::MIN)
            .unwrap(),
        crate::OnlineRetentionStep::Advanced {
            through: 1,
            sequences: 1
        }
    ));
    assert_eq!(
        ports
            .read_commit(CommitSequence::first())
            .unwrap_err()
            .kind(),
        riffdb_storage_api::StorageErrorKind::HistoryPruned
    );
    assert!(
        ports
            .read_commit(CommitSequence::new(2).unwrap())
            .unwrap()
            .is_some()
    );
}

// req: STO-030, STO-031, STO-032, REC-001, END-008
#[test]
fn retention_admission_does_not_hide_write_fencing() {
    let (_scope, ports, _contract) = successor_fixture();
    ports.shared.fence_writes(None);
    assert_eq!(
        ports
            .online_retention_lane()
            .step_timed(NonZeroU64::MIN, NonZeroU64::MIN, false)
            .unwrap_err()
            .kind(),
        riffdb_storage_api::StorageErrorKind::Unavailable
    );
    let mut timing = crate::store::WriteBeginTiming::default();
    assert_eq!(
        ports
            .begin_deferred_retention_write(&mut timing)
            .err()
            .unwrap()
            .kind(),
        riffdb_storage_api::StorageErrorKind::Unavailable
    );
}
