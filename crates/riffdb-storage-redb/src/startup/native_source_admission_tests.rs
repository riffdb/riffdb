//! Real acknowledged journal transitions, source admission and semantic oracles.
use super::*;
use riffdb_storage_api::AuthoritativePointReader;

pub(super) fn fixture() -> (
    crate::test_path::ScopedDirectory,
    crate::RedbOperationalPorts,
) {
    let directory = fresh_fixture();
    let ports = open_existing(&directory.join(""));
    drop(ports.begin_derived_read().unwrap());
    (directory, ports)
}

/// A Fresh current-format store holding two complete audited commands of the
/// storage-recovery contract, with their stored outcomes frozen one per line
/// in `expected-outcomes.hex` before any retention runs.
fn fresh_fixture() -> crate::test_path::ScopedDirectory {
    let directory = crate::test_path::ScopedDirectory::new("native-source-admission");
    fresh_command_fixture(&directory.join(""));
    directory
}

/// Builds that Fresh two-command store in `directory`.
pub(super) fn fresh_command_fixture(directory: &std::path::Path) {
    let mut store = RedbStore::open(directory.join("db.redb")).unwrap();
    let id =
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x71; 10])
            .unwrap();
    store.initialize_database(id).unwrap();
    let mut session = store.begin_structural_evidence(inputs()).unwrap();
    let structural = finish_structural(&mut session);
    let (_, historical) = session
        .validate_startup_catalog_history()
        .unwrap()
        .into_parts();
    let opened = session.finish(structural, historical).unwrap();
    let (_, _, _, dormant) = opened.into_parts();
    let mut ports = dormant.into_operational_after_catalog_validation().unwrap();
    super::native_source_command_fixture::activate(&mut ports).unwrap();
    let mut expected = String::new();
    for ordinal in 1..=2 {
        let outcome =
            super::native_source_command_fixture::append_with_outcome(&ports, ordinal).unwrap();
        for byte in codec::encode_stored_outcome_v1(&outcome)
            .unwrap()
            .as_bytes()
        {
            expected.push_str(&format!("{byte:02x}"));
        }
        expected.push('\n');
    }
    drop(ports);
    std::fs::write(directory.join("expected-outcomes.hex"), expected).unwrap();
}

fn open_existing(directory: &std::path::Path) -> crate::RedbOperationalPorts {
    open_existing_at(directory, None)
}

fn open_existing_at(
    directory: &std::path::Path,
    expected_tail: Option<u64>,
) -> crate::RedbOperationalPorts {
    let store = RedbStore::open_with_commit_profile(
        directory.join("db.redb"),
        crate::RedbCommitProfile::Standard,
    )
    .unwrap();
    if let Some(expected_tail) = expected_tail {
        // Check recovered authority before startup publishes its own closed
        // lifecycle receipts. The complete validator proves the native point.
        let recovered = crate::changelog_v3_roots::validate_retained_history(
            &store.shared.database.begin_read().unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(recovered.tail().sequence().get(), expected_tail);
    }
    let mut session = store.begin_structural_evidence(inputs()).unwrap();
    let structural = finish_structural(&mut session);
    let (_, historical) = session
        .validate_startup_catalog_history()
        .unwrap()
        .into_parts();
    let opened = session.finish(structural, historical).unwrap();
    let (_, _, _, dormant) = opened.into_parts();
    let ports = dormant.into_operational_after_catalog_validation().unwrap();
    // These source-reclamation fixtures inspect indexed outcomes and outbox
    // rows immediately. Keep the genuine bounded startup path, then join its
    // original captured construction through the explicit completion signal.
    let access = ports.begin_composite_read().unwrap();
    crate::locator_builder::start_locator_builder(access.clone(), Some(Arc::clone(&ports.shared)))
        .unwrap();
    access
        .locator_capability()
        .wait_for_builder_for_test()
        .unwrap();
    ports
}

// req: STO-030, STO-031, STO-032, END-008, REC-001, LOG-001
#[test]
fn source_capture_preserves_one_real_published_prune_without_draining_or_changing_outcomes() {
    let (directory, mut ports) = fixture();
    let frozen: Vec<_> = std::fs::read_to_string(directory.join("expected-outcomes.hex"))
        .unwrap()
        .lines()
        .take(3)
        .map(|line| {
            assert!(line.len() <= 32 * 1024 && line.len().is_multiple_of(2));
            let bytes: Vec<_> = line
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            let outcome = codec::decode_stored_outcome_v1(&bytes)
                .unwrap()
                .into_parts()
                .0;
            let provenance = ports
                .read_provenance(outcome.provenance_id())
                .unwrap()
                .unwrap();
            (outcome, bytes, provenance)
        })
        .collect();
    assert_eq!(frozen.len(), 2);
    complete_first_event(&mut ports);
    let before = crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap();
    let epoch = ports
        .shared
        .source_continuation_epoch
        .load(Ordering::Acquire);
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::new(1).unwrap(), NonZeroU64::new(1).unwrap())
            .unwrap(),
        crate::OnlineRetentionStep::Advanced {
            through: 1,
            sequences: 1
        }
    ));
    assert_eq!(ports.shared.journal_suffix_activity().unwrap().1, 1);
    // Settle the existing off-gate extent publication explicitly. Production
    // admission must yield to an unfinished sealer rather than join it.
    ports.shared.join_journal_sealer();
    let mut source = ports.replication_source_control();
    let (removed, _) = source.reclaim_history_online().unwrap();
    assert_eq!(removed, 0, "first capture has no reclamation authority");
    assert_eq!(
        ports.shared.journal_suffix_activity().unwrap().1,
        1,
        "source capture must retain the acknowledged suffix without materialization; turn census {:?}",
        source.source_admission_census()
    );
    assert_eq!(
        ports
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire),
        epoch
    );
    assert_eq!(
        crate::changelog_v3_roots::validate_retained_history(
            &ports.shared.database.begin_read().unwrap()
        )
        .unwrap(),
        Some(before)
    );
    let after =
        crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap();
    assert_eq!(after.minimum_resume(), before.minimum_resume());
    assert_eq!(
        after.tail().sequence().get(),
        before.tail().sequence().get() + 1
    );
    assert_eq!(after.tail().frontier(), before.tail().frontier());
    for (outcome, bytes, provenance) in frozen {
        let actual = ports
            .read_stored_outcome(outcome.identity())
            .unwrap()
            .unwrap();
        assert_eq!(actual, outcome);
        assert_eq!(
            codec::encode_stored_outcome_v1(&actual).unwrap().as_bytes(),
            bytes
        );
        assert_eq!(
            ports.read_provenance(outcome.provenance_id()).unwrap(),
            Some(provenance)
        );
    }
}

pub(super) fn complete_first_event(ports: &mut crate::RedbOperationalPorts) {
    complete_first_event_journaled(ports);
    // The two transitions are journaled (`ADR-0418`); the fixtures built on
    // this one expect a materialized store with no journal suffix.
    ports.shared.checkpoint_offline_source_for_test().unwrap();
}

/// Claims and delivers the first event, leaving both journaled transition
/// frames in the published suffix.
fn complete_first_event_journaled(ports: &mut crate::RedbOperationalPorts) {
    use riffdb_storage_api::{
        OutboxClaimV1, OutboxDestinationIdV1, OutboxPageLimit, OutboxRepository, OutboxSucceedV1,
        OutboxTransitionResultV1, PendingOutboxScanV1,
    };
    let PendingOutboxScanV1::ExactEnd { items } = ports
        .scan_pending_outbox(
            None,
            OutboxPageLimit::new(NonZeroU16::new(8).unwrap()).unwrap(),
        )
        .unwrap()
    else {
        panic!("two-command fixture has an exact pending set");
    };
    assert_eq!(items.len(), 2);
    let first = items[0].value();
    let time = Timestamp::new(1_700_000_000, 0).unwrap();
    let claim = OutboxClaimV1::new(
        first.event_id(),
        first.status().clone(),
        OutboxDestinationIdV1::new("test-sink").unwrap(),
        time,
        Timestamp::new(1_700_000_060, 0).unwrap(),
    )
    .unwrap();
    assert_eq!(
        ports.claim_outbox(&claim).unwrap(),
        OutboxTransitionResultV1::Applied(claim.updated().clone())
    );
    let success = OutboxSucceedV1::new(claim.updated().clone(), time).unwrap();
    assert_eq!(
        ports.succeed_outbox(&success).unwrap(),
        OutboxTransitionResultV1::Applied(success.updated().clone())
    );
}

// req: END-007, END-008, STO-030, STO-032
#[test]
fn ordinary_retention_steps_observe_physical_bytes_without_a_checkpoint_wait() {
    let (_scope, mut ports) = fixture();
    complete_first_event(&mut ports);
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::MIN)
            .unwrap(),
        crate::OnlineRetentionStep::Advanced { through: 1, .. }
    ));
    ports.shared.join_journal_sealer();
    let lane = ports.online_retention_lane();
    assert_eq!(lane.physical_observations_for_test(), 0);
    for _ in 0..4 {
        lane.step(
            NonZeroU64::new(16_384).unwrap(),
            NonZeroU64::new(1).unwrap(),
        )
        .unwrap();
    }
    assert_eq!(
        lane.physical_observations_for_test(),
        1,
        "ordinary retention must complete a physical census without checkpoint-wait callbacks"
    );
}

// req: STO-030, STO-031, END-007, END-008
#[test]
fn captured_physical_pages_finish_off_gate_without_writer_turns_or_new_captures() {
    let (scope, mut ports) = fixture();
    complete_first_event(&mut ports);
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::MIN)
            .unwrap(),
        crate::OnlineRetentionStep::Advanced { through: 1, .. }
    ));
    ports.shared.join_journal_sealer();
    // Actual media-directory pagination above the one-second-per-page
    // policy's 30-page lifetime, without synthetic measurement records.
    for index in 0..2048 {
        std::fs::write(scope.join(&format!("unrelated-{index}")), []).unwrap();
    }
    let lane = ports.online_retention_lane();
    assert!(!lane.physical_observation_pending().unwrap());
    assert!(!lane.advance_physical_observation_off_gate().unwrap());
    lane.step(NonZeroU64::new(16_384).unwrap(), NonZeroU64::MIN)
        .unwrap();
    assert!(lane.physical_observation_pending().unwrap());
    let epoch = ports.shared.durable_commit_epoch();
    let mut pages = 0;
    while lane.physical_observation_pending().unwrap() {
        assert!(
            pages < 34,
            "the complete bounded directory must reach exact end"
        );
        lane.advance_physical_observation_off_gate().unwrap();
        pages += 1;
    }
    assert!(pages >= 31);
    assert_eq!(lane.physical_observations_for_test(), 1);
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);
    assert!(!lane.advance_physical_observation_off_gate().unwrap());
    assert_eq!(lane.physical_observations_for_test(), 1);
}

/// `ADR-0275` on a Fresh V3 store ("V2" names storage format V2, the current
/// one): an actual online prune deletes the validated-prefix checkpoint, and
/// the completed record-registry binding alone still admits the bounded
/// startup, with no population walk, no history row decoded and no transient
/// index rebuild.
// req: REC-005, REC-006, REC-007, STO-030, STO-032, END-008
#[test]
fn pruned_v2_startup_uses_registry_completion_without_population_walk() {
    let directory = fresh_fixture();
    let mut ports = open_existing(&directory.join(""));
    {
        let read = ports.shared.database.begin_read().unwrap();
        assert!(
            read.open_table(META)
                .unwrap()
                .get(META_VALIDATED_PREFIX_CHECKPOINT)
                .unwrap()
                .is_some(),
            "the fresh store's complete validation leaves a prefix checkpoint"
        );
    }
    complete_first_event(&mut ports);
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::MIN)
            .unwrap(),
        crate::OnlineRetentionStep::Advanced {
            through: 1,
            sequences: 1
        }
    ));
    drop(ports);
    // Reopen reconciles the acknowledged journaled prune before inspecting
    // physical metadata; no prefix refresh or further validation has run.
    let store = RedbStore::open(directory.join("db.redb")).unwrap();
    {
        let read = store.shared.database.begin_read().unwrap();
        let meta = read.open_table(META).unwrap();
        assert!(
            meta.get(META_VALIDATED_PREFIX_CHECKPOINT)
                .unwrap()
                .is_none(),
            "the online prune must delete the validated-prefix checkpoint"
        );
        let registry = *riffdb_storage_api::decode_record_registry(
            meta.get(META_RECORD_REGISTRY).unwrap().unwrap().value(),
        )
        .unwrap()
        .value();
        assert!(
            matches!(
                registry.validation(),
                riffdb_storage_api::RecordRegistryValidation::Completed { .. }
            ),
            "the prune must preserve the completed registry binding"
        );
        let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)
            .unwrap()
            .unwrap();
        assert_eq!(
            history.lineage().catalog_digest(),
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
        );
    }
    let mut session = store.begin_structural_evidence(inputs()).unwrap();
    assert!(
        session.bounded_dirty_startup_path(),
        "online prune must preserve completed registry eligibility after deleting the prefix checkpoint"
    );
    let structural = finish_structural(&mut session);
    let (_, historical) = session
        .validate_startup_catalog_history()
        .unwrap()
        .into_parts();
    assert_eq!(session.command_history_rows_decoded(), 0);
    assert_eq!(
        session.scan.walked_suffix_counts[3..],
        [0; STRUCTURAL_TABLE_COUNT - 3]
    );
    assert_eq!(
        session.scan.walked_prefix_counts[3..],
        [0; STRUCTURAL_TABLE_COUNT - 3]
    );
    let opened = session
        .finish(structural, historical)
        .expect("pruned current-format store must remain operational");
    let (_, _, _, dormant) = opened.into_parts();
    let ports = dormant.into_operational_after_catalog_validation().unwrap();
    assert_eq!(ports.transient_index_rebuilds(), 0);
}

// req: STO-030, STO-031, STO-032, REC-001, LOG-001
#[test]
fn source_drain_crash_child() {
    let Some(directory) = std::env::var_os("RIFFDB_NATIVE_SOURCE_DRAIN_PATH") else {
        return;
    };
    let mut ports = open_existing(std::path::Path::new(&directory));
    // Leave the two transitions in the suffix: the crash edge is the one
    // materialization below.
    complete_first_event_journaled(&mut ports);
    // The published history, which holds the two journaled outbox
    // transitions (`ADR-0418`) before any checkpoint.
    let prior =
        crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap();
    // Freeze the actual pre-prune point plus the single acknowledged prune,
    // rather than count unrelated startup lifecycle receipts as workload.
    std::fs::write(
        std::path::Path::new(&directory).join("expected-source-tail"),
        (prior.tail().sequence().get() + 1).to_be_bytes(),
    )
    .unwrap();
    assert!(matches!(
        ports
            .online_retention_step(NonZeroU64::new(1).unwrap(), NonZeroU64::new(1).unwrap())
            .unwrap(),
        crate::OnlineRetentionStep::Advanced { .. }
    ));
    // The claim, the success and the prune.
    assert_eq!(ports.shared.journal_suffix_activity().unwrap().1, 3);
    ports.shared.join_journal_sealer();
    // Online capture no longer drains. Exercise the preserved closed native
    // materializer directly, so every original staged/committed/anchor edge
    // still proves the acknowledged prune and its original evidence.
    ports.shared.checkpoint_offline_source_for_test().unwrap();
    panic!("selected process crash edge must execute");
}

// req: STO-030, STO-031, STO-032, REC-001, LOG-001
#[test]
fn source_drain_process_crashes_preserve_acknowledged_prune_outcomes_and_provenance() {
    for edge in [
        "source-drain-staged",
        "source-drain-committed",
        "source-drain-anchored",
    ] {
        let (directory, ports) = fixture();
        let before = crate::changelog_v3_roots::validate_retained_history(
            &ports.shared.database.begin_read().unwrap(),
        )
        .unwrap()
        .unwrap();
        let mut frozen = Vec::new();
        for line in std::fs::read_to_string(directory.join("expected-outcomes.hex"))
            .unwrap()
            .lines()
        {
            assert!(line.len() <= 32 * 1024 && line.len().is_multiple_of(2));
            let bytes: Vec<_> = line
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            let outcome = codec::decode_stored_outcome_v1(&bytes)
                .unwrap()
                .into_parts()
                .0;
            let provenance = ports
                .read_provenance(outcome.provenance_id())
                .unwrap()
                .unwrap();
            frozen.push((outcome, bytes, provenance));
        }
        assert_eq!(frozen.len(), 2);
        drop(ports);
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "startup::tests::native_source_admission::source_drain_crash_child",
                "--nocapture",
            ])
            .env("RIFFDB_NATIVE_SOURCE_DRAIN_PATH", directory.join(""))
            .env("RIFFDB_V3_SOURCE_CONTROL_EDGE", edge)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(93),
            "edge {edge}; child {}",
            String::from_utf8_lossy(&result.stderr)
        );
        // Reopen through the normal complete startup/catalog proof, including
        // canonical replay if the engine commit or journal anchor was absent.
        let expected = std::fs::read(directory.join("expected-source-tail")).unwrap();
        assert_eq!(expected.len(), 8);
        let expected_tail = u64::from_be_bytes(expected.try_into().unwrap());
        let ports = open_existing_at(&directory.join(""), Some(expected_tail));
        let after = crate::changelog_v3_roots::validate_retained_history(
            &ports.shared.database.begin_read().unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(after.minimum_resume(), before.minimum_resume());
        assert!(after.tail().sequence().get() >= expected_tail);
        assert_eq!(
            after.tail().frontier().application(),
            before.tail().frontier().application()
        );
        for (outcome, bytes, provenance) in frozen {
            let actual = ports
                .read_stored_outcome(outcome.identity())
                .unwrap()
                .unwrap();
            assert_eq!(actual, outcome);
            assert_eq!(
                codec::encode_stored_outcome_v1(&actual).unwrap().as_bytes(),
                bytes
            );
            assert_eq!(
                ports.read_provenance(outcome.provenance_id()).unwrap(),
                Some(provenance)
            );
        }
    }
}
