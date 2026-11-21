//! Whether online retention can prune past a published projection that has
//! no usable recovery checkpoint (F-12 follow-up).
use super::*;
use riffdb_storage_api::{
    ProjectionGenerationPosition, ProjectionRecoveryRepository, ProjectionRowUpdateV1,
};

fn sequence(raw: u64) -> CommitSequence {
    CommitSequence::new(raw).unwrap()
}

fn catching_up(schema: &riffdb_storage_api::CheckedProjectionSchema) -> StoredProjectionControlV1 {
    StoredProjectionControlV1::new(
        schema.identity().clone(),
        ProjectionGeneration::first(),
        None,
        Some(ProjectionGenerationPosition::new(
            ProjectionGeneration::first(),
            FrontierPosition::BeforeFirst,
        )),
        None,
        ProjectionLifecycleV1::CatchingUp,
        None,
    )
    .unwrap()
}

fn ready_through(
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    through: CommitSequence,
) -> StoredProjectionControlV1 {
    StoredProjectionControlV1::new(
        schema.identity().clone(),
        ProjectionGeneration::first(),
        Some(ProjectionGenerationPosition::new(
            ProjectionGeneration::first(),
            FrontierPosition::AppliedThrough(through),
        )),
        None,
        Some(riffdb_storage_api::PublishedApplyModeV1::Enabled),
        ProjectionLifecycleV1::Ready,
        None,
    )
    .unwrap()
}

/// Applies commits `from..=through` to generation one through the real apply
/// path; the first commit creates the only group row, the rest change nothing.
fn apply_through(
    ports: &mut RedbOperationalPorts,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    from: u64,
    through: u64,
) {
    for raw in from..=through {
        let updates = if raw == 1 {
            let key = schema
                .group_key(
                    ProjectionGeneration::first(),
                    &[CanonicalValue::string("group-a").unwrap()],
                )
                .unwrap();
            vec![
                ProjectionRowUpdateV1::new(
                    schema,
                    key,
                    ProjectionRowPrior::Absent,
                    recovery_measures(1),
                )
                .unwrap(),
            ]
        } else {
            Vec::new()
        };
        let expected = if raw == 1 {
            FrontierPosition::BeforeFirst
        } else {
            FrontierPosition::AppliedThrough(sequence(raw - 1))
        };
        let request = ProjectionApplyRequestV1::new(
            schema.clone(),
            ProjectionGeneration::first(),
            sequence(raw),
            expected,
            updates,
        )
        .unwrap();
        assert!(
            matches!(
                ports.apply_projection(&request).unwrap(),
                ProjectionApplyResult::Applied { .. }
            ),
            "apply commit {raw}"
        );
    }
}

fn reopen(path: &TestDatabasePath) -> RedbOperationalPorts {
    let store = RedbStore::open(&path.0).unwrap();
    crate::store::RedbDormantPorts {
        pending_v3_activation: None,
        shared: store.shared,
    }
    .into_operational_after_catalog_validation()
    .unwrap()
}

fn checkpoint_frontier(
    ports: &RedbOperationalPorts,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
) -> Option<u64> {
    ports
        .read_projection_recovery_checkpoint(schema, ProjectionGeneration::first())
        .unwrap()
        .map(|(frontier, _)| frontier.get())
}

fn scan_after(ports: &RedbOperationalPorts, after: u64) -> Result<(), StorageErrorKind> {
    use riffdb_storage_api::{AuthoritativeScanReader, CommitScanRequest, StorageScanLimit};
    let one = StorageScanLimit::new(1).unwrap();
    let request = if after == 0 {
        CommitScanRequest::initial(one)
    } else {
        CommitScanRequest::initial_after(sequence(after), one)
    };
    ports
        .scan_commits(request)
        .map(|_| ())
        .map_err(|error| error.kind())
}

fn retention_step(ports: &RedbOperationalPorts, max_sequences: u64) -> crate::OnlineRetentionStep {
    ports
        .online_retention_step(
            std::num::NonZeroU64::new(1).unwrap(),
            std::num::NonZeroU64::new(max_sequences).unwrap(),
        )
        .expect("online retention step")
}

/// A projection with no published generation fences retention at zero, so a
/// prune never runs past a generation that has no checkpoint source at all.
#[test]
fn retention_never_prunes_past_an_unpublished_projection() {
    let (_path, mut ports) = operational("recovery-checkpoint-unpublished");
    let schema = recovery_projection_schema();
    for raw in 1..=6 {
        seed_command(&ports, sequence(raw), 0);
    }
    install_control(&ports, schema.identity(), &catching_up(&schema));
    apply_through(&mut ports, &schema, 1, 4);
    assert_eq!(
        retention_step(&ports, 256),
        crate::OnlineRetentionStep::Held(crate::OnlineRetentionHold::Fenced(
            riffdb_storage_api::RetentionFenceBinding::ProjectionDurableFrontier
        ))
    );
    assert_eq!(scan_after(&ports, 0), Ok(()));
}

/// Every online retention step leaves a published projection a recovery
/// checkpoint that covers the watermark it advanced, in the same transaction:
/// a fresh read after any step, in this process or after a restart, can
/// validate without the pruned prefix.
#[test]
fn every_retention_step_leaves_a_published_projection_a_covering_checkpoint() {
    let (path, mut ports) = operational("recovery-checkpoint-covering");
    let schema = recovery_projection_schema();
    for raw in 1..=8 {
        seed_command(&ports, sequence(raw), 0);
    }
    install_control(&ports, schema.identity(), &catching_up(&schema));
    apply_through(&mut ports, &schema, 1, 4);
    install_control(
        &ports,
        schema.identity(),
        &ready_through(&schema, sequence(4)),
    );
    assert_eq!(
        checkpoint_frontier(&ports, &schema),
        None,
        "no checkpoint exists or is needed before any history is pruned"
    );

    assert_eq!(
        retention_step(&ports, 2),
        crate::OnlineRetentionStep::Advanced {
            through: 2,
            sequences: 2
        }
    );
    assert_eq!(checkpoint_frontier(&ports, &schema), Some(4));
    drop(ports);
    let mut ports = reopen(&path);
    assert_eq!(checkpoint_frontier(&ports, &schema), Some(4));
    assert_eq!(scan_after(&ports, 0), Err(StorageErrorKind::HistoryPruned));

    apply_through(&mut ports, &schema, 5, 7);
    install_control(
        &ports,
        schema.identity(),
        &ready_through(&schema, sequence(7)),
    );
    assert_eq!(
        retention_step(&ports, 256),
        crate::OnlineRetentionStep::Advanced {
            through: 7,
            sequences: 5
        }
    );
    assert_eq!(checkpoint_frontier(&ports, &schema), Some(7));
    drop(ports);
    let ports = reopen(&path);
    assert_eq!(checkpoint_frontier(&ports, &schema), Some(7));
}

/// The one way a healthy published generation meets pruned history during
/// validation: the checkpoint it read is outdated by a retention step that
/// runs before its replay scans. Replay from that checkpoint is then
/// impossible, while forward application from the published frontier and a
/// fresh checkpoint read both still work.
#[test]
fn a_checkpoint_read_before_a_retention_step_can_fall_behind_the_watermark() {
    let (_path, mut ports) = operational("recovery-checkpoint-stale-read");
    let schema = recovery_projection_schema();
    for raw in 1..=8 {
        seed_command(&ports, sequence(raw), 0);
    }
    install_control(&ports, schema.identity(), &catching_up(&schema));
    apply_through(&mut ports, &schema, 1, 4);
    install_control(
        &ports,
        schema.identity(),
        &ready_through(&schema, sequence(4)),
    );
    assert!(matches!(
        retention_step(&ports, 2),
        crate::OnlineRetentionStep::Advanced { through: 2, .. }
    ));
    apply_through(&mut ports, &schema, 5, 7);
    install_control(
        &ports,
        schema.identity(),
        &ready_through(&schema, sequence(7)),
    );

    // Validation reads its checkpoint...
    let stale = checkpoint_frontier(&ports, &schema).expect("checkpoint before the step");
    assert_eq!(stale, 4);
    assert_eq!(scan_after(&ports, stale), Ok(()));
    // ...a retention step advances the watermark past it...
    assert!(matches!(
        retention_step(&ports, 256),
        crate::OnlineRetentionStep::Advanced { through: 7, .. }
    ));
    // ...and the replay it was about to run starts inside the pruned prefix.
    assert_eq!(
        scan_after(&ports, stale),
        Err(StorageErrorKind::HistoryPruned)
    );
    // The generation itself is intact: it can apply forward, and a fresh read
    // returns the checkpoint the step wrote.
    assert_eq!(scan_after(&ports, 7), Ok(()));
    assert_eq!(checkpoint_frontier(&ports, &schema), Some(7));
}
