//! Retention fencing for unpublished projections (`ADR-0392` D6).
use super::*;
use riffdb_storage_api::{ProjectionGenerationPosition, ProjectionRowUpdateV1};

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

/// A projection with no published generation fences retention at zero.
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
