//! A follower runs no maintenance (ADR-0389 decision 10): every maintenance
//! start is refused with `FollowerMode` before any receipt is written, until
//! the follower is promoted. This is the public-boundary proof that a promotion
//! can never meet an online backup on the same node.
// req: REP-005, MIG-024
use super::{primary_fence, proxy, support::*, workload};
use riffdb_client_rust::{BearerCredential, CallMetadata, ClientError, RiffDbClient, v1};
use riffdb_errors::PublicErrorKind;

/// How one maintenance start was answered. Admissions and non-public
/// failures are kept whole so a regression names what the follower did.
#[derive(Debug, PartialEq, Eq)]
enum Answer {
    Admitted(String),
    Refused(PublicErrorKind),
    Failed(String),
}

fn answer<T: std::fmt::Debug>(result: Result<T, ClientError>) -> Answer {
    match result {
        Ok(answer) => Answer::Admitted(format!("{answer:?}")),
        Err(ClientError::Public(error)) => Answer::Refused(error.kind()),
        Err(other) => Answer::Failed(format!("{other:?}")),
    }
}

const MIGRATION_V1: &str = r#"
contract FollowerRefusal version 1 {
  entity Row {
    key (id: u64)
    field value: i64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    return RowSavedOutcome { id: id }
  }
}
"#;

const MIGRATION_V2: &str = r#"
contract FollowerRefusal version 2 {
  entity Row {
    key (id: u64)
    field value: i64
    field doubled: i64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    set row.doubled = value + value
    return RowSavedOutcome { id: id }
  }
}
"#;

const MIGRATION: &str = r#"
migration FollowerRefusal from 1 to 2 {
  transform Row {
    set doubled = old.value + old.value
  }
}
"#;

/// A well-formed migration request body: candidate bundle, migration bundle
/// and confirmed hash. Its lineage is not the deployed one, so a primary would
/// refuse it on its merits; a follower must refuse it for its role first.
fn migration_artifacts() -> [Vec<u8>; 3] {
    use riffdb_catalog::{ValidatedContractBundle, ValidatedMigrationPlan};
    use riffdb_contract_compiler::{
        compile_contract_source, compile_contract_successor, compile_migration_source,
    };
    let parent = compile_contract_source(MIGRATION_V1).unwrap();
    let candidate = compile_contract_successor(MIGRATION_V2, &parent).unwrap();
    let migration = compile_migration_source(MIGRATION, &parent, &candidate).unwrap();
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(parent).unwrap(),
        ValidatedContractBundle::from_compiler_bundle(candidate.clone()).unwrap(),
        migration,
    )
    .unwrap();
    [
        candidate.canonical_bytes().to_vec(),
        plan.canonical_migration_bundle().to_vec(),
        plan.migration_bundle_hash().as_bytes().to_vec(),
    ]
}

/// Submits each of the six maintenance starts once, under its own operation ID,
/// and returns how each was answered, in a fixed order.
async fn submit_every_start(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    seed: u8,
) -> Vec<(&'static str, Answer)> {
    let operation = |offset: u8| request_id(seed.wrapping_add(offset));
    let request = |offset: u8| request_id(seed.wrapping_add(100).wrapping_add(offset));
    let migration = migration_artifacts();
    let replace = v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32;
    vec![
        (
            "CreateOfflineBackup",
            answer(
                client
                    .create_offline_backup(
                        v1::CreateOfflineBackupRequest {
                            request_id: request(0),
                            operation_id: operation(0),
                            backup_name: "follower-refused-backup".into(),
                        },
                        admin,
                    )
                    .await,
            ),
        ),
        (
            "RestoreOfflineBackup",
            answer(
                client
                    .restore_offline_backup(
                        v1::RestoreOfflineBackupRequest {
                            request_id: request(1),
                            operation_id: operation(1),
                            backup_name: "follower-refused-backup".into(),
                            replacement_confirmation: replace,
                        },
                        admin,
                    )
                    .await,
            ),
        ),
        (
            "RestoreArchivedBackup",
            answer(
                client
                    .restore_archived_backup(
                        v1::RestoreArchivedBackupRequest {
                            request_id: request(2),
                            operation_id: operation(2),
                            backup_name: "follower-refused-backup".into(),
                            replacement_confirmation: replace,
                            archive_name: "follower-refused-archive".into(),
                            stop_at_sequence: None,
                        },
                        admin,
                    )
                    .await,
            ),
        ),
        (
            "RetireOfflineBackup",
            answer(
                client
                    .retire_offline_backup(
                        v1::RetireOfflineBackupRequest {
                            request_id: request(3),
                            operation_id: operation(3),
                            backup_name: "follower-refused-backup".into(),
                        },
                        admin,
                    )
                    .await,
            ),
        ),
        (
            "StartOfflineStorageScrub",
            answer(
                client
                    .start_offline_storage_scrub(
                        v1::StartOfflineStorageScrubRequest {
                            request_id: request(4),
                            operation_id: operation(4),
                        },
                        admin,
                    )
                    .await,
            ),
        ),
        (
            "ApplyContractMigration",
            answer(
                client
                    .apply_contract_migration(
                        v1::ApplyContractMigrationRequest {
                            request_id: request(5),
                            operation_id: operation(5),
                            candidate_bundle: migration[0].clone(),
                            migration_bundle: migration[1].clone(),
                            confirmation:
                                v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                                    as i32,
                            confirmed_migration_hash: migration[2].clone(),
                            offline: false,
                        },
                        admin,
                    )
                    .await,
            ),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_refuses_every_maintenance_start_as_follower_mode_until_promoted() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    let fence_token = primary_fence::create_fence_capability(&mut client, &admin).await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(60),
                target: Some(target.clone()),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered follower")
    };
    let relay = proxy::Proxy::start(fixture.channel("primary").await).await;
    let attached = relay.observe_attached_frame();
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    let mut follower = fixture.start("follower", Some("follower"));
    tokio::time::timeout(std::time::Duration::from_secs(30), attached)
        .await
        .unwrap()
        .unwrap();

    // Every start on the attached follower is refused as FollowerMode.
    let mut on_follower = fixture.client("follower").await;
    let refused = submit_every_start(&mut on_follower, &admin, 1).await;
    for (start, kind) in &refused {
        assert_eq!(
            *kind,
            Answer::Refused(PublicErrorKind::FollowerMode),
            "{start} on a follower must be refused as FollowerMode: {refused:?}"
        );
    }

    // Promote it.
    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(61),
                operation_id: request_id(62),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &CallMetadata::authenticated(BearerCredential::new(&fence_token).unwrap()),
        )
        .await
        .unwrap();
    assert!(matches!(
        fence.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    on_follower
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(63),
                operation_id: request_id(64),
                fence_operation_id: request_id(62),
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .expect("the fenced follower is promoted");
    drop(client);
    stop(&mut primary);
    relay.shutdown().await;

    // None of the refused offline starts left a receipt behind. A migration
    // observation cannot make this distinction: an unresolvable operation is
    // reported as AuthorizationDenied, so its refusal is proven by the kind.
    for offset in 0..5_u8 {
        let observed = on_follower
            .get_offline_maintenance_operation(
                v1::GetOfflineMaintenanceOperationRequest {
                    request_id: request_id(70 + offset),
                    operation_id: request_id(1 + offset),
                },
                &admin,
            )
            .await
            .expect("the promoted primary answers maintenance observations");
        assert!(
            matches!(
                observed.result,
                Some(v1::get_offline_maintenance_operation_response::Result::NotFound(_))
            ),
            "{} refused on the follower must have written no receipt: {observed:?}",
            refused[usize::from(offset)].0
        );
    }

    // Once promoted, the same node admits a backup.
    let started = on_follower
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: request_id(80),
                operation_id: request_id(81),
                backup_name: "promoted-backup".into(),
            },
            &admin,
        )
        .await
        .expect("a promoted primary admits a backup");
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    drop(on_follower);
    stop(&mut follower);
}
