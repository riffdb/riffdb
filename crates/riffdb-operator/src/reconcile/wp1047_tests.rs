//! Deterministic zero-sleep tests for `WP-1047`:
//! `RiffDBBackup`, `RiffDBScheduledBackup`, closed-inventory S3/RustFS sync,
//! `RetireOfflineBackup`, tamper detection, and DR/PITR/inPlace `RiffDBRestore`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use tempfile::TempDir;
use zeroize::Zeroizing;

use crate::backup_sync::{BackupSyncError, REQUIRED_BACKUP_FILES, scan_and_verify_backup_dir};
use crate::crd::{
    BackupPhase, BackupRetentionPolicySpec, ClusterMode, ClusterReference, DatabaseReference,
    LocalBackupRetentionSpec, ObjectStoreSpec, RestorePhase, RestoreSourceSpec, RestoreTargetMode,
    RestoreTargetSpec, RiffDBBackup, RiffDBBackupSpec, RiffDBBackupStatus, RiffDBRestore,
    RiffDBRestoreSpec, RiffDBScheduledBackup, RiffDBScheduledBackupSpec,
};
use crate::ports::{DatabaseHealthSnapshot, KubeStore as _, RiffDbDialTarget, build_secret};
use crate::reconcile::backup::{BackupReconcileAction, reconcile_backup};
use crate::reconcile::restore::{RestoreReconcileAction, RestoreReconcileError, reconcile_restore};
use crate::reconcile::scheduled_backup::{
    CronSchedule, deterministic_scheduled_backup_name, reconcile_scheduled_backup,
};
use crate::testing::{FakeClock, MemoryKubeStore, MemoryObjectStore, MockRiffDbAdminPort};

fn populate_valid_backup_dir(dir: &Path) {
    fs::create_dir_all(dir).expect("mkdir");
    for required in REQUIRED_BACKUP_FILES {
        fs::write(dir.join(required), format!("payload-for-{required}")).expect("write required");
    }
    fs::write(
        dir.join("journal.sealed.00000000000000000001.riffextent"),
        b"sealed-extent-1",
    )
    .expect("write sealed extent");
}

fn rustfs_object_store_spec() -> ObjectStoreSpec {
    ObjectStoreSpec {
        enabled: true,
        bucket: "riffdb-test-backups".to_owned(),
        prefix: "tenant-a/billing".to_owned(),
        endpoint: "http://rustfs.default.svc:9000".to_owned(),
        region: "us-east-1".to_owned(),
        force_path_style: true,
        allow_insecure_http: true,
        credentials_secret_ref: "rustfs-creds".to_owned(),
    }
}

async fn install_s3_secret(store: &MemoryKubeStore) {
    let mut data = BTreeMap::new();
    data.insert("access_key_id".to_owned(), b"rustfsadmin".to_vec());
    data.insert("secret_access_key".to_owned(), b"rustfssecret".to_vec());
    store
        .upsert_secret(
            "default",
            build_secret("default", "rustfs-creds", BTreeMap::new(), data),
        )
        .await
        .expect("secret");
}

fn test_dial_target() -> RiffDbDialTarget {
    RiffDbDialTarget {
        endpoint: "https://prod-1.prod-headless.default.svc:7443".to_owned(),
        tls_server_name: "prod-1.prod-headless.default.svc".to_owned(),
        trust_root_pem: "dummy-ca".to_owned(),
        database_alias: "billing".to_owned(),
        bearer_token: Zeroizing::new("op-token".to_owned()),
    }
}

#[test]
fn closed_inventory_validator_rejects_maintenance_symlinks_and_unknown_files() {
    let tmp = TempDir::new().expect("tempdir");

    // Refuses .maintenance path unconditionally.
    let maint = tmp.path().join(".maintenance");
    fs::create_dir_all(&maint).expect("mkdir");
    assert_eq!(
        scan_and_verify_backup_dir(&maint, ".maintenance").unwrap_err(),
        BackupSyncError::ReservedMaintenancePath
    );

    // Valid directory with 5 required files + sealed extent passes.
    let valid = tmp.path().join("backup-ok");
    populate_valid_backup_dir(&valid);
    let inv = scan_and_verify_backup_dir(&valid, "backup-ok").expect("valid inventory");
    assert_eq!(inv.files.len(), 6);
    assert_eq!(inv.manifest_sha256.len(), 64);

    // Unknown file fails closed.
    fs::write(valid.join("stray.tmp"), b"nope").expect("stray");
    assert_eq!(
        scan_and_verify_backup_dir(&valid, "backup-ok").unwrap_err(),
        BackupSyncError::UnexpectedInventoryEntry("stray.tmp".to_owned())
    );
    fs::remove_file(valid.join("stray.tmp")).expect("rm");

    // Subdirectory fails closed.
    fs::create_dir_all(valid.join("nested")).expect("subdir");
    assert_eq!(
        scan_and_verify_backup_dir(&valid, "backup-ok").unwrap_err(),
        BackupSyncError::UnexpectedInventoryEntry("nested".to_owned())
    );
    fs::remove_dir(valid.join("nested")).expect("rmdir");

    // Symlink fails closed.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(
            valid.join("manifest.riffdb"),
            valid.join("journal.sealed.00000000000000000002.riffextent"),
        )
        .expect("symlink");
        assert_eq!(
            scan_and_verify_backup_dir(&valid, "backup-ok").unwrap_err(),
            BackupSyncError::UnexpectedInventoryEntry(
                "journal.sealed.00000000000000000002.riffextent".to_owned()
            )
        );
    }
}

#[tokio::test]
async fn backup_persists_operation_id_handles_busy_uploads_and_retires_via_rpc() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let object_store = MemoryObjectStore::default();
    let clock = FakeClock::new(1_767_000_000);
    install_s3_secret(&store).await;

    let tmp = TempDir::new().expect("tempdir");
    let local_dir = tmp.path().join("billing-20261228-01");
    populate_valid_backup_dir(&local_dir);

    let mut backup = RiffDBBackup {
        metadata: ObjectMeta {
            name: Some("billing-20261228-01".to_owned()),
            namespace: Some("default".to_owned()),
            generation: Some(1),
            ..ObjectMeta::default()
        },
        spec: RiffDBBackupSpec {
            database_ref: DatabaseReference {
                name: "billing".to_owned(),
            },
            backup_name: "billing-20261228-01".to_owned(),
            object_store: rustfs_object_store_spec(),
            local_retention: LocalBackupRetentionSpec {
                retire_after_upload: true,
            },
        },
        status: None,
    };

    // 1. Primary holds maintenance custody -> operator persists operationId and backs off cleanly.
    admin.maintenance.lock().expect("lock").busy_holder = Some("Backup".to_owned());
    let (st1, act1) = reconcile_backup(
        &store,
        &admin,
        &object_store,
        &clock,
        &backup,
        "prod-1",
        &test_dial_target(),
        &local_dir,
    )
    .await
    .expect("busy backoff");
    assert_eq!(st1.phase, BackupPhase::Creating);
    assert_eq!(act1, BackupReconcileAction::RequeueAfterSeconds(15));
    let persisted_op_id = st1.operation_id.clone().expect("persisted UUIDv7");
    assert!(st1.conditions.iter().any(|c| c.reason == "MaintenanceBusy"));

    // 2. Custody clears -> operator replays exact persisted operationId, uploads to S3, and retires local copy via RetireOfflineBackup.
    admin.maintenance.lock().expect("lock").busy_holder = None;
    backup.status = Some(st1);
    let (st2, act2) = reconcile_backup(
        &store,
        &admin,
        &object_store,
        &clock,
        &backup,
        "prod-1",
        &test_dial_target(),
        &local_dir,
    )
    .await
    .expect("complete backup");
    assert_eq!(act2, BackupReconcileAction::Done);
    assert_eq!(st2.phase, BackupPhase::Succeeded);
    assert_eq!(st2.operation_id.as_deref(), Some(persisted_op_id.as_str()));
    assert!(st2.retire_operation_id.is_some());
    assert!(st2.manifest_sha256.as_ref().is_some_and(|s| s.len() == 64));
    assert_eq!(
        st2.object_store_uri.as_deref(),
        Some("s3://riffdb-test-backups/tenant-a/billing/billing-20261228-01")
    );
    let maint = admin.maintenance.lock().expect("lock");
    assert_eq!(maint.created_backups.len(), 1);
    assert_eq!(maint.retired_backups.len(), 1);
    assert_eq!(maint.retired_backups[0].1, "billing-20261228-01");
}

#[tokio::test]
async fn restore_verifies_s3_tamper_forbids_raft_in_place_and_supports_pitr() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let object_store = MemoryObjectStore::default();
    let clock = FakeClock::new(1_767_000_000);
    install_s3_secret(&store).await;
    admin.set_health(
        "op-token",
        DatabaseHealthSnapshot {
            ready: true,
            database_id: Some("bb".repeat(16)),
            history_incarnation: Some(3),
            role: "primary".to_owned(),
        },
    );

    // Upload a valid backup to MemoryObjectStore first.
    let src_dir = TempDir::new().expect("src");
    populate_valid_backup_dir(src_dir.path());
    let mut backup = RiffDBBackup {
        metadata: ObjectMeta {
            name: Some("billing-snap".to_owned()),
            namespace: Some("default".to_owned()),
            ..ObjectMeta::default()
        },
        spec: RiffDBBackupSpec {
            database_ref: DatabaseReference {
                name: "billing".to_owned(),
            },
            backup_name: "billing-snap".to_owned(),
            object_store: rustfs_object_store_spec(),
            local_retention: LocalBackupRetentionSpec::default(),
        },
        status: None,
    };
    let (backup_st, _) = reconcile_backup(
        &store,
        &admin,
        &object_store,
        &clock,
        &backup,
        "prod-1",
        &test_dial_target(),
        src_dir.path(),
    )
    .await
    .expect("backup upload");
    let manifest_sha = backup_st.manifest_sha256.clone().expect("manifest sha");
    backup.status = Some(backup_st);

    // 1. Refuse inPlace restore on Raft cluster.
    let in_place_raft = RiffDBRestore {
        metadata: ObjectMeta {
            name: Some("bad-raft-restore".to_owned()),
            namespace: Some("default".to_owned()),
            ..ObjectMeta::default()
        },
        spec: RiffDBRestoreSpec {
            source: RestoreSourceSpec {
                backup_ref: Some("billing-snap".to_owned()),
                backup_name: None,
                object_store: None,
                expected_manifest_sha256: None,
                archive_name: None,
                stop_at_sequence: None,
            },
            target: RestoreTargetSpec {
                mode: RestoreTargetMode::InPlace,
                database_ref: Some(DatabaseReference {
                    name: "billing".to_owned(),
                }),
                cluster_ref: None,
                confirm_replace_current_database: true,
            },
        },
        status: None,
    };
    let dst_dir = TempDir::new().expect("dst");
    let err = reconcile_restore(
        &store,
        &admin,
        &object_store,
        &clock,
        &in_place_raft,
        ClusterMode::Raft,
        Some(&backup),
        &test_dial_target(),
        dst_dir.path(),
    )
    .await
    .expect_err("must reject inPlace on Raft");
    assert!(matches!(err, RestoreReconcileError::Validation(_)));

    // 2. Archive PITR restore into newCluster succeeds and records stopAtSequence & incarnation.
    let pitr = RiffDBRestore {
        metadata: ObjectMeta {
            name: Some("dr-pitr-restore".to_owned()),
            namespace: Some("default".to_owned()),
            ..ObjectMeta::default()
        },
        spec: RiffDBRestoreSpec {
            source: RestoreSourceSpec {
                backup_ref: Some("billing-snap".to_owned()),
                backup_name: None,
                object_store: None,
                expected_manifest_sha256: Some(manifest_sha),
                archive_name: Some("primary-archive".to_owned()),
                stop_at_sequence: Some(128),
            },
            target: RestoreTargetSpec {
                mode: RestoreTargetMode::NewCluster,
                database_ref: None,
                cluster_ref: Some(ClusterReference {
                    name: "dr-cluster".to_owned(),
                }),
                confirm_replace_current_database: false,
            },
        },
        status: None,
    };
    let (pitr_st, pitr_act) = reconcile_restore(
        &store,
        &admin,
        &object_store,
        &clock,
        &pitr,
        ClusterMode::Raft,
        Some(&backup),
        &test_dial_target(),
        &dst_dir.path().join("pitr"),
    )
    .await
    .expect("pitr restore");
    assert_eq!(pitr_act, RestoreReconcileAction::Done);
    assert_eq!(pitr_st.phase, RestorePhase::Succeeded);
    assert_eq!(pitr_st.restored_application_sequence, Some(128));
    assert_eq!(pitr_st.restored_history_incarnation, Some(3));
    assert_eq!(
        admin
            .maintenance
            .lock()
            .expect("lock")
            .restored_archives
            .len(),
        1
    );

    // 3. Tamper with remote database.redb in S3 -> restore fails closed BEFORE calling restore RPC.
    {
        let mut buckets = object_store.buckets.lock().expect("lock");
        let entry = buckets
            .get_mut(&(
                "riffdb-test-backups".to_owned(),
                "tenant-a/billing/billing-snap".to_owned(),
            ))
            .expect("uploaded entry");
        entry
            .1
            .insert("database.redb".to_owned(), b"CORRUPTED-BYTES".to_vec());
    }
    let tampered_restore = RiffDBRestore {
        metadata: ObjectMeta {
            name: Some("tampered-restore".to_owned()),
            namespace: Some("default".to_owned()),
            ..ObjectMeta::default()
        },
        spec: pitr.spec.clone(),
        status: None,
    };
    let (tamper_st, tamper_act) = reconcile_restore(
        &store,
        &admin,
        &object_store,
        &clock,
        &tampered_restore,
        ClusterMode::Raft,
        Some(&backup),
        &test_dial_target(),
        &dst_dir.path().join("tampered"),
    )
    .await
    .expect("tamper handled cleanly");
    assert_eq!(tamper_act, RestoreReconcileAction::Done);
    assert_eq!(tamper_st.phase, RestorePhase::FailedClosed);
    assert_eq!(
        tamper_st.failure_class.as_deref(),
        Some("BackupVerificationFailed")
    );
    // Restore RPC count did NOT increase!
    assert_eq!(
        admin
            .maintenance
            .lock()
            .expect("lock")
            .restored_archives
            .len(),
        1
    );
}

#[tokio::test]
async fn scheduled_backup_triggers_on_cron_honors_suspend_and_prunes_keeping_retain_count() {
    // 2026-12-28 02:00:00 UTC = 1798423200
    let ts_0200: u64 = 1_798_423_200;
    let cron = CronSchedule::parse("0 2 * * *").expect("cron");
    assert!(cron.matches_unix_seconds(ts_0200));
    assert!(!cron.matches_unix_seconds(ts_0200 + 60));

    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let object_store = MemoryObjectStore::default();
    let clock = FakeClock::new(ts_0200);
    install_s3_secret(&store).await;

    let sched = RiffDBScheduledBackup {
        metadata: ObjectMeta {
            name: Some("nightly-billing".to_owned()),
            namespace: Some("default".to_owned()),
            generation: Some(1),
            ..ObjectMeta::default()
        },
        spec: RiffDBScheduledBackupSpec {
            database_ref: DatabaseReference {
                name: "billing".to_owned(),
            },
            schedule: "0 2 * * *".to_owned(),
            suspend: false,
            object_store: rustfs_object_store_spec(),
            local_retention: LocalBackupRetentionSpec {
                retire_after_upload: false,
            },
            retention: BackupRetentionPolicySpec {
                retain_count: 2,
                retain_hours: None,
            },
        },
        status: None,
    };

    // Seed 3 prior Succeeded backups so retention (retain_count=2) must prune strictly the oldest 1.
    let prior_names = [
        "nightly-billing-20261225-0200",
        "nightly-billing-20261226-0200",
        "nightly-billing-20261227-0200",
    ];
    let mut existing = Vec::new();
    for name in prior_names {
        let cr = RiffDBBackup {
            metadata: ObjectMeta {
                name: Some(name.to_owned()),
                namespace: Some("default".to_owned()),
                ..ObjectMeta::default()
            },
            spec: RiffDBBackupSpec {
                database_ref: DatabaseReference {
                    name: "billing".to_owned(),
                },
                backup_name: name.to_owned(),
                object_store: rustfs_object_store_spec(),
                local_retention: LocalBackupRetentionSpec {
                    retire_after_upload: false,
                },
            },
            status: Some(RiffDBBackupStatus {
                phase: BackupPhase::Succeeded,
                ..RiffDBBackupStatus::default()
            }),
        };
        store
            .create_backup("default", cr.clone())
            .await
            .expect("seed");
        existing.push(cr);
    }

    let (st, outcome) = reconcile_scheduled_backup(
        &store,
        &admin,
        &object_store,
        &clock,
        &sched,
        &existing,
        Some(&test_dial_target()),
    )
    .await
    .expect("scheduled reconcile");

    let expected_new = deterministic_scheduled_backup_name("nightly-billing", ts_0200);
    assert_eq!(
        outcome.created_backup.as_deref(),
        Some(expected_new.as_str())
    );
    assert_eq!(st.last_backup_name.as_deref(), Some(expected_new.as_str()));
    assert_eq!(
        outcome.pruned_backups,
        vec!["nightly-billing-20261225-0200".to_owned()]
    );
    // Local copy was retired via RetireOfflineBackup RPC and S3 copy deleted.
    assert_eq!(
        admin
            .maintenance
            .lock()
            .expect("lock")
            .retired_backups
            .len(),
        1
    );
    assert_eq!(object_store.deleted_prefixes.lock().expect("lock").len(), 1);

    // Suspended schedule creates nothing and prunes nothing.
    let mut suspended = sched.clone();
    suspended.spec.suspend = true;
    let (_, susp_out) = reconcile_scheduled_backup(
        &store,
        &admin,
        &object_store,
        &clock,
        &suspended,
        &existing,
        Some(&test_dial_target()),
    )
    .await
    .expect("suspended");
    assert!(susp_out.created_backup.is_none());
    assert!(susp_out.pruned_backups.is_empty());
}
