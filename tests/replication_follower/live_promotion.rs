//! Public TLS promotion through the live daemon owner; no direct storage cutover.
// req: REP-005, REC-001
use super::{primary_fence, proxy, support::*, workload};
use riffdb_client_rust::{AttemptBudget, BearerCredential, CallMetadata, v1};
use riffdb_storage_api::{
    AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
    NoChangelogPublicationPort, StorageScanLimit, StoredAdministrationAuditRecordV1,
};
use riffdb_types::{ServiceAuditLinkV1, ServiceAuditPhaseV1 as Phase, ServiceOperationV1};
use std::sync::{Arc, atomic::AtomicBool};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_promotion_drains_follower_and_serves_new_lineage_without_old_primary() {
    for profile in ["standard", "hardened"] {
        live_promotion(profile).await;
    }
}

async fn live_promotion(profile: &str) {
    let fixture = Fixture::new();
    set_profile(&fixture, "primary", profile);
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
                request_id: request_id(180),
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
    set_profile(&fixture, "follower", profile);
    let mut follower = fixture.start("follower", Some("follower"));
    tokio::time::timeout(std::time::Duration::from_secs(30), attached)
        .await
        .unwrap()
        .unwrap();
    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(181),
                operation_id: request_id(182),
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
    let mut promoted = fixture.client("follower").await;
    let mut request = v1::PromoteFollowerRequest {
        request_id: request_id(183),
        operation_id: request_id(184),
        fence_operation_id: request_id(182),
        target: Some(target.clone()),
        registration_generation: registered.registration_generation,
        lossless_switchover: false,
        accept_cutover_loss_operation_id: Vec::new(),
    };
    let result = promoted
        .promote_follower(request.clone(), &admin)
        .await
        .expect("authorized live promotion must complete its daemon handoff");
    let receipt = result.receipt.unwrap();
    assert_eq!(receipt.target, Some(target));
    assert_eq!(
        receipt.history_incarnation,
        lineage.history_incarnation() + 1
    );
    assert_eq!(
        receipt.leadership_epoch,
        lineage.leadership_epoch().get() + 1
    );
    assert_eq!(receipt.application_rpo, 0);
    assert!(!receipt.replayed);
    drop(client);
    stop(&mut primary);
    relay.shutdown().await;
    let root = fixture.root().to_path_buf();
    std::fs::remove_file(root.join("replication.token")).unwrap();
    // Exact retries use current source authority and the original committed
    // result, even when the former primary and its credential are unavailable.
    request.request_id = request_id(185);
    let retried = promoted
        .promote_follower(request.clone(), &admin)
        .await
        .expect("authorized promotion retry must use committed source authority")
        .receipt
        .unwrap();
    let mut expected_replay = receipt.clone();
    expected_replay.replayed = true;
    assert_eq!(retried, expected_replay);
    let mut denied = request.clone();
    denied.request_id = request_id(187);
    let error = promoted
        .promote_follower(
            denied,
            &CallMetadata::authenticated(BearerCredential::new(&replication).unwrap()),
        )
        .await
        .expect_err("replication authority must not authorize a promotion retry");
    assert!(
        matches!(error, riffdb_client_rust::ClientError::Public(error)
        if error.kind() == riffdb_errors::PublicErrorKind::AuthorizationDenied)
    );
    let mut conflicting = request.clone();
    conflicting.request_id = request_id(188);
    conflicting.registration_generation += 1;
    let error = promoted
        .promote_follower(conflicting, &admin)
        .await
        .expect_err("a committed operation cannot acquire a different generation");
    assert!(
        matches!(error, riffdb_client_rust::ClientError::Public(error)
        if error.kind() == riffdb_errors::PublicErrorKind::IdempotencyKeyReuse)
    );
    let authority = workload::authority_with_seed(&mut promoted, &admin, 190).await;
    let mut app = riffdb_ticketdesk::TicketDeskClient::new(
        fixture.application_client_for("follower").await,
        authority,
        AttemptBudget::new(2).unwrap(),
    );
    let input = riffdb_ticketdesk::CreateOrganizationInput {
        organization_id: "018f0000-0000-7000-8000-000000000097".into(),
        name: "live promotion".into(),
        idempotency_key: "live-promotion-first-write".into(),
    };
    let committed = app.create_organization(input.clone()).await.unwrap();
    assert_eq!(committed.commit_sequence, Some(1));
    assert!(!committed.replayed);
    let replay = app.create_organization(input).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.outcome, committed.outcome);
    assert_eq!(replay.outcome_uri, committed.outcome_uri);
    drop(app);
    // Live promoted follower (`OpenMode::ReconciledPromotion`) must complete
    // background storage_scrub cleanly without degrading authoritative_storage.
    let scrub_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut scrub_seed: u8 = 200;
    loop {
        let health = promoted
            .health(
                v1::HealthRequest {
                    request_id: Some(request_id(scrub_seed)),
                },
                &admin,
            )
            .await
            .expect("authenticated health on live promoted follower");
        scrub_seed = scrub_seed.wrapping_add(1);
        let Some(v1::health_response::Result::Authenticated(auth)) = health.result else {
            panic!("expected authenticated health response on promoted follower: {health:?}");
        };
        let scrub_state = auth.storage_scrub.as_ref().map(|s| s.state);
        assert_ne!(
            scrub_state,
            Some(v1::StorageScrubHealthState::Failed as i32),
            "background storage_scrub must not fail on live promoted follower: {auth:?}"
        );
        if scrub_state == Some(v1::StorageScrubHealthState::Complete as i32) {
            assert_eq!(
                auth.status,
                v1::HealthStatus::Ready as i32,
                "promoted follower must remain Ready (not Degraded) after scrub: {auth:?}"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < scrub_deadline,
            "background storage_scrub did not reach Complete on live promoted follower: {auth:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    drop(promoted);
    stop(&mut follower);
    follower = fixture.start("follower", Some("follower"));
    let mut restarted = fixture.client("follower").await;
    request.request_id = request_id(186);
    let retried = restarted
        .promote_follower(request, &admin)
        .await
        .expect("promotion retry must survive a fresh source graph")
        .receipt
        .unwrap();
    assert_eq!(retried, expected_replay);
    drop(restarted);
    stop(&mut follower);
    verify_retry_audit(&fixture, &receipt);
}

fn verify_retry_audit(fixture: &Fixture, receipt: &v1::FollowerPromotionReceipt) {
    let path = fixture.database("follower");
    let mut owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        &path,
        fixture.root().join("follower-backups"),
    )
    .unwrap();
    let record = super::support::current_promotion(&owner).unwrap();
    let before = owner.promotion_receipts().unwrap();
    assert_eq!(
        before.receipts().len(),
        1,
        "source retries must use normal audit"
    );
    assert_eq!(
        record.administration_sequence().get(),
        receipt.administration_sequence
    );
    let store = owner
        .reconcile_committed_promotion(
            &record,
            startup_inputs(),
            Arc::new(AtomicBool::new(false)),
            riffdb_storage_redb::RedbCommitProfile::Hardened,
            Arc::new(NoChangelogPublicationPort),
        )
        .unwrap();
    let ports = validate_primary_store(store);
    ports
        .wait_for_exact_locator_fixture_completion()
        .expect("complete the exact reopened fixture source");
    let AdministrationAuditScan::ExactEnd { records } = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(256).unwrap(),
        ))
        .unwrap()
    else {
        panic!("bounded audit inventory must be complete");
    };
    let controls = records
        .iter()
        .filter(|row| matches!(row.value(), StoredAdministrationAuditRecordV1::Promotion(_)))
        .count();
    assert_eq!(controls, 1, "retries must not mint another promotion");
    let audits: Vec<_> = records
        .into_iter()
        .filter_map(|row| match row.into_parts().0 {
            StoredAdministrationAuditRecordV1::Service(audit)
                if audit.operation() == ServiceOperationV1::PromoteFollower =>
            {
                Some(audit)
            }
            _ => None,
        })
        .collect();
    for (seed, phases) in [
        (183, vec![Phase::Started, Phase::Succeeded]),
        (185, vec![Phase::Started, Phase::Succeeded]),
        (186, vec![Phase::Started, Phase::Succeeded]),
        (187, vec![Phase::Denied]),
        (188, vec![Phase::Started, Phase::Failed]),
    ] {
        let attempt: Vec<_> = audits
            .iter()
            .filter(|r| r.request_id().as_bytes().as_slice() == request_id(seed))
            .collect();
        assert_eq!(
            attempt.iter().map(|r| r.phase()).collect::<Vec<_>>(),
            phases
        );
        for audit in attempt {
            assert_eq!(
                audit.principal().unwrap().capability_id(),
                capability_id(if seed == 187 { 2 } else { 1 })
            );
            assert_eq!(
                audit.link(),
                if audit.phase() == Phase::Succeeded {
                    ServiceAuditLinkV1::ControlPlane {
                        administration_sequence: record.administration_sequence(),
                    }
                } else {
                    ServiceAuditLinkV1::None
                }
            );
        }
    }
    assert_eq!(owner.promotion_receipts().unwrap(), before);
}

// Live promotion must not execute a redundant full follower startup validation
// walk after draining a running follower, nor repeat full retained-history and
// COMMITS segment-decode scans during cutover and retirement.
// req: REP-005, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_promotion_avoids_redundant_startup_and_history_walks() {
    use riffdb_ticketdesk::{CreateOrganizationInput, CreateOrganizationOutcome, TicketDeskClient};
    use std::time::Instant;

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
                request_id: request_id(190),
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
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));

    let app_meta = workload::authority_with_seed(&mut client, &admin, 9).await;
    let total_orgs: u32 = 2_000;
    let workers: u32 = 8;
    let mut handles = Vec::new();
    for worker in 0..workers {
        let app_client = fixture.application_client().await;
        let worker_meta = app_meta.clone();
        handles.push(tokio::spawn(async move {
            let mut td =
                TicketDeskClient::new(app_client, worker_meta, AttemptBudget::new(4).unwrap());
            let mut max_seq = 0_u64;
            let mut idx = worker;
            while idx < total_orgs {
                let org_uuid = format!("00000000-0000-4000-9000-{idx:012x}");
                let result = td
                    .create_organization(CreateOrganizationInput {
                        name: format!("Promote Org {idx:06}"),
                        organization_id: org_uuid,
                        idempotency_key: format!("promote-org-{idx:06}"),
                    })
                    .await
                    .unwrap();
                assert!(matches!(
                    result.outcome,
                    CreateOrganizationOutcome::Created { .. }
                ));
                max_seq = max_seq.max(result.commit_sequence.unwrap());
                idx += workers;
            }
            max_seq
        }));
    }
    let mut last_commit = 0_u64;
    for handle in handles {
        last_commit = last_commit.max(handle.await.unwrap());
    }
    super::wait_for_commit(&fixture, &admin, last_commit).await;

    let before_stderr = std::fs::read_to_string(fixture.stderr_log("follower")).unwrap_or_default();
    let before_diag_count = before_stderr
        .lines()
        .filter(|line| line.contains("[riffdbd-diag] trigger=startup"))
        .count();

    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(191),
                operation_id: request_id(192),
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

    let started = Instant::now();
    let mut promoted = fixture.client("follower").await;
    let result = promoted
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(193),
                operation_id: request_id(194),
                fence_operation_id: request_id(192),
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .expect("live promotion must succeed");
    let elapsed = started.elapsed();
    assert!(result.receipt.is_some());

    drop(promoted);
    stop(&mut follower);
    drop(client);
    stop(&mut primary);

    let after_stderr = std::fs::read_to_string(fixture.stderr_log("follower")).unwrap();
    let after_diag_count = after_stderr
        .lines()
        .filter(|line| line.contains("[riffdbd-diag] trigger=startup"))
        .count();
    let promotion_full_walks = after_diag_count.saturating_sub(before_diag_count);
    let stages_line = after_stderr
        .lines()
        .find(|line| line.contains("riffdb-promotion-stages-v1"));
    eprintln!(
        "LIVE_PROMOTION_TIMING total_orgs={total_orgs} elapsed={elapsed:?} promotion_full_walks={promotion_full_walks} stages={stages_line:?}"
    );
    assert!(
        stages_line.is_some(),
        "live promotion must emit closed riffdb-promotion-stages-v1 diagnostic"
    );
    assert!(
        promotion_full_walks <= 1,
        "live promotion ran {promotion_full_walks} full startup validation walks (expected <= 1); elapsed={elapsed:?}"
    );
}

async fn run_promoted_follower_retention_outbox_case(hardened: bool) {
    use riffdb_ticketdesk::{
        CreateOrganizationInput, CreateOrganizationOutcome, CreateProjectInput,
        CreateProjectOutcome, CreateTicketInput, CreateTicketOutcome, CreateUserInput,
        CreateUserOutcome, TicketDeskClient, TicketStatus,
    };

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
                request_id: request_id(200),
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
    fixture.configure_follower(lineage, &replication);
    if hardened {
        set_profile(&fixture, "follower", "hardened");
    }
    {
        let path = fixture.config("follower");
        let mut doc = std::fs::read_to_string(&path).unwrap();
        doc.push_str(
            "\n[maintenance.retention]\nretained_sequences = 4\nsequences_per_epoch = 64\n",
        );
        std::fs::write(&path, doc).unwrap();
    }
    let mut follower = fixture.start("follower", Some("follower"));
    let app_meta = workload::authority_with_seed(&mut client, &admin, 11).await;

    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(201),
                operation_id: request_id(202),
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

    let mut promoted = fixture.client("follower").await;
    let result = promoted
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(203),
                operation_id: request_id(204),
                fence_operation_id: request_id(202),
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .expect("live promotion must succeed");
    assert!(result.receipt.is_some());

    let promoted_app = fixture.application_client_for("follower").await;
    let mut promoted_td =
        TicketDeskClient::new(promoted_app, app_meta, AttemptBudget::new(4).unwrap());
    let org_id = "00000000-0000-4000-9100-000000000001".to_owned();
    let user_id = "00000000-0000-4000-9100-000000000002".to_owned();
    let project_id = "00000000-0000-4000-9100-000000000003".to_owned();
    let ticket_id = "00000000-0000-4000-9100-000000000004".to_owned();
    assert!(matches!(
        promoted_td
            .create_organization(CreateOrganizationInput {
                idempotency_key: "promoted-ret-org".into(),
                organization_id: org_id.clone(),
                name: "Promoted Retention Org".into(),
            })
            .await
            .expect("create org on promoted primary")
            .outcome,
        CreateOrganizationOutcome::Created { .. }
    ));
    assert!(matches!(
        promoted_td
            .create_user(CreateUserInput {
                idempotency_key: "promoted-ret-user".into(),
                organization_id: org_id.clone(),
                user_id: user_id.clone(),
                email: "promoted@example.com".into(),
                display_name: "Promoted User".into(),
            })
            .await
            .expect("create user on promoted primary")
            .outcome,
        CreateUserOutcome::Created { .. }
    ));
    assert!(matches!(
        promoted_td
            .create_project(CreateProjectInput {
                idempotency_key: "promoted-ret-project".into(),
                organization_id: org_id.clone(),
                project_id: project_id.clone(),
                name: "Promoted Project".into(),
            })
            .await
            .expect("create project on promoted primary")
            .outcome,
        CreateProjectOutcome::Created { .. }
    ));
    // CreateTicket emits a durable TicketCreated event; without ADR-0338's
    // automatic DurableLocal outbox archive this event would remain undelivered
    // and permanently fence online retention at UndeliveredOutboxLowWater.
    assert!(matches!(
        promoted_td
            .create_ticket(CreateTicketInput {
                idempotency_key: "promoted-ret-ticket".into(),
                organization_id: org_id.clone(),
                ticket_id,
                project_id,
                reporter_id: user_id.clone(),
                assignee_id: user_id,
                status: TicketStatus::Open,
                title: "Promoted event test".into(),
            })
            .await
            .expect("create ticket on promoted primary")
            .outcome,
        CreateTicketOutcome::Created { .. }
    ));
    for i in 0..12_u32 {
        let extra_org = format!("00000000-0000-4000-9101-{i:012x}");
        assert!(matches!(
            promoted_td
                .create_organization(CreateOrganizationInput {
                    idempotency_key: format!("promoted-ret-extra-{i}"),
                    organization_id: extra_org,
                    name: format!("Extra Org {i}"),
                })
                .await
                .expect("create extra org on promoted primary")
                .outcome,
            CreateOrganizationOutcome::Created { .. }
        ));
    }

    let mut outbox_root = fixture.database("follower").into_os_string();
    outbox_root.push(".riffoutbox");
    let outbox_root = std::path::PathBuf::from(outbox_root);

    let archive_deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut archived_file_observed = false;
    while std::time::Instant::now() < archive_deadline {
        if let Ok(entries) = std::fs::read_dir(&outbox_root)
            && entries.filter_map(Result::ok).any(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                entry.path().is_file() && !name.starts_with('.')
            })
        {
            archived_file_observed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let mut observed_pruned = false;
    if hardened {
        let scan_cap = promoted
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: request_id(206),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: capability_id(206).as_bytes().to_vec(),
                    principal_id: "promoted-retention-scanner".into(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.into()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(v1::capability_permission::Permission::ScanCommits(
                                v1::Unit {},
                            )),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &admin,
            )
            .await
            .expect("create ScanCommits capability");
        let scan_token = match scan_cap.result {
            Some(v1::create_capability_response::Result::Normal(
                v1::NormalCreateCapabilityResult {
                    result: Some(v1::normal_create_capability_result::Result::Created(created)),
                },
            )) => created.token,
            other => panic!("expected Created capability, got {other:?}"),
        };
        let scan_meta = CallMetadata::authenticated(BearerCredential::new(&scan_token).unwrap());

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut scan_attempt: u8 = 0;
        while std::time::Instant::now() < deadline {
            scan_attempt = scan_attempt.wrapping_add(1);
            let mut req_id = request_id(205);
            req_id[15] = scan_attempt;
            match promoted
                .scan_commits(
                    v1::ScanCommitsRequest {
                        request_id: req_id,
                        page: Some(v1::PageRequest {
                            limit: Some(100),
                            cursor: None,
                        }),
                        observed_history_incarnation: None,
                    },
                    &scan_meta,
                )
                .await
            {
                Err(error)
                    if error.public_error().is_some_and(|e| {
                        e.kind() == riffdb_client_rust::PublicErrorKind::HistoryPruned
                    }) =>
                {
                    observed_pruned = true;
                    break;
                }
                Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
                Err(error) => {
                    panic!("unexpected scan_commits error while waiting for prune: {error}")
                }
            }
        }
    }

    drop(promoted_td);
    drop(promoted);
    stop(&mut follower);
    drop(client);
    stop(&mut primary);

    assert!(
        outbox_root.exists(),
        "promoted follower with [maintenance.retention] must activate automatic DurableLocal outbox archive at {}",
        outbox_root.display()
    );
    assert!(
        archived_file_observed,
        "promoted follower automatic outbox archive at {} must durably archive emitted TicketCreated event",
        outbox_root.display()
    );
    if hardened {
        assert!(
            observed_pruned,
            "promoted follower with [maintenance.retention] must prune event-emitting history online"
        );
    }
}

// A follower configured with `[maintenance.retention]` and no explicit
// `[maintenance.outbox]` must still activate the ADR-0338 automatic
// DurableLocal outbox archive once promoted to primary under the production
// default Standard commit profile.
// req: REP-005, STO-030, STO-031
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promoted_follower_with_retention_activates_auto_outbox() {
    run_promoted_follower_retention_outbox_case(false).await;
}

// Under Hardened (inline commit rows, no unsealed journal-extent wait), the
// automatic outbox archive on a promoted follower delivers the emitted
// TicketCreated event and unblocks online history retention past sequence 1.
// req: REP-005, STO-030, STO-031
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promoted_follower_with_retention_prunes_event_history_online() {
    run_promoted_follower_retention_outbox_case(true).await;
}

pub(super) fn set_profile(fixture: &Fixture, name: &str, profile: &str) {
    let path = fixture.config(name);
    let document = std::fs::read_to_string(&path).unwrap().replacen(
        "[server]\n",
        &format!("[server]\nredb_commit_profile = {profile:?}\n"),
        1,
    );
    std::fs::write(path, document).unwrap();
}
