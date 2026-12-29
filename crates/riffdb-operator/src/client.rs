//! Production `RiffDbAdminPort` implementation backed by `riffdb-client-rust`
//! over verified direct TLS (`ADR-0443` Decision 1).

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, ClientError, CreateOfflineBackup,
    NormalCapabilityCreateTemplate, RestoreArchivedBackup, RestoreOfflineBackup,
    RetireOfflineBackup, RiffDbClient, generate_request_id,
};
use riffdb_config::write_protected_pem_file;
use riffdb_proto::v1;
use riffdb_types::{
    ArchiveNameV1, ArchiveRestoreStopV1, BackupNameV1, CapabilityId, CommitSequence, DatabaseAlias,
    OfflineMaintenanceOperationId, OfflineMaintenanceReplacementConfirmation,
};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::crd::CommitAcknowledgementMode;
use crate::ports::{
    ClusterMemberView, ClusterPolicyView, ClusterRefusalKind, ClusterRpcOutcome, ClusterStatusView,
    DatabaseHealthSnapshot, MaintenanceOpOutcome, PortError, PortFuture, RiffDbAdminPort,
    RiffDbDialTarget, RotatedOperatorCredential,
};

/// Default per-RPC operator deadline.
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Production gRPC administration client adapter over `riffdb-client-rust`.
#[derive(Clone, Debug)]
pub struct RiffDbGrpcAdminClient {
    trust_root_dir: PathBuf,
    rpc_timeout: Duration,
}

impl RiffDbGrpcAdminClient {
    /// Creates an admin client storing immutable SHA-256-keyed public CA PEM files
    /// under `trust_root_dir` (mode `0700`) for `riffdb-client-rust` verification.
    pub fn new(trust_root_dir: PathBuf) -> Result<Self, PortError> {
        fs::create_dir_all(&trust_root_dir).map_err(|err| {
            PortError::Permanent(format!(
                "failed to create trust root directory {}: {err}",
                trust_root_dir.display()
            ))
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&trust_root_dir, fs::Permissions::from_mode(0o700)).map_err(
                |err| {
                    PortError::Permanent(format!(
                        "failed to set mode 0700 on {}: {err}",
                        trust_root_dir.display()
                    ))
                },
            )?;
        }
        Ok(Self {
            trust_root_dir,
            rpc_timeout: DEFAULT_RPC_TIMEOUT,
        })
    }

    async fn connect(
        &self,
        target: &RiffDbDialTarget,
    ) -> Result<(RiffDbClient, CallMetadata), PortError> {
        let ca_path = materialize_trust_root(&self.trust_root_dir, &target.trust_root_pem)?;
        let client = RiffDbClient::connect_https(
            &target.endpoint,
            Some(&ca_path),
            Some(&target.tls_server_name),
        )
        .await
        .map_err(map_client_error)?;

        let alias = DatabaseAlias::new(target.database_alias.clone())
            .map_err(|err| PortError::Permanent(format!("invalid database alias: {err}")))?;
        let cred = BearerCredential::new(target.bearer_token.as_str())
            .map_err(|_| PortError::Permanent("invalid operator bearer credential".to_owned()))?;
        let metadata = CallMetadata::authenticated(cred)
            .with_database(alias)
            .with_request_deadline(Instant::now() + self.rpc_timeout);

        Ok((client, metadata))
    }
}

impl RiffDbAdminPort for RiffDbGrpcAdminClient {
    fn authenticated_health<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, DatabaseHealthSnapshot> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let request_id = generate_request_id()
                .map_err(|_| PortError::Transient("failed to generate request ID".to_owned()))?
                .into_bytes()
                .to_vec();
            let response = client
                .health(
                    v1::HealthRequest {
                        request_id: Some(request_id),
                    },
                    &metadata,
                )
                .await
                .map_err(map_client_error)?;

            match response.result {
                Some(v1::health_response::Result::Authenticated(auth)) => {
                    let ready = auth.status == v1::HealthStatus::Ready as i32;
                    let database_id = auth.database_lineage.as_ref().map(|lin| {
                        let mut hex = String::with_capacity(lin.database_id.len() * 2);
                        for byte in &lin.database_id {
                            let _ = write!(hex, "{byte:02x}");
                        }
                        hex
                    });
                    let role = auth
                        .components
                        .iter()
                        .find_map(|comp| comp.replication.as_ref())
                        .map_or_else(
                            || "primary".to_owned(),
                            |rep| {
                                if rep.role == v1::ReplicationRole::Follower as i32 {
                                    "follower".to_owned()
                                } else {
                                    "primary".to_owned()
                                }
                            },
                        );
                    Ok(DatabaseHealthSnapshot {
                        ready,
                        database_id,
                        history_incarnation: (auth.history_incarnation > 0)
                            .then_some(auth.history_incarnation),
                        role,
                    })
                }
                Some(v1::health_response::Result::PreBootstrap(_)) | None => {
                    Ok(DatabaseHealthSnapshot {
                        ready: false,
                        database_id: None,
                        history_incarnation: None,
                        role: "initializing".to_owned(),
                    })
                }
            }
        })
    }

    fn rotate_operator_capability<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        predecessor_capability_id: &'a str,
        audience: &'a str,
        lifetime_seconds: u64,
    ) -> PortFuture<'a, RotatedOperatorCredential> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let pred_id = parse_capability_id_bytes(predecessor_capability_id)?;
            let now_ms = current_unix_millis();
            let new_cap_id =
                CapabilityId::from_unix_milliseconds_and_random(now_ms, random_ten_bytes()?)
                    .map_err(|_| {
                        PortError::Transient("failed to generate capability ID".to_owned())
                    })?;

            let req = v1::CreateCapabilityRequest {
                request_id: Vec::new(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: new_cap_id.into_bytes().to_vec(),
                principal_id: "riffdb-operator".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: u32::try_from(lifetime_seconds).unwrap_or(2_592_000),
                audiences: vec![audience.to_owned()],
                grant: Some(operator_admin_grant()),
                rotates_capability_id: Some(pred_id),
            };
            let template = NormalCapabilityCreateTemplate::new(req).map_err(|_| {
                PortError::Permanent("invalid operator capability rotation template".to_owned())
            })?;
            let budget = AttemptBudget::new(3)
                .ok_or_else(|| PortError::Permanent("invalid attempt budget".to_owned()))?;
            let response = client
                .create_capability_with_retry(&template, budget, &metadata)
                .await
                .map_err(map_client_error)?;

            match response.result {
                Some(v1::create_capability_response::Result::Normal(normal)) => match normal.result
                {
                    Some(v1::normal_create_capability_result::Result::Created(created)) => {
                        let expires_at_unix_seconds =
                            (now_ms / 1_000).saturating_add(lifetime_seconds);
                        Ok(RotatedOperatorCredential {
                            capability_id: new_cap_id.to_string(),
                            bearer_token: Zeroizing::new(created.token),
                            expires_at_unix_seconds,
                        })
                    }
                    _ => Err(PortError::Transient(
                        "capability rotation did not return a created token".to_owned(),
                    )),
                },
                _ => Err(PortError::Transient(
                    "capability rotation returned unexpected response variant".to_owned(),
                )),
            }
        })
    }

    fn revoke_replaced_capability<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        capability_id: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let request_id = generate_request_id()
                .map_err(|_| PortError::Transient("failed to generate request ID".to_owned()))?
                .into_bytes()
                .to_vec();
            let cap_bytes = parse_capability_id_bytes(capability_id)?;
            let _ = client
                .revoke_capability(
                    v1::RevokeCapabilityRequest {
                        request_id,
                        capability_id: cap_bytes,
                        reason: v1::RevocationReason::Replaced as i32,
                    },
                    &metadata,
                )
                .await
                .map_err(map_client_error)?;
            Ok(())
        })
    }

    fn mint_replication_capability<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        audience: &'a str,
        lifetime_seconds: u64,
    ) -> PortFuture<'a, Zeroizing<String>> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let now_ms = current_unix_millis();
            let new_cap_id =
                CapabilityId::from_unix_milliseconds_and_random(now_ms, random_ten_bytes()?)
                    .map_err(|_| {
                        PortError::Transient("failed to generate capability ID".to_owned())
                    })?;
            let req = v1::CreateCapabilityRequest {
                request_id: Vec::new(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: new_cap_id.into_bytes().to_vec(),
                principal_id: format!("riffdb-member-replication-{}", target.database_alias),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: u32::try_from(lifetime_seconds).unwrap_or(2_592_000),
                audiences: vec![audience.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(
                            v1::capability_permission::Permission::ReplicateChangelog(v1::Unit {}),
                        ),
                    }],
                    field_visibility: Vec::new(),
                    max_scan_rows: 1_000,
                    approval_required: Vec::new(),
                    row_policy: None,
                    export: None,
                    reimport: None,
                    vector_inspection: None,
                }),
                rotates_capability_id: None,
            };
            let template = NormalCapabilityCreateTemplate::new(req).map_err(|_| {
                PortError::Permanent("invalid replication capability template".to_owned())
            })?;
            let budget = AttemptBudget::new(3)
                .ok_or_else(|| PortError::Permanent("invalid attempt budget".to_owned()))?;
            let response = client
                .create_capability_with_retry(&template, budget, &metadata)
                .await
                .map_err(map_client_error)?;
            match response.result {
                Some(v1::create_capability_response::Result::Normal(normal)) => match normal.result
                {
                    Some(v1::normal_create_capability_result::Result::Created(created)) => {
                        Ok(Zeroizing::new(created.token))
                    }
                    _ => Err(PortError::Transient(
                        "replication capability creation did not return a token".to_owned(),
                    )),
                },
                _ => Err(PortError::Transient(
                    "replication capability creation returned unexpected variant".to_owned(),
                )),
            }
        })
    }

    fn get_cluster_status<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let request_id = generate_request_id()
                .map_err(|_| PortError::Transient("failed to generate request ID".to_owned()))?
                .into_bytes()
                .to_vec();
            let response = client
                .get_cluster_status(v1::GetClusterStatusRequest { request_id }, &metadata)
                .await
                .map_err(map_client_error)?;
            match response.result {
                Some(v1::get_cluster_status_response::Result::Status(status)) => {
                    Ok(ClusterRpcOutcome::Status(decode_cluster_status(status)?))
                }
                Some(v1::get_cluster_status_response::Result::Refused(code)) => {
                    Ok(ClusterRpcOutcome::Refused(decode_cluster_refusal(code)))
                }
                None => Err(PortError::Permanent(
                    "GetClusterStatus returned empty result".to_owned(),
                )),
            }
        })
    }

    fn cluster_initialize<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::Initialize(v1::ClusterInitialization {
                policy: Some(v1::ClusterPolicy {
                    mode: v1::ClusterAcknowledgementMode::Local as i32,
                    acknowledgement_count: 0,
                    auto_failover: false,
                }),
            }),
        )
    }

    fn cluster_add_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        member_endpoint: &'a str,
        tls_identity: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::AddLearner(v1::ClusterLearner {
                endpoint: member_endpoint.to_owned(),
                tls_identity: tls_identity.to_owned(),
            }),
        )
    }

    fn cluster_promote_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::PromoteLearner(node_id),
        )
    }

    fn cluster_replace_voter<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        voter_node_id: u64,
        learner_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::ReplaceVoter(v1::ClusterVoterReplacement {
                voter_node_id,
                learner_node_id,
            }),
        )
    }

    fn cluster_remove_member<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::RemoveMember(node_id),
        )
    }

    fn cluster_set_policy<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        policy: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::SetPolicy(v1::ClusterPolicy {
                mode: match policy.mode {
                    CommitAcknowledgementMode::Local => {
                        v1::ClusterAcknowledgementMode::Local as i32
                    }
                    CommitAcknowledgementMode::Quorum => {
                        v1::ClusterAcknowledgementMode::Quorum as i32
                    }
                },
                acknowledgement_count: policy.acknowledgement_count,
                auto_failover: policy.auto_failover,
            }),
        )
    }

    fn cluster_switchover<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        target_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        self.send_cluster_change(
            target,
            request_id,
            v1::change_cluster_request::Change::SwitchoverTo(target_node_id),
        )
    }

    fn create_offline_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let op_id = OfflineMaintenanceOperationId::from_bytes(*operation_id).map_err(|_| {
                PortError::Permanent("invalid backup operation_id UUIDv7".to_owned())
            })?;
            let name = BackupNameV1::new(backup_name.to_owned())
                .map_err(|_| PortError::Permanent("invalid BackupNameV1".to_owned()))?;
            let submission = CreateOfflineBackup::new(op_id, name);
            let budget = AttemptBudget::new(3)
                .ok_or_else(|| PortError::Permanent("invalid attempt budget".to_owned()))?;
            let resp = client
                .create_offline_backup_with_retry(&submission, budget, &metadata)
                .await
                .map_err(map_client_error)?;
            Ok(decode_maintenance_start(
                resp.disposition,
                resp.operation,
                resp.busy,
            ))
        })
    }

    fn retire_offline_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let op_id = OfflineMaintenanceOperationId::from_bytes(*operation_id).map_err(|_| {
                PortError::Permanent("invalid retire operation_id UUIDv7".to_owned())
            })?;
            let name = BackupNameV1::new(backup_name.to_owned())
                .map_err(|_| PortError::Permanent("invalid BackupNameV1".to_owned()))?;
            let submission = RetireOfflineBackup::new(op_id, name);
            let budget = AttemptBudget::new(3)
                .ok_or_else(|| PortError::Permanent("invalid attempt budget".to_owned()))?;
            let resp = client
                .retire_offline_backup_with_retry(&submission, budget, &metadata)
                .await
                .map_err(map_client_error)?;
            Ok(decode_maintenance_start(
                resp.disposition,
                resp.operation,
                resp.busy,
            ))
        })
    }

    fn restore_offline_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
        confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let op_id = OfflineMaintenanceOperationId::from_bytes(*operation_id).map_err(|_| {
                PortError::Permanent("invalid restore operation_id UUIDv7".to_owned())
            })?;
            let name = BackupNameV1::new(backup_name.to_owned())
                .map_err(|_| PortError::Permanent("invalid BackupNameV1".to_owned()))?;
            let confirmation = if confirm_replace_nonempty {
                OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
            } else {
                OfflineMaintenanceReplacementConfirmation::NotProvided
            };
            let submission = RestoreOfflineBackup::new(op_id, name, confirmation);
            let budget = AttemptBudget::new(3)
                .ok_or_else(|| PortError::Permanent("invalid attempt budget".to_owned()))?;
            let resp = client
                .restore_offline_backup_with_retry(&submission, budget, &metadata)
                .await
                .map_err(map_client_error)?;
            Ok(decode_maintenance_start(
                resp.disposition,
                resp.operation,
                resp.busy,
            ))
        })
    }

    fn restore_archived_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
        archive_name: &'a str,
        stop_at_sequence: Option<u64>,
        confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let op_id = OfflineMaintenanceOperationId::from_bytes(*operation_id).map_err(|_| {
                PortError::Permanent("invalid restore operation_id UUIDv7".to_owned())
            })?;
            let bname = BackupNameV1::new(backup_name.to_owned())
                .map_err(|_| PortError::Permanent("invalid BackupNameV1".to_owned()))?;
            let aname = ArchiveNameV1::new(archive_name.to_owned())
                .map_err(|_| PortError::Permanent("invalid ArchiveNameV1".to_owned()))?;
            let stop = match stop_at_sequence {
                None => ArchiveRestoreStopV1::LastArchived,
                Some(seq) => ArchiveRestoreStopV1::AtApplicationSequence(
                    CommitSequence::new(seq).ok_or_else(|| {
                        PortError::Permanent("stop_at_sequence must be >= 1".to_owned())
                    })?,
                ),
            };
            let confirmation = if confirm_replace_nonempty {
                OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
            } else {
                OfflineMaintenanceReplacementConfirmation::NotProvided
            };
            let submission = RestoreArchivedBackup::new(op_id, bname, aname, stop, confirmation);
            let budget = AttemptBudget::new(3)
                .ok_or_else(|| PortError::Permanent("invalid attempt budget".to_owned()))?;
            let resp = client
                .restore_archived_backup_with_retry(&submission, budget, &metadata)
                .await
                .map_err(map_client_error)?;
            Ok(decode_maintenance_start(
                resp.disposition,
                resp.operation,
                resp.busy,
            ))
        })
    }

    fn get_offline_maintenance_operation<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let request_id = generate_request_id()
                .map_err(|_| PortError::Transient("failed to generate request ID".to_owned()))?
                .into_bytes()
                .to_vec();
            let resp = client
                .get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id,
                        operation_id: operation_id.to_vec(),
                    },
                    &metadata,
                )
                .await
                .map_err(map_client_error)?;
            match resp.result {
                Some(v1::get_offline_maintenance_operation_response::Result::Found(op)) => {
                    Ok(decode_maintenance_op(op))
                }
                Some(v1::get_offline_maintenance_operation_response::Result::NotFound(_))
                | None => Ok(MaintenanceOpOutcome::NotFound),
            }
        })
    }
}

fn decode_maintenance_start(
    disposition: i32,
    operation: Option<v1::OfflineMaintenanceOperation>,
    busy: Option<v1::MaintenanceBusy>,
) -> MaintenanceOpOutcome {
    if disposition == v1::OfflineMaintenanceStartDisposition::Busy as i32 {
        let holder = busy
            .as_ref()
            .and_then(|b| v1::MaintenanceHolderKind::try_from(b.holder).ok())
            .map_or_else(|| "unknown".to_owned(), |h| format!("{h:?}"));
        let holder_operation_id = busy
            .and_then(|b| (!b.holder_operation_id.is_empty()).then_some(b.holder_operation_id))
            .map(|bytes| {
                let mut hex = String::with_capacity(bytes.len() * 2);
                for byte in bytes {
                    let _ = write!(hex, "{byte:02x}");
                }
                hex
            });
        return MaintenanceOpOutcome::Busy {
            holder,
            holder_operation_id,
        };
    }
    match operation {
        Some(op) => decode_maintenance_op(op),
        None => MaintenanceOpOutcome::InProgress {
            phase: "Accepted".to_owned(),
        },
    }
}

fn decode_maintenance_op(op: v1::OfflineMaintenanceOperation) -> MaintenanceOpOutcome {
    match v1::OfflineMaintenancePhase::try_from(op.phase) {
        Ok(v1::OfflineMaintenancePhase::Succeeded) => {
            let restored_application_sequence = op
                .archive_restore
                .as_ref()
                .and_then(|ar| ar.restored_frontier.as_ref())
                .and_then(|rf| rf.application.as_ref())
                .and_then(|pos| match pos.position {
                    Some(v1::frontier_position::Position::AppliedThrough(seq)) => Some(seq),
                    _ => None,
                });
            MaintenanceOpOutcome::Succeeded {
                restored_history_incarnation: None,
                restored_application_sequence,
            }
        }
        Ok(v1::OfflineMaintenancePhase::FailedClosed) => {
            let failure_class = v1::OfflineMaintenanceFailureClass::try_from(op.failure)
                .map_or_else(|_| "unknown".to_owned(), |f| format!("{f:?}"));
            MaintenanceOpOutcome::FailedClosed { failure_class }
        }
        Ok(other) => MaintenanceOpOutcome::InProgress {
            phase: format!("{other:?}"),
        },
        Err(_) => MaintenanceOpOutcome::InProgress {
            phase: "Unknown".to_owned(),
        },
    }
}

impl RiffDbGrpcAdminClient {
    fn send_cluster_change<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        change: v1::change_cluster_request::Change,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        let req_bytes = request_id.to_vec();
        Box::pin(async move {
            let (mut client, metadata) = self.connect(target).await?;
            let response = client
                .change_cluster(
                    v1::ChangeClusterRequest {
                        request_id: req_bytes,
                        change: Some(change),
                    },
                    &metadata,
                )
                .await
                .map_err(map_client_error)?;
            match response.result {
                Some(v1::change_cluster_response::Result::Changed(status)) => {
                    Ok(ClusterRpcOutcome::Status(decode_cluster_status(status)?))
                }
                Some(v1::change_cluster_response::Result::Refused(code)) => {
                    Ok(ClusterRpcOutcome::Refused(decode_cluster_refusal(code)))
                }
                None => Err(PortError::Permanent(
                    "ChangeCluster returned empty result".to_owned(),
                )),
            }
        })
    }
}

fn decode_cluster_status(raw: v1::ClusterStatus) -> Result<ClusterStatusView, PortError> {
    let cluster_id: [u8; 16] = raw
        .cluster_id
        .try_into()
        .map_err(|_| PortError::Permanent("ClusterStatus.cluster_id is not 16 bytes".to_owned()))?;
    let database_id: [u8; 16] = if raw.database_id.is_empty() {
        [0u8; 16]
    } else {
        raw.database_id.try_into().map_err(|_| {
            PortError::Permanent("ClusterStatus.database_id is not 16 bytes".to_owned())
        })?
    };
    let mut members = Vec::with_capacity(raw.members.len());
    for member in raw.members {
        let hold: [u8; 16] = if member.registration_hold.is_empty() {
            [0u8; 16]
        } else {
            member.registration_hold.try_into().map_err(|_| {
                PortError::Permanent("ClusterMember.registration_hold is not 16 bytes".to_owned())
            })?
        };
        members.push(ClusterMemberView {
            node_id: member.node_id,
            endpoint: member.endpoint,
            tls_identity: member.tls_identity,
            registration_hold: hold,
            voter: member.voter,
        });
    }
    let policy = raw.policy.map_or(
        ClusterPolicyView {
            mode: CommitAcknowledgementMode::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        },
        |p| ClusterPolicyView {
            mode: if p.mode == v1::ClusterAcknowledgementMode::Quorum as i32 {
                CommitAcknowledgementMode::Quorum
            } else {
                CommitAcknowledgementMode::Local
            },
            acknowledgement_count: p.acknowledgement_count,
            auto_failover: p.auto_failover,
        },
    );
    Ok(ClusterStatusView {
        cluster_id,
        answering_node_id: raw.node_id,
        members,
        membership_changing: raw.membership_changing,
        designated_node_id: raw.designated_node_id,
        policy,
        database_id,
        history_incarnation: raw.history_incarnation,
    })
}

fn decode_cluster_refusal(code: i32) -> ClusterRefusalKind {
    match v1::ClusterRefusal::try_from(code) {
        Ok(v1::ClusterRefusal::NotConfigured) => ClusterRefusalKind::NotConfigured,
        Ok(v1::ClusterRefusal::NotLeader) => ClusterRefusalKind::NotLeader,
        Ok(v1::ClusterRefusal::InProgress) => ClusterRefusalKind::InProgress,
        Ok(v1::ClusterRefusal::LearnerBehind) => ClusterRefusalKind::LearnerBehind,
        Ok(v1::ClusterRefusal::TargetBehind) => ClusterRefusalKind::TargetBehind,
        Ok(v1::ClusterRefusal::AlreadyInitialised) => ClusterRefusalKind::AlreadyInitialised,
        Ok(v1::ClusterRefusal::BarrierNotCovered) => ClusterRefusalKind::BarrierNotCovered,
        _ => ClusterRefusalKind::Other(code),
    }
}

fn operator_admin_grant() -> v1::CapabilityGrant {
    use v1::capability_permission::Permission;
    let unit = v1::Unit {};
    let permissions = vec![
        v1::CapabilityPermission {
            permission: Some(Permission::AdministerCapabilities(unit)),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::CreateCapability(unit)),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::ReadHealth(unit)),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::ReadStatistics(unit)),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::RevokeCapability(unit)),
        },
    ];
    v1::CapabilityGrant {
        permissions,
        ..v1::CapabilityGrant::default()
    }
}

fn materialize_trust_root(dir: &Path, pem: &str) -> Result<PathBuf, PortError> {
    let mut hasher = Sha256::new();
    hasher.update(pem.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    let path = dir.join(format!("ca-{hex}.pem"));
    if !path.exists() {
        write_protected_pem_file(&path, pem, false).map_err(|err| {
            PortError::Permanent(format!("failed to write trust root PEM: {err}"))
        })?;
    }
    Ok(path)
}

fn parse_capability_id_bytes(raw: &str) -> Result<Vec<u8>, PortError> {
    let hex: String = raw.trim().chars().filter(|ch| *ch != '-').collect();
    if hex.len() != 32 {
        return Err(PortError::Permanent(
            "invalid predecessor capability_id UUID length".to_owned(),
        ));
    }
    let mut bytes = [0u8; 16];
    for (idx, chunk) in hex.as_bytes().chunks_exact(2).enumerate() {
        let pair = std::str::from_utf8(chunk)
            .map_err(|_| PortError::Permanent("invalid UTF-8 in capability_id".to_owned()))?;
        bytes[idx] = u8::from_str_radix(pair, 16)
            .map_err(|_| PortError::Permanent("invalid hex in capability_id".to_owned()))?;
    }
    let parsed = CapabilityId::from_bytes(bytes)
        .map_err(|_| PortError::Permanent("capability_id is not a valid UUIDv7".to_owned()))?;
    Ok(parsed.into_bytes().to_vec())
}

fn current_unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
}

fn random_ten_bytes() -> Result<[u8; 10], PortError> {
    use ring::rand::SecureRandom as _;
    let rng = riffdb_config::SystemRandom::new();
    let mut bytes = [0u8; 10];
    rng.fill(&mut bytes)
        .map_err(|_| PortError::Transient("OS entropy unavailable".to_owned()))?;
    Ok(bytes)
}

fn map_client_error(err: ClientError) -> PortError {
    match err {
        ClientError::ConnectionFailure
        | ClientError::OutcomeUnknown(_)
        | ClientError::IdentifierGeneration(_) => PortError::Transient(err.to_string()),
        other => PortError::Permanent(other.to_string()),
    }
}
