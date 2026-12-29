//! `RiffDBDatabase` reconciler: loopback managed bootstrap vs external Secrets,
//! lineage-preserving automatic credential rotation (`rotates_capability_id`),
//! authenticated health observation, and per-database `EndpointSlice` routing
//! (`ADR-0443` Decision 2).

use std::collections::BTreeMap;
use std::fmt;

use serde::Deserialize;
use zeroize::Zeroizing;

use crate::crd::{
    ClusterMode, DatabaseBootstrapMode, RiffDBCluster, RiffDBDatabase, RiffDBDatabaseStatus,
};
use crate::ports::{
    Clock, KubeStore, PortError, RiffDbAdminPort, RiffDbDialTarget, build_secret, read_secret_utf8,
};
use crate::reconcile::endpoints::{EndpointBackend, reconcile_database_endpoints};
use crate::reconcile::make_condition;
use crate::reconcile::standalone::CONTAINER_RIFFDBD;
use crate::tls::{KEY_APP_CA_CERT, cluster_labels, instance_app_tls_secret_name};

/// Secret key storing the operator bearer credential.
pub const KEY_OPERATOR_CREDENTIAL: &str = "credential";
/// Secret key storing the current operator capability UUIDv7 identifier (for rotation lineage).
pub const KEY_CAPABILITY_ID: &str = "capability_id";
/// Secret key storing the capability expiration Unix timestamp in seconds.
pub const KEY_EXPIRES_AT_UNIX: &str = "expires_at_unix";

/// Errors emitted while reconciling one `RiffDBDatabase`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DatabaseReconcileError {
    /// Spec failed structural or cluster-mode validation.
    Validation(String),
    /// Parent cluster is missing required TLS trust root or running primary Pod.
    ClusterNotReady(String),
    /// Loopback managed bootstrap failed.
    BootstrapFailed(String),
    /// External operator Secret is missing or malformed.
    MissingExternalCredential(String),
    /// Underlying Kubernetes or RiffDB admin port error.
    Port(PortError),
}

impl fmt::Display for DatabaseReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(formatter, "database validation failed: {msg}"),
            Self::ClusterNotReady(msg) => write!(formatter, "parent cluster not ready: {msg}"),
            Self::BootstrapFailed(msg) => write!(formatter, "loopback bootstrap failed: {msg}"),
            Self::MissingExternalCredential(msg) => {
                write!(formatter, "external operator credential missing: {msg}")
            }
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for DatabaseReconcileError {}

impl From<PortError> for DatabaseReconcileError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

#[derive(Deserialize)]
struct BootstrapCliEnvelope {
    ok: bool,
    result: Option<BootstrapCliResult>,
    #[serde(default)]
    bearer_token: Option<String>,
}

#[derive(Deserialize)]
struct BootstrapCliTransition {
    #[serde(default)]
    capability_id: Option<String>,
}

#[derive(Deserialize)]
struct BootstrapCliResult {
    status: String,
    #[serde(default)]
    capability_id: Option<String>,
    #[serde(default)]
    transition: Option<BootstrapCliTransition>,
    #[serde(default)]
    bearer_token: Option<String>,
    #[serde(default)]
    expires_at_unix: Option<u64>,
}

/// Reconciles one `RiffDBDatabase` against its parent `RiffDBCluster`.
///
/// Enforces:
/// - `bootstrap.mode == managed`: checks existing Secret first; if absent,
///   invokes loopback `riffdb capability bootstrap --operator` inside the
///   designated primary Pod (preserving `riffdbd`'s loopback-only invariant)
///   and writes the resulting bearer into `spec.bootstrap.operatorSecretName`
///   without ever logging secret bytes.
/// - `bootstrap.mode == external`: reads the user-managed Secret without
///   invoking `pods/exec`.
/// - `credentialRotation.enabled == true`: executes **successor -> prove ->
///   switch Secret -> revoke predecessor** using `rotates_capability_id` when
///   `now + renewBeforeSeconds >= expires_at_unix`.
/// - Updates `<db>-primary` and `<db>-followers` Services and `EndpointSlice`s.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_database(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    database: &RiffDBDatabase,
    primary_backend: Option<&EndpointBackend>,
    follower_backends: &[EndpointBackend],
) -> Result<RiffDBDatabaseStatus, DatabaseReconcileError> {
    let namespace = database.metadata.namespace.as_deref().unwrap_or("default");
    let db_cr_name = database.metadata.name.as_deref().ok_or_else(|| {
        DatabaseReconcileError::Validation("database missing metadata.name".to_owned())
    })?;
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        DatabaseReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let observed_gen = database.metadata.generation;

    database
        .spec
        .validate()
        .map_err(|err| DatabaseReconcileError::Validation(err.to_string()))?;
    database
        .spec
        .validate_for_cluster_mode(cluster.spec.topology.mode)
        .map_err(|err| DatabaseReconcileError::Validation(err.to_string()))?;

    // 1. Always reconcile selector-less Services & EndpointSlices first.
    //    When `spec.suspended` is true, withdraw all public EndpointSlice addresses
    //    while preserving data, Raft membership, and credentials (`ADR-0445` Decision 3).
    let (effective_primary, effective_followers): (Option<&EndpointBackend>, &[EndpointBackend]) =
        if database.spec.suspended {
            (None, &[])
        } else {
            (primary_backend, follower_backends)
        };
    let (primary_svc, followers_svc) = reconcile_database_endpoints(
        store,
        namespace,
        cluster_name,
        db_cr_name,
        cluster.spec.listener.port,
        effective_primary,
        effective_followers,
    )
    .await?;

    if database.spec.suspended {
        let status = RiffDBDatabaseStatus {
            ready: false,
            observed_generation: observed_gen,
            database_id: database.status.as_ref().and_then(|s| s.database_id.clone()),
            history_incarnation: database.status.as_ref().and_then(|s| s.history_incarnation),
            designated_primary_instance: primary_backend.map(|p| p.pod_name.clone()),
            primary_service_name: Some(primary_svc),
            followers_service_name: Some(followers_svc),
            conditions: vec![
                make_condition(
                    clock,
                    "Ready",
                    false,
                    "Suspended",
                    "database traffic suspended via spec.suspended=true; data and Raft membership preserved",
                    observed_gen,
                ),
                make_condition(
                    clock,
                    "Suspended",
                    true,
                    "OperatorSuspended",
                    "public EndpointSlice addresses withdrawn",
                    observed_gen,
                ),
            ],
        };
        store
            .patch_database_status(namespace, db_cr_name, status.clone())
            .await?;
        return Ok(status);
    }

    let Some(primary) = primary_backend else {
        let status = RiffDBDatabaseStatus {
            ready: false,
            observed_generation: observed_gen,
            database_id: database.status.as_ref().and_then(|s| s.database_id.clone()),
            history_incarnation: database.status.as_ref().and_then(|s| s.history_incarnation),
            designated_primary_instance: None,
            primary_service_name: Some(primary_svc),
            followers_service_name: Some(followers_svc),
            conditions: vec![make_condition(
                clock,
                "Ready",
                false,
                "NoDesignatedPrimary",
                "waiting for cluster primary instance",
                observed_gen,
            )],
        };
        store
            .patch_database_status(namespace, db_cr_name, status.clone())
            .await?;
        return Ok(status);
    };

    // 2. Load cluster App CA PEM so gRPC admin calls verify TLS strictly.
    let app_tls_secret_name = match cluster.spec.tls.mode {
        crate::crd::ClusterTlsMode::External => cluster
            .spec
            .tls
            .external
            .as_ref()
            .map(|ext| ext.application_secret_ref.clone())
            .unwrap_or_else(|| instance_app_tls_secret_name(&primary.pod_name)),
        _ => instance_app_tls_secret_name(&primary.pod_name),
    };
    let app_tls_secret = store
        .get_secret(namespace, &app_tls_secret_name)
        .await?
        .ok_or_else(|| {
            DatabaseReconcileError::ClusterNotReady(format!(
                "application TLS Secret '{app_tls_secret_name}' not ready"
            ))
        })?;
    let trust_root_pem = read_secret_utf8(&app_tls_secret, KEY_APP_CA_CERT)
        .or_else(|| read_secret_utf8(&app_tls_secret, "ca.crt"))
        .ok_or_else(|| {
            DatabaseReconcileError::ClusterNotReady(format!(
                "application TLS Secret '{app_tls_secret_name}' missing trust root CA"
            ))
        })?;

    // 3. Ensure operator credential Secret exists (managed loopback bootstrap, initAgent, or external).
    let Some((mut bearer_token, mut capability_id, mut expires_at_unix)) =
        ensure_operator_credential(
            store,
            clock,
            namespace,
            cluster_name,
            cluster,
            database,
            primary,
        )
        .await?
    else {
        let status = RiffDBDatabaseStatus {
            ready: false,
            observed_generation: observed_gen,
            database_id: database.status.as_ref().and_then(|s| s.database_id.clone()),
            history_incarnation: database.status.as_ref().and_then(|s| s.history_incarnation),
            designated_primary_instance: Some(primary.pod_name.clone()),
            primary_service_name: Some(primary_svc),
            followers_service_name: Some(followers_svc),
            conditions: vec![make_condition(
                clock,
                "Ready",
                false,
                "AwaitingInitAgentBootstrap",
                format!(
                    "waiting for in-pod loopback bootstrap-agent to populate Secret '{}'",
                    database.spec.bootstrap.operator_secret_name
                ),
                observed_gen,
            )],
        };
        store
            .patch_database_status(namespace, db_cr_name, status.clone())
            .await?;
        return Ok(status);
    };

    let dial_dns = match cluster.spec.topology.mode {
        ClusterMode::Standalone => format!("{cluster_name}.{namespace}.svc"),
        ClusterMode::Raft => {
            format!(
                "{}.{cluster_name}-members.{namespace}.svc",
                primary.pod_name
            )
        }
    };
    let mut dial_target = RiffDbDialTarget {
        endpoint: format!("https://{dial_dns}:{}", cluster.spec.listener.port),
        tls_server_name: dial_dns,
        trust_root_pem,
        database_alias: database.spec.alias.clone(),
        bearer_token: bearer_token.clone(),
    };

    // 4. Perform lineage-preserving automatic credential rotation when inside renew window:
    //    successor -> prove -> switch Secret -> revoke predecessor.
    let rot = &database.spec.bootstrap.credential_rotation;
    let now = clock.now_unix_seconds();
    if rot.enabled
        && let (Some(pred_cap_id), Some(exp)) = (capability_id.clone(), expires_at_unix)
        && now.saturating_add(rot.renew_before_seconds) >= exp
    {
        let rotated = admin
            .rotate_operator_capability(
                &dial_target,
                &pred_cap_id,
                &cluster.spec.listener.audience,
                rot.lifetime_seconds,
            )
            .await?;

        // Prove successor BEFORE switching Secret or revoking predecessor.
        let mut successor_target = dial_target.clone();
        successor_target.bearer_token = rotated.bearer_token.clone();
        let successor_health = admin.authenticated_health(&successor_target).await?;
        if !successor_health.ready {
            return Err(DatabaseReconcileError::Port(PortError::Transient(
                "rotated successor credential did not prove ready; retaining predecessor"
                    .to_owned(),
            )));
        }

        // Switch Secret atomically to successor.
        let updated_secret = build_operator_secret(
            namespace,
            cluster_name,
            db_cr_name,
            &database.spec.bootstrap.operator_secret_name,
            &rotated.bearer_token,
            Some(&rotated.capability_id),
            Some(rotated.expires_at_unix_seconds),
        );
        store.upsert_secret(namespace, updated_secret).await?;

        // Revoke predecessor with reason `replaced` using the proven successor.
        admin
            .revoke_replaced_capability(&successor_target, &pred_cap_id)
            .await?;

        bearer_token = rotated.bearer_token;
        capability_id = Some(rotated.capability_id);
        expires_at_unix = Some(rotated.expires_at_unix_seconds);
        dial_target.bearer_token = bearer_token;
        let _ = (&capability_id, &expires_at_unix);
    }

    // 5. Query authenticated health for this database alias.
    let health = admin.authenticated_health(&dial_target).await?;
    let status = RiffDBDatabaseStatus {
        ready: health.ready,
        observed_generation: observed_gen,
        database_id: health.database_id,
        history_incarnation: health.history_incarnation,
        designated_primary_instance: Some(primary.pod_name.clone()),
        primary_service_name: Some(primary_svc),
        followers_service_name: Some(followers_svc),
        conditions: vec![make_condition(
            clock,
            "Ready",
            health.ready,
            if health.ready {
                "AuthenticatedHealthReady"
            } else {
                "DatabaseNotReady"
            },
            if health.ready {
                format!(
                    "database '{}' ready on {}",
                    database.spec.alias, primary.pod_name
                )
            } else {
                format!(
                    "database '{}' reported non-ready on {}",
                    database.spec.alias, primary.pod_name
                )
            },
            observed_gen,
        )],
    };

    store
        .patch_database_status(namespace, db_cr_name, status.clone())
        .await?;
    Ok(status)
}

async fn ensure_operator_credential(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    namespace: &str,
    cluster_name: &str,
    cluster: &RiffDBCluster,
    database: &RiffDBDatabase,
    primary: &EndpointBackend,
) -> Result<Option<(Zeroizing<String>, Option<String>, Option<u64>)>, DatabaseReconcileError> {
    let secret_name = &database.spec.bootstrap.operator_secret_name;
    let db_cr_name = database
        .metadata
        .name
        .as_deref()
        .unwrap_or(&database.spec.alias);

    if let Some(existing) = store.get_secret(namespace, secret_name).await? {
        let token = read_secret_utf8(&existing, KEY_OPERATOR_CREDENTIAL)
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| {
                DatabaseReconcileError::MissingExternalCredential(format!(
                    "Secret '{secret_name}' missing non-empty '{KEY_OPERATOR_CREDENTIAL}' key"
                ))
            })?;
        let cap_id = read_secret_utf8(&existing, KEY_CAPABILITY_ID);
        let exp = read_secret_utf8(&existing, KEY_EXPIRES_AT_UNIX)
            .and_then(|raw| raw.trim().parse::<u64>().ok());
        return Ok(Some((Zeroizing::new(token), cap_id, exp)));
    }

    match database.spec.bootstrap.mode {
        DatabaseBootstrapMode::External => Err(DatabaseReconcileError::MissingExternalCredential(
            format!("bootstrap.mode=external requires pre-created Secret '{secret_name}'"),
        )),
        DatabaseBootstrapMode::InitAgent => {
            // Zero-pods/exec mode (`ADR-0445` Decision 4): never invoke `exec_in_pod`.
            Ok(None)
        }
        DatabaseBootstrapMode::Managed => {
            let lifetime = database.spec.bootstrap.credential_rotation.lifetime_seconds;
            let recovery_file = format!(
                "/var/lib/riffdb/data/.bootstrap-{}.credential",
                database.spec.alias
            );
            let bearer_file = format!(
                "/var/lib/riffdb/data/.bootstrap-{}.bearer",
                database.spec.alias
            );
            // Runs strictly over loopback inside the riffdbd pod (`MULTIPLE-DATABASES.md`)
            // and never passes `--force` so reruns remain idempotent and never clobber authority.
            // If the recovery document already exists from an earlier interrupted run, replays
            // via `--bootstrap-file` rather than minting a conflicting capability.
            let script = format!(
                "set -eu; \
                 if [ -f '{recovery_file}' ]; then \
                   mode_flag='--bootstrap-file'; \
                 else \
                   mode_flag='--generate'; \
                 fi; \
                 rm -f '{bearer_file}'; \
                 out=\"$(riffdb --output json --endpoint https://127.0.0.1:{} --tls-trust-root /run/riffdb-protected/riffdb-ca.pem --database '{}' capability bootstrap --operator --audience '{}' --lifetime-seconds {} \"$mode_flag\" '{recovery_file}' --bearer-output '{bearer_file}')\"; \
                 tok=\"$(tr -d '\\r\\n' < '{bearer_file}')\"; \
                 rm -f '{bearer_file}'; \
                 printf '%s\\n%s\\n' \"$out\" \"$tok\"",
                cluster.spec.listener.port,
                database.spec.alias,
                cluster.spec.listener.audience,
                lifetime,
            );
            let command = vec!["/bin/sh".to_owned(), "-c".to_owned(), script];
            let output = store
                .exec_in_pod(namespace, &primary.pod_name, CONTAINER_RIFFDBD, command)
                .await?;
            if output.exit_code != 0 {
                let reason_code = output
                    .stdout
                    .lines()
                    .next()
                    .and_then(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .and_then(|val| {
                        val.get("error")
                            .and_then(|e| e.get("code"))
                            .and_then(|c| c.as_str())
                            .map(ToOwned::to_owned)
                    });
                let detail = match reason_code {
                    Some(code) => format!(
                        "loopback capability bootstrap exited with code {} (error.code={code})",
                        output.exit_code
                    ),
                    None => format!(
                        "loopback capability bootstrap exited with code {}",
                        output.exit_code
                    ),
                };
                return Err(DatabaseReconcileError::BootstrapFailed(detail));
            }
            let mut lines = output.stdout.lines();
            let json_line = lines.next().unwrap_or_default().trim();
            let trailing_token = lines
                .next()
                .map(str::trim)
                .filter(|tok| !tok.is_empty())
                .map(ToOwned::to_owned);
            let parsed: BootstrapCliEnvelope = serde_json::from_str(json_line).map_err(|_| {
                DatabaseReconcileError::BootstrapFailed(
                    "loopback bootstrap output was not valid JSON envelope".to_owned(),
                )
            })?;
            let result = parsed.result.filter(|_| parsed.ok).ok_or_else(|| {
                DatabaseReconcileError::BootstrapFailed(
                    "loopback bootstrap returned ok=false".to_owned(),
                )
            })?;
            if result.status != "created" && result.status != "replayed" {
                return Err(DatabaseReconcileError::BootstrapFailed(format!(
                    "unexpected bootstrap status '{}'; inspect server state before retrying",
                    result.status
                )));
            }
            let bearer = trailing_token
                .or(result.bearer_token)
                .or(parsed.bearer_token)
                .filter(|tok| !tok.trim().is_empty())
                .ok_or_else(|| {
                    DatabaseReconcileError::BootstrapFailed(
                        "bootstrap response omitted bearer_token".to_owned(),
                    )
                })?;
            let cap_id = result
                .capability_id
                .or_else(|| result.transition.and_then(|t| t.capability_id));
            let expires_at = result
                .expires_at_unix
                .or_else(|| Some(clock.now_unix_seconds().saturating_add(lifetime)));
            let secret = build_operator_secret(
                namespace,
                cluster_name,
                db_cr_name,
                secret_name,
                &bearer,
                cap_id.as_deref(),
                expires_at,
            );
            store.upsert_secret(namespace, secret).await?;
            Ok(Some((Zeroizing::new(bearer), cap_id, expires_at)))
        }
    }
}

fn build_operator_secret(
    namespace: &str,
    cluster_name: &str,
    db_cr_name: &str,
    secret_name: &str,
    bearer: &str,
    capability_id: Option<&str>,
    expires_at_unix: Option<u64>,
) -> k8s_openapi::api::core::v1::Secret {
    let mut labels = cluster_labels(cluster_name, "operator-credential");
    labels.insert("riffdb.dev/database".to_owned(), db_cr_name.to_owned());

    let mut entries = BTreeMap::new();
    entries.insert(
        KEY_OPERATOR_CREDENTIAL.to_owned(),
        bearer.as_bytes().to_vec(),
    );
    if let Some(cap_id) = capability_id {
        entries.insert(KEY_CAPABILITY_ID.to_owned(), cap_id.as_bytes().to_vec());
    }
    if let Some(exp) = expires_at_unix {
        entries.insert(KEY_EXPIRES_AT_UNIX.to_owned(), exp.to_string().into_bytes());
    }
    build_secret(namespace, secret_name, labels, entries)
}
