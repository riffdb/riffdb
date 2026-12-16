//! Public control-plane helpers for ADR-0387 multi-node endurance clusters
//! (WP-975, ADR-0385 decision 3).
//!
//! Uses only shipped public interfaces: member CA/leaf issuance via
//! `riffdb-config`, `AdminService/GetClusterStatus` and `ChangeCluster` via
//! `RiffDbClient`, and `riffdb cluster` / `riffdb follower` CLI commands.

use super::gate::{error_code, other, request_id};
use riffdb_client_rust::{CallMetadata, RiffDbClient, v1};
use riffdb_config::{
    IssuedTlsIdentityPem, SystemRandom, TlsServerIdentity, issue_member_ca, issue_member_leaf,
};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Dedicated member CA and per-slot member leaves, kept strictly separate
/// from the application listener CA (ADR-0387 / CONTROL-PLANE-CONFIGURATION).
#[derive(Clone, Debug)]
pub struct MemberCertPaths {
    /// Directory containing `ca.pem` and per-slot `<slot>.pem` / `<slot>.key`.
    pub dir: PathBuf,
    /// Path to `ca.pem` on the host.
    pub ca_pem: PathBuf,
    /// Issuing member CA (kept in memory so replaced slots can get a fresh
    /// distinct `tls_identity` without reusing a removed member's identity).
    pub ca: IssuedTlsIdentityPem,
    /// Per-slot `(tls_identity, cert_path, key_path)`.
    pub slots: BTreeMap<String, (String, PathBuf, PathBuf)>,
}

impl MemberCertPaths {
    /// Issues a replacement member leaf for `slot` with a fresh distinct
    /// `tls_identity` (`<slot>-r<generation>.endurance.internal`) and replaces
    /// `<slot>.pem` / `<slot>.key` on disk.
    ///
    /// # Errors
    ///
    /// Fails if leaf issuance or file writes fail.
    pub fn issue_replacement_leaf(&mut self, slot: &str, generation: u32) -> io::Result<String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| other("system clock before epoch"))?
            .as_secs();
        let rng = SystemRandom::new();
        let identity_name = format!("{slot}-r{generation}.endurance.internal");
        let identity = TlsServerIdentity::parse(&identity_name)
            .map_err(|e| other(format!("member tls identity {identity_name}: {e}")))?;
        let leaf = issue_member_leaf(
            &rng,
            &self.ca,
            &identity,
            now.saturating_sub(60),
            now + 30 * 86_400,
        )
        .map_err(|e| other(format!("issue replacement member leaf for {slot}: {e}")))?;
        let cert_path = self.dir.join(format!("{slot}.pem"));
        let key_path = self.dir.join(format!("{slot}.key"));
        fs::write(&cert_path, leaf.certificate_pem().as_bytes())?;
        fs::write(&key_path, leaf.private_key_pem().as_bytes())?;
        fs::set_permissions(&cert_path, fs::Permissions::from_mode(0o644))?;
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;
        self.slots.insert(
            slot.to_owned(),
            (identity_name.clone(), cert_path, key_path),
        );
        Ok(identity_name)
    }
}

/// Issues a fresh dedicated member CA and per-slot member leaf certificates
/// (30-day validity <= 90-day product cap, `serverAuth` + `clientAuth` EKU)
/// under `dir`.
///
/// # Errors
///
/// Fails if certificate issuance or file writes fail.
pub fn issue_member_certificates(dir: &Path, slots: &[String]) -> io::Result<MemberCertPaths> {
    fs::create_dir_all(dir)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| other("system clock before epoch"))?
        .as_secs();
    let rng = SystemRandom::new();
    let ca = issue_member_ca(&rng, now.saturating_sub(60), now + 365 * 86_400)
        .map_err(|e| other(format!("issue member CA: {e}")))?;
    let ca_pem = dir.join("ca.pem");
    fs::write(&ca_pem, ca.certificate_pem().as_bytes())?;
    fs::set_permissions(&ca_pem, fs::Permissions::from_mode(0o644))?;

    let mut issued_slots = BTreeMap::new();
    for slot in slots {
        let identity_name = format!("{slot}.endurance.internal");
        let identity = TlsServerIdentity::parse(&identity_name)
            .map_err(|e| other(format!("member tls identity {identity_name}: {e}")))?;
        let leaf = issue_member_leaf(
            &rng,
            &ca,
            &identity,
            now.saturating_sub(60),
            now + 30 * 86_400,
        )
        .map_err(|e| other(format!("issue member leaf for {slot}: {e}")))?;
        let cert_path = dir.join(format!("{slot}.pem"));
        let key_path = dir.join(format!("{slot}.key"));
        fs::write(&cert_path, leaf.certificate_pem().as_bytes())?;
        fs::write(&key_path, leaf.private_key_pem().as_bytes())?;
        fs::set_permissions(&cert_path, fs::Permissions::from_mode(0o644))?;
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600))?;
        issued_slots.insert(slot.clone(), (identity_name, cert_path, key_path));
    }
    Ok(MemberCertPaths {
        dir: dir.to_path_buf(),
        ca_pem,
        ca,
        slots: issued_slots,
    })
}

/// Runs a shipped `riffdb` CLI subcommand against `endpoint` with JSON output,
/// returning the parsed `result` object or a typed error message.
///
/// # Errors
///
/// Fails if the process cannot run or exits non-zero.
pub fn run_riffdb_cli(
    riffdb_bin: &Path,
    endpoint: &str,
    trust_root: &Path,
    server_name: &str,
    credential_file: &Path,
    database: &str,
    args: &[&str],
) -> io::Result<serde_json::Value> {
    let output = Command::new(riffdb_bin)
        .env_clear()
        .args([
            "--output",
            "json",
            "--endpoint",
            endpoint,
            "--tls-trust-root",
            trust_root
                .to_str()
                .ok_or_else(|| other("trust root utf8"))?,
            "--tls-server-name",
            server_name,
            "--database",
            database,
            "--credential-file",
            credential_file
                .to_str()
                .ok_or_else(|| other("credential utf8"))?,
        ])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        let code = serde_json::from_str::<serde_json::Value>(&stdout)
            .ok()
            .and_then(|v| v["error"]["code"].as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("exit={:?} stderr={}", output.status.code(), stderr.trim()));
        return Err(other(format!("riffdb {} failed: {code}", args.join(" "))));
    }
    let parsed: serde_json::Value = serde_json::from_str(&stdout).map_err(|_| {
        other(format!(
            "riffdb {} returned non-JSON stdout",
            args.join(" ")
        ))
    })?;
    Ok(parsed["result"].clone())
}

/// Queries `GetClusterStatus` via `RiffDbClient`.
///
/// # Errors
///
/// Fails if the RPC fails or the server returns a typed refusal.
pub async fn get_cluster_status(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> io::Result<v1::ClusterStatus> {
    let response = client
        .get_cluster_status(
            v1::GetClusterStatusRequest {
                request_id: request_id()?,
            },
            admin,
        )
        .await
        .map_err(|e| other(format!("get_cluster_status: {}", error_code(&e))))?;
    match response.result {
        Some(v1::get_cluster_status_response::Result::Status(status)) => Ok(status),
        Some(v1::get_cluster_status_response::Result::Refused(code)) => Err(other(format!(
            "get_cluster_status refused: {:?}",
            v1::ClusterRefusal::try_from(code).ok()
        ))),
        None => Err(other("get_cluster_status returned empty result")),
    }
}

/// Submits one `ChangeClusterRequest` and returns the resulting `ClusterStatus`
/// or the typed `ClusterRefusal`.
///
/// # Errors
///
/// Fails on transport or client errors.
pub async fn change_cluster(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    change: v1::change_cluster_request::Change,
) -> io::Result<Result<v1::ClusterStatus, v1::ClusterRefusal>> {
    let response = client
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id: request_id()?,
                change: Some(change),
            },
            admin,
        )
        .await
        .map_err(|e| other(format!("change_cluster: {}", error_code(&e))))?;
    match response.result {
        Some(v1::change_cluster_response::Result::Changed(status)) => Ok(Ok(status)),
        Some(v1::change_cluster_response::Result::Refused(code)) => Ok(Err(
            v1::ClusterRefusal::try_from(code).unwrap_or(v1::ClusterRefusal::Unspecified),
        )),
        None => Err(other("change_cluster returned empty result")),
    }
}

/// Retries a cluster mutation while the cluster is settling (transient
/// `NotLeader`, `MembershipChanging`, or `StorageUnavailable`) up to `timeout`.
///
/// # Errors
///
/// Fails if a non-retryable refusal or timeout occurs.
pub async fn change_cluster_settled(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    change: v1::change_cluster_request::Change,
    timeout: Duration,
) -> io::Result<v1::ClusterStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        match change_cluster(client, admin, change.clone()).await {
            Ok(Ok(status)) => {
                if let v1::change_cluster_request::Change::SwitchoverTo(target_id) = change
                    && status.designated_node_id != target_id
                    && Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                return Ok(status);
            }
            Ok(Err(refusal))
                if Instant::now() < deadline
                    && matches!(
                        refusal,
                        v1::ClusterRefusal::NotLeader
                            | v1::ClusterRefusal::InProgress
                            | v1::ClusterRefusal::NotConfigured
                            | v1::ClusterRefusal::LearnerBehind
                            | v1::ClusterRefusal::TargetBehind
                    ) => {}
            Ok(Err(refusal)) => {
                return Err(other(format!("change_cluster refused: {refusal:?}")));
            }
            Err(_) if Instant::now() < deadline => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

/// Polls a set of candidate `(slot, client_endpoint)` peers until one reports
/// itself as the applied `designated_node_id` (optionally excluding `avoid_slot`
/// or requiring a `designated_node_id != old_designee`).
///
/// # Errors
///
/// Fails if no member reports a matching designee before `timeout`.
pub async fn wait_for_designee<F, Fut>(
    slots: &[String],
    mut connect: F,
    admin: &CallMetadata,
    timeout: Duration,
) -> io::Result<(String, v1::ClusterStatus)>
where
    F: FnMut(&str) -> Fut,
    Fut: std::future::Future<Output = io::Result<RiffDbClient>>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        for slot in slots {
            if let Ok(Ok(mut client)) =
                tokio::time::timeout(Duration::from_secs(2), connect(slot)).await
                && let Ok(Ok(status)) = tokio::time::timeout(
                    Duration::from_secs(2),
                    get_cluster_status(&mut client, admin),
                )
                .await
                && status.designated_node_id != 0
                && status.node_id == status.designated_node_id
            {
                return Ok((slot.clone(), status));
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err(other(
        "no cluster member reported an applied designation before timeout",
    ))
}
