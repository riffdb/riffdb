//! Deterministic `riffdbd.toml` and probe config rendering with immutable
//! per-database field drift detection (`ADR-0063`, `ADR-0443`).

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use sha2::{Digest as _, Sha256};

use crate::crd::{ClusterMode, RiffDBClusterSpec, RiffDBDatabaseSpec};
use crate::validation::{MAX_RAFT_DATABASES, MAX_STANDALONE_DATABASES};

/// Maximum serialized `riffdbd.toml` document size enforced by `riffdbd` (`MULTIPLE-DATABASES.md`).
pub const MAX_CONFIG_DOCUMENT_BYTES: usize = 512 * 1024;

/// ConfigMap annotation storing canonical per-database immutable-field fingerprints.
pub const ANNOTATION_DB_FINGERPRINTS: &str = "riffdb.dev/database-fingerprints";

/// Errors produced when rendering or validating a `riffdbd.toml` ConfigMap update.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigRenderError {
    /// More than 512 databases assigned to one standalone pool.
    DatabaseLimitExceeded {
        /// Observed database count.
        count: usize,
        /// Maximum permitted count.
        limit: usize,
    },
    /// Two `RiffDBDatabase` CRs claimed the same canonical alias inside one cluster.
    DuplicateDatabaseAlias(String),
    /// An already-open database changed an immutable setting (`path`, `projections_root`, or `outbox`).
    ImmutableDatabaseFieldChanged {
        /// Database alias whose immutable settings drifted.
        alias: String,
    },
    /// Rendered configuration exceeded `MAX_CONFIG_DOCUMENT_BYTES`.
    ConfigDocumentTooLarge {
        /// Actual rendered byte count.
        bytes: usize,
    },
}

impl fmt::Display for ConfigRenderError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DatabaseLimitExceeded { count, limit } => {
                write!(
                    formatter,
                    "cluster database count {count} exceeds limit {limit}"
                )
            }
            Self::DuplicateDatabaseAlias(alias) => {
                write!(formatter, "duplicate database alias '{alias}' in cluster")
            }
            Self::ImmutableDatabaseFieldChanged { alias } => write!(
                formatter,
                "retained database '{alias}' changed an immutable setting (outbox/path/projections_root); restart-gated migration required"
            ),
            Self::ConfigDocumentTooLarge { bytes } => write!(
                formatter,
                "rendered riffdbd.toml size {bytes} bytes exceeds {MAX_CONFIG_DOCUMENT_BYTES}-byte limit"
            ),
        }
    }
}

impl std::error::Error for ConfigRenderError {}

/// Rendered ConfigMap files and immutable fingerprint table for one cluster/instance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RenderedServerConfig {
    /// Contents of `/etc/riffdb/riffdbd.toml`.
    pub riffdbd_toml: String,
    /// Contents of `/etc/riffdb/liveness.toml` (payload-free pre-bootstrap health check).
    pub liveness_toml: String,
    /// Canonical JSON map of `alias -> sha256_hex` for immutable database fields.
    pub database_fingerprints_json: String,
}

/// Computes the canonical immutable-field fingerprint for one database entry.
///
/// Mirrors `riffdbd`'s online reload `retained_database_changed` check (`MULTIPLE-DATABASES.md`,
/// `ADR-0445` Decision 2): `path`, `backup_root`, `projections_root`, `environment`,
/// `outbox`, `extent_profile`, `max_blocking_operations`, `blocking_worker_threads`,
/// `max_coordinator_capacity`, and `idle_hibernate_seconds` cannot change online without a
/// restart, while soft limits (`max_storage_bytes`, `max_write_rps`, `write_burst`,
/// `max_read_rps`, `read_burst`) reload online without tripping drift.
#[must_use]
pub fn immutable_database_fingerprint(db: &RiffDBDatabaseSpec) -> String {
    let mut hasher = Sha256::new();
    hasher.update(db.alias.as_bytes());
    hasher.update(b"|");
    hasher.update(db.environment.as_bytes());
    hasher.update(b"|");
    hasher.update(if db.outbox.enabled { b"1" } else { b"0" });
    hasher.update(b"|");
    hasher.update(db.outbox.quota_encoded_bytes.to_be_bytes());
    hasher.update(b"|");
    hasher.update(
        db.limits
            .extent_profile
            .unwrap_or_default()
            .as_toml_str()
            .as_bytes(),
    );
    hasher.update(b"|");
    hasher.update(
        db.limits
            .cache_profile
            .unwrap_or_default()
            .as_toml_str()
            .as_bytes(),
    );
    hasher.update(b"|");
    hasher.update(db.limits.max_blocking_operations.unwrap_or(0).to_be_bytes());
    hasher.update(b"|");
    hasher.update(db.limits.blocking_worker_threads.unwrap_or(0).to_be_bytes());
    hasher.update(b"|");
    hasher.update(
        db.limits
            .max_coordinator_capacity
            .unwrap_or(0)
            .to_be_bytes(),
    );
    hasher.update(b"|");
    hasher.update(db.limits.idle_hibernate_seconds.unwrap_or(0).to_be_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Renders a standalone multi-database `riffdbd.toml` (`1..=512` `[databases.<alias>]` tables)
/// and verifies no retained open database mutated an immutable field online.
pub fn render_standalone_config(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    databases: &[&RiffDBDatabaseSpec],
    previous_fingerprints: Option<&BTreeMap<String, String>>,
) -> Result<RenderedServerConfig, ConfigRenderError> {
    if databases.len() > MAX_STANDALONE_DATABASES {
        return Err(ConfigRenderError::DatabaseLimitExceeded {
            count: databases.len(),
            limit: MAX_STANDALONE_DATABASES,
        });
    }

    let mut ordered: BTreeMap<&str, &RiffDBDatabaseSpec> = BTreeMap::new();
    for db in databases {
        if ordered.insert(db.alias.as_str(), *db).is_some() {
            return Err(ConfigRenderError::DuplicateDatabaseAlias(db.alias.clone()));
        }
    }

    let mut fingerprints = BTreeMap::new();
    for (alias, db) in &ordered {
        let fp = immutable_database_fingerprint(db);
        if let Some(prev) = previous_fingerprints.and_then(|map| map.get(*alias))
            && prev != &fp
        {
            return Err(ConfigRenderError::ImmutableDatabaseFieldChanged {
                alias: (*alias).to_owned(),
            });
        }
        fingerprints.insert((*alias).to_owned(), fp);
    }

    let service_dns = format!("{cluster_name}.{namespace}.svc");
    let public_endpoint = format!("https://{service_dns}:{}", spec.listener.port);

    let mut toml = String::with_capacity(2048);
    let _ = writeln!(toml, "[server]");
    let _ = writeln!(toml, "audience = {:?}", spec.listener.audience);
    let _ = writeln!(
        toml,
        "capability_keys = \"/run/riffdb-protected/capability.keys\""
    );
    let _ = writeln!(
        toml,
        "idempotency_keys = \"/run/riffdb-protected/idempotency.keys\""
    );
    if spec.telemetry.metrics.enabled {
        let _ = writeln!(
            toml,
            "metrics_listen = \"127.0.0.1:{}\"",
            spec.telemetry.metrics.port
        );
    }
    if spec.telemetry.flight_recorder.enabled {
        let _ = writeln!(
            toml,
            "telemetry_flight_recorder = \"/var/lib/riffdb/data/telemetry-flight.ndjson\""
        );
        let _ = writeln!(
            toml,
            "telemetry_flight_interval_ms = {}",
            spec.telemetry.flight_recorder.interval_milliseconds
        );
    }

    if let Some(mcp) = spec.listener.mcp.as_ref().filter(|l| l.enabled)
        && !mcp.allowed_origins.is_empty()
    {
        let _ = writeln!(toml, "mcp_origins = {:?}", mcp.allowed_origins);
    }

    append_logging_and_listener(&mut toml, spec, &service_dns, &public_endpoint);

    for (alias, db) in &ordered {
        let _ = writeln!(toml);
        let _ = writeln!(toml, "[databases.{alias}]");
        let _ = writeln!(toml, "path = \"/var/lib/riffdb/data/{alias}.redb\"");
        let _ = writeln!(toml, "backup_root = \"/var/lib/riffdb/backups/{alias}\"");
        let _ = writeln!(
            toml,
            "projections_root = \"/var/lib/riffdb/data/projections/{alias}\""
        );
        let _ = writeln!(toml, "environment = {:?}", db.environment);

        if db.outbox.enabled {
            let _ = writeln!(toml);
            let _ = writeln!(toml, "[databases.{alias}.outbox]");
            let _ = writeln!(toml, "kind = \"durable_local\"");
            let _ = writeln!(toml, "directory = \"/var/lib/riffdb/data/outbox/{alias}\"");
            let _ = writeln!(
                toml,
                "quota_encoded_bytes = {}",
                db.outbox.quota_encoded_bytes
            );
        }

        append_database_limits(&mut toml, alias, &db.limits);

        for archive in &db.archives {
            let _ = writeln!(toml);
            let _ = writeln!(toml, "[[databases.{alias}.maintenance.archives]]");
            let _ = writeln!(toml, "name = {:?}", archive.name);
            let _ = writeln!(
                toml,
                "directory = \"/var/lib/riffdb/backups/{alias}/archives/{}\"",
                archive.name
            );
        }
    }

    if toml.len() > MAX_CONFIG_DOCUMENT_BYTES {
        return Err(ConfigRenderError::ConfigDocumentTooLarge { bytes: toml.len() });
    }

    let first_alias = ordered.keys().next().copied();
    let liveness_toml = render_liveness_toml(spec.listener.port, first_alias);
    let database_fingerprints_json =
        serde_json::to_string(&fingerprints).unwrap_or_else(|_| "{}".to_owned());

    Ok(RenderedServerConfig {
        riffdbd_toml: toml,
        liveness_toml,
        database_fingerprints_json,
    })
}

/// Renders a single-database Raft member `riffdbd.toml` (`ADR-0387`, `ADR-0393`, `ADR-0414`).
pub fn render_raft_member_config(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    database: &RiffDBDatabaseSpec,
    instance_name: &str,
    is_joiner: bool,
    has_member_crl: bool,
) -> Result<RenderedServerConfig, ConfigRenderError> {
    let mut join_files = BTreeMap::new();
    if is_joiner {
        join_files.insert(
            database.alias.clone(),
            "/run/riffdb-protected/cluster-join.json".to_owned(),
        );
    }
    render_raft_member_configs(
        namespace,
        cluster_name,
        spec,
        &[database],
        instance_name,
        is_joiner,
        has_member_crl,
        &join_files,
        None,
    )
}

/// Renders a multi-database Raft member `riffdbd.toml` (`1..=512` databases
/// sharing one validated mTLS cluster listener, `ADR-0444`).
#[allow(clippy::too_many_arguments)]
pub fn render_raft_member_configs(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    databases: &[&RiffDBDatabaseSpec],
    instance_name: &str,
    is_joiner: bool,
    has_member_crl: bool,
    join_file_paths_by_alias: &BTreeMap<String, String>,
    previous_fingerprints: Option<&BTreeMap<String, String>>,
) -> Result<RenderedServerConfig, ConfigRenderError> {
    debug_assert_eq!(spec.topology.mode, ClusterMode::Raft);
    if databases.len() > MAX_RAFT_DATABASES {
        return Err(ConfigRenderError::DatabaseLimitExceeded {
            count: databases.len(),
            limit: MAX_RAFT_DATABASES,
        });
    }

    let mut ordered: BTreeMap<&str, &RiffDBDatabaseSpec> = BTreeMap::new();
    for db in databases {
        if ordered.insert(db.alias.as_str(), *db).is_some() {
            return Err(ConfigRenderError::DuplicateDatabaseAlias(db.alias.clone()));
        }
    }

    let mut fingerprints = BTreeMap::new();
    for (alias, db) in &ordered {
        let fp = immutable_database_fingerprint(db);
        if let Some(prev) = previous_fingerprints.and_then(|map| map.get(*alias))
            && prev != &fp
        {
            return Err(ConfigRenderError::ImmutableDatabaseFieldChanged {
                alias: (*alias).to_owned(),
            });
        }
        fingerprints.insert((*alias).to_owned(), fp);
    }

    let member_dns = format!("{instance_name}.{cluster_name}-members.{namespace}.svc");
    let public_endpoint = format!("https://{member_dns}:{}", spec.listener.port);

    let mut toml = String::with_capacity(2048 * ordered.len().max(1));
    let _ = writeln!(toml, "[server]");
    if is_joiner {
        let _ = writeln!(toml, "mode = \"follower\"");
    }
    let _ = writeln!(toml, "audience = {:?}", spec.listener.audience);
    let _ = writeln!(
        toml,
        "capability_keys = \"/run/riffdb-protected/capability.keys\""
    );
    let _ = writeln!(
        toml,
        "idempotency_keys = \"/run/riffdb-protected/idempotency.keys\""
    );
    if spec.telemetry.metrics.enabled {
        let _ = writeln!(
            toml,
            "metrics_listen = \"127.0.0.1:{}\"",
            spec.telemetry.metrics.port
        );
    }
    if spec.telemetry.flight_recorder.enabled {
        let _ = writeln!(
            toml,
            "telemetry_flight_recorder = \"/var/lib/riffdb/data/telemetry-flight.ndjson\""
        );
        let _ = writeln!(
            toml,
            "telemetry_flight_interval_ms = {}",
            spec.telemetry.flight_recorder.interval_milliseconds
        );
    }

    if let Some(mcp) = spec.listener.mcp.as_ref().filter(|l| l.enabled)
        && !mcp.allowed_origins.is_empty()
    {
        let _ = writeln!(toml, "mcp_origins = {:?}", mcp.allowed_origins);
    }

    append_logging_and_listener(&mut toml, spec, &member_dns, &public_endpoint);

    let multi_db = ordered.len() > 1;
    for (alias, database) in &ordered {
        let _ = writeln!(toml);
        let _ = writeln!(toml, "[databases.{alias}]");
        let _ = writeln!(toml, "path = \"/var/lib/riffdb/data/{alias}.redb\"");
        let _ = writeln!(toml, "backup_root = \"/var/lib/riffdb/backups/{alias}\"");
        let _ = writeln!(
            toml,
            "projections_root = \"/var/lib/riffdb/data/projections/{alias}\""
        );
        let _ = writeln!(toml, "environment = {:?}", database.environment);

        if database.outbox.enabled {
            let _ = writeln!(toml);
            let _ = writeln!(toml, "[databases.{alias}.outbox]");
            let _ = writeln!(toml, "kind = \"durable_local\"");
            let _ = writeln!(toml, "directory = \"/var/lib/riffdb/data/outbox/{alias}\"");
            let _ = writeln!(
                toml,
                "quota_encoded_bytes = {}",
                database.outbox.quota_encoded_bytes
            );
        }

        append_database_limits(&mut toml, alias, &database.limits);

        for archive in &database.archives {
            let _ = writeln!(toml);
            let _ = writeln!(toml, "[[databases.{alias}.maintenance.archives]]");
            let _ = writeln!(toml, "name = {:?}", archive.name);
            let _ = writeln!(
                toml,
                "directory = \"/var/lib/riffdb/backups/{alias}/archives/{}\"",
                archive.name
            );
        }

        let rep = database.replication.as_ref().unwrap_or(&spec.replication);
        let _ = writeln!(toml);
        let _ = writeln!(toml, "[databases.{alias}.replication.control_plane]");
        let _ = writeln!(toml, "listen = \"0.0.0.0:{}\"", spec.listener.cluster_port);
        let _ = writeln!(
            toml,
            "endpoint = \"https://{member_dns}:{}\"",
            spec.listener.cluster_port
        );
        let _ = writeln!(toml, "tls_identity = {member_dns:?}");
        let _ = writeln!(toml, "member_ca = \"/run/riffdb-protected/member-ca.pem\"");
        if has_member_crl {
            let _ = writeln!(
                toml,
                "member_crl = \"/run/riffdb-protected/member-ca.crl.pem\""
            );
        }
        let _ = writeln!(
            toml,
            "certificate_chain = \"/run/riffdb-protected/member-chain.pem\""
        );
        let _ = writeln!(
            toml,
            "private_key = \"/run/riffdb-protected/member-key.pem\""
        );
        if multi_db {
            let _ = writeln!(
                toml,
                "credential_file = \"/run/riffdb-protected/member-replication-{alias}.credential\""
            );
        } else {
            let _ = writeln!(
                toml,
                "credential_file = \"/run/riffdb-protected/member-replication.credential\""
            );
        }
        let _ = writeln!(
            toml,
            "lease_duration_ms = {}",
            rep.lease_duration_milliseconds
        );
        let _ = writeln!(
            toml,
            "max_clock_rate_error_ppm = {}",
            rep.max_clock_rate_error_ppm
        );
        if let Some(join_path) = join_file_paths_by_alias.get(*alias) {
            let _ = writeln!(toml, "join_file = {join_path:?}");
        }
    }

    if toml.len() > MAX_CONFIG_DOCUMENT_BYTES {
        return Err(ConfigRenderError::ConfigDocumentTooLarge { bytes: toml.len() });
    }

    let first_alias = ordered.keys().next().copied();
    let database_fingerprints_json =
        serde_json::to_string(&fingerprints).unwrap_or_else(|_| "{}".to_owned());

    Ok(RenderedServerConfig {
        riffdbd_toml: toml,
        liveness_toml: render_liveness_toml(spec.listener.port, first_alias),
        database_fingerprints_json,
    })
}

fn append_database_limits(toml: &mut String, alias: &str, limits: &crate::crd::DatabaseLimitsSpec) {
    if !limits.is_configured() {
        return;
    }
    let _ = writeln!(toml);
    let _ = writeln!(toml, "[databases.{alias}.limits]");
    if let Some(profile) = limits.extent_profile {
        let _ = writeln!(toml, "extent_profile = {:?}", profile.as_toml_str());
    }
    if let Some(profile) = limits.cache_profile {
        let _ = writeln!(toml, "cache_profile = {:?}", profile.as_toml_str());
    }
    if let Some(bytes) = limits.max_storage_bytes {
        let _ = writeln!(toml, "max_storage_bytes = {bytes}");
    }
    if let Some(rps) = limits.max_write_rps {
        let _ = writeln!(toml, "max_write_rps = {rps}");
    }
    if let Some(burst) = limits.write_burst {
        let _ = writeln!(toml, "write_burst = {burst}");
    }
    if let Some(rps) = limits.max_read_rps {
        let _ = writeln!(toml, "max_read_rps = {rps}");
    }
    if let Some(burst) = limits.read_burst {
        let _ = writeln!(toml, "read_burst = {burst}");
    }
    if let Some(ops) = limits.max_blocking_operations {
        let _ = writeln!(toml, "max_blocking_operations = {ops}");
    }
    if let Some(threads) = limits.blocking_worker_threads {
        let _ = writeln!(toml, "blocking_worker_threads = {threads}");
    }
    if let Some(cap) = limits.max_coordinator_capacity {
        let _ = writeln!(toml, "max_coordinator_capacity = {cap}");
    }
    if let Some(idle) = limits.idle_hibernate_seconds {
        let _ = writeln!(toml, "idle_hibernate_seconds = {idle}");
    }
}

fn append_logging_and_listener(
    toml: &mut String,
    spec: &RiffDBClusterSpec,
    host_dns: &str,
    public_endpoint: &str,
) {
    let _ = writeln!(toml);
    let _ = writeln!(toml, "[server.logging]");
    let _ = writeln!(toml, "format = \"json\"");
    let _ = writeln!(toml, "level = \"info\"");
    let _ = writeln!(toml, "stderr = true");

    let _ = writeln!(toml);
    let _ = writeln!(toml, "[server.application_listener]");
    let _ = writeln!(toml, "mode = \"direct_tls\"");
    let _ = writeln!(toml, "listen = \"0.0.0.0:{}\"", spec.listener.port);
    let _ = writeln!(toml, "public_endpoint = {public_endpoint:?}");
    let _ = writeln!(
        toml,
        "certificate_chain = \"/run/riffdb-protected/server-chain.pem\""
    );
    let _ = writeln!(
        toml,
        "private_key = \"/run/riffdb-protected/server-key.pem\""
    );
    if spec.listener.client_ca_secret_ref.is_some() {
        let _ = writeln!(
            toml,
            "client_ca_certificate = \"/run/riffdb-protected/client-ca.pem\""
        );
    }

    let bounds = &spec.listener.bounds;
    let _ = writeln!(toml);
    let _ = writeln!(toml, "[server.application_listener.bounds]");
    let _ = writeln!(toml, "max_connections = {}", bounds.max_connections);
    let _ = writeln!(
        toml,
        "max_streams_per_connection = {}",
        bounds.max_streams_per_connection
    );
    let _ = writeln!(
        toml,
        "handshake_timeout_seconds = {}",
        bounds.handshake_timeout_seconds
    );
    let _ = writeln!(
        toml,
        "idle_timeout_seconds = {}",
        bounds.idle_timeout_seconds
    );
    let _ = writeln!(
        toml,
        "keepalive_interval_seconds = {}",
        bounds.keepalive_interval_seconds
    );
    let _ = writeln!(
        toml,
        "drain_timeout_seconds = {}",
        bounds.drain_timeout_seconds
    );
    if let Some(per_peer) = bounds.max_pre_auth_connections_per_peer {
        let _ = writeln!(toml, "max_pre_auth_connections_per_peer = {per_peer}");
    }

    if let Some(http) = spec.listener.http.as_ref().filter(|l| l.enabled) {
        let _ = writeln!(toml);
        let _ = writeln!(toml, "[server.http_listener]");
        let _ = writeln!(toml, "mode = \"direct_tls\"");
        let _ = writeln!(toml, "listen = \"0.0.0.0:{}\"", http.port);
        let _ = writeln!(
            toml,
            "public_endpoint = \"https://{host_dns}:{}\"",
            http.port
        );
        let _ = writeln!(
            toml,
            "certificate_chain = \"/run/riffdb-protected/server-chain.pem\""
        );
        let _ = writeln!(
            toml,
            "private_key = \"/run/riffdb-protected/server-key.pem\""
        );
        if spec.listener.client_ca_secret_ref.is_some() {
            let _ = writeln!(
                toml,
                "client_ca_certificate = \"/run/riffdb-protected/client-ca.pem\""
            );
        }
    }

    if let Some(mcp) = spec.listener.mcp.as_ref().filter(|l| l.enabled) {
        let _ = writeln!(toml);
        let _ = writeln!(toml, "[server.mcp_listener]");
        let _ = writeln!(toml, "mode = \"direct_tls\"");
        let _ = writeln!(toml, "listen = \"0.0.0.0:{}\"", mcp.port);
        let _ = writeln!(
            toml,
            "public_endpoint = \"https://{host_dns}:{}\"",
            mcp.port
        );
        let _ = writeln!(
            toml,
            "certificate_chain = \"/run/riffdb-protected/server-chain.pem\""
        );
        let _ = writeln!(
            toml,
            "private_key = \"/run/riffdb-protected/server-key.pem\""
        );
        if spec.listener.client_ca_secret_ref.is_some() {
            let _ = writeln!(
                toml,
                "client_ca_certificate = \"/run/riffdb-protected/client-ca.pem\""
            );
        }
    }
}

fn render_liveness_toml(port: u16, first_alias: Option<&str>) -> String {
    let mut out = format!(
        "[client]\nendpoint = \"https://127.0.0.1:{port}\"\noutput = \"json\"\nmax_attempts = 1\ntls_trust_root = \"/run/riffdb-protected/riffdb-ca.pem\"\n"
    );
    if let Some(alias) = first_alias {
        let _ = writeln!(out, "database = {alias:?}");
    }
    out
}
