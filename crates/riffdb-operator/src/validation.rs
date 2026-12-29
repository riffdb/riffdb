//! Bounded, fail-closed validation helpers shared across `riffdb.dev/v1alpha1`
//! Custom Resources (`ADR-0443`).

use std::fmt;

use riffdb_config::{
    CanonicalHttpsEndpoint, MAX_HTTP2_STREAMS, MAX_LISTENER_CONNECTIONS,
    MAX_MEMBER_LEAF_VALIDITY_SECONDS,
};
use riffdb_types::{ArchiveNameV1, BackupNameV1, DatabaseAlias};

/// Maximum databases hosted by one standalone `riffdbd` process (`ADR-0063`).
pub const MAX_STANDALONE_DATABASES: usize = 512;

/// Maximum databases hosted by one Raft cluster (`ADR-0444`, matching `MAX_DATABASES_PER_PROCESS`).
pub const MAX_RAFT_DATABASES: usize = MAX_STANDALONE_DATABASES;

/// Minimum control-plane lease duration in milliseconds (`ADR-0387` Decision 7).
pub const MIN_LEASE_DURATION_MS: u64 = 500;

/// Maximum control-plane lease duration in milliseconds (`ADR-0387` Decision 7).
pub const MAX_LEASE_DURATION_MS: u64 = 30_000;

/// Minimum clock-rate error bound in parts per million (`ADR-0387` Decision 7).
pub const MIN_CLOCK_RATE_ERROR_PPM: u32 = 1_000;

/// Maximum clock-rate error bound in parts per million (`ADR-0387` Decision 7).
pub const MAX_CLOCK_RATE_ERROR_PPM: u32 = 100_000;

/// Maximum member certificate validity in whole hours (90 days, `ADR-0393`).
pub const MAX_MEMBER_CERT_DURATION_HOURS: u32 = (MAX_MEMBER_LEAF_VALIDITY_SECONDS / 3_600) as u32;

/// Maximum capability credential lifetime in seconds (30 days).
pub const MAX_CREDENTIAL_LIFETIME_SECONDS: u64 = 2_592_000;

/// Maximum non-voting learners allowed on a Raft cluster.
pub const MAX_CLUSTER_LEARNERS: u16 = 4;

/// Maximum configured archives per database.
pub const MAX_DATABASE_ARCHIVES: usize = 8;

/// Maximum NetworkPolicy ingress peers or egress rules per cluster (`ADR-0445` Decision 3).
pub const MAX_NETWORK_POLICY_PEERS: usize = 32;

/// Minimum per-database storage quota bytes (`64 KiB`, matching `riffdbd`).
pub const MIN_DATABASE_STORAGE_QUOTA_BYTES: u64 = 64 * 1024;

/// Maximum per-database rate-limit RPS (`1_000_000`, matching `riffdbd`).
pub const MAX_DATABASE_RATE_LIMIT_RPS: u32 = 1_000_000;

/// Maximum blocking port operations per database (`256`, matching `riffdbd`).
pub const MAX_DATABASE_BLOCKING_OPERATIONS: u16 = 256;

/// Maximum blocking worker threads per database (`8`, matching `riffdbd`).
pub const MAX_DATABASE_BLOCKING_WORKER_THREADS: u16 = 8;

/// Maximum commit coordinator workload capacity per database (`4_096`, matching `riffdbd`).
pub const MAX_DATABASE_COORDINATOR_CAPACITY: u16 = 4_096;

/// Maximum idle hibernation timeout in seconds (`86_400`, matching `riffdbd`).
pub const MAX_DATABASE_IDLE_HIBERNATE_SECONDS: u64 = 86_400;

/// Maximum allowed listener connections (re-exported from `riffdb-config`).
pub const MAX_OPERATOR_LISTENER_CONNECTIONS: u32 = MAX_LISTENER_CONNECTIONS;

/// Maximum allowed HTTP/2 streams per connection (re-exported from `riffdb-config`).
pub const MAX_OPERATOR_HTTP2_STREAMS: u32 = MAX_HTTP2_STREAMS;

/// One structured, secret-free validation issue on a CRD field path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationIssue {
    /// Dot-separated CRD field path (for example `spec.image.tag`).
    pub path: String,
    /// Stable machine-readable reason token.
    pub code: &'static str,
    /// Operator-safe remediation message containing no secret values.
    pub message: String,
}

impl ValidationIssue {
    /// Constructs a new validation issue.
    #[must_use]
    pub fn new(path: impl Into<String>, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            code,
            message: message.into(),
        }
    }
}

/// Collection of one or more CRD validation failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationError {
    issues: Vec<ValidationIssue>,
}

impl ValidationError {
    /// Builds a validation error from a non-empty issue list, or returns `Ok(())`.
    pub fn from_issues(issues: Vec<ValidationIssue>) -> Result<(), Self> {
        if issues.is_empty() {
            Ok(())
        } else {
            Err(Self { issues })
        }
    }

    /// Returns all recorded validation issues in deterministic order.
    #[must_use]
    pub fn issues(&self) -> &[ValidationIssue] {
        &self.issues
    }
}

impl fmt::Display for ValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, issue) in self.issues.iter().enumerate() {
            if index > 0 {
                formatter.write_str("; ")?;
            }
            write!(
                formatter,
                "{} [{}]: {}",
                issue.path, issue.code, issue.message
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for ValidationError {}

/// Validates an immutable container image reference (`repository` + `tag` or `digest`).
pub fn validate_immutable_image(
    path_prefix: &str,
    repository: &str,
    tag: Option<&str>,
    digest: Option<&str>,
    issues: &mut Vec<ValidationIssue>,
) {
    if repository.trim().is_empty()
        || repository.len() > 255
        || repository.chars().any(char::is_whitespace)
    {
        issues.push(ValidationIssue::new(
            format!("{path_prefix}.repository"),
            "invalid_image_repository",
            "image repository must be a non-empty reference up to 255 bytes without whitespace",
        ));
    }

    let tag_val = tag.map(str::trim).filter(|value| !value.is_empty());
    let digest_val = digest.map(str::trim).filter(|value| !value.is_empty());

    if tag_val.is_none() && digest_val.is_none() {
        issues.push(ValidationIssue::new(
            format!("{path_prefix}.tag"),
            "missing_image_pin",
            "image must pin either an immutable tag or a sha256 digest",
        ));
    }

    if let Some(tag_str) = tag_val {
        let lower = tag_str.to_ascii_lowercase();
        if lower == "latest"
            || lower == "main"
            || lower == "master"
            || lower == "edge"
            || lower == "nightly"
            || tag_str.len() > 128
            || tag_str
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control() || ch == '@' || ch == ':')
        {
            issues.push(ValidationIssue::new(
                format!("{path_prefix}.tag"),
                "mutable_or_invalid_image_tag",
                "image tag must be an immutable release tag (never latest, main, master, edge, or nightly)",
            ));
        }
    }

    if let Some(digest_str) = digest_val {
        let valid_sha256 = digest_str
            .strip_prefix("sha256:")
            .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()));
        if !valid_sha256 {
            issues.push(ValidationIssue::new(
                format!("{path_prefix}.digest"),
                "invalid_image_digest",
                "image digest must be a 64-hex-character sha256:<hex> digest",
            ));
        }
    }
}

/// Parses a positive Kubernetes storage quantity (e.g. `"10Gi"`, `"512Mi"`, `"1073741824"`)
/// into exact bytes for monotonic PVC expansion checks (`ADR-0445` Decision 3).
pub fn parse_storage_quantity_bytes(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("storage quantity must not be empty".to_owned());
    }
    let split = trimmed
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, suffix) = trimmed.split_at(split);
    if digits.is_empty() {
        return Err(format!("invalid storage quantity '{trimmed}'"));
    }
    let base: u64 = digits
        .parse()
        .map_err(|_| format!("invalid storage quantity '{trimmed}'"))?;
    if base == 0 {
        return Err("storage quantity must be greater than zero".to_owned());
    }
    let multiplier: u64 = match suffix {
        "" => 1,
        "Ki" => 1024,
        "Mi" => 1024_u64.pow(2),
        "Gi" => 1024_u64.pow(3),
        "Ti" => 1024_u64.pow(4),
        "Pi" => 1024_u64.pow(5),
        "K" | "k" => 1_000,
        "M" => 1_000_u64.pow(2),
        "G" => 1_000_u64.pow(3),
        "T" => 1_000_u64.pow(4),
        "P" => 1_000_u64.pow(5),
        _ => return Err(format!("unsupported storage quantity suffix '{suffix}'")),
    };
    base.checked_mul(multiplier)
        .ok_or_else(|| format!("storage quantity overflow '{trimmed}'"))
}

/// Returns true if `cidr` targets the cloud link-local metadata range
/// (`169.254.0.0/16`, `169.254.169.254`, or IPv6 link-local `fe80::/10`).
#[must_use]
pub fn is_forbidden_link_local_cidr(cidr: &str) -> bool {
    let trimmed = cidr.trim();
    let Some((ip_part, prefix_part)) = trimmed.split_once('/') else {
        return true;
    };
    let Ok(prefix) = prefix_part.parse::<u8>() else {
        return true;
    };
    if let Ok(v4) = ip_part.parse::<std::net::Ipv4Addr>() {
        if prefix > 32 {
            return true;
        }
        let octets = v4.octets();
        // Directly inside 169.254.0.0/16 (including 169.254.169.254/32).
        if octets[0] == 169 && octets[1] == 254 {
            return true;
        }
        // Any supernet covering 169.254.169.254 EXCEPT 0.0.0.0/0 (which we explicitly
        // rewrite with `except: ["169.254.0.0/16"]` in NetworkPolicy egress rules).
        if prefix > 0 {
            let mask = u32::MAX.checked_shl(u32::from(32 - prefix)).unwrap_or(0);
            let net = u32::from(v4) & mask;
            let meta = u32::from(std::net::Ipv4Addr::new(169, 254, 169, 254)) & mask;
            if net == meta {
                return true;
            }
        }
        false
    } else if let Ok(v6) = ip_part.parse::<std::net::Ipv6Addr>() {
        if prefix > 128 {
            return true;
        }
        let segs = v6.segments();
        // Link-local fe80::/10
        (segs[0] & 0xffc0) == 0xfe80
    } else {
        true
    }
}

/// Validates a canonical Kubernetes DNS label or Secret/Object name (`1..=253` ASCII).
pub fn validate_k8s_object_name(path: &str, name: &str, issues: &mut Vec<ValidationIssue>) {
    let valid = !name.is_empty()
        && name.len() <= 253
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        && name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && name
            .bytes()
            .last()
            .is_some_and(|b| b.is_ascii_alphanumeric());
    if !valid {
        issues.push(ValidationIssue::new(
            path,
            "invalid_k8s_name",
            "must be a non-empty lowercase RFC-1123 Kubernetes object name (1..=253 chars)",
        ));
    }
}

/// Validates a canonical RiffDB database alias using `riffdb_types::DatabaseAlias`.
pub fn validate_database_alias(path: &str, alias: &str, issues: &mut Vec<ValidationIssue>) {
    if DatabaseAlias::new(alias.to_owned()).is_err() {
        issues.push(ValidationIssue::new(
            path,
            "invalid_database_alias",
            "database alias must match canonical grammar [a-z][a-z0-9_-]{0,63}",
        ));
    }
}

/// Validates a canonical RiffDB backup name using `riffdb_types::BackupNameV1`.
pub fn validate_backup_name(path: &str, name: &str, issues: &mut Vec<ValidationIssue>) {
    if BackupNameV1::new(name.to_owned()).is_err() {
        issues.push(ValidationIssue::new(
            path,
            "invalid_backup_name",
            "backup name must be 1..=64 ASCII bytes matching [a-z0-9][a-z0-9_-]*",
        ));
    }
}

/// Validates a canonical RiffDB archive name using `riffdb_types::ArchiveNameV1`.
pub fn validate_archive_name(path: &str, name: &str, issues: &mut Vec<ValidationIssue>) {
    if ArchiveNameV1::new(name.to_owned()).is_err() {
        issues.push(ValidationIssue::new(
            path,
            "invalid_archive_name",
            "archive name must be a valid canonical ArchiveNameV1 identifier",
        ));
    }
}

/// Validates a Go/Kubernetes-style hour duration string (for example `"720h"`)
/// and returns the parsed whole hours.
pub fn parse_positive_hours_duration(raw: &str) -> Option<u32> {
    let digits = raw.trim().strip_suffix('h')?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let hours = digits.parse::<u32>().ok()?;
    (hours > 0).then_some(hours)
}

/// Validates an HTTP/HTTPS S3-compatible endpoint URL.
///
/// Accepts `https://...` everywhere and permits `http://...` only when
/// `allow_insecure_http` is explicitly true (for local in-cluster RustFS/MinIO tests).
pub fn validate_s3_endpoint(
    path: &str,
    endpoint: &str,
    allow_insecure_http: bool,
    issues: &mut Vec<ValidationIssue>,
) {
    if CanonicalHttpsEndpoint::parse(endpoint).is_ok() {
        return;
    }
    if allow_insecure_http
        && let Some(rest) = endpoint.strip_prefix("http://")
        && CanonicalHttpsEndpoint::parse(&format!("https://{rest}")).is_ok()
    {
        return;
    }
    issues.push(ValidationIssue::new(
        path,
        "invalid_s3_endpoint",
        if allow_insecure_http {
            "S3 endpoint must be a valid canonical https:// or http:// URL"
        } else {
            "S3 endpoint must be a valid canonical https:// URL (set allowInsecureHttp: true only for in-cluster testing)"
        },
    ));
}
