//! Disjoint Application & Member TLS provisioning and digest-key reconciliation
//! (`ADR-0393`, `ADR-0443` Decision 3).
//!
//! Supports all three `ClusterTlsMode` values:
//! - `Internal`: operator mints strictly disjoint ECDSA P-256 CAs using
//!   `riffdb-config::x509` (`ring`), issues multi-SAN server leaves and
//!   `<= 90d` single-SAN member leaves (`clientAuth` + `serverAuth`), and
//!   rotates them automatically inside `renewBeforeHours`.
//! - `CertManager`: reconciles `cert-manager.io/v1` `Certificate` objects
//!   against strictly disjoint `applicationIssuerRef` and `memberIssuerRef`.
//! - `External`: validates user-supplied Secrets and refuses shared App/Member
//!   CA certificates.

use std::collections::BTreeMap;
use std::fmt;

use riffdb_config::{
    MAX_MEMBER_LEAF_VALIDITY_SECONDS, SystemRandom, TlsServerIdentity,
    certificate_validity_window_unix, issue_member_ca, issue_member_leaf_from_ca_pem,
    issue_tls_bundle_for_identities_at, reissue_leaf_bundle_for_identities_from_ca_pem_at,
};
use ring::rand::SecureRandom as _;
use serde_json::json;

use crate::crd::{ClusterMode, ClusterTlsMode, RiffDBClusterSpec};
use crate::ports::{Clock, KubeStore, PortError, build_secret, read_secret_utf8};

/// Canonical secret key names shared with `riffdbd` and `copy-protected`.
pub const KEY_SERVER_CHAIN: &str = "server-chain.pem";
/// Canonical secret key for application server private key.
pub const KEY_SERVER_KEY: &str = "server-key.pem";
/// Canonical secret key for application trust root CA certificate.
pub const KEY_APP_CA_CERT: &str = "riffdb-ca.pem";
/// Canonical secret key for CA private key inside operator-managed CA Secrets.
pub const KEY_CA_CERT: &str = "ca.crt";
/// Canonical secret key for CA private key inside operator-managed CA Secrets.
pub const KEY_CA_KEY: &str = "ca.key";
/// Canonical secret key for Raft member CA trust bundle.
pub const KEY_MEMBER_CA_CERT: &str = "member-ca.pem";
/// Canonical secret key for Raft member leaf certificate chain.
pub const KEY_MEMBER_CHAIN: &str = "member-chain.pem";
/// Canonical secret key for Raft member leaf private key.
pub const KEY_MEMBER_KEY: &str = "member-key.pem";
/// Canonical secret key for capability digest keys.
pub const KEY_CAPABILITY_KEYS: &str = "capability.keys";
/// Canonical secret key for idempotency digest keys.
pub const KEY_IDEMPOTENCY_KEYS: &str = "idempotency.keys";
/// Non-secret JSON metadata key recording key version creation/demotion timestamps for safe retirement (`ADR-0445` Decision 4).
pub const KEY_DIGEST_KEY_METADATA: &str = "key-rotation-metadata.json";

const CAPABILITY_KEYS_HEADER: &str = "riffdb-capability-digest-keys-v1";
const IDEMPOTENCY_KEYS_HEADER: &str = "riffdb-idempotency-digest-keys-v1";
const MAX_DIGEST_KEY_RING_LEN: usize = 8;

/// Ten-year validity in seconds for internal root CAs.
const INTERNAL_CA_VALIDITY_SECONDS: u64 = 3_650 * 86_400;

/// Typed errors returned during TLS or digest-key reconciliation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TlsReconcileError {
    /// Application CA and Member CA share a certificate or private key (`ADR-0393`).
    SharedApplicationAndMemberCa,
    /// A required external Secret or key is missing.
    MissingSecret {
        /// Secret name.
        secret_name: String,
        /// Missing key description.
        reason: String,
    },
    /// X.509 issuance, parsing, or bound validation failed.
    X509(String),
    /// Entropy generation failed.
    EntropyUnavailable,
    /// Underlying Kubernetes API error.
    Port(PortError),
}

impl fmt::Display for TlsReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SharedApplicationAndMemberCa => formatter
                .write_str("application CA and member CA must be strictly disjoint (ADR-0393)"),
            Self::MissingSecret {
                secret_name,
                reason,
            } => write!(
                formatter,
                "required secret '{secret_name}' invalid: {reason}"
            ),
            Self::X509(msg) => write!(formatter, "TLS certificate error: {msg}"),
            Self::EntropyUnavailable => formatter.write_str("OS entropy source unavailable"),
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for TlsReconcileError {}

impl From<PortError> for TlsReconcileError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

/// Summary of reconciled TLS secret references for one managed `riffdbd` instance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconciledInstanceTls {
    /// Secret name containing `server-chain.pem`, `server-key.pem`, and `riffdb-ca.pem`.
    pub app_tls_secret: String,
    /// PEM trust root for the application listener (non-secret public CA cert).
    pub app_ca_cert_pem: String,
    /// Secret name containing `member-chain.pem`, `member-key.pem`, and `member-ca.pem` (`raft` only).
    pub member_tls_secret: Option<String>,
    /// Whether any certificate was freshly issued or renewed during this reconcile pass.
    pub renewed: bool,
}

/// Standard operator ownership labels attached to managed Secrets/Certificates.
#[must_use]
pub fn cluster_labels(cluster_name: &str, component: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "app.kubernetes.io/managed-by".to_owned(),
            "riffdb-operator".to_owned(),
        ),
        (
            "app.kubernetes.io/instance".to_owned(),
            cluster_name.to_owned(),
        ),
        (
            "app.kubernetes.io/component".to_owned(),
            component.to_owned(),
        ),
        ("riffdb.dev/cluster".to_owned(), cluster_name.to_owned()),
    ])
}

/// Canonical internal App CA Secret name for a cluster.
#[must_use]
pub fn internal_app_ca_secret_name(cluster_name: &str) -> String {
    format!("{cluster_name}-app-ca")
}

/// Canonical internal Member CA Secret name for a Raft cluster.
#[must_use]
pub fn internal_member_ca_secret_name(cluster_name: &str) -> String {
    format!("{cluster_name}-member-ca")
}

/// Canonical per-instance application TLS Secret name.
#[must_use]
pub fn instance_app_tls_secret_name(instance_name: &str) -> String {
    format!("{instance_name}-app-tls")
}

/// Canonical per-instance Raft member TLS Secret name.
#[must_use]
pub fn instance_member_tls_secret_name(instance_name: &str) -> String {
    format!("{instance_name}-member-tls")
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct KeyVersionTimestamps {
    created_at_unix: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    demoted_at_unix: Option<u64>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct DigestKeyRotationMetadata {
    #[serde(default)]
    capability: BTreeMap<u32, KeyVersionTimestamps>,
    #[serde(default)]
    idempotency: BTreeMap<u32, KeyVersionTimestamps>,
}

/// Non-secret summary of one `reconcile_digest_keys` pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DigestKeyReconcileOutcome {
    /// Active capability digest key ID after reconciliation.
    pub active_capability_key_id: u32,
    /// Active idempotency digest key ID after reconciliation.
    pub active_idempotency_key_id: u32,
    /// Whether a new key version was promoted during this pass.
    pub rotated: bool,
    /// Number of expired verifying keys retired across both namespaces during this pass.
    pub retired_count: usize,
}

/// Reconciles `<spec.digestKeys.secretRef>` (`capability.keys` and `idempotency.keys`).
///
/// Never overwrites an existing Secret unless `spec.security.keyRotation.enabled` is true.
/// When automated rotation is enabled (`ADR-0445` Decision 4), prepends fresh strictly
/// distinct key versions once `rotateEveryHours` elapses and retires inactive verifying
/// keys only after `demotedAt + maxCapabilityLifetimeSeconds + retireGraceHours` elapses,
/// never dropping an un-expired verifying key or exceeding 8 keys per ring.
pub async fn reconcile_digest_keys(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
) -> Result<DigestKeyReconcileOutcome, TlsReconcileError> {
    let secret_name = &spec.digest_keys.secret_ref;
    let now = clock.now_unix_seconds();

    if let Some(existing) = store.get_secret(namespace, secret_name).await? {
        let cap = read_secret_utf8(&existing, KEY_CAPABILITY_KEYS);
        let idem = read_secret_utf8(&existing, KEY_IDEMPOTENCY_KEYS);
        let (cap_doc, idem_doc) = match (cap, idem) {
            (Some(c), Some(i)) if !c.trim().is_empty() && !i.trim().is_empty() && c != i => (c, i),
            _ => {
                return Err(TlsReconcileError::MissingSecret {
                    secret_name: secret_name.clone(),
                    reason: "must contain distinct non-empty capability.keys and idempotency.keys"
                        .to_owned(),
                });
            }
        };

        let mut cap_entries = parse_digest_key_doc(&cap_doc, CAPABILITY_KEYS_HEADER, secret_name)?;
        let mut idem_entries =
            parse_digest_key_doc(&idem_doc, IDEMPOTENCY_KEYS_HEADER, secret_name)?;

        if !spec.security.key_rotation.enabled {
            return Ok(DigestKeyReconcileOutcome {
                active_capability_key_id: cap_entries[0].0,
                active_idempotency_key_id: idem_entries[0].0,
                rotated: false,
                retired_count: 0,
            });
        }

        let mut meta: DigestKeyRotationMetadata =
            read_secret_utf8(&existing, KEY_DIGEST_KEY_METADATA)
                .and_then(|raw| serde_json::from_str(&raw).ok())
                .unwrap_or_default();
        let mut metadata_dirty = false;

        // Backfill missing timestamps conservatively at `now` so legacy keys are never retired prematurely.
        for (idx, (id, _)) in cap_entries.iter().enumerate() {
            meta.capability.entry(*id).or_insert_with(|| {
                metadata_dirty = true;
                KeyVersionTimestamps {
                    created_at_unix: now,
                    demoted_at_unix: (idx > 0).then_some(now),
                }
            });
        }
        for (idx, (id, _)) in idem_entries.iter().enumerate() {
            meta.idempotency.entry(*id).or_insert_with(|| {
                metadata_dirty = true;
                KeyVersionTimestamps {
                    created_at_unix: now,
                    demoted_at_unix: (idx > 0).then_some(now),
                }
            });
        }

        let kr = &spec.security.key_rotation;
        let retire_window_secs = kr
            .max_capability_lifetime_seconds
            .saturating_add(u64::from(kr.retire_grace_hours).saturating_mul(3_600));
        let rotate_interval_secs = u64::from(kr.rotate_every_hours).saturating_mul(3_600);

        let retired_cap = retire_expired_keys(
            &mut cap_entries,
            &mut meta.capability,
            now,
            retire_window_secs,
        );
        let retired_idem = retire_expired_keys(
            &mut idem_entries,
            &mut meta.idempotency,
            now,
            retire_window_secs,
        );
        let retired_count = retired_cap + retired_idem;

        let cap_active_created = meta
            .capability
            .get(&cap_entries[0].0)
            .map_or(now, |t| t.created_at_unix);
        let idem_active_created = meta
            .idempotency
            .get(&idem_entries[0].0)
            .map_or(now, |t| t.created_at_unix);

        let rotation_due = now >= cap_active_created.saturating_add(rotate_interval_secs)
            || now >= idem_active_created.saturating_add(rotate_interval_secs);

        let mut rotated = false;
        if rotation_due
            && cap_entries.len() < MAX_DIGEST_KEY_RING_LEN
            && idem_entries.len() < MAX_DIGEST_KEY_RING_LEN
        {
            let rng = SystemRandom::new();
            let existing_materials: Vec<&str> = cap_entries
                .iter()
                .chain(idem_entries.iter())
                .map(|(_, hex)| hex.as_str())
                .collect();
            let new_cap_hex = generate_distinct_hex(&rng, &existing_materials)?;
            let mut all_with_cap = existing_materials;
            all_with_cap.push(&new_cap_hex);
            let new_idem_hex = generate_distinct_hex(&rng, &all_with_cap)?;

            let prev_cap_id = cap_entries[0].0;
            let prev_idem_id = idem_entries[0].0;
            let next_cap_id = cap_entries
                .iter()
                .map(|(id, _)| *id)
                .max()
                .unwrap_or(0)
                .saturating_add(1);
            let next_idem_id = idem_entries
                .iter()
                .map(|(id, _)| *id)
                .max()
                .unwrap_or(0)
                .saturating_add(1);

            if let Some(prev) = meta.capability.get_mut(&prev_cap_id)
                && prev.demoted_at_unix.is_none()
            {
                prev.demoted_at_unix = Some(now);
            }
            if let Some(prev) = meta.idempotency.get_mut(&prev_idem_id)
                && prev.demoted_at_unix.is_none()
            {
                prev.demoted_at_unix = Some(now);
            }

            cap_entries.insert(0, (next_cap_id, new_cap_hex));
            idem_entries.insert(0, (next_idem_id, new_idem_hex));
            meta.capability.insert(
                next_cap_id,
                KeyVersionTimestamps {
                    created_at_unix: now,
                    demoted_at_unix: None,
                },
            );
            meta.idempotency.insert(
                next_idem_id,
                KeyVersionTimestamps {
                    created_at_unix: now,
                    demoted_at_unix: None,
                },
            );
            rotated = true;
        }

        if rotated || retired_count > 0 || metadata_dirty {
            let next_cap_doc = render_digest_key_doc(CAPABILITY_KEYS_HEADER, &cap_entries);
            let next_idem_doc = render_digest_key_doc(IDEMPOTENCY_KEYS_HEADER, &idem_entries);
            let meta_json = serde_json::to_vec(&meta).unwrap_or_else(|_| b"{}".to_vec());
            let secret = build_secret(
                namespace,
                secret_name,
                cluster_labels(cluster_name, "digest-keys"),
                BTreeMap::from([
                    (KEY_CAPABILITY_KEYS.to_owned(), next_cap_doc.into_bytes()),
                    (KEY_IDEMPOTENCY_KEYS.to_owned(), next_idem_doc.into_bytes()),
                    (KEY_DIGEST_KEY_METADATA.to_owned(), meta_json),
                ]),
            );
            store.upsert_secret(namespace, secret).await?;
        }

        return Ok(DigestKeyReconcileOutcome {
            active_capability_key_id: cap_entries[0].0,
            active_idempotency_key_id: idem_entries[0].0,
            rotated,
            retired_count,
        });
    }

    if !spec.digest_keys.auto_generate {
        return Err(TlsReconcileError::MissingSecret {
            secret_name: secret_name.clone(),
            reason: "digest keys Secret does not exist and autoGenerate is false".to_owned(),
        });
    }

    let rng = SystemRandom::new();
    let cap_hex = random_hex_32(&rng)?;
    let idem_hex = generate_distinct_hex(&rng, &[cap_hex.as_str()])?;

    let cap_doc = format!("{CAPABILITY_KEYS_HEADER}\n1:{cap_hex}\n");
    let idem_doc = format!("{IDEMPOTENCY_KEYS_HEADER}\n1:{idem_hex}\n");
    let meta = DigestKeyRotationMetadata {
        capability: BTreeMap::from([(
            1,
            KeyVersionTimestamps {
                created_at_unix: now,
                demoted_at_unix: None,
            },
        )]),
        idempotency: BTreeMap::from([(
            1,
            KeyVersionTimestamps {
                created_at_unix: now,
                demoted_at_unix: None,
            },
        )]),
    };
    let meta_json = serde_json::to_vec(&meta).unwrap_or_else(|_| b"{}".to_vec());
    let secret = build_secret(
        namespace,
        secret_name,
        cluster_labels(cluster_name, "digest-keys"),
        BTreeMap::from([
            (KEY_CAPABILITY_KEYS.to_owned(), cap_doc.into_bytes()),
            (KEY_IDEMPOTENCY_KEYS.to_owned(), idem_doc.into_bytes()),
            (KEY_DIGEST_KEY_METADATA.to_owned(), meta_json),
        ]),
    );
    store.upsert_secret(namespace, secret).await?;
    Ok(DigestKeyReconcileOutcome {
        active_capability_key_id: 1,
        active_idempotency_key_id: 1,
        rotated: false,
        retired_count: 0,
    })
}

fn parse_digest_key_doc(
    doc: &str,
    expected_header: &str,
    secret_name: &str,
) -> Result<Vec<(u32, String)>, TlsReconcileError> {
    let mut lines = doc.lines();
    let header = lines.next().unwrap_or_default().trim();
    if header != expected_header {
        return Err(TlsReconcileError::MissingSecret {
            secret_name: secret_name.to_owned(),
            reason: format!("invalid digest key header (expected {expected_header})"),
        });
    }
    let mut entries = Vec::new();
    for line in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((id_str, hex)) = trimmed.split_once(':') else {
            return Err(TlsReconcileError::MissingSecret {
                secret_name: secret_name.to_owned(),
                reason: "malformed digest key entry".to_owned(),
            });
        };
        let id = id_str
            .parse::<u32>()
            .ok()
            .filter(|v| *v > 0)
            .ok_or_else(|| TlsReconcileError::MissingSecret {
                secret_name: secret_name.to_owned(),
                reason: "invalid digest key ID".to_owned(),
            })?;
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TlsReconcileError::MissingSecret {
                secret_name: secret_name.to_owned(),
                reason: "invalid digest key hex material".to_owned(),
            });
        }
        entries.push((id, hex.to_ascii_lowercase()));
    }
    if entries.is_empty() {
        return Err(TlsReconcileError::MissingSecret {
            secret_name: secret_name.to_owned(),
            reason: "digest key document has no entries".to_owned(),
        });
    }
    Ok(entries)
}

fn render_digest_key_doc(header: &str, entries: &[(u32, String)]) -> String {
    let mut out = format!("{header}\n");
    for (id, hex) in entries {
        out.push_str(&format!("{id}:{hex}\n"));
    }
    out
}

fn retire_expired_keys(
    entries: &mut Vec<(u32, String)>,
    meta: &mut BTreeMap<u32, KeyVersionTimestamps>,
    now: u64,
    retire_window_secs: u64,
) -> usize {
    if entries.len() <= 1 {
        return 0;
    }
    let active_id = entries[0].0;
    let before = entries.len();
    entries.retain(|(id, _)| {
        if *id == active_id {
            return true;
        }
        let Some(ts) = meta.get(id) else {
            return true;
        };
        let Some(demoted_at) = ts.demoted_at_unix else {
            return true;
        };
        now < demoted_at.saturating_add(retire_window_secs)
    });
    let retained_ids: Vec<u32> = entries.iter().map(|(id, _)| *id).collect();
    meta.retain(|id, _| retained_ids.contains(id));
    before.saturating_sub(entries.len())
}

fn generate_distinct_hex(
    rng: &SystemRandom,
    existing: &[&str],
) -> Result<String, TlsReconcileError> {
    for _ in 0..4 {
        let candidate = random_hex_32(rng)?;
        if !existing.contains(&candidate.as_str()) {
            return Ok(candidate);
        }
    }
    Err(TlsReconcileError::EntropyUnavailable)
}

/// Reconciles application and (for Raft) member TLS material for one managed instance.
///
/// `extra_app_dns_sans` should include the cluster Service DNS name, instance DNS
/// name, and per-database `<db>-primary.<ns>.svc` / `<db>-followers.<ns>.svc` names
/// so clients dialing any database Service verify TLS cleanly.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_instance_tls(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
    member_tls_identity: &str,
    extra_app_dns_sans: &[String],
) -> Result<ReconciledInstanceTls, TlsReconcileError> {
    match spec.tls.mode {
        ClusterTlsMode::Internal => {
            reconcile_internal_tls(
                store,
                clock,
                namespace,
                cluster_name,
                spec,
                instance_name,
                member_tls_identity,
                extra_app_dns_sans,
            )
            .await
        }
        ClusterTlsMode::CertManager => {
            reconcile_cert_manager_tls(
                store,
                namespace,
                cluster_name,
                spec,
                instance_name,
                member_tls_identity,
                extra_app_dns_sans,
            )
            .await
        }
        ClusterTlsMode::External => {
            reconcile_external_tls(store, namespace, spec, instance_name).await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_internal_tls(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
    member_tls_identity: &str,
    extra_app_dns_sans: &[String],
) -> Result<ReconciledInstanceTls, TlsReconcileError> {
    let rng = SystemRandom::new();
    let now = clock.now_unix_seconds();
    let cfg = spec.tls.internal.clone().unwrap_or_default();
    let app_ca_name = internal_app_ca_secret_name(cluster_name);
    let app_sans =
        build_app_identities(namespace, cluster_name, instance_name, extra_app_dns_sans)?;
    let app_validity_days = u16::try_from(cfg.app_cert_duration_hours.div_ceil(24)).unwrap_or(90);

    // 1. Ensure App CA exists (mint once, never silently rotate root CA).
    let (app_ca_cert, app_ca_key) = match store.get_secret(namespace, &app_ca_name).await? {
        Some(secret) => {
            let cert = read_secret_utf8(&secret, KEY_CA_CERT).ok_or_else(|| {
                TlsReconcileError::MissingSecret {
                    secret_name: app_ca_name.clone(),
                    reason: "missing ca.crt".to_owned(),
                }
            })?;
            let key = read_secret_utf8(&secret, KEY_CA_KEY).ok_or_else(|| {
                TlsReconcileError::MissingSecret {
                    secret_name: app_ca_name.clone(),
                    reason: "missing ca.key".to_owned(),
                }
            })?;
            (cert, key)
        }
        None => {
            let bundle =
                issue_tls_bundle_for_identities_at(&rng, &app_sans, now, app_validity_days, false)
                    .map_err(|err| TlsReconcileError::X509(err.to_string()))?;
            let cert = bundle.ca().certificate_pem().to_owned();
            let key = bundle.ca().private_key_pem().to_owned();
            let secret = build_secret(
                namespace,
                &app_ca_name,
                cluster_labels(cluster_name, "app-ca"),
                BTreeMap::from([
                    (KEY_CA_CERT.to_owned(), cert.as_bytes().to_vec()),
                    (KEY_CA_KEY.to_owned(), key.as_bytes().to_vec()),
                ]),
            );
            store.upsert_secret(namespace, secret).await?;
            (cert, key)
        }
    };

    // 2. Ensure per-instance application server leaf exists & is not inside renewBefore.
    let app_tls_secret = instance_app_tls_secret_name(instance_name);
    let mut renewed = false;
    let needs_app_leaf = match store.get_secret(namespace, &app_tls_secret).await? {
        Some(existing) => {
            let existing_cert = read_secret_utf8(&existing, KEY_SERVER_CHAIN);
            let existing_ca = read_secret_utf8(&existing, KEY_APP_CA_CERT);
            match (existing_cert, existing_ca) {
                (Some(cert), Some(ca)) if ca == app_ca_cert => cert_needs_renewal(
                    &cert,
                    now,
                    u64::from(cfg.app_cert_renew_before_hours) * 3600,
                ),
                _ => true,
            }
        }
        None => true,
    };

    if needs_app_leaf {
        let bundle = reissue_leaf_bundle_for_identities_from_ca_pem_at(
            &rng,
            &app_ca_cert,
            &app_ca_key,
            &app_sans,
            now,
            app_validity_days,
            false,
        )
        .map_err(|err| TlsReconcileError::X509(err.to_string()))?;
        let secret = build_secret(
            namespace,
            &app_tls_secret,
            cluster_labels(cluster_name, "app-tls"),
            BTreeMap::from([
                (
                    KEY_SERVER_CHAIN.to_owned(),
                    bundle.server().certificate_pem().as_bytes().to_vec(),
                ),
                (
                    KEY_SERVER_KEY.to_owned(),
                    bundle.server().private_key_pem().as_bytes().to_vec(),
                ),
                (KEY_APP_CA_CERT.to_owned(), app_ca_cert.as_bytes().to_vec()),
            ]),
        );
        store.upsert_secret(namespace, secret).await?;
        renewed = true;
    }

    // 3. For Raft clusters, ensure strictly disjoint Member CA + <= 90d single-SAN member leaf.
    let member_tls_secret = if spec.topology.mode == ClusterMode::Raft {
        let member_ca_name = internal_member_ca_secret_name(cluster_name);
        let (member_ca_cert, member_ca_key) =
            match store.get_secret(namespace, &member_ca_name).await? {
                Some(secret) => {
                    let cert = read_secret_utf8(&secret, KEY_CA_CERT).ok_or_else(|| {
                        TlsReconcileError::MissingSecret {
                            secret_name: member_ca_name.clone(),
                            reason: "missing ca.crt".to_owned(),
                        }
                    })?;
                    let key = read_secret_utf8(&secret, KEY_CA_KEY).ok_or_else(|| {
                        TlsReconcileError::MissingSecret {
                            secret_name: member_ca_name.clone(),
                            reason: "missing ca.key".to_owned(),
                        }
                    })?;
                    (cert, key)
                }
                None => {
                    let ca = issue_member_ca(
                        &rng,
                        now.saturating_sub(300),
                        now.saturating_add(INTERNAL_CA_VALIDITY_SECONDS),
                    )
                    .map_err(|err| TlsReconcileError::X509(err.to_string()))?;
                    let cert = ca.certificate_pem().to_owned();
                    let key = ca.private_key_pem().to_owned();
                    let secret = build_secret(
                        namespace,
                        &member_ca_name,
                        cluster_labels(cluster_name, "member-ca"),
                        BTreeMap::from([
                            (KEY_CA_CERT.to_owned(), cert.as_bytes().to_vec()),
                            (KEY_CA_KEY.to_owned(), key.as_bytes().to_vec()),
                        ]),
                    );
                    store.upsert_secret(namespace, secret).await?;
                    (cert, key)
                }
            };

        // Fail closed if someone hand-populated identical CA cert or key bytes (ADR-0393).
        if member_ca_cert.trim() == app_ca_cert.trim() || member_ca_key.trim() == app_ca_key.trim()
        {
            return Err(TlsReconcileError::SharedApplicationAndMemberCa);
        }

        let member_secret_name = instance_member_tls_secret_name(instance_name);
        let member_duration_secs = (u64::from(cfg.member_cert_duration_hours) * 3600)
            .min(MAX_MEMBER_LEAF_VALIDITY_SECONDS);
        let member_renew_secs = u64::from(cfg.member_cert_renew_before_hours) * 3600;
        let needs_member_leaf = match store.get_secret(namespace, &member_secret_name).await? {
            Some(existing) => {
                let existing_cert = read_secret_utf8(&existing, KEY_MEMBER_CHAIN);
                let existing_ca = read_secret_utf8(&existing, KEY_MEMBER_CA_CERT);
                match (existing_cert, existing_ca) {
                    (Some(cert), Some(ca)) if ca == member_ca_cert => {
                        cert_needs_renewal(&cert, now, member_renew_secs)
                    }
                    _ => true,
                }
            }
            None => true,
        };

        if needs_member_leaf {
            let parsed_identity = TlsServerIdentity::parse(member_tls_identity)
                .map_err(|err| TlsReconcileError::X509(err.to_string()))?;
            let not_before = now.saturating_sub(60);
            let not_after = not_before.saturating_add(member_duration_secs);
            let leaf = issue_member_leaf_from_ca_pem(
                &rng,
                &member_ca_cert,
                &member_ca_key,
                &parsed_identity,
                not_before,
                not_after,
            )
            .map_err(|err| TlsReconcileError::X509(err.to_string()))?;
            let secret = build_secret(
                namespace,
                &member_secret_name,
                cluster_labels(cluster_name, "member-tls"),
                BTreeMap::from([
                    (
                        KEY_MEMBER_CHAIN.to_owned(),
                        leaf.certificate_pem().as_bytes().to_vec(),
                    ),
                    (
                        KEY_MEMBER_KEY.to_owned(),
                        leaf.private_key_pem().as_bytes().to_vec(),
                    ),
                    (
                        KEY_MEMBER_CA_CERT.to_owned(),
                        member_ca_cert.as_bytes().to_vec(),
                    ),
                ]),
            );
            store.upsert_secret(namespace, secret).await?;
            renewed = true;
        }
        Some(member_secret_name)
    } else {
        None
    };

    Ok(ReconciledInstanceTls {
        app_tls_secret,
        app_ca_cert_pem: app_ca_cert,
        member_tls_secret,
        renewed,
    })
}

async fn reconcile_cert_manager_tls(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
    member_tls_identity: &str,
    extra_app_dns_sans: &[String],
) -> Result<ReconciledInstanceTls, TlsReconcileError> {
    let cm = spec.tls.cert_manager.as_ref().ok_or_else(|| {
        TlsReconcileError::X509("missing spec.tls.certManager configuration".to_owned())
    })?;

    let app_secret = instance_app_tls_secret_name(instance_name);
    let mut dns_names = vec![
        format!("{cluster_name}.{namespace}.svc"),
        format!("{instance_name}.{cluster_name}-members.{namespace}.svc"),
        "localhost".to_owned(),
    ];
    for san in extra_app_dns_sans {
        if !dns_names.contains(san) {
            dns_names.push(san.clone());
        }
    }
    dns_names.sort();

    let app_cert_manifest = json!({
        "apiVersion": "cert-manager.io/v1",
        "kind": "Certificate",
        "metadata": {
            "name": app_secret,
            "namespace": namespace,
            "labels": cluster_labels(cluster_name, "app-tls"),
        },
        "spec": {
            "secretName": app_secret,
            "issuerRef": {
                "name": cm.application_issuer_ref.name,
                "kind": cm.application_issuer_ref.kind,
                "group": cm.application_issuer_ref.group,
            },
            "dnsNames": dns_names,
            "ipAddresses": ["127.0.0.1"],
            "usages": ["server auth"],
            "privateKey": {
                "algorithm": "ECDSA",
                "size": 256,
            }
        }
    });
    store
        .upsert_cert_manager_certificate(namespace, &app_secret, app_cert_manifest)
        .await?;

    let member_tls_secret = if spec.topology.mode == ClusterMode::Raft {
        let member_issuer = cm.member_issuer_ref.as_ref().ok_or_else(|| {
            TlsReconcileError::X509(
                "raft mode with certManager requires memberIssuerRef".to_owned(),
            )
        })?;
        if member_issuer == &cm.application_issuer_ref {
            return Err(TlsReconcileError::SharedApplicationAndMemberCa);
        }
        let member_secret = instance_member_tls_secret_name(instance_name);
        let member_cert_manifest = json!({
            "apiVersion": "cert-manager.io/v1",
            "kind": "Certificate",
            "metadata": {
                "name": member_secret,
                "namespace": namespace,
                "labels": cluster_labels(cluster_name, "member-tls"),
            },
            "spec": {
                "secretName": member_secret,
                "issuerRef": {
                    "name": member_issuer.name,
                    "kind": member_issuer.kind,
                    "group": member_issuer.group,
                },
                "duration": cm.member_cert_duration,
                "renewBefore": cm.member_cert_renew_before,
                "dnsNames": [member_tls_identity],
                "usages": ["server auth", "client auth"],
                "privateKey": {
                    "algorithm": "ECDSA",
                    "size": 256,
                }
            }
        });
        store
            .upsert_cert_manager_certificate(namespace, &member_secret, member_cert_manifest)
            .await?;
        Some(member_secret)
    } else {
        None
    };

    // Read CA cert once cert-manager has populated the Secret (if already issued).
    let app_ca_cert_pem = match store.get_secret(namespace, &app_secret).await? {
        Some(secret) => read_secret_utf8(&secret, KEY_CA_CERT)
            .or_else(|| read_secret_utf8(&secret, KEY_APP_CA_CERT))
            .unwrap_or_default(),
        None => String::new(),
    };

    Ok(ReconciledInstanceTls {
        app_tls_secret: app_secret,
        app_ca_cert_pem,
        member_tls_secret,
        renewed: false,
    })
}

async fn reconcile_external_tls(
    store: &dyn KubeStore,
    namespace: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
) -> Result<ReconciledInstanceTls, TlsReconcileError> {
    let ext = spec.tls.external.as_ref().ok_or_else(|| {
        TlsReconcileError::X509("missing spec.tls.external configuration".to_owned())
    })?;
    let app_secret = store
        .get_secret(namespace, &ext.application_secret_ref)
        .await?
        .ok_or_else(|| TlsReconcileError::MissingSecret {
            secret_name: ext.application_secret_ref.clone(),
            reason: "external application TLS Secret not found".to_owned(),
        })?;
    let app_ca_cert = read_secret_utf8(&app_secret, KEY_APP_CA_CERT).ok_or_else(|| {
        TlsReconcileError::MissingSecret {
            secret_name: ext.application_secret_ref.clone(),
            reason: "missing riffdb-ca.pem".to_owned(),
        }
    })?;
    if read_secret_utf8(&app_secret, KEY_SERVER_CHAIN).is_none()
        || read_secret_utf8(&app_secret, KEY_SERVER_KEY).is_none()
    {
        return Err(TlsReconcileError::MissingSecret {
            secret_name: ext.application_secret_ref.clone(),
            reason: "missing server-chain.pem or server-key.pem".to_owned(),
        });
    }

    let member_tls_secret = if spec.topology.mode == ClusterMode::Raft {
        let member_ca_ref = ext.member_ca_secret_ref.as_deref().ok_or_else(|| {
            TlsReconcileError::X509(
                "raft mode with external TLS requires memberCaSecretRef".to_owned(),
            )
        })?;
        let member_ca_secret = store
            .get_secret(namespace, member_ca_ref)
            .await?
            .ok_or_else(|| TlsReconcileError::MissingSecret {
                secret_name: member_ca_ref.to_owned(),
                reason: "external member CA Secret not found".to_owned(),
            })?;
        let member_ca_cert = read_secret_utf8(&member_ca_secret, KEY_MEMBER_CA_CERT)
            .or_else(|| read_secret_utf8(&member_ca_secret, KEY_CA_CERT))
            .ok_or_else(|| TlsReconcileError::MissingSecret {
                secret_name: member_ca_ref.to_owned(),
                reason: "missing member-ca.pem or ca.crt".to_owned(),
            })?;
        if member_ca_cert.trim() == app_ca_cert.trim() {
            return Err(TlsReconcileError::SharedApplicationAndMemberCa);
        }
        Some(instance_member_tls_secret_name(instance_name))
    } else {
        None
    };

    Ok(ReconciledInstanceTls {
        app_tls_secret: ext.application_secret_ref.clone(),
        app_ca_cert_pem: app_ca_cert,
        member_tls_secret,
        renewed: false,
    })
}

fn build_app_identities(
    namespace: &str,
    cluster_name: &str,
    instance_name: &str,
    extra_app_dns_sans: &[String],
) -> Result<Vec<TlsServerIdentity>, TlsReconcileError> {
    let mut raw = vec![
        format!("{cluster_name}.{namespace}.svc"),
        format!("{instance_name}.{cluster_name}-members.{namespace}.svc"),
        "localhost".to_owned(),
        "127.0.0.1".to_owned(),
    ];
    for name in extra_app_dns_sans {
        if !raw.contains(name) {
            raw.push(name.clone());
        }
    }
    raw.into_iter()
        .map(|entry| {
            TlsServerIdentity::parse(&entry)
                .map_err(|err| TlsReconcileError::X509(format!("invalid SAN '{entry}': {err}")))
        })
        .collect()
}

fn cert_needs_renewal(cert_pem: &str, now_unix: u64, renew_before_secs: u64) -> bool {
    match certificate_validity_window_unix(cert_pem) {
        Ok((_not_before, not_after)) => now_unix.saturating_add(renew_before_secs) >= not_after,
        Err(_) => true,
    }
}

fn random_hex_32(rng: &SystemRandom) -> Result<String, TlsReconcileError> {
    let mut bytes = [0u8; 32];
    rng.fill(&mut bytes)
        .map_err(|_| TlsReconcileError::EntropyUnavailable)?;
    let mut out = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    Ok(out)
}
