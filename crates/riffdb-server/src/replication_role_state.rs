//! CRC32C-verified runtime replication role persistence (`ADR-0353` Decision 4, `REP-011`).
//!
//! Persists `<data_dir>/replication-role-state-v1.json` across `PromoteFollower`
//! and `DemotePrimaryToFollower` transitions so restarting a `StatefulSet` pod
//! or systemd unit never reverts its runtime role to stale static `ConfigMap`
//! bootstrap `server.mode` defaults.
//!
//! The role state records the instance identity of the store it was written
//! for (`ADR-0398` decision 4, schema `riffdb.replication.role-state/v2`); the
//! file keeps its `-v1.json` name. Every writer reads that identity from the
//! open store. A role state of the earlier schema records no identity and is
//! never applied.

use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::time::Duration;

use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_storage_api::{
    ChangelogHistoryPointV3, ChangelogLineageV3, ChangelogTransactionSequence, LeadershipEpochV1,
    ReplicationSourceHoldIdV1,
};
use riffdb_types::{
    AdministrationSequence, CommitSequence, DatabaseAlias, DatabaseId, DualFrontier,
    ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1, StoreInstanceId, parse_hex16,
    parse_hex32,
};
use serde::{Deserialize, Serialize};

use crate::config::{FollowerSourceConfig, ServerConfig, ServerConfigError, ServerMode};
use crate::process_graph::FollowerDemotionReplayEvidence;

/// The earlier schema, which records no store instance; it is never read as
/// a role state.
#[cfg(test)]
const ROLE_STATE_SCHEMA_V1: &str = "riffdb.replication.role-state/v1";
const ROLE_STATE_SCHEMA_V2: &str = "riffdb.replication.role-state/v2";
const ROLE_STATE_FILE_NAME: &str = "replication-role-state-v1.json";
const MAX_ROLE_STATE_BYTES: u64 = 8_192;
const ATTACHMENT_INTENT_SCHEMA_V1: &str = "riffdb.replication.attachment-intent/v1";
const ATTACHMENT_INTENT_FILE_NAME: &str = "replication-attachment-intent-v1.json";
const MAX_ATTACHMENT_INTENT_BYTES: u64 = 1_048_576;

/// Durable CRC32C-verified intent persisted before draining or converting a
/// demoted primary store into an attached follower (`ADR-0359`, F-06/F-08).
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PersistedAttachmentIntentV1 {
    pub(crate) target_role: PersistedReplicationRoleV1,
    pub(crate) expected_handoff_sequence: u64,
    pub(crate) expected_handoff_history_hash: String,
    pub(crate) expected_handoff_application_sequence: Option<u64>,
    pub(crate) expected_handoff_administration_sequence: Option<u64>,
    pub(crate) expected_anchor_sequence: u64,
    pub(crate) expected_anchor_history_hash: String,
    pub(crate) expected_anchor_application_sequence: Option<u64>,
    pub(crate) expected_anchor_administration_sequence: Option<u64>,
    pub(crate) handoff_promotion_receipt_hex: String,
}

impl std::fmt::Debug for PersistedAttachmentIntentV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PersistedAttachmentIntentV1([redacted])")
    }
}

#[derive(Serialize)]
struct CanonicalAttachmentIntentRef<'a> {
    schema: &'static str,
    database_alias: &'a str,
    intent: &'a PersistedAttachmentIntentV1,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachmentIntentEnvelopeV1 {
    schema: String,
    database_alias: String,
    intent: PersistedAttachmentIntentV1,
    crc32c_hex: String,
}

/// Computes the `<data_dir>/replication-attachment-intent-v1.json` path.
#[must_use]
/// The data directory of the database file at `database_path`: the directory
/// that holds the file and, beside it, its role state and attachment intent.
pub(crate) fn data_directory_of(database_path: &Path) -> &Path {
    database_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

pub(crate) fn attachment_intent_path(database_path: &Path, alias: &DatabaseAlias) -> PathBuf {
    let dir = data_directory_of(database_path);
    if alias.as_str() == "default" {
        dir.join(ATTACHMENT_INTENT_FILE_NAME)
    } else {
        dir.join(format!("{}-{ATTACHMENT_INTENT_FILE_NAME}", alias.as_str()))
    }
}

fn compute_attachment_intent_crc_hex(
    alias: &str,
    intent: &PersistedAttachmentIntentV1,
) -> Result<String, std::io::Error> {
    let payload = serde_json::to_vec(&CanonicalAttachmentIntentRef {
        schema: ATTACHMENT_INTENT_SCHEMA_V1,
        database_alias: alias,
        intent,
    })
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "serialize attachment intent payload",
        )
    })?;
    Ok(format!("{:08x}", crc32c(&payload)))
}

/// Atomically writes and fsyncs `<data_dir>/replication-attachment-intent-v1.json`
/// with mode `0600` and CRC32C protection (`ADR-0359`).
pub(crate) fn persist_attachment_intent(
    database_path: &Path,
    alias: &DatabaseAlias,
    intent: &PersistedAttachmentIntentV1,
) -> Result<(), std::io::Error> {
    let path = attachment_intent_path(database_path, alias);
    let parent = data_directory_of(database_path);
    fs::create_dir_all(parent)?;
    let crc32c_hex = compute_attachment_intent_crc_hex(alias.as_str(), intent)?;
    let envelope = AttachmentIntentEnvelopeV1 {
        schema: ATTACHMENT_INTENT_SCHEMA_V1.to_owned(),
        database_alias: alias.as_str().to_owned(),
        intent: intent.clone(),
        crc32c_hex,
    };
    let mut encoded = serde_json::to_vec_pretty(&envelope).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "serialize attachment intent envelope",
        )
    })?;
    encoded.push(b'\n');
    if encoded.len() as u64 > MAX_ATTACHMENT_INTENT_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "attachment intent exceeds maximum size",
        ));
    }

    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);
    {
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp_path)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, &path)?;
    if let Ok(dir_file) = OpenOptions::new().read(true).open(parent) {
        let _ = dir_file.sync_all();
    }
    Ok(())
}

/// Loads and CRC32C-verifies `<data_dir>/replication-attachment-intent-v1.json` if present.
pub(crate) fn load_verified_attachment_intent(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<Option<PersistedAttachmentIntentV1>, ServerConfigError> {
    let path = attachment_intent_path(database_path, alias);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(ServerConfigError::InvalidFollowerConfiguration),
    };
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_ATTACHMENT_INTENT_BYTES {
        return Err(ServerConfigError::InvalidFollowerConfiguration);
    }
    let mut file =
        fs::File::open(&path).map_err(|_| ServerConfigError::InvalidFollowerConfiguration)?;
    let mut bytes = Vec::with_capacity(usize::try_from(metadata.len()).unwrap_or(0));
    std::io::Read::by_ref(&mut file)
        .take(MAX_ATTACHMENT_INTENT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ServerConfigError::InvalidFollowerConfiguration)?;
    if bytes.len() as u64 > MAX_ATTACHMENT_INTENT_BYTES {
        return Err(ServerConfigError::InvalidFollowerConfiguration);
    }
    let envelope: AttachmentIntentEnvelopeV1 = serde_json::from_slice(&bytes)
        .map_err(|_| ServerConfigError::InvalidFollowerConfiguration)?;
    if envelope.schema != ATTACHMENT_INTENT_SCHEMA_V1 || envelope.database_alias != alias.as_str() {
        return Err(ServerConfigError::InvalidFollowerConfiguration);
    }
    let expected_crc = compute_attachment_intent_crc_hex(alias.as_str(), &envelope.intent)
        .map_err(|_| ServerConfigError::InvalidFollowerConfiguration)?;
    if envelope.crc32c_hex != expected_crc {
        return Err(ServerConfigError::InvalidFollowerConfiguration);
    }
    Ok(Some(envelope.intent))
}

/// Removes `<data_dir>/replication-attachment-intent-v1.json` if present and fsyncs its parent directory.
pub(crate) fn remove_attachment_intent(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<(), std::io::Error> {
    let path = attachment_intent_path(database_path, alias);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty())
        && let Ok(dir_file) = OpenOptions::new().read(true).open(parent)
    {
        let _ = dir_file.sync_all();
    }
    Ok(())
}

const SUFFIX_INTENT_SCHEMA_V1: &str = "riffdb.replication.suffix-intent/v1";
const SUFFIX_INTENT_FILE_NAME: &str = "replication-suffix-intent-v1.json";
const MAX_SUFFIX_INTENT_BYTES: u64 = 4_096;

/// How a member discards the range its designee's suffix receipt names
/// (ADR-0410 Amendment 8 decision 5, Amendment 10 decisions 3 and 4).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SuffixDiscardPathV1 {
    /// Every frame in the range is source-only: the primary store converts
    /// at the anchor in place, keeping the state at the fork point.
    InPlace,
    /// A frame in the range carries a mutation: a sibling store is rebuilt
    /// from the designee under the receipt and swapped in.
    Sibling,
}

/// The durable CRC32C-verified intent a member writes before it discards the
/// range of its designee's suffix receipt, naming the receipt's key and the
/// path (ADR-0410 Amendment 8 decision 5, Amendment 10 decision 3). A crash
/// resumes from it; it is removed once the member re-attaches.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PersistedSuffixIntentV1 {
    pub(crate) path: SuffixDiscardPathV1,
    pub(crate) node_id: u64,
    pub(crate) predecessor_incarnation: u64,
    pub(crate) fork_point_sequence: u64,
    pub(crate) fork_point_history_hash: String,
    pub(crate) range_end_sequence: u64,
    pub(crate) range_end_history_hash: String,
}

#[derive(Serialize)]
struct CanonicalSuffixIntentRef<'a> {
    schema: &'static str,
    database_alias: &'a str,
    intent: &'a PersistedSuffixIntentV1,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SuffixIntentEnvelopeV1 {
    schema: String,
    database_alias: String,
    intent: PersistedSuffixIntentV1,
    crc32c_hex: String,
}

/// `<data_dir>/replication-suffix-intent-v1.json`, or its alias-prefixed
/// name for a named database.
pub(crate) fn suffix_intent_path(database_path: &Path, alias: &DatabaseAlias) -> PathBuf {
    let dir = data_directory_of(database_path);
    if alias.as_str() == "default" {
        dir.join(SUFFIX_INTENT_FILE_NAME)
    } else {
        dir.join(format!("{}-{SUFFIX_INTENT_FILE_NAME}", alias.as_str()))
    }
}

fn suffix_intent_crc_hex(
    alias: &str,
    intent: &PersistedSuffixIntentV1,
) -> Result<String, std::io::Error> {
    let payload = serde_json::to_vec(&CanonicalSuffixIntentRef {
        schema: SUFFIX_INTENT_SCHEMA_V1,
        database_alias: alias,
        intent,
    })
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize suffix intent"))?;
    Ok(format!("{:08x}", crc32c(&payload)))
}

/// Atomically writes and fsyncs the suffix intent with mode `0600`.
pub(crate) fn persist_suffix_intent(
    database_path: &Path,
    alias: &DatabaseAlias,
    intent: &PersistedSuffixIntentV1,
) -> Result<(), std::io::Error> {
    let path = suffix_intent_path(database_path, alias);
    let parent = data_directory_of(database_path);
    let envelope = SuffixIntentEnvelopeV1 {
        schema: SUFFIX_INTENT_SCHEMA_V1.to_owned(),
        database_alias: alias.as_str().to_owned(),
        intent: intent.clone(),
        crc32c_hex: suffix_intent_crc_hex(alias.as_str(), intent)?,
    };
    let mut encoded = serde_json::to_vec_pretty(&envelope).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize suffix intent")
    })?;
    encoded.push(b'\n');
    if encoded.len() as u64 > MAX_SUFFIX_INTENT_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "suffix intent exceeds maximum size",
        ));
    }
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);
    {
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp_path)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, &path)?;
    OpenOptions::new().read(true).open(parent)?.sync_all()
}

/// Loads and CRC32C-verifies the suffix intent if present; a damaged one is
/// refused, never ignored.
pub(crate) fn load_verified_suffix_intent(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<Option<PersistedSuffixIntentV1>, std::io::Error> {
    let invalid = || std::io::Error::new(std::io::ErrorKind::InvalidData, "suffix intent");
    let path = suffix_intent_path(database_path, alias);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_SUFFIX_INTENT_BYTES {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    fs::File::open(&path)?
        .take(MAX_SUFFIX_INTENT_BYTES + 1)
        .read_to_end(&mut bytes)?;
    let envelope: SuffixIntentEnvelopeV1 = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if envelope.schema != SUFFIX_INTENT_SCHEMA_V1
        || envelope.database_alias != alias.as_str()
        || envelope.crc32c_hex != suffix_intent_crc_hex(alias.as_str(), &envelope.intent)?
    {
        return Err(invalid());
    }
    Ok(Some(envelope.intent))
}

/// The file marking a deposed primary's store conversion whose post-commit
/// retirement of the primary's journal sidecars, sealed extents and receipts
/// may not have run (ADR-0410 Amendment 9 decision 3). Its presence is the
/// evidence; it carries no content. Written and synced before the conversion
/// commits, it is removed only after that retirement, so a start that finds
/// it beside an attached follower retires them before any follower open.
const CONVERSION_MARKER_FILE_NAME: &str = "replication-conversion-pending-v1";

/// The conversion marker's path for `database_path` and `alias`.
pub(crate) fn conversion_marker_path(database_path: &Path, alias: &DatabaseAlias) -> PathBuf {
    let dir = data_directory_of(database_path);
    if alias.as_str() == "default" {
        dir.join(CONVERSION_MARKER_FILE_NAME)
    } else {
        dir.join(format!("{}-{CONVERSION_MARKER_FILE_NAME}", alias.as_str()))
    }
}

/// Durably writes the conversion marker: the file and its directory synced.
pub(crate) fn persist_conversion_marker(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<(), std::io::Error> {
    let path = conversion_marker_path(database_path, alias);
    {
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(&path)?.sync_all()?;
    }
    OpenOptions::new()
        .read(true)
        .open(data_directory_of(database_path))?
        .sync_all()
}

/// Durably removes the conversion marker, if present.
pub(crate) fn remove_conversion_marker(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<(), std::io::Error> {
    match fs::remove_file(conversion_marker_path(database_path, alias)) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    }
    OpenOptions::new()
        .read(true)
        .open(data_directory_of(database_path))?
        .sync_all()
}

/// Removes the suffix intent if present and fsyncs its directory.
pub(crate) fn remove_suffix_intent(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<(), std::io::Error> {
    let path = suffix_intent_path(database_path, alias);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    }
    OpenOptions::new()
        .read(true)
        .open(data_directory_of(database_path))?
        .sync_all()
}

pub(crate) fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().chunks_exact(2) {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

/// Retained lossless-demotion evidence allowing post-attachment idempotent replay (`ADR-0353`, `REC-001`).
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DemotedFromEvidenceV1 {
    pub(crate) fence_operation_id: String,
    pub(crate) previous_leadership_epoch: u64,
    pub(crate) target_hold_id: String,
    pub(crate) registration_generation: u64,
    pub(crate) handoff_sequence: u64,
    pub(crate) handoff_history_hash: String,
    pub(crate) handoff_application_sequence: Option<u64>,
    pub(crate) handoff_administration_sequence: Option<u64>,
    pub(crate) anchor_sequence: u64,
    pub(crate) anchor_history_hash: String,
    pub(crate) anchor_application_sequence: Option<u64>,
    pub(crate) anchor_administration_sequence: Option<u64>,
}

impl DemotedFromEvidenceV1 {
    pub(crate) fn from_points(
        request: &riffdb_service::DemotePrimaryToFollowerRequest,
        handoff: ChangelogHistoryPointV3,
        anchor: ChangelogHistoryPointV3,
    ) -> Self {
        Self {
            fence_operation_id: format_uuid_hyphenated(request.fence_operation_id().as_bytes()),
            previous_leadership_epoch: request.target().leadership_epoch().get(),
            target_hold_id: format_hex(request.target().hold_id().as_bytes()),
            registration_generation: request.generation().get(),
            handoff_sequence: handoff.sequence().get(),
            handoff_history_hash: format_hex(&handoff.history_hash()),
            handoff_application_sequence: handoff.frontier().application().map(|s| s.get()),
            handoff_administration_sequence: handoff.frontier().administration().map(|s| s.get()),
            anchor_sequence: anchor.sequence().get(),
            anchor_history_hash: format_hex(&anchor.history_hash()),
            anchor_application_sequence: anchor.frontier().application().map(|s| s.get()),
            anchor_administration_sequence: anchor.frontier().administration().map(|s| s.get()),
        }
    }
}

/// Runtime replication role persisted beside the database file (`ADR-0353` Decision 4).
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum PersistedReplicationRoleV1 {
    Primary {
        database_id: String,
        history_incarnation: u64,
        leadership_epoch: u64,
    },
    DemotedStandby {
        database_id: String,
        history_incarnation: u64,
        leadership_epoch: u64,
        fence_operation_id: String,
        target_hold_id: String,
        registration_generation: u64,
        handoff_sequence: u64,
        handoff_history_hash: String,
    },
    AttachedFollower {
        endpoint: String,
        server_name: String,
        trust_root: String,
        credential_file: String,
        database: String,
        database_id: String,
        history_incarnation: u64,
        leadership_epoch: u64,
        hold_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        demoted_from: Option<Box<DemotedFromEvidenceV1>>,
    },
}

impl PersistedReplicationRoleV1 {
    /// The database every role variant records, the identity that binds the
    /// role state to its store; `None` when the recorded value is malformed.
    pub(crate) fn database_id(&self) -> Option<DatabaseId> {
        let (Self::Primary { database_id, .. }
        | Self::DemotedStandby { database_id, .. }
        | Self::AttachedFollower { database_id, .. }) = self;
        parse_uuid_bytes(database_id).and_then(|bytes| DatabaseId::from_bytes(bytes).ok())
    }

    pub(crate) fn with_demoted_from(mut self, evidence: DemotedFromEvidenceV1) -> Self {
        if let Self::AttachedFollower { demoted_from, .. } = &mut self {
            *demoted_from = Some(Box::new(evidence));
        }
        self
    }
}

impl std::fmt::Debug for PersistedReplicationRoleV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PersistedReplicationRoleV1([redacted])")
    }
}

/// The CRC covers these fields in this order: the store instance identity is
/// bound to the role exactly as the alias is.
#[derive(Serialize)]
struct CanonicalPayloadRef<'a> {
    schema: &'static str,
    database_alias: &'a str,
    store_instance_id: &'a str,
    state: &'a PersistedReplicationRoleV1,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleStateEnvelopeV2 {
    schema: String,
    database_alias: String,
    store_instance_id: String,
    state: PersistedReplicationRoleV1,
    crc32c_hex: String,
}

/// A CRC-verified role state and the store instance it was written for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct VerifiedRoleState {
    pub(crate) store_instance: StoreInstanceId,
    pub(crate) role: PersistedReplicationRoleV1,
}

/// Why a present role state is not applied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RoleStateReadError {
    /// Unreadable, malformed, of another alias or of the earlier v1 schema,
    /// failing its CRC, or without a well-formed store instance identity.
    Invalid,
}

/// Computes the `<data_dir>/replication-role-state-v1.json` path for `database_path` and `alias`.
#[must_use]
pub(crate) fn role_state_path(database_path: &Path, alias: &DatabaseAlias) -> PathBuf {
    let dir = data_directory_of(database_path);
    if alias.as_str() == "default" {
        dir.join(ROLE_STATE_FILE_NAME)
    } else {
        dir.join(format!("{}-{ROLE_STATE_FILE_NAME}", alias.as_str()))
    }
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if (crc & 1) != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

fn compute_crc_hex(
    alias: &str,
    store_instance_id: &str,
    state: &PersistedReplicationRoleV1,
) -> Result<String, std::io::Error> {
    let payload = serde_json::to_vec(&CanonicalPayloadRef {
        schema: ROLE_STATE_SCHEMA_V2,
        database_alias: alias,
        store_instance_id,
        state,
    })
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize role payload"))?;
    let crc = crc32c(&payload);
    Ok(format!("{crc:08x}"))
}

/// Atomically writes and fsyncs `<data_dir>/replication-role-state-v1.json` with CRC32C.
/// `store_instance` is the identity of the store the role is for, read from
/// that open store, never from another role state (`ADR-0398` decision 4).
pub(crate) fn persist_role_state(
    database_path: &Path,
    alias: &DatabaseAlias,
    store_instance: StoreInstanceId,
    state: &PersistedReplicationRoleV1,
) -> Result<(), std::io::Error> {
    let path = role_state_path(database_path, alias);
    let parent = data_directory_of(database_path);
    fs::create_dir_all(parent)?;
    let store_instance_id = format_uuid_hyphenated(store_instance.as_bytes());
    let crc32c_hex = compute_crc_hex(alias.as_str(), &store_instance_id, state)?;
    let envelope = RoleStateEnvelopeV2 {
        schema: ROLE_STATE_SCHEMA_V2.to_owned(),
        database_alias: alias.as_str().to_owned(),
        store_instance_id,
        state: state.clone(),
        crc32c_hex,
    };
    let mut encoded = serde_json::to_vec_pretty(&envelope)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "serialize envelope"))?;
    encoded.push(b'\n');

    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
    }
    fs::rename(&tmp_path, &path)?;
    if let Ok(dir_file) = OpenOptions::new().read(true).open(parent) {
        let _ = dir_file.sync_all();
    }
    Ok(())
}

/// Removes `<data_dir>/replication-role-state-v1.json` for `alias` if present
/// and fsyncs the parent directory. Used when a control-plane member's store
/// is replaced by a rebuilt sibling store (which mints a new store instance)
/// or converted in place from a deposed primary to an attached follower so a
/// stale role state from the replaced primary cannot fail the next startup
/// closed with `RoleStateOfAnotherStore`.
pub(crate) fn remove_role_state(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<(), std::io::Error> {
    let path = role_state_path(database_path, alias);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    }
    OpenOptions::new()
        .read(true)
        .open(data_directory_of(database_path))?
        .sync_all()
}

/// Loads and CRC32C-verifies `<data_dir>/replication-role-state-v1.json` if
/// present. Startup binds it to its store first (`crate::data_directory`).
pub(crate) fn load_verified_role_state(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<Option<PersistedReplicationRoleV1>, ServerConfigError> {
    load_role_state_with_store_instance(database_path, alias)
        .map(|verified| verified.map(|verified| verified.role))
        .map_err(|_| ServerConfigError::InvalidFollowerConfiguration)
}

/// Loads and CRC32C-verifies the role state with the store instance it was
/// written for. A missing or malformed identity is an invalid role state, and
/// so is one of the earlier v1 schema, which records no store instance and
/// binds no store (ADR-0399 decision 11).
pub(crate) fn load_role_state_with_store_instance(
    database_path: &Path,
    alias: &DatabaseAlias,
) -> Result<Option<VerifiedRoleState>, RoleStateReadError> {
    let invalid = RoleStateReadError::Invalid;
    let path = role_state_path(database_path, alias);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(invalid),
    };
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_ROLE_STATE_BYTES {
        return Err(invalid);
    }
    let mut file = fs::File::open(&path).map_err(|_| invalid)?;
    let mut bytes = Vec::with_capacity(usize::try_from(metadata.len()).unwrap_or(0));
    std::io::Read::by_ref(&mut file)
        .take(MAX_ROLE_STATE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid)?;
    if bytes.len() as u64 > MAX_ROLE_STATE_BYTES {
        return Err(invalid);
    }
    let envelope: RoleStateEnvelopeV2 = serde_json::from_slice(&bytes).map_err(|_| invalid)?;
    if envelope.schema != ROLE_STATE_SCHEMA_V2 || envelope.database_alias != alias.as_str() {
        return Err(invalid);
    }
    let expected_crc =
        compute_crc_hex(alias.as_str(), &envelope.store_instance_id, &envelope.state)
            .map_err(|_| invalid)?;
    if envelope.crc32c_hex != expected_crc {
        return Err(invalid);
    }
    let store_instance = parse_uuid_bytes(&envelope.store_instance_id)
        .and_then(|bytes| StoreInstanceId::from_bytes(bytes).ok())
        .ok_or(invalid)?;
    Ok(Some(VerifiedRoleState {
        store_instance,
        role: envelope.state,
    }))
}

/// Resolves an `AttachedFollower` role state into a validated `FollowerSourceConfig`.
pub(crate) fn resolve_attached_follower_config(
    role: &PersistedReplicationRoleV1,
) -> Result<FollowerSourceConfig, ServerConfigError> {
    let invalid = || ServerConfigError::InvalidFollowerConfiguration;
    let PersistedReplicationRoleV1::AttachedFollower {
        endpoint,
        server_name,
        trust_root,
        credential_file,
        database,
        database_id: database_id_str,
        history_incarnation,
        leadership_epoch,
        hold_id: hold_id_hex,
        ..
    } = role
    else {
        return Err(invalid());
    };
    let parsed_endpoint = CanonicalHttpsEndpoint::parse(endpoint).map_err(|_| invalid())?;
    let trust_path = PathBuf::from(trust_root);
    let cred_path = PathBuf::from(credential_file);
    if !trust_path.is_absolute() || !cred_path.is_absolute() {
        return Err(invalid());
    }
    let trust_protected = ProtectedFilePath::new(trust_path).map_err(|_| invalid())?;
    let cred_protected = ProtectedFilePath::new(cred_path).map_err(|_| invalid())?;
    let identity = TlsServerIdentity::parse(server_name).map_err(|_| invalid())?;
    let tls = TlsClientConfig::new(
        parsed_endpoint,
        trust_protected,
        identity,
        Duration::from_secs(5),
        Duration::from_secs(30),
        NonZeroU32::MIN,
        NonZeroU32::MIN,
    )
    .map_err(|_| invalid())?;
    if database_id_str.len() != 36
        || database_id_str
            .bytes()
            .enumerate()
            .any(|(i, b)| matches!(i, 8 | 13 | 18 | 23) && b != b'-')
    {
        return Err(invalid());
    }
    let compact: String = database_id_str.chars().filter(|c| *c != '-').collect();
    let database_id = DatabaseId::from_bytes(parse_hex16(&compact).map_err(|_| invalid())?)
        .map_err(|_| invalid())?;
    let lineage = ChangelogLineageV3::new_with_catalog(
        database_id,
        *history_incarnation,
        LeadershipEpochV1::new(*leadership_epoch).ok_or_else(invalid)?,
        riffdb_storage_redb::replication_catalog_digest(),
    )
    .map_err(|_| invalid())?;
    let hold = ReplicationSourceHoldIdV1::new(parse_hex16(hold_id_hex).map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
    let db_alias = DatabaseAlias::new(database.clone()).map_err(|_| invalid())?;
    Ok(FollowerSourceConfig {
        tls: Some(tls),
        credential: cred_protected,
        database: db_alias,
        lineage,
        hold,
    })
}

/// Extracts post-attachment `DemotePrimaryToFollower` replay evidence when present and valid.
pub(crate) fn resolve_demotion_replay_evidence(
    role: &PersistedReplicationRoleV1,
) -> Option<FollowerDemotionReplayEvidence> {
    let PersistedReplicationRoleV1::AttachedFollower {
        database_id: database_id_str,
        history_incarnation,
        leadership_epoch,
        hold_id: attached_hold_hex,
        demoted_from: Some(ev),
        ..
    } = role
    else {
        return None;
    };
    let db_id = parse_uuid_bytes(database_id_str).and_then(|b| DatabaseId::from_bytes(b).ok())?;
    let fence_op_id = parse_uuid_bytes(&ev.fence_operation_id)
        .and_then(|b| ReplicationFenceOperationId::from_bytes(b).ok())?;
    let prev_epoch = LeadershipEpochV1::new(ev.previous_leadership_epoch)?;
    let target_hold = ReplicationSourceHoldIdV1::new(parse_hex16(&ev.target_hold_id).ok()?)?;
    let target = ReplicationFollowerAuditTargetV1::new(
        db_id,
        *history_incarnation,
        prev_epoch,
        target_hold,
    )?;
    let registration_generation = ChangelogTransactionSequence::new(ev.registration_generation)?;
    let handoff_point = reconstruct_history_point(
        ev.handoff_sequence,
        &ev.handoff_history_hash,
        ev.handoff_application_sequence,
        ev.handoff_administration_sequence,
    )?;
    let anchor_point = reconstruct_history_point(
        ev.anchor_sequence,
        &ev.anchor_history_hash,
        ev.anchor_application_sequence,
        ev.anchor_administration_sequence,
    )?;
    let attached_leadership_epoch = LeadershipEpochV1::new(*leadership_epoch)?;
    let attached_hold_id = ReplicationSourceHoldIdV1::new(parse_hex16(attached_hold_hex).ok()?)?;
    Some(FollowerDemotionReplayEvidence {
        fence_operation_id: fence_op_id,
        target,
        registration_generation,
        handoff_point,
        anchor_point,
        attached_leadership_epoch,
        attached_hold_id,
    })
}

fn parse_uuid_bytes(uuid: &str) -> Option<[u8; 16]> {
    if uuid.len() != 36
        || uuid
            .bytes()
            .enumerate()
            .any(|(i, b)| matches!(i, 8 | 13 | 18 | 23) && b != b'-')
    {
        return None;
    }
    let compact: String = uuid.chars().filter(|c| *c != '-').collect();
    parse_hex16(&compact).ok()
}

pub(crate) fn reconstruct_history_point(
    sequence: u64,
    history_hash_hex: &str,
    app_seq: Option<u64>,
    admin_seq: Option<u64>,
) -> Option<ChangelogHistoryPointV3> {
    let seq = ChangelogTransactionSequence::new(sequence)?;
    let hash = parse_hex32(history_hash_hex).ok()?;
    let app = match app_seq {
        Some(v) => Some(CommitSequence::new(v)?),
        None => None,
    };
    let admin = match admin_seq {
        Some(v) => Some(AdministrationSequence::new(v)?),
        None => None,
    };
    Some(ChangelogHistoryPointV3::new(
        seq,
        hash,
        DualFrontier::new(app, admin),
    ))
}

/// Applies persisted `<data_dir>/replication-role-state-v1.json` overrides over static bootstrap `ServerConfig`.
/// Applies role states already read and bound to their stores, one entry per
/// configured database in configuration order. The caller reads each exactly
/// once, under the data-directory lock (`crate::data_directory`).
pub(crate) fn apply_persisted_role_overrides(
    config: &mut ServerConfig,
    roles: &[Option<VerifiedRoleState>],
) -> Result<(), ServerConfigError> {
    if roles.len() != config.databases().len() {
        return Err(ServerConfigError::InvalidFollowerConfiguration);
    }
    let mut any_override = false;
    let mut any_follower = false;
    for (db, persisted) in config.databases_mut().iter_mut().zip(roles) {
        if let Some(verified) = persisted {
            any_override = true;
            match &verified.role {
                PersistedReplicationRoleV1::Primary { .. }
                | PersistedReplicationRoleV1::DemotedStandby { .. } => {
                    db.set_follower_override(None);
                    db.set_bound_store_instance(None);
                }
                role @ PersistedReplicationRoleV1::AttachedFollower { .. } => {
                    let mut source_cfg = resolve_attached_follower_config(role)?;
                    // Under a control plane a member streams from a member's
                    // cluster listener, never the application endpoint an
                    // earlier role state may record (ADR-0393 decision 8):
                    // the configured source's endpoint and TLS govern, and
                    // the role state keeps the lineage and hold it attached.
                    if crate::control_plane_host::hosted_for(db.alias())
                        && let Some(configured) = db.follower()
                    {
                        source_cfg.tls = configured.tls.clone();
                    }
                    db.set_follower_override(Some(source_cfg));
                    // A follower that bootstraps a missing store gives it
                    // this identity, so the role state keeps binding it.
                    db.set_bound_store_instance(Some(verified.store_instance));
                }
            }
        }
        if db.follower().is_some() {
            any_follower = true;
        }
    }
    if any_override {
        config.set_mode_override(if any_follower {
            ServerMode::Follower
        } else {
            ServerMode::Primary
        });
    }
    Ok(())
}

pub(crate) fn format_uuid_hyphenated(bytes: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

pub(crate) fn format_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: REP-011
    #[test]
    fn role_state_roundtrips_and_fails_closed_on_crc32c_tampering() {
        let dir =
            std::env::temp_dir().join(format!("riffdb-role-state-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("riffdb.redb");
        let alias = DatabaseAlias::new("default".to_owned()).unwrap();

        assert!(
            load_verified_role_state(&db_path, &alias)
                .unwrap()
                .is_none()
        );

        let state = PersistedReplicationRoleV1::Primary {
            database_id: "018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned(),
            history_incarnation: 1,
            leadership_epoch: 2,
        };
        let store_instance =
            StoreInstanceId::from_unix_milliseconds_and_random(1_700_000_000_000, [7; 10]).unwrap();
        persist_role_state(&db_path, &alias, store_instance, &state).unwrap();
        assert_eq!(
            load_verified_role_state(&db_path, &alias).unwrap(),
            Some(state.clone())
        );
        assert_eq!(
            load_role_state_with_store_instance(&db_path, &alias).unwrap(),
            Some(VerifiedRoleState {
                store_instance,
                role: state,
            })
        );

        let file_path = role_state_path(&db_path, &alias);
        let mut tampered = fs::read_to_string(&file_path).unwrap();
        let original = tampered.clone();
        tampered = tampered.replace("\"leadership_epoch\": 2", "\"leadership_epoch\": 9");
        fs::write(&file_path, tampered).unwrap();
        assert!(load_verified_role_state(&db_path, &alias).is_err());

        // The identity is covered by the CRC, and an earlier-schema role state
        // is invalid.
        let other = format_uuid_hyphenated(
            StoreInstanceId::from_unix_milliseconds_and_random(1_700_000_000_000, [8; 10])
                .unwrap()
                .as_bytes(),
        );
        let own = format_uuid_hyphenated(store_instance.as_bytes());
        fs::write(&file_path, original.replace(&own, &other)).unwrap();
        assert_eq!(
            load_role_state_with_store_instance(&db_path, &alias),
            Err(RoleStateReadError::Invalid)
        );
        fs::write(
            &file_path,
            original.replace(ROLE_STATE_SCHEMA_V2, ROLE_STATE_SCHEMA_V1),
        )
        .unwrap();
        assert_eq!(
            load_role_state_with_store_instance(&db_path, &alias),
            Err(RoleStateReadError::Invalid)
        );
        assert!(load_verified_role_state(&db_path, &alias).is_err());

        let intent = PersistedAttachmentIntentV1 {
            target_role: PersistedReplicationRoleV1::AttachedFollower {
                endpoint: "https://127.0.0.1:8443".to_owned(),
                server_name: "localhost".to_owned(),
                trust_root: "/tmp/ca.pem".to_owned(),
                credential_file: "/tmp/cred".to_owned(),
                database: "default".to_owned(),
                database_id: "018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned(),
                history_incarnation: 1,
                leadership_epoch: 2,
                hold_id: "0102030405060708090a0b0c0d0e0f10".to_owned(),
                demoted_from: None,
            },
            expected_handoff_sequence: 10,
            expected_handoff_history_hash: "00".repeat(32),
            expected_handoff_application_sequence: Some(4),
            expected_handoff_administration_sequence: Some(2),
            expected_anchor_sequence: 11,
            expected_anchor_history_hash: "11".repeat(32),
            expected_anchor_application_sequence: Some(4),
            expected_anchor_administration_sequence: Some(3),
            handoff_promotion_receipt_hex: "aabbccdd".to_owned(),
        };
        persist_attachment_intent(&db_path, &alias, &intent).unwrap();
        assert_eq!(
            load_verified_attachment_intent(&db_path, &alias).unwrap(),
            Some(intent)
        );
        let intent_file = attachment_intent_path(&db_path, &alias);
        let tampered_intent = fs::read_to_string(&intent_file)
            .unwrap()
            .replace("aabbccdd", "aabbccde");
        fs::write(&intent_file, tampered_intent).unwrap();
        assert!(load_verified_attachment_intent(&db_path, &alias).is_err());
        remove_attachment_intent(&db_path, &alias).unwrap();
        assert!(
            load_verified_attachment_intent(&db_path, &alias)
                .unwrap()
                .is_none()
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
