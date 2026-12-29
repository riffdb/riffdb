//! Read-only backup inventory validator and verified object-storage sync
//! (`ADR-0050`, `ADR-0443` Decision 2, `WP-1047`).
//!
//! Enforces RiffDB's closed backup inventory (`docs/backup-restore.md`):
//! - Five required regular files: `database.redb`, `journal.riffextent`,
//!   `format.riffdb`, `format-fence.riffdb`, `manifest.riffdb`
//! - Zero or more regular sealed extents: `journal.sealed.<20-digit>.riffextent`
//! - Strictly forbids symlinks, subdirectories, `.maintenance/`, and unknown files.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use k8s_openapi::api::core::v1::Secret;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::crd::ObjectStoreSpec;
use crate::ports::{
    Clock, ObjectStoragePort, PortError, PortFuture, UploadedBackupReceipt, read_secret_utf8,
};
use crate::s3::{S3Credentials, S3HttpClient, sha256_hex};

/// Five fixed regular files required in every valid RiffDB backup directory.
pub const REQUIRED_BACKUP_FILES: [&str; 5] = [
    "database.redb",
    "format-fence.riffdb",
    "format.riffdb",
    "journal.riffextent",
    "manifest.riffdb",
];

/// Sidecar upload index written beside backup artifacts in S3 to verify complete
/// download integrity before atomic placement into `backup_root`.
pub const UPLOAD_INDEX_FILENAME: &str = "riffdb-upload-index-v1.json";

/// Schema tag for the object-store upload integrity index.
pub const UPLOAD_INDEX_SCHEMA_V1: &str = "riffdb.backup-upload-index/v1";

/// Verified inventory of one local backup directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedBackupInventory {
    /// Canonical backup directory name (`BackupNameV1`).
    pub backup_name: String,
    /// SHA-256 hex digest of `manifest.riffdb`.
    pub manifest_sha256: String,
    /// Sorted map of regular filename -> `(path, sha256_hex, size_bytes)`.
    pub files: BTreeMap<String, (PathBuf, String, u64)>,
}

/// Persisted object-store integrity index (`riffdb-upload-index-v1.json`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BackupUploadIndexV1 {
    /// Must equal `UPLOAD_INDEX_SCHEMA_V1`.
    pub schema: String,
    /// Canonical backup name.
    pub backup_name: String,
    /// SHA-256 hex digest of `manifest.riffdb`.
    pub manifest_sha256: String,
    /// Canonical sorted map of filename -> SHA-256 hex digest.
    pub files_sha256: BTreeMap<String, String>,
}

/// Errors emitted while inspecting, uploading, or verifying a backup inventory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackupSyncError {
    /// Attempted to inspect reserved `.maintenance` subtree.
    ReservedMaintenancePath,
    /// Directory is missing one of the five required fixed backup files.
    MissingRequiredFile(String),
    /// Directory contains a symlink, subdirectory, or file outside the closed inventory.
    UnexpectedInventoryEntry(String),
    /// Uploaded or downloaded file digest did not match the recorded checksum or expected manifest SHA-256.
    ChecksumMismatch {
        /// File name that failed verification.
        file: String,
    },
    /// I/O or JSON error.
    Io(String),
}

impl fmt::Display for BackupSyncError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReservedMaintenancePath => {
                formatter.write_str("backup-sync-agent refuses to touch .maintenance/")
            }
            Self::MissingRequiredFile(name) => {
                write!(formatter, "backup directory missing required file '{name}'")
            }
            Self::UnexpectedInventoryEntry(name) => write!(
                formatter,
                "backup directory contains disallowed entry '{name}' outside closed inventory"
            ),
            Self::ChecksumMismatch { file } => {
                write!(formatter, "SHA-256 integrity mismatch on '{file}'")
            }
            Self::Io(msg) => write!(formatter, "backup sync I/O error: {msg}"),
        }
    }
}

impl std::error::Error for BackupSyncError {}

/// Checks whether a filename is a valid sealed journal extent
/// (`journal.sealed.<20-ascii-digits>.riffextent`).
#[must_use]
pub fn is_sealed_extent_filename(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("journal.sealed.") else {
        return false;
    };
    let Some(digits) = rest.strip_suffix(".riffextent") else {
        return false;
    };
    digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Inspects a local published backup directory read-only, enforcing RiffDB's closed
/// inventory rules and computing SHA-256 digests for every file.
pub fn scan_and_verify_backup_dir(
    backup_dir: &Path,
    backup_name: &str,
) -> Result<VerifiedBackupInventory, BackupSyncError> {
    if backup_name == ".maintenance"
        || backup_dir
            .components()
            .any(|c| c.as_os_str() == ".maintenance")
    {
        return Err(BackupSyncError::ReservedMaintenancePath);
    }

    let entries = fs::read_dir(backup_dir)
        .map_err(|err| BackupSyncError::Io(format!("read_dir {}: {err}", backup_dir.display())))?;

    let mut files: BTreeMap<String, (PathBuf, String, u64)> = BTreeMap::new();
    for entry_res in entries {
        let entry = entry_res.map_err(|err| BackupSyncError::Io(err.to_string()))?;
        let file_name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)
            .map_err(|err| BackupSyncError::Io(format!("stat {file_name}: {err}")))?;

        if !meta.file_type().is_file() {
            return Err(BackupSyncError::UnexpectedInventoryEntry(file_name));
        }

        let allowed = REQUIRED_BACKUP_FILES.contains(&file_name.as_str())
            || is_sealed_extent_filename(&file_name);
        if !allowed {
            return Err(BackupSyncError::UnexpectedInventoryEntry(file_name));
        }

        let bytes = fs::read(&path)
            .map_err(|err| BackupSyncError::Io(format!("read {file_name}: {err}")))?;
        let digest = sha256_hex(&bytes);
        files.insert(file_name, (path, digest, meta.len()));
    }

    for required in REQUIRED_BACKUP_FILES {
        if !files.contains_key(required) {
            return Err(BackupSyncError::MissingRequiredFile(required.to_owned()));
        }
    }

    let manifest_sha256 = files
        .get("manifest.riffdb")
        .map(|(_, digest, _)| digest.clone())
        .ok_or_else(|| BackupSyncError::MissingRequiredFile("manifest.riffdb".to_owned()))?;

    Ok(VerifiedBackupInventory {
        backup_name: backup_name.to_owned(),
        manifest_sha256,
        files,
    })
}

/// Validates a downloaded set of `(filename -> bytes)` against its `BackupUploadIndexV1`
/// and optional pinned `expected_manifest_sha256`, failing closed on any tamper or missing file.
pub fn verify_downloaded_backup_bytes(
    index: &BackupUploadIndexV1,
    expected_manifest_sha256: Option<&str>,
    downloaded_files: &BTreeMap<String, Vec<u8>>,
) -> Result<String, BackupSyncError> {
    if index.schema != UPLOAD_INDEX_SCHEMA_V1 {
        return Err(BackupSyncError::Io(
            "invalid backup upload index schema".to_owned(),
        ));
    }
    if let Some(expected) = expected_manifest_sha256
        && index.manifest_sha256 != expected
    {
        return Err(BackupSyncError::ChecksumMismatch {
            file: "manifest.riffdb".to_owned(),
        });
    }
    for required in REQUIRED_BACKUP_FILES {
        if !index.files_sha256.contains_key(required) {
            return Err(BackupSyncError::MissingRequiredFile(required.to_owned()));
        }
    }
    for (name, expected_sha) in &index.files_sha256 {
        let allowed =
            REQUIRED_BACKUP_FILES.contains(&name.as_str()) || is_sealed_extent_filename(name);
        if !allowed {
            return Err(BackupSyncError::UnexpectedInventoryEntry(name.clone()));
        }
        let bytes = downloaded_files
            .get(name)
            .ok_or_else(|| BackupSyncError::MissingRequiredFile(name.clone()))?;
        let actual = sha256_hex(bytes);
        if &actual != expected_sha {
            return Err(BackupSyncError::ChecksumMismatch { file: name.clone() });
        }
    }
    let manifest_bytes = downloaded_files
        .get("manifest.riffdb")
        .ok_or_else(|| BackupSyncError::MissingRequiredFile("manifest.riffdb".to_owned()))?;
    let actual_manifest = sha256_hex(manifest_bytes);
    if actual_manifest != index.manifest_sha256 {
        return Err(BackupSyncError::ChecksumMismatch {
            file: "manifest.riffdb".to_owned(),
        });
    }
    Ok(actual_manifest)
}

/// Builds the canonical object-storage prefix for one backup (`<prefix>/<backup_name>`).
#[must_use]
pub fn remote_backup_prefix(prefix: &str, backup_name: &str) -> String {
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        backup_name.to_owned()
    } else {
        format!("{trimmed}/{backup_name}")
    }
}

/// Loads S3 credentials from a Kubernetes `Secret` (`access_key_id` + `secret_access_key`).
pub fn load_s3_credentials_from_secret(secret: &Secret) -> Result<S3Credentials, PortError> {
    let access_key_id = read_secret_utf8(secret, "access_key_id")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            PortError::Permanent("S3 credentials Secret missing access_key_id".to_owned())
        })?;
    let secret_access_key = read_secret_utf8(secret, "secret_access_key")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            PortError::Permanent("S3 credentials Secret missing secret_access_key".to_owned())
        })?;
    Ok(S3Credentials {
        access_key_id,
        secret_access_key: Zeroizing::new(secret_access_key),
    })
}

/// Loads S3 credentials from a mounted Secret directory or environment variables
/// (`RIFFDB_S3_ACCESS_KEY_ID`, `RIFFDB_S3_SECRET_ACCESS_KEY`) without ever passing
/// secret values on process argv.
pub fn load_s3_credentials_from_dir_or_env(
    credentials_dir: Option<&Path>,
) -> Result<S3Credentials, PortError> {
    if let Some(dir) = credentials_dir {
        let access = fs::read_to_string(dir.join("access_key_id"))
            .map_err(|err| PortError::Permanent(format!("failed to read access_key_id: {err}")))?
            .trim()
            .to_owned();
        let secret = fs::read_to_string(dir.join("secret_access_key"))
            .map_err(|err| {
                PortError::Permanent(format!("failed to read secret_access_key: {err}"))
            })?
            .trim()
            .to_owned();
        if access.is_empty() || secret.is_empty() {
            return Err(PortError::Permanent(
                "S3 credentials files must be non-empty".to_owned(),
            ));
        }
        return Ok(S3Credentials {
            access_key_id: access,
            secret_access_key: Zeroizing::new(secret),
        });
    }
    let access = std::env::var("RIFFDB_S3_ACCESS_KEY_ID").map_err(|_| {
        PortError::Permanent(
            "RIFFDB_S3_ACCESS_KEY_ID not set and --credentials-dir not provided".to_owned(),
        )
    })?;
    let secret = std::env::var("RIFFDB_S3_SECRET_ACCESS_KEY").map_err(|_| {
        PortError::Permanent(
            "RIFFDB_S3_SECRET_ACCESS_KEY not set and --credentials-dir not provided".to_owned(),
        )
    })?;
    if access.trim().is_empty() || secret.trim().is_empty() {
        return Err(PortError::Permanent(
            "S3 environment credentials must be non-empty".to_owned(),
        ));
    }
    Ok(S3Credentials {
        access_key_id: access.trim().to_owned(),
        secret_access_key: Zeroizing::new(secret.trim().to_owned()),
    })
}

/// Production `ObjectStoragePort` backed by `S3HttpClient` and closed-inventory verification.
pub struct S3BackupSyncStore {
    http: S3HttpClient,
    clock: Arc<dyn Clock>,
}

impl S3BackupSyncStore {
    /// Creates a verified S3 backup sync store using `clock` for AWS SigV4 signing timestamps.
    pub fn new(clock: Arc<dyn Clock>) -> Result<Self, PortError> {
        Ok(Self {
            http: S3HttpClient::new()?,
            clock,
        })
    }
}

impl ObjectStoragePort for S3BackupSyncStore {
    fn upload_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
        local_backup_dir: &'a Path,
    ) -> PortFuture<'a, UploadedBackupReceipt> {
        Box::pin(async move {
            let inventory = scan_and_verify_backup_dir(local_backup_dir, backup_name)
                .map_err(|err| PortError::Permanent(err.to_string()))?;
            let remote_prefix = remote_backup_prefix(&spec.prefix, backup_name);

            let mut files_sha256 = BTreeMap::new();
            for (filename, (path, digest, _size)) in &inventory.files {
                let bytes = fs::read(path).map_err(|err| {
                    PortError::Permanent(format!("failed to read backup file '{filename}': {err}"))
                })?;
                let actual = sha256_hex(&bytes);
                if &actual != digest {
                    return Err(PortError::Permanent(format!(
                        "backup file '{filename}' mutated during upload verification"
                    )));
                }
                let object_key = format!("{remote_prefix}/{filename}");
                self.http
                    .put_object(spec, creds, self.clock.as_ref(), &object_key, bytes)
                    .await?;
                files_sha256.insert(filename.clone(), digest.clone());
            }

            let index = BackupUploadIndexV1 {
                schema: UPLOAD_INDEX_SCHEMA_V1.to_owned(),
                backup_name: backup_name.to_owned(),
                manifest_sha256: inventory.manifest_sha256.clone(),
                files_sha256,
            };
            let index_bytes = serde_json::to_vec(&index).map_err(|err| {
                PortError::Permanent(format!("failed to serialize upload index: {err}"))
            })?;
            let index_key = format!("{remote_prefix}/{UPLOAD_INDEX_FILENAME}");
            self.http
                .put_object(spec, creds, self.clock.as_ref(), &index_key, index_bytes)
                .await?;

            Ok(UploadedBackupReceipt {
                manifest_sha256: inventory.manifest_sha256,
                object_store_uri: format!("s3://{}/{remote_prefix}", spec.bucket),
            })
        })
    }

    fn download_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
        expected_manifest_sha256: Option<&'a str>,
        destination_dir: &'a Path,
    ) -> PortFuture<'a, String> {
        Box::pin(async move {
            if backup_name == ".maintenance"
                || destination_dir
                    .components()
                    .any(|c| c.as_os_str() == ".maintenance")
            {
                return Err(PortError::Permanent(
                    BackupSyncError::ReservedMaintenancePath.to_string(),
                ));
            }
            let remote_prefix = remote_backup_prefix(&spec.prefix, backup_name);
            let index_key = format!("{remote_prefix}/{UPLOAD_INDEX_FILENAME}");
            let index_bytes = self
                .http
                .get_object(spec, creds, self.clock.as_ref(), &index_key)
                .await?;
            let index: BackupUploadIndexV1 =
                serde_json::from_slice(&index_bytes).map_err(|err| {
                    PortError::Permanent(format!("invalid remote upload index JSON: {err}"))
                })?;

            let mut downloaded = BTreeMap::new();
            for filename in index.files_sha256.keys() {
                let object_key = format!("{remote_prefix}/{filename}");
                let bytes = self
                    .http
                    .get_object(spec, creds, self.clock.as_ref(), &object_key)
                    .await?;
                downloaded.insert(filename.clone(), bytes);
            }

            let verified_manifest_sha =
                verify_downloaded_backup_bytes(&index, expected_manifest_sha256, &downloaded)
                    .map_err(|err| PortError::Permanent(err.to_string()))?;

            let parent = destination_dir.parent().ok_or_else(|| {
                PortError::Permanent("destination_dir missing parent directory".to_owned())
            })?;
            fs::create_dir_all(parent).map_err(|err| {
                PortError::Permanent(format!("failed to create backup parent dir: {err}"))
            })?;

            let staging_name = format!(
                ".riffdb-restore-stage-{}-{}",
                backup_name,
                self.clock.now_unix_seconds()
            );
            let staging_dir = parent.join(staging_name);
            if staging_dir.exists() {
                let _ = fs::remove_dir_all(&staging_dir);
            }
            fs::create_dir_all(&staging_dir).map_err(|err| {
                PortError::Permanent(format!("failed to create restore staging dir: {err}"))
            })?;

            for (filename, bytes) in &downloaded {
                let target_file = staging_dir.join(filename);
                if let Err(err) = fs::write(&target_file, bytes) {
                    let _ = fs::remove_dir_all(&staging_dir);
                    return Err(PortError::Permanent(format!(
                        "failed to write staged backup file '{filename}': {err}"
                    )));
                }
            }

            if destination_dir.exists() {
                let _ = fs::remove_dir_all(destination_dir);
            }
            if let Err(err) = fs::rename(&staging_dir, destination_dir) {
                let _ = fs::remove_dir_all(&staging_dir);
                return Err(PortError::Permanent(format!(
                    "failed to atomically place verified backup into {}: {err}",
                    destination_dir.display()
                )));
            }

            Ok(verified_manifest_sha)
        })
    }

    fn delete_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let remote_prefix = remote_backup_prefix(&spec.prefix, backup_name);
            let index_key = format!("{remote_prefix}/{UPLOAD_INDEX_FILENAME}");
            let index_bytes = match self
                .http
                .get_object(spec, creds, self.clock.as_ref(), &index_key)
                .await
            {
                Ok(bytes) => bytes,
                Err(PortError::NotFound(_)) => return Ok(()),
                Err(err) => return Err(err),
            };
            let index: BackupUploadIndexV1 =
                serde_json::from_slice(&index_bytes).map_err(|err| {
                    PortError::Permanent(format!("invalid remote upload index JSON: {err}"))
                })?;
            for filename in index.files_sha256.keys() {
                let object_key = format!("{remote_prefix}/{filename}");
                self.http
                    .delete_object(spec, creds, self.clock.as_ref(), &object_key)
                    .await?;
            }
            self.http
                .delete_object(spec, creds, self.clock.as_ref(), &index_key)
                .await?;
            Ok(())
        })
    }
}
