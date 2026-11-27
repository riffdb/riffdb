#![forbid(unsafe_code)]
//! Generate V1 and V3 receipt compatibility bytes through the production ledger.
use riffdb_storage_api::*;
use riffdb_storage_redb::RedbMaintenanceStorage;
use riffdb_types::*;
use std::{env, fs, path::Path};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let check = env::args().skip(1).any(|arg| arg == "--check");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap();
    let temporary = tempfile::TempDir::new()?;
    let backups = temporary.path().join("backups");
    let (mut ledger, _) = RedbMaintenanceStorage::open(temporary.path().join("db.redb"), &backups)?;
    let backup = BackupNameV1::new("before")?;
    let archive = ArchiveNameV1::new("daily")?;
    let stop = ArchiveRestoreStopV1::AtApplicationSequence(CommitSequence::new(2).unwrap());
    let confirmation = OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget;
    let id = OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [11; 10])?;
    let mut receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        id,
        backup.clone(),
        archive.clone(),
        stop,
        archive_restore_input_hash(&backup, &archive, stop, confirmation),
        confirmation,
        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator")?,
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1000, [7; 10])?,
            None,
        ),
        None,
    )?;
    ledger.create_or_read_archive_receipt(&receipt)?;
    let path = backups
        .join(".maintenance/receipts")
        .join(format!("{id}.receipt-v3"));
    fixture(root, "archive-accepted", "v3", &fs::read(&path)?, check)?;
    let hex = fs::read_to_string(
        root.join("fixtures/replication/archive-manifest-v1-unencrypted-3-catalog-v3.hex"),
    )?;
    let bytes = hex
        .trim()
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    let manifest = ArchiveManifestV1::decode(&bytes)?;
    let selection = ArchiveRestoreSelectionV3::new(
        OfflineBackupManifestIdentityV1::new(
            BackupIntegrityChecksumV1::new(manifest.full_backup_manifest_digest().to_vec())?,
            manifest.lineage().database_id(),
            None,
        ),
        manifest.lineage(),
        manifest.backup_fence(),
        ArchiveRestoreSuffixV3::Terminal(Box::new(manifest)),
    )?;
    receipt.record_selection(selection)?;
    ledger.replace_archive_receipt(&receipt)?;
    fixture(root, "archive-selected", "v3", &fs::read(path)?, check)?;

    // ADR-0404: a restore and an archive restore refused for another
    // release's format, before anything was staged or replaced. The fixed
    // identities keep the vectors independent of this build's own identity.
    let identity = |epoch, writer| {
        DurableFormatIdentity::new(
            AlphaFormatEpoch::new(epoch).unwrap(),
            DurableFormatWriter::new(writer),
        )
    };
    let refused = OfflineMaintenanceReceiptFailureV1::UnsupportedFormat {
        retained: identity(3, 1),
        binary: identity(2, 4),
        action: FormatRemedy::UseNewerRelease,
    };
    let restore_id =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [12; 10])?;
    let mut restore = OfflineMaintenanceReceiptV1::accepted(
        restore_id,
        OfflineMaintenanceOperationKind::RestoreBackup,
        backup.clone(),
        offline_maintenance_input_hash(
            OfflineMaintenanceOperationKind::RestoreBackup,
            &backup,
            confirmation,
        ),
        confirmation,
        admission()?,
    )?;
    // Each refused vector has its own ledger: only one operation may be open.
    let temporary = tempfile::TempDir::new()?;
    let backups = temporary.path().join("backups");
    let (mut ledger, _) = RedbMaintenanceStorage::open(temporary.path().join("db.redb"), &backups)?;
    ledger.create_or_read_receipt(&restore)?;
    restore.advance(OfflineMaintenanceReceiptTransitionV1::failed(refused))?;
    ledger.replace_receipt(&restore)?;
    let restore_path = backups
        .join(".maintenance/receipts")
        .join(format!("{restore_id}.receipt-v1"));
    fixture(
        root,
        "restore-unsupported-format",
        "v1",
        &fs::read(restore_path)?,
        check,
    )?;

    let refused = OfflineMaintenanceReceiptFailureV1::UnsupportedFormat {
        retained: identity(2, 3),
        binary: identity(2, 4),
        action: FormatRemedy::CreateNewDatabase,
    };
    let archive_id =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [13; 10])?;
    let mut archive_refused = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        archive_id,
        backup.clone(),
        archive.clone(),
        stop,
        archive_restore_input_hash(&backup, &archive, stop, confirmation),
        confirmation,
        admission()?,
        None,
    )?;
    let temporary = tempfile::TempDir::new()?;
    let backups = temporary.path().join("backups");
    let (mut ledger, _) = RedbMaintenanceStorage::open(temporary.path().join("db.redb"), &backups)?;
    ledger.create_or_read_archive_receipt(&archive_refused)?;
    archive_refused.advance(OfflineMaintenanceReceiptTransitionV1::failed(refused))?;
    ledger.replace_archive_receipt(&archive_refused)?;
    let archive_path = backups
        .join(".maintenance/receipts")
        .join(format!("{archive_id}.receipt-v3"));
    fixture(
        root,
        "archive-unsupported-format",
        "v3",
        &fs::read(archive_path)?,
        check,
    )?;
    Ok(())
}

fn admission() -> Result<OfflineMaintenanceAdmissionV1, Box<dyn std::error::Error>> {
    Ok(OfflineMaintenanceAdmissionV1::new(
        ActorId::new("operator")?,
        ActorKind::Human,
        CapabilityId::from_unix_milliseconds_and_random(1000, [7; 10])?,
        None,
    ))
}

fn fixture(
    root: &Path,
    phase: &str,
    version: &str,
    bytes: &[u8],
    check: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // Catalog V3 bytes of a phase whose earlier vector stays frozen (VER-007)
    // carry the `-catalog-v3` suffix.
    let suffix = if phase == "archive-selected" {
        "-catalog-v3"
    } else {
        ""
    };
    let name = format!(
        "fixtures/compatibility/offline-maintenance-{phase}-receipt-{version}{suffix}.hex"
    );
    let text = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>() + "\n";
    if check {
        if fs::read(root.join(&name))? != text.as_bytes() {
            return Err(format!("stale fixture: {name}").into());
        }
    } else {
        fs::write(root.join(name), text)?;
    }
    Ok(())
}
