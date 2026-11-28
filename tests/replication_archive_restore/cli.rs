//! Real CLI process with bounded output and a hard process deadline.
use riffdb_storage_api::DurableFormatIdentity;
use riffdb_types::{ArchiveRestoreStopV1, OfflineMaintenanceOperationId};

type OperationId = OfflineMaintenanceOperationId;

fn operation_id(value: &Value) -> OperationId {
    let text = value.as_str().unwrap();
    assert_eq!(text.len(), 36);
    let compact = text.replace('-', "");
    assert_eq!(compact.len(), 32);
    let mut bytes = [0; 16];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&compact[index * 2..index * 2 + 2], 16).unwrap();
    }
    let id = OfflineMaintenanceOperationId::from_bytes(bytes).unwrap();
    assert_eq!(id.to_string(), text);
    id
}

/// The `ADR-0404` terminal: exit 1, `unsupported_format`, `RDB-FORMAT-0101`,
/// both identities, the action and the fix token.
fn assert_refusal(
    code: Option<i32>,
    value: &Value,
    retained: DurableFormatIdentity,
    binary: DurableFormatIdentity,
    action: &str,
    fix: &str,
) {
    let identity = |identity: DurableFormatIdentity| {
        format!(
            "alpha-{}.{}",
            identity.epoch().get(),
            identity.writer().get()
        )
    };
    assert_eq!(code, Some(1), "{value}");
    assert_eq!(value["ok"], false, "{value}");
    assert_eq!(value["error"]["code"], "unsupported_format", "{value}");
    let details = &value["error"]["details"];
    assert_eq!(details["failure"], "unsupported_format", "{value}");
    let refusal = &details["format_refusal"];
    assert_eq!(refusal["code"], "RDB-FORMAT-0101", "{value}");
    assert_eq!(refusal["retained"], identity(retained), "{value}");
    assert_eq!(refusal["binary"], identity(binary), "{value}");
    assert_eq!(refusal["action"], action, "{value}");
    assert_eq!(refusal["fix"], fix, "{value}");
}
use serde_json::Value;
use std::{
    fs::OpenOptions,
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
const MAX_OUTPUT: u64 = 16 * 1024;
pub(super) struct Cli {
    binary: PathBuf,
    timeout: PathBuf,
    config: PathBuf,
}
impl Cli {
    pub(super) fn new(root: &Path, server_document: &str, token: &str) -> Self {
        let binary = PathBuf::from(
            std::env::var_os("RIFFDB_ARCHIVE_CLI_BIN").expect("run scripts/check-archive-cli"),
        );
        let timeout = PathBuf::from(
            std::env::var_os("RIFFDB_ARCHIVE_TIMEOUT_BIN").expect("run scripts/check-archive-cli"),
        );
        assert!(binary.is_absolute() && binary.is_file());
        assert!(timeout.is_absolute() && timeout.is_file());
        let credential = root.join("archive-cli.token");
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&credential)
            .unwrap()
            .write_all(token.as_bytes())
            .unwrap();
        let document: toml::Value = toml::from_str(server_document).unwrap();
        let endpoint = document["server"]["application_listener"]["public_endpoint"]
            .as_str()
            .unwrap();
        let config = root.join("archive-cli.toml");
        std::fs::write(&config, format!("[client]\nendpoint = {endpoint:?}\noutput = 'json'\nmax_attempts = 1\ncredential_file = {credential:?}\ntls_trust_root = {:?}\ntls_server_name = '127.0.0.1'\n", root.join("ca.crt"))).unwrap();
        Self {
            binary,
            timeout,
            config,
        }
    }
    fn run(&self, arguments: &[&str]) -> Value {
        let (code, value) = self.run_output(arguments);
        assert_eq!(code, Some(0), "CLI failed: {value}");
        assert_eq!(value["ok"], true);
        value
    }
    /// Runs one command and returns its exit code and JSON terminal, whatever
    /// the exit code.
    fn run_output(&self, arguments: &[&str]) -> (Option<i32>, Value) {
        let mut child = Command::new(&self.timeout)
            .args(["--signal=KILL", "30s"])
            .arg(&self.binary)
            .args(["--config"])
            .arg(&self.config)
            .args(arguments)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let read = |reader: Box<dyn Read + Send>| {
            std::thread::spawn(move || {
                let mut output = Vec::new();
                reader
                    .take(MAX_OUTPUT + 1)
                    .read_to_end(&mut output)
                    .unwrap();
                output
            })
        };
        let stdout = read(Box::new(child.stdout.take().unwrap()));
        let stderr = read(Box::new(child.stderr.take().unwrap()));
        let status = child.wait().unwrap();
        let stdout = stdout.join().unwrap();
        let stderr = stderr.join().unwrap();
        assert!(stdout.len() as u64 <= MAX_OUTPUT && stderr.len() as u64 <= MAX_OUTPUT);
        assert!(stderr.is_empty(), "unexpected CLI diagnostic");
        let value: Value = serde_json::from_slice(&stdout).unwrap_or_else(|_| {
            panic!(
                "CLI output is not JSON: {}",
                String::from_utf8_lossy(&stdout)
            )
        });
        assert_eq!(value["schema"], "riffdb.cli.output/v1");
        (status.code(), value)
    }
    /// `ADR-0404`: starts an archive restore of `backup` and returns its
    /// operation identity.
    pub(super) fn restore_named(&self, backup: &str) -> OperationId {
        let value = self.run(&[
            "storage",
            "restore",
            backup,
            "--archive",
            "daily",
            "--confirm-replace-current-database",
        ]);
        assert_eq!(value["command"], "storage.restore");
        operation_id(&value["result"]["maintenance_operation_id"])
    }
    /// `ADR-0404`: `riffdb backup operation` exits 1 with the refusal.
    pub(super) fn format_refusal(
        &self,
        id: OperationId,
        retained: DurableFormatIdentity,
        binary: DurableFormatIdentity,
        action: &str,
        fix: &str,
    ) {
        let (code, value) = self.run_output(&["backup", "operation", &id.to_string()]);
        assert_eq!(value["command"], "backup.operation");
        assert_refusal(code, &value, retained, binary, action, fix);
    }
    /// Amendment 2 decision 1: an authorized recovery-mode restore, ordinary
    /// or from the archive, exits 1 with the refusal its receipt records.
    pub(super) fn recovery_format_refusal(
        &self,
        backup: &str,
        archive: bool,
        retained: DurableFormatIdentity,
        binary: DurableFormatIdentity,
        action: &str,
        fix: &str,
    ) {
        let (command, mut arguments) = if archive {
            (
                "storage.restore",
                vec!["storage", "restore", backup, "--archive", "daily"],
            )
        } else {
            ("backup.restore", vec!["backup", "restore", backup])
        };
        arguments.push("--confirm-replace-current-database");
        let (code, value) = self.run_output(&arguments);
        assert_eq!(value["command"], command, "{value}");
        assert_refusal(code, &value, retained, binary, action, fix);
    }
    pub(super) fn restore(&self, stop: ArchiveRestoreStopV1) -> OfflineMaintenanceOperationId {
        let sequence = match stop {
            ArchiveRestoreStopV1::LastArchived => None,
            ArchiveRestoreStopV1::AtApplicationSequence(value) => Some(value.get().to_string()),
        };
        let mut args = vec![
            "storage",
            "restore",
            "baseline",
            "--archive",
            "daily",
            "--confirm-replace-current-database",
        ];
        if let Some(sequence) = sequence.as_deref() {
            args.extend(["--stop-at-sequence", sequence]);
        }
        let value = self.run(&args);
        assert_eq!(value["command"], "storage.restore");
        assert_eq!(value["result"]["status"], "accepted");
        assert_eq!(value["result"]["archive_restore"]["archive_name"], "daily");
        operation_id(&value["result"]["maintenance_operation_id"])
    }
    pub(super) fn terminal(
        &self,
        id: OfflineMaintenanceOperationId,
        sequence: u64,
        stop: ArchiveRestoreStopV1,
    ) {
        let value = self.run(&["backup", "operation", &id.to_string()]);
        assert_eq!(value["command"], "backup.operation");
        let result = &value["result"];
        assert_eq!(result["maintenance_operation_id"], id.to_string());
        assert_eq!(result["status"], "found");
        assert_eq!(result["phase"], "succeeded");
        let detail = &result["archive_restore"];
        assert_eq!(detail["archive_name"], "daily");
        assert_eq!(detail["backup_application_frontier"]["sequence"], "1");
        assert_eq!(
            detail["restored_frontier"]["application"]["sequence"],
            sequence.to_string()
        );
        match stop {
            ArchiveRestoreStopV1::LastArchived => {
                assert_eq!(detail["stop"], "last_archived");
                assert!(detail.get("stop_at_sequence").is_none());
            }
            ArchiveRestoreStopV1::AtApplicationSequence(value) => {
                assert_eq!(detail["stop"], "at_sequence");
                assert_eq!(detail["stop_at_sequence"], value.get().to_string());
            }
        }
    }
}
