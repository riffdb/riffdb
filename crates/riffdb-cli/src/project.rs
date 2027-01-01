//! Bounded project configuration and idempotent `riffdb init` publication.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpListener;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command as ProcessCommand, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use riffdb_types::DatabaseAlias;
use sha2::{Digest as _, Sha256};

use crate::cli::ApplicationGenerator;
use crate::config::{ProjectConfig, ProjectGenerator, load_project, validate_endpoint};
use crate::scaffold::{ScaffoldError, render_project_schema};

pub(crate) const DEFAULT_PROJECT_FILE: &str = "riffdb.toml";
const MAX_PROJECT_FILES: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PushCeremony {
    Publish,
    AlreadyExact,
    AcceptanceRequired,
    AcceptanceMismatch,
}

pub(crate) fn push_ceremony(
    current: Option<&str>,
    proposed: &str,
    accepted: Option<&str>,
) -> PushCeremony {
    match current {
        None => PushCeremony::Publish,
        Some(current) if current == proposed => PushCeremony::AlreadyExact,
        Some(_) if accepted == Some(proposed) => PushCeremony::Publish,
        Some(_) if accepted.is_some() => PushCeremony::AcceptanceMismatch,
        Some(_) => PushCeremony::AcceptanceRequired,
    }
}

#[derive(Debug)]
pub(crate) enum ProjectError {
    ConfigurationInvalid,
    InitializationConflict,
    InvalidApplication,
    UnsafePath,
    Io,
    Scaffold(ScaffoldError),
}

impl ProjectError {
    pub(crate) const fn code(&self) -> &'static str {
        match self {
            Self::ConfigurationInvalid => "project_configuration_invalid",
            Self::InitializationConflict => "project_initialization_conflict",
            Self::InvalidApplication => "project_application_invalid",
            Self::UnsafePath => "project_path_unsafe",
            Self::Io => "project_io_failed",
            Self::Scaffold(_) => "project_schema_invalid",
        }
    }

    pub(crate) const fn message(&self) -> &'static str {
        match self {
            Self::ConfigurationInvalid => "riffdb.toml is missing or invalid",
            Self::InitializationConflict => {
                "project initialization would overwrite an existing file"
            }
            Self::InvalidApplication => "the project application name is invalid",
            Self::UnsafePath => "a project path is unsafe",
            Self::Io => "the project files could not be written",
            Self::Scaffold(_) => "the initial project schema could not be compiled",
        }
    }
}

pub(crate) fn load(path: &Path) -> Result<ProjectConfig, ProjectError> {
    load_project(path).map_err(|_| ProjectError::ConfigurationInvalid)
}

pub(crate) fn initialize(
    root: &Path,
    config_path: &Path,
    application: Option<&str>,
    endpoint: Option<&str>,
    database: Option<&str>,
    generators: &[ApplicationGenerator],
    starter: bool,
) -> Result<ProjectConfig, ProjectError> {
    let root = fs::canonicalize(root).map_err(|_| ProjectError::UnsafePath)?;
    let metadata = fs::symlink_metadata(&root).map_err(|_| ProjectError::UnsafePath)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(ProjectError::UnsafePath);
    }
    let config_path = absolute_project_file(&root, config_path)?;
    let application = application
        .map(str::to_owned)
        .or_else(|| {
            root.file_name()
                .and_then(OsStr::to_str)
                .map(|name| name.to_ascii_lowercase().replace('_', "-"))
        })
        .ok_or(ProjectError::InvalidApplication)?;
    let endpoint = endpoint.unwrap_or("http://127.0.0.1:7443");
    validate_endpoint(endpoint).map_err(|_| ProjectError::ConfigurationInvalid)?;
    let database = database.unwrap_or(riffdb_types::DEFAULT_DATABASE_ALIAS);
    DatabaseAlias::new(database).map_err(|_| ProjectError::ConfigurationInvalid)?;
    let generators = canonical_generators(generators)?;
    let schema_files = render_project_schema(&application, &generators, starter)
        .map_err(ProjectError::Scaffold)?;
    let config_bytes = render_config(endpoint, database, &generators);
    let mut files = Vec::with_capacity(MAX_PROJECT_FILES);
    files.push((config_path.clone(), config_bytes));
    files.extend(
        schema_files
            .into_iter()
            .map(|(path, bytes)| (root.join(path), bytes)),
    );
    if files.len() > MAX_PROJECT_FILES {
        return Err(ProjectError::Io);
    }
    preflight_files(&root, &files)?;
    for (path, bytes) in &files {
        publish_exact_file(&root, path, bytes)?;
    }
    ensure_gitignore_ignores_riffdb(&root)?;
    fs::File::open(&root)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| ProjectError::Io)?;
    load(&config_path)
}

fn ensure_gitignore_ignores_riffdb(root: &Path) -> Result<(), ProjectError> {
    let gitignore_path = root.join(".gitignore");
    match fs::symlink_metadata(&gitignore_path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => Ok(()),
        Ok(_) => {
            let existing = fs::read_to_string(&gitignore_path).map_err(|_| ProjectError::Io)?;
            let already_ignored = existing.lines().any(|line| {
                let trimmed = line.trim();
                matches!(trimmed, ".riffdb" | ".riffdb/" | "/.riffdb" | "/.riffdb/")
            });
            if already_ignored {
                return Ok(());
            }
            let mut updated = existing;
            if !updated.is_empty() && !updated.ends_with('\n') {
                updated.push('\n');
            }
            updated.push_str(".riffdb/\n");
            let mut file = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&gitignore_path)
                .map_err(|_| ProjectError::Io)?;
            file.write_all(updated.as_bytes())
                .map_err(|_| ProjectError::Io)?;
            file.sync_all().map_err(|_| ProjectError::Io)?;
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            publish_exact_file(root, &gitignore_path, b".riffdb/\n")
        }
        Err(_) => Err(ProjectError::Io),
    }
}

fn absolute_project_file(root: &Path, path: &Path) -> Result<PathBuf, ProjectError> {
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    };
    let parent = candidate.parent().ok_or(ProjectError::UnsafePath)?;
    let parent = fs::canonicalize(parent).map_err(|_| ProjectError::UnsafePath)?;
    if parent != root || candidate.file_name().is_none() {
        return Err(ProjectError::UnsafePath);
    }
    Ok(candidate)
}

fn canonical_generators(
    values: &[ApplicationGenerator],
) -> Result<Vec<ProjectGenerator>, ProjectError> {
    let mut values = values
        .iter()
        .map(|value| ProjectGenerator::from_surface(value.surface()))
        .collect::<Vec<_>>();
    values.sort_unstable();
    values.dedup();
    if values.is_empty() || values.len() > 5 {
        return Err(ProjectError::ConfigurationInvalid);
    }
    Ok(values)
}

fn render_config(endpoint: &str, database: &str, generators: &[ProjectGenerator]) -> Vec<u8> {
    let targets = generators
        .iter()
        .map(|target| format!("\"{}\"", target.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "[client]\nendpoint = \"{endpoint}\"\ndatabase = \"{database}\"\n\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [{targets}]\n"
    )
    .into_bytes()
}

fn preflight_files(root: &Path, files: &[(PathBuf, Vec<u8>)]) -> Result<(), ProjectError> {
    for (path, expected) in files {
        ensure_beneath(root, path)?;
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
                return Err(ProjectError::InitializationConflict);
            }
            Ok(_) => {
                let actual = fs::read(path).map_err(|_| ProjectError::Io)?;
                if actual != *expected {
                    return Err(ProjectError::InitializationConflict);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return Err(ProjectError::Io),
        }
    }
    Ok(())
}

fn publish_exact_file(root: &Path, path: &Path, bytes: &[u8]) -> Result<(), ProjectError> {
    if path.is_file() {
        return Ok(());
    }
    let parent = path.parent().ok_or(ProjectError::UnsafePath)?;
    create_project_directories(root, parent)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                ProjectError::InitializationConflict
            } else {
                ProjectError::Io
            }
        })?;
    file.write_all(bytes).map_err(|_| ProjectError::Io)?;
    file.sync_all().map_err(|_| ProjectError::Io)?;
    fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| ProjectError::Io)
}

fn create_project_directories(root: &Path, parent: &Path) -> Result<(), ProjectError> {
    let relative = parent
        .strip_prefix(root)
        .map_err(|_| ProjectError::UnsafePath)?;
    let mut current = root.to_path_buf();
    for component in relative.components() {
        let Component::Normal(component) = component else {
            return Err(ProjectError::UnsafePath);
        };
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(ProjectError::UnsafePath);
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&current).map_err(|_| ProjectError::Io)?;
                fs::File::open(current.parent().ok_or(ProjectError::UnsafePath)?)
                    .and_then(|directory| directory.sync_all())
                    .map_err(|_| ProjectError::Io)?;
            }
            Err(_) => return Err(ProjectError::Io),
        }
    }
    Ok(())
}

fn ensure_beneath(root: &Path, path: &Path) -> Result<(), ProjectError> {
    let relative = path
        .strip_prefix(root)
        .map_err(|_| ProjectError::UnsafePath)?;
    if relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(ProjectError::UnsafePath);
    }
    Ok(())
}

pub(crate) struct StandaloneDevOptions<'a> {
    pub(crate) role: &'a str,
    pub(crate) tenant: Option<&'a str>,
    pub(crate) sync_manifest: bool,
    pub(crate) sync_role: Option<&'a str>,
    pub(crate) watch: bool,
    pub(crate) run: bool,
    pub(crate) exec: Option<&'a str>,
    pub(crate) go_runner_package: Option<&'a OsStr>,
    pub(crate) seed: bool,
    pub(crate) seed_dir: Option<&'a OsStr>,
    pub(crate) seed_concurrency: &'a str,
    pub(crate) acceptance: bool,
}

struct StandaloneDevGuard {
    server_child: Option<Child>,
    driver_child: Option<Child>,
    application_root: PathBuf,
    work_root: PathBuf,
    socket_dir: Option<PathBuf>,
    published_endpoint: Option<String>,
    session_entry_name: String,
}

impl Drop for StandaloneDevGuard {
    fn drop(&mut self) {
        if let Some(mut driver) = self.driver_child.take() {
            let _ = driver.kill();
            let _ = driver.wait();
        }
        if let Some(mut child) = self.server_child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        cleanup_dev_session_files(
            &self.application_root,
            self.published_endpoint.as_deref(),
            &self.session_entry_name,
        );
        if let Some(socket_dir) = self.socket_dir.take() {
            let _ = fs::remove_dir_all(socket_dir);
        }
        let _ = fs::remove_dir_all(&self.work_root);
    }
}

fn render_standalone_dev_bootstrap_request(contract_lineage: &str) -> String {
    serde_json::json!({
        "principal_id": "riffdb-dev-operator",
        "actor_kind": "human",
        "requested_lifetime_seconds": 86400,
        "audiences": ["riffdb-grpc-loopback"],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "read_contract"},
                {"type": "deploy_contract"},
                {"type": "migrate_contract", "contract_lineage": contract_lineage},
                {"type": "read_health"},
                {"type": "administer_capabilities"}
            ],
            "field_visibility": [],
            "max_scan_rows": 1,
            "approval_required": []
        }
    })
    .to_string()
}

pub(crate) fn run_standalone_dev(
    application_root: &Path,
    current_executable: Option<&Path>,
    options: &StandaloneDevOptions<'_>,
) -> ExitCode {
    let Some(riffdbd_bin) = resolve_standalone_binary(
        application_root,
        "RIFFDB_SERVER_BIN",
        "riffdbd",
        current_executable,
    ) else {
        eprintln!("riffdb dev requires riffdbd in the same directory or on PATH");
        return ExitCode::FAILURE;
    };
    let Some(riffdb_bin) = resolve_standalone_binary(
        application_root,
        "RIFFDB_CLI_BIN",
        "riffdb",
        current_executable,
    ) else {
        eprintln!("riffdb dev requires riffdb in the same directory or on PATH");
        return ExitCode::FAILURE;
    };
    let driverd_bin = resolve_standalone_binary(
        application_root,
        "RIFFDB_DRIVERD_BIN",
        "riffdb-driverd",
        current_executable,
    );
    run_standalone_dev_with_binaries_and_driver(
        application_root,
        &riffdbd_bin,
        &riffdb_bin,
        driverd_bin.as_deref(),
        options,
    )
}

#[cfg_attr(not(test), expect(dead_code, reason = "used by standalone dev tests"))]
pub(crate) fn run_standalone_dev_with_binaries(
    application_root: &Path,
    riffdbd_bin: &Path,
    riffdb_bin: &Path,
    options: &StandaloneDevOptions<'_>,
) -> ExitCode {
    run_standalone_dev_with_binaries_and_driver(
        application_root,
        riffdbd_bin,
        riffdb_bin,
        None,
        options,
    )
}

pub(crate) fn run_standalone_dev_with_binaries_and_driver(
    application_root: &Path,
    riffdbd_bin: &Path,
    riffdb_bin: &Path,
    driverd_bin: Option<&Path>,
    options: &StandaloneDevOptions<'_>,
) -> ExitCode {
    if options.run && (options.watch || options.acceptance || options.exec.is_some()) {
        eprintln!("--run cannot be combined with --watch, --exec, or --acceptance");
        return ExitCode::from(2);
    }
    if options.exec.is_some() && (options.watch || options.acceptance) {
        eprintln!("--exec cannot be combined with --watch, --run, or --acceptance");
        return ExitCode::from(2);
    }
    if options.go_runner_package.is_some() && !options.run {
        eprintln!("--go-runner-package requires --run");
        return ExitCode::from(2);
    }
    if let Some(exec) = options.exec
        && (exec.is_empty() || exec.len() > 4096)
    {
        eprintln!("--exec requires a non-empty command of at most 4096 bytes");
        return ExitCode::from(2);
    }
    if !matches!(
        options.seed_concurrency,
        "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8"
    ) {
        eprintln!("seed concurrency must be in 1..8");
        return ExitCode::from(2);
    }
    let source_path = application_root.join("riffdb.application.json");
    if !source_path.is_file() {
        eprintln!("application root has no riffdb.application.json");
        return ExitCode::from(2);
    }
    let riffdbd_bin = absolutize_executable_path(application_root, riffdbd_bin);
    let riffdb_bin = absolutize_executable_path(application_root, riffdb_bin);

    if let Err(message) = lock_and_generate_for_dev(application_root, &source_path, options) {
        eprintln!("{message}");
        return ExitCode::FAILURE;
    }
    let initial_watch_snapshot = if options.watch {
        snapshot_watch_sources(application_root)
    } else {
        BTreeMap::new()
    };
    let signal_code = spawn_termination_signal_listener();

    let exact_manifest_path = application_root.join("generated/riffdb.application.exact.json");
    let manifest_bytes = match fs::read(&exact_manifest_path) {
        Ok(bytes) => bytes,
        Err(_) => {
            eprintln!("generated/riffdb.application.exact.json is unavailable");
            return ExitCode::FAILURE;
        }
    };
    let manifest: serde_json::Value = match serde_json::from_slice(&manifest_bytes) {
        Ok(value) => value,
        Err(_) => {
            eprintln!("generated/riffdb.application.exact.json is invalid");
            return ExitCode::FAILURE;
        }
    };
    let Some(application_name) = manifest["application"].as_str() else {
        eprintln!("application manifest is missing application name");
        return ExitCode::FAILURE;
    };
    let Some(contract_rel) = manifest["contract"]["source"].as_str() else {
        eprintln!("application manifest is missing contract.source");
        return ExitCode::FAILURE;
    };
    let Some(contract_lineage) = manifest["contract"]["lineage"].as_str() else {
        eprintln!("application manifest is missing contract.lineage");
        return ExitCode::FAILURE;
    };
    let Some(contract_version) = manifest["contract"]["version"].as_u64() else {
        eprintln!("application manifest is missing contract.version");
        return ExitCode::FAILURE;
    };
    let Some(roles) = manifest["roles"].as_array() else {
        eprintln!("application manifest is missing roles");
        return ExitCode::FAILURE;
    };
    let role_entry = if options.role == "application" {
        let Some(first) = roles.first() else {
            eprintln!(
                "application manifest declares no roles; add a role to riffdb.application.json or initialize with riffdb init --starter"
            );
            return ExitCode::from(2);
        };
        first
    } else {
        let Some(found) = roles
            .iter()
            .find(|entry| entry["name"].as_str() == Some(options.role))
        else {
            eprintln!(
                "application manifest does not declare role: {}",
                options.role
            );
            return ExitCode::from(2);
        };
        found
    };
    let Some(role_symbol) = role_entry["name"].as_str() else {
        eprintln!("application role entry is missing name");
        return ExitCode::FAILURE;
    };
    let effective_tenant = match role_entry["tenant_scope"].as_str() {
        Some("global") => {
            if options.tenant.is_some() {
                eprintln!(
                    "application role {role_symbol} has global tenant_scope; remove --tenant"
                );
                return ExitCode::from(2);
            }
            String::new()
        }
        Some("tenant") => {
            let resolved = options
                .tenant
                .map(str::to_owned)
                .or_else(|| {
                    std::env::var("RIFFDB_TENANT")
                        .ok()
                        .filter(|value| !value.is_empty())
                })
                .unwrap_or_else(|| "dev-tenant".to_owned());
            if resolved.is_empty() || resolved.len() > 128 {
                eprintln!("tenant identifier must be 1..128 bytes");
                return ExitCode::from(2);
            }
            resolved
        }
        other => {
            eprintln!(
                "application role {role_symbol} has unsupported tenant_scope: {}",
                other.unwrap_or("<missing>")
            );
            return ExitCode::from(2);
        }
    };

    let is_go_repo =
        !application_root.join("Cargo.toml").is_file() && application_root.join("go.mod").is_file();
    let is_ts_repo = !application_root.join("Cargo.toml").is_file()
        && !is_go_repo
        && application_root.join("package.json").is_file();
    if options.go_runner_package.is_some() && !is_go_repo {
        eprintln!("--go-runner-package requires a Go application repository (go.mod)");
        return ExitCode::from(2);
    }
    let go_runner_arg = if options.run && is_go_repo {
        let raw_pkg = match options.go_runner_package {
            Some(os) => match os.to_str() {
                Some(s) => s,
                None => {
                    eprintln!("invalid --go-runner-package");
                    return ExitCode::from(2);
                }
            },
            None => ".",
        };
        match validate_go_runner_package(application_root, raw_pkg) {
            Ok(arg) => Some(arg),
            Err(message) => {
                eprintln!("{message}");
                return ExitCode::from(2);
            }
        }
    } else {
        None
    };
    let resolved_driverd = driverd_bin.map(|p| absolutize_executable_path(application_root, p));
    if options.run && (is_go_repo || is_ts_repo) && resolved_driverd.is_none() {
        eprintln!(
            "riffdb dev --run for Go or TypeScript requires riffdb-driverd in the same directory or on PATH"
        );
        return ExitCode::FAILURE;
    }
    let driver_runner = (options.run && (is_go_repo || is_ts_repo))
        || (options.exec.is_some() && (is_go_repo || is_ts_repo) && resolved_driverd.is_some());

    let Ok(work_root_buf) = create_standalone_work_dir() else {
        eprintln!("riffdb dev could not create temporary workspace");
        return ExitCode::FAILURE;
    };
    let work_root = work_root_buf.as_path();
    let session_leaf = work_root
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or("riffdb-dev");
    let session_entry_name = format!("{}-{session_leaf}", std::process::id());
    let mut guard = StandaloneDevGuard {
        server_child: None,
        driver_child: None,
        application_root: application_root.to_path_buf(),
        work_root: work_root_buf.clone(),
        socket_dir: None,
        published_endpoint: None,
        session_entry_name: session_entry_name.clone(),
    };
    let data_dir = work_root.join("data");
    let backups_dir = work_root.join("backups");
    let projections_dir = work_root.join("projections");
    if fs::create_dir_all(&data_dir).is_err()
        || fs::create_dir_all(&backups_dir).is_err()
        || fs::create_dir_all(&projections_dir).is_err()
    {
        eprintln!("riffdb dev could not create data/backup directories");
        return ExitCode::FAILURE;
    }

    let (Ok(cap_key), Ok(mut idem_key)) = (random_hex_32(), random_hex_32()) else {
        eprintln!("riffdb dev could not generate digest keys");
        return ExitCode::FAILURE;
    };
    while idem_key == cap_key {
        let Ok(next) = random_hex_32() else {
            eprintln!("riffdb dev could not generate digest keys");
            return ExitCode::FAILURE;
        };
        idem_key = next;
    }
    let cap_keys_path = work_root.join("capability.keys");
    let idem_keys_path = work_root.join("idempotency.keys");
    if write_private_file(
        &cap_keys_path,
        format!("riffdb-capability-digest-keys-v1\n1:{cap_key}\n").as_bytes(),
    )
    .is_err()
        || write_private_file(
            &idem_keys_path,
            format!("riffdb-idempotency-digest-keys-v1\n1:{idem_key}\n").as_bytes(),
        )
        .is_err()
    {
        eprintln!("riffdb dev could not write digest keys");
        return ExitCode::FAILURE;
    }

    let tls_ca_path = if driver_runner {
        let tls_dir = work_root.join("tls");
        if fs::create_dir_all(&tls_dir).is_err() {
            eprintln!("riffdb dev could not create TLS directory");
            return ExitCode::FAILURE;
        }
        if !run_cli_json_step(
            &riffdb_bin,
            application_root,
            &[
                OsStr::new("--output"),
                OsStr::new("json"),
                OsStr::new("tls"),
                OsStr::new("issue"),
                OsStr::new("--out-dir"),
                tls_dir.as_os_str(),
                OsStr::new("--san-dns"),
                OsStr::new("localhost"),
                OsStr::new("--san-ip"),
                OsStr::new("127.0.0.1"),
            ],
            None,
        ) {
            eprintln!("riffdb dev could not issue local TLS certificates");
            return ExitCode::FAILURE;
        }
        Some(tls_dir.join("ca.pem"))
    } else {
        None
    };

    let (server_child, bound_address) = match spawn_standalone_dev_server(
        &riffdbd_bin,
        work_root,
        &data_dir,
        &backups_dir,
        &projections_dir,
        &cap_keys_path,
        &idem_keys_path,
        driver_runner,
        None,
    ) {
        Ok(pair) => pair,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::FAILURE;
        }
    };
    guard.server_child = Some(server_child);
    let endpoint = if driver_runner {
        format!("https://{bound_address}")
    } else {
        format!("http://{bound_address}")
    };

    let bootstrap_req_path = work_root.join("bootstrap-request.json");
    let bootstrap_req = render_standalone_dev_bootstrap_request(contract_lineage);
    if write_private_file(&bootstrap_req_path, bootstrap_req.as_bytes()).is_err() {
        eprintln!("riffdb dev could not write bootstrap request");
        return ExitCode::FAILURE;
    }
    let bootstrap_cred_path = work_root.join("bootstrap.credential");
    let operator_cred_path = work_root.join("operator.credential");
    if !run_cli_json_step(
        &riffdb_bin,
        application_root,
        &[
            OsStr::new("--endpoint"),
            OsStr::new(&endpoint),
            OsStr::new("--output"),
            OsStr::new("json"),
            OsStr::new("capability"),
            OsStr::new("bootstrap"),
            OsStr::new("--request"),
            bootstrap_req_path.as_os_str(),
            OsStr::new("--generate"),
            bootstrap_cred_path.as_os_str(),
            OsStr::new("--bearer-output"),
            operator_cred_path.as_os_str(),
        ],
        tls_ca_path.as_deref(),
    ) {
        eprintln!("riffdb dev capability bootstrap failed");
        return ExitCode::FAILURE;
    }

    let initial_semantic_identity = manifest_semantic_identity(&manifest);
    let initial_contract_bundle_hash = manifest["contract"]["bundle_hash"]
        .as_str()
        .unwrap_or("")
        .to_owned();
    let initial_query_module_version = manifest["query_modules"]
        .as_array()
        .and_then(|modules| modules.first())
        .and_then(|module| module["version"].as_u64())
        .unwrap_or(1);

    if deploy_dev_application_artifacts(
        &riffdb_bin,
        application_root,
        work_root,
        &endpoint,
        &operator_cred_path,
        tls_ca_path.as_deref(),
        &manifest,
        application_name,
        contract_rel,
        contract_lineage,
        contract_version,
        0,
        None,
    )
    .is_none()
    {
        return ExitCode::FAILURE;
    }

    let profile_cred_path = work_root.join("profile.credential");
    if !bind_dev_role_credential(
        &riffdb_bin,
        application_root,
        &exact_manifest_path,
        &endpoint,
        &operator_cred_path,
        &profile_cred_path,
        tls_ca_path.as_deref(),
        application_name,
        role_symbol,
        &effective_tenant,
    ) {
        eprintln!("riffdb dev role bind failed");
        return ExitCode::FAILURE;
    }

    let driver_launch = if driver_runner {
        let Some(driverd_path) = resolved_driverd.as_deref() else {
            return ExitCode::FAILURE;
        };
        let Some(ca_path) = tls_ca_path.as_deref() else {
            return ExitCode::FAILURE;
        };
        match start_standalone_driver_host(
            driverd_path,
            &riffdb_bin,
            application_root,
            &source_path,
            &exact_manifest_path,
            &manifest,
            work_root,
            &endpoint,
            ca_path,
            &profile_cred_path,
            role_symbol,
            contract_lineage,
            contract_version,
        ) {
            Ok(launch) => {
                guard.driver_child = Some(launch.child);
                guard.socket_dir = launch.extra_socket_dir;
                Some((launch.socket, launch.args))
            }
            Err(message) => {
                eprintln!("{message}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };

    if !apply_dev_seeds(
        &riffdb_bin,
        application_root,
        &source_path,
        &endpoint,
        &profile_cred_path,
        tls_ca_path.as_deref(),
        work_root,
        &manifest,
        options,
        true,
    ) {
        return ExitCode::FAILURE;
    }

    if publish_dev_session_files(
        application_root,
        &profile_cred_path,
        &endpoint,
        contract_lineage,
        contract_version,
        role_symbol,
        &effective_tenant,
        &session_entry_name,
    )
    .is_err()
    {
        eprintln!("riffdb dev could not publish .riffdb/dev session files");
        return ExitCode::FAILURE;
    }
    guard.published_endpoint = Some(endpoint.clone());

    if let Err(error) = writeln!(
        io::stdout(),
        "riffdb-dev-context-v1\tdatabase=default\trole={role_symbol}"
    )
    .and_then(|()| {
        writeln!(
            io::stdout(),
            "riffdb-dev-ready-v1\t{endpoint}\t{}\t{role_symbol}",
            profile_cred_path.display()
        )
    })
    .and_then(|()| io::stdout().flush())
        && error.kind() != io::ErrorKind::BrokenPipe
    {
        eprintln!("stdout write failed: {error}");
        return ExitCode::FAILURE;
    }

    if let Some(exec_command) = options.exec {
        let mut cmd = ProcessCommand::new("sh");
        cmd.arg("-c")
            .arg(exec_command)
            .current_dir(application_root)
            .env("RIFFDB_DEV_ROOT", work_root)
            .env("RIFFDB_ENDPOINT", &endpoint)
            .env("RIFFDB_DATABASE", "default")
            .env("RIFFDB_CREDENTIAL_FILE", &profile_cred_path);
        if let Some((ref driver_socket, _)) = driver_launch {
            cmd.env("RIFFDB_DRIVER_SOCKET", driver_socket);
        }
        if let Some(ref ca) = tls_ca_path {
            cmd.env("RIFFDB_TLS_TRUST_ROOT", ca);
        }
        apply_dev_tenant_env(&mut cmd, &effective_tenant);
        return run_child_with_signal_cleanup(&mut guard, &mut cmd, &signal_code);
    }

    if options.run {
        if application_root.join("Cargo.toml").is_file() {
            let mut cmd = ProcessCommand::new("cargo");
            cmd.args(["run", "--quiet", "--manifest-path"])
                .arg(application_root.join("Cargo.toml"))
                .arg("--")
                .arg(&endpoint)
                .arg(&profile_cred_path)
                .arg("default")
                .current_dir(application_root)
                .env("RIFFDB_DEV_ROOT", work_root)
                .env("RIFFDB_ENDPOINT", &endpoint)
                .env("RIFFDB_DATABASE", "default")
                .env("RIFFDB_CREDENTIAL_FILE", &profile_cred_path);
            apply_dev_tenant_env(&mut cmd, &effective_tenant);
            return run_child_with_signal_cleanup(&mut guard, &mut cmd, &signal_code);
        }
        if is_go_repo {
            let Some(go_arg) = go_runner_arg.as_deref() else {
                return ExitCode::from(2);
            };
            let Some((ref driver_socket, ref driver_args)) = driver_launch else {
                return ExitCode::FAILURE;
            };
            let go_pkg_display = options
                .go_runner_package
                .and_then(OsStr::to_str)
                .unwrap_or(".");
            let _ = writeln!(
                io::stdout(),
                "riffdb-dev-runner-v1\tlanguage=go\tpackage={go_pkg_display}"
            );
            let _ = io::stdout().flush();
            let mut cmd = ProcessCommand::new("go");
            cmd.args(["run", "-buildvcs=false"])
                .arg(go_arg)
                .args(driver_args)
                .current_dir(application_root)
                .env("GOTOOLCHAIN", "local")
                .env("RIFFDB_DEV_ROOT", work_root)
                .env("RIFFDB_DRIVER_SOCKET", driver_socket);
            apply_dev_tenant_env(&mut cmd, &effective_tenant);
            return run_child_with_signal_cleanup(&mut guard, &mut cmd, &signal_code);
        }
        if is_ts_repo {
            let Some((ref driver_socket, ref driver_args)) = driver_launch else {
                return ExitCode::FAILURE;
            };
            let mut build_cmd = ProcessCommand::new("npm");
            build_cmd
                .args(["run", "--silent", "build"])
                .current_dir(application_root)
                .env_remove("RIFFDB_TLS_TRUST_ROOT")
                .env_remove("RIFFDB_TLS_SERVER_NAME");
            let build_code =
                run_child_with_signal_cleanup(&mut guard, &mut build_cmd, &signal_code);
            if build_code != ExitCode::SUCCESS {
                return build_code;
            }
            let mut start_cmd = ProcessCommand::new("npm");
            start_cmd
                .args(["run", "--silent", "start", "--"])
                .args(driver_args)
                .current_dir(application_root)
                .env_remove("RIFFDB_TLS_TRUST_ROOT")
                .env_remove("RIFFDB_TLS_SERVER_NAME")
                .env("RIFFDB_DEV_ROOT", work_root)
                .env("RIFFDB_DRIVER_SOCKET", driver_socket);
            apply_dev_tenant_env(&mut start_cmd, &effective_tenant);
            return run_child_with_signal_cleanup(&mut guard, &mut start_cmd, &signal_code);
        }
        if application_root.join("pyproject.toml").is_file() {
            let pkg = application_name.replace('-', "_");
            let use_uv = application_root.join("uv.lock").is_file()
                && ProcessCommand::new("uv")
                    .arg("--version")
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success());
            let mut cmd = if use_uv {
                let mut c = ProcessCommand::new("uv");
                c.args(["run", "--locked", "python", "-m", &pkg]);
                c
            } else {
                let has_runtime = ProcessCommand::new("python3")
                    .args(["-c", "import riffdb_application"])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success());
                if !has_runtime {
                    eprintln!(
                        "riffdb dev --run: Python runtime `riffdb_application` is not installed in `python3` (and `uv` is unavailable).\n\
                         Install it with `pip install riffdb=={}` (or install `uv` to run from the vendored wheel in `uv.lock`).",
                        env!("CARGO_PKG_VERSION")
                    );
                    return ExitCode::FAILURE;
                }
                let mut c = ProcessCommand::new("python3");
                c.args(["-m", &pkg]);
                c
            };
            cmd.arg(&endpoint)
                .arg(&profile_cred_path)
                .arg("default")
                .current_dir(application_root)
                .env("PYTHONPATH", "src")
                .env("RIFFDB_DEV_ROOT", work_root)
                .env("RIFFDB_ENDPOINT", &endpoint)
                .env("RIFFDB_DATABASE", "default")
                .env("RIFFDB_CREDENTIAL_FILE", &profile_cred_path);
            apply_dev_tenant_env(&mut cmd, &effective_tenant);
            return run_child_with_signal_cleanup(&mut guard, &mut cmd, &signal_code);
        }
        eprintln!(
            "standalone riffdb dev --run supports Cargo.toml, go.mod, package.json, or pyproject.toml, or use --exec \"<command>\""
        );
        return ExitCode::from(2);
    }

    if options.acceptance {
        return ExitCode::SUCCESS;
    }

    let mut watch_state = StandaloneWatchState {
        riffdbd_bin: &riffdbd_bin,
        riffdb_bin: &riffdb_bin,
        application_root,
        source_path: &source_path,
        exact_manifest_path: &exact_manifest_path,
        work_root,
        data_dir: &data_dir,
        backups_dir: &backups_dir,
        projections_dir: &projections_dir,
        cap_keys_path: &cap_keys_path,
        idem_keys_path: &idem_keys_path,
        bootstrap_req_path: &bootstrap_req_path,
        bootstrap_cred_path: &bootstrap_cred_path,
        operator_cred_path: &operator_cred_path,
        profile_cred_path: &profile_cred_path,
        tls_ca_path: tls_ca_path.as_deref(),
        driver_runner,
        bound_address: &bound_address,
        endpoint: &endpoint,
        role_symbol,
        effective_tenant: &effective_tenant,
        session_entry_name: &session_entry_name,
        options,
        last_snapshot: initial_watch_snapshot,
        active_semantic_identity: initial_semantic_identity,
        active_contract_version: contract_version,
        active_contract_bundle_hash: initial_contract_bundle_hash,
        active_query_module_version: initial_query_module_version,
    };
    wait_for_dev_shutdown(&mut guard, &mut watch_state, &signal_code)
}

fn apply_dev_tenant_env(cmd: &mut ProcessCommand, effective_tenant: &str) {
    if effective_tenant.is_empty() {
        cmd.env_remove("RIFFDB_TENANT");
    } else {
        cmd.env("RIFFDB_TENANT", effective_tenant);
    }
}

fn validate_go_runner_package(application_root: &Path, raw: &str) -> Result<String, &'static str> {
    if raw.is_empty() || raw.len() > 256 || raw.starts_with('-') {
        return Err("invalid --go-runner-package");
    }
    let go_arg = if raw == "." {
        ".".to_owned()
    } else {
        let rel = Path::new(raw);
        if rel.is_absolute() {
            return Err("--go-runner-package must be repository-relative");
        }
        let mut cursor = application_root.to_path_buf();
        for component in rel.components() {
            let Component::Normal(part) = component else {
                return Err("--go-runner-package cannot traverse parent directories");
            };
            cursor.push(part);
            let meta = fs::symlink_metadata(&cursor)
                .map_err(|_| "--go-runner-package directory is unavailable")?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err("--go-runner-package must be a regular directory inside the module");
            }
            if cursor != application_root && cursor.join("go.mod").exists() {
                return Err("--go-runner-package cannot cross into a nested Go module");
            }
        }
        format!("./{raw}")
    };
    let output = ProcessCommand::new("go")
        .args(["list", "-buildvcs=false", "-f", "{{.Name}}", &go_arg])
        .current_dir(application_root)
        .env("GOTOOLCHAIN", "local")
        .output()
        .map_err(|_| "Go toolchain is unavailable for --go-runner-package")?;
    if !output.status.success() {
        return Err("Go runner package could not be loaded");
    }
    let name = String::from_utf8_lossy(&output.stdout);
    if name.trim() != "main" {
        return Err("Go runner package must declare package main");
    }
    Ok(go_arg)
}

#[allow(clippy::too_many_arguments)]
fn spawn_standalone_dev_server(
    riffdbd_bin: &Path,
    work_root: &Path,
    data_dir: &Path,
    backups_dir: &Path,
    projections_dir: &Path,
    cap_keys_path: &Path,
    idem_keys_path: &Path,
    driver_runner: bool,
    fixed_listen_addr: Option<&str>,
) -> Result<(Child, String), &'static str> {
    let mut server_cmd = ProcessCommand::new(riffdbd_bin);
    server_cmd
        .current_dir(work_root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let db_path = data_dir.join("riffdb.redb");
    if driver_runner {
        let listen = match fixed_listen_addr {
            Some(existing) => existing.to_owned(),
            None => {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .map_err(|_| "riffdb dev could not allocate local loopback port")?;
                let addr = listener
                    .local_addr()
                    .map_err(|_| "riffdb dev could not inspect local loopback port")?;
                drop(listener);
                format!("127.0.0.1:{}", addr.port())
            }
        };
        let tls_dir = work_root.join("tls");
        let server_toml = format!(
            "[server]\ndatabase = \"{}\"\nenvironment = \"local-dev\"\naudience = \"riffdb-grpc-loopback\"\ncapability_keys = \"{}\"\nidempotency_keys = \"{}\"\n\n[server.application_listener]\nmode = \"direct_tls\"\nlisten = \"{listen}\"\npublic_endpoint = \"https://{listen}\"\ncertificate_chain = \"{}\"\nprivate_key = \"{}\"\n\n[maintenance]\nbackup_root = \"{}\"\nprojections_root = \"{}\"\n",
            db_path.display(),
            cap_keys_path.display(),
            idem_keys_path.display(),
            tls_dir.join("server.pem").display(),
            tls_dir.join("server.key").display(),
            backups_dir.display(),
            projections_dir.display(),
        );
        let server_toml_path = work_root.join("riffdbd.toml");
        write_private_file(&server_toml_path, server_toml.as_bytes())
            .map_err(|_| "riffdb dev could not write server config")?;
        server_cmd.arg("--config").arg(&server_toml_path);
    } else {
        let listen = fixed_listen_addr.unwrap_or("127.0.0.1:0");
        server_cmd
            .arg("--database")
            .arg(&db_path)
            .args([
                "--listen",
                listen,
                "--environment",
                "local-dev",
                "--audience",
                "riffdb-grpc-loopback",
                "--backup-root",
            ])
            .arg(backups_dir)
            .arg("--projections-root")
            .arg(projections_dir)
            .arg("--capability-keys")
            .arg(cap_keys_path)
            .arg("--idempotency-keys")
            .arg(idem_keys_path);
    }
    let mut server_child = server_cmd
        .spawn()
        .map_err(|_| "riffdb dev could not spawn riffdbd")?;
    let Some(server_stdout) = server_child.stdout.take() else {
        let _ = server_child.kill();
        let _ = server_child.wait();
        return Err("riffdb dev could not capture riffdbd readiness");
    };
    let mut ready_line = String::new();
    if BufReader::new(server_stdout)
        .read_line(&mut ready_line)
        .is_err()
    {
        let _ = server_child.kill();
        let _ = server_child.wait();
        return Err("development server did not become ready");
    }
    let trimmed = ready_line.trim_end_matches(['\r', '\n']);
    let Some(address) = trimmed.strip_prefix("riffdbd-ready-v1\t") else {
        let _ = server_child.kill();
        let _ = server_child.wait();
        return Err("development server returned invalid readiness");
    };
    Ok((server_child, address.to_owned()))
}

#[allow(clippy::too_many_arguments)]
fn apply_dev_seeds(
    riffdb_bin: &Path,
    application_root: &Path,
    source_path: &Path,
    endpoint: &str,
    profile_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    work_root: &Path,
    manifest: &serde_json::Value,
    options: &StandaloneDevOptions<'_>,
    announce: bool,
) -> bool {
    if let Some(seed_dir_os) = options.seed_dir {
        let seed_dir_path = Path::new(seed_dir_os);
        let resolved_seed_dir = if seed_dir_path.is_absolute() {
            seed_dir_path.to_path_buf()
        } else {
            application_root.join(seed_dir_path)
        };
        if !run_standalone_seed_dir(
            riffdb_bin,
            application_root,
            source_path,
            endpoint,
            profile_cred_path,
            tls_ca_path,
            work_root,
            &resolved_seed_dir,
            options.seed_concurrency,
        ) {
            return false;
        }
    }
    if options.seed || options.acceptance {
        let Some(seed_inputs) = manifest["seed_inputs"].as_array() else {
            eprintln!("application manifest contains no seed inputs");
            return false;
        };
        if seed_inputs.is_empty() {
            eprintln!("application manifest contains no seed inputs");
            return false;
        }
        for (idx, entry) in seed_inputs.iter().enumerate() {
            let Some(rel) = entry.as_str() else {
                eprintln!("seed input path is invalid");
                return false;
            };
            let seed_file = application_root.join(rel);
            if !run_standalone_seed_file(
                riffdb_bin,
                application_root,
                source_path,
                endpoint,
                profile_cred_path,
                tls_ca_path,
                work_root,
                &seed_file,
                &format!("manifest-{}", idx + 1),
                options.seed_concurrency,
            ) {
                return false;
            }
        }
        if announce {
            eprintln!(
                "riffdb-dev-seed-v1\t{}\tapplication-manifest",
                seed_inputs.len()
            );
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn bind_dev_role_credential(
    riffdb_bin: &Path,
    application_root: &Path,
    exact_manifest_path: &Path,
    endpoint: &str,
    operator_cred_path: &Path,
    profile_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    application_name: &str,
    role_symbol: &str,
    effective_tenant: &str,
) -> bool {
    let principal = format!("app:{application_name}");
    let mut bind_args: Vec<&OsStr> = vec![
        OsStr::new("--endpoint"),
        OsStr::new(endpoint),
        OsStr::new("--output"),
        OsStr::new("json"),
        OsStr::new("--credential-file"),
        operator_cred_path.as_os_str(),
        OsStr::new("role"),
        OsStr::new("bind"),
        exact_manifest_path.as_os_str(),
        OsStr::new("--role"),
        OsStr::new(role_symbol),
    ];
    if !effective_tenant.is_empty() {
        bind_args.push(OsStr::new("--tenant"));
        bind_args.push(OsStr::new(effective_tenant));
    }
    bind_args.extend_from_slice(&[
        OsStr::new("--principal"),
        OsStr::new(&principal),
        OsStr::new("--actor-kind"),
        OsStr::new("service"),
        OsStr::new("--lifetime-seconds"),
        OsStr::new("86400"),
        OsStr::new("--audience"),
        OsStr::new("riffdb-grpc-loopback"),
        OsStr::new("--credential-output"),
        profile_cred_path.as_os_str(),
    ]);
    run_cli_json_step_output(riffdb_bin, application_root, &bind_args, tls_ca_path).is_some()
}

fn find_workspace_lineage_file(
    application_root: &Path,
    contract_lineage: &str,
    filename: &str,
) -> Option<PathBuf> {
    for dir in crate::scaffold::workspace_lineage_search_dirs(application_root, contract_lineage) {
        let candidate = dir.join(filename);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn find_workspace_lineage_contract_source(
    application_root: &Path,
    contract_lineage: &str,
    version: u64,
) -> Option<PathBuf> {
    find_workspace_lineage_file(
        application_root,
        contract_lineage,
        &format!("v{version}.riff"),
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_historical_dev_migration(
    riffdb_bin: &Path,
    application_root: &Path,
    work_root: &Path,
    endpoint: &str,
    operator_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    contract_lineage: &str,
    from_ver: u64,
    to_ver: u64,
    ancestor_source: &Path,
    migration_source: &Path,
) -> bool {
    let Some(parent_bundle) = find_workspace_lineage_file(
        application_root,
        contract_lineage,
        &format!("v{from_ver}.riffdb.contract.bundle"),
    ) else {
        eprintln!(
            "riffdb dev cannot replay historical migration v{from_ver}->v{to_ver}: missing `generated/lineage/v{from_ver}.riffdb.contract.bundle`"
        );
        return false;
    };
    let stage_dir = work_root.join(format!("lineage-mig-{from_ver}-to-{to_ver}"));
    let _ = fs::remove_dir_all(&stage_dir);
    if fs::create_dir_all(&stage_dir).is_err() {
        eprintln!("riffdb dev could not create historical migration staging directory");
        return false;
    }
    if fs::copy(
        &parent_bundle,
        stage_dir.join("parent.riffdb.contract.bundle"),
    )
    .is_err()
        || fs::copy(ancestor_source, stage_dir.join("contract.riff")).is_err()
        || fs::copy(migration_source, stage_dir.join("migration.riffm")).is_err()
    {
        eprintln!(
            "riffdb dev could not copy historical migration inputs for v{from_ver}->v{to_ver}"
        );
        return false;
    }
    let stage_manifest = serde_json::json!({
        "schema": "riffdb.application-source/v7",
        "application": "dev-lineage-replay",
        "contract": {
            "lineage": contract_lineage,
            "version": to_ver,
            "source": "contract.riff"
        },
        "generation": {
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": [{
            "parent_bundle": "parent.riffdb.contract.bundle",
            "source": "migration.riffm"
        }],
        "query_modules": [{
            "name": "replay",
            "version": 1,
            "queries": []
        }],
        "reactive_modules": [],
        "roles": [],
        "seed_inputs": []
    });
    let stage_source = stage_dir.join("riffdb.application.json");
    let Ok(manifest_bytes) = serde_json::to_vec_pretty(&stage_manifest) else {
        return false;
    };
    if fs::write(&stage_source, manifest_bytes).is_err() {
        return false;
    }
    if let Err(err) = crate::scaffold::write_application_lock_for_check(&stage_source, None) {
        eprintln!(
            "riffdb dev could not lock historical migration v{from_ver}->v{to_ver} for `{contract_lineage}`: {err:?}"
        );
        return false;
    }
    run_cli_json_step(
        riffdb_bin,
        &stage_dir,
        &[
            OsStr::new("--endpoint"),
            OsStr::new(endpoint),
            OsStr::new("--output"),
            OsStr::new("json"),
            OsStr::new("--credential-file"),
            operator_cred_path.as_os_str(),
            OsStr::new("migration"),
            OsStr::new("up"),
            OsStr::new("--application"),
            OsStr::new("riffdb.application.json"),
            OsStr::new("--lock"),
            OsStr::new("riffdb.application.lock.json"),
        ],
        tls_ca_path,
    )
}

fn locked_migration_hash_for_parent(
    application_root: &Path,
    parent_version: u64,
) -> Option<String> {
    let bytes = fs::read(application_root.join("riffdb.application.lock.json")).ok()?;
    let lock = riffdb_query_module::ApplicationLock::decode_canonical(&bytes).ok()?;
    lock.migrations()
        .iter()
        .find(|entry| entry.parent_version().get() == parent_version)
        .map(|entry| {
            entry
                .migration_bundle_hash()
                .as_bytes()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        })
}

fn deploy_contract_step(
    riffdb_bin: &Path,
    application_root: &Path,
    endpoint: &str,
    operator_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    contract_path: &Path,
    expected_version: Option<u64>,
) -> bool {
    let expected_str = expected_version.map(|v| v.to_string());
    let mut args = vec![
        OsStr::new("--endpoint"),
        OsStr::new(endpoint),
        OsStr::new("--output"),
        OsStr::new("json"),
        OsStr::new("--credential-file"),
        operator_cred_path.as_os_str(),
        OsStr::new("contract"),
        OsStr::new("deploy"),
        contract_path.as_os_str(),
    ];
    if let Some(ref expected) = expected_str {
        args.push(OsStr::new("--expected-version"));
        args.push(OsStr::new(expected));
    }
    run_cli_json_step(riffdb_bin, application_root, &args, tls_ca_path)
}

#[allow(clippy::too_many_arguments)]
fn deploy_dev_application_artifacts(
    riffdb_bin: &Path,
    application_root: &Path,
    work_root: &Path,
    endpoint: &str,
    operator_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    manifest: &serde_json::Value,
    application_name: &str,
    contract_rel: &str,
    contract_lineage: &str,
    contract_version: u64,
    server_active_contract_version: u64,
    query_module_version_override: Option<u64>,
) -> Option<Option<String>> {
    let contract_path = application_root.join(contract_rel);
    if contract_version > server_active_contract_version {
        let locked_has_parent = fs::read(application_root.join("generated/riffdb.contract.bundle"))
            .ok()
            .and_then(|bytes| riffdb_contract_ir::ContractBundle::decode(&bytes).ok())
            .is_some_and(|bundle| bundle.parent().is_some());

        if contract_version > 1 && locked_has_parent {
            for ver in (server_active_contract_version + 1)..contract_version {
                let Some(ancestor_source) =
                    find_workspace_lineage_contract_source(application_root, contract_lineage, ver)
                else {
                    eprintln!(
                        "riffdb dev cannot replay contract lineage `{contract_lineage}` v1..v{contract_version} into a fresh dev database: missing ancestor source `generated/lineage/v{ver}.riff` (or `riffdb/lineage/v{ver}.riff`; restore it from git history if this repo predates automatic v1 source archiving)"
                    );
                    return None;
                };
                if ver > 1
                    && let Some(migration_source) = find_workspace_lineage_file(
                        application_root,
                        contract_lineage,
                        &format!("v{}-to-v{ver}.riffm", ver - 1),
                    )
                {
                    if !apply_historical_dev_migration(
                        riffdb_bin,
                        application_root,
                        work_root,
                        endpoint,
                        operator_cred_path,
                        tls_ca_path,
                        contract_lineage,
                        ver - 1,
                        ver,
                        &ancestor_source,
                        &migration_source,
                    ) {
                        eprintln!(
                            "riffdb dev historical migration apply failed for `{contract_lineage}` v{}->v{ver}",
                            ver - 1
                        );
                        return None;
                    }
                    continue;
                }
                let expected = (ver > 1).then_some(ver - 1);
                if !deploy_contract_step(
                    riffdb_bin,
                    application_root,
                    endpoint,
                    operator_cred_path,
                    tls_ca_path,
                    &ancestor_source,
                    expected,
                ) {
                    eprintln!(
                        "riffdb dev ancestor contract deploy failed for `{contract_lineage}` v{ver}"
                    );
                    return None;
                }
            }
            if locked_migration_hash_for_parent(application_root, contract_version - 1).is_some() {
                if !run_cli_json_step(
                    riffdb_bin,
                    application_root,
                    &[
                        OsStr::new("--endpoint"),
                        OsStr::new(endpoint),
                        OsStr::new("--output"),
                        OsStr::new("json"),
                        OsStr::new("--credential-file"),
                        operator_cred_path.as_os_str(),
                        OsStr::new("migration"),
                        OsStr::new("up"),
                        OsStr::new("--application"),
                        OsStr::new("riffdb.application.json"),
                        OsStr::new("--lock"),
                        OsStr::new("riffdb.application.lock.json"),
                    ],
                    tls_ca_path,
                ) {
                    eprintln!(
                        "riffdb dev migration up failed for `{contract_lineage}` v{contract_version}"
                    );
                    return None;
                }
            } else if !deploy_contract_step(
                riffdb_bin,
                application_root,
                endpoint,
                operator_cred_path,
                tls_ca_path,
                &contract_path,
                Some(contract_version - 1),
            ) {
                eprintln!("riffdb dev contract deploy failed");
                return None;
            }
        } else if !deploy_contract_step(
            riffdb_bin,
            application_root,
            endpoint,
            operator_cred_path,
            tls_ca_path,
            &contract_path,
            None,
        ) {
            eprintln!("riffdb dev contract deploy failed");
            return None;
        }
    }

    let mut deployed_query_module_hash = None;
    if let Some(modules) = manifest["query_modules"].as_array() {
        let contract_version_str = contract_version.to_string();
        for (module_idx, module_entry) in modules.iter().enumerate() {
            let module_name = module_entry["name"].as_str().unwrap_or(application_name);
            let module_version = if module_idx == 0 {
                query_module_version_override
                    .unwrap_or_else(|| module_entry["version"].as_u64().unwrap_or(1))
            } else {
                module_entry["version"].as_u64().unwrap_or(1)
            }
            .to_string();
            let Some(queries) = module_entry["queries"].as_array() else {
                continue;
            };
            if queries.is_empty() {
                continue;
            }
            let staged_dir = work_root.join(format!("query-module-{module_idx}"));
            let _ = fs::remove_dir_all(&staged_dir);
            if fs::create_dir_all(&staged_dir).is_err() {
                eprintln!("riffdb dev could not stage query module");
                return None;
            }
            for (index, entry) in queries.iter().enumerate() {
                let Some(rel) = entry["source"].as_str() else {
                    eprintln!("query module entry is missing source path");
                    return None;
                };
                if fs::copy(
                    application_root.join(rel),
                    staged_dir.join(format!("{index:04}.riffq")),
                )
                .is_err()
                {
                    eprintln!("riffdb dev could not copy query source: {rel}");
                    return None;
                }
            }
            let Some(deploy_response) = run_cli_json_step_output(
                riffdb_bin,
                application_root,
                &[
                    OsStr::new("--endpoint"),
                    OsStr::new(endpoint),
                    OsStr::new("--output"),
                    OsStr::new("json"),
                    OsStr::new("--credential-file"),
                    operator_cred_path.as_os_str(),
                    OsStr::new("query"),
                    OsStr::new("deploy"),
                    staged_dir.as_os_str(),
                    OsStr::new("--module-name"),
                    OsStr::new(module_name),
                    OsStr::new("--module-version"),
                    OsStr::new(&module_version),
                    OsStr::new("--expected-active"),
                    OsStr::new("any"),
                    OsStr::new("--contract-lineage"),
                    OsStr::new(contract_lineage),
                    OsStr::new("--contract-version"),
                    OsStr::new(&contract_version_str),
                ],
                tls_ca_path,
            ) else {
                eprintln!("riffdb dev query deploy failed");
                return None;
            };
            if module_idx == 0 {
                deployed_query_module_hash = deploy_response["result"]["module_hash"]
                    .as_str()
                    .map(str::to_owned);
            }
        }
    }

    if manifest["reactive_modules"]
        .as_array()
        .is_some_and(|modules| !modules.is_empty())
        && !run_cli_json_step(
            riffdb_bin,
            application_root,
            &[
                OsStr::new("--endpoint"),
                OsStr::new(endpoint),
                OsStr::new("--output"),
                OsStr::new("json"),
                OsStr::new("--credential-file"),
                operator_cred_path.as_os_str(),
                OsStr::new("application"),
                OsStr::new("deploy"),
                OsStr::new("riffdb.application.json"),
                OsStr::new("--lock"),
                OsStr::new("riffdb.application.lock.json"),
            ],
            tls_ca_path,
        )
    {
        eprintln!("riffdb dev application deploy failed");
        return None;
    }
    Some(deployed_query_module_hash)
}

struct StandaloneDriverLaunch {
    child: Child,
    socket: PathBuf,
    extra_socket_dir: Option<PathBuf>,
    args: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
fn start_standalone_driver_host(
    driverd_bin: &Path,
    riffdb_bin: &Path,
    application_root: &Path,
    source_path: &Path,
    exact_manifest_path: &Path,
    manifest: &serde_json::Value,
    work_root: &Path,
    endpoint: &str,
    tls_ca_path: &Path,
    profile_cred_path: &Path,
    role_symbol: &str,
    contract_lineage: &str,
    contract_version: u64,
) -> Result<StandaloneDriverLaunch, &'static str> {
    let lock_path = application_root.join("riffdb.application.lock.json");
    let lock_bytes =
        fs::read(&lock_path).map_err(|_| "riffdb.application.lock.json is unavailable")?;
    let lock_json: serde_json::Value = serde_json::from_slice(&lock_bytes)
        .map_err(|_| "riffdb.application.lock.json is invalid")?;
    let manifest_hash = lock_json["exact_manifest_hash"]
        .as_str()
        .ok_or("lock is missing exact_manifest_hash")?
        .to_owned();
    let role_hash = lock_json["roles"]
        .as_array()
        .and_then(|roles| {
            roles
                .iter()
                .find(|entry| entry["definition"]["name"].as_str() == Some(role_symbol))
                .and_then(|entry| entry["definition_hash"].as_str())
        })
        .ok_or("lock is missing role definition_hash")?
        .to_owned();
    let bundle_hash = lock_json["contract"]["bundle_hash"]
        .as_str()
        .ok_or("lock is missing contract bundle_hash")?
        .to_owned();

    let (operation_catalog_file, catalog_hash) =
        if let Some(mcp_rel) = manifest["generation"]["mcp"].as_str() {
            let hash = lock_json["artifacts"]
                .as_array()
                .and_then(|artifacts| {
                    artifacts
                        .iter()
                        .find(|a| a["kind"].as_str() == Some("mcp"))
                        .and_then(|a| a["content_hash"].as_str())
                })
                .ok_or("lock is missing mcp artifact content_hash")?
                .to_owned();
            (application_root.join(mcp_rel), hash)
        } else {
            let catalog_out = work_root.join("operation-catalog.json");
            let output = ProcessCommand::new(riffdb_bin)
                .args(["application", "runtime-catalog"])
                .arg(source_path)
                .arg("--catalog-output")
                .arg(&catalog_out)
                .current_dir(application_root)
                .output()
                .map_err(|_| "riffdb dev could not build runtime operation catalog")?;
            if !output.status.success() {
                return Err("riffdb dev runtime-catalog failed");
            }
            let _ = fs::set_permissions(&catalog_out, fs::Permissions::from_mode(0o600));
            let hash = String::from_utf8_lossy(&output.stdout).trim().to_owned();
            if hash.is_empty() {
                return Err("runtime-catalog returned empty hash");
            }
            (catalog_out, hash)
        };

    let candidate_socket = work_root.join("d.sock");
    let (driver_socket, extra_socket_dir) = if candidate_socket.as_os_str().len() <= 96 {
        (candidate_socket, None)
    } else {
        let short_dir = create_short_socket_dir()
            .map_err(|_| "riffdb dev could not allocate short socket directory")?;
        let sock = short_dir.join("d.sock");
        (sock, Some(short_dir))
    };
    let driver_toml = format!(
        "[driver]\nsocket = \"{}\"\n\n[application]\nlock_file = \"{}\"\nmanifest_file = \"{}\"\noperation_catalog_file = \"{}\"\ndatabase = \"default\"\nrole = \"{role_symbol}\"\n\n[remote]\nendpoint = \"{endpoint}\"\ntls_trust_root = \"{}\"\ntls_server_name = \"127.0.0.1\"\ncredential_file = \"{}\"\npool_connections = 2\nstreams_per_connection = 64\n",
        driver_socket.display(),
        lock_path.display(),
        exact_manifest_path.display(),
        operation_catalog_file.display(),
        tls_ca_path.display(),
        profile_cred_path.display(),
    );
    let driver_toml_path = work_root.join("driver.toml");
    write_private_file(&driver_toml_path, driver_toml.as_bytes())
        .map_err(|_| "riffdb dev could not write driver.toml")?;

    let mut driver_child = ProcessCommand::new(driverd_bin)
        .arg(&driver_toml_path)
        .current_dir(work_root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|_| "riffdb dev could not spawn riffdb-driverd")?;

    let deadline = Instant::now() + Duration::from_secs(30);
    while !driver_socket.exists() && Instant::now() < deadline {
        if driver_child.try_wait().ok().flatten().is_some() {
            return Err("development application driver host exited before creating socket");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    if !driver_socket.exists() {
        let _ = driver_child.kill();
        let _ = driver_child.wait();
        if let Some(dir) = extra_socket_dir {
            let _ = fs::remove_dir_all(dir);
        }
        return Err("development application driver host did not become ready");
    }

    let remote_digest = Sha256::digest(format!("{endpoint}|127.0.0.1").as_bytes());
    let mut remote_hash = String::with_capacity(64);
    for byte in remote_digest {
        use std::fmt::Write as _;
        let _ = write!(&mut remote_hash, "{byte:02x}");
    }
    let args = vec![
        driver_socket.to_string_lossy().into_owned(),
        manifest_hash,
        catalog_hash,
        "default".to_owned(),
        role_symbol.to_owned(),
        role_hash,
        remote_hash,
        contract_lineage.to_owned(),
        contract_version.to_string(),
        bundle_hash,
    ];
    Ok(StandaloneDriverLaunch {
        child: driver_child,
        socket: driver_socket,
        extra_socket_dir,
        args,
    })
}

fn spawn_termination_signal_listener() -> Arc<AtomicU8> {
    let signal_code = Arc::new(AtomicU8::new(0));
    let signal_clone = Arc::clone(&signal_code);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let _ = std::thread::Builder::new()
        .name("riffdb-dev-signal".to_owned())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .build()
            else {
                let _ = ready_tx.send(());
                return;
            };
            runtime.block_on(async move {
                let mut sigint =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();
                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
                let _ = ready_tx.send(());
                tokio::select! {
                    _ = async {
                        if let Some(ref mut s) = sigint { s.recv().await } else { std::future::pending().await }
                    } => {
                        signal_clone.store(130, Ordering::Release);
                    }
                    _ = async {
                        if let Some(ref mut s) = sigterm { s.recv().await } else { std::future::pending().await }
                    } => {
                        signal_clone.store(143, Ordering::Release);
                    }
                }
            });
        });
    let _ = ready_rx.recv_timeout(Duration::from_secs(2));
    signal_code
}

fn collect_descendant_pids(root_pid: u32) -> Vec<u32> {
    const MAX_PIDS: usize = 256;
    #[cfg(target_os = "linux")]
    {
        let mut children_by_parent: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
        if let Ok(entries) = fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let Some(pid) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<u32>().ok())
                else {
                    continue;
                };
                let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
                    continue;
                };
                let Some(after_comm) = stat.rsplit_once(')').map(|(_, rest)| rest) else {
                    continue;
                };
                let mut fields = after_comm.split_whitespace();
                let _state = fields.next();
                if let Some(ppid) = fields.next().and_then(|value| value.parse::<u32>().ok()) {
                    children_by_parent.entry(ppid).or_default().push(pid);
                }
            }
        }
        let mut result = Vec::new();
        let mut stack = vec![root_pid];
        while let Some(parent) = stack.pop() {
            if let Some(children) = children_by_parent.get(&parent) {
                for &child_pid in children {
                    if result.len() >= MAX_PIDS {
                        break;
                    }
                    result.push(child_pid);
                    stack.push(child_pid);
                }
            }
        }
        result.reverse();
        result
    }
    #[cfg(not(target_os = "linux"))]
    {
        let mut result = Vec::new();
        let mut stack = vec![root_pid];
        while let Some(parent) = stack.pop() {
            let Ok(output) = ProcessCommand::new("pgrep")
                .args(["-P", &parent.to_string()])
                .output()
            else {
                break;
            };
            if !output.status.success() {
                continue;
            }
            for token in String::from_utf8_lossy(&output.stdout).split_whitespace() {
                if result.len() >= MAX_PIDS {
                    break;
                }
                if let Ok(child_pid) = token.parse::<u32>() {
                    result.push(child_pid);
                    stack.push(child_pid);
                }
            }
        }
        result.reverse();
        result
    }
}

fn send_signal_to_pids(signal: &str, pids: &[u32]) {
    if pids.is_empty() {
        return;
    }
    let mut cmd = ProcessCommand::new("kill");
    cmd.arg(signal);
    for pid in pids {
        cmd.arg(pid.to_string());
    }
    let _ = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

#[cfg(target_os = "linux")]
fn proc_pid_start_time(pid: u32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after_comm = stat.rsplit_once(')').map(|(_, rest)| rest)?;
    // Field 3 is state (index 0 after ')'), so field 22 (starttime) is index 19.
    after_comm.split_whitespace().nth(19)?.parse::<u64>().ok()
}

fn pid_is_alive(pid: u32, expected_start_time: Option<u64>) -> bool {
    #[cfg(target_os = "linux")]
    {
        match (proc_pid_start_time(pid), expected_start_time) {
            (Some(actual), Some(expected)) => actual == expected,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = expected_start_time;
        ProcessCommand::new("kill")
            .args(["-0", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }
}

fn record_descendant_pids(root_pid: u32, tracked: &mut BTreeMap<u32, Option<u64>>) {
    for pid in collect_descendant_pids(root_pid) {
        if tracked.len() >= 256 {
            break;
        }
        #[cfg(target_os = "linux")]
        let start = proc_pid_start_time(pid);
        #[cfg(not(target_os = "linux"))]
        let start = None;
        tracked.entry(pid).or_insert(start);
    }
}

fn terminate_process_tree(child: &mut Child) {
    let root_pid = child.id();
    let mut tracked_descendants = BTreeMap::new();
    record_descendant_pids(root_pid, &mut tracked_descendants);
    let mut initial_targets: Vec<u32> = tracked_descendants.keys().copied().collect();
    initial_targets.push(root_pid);
    send_signal_to_pids("-TERM", &initial_targets);

    let hard_deadline = Instant::now() + Duration::from_secs(2);
    let mut child_exited_at: Option<Instant> = None;
    while Instant::now() < hard_deadline {
        if child_exited_at.is_none() {
            record_descendant_pids(root_pid, &mut tracked_descendants);
            if child.try_wait().ok().flatten().is_some() {
                child_exited_at = Some(Instant::now());
            }
        }
        let any_descendant_alive = tracked_descendants
            .iter()
            .any(|(&pid, &start)| pid_is_alive(pid, start));
        if child_exited_at.is_some() && !any_descendant_alive {
            return;
        }
        if let Some(exited) = child_exited_at
            && exited.elapsed() >= Duration::from_millis(250)
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    if child_exited_at.is_none() {
        record_descendant_pids(root_pid, &mut tracked_descendants);
    }
    let mut surviving: Vec<u32> = tracked_descendants
        .iter()
        .filter(|&(&pid, &start)| pid_is_alive(pid, start))
        .map(|(&pid, _)| pid)
        .collect();
    if child_exited_at.is_none() {
        surviving.push(root_pid);
    }
    send_signal_to_pids("-KILL", &surviving);
    if child_exited_at.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn run_child_with_signal_cleanup(
    guard: &mut StandaloneDevGuard,
    cmd: &mut ProcessCommand,
    signal_code: &AtomicU8,
) -> ExitCode {
    let Ok(mut child) = cmd.spawn() else {
        return ExitCode::FAILURE;
    };
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return if status.success() {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(
                        status
                            .code()
                            .and_then(|code| u8::try_from(code).ok())
                            .unwrap_or(1),
                    )
                };
            }
            Ok(None) => {}
            Err(_) => {
                terminate_process_tree(&mut child);
                return ExitCode::FAILURE;
            }
        }
        let sig = signal_code.load(Ordering::Acquire);
        if sig != 0 {
            terminate_process_tree(&mut child);
            return ExitCode::from(sig);
        }
        if let Some(ref mut server) = guard.server_child
            && server.try_wait().ok().flatten().is_some()
        {
            eprintln!("riffdb dev: development server exited unexpectedly");
            terminate_process_tree(&mut child);
            return ExitCode::FAILURE;
        }
        if let Some(ref mut driver) = guard.driver_child
            && driver.try_wait().ok().flatten().is_some()
        {
            eprintln!("riffdb dev: development driver host exited unexpectedly");
            terminate_process_tree(&mut child);
            return ExitCode::FAILURE;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn snapshot_watch_sources(application_root: &Path) -> BTreeMap<PathBuf, [u8; 32]> {
    let mut snapshot = BTreeMap::new();
    let mut record_file = |path: PathBuf| {
        if let Ok(bytes) = fs::read(&path) {
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            snapshot.insert(path, digest);
        }
    };
    record_file(application_root.join("riffdb.application.json"));
    record_file(application_root.join(DEFAULT_PROJECT_FILE));
    let mut stack = vec![application_root.join("riffdb")];
    let mut visited = 0usize;
    while let Some(dir) = stack.pop() {
        if visited >= 256 {
            break;
        }
        visited += 1;
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file()
                && matches!(
                    path.extension().and_then(OsStr::to_str),
                    Some("riff" | "riffq" | "riffr")
                )
            {
                record_file(path);
            }
        }
    }
    snapshot
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ManifestSemanticIdentity {
    contract_bundle_hash: String,
    query_modules: Vec<(String, u64, String)>,
    reactive_modules: Vec<(String, u64, String)>,
    roles: serde_json::Value,
}

fn manifest_semantic_identity(manifest: &serde_json::Value) -> ManifestSemanticIdentity {
    let contract_bundle_hash = manifest["contract"]["bundle_hash"]
        .as_str()
        .unwrap_or("")
        .to_owned();
    let query_modules = manifest["query_modules"]
        .as_array()
        .map(|modules| {
            modules
                .iter()
                .map(|m| {
                    (
                        m["name"].as_str().unwrap_or("").to_owned(),
                        m["version"].as_u64().unwrap_or(0),
                        m["module_hash"].as_str().unwrap_or("").to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let reactive_modules = manifest["reactive_modules"]
        .as_array()
        .map(|modules| {
            modules
                .iter()
                .map(|m| {
                    (
                        m["name"].as_str().unwrap_or("").to_owned(),
                        m["version"].as_u64().unwrap_or(0),
                        m["module_hash"].as_str().unwrap_or("").to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    ManifestSemanticIdentity {
        contract_bundle_hash,
        query_modules,
        reactive_modules,
        roles: manifest["roles"].clone(),
    }
}

struct StandaloneWatchState<'a> {
    riffdbd_bin: &'a Path,
    riffdb_bin: &'a Path,
    application_root: &'a Path,
    source_path: &'a Path,
    exact_manifest_path: &'a Path,
    work_root: &'a Path,
    data_dir: &'a Path,
    backups_dir: &'a Path,
    projections_dir: &'a Path,
    cap_keys_path: &'a Path,
    idem_keys_path: &'a Path,
    bootstrap_req_path: &'a Path,
    bootstrap_cred_path: &'a Path,
    operator_cred_path: &'a Path,
    profile_cred_path: &'a Path,
    tls_ca_path: Option<&'a Path>,
    driver_runner: bool,
    bound_address: &'a str,
    endpoint: &'a str,
    role_symbol: &'a str,
    effective_tenant: &'a str,
    session_entry_name: &'a str,
    options: &'a StandaloneDevOptions<'a>,
    last_snapshot: BTreeMap<PathBuf, [u8; 32]>,
    active_semantic_identity: ManifestSemanticIdentity,
    active_contract_version: u64,
    active_contract_bundle_hash: String,
    active_query_module_version: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WatchReloadOutcome {
    Unchanged,
    Reloaded,
    Failed,
}

fn reload_watch_live_server(
    guard: &mut StandaloneDevGuard,
    state: &mut StandaloneWatchState<'_>,
) -> WatchReloadOutcome {
    let Ok(bytes) = fs::read(state.exact_manifest_path) else {
        return WatchReloadOutcome::Failed;
    };
    let Ok(manifest) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return WatchReloadOutcome::Failed;
    };
    let new_identity = manifest_semantic_identity(&manifest);
    if new_identity == state.active_semantic_identity {
        return WatchReloadOutcome::Unchanged;
    }
    let (Some(app_name), Some(c_rel), Some(c_lineage), Some(c_ver)) = (
        manifest["application"].as_str(),
        manifest["contract"]["source"].as_str(),
        manifest["contract"]["lineage"].as_str(),
        manifest["contract"]["version"].as_u64(),
    ) else {
        return WatchReloadOutcome::Failed;
    };
    let c_bundle_hash = manifest["contract"]["bundle_hash"]
        .as_str()
        .unwrap_or("")
        .to_owned();
    let manifest_mod_ver = manifest["query_modules"]
        .as_array()
        .and_then(|modules| modules.first())
        .and_then(|module| module["version"].as_u64())
        .unwrap_or(1);

    let contract_same_or_higher = (c_ver == state.active_contract_version
        && c_bundle_hash == state.active_contract_bundle_hash)
        || c_ver > state.active_contract_version;
    let can_deploy_in_place =
        contract_same_or_higher && manifest_mod_ver > state.active_query_module_version;

    if can_deploy_in_place {
        if deploy_dev_application_artifacts(
            state.riffdb_bin,
            state.application_root,
            state.work_root,
            state.endpoint,
            state.operator_cred_path,
            state.tls_ca_path,
            &manifest,
            app_name,
            c_rel,
            c_lineage,
            c_ver,
            state.active_contract_version,
            None,
        )
        .is_none()
        {
            return WatchReloadOutcome::Failed;
        }
        // Per ADR-0429, rotating a capability requires an identical grant; a
        // new query module version changes the compiled role grant, so bind a
        // fresh credential for the new grant without `--rotates`.
        let next_cred = state.work_root.join("profile.credential.next");
        if !bind_dev_role_credential(
            state.riffdb_bin,
            state.application_root,
            state.exact_manifest_path,
            state.endpoint,
            state.operator_cred_path,
            &next_cred,
            state.tls_ca_path,
            app_name,
            state.role_symbol,
            state.effective_tenant,
        ) {
            let _ = fs::remove_file(&next_cred);
            return WatchReloadOutcome::Failed;
        }
        if fs::rename(&next_cred, state.profile_cred_path).is_err() {
            let _ = fs::remove_file(&next_cred);
            return WatchReloadOutcome::Failed;
        }
        let _ = refresh_dev_session_files(
            state.application_root,
            state.profile_cred_path,
            state.endpoint,
            c_lineage,
            c_ver,
            state.role_symbol,
            state.effective_tenant,
            state.session_entry_name,
        );
        eprintln!(
            "riffdb dev --watch: deployed query module v{manifest_mod_ver} in place (live data preserved); \
             issued a new role credential for the updated grant (per ADR-0429, prior idempotency keys belong to the prior capability lineage)"
        );
        state.active_semantic_identity = new_identity;
        state.active_contract_version = c_ver;
        state.active_contract_bundle_hash = c_bundle_hash;
        state.active_query_module_version = manifest_mod_ver;
        return WatchReloadOutcome::Reloaded;
    }

    // Same-version edit: restart the ephemeral dev server on the exact same
    // loopback port with a fresh store so the live server's deployed module
    // hash matches the regenerated SDK bindings identically.
    eprintln!(
        "riffdb dev --watch: schema or query changed at the same version; \
         resetting ephemeral database and replaying configured seeds \
         (non-seeded dev writes are cleared; bump query_modules[].version in riffdb.application.json to keep dev data in place)"
    );
    if let Some(mut old_server) = guard.server_child.take() {
        let pid = old_server.id();
        send_signal_to_pids("-TERM", &[pid]);
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut exited = false;
        while Instant::now() < deadline {
            if old_server.try_wait().ok().flatten().is_some() {
                exited = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        if !exited {
            let _ = old_server.kill();
            let _ = old_server.wait();
        }
    }
    let _ = fs::remove_dir_all(state.data_dir);
    let _ = fs::remove_dir_all(state.projections_dir);
    let _ = fs::remove_dir_all(state.backups_dir);
    if fs::create_dir_all(state.data_dir).is_err()
        || fs::create_dir_all(state.projections_dir).is_err()
        || fs::create_dir_all(state.backups_dir).is_err()
    {
        return WatchReloadOutcome::Failed;
    }
    if let Ok(entries) = fs::read_dir(state.work_root) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name
                .to_str()
                .is_some_and(|n| n.starts_with("seed-") && n.ends_with(".checkpoint.json"))
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    let _ = fs::remove_file(state.bootstrap_cred_path);
    let _ = fs::remove_file(state.operator_cred_path);

    let Ok((new_server, _)) = spawn_standalone_dev_server(
        state.riffdbd_bin,
        state.work_root,
        state.data_dir,
        state.backups_dir,
        state.projections_dir,
        state.cap_keys_path,
        state.idem_keys_path,
        state.driver_runner,
        Some(state.bound_address),
    ) else {
        return WatchReloadOutcome::Failed;
    };
    guard.server_child = Some(new_server);

    if !run_cli_json_step(
        state.riffdb_bin,
        state.application_root,
        &[
            OsStr::new("--endpoint"),
            OsStr::new(state.endpoint),
            OsStr::new("--output"),
            OsStr::new("json"),
            OsStr::new("capability"),
            OsStr::new("bootstrap"),
            OsStr::new("--request"),
            state.bootstrap_req_path.as_os_str(),
            OsStr::new("--generate"),
            state.bootstrap_cred_path.as_os_str(),
            OsStr::new("--bearer-output"),
            state.operator_cred_path.as_os_str(),
        ],
        state.tls_ca_path,
    ) {
        return WatchReloadOutcome::Failed;
    }
    if deploy_dev_application_artifacts(
        state.riffdb_bin,
        state.application_root,
        state.work_root,
        state.endpoint,
        state.operator_cred_path,
        state.tls_ca_path,
        &manifest,
        app_name,
        c_rel,
        c_lineage,
        c_ver,
        0,
        None,
    )
    .is_none()
    {
        return WatchReloadOutcome::Failed;
    }
    let next_cred = state.work_root.join("profile.credential.next");
    if !bind_dev_role_credential(
        state.riffdb_bin,
        state.application_root,
        state.exact_manifest_path,
        state.endpoint,
        state.operator_cred_path,
        &next_cred,
        state.tls_ca_path,
        app_name,
        state.role_symbol,
        state.effective_tenant,
    ) {
        let _ = fs::remove_file(&next_cred);
        return WatchReloadOutcome::Failed;
    }
    if fs::rename(&next_cred, state.profile_cred_path).is_err() {
        let _ = fs::remove_file(&next_cred);
        return WatchReloadOutcome::Failed;
    }
    if !apply_dev_seeds(
        state.riffdb_bin,
        state.application_root,
        state.source_path,
        state.endpoint,
        state.profile_cred_path,
        state.tls_ca_path,
        state.work_root,
        &manifest,
        state.options,
        false,
    ) {
        return WatchReloadOutcome::Failed;
    }
    let _ = refresh_dev_session_files(
        state.application_root,
        state.profile_cred_path,
        state.endpoint,
        c_lineage,
        c_ver,
        state.role_symbol,
        state.effective_tenant,
        state.session_entry_name,
    );
    state.active_semantic_identity = new_identity;
    state.active_contract_version = c_ver;
    state.active_contract_bundle_hash = c_bundle_hash;
    state.active_query_module_version = manifest_mod_ver;
    WatchReloadOutcome::Reloaded
}

fn wait_for_dev_shutdown(
    guard: &mut StandaloneDevGuard,
    state: &mut StandaloneWatchState<'_>,
    signal_code: &AtomicU8,
) -> ExitCode {
    loop {
        if signal_code.load(Ordering::Acquire) != 0 {
            return ExitCode::SUCCESS;
        }
        if let Some(ref mut child) = guard.server_child
            && child.try_wait().ok().flatten().is_some()
        {
            if signal_code.load(Ordering::Acquire) != 0 {
                return ExitCode::SUCCESS;
            }
            eprintln!("riffdb dev: development server exited unexpectedly");
            return ExitCode::FAILURE;
        }
        if let Some(ref mut driver) = guard.driver_child
            && driver.try_wait().ok().flatten().is_some()
        {
            if signal_code.load(Ordering::Acquire) != 0 {
                return ExitCode::SUCCESS;
            }
            eprintln!("riffdb dev: development driver host exited unexpectedly");
            return ExitCode::FAILURE;
        }
        std::thread::sleep(Duration::from_millis(200));
        if state.options.watch && signal_code.load(Ordering::Acquire) == 0 {
            let current = snapshot_watch_sources(state.application_root);
            if current != state.last_snapshot {
                state.last_snapshot = current;
                match lock_and_generate_for_dev(
                    state.application_root,
                    state.source_path,
                    state.options,
                ) {
                    Ok(()) => {
                        // Refresh snapshot after lock/sync so `--sync-manifest`
                        // edits to riffdb.application.json do not trigger a
                        // second redundant reload on the next poll tick.
                        state.last_snapshot = snapshot_watch_sources(state.application_root);
                        match reload_watch_live_server(guard, state) {
                            WatchReloadOutcome::Reloaded => {
                                let _ = writeln!(io::stdout(), "riffdb-dev-watch-v1\tregenerated");
                                let _ = io::stdout().flush();
                            }
                            WatchReloadOutcome::Unchanged => {}
                            WatchReloadOutcome::Failed => {
                                eprintln!(
                                    "riffdb dev --watch: live deployment failed; waiting for next save"
                                );
                            }
                        }
                    }
                    Err(message) => {
                        eprintln!("riffdb dev --watch: {message}");
                    }
                }
            }
        }
    }
}

fn lock_and_generate_for_dev(
    application_root: &Path,
    source_path: &Path,
    options: &StandaloneDevOptions<'_>,
) -> Result<(), &'static str> {
    let project_toml = application_root.join(DEFAULT_PROJECT_FILE);
    if project_toml.is_file() {
        let project = load(&project_toml).map_err(|_| "riffdb.toml is invalid")?;
        if options.sync_manifest || options.sync_role.is_some() {
            crate::scaffold::sync_application_manifest(project.schema(), options.sync_role)
                .map_err(|_| "application manifest sync failed")?;
        }
        let selected = project
            .generators()
            .iter()
            .map(|target| target.surface().artifact_kind())
            .collect::<Vec<_>>();
        crate::scaffold::generate_project_application_offline(project.schema(), &selected)
            .map(|_| ())
            .map_err(|_| "offline project generation failed")
    } else {
        if options.sync_manifest || options.sync_role.is_some() {
            crate::scaffold::sync_application_manifest(source_path, options.sync_role)
                .map_err(|_| "application manifest sync failed")?;
        }
        crate::scaffold::write_application_lock_for_check(source_path, None)
            .map_err(|_| "application lock compilation failed")?;
        crate::scaffold::generate_application(source_path, true, None)
            .map_err(|_| "application binding generation failed")
    }
}

fn absolutize_executable_path(application_root: &Path, candidate: &Path) -> PathBuf {
    if candidate.is_absolute() {
        return fs::canonicalize(candidate).unwrap_or_else(|_| candidate.to_path_buf());
    }
    if candidate.is_file() {
        if let Ok(canonical) = fs::canonicalize(candidate) {
            return canonical;
        }
        if let Ok(cwd) = std::env::current_dir() {
            return cwd.join(candidate);
        }
    }
    let rooted = application_root.join(candidate);
    if rooted.is_file() {
        if let Ok(canonical) = fs::canonicalize(&rooted) {
            return canonical;
        }
        if let Ok(cwd) = std::env::current_dir() {
            return if rooted.is_absolute() {
                rooted
            } else {
                cwd.join(rooted)
            };
        }
        return rooted;
    }
    if let Ok(cwd) = std::env::current_dir() {
        return cwd.join(candidate);
    }
    candidate.to_path_buf()
}

fn resolve_standalone_binary(
    application_root: &Path,
    env_var: &str,
    binary_name: &str,
    current_executable: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(configured) = std::env::var_os(env_var) {
        let candidate = PathBuf::from(configured);
        if candidate.is_file()
            || (!candidate.is_absolute() && application_root.join(&candidate).is_file())
        {
            return Some(absolutize_executable_path(application_root, &candidate));
        }
    }
    if let Some(exe) = current_executable {
        if exe.file_name() == Some(OsStr::new(binary_name)) && exe.is_file() {
            return Some(absolutize_executable_path(application_root, exe));
        }
        if let Some(dir) = exe.parent() {
            let sibling = dir.join(binary_name);
            if sibling.is_file() {
                return Some(absolutize_executable_path(application_root, &sibling));
            }
            if let Some(parent_dir) = dir.parent() {
                let parent_sibling = parent_dir.join(binary_name);
                if parent_sibling.is_file() {
                    return Some(absolutize_executable_path(
                        application_root,
                        &parent_sibling,
                    ));
                }
            }
        }
    }
    let path_var = std::env::var_os("PATH")?;
    std::env::split_paths(&path_var)
        .map(|dir| dir.join(binary_name))
        .find(|candidate| candidate.is_file())
        .map(|candidate| absolutize_executable_path(application_root, &candidate))
}

fn create_short_socket_dir() -> io::Result<PathBuf> {
    let base = Path::new("/tmp");
    for _ in 0..16 {
        let suffix = random_hex_32()?;
        let candidate = base.join(format!("rd-{}", &suffix[..8]));
        match DirBuilder::new().mode(0o700).create(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "unable to allocate short riffdb socket directory",
    ))
}

fn create_standalone_work_dir() -> io::Result<PathBuf> {
    let base = std::env::temp_dir();
    for _ in 0..16 {
        let suffix = random_hex_32()?;
        let candidate = base.join(format!("riffdb-dev-{}", &suffix[..16]));
        match DirBuilder::new().mode(0o700).create(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "unable to allocate unique riffdb-dev directory",
    ))
}

fn random_hex_32() -> io::Result<String> {
    let mut file = fs::File::open("/dev/urandom")?;
    let mut bytes = [0u8; 32];
    file.read_exact(&mut bytes)?;
    let mut out = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    Ok(out)
}

fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn run_cli_json_step_output(
    riffdb_bin: &Path,
    cwd: &Path,
    args: &[&OsStr],
    tls_ca_path: Option<&Path>,
) -> Option<serde_json::Value> {
    let mut cmd = ProcessCommand::new(riffdb_bin);
    if let Some(ca) = tls_ca_path {
        cmd.arg("--tls-trust-root").arg(ca);
    }
    let output = cmd.args(args).current_dir(cwd).output().ok()?;
    if !output.status.success() {
        let _ = io::stderr().write_all(&output.stdout);
        let _ = io::stderr().write_all(&output.stderr);
        return None;
    }
    let json = serde_json::from_slice::<serde_json::Value>(&output.stdout).ok()?;
    (json["ok"].as_bool() == Some(true)).then_some(json)
}

fn run_cli_json_step(
    riffdb_bin: &Path,
    cwd: &Path,
    args: &[&OsStr],
    tls_ca_path: Option<&Path>,
) -> bool {
    run_cli_json_step_output(riffdb_bin, cwd, args, tls_ca_path).is_some()
}

#[allow(clippy::too_many_arguments)]
fn run_standalone_seed_dir(
    riffdb_bin: &Path,
    application_root: &Path,
    source_path: &Path,
    endpoint: &str,
    profile_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    work_root: &Path,
    seed_dir: &Path,
    seed_concurrency: &str,
) -> bool {
    let Ok(entries) = fs::read_dir(seed_dir) else {
        eprintln!("seed directory is unavailable");
        return false;
    };
    let mut files = entries
        .filter_map(|entry| entry.ok().map(|item| item.path()))
        .filter(|path| path.is_file() && path.extension() == Some(OsStr::new("jsonl")))
        .collect::<Vec<_>>();
    files.sort();
    if files.is_empty() {
        eprintln!("seed directory contains no JSONL command batches");
        return false;
    }
    for (idx, file) in files.iter().enumerate() {
        if !run_standalone_seed_file(
            riffdb_bin,
            application_root,
            source_path,
            endpoint,
            profile_cred_path,
            tls_ca_path,
            work_root,
            file,
            &format!("external-{}", idx + 1),
            seed_concurrency,
        ) {
            return false;
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn run_standalone_seed_file(
    riffdb_bin: &Path,
    application_root: &Path,
    source_path: &Path,
    endpoint: &str,
    profile_cred_path: &Path,
    tls_ca_path: Option<&Path>,
    work_root: &Path,
    seed_file: &Path,
    namespace: &str,
    seed_concurrency: &str,
) -> bool {
    if !seed_file.is_file() {
        eprintln!("seed input is unavailable: {}", seed_file.display());
        return false;
    }
    let Some(stem) = seed_file.file_stem().and_then(OsStr::to_str) else {
        eprintln!("seed input must be named NN-CommandName.jsonl");
        return false;
    };
    let command_name = stem.split_once('-').map_or(stem, |(_, cmd)| cmd);
    if command_name.is_empty() {
        eprintln!("seed input must be named NN-CommandName.jsonl");
        return false;
    }
    let checkpoint = work_root.join(format!("seed-{namespace}.checkpoint.json"));
    run_cli_json_step(
        riffdb_bin,
        application_root,
        &[
            OsStr::new("--endpoint"),
            OsStr::new(endpoint),
            OsStr::new("--output"),
            OsStr::new("json"),
            OsStr::new("--credential-file"),
            profile_cred_path.as_os_str(),
            OsStr::new("command"),
            OsStr::new("batch"),
            OsStr::new(command_name),
            seed_file.as_os_str(),
            OsStr::new("--application"),
            source_path.as_os_str(),
            OsStr::new("--concurrency"),
            OsStr::new(seed_concurrency),
            OsStr::new("--checkpoint"),
            checkpoint.as_os_str(),
        ],
        tls_ca_path,
    )
}

fn render_dev_session_bytes(
    endpoint: &str,
    contract_lineage: &str,
    contract_version: u64,
    role_symbol: &str,
    effective_tenant: &str,
) -> io::Result<Vec<u8>> {
    let mut session = serde_json::json!({
        "schema": "riffdb.dev-session/v1",
        "endpoint": endpoint,
        "database": "default",
        "credential_file": ".riffdb/dev/profile.credential",
        "contract_lineage": contract_lineage,
        "contract_version": contract_version,
        "role": role_symbol,
    });
    if !effective_tenant.is_empty()
        && let Some(obj) = session.as_object_mut()
    {
        obj.insert(
            "tenant".to_owned(),
            serde_json::Value::String(effective_tenant.to_owned()),
        );
    }
    serde_json::to_vec_pretty(&session).map_err(io::Error::other)
}

#[allow(clippy::too_many_arguments)]
fn publish_dev_session_files(
    application_root: &Path,
    profile_cred_path: &Path,
    endpoint: &str,
    contract_lineage: &str,
    contract_version: u64,
    role_symbol: &str,
    effective_tenant: &str,
    session_entry_name: &str,
) -> io::Result<()> {
    let dot_riffdb = application_root.join(".riffdb");
    let dev_dir = dot_riffdb.join("dev");
    let sessions_dir = dev_dir.join("sessions");
    for dir in [&dot_riffdb, &dev_dir, &sessions_dir] {
        if fs::symlink_metadata(dir)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                ".riffdb/dev cannot be a symlink",
            ));
        }
    }
    fs::create_dir_all(&sessions_dir)?;
    fs::set_permissions(&dot_riffdb, fs::Permissions::from_mode(0o700))?;
    fs::set_permissions(&dev_dir, fs::Permissions::from_mode(0o700))?;
    fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o700))?;
    let cred_bytes = fs::read(profile_cred_path)?;
    let session_bytes = render_dev_session_bytes(
        endpoint,
        contract_lineage,
        contract_version,
        role_symbol,
        effective_tenant,
    )?;
    let deployed_bytes = render_dev_deployed_snapshot_bytes(application_root, role_symbol);
    write_private_file(
        &sessions_dir.join(format!("{session_entry_name}.credential")),
        &cred_bytes,
    )?;
    write_private_file(
        &sessions_dir.join(format!("{session_entry_name}.json")),
        &session_bytes,
    )?;
    if let Some(ref deployed_bytes) = deployed_bytes {
        let _ = write_private_file(
            &sessions_dir.join(format!("{session_entry_name}.deployed.json")),
            deployed_bytes,
        );
    }
    write_private_file(&dev_dir.join("profile.credential"), &cred_bytes)?;
    if let Some(ref deployed_bytes) = deployed_bytes {
        let _ = write_private_file(&dev_dir.join("deployed.json"), deployed_bytes);
    }
    write_private_file(&dev_dir.join("session.json"), &session_bytes)
}

#[allow(clippy::too_many_arguments)]
fn refresh_dev_session_files(
    application_root: &Path,
    profile_cred_path: &Path,
    endpoint: &str,
    contract_lineage: &str,
    contract_version: u64,
    role_symbol: &str,
    effective_tenant: &str,
    session_entry_name: &str,
) -> io::Result<()> {
    let dev_dir = application_root.join(".riffdb/dev");
    let sessions_dir = dev_dir.join("sessions");
    let cred_bytes = fs::read(profile_cred_path)?;
    let session_bytes = render_dev_session_bytes(
        endpoint,
        contract_lineage,
        contract_version,
        role_symbol,
        effective_tenant,
    )?;
    let deployed_bytes = render_dev_deployed_snapshot_bytes(application_root, role_symbol);
    if sessions_dir.is_dir() {
        let _ = write_private_file(
            &sessions_dir.join(format!("{session_entry_name}.credential")),
            &cred_bytes,
        );
        let _ = write_private_file(
            &sessions_dir.join(format!("{session_entry_name}.json")),
            &session_bytes,
        );
        if let Some(ref deployed_bytes) = deployed_bytes {
            let _ = write_private_file(
                &sessions_dir.join(format!("{session_entry_name}.deployed.json")),
                deployed_bytes,
            );
        }
    }
    let session_path = dev_dir.join("session.json");
    let owns_session = fs::read(&session_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .is_some_and(|json| json["endpoint"].as_str() == Some(endpoint));
    if owns_session {
        write_private_file(&dev_dir.join("profile.credential"), &cred_bytes)?;
        if let Some(ref deployed_bytes) = deployed_bytes {
            let _ = write_private_file(&dev_dir.join("deployed.json"), deployed_bytes);
        }
        write_private_file(&session_path, &session_bytes)?;
    }
    Ok(())
}

fn cleanup_dev_session_files(
    application_root: &Path,
    published_endpoint: Option<&str>,
    session_entry_name: &str,
) {
    let dot_riffdb = application_root.join(".riffdb");
    let dev_dir = dot_riffdb.join("dev");
    let sessions_dir = dev_dir.join("sessions");
    let dot_safe = fs::symlink_metadata(&dot_riffdb)
        .map(|m| !m.file_type().is_symlink())
        .unwrap_or(false);
    let dev_safe = fs::symlink_metadata(&dev_dir)
        .map(|m| !m.file_type().is_symlink())
        .unwrap_or(false);
    if !dot_safe || !dev_safe {
        return;
    }
    let sessions_safe = fs::symlink_metadata(&sessions_dir)
        .map(|m| !m.file_type().is_symlink() && m.is_dir())
        .unwrap_or(false);
    if sessions_safe {
        let _ = fs::remove_file(sessions_dir.join(format!("{session_entry_name}.json")));
        let _ = fs::remove_file(sessions_dir.join(format!("{session_entry_name}.credential")));
        let _ = fs::remove_file(sessions_dir.join(format!("{session_entry_name}.deployed.json")));
    }
    let Some(expected_endpoint) = published_endpoint else {
        return;
    };
    let session_path = dev_dir.join("session.json");
    let owns_session = fs::read(&session_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .is_some_and(|json| json["endpoint"].as_str() == Some(expected_endpoint));
    if !owns_session {
        return;
    }

    // Look for a surviving live sibling session to promote so closing the newer
    // session never strands an older running `riffdb dev` session.
    let mut replacement: Option<(std::time::SystemTime, PathBuf, PathBuf, PathBuf)> = None;
    if sessions_safe && let Ok(entries) = fs::read_dir(&sessions_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(OsStr::to_str) else {
                continue;
            };
            if name.ends_with(".deployed.json") {
                continue;
            }
            let Some(stem) = name.strip_suffix(".json") else {
                continue;
            };
            let cred_path = sessions_dir.join(format!("{stem}.credential"));
            let deployed_path = sessions_dir.join(format!("{stem}.deployed.json"));
            let sibling_pid = stem
                .split_once('-')
                .and_then(|(pid_str, _)| pid_str.parse::<u32>().ok());
            let alive = sibling_pid.is_some_and(|pid| pid_is_alive(pid, None));
            if !alive || !cred_path.is_file() {
                let _ = fs::remove_file(&path);
                let _ = fs::remove_file(&cred_path);
                let _ = fs::remove_file(&deployed_path);
                continue;
            }
            let modified = fs::metadata(&path)
                .and_then(|m| m.modified())
                .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            if replacement
                .as_ref()
                .is_none_or(|(best_time, _, _, _)| modified >= *best_time)
            {
                replacement = Some((modified, path, cred_path, deployed_path));
            }
        }
    }

    if let Some((_, rep_session, rep_cred, rep_deployed)) = replacement
        && let (Ok(session_bytes), Ok(cred_bytes)) = (fs::read(&rep_session), fs::read(&rep_cred))
        && write_private_file(&dev_dir.join("profile.credential"), &cred_bytes).is_ok()
        && write_private_file(&session_path, &session_bytes).is_ok()
    {
        if let Ok(deployed_bytes) = fs::read(&rep_deployed) {
            let _ = write_private_file(&dev_dir.join("deployed.json"), &deployed_bytes);
        } else {
            let _ = fs::remove_file(dev_dir.join("deployed.json"));
        }
        return;
    }
    let _ = fs::remove_file(&session_path);
    let _ = fs::remove_file(dev_dir.join("profile.credential"));
    let _ = fs::remove_file(dev_dir.join("deployed.json"));
    if sessions_safe {
        let _ = fs::remove_dir(&sessions_dir);
    }
}

fn probe_endpoint_reachability(endpoint: &str) -> (bool, Option<u128>) {
    let stripped = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint);
    let authority = stripped.split('/').next().unwrap_or(stripped);
    let started = Instant::now();
    match std::net::TcpStream::connect_timeout(
        &match authority.parse() {
            Ok(addr) => addr,
            Err(_) => {
                use std::net::ToSocketAddrs as _;
                let Ok(mut addrs) = authority.to_socket_addrs() else {
                    return (false, None);
                };
                let Some(addr) = addrs.next() else {
                    return (false, None);
                };
                addr
            }
        },
        Duration::from_millis(750),
    ) {
        Ok(_) => (true, Some(started.elapsed().as_millis())),
        Err(_) => (false, None),
    }
}

fn count_active_dev_sessions(application_root: &Path) -> usize {
    let sessions_dir = application_root.join(".riffdb/dev/sessions");
    let Ok(entries) = fs::read_dir(&sessions_dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| {
            entry
                .path()
                .file_name()
                .and_then(OsStr::to_str)
                .is_some_and(|name| name.ends_with(".json") && !name.ends_with(".deployed.json"))
        })
        .count()
}

fn value_type_placeholder(ty: &riffdb_contract_ir::ValueType) -> &'static str {
    use riffdb_contract_ir::ValueTypeTag;
    match ty.tag() {
        ValueTypeTag::Bool => "true",
        ValueTypeTag::I64 | ValueTypeTag::U64 => "0",
        ValueTypeTag::Decimal => "\"0.00\"",
        ValueTypeTag::Money => "{\"$money\":{\"currency\":\"USD\",\"amount\":\"0.00\"}}",
        ValueTypeTag::String => "\"<string>\"",
        ValueTypeTag::Bytes => "\"<base64>\"",
        ValueTypeTag::Timestamp => "\"2026-01-01T00:00:00Z\"",
        ValueTypeTag::Date => "\"2026-01-01\"",
        ValueTypeTag::Uuid => "\"<uuid>\"",
        ValueTypeTag::Enum => "\"<variant>\"",
        ValueTypeTag::Optional => "null",
        ValueTypeTag::List => "[]",
        ValueTypeTag::Record => "{}",
        ValueTypeTag::Vector => "[0.0]",
        ValueTypeTag::Patch => "{\"op\":\"keep\"}",
    }
}

fn query_param_type_placeholder(ty: &riffdb_riffql_syntax::TypeReference) -> String {
    match ty {
        riffdb_riffql_syntax::TypeReference::Optional(inner) => {
            query_param_type_placeholder(&inner.value)
        }
        riffdb_riffql_syntax::TypeReference::Named(path) => {
            let last = path
                .0
                .last()
                .map(|seg| seg.value.as_str())
                .unwrap_or("value");
            format!("<{last}>")
        }
        _ => "<value>".to_owned(),
    }
}

fn build_quick_command_examples(
    application_root: &Path,
    bundle: Option<&riffdb_contract_ir::ContractBundle>,
    first_query: Option<&str>,
    first_cmd: Option<&str>,
) -> Vec<String> {
    let mut examples = Vec::new();
    if let Some(query_name) = first_query {
        let mut param_flags = Vec::new();
        if let Ok(app_bytes) = fs::read(application_root.join("riffdb.application.json"))
            && let Ok(app_json) = serde_json::from_slice::<serde_json::Value>(&app_bytes)
            && let Some(modules) = app_json["query_modules"].as_array()
            && let Some(source_rel) = modules
                .iter()
                .filter_map(|m| m["queries"].as_array())
                .flatten()
                .find(|q| q["name"].as_str() == Some(query_name))
                .and_then(|q| q["source"].as_str())
            && let Ok(query_src) = fs::read_to_string(application_root.join(source_rel))
            && let Ok(parsed) = riffdb_riffql_syntax::parse_query(&query_src)
        {
            for param in &parsed.parameters {
                let is_optional = matches!(
                    param.ty.value,
                    riffdb_riffql_syntax::TypeReference::Optional(_)
                );
                if !is_optional && param.default.is_none() {
                    param_flags.push(format!(
                        "--param {}={}",
                        param.name.value.as_str(),
                        query_param_type_placeholder(&param.ty.value)
                    ));
                }
            }
        }
        if param_flags.is_empty() {
            examples.push(format!("riffdb query run-named {query_name}"));
        } else {
            examples.push(format!(
                "riffdb query run-named {query_name} {}",
                param_flags.join(" ")
            ));
        }
    }
    if let Some(cmd_name) = first_cmd {
        let input_template = bundle
            .and_then(|b| b.commands().iter().find(|c| c.name() == cmd_name))
            .map(|cmd| {
                let fields = cmd
                    .input()
                    .record()
                    .fields()
                    .iter()
                    .map(|f| {
                        format!(
                            "\"{}\":{}",
                            f.name(),
                            value_type_placeholder(f.value_type())
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{{{fields}}}")
            })
            .unwrap_or_else(|| "{...}".to_owned());
        examples.push(format!(
            "riffdb command run {cmd_name} --input '{input_template}'"
        ));
    }
    examples.push("riffdb check --locked".to_owned());
    examples
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct DevModuleSummary {
    name: String,
    version: u64,
    module_hash: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct DevSurfaceSnapshot {
    contract_bundle_hash: String,
    query_modules: Vec<DevModuleSummary>,
    reactive_modules: Vec<DevModuleSummary>,
    commands: Vec<String>,
    queries: Vec<String>,
    watch_queries: Vec<String>,
    event_streams: Vec<String>,
    agent_subscriptions: Vec<String>,
    entities: Vec<String>,
    vector_fields: Vec<String>,
    text_indexes: Vec<String>,
    #[serde(default)]
    quick_commands: Vec<String>,
}

fn resolve_text_index_name(
    bundle: &riffdb_contract_ir::ContractBundle,
    spec: &riffdb_contract_ir::TextIndexSpecV1,
) -> String {
    bundle
        .ledger()
        .allocations()
        .iter()
        .flat_map(|allocation| allocation.entries())
        .find(|entry| {
            entry.state() == riffdb_contract_ir::LineageEntryState::Active
                && entry.id() == spec.index().get()
                && entry.identity().namespace().tag()
                    == riffdb_contract_ir::StableIdNamespaceTag::Index
                && entry.identity().namespace().owner_ids() == [spec.entity().get()]
        })
        .map(|entry| entry.identity().name().to_owned())
        .unwrap_or_else(|| format!("text_index#{}", spec.index().get()))
}

fn capture_workspace_surface(application_root: &Path, role: &str) -> DevSurfaceSnapshot {
    let exact_manifest = fs::read(application_root.join("generated/riffdb.application.exact.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let contract_bundle_hash = exact_manifest
        .as_ref()
        .and_then(|m| m["contract"]["bundle_hash"].as_str())
        .unwrap_or("")
        .to_owned();
    let parse_modules = |key: &str| -> Vec<DevModuleSummary> {
        exact_manifest
            .as_ref()
            .and_then(|m| m[key].as_array())
            .map(|arr| {
                arr.iter()
                    .map(|m| DevModuleSummary {
                        name: m["name"].as_str().unwrap_or("?").to_owned(),
                        version: m["version"].as_u64().unwrap_or(0),
                        module_hash: m["module_hash"].as_str().unwrap_or("").to_owned(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    let query_modules = parse_modules("query_modules");
    let reactive_modules = parse_modules("reactive_modules");

    let mut commands = Vec::<String>::new();
    let mut queries = Vec::<String>::new();
    let mut watch_queries = Vec::<String>::new();
    let mut event_streams = Vec::<String>::new();
    let mut agent_subscriptions = Vec::<String>::new();
    if let Some(active_role) = exact_manifest
        .as_ref()
        .and_then(|m| m["roles"].as_array())
        .and_then(|roles| {
            roles
                .iter()
                .find(|entry| entry["name"].as_str() == Some(role))
        })
    {
        for (field, target) in [
            ("commands", &mut commands),
            ("queries", &mut queries),
            ("watch_queries", &mut watch_queries),
            ("event_streams", &mut event_streams),
            ("agent_subscriptions", &mut agent_subscriptions),
        ] {
            if let Some(items) = active_role[field].as_array() {
                target.extend(items.iter().filter_map(|v| v.as_str().map(str::to_owned)));
            }
        }
    }

    let mut entities = Vec::<String>::new();
    let mut vector_fields = Vec::<String>::new();
    let mut text_indexes = Vec::<String>::new();
    let decoded_bundle = fs::read(application_root.join("generated/riffdb.contract.bundle"))
        .ok()
        .and_then(|bytes| riffdb_contract_ir::ContractBundle::decode(&bytes).ok());
    if let Some(bundle) = decoded_bundle.as_ref() {
        for entity in bundle.schema().entities() {
            entities.push(entity.name().to_owned());
        }
        for spec in bundle.schema().vector_production_specs() {
            if let Some(entity) = bundle.schema().entity(spec.entity())
                && let Some(field) = entity.record().field(spec.field())
            {
                vector_fields.push(format!(
                    "{}.{} (model={} version={})",
                    entity.name(),
                    field.name(),
                    spec.metadata().model_identity(),
                    spec.metadata().model_version()
                ));
            }
        }
        for spec in bundle.schema().text_index_specs() {
            if let Some(entity) = bundle.schema().entity(spec.entity()) {
                let label = resolve_text_index_name(bundle, spec);
                text_indexes.push(format!("{}.{}", entity.name(), label));
            }
        }
    }

    let quick_commands = build_quick_command_examples(
        application_root,
        decoded_bundle.as_ref(),
        queries.first().map(String::as_str),
        commands.first().map(String::as_str),
    );

    DevSurfaceSnapshot {
        contract_bundle_hash,
        query_modules,
        reactive_modules,
        commands,
        queries,
        watch_queries,
        event_streams,
        agent_subscriptions,
        entities,
        vector_fields,
        text_indexes,
        quick_commands,
    }
}

fn render_dev_deployed_snapshot_bytes(application_root: &Path, role: &str) -> Option<Vec<u8>> {
    let snapshot = capture_workspace_surface(application_root, role);
    serde_json::to_vec_pretty(&snapshot).ok()
}

#[derive(Debug, serde::Serialize)]
struct PendingLocalChanges {
    in_sync: bool,
    contract_changed: bool,
    changed_query_modules: Vec<String>,
    added_queries: Vec<String>,
    removed_queries: Vec<String>,
    added_commands: Vec<String>,
    removed_commands: Vec<String>,
}

fn diff_deployed_vs_local(
    deployed: &DevSurfaceSnapshot,
    local: &DevSurfaceSnapshot,
) -> PendingLocalChanges {
    let contract_changed = !local.contract_bundle_hash.is_empty()
        && local.contract_bundle_hash != deployed.contract_bundle_hash;
    let deployed_q: std::collections::BTreeSet<&str> =
        deployed.queries.iter().map(String::as_str).collect();
    let local_q: std::collections::BTreeSet<&str> =
        local.queries.iter().map(String::as_str).collect();
    let added_queries = local_q
        .difference(&deployed_q)
        .map(|s| (*s).to_owned())
        .collect::<Vec<_>>();
    let removed_queries = deployed_q
        .difference(&local_q)
        .map(|s| (*s).to_owned())
        .collect::<Vec<_>>();

    let deployed_c: std::collections::BTreeSet<&str> =
        deployed.commands.iter().map(String::as_str).collect();
    let local_c: std::collections::BTreeSet<&str> =
        local.commands.iter().map(String::as_str).collect();
    let added_commands = local_c
        .difference(&deployed_c)
        .map(|s| (*s).to_owned())
        .collect::<Vec<_>>();
    let removed_commands = deployed_c
        .difference(&local_c)
        .map(|s| (*s).to_owned())
        .collect::<Vec<_>>();

    let deployed_mods: std::collections::BTreeMap<&str, (u64, &str)> = deployed
        .query_modules
        .iter()
        .map(|m| (m.name.as_str(), (m.version, m.module_hash.as_str())))
        .collect();
    let local_mods: std::collections::BTreeMap<&str, (u64, &str)> = local
        .query_modules
        .iter()
        .map(|m| (m.name.as_str(), (m.version, m.module_hash.as_str())))
        .collect();
    let mut changed_query_modules = Vec::new();
    for (name, local_sig) in &local_mods {
        if deployed_mods.get(name) != Some(local_sig) {
            changed_query_modules.push((*name).to_owned());
        }
    }
    for name in deployed_mods.keys() {
        if !local_mods.contains_key(name) {
            changed_query_modules.push((*name).to_owned());
        }
    }

    let in_sync = !contract_changed
        && changed_query_modules.is_empty()
        && added_queries.is_empty()
        && removed_queries.is_empty()
        && added_commands.is_empty()
        && removed_commands.is_empty();
    PendingLocalChanges {
        in_sync,
        contract_changed,
        changed_query_modules,
        added_queries,
        removed_queries,
        added_commands,
        removed_commands,
    }
}

/// Inspects the running local `riffdb dev` session (`.riffdb/dev/session.json`)
/// plus its deployed surface snapshot without misrepresenting undeployed local
/// workspace edits as live.
pub(crate) fn run_dev_inspection(
    application_root: &Path,
    detailed: bool,
    json_output: bool,
) -> ExitCode {
    let session_path = application_root.join(".riffdb/dev/session.json");
    let deployed_path = application_root.join(".riffdb/dev/deployed.json");
    let cred_path = application_root.join(".riffdb/dev/profile.credential");
    let Ok(session_bytes) = fs::read(&session_path) else {
        if json_output {
            let payload = serde_json::json!({
                "ok": false,
                "active": false,
                "stale": false,
                "error": "no active local dev session in .riffdb/dev/session.json; start one with `riffdb dev` or `riffdb dev --seed --watch`"
            });
            let _ = writeln!(io::stdout(), "{payload}");
        } else {
            eprintln!(
                "no active local dev session found (.riffdb/dev/session.json is absent)\nstart one with `riffdb dev` or `riffdb dev --seed --watch`"
            );
        }
        return ExitCode::FAILURE;
    };
    let Ok(session) = serde_json::from_slice::<serde_json::Value>(&session_bytes) else {
        eprintln!("local dev session file .riffdb/dev/session.json is invalid JSON");
        return ExitCode::FAILURE;
    };
    let endpoint = session["endpoint"].as_str().unwrap_or("unknown");
    let database = session["database"].as_str().unwrap_or("default");
    let lineage = session["contract_lineage"].as_str().unwrap_or("unknown");
    let version = session["contract_version"].as_u64().unwrap_or(0);
    let role = session["role"].as_str().unwrap_or("unknown");
    let tenant = session["tenant"].as_str().unwrap_or("");
    let (reachable, latency_ms) = probe_endpoint_reachability(endpoint);
    let active_sessions = if reachable {
        count_active_dev_sessions(application_root).max(1)
    } else {
        0
    };

    let local_surface = capture_workspace_surface(application_root, role);
    let deployed_snapshot = fs::read(&deployed_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<DevSurfaceSnapshot>(&bytes).ok());
    let pending_local_changes = deployed_snapshot
        .as_ref()
        .map(|deployed| diff_deployed_vs_local(deployed, &local_surface))
        .unwrap_or(PendingLocalChanges {
            in_sync: true,
            contract_changed: false,
            changed_query_modules: Vec::new(),
            added_queries: Vec::new(),
            removed_queries: Vec::new(),
            added_commands: Vec::new(),
            removed_commands: Vec::new(),
        });
    let active_surface = deployed_snapshot.as_ref().unwrap_or(&local_surface);
    let quick_commands = if active_surface.quick_commands.is_empty() {
        local_surface.quick_commands.clone()
    } else {
        active_surface.quick_commands.clone()
    };

    if json_output {
        let payload = serde_json::json!({
            "ok": reachable,
            "active": reachable,
            "stale": !reachable,
            "mode": if detailed { "inspect" } else { "status" },
            "endpoint": endpoint,
            "reachable": reachable,
            "latency_ms": latency_ms,
            "database": database,
            "active_sessions": active_sessions,
            "credential_path": cred_path.display().to_string(),
            "credential_present": cred_path.is_file(),
            "contract": {
                "lineage": lineage,
                "version": version,
                "bundle_hash": active_surface.contract_bundle_hash,
            },
            "role": {
                "name": role,
                "tenant": if tenant.is_empty() { serde_json::Value::Null } else { serde_json::Value::String(tenant.to_owned()) },
                "commands": active_surface.commands,
                "queries": active_surface.queries,
                "watch_queries": active_surface.watch_queries,
                "event_streams": active_surface.event_streams,
                "agent_subscriptions": active_surface.agent_subscriptions,
            },
            "query_modules": active_surface.query_modules,
            "reactive_modules": active_surface.reactive_modules,
            "schema": {
                "entities": active_surface.entities,
                "vector_fields": active_surface.vector_fields,
                "text_indexes": active_surface.text_indexes,
            },
            "pending_local_changes": pending_local_changes,
            "quick_commands": quick_commands,
        });
        let _ = writeln!(
            io::stdout(),
            "{}",
            serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
        );
        return if reachable {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let mut out = io::stdout().lock();
    let status_label = match (reachable, latency_ms) {
        (true, Some(ms)) => format!("reachable ({ms} ms)"),
        (true, None) => "reachable".to_owned(),
        (false, _) => "unreachable (stale session file)".to_owned(),
    };
    let _ = writeln!(out, "RiffDB local dev session");
    let _ = writeln!(out, "  endpoint:    {endpoint} [{status_label}]");
    let _ = writeln!(
        out,
        "  database:    {database} ({active_sessions} active session(s))"
    );
    let _ = writeln!(
        out,
        "  contract:    {lineage} v{version}{}",
        if active_surface.contract_bundle_hash.is_empty() {
            String::new()
        } else {
            format!(
                " ({}…)",
                &active_surface.contract_bundle_hash
                    [..active_surface.contract_bundle_hash.len().min(12)]
            )
        }
    );
    let _ = writeln!(
        out,
        "  role:        {role}{}",
        if tenant.is_empty() {
            String::new()
        } else {
            format!(" (tenant={tenant})")
        }
    );
    let _ = writeln!(
        out,
        "  credential:  {} ({})",
        cred_path.display(),
        if cred_path.is_file() {
            "present"
        } else {
            "missing"
        }
    );
    for m in &active_surface.query_modules {
        let _ = writeln!(
            out,
            "  module:      {} v{} ({}…)",
            m.name,
            m.version,
            &m.module_hash[..m.module_hash.len().min(12)]
        );
    }
    let _ = writeln!(
        out,
        "  surface:     {} entities, {} commands, {} queries, {} vectors, {} text indexes, {} reactive",
        active_surface.entities.len(),
        active_surface.commands.len(),
        active_surface.queries.len(),
        active_surface.vector_fields.len(),
        active_surface.text_indexes.len(),
        active_surface.watch_queries.len()
            + active_surface.event_streams.len()
            + active_surface.agent_subscriptions.len(),
    );
    if !pending_local_changes.in_sync {
        let _ = writeln!(
            out,
            "  sync:        local workspace has undeployed changes (restart `riffdb dev` or use `riffdb dev --watch`)"
        );
    }

    if detailed {
        if !active_surface.entities.is_empty() {
            let _ = writeln!(out, "\nEntities ({}):", active_surface.entities.len());
            let _ = writeln!(out, "  {}", active_surface.entities.join(", "));
        }
        if !active_surface.commands.is_empty() {
            let _ = writeln!(
                out,
                "\nAuthorized commands ({}):",
                active_surface.commands.len()
            );
            let _ = writeln!(out, "  {}", active_surface.commands.join(", "));
        }
        if !active_surface.queries.is_empty() {
            let _ = writeln!(
                out,
                "\nAuthorized queries ({}):",
                active_surface.queries.len()
            );
            let _ = writeln!(out, "  {}", active_surface.queries.join(", "));
        }
        if !active_surface.vector_fields.is_empty() {
            let _ = writeln!(
                out,
                "\nVector projections ({}):",
                active_surface.vector_fields.len()
            );
            for vf in &active_surface.vector_fields {
                let _ = writeln!(out, "  - {vf}");
            }
        }
        if !active_surface.text_indexes.is_empty() {
            let _ = writeln!(
                out,
                "\nTokenized text indexes ({}):",
                active_surface.text_indexes.len()
            );
            let _ = writeln!(out, "  {}", active_surface.text_indexes.join(", "));
        }
        if !active_surface.watch_queries.is_empty()
            || !active_surface.event_streams.is_empty()
            || !active_surface.agent_subscriptions.is_empty()
        {
            let _ = writeln!(out, "\nReactive operations:");
            if !active_surface.watch_queries.is_empty() {
                let _ = writeln!(
                    out,
                    "  watches:       {}",
                    active_surface.watch_queries.join(", ")
                );
            }
            if !active_surface.event_streams.is_empty() {
                let _ = writeln!(
                    out,
                    "  streams:       {}",
                    active_surface.event_streams.join(", ")
                );
            }
            if !active_surface.agent_subscriptions.is_empty() {
                let _ = writeln!(
                    out,
                    "  subscriptions: {}",
                    active_surface.agent_subscriptions.join(", ")
                );
            }
        }
        if !pending_local_changes.in_sync {
            let _ = writeln!(
                out,
                "\nPending local changes (not yet deployed to this dev session):"
            );
            if pending_local_changes.contract_changed {
                let _ = writeln!(out, "  contract:      modified locally");
            }
            if !pending_local_changes.changed_query_modules.is_empty() {
                let _ = writeln!(
                    out,
                    "  modules:       {}",
                    pending_local_changes.changed_query_modules.join(", ")
                );
            }
            if !pending_local_changes.added_queries.is_empty() {
                let _ = writeln!(
                    out,
                    "  added queries: {}",
                    pending_local_changes.added_queries.join(", ")
                );
            }
            if !pending_local_changes.removed_queries.is_empty() {
                let _ = writeln!(
                    out,
                    "  removed queries: {}",
                    pending_local_changes.removed_queries.join(", ")
                );
            }
            if !pending_local_changes.added_commands.is_empty() {
                let _ = writeln!(
                    out,
                    "  added commands: {}",
                    pending_local_changes.added_commands.join(", ")
                );
            }
            if !pending_local_changes.removed_commands.is_empty() {
                let _ = writeln!(
                    out,
                    "  removed commands: {}",
                    pending_local_changes.removed_commands.join(", ")
                );
            }
        }
        let _ = writeln!(out, "\nQuick commands:");
        for cmd in &quick_commands {
            let _ = writeln!(out, "  {cmd}");
        }
    }

    if reachable {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_query_module::GeneratedApplicationArtifactKind;

    // req: DX-013, DX-014, DX-015
    #[test]
    fn init_is_idempotent_in_an_existing_project_and_never_scaffolds_application_code() {
        let scratch =
            tempfile::TempDir::with_prefix("riffdb-project-init-").expect("scratch directory");
        fs::write(scratch.path().join("package.json"), b"{}\n").expect("existing project");
        let first = initialize(
            scratch.path(),
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Rust, ApplicationGenerator::Typescript],
            false,
        )
        .expect("first init");
        let second = initialize(
            scratch.path(),
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Typescript, ApplicationGenerator::Rust],
            false,
        )
        .expect("idempotent init");
        assert_eq!(first, second);
        assert!(scratch.path().join("package.json").is_file());
        assert!(scratch.path().join("riffdb.toml").is_file());
        assert!(scratch.path().join("riffdb.application.json").is_file());
        assert!(scratch.path().join("riffdb/contract.riff").is_file());
        let contract = fs::read_to_string(scratch.path().join("riffdb/contract.riff"))
            .expect("empty contract");
        assert!(!contract.contains("entity "));
        assert!(!contract.contains("command "));
        assert!(!scratch.path().join("riffdb/queries").exists());
        assert!(!scratch.path().join("src").exists());
        assert!(!scratch.path().join("Cargo.toml").exists());
        assert!(!scratch.path().join("riffdb.application.lock.json").exists());
    }

    // req: DX-014
    #[test]
    fn init_conflict_is_detected_before_any_other_file_changes() {
        let scratch =
            tempfile::TempDir::with_prefix("riffdb-project-conflict-").expect("scratch directory");
        fs::write(scratch.path().join("riffdb.application.json"), b"retain\n").expect("conflict");
        let error = initialize(
            scratch.path(),
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Rust],
            false,
        )
        .expect_err("conflict");
        assert!(matches!(error, ProjectError::InitializationConflict));
        assert!(!scratch.path().join("riffdb.toml").exists());
        assert!(!scratch.path().join("riffdb").exists());
        assert_eq!(
            fs::read(scratch.path().join("riffdb.application.json")).expect("retained"),
            b"retain\n"
        );
    }

    // req: DX-017
    #[test]
    fn fresh_and_noop_pushes_need_no_acceptance() {
        assert_eq!(push_ceremony(None, "22", None), PushCeremony::Publish);
        assert_eq!(
            push_ceremony(Some("22"), "22", None),
            PushCeremony::AlreadyExact
        );
    }

    // req: DX-017, DX-018, DX-048
    #[test]
    fn changed_push_requires_the_exact_proposed_identity() {
        assert_eq!(
            push_ceremony(Some("11"), "22", None),
            PushCeremony::AcceptanceRequired
        );
        assert_eq!(
            push_ceremony(Some("11"), "22", Some("33")),
            PushCeremony::AcceptanceMismatch
        );
        assert_eq!(
            push_ceremony(Some("11"), "22", Some("22")),
            PushCeremony::Publish
        );
    }

    // req: DX-016, DX-042, DX-043, DX-044, DX-047, DX-049
    #[test]
    fn project_materializes_only_selected_language_artifacts_and_keeps_present_ones_exact() {
        let scratch =
            tempfile::TempDir::with_prefix("riffdb-project-targets-").expect("scratch directory");
        let project = initialize(
            scratch.path(),
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Rust],
            false,
        )
        .expect("empty project");
        let preview = crate::scaffold::preview_genesis_application_lock(project.schema())
            .expect("genesis preview");
        crate::scaffold::write_project_application_lock_with_bundle(
            project.schema(),
            preview.into_contract(),
            &[GeneratedApplicationArtifactKind::Rust],
        )
        .expect("selected publication");

        assert!(scratch.path().join("generated/rust/client.rs").is_file());
        assert!(!scratch.path().join("generated/mcp/tools.json").exists());
        assert!(
            !scratch
                .path()
                .join("generated/typescript/client.ts")
                .exists()
        );
        assert!(!scratch.path().join("generated/go/client.go").exists());
        assert!(!scratch.path().join("generated/python/client.py").exists());

        crate::scaffold::generate_project_application(
            project.schema(),
            &[GeneratedApplicationArtifactKind::TypeScript],
        )
        .expect_err("undeclared target");
        assert!(
            !scratch
                .path()
                .join("generated/typescript/client.ts")
                .exists()
        );
        fs::create_dir_all(scratch.path().join("generated/typescript")).expect("unowned parent");
        fs::write(
            scratch.path().join("generated/typescript/client.ts"),
            b"unowned\n",
        )
        .expect("unowned former target");
        crate::scaffold::generate_project_application(
            project.schema(),
            &[GeneratedApplicationArtifactKind::Rust],
        )
        .expect("declared generation leaves unowned files alone");
        assert_eq!(
            fs::read(scratch.path().join("generated/typescript/client.ts")).expect("unowned file"),
            b"unowned\n"
        );

        fs::write(scratch.path().join("generated/rust/client.rs"), b"stale\n")
            .expect("corrupt retained artifact");
        let repair = crate::scaffold::generate_project_application(
            project.schema(),
            &[GeneratedApplicationArtifactKind::Rust],
        );
        assert!(
            repair.is_ok(),
            "a selected declared artifact may be repaired: {repair:?}"
        );
    }

    // req: DX-042, DX-044, DX-047, DX-049
    #[test]
    fn every_singleton_generator_declares_locks_and_materializes_only_its_surface() {
        let cases = [
            (
                ApplicationGenerator::Rust,
                GeneratedApplicationArtifactKind::Rust,
                "generated/rust/client.rs",
            ),
            (
                ApplicationGenerator::Go,
                GeneratedApplicationArtifactKind::Go,
                "generated/go/client.go",
            ),
            (
                ApplicationGenerator::Typescript,
                GeneratedApplicationArtifactKind::TypeScript,
                "generated/typescript/client.ts",
            ),
            (
                ApplicationGenerator::Python,
                GeneratedApplicationArtifactKind::Python,
                "generated/python/client.py",
            ),
            (
                ApplicationGenerator::Mcp,
                GeneratedApplicationArtifactKind::Mcp,
                "generated/mcp/tools.json",
            ),
        ];
        for (generator, artifact_kind, expected_path) in cases {
            let scratch = tempfile::TempDir::with_prefix("riffdb-project-singleton-")
                .expect("scratch directory");
            let project = initialize(
                scratch.path(),
                Path::new(DEFAULT_PROJECT_FILE),
                Some("inventory"),
                None,
                None,
                &[generator],
                false,
            )
            .expect("singleton project");
            let source_bytes = fs::read(project.schema()).expect("source");
            let source =
                riffdb_query_module::ApplicationSourceManifest::decode_canonical(&source_bytes)
                    .expect("canonical source");
            assert_eq!(
                source.schema(),
                riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7
            );
            assert_eq!(
                riffdb_query_module::GeneratedApplicationSurface::ALL
                    .into_iter()
                    .filter_map(|surface| source.generation().path(surface).map(|_| surface))
                    .collect::<Vec<_>>(),
                vec![generator_to_project(generator).surface()]
            );

            let preview = crate::scaffold::preview_genesis_application_lock(project.schema())
                .expect("genesis preview");
            crate::scaffold::write_project_application_lock_with_bundle(
                project.schema(),
                preview.into_contract(),
                &[artifact_kind],
            )
            .expect("singleton lock publication");
            assert!(scratch.path().join(expected_path).is_file());
            for surface in riffdb_query_module::GeneratedApplicationSurface::ALL {
                if surface.artifact_kind() != artifact_kind {
                    assert!(!scratch.path().join(surface.default_path()).exists());
                }
            }
        }
    }

    fn generator_to_project(generator: ApplicationGenerator) -> ProjectGenerator {
        ProjectGenerator::from_surface(generator.surface())
    }

    // req: DX-013, DX-014, DX-016, DX-046
    #[test]
    fn init_starter_scaffolds_contract_query_and_role_and_generates_offline() {
        let scratch =
            tempfile::TempDir::with_prefix("riffdb-project-starter-").expect("scratch directory");
        let first = initialize(
            scratch.path(),
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Typescript],
            true,
        )
        .expect("starter init");
        let second = initialize(
            scratch.path(),
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Typescript],
            true,
        )
        .expect("idempotent starter init");
        assert_eq!(first, second);
        assert!(scratch.path().join("riffdb.toml").is_file());
        assert!(scratch.path().join("riffdb.application.json").is_file());
        assert!(scratch.path().join("riffdb/contract.riff").is_file());
        assert!(
            scratch
                .path()
                .join("riffdb/queries/item_page.riffq")
                .is_file()
        );
        let contract = fs::read_to_string(scratch.path().join("riffdb/contract.riff"))
            .expect("starter contract");
        assert!(contract.contains("entity Item"));
        assert!(contract.contains("command CreateItem"));
        let source_bytes = fs::read(first.schema()).expect("source bytes");
        let source =
            riffdb_query_module::ApplicationSourceManifest::decode_canonical(&source_bytes)
                .expect("canonical source");
        assert_eq!(source.roles().len(), 1);
        assert_eq!(source.roles()[0].name(), "InventoryApplication");
        crate::scaffold::generate_project_application(
            first.schema(),
            &[GeneratedApplicationArtifactKind::TypeScript],
        )
        .expect("offline generate from starter project");
        assert!(
            scratch
                .path()
                .join("riffdb.application.lock.json")
                .is_file()
        );
        assert!(
            scratch
                .path()
                .join("generated/typescript/client.ts")
                .is_file()
        );
    }

    // req: DX-004, DX-005, DX-014, DX-046
    #[test]
    fn standalone_dev_supervisor_boots_ephemeral_server_and_executes_command() {
        let scratch = tempfile::TempDir::with_prefix("riffdb-standalone-dev-test-")
            .expect("scratch directory");
        let app_root = scratch.path().join("inventory");
        fs::create_dir_all(&app_root).expect("create app root");
        initialize(
            &app_root,
            Path::new(DEFAULT_PROJECT_FILE),
            Some("inventory"),
            None,
            None,
            &[ApplicationGenerator::Typescript],
            true,
        )
        .expect("initialize starter project");

        let bin_dir = scratch.path().join("bin");
        fs::create_dir_all(&bin_dir).expect("create bin dir");
        let mock_riffdbd = bin_dir.join("riffdbd");
        let mock_riffdb = bin_dir.join("riffdb");
        let riffdbd_script = r#"#!/usr/bin/env sh
printf 'riffdbd-ready-v1\t127.0.0.1:47443\n'
fifo="$(dirname "$0")/riffdbd-hold.fifo"
mkfifo "$fifo" 2>/dev/null || true
read _ < "$fifo"
"#;
        let riffdb_script = r#"#!/usr/bin/env sh
out=""
prev=""
for arg in "$@"; do
    case "$prev" in
        --generate|--bearer-output|--credential-output)
            printf 'test-token\n' > "$arg"
            chmod 600 "$arg"
            ;;
    esac
    prev="$arg"
done
printf '{"ok":true}\n'
"#;
        fs::write(&mock_riffdbd, riffdbd_script).expect("write mock riffdbd");
        fs::set_permissions(&mock_riffdbd, fs::Permissions::from_mode(0o755))
            .expect("chmod mock riffdbd");
        fs::write(&mock_riffdb, riffdb_script).expect("write mock riffdb");
        fs::set_permissions(&mock_riffdb, fs::Permissions::from_mode(0o755))
            .expect("chmod mock riffdb");

        let marker = app_root.join("exec-output.json");
        let exec_cmd = format!(
            "test -f .riffdb/dev/session.json && test -f .riffdb/dev/profile.credential && cp .riffdb/dev/session.json {}",
            marker.display()
        );
        let status = run_standalone_dev_with_binaries(
            &app_root,
            &mock_riffdbd,
            &mock_riffdb,
            &StandaloneDevOptions {
                role: "application",
                tenant: None,
                sync_manifest: false,
                sync_role: None,
                watch: false,
                run: false,
                exec: Some(&exec_cmd),
                go_runner_package: None,
                seed: false,
                seed_dir: None,
                seed_concurrency: "4",
                acceptance: false,
            },
        );
        assert_eq!(status, ExitCode::SUCCESS);
        assert!(app_root.join("riffdb.application.lock.json").is_file());
        assert!(app_root.join("generated/typescript/client.ts").is_file());
        assert!(marker.is_file());
        let session: serde_json::Value =
            serde_json::from_slice(&fs::read(&marker).expect("read captured session"))
                .expect("parse captured session");
        assert_eq!(session["schema"], "riffdb.dev-session/v1");
        assert_eq!(session["endpoint"], "http://127.0.0.1:47443");
        assert_eq!(session["database"], "default");
        assert_eq!(session["role"], "InventoryApplication");
        assert!(!app_root.join(".riffdb/dev/session.json").exists());
        assert!(!app_root.join(".riffdb/dev/profile.credential").exists());

        // Relative server/CLI binary paths relative to the application root must
        // resolve before changing the child working directory to `work_root`.
        let app_bin_dir = app_root.join("bin");
        fs::create_dir_all(&app_bin_dir).expect("create app bin dir");
        fs::copy(&mock_riffdbd, app_bin_dir.join("riffdbd")).expect("copy relative riffdbd");
        fs::copy(&mock_riffdb, app_bin_dir.join("riffdb")).expect("copy relative riffdb");
        let relative_status = run_standalone_dev_with_binaries(
            &app_root,
            Path::new("bin/riffdbd"),
            Path::new("bin/riffdb"),
            &StandaloneDevOptions {
                role: "application",
                tenant: None,
                sync_manifest: false,
                sync_role: None,
                watch: false,
                run: false,
                exec: Some("test -f .riffdb/dev/session.json"),
                go_runner_package: None,
                seed: false,
                seed_dir: None,
                seed_concurrency: "4",
                acceptance: false,
            },
        );
        assert_eq!(relative_status, ExitCode::SUCCESS);
    }
}
