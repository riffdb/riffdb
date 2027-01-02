//! Deterministic, application-only repository scaffolding.

use std::fmt;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use riffdb_api_mcp::{
    McpDynamicToolDefinition, McpGeneratedSchemaKind, SchemaDocument, fixed_tool_registry,
};
use riffdb_contract_compiler::policy_index_alignment::{
    PolicyIndexWarning, scan_warning, selector_warnings,
};
use riffdb_contract_compiler::{compile_contract_source, compile_migration_source};
use riffdb_contract_ir::ContractBundle;
use riffdb_diagnostics::{
    AuthoringDiagnostics, AuthoringSourcePath, FileChangeDisposition, FilesystemDiagnosticClass,
};
use riffdb_query_module::{
    ApplicationLock, ApplicationManifest, ApplicationMigrationLockInput, ApplicationSourceManifest,
    ApplicationSourceTenantScope, CONTRACT_BUNDLE_ARTIFACT_PATH, CompiledNamedQuery,
    CompiledNamedQueryPlan, EXACT_MANIFEST_ARTIFACT_PATH, GeneratedApplicationArtifact,
    GeneratedApplicationArtifactKind, GeneratedMcpCommand, GeneratedMcpReactiveTool,
    GeneratedMcpTool, GeneratedVectorInspectionTool, NamedQuerySource, PythonGenerationError,
    QueryModule, QueryModuleCandidate, QueryModuleName, QueryModuleVersion, QueryRowLimit,
    ReactiveModulePlanV1, compile_application_role, compile_application_role_v2,
    compile_reactive_source, generate_go_application_client, generate_mcp_commands,
    generate_mcp_reactive_tools, generate_mcp_tools, generate_python_application_client,
    generate_python_client, generate_rust_application_client, generate_rust_client,
    generate_sdk_only_query_tools, generate_typescript_application_client,
    generate_typescript_client, generate_vector_inspection_tools,
};
use riffdb_types::{TenantId, hash_generated_artifact, hash_schema, hash_source};
use serde_json::json;

const CONTRACT_TEMPLATE: &str = include_str!("../assets/scaffold/application/contract.riff");
const QUERY_TEMPLATE: &str = include_str!("../assets/scaffold/application/item_page.riffq");
const SEED_TEMPLATE: &str = include_str!("../assets/scaffold/application/seed.jsonl");
const README_TEMPLATE: &str = include_str!("../assets/scaffold/application/README.md");
const AUTHORING_TEMPLATE: &str = include_str!("../assets/scaffold/application/AUTHORING.md");
const RUST_MAIN_TEMPLATE: &str = include_str!("../assets/scaffold/application/rust-main.rs");
const TYPESCRIPT_MAIN_TEMPLATE: &str =
    include_str!("../assets/scaffold/application/typescript-main.ts");
const GO_MAIN_TEMPLATE: &str = include_str!("../assets/scaffold/application/go-main.go");
const GO_MOD_TEMPLATE: &str = include_str!("../assets/scaffold/application/go.mod");
const GO_RUNTIME_SOURCE: &str = include_str!("../assets/scaffold/go-runtime/runtime.go");
const GO_RUNTIME_MOD: &str = include_str!("../assets/scaffold/go-runtime/go.mod");
const PYTHON_MAIN_TEMPLATE: &str = include_str!("../assets/scaffold/application/python-main.py");
const PYPROJECT_TEMPLATE: &str = include_str!("../assets/scaffold/application/pyproject.toml");
const CARGO_TEMPLATE: &str = include_str!("../assets/scaffold/application/Cargo.toml.asset");
const CARGO_LOCK_TEMPLATE: &str = include_str!("../assets/scaffold/application/Cargo.lock");
const PACKAGE_TEMPLATE: &str = include_str!("../assets/scaffold/application/package.json");
const PACKAGE_LOCK_BASE: &str =
    include_str!("../assets/scaffold/typescript-runtime/package-lock.json");
const TSCONFIG_TEMPLATE: &str = include_str!("../assets/scaffold/application/tsconfig.json");
const GITIGNORE_TEMPLATE: &str = include_str!("../assets/scaffold/application/gitignore");
const TYPESCRIPT_RUNTIME_JS: &str =
    include_str!("../assets/scaffold/typescript-runtime/dist/index.js");
const TYPESCRIPT_RUNTIME_TYPES: &str =
    include_str!("../assets/scaffold/typescript-runtime/dist/index.d.ts");
const TYPESCRIPT_DRIVER_JS: &str =
    include_str!("../assets/scaffold/typescript-runtime/dist/driver.js");
const TYPESCRIPT_DRIVER_TYPES: &str =
    include_str!("../assets/scaffold/typescript-runtime/dist/driver.d.ts");
const TYPESCRIPT_NATIVE_JS: &str =
    include_str!("../assets/scaffold/typescript-runtime/dist/native.js");
const TYPESCRIPT_NATIVE_TYPES: &str =
    include_str!("../assets/scaffold/typescript-runtime/dist/native.d.ts");
const MAX_APPLICATION_NAME_BYTES: usize = 64;
const MAX_SCAFFOLD_TOP_LEVEL_ENTRIES: usize = 16;
const MAX_TYPESCRIPT_TOOLCHAIN_FILES: usize = 16_384;
const MAX_TYPESCRIPT_TOOLCHAIN_BYTES: u64 = 128 * 1_024 * 1_024;
const EXACT_MANIFEST_PATH: &str = EXACT_MANIFEST_ARTIFACT_PATH;
const DEFAULT_LOCK_PATH: &str = "riffdb.application.lock.json";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScaffoldLanguage {
    Rust,
    Go,
    Typescript,
    Python,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PinnedLockRefresh {
    Refreshed,
    ContractSourceChanged,
    NotPinned,
}

pub(crate) enum PinnedLockPreview {
    Proposed(Box<ApplicationLockPreview>),
    ContractSourceChanged,
    NotPinned,
}

pub(crate) struct ApplicationLockPreview {
    canonical_lock: Vec<u8>,
    contract: ContractBundle,
    breaking_client_cutover: bool,
}

impl ApplicationLockPreview {
    pub(crate) fn identity(&self) -> riffdb_types::ApplicationLockHash {
        ApplicationLock::decode_canonical(&self.canonical_lock)
            .expect("compiler-produced application lock is canonical")
            .identity()
    }

    pub(crate) const fn breaking_client_cutover(&self) -> bool {
        self.breaking_client_cutover
    }

    pub(crate) fn into_contract(self) -> ContractBundle {
        self.contract
    }
}

#[derive(Debug)]
pub(crate) enum ScaffoldError {
    InvalidApplicationName,
    CompileContract,
    CompileQuery,
    CompileReactive(String),
    CompileRole,
    Manifest,
    ApplicationSource,
    ApplicationLock,
    LockRequired,
    IdentityMismatch,
    SourceLimit,
    GenerateMcp,
    GeneratePython(String),
    RustDependencyLock,
    PythonWheelUnavailable,
    UnsafePath,
    Authoring(AuthoringDiagnostics),
    Io(io::Error),
}

impl fmt::Display for ScaffoldError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidApplicationName => {
                "application name must be lower-case ASCII with letters, digits, and hyphens"
            }
            Self::CompileContract => "the built-in application contract did not compile",
            Self::CompileQuery => "the built-in application query did not compile",
            Self::CompileReactive(detail) => return formatter.write_str(detail),
            Self::CompileRole => "the built-in application role did not compile",
            Self::Manifest => "the generated application manifest is invalid",
            Self::ApplicationSource => "the symbolic application source is invalid",
            Self::ApplicationLock => "the compiler-owned application lock is invalid",
            Self::LockRequired => {
                "symbolic application generation requires --locked and an exact lock"
            }
            Self::IdentityMismatch => {
                "application source no longer matches its pinned manifest identity"
            }
            Self::SourceLimit => "an application source exceeds the bounded compiler input limit",
            Self::GenerateMcp => "the generated MCP application surface is invalid",
            Self::GeneratePython(detail) => return formatter.write_str(detail),
            Self::RustDependencyLock => "the built-in Rust dependency lock is invalid",
            Self::PythonWheelUnavailable => {
                "a matching riffdb-application wheel is not installed; set RIFFDB_APPLICATION_WHEEL"
            }
            Self::UnsafePath => "an application path escapes the workspace or traverses a symlink",
            Self::Authoring(diagnostics) => {
                return formatter.write_str(
                    &diagnostics
                        .render_human()
                        .unwrap_or_else(|_| "authoring diagnostic rendering failed\n".to_owned()),
                );
            }
            Self::Io(_) => "the application repository could not be written",
        })
    }
}

pub(crate) fn generate_application(
    manifest_path: &Path,
    locked: bool,
    lock_path: Option<&Path>,
) -> Result<(), ScaffoldError> {
    let bytes = read_bounded(manifest_path, 1_048_576)?;
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| ScaffoldError::Manifest)?;
    match value.get("schema").and_then(serde_json::Value::as_str) {
        Some("riffdb.application-manifest/v1") if !locked => {
            generate_legacy_application(manifest_path)
        }
        Some(
            "riffdb.application-source/v1"
            | "riffdb.application-source/v2"
            | "riffdb.application-source/v3"
            | "riffdb.application-source/v4"
            | "riffdb.application-source/v5"
            | "riffdb.application-source/v6"
            | "riffdb.application-source/v7",
        ) if locked => generate_application_locked(
            manifest_path,
            lock_path.unwrap_or_else(|| Path::new(DEFAULT_LOCK_PATH)),
        ),
        Some(
            "riffdb.application-source/v1"
            | "riffdb.application-source/v2"
            | "riffdb.application-source/v3"
            | "riffdb.application-source/v4"
            | "riffdb.application-source/v5"
            | "riffdb.application-source/v6"
            | "riffdb.application-source/v7",
        ) => Err(ScaffoldError::LockRequired),
        _ => Err(ScaffoldError::Manifest),
    }
}

#[cfg(test)]
pub(crate) fn generate_project_application(
    source_path: &Path,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<(), ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, None)?;
    let existing = match read_bounded(&lock_path, riffdb_query_module::MAX_APPLICATION_LOCK_BYTES) {
        Ok(bytes) => Some(bytes),
        Err(ScaffoldError::Io(error)) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    if let Some(existing_bytes) = existing {
        let lock = ApplicationLock::decode_canonical(&existing_bytes)
            .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
        let compiled = compile_for_existing_lock(source_path, root, &lock_path, &lock)?;
        check_project_compilation(root, &lock, &compiled, selected, true)?;
        for (path, bytes) in &compiled.outputs {
            if compiled_output_kind(&compiled, path).is_some_and(|kind| selected.contains(&kind)) {
                atomic_write_workspace(root, path, bytes)?;
            }
        }
        return Ok(());
    }
    if application_contract_version(source_path)? != 1 {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let compiled = compile_symbolic_application(source_path)?;
    publish_compiled_project_lock(source_path, &compiled, selected)
}

/// Compiles and materializes `riffdb.application.lock.json` and the selected
/// SDK surfaces offline when the lock is absent or stale.
pub(crate) fn generate_project_application_offline(
    source_path: &Path,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<RoleCoverageReport, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, None)?;
    if let Ok(existing_bytes) =
        read_bounded(&lock_path, riffdb_query_module::MAX_APPLICATION_LOCK_BYTES)
        && let Ok(lock) = ApplicationLock::decode_canonical(&existing_bytes)
        && let Ok(compiled) = compile_for_existing_lock(source_path, root, &lock_path, &lock)
        && check_project_compilation(root, &lock, &compiled, selected, true).is_ok()
    {
        for (path, bytes) in &compiled.outputs {
            if compiled_output_kind(&compiled, path).is_some_and(|kind| selected.contains(&kind)) {
                atomic_write_workspace(root, path, bytes)?;
            }
        }
        return Ok(compiled.role_coverage);
    }
    if let Ok(PinnedLockRefresh::Refreshed) =
        refresh_application_lock_from_pinned_bundle(source_path, None)
    {
        let existing_bytes =
            read_bounded(&lock_path, riffdb_query_module::MAX_APPLICATION_LOCK_BYTES)?;
        let lock = ApplicationLock::decode_canonical(&existing_bytes)
            .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
        let compiled = compile_for_existing_lock(source_path, root, &lock_path, &lock)?;
        require_selected_declared(&compiled, selected)?;
        for (path, bytes) in &compiled.outputs {
            if compiled_output_kind(&compiled, path).is_some_and(|kind| selected.contains(&kind)) {
                atomic_write_workspace(root, path, bytes)?;
            }
        }
        return Ok(compiled.role_coverage);
    }
    let compiled = compile_symbolic_application(source_path)?;
    if compiled.lock.contract_version().get() != 1 && compiled.lock.migrations().is_empty() {
        return Err(ScaffoldError::IdentityMismatch);
    }
    publish_compiled_project_lock(source_path, &compiled, selected)?;
    Ok(compiled.role_coverage)
}

fn generate_legacy_application(manifest_path: &Path) -> Result<(), ScaffoldError> {
    let manifest_bytes = read_bounded(manifest_path, 1_048_576)?;
    let manifest = ApplicationManifest::decode_canonical(&manifest_bytes)
        .map_err(|_| ScaffoldError::Manifest)?;
    let root = source_parent(manifest_path);
    let contract_source = read_bounded_text(&root.join(manifest.contract().source()), 1_048_576)?;
    let contract =
        compile_contract_source(&contract_source).map_err(|_| ScaffoldError::CompileContract)?;
    if contract.lineage().as_str() != manifest.contract().lineage()
        || contract.contract_version().get() != manifest.contract().version()
        || contract.bundle_hash() != manifest.contract().bundle_hash()
    {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let [module_manifest] = manifest.query_modules() else {
        return Err(ScaffoldError::Manifest);
    };
    let mut queries = Vec::with_capacity(module_manifest.queries().len());
    for query in module_manifest.queries() {
        let source = read_bounded_text(&root.join(query.source()), 1_048_576)?;
        queries.push(
            NamedQuerySource::new(query.name(), source).map_err(|_| ScaffoldError::CompileQuery)?,
        );
    }
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new(module_manifest.name()).map_err(|_| ScaffoldError::CompileQuery)?,
        QueryModuleVersion::new(module_manifest.version()).ok_or(ScaffoldError::CompileQuery)?,
        queries,
    )
    .map_err(|_| ScaffoldError::CompileQuery)?;
    let module = compile_query_module_with_workspace_lineage(root, candidate, &contract, &[])
        .map_err(|_| ScaffoldError::CompileQuery)?;
    if module.identity() != module_manifest.module_hash() {
        return Err(ScaffoldError::IdentityMismatch);
    }
    for role in manifest.roles() {
        compile_application_role(
            &manifest,
            role.name(),
            None,
            &contract,
            std::slice::from_ref(&module),
        )
        .map_err(|_| ScaffoldError::CompileRole)?;
    }
    let tools = generate_mcp_tools(&module).map_err(|_| ScaffoldError::GenerateMcp)?;
    let sdk_tools =
        generate_sdk_only_query_tools(&module).map_err(|_| ScaffoldError::GenerateMcp)?;
    let commands =
        generate_mcp_commands(&module, &contract).map_err(|_| ScaffoldError::GenerateMcp)?;
    let vector_tools = generate_vector_inspection_tools(&module, &contract)
        .map_err(|_| ScaffoldError::GenerateMcp)?;
    let generated_mcp = render_mcp_manifest(
        &manifest,
        &contract,
        &tools,
        &sdk_tools,
        &commands,
        &[],
        &vector_tools,
    )?;
    write_file(
        root,
        manifest
            .generation()
            .rust()
            .ok_or(ScaffoldError::Manifest)?,
        generate_rust_client(&module, &contract).as_bytes(),
    )?;
    write_file(
        root,
        manifest
            .generation()
            .typescript()
            .ok_or(ScaffoldError::Manifest)?,
        generate_typescript_client(&module, &contract).as_bytes(),
    )?;
    write_file(
        root,
        manifest.generation().mcp().ok_or(ScaffoldError::Manifest)?,
        generated_mcp.as_bytes(),
    )?;
    Ok(())
}

struct CompiledSymbolicApplication {
    lock: ApplicationLock,
    outputs: Vec<(String, Vec<u8>)>,
    runtime_operation_catalog: Option<Vec<u8>>,
    queries: Vec<QueryCostReport>,
    role_coverage: RoleCoverageReport,
    policy_warnings: Vec<LocatedPolicyWarning>,
    index_warnings: Vec<String>,
    contract_notes: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LocatedPolicyWarning {
    path: String,
    start: u32,
    end: u32,
    warning: PolicyIndexWarning,
}

impl fmt::Display for LocatedPolicyWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}..{}: {}",
            self.path, self.start, self.end, self.warning
        )
    }
}

pub(crate) struct LockedApplication {
    root: PathBuf,
    manifest_path: PathBuf,
    manifest: ApplicationManifest,
    lock: ApplicationLock,
    contract: ContractBundle,
}

impl LockedApplication {
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn manifest_path(&self) -> &Path {
        &self.manifest_path
    }

    pub(crate) const fn manifest(&self) -> &ApplicationManifest {
        &self.manifest
    }

    pub(crate) const fn lock(&self) -> &ApplicationLock {
        &self.lock
    }

    pub(crate) const fn lock_identity(&self) -> riffdb_types::ApplicationLockHash {
        self.lock.identity()
    }

    pub(crate) const fn contract(&self) -> &ContractBundle {
        &self.contract
    }
}

fn source_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// What one compiled named query costs, and whether its paging looks intentional.
///
/// The planner already computes this vector and writes it into compiled plan
/// artifacts; it simply had no route back to the author. Without it a query
/// sitting at 95% of a closed ceiling is indistinguishable from one sitting at
/// 5% until an unrelated schema change tips it over.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QueryCostReport {
    pub(crate) name: String,
    pub(crate) result_bytes: u64,
    pub(crate) result_bytes_maximum: u64,
    pub(crate) access_steps: u64,
    pub(crate) access_steps_maximum: u64,
    /// A paged binding whose maximum page is one row. Legal and bounded, and
    /// almost never intended: it costs one round trip per row returned.
    pub(crate) single_row_page: bool,
}

impl QueryCostReport {
    /// Share of the closed result-byte ceiling this query is charged, 0..=100.
    pub(crate) const fn result_bytes_percent(&self) -> u64 {
        if self.result_bytes_maximum == 0 {
            return 0;
        }
        self.result_bytes.saturating_mul(100) / self.result_bytes_maximum
    }
}

/// Surveys every compiled query for cost headroom and single-row paging.
fn survey_queries(module: &QueryModule) -> Vec<QueryCostReport> {
    module
        .queries()
        .iter()
        .map(|query| {
            let cost = query.plan().cost();
            // Operational families and exact-text plans have no ordinary step
            // program; only an ordinary paged binding can be single-row paged.
            let single_row_page = query.ordinary_program().is_some_and(|program| {
                program.steps().iter().any(|step| {
                    step.cursor_parameter().is_some()
                        && matches!(step.row_limit(), QueryRowLimit::Literal(1))
                })
            });
            QueryCostReport {
                name: query.name().to_owned(),
                result_bytes: cost.encoded_result_bytes(),
                result_bytes_maximum: riffdb_types::MAX_APPLICATION_QUERY_RESULT_BYTES,
                access_steps: cost.access_steps(),
                access_steps_maximum: riffdb_types::MAX_APPLICATION_QUERY_STEPS,
                single_row_page,
            }
        })
        .collect()
}

/// Reports compiled contract commands and named queries that are not granted
/// to any role in `riffdb.application.json`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RoleCoverageReport {
    pub(crate) manifest_path: String,
    pub(crate) unreferenced_commands: Vec<String>,
    pub(crate) unreferenced_queries: Vec<String>,
}

impl RoleCoverageReport {
    pub(crate) fn is_complete(&self) -> bool {
        self.unreferenced_commands.is_empty() && self.unreferenced_queries.is_empty()
    }

    pub(crate) fn diagnostics(&self) -> Option<AuthoringDiagnostics> {
        if self.is_complete() {
            return None;
        }
        let path = AuthoringSourcePath::new(self.manifest_path.as_str()).ok()?;
        AuthoringDiagnostics::unreferenced_role_operations(
            path,
            &self.unreferenced_commands,
            &self.unreferenced_queries,
        )
        .ok()
    }
}

fn survey_role_coverage(
    source_path: &Path,
    source: &ApplicationSourceManifest,
    contract: &ContractBundle,
    module: &QueryModule,
) -> RoleCoverageReport {
    let manifest_path = diagnostic_path(source_path)
        .map(|path| path.as_str().to_owned())
        .unwrap_or_else(|| "riffdb.application.json".to_owned());
    if source.roles().is_empty() {
        return RoleCoverageReport {
            manifest_path,
            unreferenced_commands: Vec::new(),
            unreferenced_queries: Vec::new(),
        };
    }
    let granted_commands = source
        .roles()
        .iter()
        .flat_map(|role| role.commands().iter().map(String::as_str))
        .collect::<std::collections::BTreeSet<_>>();
    let granted_queries = source
        .roles()
        .iter()
        .flat_map(|role| role.queries().iter().map(String::as_str))
        .collect::<std::collections::BTreeSet<_>>();
    let unreferenced_commands = contract
        .commands()
        .iter()
        .map(|command| command.name().to_owned())
        .filter(|name| !granted_commands.contains(name.as_str()))
        .collect();
    let unreferenced_queries = module
        .queries()
        .iter()
        .map(|query| query.name().to_owned())
        .filter(|name| !granted_queries.contains(name.as_str()))
        .collect();
    RoleCoverageReport {
        manifest_path,
        unreferenced_commands,
        unreferenced_queries,
    }
}

#[cfg(test)]
pub(crate) fn check_role_coverage(source_path: &Path) -> Result<RoleCoverageReport, ScaffoldError> {
    Ok(compile_symbolic_application(source_path)?.role_coverage)
}

/// Resets ephemeral local development state strictly confined to `<workspace_root>/.riffdb/dev`.
pub(crate) fn reset_dev_workspace_state(workspace_root: &Path) -> Result<bool, ScaffoldError> {
    let canonical_root = fs::canonicalize(workspace_root)?;
    let riffdb_dir = canonical_root.join(".riffdb");
    match fs::symlink_metadata(&riffdb_dir) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(ScaffoldError::UnsafePath);
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(ScaffoldError::Io(error)),
    }
    let dev_dir = riffdb_dir.join("dev");
    match fs::symlink_metadata(&dev_dir) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(ScaffoldError::UnsafePath);
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(ScaffoldError::Io(error)),
    }
    ensure_no_symlinks_in_dev_tree(&dev_dir, 0)?;
    fs::remove_dir_all(&dev_dir)?;
    Ok(true)
}

fn ensure_no_symlinks_in_dev_tree(dir: &Path, depth: usize) -> Result<(), ScaffoldError> {
    if depth > 32 {
        return Err(ScaffoldError::SourceLimit);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.file_type().is_symlink() {
            return Err(ScaffoldError::UnsafePath);
        }
        if metadata.is_dir() {
            ensure_no_symlinks_in_dev_tree(&path, depth + 1)?;
        }
    }
    Ok(())
}

/// Materializes all SDK surfaces declared in `riffdb.application.json` for polyglot local development.
#[cfg(test)]
pub(crate) fn generate_polyglot_dev_surfaces(
    source_path: &Path,
) -> Result<Vec<GeneratedApplicationArtifactKind>, ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    let selected = source
        .generation()
        .declared()
        .map(|(surface, _)| surface.artifact_kind())
        .filter(|kind| selectable_artifact(*kind))
        .collect::<Vec<_>>();
    generate_project_application_offline(source_path, &selected)?;
    Ok(selected)
}

pub(crate) const DEV_SESSION_SCHEMA_V1: &str = "riffdb.dev-session/v1";
pub(crate) const MAX_DEV_SESSION_BYTES: usize = 4_096;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DevSessionMetadata {
    pub(crate) schema: String,
    pub(crate) endpoint: String,
    pub(crate) database: String,
    pub(crate) credential_file: String,
    pub(crate) role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tenant: Option<String>,
    pub(crate) contract_lineage: String,
    pub(crate) contract_version: u64,
}

impl DevSessionMetadata {
    fn validate(&self) -> Result<(), ScaffoldError> {
        if self.schema != DEV_SESSION_SCHEMA_V1
            || self.endpoint.trim().is_empty()
            || self.database.trim().is_empty()
            || self.credential_file.trim().is_empty()
            || self.role.trim().is_empty()
            || self.contract_lineage.trim().is_empty()
            || self.contract_version == 0
            || self
                .tenant
                .as_ref()
                .is_some_and(|tenant| tenant.trim().is_empty())
        {
            return Err(ScaffoldError::Manifest);
        }
        Ok(())
    }
}

fn validate_dev_session_path(workspace_root: &Path) -> Result<PathBuf, ScaffoldError> {
    let canonical_root = fs::canonicalize(workspace_root)?;
    let riffdb_dir = canonical_root.join(".riffdb");
    if let Ok(metadata) = fs::symlink_metadata(&riffdb_dir)
        && (metadata.file_type().is_symlink() || !metadata.is_dir())
    {
        return Err(ScaffoldError::UnsafePath);
    }
    let dev_dir = riffdb_dir.join("dev");
    if let Ok(metadata) = fs::symlink_metadata(&dev_dir)
        && (metadata.file_type().is_symlink() || !metadata.is_dir())
    {
        return Err(ScaffoldError::UnsafePath);
    }
    let session_path = dev_dir.join("session.json");
    if let Ok(metadata) = fs::symlink_metadata(&session_path)
        && (metadata.file_type().is_symlink() || !metadata.is_file())
    {
        return Err(ScaffoldError::UnsafePath);
    }
    Ok(session_path)
}

#[cfg(test)]
pub(crate) fn write_dev_session_metadata(
    workspace_root: &Path,
    session: &DevSessionMetadata,
) -> Result<PathBuf, ScaffoldError> {
    session.validate()?;
    let canonical_root = fs::canonicalize(workspace_root)?;
    let cred_path = Path::new(&session.credential_file);
    if cred_path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(ScaffoldError::UnsafePath);
    }
    if cred_path.is_absolute() && !cred_path.starts_with(&canonical_root) {
        return Err(ScaffoldError::UnsafePath);
    }
    let session_path = validate_dev_session_path(workspace_root)?;
    let mut rendered = serde_json::to_vec_pretty(session).map_err(|_| ScaffoldError::Manifest)?;
    rendered.push(b'\n');
    if rendered.len() > MAX_DEV_SESSION_BYTES {
        return Err(ScaffoldError::SourceLimit);
    }
    atomic_write_workspace(workspace_root, ".riffdb/dev/session.json", &rendered)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Some(dev_dir) = session_path.parent() {
            let _ = fs::set_permissions(dev_dir, fs::Permissions::from_mode(0o700));
            if let Some(riffdb_dir) = dev_dir.parent() {
                let _ = fs::set_permissions(riffdb_dir, fs::Permissions::from_mode(0o700));
            }
        }
        fs::set_permissions(&session_path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(session_path)
}

pub(crate) fn read_dev_session_metadata(
    workspace_root: &Path,
) -> Result<Option<DevSessionMetadata>, ScaffoldError> {
    let canonical_root = fs::canonicalize(workspace_root)?;
    let session_path = validate_dev_session_path(workspace_root)?;
    let bytes = match read_bounded(&session_path, MAX_DEV_SESSION_BYTES) {
        Ok(bytes) => bytes,
        Err(ScaffoldError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let mut session: DevSessionMetadata =
        serde_json::from_slice(&bytes).map_err(|_| ScaffoldError::Manifest)?;
    session.validate()?;
    let raw_cred_path = Path::new(&session.credential_file);
    if raw_cred_path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(ScaffoldError::UnsafePath);
    }
    let resolved_cred = if raw_cred_path.is_absolute() {
        raw_cred_path.to_path_buf()
    } else {
        canonical_root.join(raw_cred_path)
    };
    match fs::symlink_metadata(&resolved_cred) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(ScaffoldError::UnsafePath),
        Ok(metadata) if metadata.is_file() => {
            let canonical_cred = fs::canonicalize(&resolved_cred)?;
            if !canonical_cred.starts_with(&canonical_root) {
                return Err(ScaffoldError::UnsafePath);
            }
            session.credential_file = canonical_cred.to_string_lossy().into_owned();
            Ok(Some(session))
        }
        Ok(_) => Err(ScaffoldError::Manifest),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ScaffoldError::Io(error)),
    }
}

#[cfg(test)]
pub(crate) fn remove_dev_session_metadata(workspace_root: &Path) -> Result<bool, ScaffoldError> {
    let session_path = validate_dev_session_path(workspace_root)?;
    match fs::remove_file(&session_path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(ScaffoldError::Io(error)),
    }
}

pub(crate) fn resolve_workspace_contract_defaults(
    workspace_root: &Path,
) -> Result<Option<(String, u64)>, ScaffoldError> {
    if let Some(session) = read_dev_session_metadata(workspace_root)? {
        return Ok(Some((session.contract_lineage, session.contract_version)));
    }
    let manifest_path = workspace_root.join("riffdb.application.json");
    match fs::symlink_metadata(&manifest_path) {
        Ok(metadata) if metadata.file_type().is_symlink() => return Err(ScaffoldError::UnsafePath),
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => return Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(ScaffoldError::Io(error)),
    }
    let bytes = read_bounded(&manifest_path, 1_048_576)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(text)
        .map_err(|error| application_source_diagnostic(&manifest_path, error))?;
    Ok(Some((
        source.contract().lineage().to_owned(),
        source.contract().version(),
    )))
}

pub(crate) fn compile_workspace_contract_bundle(
    workspace_root: &Path,
    explicit_source: Option<&Path>,
) -> Result<Option<ContractBundle>, ScaffoldError> {
    if let Some(path) = explicit_source {
        let meta = fs::symlink_metadata(path)?;
        if meta.file_type().is_symlink() {
            return Err(ScaffoldError::UnsafePath);
        }
        if path.extension().and_then(|ext| ext.to_str()) == Some("riff") {
            let bytes = read_bounded(path, 1_048_576)?;
            let source = std::str::from_utf8(&bytes).map_err(|_| ScaffoldError::CompileContract)?;
            return compile_contract_source(source)
                .map(Some)
                .map_err(|error| contract_diagnostic(&path.to_string_lossy(), source, &error));
        }
        if let Ok(locked) = load_locked_application_unchecked(path, None) {
            return Ok(Some(locked.contract));
        }
        let bytes = read_bounded(path, 1_048_576)?;
        let text = std::str::from_utf8(&bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
        let parsed = ApplicationSourceManifest::parse(text)
            .map_err(|error| application_source_diagnostic(path, error))?;
        let root = source_parent(path);
        let contract_source = read_workspace_text(root, parsed.contract().source(), 1_048_576)?;
        return compile_contract_source(&contract_source)
            .map(Some)
            .map_err(|error| {
                contract_diagnostic(parsed.contract().source(), &contract_source, &error)
            });
    }
    let manifest_path = workspace_root.join("riffdb.application.json");
    match fs::symlink_metadata(&manifest_path) {
        Ok(metadata) if metadata.file_type().is_symlink() => return Err(ScaffoldError::UnsafePath),
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => return Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(ScaffoldError::Io(error)),
    }
    if let Ok(locked) = load_locked_application_unchecked(&manifest_path, None) {
        return Ok(Some(locked.contract));
    }
    let bytes = read_bounded(&manifest_path, 1_048_576)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let parsed = ApplicationSourceManifest::parse(text)
        .map_err(|error| application_source_diagnostic(&manifest_path, error))?;
    let contract_source =
        read_workspace_text(workspace_root, parsed.contract().source(), 1_048_576)?;
    compile_contract_source(&contract_source)
        .map(Some)
        .map_err(|error| contract_diagnostic(parsed.contract().source(), &contract_source, &error))
}

pub(crate) fn resolve_workspace_named_query_source(
    workspace_root: &Path,
    query_name: &str,
) -> Result<Option<String>, ScaffoldError> {
    let manifest_path = workspace_root.join("riffdb.application.json");
    match fs::symlink_metadata(&manifest_path) {
        Ok(metadata) if metadata.file_type().is_symlink() => return Err(ScaffoldError::UnsafePath),
        Ok(metadata) if metadata.is_file() => {
            let bytes = read_bounded(&manifest_path, 1_048_576)?;
            let text = std::str::from_utf8(&bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
            let parsed = ApplicationSourceManifest::parse(text)
                .map_err(|error| application_source_diagnostic(&manifest_path, error))?;
            for module in parsed.query_modules() {
                for query in module.queries() {
                    if query.name() == query_name {
                        let source =
                            read_workspace_text(workspace_root, query.source(), 1_048_576)?;
                        return Ok(Some(source));
                    }
                }
            }
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(ScaffoldError::Io(error)),
    }
    let riffdb_dir = workspace_root.join("riffdb");
    if let Ok(meta) = fs::symlink_metadata(&riffdb_dir) {
        if meta.file_type().is_symlink() {
            return Err(ScaffoldError::UnsafePath);
        }
        let queries_dir = riffdb_dir.join("queries");
        if let Ok(qmeta) = fs::symlink_metadata(&queries_dir) {
            if qmeta.file_type().is_symlink() {
                return Err(ScaffoldError::UnsafePath);
            }
            if qmeta.is_dir() {
                let mut rel_paths = Vec::new();
                for entry in fs::read_dir(&queries_dir)? {
                    let entry = entry?;
                    let emeta = fs::symlink_metadata(entry.path())?;
                    if emeta.file_type().is_symlink() {
                        return Err(ScaffoldError::UnsafePath);
                    }
                    if !emeta.is_file() {
                        continue;
                    }
                    if let Some(name_str) = entry.file_name().to_str()
                        && name_str.ends_with(".riffq")
                    {
                        rel_paths.push(format!("riffdb/queries/{name_str}"));
                    }
                }
                rel_paths.sort();
                for rel_path in rel_paths {
                    let query_text = read_workspace_text(workspace_root, &rel_path, 1_048_576)?;
                    if riffdb_query_module::extract_declared_query_name(&query_text)
                        .ok()
                        .as_deref()
                        == Some(query_name)
                    {
                        return Ok(Some(query_text));
                    }
                }
            }
        }
    }
    Ok(None)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ManifestSyncReport {
    pub(crate) role: String,
    pub(crate) added_query_paths: Vec<String>,
    pub(crate) added_commands: Vec<String>,
    pub(crate) added_queries: Vec<String>,
    pub(crate) updated: bool,
}

/// Discovers `riffdb/queries/*.riffq` files and grants newly compiled commands
/// and queries to the sole role (or `--sync-role <ROLE>`) in canonical order.
pub(crate) fn sync_application_manifest(
    source_path: &Path,
    sync_role: Option<&str>,
) -> Result<ManifestSyncReport, ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let parsed = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    let declared_roles = parsed
        .roles()
        .iter()
        .map(|role| role.name().to_owned())
        .collect::<Vec<_>>();
    let manifest_diag_path = diagnostic_path(source_path).unwrap_or_else(|| {
        AuthoringSourcePath::new("riffdb.application.json").expect("static manifest path")
    });
    let (target_role, create_initial_role) = match (declared_roles.as_slice(), sync_role) {
        ([], None) => {
            let suggested_role = format!("{}Application", parsed.contract().lineage());
            let diagnostics = AuthoringDiagnostics::no_manifest_sync_role(
                manifest_diag_path,
                Some(suggested_role.as_str()),
            )
            .map_err(|_| ScaffoldError::ApplicationSource)?;
            return Err(ScaffoldError::Authoring(diagnostics));
        }
        ([], Some(requested_role)) => (requested_role.to_owned(), true),
        ([sole_role], None) => (sole_role.clone(), false),
        (_, Some(requested_role)) => {
            if !declared_roles.iter().any(|name| name == requested_role) {
                let diagnostics = AuthoringDiagnostics::unknown_manifest_sync_role(
                    manifest_diag_path,
                    requested_role,
                    &declared_roles,
                )
                .map_err(|_| ScaffoldError::ApplicationSource)?;
                return Err(ScaffoldError::Authoring(diagnostics));
            }
            (requested_role.to_owned(), false)
        }
        (_, None) => {
            let diagnostics = AuthoringDiagnostics::ambiguous_manifest_sync_role(
                manifest_diag_path,
                &declared_roles,
            )
            .map_err(|_| ScaffoldError::ApplicationSource)?;
            return Err(ScaffoldError::Authoring(diagnostics));
        }
    };

    let root = source_parent(source_path);
    let contract_source = read_workspace_text(root, parsed.contract().source(), 1_048_576)?;
    let contract = compile_contract_source(&contract_source).map_err(|error| {
        contract_diagnostic(parsed.contract().source(), &contract_source, &error)
    })?;

    let existing_query_sources = parsed
        .query_modules()
        .iter()
        .flat_map(|module| module.queries().iter().map(|q| q.source().to_owned()))
        .collect::<std::collections::BTreeSet<_>>();
    let mut discovered_queries = Vec::new();
    let riffdb_dir = root.join("riffdb");
    if let Ok(meta) = fs::symlink_metadata(&riffdb_dir) {
        if meta.file_type().is_symlink() {
            return Err(ScaffoldError::UnsafePath);
        }
        let queries_dir = riffdb_dir.join("queries");
        if let Ok(qmeta) = fs::symlink_metadata(&queries_dir) {
            if qmeta.file_type().is_symlink() {
                return Err(ScaffoldError::UnsafePath);
            }
            if qmeta.is_dir() {
                let mut rel_paths = Vec::new();
                for entry in fs::read_dir(&queries_dir)? {
                    let entry = entry?;
                    let emeta = fs::symlink_metadata(entry.path())?;
                    if emeta.file_type().is_symlink() {
                        return Err(ScaffoldError::UnsafePath);
                    }
                    if !emeta.is_file() {
                        continue;
                    }
                    let file_name = entry.file_name();
                    let Some(name_str) = file_name.to_str() else {
                        continue;
                    };
                    if name_str.ends_with(".riffq") {
                        rel_paths.push(format!("riffdb/queries/{name_str}"));
                    }
                }
                rel_paths.sort();
                for rel_path in rel_paths {
                    if !existing_query_sources.contains(&rel_path) {
                        let query_text = read_workspace_text(root, &rel_path, 1_048_576)?;
                        let query_name =
                            riffdb_query_module::extract_declared_query_name(&query_text)
                                .map_err(|error| query_diagnostic(&rel_path, &error))?;
                        discovered_queries.push((query_name, rel_path));
                    }
                }
            }
        }
    }

    let mut value: serde_json::Value = serde_json::from_slice(parsed.canonical_bytes())
        .map_err(|_| ScaffoldError::ApplicationSource)?;
    let added_query_paths = discovered_queries
        .iter()
        .map(|(_, path)| path.clone())
        .collect::<Vec<_>>();
    if !discovered_queries.is_empty()
        && let Some(first_module) = value
            .get_mut("query_modules")
            .and_then(serde_json::Value::as_array_mut)
            .and_then(|modules| modules.first_mut())
            .and_then(serde_json::Value::as_object_mut)
        && let Some(queries_array) = first_module
            .get_mut("queries")
            .and_then(serde_json::Value::as_array_mut)
    {
        for (name, rel_path) in &discovered_queries {
            queries_array.push(json!({
                "name": name,
                "source": rel_path,
            }));
        }
        queries_array.sort_by(|left, right| {
            let left_name = left
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let right_name = right
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            left_name.cmp(right_name)
        });
    }

    let target_role_def = parsed
        .roles()
        .iter()
        .find(|role| role.name() == target_role.as_str());
    let granted_commands_target = target_role_def
        .into_iter()
        .flat_map(|role| role.commands().iter().cloned())
        .collect::<std::collections::BTreeSet<_>>();
    let granted_queries_target = target_role_def
        .into_iter()
        .flat_map(|role| role.queries().iter().cloned())
        .collect::<std::collections::BTreeSet<_>>();
    let all_query_names = parsed
        .query_modules()
        .iter()
        .flat_map(|module| module.queries().iter().map(|q| q.name().to_owned()))
        .chain(discovered_queries.iter().map(|(name, _)| name.clone()))
        .collect::<std::collections::BTreeSet<_>>();
    let mut added_commands = contract
        .commands()
        .iter()
        .filter(|command| !command.is_reimport())
        .map(|command| command.name().to_owned())
        .chain(
            contract
                .schema()
                .saga_plans()
                .iter()
                .map(|saga| saga.name().to_owned()),
        )
        .filter(|name| !granted_commands_target.contains(name))
        .collect::<Vec<_>>();
    added_commands.sort();
    added_commands.dedup();
    let added_queries = all_query_names
        .iter()
        .filter(|name| !granted_queries_target.contains(*name))
        .cloned()
        .collect::<Vec<_>>();

    let schema_version = value
        .get("schema")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("riffdb.application-source/v7")
        .to_owned();
    if let Some(roles_array) = value
        .get_mut("roles")
        .and_then(serde_json::Value::as_array_mut)
    {
        if create_initial_role {
            let mut role_obj = serde_json::Map::new();
            role_obj.insert("commands".to_owned(), json!(added_commands));
            role_obj.insert("environment".to_owned(), json!("development"));
            role_obj.insert("name".to_owned(), json!(target_role));
            role_obj.insert("queries".to_owned(), json!(added_queries));
            role_obj.insert("tenant_scope".to_owned(), json!("global"));
            if matches!(
                schema_version.as_str(),
                "riffdb.application-source/v4"
                    | "riffdb.application-source/v5"
                    | "riffdb.application-source/v6"
                    | "riffdb.application-source/v7"
            ) {
                role_obj.insert("agent_subscriptions".to_owned(), json!([]));
                role_obj.insert("event_streams".to_owned(), json!([]));
                role_obj.insert("watch_queries".to_owned(), json!([]));
            }
            if matches!(
                schema_version.as_str(),
                "riffdb.application-source/v6" | "riffdb.application-source/v7"
            ) {
                role_obj.insert("row_policies".to_owned(), json!([]));
            }
            roles_array.push(serde_json::Value::Object(role_obj));
        } else {
            for role_obj in roles_array {
                if role_obj.get("name").and_then(serde_json::Value::as_str)
                    == Some(target_role.as_str())
                    && let Some(obj) = role_obj.as_object_mut()
                {
                    let mut commands = obj
                        .get("commands")
                        .and_then(serde_json::Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(serde_json::Value::as_str)
                        .map(str::to_owned)
                        .chain(added_commands.iter().cloned())
                        .collect::<std::collections::BTreeSet<_>>();
                    let mut queries = obj
                        .get("queries")
                        .and_then(serde_json::Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(serde_json::Value::as_str)
                        .map(str::to_owned)
                        .chain(added_queries.iter().cloned())
                        .collect::<std::collections::BTreeSet<_>>();
                    obj.insert(
                        "commands".to_owned(),
                        json!(
                            std::mem::take(&mut commands)
                                .into_iter()
                                .collect::<Vec<_>>()
                        ),
                    );
                    obj.insert(
                        "queries".to_owned(),
                        json!(std::mem::take(&mut queries).into_iter().collect::<Vec<_>>()),
                    );
                }
            }
        }
    }

    let proposed = serde_json::to_string(&value).map_err(|_| ScaffoldError::ApplicationSource)?;
    let synced = ApplicationSourceManifest::parse(&proposed)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    let updated = synced.canonical_bytes() != parsed.canonical_bytes();
    if updated {
        let canonical_val: serde_json::Value = serde_json::from_slice(synced.canonical_bytes())
            .map_err(|_| ScaffoldError::ApplicationSource)?;
        let mut pretty = serde_json::to_vec_pretty(&canonical_val)
            .map_err(|_| ScaffoldError::ApplicationSource)?;
        pretty.push(b'\n');
        atomic_write_absolute(source_path, &pretty)?;
    }
    Ok(ManifestSyncReport {
        role: target_role,
        added_query_paths,
        added_commands,
        added_queries,
        updated,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ApplicationCheckStatus {
    SourceOnly {
        seed_input_count: usize,
        queries: Vec<QueryCostReport>,
        role_coverage: RoleCoverageReport,
        policy_warnings: Vec<LocatedPolicyWarning>,
        index_warnings: Vec<String>,
        contract_notes: Vec<String>,
    },
    ExactLock {
        seed_input_count: usize,
        queries: Vec<QueryCostReport>,
        role_coverage: RoleCoverageReport,
        policy_warnings: Vec<LocatedPolicyWarning>,
        index_warnings: Vec<String>,
        contract_notes: Vec<String>,
    },
}

impl ApplicationCheckStatus {
    pub(crate) fn seed_input_count(&self) -> usize {
        match self {
            Self::SourceOnly {
                seed_input_count, ..
            }
            | Self::ExactLock {
                seed_input_count, ..
            } => *seed_input_count,
        }
    }

    pub(crate) fn queries(&self) -> &[QueryCostReport] {
        match self {
            Self::SourceOnly { queries, .. } | Self::ExactLock { queries, .. } => queries,
        }
    }

    pub(crate) fn policy_warnings(&self) -> &[LocatedPolicyWarning] {
        match self {
            Self::SourceOnly {
                policy_warnings, ..
            }
            | Self::ExactLock {
                policy_warnings, ..
            } => policy_warnings,
        }
    }

    pub(crate) fn index_warnings(&self) -> &[String] {
        match self {
            Self::SourceOnly { index_warnings, .. } | Self::ExactLock { index_warnings, .. } => {
                index_warnings
            }
        }
    }

    pub(crate) fn contract_notes(&self) -> &[String] {
        match self {
            Self::SourceOnly { contract_notes, .. } | Self::ExactLock { contract_notes, .. } => {
                contract_notes
            }
        }
    }

    pub(crate) fn role_coverage(&self) -> &RoleCoverageReport {
        match self {
            Self::SourceOnly { role_coverage, .. } | Self::ExactLock { role_coverage, .. } => {
                role_coverage
            }
        }
    }
}

fn application_seed_input_count(source_path: &Path) -> Result<usize, ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    Ok(source.seed_inputs().len())
}

pub(crate) fn check_application(
    source_path: &Path,
) -> Result<ApplicationCheckStatus, ScaffoldError> {
    let root = source_parent(source_path);
    if root.join(DEFAULT_LOCK_PATH).exists() {
        let compiled = check_compiled_application_lock(source_path, None)?;
        Ok(ApplicationCheckStatus::ExactLock {
            seed_input_count: application_seed_input_count(source_path)?,
            queries: compiled.queries,
            role_coverage: compiled.role_coverage,
            policy_warnings: compiled.policy_warnings,
            index_warnings: compiled.index_warnings,
            contract_notes: compiled.contract_notes,
        })
    } else {
        let compiled = compile_symbolic_application(source_path)?;
        Ok(ApplicationCheckStatus::SourceOnly {
            seed_input_count: application_seed_input_count(source_path)?,
            queries: compiled.queries,
            role_coverage: compiled.role_coverage,
            policy_warnings: compiled.policy_warnings,
            index_warnings: compiled.index_warnings,
            contract_notes: compiled.contract_notes,
        })
    }
}

/// Compiles only author-owned symbolic sources and application roles.
///
/// This is the explicit iterative-authoring path. It intentionally does not
/// compare or mutate the compiler-owned lock and generated artifacts.
pub(crate) fn check_application_sources(
    source_path: &Path,
) -> Result<ApplicationCheckStatus, ScaffoldError> {
    let compiled = compile_symbolic_application(source_path)?;
    Ok(ApplicationCheckStatus::SourceOnly {
        seed_input_count: application_seed_input_count(source_path)?,
        queries: compiled.queries,
        role_coverage: compiled.role_coverage,
        policy_warnings: compiled.policy_warnings,
        index_warnings: compiled.index_warnings,
        contract_notes: compiled.contract_notes,
    })
}

pub(crate) fn preview_application_lock(source_path: &Path) -> Result<Vec<u8>, ScaffoldError> {
    if application_contract_version(source_path)? != 1 {
        return Err(ScaffoldError::IdentityMismatch);
    }
    Ok(compile_symbolic_application(source_path)?
        .lock
        .canonical_bytes()
        .to_vec())
}

fn compiled_has_breaking_client_cutover(
    compiled: &CompiledSymbolicApplication,
    candidate: &ContractBundle,
) -> bool {
    compiled.lock.migrations().iter().any(|entry| {
        let parent = compiled
            .outputs
            .iter()
            .find(|(path, _)| path == entry.parent_artifact_path())
            .and_then(|(_, bytes)| ContractBundle::decode(bytes).ok());
        let migration = compiled
            .outputs
            .iter()
            .find(|(path, _)| path == entry.migration_artifact_path())
            .and_then(|(_, bytes)| riffdb_contract_ir::MigrationBundleV1::decode(bytes).ok());
        match (parent.as_ref(), migration.as_ref()) {
            (Some(parent), Some(migration)) => {
                !riffdb_contract_ir::contract_transition_preserves_serving_floor(
                    parent,
                    candidate,
                    Some(migration),
                )
            }
            (_, Some(migration)) => {
                !riffdb_contract_ir::migration_bundle_preserves_serving_floor(migration)
            }
            _ => false,
        }
    })
}

pub(crate) fn preview_application_lock_with_bundle(
    source_path: &Path,
    contract: ContractBundle,
) -> Result<ApplicationLockPreview, ScaffoldError> {
    let compiled = compile_symbolic_application_with_bundle(source_path, contract)?;
    let contract = compiled_contract_bundle(&compiled)?;
    let breaking_client_cutover = compiled_has_breaking_client_cutover(&compiled, &contract);
    Ok(ApplicationLockPreview {
        canonical_lock: compiled.lock.canonical_bytes().to_vec(),
        contract,
        breaking_client_cutover,
    })
}

pub(crate) fn preview_genesis_application_lock(
    source_path: &Path,
) -> Result<ApplicationLockPreview, ScaffoldError> {
    if application_contract_version(source_path)? != 1 {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let compiled = compile_symbolic_application(source_path)?;
    let contract = compiled_contract_bundle(&compiled)?;
    Ok(ApplicationLockPreview {
        canonical_lock: compiled.lock.canonical_bytes().to_vec(),
        contract,
        breaking_client_cutover: false,
    })
}

pub(crate) fn application_lock_identity(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<Option<riffdb_types::ApplicationLockHash>, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let bytes = match read_bounded(&lock_path, riffdb_query_module::MAX_APPLICATION_LOCK_BYTES) {
        Ok(bytes) => bytes,
        Err(ScaffoldError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let lock = ApplicationLock::decode_canonical(&bytes)
        .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    Ok(Some(lock.identity()))
}

pub(crate) fn preview_application_lock_from_pinned_bundle(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<PinnedLockPreview, ScaffoldError> {
    let root = source_parent(source_path);
    let absolute_lock_path = workspace_lock_path(root, lock_path)?;
    let existing = match read_bounded(&absolute_lock_path, 4 * 1_024 * 1_024) {
        Ok(existing) => existing,
        Err(ScaffoldError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(PinnedLockPreview::NotPinned);
        }
        Err(error) => return Err(error),
    };
    let lock = ApplicationLock::decode_canonical(&existing)
        .map_err(|error| lock_diagnostic(&absolute_lock_path, error.kind()))?;
    if !matches!(
        lock.schema(),
        riffdb_query_module::APPLICATION_LOCK_SCHEMA_V3
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V4
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V5
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V6
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V7
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V9
    ) {
        return Ok(PinnedLockPreview::NotPinned);
    }
    let artifact = lock.contract_bundle_artifact().ok_or_else(|| {
        lock_diagnostic(
            &absolute_lock_path,
            riffdb_query_module::ApplicationLockErrorKind::InvalidShape,
        )
    })?;
    let bundle_bytes =
        read_workspace_file(root, artifact.path(), riffdb_contract_ir::MAX_BUNDLE_BYTES)?;
    if hash_generated_artifact(&bundle_bytes) != artifact.content_hash() {
        return Err(lock_output_drift_diagnostic(
            &absolute_lock_path,
            artifact.path(),
        ));
    }
    let contract = ContractBundle::decode(&bundle_bytes)
        .map_err(|_| lock_bundle_decode_diagnostic(&absolute_lock_path, artifact.path()))?;
    let current_contract_source = application_contract_source(source_path)?;
    if hash_source(current_contract_source.as_bytes()) != contract.source_hash() {
        return Ok(PinnedLockPreview::ContractSourceChanged);
    }
    preview_application_lock_with_bundle(source_path, contract)
        .map(Box::new)
        .map(PinnedLockPreview::Proposed)
}

/// Produces the canonical V2 application source and optionally replaces only
/// the source file atomically. No compilation, generation, lock write, or
/// server operation occurs on this path.
pub(crate) fn migrate_application_source_v2(
    source_path: &Path,
    write: bool,
) -> Result<Vec<u8>, ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let parsed = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    let migrated = if parsed.schema() == riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V2 {
        parsed.canonical_bytes().to_vec()
    } else {
        let mut value: serde_json::Value = serde_json::from_slice(parsed.canonical_bytes())
            .map_err(|_| ScaffoldError::ApplicationSource)?;
        value["schema"] = json!(riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V2);
        let generation = value
            .get_mut("generation")
            .and_then(serde_json::Value::as_object_mut)
            .ok_or(ScaffoldError::ApplicationSource)?;
        generation.insert("python".to_owned(), json!("generated/python/client.py"));
        let proposed =
            serde_json::to_string(&value).map_err(|_| ScaffoldError::ApplicationSource)?;
        ApplicationSourceManifest::parse(&proposed)
            .map_err(|error| application_source_diagnostic(source_path, error))?
            .canonical_bytes()
            .to_vec()
    };
    if write {
        atomic_write_absolute(source_path, &migrated)?;
    }
    Ok(migrated)
}

pub(crate) fn write_application_lock(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<(), ScaffoldError> {
    if application_contract_version(source_path)? != 1 {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let compiled = compile_symbolic_application(source_path)?;
    publish_compiled_application_lock(source_path, lock_path, &compiled)
}

/// Compiles and writes `riffdb.application.lock.json` and generated bindings
/// for the everyday `riffdb check` workflow, supporting both genesis (`v1`) and
/// offline successor evolution (`v2+`) whenever a local parent bundle or
/// declared migration parent exists in the workspace.
pub(crate) fn write_application_lock_for_check(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<(), ScaffoldError> {
    let target_version = application_contract_version(source_path)?;
    if target_version == 1 {
        return write_application_lock(source_path, lock_path);
    }
    if matches!(
        refresh_application_lock_from_pinned_bundle(source_path, lock_path)?,
        PinnedLockRefresh::Refreshed
    ) {
        return Ok(());
    }
    let root = source_parent(source_path);
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    let contract_source = read_workspace_text(root, source.contract().source(), 1_048_576)?;
    let lineage = source.contract().lineage();

    if let Some(OfflineMigrationParent {
        declaration,
        bundle: parent,
        migration_source,
    }) = offline_migration_parent(root, &source)?
    {
        let (candidate, _) =
            riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                &contract_source,
                &migration_source,
                &parent,
            )
            .map_err(|error| match error.source() {
                riffdb_contract_compiler::MigrationSuccessorErrorSource::Contract => {
                    contract_diagnostic(source.contract().source(), &contract_source, error.error())
                }
                riffdb_contract_compiler::MigrationSuccessorErrorSource::Migration => {
                    contract_diagnostic(declaration.source(), &migration_source, error.error())
                }
            })?;
        return write_application_lock_with_bundle(source_path, lock_path, candidate);
    }

    let mut by_version = std::collections::BTreeMap::<u64, ContractBundle>::new();
    let insert_bundle = |map: &mut std::collections::BTreeMap<u64, ContractBundle>,
                         bundle: ContractBundle| {
        let ver = bundle.contract_version().get();
        if bundle.lineage().as_str() == lineage && ver >= 1 && ver < target_version {
            map.entry(ver).or_insert(bundle);
        }
    };
    if let Ok(bytes) = read_workspace_file(
        root,
        CONTRACT_BUNDLE_ARTIFACT_PATH,
        riffdb_contract_ir::MAX_BUNDLE_BYTES,
    ) && let Ok(bundle) = ContractBundle::decode(&bytes)
    {
        insert_bundle(&mut by_version, bundle);
    }
    for dir in workspace_lineage_search_dirs(root, lineage) {
        for version in 1..target_version {
            if by_version.contains_key(&version) {
                continue;
            }
            let path = dir.join(format!("v{version}.riffdb.contract.bundle"));
            if let Ok(bytes) = read_bounded(&path, riffdb_contract_ir::MAX_BUNDLE_BYTES)
                && let Ok(bundle) = ContractBundle::decode(&bytes)
            {
                insert_bundle(&mut by_version, bundle);
            }
        }
    }
    let parent_version = target_version - 1;
    let Some(parent) = by_version.get(&parent_version) else {
        return Err(lock_diagnostic_detail(
            &workspace_lock_path(root, lock_path)?,
            riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
            &format!(
                "cannot compile successor contract `{lineage}` v{target_version} offline without its v{parent_version} parent bundle"
            ),
            format!(
                "keep the v{parent_version} bundle at `{CONTRACT_BUNDLE_ARTIFACT_PATH}`, `generated/lineage/v{parent_version}.riffdb.contract.bundle`, or `riffdb/lineage/v{parent_version}.riffdb.contract.bundle`, declare a migration in `riffdb.application.json`, or run `riffdb application lock --write` against the database with active v{parent_version}"
            ),
        ));
    };
    let history_refs = by_version.values().collect::<Vec<_>>();
    let candidate = riffdb_contract_compiler::compile_contract_successor_over_history(
        &contract_source,
        parent,
        &history_refs,
    )
    .map_err(|error| contract_diagnostic(source.contract().source(), &contract_source, &error))?;
    write_application_lock_with_bundle(source_path, lock_path, candidate)
}

pub(crate) fn write_application_lock_with_bundle(
    source_path: &Path,
    lock_path: Option<&Path>,
    contract: ContractBundle,
) -> Result<(), ScaffoldError> {
    let compiled = compile_symbolic_application_with_bundle(source_path, contract)?;
    publish_compiled_application_lock(source_path, lock_path, &compiled)
}

pub(crate) fn write_project_application_lock_with_bundle(
    source_path: &Path,
    contract: ContractBundle,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<(), ScaffoldError> {
    let compiled = compile_symbolic_application_with_bundle(source_path, contract)?;
    publish_compiled_project_lock(source_path, &compiled, selected)
}

pub(crate) fn refresh_application_lock_from_pinned_bundle(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<PinnedLockRefresh, ScaffoldError> {
    let root = source_parent(source_path);
    let absolute_lock_path = workspace_lock_path(root, lock_path)?;
    let existing = match read_bounded(&absolute_lock_path, 4 * 1_024 * 1_024) {
        Ok(existing) => existing,
        Err(ScaffoldError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(PinnedLockRefresh::NotPinned);
        }
        Err(error) => return Err(error),
    };
    let lock = ApplicationLock::decode_canonical(&existing)
        .map_err(|error| lock_diagnostic(&absolute_lock_path, error.kind()))?;
    if !matches!(
        lock.schema(),
        riffdb_query_module::APPLICATION_LOCK_SCHEMA_V3
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V4
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V5
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V6
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V7
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V9
    ) {
        return Ok(PinnedLockRefresh::NotPinned);
    }
    let artifact = lock.contract_bundle_artifact().ok_or_else(|| {
        lock_diagnostic(
            &absolute_lock_path,
            riffdb_query_module::ApplicationLockErrorKind::InvalidShape,
        )
    })?;
    let bundle_bytes =
        read_workspace_file(root, artifact.path(), riffdb_contract_ir::MAX_BUNDLE_BYTES)?;
    if hash_generated_artifact(&bundle_bytes) != artifact.content_hash() {
        return Err(lock_output_drift_diagnostic(
            &absolute_lock_path,
            artifact.path(),
        ));
    }
    let contract = ContractBundle::decode(&bundle_bytes)
        .map_err(|_| lock_bundle_decode_diagnostic(&absolute_lock_path, artifact.path()))?;
    let current_contract_source = application_contract_source(source_path)?;
    if hash_source(current_contract_source.as_bytes()) != contract.source_hash() {
        return Ok(PinnedLockRefresh::ContractSourceChanged);
    }
    let compiled = compile_symbolic_application_with_bundle(source_path, contract)?;
    publish_compiled_application_lock(source_path, lock_path, &compiled)?;
    Ok(PinnedLockRefresh::Refreshed)
}

fn publish_compiled_application_lock(
    source_path: &Path,
    lock_path: Option<&Path>,
    compiled: &CompiledSymbolicApplication,
) -> Result<(), ScaffoldError> {
    let root = source_parent(source_path);
    let lineage = compiled.lock.contract_lineage();
    let version = compiled.lock.contract_version().get();
    archive_existing_contract_bundle(root, lineage, version);
    for (path, bytes) in &compiled.outputs {
        atomic_write_workspace(root, path, bytes)?;
    }
    cache_current_contract_source(source_path, root, version);
    archive_compiled_migrations(root, compiled, version);
    let lock_path = workspace_lock_path(root, lock_path)?;
    atomic_write_absolute(&lock_path, compiled.lock.canonical_bytes())?;
    Ok(())
}

fn publish_compiled_project_lock(
    source_path: &Path,
    compiled: &CompiledSymbolicApplication,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<(), ScaffoldError> {
    let root = source_parent(source_path);
    require_selected_declared(compiled, selected)?;
    let lineage = compiled.lock.contract_lineage();
    let version = compiled.lock.contract_version().get();
    archive_existing_contract_bundle(root, lineage, version);
    for (path, bytes) in &compiled.outputs {
        let kind = compiled_output_kind(compiled, path);
        let present = match fs::symlink_metadata(root.join(path)) {
            Ok(_) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(ScaffoldError::Io(error)),
        };
        let required = kind
            .is_none_or(|kind| !selectable_artifact(kind) || selected.contains(&kind) || present);
        if required {
            atomic_write_workspace(root, path, bytes)?;
        }
    }
    cache_current_contract_source(source_path, root, version);
    archive_compiled_migrations(root, compiled, version);
    let lock_path = workspace_lock_path(root, None)?;
    atomic_write_absolute(&lock_path, compiled.lock.canonical_bytes())
}

pub(crate) fn check_application_lock(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<Vec<QueryCostReport>, ScaffoldError> {
    check_compiled_application_lock(source_path, lock_path).map(|compiled| compiled.queries)
}

fn check_compiled_application_lock(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let existing = read_bounded(&lock_path, 4 * 1_024 * 1_024)?;
    let decoded = ApplicationLock::decode_canonical(&existing)
        .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let compiled = compile_for_existing_lock(source_path, root, &lock_path, &decoded)?;
    if decoded.canonical_bytes() != compiled.lock.canonical_bytes() {
        return Err(lock_drift_diagnostic(&lock_path, &decoded, &compiled.lock));
    }
    for (path, expected) in &compiled.outputs {
        let actual = read_workspace_file(root, path, 16 * 1_024 * 1_024)?;
        if &actual != expected {
            return Err(lock_output_drift_diagnostic(&lock_path, path));
        }
    }
    Ok(compiled)
}

pub(crate) fn check_project_application_lock(
    source_path: &Path,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<(), ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, None)?;
    let lock = ApplicationLock::decode_canonical(&read_bounded(
        &lock_path,
        riffdb_query_module::MAX_APPLICATION_LOCK_BYTES,
    )?)
    .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let compiled = compile_for_existing_lock(source_path, root, &lock_path, &lock)?;
    check_project_compilation(root, &lock, &compiled, selected, false)
}

fn check_project_compilation(
    root: &Path,
    lock: &ApplicationLock,
    compiled: &CompiledSymbolicApplication,
    selected: &[GeneratedApplicationArtifactKind],
    selected_may_be_repaired: bool,
) -> Result<(), ScaffoldError> {
    require_selected_declared(compiled, selected)?;
    if lock.canonical_bytes() != compiled.lock.canonical_bytes() {
        return Err(ScaffoldError::IdentityMismatch);
    }
    for (path, expected) in &compiled.outputs {
        let kind = compiled_output_kind(compiled, path);
        if selected_may_be_repaired && kind.is_some_and(|kind| selected.contains(&kind)) {
            continue;
        }
        let selectable = kind.is_some_and(selectable_artifact);
        let required = !selectable || kind.is_some_and(|kind| selected.contains(&kind));
        let present = match fs::symlink_metadata(root.join(path)) {
            Ok(_) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(ScaffoldError::Io(error)),
        };
        if !required && !present {
            continue;
        }
        let actual = read_workspace_file(root, path, 16 * 1_024 * 1_024)?;
        if actual != *expected {
            return Err(ScaffoldError::IdentityMismatch);
        }
    }
    Ok(())
}

fn require_selected_declared(
    compiled: &CompiledSymbolicApplication,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<(), ScaffoldError> {
    if selected.iter().any(|selected| {
        !selectable_artifact(*selected)
            || !compiled
                .lock
                .artifacts()
                .iter()
                .any(|artifact| artifact.kind() == *selected)
    }) {
        return Err(ScaffoldError::IdentityMismatch);
    }
    Ok(())
}

fn compiled_output_kind(
    compiled: &CompiledSymbolicApplication,
    path: &str,
) -> Option<GeneratedApplicationArtifactKind> {
    compiled
        .lock
        .artifacts()
        .iter()
        .find(|artifact| artifact.path() == path)
        .map(GeneratedApplicationArtifact::kind)
}

fn selectable_artifact(kind: GeneratedApplicationArtifactKind) -> bool {
    kind.surface().is_some()
}

pub(crate) fn plan_application_migrations(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<serde_json::Value, ScaffoldError> {
    check_application_lock(source_path, lock_path)?;
    plan_application_migrations_checked(source_path, lock_path)
}

pub(crate) fn plan_project_application_migrations(
    source_path: &Path,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<serde_json::Value, ScaffoldError> {
    check_project_application_lock(source_path, selected)?;
    plan_application_migrations_checked(source_path, None)
}

fn plan_application_migrations_checked(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<serde_json::Value, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let lock = ApplicationLock::decode_canonical(&read_bounded(
        &lock_path,
        riffdb_query_module::MAX_APPLICATION_LOCK_BYTES,
    )?)
    .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    if !matches!(
        lock.schema(),
        riffdb_query_module::APPLICATION_LOCK_SCHEMA_V4
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V5
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V6
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V7
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V9
    ) {
        return Err(lock_diagnostic(
            &lock_path,
            riffdb_query_module::ApplicationLockErrorKind::UnsupportedVersion,
        ));
    }
    let candidate_artifact = lock.contract_bundle_artifact().ok_or_else(|| {
        lock_diagnostic(
            &lock_path,
            riffdb_query_module::ApplicationLockErrorKind::InvalidShape,
        )
    })?;
    let candidate = ContractBundle::decode(&read_workspace_file(
        root,
        candidate_artifact.path(),
        riffdb_contract_ir::MAX_BUNDLE_BYTES,
    )?)
    .map_err(|_| ScaffoldError::ApplicationLock)?;
    let mut parents = Vec::with_capacity(lock.migrations().len());
    let mut any_breaking_client_cutover = false;
    for entry in lock.migrations() {
        let parent = ContractBundle::decode(&read_workspace_file(
            root,
            entry.parent_artifact_path(),
            riffdb_contract_ir::MAX_BUNDLE_BYTES,
        )?)
        .map_err(|_| ScaffoldError::ApplicationLock)?;
        let bundle = riffdb_contract_ir::MigrationBundleV1::decode(&read_workspace_file(
            root,
            entry.migration_artifact_path(),
            riffdb_contract_ir::MAX_MIGRATION_BUNDLE_BYTES_V1,
        )?)
        .map_err(|_| ScaffoldError::ApplicationLock)?;
        if parent.bundle_hash() != entry.parent_bundle_hash()
            || parent.contract_version() != entry.parent_version()
            || bundle.bundle_hash() != entry.migration_bundle_hash()
            || bundle.parent_version() != entry.parent_version()
            || bundle.parent_bundle_hash() != entry.parent_bundle_hash()
            || bundle.candidate_version() != candidate.contract_version()
            || bundle.candidate_bundle_hash() != candidate.bundle_hash()
        {
            return Err(ScaffoldError::IdentityMismatch);
        }
        let preserves_serving_floor =
            riffdb_contract_ir::contract_transition_preserves_serving_floor(
                &parent,
                &candidate,
                Some(&bundle),
            );
        let breaking_client_cutover = !preserves_serving_floor;
        any_breaking_client_cutover |= breaking_client_cutover;
        let categories = bundle
            .steps()
            .iter()
            .map(|step| migration_step_category(step.kind()))
            .collect::<std::collections::BTreeSet<_>>();
        let bounds = bundle.resource_bounds();
        let mut parent_json = json!({
            "breaking_client_cutover": breaking_client_cutover,
            "migration_bundle_hash": hex(bundle.bundle_hash().as_bytes()),
            "migration_bundle_path": entry.migration_artifact_path(),
            "parent_bundle_hash": hex(entry.parent_bundle_hash().as_bytes()),
            "parent_bundle_path": entry.parent_artifact_path(),
            "parent_version": entry.parent_version().get(),
            "preserves_serving_floor": preserves_serving_floor,
            "resource_bounds": {
                "maximum_bundle_bytes": bounds.maximum_bundle_bytes(),
                "maximum_expression_nodes": bounds.maximum_expression_nodes(),
                "maximum_source_bytes": bounds.maximum_source_bytes(),
                "maximum_steps": bounds.maximum_steps(),
            },
            "source_hash": hex(entry.source_hash().as_bytes()),
            "source_path": entry.source_path(),
            "step_categories": categories,
            "step_count": bundle.steps().len(),
        });
        if breaking_client_cutover && let Some(object) = parent_json.as_object_mut() {
            object.insert(
                "client_cutover_notice".to_owned(),
                json!("[breaking_client_cutover]"),
            );
        }
        parents.push(parent_json);
    }
    let mut plan_json = json!({
        "breaking_client_cutover": any_breaking_client_cutover,
        "candidate_bundle_hash": hex(candidate.bundle_hash().as_bytes()),
        "candidate_version": candidate.contract_version().get(),
        "lineage": candidate.lineage().as_str(),
        "schema": "riffdb.migration-plan/v1",
        "supported_parents": parents,
    });
    if any_breaking_client_cutover && let Some(object) = plan_json.as_object_mut() {
        object.insert(
            "client_cutover_notice".to_owned(),
            json!("[breaking_client_cutover]"),
        );
    }
    Ok(plan_json)
}

pub(crate) struct LockedMigrationSubmission {
    candidate_bundle: Vec<u8>,
    migration_bundle: Vec<u8>,
    migration_hash: riffdb_types::MigrationBundleHash,
    breaking_client_cutover: bool,
}

impl LockedMigrationSubmission {
    pub(crate) const fn breaking_client_cutover(&self) -> bool {
        self.breaking_client_cutover
    }

    pub(crate) fn into_parts(self) -> (Vec<u8>, Vec<u8>, riffdb_types::MigrationBundleHash) {
        (
            self.candidate_bundle,
            self.migration_bundle,
            self.migration_hash,
        )
    }
}

/// Loads the exact candidate and sole direct-parent migration from a checked lock.
pub(crate) fn load_locked_migration_submission(
    source_path: &Path,
    lock_path: Option<&Path>,
    selected_migration_hash: Option<riffdb_types::MigrationBundleHash>,
) -> Result<LockedMigrationSubmission, ScaffoldError> {
    check_application_lock(source_path, lock_path)?;
    load_locked_migration_submission_checked(source_path, lock_path, selected_migration_hash)
}

pub(crate) fn load_locked_project_migration_submission(
    source_path: &Path,
    selected: &[GeneratedApplicationArtifactKind],
    selected_migration_hash: Option<riffdb_types::MigrationBundleHash>,
) -> Result<LockedMigrationSubmission, ScaffoldError> {
    check_project_application_lock(source_path, selected)?;
    load_locked_migration_submission_checked(source_path, None, selected_migration_hash)
}

fn load_locked_migration_submission_checked(
    source_path: &Path,
    lock_path: Option<&Path>,
    selected_migration_hash: Option<riffdb_types::MigrationBundleHash>,
) -> Result<LockedMigrationSubmission, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let lock = ApplicationLock::decode_canonical(&read_bounded(
        &lock_path,
        riffdb_query_module::MAX_APPLICATION_LOCK_BYTES,
    )?)
    .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let candidate_artifact = lock
        .contract_bundle_artifact()
        .ok_or(ScaffoldError::ApplicationLock)?;
    let candidate_bundle = read_workspace_file(
        root,
        candidate_artifact.path(),
        riffdb_contract_ir::MAX_BUNDLE_BYTES,
    )?;
    let candidate =
        ContractBundle::decode(&candidate_bundle).map_err(|_| ScaffoldError::ApplicationLock)?;
    let mut matches = lock.migrations().iter().filter(|entry| {
        selected_migration_hash.is_none_or(|hash| entry.migration_bundle_hash() == hash)
    });
    let entry = matches.next().ok_or(ScaffoldError::IdentityMismatch)?;
    if matches.next().is_some() {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let parent_bundle = read_workspace_file(
        root,
        entry.parent_artifact_path(),
        riffdb_contract_ir::MAX_BUNDLE_BYTES,
    )?;
    let parent =
        ContractBundle::decode(&parent_bundle).map_err(|_| ScaffoldError::ApplicationLock)?;
    if parent.bundle_hash() != entry.parent_bundle_hash()
        || parent.contract_version() != entry.parent_version()
        || parent.lineage() != candidate.lineage()
        || parent.contract_version() >= candidate.contract_version()
    {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let migration_bundle = read_workspace_file(
        root,
        entry.migration_artifact_path(),
        riffdb_contract_ir::MAX_MIGRATION_BUNDLE_BYTES_V1,
    )?;
    let migration = riffdb_contract_ir::MigrationBundleV1::decode(&migration_bundle)
        .map_err(|_| ScaffoldError::ApplicationLock)?;
    if migration.bundle_hash() != entry.migration_bundle_hash()
        || migration.parent_bundle_hash() != parent.bundle_hash()
        || migration.candidate_bundle_hash() != candidate.bundle_hash()
    {
        return Err(ScaffoldError::IdentityMismatch);
    }
    let breaking_client_cutover = !riffdb_contract_ir::contract_transition_preserves_serving_floor(
        &parent,
        &candidate,
        Some(&migration),
    );
    Ok(LockedMigrationSubmission {
        candidate_bundle,
        migration_bundle,
        migration_hash: migration.bundle_hash(),
        breaking_client_cutover,
    })
}

fn migration_step_category(kind: &riffdb_contract_ir::MigrationStepKindV1) -> &'static str {
    use riffdb_contract_ir::MigrationStepKindV1 as Step;
    match kind {
        Step::RenameIdentity { .. } => "rename_identity",
        Step::RetireIdentity { .. } => "retire_identity",
        Step::SetField { .. } => "set_field",
        Step::ReplaceField { .. } => "replace_field",
        Step::RequireEntity { .. } => "require_entity",
        Step::RekeyEntity { .. } => "rekey_entity",
        Step::MapEnum { .. } => "map_enum",
        Step::RebuildIndex { .. } => "rebuild_index",
        Step::ValidateRelationship { .. } => "validate_relationship",
        Step::ValidateUnique { .. } => "validate_unique",
        Step::ValidateInvariant { .. } => "validate_invariant",
        Step::RebuildProjection { .. } => "rebuild_projection",
        Step::AcknowledgeRepartition { .. } => "acknowledge_repartition",
        Step::AcknowledgeAggregate { .. } => "acknowledge_aggregate",
        Step::AcknowledgeConflict { .. } => "acknowledge_conflict",
        Step::AcknowledgeRole { .. } => "acknowledge_role",
        Step::AcknowledgeRowPolicy { .. } => "acknowledge_row_policy",
    }
}

pub(crate) fn load_locked_application(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<LockedApplication, ScaffoldError> {
    check_application_lock(source_path, lock_path)?;
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let lock = ApplicationLock::decode_canonical(&read_bounded(&lock_path, 4 * 1_024 * 1_024)?)
        .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let compiled = compile_for_existing_lock(source_path, root, &lock_path, &lock)?;
    let manifest_path = root.join(EXACT_MANIFEST_PATH);
    let manifest =
        ApplicationManifest::decode_canonical(&read_bounded(&manifest_path, 4 * 1_024 * 1_024)?)
            .map_err(|_| ScaffoldError::Manifest)?;
    let contract = compiled_contract_bundle(&compiled).or_else(|_| {
        if application_contract_version(source_path)? != 1 {
            return Err(ScaffoldError::IdentityMismatch);
        }
        let source = read_workspace_text(root, manifest.contract().source(), 1_048_576)?;
        compile_contract_source(&source).map_err(|_| ScaffoldError::CompileContract)
    })?;
    Ok(LockedApplication {
        root: root.to_path_buf(),
        manifest_path,
        manifest,
        lock,
        contract,
    })
}

pub(crate) fn load_locked_project_application(
    source_path: &Path,
    selected: &[GeneratedApplicationArtifactKind],
) -> Result<LockedApplication, ScaffoldError> {
    check_project_application_lock(source_path, selected)?;
    load_locked_application_unchecked(source_path, None)
}

fn load_locked_application_unchecked(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<LockedApplication, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let lock = ApplicationLock::decode_canonical(&read_bounded(&lock_path, 4 * 1_024 * 1_024)?)
        .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let compiled = compile_for_existing_lock(source_path, root, &lock_path, &lock)?;
    let manifest_path = root.join(EXACT_MANIFEST_PATH);
    let manifest =
        ApplicationManifest::decode_canonical(&read_bounded(&manifest_path, 4 * 1_024 * 1_024)?)
            .map_err(|_| ScaffoldError::Manifest)?;
    let contract = compiled_contract_bundle(&compiled).or_else(|_| {
        if application_contract_version(source_path)? != 1 {
            return Err(ScaffoldError::IdentityMismatch);
        }
        let source = read_workspace_text(root, manifest.contract().source(), 1_048_576)?;
        compile_contract_source(&source).map_err(|_| ScaffoldError::CompileContract)
    })?;
    Ok(LockedApplication {
        root: root.to_path_buf(),
        manifest_path,
        manifest,
        lock,
        contract,
    })
}

fn generate_application_locked(source_path: &Path, lock_path: &Path) -> Result<(), ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, Some(lock_path))?;
    let existing = read_bounded(&lock_path, 4 * 1_024 * 1_024)?;
    let decoded = ApplicationLock::decode_canonical(&existing)
        .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let compiled = compile_for_existing_lock(source_path, root, &lock_path, &decoded)?;
    if decoded.canonical_bytes() != compiled.lock.canonical_bytes() {
        return Err(lock_drift_diagnostic(&lock_path, &decoded, &compiled.lock));
    }
    for (path, bytes) in &compiled.outputs {
        atomic_write_workspace(root, path, bytes)?;
    }
    Ok(())
}

fn compile_for_existing_lock(
    source_path: &Path,
    root: &Path,
    lock_path: &Path,
    lock: &ApplicationLock,
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    compile_for_existing_lock_mode(source_path, root, lock_path, lock, false)
}

fn compile_for_existing_lock_mode(
    source_path: &Path,
    root: &Path,
    lock_path: &Path,
    lock: &ApplicationLock,
    include_runtime_operation_catalog: bool,
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    if matches!(
        lock.schema(),
        riffdb_query_module::APPLICATION_LOCK_SCHEMA_V3
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V4
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V5
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V6
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V7
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
            | riffdb_query_module::APPLICATION_LOCK_SCHEMA_V9
    ) {
        let artifact = lock.contract_bundle_artifact().ok_or_else(|| {
            lock_diagnostic(
                lock_path,
                riffdb_query_module::ApplicationLockErrorKind::InvalidShape,
            )
        })?;
        let bytes =
            read_workspace_file(root, artifact.path(), riffdb_contract_ir::MAX_BUNDLE_BYTES)?;
        let contract = ContractBundle::decode(&bytes)
            .map_err(|_| lock_bundle_decode_diagnostic(lock_path, artifact.path()))?;
        let preserve_v8 = lock.schema() == riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8;
        compile_symbolic_application_mode(
            source_path,
            Some(contract),
            true,
            include_runtime_operation_catalog,
            preserve_v8,
            lock.contract_lineage_ancestry(),
        )
    } else {
        if application_contract_version(source_path)? != 1 {
            return Err(lock_diagnostic(
                lock_path,
                riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
            ));
        }
        if include_runtime_operation_catalog {
            compile_symbolic_application_mode(source_path, None, false, true, false, &[])
        } else {
            compile_symbolic_application_legacy(source_path)
        }
    }
}

pub(crate) fn runtime_operation_catalog(
    source_path: &Path,
    lock_path: Option<&Path>,
) -> Result<Vec<u8>, ScaffoldError> {
    let root = source_parent(source_path);
    let lock_path = workspace_lock_path(root, lock_path)?;
    let existing = read_bounded(&lock_path, riffdb_query_module::MAX_APPLICATION_LOCK_BYTES)?;
    let decoded = ApplicationLock::decode_canonical(&existing)
        .map_err(|error| lock_diagnostic(&lock_path, error.kind()))?;
    let compiled = compile_for_existing_lock_mode(source_path, root, &lock_path, &decoded, true)?;
    if decoded.canonical_bytes() != compiled.lock.canonical_bytes() {
        return Err(lock_drift_diagnostic(&lock_path, &decoded, &compiled.lock));
    }
    for (path, expected) in &compiled.outputs {
        let actual = read_workspace_file(root, path, 16 * 1_024 * 1_024)?;
        if actual != *expected {
            return Err(lock_output_drift_diagnostic(&lock_path, path));
        }
    }
    compiled
        .runtime_operation_catalog
        .ok_or(ScaffoldError::GenerateMcp)
}

pub(crate) fn write_runtime_operation_catalog(
    source_path: &Path,
    lock_path: Option<&Path>,
    output_path: &Path,
) -> Result<riffdb_types::GeneratedArtifactHash, ScaffoldError> {
    let catalog = runtime_operation_catalog(source_path, lock_path)?;
    let hash = hash_generated_artifact(&catalog);
    atomic_write_absolute(output_path, &catalog)?;
    Ok(hash)
}

fn compiled_contract_bundle(
    compiled: &CompiledSymbolicApplication,
) -> Result<ContractBundle, ScaffoldError> {
    let bytes = compiled
        .outputs
        .iter()
        .find(|(path, _)| path == CONTRACT_BUNDLE_ARTIFACT_PATH)
        .map(|(_, bytes)| bytes.as_slice())
        .ok_or(ScaffoldError::ApplicationLock)?;
    ContractBundle::decode(bytes).map_err(|_| ScaffoldError::ApplicationLock)
}

pub(crate) fn application_contract_version(source_path: &Path) -> Result<u64, ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    Ok(source.contract().version())
}

pub(crate) fn application_contract_source(source_path: &Path) -> Result<String, ScaffoldError> {
    application_contract_source_with_path(source_path).map(|(_, text)| text)
}

pub(crate) fn application_contract_source_with_path(
    source_path: &Path,
) -> Result<(String, String), ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    let contract_rel = source.contract().source().to_owned();
    let text = read_workspace_text(source_parent(source_path), &contract_rel, 1_048_576)?;
    Ok((contract_rel, text))
}

fn compile_symbolic_application(
    source_path: &Path,
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    compile_symbolic_application_mode(source_path, None, true, false, false, &[])
}

fn compile_symbolic_application_legacy(
    source_path: &Path,
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    compile_symbolic_application_mode(source_path, None, false, false, false, &[])
}

fn compile_symbolic_application_with_bundle(
    source_path: &Path,
    contract: ContractBundle,
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    compile_symbolic_application_mode(source_path, Some(contract), true, false, false, &[])
}

fn compile_symbolic_application_mode(
    source_path: &Path,
    contract_override: Option<ContractBundle>,
    lock_v3: bool,
    include_runtime_operation_catalog: bool,
    preserve_v8: bool,
    extra_ancestry: &[riffdb_query_module::LockedContractLineageAncestor],
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    let source_bytes = read_bounded(source_path, 1_048_576)?;
    let source_text =
        std::str::from_utf8(&source_bytes).map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(source_text)
        .map_err(|error| application_source_diagnostic(source_path, error))?;
    compile_symbolic_application_source_mode(
        source_path,
        source,
        contract_override,
        lock_v3,
        include_runtime_operation_catalog,
        preserve_v8,
        extra_ancestry,
    )
}

struct OfflineMigrationParent<'a> {
    declaration: &'a riffdb_query_module::ApplicationSourceMigration,
    bundle: ContractBundle,
    migration_source: String,
}

fn offline_migration_parent<'a>(
    root: &Path,
    source: &'a ApplicationSourceManifest,
) -> Result<Option<OfflineMigrationParent<'a>>, ScaffoldError> {
    let mut selected: Option<OfflineMigrationParent<'_>> = None;
    for declared in source.migrations() {
        let migration_source = read_workspace_text(
            root,
            declared.source(),
            riffdb_contract_ir::MAX_MIGRATION_SOURCE_BYTES_V1,
        )?;
        let document =
            riffdb_contract_syntax::parse_migration(&migration_source).map_err(|error| {
                contract_diagnostic(
                    declared.source(),
                    &migration_source,
                    &riffdb_contract_compiler::CompilationError::Syntax(error),
                )
            })?;
        let migration = document.migration.value;
        if migration.lineage.value != source.contract().lineage()
            || migration.to.value.parse::<u64>().ok() != Some(source.contract().version())
        {
            continue;
        }
        let bytes = read_workspace_file(
            root,
            declared.parent_bundle(),
            riffdb_contract_ir::MAX_BUNDLE_BYTES,
        )?;
        let identity_error = || {
            lock_diagnostic(
                Path::new(declared.parent_bundle()),
                riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
            )
        };
        let parent = ContractBundle::decode(&bytes).map_err(|_| identity_error())?;
        if parent.lineage().as_str() != source.contract().lineage()
            || migration.from.value.parse::<u64>().ok() != Some(parent.contract_version().get())
        {
            return Err(identity_error());
        }
        if let Some(previous) = &selected {
            if previous.bundle.contract_version() == parent.contract_version() {
                return Err(identity_error());
            }
            if previous.bundle.contract_version() > parent.contract_version() {
                continue;
            }
        }
        selected = Some(OfflineMigrationParent {
            declaration: declared,
            bundle: parent,
            migration_source,
        });
    }
    Ok(selected)
}

fn compile_symbolic_application_source_mode(
    source_path: &Path,
    source: ApplicationSourceManifest,
    contract_override: Option<ContractBundle>,
    lock_v3: bool,
    include_runtime_operation_catalog: bool,
    preserve_v8: bool,
    extra_ancestry: &[riffdb_query_module::LockedContractLineageAncestor],
) -> Result<CompiledSymbolicApplication, ScaffoldError> {
    let root = source_parent(source_path);
    let contract_source = read_workspace_text(root, source.contract().source(), 1_048_576)?;
    let contract = if let Some(contract) = contract_override {
        if contract.source_hash() != hash_source(contract_source.as_bytes())
            || contract.lineage().as_str() != source.contract().lineage()
            || contract.contract_version().get() != source.contract().version()
        {
            return Err(lock_diagnostic_detail(
                Path::new(DEFAULT_LOCK_PATH),
                riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
                &format!(
                    "contract source `{}` (or its lineage/version in `riffdb.application.json`) does not match locked `{CONTRACT_BUNDLE_ARTIFACT_PATH}`",
                    source.contract().source()
                ),
                "contract source or version changed since the lock was written; run `riffdb application lock --write` (and `riffdb generate`) to update the lock".to_owned(),
            ));
        }
        if source.migrations().is_empty() {
            contract
        } else {
            let parent_ref = contract.parent().ok_or_else(|| {
                lock_diagnostic(
                    Path::new(DEFAULT_LOCK_PATH),
                    riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
                )
            })?;
            let mut matching_parent = None;
            for declared in source.migrations() {
                let parent_bytes = read_workspace_file(
                    root,
                    declared.parent_bundle(),
                    riffdb_contract_ir::MAX_BUNDLE_BYTES,
                )?;
                let parent = ContractBundle::decode(&parent_bytes).map_err(|_| {
                    lock_diagnostic(
                        Path::new(declared.parent_bundle()),
                        riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
                    )
                })?;
                if parent.contract_version() == parent_ref.contract_version()
                    && parent.bundle_hash() == parent_ref.bundle_hash()
                {
                    matching_parent = Some(declared);
                    break;
                }
            }
            let declared = matching_parent.ok_or_else(|| {
                lock_diagnostic(
                    Path::new(DEFAULT_LOCK_PATH),
                    riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
                )
            })?;
            let parent_bytes = read_workspace_file(
                root,
                declared.parent_bundle(),
                riffdb_contract_ir::MAX_BUNDLE_BYTES,
            )?;
            let parent = ContractBundle::decode(&parent_bytes).map_err(|_| {
                lock_diagnostic(
                    Path::new(declared.parent_bundle()),
                    riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
                )
            })?;
            let migration_source = read_workspace_text(
                root,
                declared.source(),
                riffdb_contract_ir::MAX_MIGRATION_SOURCE_BYTES_V1,
            )?;
            let (candidate, _) =
                riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                    &contract_source,
                    &migration_source,
                    &parent,
                )
                .map_err(|error| match error.source() {
                    riffdb_contract_compiler::MigrationSuccessorErrorSource::Contract => {
                        contract_diagnostic(
                            source.contract().source(),
                            &contract_source,
                            error.error(),
                        )
                    }
                    riffdb_contract_compiler::MigrationSuccessorErrorSource::Migration => {
                        contract_diagnostic(declared.source(), &migration_source, error.error())
                    }
                })?;
            candidate
        }
    } else if let Some(OfflineMigrationParent {
        declaration,
        bundle: parent,
        migration_source,
    }) = offline_migration_parent(root, &source)?
    {
        let (candidate, _) =
            riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                &contract_source,
                &migration_source,
                &parent,
            )
            .map_err(|error| match error.source() {
                riffdb_contract_compiler::MigrationSuccessorErrorSource::Contract => {
                    contract_diagnostic(source.contract().source(), &contract_source, error.error())
                }
                riffdb_contract_compiler::MigrationSuccessorErrorSource::Migration => {
                    contract_diagnostic(declaration.source(), &migration_source, error.error())
                }
            })?;
        candidate
    } else {
        compile_contract_source(&contract_source).map_err(|error| {
            contract_diagnostic(source.contract().source(), &contract_source, &error)
        })?
    };
    let mut migration_inputs = Vec::with_capacity(source.migrations().len());
    let mut migration_outputs = Vec::with_capacity(source.migrations().len());
    let mut migration_parents = Vec::with_capacity(source.migrations().len());
    let mut discovered_ancestry = extra_ancestry.to_vec();
    for declared in source.migrations() {
        let parent_bytes = read_workspace_file(
            root,
            declared.parent_bundle(),
            riffdb_contract_ir::MAX_BUNDLE_BYTES,
        )?;
        let parent = ContractBundle::decode(&parent_bytes).map_err(|_| {
            lock_diagnostic(
                Path::new(declared.parent_bundle()),
                riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
            )
        })?;
        migration_parents.push(parent.clone());
        if let Some(grandparent) = parent.parent() {
            discovered_ancestry.push(riffdb_query_module::LockedContractLineageAncestor::new(
                grandparent.contract_version(),
                grandparent.bundle_hash(),
            ));
        }
        let migration_source = read_workspace_text(
            root,
            declared.source(),
            riffdb_contract_ir::MAX_MIGRATION_SOURCE_BYTES_V1,
        )?;
        let migration = compile_migration_source(&migration_source, &parent, &contract)
            .map_err(|error| contract_diagnostic(declared.source(), &migration_source, &error))?;
        let artifact_path = format!(
            "generated/migrations/{}-to-{}.riffdb.migration.bundle",
            parent.contract_version().get(),
            contract.contract_version().get(),
        );
        migration_inputs.push(
            ApplicationMigrationLockInput::new(
                declared.source(),
                migration_source.as_bytes(),
                declared.parent_bundle(),
                &parent,
                &artifact_path,
                &migration,
            )
            .map_err(|error| lock_diagnostic(Path::new(DEFAULT_LOCK_PATH), error.kind()))?,
        );
        migration_outputs.push((artifact_path, migration.canonical_bytes().to_vec()));
    }
    if let Ok(default_lock_path) = workspace_lock_path(root, None)
        && let Ok(existing_bytes) = read_bounded(
            &default_lock_path,
            riffdb_query_module::MAX_APPLICATION_LOCK_BYTES,
        )
        && let Ok(existing_lock) = ApplicationLock::decode_canonical(&existing_bytes)
        && existing_lock.contract_lineage() == contract.lineage().as_str()
    {
        for ancestor in existing_lock.contract_lineage_ancestry() {
            if ancestor.version() < contract.contract_version() {
                discovered_ancestry.push(*ancestor);
            }
        }
        if existing_lock.contract_version() < contract.contract_version() {
            discovered_ancestry.push(riffdb_query_module::LockedContractLineageAncestor::new(
                existing_lock.contract_version(),
                existing_lock.contract_bundle_hash(),
            ));
        }
    }
    let mut policy_warnings = selector_warnings(&contract_source, &contract)
        .into_iter()
        .map(|(span, warning)| LocatedPolicyWarning {
            path: source.contract().source().to_owned(),
            start: span.start(),
            end: span.end(),
            warning,
        })
        .collect::<Vec<_>>();
    let mut modules = Vec::with_capacity(source.query_modules().len());
    let mut python_query_sources = Vec::new();
    for declared in source.query_modules() {
        let mut queries = Vec::with_capacity(declared.queries().len());
        for query in declared.queries() {
            let query_source = read_workspace_text(root, query.source(), 1_048_576)?;
            python_query_sources.push((
                query.name().to_owned(),
                query.source().to_owned(),
                query_source.clone(),
            ));
            queries.push(
                NamedQuerySource::new(query.name(), query_source)
                    .map_err(|_| ScaffoldError::CompileQuery)?,
            );
        }
        let candidate = QueryModuleCandidate::new(
            QueryModuleName::new(declared.name()).map_err(|_| ScaffoldError::CompileQuery)?,
            QueryModuleVersion::new(declared.version()).ok_or(ScaffoldError::CompileQuery)?,
            queries,
        )
        .map_err(|_| ScaffoldError::CompileQuery)?;
        let module = compile_query_module_with_workspace_lineage(
            root,
            candidate,
            &contract,
            &migration_parents,
        )
        .map_err(|error| {
            if error.query_name().is_none()
                && error.kind() == riffdb_query_module::QueryModuleErrorKind::InvalidName
            {
                return query_module_name_diagnostic(source_path, declared.name(), &error);
            }
            let path = error.query_name().and_then(|name| {
                declared
                    .queries()
                    .iter()
                    .find(|query| query.name() == name)
                    .map(|query| query.source())
            });
            query_diagnostic(path.unwrap_or("riffdb/queries"), &error)
        })?;
        let query_sources =
            &python_query_sources[python_query_sources.len() - declared.queries().len()..];
        for (name, path, text) in query_sources {
            if let Some(query) = module.query(name) {
                add_query_policy_warnings(&mut policy_warnings, &contract, query, path, text);
            }
        }
        modules.push(module);
    }
    let index_warnings =
        redundant_primary_key_index_warnings(source.contract().source(), &contract, &modules);
    let contract_notes = nullable_field_coalesce_notes(source.contract().source(), &contract);
    let mut reactive_modules = Vec::with_capacity(source.reactive_modules().len());
    let mut reactive_outputs = Vec::with_capacity(source.reactive_modules().len());
    for declared in source.reactive_modules() {
        let reactive_source = read_workspace_text(root, declared.source(), 1_048_576)?;
        let module = compile_reactive_source(&reactive_source, &contract, &modules)
            .map_err(|error| reactive_compile_error(declared.source(), &reactive_source, error))?;
        if module.name() != declared.name() || module.version() != declared.version() {
            return Err(ScaffoldError::IdentityMismatch);
        }
        let path = format!(
            "generated/reactive/{}.riffdb.reactive.module",
            declared.name()
        );
        reactive_outputs.push((path, module.canonical_bytes().to_vec()));
        reactive_modules.push(module);
    }
    let exact = if matches!(
        source.schema(),
        riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V4
            | riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V5
            | riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V6
            | riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7
    ) {
        source.exact_manifest_v2(&contract, &modules, &reactive_modules)
    } else {
        source.exact_manifest(&contract, &modules)
    }
    .map_err(|error| application_source_diagnostic(source_path, error))?;
    for role in source.roles() {
        let tenant = match role.tenant_scope() {
            ApplicationSourceTenantScope::Global => None,
            ApplicationSourceTenantScope::Tenant => {
                Some(TenantId::new("application-check").map_err(|_| ScaffoldError::CompileRole)?)
            }
        };
        let compiled_role = if matches!(
            source.schema(),
            riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V4
                | riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V5
                | riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V6
                | riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7
        ) {
            compile_application_role_v2(
                &exact,
                role.name(),
                tenant,
                &contract,
                &modules,
                &reactive_modules,
            )
        } else {
            compile_application_role(&exact, role.name(), tenant, &contract, &modules)
        };
        compiled_role.map_err(|error| role_diagnostic(source_path, role.name(), &error))?;
    }
    let [module] = modules.as_slice() else {
        return Err(ScaffoldError::Manifest);
    };
    let query_report = survey_queries(module);
    let role_coverage = survey_role_coverage(source_path, &source, &contract, module);
    let mut outputs = vec![(
        EXACT_MANIFEST_PATH.to_owned(),
        exact.canonical_bytes().to_vec(),
    )];
    let runtime_operation_catalog = if include_runtime_operation_catalog {
        Some(
            render_application_operation_catalog(&exact, module, &contract, &reactive_modules)?
                .into_bytes(),
        )
    } else {
        None
    };
    for (surface, path) in source.generation().declared() {
        let bytes = match surface {
            riffdb_query_module::GeneratedApplicationSurface::Rust => {
                generate_rust_application_client(module, &contract, &reactive_modules).into_bytes()
            }
            riffdb_query_module::GeneratedApplicationSurface::Go => {
                generate_go_application_client(module, &contract, &reactive_modules).into_bytes()
            }
            riffdb_query_module::GeneratedApplicationSurface::TypeScript => {
                generate_typescript_application_client(module, &contract, &reactive_modules)
                    .into_bytes()
            }
            riffdb_query_module::GeneratedApplicationSurface::Python => {
                generate_python_application_client(module, &contract, &reactive_modules)
                    .map_err(|error| {
                        python_generation_diagnostic(
                            source.contract().source(),
                            &contract_source,
                            &python_query_sources,
                            &error,
                        )
                    })?
                    .into_bytes()
            }
            riffdb_query_module::GeneratedApplicationSurface::Mcp => {
                match runtime_operation_catalog.as_ref() {
                    Some(catalog) => catalog.clone(),
                    None => render_application_operation_catalog(
                        &exact,
                        module,
                        &contract,
                        &reactive_modules,
                    )?
                    .into_bytes(),
                }
            }
        };
        outputs.push((path.to_owned(), bytes));
    }
    if lock_v3 {
        outputs.push((
            CONTRACT_BUNDLE_ARTIFACT_PATH.to_owned(),
            contract.canonical_bytes().to_vec(),
        ));
    }
    outputs.extend(reactive_outputs);
    let artifacts = outputs
        .iter()
        .map(|(path, bytes)| {
            let kind = if path == EXACT_MANIFEST_PATH {
                GeneratedApplicationArtifactKind::Manifest
            } else if path == CONTRACT_BUNDLE_ARTIFACT_PATH {
                GeneratedApplicationArtifactKind::ContractBundle
            } else if path.ends_with(".riffdb.reactive.module") {
                GeneratedApplicationArtifactKind::ReactiveModule
            } else {
                source
                    .generation()
                    .declared()
                    .find_map(|(surface, declared_path)| {
                        (declared_path == path).then(|| surface.artifact_kind())
                    })
                    .ok_or(ScaffoldError::ApplicationLock)?
            };
            GeneratedApplicationArtifact::new(kind, path.clone(), bytes)
                .map_err(|error| lock_diagnostic(Path::new(DEFAULT_LOCK_PATH), error.kind()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let lock = if source.schema() == riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7 {
        if preserve_v8 {
            ApplicationLock::compile_v8(
                &source,
                &exact,
                &contract,
                &modules,
                &reactive_modules,
                &artifacts,
                &migration_inputs,
            )
        } else {
            ApplicationLock::compile_v9(
                &source,
                &exact,
                &contract,
                &modules,
                &reactive_modules,
                &artifacts,
                &migration_inputs,
                &discovered_ancestry,
            )
        }
    } else if source.schema() == riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V6 {
        ApplicationLock::compile_v7(
            &source,
            &exact,
            &contract,
            &modules,
            &reactive_modules,
            &artifacts,
            &migration_inputs,
        )
    } else if source.schema() == riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V5 {
        ApplicationLock::compile_v6(
            &source,
            &exact,
            &contract,
            &modules,
            &reactive_modules,
            &artifacts,
            &migration_inputs,
        )
    } else if source.schema() == riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V4 {
        ApplicationLock::compile_v5(
            &source,
            &exact,
            &contract,
            &modules,
            &reactive_modules,
            &artifacts,
            &migration_inputs,
        )
    } else if source.schema() == riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V3 {
        ApplicationLock::compile_v4(
            &source,
            &exact,
            &contract,
            &modules,
            &artifacts,
            &migration_inputs,
        )
    } else if lock_v3 {
        ApplicationLock::compile_v3(&source, &exact, &contract, &modules, &artifacts)
    } else {
        ApplicationLock::compile(&source, &exact, &contract, &modules, &artifacts)
    }
    .map_err(|error| lock_diagnostic(Path::new(DEFAULT_LOCK_PATH), error.kind()))?;
    outputs.extend(migration_outputs);
    Ok(CompiledSymbolicApplication {
        lock,
        outputs,
        runtime_operation_catalog,
        queries: query_report,
        role_coverage,
        policy_warnings,
        index_warnings,
        contract_notes,
    })
}

fn nullable_field_coalesce_notes(contract_path: &str, contract: &ContractBundle) -> Vec<String> {
    use riffdb_contract_ir::{BinaryOperator, ExpressionKind, Instruction, ValueTypeTag};

    const MAX_COALESCE_NOTES: usize = 32;
    let schema = contract.schema();
    let mut notes = Vec::new();
    for command in contract.commands() {
        let expressions = command.expressions();
        let bindings = command.bindings();
        let input_record = command.input().record();
        let mut inspect_instructions = |instructions: &[Instruction]| {
            for instruction in instructions {
                if notes.len() >= MAX_COALESCE_NOTES {
                    return;
                }
                let Instruction::SetField {
                    binding,
                    field,
                    value,
                    ..
                } = instruction
                else {
                    continue;
                };
                let Some(expr) = expressions.get(*value) else {
                    continue;
                };
                let ExpressionKind::Binary {
                    operator: BinaryOperator::Coalesce,
                    left,
                    right,
                } = expr.kind()
                else {
                    continue;
                };
                let Some(ExpressionKind::InputField(input_field_id)) =
                    expressions.get(*left).map(|node| node.kind())
                else {
                    continue;
                };
                let Some(ExpressionKind::BoundField {
                    binding: rhs_binding,
                    field: rhs_field,
                }) = expressions.get(*right).map(|node| node.kind())
                else {
                    continue;
                };
                if rhs_binding != binding || rhs_field != field {
                    continue;
                }
                let Some(input_field) = input_record.field(*input_field_id) else {
                    continue;
                };
                if input_field.value_type().tag() != ValueTypeTag::Optional {
                    continue;
                }
                let Some(binding_plan) = bindings.get(binding.get() as usize) else {
                    continue;
                };
                let Some(entity) = schema.entity(binding_plan.entity_type()) else {
                    continue;
                };
                let Some(entity_field) = entity.record().field(*field) else {
                    continue;
                };
                if entity_field.value_type().tag() != ValueTypeTag::Optional {
                    continue;
                }
                let note = format!(
                    "{contract_path}: note: command `{}` coalesces optional input `{}` into nullable field `{}.{}` with `??`, which preserves or replaces but cannot clear `{}` to null; consider `input {}: patch<...>` with `set {}.{} = apply_patch({}, {}.{})` (see docs/contracts/COMMAND-INVARIANT-COOKBOOK.md#preserve-replace-and-clear-nullable-fields-in-one-atomic-command)",
                    command.name(),
                    input_field.name(),
                    entity.name(),
                    entity_field.name(),
                    entity_field.name(),
                    input_field.name(),
                    binding_plan.name(),
                    entity_field.name(),
                    input_field.name(),
                    binding_plan.name(),
                    entity_field.name(),
                );
                if !notes.contains(&note) {
                    notes.push(note);
                }
            }
        };
        inspect_instructions(command.instructions());
        for decision in command.decisions() {
            for arm in decision.when_arms() {
                inspect_instructions(arm.action().instructions());
            }
            inspect_instructions(decision.else_action().instructions());
        }
    }
    notes
}

fn redundant_primary_key_index_warnings(
    contract_path: &str,
    contract: &ContractBundle,
    modules: &[riffdb_query_module::QueryModule],
) -> Vec<String> {
    use riffdb_contract_ir::{ExpressionKind, IndexFieldEncodingV1};
    use std::collections::BTreeSet;

    let mut required_for_ineligible_query: BTreeSet<(
        riffdb_types::EntityTypeId,
        riffdb_types::IndexId,
    )> = BTreeSet::new();
    let schema = contract.schema();

    let mut inspect_program = |program: &riffdb_query_module::QueryAccessProgramV1,
                               family_ineligible: bool| {
        for step in program.steps() {
            let Some(index_id) = step.internal_index_id() else {
                continue;
            };
            let entity_id = step.internal_entity_id();
            let Some(entity) = schema.entity(entity_id) else {
                continue;
            };
            let pk_field_names: BTreeSet<&str> = entity
                .primary_key_fields()
                .iter()
                .filter_map(|fid| entity.record().field(*fid).map(|field| field.name()))
                .collect();
            let has_non_pk_predicate = step
                .predicate_fields()
                .iter()
                .any(|field| !pk_field_names.contains(field.as_str()));
            let has_in_predicate = step.predicates().iter().any(|predicate| {
                matches!(
                    predicate.operator(),
                    riffdb_query_module::QueryPredicateOperator::In
                )
            });
            let is_non_index_range = !matches!(
                step.access(),
                riffdb_query_module::QueryAccessKind::Index { .. }
            );
            if family_ineligible || has_non_pk_predicate || has_in_predicate || is_non_index_range {
                required_for_ineligible_query.insert((entity_id, index_id));
            }
        }
    };

    for module in modules {
        for query in module.queries() {
            match query.plan() {
                CompiledNamedQueryPlan::OperationalV1(family) => {
                    let multi = family.members().len() > 1;
                    for member in family.members() {
                        inspect_program(member.program(), multi);
                    }
                }
                CompiledNamedQueryPlan::OrderFamilyV1(family) => {
                    let multi = family.members().len() > 1;
                    for member in family.members() {
                        inspect_program(member.program(), multi);
                    }
                }
                plan => inspect_program(plan.representative_program(), false),
            }
        }
    }

    let mut warnings = Vec::new();
    for entity in schema.entities() {
        let pk = entity.primary_key_fields();
        if pk.len() < 2 {
            continue;
        }
        let Some(aggregate) = schema
            .aggregates()
            .iter()
            .find(|aggregate| aggregate.owns(entity.id()))
        else {
            continue;
        };
        let Some(partition_node) = aggregate
            .keys()
            .expressions()
            .get(aggregate.keys().partition_expression())
        else {
            continue;
        };
        let ExpressionKind::SchemaField {
            entity_type: partition_entity_id,
            field: partition_field_id,
        } = partition_node.kind()
        else {
            continue;
        };
        let Some(partition_field_name) = schema
            .entity(*partition_entity_id)
            .and_then(|partition_entity| partition_entity.record().field(*partition_field_id))
            .map(|field| field.name())
        else {
            continue;
        };
        let Some(entity_partition_field_id) = entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == partition_field_name)
            .map(|field| field.id())
        else {
            continue;
        };

        for index in entity.indexes() {
            if !index.cover_fields().is_empty() {
                continue;
            }
            if !index
                .encodings()
                .iter()
                .all(|encoding| matches!(encoding, IndexFieldEncodingV1::Canonical))
            {
                continue;
            }
            let is_unique = schema
                .unique_keys()
                .iter()
                .any(|key| key.source_entity() == entity.id() && key.index_id() == index.id());
            if is_unique {
                continue;
            }
            let fields = index.fields();
            // `PrimaryKeyRange` requires `order by` to match the entire
            // remaining primary-key suffix (`crates/riffdb-query-compiler/src/lib.rs`).
            // Strict primary-key prefixes (e.g., `(org_id, seq)` on
            // `key (org_id, seq, part)`) can serve shorter `order by` prefixes
            // that `PrimaryKeyRange` declines and therefore are NOT redundant.
            if fields != pk {
                continue;
            }
            if required_for_ineligible_query.contains(&(entity.id(), index.id())) {
                continue;
            }
            let Some(partition_pos) = fields
                .iter()
                .position(|field_id| *field_id == entity_partition_field_id)
            else {
                continue;
            };
            let suffix = &fields[partition_pos + 1..];
            if suffix.is_empty() {
                continue;
            }
            let suffix_is_fixed_width_ordered = suffix.iter().all(|field_id| {
                entity.record().field(*field_id).is_some_and(|field| {
                    riffdb_query_module::is_primary_key_range_ordered_scalar(
                        field.value_type().tag(),
                    )
                })
            });
            if !suffix_is_fixed_width_ordered {
                continue;
            }
            let field_names = fields
                .iter()
                .filter_map(|field_id| entity.record().field(*field_id).map(|field| field.name()))
                .collect::<Vec<_>>()
                .join(", ");
            warnings.push(format!(
                "{contract_path}: warning: entity `{}` index `{}` ({field_names}) duplicates the fixed-width primary key already served directly by PrimaryKeyRange (ADR-0452) and can be removed unless covering fields are needed",
                entity.name(),
                index.name(),
            ));
        }
    }
    warnings
}

fn add_query_policy_warnings(
    warnings: &mut Vec<LocatedPolicyWarning>,
    contract: &ContractBundle,
    query: &CompiledNamedQuery,
    path: &str,
    source: &str,
) {
    if contract.row_policies().is_empty() {
        return;
    }
    let Ok(document) = riffdb_riffql_syntax::parse_query(source) else {
        return;
    };
    let first = warnings.len();
    let mut inspect = |program: &riffdb_query_module::QueryAccessProgramV1| {
        for step in program.steps() {
            let Some(index) = step.internal_index_id() else {
                continue;
            };
            let Some(binding) = document
                .body
                .bindings
                .iter()
                .find(|binding| binding.name.value.as_str() == step.binding())
            else {
                continue;
            };
            let Some(warning) = scan_warning(
                contract,
                step.internal_entity_id(),
                index,
                riffdb_contract_ir::RowPolicyOperationV1::Read,
                |field, _| step.has_equality_predicate(field),
            ) else {
                continue;
            };
            let located = LocatedPolicyWarning {
                path: path.to_owned(),
                start: binding.cardinality.span.start,
                end: binding.predicate.span.end,
                warning,
            };
            if !warnings[first..].contains(&located) {
                warnings.push(located);
            }
        }
    };
    match query.plan() {
        CompiledNamedQueryPlan::OperationalV1(family) => {
            for member in family.members() {
                inspect(member.program());
            }
        }
        CompiledNamedQueryPlan::OrderFamilyV1(family) => {
            for member in family.members() {
                inspect(member.program());
            }
        }
        plan => inspect(plan.representative_program()),
    }
}

impl std::error::Error for ScaffoldError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl ScaffoldError {
    pub(crate) fn diagnostics(&self) -> Option<&AuthoringDiagnostics> {
        match self {
            Self::Authoring(diagnostics) => Some(diagnostics),
            _ => None,
        }
    }
}

impl From<io::Error> for ScaffoldError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

fn application_source_diagnostic(
    path: &Path,
    error: riffdb_query_module::ApplicationSourceError,
) -> ScaffoldError {
    diagnostic_path(path)
        .and_then(|path| AuthoringDiagnostics::from_application_source_error(path, &error).ok())
        .map_or(ScaffoldError::ApplicationSource, ScaffoldError::Authoring)
}

fn lock_diagnostic(
    path: &Path,
    kind: riffdb_query_module::ApplicationLockErrorKind,
) -> ScaffoldError {
    diagnostic_path(path)
        .and_then(|path| AuthoringDiagnostics::from_lock(path, kind).ok())
        .map_or(ScaffoldError::ApplicationLock, ScaffoldError::Authoring)
}

fn lock_diagnostic_detail(
    path: &Path,
    kind: riffdb_query_module::ApplicationLockErrorKind,
    detail: &str,
    help: String,
) -> ScaffoldError {
    diagnostic_path(path)
        .and_then(|path| {
            AuthoringDiagnostics::from_lock_detail(path, kind, Some(detail), Some(help)).ok()
        })
        .map_or(ScaffoldError::ApplicationLock, ScaffoldError::Authoring)
}

/// The repair the drift diagnostic recommends; a test parses it with the real CLI.
const LOCKED_GENERATE_REPAIR: &str = "riffdb application generate --locked";

fn lock_output_drift_diagnostic(lock_path: &Path, artifact_path: &str) -> ScaffoldError {
    let version = env!("CARGO_PKG_VERSION");
    lock_diagnostic_detail(
        lock_path,
        riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
        &format!(
            "generated file `{artifact_path}` on disk does not match `riffdb.application.lock.json` (checked by riffdb v{version})"
        ),
        format!(
            "run `{LOCKED_GENERATE_REPAIR}` to restore `{artifact_path}` from the lock, or `riffdb application lock --write` to update the lock (active CLI is v{version}; check `which riffdb` if you expected a different CLI version; note that `riffdb.toml` database aliases are not part of the lock)"
        ),
    )
}

fn lock_bundle_decode_diagnostic(lock_path: &Path, bundle_path: &str) -> ScaffoldError {
    let version = env!("CARGO_PKG_VERSION");
    lock_diagnostic_detail(
        lock_path,
        riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
        &format!(
            "pinned contract bundle `{bundle_path}` cannot be decoded by riffdb v{version} (CLI version mismatch)"
        ),
        format!(
            "the pinned contract bundle `{bundle_path}` was written by a different `riffdb` CLI version than active v{version}; check `which riffdb` and `riffdb --version` for a stale binary in `~/.local/bin` or `PATH`, or run `riffdb application lock --write` to re-lock with v{version}"
        ),
    )
}

fn lock_drift_diagnostic(
    lock_path: &Path,
    decoded: &ApplicationLock,
    compiled: &ApplicationLock,
) -> ScaffoldError {
    let (detail, help) = describe_lock_drift(decoded, compiled);
    lock_diagnostic_detail(
        lock_path,
        riffdb_query_module::ApplicationLockErrorKind::IdentityMismatch,
        &detail,
        help,
    )
}

fn describe_lock_drift(decoded: &ApplicationLock, compiled: &ApplicationLock) -> (String, String) {
    let version = env!("CARGO_PKG_VERSION");
    let Ok(locked_json) = serde_json::from_slice::<serde_json::Value>(decoded.canonical_bytes())
    else {
        return (
            format!("lock contents do not match compiled output from riffdb v{version}"),
            format!(
                "run `riffdb application lock --write` to update the lock (active CLI is v{version})"
            ),
        );
    };
    let Ok(compiled_json) = serde_json::from_slice::<serde_json::Value>(compiled.canonical_bytes())
    else {
        return (
            format!("lock contents do not match compiled output from riffdb v{version}"),
            format!(
                "run `riffdb application lock --write` to update the lock (active CLI is v{version})"
            ),
        );
    };
    describe_lock_drift_json(&locked_json, &compiled_json)
}

fn describe_lock_drift_json(
    locked_json: &serde_json::Value,
    compiled_json: &serde_json::Value,
) -> (String, String) {
    let version = env!("CARGO_PKG_VERSION");

    if locked_json
        .get("contract")
        .and_then(|c| c.get("source_hash"))
        != compiled_json
            .get("contract")
            .and_then(|c| c.get("source_hash"))
        || locked_json.get("contract").and_then(|c| c.get("lineage"))
            != compiled_json.get("contract").and_then(|c| c.get("lineage"))
        || locked_json.get("contract").and_then(|c| c.get("version"))
            != compiled_json.get("contract").and_then(|c| c.get("version"))
    {
        return (
            "contract source hash or version does not match `riffdb.application.lock.json`".to_owned(),
            "the contract file (`riffdb/contract.riff`) changed since the lock was written; run `riffdb application lock --write` (and `riffdb generate`) to update the lock".to_owned(),
        );
    }

    let locked_queries = extract_query_source_hashes(locked_json);
    let compiled_queries = extract_query_source_hashes(compiled_json);
    if locked_queries != compiled_queries {
        let changed_query = compiled_queries
            .iter()
            .find(|(name, hash)| locked_queries.get(*name) != Some(*hash))
            .map(|(name, _)| *name)
            .or_else(|| {
                locked_queries
                    .keys()
                    .find(|name| !compiled_queries.contains_key(*name))
                    .copied()
            })
            .unwrap_or("unknown");
        return (
            format!(
                "query `{changed_query}` source hash does not match `riffdb.application.lock.json`"
            ),
            format!(
                "query `{changed_query}` in `riffdb/queries/` changed since the lock was written; run `riffdb application lock --write` (and `riffdb generate`) to update the lock"
            ),
        );
    }

    if locked_json.get("source_hash") != compiled_json.get("source_hash") {
        if locked_json.get("roles") != compiled_json.get("roles") {
            return (
                "`roles` in `riffdb.application.json` do not match `riffdb.application.lock.json`".to_owned(),
                "`riffdb.application.json` roles changed since the lock was written; run `riffdb application lock --write` to update the lock, or declare a role per target environment in `riffdb.application.json` and pass `riffdb application deploy --environment <ENV>` to select it (note: `riffdb.toml` database aliases are not part of the lock)".to_owned(),
            );
        }
        return (
            "`riffdb.application.json` source_hash does not match `riffdb.application.lock.json`".to_owned(),
            "`riffdb.application.json` was modified since the lock was written; run `riffdb application lock --write` to update the lock (note: `riffdb.toml` database aliases are not part of the lock)".to_owned(),
        );
    }

    let mut drifted_section = "compiled artifact hashes".to_owned();
    if let (Some(locked_artifacts), Some(compiled_artifacts)) = (
        locked_json
            .get("artifacts")
            .and_then(serde_json::Value::as_array),
        compiled_json
            .get("artifacts")
            .and_then(serde_json::Value::as_array),
    ) {
        for compiled_art in compiled_artifacts {
            let path = compiled_art.get("path").and_then(serde_json::Value::as_str);
            let hash = compiled_art
                .get("content_hash")
                .and_then(serde_json::Value::as_str);
            if let Some(path) = path {
                let locked_hash = locked_artifacts
                    .iter()
                    .find(|item| item.get("path").and_then(serde_json::Value::as_str) == Some(path))
                    .and_then(|item| item.get("content_hash"))
                    .and_then(serde_json::Value::as_str);
                if locked_hash != hash {
                    drifted_section = format!("generated artifact `{path}`");
                    break;
                }
            }
        }
    }
    if locked_json.get("contract") != compiled_json.get("contract") {
        drifted_section = "compiled contract bundle".to_owned();
    } else if locked_json.get("modules") != compiled_json.get("modules") {
        drifted_section = "compiled query module plans".to_owned();
    } else if locked_json.get("reactive_modules") != compiled_json.get("reactive_modules") {
        drifted_section = "compiled reactive modules".to_owned();
    }

    (
        format!(
            "all source hashes match, but {drifted_section} produced by riffdb v{version} differs from `riffdb.application.lock.json` (CLI version mismatch)"
        ),
        format!(
            "source files (`riffdb.application.json`, contract, and queries) match the lock, which indicates `riffdb` CLI version drift (active CLI is v{version}); check `which riffdb` and `riffdb --version` for a stale binary in `~/.local/bin` or `PATH`, or run `riffdb application lock --write` to re-lock with v{version} (note: `riffdb.toml` database aliases are not part of the lock)"
        ),
    )
}

fn extract_query_source_hashes(
    lock_json: &serde_json::Value,
) -> std::collections::BTreeMap<&str, &str> {
    let mut map = std::collections::BTreeMap::new();
    if let Some(modules) = lock_json
        .get("modules")
        .and_then(serde_json::Value::as_array)
    {
        for module in modules {
            if let Some(queries) = module.get("queries").and_then(serde_json::Value::as_array) {
                for query in queries {
                    if let (Some(name), Some(hash)) = (
                        query.get("name").and_then(serde_json::Value::as_str),
                        query.get("source_hash").and_then(serde_json::Value::as_str),
                    ) {
                        map.insert(name, hash);
                    }
                }
            }
        }
    }
    if let Some(reactive_modules) = lock_json
        .get("reactive_modules")
        .and_then(serde_json::Value::as_array)
    {
        for module in reactive_modules {
            if let (Some(name), Some(hash)) = (
                module.get("name").and_then(serde_json::Value::as_str),
                module
                    .get("source_hash")
                    .and_then(serde_json::Value::as_str),
            ) {
                map.insert(name, hash);
            }
        }
    }
    map
}

fn contract_diagnostic(
    path: &str,
    source: &str,
    error: &riffdb_contract_compiler::CompilationError,
) -> ScaffoldError {
    contract_authoring_diagnostics(path, source, error)
        .map_or(ScaffoldError::CompileContract, ScaffoldError::Authoring)
}

/// Converts one compiler-owned contract failure through the exact authoring
/// diagnostic path shared by push/check and the local LSP surface.
pub(crate) fn contract_authoring_diagnostics(
    path: &str,
    source: &str,
    error: &riffdb_contract_compiler::CompilationError,
) -> Option<AuthoringDiagnostics> {
    AuthoringSourcePath::new(path)
        .ok()
        .and_then(|path| AuthoringDiagnostics::from_contract(path, error).ok())
        .and_then(|diagnostics| diagnostics.with_source_snapshot(source).ok())
}

fn query_diagnostic(path: &str, error: &riffdb_query_module::QueryModuleError) -> ScaffoldError {
    AuthoringSourcePath::new(path)
        .ok()
        .and_then(|path| AuthoringDiagnostics::from_query_module(path, error).ok())
        .map_or(ScaffoldError::CompileQuery, ScaffoldError::Authoring)
}

fn generated_lineage_dir(root: &Path) -> PathBuf {
    root.join("generated").join("lineage")
}

fn lineage_cache_dir(root: &Path, lineage: &str) -> PathBuf {
    root.join(".riffdb").join("lineage").join(lineage)
}

pub(crate) fn workspace_lineage_search_dirs(root: &Path, lineage: &str) -> [PathBuf; 4] {
    [
        generated_lineage_dir(root),
        generated_lineage_dir(root).join(lineage),
        root.join("riffdb").join("lineage"),
        lineage_cache_dir(root, lineage),
    ]
}

fn find_lineage_source_matching(
    root: &Path,
    lineage: &str,
    version: u64,
    expected_source_hash: riffdb_types::SourceHash,
) -> Option<Vec<u8>> {
    for dir in workspace_lineage_search_dirs(root, lineage) {
        let path = dir.join(format!("v{version}.riff"));
        if let Ok(bytes) = read_bounded(&path, 1_048_576)
            && hash_source(&bytes) == expected_source_hash
        {
            return Some(bytes);
        }
    }
    None
}

fn cache_current_contract_source(source_path: &Path, root: &Path, version: u64) {
    let Ok(contract_source) = application_contract_source(source_path) else {
        return;
    };
    // Persist the current contract source in version-controlled `generated/lineage/`
    // starting at v1 so a teammate checking out v1 without `.riffdb/` who upgrades
    // directly to v2 retains `v1.riff` for `riffdb dev` lineage replay without
    // creating `.riffdb/` during offline locking.
    let gen_dir = generated_lineage_dir(root);
    if fs::create_dir_all(&gen_dir).is_ok() {
        let _ = atomic_write_absolute(
            &gen_dir.join(format!("v{version}.riff")),
            contract_source.as_bytes(),
        );
    }
}

fn archive_compiled_migrations(
    root: &Path,
    compiled: &CompiledSymbolicApplication,
    target_version: u64,
) {
    if compiled.lock.migrations().is_empty() {
        return;
    }
    let gen_dir = generated_lineage_dir(root);
    if fs::create_dir_all(&gen_dir).is_err() {
        return;
    }
    for entry in compiled.lock.migrations() {
        let from_ver = entry.parent_version().get();
        if let Ok(source_bytes) = read_workspace_file(
            root,
            entry.source_path(),
            riffdb_contract_ir::MAX_MIGRATION_SOURCE_BYTES_V1,
        ) {
            let _ = atomic_write_absolute(
                &gen_dir.join(format!("v{from_ver}-to-v{target_version}.riffm")),
                &source_bytes,
            );
        }
        if let Some((_, bundle_bytes)) = compiled
            .outputs
            .iter()
            .find(|(path, _)| path == entry.migration_artifact_path())
        {
            let _ = atomic_write_absolute(
                &gen_dir.join(format!(
                    "v{from_ver}-to-v{target_version}.riffdb.migration.bundle"
                )),
                bundle_bytes,
            );
        }
        let parent_dest = gen_dir.join(format!("v{from_ver}.riffdb.contract.bundle"));
        if !parent_dest.is_file()
            && let Ok(parent_bytes) = read_workspace_file(
                root,
                entry.parent_artifact_path(),
                riffdb_contract_ir::MAX_BUNDLE_BYTES,
            )
        {
            let _ = atomic_write_absolute(&parent_dest, &parent_bytes);
        }
    }
}

fn archive_existing_contract_bundle(root: &Path, lineage: &str, next_version: u64) {
    if next_version <= 1 {
        return;
    }
    let gen_dir = generated_lineage_dir(root);
    let cache_dir = lineage_cache_dir(root, lineage);

    // Promote any earlier local-cache lineage artifacts into version-controlled
    // `generated/lineage/` so fresh checkouts and CI never lose prior lineage.
    for version in 1..next_version {
        let bundle_name = format!("v{version}.riffdb.contract.bundle");
        let gen_bundle = gen_dir.join(&bundle_name);
        if !gen_bundle.is_file()
            && let Ok(bytes) = read_bounded(
                &cache_dir.join(&bundle_name),
                riffdb_contract_ir::MAX_BUNDLE_BYTES,
            )
            && fs::create_dir_all(&gen_dir).is_ok()
        {
            let _ = atomic_write_absolute(&gen_bundle, &bytes);
        }
        let source_name = format!("v{version}.riff");
        let gen_source = gen_dir.join(&source_name);
        if !gen_source.is_file()
            && let Ok(bytes) = read_bounded(&cache_dir.join(&source_name), 1_048_576)
            && fs::create_dir_all(&gen_dir).is_ok()
        {
            let _ = atomic_write_absolute(&gen_source, &bytes);
        }
    }

    let Ok(bytes) = read_workspace_file(
        root,
        CONTRACT_BUNDLE_ARTIFACT_PATH,
        riffdb_contract_ir::MAX_BUNDLE_BYTES,
    ) else {
        return;
    };
    let Ok(existing) = ContractBundle::decode(&bytes) else {
        return;
    };
    let existing_version = existing.contract_version().get();
    if existing.lineage().as_str() != lineage || existing_version >= next_version {
        return;
    }
    if fs::create_dir_all(&gen_dir).is_err() {
        return;
    }
    let bundle_dest = gen_dir.join(format!("v{existing_version}.riffdb.contract.bundle"));
    let _ = atomic_write_absolute(&bundle_dest, &bytes);
    if let Some(source_bytes) =
        find_lineage_source_matching(root, lineage, existing_version, existing.source_hash())
    {
        let source_dest = gen_dir.join(format!("v{existing_version}.riff"));
        let _ = atomic_write_absolute(&source_dest, &source_bytes);
    }
}

pub(crate) fn compile_query_module_with_workspace_lineage(
    root: &Path,
    candidate: QueryModuleCandidate,
    contract: &ContractBundle,
    extra_bundles: &[ContractBundle],
) -> Result<QueryModule, riffdb_query_module::QueryModuleError> {
    let target_version = contract.contract_version().get();
    if target_version <= 1 {
        return QueryModule::compile(candidate, contract);
    }
    let mut by_version = std::collections::BTreeMap::<u64, ContractBundle>::new();
    let insert_bundle = |map: &mut std::collections::BTreeMap<u64, ContractBundle>,
                         bundle: ContractBundle| {
        let ver = bundle.contract_version().get();
        if bundle.lineage() == contract.lineage() && ver >= 1 && ver < target_version {
            map.entry(ver).or_insert(bundle);
        }
    };
    for bundle in extra_bundles {
        insert_bundle(&mut by_version, bundle.clone());
    }
    if let Ok(bytes) = read_workspace_file(
        root,
        CONTRACT_BUNDLE_ARTIFACT_PATH,
        riffdb_contract_ir::MAX_BUNDLE_BYTES,
    ) && let Ok(bundle) = ContractBundle::decode(&bytes)
    {
        insert_bundle(&mut by_version, bundle);
    }
    for dir in workspace_lineage_search_dirs(root, contract.lineage().as_str()) {
        for version in 1..target_version {
            if by_version.contains_key(&version) {
                continue;
            }
            let path = dir.join(format!("v{version}.riffdb.contract.bundle"));
            if let Ok(bytes) = read_bounded(&path, riffdb_contract_ir::MAX_BUNDLE_BYTES)
                && let Ok(bundle) = ContractBundle::decode(&bytes)
            {
                insert_bundle(&mut by_version, bundle);
            }
        }
    }
    let complete = (1..target_version).all(|ver| by_version.contains_key(&ver));
    if complete {
        let mut lineage = Vec::with_capacity(usize::try_from(target_version).unwrap_or(0));
        for ver in 1..target_version {
            if let Some(bundle) = by_version.remove(&ver) {
                lineage.push(bundle);
            }
        }
        lineage.push(contract.clone());
        return QueryModule::compile_with_lineage(candidate, &lineage);
    }
    QueryModule::compile(candidate, contract)
}

fn line_col_for_offset(source: &str, offset: usize) -> (usize, usize) {
    let clamped = offset.min(source.len());
    let prefix = &source[..clamped];
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let col = prefix
        .rfind('\n')
        .map_or(prefix.chars().count() + 1, |idx| {
            prefix[idx + 1..].chars().count() + 1
        });
    (line, col)
}

fn reactive_compile_error(
    path: &str,
    source: &str,
    error: riffdb_query_module::ReactiveModuleCompilationError,
) -> ScaffoldError {
    use riffdb_query_module::ReactiveModuleCompilationError;

    let message = match error {
        ReactiveModuleCompilationError::Syntax(diags) => {
            if let Some(diag) = diags.first() {
                let (line, col) = line_col_for_offset(source, diag.span().start());
                format!(
                    "reactive module syntax error at {path}:{line}:{col}: {}",
                    diag.code().as_str()
                )
            } else {
                format!("reactive module {path} failed syntax parsing")
            }
        }
        ReactiveModuleCompilationError::Semantic(diags) => {
            if let Some(first) = diags.first() {
                let (line, col) = line_col_for_offset(source, first.span().start());
                format!(
                    "reactive module semantic error at {path}:{line}:{col} [{}]: {}",
                    first.code().as_str(),
                    first.code().summary()
                )
            } else {
                format!("reactive module {path} failed semantic compilation")
            }
        }
        ReactiveModuleCompilationError::InvalidQueryCatalog => {
            format!("reactive module {path} references an invalid query catalog")
        }
        ReactiveModuleCompilationError::IdentityMismatch => {
            format!("reactive module {path} identity does not match its source")
        }
        ReactiveModuleCompilationError::ArtifactLimit => {
            format!("reactive module {path} exceeds the compiled reactive module size limit")
        }
    };
    ScaffoldError::CompileReactive(message)
}

/// Reports a refused query module name at that name in the application
/// manifest. The refusal belongs to no query source, so pointing at one (or at
/// the `riffdb/queries` directory) would send the author to the wrong file.
fn query_module_name_diagnostic(
    manifest_path: &Path,
    module_name: &str,
    error: &riffdb_query_module::QueryModuleError,
) -> ScaffoldError {
    let manifest = read_bounded(manifest_path, 1_048_576)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok());
    let span = manifest
        .as_deref()
        .and_then(|text| manifest_query_module_name_span(text, module_name));
    diagnostic_path(manifest_path)
        .and_then(|path| {
            AuthoringDiagnostics::from_query_module_name(path, module_name, span, error.kind()).ok()
        })
        .and_then(|diagnostics| match manifest.as_deref() {
            Some(text) => diagnostics.with_source_snapshot(text).ok(),
            None => Some(diagnostics),
        })
        .map_or(ScaffoldError::CompileQuery, ScaffoldError::Authoring)
}

/// Byte span of a query module's name string in the manifest text: the first
/// JSON string exactly equal to the name after the `query_modules` key. Module
/// names are plain ASCII identifiers, so they never need JSON escapes.
fn manifest_query_module_name_span(manifest: &str, module_name: &str) -> Option<(u32, u32)> {
    let modules = manifest.find("\"query_modules\"")?;
    let quoted = format!("\"{module_name}\"");
    let start = modules + manifest[modules..].find(&quoted)? + 1;
    let end = start + module_name.len();
    Some((u32::try_from(start).ok()?, u32::try_from(end).ok()?))
}

fn python_generation_fallback(error: &PythonGenerationError) -> ScaffoldError {
    let symbol = if error.symbol_path().is_empty() {
        "unknown symbol".to_owned()
    } else {
        error.symbol_path().join(".")
    };
    let detail = match error.query_name() {
        Some(query) => format!(
            "Python client generation failed for query `{query}` at `{symbol}`: generated Python identifiers collide; rename the conflicting query, outcome, or field symbol"
        ),
        None => format!(
            "Python client generation failed at contract symbol `{symbol}`: generated Python identifiers collide; rename the conflicting entity, command, or field symbol"
        ),
    };
    ScaffoldError::GeneratePython(detail)
}

fn python_generation_diagnostic(
    contract_path: &str,
    contract_source: &str,
    query_sources: &[(String, String, String)],
    error: &PythonGenerationError,
) -> ScaffoldError {
    let source_pairs = query_sources
        .iter()
        .map(|(name, _, source)| (name.as_str(), source.as_str()))
        .collect::<Vec<_>>();
    let Some(location) = error.locate(contract_source, &source_pairs) else {
        return python_generation_fallback(error);
    };
    let source_path = location.query_name().map_or(contract_path, |query_name| {
        query_sources
            .iter()
            .find_map(|(name, path, _)| (name == query_name).then_some(path.as_str()))
            .unwrap_or(contract_path)
    });
    AuthoringSourcePath::new(source_path)
        .ok()
        .and_then(|path| {
            AuthoringDiagnostics::python_name_collision(
                path,
                location.span(),
                location.symbol_path().to_vec(),
            )
            .ok()
        })
        .map_or_else(
            || python_generation_fallback(error),
            ScaffoldError::Authoring,
        )
}

fn role_diagnostic(
    path: &Path,
    role: &str,
    error: &riffdb_query_module::ApplicationRoleError,
) -> ScaffoldError {
    diagnostic_path(path)
        .and_then(|path| match error.query_budget_exceeded() {
            Some(exceeded) => {
                AuthoringDiagnostics::role_query_budget_exceeded(path, role, exceeded).ok()
            }
            None => AuthoringDiagnostics::from_role(path, error.kind(), Some(role)).ok(),
        })
        .map_or(ScaffoldError::CompileRole, ScaffoldError::Authoring)
}

fn filesystem_diagnostic(
    path: &Path,
    class: FilesystemDiagnosticClass,
    disposition: FileChangeDisposition,
) -> ScaffoldError {
    diagnostic_path(path)
        .and_then(|path| AuthoringDiagnostics::filesystem(path, class, disposition).ok())
        .map_or(ScaffoldError::UnsafePath, ScaffoldError::Authoring)
}

fn diagnostic_path(path: &Path) -> Option<AuthoringSourcePath> {
    let relative = if path.is_absolute() {
        path.file_name()?.to_str()?
    } else {
        path.to_str()?
    };
    AuthoringSourcePath::new(relative).ok()
}

pub(crate) fn create_application(
    application: &str,
    language: ScaffoldLanguage,
    destination: &Path,
) -> Result<(), ScaffoldError> {
    if !valid_application_name(application) {
        return Err(ScaffoldError::InvalidApplicationName);
    }
    let destination_was_empty = inspect_scaffold_destination(destination)?;
    let publish_destination = if destination_was_empty {
        fs::canonicalize(destination)?
    } else {
        destination.to_path_buf()
    };

    let contract_name = pascal(application);
    let module_name = application.replace('-', "_");
    let module_client = format!("{}Client", pascal(&module_name));
    let role_name = format!("{contract_name}Application");
    let contract_source = render(
        CONTRACT_TEMPLATE,
        application,
        &contract_name,
        &role_name,
        &module_client,
    );
    let query_source = render(
        QUERY_TEMPLATE,
        application,
        &contract_name,
        &role_name,
        &module_client,
    );
    let contract =
        compile_contract_source(&contract_source).map_err(|_| ScaffoldError::CompileContract)?;
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new(module_name.clone()).map_err(|_| ScaffoldError::CompileQuery)?,
        QueryModuleVersion::new(1).ok_or(ScaffoldError::CompileQuery)?,
        vec![
            NamedQuerySource::new("ItemPage", query_source.clone())
                .map_err(|_| ScaffoldError::CompileQuery)?,
        ],
    )
    .map_err(|_| ScaffoldError::CompileQuery)?;
    let module =
        QueryModule::compile(candidate, &contract).map_err(|_| ScaffoldError::CompileQuery)?;
    let python_generation_path = format!("src/{}/generated.py", application.replace('-', "_"));
    let generation = match language {
        ScaffoldLanguage::Rust => json!({ "rust": "generated/rust/client.rs" }),
        ScaffoldLanguage::Go => json!({ "go": "generated/go/client.go" }),
        ScaffoldLanguage::Typescript => json!({ "typescript": "generated/typescript/client.ts" }),
        ScaffoldLanguage::Python => json!({ "python": python_generation_path }),
    };
    let application_source = serde_json::to_string(&json!({
        "application": application,
        "contract": {
            "lineage": contract.lineage().as_str(),
            "source": "riffdb/contract.riff",
            "version": contract.contract_version().get(),
        },
        "generation": generation,
        "migrations": [],
        "query_modules": [{
            "name": module_name,
            "queries": [{
                "name": "ItemPage",
                "source": "riffdb/queries/item_page.riffq",
            }],
            "version": 1,
        }],
        "reactive_modules": [],
        "roles": [{
            "agent_subscriptions": [],
            "commands": ["CreateItem"],
            "environment": "development",
            "event_streams": [],
            "name": role_name,
            "queries": ["ItemPage"],
            "row_policies": [],
            "tenant_scope": "global",
            "watch_queries": [],
        }],
        "schema": "riffdb.application-source/v7",
        "seed_inputs": ["riffdb/seed/01-CreateItem.jsonl"],
    }))
    .map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(&application_source)
        .map_err(|_| ScaffoldError::ApplicationSource)?;
    let canonical_val: serde_json::Value = serde_json::from_slice(source.canonical_bytes())
        .map_err(|_| ScaffoldError::ApplicationSource)?;
    let mut pretty_source =
        serde_json::to_vec_pretty(&canonical_val).map_err(|_| ScaffoldError::ApplicationSource)?;
    pretty_source.push(b'\n');
    let manifest = source
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .map_err(|_| ScaffoldError::IdentityMismatch)?;
    compile_application_role_v2(
        &manifest,
        &role_name,
        None,
        &contract,
        std::slice::from_ref(&module),
        &[],
    )
    .map_err(|_| ScaffoldError::CompileRole)?;
    let mut artifacts = vec![
        GeneratedApplicationArtifact::new(
            GeneratedApplicationArtifactKind::Manifest,
            EXACT_MANIFEST_PATH,
            manifest.canonical_bytes(),
        )
        .map_err(|_| ScaffoldError::ApplicationLock)?,
    ];
    let (binding_path, binding_contents) = match language {
        ScaffoldLanguage::Rust => {
            let path = source
                .generation()
                .rust()
                .ok_or(ScaffoldError::ApplicationSource)?
                .to_owned();
            let contents = generate_rust_client(&module, &contract);
            artifacts.push(
                GeneratedApplicationArtifact::new(
                    GeneratedApplicationArtifactKind::Rust,
                    &path,
                    contents.as_bytes(),
                )
                .map_err(|_| ScaffoldError::ApplicationLock)?,
            );
            (path, contents)
        }
        ScaffoldLanguage::Typescript => {
            let path = source
                .generation()
                .typescript()
                .ok_or(ScaffoldError::ApplicationSource)?
                .to_owned();
            let contents = generate_typescript_client(&module, &contract);
            artifacts.push(
                GeneratedApplicationArtifact::new(
                    GeneratedApplicationArtifactKind::TypeScript,
                    &path,
                    contents.as_bytes(),
                )
                .map_err(|_| ScaffoldError::ApplicationLock)?,
            );
            (path, contents)
        }
        ScaffoldLanguage::Go => {
            let path = source
                .generation()
                .go()
                .ok_or(ScaffoldError::ApplicationSource)?
                .to_owned();
            let contents = generate_go_application_client(&module, &contract, &[]);
            artifacts.push(
                GeneratedApplicationArtifact::new(
                    GeneratedApplicationArtifactKind::Go,
                    &path,
                    contents.as_bytes(),
                )
                .map_err(|_| ScaffoldError::ApplicationLock)?,
            );
            (path, contents)
        }
        ScaffoldLanguage::Python => {
            let path = source
                .generation()
                .python()
                .ok_or(ScaffoldError::ApplicationSource)?
                .to_owned();
            let contents = generate_python_client(&module, &contract)
                .map_err(|error| python_generation_fallback(&error))?;
            artifacts.push(
                GeneratedApplicationArtifact::new(
                    GeneratedApplicationArtifactKind::Python,
                    &path,
                    contents.as_bytes(),
                )
                .map_err(|_| ScaffoldError::ApplicationLock)?,
            );
            (path, contents)
        }
    };
    artifacts.push(
        GeneratedApplicationArtifact::new(
            GeneratedApplicationArtifactKind::ContractBundle,
            CONTRACT_BUNDLE_ARTIFACT_PATH,
            contract.canonical_bytes(),
        )
        .map_err(|_| ScaffoldError::ApplicationLock)?,
    );
    let lock = ApplicationLock::compile_v8(
        &source,
        &manifest,
        &contract,
        std::slice::from_ref(&module),
        &[],
        &artifacts,
        &[],
    )
    .map_err(|_| ScaffoldError::ApplicationLock)?;

    let parent = destination_parent(&publish_destination);
    if !parent.is_dir() {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::ParentMissing,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    let temporary = create_temporary_directory(&parent, application)?;
    let result = write_repository(
        &temporary,
        language,
        application,
        &contract_name,
        &role_name,
        &module_client,
        &contract_source,
        &query_source,
        &pretty_source,
        lock.canonical_bytes(),
        manifest.canonical_bytes(),
        &binding_path,
        &binding_contents,
        contract.canonical_bytes(),
    )
    .and_then(|()| {
        publish_scaffold(
            &temporary,
            &publish_destination,
            destination_was_empty,
            &parent,
        )
    });
    if result.is_err() && !destination_was_empty {
        let _ = fs::remove_dir_all(&temporary);
    }
    result
}

/// Renders the minimal schema package used by `riffdb init` without writing
/// application source code, package manifests, credentials, or generated
/// artifacts.
pub(crate) fn render_project_schema(
    application: &str,
    generators: &[crate::config::ProjectGenerator],
    starter: bool,
) -> Result<Vec<(PathBuf, Vec<u8>)>, ScaffoldError> {
    if !valid_application_name(application) {
        return Err(ScaffoldError::InvalidApplicationName);
    }
    let contract_name = pascal(application);
    let module_name = application.replace('-', "_");
    let mut generation = serde_json::Map::new();
    for generator in generators {
        let surface = generator.surface();
        generation.insert(surface.key().to_owned(), json!(surface.default_path()));
    }
    if starter {
        let module_client = format!("{}Client", pascal(&module_name));
        let role_name = format!("{contract_name}Application");
        let contract_source = render(
            CONTRACT_TEMPLATE,
            application,
            &contract_name,
            &role_name,
            &module_client,
        );
        let query_source = render(
            QUERY_TEMPLATE,
            application,
            &contract_name,
            &role_name,
            &module_client,
        );
        let contract = compile_contract_source(&contract_source)
            .map_err(|_| ScaffoldError::CompileContract)?;
        let candidate = QueryModuleCandidate::new(
            QueryModuleName::new(module_name.clone()).map_err(|_| ScaffoldError::CompileQuery)?,
            QueryModuleVersion::new(1).ok_or(ScaffoldError::CompileQuery)?,
            vec![
                NamedQuerySource::new("ItemPage", query_source.clone())
                    .map_err(|_| ScaffoldError::CompileQuery)?,
            ],
        )
        .map_err(|_| ScaffoldError::CompileQuery)?;
        let module =
            QueryModule::compile(candidate, &contract).map_err(|_| ScaffoldError::CompileQuery)?;
        let source_text = serde_json::to_string(&json!({
            "application": application,
            "contract": {
                "lineage": contract.lineage().as_str(),
                "source": "riffdb/contract.riff",
                "version": contract.contract_version().get(),
            },
            "generation": generation,
            "migrations": [],
            "query_modules": [{
                "name": module_name,
                "queries": [{
                    "name": "ItemPage",
                    "source": "riffdb/queries/item_page.riffq",
                }],
                "version": 1,
            }],
            "reactive_modules": [],
            "roles": [{
                "agent_subscriptions": [],
                "commands": ["CreateItem"],
                "environment": "development",
                "event_streams": [],
                "name": role_name,
                "queries": ["ItemPage"],
                "row_policies": [],
                "tenant_scope": "global",
                "watch_queries": [],
            }],
            "schema": "riffdb.application-source/v7",
            "seed_inputs": [],
        }))
        .map_err(|_| ScaffoldError::ApplicationSource)?;
        let source = ApplicationSourceManifest::parse(&source_text)
            .map_err(|_| ScaffoldError::ApplicationSource)?;
        let manifest = source
            .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
            .map_err(|_| ScaffoldError::IdentityMismatch)?;
        compile_application_role_v2(
            &manifest,
            &role_name,
            None,
            &contract,
            std::slice::from_ref(&module),
            &[],
        )
        .map_err(|_| ScaffoldError::CompileRole)?;
        return Ok(vec![
            (
                PathBuf::from("riffdb/contract.riff"),
                contract_source.into_bytes(),
            ),
            (
                PathBuf::from("riffdb/queries/item_page.riffq"),
                query_source.into_bytes(),
            ),
            (
                PathBuf::from("riffdb.application.json"),
                source.canonical_bytes().to_vec(),
            ),
        ]);
    }
    let contract_source = format!("contract {contract_name} version 1 {{\n}}\n");
    let contract =
        compile_contract_source(&contract_source).map_err(|_| ScaffoldError::CompileContract)?;
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new(module_name.clone()).map_err(|_| ScaffoldError::CompileQuery)?,
        QueryModuleVersion::new(1).ok_or(ScaffoldError::CompileQuery)?,
        Vec::new(),
    )
    .map_err(|_| ScaffoldError::CompileQuery)?;
    let module =
        QueryModule::compile(candidate, &contract).map_err(|_| ScaffoldError::CompileQuery)?;
    let source_text = serde_json::to_string(&json!({
        "application": application,
        "contract": {
            "lineage": contract.lineage().as_str(),
            "source": "riffdb/contract.riff",
            "version": contract.contract_version().get(),
        },
        "generation": generation,
        "migrations": [],
        "query_modules": [{
            "name": module_name,
            "queries": [],
            "version": 1,
        }],
        "reactive_modules": [],
        "roles": [],
        "schema": "riffdb.application-source/v7",
        "seed_inputs": [],
    }))
    .map_err(|_| ScaffoldError::ApplicationSource)?;
    let source = ApplicationSourceManifest::parse(&source_text)
        .map_err(|_| ScaffoldError::ApplicationSource)?;
    source
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .map_err(|_| ScaffoldError::IdentityMismatch)?;

    Ok(vec![
        (
            PathBuf::from("riffdb/contract.riff"),
            contract_source.into_bytes(),
        ),
        (
            PathBuf::from("riffdb.application.json"),
            source.canonical_bytes().to_vec(),
        ),
    ])
}

fn destination_parent(destination: &Path) -> PathBuf {
    destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf()
}

fn inspect_scaffold_destination(destination: &Path) -> Result<bool, ScaffoldError> {
    let metadata = match fs::symlink_metadata(destination) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            return Err(filesystem_diagnostic(
                destination,
                FilesystemDiagnosticClass::PermissionDenied,
                FileChangeDisposition::NoFilesChanged,
            ));
        }
        Err(error) => return Err(ScaffoldError::Io(error)),
    };
    if metadata.file_type().is_symlink() {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::Symlink,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    if !metadata.is_dir() {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::NotRegular,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    let mut entries = fs::read_dir(destination).map_err(|error| {
        if error.kind() == io::ErrorKind::PermissionDenied {
            filesystem_diagnostic(
                destination,
                FilesystemDiagnosticClass::PermissionDenied,
                FileChangeDisposition::NoFilesChanged,
            )
        } else {
            ScaffoldError::Io(error)
        }
    })?;
    if entries.next().transpose()?.is_some() {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::DestinationExists,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    Ok(true)
}

fn publish_scaffold(
    temporary: &Path,
    destination: &Path,
    destination_was_empty: bool,
    parent: &Path,
) -> Result<(), ScaffoldError> {
    if !destination_was_empty {
        return fs::rename(temporary, destination).map_err(ScaffoldError::Io);
    }

    // Revalidate immediately before publication. Existing directories retain
    // their inode, and the exact lock is withheld until every other known entry
    // has moved and the destination directory has been synchronized.
    if !inspect_scaffold_destination(destination)? {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::InterruptedStaging,
            FileChangeDisposition::StagedFilesDiscarded,
        ));
    }

    let mut entries = fs::read_dir(temporary)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<Vec<_>, _>>()?;
    if entries.len() > MAX_SCAFFOLD_TOP_LEVEL_ENTRIES {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::InterruptedStaging,
            FileChangeDisposition::LockNotPublished,
        ));
    }
    sort_scaffold_entries(&mut entries);
    let lock = entries
        .pop()
        .filter(|entry| entry == DEFAULT_LOCK_PATH)
        .ok_or_else(|| {
            filesystem_diagnostic(
                destination,
                FilesystemDiagnosticClass::InterruptedStaging,
                FileChangeDisposition::LockNotPublished,
            )
        })?;
    for entry in entries {
        publish_scaffold_entry(temporary, destination, &entry)?;
    }
    fs::File::open(destination)?.sync_all()?;
    publish_scaffold_entry(temporary, destination, &lock)?;
    let publication = fs::File::open(destination)
        .and_then(|directory| directory.sync_all())
        .and_then(|()| fs::File::open(parent))
        .and_then(|directory| directory.sync_all());
    if let Err(error) = publication {
        if fs::remove_file(destination.join(DEFAULT_LOCK_PATH)).is_err() {
            return Err(ScaffoldError::Io(error));
        }
        let _ = fs::File::open(destination).and_then(|directory| directory.sync_all());
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::InterruptedStaging,
            FileChangeDisposition::LockNotPublished,
        ));
    }
    let _ = fs::remove_dir(temporary);
    Ok(())
}

fn publish_scaffold_entry(
    temporary: &Path,
    destination: &Path,
    entry: &std::ffi::OsStr,
) -> Result<(), ScaffoldError> {
    let target = destination.join(entry);
    if fs::symlink_metadata(&target).is_ok() {
        return Err(filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::InterruptedStaging,
            FileChangeDisposition::LockNotPublished,
        ));
    }
    fs::rename(temporary.join(entry), target).map_err(|_| {
        filesystem_diagnostic(
            destination,
            FilesystemDiagnosticClass::InterruptedStaging,
            FileChangeDisposition::LockNotPublished,
        )
    })
}

fn sort_scaffold_entries(entries: &mut [std::ffi::OsString]) {
    entries.sort_by(|left, right| {
        let left_is_lock = left == DEFAULT_LOCK_PATH;
        let right_is_lock = right == DEFAULT_LOCK_PATH;
        left_is_lock
            .cmp(&right_is_lock)
            .then_with(|| left.cmp(right))
    });
}

#[allow(clippy::too_many_arguments)]
fn write_repository(
    root: &Path,
    language: ScaffoldLanguage,
    application: &str,
    contract_name: &str,
    role_name: &str,
    module_client: &str,
    contract_source: &str,
    query_source: &str,
    application_source: &[u8],
    application_lock: &[u8],
    exact_manifest: &[u8],
    binding_path: &str,
    binding_contents: &str,
    contract_bundle: &[u8],
) -> Result<(), ScaffoldError> {
    write_file(root, "riffdb/contract.riff", contract_source.as_bytes())?;
    write_file(
        root,
        "riffdb/queries/item_page.riffq",
        query_source.as_bytes(),
    )?;
    write_file(
        root,
        "riffdb/seed/01-CreateItem.jsonl",
        render(
            SEED_TEMPLATE,
            application,
            contract_name,
            role_name,
            module_client,
        )
        .as_bytes(),
    )?;
    let generator_name = match language {
        ScaffoldLanguage::Rust => "rust",
        ScaffoldLanguage::Go => "go",
        ScaffoldLanguage::Typescript => "typescript",
        ScaffoldLanguage::Python => "python",
    };
    let project_toml = format!(
        "[client]\nendpoint = \"http://127.0.0.1:7443\"\ndatabase = \"default\"\n\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"{generator_name}\"]\n"
    );
    write_file(root, "riffdb.toml", project_toml.as_bytes())?;
    write_file(root, "riffdb.application.json", application_source)?;
    write_file(root, DEFAULT_LOCK_PATH, application_lock)?;
    write_file(root, EXACT_MANIFEST_PATH, exact_manifest)?;
    write_file(root, binding_path, binding_contents.as_bytes())?;
    write_file(root, CONTRACT_BUNDLE_ARTIFACT_PATH, contract_bundle)?;
    write_file(
        root,
        "generated/lineage/v1.riff",
        contract_source.as_bytes(),
    )?;
    write_file(
        root,
        "README.md",
        render_readme(
            language,
            application,
            contract_name,
            role_name,
            module_client,
        )
        .as_bytes(),
    )?;
    write_file(root, "AUTHORING.md", AUTHORING_TEMPLATE.as_bytes())?;
    write_file(root, ".gitignore", GITIGNORE_TEMPLATE.as_bytes())?;
    match language {
        ScaffoldLanguage::Rust => {
            write_file(
                root,
                "rust-toolchain.toml",
                b"[toolchain]\nchannel = \"1.99.1\"\ncomponents = [\"rustfmt\", \"clippy\"]\n",
            )?;
            write_file(
                root,
                "Cargo.toml",
                render_rust_cargo_toml(application, contract_name, role_name, module_client)
                    .as_bytes(),
            )?;
            write_file(
                root,
                "Cargo.lock",
                render_cargo_lock(application, contract_name, role_name, module_client)?.as_bytes(),
            )?;
            write_file(
                root,
                "src/main.rs",
                render(
                    RUST_MAIN_TEMPLATE,
                    application,
                    contract_name,
                    role_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "src/generated.rs",
                b"#![allow(dead_code)]\ninclude!(\"../generated/rust/client.rs\");\n",
            )?;
        }
        ScaffoldLanguage::Go => {
            write_file(
                root,
                "go.mod",
                render(
                    GO_MOD_TEMPLATE,
                    application,
                    contract_name,
                    role_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "main.go",
                render(
                    GO_MAIN_TEMPLATE,
                    application,
                    contract_name,
                    role_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "third_party/riffdb-application/go.mod",
                GO_RUNTIME_MOD.as_bytes(),
            )?;
            write_file(
                root,
                "third_party/riffdb-application/runtime.go",
                GO_RUNTIME_SOURCE.as_bytes(),
            )?;
        }
        ScaffoldLanguage::Typescript => {
            write_file(
                root,
                "package.json",
                render(
                    PACKAGE_TEMPLATE,
                    application,
                    contract_name,
                    role_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "package-lock.json",
                render_package_lock(application)?.as_bytes(),
            )?;
            write_file(root, "tsconfig.json", TSCONFIG_TEMPLATE.as_bytes())?;
            write_file(
                root,
                "src/main.ts",
                render(
                    TYPESCRIPT_MAIN_TEMPLATE,
                    application,
                    contract_name,
                    role_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "vendor/riffdb-application/package.json",
                br#"{
  "name": "@riffdb/application",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "exports": {
    ".": "./dist/index.js"
  },
  "types": "./dist/index.d.ts"
}
"#,
            )?;
            write_file(
                root,
                "vendor/riffdb-application/dist/index.js",
                TYPESCRIPT_RUNTIME_JS.as_bytes(),
            )?;
            write_file(
                root,
                "vendor/riffdb-application/dist/index.d.ts",
                TYPESCRIPT_RUNTIME_TYPES.as_bytes(),
            )?;
            write_file(
                root,
                "vendor/riffdb-application/dist/driver.js",
                TYPESCRIPT_DRIVER_JS.as_bytes(),
            )?;
            write_file(
                root,
                "vendor/riffdb-application/dist/driver.d.ts",
                TYPESCRIPT_DRIVER_TYPES.as_bytes(),
            )?;
            write_file(
                root,
                "vendor/riffdb-application/dist/native.js",
                TYPESCRIPT_NATIVE_JS.as_bytes(),
            )?;
            write_file(
                root,
                "vendor/riffdb-application/dist/native.d.ts",
                TYPESCRIPT_NATIVE_TYPES.as_bytes(),
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/package.json",
                br#"{
  "name": "@riffdb/application",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "exports": {
    ".": "./dist/index.js"
  },
  "types": "./dist/index.d.ts"
}
"#,
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/dist/index.js",
                TYPESCRIPT_RUNTIME_JS.as_bytes(),
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/dist/index.d.ts",
                TYPESCRIPT_RUNTIME_TYPES.as_bytes(),
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/dist/driver.js",
                TYPESCRIPT_DRIVER_JS.as_bytes(),
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/dist/driver.d.ts",
                TYPESCRIPT_DRIVER_TYPES.as_bytes(),
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/dist/native.js",
                TYPESCRIPT_NATIVE_JS.as_bytes(),
            )?;
            write_file(
                root,
                "node_modules/@riffdb/application/dist/native.d.ts",
                TYPESCRIPT_NATIVE_TYPES.as_bytes(),
            )?;
            materialize_installed_typescript_toolchain(root)?;
        }
        ScaffoldLanguage::Python => {
            let (wheel_name, wheel_bytes) = load_python_wheel()?;
            let package_name = application.replace('-', "_");
            write_file(
                root,
                "pyproject.toml",
                render_python(
                    PYPROJECT_TEMPLATE,
                    application,
                    &package_name,
                    &wheel_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "uv.lock",
                render_uv_lock(application, &wheel_name, &wheel_bytes).as_bytes(),
            )?;
            write_file(root, &format!("vendor/{wheel_name}"), &wheel_bytes)?;
            write_file(root, &format!("src/{package_name}/__init__.py"), b"")?;
            write_file(
                root,
                &format!("src/{package_name}/__main__.py"),
                render_python(
                    PYTHON_MAIN_TEMPLATE,
                    application,
                    &package_name,
                    &wheel_name,
                    module_client,
                )
                .as_bytes(),
            )?;
            write_file(
                root,
                "tests/test_generated.py",
                format!(
                    "import unittest\n\n\nclass GeneratedImportTest(unittest.TestCase):\n    def test_generated_import(self) -> None:\n        import {package_name}.generated\n"
                )
                .as_bytes(),
            )?;
        }
    }
    Ok(())
}

fn render_rust_cargo_toml(
    application: &str,
    contract_name: &str,
    role_name: &str,
    module_client: &str,
) -> String {
    let rendered = render(
        CARGO_TEMPLATE,
        application,
        contract_name,
        role_name,
        module_client,
    );
    rendered.replace(
        "\n# The checked-in template keeps language-specific Rust source at `rust-main.rs`\n\
         # until `riffdb new` materializes the conventional `src/main.rs` layout.\n\
         [package.metadata.cargo-machete]\n\
         ignored = [\"riffdb-client-rust\", \"tokio\"]\n",
        "",
    )
}

fn render_readme(
    language: ScaffoldLanguage,
    application: &str,
    contract_name: &str,
    role_name: &str,
    module_client: &str,
) -> String {
    let notes = match language {
        ScaffoldLanguage::Rust => {
            "\
For a generated Rust application, the repository already contains both the exact\n\
dependency lock (`Cargo.lock`) and `rust-toolchain.toml` (pinning Rust `1.99.1`,\n\
or set `RUSTUP_TOOLCHAIN=1.99.1` explicitly). The first build is therefore the\n\
same locked build used by automation:\n\
\n\
```text\n\
cargo check --locked\n\
cargo test --locked\n\
```\n\
\n\
The sealed evaluator and installed release provide the SDK and checksummed\n\
vendored dependencies offline; no registry lookup or dependency-resolution\n\
step is required."
        }
        ScaffoldLanguage::Typescript => {
            "\
For a freshly scaffolded TypeScript repository without pre-materialized\n\
`node_modules/`, install the locked dev dependencies first:\n\
\n\
```text\n\
npm ci\n\
npm run check\n\
npm run build\n\
```\n\
\n\
In TypeScript application code, import `exactMoney` or `exactDecimal` from\n\
`@riffdb/application` and pass their results directly to generated command\n\
methods. These helpers parse decimal text exactly and remove any need to encode\n\
coefficient bytes by hand. See `AUTHORING.md` for the complete example."
        }
        ScaffoldLanguage::Python => {
            "\
In Python application code, pass `decimal.Decimal` and `riffdb_application.Money`\n\
values to generated command methods, and run `mypy` and `ruff check` against\n\
`src/` (compiler-generated `generated.py` is excluded in `pyproject.toml`). See\n\
`AUTHORING.md` for complete sync and async examples."
        }
        ScaffoldLanguage::Go => {
            "\
In Go application code, run `go vet ./...` and `go test ./...` offline against\n\
the local `third_party/riffdb-application` module and generated bindings under\n\
`generated/go/`. See `AUTHORING.md` for complete examples."
        }
    };
    render(
        README_TEMPLATE,
        application,
        contract_name,
        role_name,
        module_client,
    )
    .replace("{{LANGUAGE_NOTES}}", notes)
}

fn render_cargo_lock(
    application: &str,
    contract_name: &str,
    role_name: &str,
    module_client: &str,
) -> Result<String, ScaffoldError> {
    let mut sections = CARGO_LOCK_TEMPLATE
        .split("\n\n")
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let header = (!sections.is_empty())
        .then(|| sections.remove(0))
        .ok_or(ScaffoldError::RustDependencyLock)?;
    let application_section = sections
        .iter()
        .position(|section| section.contains("name = \"{{APPLICATION_NAME}}\""))
        .map(|index| sections.remove(index))
        .ok_or(ScaffoldError::RustDependencyLock)?;
    if sections
        .iter()
        .any(|section| section.contains("{{APPLICATION_NAME}}"))
    {
        return Err(ScaffoldError::RustDependencyLock);
    }
    let application_section = render(
        &application_section,
        application,
        contract_name,
        role_name,
        module_client,
    );
    let mut insertion = sections.len();
    for (index, section) in sections.iter().enumerate() {
        let name = cargo_lock_package_name(section).ok_or(ScaffoldError::RustDependencyLock)?;
        if name >= application {
            insertion = index;
            break;
        }
    }
    sections.insert(insertion, application_section);
    let mut rendered = Vec::with_capacity(sections.len() + 1);
    rendered.push(header);
    rendered.extend(sections);
    Ok(rendered.join("\n\n"))
}

fn cargo_lock_package_name(section: &str) -> Option<&str> {
    section.lines().find_map(|line| {
        line.strip_prefix("name = \"")
            .and_then(|name| name.strip_suffix('"'))
    })
}

fn render_package_lock(application: &str) -> Result<String, ScaffoldError> {
    let mut lock: serde_json::Value =
        serde_json::from_str(PACKAGE_LOCK_BASE).map_err(|_| ScaffoldError::ApplicationSource)?;
    let root = lock
        .as_object_mut()
        .ok_or(ScaffoldError::ApplicationSource)?;
    root.insert("name".to_owned(), json!(application));
    let packages = root
        .get_mut("packages")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or(ScaffoldError::ApplicationSource)?;
    let package = packages
        .get_mut("")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or(ScaffoldError::ApplicationSource)?;
    package.insert("name".to_owned(), json!(application));
    package.insert(
        "dependencies".to_owned(),
        json!({"@riffdb/application": "file:vendor/riffdb-application"}),
    );
    packages.insert(
        "node_modules/@riffdb/application".to_owned(),
        json!({
            "resolved": "vendor/riffdb-application",
            "link": true
        }),
    );
    packages.insert(
        "vendor/riffdb-application".to_owned(),
        json!({
            "name": "@riffdb/application",
            "version": "0.1.0"
        }),
    );
    let mut rendered =
        serde_json::to_string_pretty(&lock).map_err(|_| ScaffoldError::ApplicationSource)?;
    rendered.push('\n');
    Ok(rendered)
}

fn load_python_wheel() -> Result<(String, Vec<u8>), ScaffoldError> {
    let explicit = std::env::var_os("RIFFDB_APPLICATION_WHEEL").map(PathBuf::from);
    let installed = std::env::current_exe().ok().and_then(|executable| {
        let root = executable.parent()?.parent()?;
        let directory = root.join("public/python");
        let mut wheels = fs::read_dir(directory)
            .ok()?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(std::ffi::OsStr::to_str)
                    .is_some_and(valid_python_wheel_name)
            })
            .collect::<Vec<_>>();
        wheels.sort();
        (wheels.len() == 1).then(|| wheels.remove(0))
    });
    let path = explicit
        .or(installed)
        .ok_or(ScaffoldError::PythonWheelUnavailable)?;
    let name = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .filter(|name| valid_python_wheel_name(name))
        .ok_or(ScaffoldError::UnsafePath)?
        .to_owned();
    let bytes = read_bounded(&path, 128 * 1_024 * 1_024)?;
    Ok((name, bytes))
}

fn valid_python_wheel_name(name: &str) -> bool {
    (name.starts_with(concat!(
        "riffdb_application-",
        env!("CARGO_PKG_VERSION"),
        "-cp311-abi3-"
    )) || name.starts_with(concat!(
        "riffdb_application-",
        env!("CARGO_PKG_VERSION"),
        "-cp313-abi3-"
    )) || name.starts_with("riffdb_application-0.1.0-cp311-abi3-")
        || name.starts_with("riffdb_application-0.1.0-cp313-abi3-"))
        && name.ends_with(".whl")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn python_wheel_version(wheel: &str) -> &str {
    wheel
        .strip_prefix("riffdb_application-")
        .and_then(|rest| rest.split('-').next())
        .filter(|version| !version.is_empty())
        .unwrap_or(env!("CARGO_PKG_VERSION"))
}

fn render_python(
    template: &str,
    application: &str,
    package: &str,
    wheel: &str,
    module_client: &str,
) -> String {
    let wheel_version = python_wheel_version(wheel);
    template
        .replace("{{APPLICATION_NAME}}", application)
        .replace("{{PACKAGE_NAME}}", package)
        .replace("{{WHEEL_NAME}}", wheel)
        .replace("{{WHEEL_VERSION}}", wheel_version)
        .replace("{{MODULE_CLIENT}}", module_client)
}

fn render_uv_lock(application: &str, wheel: &str, wheel_bytes: &[u8]) -> String {
    use sha2::{Digest as _, Sha256};

    let wheel_hash = hex(&Sha256::digest(wheel_bytes));
    let wheel_version = python_wheel_version(wheel);
    format!(
        "version = 1\nrevision = 3\nrequires-python = \">=3.11\"\n\n\
         [[package]]\nname = \"{application}\"\nversion = \"0.1.0\"\nsource = {{ virtual = \".\" }}\n\
         dependencies = [\n    {{ name = \"riffdb-application\" }},\n]\n\n\
         [package.metadata]\nrequires-dist = [{{ name = \"riffdb-application\", path = \"vendor/{wheel}\" }}]\n\n\
         [[package]]\nname = \"riffdb-application\"\nversion = \"{wheel_version}\"\n\
         source = {{ path = \"vendor/{wheel}\" }}\nwheels = [\n    {{ filename = \"{wheel}\", hash = \"sha256:{wheel_hash}\" }},\n]\n"
    )
}

fn materialize_installed_typescript_toolchain(root: &Path) -> Result<(), ScaffoldError> {
    let explicit = std::env::var_os("RIFFDB_TYPESCRIPT_TOOLCHAIN").map(PathBuf::from);
    let installed = std::env::current_exe().ok().and_then(|executable| {
        executable
            .parent()
            .and_then(Path::parent)
            .map(|root| root.join("public/typescript/node_modules"))
    });
    let source = if let Some(explicit) = explicit {
        explicit
    } else if let Some(installed) = installed.filter(|path| path.is_dir()) {
        installed
    } else {
        return Ok(());
    };
    if !source.is_dir() {
        return Err(ScaffoldError::Io(io::Error::new(
            io::ErrorKind::NotFound,
            "TypeScript offline toolchain is unavailable",
        )));
    }
    let mut budget = TypeScriptCopyBudget::default();
    copy_typescript_tree(&source, &root.join("node_modules"), &source, 0, &mut budget)
}

#[derive(Default)]
struct TypeScriptCopyBudget {
    files: usize,
    bytes: u64,
}

fn copy_typescript_tree(
    source: &Path,
    destination: &Path,
    source_root: &Path,
    depth: usize,
    budget: &mut TypeScriptCopyBudget,
) -> Result<(), ScaffoldError> {
    if depth > 32 {
        return Err(ScaffoldError::SourceLimit);
    }
    let metadata = fs::symlink_metadata(source)?;
    if metadata.file_type().is_symlink() {
        let target = fs::canonicalize(source)?;
        let source_root = fs::canonicalize(source_root)?;
        if !target.starts_with(&source_root) {
            return Err(ScaffoldError::UnsafePath);
        }
        let relative_target = fs::read_link(source)?;
        if relative_target.is_absolute()
            || relative_target
                .components()
                .any(|component| matches!(component, std::path::Component::RootDir))
        {
            return Err(ScaffoldError::UnsafePath);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            if fs::symlink_metadata(destination).is_ok() {
                return Err(ScaffoldError::UnsafePath);
            }
            symlink(relative_target, destination)?;
            return Ok(());
        }
        #[cfg(not(unix))]
        {
            let _ = (relative_target, depth, budget);
            return Err(ScaffoldError::UnsafePath);
        }
    }
    if metadata.is_dir() {
        fs::create_dir_all(destination)?;
        let mut entries = fs::read_dir(source)?.collect::<Result<Vec<_>, _>>()?;
        entries.sort_by_key(fs::DirEntry::file_name);
        for entry in entries {
            copy_typescript_tree(
                &entry.path(),
                &destination.join(entry.file_name()),
                source_root,
                depth + 1,
                budget,
            )?;
        }
        return Ok(());
    }
    if !metadata.is_file() {
        return Err(ScaffoldError::UnsafePath);
    }
    budget.files = budget
        .files
        .checked_add(1)
        .ok_or(ScaffoldError::SourceLimit)?;
    budget.bytes = budget
        .bytes
        .checked_add(metadata.len())
        .ok_or(ScaffoldError::SourceLimit)?;
    if budget.files > MAX_TYPESCRIPT_TOOLCHAIN_FILES
        || budget.bytes > MAX_TYPESCRIPT_TOOLCHAIN_BYTES
    {
        return Err(ScaffoldError::SourceLimit);
    }
    if fs::symlink_metadata(destination).is_ok() {
        return Err(ScaffoldError::UnsafePath);
    }
    fs::copy(source, destination)?;
    Ok(())
}

fn render_application_operation_catalog(
    manifest: &ApplicationManifest,
    module: &QueryModule,
    contract: &ContractBundle,
    reactive_modules: &[ReactiveModulePlanV1],
) -> Result<String, ScaffoldError> {
    let tools = generate_mcp_tools(module).map_err(|_| ScaffoldError::GenerateMcp)?;
    let sdk_tools =
        generate_sdk_only_query_tools(module).map_err(|_| ScaffoldError::GenerateMcp)?;
    let commands =
        generate_mcp_commands(module, contract).map_err(|_| ScaffoldError::GenerateMcp)?;
    let reactive_tools = reactive_modules
        .iter()
        .map(|module| generate_mcp_reactive_tools(module, contract))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| ScaffoldError::GenerateMcp)?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let vector_tools = generate_vector_inspection_tools(module, contract)
        .map_err(|_| ScaffoldError::GenerateMcp)?;
    let mut public_operation_names = std::collections::BTreeSet::new();
    for name in tools
        .iter()
        .map(|tool| tool.name.as_str())
        .chain(sdk_tools.iter().map(|tool| tool.name.as_str()))
        .chain(commands.iter().map(|command| command.name.as_str()))
        .chain(reactive_tools.iter().map(|tool| tool.name.as_str()))
        .chain(vector_tools.iter().map(|tool| tool.name.as_str()))
    {
        if name.starts_with("riffdb_") || !public_operation_names.insert(name) {
            return Err(ScaffoldError::GenerateMcp);
        }
    }
    let mut command_mcp_names = std::collections::BTreeSet::new();
    for command in &commands {
        if !command_mcp_names.insert(command.mcp_tool_name.as_str()) {
            return Err(ScaffoldError::GenerateMcp);
        }
    }
    render_mcp_manifest(
        manifest,
        contract,
        &tools,
        &sdk_tools,
        &commands,
        &reactive_tools,
        &vector_tools,
    )
}

fn render_mcp_manifest(
    manifest: &ApplicationManifest,
    contract: &ContractBundle,
    tools: &[GeneratedMcpTool],
    sdk_tools: &[GeneratedMcpTool],
    commands: &[GeneratedMcpCommand],
    reactive_tools: &[GeneratedMcpReactiveTool],
    vector_tools: &[GeneratedVectorInspectionTool],
) -> Result<String, ScaffoldError> {
    let has_pagination = tools.iter().try_fold(false, |found, tool| {
        let input = serde_json::from_str::<serde_json::Value>(&tool.input_schema)
            .map_err(|_| ScaffoldError::GenerateMcp)?;
        Ok::<_, ScaffoldError>(found || input.get("x-riffdb-continuationParameter").is_some())
    })?;
    let has_sdk_tools = !sdk_tools.is_empty();
    let has_vector_tools = !vector_tools.is_empty();
    let has_commands = !commands.is_empty();
    let predecessor_schema =
        generated_operations_schema(has_pagination, has_sdk_tools, has_vector_tools, false);
    let tools = tools
        .iter()
        .map(|tool| render_query_registry_entry(tool, has_commands))
        .collect::<Result<Vec<_>, ScaffoldError>>()?;
    let sdk_tools = sdk_tools
        .iter()
        .map(|tool| render_query_registry_entry(tool, false))
        .collect::<Result<Vec<_>, ScaffoldError>>()?;
    let commands = commands
        .iter()
        .map(|command| render_command_registry_entry(command, contract))
        .collect::<Result<Vec<_>, ScaffoldError>>()?;
    let reactive_tools = reactive_tools
        .iter()
        .map(|tool| {
            Ok(json!({
                "name": tool.name,
                "operation_name": tool.operation_name,
                "action": tool.action,
                "operation_kind": tool.operation_kind,
                "reaction_name": tool.reaction_name,
                "reaction_command_name": tool.reaction_command_name,
                "reaction_command_id": tool.reaction_command_id,
                "title": tool.title,
                "description": tool.description,
                "reactive_module_hash": hex(&tool.reactive_module_hash),
                "input_schema": serde_json::from_str::<serde_json::Value>(&tool.input_schema)
                    .map_err(|_| ScaffoldError::GenerateMcp)?,
                "result_schema": serde_json::from_str::<serde_json::Value>(&tool.result_schema)
                    .map_err(|_| ScaffoldError::GenerateMcp)?,
                "annotations": {
                    "readOnlyHint": tool.name.ends_with("_next")
                        || tool.name.ends_with("_status")
                        || tool.name.ends_with("_watch"),
                    "destructiveHint": tool.name.ends_with("_seek"),
                    "idempotentHint": true,
                    "openWorldHint": false,
                },
            }))
        })
        .collect::<Result<Vec<_>, ScaffoldError>>()?;
    let vector_tools = vector_tools
        .iter()
        .map(|tool| {
            Ok(json!({
                "name": tool.name,
                "entity": tool.entity,
                "field": tool.field,
                "inspection_kind": tool.inspection_kind,
                "source_queries": tool.source_queries,
                "module_hash": hex(&tool.module_hash),
                "contract_bundle_hash": hex(&tool.contract_bundle_hash),
                "input_schema": serde_json::from_str::<serde_json::Value>(&tool.input_schema)
                    .map_err(|_| ScaffoldError::GenerateMcp)?,
                "result_schema": serde_json::from_str::<serde_json::Value>(&tool.result_schema)
                    .map_err(|_| ScaffoldError::GenerateMcp)?,
                "annotations": {
                    "readOnlyHint": true,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false,
                },
            }))
        })
        .collect::<Result<Vec<_>, ScaffoldError>>()?;
    let mut value = json!({
        "schema": GENERATED_OPERATIONS_V2,
        "application_manifest_hash": hex(manifest.identity().as_bytes()),
        "tools": tools,
        "commands": commands,
        "reactive_tools": reactive_tools,
    });
    if has_sdk_tools {
        value
            .as_object_mut()
            .ok_or(ScaffoldError::GenerateMcp)?
            .insert("sdk_tools".to_owned(), serde_json::Value::Array(sdk_tools));
    }
    if has_vector_tools {
        value
            .as_object_mut()
            .ok_or(ScaffoldError::GenerateMcp)?
            .insert(
                "vector_tools".to_owned(),
                serde_json::Value::Array(vector_tools),
            );
    }
    if has_commands {
        value
            .as_object_mut()
            .ok_or(ScaffoldError::GenerateMcp)?
            .insert(
                "predecessor_schema".to_owned(),
                serde_json::Value::String(predecessor_schema.to_owned()),
            );
    }
    value["schema"] = serde_json::Value::String(
        generated_operations_schema(
            has_pagination,
            has_sdk_tools,
            has_vector_tools,
            has_commands,
        )
        .to_owned(),
    );
    let mut output =
        serde_json::to_string_pretty(&value).map_err(|_| ScaffoldError::GenerateMcp)?;
    output.push('\n');
    Ok(output)
}

const fn generated_operations_schema(
    has_pagination: bool,
    has_sdk_tools: bool,
    has_vector_tools: bool,
    has_commands: bool,
) -> &'static str {
    if has_commands {
        GENERATED_OPERATIONS_V7
    } else if has_pagination {
        GENERATED_OPERATIONS_V5
    } else if has_vector_tools {
        GENERATED_OPERATIONS_V4
    } else if has_sdk_tools {
        GENERATED_OPERATIONS_V3
    } else {
        GENERATED_OPERATIONS_V2
    }
}

const GENERATED_OPERATIONS_V2: &str = "riffdb-generated-application-operations/v2";
const GENERATED_OPERATIONS_V3: &str = "riffdb-generated-application-operations/v3";
const GENERATED_OPERATIONS_V4: &str = "riffdb-generated-application-operations/v4";
const GENERATED_OPERATIONS_V5: &str = "riffdb-generated-application-operations/v5";
/// Command-bearing catalog: V6 plus each command's declared idempotency input.
const GENERATED_OPERATIONS_V7: &str = "riffdb-generated-application-operations/v7";

fn render_command_registry_entry(
    command: &GeneratedMcpCommand,
    contract: &ContractBundle,
) -> Result<serde_json::Value, ScaffoldError> {
    // The input a mutating command stores its outcome under. Clients resolve
    // an uncertain submission by this input; a saga control operation and a
    // command without an idempotency clause declare none.
    let mut idempotency_input = None;
    if let Some(plan) = contract
        .commands()
        .iter()
        .find(|plan| plan.command_id().get() == command.command_id)
    {
        let input_artifact = contract
            .schema_artifacts()
            .iter()
            .find(|artifact| {
                artifact.key()
                    == riffdb_contract_ir::SchemaArtifactKey::CommandInput(plan.command_id())
            })
            .ok_or(ScaffoldError::IdentityMismatch)?;
        let outcome_artifact = contract
            .schema_artifacts()
            .iter()
            .find(|artifact| {
                artifact.key()
                    == riffdb_contract_ir::SchemaArtifactKey::CommandOutcomeUnion(plan.command_id())
            })
            .ok_or(ScaffoldError::IdentityMismatch)?;
        let mcp_name = contract
            .mcp_command_names()
            .get(plan.command_id())
            .filter(|entry| entry.source_command_name() == plan.name())
            .ok_or(ScaffoldError::IdentityMismatch)?;
        // A declared idempotency field must resolve in the plan's own input
        // record. An unresolved one is a broken plan identity, never a
        // command that stores no outcome.
        idempotency_input = plan
            .idempotency_input()
            .map(|id| {
                plan.input()
                    .record()
                    .field(id)
                    .map(|field| field.name().to_owned())
                    .ok_or(ScaffoldError::IdentityMismatch)
            })
            .transpose()?;
        if command.operation_name != plan.name()
            || command.contract_bundle_hash != *contract.bundle_hash().as_bytes()
            || command.plan_hash != *plan.plan_hash().as_bytes()
            || command.mcp_tool_name != mcp_name.tool_name().as_str()
            || command.compiler_input_schema != input_artifact.canonical_json()
            || command.compiler_outcome_schema != outcome_artifact.canonical_json()
            || command.input_schema_hash != *input_artifact.hash().as_bytes()
            || command.outcome_schema_hash != *outcome_artifact.hash().as_bytes()
        {
            return Err(ScaffoldError::IdentityMismatch);
        }
    } else {
        let mut sagas = contract.schema().saga_plans().iter().collect::<Vec<_>>();
        sagas.sort_by(|left, right| left.name().cmp(right.name()));
        let idx = command
            .command_id
            .checked_sub(1_000_001)
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or(ScaffoldError::IdentityMismatch)?;
        let saga = sagas
            .get(idx)
            .copied()
            .ok_or(ScaffoldError::IdentityMismatch)?;
        if command.operation_name != saga.name()
            || command.contract_bundle_hash != *contract.bundle_hash().as_bytes()
            || command.plan_hash != *saga.plan_hash().as_bytes()
        {
            return Err(ScaffoldError::IdentityMismatch);
        }
    }
    let input_schema = SchemaDocument::from_public_generated(
        McpGeneratedSchemaKind::CommandInput,
        command.command_id,
        &command.input_schema_hash,
        command.compiler_input_schema.clone(),
    )
    .map_err(|_| ScaffoldError::GenerateMcp)?;
    let outcome_schema = SchemaDocument::from_public_generated(
        McpGeneratedSchemaKind::CommandOutcomeUnion,
        command.command_id,
        &command.outcome_schema_hash,
        command.compiler_outcome_schema.clone(),
    )
    .map_err(|_| ScaffoldError::GenerateMcp)?;
    let definition = McpDynamicToolDefinition::from_discovered_command(
        command.mcp_tool_name.clone(),
        input_schema.clone(),
        outcome_schema.clone(),
    )
    .map_err(|_| ScaffoldError::GenerateMcp)?;
    let operation_envelope = fixed_tool_registry()
        .map_err(|_| ScaffoldError::GenerateMcp)?
        .operation_schemas()
        .iter()
        .find(|schema| schema.schema_id() == "riffdb.command-operation-envelope/v1")
        .ok_or(ScaffoldError::GenerateMcp)?;
    let result_schema = definition.result_schema();
    Ok(json!({
        "name": command.name,
        "operation_name": command.operation_name,
        "title": command.title,
        "description": command.description,
        "contract_bundle_hash": hex(&command.contract_bundle_hash),
        "plan_hash": hex(&command.plan_hash),
        "idempotency_input": idempotency_input,
        "input_schema": serde_json::from_str::<serde_json::Value>(&command.input_schema)
            .map_err(|_| ScaffoldError::GenerateMcp)?,
        "result_schema": serde_json::from_str::<serde_json::Value>(&command.result_schema)
            .map_err(|_| ScaffoldError::GenerateMcp)?,
        "annotations": {
            "readOnlyHint": false,
            "destructiveHint": true,
            "idempotentHint": true,
            "openWorldHint": false,
        },
        "mcp_identity": {
            "command_id": command.command_id,
            "composed_output": {
                "schema_hash": hex(&result_schema.schema_hash_bytes()),
                "schema_id": result_schema.schema_id(),
            },
            "input_schema": {
                "command_id": command.command_id,
                "key": "command_input",
                "schema_hash": hex(&input_schema.schema_hash_bytes()),
                "schema_id": input_schema.schema_id(),
            },
            "operation_envelope": {
                "schema_hash": hex(&operation_envelope.schema_hash_bytes()),
                "schema_id": operation_envelope.schema_id(),
            },
            "outcome_schema": {
                "command_id": command.command_id,
                "key": "command_outcome_union",
                "schema_hash": hex(&outcome_schema.schema_hash_bytes()),
                "schema_id": outcome_schema.schema_id(),
            },
            "tool_name": command.mcp_tool_name,
        },
        "mcp_descriptor": definition
            .descriptor_json()
            .map_err(|_| ScaffoldError::GenerateMcp)?,
    }))
}

fn render_query_registry_entry(
    tool: &GeneratedMcpTool,
    include_mcp_descriptor: bool,
) -> Result<serde_json::Value, ScaffoldError> {
    let mut entry = json!({
        "name": tool.name,
        "operation_name": tool.operation_name,
        "title": tool.title,
        "description": tool.description,
        "module_hash": hex(&tool.module_hash),
        "input_schema": serde_json::from_str::<serde_json::Value>(&tool.input_schema)
            .map_err(|_| ScaffoldError::GenerateMcp)?,
        "result_schema": serde_json::from_str::<serde_json::Value>(&tool.result_schema)
            .map_err(|_| ScaffoldError::GenerateMcp)?,
        "annotations": {
            "readOnlyHint": true,
            "destructiveHint": false,
            "idempotentHint": true,
            "openWorldHint": false,
        },
    });
    if include_mcp_descriptor {
        let module_hash = hex(&tool.module_hash);
        let input_version = if serde_json::from_str::<serde_json::Value>(&tool.input_schema)
            .map_err(|_| ScaffoldError::GenerateMcp)?
            .get("x-riffdb-continuationParameter")
            .is_some()
        {
            "v2"
        } else {
            "v1"
        };
        let input_hash = hash_schema(tool.input_schema.as_bytes());
        let result_hash = hash_schema(tool.result_schema.as_bytes());
        let input = SchemaDocument::from_public_parts(
            format!(
                "riffdb.named-query/{}/{}/input/{input_version}",
                module_hash, tool.operation_name
            ),
            input_hash.as_bytes(),
            tool.input_schema.clone(),
        )
        .map_err(|_| ScaffoldError::GenerateMcp)?;
        let result = SchemaDocument::from_public_parts(
            format!(
                "riffdb.named-query/{}/{}/result/{input_version}",
                module_hash, tool.operation_name
            ),
            result_hash.as_bytes(),
            tool.result_schema.clone(),
        )
        .map_err(|_| ScaffoldError::GenerateMcp)?;
        let definition =
            McpDynamicToolDefinition::from_discovered_query(tool.name.clone(), input, result)
                .map_err(|_| ScaffoldError::GenerateMcp)?;
        entry
            .as_object_mut()
            .ok_or(ScaffoldError::GenerateMcp)?
            .insert(
                "mcp_descriptor".to_owned(),
                definition
                    .descriptor_json()
                    .map_err(|_| ScaffoldError::GenerateMcp)?,
            );
    }
    Ok(entry)
}

fn create_temporary_directory(parent: &Path, application: &str) -> Result<PathBuf, ScaffoldError> {
    for suffix in 0..128_u8 {
        let path = parent.join(format!(
            ".{application}.riffdb-new-{}-{suffix}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(ScaffoldError::Io(error)),
        }
    }
    Err(ScaffoldError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "temporary scaffold directory unavailable",
    )))
}

fn write_file(root: &Path, relative: &str, bytes: &[u8]) -> Result<(), ScaffoldError> {
    let path = root.join(relative);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, bytes)?;
    Ok(())
}

fn atomic_write_workspace(root: &Path, relative: &str, bytes: &[u8]) -> Result<(), ScaffoldError> {
    if !valid_relative_path(relative) {
        return Err(filesystem_diagnostic(
            Path::new(relative),
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::LockNotPublished,
        ));
    }
    let root = fs::canonicalize(root)?;
    let path = root.join(relative);
    ensure_safe_parent(&root, &path)?;
    atomic_write_absolute(&path, bytes)
}

fn atomic_write_absolute(path: &Path, bytes: &[u8]) -> Result<(), ScaffoldError> {
    // A bare file name (the default `riffdb.application.json`) has an empty
    // parent, which names the current directory but cannot be opened.
    let parent = path
        .parent()
        .ok_or(ScaffoldError::UnsafePath)
        .map(|parent| {
            if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            }
        })?;
    fs::create_dir_all(parent)?;
    // Open the directory before anything changes, so a directory that cannot
    // be synced refuses the write instead of failing after the rename.
    let directory = fs::File::open(parent)?;
    if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink()) {
        return Err(filesystem_diagnostic(
            path,
            FilesystemDiagnosticClass::Symlink,
            FileChangeDisposition::LockNotPublished,
        ));
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(ScaffoldError::UnsafePath)?;
    let mut temporary = None;
    for suffix in 0..128_u8 {
        let candidate = parent.join(format!(
            ".{name}.riffdb-write-{}-{suffix}",
            std::process::id()
        ));
        match fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&candidate)
        {
            Ok(file) => {
                temporary = Some((candidate, file));
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(ScaffoldError::Io(error)),
        }
    }
    let (temporary_path, mut file) = temporary.ok_or_else(|| {
        ScaffoldError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "temporary application output unavailable",
        ))
    })?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&temporary_path, fs::Permissions::from_mode(0o644))?;
        }
        fs::rename(&temporary_path, path)?;
        directory.sync_all()?;
        Ok::<(), io::Error>(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary_path);
    }
    result.map_err(ScaffoldError::Io)
}

fn workspace_lock_path(root: &Path, lock_path: Option<&Path>) -> Result<PathBuf, ScaffoldError> {
    let lock_path = lock_path.unwrap_or_else(|| Path::new(DEFAULT_LOCK_PATH));
    let canonical_root = fs::canonicalize(root)?;
    if lock_path.components().count() == 1
        && let Some(relative) = lock_path.to_str()
        && valid_relative_path(relative)
    {
        let candidate = canonical_root.join(lock_path);
        if fs::symlink_metadata(&candidate).is_ok_and(|metadata| metadata.file_type().is_symlink())
        {
            return Err(filesystem_diagnostic(
                lock_path,
                FilesystemDiagnosticClass::Symlink,
                FileChangeDisposition::NoFilesChanged,
            ));
        }
        ensure_safe_parent(&canonical_root, &candidate)?;
        return Ok(candidate);
    }
    let Some(file_name) = lock_path.file_name().and_then(|name| name.to_str()) else {
        return Err(filesystem_diagnostic(
            lock_path,
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::NoFilesChanged,
        ));
    };
    if !valid_relative_path(file_name) {
        return Err(filesystem_diagnostic(
            lock_path,
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    let parent = lock_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    ensure_no_symlink_in_lock_path(root, lock_path, parent)?;
    let Ok(canonical_parent) = fs::canonicalize(parent) else {
        return Err(filesystem_diagnostic(
            lock_path,
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::NoFilesChanged,
        ));
    };
    if !canonical_parent.starts_with(&canonical_root) {
        return Err(filesystem_diagnostic(
            lock_path,
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    let path = canonical_parent.join(file_name);
    ensure_safe_parent(&canonical_root, &path)?;
    Ok(path)
}

fn ensure_no_symlink_in_lock_path(
    root: &Path,
    lock_path: &Path,
    parent: &Path,
) -> Result<(), ScaffoldError> {
    let cwd = std::env::current_dir()?;
    let abs_root = if root.is_absolute() {
        root.to_path_buf()
    } else {
        cwd.join(root)
    };
    let mut current = if parent.is_absolute() {
        PathBuf::new()
    } else {
        cwd
    };
    for component in parent.components() {
        current.push(component);
        if abs_root.starts_with(&current) && abs_root != current {
            continue;
        }
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(filesystem_diagnostic(
                    lock_path,
                    FilesystemDiagnosticClass::Symlink,
                    FileChangeDisposition::NoFilesChanged,
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                return Err(filesystem_diagnostic(
                    lock_path,
                    FilesystemDiagnosticClass::PermissionDenied,
                    FileChangeDisposition::NoFilesChanged,
                ));
            }
            Err(error) => return Err(ScaffoldError::Io(error)),
        }
    }
    match fs::symlink_metadata(lock_path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(filesystem_diagnostic(
                lock_path,
                FilesystemDiagnosticClass::Symlink,
                FileChangeDisposition::NoFilesChanged,
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            return Err(filesystem_diagnostic(
                lock_path,
                FilesystemDiagnosticClass::PermissionDenied,
                FileChangeDisposition::NoFilesChanged,
            ));
        }
        Err(error) => return Err(ScaffoldError::Io(error)),
    }
    Ok(())
}

fn read_workspace_file(
    root: &Path,
    relative: &str,
    maximum: usize,
) -> Result<Vec<u8>, ScaffoldError> {
    if !valid_relative_path(relative) {
        return Err(filesystem_diagnostic(
            Path::new(relative),
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    let root = fs::canonicalize(root)?;
    let path = fs::canonicalize(root.join(relative))?;
    if !path.starts_with(&root) {
        return Err(filesystem_diagnostic(
            Path::new(relative),
            FilesystemDiagnosticClass::EscapesWorkspace,
            FileChangeDisposition::NoFilesChanged,
        ));
    }
    read_bounded(&path, maximum)
}

fn read_workspace_text(
    root: &Path,
    relative: &str,
    maximum: usize,
) -> Result<String, ScaffoldError> {
    String::from_utf8(read_workspace_file(root, relative, maximum)?)
        .map_err(|_| ScaffoldError::CompileQuery)
}

fn ensure_safe_parent(root: &Path, path: &Path) -> Result<(), ScaffoldError> {
    let parent = path.parent().ok_or(ScaffoldError::UnsafePath)?;
    let relative = parent
        .strip_prefix(root)
        .map_err(|_| ScaffoldError::UnsafePath)?;
    let mut current = root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(filesystem_diagnostic(
                    path,
                    FilesystemDiagnosticClass::Symlink,
                    FileChangeDisposition::LockNotPublished,
                ));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(filesystem_diagnostic(
                    path,
                    FilesystemDiagnosticClass::NotRegular,
                    FileChangeDisposition::LockNotPublished,
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(ScaffoldError::Io(error)),
        }
    }
    Ok(())
}

fn valid_relative_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.starts_with('\\')
        && !path.contains('\\')
        && !path.split('/').any(|part| {
            part.is_empty()
                || part == "."
                || part == ".."
                || part.bytes().any(|byte| byte.is_ascii_control())
        })
}

fn read_bounded(path: &Path, maximum: usize) -> Result<Vec<u8>, ScaffoldError> {
    let metadata = fs::metadata(path)?;
    let length = usize::try_from(metadata.len()).map_err(|_| ScaffoldError::SourceLimit)?;
    if length == 0 || length > maximum {
        return Err(ScaffoldError::SourceLimit);
    }
    let bytes = fs::read(path)?;
    if bytes.len() > maximum {
        return Err(ScaffoldError::SourceLimit);
    }
    Ok(bytes)
}

fn read_bounded_text(path: &Path, maximum: usize) -> Result<String, ScaffoldError> {
    String::from_utf8(read_bounded(path, maximum)?).map_err(|_| ScaffoldError::CompileQuery)
}

fn valid_application_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_APPLICATION_NAME_BYTES
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !value.ends_with('-')
        && !value.contains("--")
}

fn pascal(value: &str) -> String {
    value
        .split(['-', '_'])
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut characters = part.chars();
            characters.next().map_or_else(String::new, |first| {
                format!("{}{}", first.to_ascii_uppercase(), characters.as_str())
            })
        })
        .collect()
}

fn render(
    template: &str,
    application: &str,
    contract: &str,
    role: &str,
    module_client: &str,
) -> String {
    template
        .replace("{{APPLICATION_NAME}}", application)
        .replace("{{CONTRACT_NAME}}", contract)
        .replace("{{ROLE_NAME}}", role)
        .replace("{{MODULE_CLIENT}}", module_client)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(output, "{byte:02x}").expect("writing to a string cannot fail");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_output_drift_repair_command_parses_with_the_cli() {
        use clap::Parser as _;
        let arguments = LOCKED_GENERATE_REPAIR.split_whitespace();
        let parsed = crate::cli::Cli::try_parse_from(arguments)
            .expect("the recommended repair command is accepted by the CLI");
        assert!(matches!(
            parsed.command,
            crate::cli::TopLevel::Application {
                command: crate::cli::ApplicationCommand::Generate { locked: true, .. }
            }
        ));
        assert!(
            crate::cli::Cli::try_parse_from(["riffdb", "generate", "--locked"]).is_err(),
            "the previously recommended spelling must stay rejected"
        );
    }

    // req: OQ-004, OQ-006, OQ-016, OQ-058, OQ-061
    #[test]
    fn generated_application_operations_v5_topology_and_selection_are_exact() {
        assert_eq!(
            generated_operations_schema(false, false, false, false),
            GENERATED_OPERATIONS_V2
        );
        assert_eq!(
            generated_operations_schema(false, true, false, false),
            GENERATED_OPERATIONS_V3
        );
        assert_eq!(
            generated_operations_schema(false, false, true, false),
            GENERATED_OPERATIONS_V4
        );
        assert_eq!(
            generated_operations_schema(false, true, true, false),
            GENERATED_OPERATIONS_V4
        );
        for sdk in [false, true] {
            for vector in [false, true] {
                assert_eq!(
                    generated_operations_schema(true, sdk, vector, false),
                    GENERATED_OPERATIONS_V5
                );
            }
        }
        for pagination in [false, true] {
            for sdk in [false, true] {
                for vector in [false, true] {
                    assert_eq!(
                        generated_operations_schema(pagination, sdk, vector, true),
                        GENERATED_OPERATIONS_V7
                    );
                }
            }
        }
    }

    // req: MCP-020, MCP-021, MCP-026, MCP-040, MCP-045, DX-044, DX-047, VER-001, VER-002, VER-003, VER-004
    #[test]
    fn generated_mcp_command_catalog_v6_composes_authoritative_schemas() {
        let parent =
            tempfile::TempDir::with_prefix("riffdb-wp779-v6-test-").expect("scratch directory");
        let base = parent.path().join("app");
        create_application("v6-catalog", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");
        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("source JSON"))
                .expect("source value");
        source["generation"]["mcp"] = json!("generated/mcp/tools.json");
        fs::write(
            &source_path,
            serde_json::to_vec(&source).expect("updated source"),
        )
        .expect("write source with mcp");
        write_application_lock(&source_path, None).expect("write lock with mcp");
        let catalog: serde_json::Value = serde_json::from_slice(
            &fs::read(base.join("generated/mcp/tools.json")).expect("generated MCP catalog"),
        )
        .expect("catalog JSON");
        assert_eq!(catalog["schema"], GENERATED_OPERATIONS_V7);
        let predecessor = generated_operations_schema(
            catalog["tools"]
                .as_array()
                .expect("query registry")
                .iter()
                .any(|entry| {
                    entry["input_schema"]
                        .get("x-riffdb-continuationParameter")
                        .is_some()
                }),
            catalog.get("sdk_tools").is_some(),
            catalog.get("vector_tools").is_some(),
            false,
        );
        assert_eq!(catalog["predecessor_schema"], predecessor);

        let contract_source = fs::read_to_string(base.join("riffdb/contract.riff"))
            .expect("generated contract source");
        let bundle = compile_contract_source(&contract_source).expect("compiled contract");
        let fixed = fixed_tool_registry().expect("fixed registry");
        let envelope = fixed
            .operation_schemas()
            .iter()
            .find(|schema| schema.schema_id() == "riffdb.command-operation-envelope/v1")
            .expect("accepted operation envelope");
        let commands = catalog["commands"].as_array().expect("commands");
        assert!(!commands.is_empty());
        assert!(
            commands
                .iter()
                .any(|command| command["idempotency_input"].is_string()),
            "the scaffold's mutating command declares its idempotency input"
        );
        for command in commands {
            // Every entry states its idempotency input, `null` included, and a
            // contract command's is exactly the input its plan declares.
            let stated = command
                .as_object()
                .expect("command entry")
                .get("idempotency_input")
                .expect("idempotency input is always stated");
            if let Some(plan) = bundle
                .commands()
                .iter()
                .find(|plan| plan.name() == command["operation_name"])
            {
                let declared = plan
                    .idempotency_input()
                    .and_then(|id| plan.input().record().field(id))
                    .map(|field| field.name());
                assert_eq!(stated.as_str(), declared);
            } else {
                assert!(stated.is_null());
            }
            let identity = command["mcp_identity"]
                .as_object()
                .expect("closed identity");
            assert_eq!(
                identity.keys().map(String::as_str).collect::<Vec<_>>(),
                [
                    "command_id",
                    "composed_output",
                    "input_schema",
                    "operation_envelope",
                    "outcome_schema",
                    "tool_name",
                ]
            );
            let command_id = u32::try_from(identity["command_id"].as_u64().expect("command id"))
                .expect("u32 command id");
            assert_ne!(command_id, 0);
            let plan = bundle
                .commands()
                .iter()
                .find(|plan| plan.command_id().get() == command_id)
                .expect("bound command");
            assert_eq!(command["operation_name"], plan.name());
            let exact_name = bundle
                .mcp_command_names()
                .get(plan.command_id())
                .expect("compiler name");
            assert_eq!(identity["tool_name"], exact_name.tool_name().as_str());

            let input_artifact = bundle
                .schema_artifacts()
                .iter()
                .find(|artifact| {
                    artifact.key()
                        == riffdb_contract_ir::SchemaArtifactKey::CommandInput(plan.command_id())
                })
                .expect("compiler input schema");
            let outcome_artifact = bundle
                .schema_artifacts()
                .iter()
                .find(|artifact| {
                    artifact.key()
                        == riffdb_contract_ir::SchemaArtifactKey::CommandOutcomeUnion(
                            plan.command_id(),
                        )
                })
                .expect("compiler outcome schema");
            let compiler_input =
                serde_json::from_str::<serde_json::Value>(input_artifact.canonical_json())
                    .expect("compiler input JSON");
            let compiler_outcome =
                serde_json::from_str::<serde_json::Value>(outcome_artifact.canonical_json())
                    .expect("compiler outcome JSON");
            assert_compiler_identity_child(
                &identity["input_schema"],
                command_id,
                "command_input",
                &format!("riffdb.generated-schema/command-input/{command_id}/v1"),
                input_artifact.hash().as_bytes(),
            );
            assert_compiler_identity_child(
                &identity["outcome_schema"],
                command_id,
                "command_outcome_union",
                &format!("riffdb.generated-schema/command-outcome-union/{command_id}/v1"),
                outcome_artifact.hash().as_bytes(),
            );
            assert_schema_identity_child(
                &identity["operation_envelope"],
                "riffdb.command-operation-envelope/v1",
                &envelope.schema_hash_bytes(),
            );

            let descriptor = command["mcp_descriptor"]
                .as_object()
                .expect("closed descriptor");
            assert_eq!(
                descriptor.keys().map(String::as_str).collect::<Vec<_>>(),
                [
                    "annotations",
                    "description",
                    "inputSchema",
                    "name",
                    "outputSchema",
                    "title",
                ]
            );
            assert_eq!(descriptor["name"], identity["tool_name"]);
            assert_eq!(descriptor["inputSchema"], compiler_input);
            assert_eq!(
                descriptor["annotations"],
                json!({
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false,
                    "readOnlyHint": false,
                })
            );
            let composed_bytes =
                serde_json::to_vec(&descriptor["outputSchema"]).expect("canonical composed schema");
            let composed_hash = hash_schema(&composed_bytes);
            assert_schema_identity_child(
                &identity["composed_output"],
                "riffdb.command-operation-envelope/v1+compiler-outcome",
                composed_hash.as_bytes(),
            );
            let mut expected_outcome = compiler_outcome;
            expected_outcome
                .as_object_mut()
                .expect("outcome object")
                .remove("$schema");
            assert_eq!(
                descriptor["outputSchema"]["$defs"]["outcome"],
                expected_outcome
            );
        }

        for query in catalog["tools"].as_array().expect("query registry") {
            let descriptor = query["mcp_descriptor"]
                .as_object()
                .expect("closed query descriptor");
            assert_eq!(
                descriptor.keys().map(String::as_str).collect::<Vec<_>>(),
                [
                    "annotations",
                    "description",
                    "inputSchema",
                    "name",
                    "outputSchema",
                    "title",
                ]
            );
            assert_eq!(descriptor["name"], query["name"]);
            assert_eq!(descriptor["inputSchema"], query["input_schema"]);
            assert_eq!(descriptor["outputSchema"], query["result_schema"]);
            assert_eq!(
                descriptor["annotations"],
                json!({
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false,
                    "readOnlyHint": true,
                })
            );
        }

        let first = &commands[0];
        let first_id = first["mcp_identity"]["command_id"]
            .as_u64()
            .expect("command id");
        let first_command_id = u32::try_from(first_id).expect("u32 command id");
        let first_artifact = bundle
            .schema_artifacts()
            .iter()
            .find(|artifact| {
                artifact.key()
                    == riffdb_contract_ir::SchemaArtifactKey::CommandOutcomeUnion(
                        bundle
                            .commands()
                            .iter()
                            .find(|plan| plan.command_id().get() == first_command_id)
                            .expect("first command")
                            .command_id(),
                    )
            })
            .expect("first compiler outcome");
        let valid_outcome = SchemaDocument::from_public_generated(
            McpGeneratedSchemaKind::CommandOutcomeUnion,
            first_command_id,
            first_artifact.hash().as_bytes(),
            first_artifact.canonical_json(),
        )
        .expect("valid compiler outcome schema");
        let mut outcome_with_definitions =
            serde_json::from_str::<serde_json::Value>(first_artifact.canonical_json())
                .expect("compiler outcome JSON");
        outcome_with_definitions
            .as_object_mut()
            .expect("outcome object")
            .insert("$defs".to_owned(), json!({"forbidden": {"type": "string"}}));
        let canonical = serde_json::to_string(&outcome_with_definitions).expect("canonical JSON");
        let rejected_outcome = SchemaDocument::from_public_parts(
            format!("riffdb.generated-schema/command-outcome-union/{first_id}/v1"),
            hash_schema(canonical.as_bytes()).as_bytes(),
            canonical,
        )
        .expect("individually valid outcome schema");
        assert!(
            riffdb_api_mcp::compose_command_result_schema(&rejected_outcome, envelope).is_err()
        );

        let wrong_envelope_id = SchemaDocument::from_public_parts(
            "riffdb.command-operation-envelope/v2",
            &envelope.schema_hash_bytes(),
            envelope.canonical_json(),
        )
        .expect("individually valid wrong envelope identity");
        assert!(
            riffdb_api_mcp::compose_command_result_schema(&valid_outcome, &wrong_envelope_id)
                .is_err()
        );
        let mut wrong_envelope_body =
            serde_json::from_str::<serde_json::Value>(envelope.canonical_json())
                .expect("envelope JSON");
        wrong_envelope_body["$defs"]["outcome"] = json!({"type": "object"});
        let wrong_envelope_body =
            serde_json::to_string(&wrong_envelope_body).expect("canonical envelope JSON");
        let wrong_envelope_body = SchemaDocument::from_public_parts(
            envelope.schema_id(),
            hash_schema(wrong_envelope_body.as_bytes()).as_bytes(),
            wrong_envelope_body,
        )
        .expect("individually valid wrong envelope body");
        assert!(
            riffdb_api_mcp::compose_command_result_schema(&valid_outcome, &wrong_envelope_body,)
                .is_err()
        );
        assert!(
            SchemaDocument::from_public_parts(
                envelope.schema_id(),
                &[0; 32],
                envelope.canonical_json(),
            )
            .is_err()
        );
        assert!(
            SchemaDocument::from_public_generated(
                McpGeneratedSchemaKind::CommandInput,
                0,
                first_artifact.hash().as_bytes(),
                first_artifact.canonical_json(),
            )
            .is_err()
        );

        let budget =
            compile_contract_source(include_str!("../../../contracts/examples/budget.riff"))
                .expect("budget contract");
        let empty_module = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("catalog_parity").expect("module name"),
                QueryModuleVersion::new(1).expect("module version"),
                Vec::new(),
            )
            .expect("empty module candidate"),
            &budget,
        )
        .expect("empty module");
        let budget_commands =
            generate_mcp_commands(&empty_module, &budget).expect("budget commands");
        assert!(budget_commands.len() >= 2);
        let mut rebound = budget_commands[0].clone();
        rebound.command_id = budget_commands[1].command_id;
        assert!(render_command_registry_entry(&rebound, &budget).is_err());
        let mut stale_name = budget_commands[0].clone();
        stale_name.mcp_tool_name = stale_name.mcp_tool_name.replace('_', ".");
        assert!(render_command_registry_entry(&stale_name, &budget).is_err());
        let mut substituted_schema = budget_commands[0].clone();
        substituted_schema.compiler_input_schema = budget_commands[1].compiler_input_schema.clone();
        substituted_schema.input_schema_hash = budget_commands[1].input_schema_hash;
        assert!(render_command_registry_entry(&substituted_schema, &budget).is_err());
    }

    fn assert_compiler_identity_child(
        value: &serde_json::Value,
        command_id: u32,
        key: &str,
        schema_id: &str,
        schema_hash: &[u8; 32],
    ) {
        let child = value.as_object().expect("compiler identity child");
        assert_eq!(
            child.keys().map(String::as_str).collect::<Vec<_>>(),
            ["command_id", "key", "schema_hash", "schema_id"]
        );
        assert_eq!(child["command_id"], command_id);
        assert_eq!(child["key"], key);
        assert_eq!(child["schema_id"], schema_id);
        assert_eq!(child["schema_hash"], hex(schema_hash));
        assert_lower_hex_hash(&child["schema_hash"]);
    }

    fn assert_schema_identity_child(
        value: &serde_json::Value,
        schema_id: &str,
        schema_hash: &[u8; 32],
    ) {
        let child = value.as_object().expect("schema identity child");
        assert_eq!(
            child.keys().map(String::as_str).collect::<Vec<_>>(),
            ["schema_hash", "schema_id"]
        );
        assert_eq!(child["schema_id"], schema_id);
        assert_eq!(child["schema_hash"], hex(schema_hash));
        assert_lower_hex_hash(&child["schema_hash"]);
    }

    fn assert_lower_hex_hash(value: &serde_json::Value) {
        let value = value.as_str().expect("hash text");
        assert_eq!(value.len(), 64);
        assert!(
            value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
    }

    // req: MCP-001, MCP-020, MCP-021, MCP-026, MCP-040, MCP-043, MCP-045, DX-044, DX-047, DX-049, VER-001, VER-002, VER-003, VER-004, VER-008
    #[test]
    fn generated_mcp_catalog_v6_topology_and_lock_migration_are_exact() {
        let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cli_manifest = fs::read_to_string(repository.join("crates/riffdb-cli/Cargo.toml"))
            .expect("CLI manifest");
        assert!(cli_manifest.contains(
            "riffdb-api-mcp = { version = \"0.3.3\", path = \"../riffdb-api-mcp\", default-features = false }"
        ));
        let lock = fs::read_to_string(repository.join("Cargo.lock")).expect("workspace lock");
        let cli_package = lock
            .split("[[package]]")
            .find(|package| package.contains("name = \"riffdb-cli\""))
            .expect("CLI lock package");
        assert!(cli_package.contains(" \"riffdb-api-mcp\","));

        let topology: serde_json::Value = serde_json::from_slice(
            &fs::read(repository.join("release/version-topology-v1.json"))
                .expect("version topology"),
        )
        .expect("version topology JSON");
        let generated_catalog = topology["domains"]
            .as_array()
            .expect("topology domains")
            .iter()
            .find(|domain| domain["id"] == "generated_surface.application_operations")
            .expect("generated catalog topology");
        let exact_identities = json!([
            GENERATED_OPERATIONS_V2,
            GENERATED_OPERATIONS_V3,
            GENERATED_OPERATIONS_V4,
            GENERATED_OPERATIONS_V5,
            GENERATED_OPERATIONS_V7,
        ]);
        assert_eq!(generated_catalog["readable_identities"], exact_identities);
        assert_eq!(generated_catalog["writable_identities"], exact_identities);
        assert_eq!(generated_catalog["current_identities"], exact_identities);
        assert_eq!(generated_catalog["writer_policy"], "least_sufficient");

        for (application, schema, predecessor, artifact_hash) in [
            (
                "agent-alpha",
                riffdb_query_module::APPLICATION_LOCK_SCHEMA_V3,
                GENERATED_OPERATIONS_V2,
                "5bdff4eae2721bfd44591b0236f536b13cbc37230594aa974859072178865c60",
            ),
            (
                "ticketdesk",
                riffdb_query_module::APPLICATION_LOCK_SCHEMA_V6,
                GENERATED_OPERATIONS_V5,
                "0b304414aac76373dc0eb1e0fb49aa05981d742b880fe97d0dbbf6e59fa75472",
            ),
        ] {
            let root = repository.join("examples").join(application);
            let catalog_bytes =
                fs::read(root.join("generated/mcp/tools.json")).expect("generated MCP catalog");
            let catalog: serde_json::Value =
                serde_json::from_slice(&catalog_bytes).expect("generated catalog JSON");
            assert_eq!(catalog["schema"], GENERATED_OPERATIONS_V7);
            assert_eq!(catalog["predecessor_schema"], predecessor);
            assert!(
                catalog["commands"]
                    .as_array()
                    .is_some_and(|commands| !commands.is_empty())
            );
            assert!(
                catalog["commands"]
                    .as_array()
                    .expect("commands")
                    .iter()
                    .all(|command| command.get("mcp_identity").is_some()
                        && command.get("mcp_descriptor").is_some())
            );
            assert!(
                catalog["tools"]
                    .as_array()
                    .expect("queries")
                    .iter()
                    .all(|query| query.get("mcp_descriptor").is_some())
            );

            let lock_bytes =
                fs::read(root.join(DEFAULT_LOCK_PATH)).expect("exact application lock");
            let decoded = ApplicationLock::decode_canonical(&lock_bytes).expect("canonical lock");
            assert_eq!(decoded.schema(), schema);
            let mcp_artifact = decoded
                .artifacts()
                .iter()
                .find(|artifact| artifact.kind() == GeneratedApplicationArtifactKind::Mcp)
                .expect("MCP artifact");
            assert_eq!(mcp_artifact.path(), "generated/mcp/tools.json");
            assert_eq!(hex(mcp_artifact.content_hash().as_bytes()), artifact_hash);
            assert_eq!(
                mcp_artifact.content_hash(),
                hash_generated_artifact(&catalog_bytes)
            );
            assert_eq!(
                preview_application_lock(&root.join("riffdb.application.json"))
                    .expect("read-only migration preview"),
                lock_bytes
            );
            check_application_lock(&root.join("riffdb.application.json"), None)
                .expect("explicit exact acceptance");
        }

        let old_root = repository.join("fixtures/compatibility/wp779-pre-v6-better-auth");
        let old_catalog_bytes =
            fs::read(old_root.join("generated/mcp/tools.json")).expect("old exact catalog");
        let old_catalog: serde_json::Value =
            serde_json::from_slice(&old_catalog_bytes).expect("old catalog JSON");
        assert_ne!(old_catalog["schema"], GENERATED_OPERATIONS_V7);
        assert!(old_catalog.get("predecessor_schema").is_none());
        assert!(
            old_catalog["commands"]
                .as_array()
                .expect("old commands")
                .iter()
                .all(|command| command.get("mcp_identity").is_none()
                    && command.get("mcp_descriptor").is_none())
        );
        let old_lock = ApplicationLock::decode_canonical(
            &fs::read(old_root.join(DEFAULT_LOCK_PATH)).expect("old exact lock"),
        )
        .expect("old lock remains readable");
        let old_mcp_artifact = old_lock
            .artifacts()
            .iter()
            .find(|artifact| artifact.kind() == GeneratedApplicationArtifactKind::Mcp)
            .expect("old MCP artifact");
        assert_eq!(
            old_mcp_artifact.content_hash(),
            hash_generated_artifact(&old_catalog_bytes)
        );

        let temporary =
            tempfile::TempDir::with_prefix("riffdb-wp779-v8-migration-").expect("scratch");
        let migrated = temporary.path().join("application");
        create_application("v8-migration", ScaffoldLanguage::Rust, &migrated)
            .expect("predecessor scaffold");
        let source_path = migrated.join("riffdb.application.json");
        let predecessor_lock = ApplicationLock::decode_canonical(
            &fs::read(migrated.join(DEFAULT_LOCK_PATH)).expect("predecessor lock"),
        )
        .expect("predecessor lock decode");
        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("source")).expect("source JSON");
        source["schema"] = json!(riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7);
        source["generation"] = json!({"mcp": "generated/mcp/tools.json"});
        for role in source["roles"].as_array_mut().expect("roles") {
            role["row_policies"] = json!([]);
        }
        let source =
            ApplicationSourceManifest::parse(&serde_json::to_string(&source).expect("source JSON"))
                .expect("V7 source");
        fs::write(&source_path, source.canonical_bytes()).expect("write V7 source");
        let preview = preview_application_lock(&source_path).expect("V8 lock preview");
        let preview_lock = ApplicationLock::decode_canonical(&preview).expect("V8 preview");
        assert_eq!(
            preview_lock.schema(),
            riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
        );
        assert_ne!(preview_lock.identity(), predecessor_lock.identity());
        write_application_lock(&source_path, None).expect("accept V8 lock migration");
        assert_eq!(
            fs::read(migrated.join(DEFAULT_LOCK_PATH)).expect("written V8 lock"),
            preview
        );
        check_application_lock(&source_path, None).expect("exact migrated V8 closure");
    }

    #[test]
    fn current_application_generation_uses_the_symbolic_lock_rules() {
        let base = tempfile::TempDir::with_prefix("riffdb-v4-generate-dispatch-test-")
            .expect("scratch directory");
        let source_path = base.path().join("riffdb.application.json");
        for schema in [
            "riffdb.application-source/v4",
            "riffdb.application-source/v5",
            "riffdb.application-source/v6",
        ] {
            fs::write(&source_path, format!(r#"{{"schema":"{schema}"}}"#)).expect("source");

            assert!(matches!(
                generate_application(&source_path, false, None),
                Err(ScaffoldError::LockRequired)
            ));
            assert!(matches!(
                generate_application(&source_path, true, None),
                Err(ScaffoldError::Io(error)) if error.kind() == io::ErrorKind::NotFound
            ));
        }
    }

    #[test]
    fn rejects_unsafe_or_ambiguous_names_before_writing() {
        for name in ["", "../app", "App", "app_name", "app--name", "app-"] {
            assert!(!valid_application_name(name), "{name}");
        }
        assert!(valid_application_name("order-desk2"));
    }

    #[test]
    fn v2_migration_preview_is_pure_and_write_changes_only_source() {
        let parent = tempfile::TempDir::with_prefix("riffdb-application-migrate-test-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("migrate-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");
        let lock_path = base.join(DEFAULT_LOCK_PATH);
        let mut legacy: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("source JSON"))
                .expect("source value");
        legacy["schema"] = json!(riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V1);
        legacy
            .as_object_mut()
            .expect("source object")
            .remove("migrations");
        legacy
            .as_object_mut()
            .expect("source object")
            .remove("reactive_modules");
        let generation = legacy["generation"].as_object_mut().expect("generation");
        generation.remove("go");
        generation.remove("python");
        generation.insert(
            "typescript".to_owned(),
            json!("generated/typescript/client.ts"),
        );
        generation.insert("mcp".to_owned(), json!("generated/mcp/tools.json"));
        for role in legacy["roles"].as_array_mut().expect("roles") {
            let role = role.as_object_mut().expect("role");
            role.remove("agent_subscriptions");
            role.remove("event_streams");
            role.remove("watch_queries");
            role.remove("row_policies");
        }
        let legacy = ApplicationSourceManifest::parse(
            &serde_json::to_string(&legacy).expect("legacy source"),
        )
        .expect("legacy V1");
        fs::write(&source_path, legacy.canonical_bytes()).expect("write legacy source");
        let original_source = fs::read(&source_path).expect("source");
        let original_lock = fs::read(&lock_path).expect("lock");

        let preview = migrate_application_source_v2(&source_path, false).expect("preview");
        assert_eq!(
            fs::read(&source_path).expect("unchanged source"),
            original_source
        );
        assert_eq!(fs::read(&lock_path).expect("unchanged lock"), original_lock);
        let migrated = ApplicationSourceManifest::decode_canonical(&preview).expect("canonical v2");
        assert_eq!(
            migrated.schema(),
            riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V2
        );
        assert_eq!(
            migrated.generation().python(),
            Some("generated/python/client.py")
        );

        assert_eq!(
            migrate_application_source_v2(&source_path, true).expect("write"),
            preview
        );
        assert_eq!(fs::read(&source_path).expect("migrated source"), preview);
        assert_eq!(fs::read(&lock_path).expect("unchanged lock"), original_lock);
        assert!(!base.join("generated/python/client.py").exists());
    }

    #[test]
    fn python_name_collision_reports_the_offending_contract_span() {
        let parent = tempfile::TempDir::with_prefix("riffdb-python-collision-test-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("collision-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");
        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("source JSON"))
                .expect("source value");
        source["generation"]["python"] = json!("src/collision_app/generated.py");
        fs::write(
            &source_path,
            serde_json::to_vec(&source).expect("source with python"),
        )
        .expect("write source with python");
        let contract_path = base.join("riffdb/contract.riff");
        let contract = fs::read_to_string(&contract_path).expect("contract");
        let contract = contract.replace(
            "contract CollisionApp version 1 {\n",
            "contract CollisionApp version 1 {\n  enum Collision { fooBar, foo_bar }\n",
        );
        fs::write(&contract_path, &contract).expect("collision contract");

        let diagnostics = match compile_symbolic_application(&source_path) {
            Err(ScaffoldError::Authoring(diagnostics)) => diagnostics,
            Ok(_) | Err(_) => panic!("expected source-spanned authoring diagnostic"),
        };
        let diagnostic = &diagnostics.as_slice()[0];
        let span = diagnostic.span().expect("source span");
        assert_eq!(diagnostic.code().as_str(), "RDB-GEN001");
        assert_eq!(
            diagnostic.stage(),
            riffdb_diagnostics::AuthoringStage::Generation
        );
        assert_eq!(diagnostic.path().as_str(), "riffdb/contract.riff");
        assert_eq!(
            &contract[span.start() as usize..span.end() as usize],
            "foo_bar"
        );
        assert_eq!(
            diagnostic.symbol_path(),
            &["enum", "Collision", "variant", "foo_bar"]
        );
    }

    #[test]
    fn rust_scaffold_lock_places_the_rendered_root_package_canonically() {
        let early = render_cargo_lock(
            "agent-alpha-smoke",
            "AgentAlphaSmoke",
            "AgentAlphaSmokeApplication",
            "AgentAlphaSmokeClient",
        )
        .expect("early lock");
        assert!(
            early
                .find("name = \"agent-alpha-smoke\"")
                .expect("root package")
                < early
                    .find("name = \"aho-corasick\"")
                    .expect("first dependency")
        );

        let later = render_cargo_lock(
            "order-desk",
            "OrderDesk",
            "OrderDeskApplication",
            "OrderDeskClient",
        )
        .expect("later lock");
        let first = later
            .find("name = \"aho-corasick\"")
            .expect("first dependency");
        let root = later.find("name = \"order-desk\"").expect("root package");
        let tokio = later.find("name = \"tokio\"").expect("later dependency");
        assert!(first < root);
        assert!(root < tokio);
    }

    #[test]
    fn scaffold_is_deterministic_and_compiled() {
        let base = tempfile::TempDir::with_prefix("riffdb-new-test-deterministic-")
            .expect("scratch directory");
        let first = base.path().join("first");
        let second = base.path().join("second");
        create_application("order-desk", ScaffoldLanguage::Rust, &first).expect("first");
        create_application("order-desk", ScaffoldLanguage::Rust, &second).expect("second");
        for relative in [
            "AUTHORING.md",
            "Cargo.lock",
            "riffdb.application.json",
            "riffdb.application.lock.json",
            "riffdb/contract.riff",
            "riffdb/queries/item_page.riffq",
            "generated/riffdb.application.exact.json",
            "generated/riffdb.contract.bundle",
            "generated/rust/client.rs",
        ] {
            assert_eq!(
                fs::read(first.join(relative)).expect("first file"),
                fs::read(second.join(relative)).expect("second file"),
                "{relative}"
            );
        }
        let cargo_lock = fs::read_to_string(first.join("Cargo.lock")).expect("Cargo lock");
        assert!(cargo_lock.contains("name = \"order-desk\""));
        assert!(!cargo_lock.contains("{{APPLICATION_NAME}}"));
        assert!(cargo_lock.contains(&format!(
            "name = \"riffdb-client-rust\"\nversion = \"{}\"",
            env!("CARGO_PKG_VERSION")
        )));
        let authoring = fs::read_to_string(first.join("AUTHORING.md")).expect("authoring guide");
        assert!(authoring.contains("exactMoney(\"USD\", \"25.00\")"));
        assert!(authoring.contains("application code never decodes transport JSON"));
        let source_text =
            fs::read_to_string(first.join("riffdb.application.json")).expect("source");
        ApplicationSourceManifest::parse(&source_text).expect("valid pretty source");
        let lock = fs::read(first.join(DEFAULT_LOCK_PATH)).expect("lock");
        ApplicationLock::decode_canonical(&lock).expect("canonical lock");
        check_application_lock(&first.join("riffdb.application.json"), None).expect("check");
        generate_application(&first.join("riffdb.application.json"), true, None)
            .expect("regenerate");
        fs::write(
            first.join("riffdb/queries/item_page.riffq"),
            b"query ItemPage() { outcomes Found }\n",
        )
        .expect("change pinned source");
        assert!(matches!(
            generate_application(&first.join("riffdb.application.json"), true, None),
            Err(ScaffoldError::CompileQuery
                | ScaffoldError::IdentityMismatch
                | ScaffoldError::Authoring(_))
        ));
        assert!(create_application("order-desk", ScaffoldLanguage::Rust, &first).is_err());
    }

    #[test]
    fn go_scaffold_is_exact_offline_and_application_only() {
        let parent =
            tempfile::TempDir::with_prefix("riffdb-new-test-go-").expect("scratch directory");
        let base = parent.path().join("app");
        create_application("order-desk", ScaffoldLanguage::Go, &base).expect("Go scaffold");
        let source = ApplicationSourceManifest::parse(
            &fs::read_to_string(base.join("riffdb.application.json")).expect("source"),
        )
        .expect("valid v7 source");
        assert_eq!(
            source.schema(),
            riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7
        );
        assert_eq!(source.generation().go(), Some("generated/go/client.go"));
        let lock = ApplicationLock::decode_canonical(
            &fs::read(base.join(DEFAULT_LOCK_PATH)).expect("lock"),
        )
        .expect("canonical lock");
        assert_eq!(
            lock.schema(),
            riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
        );
        for required in [
            "go.mod",
            "main.go",
            "generated/go/client.go",
            "third_party/riffdb-application/go.mod",
            "third_party/riffdb-application/runtime.go",
        ] {
            assert!(base.join(required).is_file(), "missing {required}");
        }
        let generated =
            fs::read_to_string(base.join("generated/go/client.go")).expect("generated Go client");
        for forbidden in ["google.golang.org/grpc", "credential", "protobuf"] {
            assert!(
                !generated.contains(forbidden),
                "forbidden Go surface: {forbidden}"
            );
        }
        check_application_lock(&base.join("riffdb.application.json"), None)
            .expect("exact Go scaffold");
    }

    #[test]
    fn v7_go_only_application_emits_a_transient_exact_runtime_catalog() {
        let parent = tempfile::TempDir::with_prefix("riffdb-go-runtime-catalog-test-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("go-catalog", ScaffoldLanguage::Go, &base).expect("Go scaffold");
        let source_path = base.join("riffdb.application.json");
        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("source JSON"))
                .expect("source value");
        source["schema"] = json!(riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V7);
        source["generation"] = json!({"go": "generated/go/client.go"});
        for role in source["roles"].as_array_mut().expect("roles") {
            role["row_policies"] = json!([]);
        }
        fs::write(
            &source_path,
            ApplicationSourceManifest::parse(&serde_json::to_string(&source).expect("source JSON"))
                .expect("V7 Go-only source")
                .canonical_bytes(),
        )
        .expect("write source");
        write_application_lock(&source_path, None).expect("write sparse lock");
        for undeclared in [
            "generated/mcp/tools.json",
            "generated/python/client.py",
            "generated/rust/client.rs",
            "generated/typescript/client.ts",
        ] {
            if base.join(undeclared).exists() {
                fs::remove_file(base.join(undeclared)).expect("remove undeclared artifact");
            }
        }

        let catalog = runtime_operation_catalog(&source_path, None).expect("runtime catalog");
        let catalog: serde_json::Value = serde_json::from_slice(&catalog).expect("catalog JSON");
        let lock = ApplicationLock::decode_canonical(
            &fs::read(base.join(DEFAULT_LOCK_PATH)).expect("lock"),
        )
        .expect("canonical lock");
        assert_eq!(
            lock.schema(),
            riffdb_query_module::APPLICATION_LOCK_SCHEMA_V8
        );
        assert!(
            lock.artifacts()
                .iter()
                .all(|artifact| artifact.kind() != GeneratedApplicationArtifactKind::Mcp)
        );
        assert_eq!(
            catalog["application_manifest_hash"],
            json!(hex(lock.manifest_hash().as_bytes()))
        );
        assert!(!base.join("generated/mcp/tools.json").exists());
    }

    #[test]
    fn scaffold_accepts_an_existing_empty_directory() {
        let parent = tempfile::TempDir::with_prefix("riffdb-new-test-existing-empty-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        fs::create_dir(&base).expect("existing empty directory");

        create_application("order-desk", ScaffoldLanguage::Rust, &base)
            .expect("scaffold existing empty directory");

        check_application_lock(&base.join("riffdb.application.json"), None)
            .expect("complete exact application");
    }

    #[test]
    fn existing_directory_publication_orders_the_exact_lock_last() {
        let mut entries = vec![
            DEFAULT_LOCK_PATH.into(),
            "riffdb.application.json".into(),
            "generated".into(),
            "riffdb".into(),
        ];
        sort_scaffold_entries(&mut entries);
        assert_eq!(
            entries.last().and_then(|entry| entry.to_str()),
            Some(DEFAULT_LOCK_PATH)
        );
    }

    #[test]
    fn scaffold_rejects_files_and_nonempty_directories_without_changes() {
        let parent =
            tempfile::TempDir::with_prefix("riffdb-new-test-occupied-").expect("scratch directory");
        let file = parent.path().join("file");
        let nonempty = parent.path().join("nonempty");
        fs::write(&file, b"retain file\n").expect("fixture file");
        fs::create_dir(&nonempty).expect("fixture directory");
        fs::write(nonempty.join("retain.txt"), b"retain directory\n").expect("fixture entry");

        assert!(create_application("order-desk", ScaffoldLanguage::Rust, &file).is_err());
        assert!(create_application("order-desk", ScaffoldLanguage::Rust, &nonempty).is_err());
        assert_eq!(fs::read(&file).expect("retained file"), b"retain file\n");
        assert_eq!(
            fs::read(nonempty.join("retain.txt")).expect("retained entry"),
            b"retain directory\n"
        );
    }

    #[cfg(unix)]
    #[test]
    fn scaffold_rejects_a_destination_symlink_without_touching_its_target() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::TempDir::with_prefix("riffdb-new-test-destination-symlink-")
            .expect("scratch directory");
        let target = parent.path().join("target");
        let destination = parent.path().join("destination");
        fs::create_dir(&target).expect("target");
        symlink(&target, &destination).expect("destination symlink");

        assert!(create_application("order-desk", ScaffoldLanguage::Rust, &destination).is_err());
        assert!(
            fs::read_dir(&target)
                .expect("target remains")
                .next()
                .is_none()
        );
        fs::remove_file(destination).expect("remove symlink");
    }

    #[test]
    fn application_check_is_read_only_and_lock_check_detects_artifact_drift() {
        let parent = tempfile::TempDir::with_prefix("riffdb-lock-test-read-only-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("safe-app", ScaffoldLanguage::Typescript, &base).expect("scaffold");
        let source = base.join("riffdb.application.json");
        let generated = base.join("generated/typescript/client.ts");
        let lock = base.join(DEFAULT_LOCK_PATH);
        fs::remove_file(&generated).expect("remove generated");
        fs::remove_file(&lock).expect("remove lock");

        let status = check_application(&source).expect("read-only compile");
        assert!(matches!(status, ApplicationCheckStatus::SourceOnly { .. }));
        assert_eq!(status.seed_input_count(), 1);
        let preview = preview_application_lock(&source).expect("read-only lock preview");
        assert!(!generated.exists());
        assert!(!lock.exists());

        write_application_lock(&source, None).expect("write lock");
        assert_eq!(preview, fs::read(&lock).expect("written lock"));
        fs::write(&generated, b"substituted\n").expect("substitute output");
        let check_error = check_application(&source).expect_err("application check rejects drift");
        assert_eq!(
            check_error
                .diagnostics()
                .expect("structured drift")
                .as_slice()[0]
                .code()
                .as_str(),
            "RDB-AL008"
        );
        let error = check_application_lock(&source, None).expect_err("artifact drift rejected");
        let diagnostics = error
            .diagnostics()
            .expect("artifact drift has a structured public diagnostic");
        let [diagnostic] = diagnostics.as_slice() else {
            panic!("artifact drift returns exactly one diagnostic");
        };
        assert_eq!(diagnostic.code().as_str(), "RDB-AL008");
        assert_eq!(diagnostic.path().as_str(), DEFAULT_LOCK_PATH);
        assert!(
            diagnostic
                .summary()
                .contains("generated/typescript/client.ts"),
            "unexpected summary: {}",
            diagnostic.summary()
        );
        assert!(
            diagnostic.help().is_some_and(|help| help
                .contains("`riffdb application generate --locked`")
                && !help.contains("`riffdb generate --locked`")
                && help.contains("riffdb.toml")),
            "unexpected help: {:?}",
            diagnostic.help()
        );

        let original_lock_json: serde_json::Value =
            serde_json::from_slice(&preview).expect("parse lock json");
        let mut modified_query_lock = original_lock_json.clone();
        modified_query_lock["modules"][0]["queries"][0]["source_hash"] =
            serde_json::Value::String("0".repeat(64));
        let (query_summary, query_help) =
            describe_lock_drift_json(&modified_query_lock, &original_lock_json);
        assert!(
            query_summary.contains("query `")
                && query_summary.contains("source hash does not match"),
            "unexpected query drift summary: {query_summary}"
        );
        assert!(
            query_help.contains("riffdb/queries/"),
            "unexpected query drift help: {query_help}"
        );

        let mut modified_artifact_lock = original_lock_json.clone();
        modified_artifact_lock["artifacts"][0]["content_hash"] =
            serde_json::Value::String("0".repeat(64));
        let (artifact_summary, _) =
            describe_lock_drift_json(&modified_artifact_lock, &original_lock_json);
        assert!(
            artifact_summary.contains("generated artifact `"),
            "unexpected artifact drift summary: {artifact_summary}"
        );

        let status =
            check_application_sources(&source).expect("source-only check ignores exact artifacts");
        assert!(matches!(status, ApplicationCheckStatus::SourceOnly { .. }));
        assert_eq!(status.seed_input_count(), 1);
        assert_eq!(
            fs::read(&generated).expect("source-only check is read-only"),
            b"substituted\n"
        );

        let mut source_json: serde_json::Value =
            serde_json::from_slice(&fs::read(&source).expect("source")).expect("source json");
        source_json["seed_inputs"] = json!([]);
        fs::write(
            &source,
            serde_json::to_vec_pretty(&source_json).expect("source without seed"),
        )
        .expect("remove seed plan");
        let status = check_application_sources(&source).expect("seedless source-only check");
        assert!(matches!(status, ApplicationCheckStatus::SourceOnly { .. }));
        assert_eq!(status.seed_input_count(), 0);
    }

    #[test]
    fn row_policy_fixture_lock_round_trips_through_its_pinned_bundle() {
        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/adapters/row-policy-conformance/riffdb.application.json");
        let root = source_parent(&source);
        let lock_path = workspace_lock_path(root, None).expect("lock path");
        let decoded = ApplicationLock::decode_canonical(
            &read_bounded(&lock_path, riffdb_query_module::MAX_APPLICATION_LOCK_BYTES)
                .expect("read lock"),
        )
        .expect("decode lock");
        let artifact = decoded
            .contract_bundle_artifact()
            .expect("contract bundle artifact");
        let contract = ContractBundle::decode(
            &read_workspace_file(root, artifact.path(), riffdb_contract_ir::MAX_BUNDLE_BYTES)
                .expect("read contract bundle"),
        )
        .expect("decode contract bundle");
        let contract_source = application_contract_source(&source).expect("contract source");
        assert_eq!(
            contract.source_hash(),
            hash_source(contract_source.as_bytes()),
            "the pinned bundle must retain the exact contract source identity"
        );
        let compiled = compile_for_existing_lock(&source, root, &lock_path, &decoded)
            .expect("compile from pinned bundle");
        assert_eq!(
            decoded.canonical_bytes(),
            compiled.lock.canonical_bytes(),
            "a policy-bearing exact lock must round-trip through its pinned bundle"
        );
        check_application_lock(&source, None).expect("check exact row-policy fixture lock");
    }

    #[test]
    fn successor_lock_uses_the_parent_aware_bundle_for_check_and_deploy_identity() {
        let parent = tempfile::TempDir::with_prefix("riffdb-lock-test-successor-identity-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");
        let contract_path = base.join("riffdb/contract.riff");
        let genesis_source = fs::read_to_string(&contract_path).expect("genesis source");
        let genesis = compile_contract_source(&genesis_source).expect("genesis bundle");
        let successor_source = genesis_source.replacen("version 1", "version 2", 1);
        let successor =
            riffdb_contract_compiler::compile_contract_successor(&successor_source, &genesis)
                .expect("successor bundle");
        let genesis_shaped_successor = compile_contract_source(&successor_source)
            .expect("the historical broken path still compiles as genesis");
        assert_ne!(
            successor.bundle_hash(),
            genesis_shaped_successor.bundle_hash(),
            "parent allocation history is part of successor identity"
        );
        fs::write(&contract_path, successor_source).expect("successor source");
        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("application source"))
                .expect("source JSON");
        source["contract"]["version"] = serde_json::json!(2);
        fs::write(
            &source_path,
            serde_json::to_vec(&source).expect("updated source JSON"),
        )
        .expect("updated source");

        assert!(matches!(
            write_application_lock(&source_path, None),
            Err(ScaffoldError::IdentityMismatch)
        ));
        write_application_lock_with_bundle(&source_path, None, successor.clone())
            .expect("parent-aware lock");
        check_application_lock(&source_path, None).expect("offline exact check");
        let locked = load_locked_application(&source_path, None).expect("locked successor");
        assert_eq!(locked.contract().bundle_hash(), successor.bundle_hash());
        assert_eq!(
            locked
                .contract()
                .parent()
                .map(|parent| parent.bundle_hash()),
            Some(genesis.bundle_hash())
        );
        let generated_rust = base.join("generated/rust/client.rs");
        fs::write(&generated_rust, b"substituted\n").expect("substitute generated client");
        assert!(check_application_lock(&source_path, None).is_err());
        assert_eq!(
            refresh_application_lock_from_pinned_bundle(&source_path, None)
                .expect("refresh from pinned successor bundle"),
            PinnedLockRefresh::Refreshed
        );
        check_application_lock(&source_path, None).expect("refreshed generated client is exact");
        assert_ne!(
            fs::read(&generated_rust).expect("regenerated client"),
            b"substituted\n"
        );

        let query_path = base.join("riffdb/queries/item_page.riffq");
        let query_source = fs::read_to_string(&query_path).expect("query source");
        fs::write(
            &query_path,
            query_source.replace("            created_at\n", ""),
        )
        .expect("change only the query source");
        let lock_before_query_change = fs::read(base.join(DEFAULT_LOCK_PATH)).expect("old lock");
        assert_eq!(
            refresh_application_lock_from_pinned_bundle(&source_path, None)
                .expect("refresh query identity from the same contract"),
            PinnedLockRefresh::Refreshed
        );
        assert_ne!(
            fs::read(base.join(DEFAULT_LOCK_PATH)).expect("new lock"),
            lock_before_query_change
        );
        let refreshed = load_locked_application(&source_path, None).expect("refreshed successor");
        assert_eq!(refreshed.contract().bundle_hash(), successor.bundle_hash());

        let contract_before_change =
            fs::read_to_string(&contract_path).expect("locked contract source");
        let lock_before_contract_change =
            fs::read(base.join(DEFAULT_LOCK_PATH)).expect("lock before contract change");
        fs::write(&contract_path, format!("{contract_before_change}\n"))
            .expect("change contract source bytes");
        assert_eq!(
            refresh_application_lock_from_pinned_bundle(&source_path, None)
                .expect("contract changes select the server-preview path"),
            PinnedLockRefresh::ContractSourceChanged
        );
        assert_eq!(
            fs::read(base.join(DEFAULT_LOCK_PATH)).expect("unchanged lock"),
            lock_before_contract_change
        );
        fs::write(&contract_path, contract_before_change).expect("restore contract source");

        fs::write(base.join(CONTRACT_BUNDLE_ARTIFACT_PATH), b"truncated")
            .expect("substitute pinned bundle");
        let error = check_application(&source_path).expect_err("bundle substitution rejected");
        assert_eq!(
            error
                .diagnostics()
                .expect("structured lock drift")
                .as_slice()[0]
                .code()
                .as_str(),
            "RDB-AL008"
        );
    }

    #[test]
    fn v4_lock_pins_and_plans_an_exact_direct_parent_migration() {
        let parent = tempfile::TempDir::with_prefix("riffdb-lock-test-migration-v4-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");
        let contract_path = base.join("riffdb/contract.riff");
        let genesis_source = fs::read_to_string(&contract_path)
            .expect("genesis source")
            .replacen(
                "contract SafeApp version 1 {",
                "contract SafeApp version 1 {\n  enum FixtureStatus { Open }",
                1,
            );
        fs::write(&contract_path, &genesis_source).expect("enum-bearing genesis source");
        let genesis = compile_contract_source(&genesis_source).expect("genesis bundle");

        fs::create_dir_all(base.join("retained")).expect("retained artifacts");
        fs::write(base.join("retained/v1.bundle"), genesis.canonical_bytes())
            .expect("retained parent bundle");
        fs::create_dir_all(base.join("riffdb/migrations")).expect("migration sources");
        let migration_source =
            "migration SafeApp from 1 to 2 { rename enum FixtureStatus to CurrentStatus }\n";
        fs::write(
            base.join("riffdb/migrations/v1-to-v2.riffm"),
            migration_source,
        )
        .expect("migration source");

        let successor_source = genesis_source
            .replacen("version 1", "version 2", 1)
            .replace("enum FixtureStatus", "enum CurrentStatus")
            .replace(
                "field created_at: timestamp",
                "field created_at: timestamp\n    index by_title (title, item_id)",
            );
        let (successor, _) = riffdb_contract_compiler::compile_contract_migration_successor(
            &successor_source,
            migration_source,
            &genesis,
        )
        .expect("rename and index successor");
        fs::write(&contract_path, successor_source).expect("successor source");

        let mut source: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("application source"))
                .expect("source JSON");
        source["schema"] = json!(riffdb_query_module::APPLICATION_SOURCE_SCHEMA_V3);
        source["contract"]["version"] = json!(2);
        source["generation"]["python"] = json!("generated/python/client.py");
        source["generation"]["typescript"] = json!("generated/typescript/client.ts");
        source["generation"]["mcp"] = json!("generated/mcp/tools.json");
        source["generation"]
            .as_object_mut()
            .expect("generation")
            .remove("go");
        source
            .as_object_mut()
            .expect("source")
            .remove("reactive_modules");
        for role in source["roles"].as_array_mut().expect("roles") {
            let role = role.as_object_mut().expect("role");
            role.remove("agent_subscriptions");
            role.remove("event_streams");
            role.remove("watch_queries");
            role.remove("row_policies");
        }
        source["migrations"] = json!([{
            "parent_bundle": "retained/v1.bundle",
            "source": "riffdb/migrations/v1-to-v2.riffm",
        }]);
        fs::write(
            &source_path,
            serde_json::to_vec(&source).expect("updated source JSON"),
        )
        .expect("updated source");

        write_application_lock_with_bundle(&source_path, None, successor)
            .expect("write migration lock");
        check_application_lock(&source_path, None).expect("offline exact check");
        let lock = ApplicationLock::decode_canonical(
            &fs::read(base.join(DEFAULT_LOCK_PATH)).expect("lock bytes"),
        )
        .expect("canonical V4 lock");
        assert_eq!(
            lock.schema(),
            riffdb_query_module::APPLICATION_LOCK_SCHEMA_V4
        );
        assert_eq!(lock.migrations().len(), 1);
        assert!(
            base.join(lock.migrations()[0].migration_artifact_path())
                .is_file()
        );

        let plan = plan_application_migrations(&source_path, None).expect("local migration plan");
        assert_eq!(plan["schema"], "riffdb.migration-plan/v1");
        assert_eq!(plan["candidate_version"], 2);
        assert_eq!(plan["supported_parents"][0]["parent_version"], 1);
        assert_eq!(plan["supported_parents"][0]["step_count"], 2);
        let categories = plan["supported_parents"][0]["step_categories"]
            .as_array()
            .expect("step categories");
        assert!(categories.contains(&json!("rename_identity")));
        assert!(categories.contains(&json!("rebuild_index")));

        fs::write(
            base.join("riffdb/migrations/v1-to-v2.riffm"),
            "migration SafeApp from 1 to 2 { acknowledge conflict ItemRoot }\n",
        )
        .expect("change migration source");
        assert!(check_application_lock(&source_path, None).is_err());
    }

    // req: DX-005, DX-012, ID-005
    #[test]
    fn application_check_preserves_contract_diagnostic_code_path_and_span() {
        let parent = tempfile::TempDir::with_prefix("riffdb-diagnostic-test-contract-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        fs::remove_file(base.join(DEFAULT_LOCK_PATH)).expect("source-only diagnostic check");
        fs::write(
            base.join("riffdb/contract.riff"),
            b"contract SafeApp version 1 { SECRET_VALUE }\n",
        )
        .expect("invalid contract");
        let error = check_application(&base.join("riffdb.application.json"))
            .expect_err("compile must reject");
        let diagnostics = error.diagnostics().expect("structured diagnostics");
        let first = &diagnostics.as_slice()[0];

        assert_eq!(first.stage().as_str(), "contract_syntax");
        assert_eq!(first.path().as_str(), "riffdb/contract.riff");
        assert!(first.span().is_some());
        let json = diagnostics.render_json().expect("JSON");
        assert_eq!(
            json,
            include_str!(
                "../../../fixtures/application-diagnostics/contract-unexpected-token-v1.json"
            )
        );
        assert_eq!(
            diagnostics.render_human().expect("human"),
            include_str!("../../../fixtures/diagnostics/authoring-v2-unexpected-token.human.txt")
        );
        assert!(!json.contains("SECRET_VALUE"));
        assert!(!json.contains("contract SafeApp"));
    }

    #[test]
    fn application_check_accepts_a_role_above_the_predecessor_scan_ceiling() {
        let parent = tempfile::TempDir::with_prefix("riffdb-role-budget-test-complete-scan-")
            .expect("scratch directory");
        let base = parent.path().join("app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        fs::remove_file(base.join(DEFAULT_LOCK_PATH)).expect("source-only role check");
        fs::write(
            base.join("riffdb/contract.riff"),
            br#"contract SafeApp version 1 {
  entity Item {
    key (tenant_id: uuid, item_id: uuid)
    field title: string<128>
    field created_at: timestamp
    index by_tenant (tenant_id, item_id)
  }

  aggregate ItemRoot {
    root Item
    partition_by tenant_id
    conflict_key (tenant_id)
  }

  command CreateItem {
    input idempotency_key: string<128>
    input tenant_id: uuid
    input item_id: uuid
    input title: string<128>
    idempotency_key idempotency_key
    create Item(tenant_id, item_id) as item
      else ItemExists { item_id: item_id }
    set item.title = title
    set item.created_at = tx.time
    return Created { item: item }
  }
}
"#,
        )
        .expect("write bounded contract");
        fs::write(
            base.join("riffdb/queries/item_page.riffq"),
            br#"query ItemPage(
    $tenant_id: Item.tenant_id,
    $first_limit: Limit<3000> = 25,
    $second_limit: Limit<3000> = 25,
) {
    many first from Item
        where tenant_id == $tenant_id
        order by item_id asc
        take $first_limit

    many second from Item
        where tenant_id == $tenant_id
        order by item_id asc
        take $second_limit

    return Found {
        first: first { item_id title }
        second: second { item_id title }
    }

    outcomes Found
}
"#,
        )
        .expect("write bounded high-volume query");

        let status = check_application(&base.join("riffdb.application.json"))
            .expect("the shared scan ceiling admits more than 499 rows");
        let [query] = status.queries() else {
            panic!("application check reports exactly one query");
        };
        assert_eq!(query.name, "ItemPage");
        assert!(query.result_bytes > 3_000_000);
        assert!(query.result_bytes < query.result_bytes_maximum);
    }

    #[cfg(unix)]
    #[test]
    fn locked_generation_rejects_symlink_output_parents() {
        use std::os::unix::fs::symlink;

        let parent =
            tempfile::TempDir::with_prefix("riffdb-lock-test-symlink-").expect("scratch directory");
        let base = parent.path().join("safe-app");
        let outside = parent.path().join("outside");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        fs::create_dir(&outside).expect("outside");
        fs::remove_dir_all(base.join("generated")).expect("remove generated");
        symlink(&outside, base.join("generated")).expect("symlink");

        assert!(matches!(
            write_application_lock(&base.join("riffdb.application.json"), None),
            Err(ScaffoldError::Authoring(_))
        ));
        assert!(
            fs::read_dir(&outside)
                .expect("outside remains")
                .next()
                .is_none()
        );
        // Explicit form of what the deleted cleanup used to observe by
        // accident (remove_file on a directory errors with EISDIR): the
        // generator must refuse without unlinking the symlink or replacing
        // it with a real directory.
        assert!(
            fs::symlink_metadata(base.join("generated"))
                .expect("generated entry survives the refusal")
                .file_type()
                .is_symlink(),
            "the rejected output parent must still be a symlink"
        );
    }

    // req: DX-014, DX-016, DX-017
    #[test]
    fn offline_init_and_generate_project_application_materializes_and_refreshes_lock() {
        let parent = tempfile::TempDir::with_prefix("riffdb-offline-generate-test-")
            .expect("scratch directory");
        let base = parent.path().join("safe-app");
        fs::create_dir_all(&base).expect("create project directory");
        fs::write(
            base.join("package.json"),
            br#"{"name": "safe-app", "version": "0.1.0", "type": "module"}"#,
        )
        .expect("write package.json");
        crate::project::initialize(
            &base,
            Path::new(crate::project::DEFAULT_PROJECT_FILE),
            Some("safe-app"),
            None,
            None,
            &[crate::cli::ApplicationGenerator::Typescript],
            false,
        )
        .expect("init existing project");
        let source_path = base.join("riffdb.application.json");
        assert!(!base.join(DEFAULT_LOCK_PATH).exists());

        generate_project_application(
            &source_path,
            &[GeneratedApplicationArtifactKind::TypeScript],
        )
        .expect("offline generate materializes lock and TypeScript client");
        assert!(base.join(DEFAULT_LOCK_PATH).is_file());
        assert!(base.join("generated/typescript/client.ts").is_file());

        let contract_path = base.join("riffdb/contract.riff");
        let updated_contract = include_str!("../assets/scaffold/application/contract.riff")
            .replace("{{CONTRACT_NAME}}", "SafeApp");
        fs::write(&contract_path, updated_contract).expect("update contract");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("read manifest"))
                .expect("parse manifest");
        manifest["roles"] = json!([{
            "agent_subscriptions": [],
            "commands": ["CreateItem"],
            "environment": "development",
            "event_streams": [],
            "name": "safe-app-client",
            "queries": [],
            "row_policies": [],
            "tenant_scope": "global",
            "watch_queries": [],
        }]);
        fs::write(
            &source_path,
            serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
        )
        .expect("write manifest with role");

        let coverage = generate_project_application_offline(
            &source_path,
            &[GeneratedApplicationArtifactKind::TypeScript],
        )
        .expect("offline generate refreshes stale lock after contract change");
        assert!(coverage.is_complete());
        let client_source =
            fs::read_to_string(base.join("generated/typescript/client.ts")).expect("read client");
        assert!(client_source.contains("SafeAppClient"));
        assert!(client_source.contains("createItem"));
    }

    // req: DX-004, DX-005, DX-016
    #[test]
    fn role_coverage_report_surfaces_unreferenced_commands_and_queries_with_repair_hint() {
        let parent = tempfile::TempDir::with_prefix("riffdb-role-coverage-test-")
            .expect("scratch directory");
        let base = parent.path().join("safe-app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");

        let contract_path = base.join("riffdb/contract.riff");
        let mut contract_text = fs::read_to_string(&contract_path).expect("read contract");
        contract_text = contract_text.replace(
            "\n}\n",
            r#"
  command ArchiveItem {
    input idempotency_key: string<128>
    input item_id: uuid
    idempotency_key idempotency_key
    create Item(item_id) as item
      else ItemExists { item_id: item_id }
    set item.title = "archived"
    set item.created_at = tx.time
    return Archived { item_id: item_id }
  }
}
"#,
        );
        fs::write(&contract_path, contract_text).expect("update contract with ArchiveItem");

        let report = check_role_coverage(&source_path).expect("survey role coverage");
        assert!(!report.is_complete());
        assert_eq!(report.unreferenced_commands, vec!["ArchiveItem".to_owned()]);
        assert!(report.unreferenced_queries.is_empty());
        let diagnostics = report
            .diagnostics()
            .expect("unreferenced operation produces authoring diagnostic");
        let rendered = diagnostics.render_human().expect("render human");
        assert!(rendered.contains("RDB-AR011"));
        assert!(rendered.contains("ArchiveItem"));
        assert!(rendered.contains("roles[0].commands"));
    }

    // req: DX-004, DX-046
    #[test]
    fn reset_dev_workspace_state_and_polyglot_dev_surfaces_stay_workspace_confined() {
        let parent =
            tempfile::TempDir::with_prefix("riffdb-dev-reset-test-").expect("scratch directory");
        let base = parent.path().join("safe-app");
        create_application("safe-app", ScaffoldLanguage::Typescript, &base).expect("scaffold");
        let dev_dir = base.join(".riffdb/dev");
        fs::create_dir_all(dev_dir.join("data")).expect("create dev state");
        fs::write(dev_dir.join("data/commit.log"), b"state").expect("write state");

        assert!(reset_dev_workspace_state(&base).expect("reset dev state"));
        assert!(!dev_dir.exists());
        assert!(!reset_dev_workspace_state(&base).expect("idempotent second reset"));

        let source_path = base.join("riffdb.application.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("read manifest"))
                .expect("parse manifest");
        manifest["generation"]["rust"] = json!("generated/rust/client.rs");
        fs::write(
            &source_path,
            serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
        )
        .expect("write polyglot manifest");

        let surfaces =
            generate_polyglot_dev_surfaces(&source_path).expect("generate polyglot dev surfaces");
        assert!(surfaces.contains(&GeneratedApplicationArtifactKind::TypeScript));
        assert!(surfaces.contains(&GeneratedApplicationArtifactKind::Rust));
        assert!(base.join("generated/typescript/client.ts").is_file());
        assert!(base.join("generated/rust/client.rs").is_file());
    }

    // req: DX-004, DX-005, DX-014, DX-046
    #[test]
    fn dev_session_metadata_round_trips_and_rejects_traversal_credential_paths() {
        let parent =
            tempfile::TempDir::with_prefix("riffdb-dev-session-test-").expect("scratch directory");
        let base = parent.path().join("safe-app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let cred_dir = base.join(".riffdb/dev");
        fs::create_dir_all(&cred_dir).expect("create dev dir");
        let cred_path = cred_dir.join("profile.credential");
        fs::write(&cred_path, "secret-token\n").expect("write credential file");

        let metadata = DevSessionMetadata {
            schema: DEV_SESSION_SCHEMA_V1.to_owned(),
            endpoint: "http://127.0.0.1:7443".to_owned(),
            database: "default".to_owned(),
            credential_file: ".riffdb/dev/profile.credential".to_owned(),
            contract_lineage: "SafeApp".to_owned(),
            contract_version: 1,
            role: "SafeAppApplication".to_owned(),
            tenant: Some("dev-tenant".to_owned()),
        };
        let path = write_dev_session_metadata(&base, &metadata).expect("write session metadata");
        assert!(path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                fs::metadata(&path)
                    .expect("session metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let decoded = read_dev_session_metadata(&base)
            .expect("read session metadata")
            .expect("session metadata exists");
        assert_eq!(decoded.endpoint, metadata.endpoint);
        assert_eq!(decoded.database, metadata.database);
        assert_eq!(decoded.contract_lineage, metadata.contract_lineage);
        assert_eq!(decoded.contract_version, metadata.contract_version);
        assert_eq!(decoded.role, metadata.role);
        assert_eq!(decoded.tenant, metadata.tenant);
        assert_eq!(
            PathBuf::from(&decoded.credential_file),
            fs::canonicalize(&cred_path).expect("canonical cred path")
        );

        let mut escaped = metadata.clone();
        escaped.credential_file = "../escaped.credential".to_owned();
        assert!(matches!(
            write_dev_session_metadata(&base, &escaped),
            Err(ScaffoldError::Manifest | ScaffoldError::UnsafePath)
        ));

        fs::write(
            &path,
            serde_json::to_vec(&escaped).expect("encode escaped session"),
        )
        .expect("write escaped session");
        assert!(matches!(
            read_dev_session_metadata(&base),
            Err(ScaffoldError::Manifest | ScaffoldError::UnsafePath)
        ));

        assert!(remove_dev_session_metadata(&base).expect("remove session metadata"));
        assert!(!remove_dev_session_metadata(&base).expect("idempotent second remove"));
        assert_eq!(
            resolve_workspace_contract_defaults(&base).expect("resolve contract defaults"),
            Some(("SafeApp".to_owned(), 1))
        );
    }

    // req: DX-004, DX-005, DX-016, DX-017
    #[test]
    fn sync_application_manifest_discovers_queries_and_grants_single_or_explicit_role_in_canonical_order()
     {
        let parent = tempfile::TempDir::with_prefix("riffdb-manifest-sync-test-")
            .expect("scratch directory");
        let base = parent.path().join("safe-app");
        create_application("safe-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");

        // Add a new command in contract.riff and a new .riffq file in riffdb/queries/.
        let contract_path = base.join("riffdb/contract.riff");
        let contract_text = fs::read_to_string(&contract_path).expect("read contract");
        let updated_contract = contract_text.replace(
            "\n}\n",
            r#"
  command ArchiveItem {
    input idempotency_key: string<128>
    input item_id: uuid
    idempotency_key idempotency_key
    create Item(item_id) as item
      else ItemExists { item_id: item_id }
    set item.title = "archived"
    set item.created_at = tx.time
    return Archived { item_id: item_id }
  }
}
"#,
        );
        fs::write(&contract_path, updated_contract).expect("write updated contract");
        fs::write(
            base.join("riffdb/queries/item_title.riffq"),
            r#"query ItemTitle($item_id: Item.item_id) {
  one item from Item
    where item_id == $item_id
    else ItemMissing
  return Found {
    item: item {
      item_id
      title
    }
  }
  outcomes Found | ItemMissing
}
"#,
        )
        .expect("write new query file");

        let report = sync_application_manifest(&source_path, None)
            .expect("single-role manifest sync succeeds");
        assert_eq!(report.role, "SafeAppApplication");
        assert_eq!(
            report.added_query_paths,
            vec!["riffdb/queries/item_title.riffq".to_owned()]
        );
        assert_eq!(report.added_commands, vec!["ArchiveItem".to_owned()]);
        assert_eq!(report.added_queries, vec!["ItemTitle".to_owned()]);
        assert!(report.updated);

        let coverage = generate_project_application_offline(
            &source_path,
            &[GeneratedApplicationArtifactKind::Rust],
        )
        .expect("regenerate locked application after manifest sync");
        assert!(coverage.is_complete());
        let rust_client =
            fs::read_to_string(base.join("generated/rust/client.rs")).expect("read rust client");
        assert!(rust_client.contains("archive_item"));
        assert!(rust_client.contains("item_title"));

        // Add a second role and verify that --sync-manifest without --sync-role fails closed with RDB-AR012.
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("read manifest"))
                .expect("parse manifest");
        let roles = manifest["roles"].as_array_mut().expect("roles array");
        let mut second_role = roles[0].clone();
        second_role["name"] = json!("SafeAppAuditor");
        second_role["commands"] = json!([]);
        roles.push(second_role);
        fs::write(
            &source_path,
            serde_json::to_vec_pretty(&manifest).expect("encode multi-role manifest"),
        )
        .expect("write multi-role manifest");

        let ambiguous = sync_application_manifest(&source_path, None)
            .expect_err("multi-role sync without --sync-role must fail closed");
        let ScaffoldError::Authoring(diagnostics) = ambiguous else {
            panic!("expected authoring diagnostic");
        };
        assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-AR012");

        let unknown = sync_application_manifest(&source_path, Some("MissingRole"))
            .expect_err("unknown --sync-role must fail closed");
        let ScaffoldError::Authoring(diagnostics) = unknown else {
            panic!("expected authoring diagnostic");
        };
        assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-AR001");

        let explicit = sync_application_manifest(&source_path, Some("SafeAppAuditor"))
            .expect("explicit --sync-role succeeds on multi-role manifest");
        assert_eq!(explicit.role, "SafeAppAuditor");
        assert_eq!(
            explicit.added_commands,
            vec!["ArchiveItem".to_owned(), "CreateItem".to_owned()]
        );
    }

    // req: DX-004, DX-006
    #[test]
    fn sync_application_manifest_auto_populates_contract_declared_sagas() {
        let parent =
            tempfile::TempDir::with_prefix("riffdb-saga-sync-test-").expect("scratch directory");
        let base = parent.path().join("saga-app");
        create_application("saga-app", ScaffoldLanguage::Rust, &base).expect("scaffold");
        let source_path = base.join("riffdb.application.json");
        let contract_path = base.join("riffdb/contract.riff");
        fs::write(
            &contract_path,
            r#"contract SagaApp version 1 {
  role Orchestrator {
    commands (CreateItem)
  }

  entity Item {
    key (item_id: uuid)
    field title: string<120>
    field created_at: timestamp
  }

  aggregate Items {
    root Item
    partition_by item_id
    conflict_key (item_id)
  }

  command CreateItem {
    input idempotency_key: string<128>
    input item_id: uuid
    input title: string<120>
    idempotency_key idempotency_key
    create Item(item_id) as item
      else ItemExists { item_id: item_id }
    set item.title = title
    set item.created_at = tx.time
    return Created { item_id: item_id }
  }

  saga ProvisionItem {
    partition_by item_id
    input saga_id: uuid
    input idempotency_key: string<128>
    input item_id: uuid
    input title: string<120>
    idempotency_key idempotency_key
    execution_role Orchestrator
    step create_step {
      command CreateItem(idempotency_key, item_id, title)
      on Created(effectful) => complete Provisioned { item_id: create_step.item_id }
      on ItemExists(no_effect) => abort AlreadyProvisioned { item_id: create_step.item_id }
    }
  }
}
"#,
        )
        .expect("write saga contract");

        let report = sync_application_manifest(&source_path, None)
            .expect("manifest sync must succeed with saga");
        assert_eq!(report.added_commands, vec!["ProvisionItem".to_owned()]);
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("read synced manifest"))
                .expect("parse synced manifest");
        let commands = manifest["roles"][0]["commands"]
            .as_array()
            .expect("commands array");
        assert!(
            commands
                .iter()
                .any(|entry| entry.as_str() == Some("ProvisionItem")),
            "expected ProvisionItem saga in roles[0].commands: {commands:?}"
        );
    }

    // req: DX-001, DX-004
    #[test]
    fn python_scaffold_templates_and_uv_lock_align_python_and_wheel_versions() {
        let pyproject = render_python(
            include_str!("../assets/scaffold/application/pyproject.toml"),
            "demo-app",
            "demo_app",
            "riffdb_application-0.2.5-cp311-abi3-manylinux_2_17_x86_64.whl",
            "demo_app",
        );
        assert!(pyproject.contains("requires-python = \">=3.11\""));
        assert!(pyproject.contains("dependencies = [\"riffdb-application==0.2.5\"]"));
        assert!(pyproject.contains("python_version = \"3.11\""));
        assert!(pyproject.contains("target-version = \"py311\""));

        let lock = render_uv_lock(
            "demo-app",
            "riffdb_application-0.2.5-cp311-abi3-manylinux_2_17_x86_64.whl",
            b"wheel-bytes",
        );
        assert!(lock.contains("requires-python = \">=3.11\""));
        assert!(lock.contains("name = \"riffdb-application\"\nversion = \"0.2.5\"\n"));
    }

    // req: DX-004
    #[test]
    fn migration_successor_errors_attribute_contract_and_migration_paths_accurately() {
        let parent_bundle = compile_contract_source(
            r#"contract Billing version 1 {
  entity Account {
    key (account_id: uuid)
    field balance: i64
  }
  aggregate Accounts {
    root Account
    partition_by account_id
    conflict_key (account_id)
  }
}"#,
        )
        .expect("compile parent");

        let bad_contract = r#"contract Billing version 2 {
  entity Account {
    key (account_id: uuid)
    field balance: unknown_type_xyz
  }
  aggregate Accounts {
    root Account
    partition_by account_id
    conflict_key (account_id)
  }
}"#;
        let valid_migration = "migration Billing from 1 to 2 {}";
        let contract_err =
            riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                bad_contract,
                valid_migration,
                &parent_bundle,
            )
            .expect_err("invalid candidate contract must fail");
        assert_eq!(
            contract_err.source(),
            riffdb_contract_compiler::MigrationSuccessorErrorSource::Contract
        );

        let valid_contract = r#"contract Billing version 2 {
  entity Account {
    key (account_id: uuid)
    field balance: i64
  }
  aggregate Accounts {
    root Account
    partition_by account_id
    conflict_key (account_id)
  }
}"#;
        let bad_migration = "migration Billing from 1 to 2 { syntax ??? error }";
        let migration_err =
            riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                valid_contract,
                bad_migration,
                &parent_bundle,
            )
            .expect_err("invalid migration must fail");
        assert_eq!(
            migration_err.source(),
            riffdb_contract_compiler::MigrationSuccessorErrorSource::Migration
        );
    }

    // req: DX-003, DX-004, DX-006, HBK-003
    #[test]
    fn failed_bootstrap_cleans_up_bearer_output_and_workspace_lock_resolves_relative_to_caller() {
        let temp = tempfile::TempDir::with_prefix("riffdb-workspace-lock-").expect("temp dir");
        fs::create_dir_all(temp.path().join("services")).expect("create services parent");
        let app_dir = temp.path().join("services/billing");
        create_application("billing", ScaffoldLanguage::Rust, &app_dir)
            .expect("scaffold billing application");
        let lock_path = app_dir.join("riffdb.application.lock.json");

        // 1. Fresh `--bearer-output` retention + definitive bootstrap failure cleanup.
        let bearer_path = temp.path().join("operator.bearer");
        let bearer_os = bearer_path.clone().into_os_string();
        let prepared_fresh = crate::credential::bootstrap_material(
            Some(crate::credential::BootstrapGeneration::Automatic),
            None,
            false,
            Some(&bearer_os),
            false,
            &mut std::io::empty(),
        )
        .expect("prepare fresh bootstrap material");
        let fresh_doc = prepared_fresh.document_path().map(Path::to_path_buf);
        let retained_fresh = prepared_fresh.retain(false).expect("retain fresh bearer");
        assert!(bearer_path.exists(), "fresh bearer must exist after retain");
        if let Some(created) = retained_fresh.created_bearer_path.as_deref() {
            let _ = fs::remove_file(created);
        }
        if let Some(doc) = fresh_doc.as_deref() {
            let _ = fs::remove_file(doc);
        }
        assert!(
            !bearer_path.exists(),
            "definitive bootstrap failure must clean up newly created bearer output"
        );

        // 2. `--force` replacement of an existing `--bearer-output` file must also track
        // `created_bearer_path` so definitive bootstrap failure does not leave an unusable
        // replaced bearer behind.
        fs::write(&bearer_path, b"stale-existing-bearer").expect("seed existing bearer");
        let prepared_forced = crate::credential::bootstrap_material(
            Some(crate::credential::BootstrapGeneration::Automatic),
            None,
            false,
            Some(&bearer_os),
            true,
            &mut std::io::empty(),
        )
        .expect("prepare forced bootstrap material");
        let doc_path = prepared_forced.document_path().map(Path::to_path_buf);
        let retained_forced = prepared_forced
            .retain(true)
            .expect("retain forced bearer replacement");
        assert!(
            bearer_path.exists(),
            "forced bearer replacement must write the new bearer file"
        );
        assert_ne!(
            fs::read(&bearer_path).expect("read replaced bearer"),
            b"stale-existing-bearer"
        );
        let created_forced = retained_forced
            .created_bearer_path
            .as_deref()
            .expect("forced replacement must still track created_bearer_path for cleanup");
        fs::remove_file(created_forced).expect("remove unusable forced bearer");
        if let Some(doc) = doc_path.as_deref() {
            let _ = fs::remove_file(doc);
        }
        assert!(
            !bearer_path.exists(),
            "definitive bootstrap failure after --force replacement must remove the unusable bearer"
        );

        // 3. Single-segment relative lock path resolves against the application root,
        // while multi-segment relative or explicit paths resolve from the caller without
        // being hijacked by a nested directory inside the application root.
        let canonical_lock = fs::canonicalize(&app_dir)
            .expect("canonical app dir")
            .join("riffdb.application.lock.json");
        let single_segment =
            workspace_lock_path(&app_dir, Some(Path::new("riffdb.application.lock.json")))
                .expect("single-segment relative lock path");
        assert_eq!(single_segment, canonical_lock);

        // Create a decoy nested lock at `<app_dir>/services/billing/riffdb.application.lock.json`
        // and verify that resolving `<temp>/services/billing/riffdb.application.lock.json`
        // (and checking the lock) never selects the decoy nested file.
        let nested_decoy_dir = app_dir.join("services/billing");
        fs::create_dir_all(&nested_decoy_dir).expect("create nested decoy dir");
        fs::write(
            nested_decoy_dir.join("riffdb.application.lock.json"),
            b"{ invalid json decoy }",
        )
        .expect("write invalid nested decoy lock");
        let resolved =
            workspace_lock_path(&app_dir, Some(&lock_path)).expect("resolve lockfile in workspace");
        assert_eq!(resolved, canonical_lock);
        // Multi-component relative path `services/billing/riffdb.application.lock.json`
        // must NOT join onto `app_dir` to select the decoy `<app_dir>/services/billing/...`.
        let multi_rel = Path::new("services/billing/riffdb.application.lock.json");
        if !multi_rel.exists() {
            let rel_err = workspace_lock_path(&app_dir, Some(multi_rel)).expect_err(
                "multi-segment relative path from non-matching cwd must not select nested decoy inside app_dir",
            );
            let ScaffoldError::Authoring(diagnostics) = rel_err else {
                panic!("expected authoring diagnostic");
            };
            assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-FS006");
        }
        fs::remove_dir_all(app_dir.join("services")).expect("remove nested decoy dir");

        // 4. Symlink refusal (`RDB-FS004`): neither a symlinked lockfile nor an external
        // directory symlink targeting the application workspace may bypass refusal.
        #[cfg(unix)]
        {
            let dir_symlink = temp.path().join("services/billing-link");
            std::os::unix::fs::symlink(&app_dir, &dir_symlink).expect("create directory symlink");
            let through_dir_symlink = dir_symlink.join("riffdb.application.lock.json");
            let symlink_dir_err = workspace_lock_path(&app_dir, Some(&through_dir_symlink))
                .expect_err("lock path through directory symlink must fail closed with RDB-FS004");
            let ScaffoldError::Authoring(diagnostics) = symlink_dir_err else {
                panic!("expected authoring diagnostic");
            };
            assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-FS004");

            let file_symlink = app_dir.join("symlink.lock.json");
            std::os::unix::fs::symlink(&lock_path, &file_symlink).expect("create file symlink");
            let symlink_file_err = workspace_lock_path(&app_dir, Some(&file_symlink))
                .expect_err("symlinked lock file must fail closed with RDB-FS004");
            let ScaffoldError::Authoring(diagnostics) = symlink_file_err else {
                panic!("expected authoring diagnostic");
            };
            assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-FS004");
            fs::remove_file(&file_symlink).expect("remove file symlink");
        }

        // 5. Passing a lockfile path outside the application workspace still fails closed with RDB-FS006.
        let outside_lock = temp.path().join("riffdb.application.lock.json");
        let err = workspace_lock_path(&app_dir, Some(&outside_lock))
            .expect_err("lockfile outside workspace must fail closed");
        let ScaffoldError::Authoring(diagnostics) = err else {
            panic!("expected authoring diagnostic");
        };
        assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-FS006");

        // 6. RDB-AS011 names `query_modules` when `query_modules` is empty.
        let source_path = app_dir.join("riffdb.application.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&source_path).expect("read manifest"))
                .expect("parse manifest");
        manifest["query_modules"] = json!([]);
        fs::write(
            &source_path,
            serde_json::to_vec_pretty(&manifest).expect("serialize manifest"),
        )
        .expect("write manifest with empty query_modules");
        let empty_modules_err = check_application_sources(&source_path)
            .expect_err("empty query_modules must fail with RDB-AS011");
        let ScaffoldError::Authoring(diagnostics) = empty_modules_err else {
            panic!("expected authoring diagnostic");
        };
        assert_eq!(diagnostics.as_slice()[0].code().as_str(), "RDB-AS011");
        let rendered = diagnostics.render_human().expect("render human diagnostic");
        assert!(
            rendered.contains("at member `query_modules`"),
            "RDB-AS011 must name `query_modules`: {rendered}"
        );
    }
}
