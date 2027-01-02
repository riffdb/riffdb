//! Author-owned symbolic application source manifest.

use std::collections::BTreeSet;
use std::fmt;

use riffdb_contract_ir::ContractBundle;
use riffdb_query_ir::ReactiveModulePlanV1;
use riffdb_types::{ApplicationSourceHash, hash_application_source};
use serde_json::{Map, Value, json};

use crate::{ApplicationManifest, QueryModule};

/// Symbolic application-source schema identifier.
pub const APPLICATION_SOURCE_SCHEMA_V1: &str = "riffdb.application-source/v1";
/// Symbolic application-source schema with a required Python target.
pub const APPLICATION_SOURCE_SCHEMA_V2: &str = "riffdb.application-source/v2";
/// Symbolic application-source schema with direct-parent migration declarations.
pub const APPLICATION_SOURCE_SCHEMA_V3: &str = "riffdb.application-source/v3";
/// Symbolic source schema binding exact reactive modules and role operations.
pub const APPLICATION_SOURCE_SCHEMA_V4: &str = "riffdb.application-source/v4";
/// Symbolic source schema adding an exact generated Go target.
pub const APPLICATION_SOURCE_SCHEMA_V5: &str = "riffdb.application-source/v5";
/// Symbolic source schema binding compiler-owned row policies to exact roles.
pub const APPLICATION_SOURCE_SCHEMA_V6: &str = "riffdb.application-source/v6";
/// Symbolic source schema with a closed sparse generated-surface declaration.
pub const APPLICATION_SOURCE_SCHEMA_V7: &str = "riffdb.application-source/v7";
/// Maximum accepted application-source bytes.
pub const MAX_APPLICATION_SOURCE_BYTES: usize = 1_048_576;
const MAX_NAME_BYTES: usize = 256;
const MAX_PATH_BYTES: usize = 512;
const MAX_QUERY_MODULES: usize = 32;
const MAX_REACTIVE_MODULES: usize = 32;
const MAX_QUERY_SOURCES: usize = 4_096;
const MAX_ROLES: usize = 128;
const MAX_ROLE_OPERATIONS: usize = 4_096;
const MAX_SEED_INPUTS: usize = 256;
/// Maximum exact direct-parent migrations retained by one application release.
pub const MAX_APPLICATION_MIGRATIONS: usize = 32;

/// Symbolic contract source selected by an application author.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceContract {
    source: String,
    lineage: String,
    version: u64,
}

impl ApplicationSourceContract {
    /// Workspace-relative contract source.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Declared contract lineage.
    #[must_use]
    pub fn lineage(&self) -> &str {
        &self.lineage
    }

    /// Declared positive contract version.
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }
}

/// One direct-parent migration source and its retained parent-bundle artifact.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceMigration {
    source: String,
    parent_bundle: String,
}

impl ApplicationSourceMigration {
    /// Workspace-relative `.riffm` source path.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Workspace-relative canonical parent-bundle artifact path.
    #[must_use]
    pub fn parent_bundle(&self) -> &str {
        &self.parent_bundle
    }
}

/// One symbolic named RiffQL source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceQuery {
    name: String,
    source: String,
}

impl ApplicationSourceQuery {
    /// Declared query name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Workspace-relative RiffQL source.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }
}

/// One symbolic query-module source group.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceQueryModule {
    name: String,
    version: u64,
    queries: Vec<ApplicationSourceQuery>,
}

/// One symbolic `.riffr` module declaration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceReactiveModule {
    name: String,
    version: u64,
    source: String,
}

impl ApplicationSourceReactiveModule {
    /// Module name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Positive module version.
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }
    /// Workspace-relative `.riffr` source.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }
}

impl ApplicationSourceQueryModule {
    /// Module name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Positive module version.
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// Query sources in canonical name order.
    #[must_use]
    pub fn queries(&self) -> &[ApplicationSourceQuery] {
        &self.queries
    }
}

/// Symbolic tenant scope declared by a source role.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplicationSourceTenantScope {
    /// The role is global.
    Global,
    /// Binding requires one concrete tenant.
    Tenant,
}

impl ApplicationSourceTenantScope {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Tenant => "tenant",
        }
    }
}

/// One author-owned symbolic role.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceRole {
    name: String,
    environment: String,
    tenant_scope: ApplicationSourceTenantScope,
    queries: Vec<String>,
    commands: Vec<String>,
    event_streams: Vec<String>,
    watch_queries: Vec<String>,
    agent_subscriptions: Vec<String>,
    row_policies: Vec<String>,
}

impl ApplicationSourceRole {
    /// Role name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Declared environment.
    #[must_use]
    pub fn environment(&self) -> &str {
        &self.environment
    }

    /// Declared tenant scope.
    #[must_use]
    pub const fn tenant_scope(&self) -> ApplicationSourceTenantScope {
        self.tenant_scope
    }

    /// Named-query allowlist.
    #[must_use]
    pub fn queries(&self) -> &[String] {
        &self.queries
    }

    /// Symbolic-command allowlist.
    #[must_use]
    pub fn commands(&self) -> &[String] {
        &self.commands
    }
    /// Named event-stream allowlist.
    #[must_use]
    pub fn event_streams(&self) -> &[String] {
        &self.event_streams
    }
    /// Named query-watch allowlist.
    #[must_use]
    pub fn watch_queries(&self) -> &[String] {
        &self.watch_queries
    }
    /// Named contextual-subscription allowlist.
    #[must_use]
    pub fn agent_subscriptions(&self) -> &[String] {
        &self.agent_subscriptions
    }
    /// Compiler-owned row policies attached to this role.
    #[must_use]
    pub fn row_policies(&self) -> &[String] {
        &self.row_policies
    }
}

/// Compiler-generated output paths.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceGeneration {
    rust: Option<String>,
    typescript: Option<String>,
    go: Option<String>,
    mcp: Option<String>,
    python: Option<String>,
}

impl ApplicationSourceGeneration {
    /// Declared output path for one compiler-owned surface.
    #[must_use]
    pub fn path(&self, surface: crate::GeneratedApplicationSurface) -> Option<&str> {
        match surface {
            crate::GeneratedApplicationSurface::Rust => self.rust(),
            crate::GeneratedApplicationSurface::Go => self.go(),
            crate::GeneratedApplicationSurface::TypeScript => self.typescript(),
            crate::GeneratedApplicationSurface::Python => self.python(),
            crate::GeneratedApplicationSurface::Mcp => self.mcp(),
        }
    }

    /// Declared surfaces and paths in compiler-registry order.
    pub fn declared(
        &self,
    ) -> impl Iterator<Item = (crate::GeneratedApplicationSurface, &str)> + '_ {
        crate::GeneratedApplicationSurface::ALL
            .into_iter()
            .filter_map(|surface| self.path(surface).map(|path| (surface, path)))
    }

    /// Rust output path.
    #[must_use]
    pub fn rust(&self) -> Option<&str> {
        self.rust.as_deref()
    }

    /// TypeScript output path.
    #[must_use]
    pub fn typescript(&self) -> Option<&str> {
        self.typescript.as_deref()
    }

    /// Go output path for V5 source manifests.
    #[must_use]
    pub fn go(&self) -> Option<&str> {
        self.go.as_deref()
    }

    /// MCP output path.
    #[must_use]
    pub fn mcp(&self) -> Option<&str> {
        self.mcp.as_deref()
    }

    /// Python output path for V2 source manifests.
    #[must_use]
    pub fn python(&self) -> Option<&str> {
        self.python.as_deref()
    }
}

/// Canonical author-owned symbolic application source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceManifest {
    schema: &'static str,
    application_name: String,
    contract: ApplicationSourceContract,
    query_modules: Vec<ApplicationSourceQueryModule>,
    reactive_modules: Vec<ApplicationSourceReactiveModule>,
    roles: Vec<ApplicationSourceRole>,
    generation: ApplicationSourceGeneration,
    seed_inputs: Vec<String>,
    migrations: Vec<ApplicationSourceMigration>,
    canonical_bytes: Vec<u8>,
    identity: ApplicationSourceHash,
}

/// Pure compiler-owned proposal for an explicit V7 sparse target selection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceV7MigrationPreview {
    source: ApplicationSourceManifest,
    removed_surfaces: Vec<crate::GeneratedApplicationSurface>,
}

impl ApplicationSourceV7MigrationPreview {
    /// Canonical proposed V7 source and its exact source identity.
    #[must_use]
    pub const fn source(&self) -> &ApplicationSourceManifest {
        &self.source
    }

    /// Previously declared surfaces omitted by the explicit proposal, in
    /// compiler-registry order.
    #[must_use]
    pub fn removed_surfaces(&self) -> &[crate::GeneratedApplicationSurface] {
        &self.removed_surfaces
    }

    /// Consumes the preview and returns the canonical proposed source.
    #[must_use]
    pub fn into_source(self) -> ApplicationSourceManifest {
        self.source
    }
}

impl ApplicationSourceManifest {
    /// Parses, validates, sorts, and canonically encodes symbolic source.
    pub fn parse(source: &str) -> Result<Self, ApplicationSourceError> {
        if source.is_empty() || source.len() > MAX_APPLICATION_SOURCE_BYTES {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::LimitExceeded,
            ));
        }
        let value: Value = serde_json::from_str(source)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))?;
        let root_obj = value.as_object().ok_or_else(|| {
            ApplicationSourceError::shape(
                "$",
                ApplicationSourceShapeReason::WrongType { expected: "object" },
            )
        })?;
        let schema_raw = root_obj.get("schema").ok_or_else(|| {
            ApplicationSourceError::shape("schema", ApplicationSourceShapeReason::MissingMember)
        })?;
        let schema_value = schema_raw.as_str().ok_or_else(|| {
            ApplicationSourceError::shape(
                "schema",
                ApplicationSourceShapeReason::WrongType { expected: "string" },
            )
        })?;
        let root_keys = if matches!(
            schema_value,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            &[
                "application",
                "contract",
                "generation",
                "migrations",
                "query_modules",
                "reactive_modules",
                "roles",
                "schema",
                "seed_inputs",
            ][..]
        } else if schema_value == APPLICATION_SOURCE_SCHEMA_V3 {
            &[
                "application",
                "contract",
                "generation",
                "migrations",
                "query_modules",
                "roles",
                "schema",
                "seed_inputs",
            ][..]
        } else {
            &[
                "application",
                "contract",
                "generation",
                "query_modules",
                "roles",
                "schema",
                "seed_inputs",
            ][..]
        };
        let root = object_at(&value, "", root_keys)?;
        let schema = match string_at(root, "", "schema")? {
            APPLICATION_SOURCE_SCHEMA_V1 => APPLICATION_SOURCE_SCHEMA_V1,
            APPLICATION_SOURCE_SCHEMA_V2 => APPLICATION_SOURCE_SCHEMA_V2,
            APPLICATION_SOURCE_SCHEMA_V3 => APPLICATION_SOURCE_SCHEMA_V3,
            APPLICATION_SOURCE_SCHEMA_V4 => APPLICATION_SOURCE_SCHEMA_V4,
            APPLICATION_SOURCE_SCHEMA_V5 => APPLICATION_SOURCE_SCHEMA_V5,
            APPLICATION_SOURCE_SCHEMA_V6 => APPLICATION_SOURCE_SCHEMA_V6,
            APPLICATION_SOURCE_SCHEMA_V7 => APPLICATION_SOURCE_SCHEMA_V7,
            _ => {
                return Err(ApplicationSourceError::at(
                    ApplicationSourceErrorKind::UnsupportedVersion,
                    "schema",
                ));
            }
        };
        let application_name = checked_name_at(string_at(root, "", "application")?, "application")?;
        let contract = parse_contract(required_at(root, "", "contract")?)?;
        let query_modules = parse_modules(required_at(root, "", "query_modules")?)?;
        let reactive_modules = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            parse_reactive_modules(required_at(root, "", "reactive_modules")?)?
        } else {
            Vec::new()
        };
        let roles = parse_roles(required_at(root, "", "roles")?, &query_modules, schema)?;
        let generation = parse_generation(required_at(root, "", "generation")?, schema)?;
        let seed_inputs = parse_paths(
            required_at(root, "", "seed_inputs")?,
            "seed_inputs",
            MAX_SEED_INPUTS,
        )?;
        let migrations = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V3
                | APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            parse_migrations(required_at(root, "", "migrations")?)?
        } else {
            Vec::new()
        };
        let canonical_value = canonical_value(CanonicalApplicationSource {
            application: &application_name,
            contract: &contract,
            modules: &query_modules,
            reactive_modules: &reactive_modules,
            roles: &roles,
            generation: &generation,
            seeds: &seed_inputs,
            migrations: &migrations,
            schema,
        });
        let mut canonical_bytes = serde_json::to_vec(&canonical_value)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))?;
        canonical_bytes.push(b'\n');
        if canonical_bytes.len() > MAX_APPLICATION_SOURCE_BYTES {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::LimitExceeded,
            ));
        }
        let identity = hash_application_source(&canonical_bytes);
        Ok(Self {
            schema,
            application_name,
            contract,
            query_modules,
            reactive_modules,
            roles,
            generation,
            seed_inputs,
            migrations,
            canonical_bytes,
            identity,
        })
    }

    /// Strictly decodes canonical source bytes.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, ApplicationSourceError> {
        let source = std::str::from_utf8(bytes)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))?;
        let manifest = Self::parse(source)?;
        if manifest.canonical_bytes != bytes {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::NonCanonical,
            ));
        }
        Ok(manifest)
    }

    /// Application package name.
    #[must_use]
    pub fn application_name(&self) -> &str {
        &self.application_name
    }

    /// Exact symbolic source schema identifier.
    #[must_use]
    pub const fn schema(&self) -> &'static str {
        self.schema
    }

    /// Symbolic contract declaration.
    #[must_use]
    pub const fn contract(&self) -> &ApplicationSourceContract {
        &self.contract
    }

    /// Query modules in canonical name order.
    #[must_use]
    pub fn query_modules(&self) -> &[ApplicationSourceQueryModule] {
        &self.query_modules
    }
    /// Reactive modules in canonical name order.
    #[must_use]
    pub fn reactive_modules(&self) -> &[ApplicationSourceReactiveModule] {
        &self.reactive_modules
    }

    /// Symbolic roles in canonical name order.
    #[must_use]
    pub fn roles(&self) -> &[ApplicationSourceRole] {
        &self.roles
    }

    /// Generated output targets.
    #[must_use]
    pub const fn generation(&self) -> &ApplicationSourceGeneration {
        &self.generation
    }

    /// Seed input paths in canonical order.
    #[must_use]
    pub fn seed_inputs(&self) -> &[String] {
        &self.seed_inputs
    }

    /// Direct-parent migrations in canonical parent-artifact order.
    #[must_use]
    pub fn migrations(&self) -> &[ApplicationSourceMigration] {
        &self.migrations
    }

    /// Canonical source bytes.
    #[must_use]
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    /// Domain-separated source-manifest identity.
    #[must_use]
    pub const fn identity(&self) -> ApplicationSourceHash {
        self.identity
    }

    /// Builds a read-only V7 migration preview for one explicit sparse target
    /// selection. Existing target paths are retained; newly selected targets
    /// use the compiler registry's canonical scaffold path. The receiver and
    /// every filesystem artifact remain unchanged.
    pub fn preview_generation_v7(
        &self,
        surfaces: &[crate::GeneratedApplicationSurface],
    ) -> Result<ApplicationSourceV7MigrationPreview, ApplicationSourceError> {
        let selected = surfaces.iter().copied().collect::<BTreeSet<_>>();
        if selected.is_empty() || selected.len() != surfaces.len() {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::InvalidShape,
            ));
        }
        let path = |surface| {
            selected.contains(&surface).then(|| {
                self.generation
                    .path(surface)
                    .unwrap_or_else(|| surface.default_path())
                    .to_owned()
            })
        };
        let generation = ApplicationSourceGeneration {
            rust: path(crate::GeneratedApplicationSurface::Rust),
            typescript: path(crate::GeneratedApplicationSurface::TypeScript),
            go: path(crate::GeneratedApplicationSurface::Go),
            mcp: path(crate::GeneratedApplicationSurface::Mcp),
            python: path(crate::GeneratedApplicationSurface::Python),
        };
        let value = canonical_value(CanonicalApplicationSource {
            application: &self.application_name,
            contract: &self.contract,
            modules: &self.query_modules,
            reactive_modules: &self.reactive_modules,
            roles: &self.roles,
            generation: &generation,
            seeds: &self.seed_inputs,
            migrations: &self.migrations,
            schema: APPLICATION_SOURCE_SCHEMA_V7,
        });
        let proposed = serde_json::to_string(&value)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))?;
        let source = Self::parse(&proposed)?;
        let removed_surfaces = self
            .generation
            .declared()
            .map(|(surface, _)| surface)
            .filter(|surface| !selected.contains(surface))
            .collect();
        Ok(ApplicationSourceV7MigrationPreview {
            source,
            removed_surfaces,
        })
    }

    /// Produces the compatible exact V1 manifest after every compiled identity
    /// is known. This operation performs no I/O or deployment.
    pub fn exact_manifest(
        &self,
        contract: &ContractBundle,
        modules: &[QueryModule],
    ) -> Result<ApplicationManifest, ApplicationSourceError> {
        if matches!(
            self.schema,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::IdentityMismatch,
            ));
        }
        self.exact_manifest_legacy(contract, modules)
    }

    fn exact_manifest_legacy(
        &self,
        contract: &ContractBundle,
        modules: &[QueryModule],
    ) -> Result<ApplicationManifest, ApplicationSourceError> {
        if contract.lineage().as_str() != self.contract.lineage
            || contract.contract_version().get() != self.contract.version
            || modules.len() != self.query_modules.len()
        {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::IdentityMismatch,
            ));
        }
        let mut exact_modules = Vec::with_capacity(modules.len());
        for declared in &self.query_modules {
            let module = modules
                .iter()
                .find(|module| module.name().as_str() == declared.name)
                .ok_or_else(|| {
                    ApplicationSourceError::new(ApplicationSourceErrorKind::IdentityMismatch)
                })?;
            if module.version().get() != declared.version
                || module.contract_hash() != contract.bundle_hash()
                || module.queries().len() != declared.queries.len()
                || declared
                    .queries
                    .iter()
                    .any(|query| module.query(&query.name).is_none())
            {
                return Err(ApplicationSourceError::new(
                    ApplicationSourceErrorKind::IdentityMismatch,
                ));
            }
            exact_modules.push(json!({
                "module_hash": hex(module.identity().as_bytes()),
                "name": declared.name,
                "queries": declared.queries.iter().map(|query| json!({
                    "name": query.name,
                    "source": query.source,
                })).collect::<Vec<_>>(),
                "version": declared.version,
            }));
        }
        let value = json!({
            "application": self.application_name,
            "contract": {
                "bundle_hash": hex(contract.bundle_hash().as_bytes()),
                "lineage": self.contract.lineage,
                "source": self.contract.source,
                "version": self.contract.version,
            },
            "generation": {
                "mcp": self.generation.mcp,
                "rust": self.generation.rust,
                "typescript": self.generation.typescript,
            },
            "query_modules": exact_modules,
            "roles": self.roles.iter().map(|role| json!({
                "commands": role.commands,
                "environment": role.environment,
                "name": role.name,
                "queries": role.queries,
                "tenant_scope": role.tenant_scope.as_str(),
            })).collect::<Vec<_>>(),
            "schema": crate::APPLICATION_MANIFEST_SCHEMA_V1,
            "seed_inputs": self.seed_inputs,
        });
        let source = serde_json::to_string(&value)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))?;
        ApplicationManifest::parse(&source)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::IdentityMismatch))
    }

    /// Produces the exact V2 manifest binding reactive module identities.
    pub fn exact_manifest_v2(
        &self,
        contract: &ContractBundle,
        modules: &[QueryModule],
        reactive: &[ReactiveModulePlanV1],
    ) -> Result<ApplicationManifest, ApplicationSourceError> {
        if !matches!(
            self.schema,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) || reactive.len() != self.reactive_modules.len()
        {
            return Err(ApplicationSourceError::new(
                ApplicationSourceErrorKind::IdentityMismatch,
            ));
        }
        let base = self.exact_manifest_value(contract, modules)?;
        let mut value = base;
        let root = value
            .as_object_mut()
            .expect("compiler-created manifest object");
        root.insert(
            "schema".to_owned(),
            json!(if self.schema == APPLICATION_SOURCE_SCHEMA_V7 {
                crate::APPLICATION_MANIFEST_SCHEMA_V5
            } else if self.schema == APPLICATION_SOURCE_SCHEMA_V6 {
                crate::APPLICATION_MANIFEST_SCHEMA_V4
            } else if self.schema == APPLICATION_SOURCE_SCHEMA_V5 {
                crate::APPLICATION_MANIFEST_SCHEMA_V3
            } else {
                crate::APPLICATION_MANIFEST_SCHEMA_V2
            }),
        );
        let mut generation = Map::new();
        if let Some(go) = self.generation.go() {
            generation.insert("go".to_owned(), json!(go));
        }
        if let Some(mcp) = self.generation.mcp() {
            generation.insert("mcp".to_owned(), json!(mcp));
        }
        if let Some(python) = self.generation.python() {
            generation.insert("python".to_owned(), json!(python));
        }
        if let Some(rust) = self.generation.rust() {
            generation.insert("rust".to_owned(), json!(rust));
        }
        if let Some(typescript) = self.generation.typescript() {
            generation.insert("typescript".to_owned(), json!(typescript));
        }
        root.insert("generation".to_owned(), Value::Object(generation));
        root.insert("reactive_modules".to_owned(), json!(self.reactive_modules.iter().map(|declared| {
            let module = reactive.iter().find(|module| module.name() == declared.name)
                .ok_or(ApplicationSourceError::new(ApplicationSourceErrorKind::IdentityMismatch))?;
            if module.version() != declared.version || module.contract_hash() != contract.bundle_hash() {
                return Err(ApplicationSourceError::new(ApplicationSourceErrorKind::IdentityMismatch));
            }
            Ok(json!({"module_hash": hex(module.identity().as_bytes()), "name": declared.name,
                "source": declared.source, "version": declared.version}))
        }).collect::<Result<Vec<_>, ApplicationSourceError>>()?));
        root.insert(
            "roles".to_owned(),
            json!(
                self.roles
                    .iter()
                    .map(|role| reactive_role_value(role, self.schema))
                    .collect::<Vec<_>>()
            ),
        );
        let encoded = serde_json::to_string(&value)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))?;
        ApplicationManifest::parse(&encoded)
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::IdentityMismatch))
    }

    fn exact_manifest_value(
        &self,
        contract: &ContractBundle,
        modules: &[QueryModule],
    ) -> Result<Value, ApplicationSourceError> {
        if self.schema == APPLICATION_SOURCE_SCHEMA_V7 {
            if contract.lineage().as_str() != self.contract.lineage
                || contract.contract_version().get() != self.contract.version
                || modules.len() != self.query_modules.len()
            {
                return Err(ApplicationSourceError::new(
                    ApplicationSourceErrorKind::IdentityMismatch,
                ));
            }
            let mut exact_modules = Vec::with_capacity(modules.len());
            for declared in &self.query_modules {
                let module = modules
                    .iter()
                    .find(|module| module.name().as_str() == declared.name)
                    .ok_or_else(|| {
                        ApplicationSourceError::new(ApplicationSourceErrorKind::IdentityMismatch)
                    })?;
                if module.version().get() != declared.version
                    || module.contract_hash() != contract.bundle_hash()
                    || module.queries().len() != declared.queries.len()
                    || declared
                        .queries
                        .iter()
                        .any(|query| module.query(&query.name).is_none())
                {
                    return Err(ApplicationSourceError::new(
                        ApplicationSourceErrorKind::IdentityMismatch,
                    ));
                }
                exact_modules.push(json!({
                    "module_hash": hex(module.identity().as_bytes()),
                    "name": declared.name,
                    "queries": declared.queries.iter().map(|query| json!({
                        "name": query.name,
                        "source": query.source,
                    })).collect::<Vec<_>>(),
                    "version": declared.version,
                }));
            }
            return Ok(json!({
                "application": self.application_name,
                "contract": {
                    "bundle_hash": hex(contract.bundle_hash().as_bytes()),
                    "lineage": self.contract.lineage,
                    "source": self.contract.source,
                    "version": self.contract.version,
                },
                "generation": {},
                "query_modules": exact_modules,
                "roles": [],
                "schema": crate::APPLICATION_MANIFEST_SCHEMA_V5,
                "seed_inputs": self.seed_inputs,
            }));
        }
        let compatible = self.exact_manifest_legacy(contract, modules)?;
        serde_json::from_slice(compatible.canonical_bytes())
            .map_err(|_| ApplicationSourceError::new(ApplicationSourceErrorKind::InvalidJson))
    }
}

/// Closed symbolic source failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplicationSourceErrorKind {
    /// Invalid JSON.
    InvalidJson,
    /// Unsupported schema.
    UnsupportedVersion,
    /// Missing, extra, or wrongly typed member.
    InvalidShape,
    /// Invalid symbolic name.
    InvalidName,
    /// Invalid workspace-relative path.
    InvalidPath,
    /// Duplicate declaration.
    Duplicate,
    /// Role names an unknown query.
    UnknownOperation,
    /// Hard source bound exceeded.
    LimitExceeded,
    /// A member declares fewer entries than its closed minimum requires.
    ///
    /// Distinct from [`Self::LimitExceeded`] because the corrective action is
    /// the opposite one: the source must gain an entry, not shed one.
    MissingRequiredEntry,
    /// Strict decoder observed noncanonical bytes.
    NonCanonical,
    /// Compiled contract/module identity does not match symbolic declarations.
    IdentityMismatch,
}

/// Specific shape reason carried by [`ApplicationSourceError`] for `InvalidShape`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplicationSourceShapeReason {
    /// A required object member was absent.
    MissingMember,
    /// An object declared a member outside its closed schema.
    UnexpectedMember {
        /// Allowed member names when known.
        allowed: &'static [&'static str],
    },
    /// A member had a different JSON type than expected.
    WrongType {
        /// Expected JSON type description.
        expected: &'static str,
    },
    /// The V7 `generation` object declared zero targets.
    EmptyGeneration,
    /// A closed enum string member held an unsupported value.
    InvalidEnumValue {
        /// Allowed closed values.
        allowed: &'static [&'static str],
    },
}

/// Bounded symbolic source error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplicationSourceError {
    kind: ApplicationSourceErrorKind,
    member: Option<String>,
    reason: Option<ApplicationSourceShapeReason>,
}

impl ApplicationSourceError {
    const fn new(kind: ApplicationSourceErrorKind) -> Self {
        Self {
            kind,
            member: None,
            reason: None,
        }
    }

    /// Records the exact schema member path the failure concerns.
    fn at(kind: ApplicationSourceErrorKind, member: impl Into<String>) -> Self {
        Self {
            kind,
            member: Some(member.into()),
            reason: None,
        }
    }

    fn shape(member: impl Into<String>, reason: ApplicationSourceShapeReason) -> Self {
        Self {
            kind: ApplicationSourceErrorKind::InvalidShape,
            member: Some(member.into()),
            reason: Some(reason),
        }
    }

    /// Closed failure kind.
    #[must_use]
    pub const fn kind(&self) -> ApplicationSourceErrorKind {
        self.kind
    }

    /// The schema member path this failure concerns, when the parser knows it.
    #[must_use]
    pub fn member(&self) -> Option<&str> {
        self.member.as_deref()
    }

    /// Specific shape reason when `kind()` is [`ApplicationSourceErrorKind::InvalidShape`].
    #[must_use]
    pub const fn shape_reason(&self) -> Option<&ApplicationSourceShapeReason> {
        self.reason.as_ref()
    }
}

impl fmt::Display for ApplicationSourceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            ApplicationSourceErrorKind::InvalidJson => "application source JSON is invalid",
            ApplicationSourceErrorKind::UnsupportedVersion => {
                "application source version is unsupported"
            }
            ApplicationSourceErrorKind::InvalidShape => "application source shape is invalid",
            ApplicationSourceErrorKind::InvalidName => "application source name is invalid",
            ApplicationSourceErrorKind::InvalidPath => "application source path is invalid",
            ApplicationSourceErrorKind::Duplicate => {
                "application source contains a duplicate declaration"
            }
            ApplicationSourceErrorKind::UnknownOperation => {
                "application source role names an unknown query"
            }
            ApplicationSourceErrorKind::LimitExceeded => "application source limit exceeded",
            ApplicationSourceErrorKind::MissingRequiredEntry => {
                "application source omits a required entry"
            }
            ApplicationSourceErrorKind::NonCanonical => {
                "application source bytes are not canonical"
            }
            ApplicationSourceErrorKind::IdentityMismatch => {
                "compiled application does not match symbolic source"
            }
        })
    }
}

impl std::error::Error for ApplicationSourceError {}

struct CanonicalApplicationSource<'a> {
    application: &'a str,
    contract: &'a ApplicationSourceContract,
    modules: &'a [ApplicationSourceQueryModule],
    reactive_modules: &'a [ApplicationSourceReactiveModule],
    roles: &'a [ApplicationSourceRole],
    generation: &'a ApplicationSourceGeneration,
    seeds: &'a [String],
    migrations: &'a [ApplicationSourceMigration],
    schema: &'static str,
}

fn canonical_value(source: CanonicalApplicationSource<'_>) -> Value {
    let CanonicalApplicationSource {
        application,
        contract,
        modules,
        reactive_modules,
        roles,
        generation,
        seeds,
        migrations,
        schema,
    } = source;
    let generation_value = generation
        .declared()
        .map(|(surface, path)| (surface.key().to_owned(), json!(path)))
        .collect::<Map<_, _>>();
    let mut root = Map::new();
    root.insert("application".to_owned(), json!(application));
    root.insert(
        "contract".to_owned(),
        json!({
            "lineage": contract.lineage,
            "source": contract.source,
            "version": contract.version,
        }),
    );
    root.insert("generation".to_owned(), Value::Object(generation_value));
    if matches!(
        schema,
        APPLICATION_SOURCE_SCHEMA_V3
            | APPLICATION_SOURCE_SCHEMA_V4
            | APPLICATION_SOURCE_SCHEMA_V5
            | APPLICATION_SOURCE_SCHEMA_V6
            | APPLICATION_SOURCE_SCHEMA_V7
    ) {
        root.insert(
            "migrations".to_owned(),
            json!(
                migrations
                    .iter()
                    .map(|migration| json!({
                        "parent_bundle": migration.parent_bundle,
                        "source": migration.source,
                    }))
                    .collect::<Vec<_>>()
            ),
        );
    }
    root.insert(
        "query_modules".to_owned(),
        json!(
            modules
                .iter()
                .map(|module| json!({
                    "name": module.name,
                    "queries": module.queries.iter().map(|query| json!({
                        "name": query.name,
                        "source": query.source,
                    })).collect::<Vec<_>>(),
                    "version": module.version,
                }))
                .collect::<Vec<_>>()
        ),
    );
    if matches!(
        schema,
        APPLICATION_SOURCE_SCHEMA_V4
            | APPLICATION_SOURCE_SCHEMA_V5
            | APPLICATION_SOURCE_SCHEMA_V6
            | APPLICATION_SOURCE_SCHEMA_V7
    ) {
        root.insert(
            "reactive_modules".to_owned(),
            json!(
                reactive_modules
                    .iter()
                    .map(|module| json!({
                        "name": module.name, "source": module.source, "version": module.version,
                    }))
                    .collect::<Vec<_>>()
            ),
        );
    }
    root.insert(
        "roles".to_owned(),
        json!(
            roles
                .iter()
                .map(|role| if matches!(schema, APPLICATION_SOURCE_SCHEMA_V4 | APPLICATION_SOURCE_SCHEMA_V5 | APPLICATION_SOURCE_SCHEMA_V6 | APPLICATION_SOURCE_SCHEMA_V7) {
                    reactive_role_value(role, schema)
                } else { json!({
                    "commands": role.commands, "environment": role.environment, "name": role.name,
                    "queries": role.queries, "tenant_scope": role.tenant_scope.as_str(),
                }) })
                .collect::<Vec<_>>()
        ),
    );
    root.insert("schema".to_owned(), json!(schema));
    root.insert("seed_inputs".to_owned(), json!(seeds));
    Value::Object(root)
}

fn reactive_role_value(role: &ApplicationSourceRole, schema: &str) -> Value {
    let mut value = json!({
        "agent_subscriptions": role.agent_subscriptions,
        "commands": role.commands,
        "environment": role.environment,
        "event_streams": role.event_streams,
        "name": role.name,
        "queries": role.queries,
        "tenant_scope": role.tenant_scope.as_str(),
        "watch_queries": role.watch_queries,
    });
    if matches!(
        schema,
        APPLICATION_SOURCE_SCHEMA_V6 | APPLICATION_SOURCE_SCHEMA_V7
    ) {
        value
            .as_object_mut()
            .expect("compiler-created role object")
            .insert("row_policies".to_owned(), json!(role.row_policies));
    }
    value
}

const V7_GENERATION_TARGETS: &[&str] = &["go", "mcp", "python", "rust", "typescript"];

fn join_member_path(parent: &str, key: &str) -> String {
    if parent.is_empty() {
        key.to_owned()
    } else {
        format!("{parent}.{key}")
    }
}

fn sanitize_unexpected_key(key: &str) -> String {
    let mut sanitized = String::with_capacity(key.len().min(64));
    for ch in key.chars().take(64) {
        if ch.is_ascii_graphic() && !matches!(ch, '"' | '\\' | '`') {
            sanitized.push(ch);
        } else {
            sanitized.push('?');
        }
    }
    if sanitized.is_empty() {
        "<empty>".to_owned()
    } else {
        sanitized
    }
}

fn parse_migrations(
    value: &Value,
) -> Result<Vec<ApplicationSourceMigration>, ApplicationSourceError> {
    let values = array_at(value, "migrations", 0, MAX_APPLICATION_MIGRATIONS)?;
    let mut migrations = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        let item_path = format!("migrations[{index}]");
        let migration = object_at(value, &item_path, &["parent_bundle", "source"])?;
        migrations.push(ApplicationSourceMigration {
            source: checked_path_at(
                string_at(migration, &item_path, "source")?,
                &join_member_path(&item_path, "source"),
            )?,
            parent_bundle: checked_path_at(
                string_at(migration, &item_path, "parent_bundle")?,
                &join_member_path(&item_path, "parent_bundle"),
            )?,
        });
    }
    migrations.sort_by(|left, right| {
        left.parent_bundle
            .cmp(&right.parent_bundle)
            .then_with(|| left.source.cmp(&right.source))
    });
    ensure_unique_at(
        migrations
            .iter()
            .map(|migration| migration.parent_bundle.as_str()),
        "migrations",
    )?;
    ensure_unique_at(
        migrations.iter().map(|migration| migration.source.as_str()),
        "migrations",
    )?;
    Ok(migrations)
}

fn parse_contract(value: &Value) -> Result<ApplicationSourceContract, ApplicationSourceError> {
    let object = object_at(value, "contract", &["lineage", "source", "version"])?;
    Ok(ApplicationSourceContract {
        source: checked_path_at(string_at(object, "contract", "source")?, "contract.source")?,
        lineage: checked_name_at(
            string_at(object, "contract", "lineage")?,
            "contract.lineage",
        )?,
        version: positive_u64_at(object, "contract", "version")?,
    })
}

fn parse_modules(
    value: &Value,
) -> Result<Vec<ApplicationSourceQueryModule>, ApplicationSourceError> {
    let values = array_at(value, "query_modules", 1, MAX_QUERY_MODULES)?;
    let mut modules = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        let module_path = format!("query_modules[{index}]");
        let module_object = object_at(value, &module_path, &["name", "queries", "version"])?;
        let queries_path = join_member_path(&module_path, "queries");
        let query_values = array_at(
            required_at(module_object, &module_path, "queries")?,
            &queries_path,
            0,
            MAX_QUERY_SOURCES,
        )?;
        let mut queries = Vec::with_capacity(query_values.len());
        for (query_index, query) in query_values.iter().enumerate() {
            let query_path = format!("{queries_path}[{query_index}]");
            let query = object_at(query, &query_path, &["name", "source"])?;
            queries.push(ApplicationSourceQuery {
                name: checked_name_at(
                    string_at(query, &query_path, "name")?,
                    &join_member_path(&query_path, "name"),
                )?,
                source: checked_path_at(
                    string_at(query, &query_path, "source")?,
                    &join_member_path(&query_path, "source"),
                )?,
            });
        }
        queries.sort_by(|left, right| left.name.cmp(&right.name));
        ensure_unique_at(
            queries.iter().map(|query| query.name.as_str()),
            &queries_path,
        )?;
        ensure_unique_at(
            queries.iter().map(|query| query.source.as_str()),
            &queries_path,
        )?;
        modules.push(ApplicationSourceQueryModule {
            name: checked_name_at(
                string_at(module_object, &module_path, "name")?,
                &join_member_path(&module_path, "name"),
            )?,
            version: positive_u64_at(module_object, &module_path, "version")?,
            queries,
        });
    }
    modules.sort_by(|left, right| left.name.cmp(&right.name));
    ensure_unique_at(
        modules.iter().map(|module| module.name.as_str()),
        "query_modules",
    )?;
    Ok(modules)
}

fn parse_reactive_modules(
    value: &Value,
) -> Result<Vec<ApplicationSourceReactiveModule>, ApplicationSourceError> {
    // Reactive bindings are an optional application capability. Source V4/V5
    // still carry the closed member so the exact schema cannot be confused
    // with an older version, but an application that only has named reads and
    // commands must not invent a dummy reactive module.
    let values = array_at(value, "reactive_modules", 0, MAX_REACTIVE_MODULES)?;
    let mut modules = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let item_path = format!("reactive_modules[{index}]");
            let object = object_at(value, &item_path, &["name", "source", "version"])?;
            Ok(ApplicationSourceReactiveModule {
                name: checked_name_at(
                    string_at(object, &item_path, "name")?,
                    &join_member_path(&item_path, "name"),
                )?,
                source: checked_path_at(
                    string_at(object, &item_path, "source")?,
                    &join_member_path(&item_path, "source"),
                )?,
                version: positive_u64_at(object, &item_path, "version")?,
            })
        })
        .collect::<Result<Vec<_>, ApplicationSourceError>>()?;
    modules.sort_by(|left, right| left.name.cmp(&right.name));
    ensure_unique_at(
        modules.iter().map(|module| module.name.as_str()),
        "reactive_modules",
    )?;
    ensure_unique_at(
        modules.iter().map(|module| module.source.as_str()),
        "reactive_modules",
    )?;
    Ok(modules)
}

fn parse_roles(
    value: &Value,
    modules: &[ApplicationSourceQueryModule],
    schema: &str,
) -> Result<Vec<ApplicationSourceRole>, ApplicationSourceError> {
    let values = array_at(value, "roles", 0, MAX_ROLES)?;
    let available = modules
        .iter()
        .flat_map(|module| module.queries.iter().map(|query| query.name.as_str()))
        .collect::<BTreeSet<_>>();
    let mut roles = Vec::with_capacity(values.len());
    for (index, value) in values.iter().enumerate() {
        let role_path = format!("roles[{index}]");
        let object = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V6 | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            object_at(
                value,
                &role_path,
                &[
                    "agent_subscriptions",
                    "commands",
                    "environment",
                    "event_streams",
                    "name",
                    "queries",
                    "row_policies",
                    "tenant_scope",
                    "watch_queries",
                ],
            )?
        } else if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V4 | APPLICATION_SOURCE_SCHEMA_V5
        ) {
            object_at(
                value,
                &role_path,
                &[
                    "agent_subscriptions",
                    "commands",
                    "environment",
                    "event_streams",
                    "name",
                    "queries",
                    "tenant_scope",
                    "watch_queries",
                ],
            )?
        } else {
            object_at(
                value,
                &role_path,
                &["commands", "environment", "name", "queries", "tenant_scope"],
            )?
        };
        let queries_path = join_member_path(&role_path, "queries");
        let commands_path = join_member_path(&role_path, "commands");
        let mut queries = parse_names(
            required_at(object, &role_path, "queries")?,
            &queries_path,
            MAX_ROLE_OPERATIONS,
        )?;
        let mut commands = parse_names(
            required_at(object, &role_path, "commands")?,
            &commands_path,
            MAX_ROLE_OPERATIONS,
        )?;
        queries.sort();
        commands.sort();
        let mut event_streams = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            let path = join_member_path(&role_path, "event_streams");
            parse_names(
                required_at(object, &role_path, "event_streams")?,
                &path,
                MAX_ROLE_OPERATIONS,
            )?
        } else {
            Vec::new()
        };
        let mut watch_queries = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            let path = join_member_path(&role_path, "watch_queries");
            parse_names(
                required_at(object, &role_path, "watch_queries")?,
                &path,
                MAX_ROLE_OPERATIONS,
            )?
        } else {
            Vec::new()
        };
        let mut agent_subscriptions = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V4
                | APPLICATION_SOURCE_SCHEMA_V5
                | APPLICATION_SOURCE_SCHEMA_V6
                | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            let path = join_member_path(&role_path, "agent_subscriptions");
            parse_names(
                required_at(object, &role_path, "agent_subscriptions")?,
                &path,
                MAX_ROLE_OPERATIONS,
            )?
        } else {
            Vec::new()
        };
        let mut row_policies = if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V6 | APPLICATION_SOURCE_SCHEMA_V7
        ) {
            let path = join_member_path(&role_path, "row_policies");
            parse_names(
                required_at(object, &role_path, "row_policies")?,
                &path,
                MAX_ROLE_OPERATIONS,
            )?
        } else {
            Vec::new()
        };
        event_streams.sort();
        watch_queries.sort();
        agent_subscriptions.sort();
        row_policies.sort();
        ensure_unique_at(queries.iter().map(String::as_str), &queries_path)?;
        ensure_unique_at(commands.iter().map(String::as_str), &commands_path)?;
        ensure_unique_at(
            event_streams.iter().map(String::as_str),
            &join_member_path(&role_path, "event_streams"),
        )?;
        ensure_unique_at(
            watch_queries.iter().map(String::as_str),
            &join_member_path(&role_path, "watch_queries"),
        )?;
        ensure_unique_at(
            agent_subscriptions.iter().map(String::as_str),
            &join_member_path(&role_path, "agent_subscriptions"),
        )?;
        ensure_unique_at(
            row_policies.iter().map(String::as_str),
            &join_member_path(&role_path, "row_policies"),
        )?;
        if queries
            .iter()
            .any(|query| !available.contains(query.as_str()))
        {
            return Err(ApplicationSourceError::at(
                ApplicationSourceErrorKind::UnknownOperation,
                queries_path,
            ));
        }
        roles.push(ApplicationSourceRole {
            name: checked_name_at(
                string_at(object, &role_path, "name")?,
                &join_member_path(&role_path, "name"),
            )?,
            environment: checked_name_at(
                string_at(object, &role_path, "environment")?,
                &join_member_path(&role_path, "environment"),
            )?,
            tenant_scope: match string_at(object, &role_path, "tenant_scope")? {
                "global" => ApplicationSourceTenantScope::Global,
                "tenant" => ApplicationSourceTenantScope::Tenant,
                _ => {
                    return Err(ApplicationSourceError::shape(
                        join_member_path(&role_path, "tenant_scope"),
                        ApplicationSourceShapeReason::InvalidEnumValue {
                            allowed: &["global", "tenant"],
                        },
                    ));
                }
            },
            queries,
            commands,
            event_streams,
            watch_queries,
            agent_subscriptions,
            row_policies,
        });
    }
    roles.sort_by(|left, right| left.name.cmp(&right.name));
    ensure_unique_at(roles.iter().map(|role| role.name.as_str()), "roles")?;
    Ok(roles)
}

fn parse_generation(
    value: &Value,
    schema: &str,
) -> Result<ApplicationSourceGeneration, ApplicationSourceError> {
    let object = if schema == APPLICATION_SOURCE_SCHEMA_V7 {
        let object = value.as_object().ok_or_else(|| {
            ApplicationSourceError::shape(
                "generation",
                ApplicationSourceShapeReason::WrongType { expected: "object" },
            )
        })?;
        if object.is_empty() {
            return Err(ApplicationSourceError::shape(
                "generation",
                ApplicationSourceShapeReason::EmptyGeneration,
            ));
        }
        if let Some(unexpected) = object
            .keys()
            .find(|key| crate::GeneratedApplicationSurface::parse(key).is_none())
        {
            return Err(ApplicationSourceError::shape(
                join_member_path("generation", &sanitize_unexpected_key(unexpected)),
                ApplicationSourceShapeReason::UnexpectedMember {
                    allowed: V7_GENERATION_TARGETS,
                },
            ));
        }
        if object.len() > 5 {
            return Err(ApplicationSourceError::at(
                ApplicationSourceErrorKind::InvalidShape,
                "generation",
            ));
        }
        object
    } else if schema == APPLICATION_SOURCE_SCHEMA_V1 {
        object_at(value, "generation", &["mcp", "rust", "typescript"])?
    } else if matches!(
        schema,
        APPLICATION_SOURCE_SCHEMA_V5 | APPLICATION_SOURCE_SCHEMA_V6
    ) {
        object_at(value, "generation", V7_GENERATION_TARGETS)?
    } else {
        object_at(
            value,
            "generation",
            &["mcp", "python", "rust", "typescript"],
        )?
    };
    let optional_path = |key: &str| {
        let member_path = join_member_path("generation", key);
        object
            .get(key)
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    ApplicationSourceError::shape(
                        member_path.clone(),
                        ApplicationSourceShapeReason::WrongType { expected: "string" },
                    )
                })
            })
            .transpose()?
            .map(|raw| checked_path_at(raw, &member_path))
            .transpose()
    };
    let required_gen_path = |key: &str| {
        let member_path = join_member_path("generation", key);
        checked_path_at(string_at(object, "generation", key)?, &member_path)
    };
    let generation = ApplicationSourceGeneration {
        rust: if schema == APPLICATION_SOURCE_SCHEMA_V7 {
            optional_path("rust")?
        } else {
            Some(required_gen_path("rust")?)
        },
        typescript: if schema == APPLICATION_SOURCE_SCHEMA_V7 {
            optional_path("typescript")?
        } else {
            Some(required_gen_path("typescript")?)
        },
        go: if schema == APPLICATION_SOURCE_SCHEMA_V7 {
            optional_path("go")?
        } else if matches!(
            schema,
            APPLICATION_SOURCE_SCHEMA_V5 | APPLICATION_SOURCE_SCHEMA_V6
        ) {
            Some(required_gen_path("go")?)
        } else {
            None
        },
        mcp: if schema == APPLICATION_SOURCE_SCHEMA_V7 {
            optional_path("mcp")?
        } else {
            Some(required_gen_path("mcp")?)
        },
        python: if schema == APPLICATION_SOURCE_SCHEMA_V7 {
            optional_path("python")?
        } else if schema != APPLICATION_SOURCE_SCHEMA_V1 {
            Some(required_gen_path("python")?)
        } else {
            None
        },
    };
    ensure_unique_at(
        [
            generation.go.as_deref(),
            generation.mcp.as_deref(),
            generation.python.as_deref(),
            generation.rust.as_deref(),
            generation.typescript.as_deref(),
        ]
        .into_iter()
        .flatten(),
        "generation",
    )?;
    Ok(generation)
}

fn parse_paths(
    value: &Value,
    path: &str,
    maximum: usize,
) -> Result<Vec<String>, ApplicationSourceError> {
    let mut paths = array_at(value, path, 0, maximum)?
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let item_path = format!("{path}[{index}]");
            value
                .as_str()
                .ok_or_else(|| {
                    ApplicationSourceError::shape(
                        item_path.clone(),
                        ApplicationSourceShapeReason::WrongType { expected: "string" },
                    )
                })
                .and_then(|raw| checked_path_at(raw, &item_path))
        })
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    ensure_unique_at(paths.iter().map(String::as_str), path)?;
    Ok(paths)
}

fn parse_names(
    value: &Value,
    path: &str,
    maximum: usize,
) -> Result<Vec<String>, ApplicationSourceError> {
    array_at(value, path, 0, maximum)?
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let item_path = format!("{path}[{index}]");
            value
                .as_str()
                .ok_or_else(|| {
                    ApplicationSourceError::shape(
                        item_path.clone(),
                        ApplicationSourceShapeReason::WrongType { expected: "string" },
                    )
                })
                .and_then(|raw| checked_name_at(raw, &item_path))
        })
        .collect()
}

fn checked_name_at(value: &str, path: &str) -> Result<String, ApplicationSourceError> {
    if value.is_empty()
        || value.len() > MAX_NAME_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        || !value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
    {
        return Err(ApplicationSourceError::at(
            ApplicationSourceErrorKind::InvalidName,
            path,
        ));
    }
    Ok(value.to_owned())
}

fn checked_path_at(value: &str, path: &str) -> Result<String, ApplicationSourceError> {
    if value.is_empty()
        || value.len() > MAX_PATH_BYTES
        || value.starts_with('/')
        || value.starts_with('\\')
        || value.contains('\\')
        || value.split('/').any(|part| {
            part.is_empty()
                || part == "."
                || part == ".."
                || part.bytes().any(|byte| byte.is_ascii_control())
        })
    {
        return Err(ApplicationSourceError::at(
            ApplicationSourceErrorKind::InvalidPath,
            path,
        ));
    }
    Ok(value.to_owned())
}

fn required_at<'a>(
    object: &'a Map<String, Value>,
    path: &str,
    key: &str,
) -> Result<&'a Value, ApplicationSourceError> {
    object.get(key).ok_or_else(|| {
        ApplicationSourceError::shape(
            join_member_path(path, key),
            ApplicationSourceShapeReason::MissingMember,
        )
    })
}

fn string_at<'a>(
    object: &'a Map<String, Value>,
    path: &str,
    key: &str,
) -> Result<&'a str, ApplicationSourceError> {
    required_at(object, path, key)?.as_str().ok_or_else(|| {
        ApplicationSourceError::shape(
            join_member_path(path, key),
            ApplicationSourceShapeReason::WrongType { expected: "string" },
        )
    })
}

fn positive_u64_at(
    object: &Map<String, Value>,
    path: &str,
    key: &str,
) -> Result<u64, ApplicationSourceError> {
    let value = required_at(object, path, key)?.as_u64().ok_or_else(|| {
        ApplicationSourceError::shape(
            join_member_path(path, key),
            ApplicationSourceShapeReason::WrongType {
                expected: "positive integer",
            },
        )
    })?;
    if value == 0 {
        return Err(ApplicationSourceError::shape(
            join_member_path(path, key),
            ApplicationSourceShapeReason::WrongType {
                expected: "positive integer",
            },
        ));
    }
    Ok(value)
}

fn object_at<'a>(
    value: &'a Value,
    path: &str,
    expected: &'static [&'static str],
) -> Result<&'a Map<String, Value>, ApplicationSourceError> {
    let object = value.as_object().ok_or_else(|| {
        let target = if path.is_empty() { "$" } else { path };
        ApplicationSourceError::shape(
            target,
            ApplicationSourceShapeReason::WrongType { expected: "object" },
        )
    })?;
    if let Some(missing) = expected.iter().find(|key| !object.contains_key(**key)) {
        return Err(ApplicationSourceError::shape(
            join_member_path(path, missing),
            ApplicationSourceShapeReason::MissingMember,
        ));
    }
    if let Some(unexpected) = object
        .keys()
        .find(|key| !expected.iter().any(|allowed| allowed == &key.as_str()))
    {
        return Err(ApplicationSourceError::shape(
            join_member_path(path, &sanitize_unexpected_key(unexpected)),
            ApplicationSourceShapeReason::UnexpectedMember { allowed: expected },
        ));
    }
    Ok(object)
}

fn array_at<'a>(
    value: &'a Value,
    path: &str,
    minimum: usize,
    maximum: usize,
) -> Result<&'a [Value], ApplicationSourceError> {
    let values = value.as_array().ok_or_else(|| {
        ApplicationSourceError::shape(
            path,
            ApplicationSourceShapeReason::WrongType { expected: "array" },
        )
    })?;
    if values.len() < minimum {
        return Err(ApplicationSourceError::at(
            ApplicationSourceErrorKind::MissingRequiredEntry,
            path,
        ));
    }
    if values.len() > maximum {
        return Err(ApplicationSourceError::at(
            ApplicationSourceErrorKind::LimitExceeded,
            path,
        ));
    }
    Ok(values)
}

fn ensure_unique_at<'a>(
    values: impl IntoIterator<Item = &'a str>,
    path: &str,
) -> Result<(), ApplicationSourceError> {
    let mut seen = BTreeSet::new();
    if values.into_iter().any(|value| !seen.insert(value)) {
        return Err(ApplicationSourceError::at(
            ApplicationSourceErrorKind::Duplicate,
            path,
        ));
    }
    Ok(())
}

fn hex(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;

    let mut output = String::with_capacity(64);
    for byte in bytes {
        write!(output, "{byte:02x}").expect("writing to String cannot fail");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = r#"{
      "schema": "riffdb.application-source/v1",
      "application": "sample",
      "contract": {
        "source": "riffdb/contract.riff",
        "lineage": "Sample",
        "version": 1
      },
      "generation": {
        "rust": "generated/rust/client.rs",
        "typescript": "generated/typescript/client.ts",
        "mcp": "generated/mcp/tools.json"
      },
      "query_modules": [{
        "name": "sample",
        "version": 1,
        "queries": [{"name": "ItemPage", "source": "riffdb/queries/item_page.riffq"}]
      }],
      "roles": [{
        "name": "SampleApplication",
        "environment": "development",
        "tenant_scope": "global",
        "queries": ["ItemPage"],
        "commands": ["CreateItem"]
      }],
      "seed_inputs": ["riffdb/seed/01-CreateItem.jsonl"]
    }"#;

    #[test]
    fn symbolic_source_is_canonical_and_contains_no_compiler_identity() {
        let manifest = ApplicationSourceManifest::parse(SOURCE).expect("source");
        let canonical = std::str::from_utf8(manifest.canonical_bytes()).expect("canonical UTF-8");
        assert!(!canonical.contains("bundle_hash"));
        assert!(!canonical.contains("module_hash"));
        assert_eq!(
            ApplicationSourceManifest::decode_canonical(manifest.canonical_bytes()),
            Ok(manifest)
        );
    }

    #[test]
    fn domain_empty_source_retains_only_a_structural_query_module() {
        let empty = SOURCE
            .replace(
                "\"queries\": [{\"name\": \"ItemPage\", \"source\": \"riffdb/queries/item_page.riffq\"}]",
                "\"queries\": []",
            )
            .replace(
                r#""roles": [{
        "name": "SampleApplication",
        "environment": "development",
        "tenant_scope": "global",
        "queries": ["ItemPage"],
        "commands": ["CreateItem"]
      }]"#,
                r#""roles": []"#,
            )
            .replace(
                r#""seed_inputs": ["riffdb/seed/01-CreateItem.jsonl"]"#,
                r#""seed_inputs": []"#,
            );
        let source = ApplicationSourceManifest::parse(&empty).expect("domain-empty source");
        assert_eq!(source.query_modules().len(), 1);
        assert!(source.query_modules()[0].queries().is_empty());
        assert!(source.roles().is_empty());
        assert_eq!(
            ApplicationSourceManifest::decode_canonical(source.canonical_bytes()),
            Ok(source)
        );
    }

    #[test]
    fn domain_empty_compatibility_fixture_is_canonical_and_identity_stable() {
        let fixture = include_str!("../../../fixtures/application-manifests/empty-project-v5.json");
        let source = ApplicationSourceManifest::parse(fixture).expect("empty fixture");
        assert_eq!(source.canonical_bytes(), fixture.as_bytes());
        assert_eq!(
            hex(source.identity().as_bytes()),
            include_str!("../../../fixtures/application-manifests/empty-project-v5.identity")
                .trim_end()
        );
    }

    // req: DX-042, DX-043, DX-044, DX-045, DX-049
    #[test]
    fn v7_accepts_only_a_nonempty_closed_unique_sparse_surface_set() {
        let fixture = include_str!("../../../fixtures/application-manifests/go-only-v7.json");
        let source = ApplicationSourceManifest::decode_canonical(fixture.as_bytes())
            .expect("canonical Go-only V7 source");
        assert_eq!(source.schema(), APPLICATION_SOURCE_SCHEMA_V7);
        assert_eq!(source.generation().go(), Some("generated/go/client.go"));
        assert_eq!(source.generation().rust(), None);
        assert_eq!(source.generation().typescript(), None);
        assert_eq!(source.generation().python(), None);
        assert_eq!(source.generation().mcp(), None);

        for invalid in [
            fixture.replace(
                r#""generation":{"go":"generated/go/client.go"}"#,
                r#""generation":{}"#,
            ),
            fixture.replace(
                r#""generation":{"go":"generated/go/client.go"}"#,
                r#""generation":{"java":"generated/java/Client.java"}"#,
            ),
            fixture.replace(
                r#""generation":{"go":"generated/go/client.go"}"#,
                r#""generation":{"go":"generated/client","rust":"generated/client"}"#,
            ),
        ] {
            assert!(
                ApplicationSourceManifest::parse(&invalid).is_err(),
                "invalid sparse declaration must fail closed"
            );
        }
    }

    // req: DX-042, DX-044, DX-049
    #[test]
    fn v7_singleton_and_representative_multi_surface_fixtures_follow_the_registry() {
        let singleton_fixtures = [
            (
                crate::GeneratedApplicationSurface::Go,
                include_bytes!("../../../fixtures/application-manifests/go-only-v7.json")
                    .as_slice(),
            ),
            (
                crate::GeneratedApplicationSurface::Mcp,
                include_bytes!("../../../fixtures/application-manifests/mcp-only-v7.json")
                    .as_slice(),
            ),
            (
                crate::GeneratedApplicationSurface::Python,
                include_bytes!("../../../fixtures/application-manifests/python-only-v7.json")
                    .as_slice(),
            ),
            (
                crate::GeneratedApplicationSurface::Rust,
                include_bytes!("../../../fixtures/application-manifests/rust-only-v7.json")
                    .as_slice(),
            ),
            (
                crate::GeneratedApplicationSurface::TypeScript,
                include_bytes!("../../../fixtures/application-manifests/typescript-only-v7.json")
                    .as_slice(),
            ),
        ];
        assert_eq!(
            singleton_fixtures.map(|(surface, _)| surface),
            crate::GeneratedApplicationSurface::ALL
        );
        for (surface, fixture) in singleton_fixtures {
            let source = ApplicationSourceManifest::decode_canonical(fixture)
                .expect("canonical singleton fixture");
            assert_eq!(
                source.generation().declared().collect::<Vec<_>>(),
                vec![(surface, surface.default_path())]
            );
        }

        let multi = ApplicationSourceManifest::decode_canonical(include_bytes!(
            "../../../fixtures/application-manifests/go-rust-typescript-v7.json"
        ))
        .expect("canonical representative multi-surface fixture");
        assert_eq!(
            multi
                .generation()
                .declared()
                .map(|(surface, _)| surface)
                .collect::<Vec<_>>(),
            vec![
                crate::GeneratedApplicationSurface::Go,
                crate::GeneratedApplicationSurface::Rust,
                crate::GeneratedApplicationSurface::TypeScript,
            ]
        );
    }

    // req: DX-042, DX-043, DX-045, DX-048
    #[test]
    fn v7_migration_preview_requires_an_explicit_registry_selection_without_mutating_source() {
        let original = ApplicationSourceManifest::decode_canonical(include_bytes!(
            "../../../fixtures/application-manifests/empty-project-v5.json"
        ))
        .expect("canonical V5 source");
        let original_bytes = original.canonical_bytes().to_vec();

        let preview = original
            .preview_generation_v7(&[
                crate::GeneratedApplicationSurface::Go,
                crate::GeneratedApplicationSurface::Rust,
            ])
            .expect("explicit sparse migration preview");
        assert_eq!(
            preview.removed_surfaces(),
            &[
                crate::GeneratedApplicationSurface::Mcp,
                crate::GeneratedApplicationSurface::Python,
                crate::GeneratedApplicationSurface::TypeScript,
            ]
        );
        let preview = preview.source();
        assert_eq!(preview.schema(), APPLICATION_SOURCE_SCHEMA_V7);
        assert_eq!(preview.generation().go(), Some("generated/go/client.go"));
        assert_eq!(
            preview.generation().rust(),
            Some("generated/rust/client.rs")
        );
        assert_eq!(preview.generation().typescript(), None);
        assert_eq!(preview.generation().python(), None);
        assert_eq!(preview.generation().mcp(), None);
        assert_eq!(original.canonical_bytes(), original_bytes);

        for invalid in [
            Vec::new(),
            vec![
                crate::GeneratedApplicationSurface::Go,
                crate::GeneratedApplicationSurface::Go,
            ],
        ] {
            assert_eq!(
                original
                    .preview_generation_v7(&invalid)
                    .expect_err("selection must be nonempty and unique")
                    .kind(),
                ApplicationSourceErrorKind::InvalidShape
            );
        }
    }

    // req: DX-047, DX-048
    #[test]
    fn sparse_selection_changes_only_source_schema_generation_and_identity() {
        let original = ApplicationSourceManifest::decode_canonical(include_bytes!(
            "../../../fixtures/application-manifests/policy-surface-v6.json"
        ))
        .expect("canonical V6 policy source");
        let preview = original
            .preview_generation_v7(&[crate::GeneratedApplicationSurface::Go])
            .expect("Go-only preview");
        let preview = preview.source();

        assert_eq!(preview.application_name(), original.application_name());
        assert_eq!(preview.contract(), original.contract());
        assert_eq!(preview.query_modules(), original.query_modules());
        assert_eq!(preview.reactive_modules(), original.reactive_modules());
        assert_eq!(preview.roles(), original.roles());
        assert_eq!(preview.seed_inputs(), original.seed_inputs());
        assert_eq!(preview.migrations(), original.migrations());
        assert_ne!(preview.identity(), original.identity());
    }

    // req: DX-045
    #[test]
    fn future_source_identity_fails_closed_without_retiring_v1_through_v7() {
        let fixture = include_str!("../../../fixtures/application-manifests/go-only-v7.json");
        assert!(
            ApplicationSourceManifest::parse(
                &fixture.replace(APPLICATION_SOURCE_SCHEMA_V7, "riffdb.application-source/v8")
            )
            .is_err(),
            "an unregistered successor must fail closed"
        );
    }

    #[test]
    fn symbolic_source_rejects_unknown_members_and_paths() {
        let unknown_err = ApplicationSourceManifest::parse(&SOURCE.replace(
            "\"application\": \"sample\",",
            "\"application\": \"sample\", \"unknown\": true,",
        ))
        .expect_err("closed");
        assert_eq!(unknown_err.kind(), ApplicationSourceErrorKind::InvalidShape);
        assert_eq!(unknown_err.member(), Some("unknown"));
        assert!(matches!(
            unknown_err.shape_reason(),
            Some(ApplicationSourceShapeReason::UnexpectedMember { .. })
        ));
        let path_err = ApplicationSourceManifest::parse(
            &SOURCE.replace("riffdb/contract.riff", "../contract.riff"),
        )
        .expect_err("path");
        assert_eq!(path_err.kind(), ApplicationSourceErrorKind::InvalidPath);
        assert_eq!(path_err.member(), Some("contract.source"));
    }

    #[test]
    fn v2_requires_and_canonically_covers_python_target() {
        let source = SOURCE
            .replace("application-source/v1", "application-source/v2")
            .replace(
                "\"mcp\": \"generated/mcp/tools.json\"",
                "\"mcp\": \"generated/mcp/tools.json\",\n        \"python\": \"generated/python/client.py\"",
            );
        let manifest = ApplicationSourceManifest::parse(&source).expect("v2 source");
        assert_eq!(manifest.schema(), APPLICATION_SOURCE_SCHEMA_V2);
        assert_eq!(
            manifest.generation().python(),
            Some("generated/python/client.py")
        );
        assert!(
            std::str::from_utf8(manifest.canonical_bytes())
                .expect("UTF-8")
                .contains("\"python\":\"generated/python/client.py\"")
        );

        let missing = source.replace(",\n        \"python\": \"generated/python/client.py\"", "");
        assert_eq!(
            ApplicationSourceManifest::parse(&missing)
                .expect_err("required Python target")
                .kind(),
            ApplicationSourceErrorKind::InvalidShape
        );
        assert_eq!(
            ApplicationSourceManifest::parse(&SOURCE.replace(
                "\"mcp\": \"generated/mcp/tools.json\"",
                "\"mcp\": \"generated/mcp/tools.json\", \"python\": \"generated/python/client.py\""
            ))
            .expect_err("v1 remains closed")
            .kind(),
            ApplicationSourceErrorKind::InvalidShape
        );
    }

    #[test]
    fn v3_canonically_orders_bounded_direct_parent_migrations() {
        let source = SOURCE
            .replace("application-source/v1", "application-source/v3")
            .replace(
                "\"mcp\": \"generated/mcp/tools.json\"",
                "\"mcp\": \"generated/mcp/tools.json\",\n        \"python\": \"generated/python/client.py\"",
            )
            .replace(
                "\"query_modules\":",
                concat!(
                    "\"migrations\": [",
                    "{\"source\":\"riffdb/migrations/v2.riffm\",",
                    "\"parent_bundle\":\"retained/v2.bundle\"},",
                    "{\"source\":\"riffdb/migrations/v1.riffm\",",
                    "\"parent_bundle\":\"retained/v1.bundle\"}],\n      ",
                    "\"query_modules\":"
                ),
            );
        let manifest = ApplicationSourceManifest::parse(&source).expect("v3 source");
        assert_eq!(manifest.schema(), APPLICATION_SOURCE_SCHEMA_V3);
        assert_eq!(manifest.migrations().len(), 2);
        assert_eq!(
            manifest.migrations()[0].parent_bundle(),
            "retained/v1.bundle"
        );
        assert_eq!(
            manifest.migrations()[1].source(),
            "riffdb/migrations/v2.riffm"
        );
        assert_eq!(
            ApplicationSourceManifest::decode_canonical(manifest.canonical_bytes()),
            Ok(manifest)
        );

        let duplicate = source.replace("retained/v2.bundle", "retained/v1.bundle");
        assert_eq!(
            ApplicationSourceManifest::parse(&duplicate)
                .expect_err("duplicate parent")
                .kind(),
            ApplicationSourceErrorKind::Duplicate
        );
    }
}
