use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use riffdb_types::hash_generated_artifact;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

const MAX_ARTIFACT_BYTES: usize = 8 * 1024 * 1024;
const MAX_OPERATIONS: usize = 4_096;

/// Exact generated application operation class.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum OperationKind {
    /// Compiled command.
    Command,
    /// Named RiffQL query.
    Query,
    /// Generated reactive action.
    Reactive,
    /// Compiler-derived symbolic vector-state inspection.
    VectorInspection,
}

/// Closed vector-state population selected by a generated operation.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum VectorInspectionKind {
    /// Missing or source-stale embeddings.
    Staleness,
    /// Embeddings produced by a non-current model version.
    ModelVersions,
}

/// Closed generated reactive operation class.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ReactiveKind {
    /// Durable domain-event stream.
    Stream,
    /// Live named-query watch.
    Watch,
    /// Contextual agent work subscription.
    Subscription,
}

/// One exact generated operation safe for local dispatch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperationSpec {
    public_name: String,
    symbol: String,
    kind: OperationKind,
    module_hash: Option<[u8; 32]>,
    plan_hash: Option<[u8; 32]>,
    input_schema_hash: [u8; 32],
    result_schema_hash: [u8; 32],
    reactive_kind: Option<ReactiveKind>,
    reactive_action: Option<String>,
    reaction: Option<ReactionSpec>,
    vector_target: Option<VectorInspectionSpec>,
    idempotency_input: Option<String>,
}

/// Compiler-sealed symbolic vector inspection target.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VectorInspectionSpec {
    entity: String,
    field: String,
    kind: VectorInspectionKind,
}

impl VectorInspectionSpec {
    /// Symbolic contract entity.
    #[must_use]
    pub fn entity(&self) -> &str {
        &self.entity
    }
    /// Symbolic vector field.
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }
    /// Closed inspection population.
    #[must_use]
    pub const fn kind(&self) -> VectorInspectionKind {
        self.kind
    }
}

/// Exact generated contextual reaction target.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReactionSpec {
    name: String,
    command_name: String,
    command_id: u32,
}

impl ReactionSpec {
    /// Declared subscription-local reaction symbol.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Exact target command symbol.
    #[must_use]
    pub fn command_name(&self) -> &str {
        &self.command_name
    }
    /// Stable compiler-owned target command identity.
    #[must_use]
    pub const fn command_id(&self) -> u32 {
        self.command_id
    }
}

impl OperationSpec {
    /// Generated local operation name.
    #[must_use]
    pub fn public_name(&self) -> &str {
        &self.public_name
    }
    /// Contract/query symbol, or exact generated reactive action identity.
    #[must_use]
    pub fn symbol(&self) -> &str {
        &self.symbol
    }
    /// Compiler-declared idempotency input of a mutating command. The host
    /// resolves an uncertain submission by this input's value; a command
    /// without one stores no outcome to look up.
    #[must_use]
    pub fn idempotency_input(&self) -> Option<&str> {
        self.idempotency_input.as_deref()
    }
    /// Closed operation class.
    #[must_use]
    pub const fn kind(&self) -> OperationKind {
        self.kind
    }
    /// Exact immutable module hash when applicable.
    #[must_use]
    pub const fn module_hash(&self) -> Option<[u8; 32]> {
        self.module_hash
    }
    /// Exact compiler plan hash when applicable.
    #[must_use]
    pub const fn plan_hash(&self) -> Option<[u8; 32]> {
        self.plan_hash
    }
    /// Canonical compiler plan hash when applicable.
    #[must_use]
    pub fn plan_hash_hex(&self) -> Option<String> {
        self.plan_hash.as_ref().map(hex)
    }
    /// Canonical generated input-schema hash.
    #[must_use]
    pub fn input_schema_hash(&self) -> String {
        hex(&self.input_schema_hash)
    }
    /// Canonical generated result-schema hash.
    #[must_use]
    pub fn result_schema_hash(&self) -> String {
        hex(&self.result_schema_hash)
    }
    /// Closed reactive operation class when this is reactive.
    #[must_use]
    pub const fn reactive_kind(&self) -> Option<ReactiveKind> {
        self.reactive_kind
    }
    /// Exact generated reactive action when this is reactive.
    #[must_use]
    pub fn reactive_action(&self) -> Option<&str> {
        self.reactive_action.as_deref()
    }
    /// Exact contextual reaction target when this is a reaction action.
    #[must_use]
    pub const fn reaction(&self) -> Option<&ReactionSpec> {
        self.reaction.as_ref()
    }
    /// Whether dispatch can submit a compiled command with durable effects.
    pub(crate) const fn submits_command(&self) -> bool {
        matches!(self.kind, OperationKind::Command) || self.reaction.is_some()
    }
    /// Compiler-sealed vector target when this is an inspection operation.
    #[must_use]
    pub const fn vector_target(&self) -> Option<&VectorInspectionSpec> {
        self.vector_target.as_ref()
    }
}

/// Exact application-only dispatch catalog.
#[derive(Clone, Debug)]
pub struct ApplicationCatalog {
    application_manifest_hash: [u8; 32],
    catalog_hash: [u8; 32],
    database: String,
    role: String,
    role_definition_hash: [u8; 32],
    contract_lineage: String,
    contract_version: u64,
    contract_bundle_hash: [u8; 32],
    contract_lineage_ancestry: Vec<(u64, [u8; 32])>,
    operations: BTreeMap<String, OperationSpec>,
}

impl ApplicationCatalog {
    /// Loads and cross-checks one exact lock, manifest, and generated catalog.
    pub fn from_exact_artifacts(
        lock: &[u8],
        manifest: &[u8],
        tools: &[u8],
        database: &str,
        role: &str,
    ) -> Result<Self, CatalogError> {
        if lock.is_empty()
            || manifest.is_empty()
            || tools.is_empty()
            || lock.len() > MAX_ARTIFACT_BYTES
            || manifest.len() > MAX_ARTIFACT_BYTES
            || tools.len() > MAX_ARTIFACT_BYTES
            || database.is_empty()
            || database.len() > 64
            || role.is_empty()
            || role.len() > 256
        {
            return Err(CatalogError::InvalidArtifact);
        }
        let manifest_file_hash = *hash_generated_artifact(manifest).as_bytes();
        let tools_file_hash = *hash_generated_artifact(tools).as_bytes();
        let lock: ExactLock =
            serde_json::from_slice(lock).map_err(|_| CatalogError::InvalidArtifact)?;
        let manifest: ExactManifest =
            serde_json::from_slice(manifest).map_err(|_| CatalogError::InvalidArtifact)?;
        let tools_value: Value =
            serde_json::from_slice(tools).map_err(|_| CatalogError::InvalidArtifact)?;
        // Decided on the declared identity alone: a V6 catalog does not have
        // the shape this reader parses.
        if tools_value.get("schema").and_then(Value::as_str) == Some(GENERATED_OPERATIONS_V6) {
            return Err(CatalogError::RegenerationRequired);
        }
        let tools: GeneratedCatalog = serde_json::from_value(tools_value.clone())
            .map_err(|_| CatalogError::InvalidArtifact)?;
        let has_pagination = tools
            .tools
            .iter()
            .map(generated_query_is_paginated)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .any(|value| value);
        if tools
            .sdk_tools
            .iter()
            .map(generated_query_is_paginated)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .any(|value| value)
        {
            return Err(CatalogError::IdentityMismatch);
        }
        let declared_catalog = lock.artifacts.iter().any(|artifact| {
            artifact.kind == "mcp"
                && parse_hash(&artifact.content_hash).ok() == Some(tools_file_hash)
        });
        let compiler_runtime_catalog = matches!(
            lock.schema.as_str(),
            "riffdb.application-lock/v8" | "riffdb.application-lock/v9"
        ) && manifest.schema == "riffdb.application-manifest/v5"
            && manifest.generation.mcp.is_none();
        if (!declared_catalog && !compiler_runtime_catalog)
            || !lock.artifacts.iter().any(|artifact| {
                artifact.kind == "manifest"
                    && parse_hash(&artifact.content_hash).ok() == Some(manifest_file_hash)
            })
        {
            return Err(CatalogError::IdentityMismatch);
        }
        if !matches!(
            lock.schema.as_str(),
            "riffdb.application-lock/v3"
                | "riffdb.application-lock/v5"
                | "riffdb.application-lock/v6"
                | "riffdb.application-lock/v7"
                | "riffdb.application-lock/v8"
                | "riffdb.application-lock/v9"
        ) || !matches!(
            manifest.schema.as_str(),
            "riffdb.application-manifest/v1"
                | "riffdb.application-manifest/v2"
                | "riffdb.application-manifest/v3"
                | "riffdb.application-manifest/v4"
                | "riffdb.application-manifest/v5"
        ) || !matches!(
            tools.schema.as_str(),
            "riffdb-generated-application-operations/v2"
                | "riffdb-generated-application-operations/v3"
                | "riffdb-generated-application-operations/v4"
                | "riffdb-generated-application-operations/v5"
                | GENERATED_OPERATIONS_V7
        ) || (tools.schema == "riffdb-generated-application-operations/v2"
            && (!tools.sdk_tools.is_empty() || !tools.vector_tools.is_empty() || has_pagination))
            || (tools.schema == "riffdb-generated-application-operations/v3"
                && (tools.sdk_tools.is_empty() || !tools.vector_tools.is_empty() || has_pagination))
            || (tools.schema == "riffdb-generated-application-operations/v4"
                && (tools.vector_tools.is_empty() || has_pagination))
            || (tools.schema == "riffdb-generated-application-operations/v5" && !has_pagination)
            || generated_catalog_predecessor_mismatch(&tools, has_pagination)
            || lock.exact_manifest_hash != tools.application_manifest_hash
            || manifest.contract.lineage != lock.contract.lineage
            || manifest.contract.version != lock.contract.version
            || manifest.contract.bundle_hash != lock.contract.bundle_hash
        {
            return Err(CatalogError::IdentityMismatch);
        }
        let selected_role = lock
            .roles
            .iter()
            .find(|candidate| candidate.definition.name == role)
            .ok_or(CatalogError::IdentityMismatch)?;
        if !manifest
            .roles
            .iter()
            .any(|candidate| candidate.name == role)
        {
            return Err(CatalogError::IdentityMismatch);
        }
        let role_definition_hash = parse_hash(&selected_role.definition_hash)?;
        let manifest_hash = parse_hash(&lock.exact_manifest_hash)?;
        let bundle_hash = parse_hash(&lock.contract.bundle_hash)?;
        let mut commands = BTreeMap::new();
        for command in &selected_role.definition.commands {
            let plan = parse_hash(&command.plan_hash)?;
            if commands.insert(plan, command.name.clone()).is_some() {
                return Err(CatalogError::IdentityMismatch);
            }
        }
        let mut available_queries = BTreeMap::new();
        for module in &lock.modules {
            let module_hash = parse_hash(&module.module_hash)?;
            for query in &module.queries {
                if available_queries
                    .insert(
                        (module_hash, query.name.clone()),
                        parse_hash(&query.plan_hash)?,
                    )
                    .is_some()
                {
                    return Err(CatalogError::IdentityMismatch);
                }
            }
        }
        let mut queries = BTreeMap::new();
        for query in &selected_role.definition.queries {
            let identity = (parse_hash(&query.module_hash)?, query.name.clone());
            let plan_hash = parse_hash(&query.plan_hash)?;
            if available_queries.get(&identity) != Some(&plan_hash)
                || queries.insert(identity, plan_hash).is_some()
            {
                return Err(CatalogError::IdentityMismatch);
            }
        }
        let mut allowed_reactive = BTreeSet::new();
        for operation in &selected_role.definition.event_streams {
            allowed_reactive.insert((
                parse_hash(&operation.module_hash)?,
                operation.name.clone(),
                ReactiveKind::Stream,
            ));
        }
        for operation in &selected_role.definition.watch_queries {
            allowed_reactive.insert((
                parse_hash(&operation.module_hash)?,
                operation.name.clone(),
                ReactiveKind::Watch,
            ));
        }
        for operation in &selected_role.definition.agent_subscriptions {
            allowed_reactive.insert((
                parse_hash(&operation.module_hash)?,
                operation.name.clone(),
                ReactiveKind::Subscription,
            ));
        }
        let mut operations = BTreeMap::new();
        let mut found_commands = BTreeSet::new();
        for command in tools.commands {
            if parse_hash(&command.contract_bundle_hash)? != bundle_hash {
                return Err(CatalogError::IdentityMismatch);
            }
            let plan_hash = parse_hash(&command.plan_hash)?;
            let Some(symbol) = commands.get(&plan_hash).cloned() else {
                continue;
            };
            if symbol != command.operation_name {
                return Err(CatalogError::IdentityMismatch);
            }
            // A stated binding names one of the command's own inputs, and
            // that input is a direct string or UUID, both carried as a JSON
            // string: the only idempotency inputs the server binds.
            if command.idempotency_input.as_deref().is_some_and(|input| {
                input.is_empty()
                    || input.len() > 256
                    || command
                        .input_schema
                        .get("properties")
                        .and_then(|properties| properties.get(input))
                        .and_then(|property| property.get("type"))
                        .and_then(Value::as_str)
                        != Some("string")
            }) {
                return Err(CatalogError::InvalidArtifact);
            }
            found_commands.insert(plan_hash);
            insert_operation(
                &mut operations,
                OperationArtifact {
                    public_name: command.name,
                    symbol: command.operation_name,
                    kind: OperationKind::Command,
                    module_hash: None,
                    plan_hash: Some(plan_hash),
                    input_schema: command.input_schema,
                    result_schema: command.result_schema,
                    reactive_kind: None,
                    reactive_action: None,
                    reaction: None,
                    vector_target: None,
                    idempotency_input: command.idempotency_input,
                },
            )?;
        }
        let mut found_queries = BTreeSet::new();
        let mut catalog_queries = BTreeSet::new();
        for query in tools.tools.into_iter().chain(tools.sdk_tools) {
            let module_hash = parse_hash(&query.module_hash)?;
            let query_identity = (module_hash, query.operation_name.clone());
            if !catalog_queries.insert(query_identity.clone()) {
                return Err(CatalogError::DuplicateOperation);
            }
            let Some(plan_hash) = queries.get(&query_identity).copied() else {
                continue;
            };
            found_queries.insert(query_identity);
            insert_operation(
                &mut operations,
                OperationArtifact {
                    public_name: query.name,
                    symbol: query.operation_name,
                    kind: OperationKind::Query,
                    module_hash: Some(module_hash),
                    plan_hash: Some(plan_hash),
                    input_schema: query.input_schema,
                    result_schema: query.result_schema,
                    reactive_kind: None,
                    reactive_action: None,
                    reaction: None,
                    vector_target: None,
                    idempotency_input: None,
                },
            )?;
        }
        let mut found_reactive = BTreeSet::new();
        for reactive in tools.reactive_tools {
            let module_hash = parse_hash(&reactive.reactive_module_hash)?;
            if !manifest
                .reactive_modules
                .iter()
                .any(|module| module.module_hash == reactive.reactive_module_hash)
            {
                return Err(CatalogError::IdentityMismatch);
            }
            let reactive_kind = match reactive.operation_kind.as_str() {
                "stream" => ReactiveKind::Stream,
                "watch" => ReactiveKind::Watch,
                "subscription" => ReactiveKind::Subscription,
                _ => return Err(CatalogError::InvalidArtifact),
            };
            let reactive_identity = (module_hash, reactive.operation_name.clone(), reactive_kind);
            if !allowed_reactive.contains(&reactive_identity) {
                continue;
            }
            found_reactive.insert(reactive_identity);
            insert_operation(
                &mut operations,
                OperationArtifact {
                    public_name: reactive.name,
                    symbol: reactive.operation_name,
                    kind: OperationKind::Reactive,
                    module_hash: Some(module_hash),
                    plan_hash: None,
                    input_schema: reactive.input_schema,
                    result_schema: reactive.result_schema,
                    reactive_kind: Some(reactive_kind),
                    reactive_action: Some(reactive.action),
                    reaction: match (
                        reactive.reaction_name,
                        reactive.reaction_command_name,
                        reactive.reaction_command_id,
                    ) {
                        (Some(name), Some(command_name), Some(command_id)) if command_id != 0 => {
                            Some(ReactionSpec {
                                name,
                                command_name,
                                command_id,
                            })
                        }
                        (None, None, None) => None,
                        _ => return Err(CatalogError::InvalidArtifact),
                    },
                    vector_target: None,
                    idempotency_input: None,
                },
            )?;
        }
        let mut found_vector_targets = BTreeSet::new();
        for vector in tools.vector_tools {
            if parse_hash(&vector.contract_bundle_hash)? != bundle_hash
                || vector.source_queries.is_empty()
                || vector.source_queries.len() > MAX_OPERATIONS
                || vector.entity.is_empty()
                || vector.entity.len() > 256
                || vector.field.is_empty()
                || vector.field.len() > 256
            {
                return Err(CatalogError::InvalidArtifact);
            }
            let module_hash = parse_hash(&vector.module_hash)?;
            let mut source_queries = BTreeSet::new();
            for query in vector.source_queries {
                let identity = (module_hash, query);
                if !available_queries.contains_key(&identity)
                    || !source_queries.insert(identity.clone())
                {
                    return Err(CatalogError::IdentityMismatch);
                }
            }
            if !source_queries
                .iter()
                .any(|identity| queries.contains_key(identity))
            {
                continue;
            }
            let kind = match vector.inspection_kind.as_str() {
                "staleness" => VectorInspectionKind::Staleness,
                "model_versions" => VectorInspectionKind::ModelVersions,
                _ => return Err(CatalogError::InvalidArtifact),
            };
            if !found_vector_targets.insert((vector.entity.clone(), vector.field.clone(), kind)) {
                return Err(CatalogError::DuplicateOperation);
            }
            insert_operation(
                &mut operations,
                OperationArtifact {
                    public_name: vector.name,
                    symbol: format!("{}.{}", vector.entity, vector.field),
                    kind: OperationKind::VectorInspection,
                    module_hash: Some(module_hash),
                    plan_hash: None,
                    input_schema: vector.input_schema,
                    result_schema: vector.result_schema,
                    reactive_kind: None,
                    reactive_action: None,
                    reaction: None,
                    vector_target: Some(VectorInspectionSpec {
                        entity: vector.entity,
                        field: vector.field,
                        kind,
                    }),
                    idempotency_input: None,
                },
            )?;
        }
        if found_commands.len() != commands.len()
            || found_queries.len() != queries.len()
            || found_reactive.len() != allowed_reactive.len()
            || operations.is_empty()
            || operations.len() > MAX_OPERATIONS
        {
            return Err(CatalogError::InvalidArtifact);
        }
        if (lock.schema == "riffdb.application-lock/v9"
            && lock.contract_lineage_ancestry.is_empty())
            || (lock.schema != "riffdb.application-lock/v9"
                && !lock.contract_lineage_ancestry.is_empty())
            || lock.contract_lineage_ancestry.len() > 64
        {
            return Err(CatalogError::InvalidArtifact);
        }
        let mut contract_lineage_ancestry =
            Vec::with_capacity(lock.contract_lineage_ancestry.len());
        let mut previous_ancestor_version = 0_u64;
        for ancestor in &lock.contract_lineage_ancestry {
            if ancestor.version == 0
                || ancestor.version <= previous_ancestor_version
                || ancestor.version >= lock.contract.version
            {
                return Err(CatalogError::IdentityMismatch);
            }
            contract_lineage_ancestry.push((ancestor.version, parse_hash(&ancestor.bundle_hash)?));
            previous_ancestor_version = ancestor.version;
        }
        let catalog_hash = tools_file_hash;
        Ok(Self {
            application_manifest_hash: manifest_hash,
            catalog_hash,
            database: database.to_owned(),
            role: role.to_owned(),
            role_definition_hash,
            contract_lineage: lock.contract.lineage,
            contract_version: lock.contract.version,
            contract_bundle_hash: bundle_hash,
            contract_lineage_ancestry,
            operations,
        })
    }

    /// Finds only a generated exact application operation.
    #[must_use]
    pub fn operation(&self, name: &str) -> Option<&OperationSpec> {
        if let Some(spec) = self.operations.get(name) {
            return Some(spec);
        }
        let mut by_symbol = self.operations.values().filter(|spec| match spec.kind() {
            OperationKind::Command | OperationKind::Query => spec.symbol() == name,
            OperationKind::VectorInspection => spec.vector_target().is_some_and(|target| {
                let kind = match target.kind() {
                    VectorInspectionKind::Staleness => "staleness",
                    VectorInspectionKind::ModelVersions => "model_versions",
                };
                name == format!("{}.{}:{kind}", target.entity(), target.field())
            }),
            OperationKind::Reactive => false,
        });
        let matched = by_symbol.next()?;
        by_symbol.next().is_none().then_some(matched)
    }
    /// Exact application manifest identity.
    #[must_use]
    pub fn application_manifest_hash(&self) -> String {
        hex(&self.application_manifest_hash)
    }
    /// Exact canonical generated catalog identity.
    #[must_use]
    pub fn catalog_hash(&self) -> String {
        hex(&self.catalog_hash)
    }
    /// Host-selected database alias.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }
    /// Exact symbolic application role selected for this host.
    #[must_use]
    pub fn role(&self) -> &str {
        &self.role
    }
    /// Exact selected role-definition identity.
    #[must_use]
    pub fn role_definition_hash(&self) -> String {
        hex(&self.role_definition_hash)
    }
    /// Exact contract lineage.
    #[must_use]
    pub fn contract_lineage(&self) -> &str {
        &self.contract_lineage
    }
    /// Exact contract version.
    #[must_use]
    pub const fn contract_version(&self) -> u64 {
        self.contract_version
    }
    /// Exact bundle hash.
    #[must_use]
    pub const fn contract_bundle_hash(&self) -> [u8; 32] {
        self.contract_bundle_hash
    }
    /// Exact bundle hash in canonical lowercase hexadecimal form.
    #[must_use]
    pub fn contract_bundle_hash_hex(&self) -> String {
        hex(&self.contract_bundle_hash)
    }
    /// Verified ancestor contract bundles pinned in lock V9.
    #[must_use]
    pub fn contract_lineage_ancestry(&self) -> &[(u64, [u8; 32])] {
        &self.contract_lineage_ancestry
    }
}

fn generated_query_is_paginated(tool: &GeneratedTool) -> Result<bool, CatalogError> {
    let input_profile = tool.input_schema.get("x-riffdb-continuationParameter");
    let result_profile = tool.result_schema.get("x-riffdb-resultProfile");
    match (input_profile, result_profile) {
        (None, None) => Ok(false),
        (Some(Value::String(parameter)), Some(Value::String(profile)))
            if !parameter.is_empty() && profile == "paginated-envelope-v1" =>
        {
            Ok(true)
        }
        _ => Err(CatalogError::InvalidArtifact),
    }
}

/// Safe closed catalog loading failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogError {
    /// The operation catalog predates the declared idempotency input. Its
    /// application must be regenerated with the current CLI.
    RegenerationRequired,
    /// Artifact shape, size, encoding, or hash text is invalid.
    InvalidArtifact,
    /// Exact lock, manifest, role, module, or operation identities disagree.
    IdentityMismatch,
    /// Two generated operations claim one local name.
    DuplicateOperation,
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::RegenerationRequired => {
                "driver operation catalog was generated by an earlier RiffDB release; regenerate the application with `riffdb application lock --write`"
            }
            Self::InvalidArtifact => "driver application artifact is invalid",
            Self::IdentityMismatch => "driver application identities do not match",
            Self::DuplicateOperation => "driver operation catalog contains a duplicate",
        })
    }
}
impl std::error::Error for CatalogError {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LockLineageAncestor {
    version: u64,
    bundle_hash: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExactLock {
    schema: String,
    exact_manifest_hash: String,
    contract: LockContract,
    #[serde(default)]
    contract_lineage_ancestry: Vec<LockLineageAncestor>,
    modules: Vec<LockModule>,
    roles: Vec<LockRole>,
    artifacts: Vec<LockArtifact>,
    #[serde(default, rename = "migrations")]
    _migrations: Value,
    #[serde(default, rename = "reactive_modules")]
    _reactive_modules: Value,
    #[serde(default, rename = "compiler_formats")]
    _compiler_formats: Value,
    #[serde(default, rename = "source_hash")]
    _source_hash: String,
}
#[derive(Deserialize)]
struct LockArtifact {
    kind: String,
    content_hash: String,
}
#[derive(Deserialize)]
struct LockContract {
    lineage: String,
    version: u64,
    bundle_hash: String,
}
#[derive(Deserialize)]
struct LockModule {
    #[serde(rename = "name")]
    _name: String,
    module_hash: String,
    queries: Vec<LockQuery>,
}
#[derive(Deserialize)]
struct LockQuery {
    name: String,
    plan_hash: String,
}
#[derive(Deserialize)]
struct LockRole {
    definition_hash: String,
    definition: LockRoleDefinition,
}
#[derive(Deserialize)]
struct LockRoleDefinition {
    name: String,
    #[serde(default)]
    commands: Vec<LockCommand>,
    #[serde(default)]
    queries: Vec<LockRoleQuery>,
    #[serde(default)]
    event_streams: Vec<LockReactiveOperation>,
    #[serde(default)]
    watch_queries: Vec<LockReactiveOperation>,
    #[serde(default)]
    agent_subscriptions: Vec<LockReactiveOperation>,
}
#[derive(Deserialize)]
struct LockCommand {
    name: String,
    plan_hash: String,
}
#[derive(Deserialize)]
struct LockRoleQuery {
    name: String,
    module_hash: String,
    plan_hash: String,
}
#[derive(Deserialize)]
struct LockReactiveOperation {
    name: String,
    module_hash: String,
    #[serde(rename = "operation_hash")]
    _operation_hash: String,
}
#[derive(Deserialize)]
struct ExactManifest {
    schema: String,
    contract: ManifestContract,
    #[serde(default)]
    generation: ManifestGeneration,
    roles: Vec<ManifestRole>,
    #[serde(default)]
    reactive_modules: Vec<ManifestReactiveModule>,
}
#[derive(Default, Deserialize)]
struct ManifestGeneration {
    #[serde(default)]
    mcp: Option<String>,
}
#[derive(Deserialize)]
struct ManifestRole {
    name: String,
}
#[derive(Deserialize)]
struct ManifestContract {
    lineage: String,
    version: u64,
    bundle_hash: String,
}
#[derive(Deserialize)]
struct ManifestReactiveModule {
    module_hash: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GeneratedCatalog {
    schema: String,
    application_manifest_hash: String,
    #[serde(default)]
    predecessor_schema: Option<String>,
    tools: Vec<GeneratedTool>,
    #[serde(default)]
    sdk_tools: Vec<GeneratedTool>,
    commands: Vec<GeneratedCommand>,
    reactive_tools: Vec<GeneratedReactiveTool>,
    #[serde(default)]
    vector_tools: Vec<GeneratedVectorTool>,
}

/// Command-bearing catalog without declared idempotency inputs; refused.
const GENERATED_OPERATIONS_V6: &str = "riffdb-generated-application-operations/v6";
/// Command-bearing catalog that declares each command's idempotency input.
const GENERATED_OPERATIONS_V7: &str = "riffdb-generated-application-operations/v7";

fn generated_catalog_predecessor_mismatch(tools: &GeneratedCatalog, has_pagination: bool) -> bool {
    let predecessor = if has_pagination {
        "riffdb-generated-application-operations/v5"
    } else if !tools.vector_tools.is_empty() {
        "riffdb-generated-application-operations/v4"
    } else if !tools.sdk_tools.is_empty() {
        "riffdb-generated-application-operations/v3"
    } else {
        "riffdb-generated-application-operations/v2"
    };
    if tools.schema == GENERATED_OPERATIONS_V7 {
        tools.commands.is_empty() || tools.predecessor_schema.as_deref() != Some(predecessor)
    } else {
        tools.predecessor_schema.is_some()
    }
}
#[derive(Deserialize)]
struct GeneratedTool {
    name: String,
    operation_name: String,
    module_hash: String,
    input_schema: Value,
    result_schema: Value,
}
#[derive(Deserialize)]
struct GeneratedCommand {
    name: String,
    operation_name: String,
    contract_bundle_hash: String,
    plan_hash: String,
    input_schema: Value,
    result_schema: Value,
    /// Declared idempotency input; the key is required and `null` for a
    /// command that stores no outcome.
    #[serde(deserialize_with = "required_nullable")]
    idempotency_input: Option<String>,
}

/// Deserializes a nullable field whose key must be present.
fn required_nullable<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(deserializer)
}
#[derive(Deserialize)]
struct GeneratedReactiveTool {
    name: String,
    operation_name: String,
    action: String,
    operation_kind: String,
    reaction_name: Option<String>,
    reaction_command_name: Option<String>,
    reaction_command_id: Option<u32>,
    reactive_module_hash: String,
    input_schema: Value,
    result_schema: Value,
}

#[derive(Deserialize)]
struct GeneratedVectorTool {
    name: String,
    entity: String,
    field: String,
    inspection_kind: String,
    source_queries: Vec<String>,
    module_hash: String,
    contract_bundle_hash: String,
    input_schema: Value,
    result_schema: Value,
}

struct OperationArtifact {
    public_name: String,
    symbol: String,
    kind: OperationKind,
    module_hash: Option<[u8; 32]>,
    plan_hash: Option<[u8; 32]>,
    input_schema: Value,
    result_schema: Value,
    reactive_kind: Option<ReactiveKind>,
    reactive_action: Option<String>,
    reaction: Option<ReactionSpec>,
    vector_target: Option<VectorInspectionSpec>,
    idempotency_input: Option<String>,
}

fn insert_operation(
    operations: &mut BTreeMap<String, OperationSpec>,
    operation: OperationArtifact,
) -> Result<(), CatalogError> {
    let OperationArtifact {
        public_name,
        symbol,
        kind,
        module_hash,
        plan_hash,
        input_schema,
        result_schema,
        reactive_kind,
        reactive_action,
        reaction,
        vector_target,
        idempotency_input,
    } = operation;
    if public_name.is_empty()
        || public_name.len() > 256
        || symbol.is_empty()
        || symbol.len() > 256
        || !public_name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(CatalogError::InvalidArtifact);
    }
    let spec = OperationSpec {
        public_name: public_name.clone(),
        symbol,
        kind,
        module_hash,
        plan_hash,
        input_schema_hash: canonical_hash(&input_schema)?,
        result_schema_hash: canonical_hash(&result_schema)?,
        reactive_kind,
        reactive_action,
        reaction,
        vector_target,
        idempotency_input,
    };
    if operations.insert(public_name, spec).is_some() {
        return Err(CatalogError::DuplicateOperation);
    }
    Ok(())
}

fn canonical_hash(value: &Value) -> Result<[u8; 32], CatalogError> {
    let bytes = serde_json::to_vec(value).map_err(|_| CatalogError::InvalidArtifact)?;
    Ok(Sha256::digest(bytes).into())
}
fn parse_hash(value: &str) -> Result<[u8; 32], CatalogError> {
    if value.len() != 64 {
        return Err(CatalogError::InvalidArtifact);
    }
    let mut out = [0; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        out[index] = (hex_nibble(pair[0])? << 4) | hex_nibble(pair[1])?;
    }
    Ok(out)
}
fn hex_nibble(value: u8) -> Result<u8, CatalogError> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(CatalogError::InvalidArtifact),
    }
}
fn hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut value = String::with_capacity(64);
    for byte in bytes {
        value.push(char::from(HEX[usize::from(byte >> 4)]));
        value.push(char::from(HEX[usize::from(byte & 0xf)]));
    }
    value
}
