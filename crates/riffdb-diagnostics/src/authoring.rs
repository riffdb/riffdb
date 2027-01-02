//! Closed, bounded, value-free diagnostics for local application authoring.

use std::collections::BTreeSet;
use std::fmt::{self, Write as _};

use riffdb_contract_compiler::CompilationError;
use riffdb_query_module::{
    ApplicationLockErrorKind, ApplicationRoleErrorKind, ApplicationSourceError,
    ApplicationSourceErrorKind, ApplicationSourceShapeReason, ManifestErrorKind,
    QueryCompilationDiagnostics, QueryModuleError, QueryModuleErrorKind,
};
use serde_json::{Value, json};

/// Version of the machine-readable authoring diagnostic shape.
pub const AUTHORING_DIAGNOSTIC_VERSION_V1: u32 = 1;
/// Opt-in richer authoring diagnostics with snapshot locations and safe token details.
pub const AUTHORING_DIAGNOSTIC_VERSION_V2: u32 = 2;
/// Maximum diagnostics returned by one authoring operation.
pub const MAX_AUTHORING_DIAGNOSTICS: usize = 32;
/// Maximum bytes in either complete human or JSON rendering.
pub const MAX_AUTHORING_DIAGNOSTIC_BYTES: usize = 65_536;
const MAX_SOURCE_PATH_BYTES: usize = 512;
const MAX_SYMBOL_PATH_COMPONENTS: usize = 16;
const MAX_SYMBOL_COMPONENT_BYTES: usize = 256;
const MAX_SUMMARY_BYTES: usize = 1_024;

/// Closed authoring pipeline stage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthoringStage {
    /// Symbolic application-source parsing or validation.
    ApplicationSource,
    /// Contract parser.
    ContractSyntax,
    /// Contract semantic compiler.
    ContractSemantic,
    /// RiffQL parser.
    QuerySyntax,
    /// RiffQL resolver/type checker/planner.
    QueryPlan,
    /// Exact V1 application manifest.
    Manifest,
    /// Symbolic role compilation.
    Role,
    /// Exact compiler-owned application lock.
    Lock,
    /// Generated binding or schema rendering.
    Generation,
    /// Local filesystem boundary.
    Filesystem,
    /// Repository scaffold boundary.
    Scaffold,
}

impl AuthoringStage {
    /// Stable machine spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ApplicationSource => "application_source",
            Self::ContractSyntax => "contract_syntax",
            Self::ContractSemantic => "contract_semantic",
            Self::QuerySyntax => "query_syntax",
            Self::QueryPlan => "query_plan",
            Self::Manifest => "manifest",
            Self::Role => "role",
            Self::Lock => "lock",
            Self::Generation => "generation",
            Self::Filesystem => "filesystem",
            Self::Scaffold => "scaffold",
        }
    }
}

/// One registry-owned stable diagnostic code.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthoringDiagnosticCode(&'static str);

impl AuthoringDiagnosticCode {
    /// Stable public code.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// Closed semantic cause classification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthoringCause {
    /// Source shape or syntax is invalid.
    InvalidSyntax,
    /// A symbolic name cannot be resolved.
    UnknownSymbol,
    /// Static types disagree.
    TypeMismatch,
    /// The operation cannot prove one local route.
    NonLocal,
    /// A relationship change cannot be tied to one dominating exact target read.
    MissingRelationshipProof,
    /// A required bounded access path is absent.
    MissingIndex,
    /// Cardinality or total work cannot be bounded.
    Unbounded,
    /// An exact compiled identity is stale or substituted.
    IdentityDrift,
    /// Symbolic role authority cannot be derived safely.
    UnsafeRole,
    /// A hard input, output, or collection bound is exceeded.
    LimitExceeded,
    /// A path is unsafe or not an expected regular workspace file.
    UnsafePath,
    /// Local I/O failed under a closed filesystem class.
    FilesystemFailure,
    /// Generated output cannot be reproduced safely.
    GenerationFailure,
    /// Compiler-owned checked state is inconsistent.
    InternalInvariant,
}

impl AuthoringCause {
    /// Stable machine spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidSyntax => "invalid_syntax",
            Self::UnknownSymbol => "unknown_symbol",
            Self::TypeMismatch => "type_mismatch",
            Self::NonLocal => "non_local",
            Self::MissingRelationshipProof => "missing_relationship_proof",
            Self::MissingIndex => "missing_index",
            Self::Unbounded => "unbounded",
            Self::IdentityDrift => "identity_drift",
            Self::UnsafeRole => "unsafe_role",
            Self::LimitExceeded => "limit_exceeded",
            Self::UnsafePath => "unsafe_path",
            Self::FilesystemFailure => "filesystem_failure",
            Self::GenerationFailure => "generation_failure",
            Self::InternalInvariant => "internal_invariant",
        }
    }
}

/// Closed corrective action. No caller prose enters this registry.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum AuthoringFix {
    /// Correct syntax using the public language reference.
    UseLanguageReference,
    /// Correct or declare the named symbol.
    CorrectSymbol,
    /// Make the declared and required types agree.
    CorrectType,
    /// Supply the complete partition route.
    SupplyPartitionRoute,
    /// Read the exact relationship target and reuse its key input expressions.
    ProveRelationshipTarget,
    /// Add the compiler-suggested bounded index.
    AddIndex,
    /// Add an explicit positive bound.
    AddBound,
    /// Run the explicit lock update after review.
    WriteLock,
    /// Restore outputs with exact locked generation.
    GenerateLocked,
    /// Narrow or correct the symbolic role.
    NarrowRole,
    /// Use a regular workspace-relative path.
    CorrectPath,
    /// Reduce input to the documented bound.
    ReduceInput,
    /// A closed member requires at least one entry that the source omits.
    SupplyRequiredEntry,
    /// Retry after correcting local permissions or availability.
    CorrectFilesystem,
    /// Contact the operator with the local incident context.
    ContactOperator,
}

impl AuthoringFix {
    /// Stable machine spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UseLanguageReference => "use_language_reference",
            Self::CorrectSymbol => "correct_symbol",
            Self::CorrectType => "correct_type",
            Self::SupplyPartitionRoute => "supply_partition_route",
            Self::ProveRelationshipTarget => "prove_relationship_target",
            Self::AddIndex => "add_index",
            Self::AddBound => "add_bound",
            Self::WriteLock => "write_lock",
            Self::GenerateLocked => "generate_locked",
            Self::NarrowRole => "narrow_role",
            Self::CorrectPath => "correct_path",
            Self::ReduceInput => "reduce_input",
            Self::SupplyRequiredEntry => "supply_required_entry",
            Self::CorrectFilesystem => "correct_filesystem",
            Self::ContactOperator => "contact_operator",
        }
    }
}

/// Closed statement about local file effects.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileChangeDisposition {
    /// The operation is read-only and changed no file.
    NoFilesChanged,
    /// Staged files were discarded before publication.
    StagedFilesDiscarded,
    /// The previous accepted generation remains the only usable generation.
    PreviousGenerationRetained,
    /// Generated files may be partial but the exact lock was not published.
    LockNotPublished,
}

impl FileChangeDisposition {
    /// Stable machine spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoFilesChanged => "no_files_changed",
            Self::StagedFilesDiscarded => "staged_files_discarded",
            Self::PreviousGenerationRetained => "previous_generation_retained",
            Self::LockNotPublished => "lock_not_published",
        }
    }
}

/// Closed retry classification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthoringRetry {
    /// Correct symbolic source, then re-run the same operation.
    CorrectSource,
    /// Explicitly review and write a replacement lock.
    ReviewAndWriteLock,
    /// Retry unchanged inputs after local I/O availability is restored.
    RetrySameInputs,
    /// The caller cannot safely retry without operator investigation.
    ContactOperator,
}

impl AuthoringRetry {
    /// Stable machine spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CorrectSource => "correct_source",
            Self::ReviewAndWriteLock => "review_and_write_lock",
            Self::RetrySameInputs => "retry_same_inputs",
            Self::ContactOperator => "contact_operator",
        }
    }
}

/// Checked workspace-relative source pointer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthoringSourcePath(String);

impl AuthoringSourcePath {
    /// Checks one local source path without touching the filesystem.
    pub fn new(path: impl Into<String>) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let path = path.into();
        if path.is_empty()
            || path.len() > MAX_SOURCE_PATH_BYTES
            || path.starts_with('/')
            || path.starts_with('\\')
            || path.contains('\\')
            || path.split('/').any(|part| {
                part.is_empty()
                    || part == "."
                    || part == ".."
                    || part.bytes().any(|byte| byte.is_ascii_control())
            })
        {
            return Err(AuthoringDiagnosticBoundsError);
        }
        Ok(Self(path))
    }

    /// Checked path text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Half-open UTF-8 byte range in caller-owned local source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthoringSourceSpan {
    start: u32,
    end: u32,
}

impl AuthoringSourceSpan {
    /// Checks an ordered half-open span.
    #[must_use]
    pub const fn new(start: u32, end: u32) -> Option<Self> {
        if start <= end {
            Some(Self { start, end })
        } else {
            None
        }
    }

    /// Inclusive start byte.
    #[must_use]
    pub const fn start(self) -> u32 {
        self.start
    }

    /// Exclusive end byte.
    #[must_use]
    pub const fn end(self) -> u32 {
        self.end
    }
}

/// One complete value-free authoring diagnostic.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthoringDiagnostic {
    stage: AuthoringStage,
    code: AuthoringDiagnosticCode,
    path: AuthoringSourcePath,
    span: Option<AuthoringSourceSpan>,
    symbol_path: Vec<String>,
    summary: String,
    help: Option<String>,
    current_help: Option<String>,
    location: Option<(
        riffdb_contract_syntax::source_snapshot::SourcePosition,
        riffdb_contract_syntax::source_snapshot::SourcePosition,
    )>,
    expected: Vec<&'static str>,
    found: Option<&'static str>,
    cause: AuthoringCause,
    fixes: Vec<AuthoringFix>,
    file_change: FileChangeDisposition,
    retry: AuthoringRetry,
    refusal_class: Option<riffdb_query_compiler::OperationalRefusalClass>,
}

impl AuthoringDiagnostic {
    /// Authoring stage.
    #[must_use]
    pub const fn stage(&self) -> AuthoringStage {
        self.stage
    }

    /// Stable diagnostic code.
    #[must_use]
    pub const fn code(&self) -> AuthoringDiagnosticCode {
        self.code
    }

    /// Local source pointer.
    #[must_use]
    pub const fn path(&self) -> &AuthoringSourcePath {
        &self.path
    }

    /// Optional exact source span.
    #[must_use]
    pub const fn span(&self) -> Option<AuthoringSourceSpan> {
        self.span
    }

    /// Bounded symbolic path.
    #[must_use]
    pub fn symbol_path(&self) -> &[String] {
        &self.symbol_path
    }

    /// Bounded value-free summary.
    #[must_use]
    pub fn summary(&self) -> &str {
        &self.summary
    }

    /// Static corrective guidance, when the producing stage supplies one.
    #[must_use]
    pub fn help(&self) -> Option<&str> {
        self.current_help.as_deref().or(self.help.as_deref())
    }

    /// Attaches static corrective guidance produced by the compiler.
    #[must_use]
    fn with_help(mut self, help: Option<&str>) -> Self {
        self.help = help.map(str::to_owned);
        self
    }

    fn with_help_owned(mut self, help: Option<String>) -> Self {
        self.help = help;
        self
    }

    #[must_use]
    fn with_refusal_class(
        mut self,
        refusal_class: Option<riffdb_query_compiler::OperationalRefusalClass>,
    ) -> Self {
        self.refusal_class = refusal_class;
        self
    }

    /// An anonymized operational refusal class, when this diagnostic refused a read shape.
    #[must_use]
    pub const fn refusal_class(&self) -> Option<riffdb_query_compiler::OperationalRefusalClass> {
        self.refusal_class
    }

    /// Closed cause.
    #[must_use]
    pub const fn cause(&self) -> AuthoringCause {
        self.cause
    }

    /// Closed corrective actions.
    #[must_use]
    pub fn fixes(&self) -> &[AuthoringFix] {
        &self.fixes
    }

    /// Local file-change disposition.
    #[must_use]
    pub const fn file_change(&self) -> FileChangeDisposition {
        self.file_change
    }

    /// Retry classification.
    #[must_use]
    pub const fn retry(&self) -> AuthoringRetry {
        self.retry
    }
}

/// Nonempty bounded authoring diagnostic set.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthoringDiagnostics(Vec<AuthoringDiagnostic>);

impl AuthoringDiagnostics {
    fn new(diagnostics: Vec<AuthoringDiagnostic>) -> Result<Self, AuthoringDiagnosticBoundsError> {
        if diagnostics.is_empty() || diagnostics.len() > MAX_AUTHORING_DIAGNOSTICS {
            return Err(AuthoringDiagnosticBoundsError);
        }
        Ok(Self(diagnostics))
    }

    /// Diagnostics in deterministic source order.
    #[must_use]
    pub fn as_slice(&self) -> &[AuthoringDiagnostic] {
        &self.0
    }

    /// Deduplicated anonymized refusal classes in deterministic order.
    #[must_use]
    pub fn refusal_classes(&self) -> Vec<riffdb_query_compiler::OperationalRefusalClass> {
        self.0
            .iter()
            .filter_map(AuthoringDiagnostic::refusal_class)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Renders only anonymized refusal classes for human authoring output.
    pub fn render_refusals_human(&self) -> Result<String, AuthoringDiagnosticBoundsError> {
        let classes = self.refusal_classes();
        let mut output = String::new();
        if classes.is_empty() {
            output.push_str("operational refusals: none\n");
        } else {
            for class in classes {
                writeln!(
                    output,
                    "operational refusal: operator={} cardinality={} partition={}",
                    class.operator().as_str(),
                    class.cardinality().as_str(),
                    class.partition().as_str(),
                )
                .map_err(|_| AuthoringDiagnosticBoundsError)?;
            }
        }
        check_render_bound(output)
    }

    /// Renders only anonymized refusal classes using the alpha campaign event shape.
    pub fn render_refusals_json(&self) -> Result<String, AuthoringDiagnosticBoundsError> {
        let refusals = self
            .refusal_classes()
            .into_iter()
            .map(|class| {
                json!({
                    "cardinality_class": class.cardinality().as_str(),
                    "operator_kind": class.operator().as_str(),
                    "partition_class": class.partition().as_str(),
                })
            })
            .collect::<Vec<_>>();
        let mut output = serde_json::to_string(&json!({
            "refusals": refusals,
            "schema": "riffdb-operational-refusal-classes/v1",
        }))
        .map_err(|_| AuthoringDiagnosticBoundsError)?;
        output.push('\n');
        check_render_bound(output)
    }

    /// Attaches locations indexed from the exact compiled snapshot; no file is reread.
    pub fn with_source_snapshot(
        self,
        source: &str,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let Ok(map) = riffdb_contract_syntax::source_snapshot::SourceSnapshotMap::new(source)
        else {
            return Ok(self);
        };
        self.with_source_map(&map)
    }

    fn with_source_map(
        mut self,
        map: &riffdb_contract_syntax::source_snapshot::SourceSnapshotMap,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        for diagnostic in &mut self.0 {
            diagnostic.location = diagnostic
                .span
                .and_then(|span| Some((map.position(span.start)?, map.position(span.end)?)));
        }
        Ok(self)
    }

    /// Converts contract parser/compiler diagnostics without losing spans.
    pub fn from_contract(
        path: AuthoringSourcePath,
        error: &CompilationError,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let diagnostics = match error {
            CompilationError::Syntax(diagnostics) => diagnostics
                .as_slice()
                .iter()
                .map(|diagnostic| {
                    let span = diagnostic.span();
                    diagnostic_value(
                        AuthoringStage::ContractSyntax,
                        AuthoringDiagnosticCode(diagnostic.code().as_str()),
                        path.clone(),
                        Some((span.start(), span.end())),
                        Vec::new(),
                        diagnostic.code().summary(),
                        AuthoringCause::InvalidSyntax,
                        vec![AuthoringFix::UseLanguageReference],
                    )
                    .map(|mut value| {
                        value.help = contract_syntax_help(diagnostic);
                        value.current_help = if value.help.as_deref() == diagnostic.code().help() {
                            diagnostic.code().current_help().map(str::to_owned)
                        } else { value.help.clone() };
                        value.expected = diagnostic.expected().to_vec();
                        value.found = diagnostic.found();
                        value
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
            CompilationError::Semantic(diagnostics) => diagnostics
                .as_slice()
                .iter()
                .map(|diagnostic| {
                    let span = diagnostic.primary_span();
                    let code = diagnostic.code();
                    let (cause, fixes) = contract_semantic_class(code);
                    diagnostic_value(
                        AuthoringStage::ContractSemantic,
                        AuthoringDiagnosticCode(code.as_str()),
                        path.clone(),
                        Some((span.start(), span.end())),
                        Vec::new(),
                        contract_semantic_summary(diagnostic),
                        cause,
                        fixes,
                    )
                    .map(|mut value| {
                        value.help = contract_semantic_help(code).map(str::to_owned);
                        value.current_help = match code {
                            riffdb_contract_compiler::CompilerDiagnosticCode::InvalidType | riffdb_contract_compiler::CompilerDiagnosticCode::MissingDeclaration | riffdb_contract_compiler::CompilerDiagnosticCode::UnsupportedMigrationStep => code.current_help().map(str::to_owned),
                            _ => value.help.clone(),
                        };
                        value
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        };
        Self::new(diagnostics)
    }

    /// Converts a query-module failure, retaining parser/planner details.
    pub fn from_query_module(
        path: AuthoringSourcePath,
        error: &QueryModuleError,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let query_symbol = error
            .query_name()
            .map_or_else(Vec::new, |name| vec![name.to_owned()]);
        let diagnostics = match error.diagnostics() {
            Some(QueryCompilationDiagnostics::Syntax(diagnostics)) => diagnostics
                .as_slice()
                .iter()
                .map(|diagnostic| {
                    let span = diagnostic.span();
                    diagnostic_value(
                        AuthoringStage::QuerySyntax,
                        AuthoringDiagnosticCode(diagnostic.code().as_str()),
                        path.clone(),
                        Some((span.start, span.end)),
                        query_symbol.clone(),
                        diagnostic.summary(),
                        AuthoringCause::InvalidSyntax,
                        vec![AuthoringFix::UseLanguageReference],
                    )
                    .map(|value| value.with_help(diagnostic.help()))
                })
                .collect::<Result<Vec<_>, _>>()?,
            Some(QueryCompilationDiagnostics::Planner(diagnostics)) => diagnostics
                .as_slice()
                .iter()
                .map(|diagnostic| {
                    let span = diagnostic.primary();
                    let mut symbols = query_symbol.clone();
                    symbols.extend(diagnostic.symbol_path().iter().cloned());
                    let (cause, fix) = query_plan_class(diagnostic.code());
                    diagnostic_value(
                        AuthoringStage::QueryPlan,
                        AuthoringDiagnosticCode(diagnostic.code().as_str()),
                        path.clone(),
                        Some((span.start, span.end)),
                        symbols,
                        query_plan_summary(diagnostic),
                        cause,
                        vec![fix],
                    )
                    .map(|value| {
                        value
                            .with_help_owned(Some(query_plan_help_for(diagnostic)))
                            .with_refusal_class(diagnostic.refusal_class())
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
            None => vec![
                diagnostic_value(
                    AuthoringStage::QueryPlan,
                    query_module_code(error.kind()),
                    path,
                    None,
                    query_symbol,
                    query_module_summary(error.kind()),
                    query_module_cause(error.kind()),
                    vec![query_module_fix(error.kind())],
                )?
                .with_help(Some(query_module_help(error.kind()))),
            ],
        };
        let result = Self::new(diagnostics)?;
        if let Some(map) = error.source_snapshot() {
            result.with_source_map(map)
        } else {
            Ok(result)
        }
    }

    /// Converts a refusal of a query module's own name, located at that name
    /// in the application manifest rather than at any one query source.
    pub fn from_query_module_name(
        path: AuthoringSourcePath,
        module_name: &str,
        span: Option<(u32, u32)>,
        kind: QueryModuleErrorKind,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::QueryPlan,
                query_module_code(kind),
                path,
                span,
                vec![module_name.to_owned()],
                query_module_summary(kind),
                query_module_cause(kind),
                vec![query_module_fix(kind)],
            )?
            .with_help(Some(query_module_help(kind))),
        ])
    }

    /// Converts a symbolic application-source failure.
    pub fn from_application_source(
        path: AuthoringSourcePath,
        kind: ApplicationSourceErrorKind,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::from_application_source_member(path, kind, None)
    }

    /// Converts a symbolic application-source failure carrying member and shape detail.
    pub fn from_application_source_error(
        path: AuthoringSourcePath,
        error: &ApplicationSourceError,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let kind = error.kind();
        let member = error.member();
        let manifest_path = path.as_str().to_owned();
        let (summary, help) = match (kind, error.shape_reason(), member) {
            (
                ApplicationSourceErrorKind::InvalidShape,
                Some(ApplicationSourceShapeReason::EmptyGeneration),
                _,
            ) => (
                "`generation` must declare at least one SDK target".to_owned(),
                Some(
                    "add a generation target, for example `\"generation\": { \"typescript\": \"generated/typescript/client.ts\" }`"
                        .to_owned(),
                ),
            ),
            (
                ApplicationSourceErrorKind::InvalidShape,
                Some(ApplicationSourceShapeReason::MissingMember),
                Some(member),
            ) => (
                format!("application source is missing required member `{member}`"),
                Some(format!("add `{member}` to `{manifest_path}`")),
            ),
            (
                ApplicationSourceErrorKind::InvalidShape,
                Some(ApplicationSourceShapeReason::UnexpectedMember { allowed }),
                Some(member),
            ) => (
                format!("application source contains unexpected member `{member}`"),
                Some(format!(
                    "remove `{member}` from `{manifest_path}` (allowed members: {})",
                    allowed.join(", ")
                )),
            ),
            (
                ApplicationSourceErrorKind::InvalidShape,
                Some(ApplicationSourceShapeReason::WrongType { expected }),
                Some(member),
            ) => (
                format!("application source member `{member}` must be a {expected}"),
                Some(format!(
                    "update `{member}` in `{manifest_path}` to a valid {expected}"
                )),
            ),
            (
                ApplicationSourceErrorKind::InvalidShape,
                Some(ApplicationSourceShapeReason::InvalidEnumValue { allowed }),
                Some(member),
            ) => (
                format!("application source member `{member}` has an unsupported value"),
                Some(format!(
                    "set `{member}` in `{manifest_path}` to one of: {}",
                    allowed.join(", ")
                )),
            ),
            _ => return Self::from_application_source_member(path, kind, member),
        };
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::ApplicationSource,
                application_source_code(kind),
                path,
                None,
                Vec::new(),
                &summary,
                application_source_cause(kind),
                vec![application_source_fix(kind)],
            )?
            .with_help_owned(help),
        ])
    }

    /// Converts a symbolic application-source failure that names its member.
    ///
    /// The parser knows which member it rejected. Reporting the name turns a
    /// whole-document search into a single edit.
    pub fn from_application_source_member(
        path: AuthoringSourcePath,
        kind: ApplicationSourceErrorKind,
        member: Option<&str>,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let manifest_path = path.as_str().to_owned();
        let summary = member.map_or_else(
            || application_source_summary(kind).to_owned(),
            |member| format!("{} at member `{member}`", application_source_summary(kind)),
        );
        let help = match (kind, member) {
            (ApplicationSourceErrorKind::MissingRequiredEntry, Some("query_modules")) => Some(
                "add at least one module entry to `query_modules` (an empty `queries` array is allowed when no `.riffq` files exist yet), for example: `\"query_modules\": [{\"name\": \"app\", \"queries\": [], \"version\": 1}]`".to_owned(),
            ),
            (ApplicationSourceErrorKind::MissingRequiredEntry, Some(member)) => Some(format!(
                "add at least one valid entry to `{member}` in `{manifest_path}`"
            )),
            (ApplicationSourceErrorKind::MissingRequiredEntry, None) => Some(
                "add at least one entry to the required member (for example, `\"query_modules\": [{\"name\": \"app\", \"queries\": [], \"version\": 1}]`)".to_owned(),
            ),
            _ => None,
        };
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::ApplicationSource,
                application_source_code(kind),
                path,
                None,
                Vec::new(),
                &summary,
                application_source_cause(kind),
                vec![application_source_fix(kind)],
            )?
            .with_help_owned(help),
        ])
    }

    /// Converts a compiler-owned lock failure.
    pub fn from_lock(
        path: AuthoringSourcePath,
        kind: ApplicationLockErrorKind,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::from_lock_detail(path, kind, None, None)
    }

    /// Converts a compiler-owned lock failure with an optional detail suffix and help hint.
    pub fn from_lock_detail(
        path: AuthoringSourcePath,
        kind: ApplicationLockErrorKind,
        detail: Option<&str>,
        help: Option<String>,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let summary = detail.map_or_else(
            || application_lock_summary(kind).to_owned(),
            |detail| format!("{}: {detail}", application_lock_summary(kind)),
        );
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::Lock,
                application_lock_code(kind),
                path,
                None,
                Vec::new(),
                &summary,
                application_lock_cause(kind),
                vec![application_lock_fix(kind)],
            )?
            .with_help_owned(help),
        ])
    }

    /// Converts a V1 exact-manifest failure.
    pub fn from_manifest(
        path: AuthoringSourcePath,
        kind: ManifestErrorKind,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::new(vec![diagnostic_value(
            AuthoringStage::Manifest,
            manifest_code(kind),
            path,
            None,
            Vec::new(),
            manifest_summary(kind),
            manifest_cause(kind),
            vec![manifest_fix(kind)],
        )?])
    }

    /// Converts symbolic role derivation failure.
    pub fn from_role(
        path: AuthoringSourcePath,
        kind: ApplicationRoleErrorKind,
        role: Option<&str>,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::new(vec![diagnostic_value(
            AuthoringStage::Role,
            role_code(kind),
            path,
            None,
            role.map_or_else(Vec::new, |role| vec![role.to_owned()]),
            role_summary(kind),
            role_cause(kind),
            vec![role_fix(kind)],
        )?])
    }

    /// Reports a named query whose worst-case work exceeds an application-role budget dimension.
    pub fn role_query_budget_exceeded(
        path: AuthoringSourcePath,
        role: &str,
        exceeded: &riffdb_query_module::RoleQueryBudgetExceeded,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let query = exceeded.query();
        let dimension = exceeded.dimension().as_str();
        let actual = exceeded.actual();
        let limit = exceeded.limit();
        let help = format!(
            "reduce `take`, `Limit<N>`, or `Set<..., N>` bounds in `{query}` (or split its bindings into separate queries) so {dimension} ({actual}) stays within the role ceiling ({limit})"
        );
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::Role,
                AuthoringDiagnosticCode("RDB-AR007"),
                path,
                None,
                vec![role.to_owned(), query.to_owned()],
                format!(
                    "named query `{query}` {dimension} ({actual}) exceeds role `{role}` limit ({limit})"
                ),
                AuthoringCause::LimitExceeded,
                vec![AuthoringFix::ReduceInput],
            )?
            .with_help_owned(Some(help)),
        ])
    }

    /// Reports a named query whose complete worst-case index-scan work cannot
    /// be represented by the stable application-role scan bound.
    pub fn role_query_scan_budget(
        path: AuthoringSourcePath,
        role: &str,
        query: &str,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::Role,
                AuthoringDiagnosticCode("RDB-AR007"),
                path,
                None,
                vec![role.to_owned(), query.to_owned()],
                format!(
                    "named query `{query}` aggregate index-scan rows exceed role `{role}` limit (65535)"
                ),
                AuthoringCause::LimitExceeded,
                vec![AuthoringFix::ReduceInput],
            )?
            .with_help_owned(Some(format!(
                "reduce `take`, `Limit<N>`, or `Set<..., N>` bounds in `{query}` (or split its bindings into separate queries) so aggregate index-scan rows stay within the role ceiling (65535)"
            ))),
        ])
    }

    /// Reports compiled commands or queries that are not granted to any role in
    /// a non-empty `riffdb.application.json` manifest.
    pub fn unreferenced_role_operations(
        path: AuthoringSourcePath,
        unreferenced_commands: &[String],
        unreferenced_queries: &[String],
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let mut diagnostics = Vec::new();
        let manifest_path = path.as_str().to_owned();
        for command in unreferenced_commands {
            if diagnostics.len() >= MAX_AUTHORING_DIAGNOSTICS {
                break;
            }
            diagnostics.push(
                diagnostic_value(
                    AuthoringStage::Role,
                    AuthoringDiagnosticCode("RDB-AR011"),
                    path.clone(),
                    None,
                    vec![command.clone()],
                    format!("compiled command `{command}` is not granted to any role in `{manifest_path}`"),
                    AuthoringCause::UnsafeRole,
                    vec![AuthoringFix::CorrectSymbol],
                )?
                .with_help_owned(Some(format!(
                    "add `{command}` to a role's `commands` array in `{manifest_path}` (such as `roles[0].commands`) so generated SDK clients include it"
                ))),
            );
        }
        for query in unreferenced_queries {
            if diagnostics.len() >= MAX_AUTHORING_DIAGNOSTICS {
                break;
            }
            diagnostics.push(
                diagnostic_value(
                    AuthoringStage::Role,
                    AuthoringDiagnosticCode("RDB-AR011"),
                    path.clone(),
                    None,
                    vec![query.clone()],
                    format!("compiled query `{query}` is not granted to any role in `{manifest_path}`"),
                    AuthoringCause::UnsafeRole,
                    vec![AuthoringFix::CorrectSymbol],
                )?
                .with_help_owned(Some(format!(
                    "add `{query}` to a role's `queries` array in `{manifest_path}` (such as `roles[0].queries`) so generated SDK clients include it"
                ))),
            );
        }
        Self::new(diagnostics)
    }

    /// Reports a starter-less (zero-role) manifest where `--sync-manifest` was
    /// requested without an explicit `--sync-role <ROLE>` target.
    pub fn no_manifest_sync_role(
        path: AuthoringSourcePath,
        suggested_role: Option<&str>,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let manifest_path = path.as_str().to_owned();
        let help = match suggested_role {
            Some(role) if !role.is_empty() => format!(
                "pass `--sync-role {role}` (for example, `riffdb check --sync-manifest --sync-role {role}`) to create the initial application role and grant compiled operations to it, or declare a role explicitly under `roles` in `{manifest_path}`"
            ),
            _ => format!(
                "pass `--sync-role <ROLE>` to create the initial application role and grant compiled operations to it, or declare a role explicitly under `roles` in `{manifest_path}`"
            ),
        };
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::Role,
                AuthoringDiagnosticCode("RDB-AR013"),
                path,
                None,
                Vec::new(),
                format!(
                    "manifest `{manifest_path}` declares no roles; `--sync-manifest` requires an explicit role to grant operations"
                ),
                AuthoringCause::UnsafeRole,
                vec![AuthoringFix::SupplyRequiredEntry],
            )?
            .with_help_owned(Some(help)),
        ])
    }

    /// Reports a multi-role manifest where `--sync-manifest` was requested
    /// without an explicit `--sync-role <ROLE>` target.
    pub fn ambiguous_manifest_sync_role(
        path: AuthoringSourcePath,
        declared_roles: &[String],
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        if declared_roles.is_empty() {
            return Self::no_manifest_sync_role(path, None);
        }
        let manifest_path = path.as_str().to_owned();
        let roles_list = declared_roles.join(", ");
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::Role,
                AuthoringDiagnosticCode("RDB-AR012"),
                path,
                None,
                declared_roles.to_vec(),
                format!(
                    "manifest `{manifest_path}` declares multiple roles ({roles_list}); `--sync-manifest` requires `--sync-role <ROLE>`"
                ),
                AuthoringCause::UnsafeRole,
                vec![AuthoringFix::NarrowRole],
            )?
            .with_help_owned(Some(format!(
                "pass `--sync-role <ROLE>` naming one of the declared roles in `{manifest_path}`: {roles_list}"
            ))),
        ])
    }

    /// Reports an unknown `--sync-role <ROLE>` target not declared in `riffdb.application.json`.
    pub fn unknown_manifest_sync_role(
        path: AuthoringSourcePath,
        role: &str,
        declared_roles: &[String],
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let manifest_path = path.as_str().to_owned();
        let help = if declared_roles.is_empty() {
            format!(
                "declare an initial role under `roles` in `{manifest_path}` before targeting it"
            )
        } else {
            let roles_list = declared_roles.join(", ");
            format!(
                "pass `--sync-role <ROLE>` naming one of the declared roles in `{manifest_path}`: {roles_list}"
            )
        };
        Self::new(vec![
            diagnostic_value(
                AuthoringStage::Role,
                AuthoringDiagnosticCode("RDB-AR001"),
                path,
                None,
                vec![role.to_owned()],
                format!("application role `{role}` is not declared in `{manifest_path}`"),
                AuthoringCause::UnknownSymbol,
                vec![AuthoringFix::CorrectSymbol],
            )?
            .with_help_owned(Some(help)),
        ])
    }

    /// Reports one source symbol rejected by a deterministic binding generator.
    pub fn python_name_collision(
        path: AuthoringSourcePath,
        span: (u32, u32),
        symbol_path: Vec<String>,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        Self::new(vec![diagnostic_value(
            AuthoringStage::Generation,
            AuthoringDiagnosticCode("RDB-GEN001"),
            path,
            Some(span),
            symbol_path,
            "application symbols collide after Python name normalization",
            AuthoringCause::GenerationFailure,
            vec![AuthoringFix::CorrectSymbol],
        )?])
    }

    /// Creates one closed filesystem diagnostic.
    pub fn filesystem(
        path: AuthoringSourcePath,
        class: FilesystemDiagnosticClass,
        disposition: FileChangeDisposition,
    ) -> Result<Self, AuthoringDiagnosticBoundsError> {
        let mut diagnostic = diagnostic_value(
            AuthoringStage::Filesystem,
            filesystem_code(class),
            path,
            None,
            Vec::new(),
            filesystem_summary(class),
            match class {
                FilesystemDiagnosticClass::Symlink
                | FilesystemDiagnosticClass::NotRegular
                | FilesystemDiagnosticClass::EscapesWorkspace => AuthoringCause::UnsafePath,
                _ => AuthoringCause::FilesystemFailure,
            },
            vec![match class {
                FilesystemDiagnosticClass::Symlink
                | FilesystemDiagnosticClass::NotRegular
                | FilesystemDiagnosticClass::EscapesWorkspace => AuthoringFix::CorrectPath,
                _ => AuthoringFix::CorrectFilesystem,
            }],
        )?;
        diagnostic.file_change = disposition;
        diagnostic.retry = AuthoringRetry::RetrySameInputs;
        Self::new(vec![diagnostic])
    }

    /// Deterministic bounded human renderer without source snippets.
    pub fn render_human(&self) -> Result<String, AuthoringDiagnosticBoundsError> {
        let mut output = String::new();
        for diagnostic in &self.0 {
            writeln!(
                output,
                "{} [{}] {}",
                diagnostic.code.as_str(),
                diagnostic.stage.as_str(),
                diagnostic.summary
            )
            .map_err(|_| AuthoringDiagnosticBoundsError)?;
            write!(output, "  --> {}", diagnostic.path.as_str())
                .map_err(|_| AuthoringDiagnosticBoundsError)?;
            if let Some((start, _)) = diagnostic.location {
                write!(output, ":{}:{}", start.line(), start.column())
                    .map_err(|_| AuthoringDiagnosticBoundsError)?;
            } else if let Some(span) = diagnostic.span {
                write!(output, ":{}..{}", span.start, span.end)
                    .map_err(|_| AuthoringDiagnosticBoundsError)?;
            }
            writeln!(output).map_err(|_| AuthoringDiagnosticBoundsError)?;
            if !diagnostic.symbol_path.is_empty() {
                writeln!(output, "  symbol: {}", diagnostic.symbol_path.join("."))
                    .map_err(|_| AuthoringDiagnosticBoundsError)?;
            }
            if let Some(found) = diagnostic.found {
                writeln!(output, "  found: {found}").map_err(|_| AuthoringDiagnosticBoundsError)?;
            }
            if !diagnostic.expected.is_empty() {
                writeln!(output, "  expected: {}", diagnostic.expected.join(", "))
                    .map_err(|_| AuthoringDiagnosticBoundsError)?;
            }
            if let Some(help) = diagnostic.help() {
                writeln!(output, "  help: {help}").map_err(|_| AuthoringDiagnosticBoundsError)?;
            }
            writeln!(output, "  cause: {}", diagnostic.cause.as_str())
                .map_err(|_| AuthoringDiagnosticBoundsError)?;
            writeln!(
                output,
                "  fixes: {}",
                diagnostic
                    .fixes
                    .iter()
                    .map(|fix| fix.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            )
            .map_err(|_| AuthoringDiagnosticBoundsError)?;
            writeln!(
                output,
                "  files: {}; retry: {}",
                diagnostic.file_change.as_str(),
                diagnostic.retry.as_str()
            )
            .map_err(|_| AuthoringDiagnosticBoundsError)?;
        }
        check_render_bound(output)
    }

    /// Opt-in authoring v2: authoritative byte spans plus exact snapshot locations.
    pub fn render_json_v2(&self) -> Result<String, AuthoringDiagnosticBoundsError> {
        let mut value: Value = serde_json::from_str(&self.render_json()?)
            .map_err(|_| AuthoringDiagnosticBoundsError)?;
        value["version"] = json!(AUTHORING_DIAGNOSTIC_VERSION_V2);
        let entries = value["diagnostics"]
            .as_array_mut()
            .ok_or(AuthoringDiagnosticBoundsError)?;
        for (entry, diagnostic) in entries.iter_mut().zip(&self.0) {
            entry["location"] = diagnostic
                .location
                .map(|(start, end)| {
                    json!({
                        "start": {"line":start.line(),"column":start.column()},
                        "end": {"line":end.line(),"column":end.column()}
                    })
                })
                .unwrap_or(Value::Null);
            entry["expected"] = json!(diagnostic.expected);
            entry["found"] = json!(diagnostic.found);
            entry["help"] = json!(diagnostic.help());
        }
        let mut output =
            serde_json::to_string(&value).map_err(|_| AuthoringDiagnosticBoundsError)?;
        output.push('\n');
        check_render_bound(output)
    }

    /// Canonical bounded JSON renderer used by CLI and builder MCP.
    pub fn render_json(&self) -> Result<String, AuthoringDiagnosticBoundsError> {
        let diagnostics = self
            .0
            .iter()
            .map(|diagnostic| {
                json!({
                    "cause": diagnostic.cause.as_str(),
                    "code": diagnostic.code.as_str(),
                    "file_change": diagnostic.file_change.as_str(),
                    "fixes": diagnostic.fixes.iter().map(|fix| fix.as_str()).collect::<Vec<_>>(),
                    "help": diagnostic.help.as_deref().map_or(Value::Null, |help| json!(help)),
                    "path": diagnostic.path.as_str(),
                    "retry": diagnostic.retry.as_str(),
                    "span": diagnostic.span.map(|span| json!({
                        "end": span.end,
                        "start": span.start,
                    })).unwrap_or(Value::Null),
                    "stage": diagnostic.stage.as_str(),
                    "summary": diagnostic.summary,
                    "symbol_path": diagnostic.symbol_path,
                })
            })
            .collect::<Vec<_>>();
        let mut output = serde_json::to_string(&json!({
            "diagnostics": diagnostics,
            "version": AUTHORING_DIAGNOSTIC_VERSION_V1,
        }))
        .map_err(|_| AuthoringDiagnosticBoundsError)?;
        output.push('\n');
        check_render_bound(output)
    }
}

/// Closed local filesystem failure classes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilesystemDiagnosticClass {
    /// Destination already exists.
    DestinationExists,
    /// Destination parent is absent.
    ParentMissing,
    /// Operation lacks local permission.
    PermissionDenied,
    /// A path component is a symlink.
    Symlink,
    /// The selected path is not a regular file/directory of the required kind.
    NotRegular,
    /// A normalized/canonical path leaves the workspace.
    EscapesWorkspace,
    /// A staged write was interrupted or could not publish.
    InterruptedStaging,
    /// Required local input is absent.
    NotFound,
}

/// A diagnostic would exceed a hard path, symbol, count, span, or render bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthoringDiagnosticBoundsError;

impl fmt::Display for AuthoringDiagnosticBoundsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("authoring diagnostic exceeds a fixed safe bound")
    }
}

impl std::error::Error for AuthoringDiagnosticBoundsError {}

#[allow(
    clippy::too_many_arguments,
    reason = "the private constructor makes every closed diagnostic field explicit"
)]
fn diagnostic_value(
    stage: AuthoringStage,
    code: AuthoringDiagnosticCode,
    path: AuthoringSourcePath,
    span: Option<(u32, u32)>,
    symbol_path: Vec<String>,
    summary: impl Into<String>,
    cause: AuthoringCause,
    mut fixes: Vec<AuthoringFix>,
) -> Result<AuthoringDiagnostic, AuthoringDiagnosticBoundsError> {
    let summary = summary.into();
    if symbol_path.len() > MAX_SYMBOL_PATH_COMPONENTS
        || summary.is_empty()
        || summary.len() > MAX_SUMMARY_BYTES
        || symbol_path.iter().any(|component| {
            component.is_empty()
                || component.len() > MAX_SYMBOL_COMPONENT_BYTES
                || !component
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
        })
    {
        return Err(AuthoringDiagnosticBoundsError);
    }
    fixes.sort();
    fixes.dedup();
    let span = match span {
        Some((start, end)) => {
            Some(AuthoringSourceSpan::new(start, end).ok_or(AuthoringDiagnosticBoundsError)?)
        }
        None => None,
    };
    Ok(AuthoringDiagnostic {
        stage,
        code,
        path,
        span,
        symbol_path,
        summary,
        help: None,
        current_help: None,
        location: None,
        expected: Vec::new(),
        found: None,
        cause,
        fixes,
        file_change: FileChangeDisposition::NoFilesChanged,
        retry: if cause == AuthoringCause::IdentityDrift {
            AuthoringRetry::ReviewAndWriteLock
        } else if cause == AuthoringCause::InternalInvariant {
            AuthoringRetry::ContactOperator
        } else {
            AuthoringRetry::CorrectSource
        },
        refusal_class: None,
    })
}

fn check_render_bound(output: String) -> Result<String, AuthoringDiagnosticBoundsError> {
    if output.len() > MAX_AUTHORING_DIAGNOSTIC_BYTES {
        Err(AuthoringDiagnosticBoundsError)
    } else {
        Ok(output)
    }
}

fn contract_semantic_class(
    code: riffdb_contract_compiler::CompilerDiagnosticCode,
) -> (AuthoringCause, Vec<AuthoringFix>) {
    use riffdb_contract_compiler::CompilerDiagnosticCode as Code;
    match code {
        Code::UnknownName => (
            AuthoringCause::UnknownSymbol,
            vec![AuthoringFix::CorrectSymbol],
        ),
        Code::TypeMismatch | Code::InvalidType => (
            AuthoringCause::TypeMismatch,
            vec![AuthoringFix::CorrectType],
        ),
        // ADR-0170 narrowed what this code can mean. It fired for two causes:
        // bindings deriving different partition routes, and bindings writing
        // two aggregate roots. The second is now admitted, so the only fix a
        // reader can act on is supplying one route. The retired
        // `model_one_mutation_aggregate` code would have sent them to
        // restructure their aggregates for a rule that no longer exists, so it
        // is removed rather than left unreachable in the registry.
        Code::CrossPartitionMutation => (
            AuthoringCause::NonLocal,
            vec![AuthoringFix::SupplyPartitionRoute],
        ),
        Code::MissingRelationshipRead => (
            AuthoringCause::MissingRelationshipProof,
            vec![AuthoringFix::ProveRelationshipTarget],
        ),
        Code::BoundExceeded => (
            AuthoringCause::LimitExceeded,
            vec![AuthoringFix::ReduceInput],
        ),
        Code::InvalidIr => (
            AuthoringCause::InternalInvariant,
            vec![AuthoringFix::ContactOperator],
        ),
        _ => (
            AuthoringCause::InvalidSyntax,
            vec![AuthoringFix::UseLanguageReference],
        ),
    }
}

/// Quotes the closed cause when the check supplied one.
///
/// Several codes refuse for more than one reason, and the reasons have
/// different repairs. Without the cause an author is told which construct is
/// wrong but not which rule it broke, and has to rediscover that by trial
/// compilation -- the same argument already accepted for bound observations in
/// [`query_plan_summary`].
fn contract_semantic_summary(diagnostic: &riffdb_contract_compiler::CompilerDiagnostic) -> String {
    let base = contract_semantic_base_summary(diagnostic);
    diagnostic
        .cause()
        .map_or(base.clone(), |cause| format!("{base}: {}", cause.as_str()))
}

fn is_reserved_keyword_token(found: &str) -> bool {
    found != "identifier"
        && found
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase())
        && found
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn contract_syntax_help(diagnostic: &riffdb_contract_syntax::SyntaxDiagnostic) -> Option<String> {
    use riffdb_contract_syntax::{SyntaxConstructHint, SyntaxDiagnosticCode as Code};

    if diagnostic.code() == Code::UnexpectedToken {
        if let Some(hint) = diagnostic.construct_hint() {
            return Some(match hint {
                SyntaxConstructHint::InvariantStringLengthNonEmpty { field } => format!(
                    "replace unsupported `length({field})` function call in this invariant with `{field} != \"\"`; contract invariant expressions do not support `length(...)` (only `coalesce(...)` is a supported expression call); see docs/contracts/LANGUAGE.md"
                ),
                SyntaxConstructHint::InvariantStringLengthEmpty { field } => format!(
                    "replace unsupported `length({field})` function call in this invariant with `{field} == \"\"`; contract invariant expressions do not support `length(...)` (only `coalesce(...)` is a supported expression call); see docs/contracts/LANGUAGE.md"
                ),
                SyntaxConstructHint::InvariantLengthCall => "remove unsupported `length(...)` function call from this invariant and declare maximum width on the field type (`string<N>`) or compare the field directly; contract invariant expressions do not support `length(...)` (only `coalesce(...)` is a supported expression call); see docs/contracts/LANGUAGE.md".to_owned(),
                SyntaxConstructHint::InvariantFunctionCall => "replace unsupported function call in this invariant with a direct field comparison (such as `<field> != \"\"` for non-empty strings); contract invariant expressions do not support function calls other than `coalesce(...)`; see docs/contracts/LANGUAGE.md".to_owned(),
            });
        }
        if !diagnostic.expected().is_empty() {
            if let Some(found) = diagnostic.found()
                && is_reserved_keyword_token(found)
                && diagnostic.expected().contains(&"identifier")
                && !diagnostic.expected().contains(&found)
            {
                return Some(format!(
                    "`{found}` is a reserved keyword in `.riff` contracts and cannot be used as an identifier; choose a different name (for example, `item_{found}` or `{found}_value`); see docs/contracts/LANGUAGE.md"
                ));
            }
            if diagnostic.expected().contains(&",") {
                return Some(
                    "insert `,` between adjacent fields or payload members at this span; see docs/contracts/LANGUAGE.md"
                        .to_owned(),
                );
            }
            if diagnostic.expected().contains(&"\"version\"")
                || diagnostic.expected().contains(&"version")
            {
                return Some(
                    "declare `contract <Name> version <N> { ... }` with an explicit positive integer version; see docs/contracts/LANGUAGE.md"
                        .to_owned(),
                );
            }
            if diagnostic.expected().contains(&"\"else\"")
                || diagnostic.expected().contains(&"else")
            {
                return Some(
                    "add an explicit failure outcome clause such as `else NotFound {}` or `else AlreadyExists {}`; see docs/contracts/LANGUAGE.md"
                        .to_owned(),
                );
            }
            if diagnostic.expected() == ["\"<\""] || diagnostic.expected() == ["<"] {
                return Some(
                    "specify an explicit positive bound on variable-width types, such as `string<120>`, `bytes<256>`, or `decimal<12, 2>`; see docs/contracts/LANGUAGE.md"
                        .to_owned(),
                );
            }
        }
    }

    diagnostic.code().help().map(str::to_owned)
}

/// Keeps the compiler's closed repair text, while pointing diagnostics at the
/// public handbook sections that explain the authoring decisions behind the
/// most commonly confused shapes. The path is part of every public authoring
/// bundle, so it remains useful before a project has been scaffolded.
const fn contract_semantic_help(
    code: riffdb_contract_compiler::CompilerDiagnosticCode,
) -> Option<&'static str> {
    use riffdb_contract_compiler::CompilerDiagnosticCode as Code;
    match code {
        Code::InvalidAggregate | Code::CrossPartitionMutation => Some(
            "derive every write binding from one complete partition route and choose conflict keys independently; see docs/contracts/AUTHORING.md#choosing-a-partition-route",
        ),
        Code::InvalidBinding => Some(
            "bind each entity key at most once for mutation/deletion (for example, do not add a separate `mutate` or `delete` on an entity already bound by `observe_or_initialize`), and derive every write binding from one complete partition route; see docs/contracts/AUTHORING.md#choosing-a-partition-route",
        ),
        Code::InvalidRelationship | Code::MissingRelationshipRead => Some(
            "read the complete same-partition target key before the create or mutation, declare its missing-target outcome, and store the same input expressions; see docs/contracts/AUTHORING.md#command-declaration-order-and-relationship-proofs",
        ),
        Code::InvalidUniqueKey => Some(
            "begin the unique key with the complete partition route, or widen the partition to the intended uniqueness scope while keeping a fine conflict key; see docs/contracts/AUTHORING.md#uniqueness",
        ),
        Code::InvalidDeletePolicy => Some(
            "declare no_inbound only for an unreferenced entity, restrict with the complete reverse index, or cascade every bounded inbound relationship; see docs/contracts/AUTHORING.md#delete-policy",
        ),
        Code::InvalidIr => Some(
            "use empty per-element else, restrict, and cascade outcome payloads in a bounded collection delete; if no collection delete is present, keep the source unchanged and report this internal code with exact source and tool identities",
        ),
        Code::InvalidParent | Code::StableIdAllocation => Some(
            "preserve lineage identities and compile against the retained parent bundle; for local prototype edits on version 1, run `riffdb dev --reset` and `riffdb generate`, or increment `contract <Name> version <N+1>` and declare a `.riffm` migration in `riffdb.application.json` under `migrations`; see docs/contracts/MIGRATIONS.md",
        ),
        Code::InvalidMigrationIdentity
        | Code::MissingMigrationProof
        | Code::DuplicateMigrationProof
        | Code::UnnecessaryMigrationProof
        | Code::InvalidMigrationExpression => Some(
            "declare `migration <ContractName> from <ParentVersion> to <CandidateVersion> { ... }` matching the retained parent bundle and candidate contract, and include the exact proof clause for each schema change (`backfill`, `rename`, `drop`, or `acknowledge conflict`); see docs/contracts/MIGRATIONS.md",
        ),
        Code::UnguardedSet => Some(
            "add `checked_by <RequirementName>` after the expression (`set binding.field = <expr> checked_by <RequirementName>`) where `require <RequirementName>: ...` dominates this write and reads a non-key field of `binding`, apply a same-field delta (`set binding.field = binding.field + delta`), or use `overwrite binding.field = <expr>` for an intended replacement; see docs/contracts/LANGUAGE.md",
        ),
        Code::GuardedOverwrite => Some(
            "replace `overwrite` with `set` (`set binding.field = <expr>;`) because this write already has per-write evidence or initializes a newly created record; see docs/contracts/LANGUAGE.md",
        ),
        Code::InvalidWriteAssociation => Some(
            "reference an earlier `require <RequirementName>: <condition> else <Outcome> {}` in the same scope whose condition reads a non-key field of the target binding (`set binding.field = <expr> checked_by <RequirementName>`); see docs/contracts/LANGUAGE.md",
        ),
        _ => code.help(),
    }
}

fn contract_semantic_base_summary(
    diagnostic: &riffdb_contract_compiler::CompilerDiagnostic,
) -> String {
    use riffdb_contract_compiler::CompilerDiagnosticCode as Code;
    match diagnostic.code() {
        Code::CrossPartitionMutation => {
            "atomic command writes derive different partition routes".to_owned()
        }
        Code::MissingRelationshipRead => {
            "relationship proof must read the exact target before mutation and reuse the same key expressions".to_owned()
        }
        _ => diagnostic.summary(),
    }
}

/// Quotes the closed bound observation when the planner supplied one.
///
/// Both numbers are compiler-derived from schema and declared maxima, so this
/// echoes nothing from the query source. Without them the author is told only
/// that some ceiling was exceeded, and is left to rediscover which resource and
/// which ceiling by trial compilation.
fn query_plan_summary(diagnostic: &riffdb_query_compiler::PlannerDiagnostic) -> String {
    diagnostic.bound().map_or_else(
        || diagnostic.summary().to_owned(),
        |bound| {
            format!(
                "{}: {} is statically charged {} against a maximum of {}",
                diagnostic.summary(),
                bound.resource().as_str(),
                bound.actual(),
                bound.maximum()
            )
        },
    )
}

/// Static repair text for every query-planner code an application author can
/// encounter. Keeping this match exhaustive makes a newly added code fail to
/// compile until its authoring repair is defined.
fn format_suggested_contract_index(raw: &str) -> Option<(&str, String)> {
    let after_prefix = raw.strip_prefix("index by_query on ")?;
    let (entity, rest) = after_prefix.split_once(" (")?;
    if entity.is_empty()
        || !entity
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return None;
    }
    let (fields_raw, modifiers) = rest.split_once(')')?;
    let mut name_parts = Vec::new();
    for field in fields_raw
        .split(',')
        .map(str::trim)
        .filter(|f| !f.is_empty())
    {
        if !field
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return None;
        }
        if name_parts.len() < 3 {
            let stem = field
                .strip_suffix("_id")
                .filter(|stem| !stem.is_empty())
                .unwrap_or(field);
            name_parts.push(stem);
        }
    }
    if name_parts.is_empty() {
        return None;
    }
    let candidate_name = format!("by_{}", name_parts.join("_"));
    let index_name = if candidate_name.len() <= 64 {
        candidate_name
    } else {
        "by_query".to_owned()
    };
    Some((
        entity,
        format!("index {index_name} ({fields_raw}){modifiers}"),
    ))
}

fn query_plan_help_for(diagnostic: &riffdb_query_compiler::PlannerDiagnostic) -> String {
    use riffdb_query_compiler::PlannerDiagnosticCode as Code;
    match diagnostic.code() {
        Code::ExactTextProvider => {
            let summary = diagnostic.summary();
            if summary.contains("order") || summary.contains("exact predicate") {
                return "add `nulls first` or `nulls last` on non-key order fields that may be optional or absent in earlier contract versions, keep primary-key tie-breakers ascending without null placement, or provide the complete contract lineage from version 1; see docs/riffql/PLANNING.md".to_owned();
            }
        }
        Code::Unindexed => {
            if let Some((entity, decl)) = diagnostic
                .suggested_index()
                .and_then(format_suggested_contract_index)
            {
                return format!(
                    "declare the suggested bounded index on `{entity}` (for example, `{decl}`), then make the predicate prefix and order match it; see docs/contracts/AUTHORING.md#operational-query-indexes"
                );
            }
        }
        Code::Unordered => {
            if let Some((entity, decl)) = diagnostic
                .suggested_index()
                .and_then(format_suggested_contract_index)
            {
                return format!(
                    "order by one complete forward or reverse suffix of a declared index on `{entity}` (for example, `{decl}`); see docs/riffql/PLANNING.md"
                );
            }
        }
        _ => {}
    }
    query_plan_help(diagnostic.code()).to_owned()
}

const fn query_plan_help(code: riffdb_query_compiler::PlannerDiagnosticCode) -> &'static str {
    use riffdb_query_compiler::PlannerDiagnosticCode as Code;
    match code {
        Code::TypeMismatch => {
            "replace an unknown symbol with the exact case-sensitive entity and field named in the contract, or make the operands use that field's exact type; the diagnostic symbol path identifies the unresolved use; see docs/riffql/LANGUAGE.md"
        }
        Code::NonLocal => {
            "bind the complete partition route to query parameters and keep every binding in that same route; see docs/contracts/AUTHORING.md#choosing-a-partition-route"
        }
        Code::Unindexed => {
            "declare the suggested bounded index on the named entity, then make the predicate prefix and order match it; see docs/contracts/AUTHORING.md#operational-query-indexes"
        }
        Code::Unordered => {
            "order by one complete forward or reverse suffix of the selected index; see docs/riffql/PLANNING.md"
        }
        Code::Unbounded => {
            "add an explicit positive take bound and use Limit<MAX> for a caller-supplied page size; see docs/riffql/LANGUAGE.md#compiler-declared-bounded-runtime-limits-language-v9-and-v11"
        }
        Code::InternalInvariant => {
            "do not change source or retry blindly; report this code and the exact source/tool identities to the operator"
        }
        Code::Cardinality => {
            "use one bindings only as scalars and many bindings only through bounded collection operations (`in binding.field` or `in distinct(binding.field)`); see docs/contracts/AUTHORING.md#composing-two-indexed-predicates"
        }
        Code::OperationalFamilyRequired => {
            "express optional filter parameters as top-level `when $param { field == $param }` conjuncts in `where` (every present/absent combination must match a declared index), or declare one complete finite `order by $order { ... }` family; see docs/riffql/PLANNING.md#finite-operational-plan-families"
        }
        Code::ExactTextProvider => {
            "declare a compatible text_key index and use the exact supported comparison profile and bound; see docs/contracts/AUTHORING.md#operational-query-indexes"
        }
        Code::CostCeilingExceeded => {
            "reduce take, Limit<MAX>, returned fields, or repeated bindings until the reported static charge is within the reported maximum; see docs/riffql/PLANNING.md#whole-query-authorization-and-execution-fuel"
        }
        Code::CandidateInvalid => {
            "use one bounded same-partition root universe and only declared route-complete indexes in candidate algebra; see docs/riffql/PLANNING.md#candidate-set-plans"
        }
        Code::LongPatternInvalid => {
            "declare a compatible bounded long_pattern_v1 provider and use it before root ordering with the same partition and text profile; see docs/riffql/LONG-PATTERN.md#declare-the-provider"
        }
    }
}

const fn query_module_help(kind: QueryModuleErrorKind) -> &'static str {
    match kind {
        QueryModuleErrorKind::InvalidName => {
            "rename the module or query: a name is an ASCII identifier beginning with a letter; the `riffdb_` MCP tool namespace is reserved for built-in tools, so a query module name must not be `riffdb` or begin with `riffdb_` in snake case (rename `riffdb_shop` to `shop`), and each `<module>_<query>` tool name in snake case must fit in 128 bytes; then run `riffdb application lock --write` to re-lock and regenerate bindings"
        }
        QueryModuleErrorKind::LimitExceeded => {
            "reduce query count, identifier bytes, or source bytes to the documented module bounds"
        }
        QueryModuleErrorKind::DuplicateQuery => {
            "rename or remove one repeated query so every module entry name is unique"
        }
        QueryModuleErrorKind::QueryNameMismatch => {
            "make the manifest query name exactly equal the query declaration after `query`, including case"
        }
        QueryModuleErrorKind::InvalidQuery => {
            "correct the nested RiffQL syntax or planner diagnostic before compiling the module again"
        }
        QueryModuleErrorKind::InvalidContract => {
            "keep query source unchanged and report this code with the exact contract and tool identities"
        }
        QueryModuleErrorKind::InvalidEncoding => {
            "restore the compiler-owned module from the reviewed lock and regenerate it with `riffdb application generate --locked`"
        }
        QueryModuleErrorKind::ContractMismatch => {
            "compile against the contract pinned by the application lock, or review and write a new lock for the intended contract"
        }
        QueryModuleErrorKind::IdentityMismatch => {
            "restore unchanged source and locked generation, or review the source diff before writing and generating a replacement lock"
        }
        QueryModuleErrorKind::UnsupportedVersion => {
            "use a toolchain that supports the locked module version; do not rewrite or downgrade the module bytes"
        }
        QueryModuleErrorKind::CanonicalFormMismatch => {
            "this is a RiffDB compiler defect, not an error in the query: keep the query source unchanged and report this code with the query name and the exact contract and tool identities"
        }
    }
}

fn query_plan_class(
    code: riffdb_query_compiler::PlannerDiagnosticCode,
) -> (AuthoringCause, AuthoringFix) {
    use riffdb_query_compiler::PlannerDiagnosticCode as Code;
    match code {
        Code::TypeMismatch | Code::Cardinality => {
            (AuthoringCause::TypeMismatch, AuthoringFix::CorrectType)
        }
        Code::NonLocal => (AuthoringCause::NonLocal, AuthoringFix::SupplyPartitionRoute),
        Code::Unindexed | Code::Unordered => (AuthoringCause::MissingIndex, AuthoringFix::AddIndex),
        Code::Unbounded => (AuthoringCause::Unbounded, AuthoringFix::AddBound),
        // The author already declared a bound; it is too large. Telling them to
        // "add a bound" sends them looking for something that is already there.
        Code::CostCeilingExceeded => (AuthoringCause::LimitExceeded, AuthoringFix::ReduceInput),
        Code::ExactTextProvider
        | Code::CandidateInvalid
        | Code::LongPatternInvalid
        | Code::OperationalFamilyRequired => (
            AuthoringCause::InvalidSyntax,
            AuthoringFix::UseLanguageReference,
        ),
        Code::InternalInvariant => (
            AuthoringCause::InternalInvariant,
            AuthoringFix::ContactOperator,
        ),
    }
}

macro_rules! static_registry {
    ($code_fn:ident, $summary_fn:ident, $cause_fn:ident, $fix_fn:ident, $kind:ty, {
        $($variant:path => ($code:literal, $summary:literal, $cause:expr, $fix:expr)),+ $(,)?
    }) => {
        const fn $code_fn(kind: $kind) -> AuthoringDiagnosticCode {
            match kind {
                $($variant => AuthoringDiagnosticCode($code),)+
            }
        }
        const fn $summary_fn(kind: $kind) -> &'static str {
            match kind {
                $($variant => $summary,)+
            }
        }
        const fn $cause_fn(kind: $kind) -> AuthoringCause {
            match kind {
                $($variant => $cause,)+
            }
        }
        const fn $fix_fn(kind: $kind) -> AuthoringFix {
            match kind {
                $($variant => $fix,)+
            }
        }
    };
}

static_registry!(
    application_source_code,
    application_source_summary,
    application_source_cause,
    application_source_fix,
    ApplicationSourceErrorKind,
    {
        ApplicationSourceErrorKind::InvalidJson => ("RDB-AS001", "application source is not valid JSON", AuthoringCause::InvalidSyntax, AuthoringFix::UseLanguageReference),
        ApplicationSourceErrorKind::UnsupportedVersion => ("RDB-AS002", "application source schema is unsupported", AuthoringCause::InvalidSyntax, AuthoringFix::UseLanguageReference),
        ApplicationSourceErrorKind::InvalidShape => ("RDB-AS003", "application source has a missing, extra, or wrongly typed member", AuthoringCause::InvalidSyntax, AuthoringFix::UseLanguageReference),
        ApplicationSourceErrorKind::InvalidName => ("RDB-AS004", "application source contains an invalid symbolic name", AuthoringCause::InvalidSyntax, AuthoringFix::CorrectSymbol),
        ApplicationSourceErrorKind::InvalidPath => ("RDB-AS005", "application source contains an unsafe path", AuthoringCause::UnsafePath, AuthoringFix::CorrectPath),
        ApplicationSourceErrorKind::Duplicate => ("RDB-AS006", "application source repeats a declaration", AuthoringCause::InvalidSyntax, AuthoringFix::CorrectSymbol),
        ApplicationSourceErrorKind::UnknownOperation => ("RDB-AS007", "application role names an undeclared query", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol),
        ApplicationSourceErrorKind::LimitExceeded => ("RDB-AS008", "application source exceeds a hard bound", AuthoringCause::LimitExceeded, AuthoringFix::ReduceInput),
        ApplicationSourceErrorKind::MissingRequiredEntry => ("RDB-AS011", "application source omits an entry a closed member requires", AuthoringCause::InvalidSyntax, AuthoringFix::SupplyRequiredEntry),
        ApplicationSourceErrorKind::NonCanonical => ("RDB-AS009", "application source bytes are not canonical", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationSourceErrorKind::IdentityMismatch => ("RDB-AS010", "compiled application does not match symbolic source", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock)
    }
);

static_registry!(
    application_lock_code,
    application_lock_summary,
    application_lock_cause,
    application_lock_fix,
    ApplicationLockErrorKind,
    {
        ApplicationLockErrorKind::InvalidJson => ("RDB-AL001", "application lock is not valid JSON", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationLockErrorKind::UnsupportedVersion => ("RDB-AL002", "application lock schema is unsupported", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationLockErrorKind::InvalidShape => ("RDB-AL003", "application lock shape is invalid", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationLockErrorKind::InvalidPath => ("RDB-AL004", "application lock contains an unsafe output path", AuthoringCause::UnsafePath, AuthoringFix::CorrectPath),
        ApplicationLockErrorKind::Duplicate => ("RDB-AL005", "application lock repeats a declaration", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationLockErrorKind::LimitExceeded => ("RDB-AL006", "application lock exceeds a hard bound", AuthoringCause::LimitExceeded, AuthoringFix::ReduceInput),
        ApplicationLockErrorKind::NonCanonical => ("RDB-AL007", "application lock bytes are not canonical", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationLockErrorKind::IdentityMismatch => ("RDB-AL008", "application lock contains stale or substituted identities", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationLockErrorKind::UnknownOperation => ("RDB-AL009", "application role names an unknown compiled operation", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol)
    }
);

static_registry!(
    manifest_code,
    manifest_summary,
    manifest_cause,
    manifest_fix,
    ManifestErrorKind,
    {
        ManifestErrorKind::InvalidJson => ("RDB-AM001", "exact application manifest is not valid JSON", AuthoringCause::IdentityDrift, AuthoringFix::GenerateLocked),
        ManifestErrorKind::UnsupportedVersion => ("RDB-AM002", "exact application manifest schema is unsupported", AuthoringCause::IdentityDrift, AuthoringFix::GenerateLocked),
        ManifestErrorKind::InvalidShape => ("RDB-AM003", "exact application manifest shape is invalid", AuthoringCause::IdentityDrift, AuthoringFix::GenerateLocked),
        ManifestErrorKind::InvalidName => ("RDB-AM004", "exact application manifest contains an invalid name", AuthoringCause::IdentityDrift, AuthoringFix::GenerateLocked),
        ManifestErrorKind::InvalidPath => ("RDB-AM005", "exact application manifest contains an unsafe path", AuthoringCause::UnsafePath, AuthoringFix::CorrectPath),
        ManifestErrorKind::Duplicate => ("RDB-AM006", "exact application manifest repeats a declaration", AuthoringCause::IdentityDrift, AuthoringFix::GenerateLocked),
        ManifestErrorKind::UnknownOperation => ("RDB-AM007", "exact application manifest names an unknown query", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol),
        ManifestErrorKind::LimitExceeded => ("RDB-AM008", "exact application manifest exceeds a hard bound", AuthoringCause::LimitExceeded, AuthoringFix::ReduceInput),
        ManifestErrorKind::NonCanonical => ("RDB-AM009", "exact application manifest is not canonical", AuthoringCause::IdentityDrift, AuthoringFix::GenerateLocked)
    }
);

static_registry!(
    role_code,
    role_summary,
    role_cause,
    role_fix,
    ApplicationRoleErrorKind,
    {
        ApplicationRoleErrorKind::UnknownRole => ("RDB-AR001", "application role is not declared", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol),
        ApplicationRoleErrorKind::TenantBindingMismatch => ("RDB-AR002", "application role tenant binding does not match its scope", AuthoringCause::UnsafeRole, AuthoringFix::NarrowRole),
        ApplicationRoleErrorKind::ContractMismatch => ("RDB-AR003", "application role contract identity is stale", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationRoleErrorKind::ModuleMismatch => ("RDB-AR004", "application role query module identity is stale", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        ApplicationRoleErrorKind::UnknownOperation => ("RDB-AR005", "application role names an unknown operation", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol),
        ApplicationRoleErrorKind::RequirementLimit => ("RDB-AR006", "application role derived authority exceeds a hard bound", AuthoringCause::UnsafeRole, AuthoringFix::NarrowRole),
        ApplicationRoleErrorKind::UnknownPolicy => ("RDB-AR008", "application role names an unknown or ambiguous row policy", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol),
        ApplicationRoleErrorKind::PolicyCoverage => ("RDB-AR009", "application role does not select a row policy for every protected operation", AuthoringCause::UnsafeRole, AuthoringFix::NarrowRole),
        ApplicationRoleErrorKind::PrincipalFacts => ("RDB-AR010", "application role principal facts do not match the compiled schemas", AuthoringCause::UnsafeRole, AuthoringFix::NarrowRole)
    }
);

static_registry!(
    query_module_code,
    query_module_summary,
    query_module_cause,
    query_module_fix,
    QueryModuleErrorKind,
    {
        QueryModuleErrorKind::InvalidName => ("RDB-QM001", "query module contains an invalid name", AuthoringCause::InvalidSyntax, AuthoringFix::CorrectSymbol),
        QueryModuleErrorKind::LimitExceeded => ("RDB-QM002", "query module exceeds a hard bound", AuthoringCause::LimitExceeded, AuthoringFix::ReduceInput),
        QueryModuleErrorKind::DuplicateQuery => ("RDB-QM003", "query module repeats a query name", AuthoringCause::InvalidSyntax, AuthoringFix::CorrectSymbol),
        QueryModuleErrorKind::QueryNameMismatch => ("RDB-QM004", "query file declaration does not match its symbolic name", AuthoringCause::UnknownSymbol, AuthoringFix::CorrectSymbol),
        QueryModuleErrorKind::InvalidQuery => ("RDB-QM005", "query source is invalid", AuthoringCause::InvalidSyntax, AuthoringFix::UseLanguageReference),
        QueryModuleErrorKind::InvalidContract => ("RDB-QM006", "contract cannot supply a symbolic query catalog", AuthoringCause::InternalInvariant, AuthoringFix::ContactOperator),
        QueryModuleErrorKind::InvalidEncoding => ("RDB-QM007", "query module encoding is invalid", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        QueryModuleErrorKind::ContractMismatch => ("RDB-QM008", "query module contract identity is stale", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        QueryModuleErrorKind::IdentityMismatch => ("RDB-QM009", "query module identity cannot be reproduced", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        QueryModuleErrorKind::UnsupportedVersion => ("RDB-QM010", "query module version is unsupported", AuthoringCause::IdentityDrift, AuthoringFix::WriteLock),
        QueryModuleErrorKind::CanonicalFormMismatch => ("RDB-QM011", "query canonical form does not reproduce the query", AuthoringCause::InternalInvariant, AuthoringFix::ContactOperator)
    }
);

const fn filesystem_code(class: FilesystemDiagnosticClass) -> AuthoringDiagnosticCode {
    AuthoringDiagnosticCode(match class {
        FilesystemDiagnosticClass::DestinationExists => "RDB-FS001",
        FilesystemDiagnosticClass::ParentMissing => "RDB-FS002",
        FilesystemDiagnosticClass::PermissionDenied => "RDB-FS003",
        FilesystemDiagnosticClass::Symlink => "RDB-FS004",
        FilesystemDiagnosticClass::NotRegular => "RDB-FS005",
        FilesystemDiagnosticClass::EscapesWorkspace => "RDB-FS006",
        FilesystemDiagnosticClass::InterruptedStaging => "RDB-FS007",
        FilesystemDiagnosticClass::NotFound => "RDB-FS008",
    })
}

const fn filesystem_summary(class: FilesystemDiagnosticClass) -> &'static str {
    match class {
        FilesystemDiagnosticClass::DestinationExists => "destination already exists",
        FilesystemDiagnosticClass::ParentMissing => "destination parent is missing",
        FilesystemDiagnosticClass::PermissionDenied => "filesystem permission was denied",
        FilesystemDiagnosticClass::Symlink => "application path traverses a symlink",
        FilesystemDiagnosticClass::NotRegular => "application path has the wrong file type",
        FilesystemDiagnosticClass::EscapesWorkspace => "application path escapes the workspace",
        FilesystemDiagnosticClass::InterruptedStaging => "staged output could not be published",
        FilesystemDiagnosticClass::NotFound => "required application input is missing",
    }
}

#[cfg(test)]
mod tests {
    use riffdb_contract_compiler::{CompilerDiagnosticCode, compile_contract_source};
    use riffdb_query_compiler::PlannerDiagnosticCode;
    use riffdb_query_module::{
        NamedQuerySource, QueryModule, QueryModuleCandidate, QueryModuleName, QueryModuleVersion,
    };

    use super::*;

    const CONTRACT: &str = include_str!("../../../examples/app-baseline/contracts/ticketdesk.riff");
    const ORDINARY_QUERY_PLAN_CODES: [PlannerDiagnosticCode; 11] = [
        PlannerDiagnosticCode::TypeMismatch,
        PlannerDiagnosticCode::NonLocal,
        PlannerDiagnosticCode::Unindexed,
        PlannerDiagnosticCode::Unordered,
        PlannerDiagnosticCode::Unbounded,
        PlannerDiagnosticCode::Cardinality,
        PlannerDiagnosticCode::OperationalFamilyRequired,
        PlannerDiagnosticCode::ExactTextProvider,
        PlannerDiagnosticCode::CostCeilingExceeded,
        PlannerDiagnosticCode::CandidateInvalid,
        PlannerDiagnosticCode::LongPatternInvalid,
    ];

    fn help_names_concrete_repair(help: &str) -> bool {
        let first_word = help
            .split_ascii_whitespace()
            .next()
            .unwrap_or_default()
            .trim_end_matches(',');
        matches!(
            first_word,
            "add"
                | "assign"
                | "begin"
                | "bind"
                | "compile"
                | "construct"
                | "declare"
                | "derive"
                | "do"
                | "express"
                | "keep"
                | "make"
                | "map"
                | "name"
                | "order"
                | "pass"
                | "preserve"
                | "read"
                | "reduce"
                | "replace"
                | "reference"
                | "remove"
                | "rename"
                | "retain"
                | "shorten"
                | "start"
                | "use"
                | "wait"
                | "write"
        )
    }

    #[test]
    fn ordinary_contract_and_query_plan_codes_all_name_a_concrete_repair() {
        for code in CompilerDiagnosticCode::ALL {
            let help = contract_semantic_help(code)
                .unwrap_or_else(|| panic!("{} has no authoring help", code.as_str()));
            assert!(
                help_names_concrete_repair(help),
                "{} help does not name a concrete repair: {help}",
                code.as_str()
            );
        }

        for code in ORDINARY_QUERY_PLAN_CODES {
            let help = query_plan_help(code);
            assert!(
                help_names_concrete_repair(help),
                "{} help does not name a concrete repair: {help}",
                code.as_str()
            );
        }
    }

    #[test]
    fn bounded_limit_syntax_repair_survives_the_authoring_boundary() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let query = r#"
query Bad($organization_id: Organization.organization_id, $limit: Limit = 10) {
    many tickets from Ticket
        where organization_id == $organization_id
        order by ticket_id asc
        take $limit
    return Found { tickets: tickets { ticket_id } }
    outcomes Found
}
"#;
        let error = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("diagnostic").expect("name"),
                QueryModuleVersion::new(1).expect("version"),
                vec![NamedQuerySource::new("Bad", query).expect("query")],
            )
            .expect("candidate"),
            &bundle,
        )
        .expect_err("an unbounded Limit source must reject");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/bad.riffq").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QS003");
        assert!(
            diagnostic
                .help()
                .is_some_and(|help| help.contains("Limit<MAX>"))
        );
    }

    #[test]
    fn reserved_module_name_diagnostic_names_the_module_at_its_manifest_span() {
        let manifest = "{\n  \"query_modules\": [\n    { \"name\": \"riffdb_shop\" }\n  ]\n}\n";
        let start = u32::try_from(manifest.find("riffdb_shop").expect("name")).expect("offset");
        let diagnostics = AuthoringDiagnostics::from_query_module_name(
            AuthoringSourcePath::new("riffdb.application.json").expect("path"),
            "riffdb_shop",
            Some((start, start + 11)),
            QueryModuleErrorKind::InvalidName,
        )
        .expect("diagnostics")
        .with_source_snapshot(manifest)
        .expect("snapshot");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QM001");
        assert_eq!(diagnostic.symbol_path(), ["riffdb_shop".to_owned()]);
        assert!(diagnostic.help().is_some_and(|help| {
            help.contains("`riffdb_` MCP tool namespace is reserved")
                && help.contains("riffdb application lock --write")
        }));
        let rendered = diagnostics.render_human().expect("render");
        assert!(
            rendered.contains("  --> riffdb.application.json:3:16\n  symbol: riffdb_shop\n"),
            "{rendered}"
        );
    }

    #[test]
    fn missing_payload_comma_diagnostic_names_the_exact_separator() {
        let source = r#"
contract MissingComma version 1 {
  entity Item { key (scope: string<8>, item_id: uuid) field name: string<32> }
  aggregate Items { root Item partition_by scope conflict_key (scope, item_id) }
  command CreateItem {
    input request_key: string<32>
    input scope: string<8>
    input item_id: uuid
    input name: string<32>
    idempotency_key request_key
    create Item(scope, item_id) as item else Exists {}
    set item.name = name
    return Created { first: item second: item }
  }
}
"#;
        let error = compile_contract_source(source).expect_err("comma is required");
        let diagnostics = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-S004");
        assert!(
            diagnostic
                .help()
                .is_some_and(|help| help.contains("insert `,`"))
        );
    }

    #[test]
    fn non_comma_unexpected_token_keeps_v1_help_and_supplies_current_help() {
        let error = compile_contract_source("contract SafeApp version 1 { SECRET_VALUE }\n")
            .expect_err("unknown declaration is invalid syntax");
        let diagnostics = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-S004");
        assert!(!diagnostic.help().unwrap().contains("grammar-version-1"));
        assert!(
            diagnostics
                .render_json()
                .unwrap()
                .contains("use the grammar-version-1 spelling shown in the language reference")
        );
        assert!(
            !diagnostics
                .render_json_v2()
                .unwrap()
                .contains("SECRET_VALUE")
        );
    }

    #[test]
    fn reserved_keyword_in_field_or_input_position_explains_keyword_collision() {
        for (keyword, source) in [
            (
                "version",
                "contract Skills version 1 {\n  entity Skill {\n    key(id: uuid)\n    field version: string<32>\n  }\n}\n",
            ),
            (
                "source",
                "contract Skills version 1 {\n  entity Skill {\n    key(id: uuid)\n    field source: string<64>\n  }\n}\n",
            ),
            (
                "version",
                "contract Skills version 1 {\n  entity Skill {\n    key(version: uuid)\n  }\n}\n",
            ),
            (
                "version",
                "contract Skills version 1 {\n  entity Skill {\n    key(id: uuid)\n    field label: string<32>\n  }\n  command RegisterSkill {\n    input id: uuid\n    input version: string<32>\n    create skill = Skill(id: input.id, label: input.version) else AlreadyExists {}\n    return Created {}\n  }\n}\n",
            ),
        ] {
            let error = compile_contract_source(source)
                .expect_err("reserved keyword in identifier position");
            let diagnostics = AuthoringDiagnostics::from_contract(
                AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
                &error,
            )
            .expect("diagnostics");
            let diagnostic = &diagnostics.as_slice()[0];
            assert_eq!(diagnostic.code().as_str(), "RDB-S004");
            let help = diagnostic.help().expect("reserved keyword help");
            assert!(
                help.contains(&format!("`{keyword}` is a reserved keyword")),
                "expected reserved keyword help for {keyword}, got: {help} (found={:?}, expected={:?})",
                diagnostic.found,
                diagnostic.expected,
            );
        }
    }

    #[test]
    fn query_name_mismatch_names_the_exact_manifest_source_repair() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let source = r#"
query Actual($organization_id: Organization.organization_id) {
    one organization from Organization
        where organization_id == $organization_id
        else NotFound
    return Found { organization: organization { organization_id } }
    outcomes Found | NotFound
}
"#;
        let error = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("diagnostic").expect("name"),
                QueryModuleVersion::new(1).expect("version"),
                vec![NamedQuerySource::new("Expected", source).expect("query")],
            )
            .expect("candidate"),
            &bundle,
        )
        .expect_err("declared and manifest names differ");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/actual.riffq").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QM004");
        assert!(
            diagnostic
                .help()
                .is_some_and(|help| help.contains("manifest query name exactly equal"))
        );
    }

    /// A bounded query over the result-byte ceiling must be reported as a
    /// limit to reduce, not as a missing bound, and must quote the charged
    /// amount and the ceiling.
    ///
    /// Without both numbers an author is told only that "some ceiling" was
    /// exceeded and has to rediscover the ratio by trial compilation. With
    /// them the correction is arithmetic. The numbers are schema-derived, so
    /// this still echoes nothing from the query source.
    #[test]
    fn a_bounded_query_over_the_result_ceiling_reports_the_charge_and_the_ceiling() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let copies = (0..40)
            .map(|index| format!("copy_{index}: tickets {{ title }}"))
            .collect::<Vec<_>>()
            .join("\n        ");
        let query = format!(
            "query Huge(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
    $status: TicketStatus
) {{
    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
          && status == $status
        order by ticket_id asc
        take 499
    return Found {{
        {copies}
    }}
    outcomes Found
}}
// SECRET_VALUE_MUST_NOT_APPEAR
"
        );
        let error = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("diagnostic").expect("name"),
                QueryModuleVersion::new(1).expect("version"),
                vec![NamedQuerySource::new("Huge", &query).expect("query")],
            )
            .expect("candidate"),
            &bundle,
        )
        .expect_err("ceiling");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/huge.riffq").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QP010");
        assert_eq!(diagnostic.cause(), AuthoringCause::LimitExceeded);
        assert!(diagnostic.fixes().contains(&AuthoringFix::ReduceInput));
        assert!(diagnostic.summary().contains("encoded_result_bytes"));
        assert!(diagnostic.summary().contains("4194304"));

        for rendered in [
            diagnostics.render_human().expect("human"),
            diagnostics.render_json().expect("JSON"),
        ] {
            assert!(rendered.contains("4194304"));
            assert!(!rendered.contains("SECRET_VALUE_MUST_NOT_APPEAR"));
            assert!(!rendered.contains("$organization_id"));
        }
    }

    #[test]
    fn query_planner_diagnostic_retains_original_span_and_never_echoes_values() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let query = r#"
query Bad($organization_id: Organization.organization_id, $title: Ticket.title) {
    many tickets from Ticket
        where organization_id == $organization_id && title == $title
        order by updated_at desc
        take 10
    return Found { tickets: tickets { ticket_id } }
    outcomes Found
}
// SECRET_VALUE_MUST_NOT_APPEAR
"#;
        let error = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("diagnostic").expect("name"),
                QueryModuleVersion::new(1).expect("version"),
                vec![NamedQuerySource::new("Bad", query).expect("query")],
            )
            .expect("candidate"),
            &bundle,
        )
        .expect_err("unindexed");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/bad.riffq").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QP003");
        assert!(
            diagnostic
                .help()
                .is_some_and(|help| help.contains("declare the suggested bounded index"))
        );
        assert_eq!(diagnostic.cause(), AuthoringCause::MissingIndex);
        assert!(
            diagnostic
                .span()
                .is_some_and(|span| span.start() < span.end())
        );
        assert_eq!(diagnostic.symbol_path(), &["Bad", "Ticket"]);
        for rendered in [
            diagnostics.render_human().expect("human"),
            diagnostics.render_json().expect("JSON"),
        ] {
            assert!(!rendered.contains("SECRET_VALUE_MUST_NOT_APPEAR"));
            assert!(!rendered.contains("$organization_id"));
            assert!(!rendered.contains("title == "));
        }
    }

    #[test]
    fn operational_query_without_a_safe_index_fails_closed_through_the_module_compiler() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let query = r#"
query Operational($organization_id: Organization.organization_id, $title: Ticket.title?) {
    many tickets from Ticket
        where organization_id == $organization_id && when $title { title == $title }
        order by updated_at desc
        take 10
    return Found { tickets: tickets { ticket_id } }
    outcomes Found
}
"#;
        let error = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("diagnostic").expect("name"),
                QueryModuleVersion::new(1).expect("version"),
                vec![NamedQuerySource::new("Operational", query).expect("query")],
            )
            .expect("candidate"),
            &bundle,
        )
        .expect_err("operational module must reject an unindexed family");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/operational.riffq").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QP003");
        assert_eq!(diagnostic.cause(), AuthoringCause::MissingIndex);
        assert_eq!(diagnostic.fixes(), &[AuthoringFix::AddIndex]);
        assert!(
            diagnostic
                .span()
                .is_some_and(|span| span.start() < span.end())
        );
    }

    #[test]
    fn contract_diagnostics_are_source_spanned_and_json_is_closed() {
        let error = compile_contract_source(
            "contract Broken version 1 { entity Item { key (id: uuid) } SECRET_VALUE }",
        )
        .expect_err("invalid contract");
        let diagnostics = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let rendered = diagnostics.render_json().expect("JSON");
        let value: serde_json::Value = serde_json::from_str(&rendered).expect("parse");

        assert_eq!(value["version"], 1);
        assert!(value["diagnostics"][0]["span"]["end"].as_u64().is_some());
        assert!(!rendered.contains("SECRET_VALUE"));
        assert!(!rendered.contains("entity Item"));
        // The shape is closed, so a member added here is a deliberate change:
        // `help` carries the compiler's static corrective guidance, which was
        // previously computed and shown only on the MCP surface.
        assert_eq!(
            value["diagnostics"][0].as_object().expect("object").len(),
            11
        );
        assert!(
            value["diagnostics"][0]
                .as_object()
                .expect("object")
                .contains_key("help")
        );
    }

    #[test]
    fn a_contract_diagnostic_carries_the_compilers_corrective_guidance() {
        // The guidance already existed on CompilerDiagnosticCode and reached
        // only the MCP surface; the CLI showed a cause and a fix code with no
        // statement of what a working contract would look like.
        let source = r"
contract Orders version 1 {
  entity Product {
    key (tenant_id: uuid, product_id: uuid)
    field stock: u64
    delete_policy no_inbound
  }
  entity Reservation {
    key (tenant_id: uuid, product_id: uuid, reservation_id: uuid)
    field quantity: u64
    index by_parent (tenant_id, product_id, reservation_id)
    reference reservation_parent (tenant_id, product_id) -> Product(tenant_id, product_id)
    delete_policy no_inbound
  }
  aggregate ProductData {
    root Product
    child Reservation
    partition_by tenant_id
    conflict_key (tenant_id, product_id)
  }
}
";
        let error = riffdb_contract_compiler::compile_contract_source(source)
            .expect_err("the deletion policy cannot be proved");
        let diagnostics = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let human = diagnostics.render_human().expect("human");
        assert!(human.contains("RDB-C045"), "{human}");
        assert!(human.contains("  help: "), "{human}");
        assert!(human.contains("cascade every bounded inbound"), "{human}");
    }

    #[test]
    fn a_member_below_its_minimum_is_not_reported_as_an_exceeded_bound() {
        // `query_modules: []` reported RDB-AS008 with `reduce_input`, which is
        // the opposite of the required correction.
        let diagnostics = AuthoringDiagnostics::from_application_source(
            AuthoringSourcePath::new("riffdb.application.json").expect("path"),
            ApplicationSourceErrorKind::MissingRequiredEntry,
        )
        .expect("diagnostics");
        let human = diagnostics.render_human().expect("human");
        assert!(human.contains("RDB-AS011"), "{human}");
        assert!(human.contains("supply_required_entry"), "{human}");
        assert!(!human.contains("reduce_input"), "{human}");
    }

    #[test]
    fn an_invalid_member_is_named_when_the_parser_knows_it() {
        let diagnostics = AuthoringDiagnostics::from_application_source_member(
            AuthoringSourcePath::new("riffdb.application.json").expect("path"),
            ApplicationSourceErrorKind::InvalidShape,
            Some("python"),
        )
        .expect("diagnostics");
        assert!(
            diagnostics
                .render_human()
                .expect("human")
                .contains("at member `python`"),
            "the rejected member must be named"
        );
    }

    #[test]
    fn cross_partition_diagnostic_names_the_one_remaining_model_correction() {
        // ADR-0170 admits two mutation aggregates that share a partition route,
        // so the rejection this exercises is now the cross-*partition* one:
        // `Inventory` is keyed by `warehouse_id` and derives a different route.
        let source = r#"
contract Orders version 1 {
  entity PurchaseOrder { key (store_id: uuid, order_id: uuid) }
  entity Inventory { key (warehouse_id: uuid, product_id: uuid) field available: i64 }
  aggregate OrdersRoot {
    root PurchaseOrder
    partition_by store_id
    conflict_key (store_id, order_id)
  }
  aggregate InventoryRoot {
    root Inventory
    partition_by warehouse_id
    conflict_key (warehouse_id, product_id)
  }
  command Reserve {
    input request_key: string<128>
    input store_id: uuid
    input warehouse_id: uuid
    input order_id: uuid
    input product_id: uuid
    idempotency_key request_key
    mutate PurchaseOrder(store_id, order_id) as purchase else OrderMissing {}
    mutate Inventory(warehouse_id, product_id) as inventory else InventoryMissing {}
    set inventory.available = inventory.available - 1
    return Reserved { purchase: purchase, inventory: inventory }
  }
}
"#;
        let error = compile_contract_source(source).expect_err("two partition routes reject");
        let diagnostics = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = diagnostics
            .as_slice()
            .iter()
            .find(|diagnostic| diagnostic.code().as_str() == "RDB-C017")
            .expect("cross-aggregate diagnostic");
        let expected_start = source
            .find("Inventory(warehouse_id")
            .expect("second mutation");

        assert_eq!(diagnostic.cause(), AuthoringCause::NonLocal);
        assert_eq!(
            diagnostic.summary(),
            "atomic command writes derive different partition routes"
        );
        assert_eq!(
            diagnostic.span().map(|span| (span.start(), span.end())),
            Some((
                u32::try_from(expected_start).expect("start"),
                u32::try_from(expected_start + "Inventory".len()).expect("end")
            ))
        );
        assert_eq!(
            diagnostic.fixes(),
            // ADR-0170: writing two aggregate roots on one route is admitted,
            // so `model_one_mutation_aggregate` is no longer a correction this
            // code can ask for. The fixture above genuinely crosses partitions
            // (`store_id` against `warehouse_id`), which is what still fires.
            &[AuthoringFix::SupplyPartitionRoute]
        );
        assert!(
            diagnostics
                .render_human()
                .expect("human")
                .contains("fixes: supply_partition_route")
        );
    }

    // req: SAFE-004
    #[test]
    fn relationship_diagnostic_names_the_exact_proof_and_its_safe_correction() {
        let source = r#"
contract Blog version 1 {
  entity Site { key (site_id: uuid) }
  entity Author { key (site_id: uuid, author_id: uuid) }
  entity Post {
    key (site_id: uuid, post_id: uuid)
    field author_id: uuid
    reference author_ref (site_id, author_id) -> Author(site_id, author_id)
  }
  aggregate SiteRoot {
    root Site
    child Author
    child Post
    partition_by site_id
    conflict_key (site_id)
  }
  command CreatePost {
    input request_key: string<128>
    input site_id: uuid
    input author_id: uuid
    input post_id: uuid
    idempotency_key request_key
    read Author(site_id, author_id) as author
      else AuthorMissing { author_id: author_id }
    create Post(site_id, post_id) as post
      else PostExists { post_id: post_id }
    set post.author_id = author.author_id
    return Created { post: post }
  }
}
"#;
        let error = compile_contract_source(source).expect_err("expression drift rejects");
        let diagnostics = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = diagnostics
            .as_slice()
            .iter()
            .find(|diagnostic| diagnostic.code().as_str() == "RDB-C024")
            .expect("relationship diagnostic");
        let expected_start = source.find("author_ref").expect("relationship name");

        assert_eq!(diagnostic.cause(), AuthoringCause::MissingRelationshipProof);
        assert_eq!(
            diagnostic.summary(),
            "relationship proof must read the exact target before mutation and reuse the same key expressions"
        );
        assert_eq!(
            diagnostic.span().map(|span| (span.start(), span.end())),
            Some((
                u32::try_from(expected_start).expect("start"),
                u32::try_from(expected_start + "author_ref".len()).expect("end")
            ))
        );
        assert_eq!(diagnostic.fixes(), &[AuthoringFix::ProveRelationshipTarget]);
        assert!(
            diagnostics
                .render_human()
                .expect("human")
                .contains("fixes: prove_relationship_target")
        );

        let corrected = source.replace(
            "set post.author_id = author.author_id",
            "set post.author_id = author_id",
        );
        compile_contract_source(&corrected).expect("exact key expression reuse compiles");
    }

    #[test]
    fn diagnostic_paths_are_bounded_and_cannot_escape() {
        for path in ["", "../secret", "/etc/passwd", "a//b", "a\\b"] {
            assert!(AuthoringSourcePath::new(path).is_err(), "{path}");
        }
        assert!(AuthoringSourcePath::new("riffdb/queries/page.riffq").is_ok());
    }

    #[test]
    fn python_name_collision_is_source_spanned_and_closed() {
        let diagnostics = AuthoringDiagnostics::python_name_collision(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            (41, 47),
            vec![
                "entity".to_owned(),
                "Item".to_owned(),
                "field".to_owned(),
                "class_".to_owned(),
            ],
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-GEN001");
        assert_eq!(diagnostic.stage(), AuthoringStage::Generation);
        assert_eq!(diagnostic.cause(), AuthoringCause::GenerationFailure);
        assert_eq!(
            diagnostic.span().map(|span| (span.start(), span.end())),
            Some((41, 47))
        );
        assert_eq!(
            diagnostic.symbol_path(),
            &["entity", "Item", "field", "class_"]
        );
        assert_eq!(diagnostic.fixes(), &[AuthoringFix::CorrectSymbol]);
    }

    // req: OQ-118
    #[test]
    fn application_refusal_rendering_contains_only_the_three_closed_classes() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let query = r#"query TicketComments(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
    $status: TicketStatus,
) {
    many tickets from Ticket
        where organization_id == $organization_id
            && project_id == $project_id
            && status == $status
        order by ticket_id asc
        take 9000
    many comments from Comment
        for each ticket in tickets
        where organization_id == $organization_id
            && ticket_id == ticket.ticket_id
        order by created_at asc, comment_id asc
        take 8 per ticket
    return Found {
        tickets: tickets {
            ticket_id
            comments: comments { comment_id created_at }
        }
    }
    outcomes Found
}"#;
        let candidate = QueryModuleCandidate::new(
            QueryModuleName::new("refusal_probe").expect("module name"),
            QueryModuleVersion::new(1).expect("module version"),
            vec![NamedQuerySource::new("TicketComments", query).expect("query")],
        )
        .expect("candidate");
        let error = QueryModule::compile(candidate, &bundle).expect_err("product refuses");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/ticket_comments.riffq").expect("path"),
            &error,
        )
        .expect("authoring diagnostics");
        let human = diagnostics.render_refusals_human().expect("human refusals");
        let json = diagnostics.render_refusals_json().expect("JSON refusals");
        assert_eq!(
            human,
            "operational refusal: operator=expansion cardinality=bounded_collection partition=same_partition\n"
        );
        assert_eq!(
            json,
            "{\"refusals\":[{\"cardinality_class\":\"bounded_collection\",\"operator_kind\":\"expansion\",\"partition_class\":\"same_partition\"}],\"schema\":\"riffdb-operational-refusal-classes/v1\"}\n"
        );
        for forbidden in [
            "TicketComments",
            "Ticket",
            "Comment",
            "organization_id",
            "refusal_probe",
            "9000",
        ] {
            assert!(!human.contains(forbidden));
            assert!(!json.contains(forbidden));
        }
    }

    // req: DX-004, DX-005, DX-012, DX-016, DX-017, DX-021
    #[test]
    fn unreferenced_role_operations_and_syntax_hints_name_actionable_repairs() {
        let diagnostics = AuthoringDiagnostics::unreferenced_role_operations(
            AuthoringSourcePath::new("riffdb.application.json").expect("path"),
            &["CreateItem".to_owned()],
            &["ListItems".to_owned()],
        )
        .expect("unreferenced role diagnostics");
        let slice = diagnostics.as_slice();
        assert_eq!(slice.len(), 2);
        assert_eq!(slice[0].code().as_str(), "RDB-AR011");
        assert!(slice[0].summary().contains("CreateItem"));
        assert!(slice[0].help().is_some_and(
            |help| help.contains("commands") && help.contains("riffdb.application.json")
        ));
        assert_eq!(slice[1].code().as_str(), "RDB-AR011");
        assert!(slice[1].summary().contains("ListItems"));
        assert!(slice[1].help().is_some_and(
            |help| help.contains("queries") && help.contains("riffdb.application.json")
        ));
        let ambiguous = AuthoringDiagnostics::ambiguous_manifest_sync_role(
            AuthoringSourcePath::new("riffdb.application.json").expect("path"),
            &["admin".to_owned(), "member".to_owned()],
        )
        .expect("ambiguous sync role diagnostics");
        assert_eq!(ambiguous.as_slice()[0].code().as_str(), "RDB-AR012");
        assert!(ambiguous.as_slice()[0].summary().contains("--sync-role"));

        let missing_version =
            compile_contract_source("contract MissingVersion { }\n").expect_err("missing version");
        let version_diag = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &missing_version,
        )
        .expect("diagnostics");
        assert!(
            version_diag.as_slice()[0]
                .help()
                .is_some_and(|help| help.contains("version <N>"))
        );

        let missing_bound = compile_contract_source(
            "contract MissingBound version 1 { entity Item { key (id: uuid) field title: string } }\n",
        )
        .expect_err("unbounded string");
        let bound_diag = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &missing_bound,
        )
        .expect("diagnostics");
        assert!(
            bound_diag.as_slice()[0]
                .help()
                .is_some_and(|help| help.contains("string<120>"))
        );

        let unguarded_set = compile_contract_source(concat!(
            "contract UnguardedWrite version 1 {\n",
            "  entity Stock { key (id: uuid) field available: u64 }\n",
            "  aggregate StockRoot { root Stock partition_by id conflict_key (id) }\n",
            "  command Deduct {\n",
            "    input idempotency_key: uuid\n",
            "    input id: uuid\n",
            "    input next_available: u64\n",
            "    idempotency_key idempotency_key\n",
            "    mutate Stock(id) as stock else Missing {}\n",
            "    require EnoughStock: stock.available >= next_available else Insufficient {}\n",
            "    set stock.available = next_available\n",
            "    return Updated {}\n",
            "  }\n",
            "}\n",
        ))
        .expect_err("unguarded set without checked_by");
        let unguarded_diag = AuthoringDiagnostics::from_contract(
            AuthoringSourcePath::new("riffdb/contract.riff").expect("path"),
            &unguarded_set,
        )
        .expect("diagnostics");
        assert_eq!(unguarded_diag.as_slice()[0].code().as_str(), "RDB-C048");
        assert!(unguarded_diag.as_slice()[0].help().is_some_and(|help| {
            help.contains("set binding.field = <expr> checked_by <RequirementName>")
                && help.contains("overwrite binding.field = <expr>")
        }));
    }

    #[test]
    fn operational_family_and_cardinality_diagnostics_name_authoring_repairs() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let query = r#"
query Mixed(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
    $status: TicketStatus?
) {
    many tickets from Ticket
        where organization_id == $organization_id
          && project_id == $project_id
          && when $status { status == "Open" }
        order by ticket_id asc
        take 25
    return Found { tickets: tickets { ticket_id } }
    outcomes Found
}
"#;
        let error = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("diagnostic").expect("name"),
                QueryModuleVersion::new(1).expect("version"),
                vec![NamedQuerySource::new("Mixed", query).expect("query")],
            )
            .expect("candidate"),
            &bundle,
        )
        .expect_err("presence guard without guarded parameter requires operational family repair");
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/mixed.riffq").expect("path"),
            &error,
        )
        .expect("diagnostics");
        let diagnostic = &diagnostics.as_slice()[0];

        assert_eq!(diagnostic.code().as_str(), "RDB-QP008");
        assert_eq!(diagnostic.cause(), AuthoringCause::InvalidSyntax);
        assert_eq!(diagnostic.fixes(), &[AuthoringFix::UseLanguageReference]);
        assert!(diagnostic.help().is_some_and(|help| {
            help.contains("when $param { field == $param }")
                && help.contains("order by $order { ... }")
        }));
        assert!(
            query_plan_help(PlannerDiagnosticCode::Cardinality)
                .contains("in distinct(binding.field)")
        );
    }
    // req: DX-005, DX-012, ID-005
    #[test]
    fn exact_snapshot_human_locations_and_v1_compatibility() {
        let source = "// α😀\r\ncontract Test nope 1 {}";
        let error = riffdb_contract_compiler::compile_contract_source(source).unwrap_err();
        let path = AuthoringSourcePath::new("riffdb/contract.riff").unwrap();
        let legacy = AuthoringDiagnostics::from_contract(path, &error).unwrap();
        let v1 = legacy.render_json().unwrap();
        let mapped = legacy.with_source_snapshot(source).unwrap();
        assert_eq!(mapped.render_json().unwrap(), v1);
        assert!(
            mapped
                .render_human()
                .unwrap()
                .contains("riffdb/contract.riff:2:15")
        );
    }
    // req: DX-005, DX-012, ID-005
    #[test]
    fn source_span_snapshots_cover_rich_syntax_type_eof_and_guard_guidance() {
        let sources = [
            ("unexpected_identifier", "// α😀\r\ncontract Test nope 1 {}".to_owned()),
            ("unexpected_punctuation", "contract Test version 1 { ) }".to_owned()),
            ("eof", "\tcontract Test version 1 {\n".to_owned()),
            ("unsupported_type", CONTRACT.replace("string<32>", "u32")),
            ("invalid_token", "contract Test version 1 { ; }".to_owned()),
            ("source_limit", " ".repeat(riffdb_contract_syntax::limits::MAX_SOURCE_BYTES + 1)),
            ("token_limit", "true ".repeat(riffdb_contract_syntax::limits::MAX_TOKENS + 1)),
            ("collection_limit", "contract Test version 1 { ".to_owned() + &"entity Item {} ".repeat(riffdb_contract_syntax::limits::MAX_DECLARATION_ITEMS + 1) + "}"),
            ("checked_by", concat!(
            "contract UnguardedWrite version 1 {\n",
            "  entity Stock { key (id: uuid) field available: u64 }\n",
            "  aggregate StockRoot { root Stock partition_by id conflict_key (id) }\n",
            "  command Deduct {\n",
            "    input idempotency_key: uuid\n",
            "    input id: uuid\n",
            "    input next_available: u64\n",
            "    idempotency_key idempotency_key\n",
            "    mutate Stock(id) as stock else Missing {}\n",
            "    require EnoughStock: stock.available >= next_available else Insufficient {}\n",
            "    set stock.available = next_available\n",
            "    return Updated {}\n",
            "  }\n",
            "}\n",
        ).to_owned()),
            ("missing_declaration", "contract Test version 1 { entity Item { field title: string<12> } }".to_owned()),
        ];
        let mut snapshots = Vec::new();
        for (name, mut source) in sources {
            let error = compile_contract_source(&source).expect_err("invalid source");
            let diagnostics = AuthoringDiagnostics::from_contract(
                AuthoringSourcePath::new("riffdb/contract.riff").unwrap(),
                &error,
            )
            .unwrap()
            .with_source_snapshot(&source)
            .unwrap();
            source.clear();
            source.push_str("changed-file-secret-canary");
            let v1: Value = serde_json::from_str(&diagnostics.render_json().unwrap()).unwrap();
            let v2: Value = serde_json::from_str(&diagnostics.render_json_v2().unwrap()).unwrap();
            assert_eq!(v1["version"], 1);
            assert_eq!(v2["version"], 2);
            for (old, new) in v1["diagnostics"]
                .as_array()
                .unwrap()
                .iter()
                .zip(v2["diagnostics"].as_array().unwrap())
            {
                assert_eq!(old["span"], new["span"]);
                assert_eq!(new["location"].is_object(), name != "source_limit");
            }
            let human = diagnostics.render_human().unwrap();
            assert!(!human.contains("grammar-version-1"));
            assert!(!human.contains("changed-file-secret-canary"));
            snapshots.push(json!({"case":name,"v1":v1,"v2":v2,"human":human}));
        }
        let mut query = "// α😀\r\nquery Bad() {\n bogus }".to_owned();
        let error = riffdb_query_module::extract_declared_query_name(&query).unwrap_err();
        query.clear();
        let diagnostics = AuthoringDiagnostics::from_query_module(
            AuthoringSourcePath::new("riffdb/queries/bad.riffq").unwrap(),
            &error,
        )
        .unwrap();
        let v1: Value = serde_json::from_str(&diagnostics.render_json().unwrap()).unwrap();
        let v2: Value = serde_json::from_str(&diagnostics.render_json_v2().unwrap()).unwrap();
        assert!(v2["diagnostics"][0]["location"].is_object());
        snapshots.push(json!({"case":"query_syntax","v1":v1,"v2":v2,"human":diagnostics.render_human().unwrap()}));
        let rendered = serde_json::to_string_pretty(&snapshots).unwrap() + "\n";
        assert_eq!(
            rendered,
            include_str!("../../../fixtures/diagnostics/authoring-v2-snapshots.json")
        );
        let types = &snapshots[3]["v2"]["diagnostics"];
        assert!(
            types
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value["code"] == "RDB-C005"
                    && value["help"].as_str().unwrap().contains("i64 or u64"))
        );
    }
}
