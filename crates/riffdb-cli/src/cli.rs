use std::ffi::OsString;

use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(name = "riffdb", version = env!("CARGO_PKG_VERSION"), disable_help_subcommand = true)]
pub(crate) struct Cli {
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) config: Option<OsString>,
    #[arg(long, global = true, value_name = "HTTP_OR_HTTPS_ENDPOINT")]
    pub(crate) endpoint: Option<String>,
    #[arg(long, global = true, value_name = "DATABASE")]
    pub(crate) database: Option<String>,
    #[arg(long, global = true, value_enum, value_name = "human|json|json-v2")]
    pub(crate) output: Option<OutputMode>,
    #[arg(long, global = true, value_name = "1..10")]
    pub(crate) max_attempts: Option<String>,
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) credential_file: Option<OsString>,
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) tls_trust_root: Option<String>,
    #[arg(long, global = true, value_name = "SERVER_NAME")]
    pub(crate) tls_server_name: Option<String>,
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) tls_client_cert: Option<String>,
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) tls_client_key: Option<String>,
    #[command(subcommand)]
    pub(crate) command: TopLevel,
}

#[derive(Debug, Subcommand)]
pub(crate) enum TopLevel {
    /// Starts the bounded compiler-backed Language Server Protocol service on stdio.
    Lsp,
    /// Starts and manages compiled multi-step durable sagas.
    Saga {
        #[command(subcommand)]
        action: crate::saga::SagaAction,
    },
    /// Inspects the stopped server's protected local outbox destination.
    Outbox {
        #[command(subcommand)]
        command: OutboxCommand,
    },
    /// Summarizes bounded flight-recorder telemetry NDJSON logs from soak and endurance runs.
    Telemetry {
        #[command(subcommand)]
        command: TelemetryCommand,
    },
    /// Issues X.509 v3 CA, SAN-bound server leaf, and optional mTLS client leaf certificates.
    Tls {
        #[command(subcommand)]
        command: TlsCommand,
    },
    /// Initializes RiffDB schema files in a new or existing project.
    Init {
        #[arg(value_name = "APPLICATION")]
        application: Option<String>,
        #[arg(
            long = "generator",
            value_enum,
            default_value = "rust",
            value_name = "rust|go|typescript|python|mcp"
        )]
        generators: Vec<ApplicationGenerator>,
        /// Scaffolds a starter Item entity, CreateItem command, ItemPage query, and application role.
        #[arg(long)]
        starter: bool,
    },
    /// Checks, locks, and installs the configured schema.
    Push {
        /// Accepts one exact compiler-owned successor lock identity.
        #[arg(long, value_name = "64_LOWERCASE_HEX_HASH")]
        accept_lock: Option<String>,
        /// Regenerates configured SDK targets in the same invocation.
        #[arg(long)]
        generate: bool,
        /// Runs online catch-up contract migration through cutover and immediately deploys modules and roles.
        #[arg(long)]
        migrate: bool,
        /// Uses an explicit offline database drain instead of online catch-up migration (`MIG-007`).
        #[arg(long, requires = "migrate")]
        offline: bool,
        /// Protected bearer credential file used exclusively for inline contract migration (`--migrate`).
        #[arg(long, requires = "migrate", value_name = "PATH")]
        migration_credential_file: Option<OsString>,
        /// Provisions or reconciles the named application role during deployment.
        #[arg(long, value_name = "ROLE")]
        provision_role: Option<String>,
        /// Tenant identifier for a tenant-scoped provisioned role.
        #[arg(long, requires = "provision_role", value_name = "TENANT")]
        tenant: Option<String>,
        /// Requested bearer credential lifetime in seconds when provisioning a role.
        #[arg(long, default_value = "2592000", value_name = "SECONDS")]
        lifetime_seconds: String,
        /// Rotates the retained application credential when the lock or role identity changed.
        #[arg(
            long = "replace-role-credential",
            alias = "replace-expired-credential",
            requires = "provision_role"
        )]
        replace_expired_credential: bool,
        /// External directory for per-database deployment state and credentials.
        #[arg(long, value_name = "PATH")]
        deployment_dir: Option<OsString>,
        /// Explicit output path for the provisioned role bearer credential file (mode 0600).
        #[arg(long, requires = "provision_role", value_name = "PATH")]
        credential_output: Option<OsString>,
        /// Target deployment environment override for the provisioned role.
        #[arg(long = "environment", value_name = "ENVIRONMENT")]
        role_environment: Option<String>,
    },
    /// Checks application sources, refreshes lock and generated bindings, or enforces exact lock parity (`--locked`).
    Check {
        /// Path to the symbolic application manifest (`riffdb.application.json`).
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        /// Verifies that the existing lock and generated bindings match sources without writing files.
        #[arg(long, conflicts_with = "source_only")]
        locked: bool,
        /// Compiles sources and roles without checking or updating the lock and generated bindings.
        #[arg(long, conflicts_with = "locked")]
        source_only: bool,
        /// Discovers `riffdb/queries/*.riffq` and grants new operations to the target role before locking.
        #[arg(long, conflicts_with = "locked")]
        sync_manifest: bool,
        /// Explicit role name in `riffdb.application.json` to receive newly discovered operations.
        #[arg(long, value_name = "ROLE", conflicts_with = "locked")]
        sync_role: Option<String>,
    },
    /// Regenerates configured SDK targets from the exact project lock.
    Generate {
        /// Discovers `riffdb/queries/*.riffq` and grants new operations to the target role before locking.
        #[arg(long)]
        sync_manifest: bool,
        /// Explicit role name in `riffdb.application.json` to receive newly discovered operations.
        #[arg(long, value_name = "ROLE")]
        sync_role: Option<String>,
    },
    /// Installs repository-local generated agent guidance and MCP configuration.
    Agent {
        #[command(subcommand)]
        command: AgentCommand,
    },
    /// Reports the configured local and installed schema identities.
    Status,
    /// Reports the bounded installed-versus-local schema difference.
    Diff,
    /// Runs the existing staged migration path for the configured schema.
    Migrate {
        #[command(subcommand)]
        command: ProjectMigrationCommand,
    },
    /// Creates a deterministic application-first RiffDB repository.
    New {
        #[arg(value_name = "APPLICATION")]
        application: String,
        #[arg(
            long,
            value_enum,
            default_value = "rust",
            value_name = "rust|go|typescript|python"
        )]
        language: ApplicationLanguage,
        #[arg(long, value_name = "DIRECTORY")]
        directory: Option<OsString>,
    },
    /// Validates and regenerates an exact application package.
    Application {
        #[command(subcommand)]
        command: ApplicationCommand,
    },
    /// Inspects exact local contract migration artifacts.
    Migration {
        #[command(subcommand)]
        command: MigrationCommand,
    },
    /// Starts or inspects the bounded local symbolic development workflow.
    Dev {
        #[command(subcommand)]
        command: Option<DevSubcommand>,
        #[arg(long, default_value = "application", value_name = "ROLE_PRESET")]
        role: String,
        /// Explicit tenant identifier when binding a tenant-scoped role in local development.
        #[arg(long, value_name = "TENANT_ID")]
        tenant: Option<String>,
        #[arg(long)]
        watch: bool,
        /// Runs the repository's generated application against the local server.
        #[arg(long, conflicts_with_all = ["watch", "exec", "acceptance"])]
        run: bool,
        /// Runs an arbitrary command against the ephemeral local server and tears down on exit.
        #[arg(long, value_name = "COMMAND", conflicts_with_all = ["watch", "run", "acceptance"])]
        exec: Option<String>,
        /// Repository-relative Go main-package directory used by `--run`.
        #[arg(long, value_name = "PATH", requires = "run")]
        go_runner_package: Option<OsString>,
        #[arg(long)]
        seed: bool,
        #[arg(long, value_name = "DIRECTORY")]
        seed_dir: Option<OsString>,
        #[arg(long, default_value = "8", value_name = "1..8")]
        seed_concurrency: String,
        /// Resets disposable local development state under `.riffdb/dev` before starting.
        #[arg(long)]
        reset: bool,
        /// Discovers `riffdb/queries/*.riffq` and grants new operations to the target role before starting.
        #[arg(long)]
        sync_manifest: bool,
        /// Explicit role name in `riffdb.application.json` to receive newly discovered operations.
        #[arg(long, value_name = "ROLE")]
        sync_role: Option<String>,
        #[arg(long, hide = true)]
        acceptance: bool,
    },
    Contract {
        #[command(subcommand)]
        command: ContractCommand,
    },
    Command {
        #[command(subcommand)]
        command: CommandCommand,
    },
    Entity {
        #[command(subcommand)]
        command: EntityCommand,
    },
    Commit {
        #[command(subcommand)]
        command: CommitCommand,
    },
    /// Describes and reads partitioned domain events.
    Event {
        #[command(subcommand)]
        command: EventCommand,
    },
    /// Consumes and resolves contextual agent work through generated identities.
    Contextual {
        #[command(subcommand)]
        command: ContextualCommand,
    },
    Projection {
        #[command(subcommand)]
        command: ProjectionCommand,
    },
    Query {
        #[command(subcommand)]
        command: QueryCommand,
    },
    /// Checks, describes, binds, or revokes an exact symbolic application role.
    Role {
        #[command(subcommand)]
        command: RoleCommand,
    },
    Capability {
        #[command(subcommand)]
        command: CapabilityCommand,
    },
    /// Manages audited follower retention policy and permanent primary fencing.
    Follower {
        #[command(subcommand)]
        command: FollowerCommand,
    },
    /// Operator only: the control plane's membership and replicated policy
    /// (ADR-0387 decision 12). Every change is served by the control-plane
    /// leader and audited, except `promote` on a leader whose database is a
    /// follower, which records the operator on its promotion receipt instead;
    /// none names an epoch, term or vote.
    Cluster {
        #[command(subcommand)]
        command: ClusterCommand,
    },
    Server {
        #[command(subcommand)]
        command: ServerCommand,
    },
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    /// Exports one authorized symbolic application snapshot as canonical JSONL pages.
    Export {
        #[command(subcommand)]
        command: ExportCommand,
    },
    /// Reconstitutes one empty not-ready database from an exact portability export.
    Reimport {
        #[command(subcommand)]
        command: ReimportCommand,
    },
    /// Inspects, validates, restores or compacts one database's storage.
    Storage {
        #[command(subcommand)]
        command: StorageCommand,
    },
    /// Offline exclusive retention maintenance on a closed database file.
    Retention {
        #[command(subcommand)]
        command: RetentionCommand,
    },
    Demo {
        #[command(subcommand)]
        command: DemoCommand,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Subcommand)]
pub(crate) enum DevSubcommand {
    /// Prints a concise status summary of the running local `riffdb dev` session.
    Status,
    /// Prints a detailed developer view of the running local `riffdb dev` session, schema, operations, and projections.
    Inspect,
}

#[derive(Debug, Subcommand)]
pub(crate) enum AgentCommand {
    /// Installs or verifies the exact repository-local agent rails.
    Init,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ProjectMigrationCommand {
    /// Prints the exact read-only migration plan for the project lock.
    Plan,
    /// Runs one read-only server preflight for the exact project migration.
    Check {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: String,
        #[arg(long, value_name = "64_LOWERCASE_HEX_HASH")]
        migration_hash: Option<String>,
    },
    /// Applies one exact project migration after hash confirmation.
    Apply {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: String,
        #[arg(long, value_name = "64_LOWERCASE_HEX_HASH")]
        confirm_apply: String,
        /// Uses an explicit offline database drain instead of online catch-up migration (`MIG-007`).
        #[arg(long)]
        offline: bool,
    },
    /// Runs online catch-up migration (waiting through cutover by default) for the exact project migration.
    Up {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
        /// Waits for migration completion and streams bounded live progress (default unless --detach).
        #[arg(long, conflicts_with = "detach")]
        wait: bool,
        /// Returns immediately after durable migration acceptance without waiting for cutover.
        #[arg(long, conflicts_with = "wait")]
        detach: bool,
        /// Uses an explicit offline database drain instead of online catch-up migration (`MIG-007`).
        #[arg(long)]
        offline: bool,
    },
    /// Observes the active/latest (or explicit `--operation-id`) project migration with live progress.
    Status {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Pauses an active online project migration between bounded batches (`MIG-024`).
    Pause {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Resumes a paused online project migration from the last committed journal batch (`MIG-024`).
    Resume {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Aborts an active or paused online project migration cleanly (`MIG-024`).
    Abort {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Observes one caller-stable project migration operation.
    Operation {
        #[arg(value_name = "UUIDV7")]
        operation_id: String,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum ExportScope {
    /// Apply the current application role's row and field policy.
    Principal,
    /// Use explicit whole-application export authority.
    Whole,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ExportCommand {
    /// Starts or exactly replays one immutable snapshot export.
    Start {
        #[arg(long, value_name = "CONTRACT_LINEAGE")]
        lineage: String,
        #[arg(long, value_enum, value_name = "principal|whole")]
        scope: ExportScope,
        #[arg(long)]
        entities: bool,
        #[arg(long)]
        events: bool,
        #[arg(long)]
        provenance: bool,
        #[arg(long)]
        public_audit: bool,
        #[arg(long, default_value = "3600", value_name = "60..86400")]
        lease_seconds: String,
        #[arg(long, value_name = "UUID_V7")]
        operation_id: Option<String>,
        /// Starts a portability-intent export bound to this exact canonical manifest.
        #[arg(long, value_name = "PORTABILITY_MANIFEST_JSON")]
        portability_manifest: Option<OsString>,
    },
    /// Writes one exact bounded page to a newly created canonical JSONL file.
    Page {
        #[arg(long, value_name = "UUID_V7")]
        operation_id: String,
        #[arg(long, value_name = "OPAQUE_BASE64_CURSOR")]
        cursor: String,
        #[arg(long, default_value = "500", value_name = "1..500")]
        max_rows: String,
        #[arg(long, value_name = "NEW_JSONL_FILE")]
        jsonl: OsString,
    },
    /// Observes one durable export checkpoint or terminal receipt.
    Status {
        #[arg(long, value_name = "UUID_V7")]
        operation_id: String,
    },
    /// Closes one nonterminal export with a durable incomplete receipt.
    Cancel {
        #[arg(long, value_name = "UUID_V7")]
        operation_id: String,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum ReimportScope {
    /// Reconstitute only the principal-filtered source authorized by the grant.
    Principal,
    /// Reconstitute the explicitly authorized whole-application source.
    Whole,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ReimportCommand {
    /// Starts or exactly replays one immutable reimport campaign.
    Start {
        #[arg(long, value_name = "CONTRACT_LINEAGE")]
        lineage: String,
        #[arg(long, value_enum, value_name = "principal|whole")]
        scope: ReimportScope,
        #[arg(long, value_name = "PORTABILITY_MANIFEST_JSON")]
        portability_manifest: OsString,
        #[arg(long, value_name = "EXPORT_MANIFEST_JSON")]
        export_manifest: OsString,
        #[arg(long, value_name = "EXPORT_RECEIPT_JSON")]
        export_receipt: OsString,
        #[arg(long, value_name = "UUID_V7")]
        campaign_id: Option<String>,
    },
    /// Applies one exact hash-bearing entity page from the source export.
    Page {
        #[arg(long, value_name = "UUID_V7")]
        campaign_id: String,
        #[arg(long, value_name = "UUID_V7")]
        export_operation_id: String,
        #[arg(long, value_name = "POSITIVE_INTEGER")]
        page_number: String,
        #[arg(long, value_name = "CANONICAL_JSONL_FILE")]
        jsonl: OsString,
        #[arg(long, value_name = "LOWER_HEX_SHA256")]
        page_hash: String,
        #[arg(long)]
        class_complete: bool,
        #[arg(long)]
        operation_complete: bool,
        #[arg(
            long,
            value_name = "OPAQUE_BASE64_CURSOR",
            required_unless_present = "operation_complete",
            conflicts_with = "operation_complete"
        )]
        next_cursor: Option<String>,
    },
    /// Observes one durable reimport checkpoint or terminal receipt.
    Status {
        #[arg(long, value_name = "UUID_V7")]
        campaign_id: String,
    },
    /// Cancels one nonterminal reimport campaign.
    Cancel {
        #[arg(long, value_name = "UUID_V7")]
        campaign_id: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum MigrationCommand {
    /// Prints the exact read-only migration plan for a locked application.
    Plan {
        #[arg(
            long,
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        application: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
    },
    /// Runs one read-only server preflight for the exact locked migration.
    Check {
        #[arg(
            long,
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        application: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        #[arg(long, value_name = "UUIDV7")]
        operation_id: String,
        #[arg(long, value_name = "64_LOWERCASE_HEX_HASH")]
        migration_hash: Option<String>,
    },
    /// Applies one exact locked migration after explicit hash confirmation.
    Apply {
        #[arg(
            long,
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        application: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        #[arg(long, value_name = "UUIDV7")]
        operation_id: String,
        #[arg(long, value_name = "64_LOWERCASE_HEX_HASH")]
        confirm_apply: String,
        /// Uses an explicit offline database drain instead of online catch-up migration (`MIG-007`).
        #[arg(long)]
        offline: bool,
    },
    /// Runs online catch-up migration (waiting through cutover by default) for the exact locked migration.
    Up {
        #[arg(
            long,
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        application: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
        /// Waits for migration completion and streams bounded live progress (default unless --detach).
        #[arg(long, conflicts_with = "detach")]
        wait: bool,
        /// Returns immediately after durable migration acceptance without waiting for cutover.
        #[arg(long, conflicts_with = "wait")]
        detach: bool,
        /// Uses an explicit offline database drain instead of online catch-up migration (`MIG-007`).
        #[arg(long)]
        offline: bool,
    },
    /// Observes the active/latest (or explicit `--operation-id`) migration operation with live progress.
    Status {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Pauses an active online migration between bounded batches (`MIG-024`).
    Pause {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Resumes a paused online migration from the last committed journal batch (`MIG-024`).
    Resume {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Aborts an active or paused online migration cleanly (`MIG-024`).
    Abort {
        #[arg(long, value_name = "UUIDV7")]
        operation_id: Option<String>,
    },
    /// Observes one caller-stable migration operation after the database reopens.
    Operation {
        #[arg(value_name = "UUIDV7")]
        operation_id: String,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub(crate) enum ApplicationCommand {
    /// Validates one bounded adapter conformance manifest and optional exact installation plan.
    Conformance {
        #[arg(value_name = "ADAPTER_CONFORMANCE_MANIFEST")]
        manifest: OsString,
        #[arg(long, value_name = "CANONICAL_INSTALLATION_PLAN")]
        plan: Option<OsString>,
    },
    /// Starts or resumes one exact, caller-identified installation campaign.
    Install {
        #[arg(long, value_name = "CANONICAL_PLAN")]
        plan: OsString,
        #[arg(long, value_name = "UUID_V7")]
        campaign_id: String,
        /// Attests exact successful first-party driver identity handshakes.
        #[arg(
            long = "driver-proof",
            value_enum,
            value_name = "rust|go|typescript|python",
            conflicts_with = "seed_receipts"
        )]
        driver_proof: Vec<ApplicationLanguage>,
        /// Attests one canonical plan-bound ordinary-command seed receipt set.
        #[arg(
            long,
            value_name = "CANONICAL_SEED_RECEIPTS",
            conflicts_with = "driver_proof"
        )]
        seed_receipts: Option<OsString>,
    },
    /// Observes one retained installation campaign without changing its plan.
    Installation {
        #[arg(long, value_name = "UUID_V7")]
        campaign_id: String,
    },
    /// Previews or atomically writes an explicit local application-format migration.
    Migrate {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        #[arg(long, value_parser = ["v2"], value_name = "v2")]
        to: String,
        #[arg(long)]
        write: bool,
    },
    /// Read-only symbolic compilation and safety analysis.
    Check {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        /// Compiles author-owned sources and roles without comparing the exact lock or generated files.
        #[arg(long)]
        source_only: bool,
        /// Reports only anonymized operational refusal classes.
        #[arg(long)]
        refusals: bool,
        /// Discovers `riffdb/queries/*.riffq` and grants new operations to the target role before checking.
        #[arg(long)]
        sync_manifest: bool,
        /// Explicit role name in `riffdb.application.json` to receive newly discovered operations.
        #[arg(long, value_name = "ROLE")]
        sync_role: Option<String>,
    },
    /// Compiles and prints the exact proposed lock without writing.
    Preview {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
    },
    /// Writes or verifies the compiler-owned exact lock and generated artifacts.
    Lock {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        #[arg(long, conflicts_with = "check")]
        write: bool,
        #[arg(long, conflicts_with = "write")]
        check: bool,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        /// Discovers `riffdb/queries/*.riffq` and grants new operations to the target role before locking.
        #[arg(long)]
        sync_manifest: bool,
        /// Explicit role name in `riffdb.application.json` to receive newly discovered operations.
        #[arg(long, value_name = "ROLE")]
        sync_role: Option<String>,
    },
    /// Regenerates V1 manifests or exact locked symbolic application bindings.
    Generate {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE_OR_V1_MANIFEST"
        )]
        manifest: OsString,
        #[arg(long)]
        locked: bool,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
    },
    /// Emits the compiler-verified operation catalog used by a local generated driver.
    #[command(hide = true)]
    RuntimeCatalog {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        #[arg(long, value_name = "PROTECTED_RUNTIME_CATALOG")]
        catalog_output: OsString,
    },
    /// Deploys one exact lock, with optional explicit role provisioning and seed.
    Deploy {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        #[arg(long, value_name = "ROLE")]
        provision_role: Option<String>,
        #[arg(long, requires = "provision_role", value_name = "TENANT")]
        tenant: Option<String>,
        #[arg(long, default_value = "2592000", value_name = "SECONDS")]
        lifetime_seconds: String,
        #[arg(long, requires = "provision_role")]
        seed: bool,
        #[arg(long, default_value = "8", value_name = "1..32")]
        seed_concurrency: String,
        #[arg(
            long = "replace-role-credential",
            alias = "replace-expired-credential",
            requires = "provision_role"
        )]
        replace_expired_credential: bool,
        /// Binds deployment to one exact installation plan and campaign.
        #[arg(
            long,
            value_name = "CANONICAL_PLAN",
            requires = "installation_campaign_id"
        )]
        installation_plan: Option<OsString>,
        /// Caller-stable campaign resumed before and after remote deployment.
        #[arg(long, value_name = "UUID_V7", requires = "installation_plan")]
        installation_campaign_id: Option<String>,
        /// External directory for per-database deployment state and credentials (overrides <app>/.riffdb/deployments).
        #[arg(long, value_name = "PATH")]
        deployment_dir: Option<OsString>,
        /// Explicit output path for the provisioned role bearer credential file (mode 0600).
        #[arg(long, requires = "provision_role", value_name = "PATH")]
        credential_output: Option<OsString>,
        /// Output path for a ready-to-run riffdb-driverd TOML configuration file (mode 0600).
        #[arg(long, requires = "provision_role", value_name = "PATH")]
        driver_config_output: Option<OsString>,
        /// Output path for a .env file with exact RIFFDB_DRIVER_SOCKET and lock/catalog/role hashes (mode 0600).
        #[arg(long, requires = "provision_role", value_name = "PATH")]
        driver_env_output: Option<OsString>,
        /// Unix domain socket path written into driverd.toml and .env when emitting driver configuration.
        #[arg(long, requires = "provision_role", value_name = "PATH")]
        driver_socket: Option<OsString>,
        /// Target deployment environment override for the provisioned role (or selects a matching role when --provision-role is omitted).
        #[arg(long = "environment", value_name = "ENVIRONMENT")]
        role_environment: Option<String>,
        /// Runs online catch-up contract migration through cutover before deploying modules and roles (`MIG-024`).
        #[arg(long)]
        migrate: bool,
        /// Uses an explicit offline database drain instead of online catch-up migration (`MIG-007`).
        #[arg(long, requires = "migrate")]
        offline: bool,
        /// Protected bearer credential file used exclusively for inline contract migration (`--migrate`).
        #[arg(long, requires = "migrate", value_name = "PATH")]
        migration_credential_file: Option<OsString>,
    },
    /// Idempotently deploys and binds one explicit short-lived application role.
    BindDevRole {
        #[arg(
            default_value = "riffdb.application.json",
            value_name = "APPLICATION_SOURCE"
        )]
        source: OsString,
        #[arg(
            long,
            default_value = "riffdb.application.lock.json",
            value_name = "APPLICATION_LOCK"
        )]
        lock: OsString,
        #[arg(long, value_name = "ROLE")]
        role: String,
        #[arg(long, value_name = "TENANT")]
        tenant: Option<String>,
        #[arg(long, default_value = "28800", value_name = "SECONDS")]
        lifetime_seconds: String,
        #[arg(long = "replace-role-credential", alias = "replace-expired-credential")]
        replace_expired_credential: bool,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub(crate) enum ApplicationLanguage {
    Rust,
    Go,
    Typescript,
    Python,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub(crate) enum ApplicationGenerator {
    Rust,
    Go,
    Typescript,
    Python,
    Mcp,
}

impl ApplicationGenerator {
    pub(crate) const fn surface(self) -> riffdb_query_module::GeneratedApplicationSurface {
        match self {
            Self::Rust => riffdb_query_module::GeneratedApplicationSurface::Rust,
            Self::Go => riffdb_query_module::GeneratedApplicationSurface::Go,
            Self::Typescript => riffdb_query_module::GeneratedApplicationSurface::TypeScript,
            Self::Python => riffdb_query_module::GeneratedApplicationSurface::Python,
            Self::Mcp => riffdb_query_module::GeneratedApplicationSurface::Mcp,
        }
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum RoleCommand {
    Check {
        #[arg(value_name = "APPLICATION_MANIFEST")]
        manifest: OsString,
        #[arg(long, value_name = "ROLE")]
        role: String,
        #[arg(long, value_name = "TENANT")]
        tenant: Option<String>,
    },
    Describe {
        #[arg(value_name = "APPLICATION_MANIFEST")]
        manifest: OsString,
        #[arg(long, value_name = "ROLE")]
        role: String,
        #[arg(long, value_name = "TENANT")]
        tenant: Option<String>,
    },
    Bind {
        #[arg(value_name = "APPLICATION_MANIFEST")]
        manifest: OsString,
        #[arg(long, value_name = "ROLE")]
        role: String,
        #[arg(long, value_name = "TENANT")]
        tenant: Option<String>,
        #[arg(long, value_name = "PRINCIPAL")]
        principal: String,
        #[arg(long, value_enum, value_name = "human|agent|service")]
        actor_kind: RoleActorKind,
        #[arg(long, default_value = "3600", value_name = "SECONDS")]
        lifetime_seconds: String,
        #[arg(long = "audience", required = true, value_name = "AUDIENCE")]
        audiences: Vec<String>,
        /// Operator-owned bounded fact values for a compiler-protected role.
        #[arg(long, value_name = "JSON_OBJECT_PATH")]
        principal_facts: Option<OsString>,
        #[arg(long, value_name = "CAPABILITY_UUIDV7")]
        capability_id: Option<String>,
        /// Predecessor capability this binding rotates (ADR-0431); the new
        /// capability joins its lineage only if the server finds an equal grant.
        #[arg(long, value_name = "CAPABILITY_UUIDV7")]
        rotates: Option<String>,
        #[arg(long, value_name = "PATH")]
        credential_output: OsString,
    },
    Revoke {
        #[arg(value_name = "CAPABILITY_UUIDV7")]
        capability_id: String,
        #[arg(long, value_enum, value_name = "REASON")]
        reason: RevocationReason,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub(crate) enum RoleActorKind {
    Human,
    Agent,
    Service,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub(crate) enum VectorInspectionKind {
    Stale,
    Outdated,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "kebab-case")]
pub(crate) enum QueryConsistency {
    AdmissionHead,
}

#[derive(Debug, Subcommand)]
pub(crate) enum QueryCommand {
    Describe {
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    Check {
        #[arg(
            value_name = "RIFFQL_SOURCE_OR_QUERY_NAME",
            required_unless_present = "inline",
            conflicts_with = "inline"
        )]
        source: Option<OsString>,
        /// Checks an inline read-only RiffQL query string.
        #[arg(long, value_name = "RIFFQL", conflicts_with = "source")]
        inline: Option<String>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    Explain {
        #[arg(
            value_name = "RIFFQL_SOURCE_OR_QUERY_NAME",
            required_unless_present = "inline",
            conflicts_with = "inline"
        )]
        source: Option<OsString>,
        /// Explains an inline read-only RiffQL query string.
        #[arg(long, value_name = "RIFFQL", conflicts_with = "source")]
        inline: Option<String>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    Run {
        #[arg(
            value_name = "RIFFQL_SOURCE",
            required_unless_present = "inline",
            conflicts_with = "inline"
        )]
        source: Option<OsString>,
        /// Executes an inline read-only RiffQL query string.
        #[arg(long, value_name = "RIFFQL", conflicts_with = "source")]
        inline: Option<String>,
        #[arg(long, value_name = "JSON_PARAMETERS")]
        parameters: Option<OsString>,
        /// Inline query parameter as KEY=JSON_OR_STRING_VALUE (repeatable).
        #[arg(long = "param", value_name = "KEY=VALUE")]
        param: Vec<String>,
        /// Inline query parameters as a JSON object string.
        #[arg(long = "params-json", value_name = "JSON_OBJECT")]
        params_json: Option<String>,
        #[arg(long, value_name = "CURSOR")]
        cursor: Option<String>,
        #[arg(long, value_name = "COMMIT_SEQUENCE")]
        read_after_commit: Option<String>,
        #[arg(long, value_enum)]
        consistency: Option<QueryConsistency>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    RunNamed {
        #[arg(value_name = "QUERY_NAME")]
        query_name: String,
        #[arg(long, value_name = "MODULE_HASH_HEX")]
        module_hash: Option<String>,
        #[arg(long, value_name = "JSON_PARAMETERS")]
        parameters: Option<OsString>,
        /// Inline query parameter as KEY=JSON_OR_STRING_VALUE (repeatable).
        #[arg(long = "param", value_name = "KEY=VALUE")]
        param: Vec<String>,
        /// Inline query parameters as a JSON object string.
        #[arg(long = "params-json", value_name = "JSON_OBJECT")]
        params_json: Option<String>,
        #[arg(long, value_name = "CURSOR")]
        cursor: Option<String>,
        #[arg(long, value_name = "COMMIT_SEQUENCE")]
        read_after_commit: Option<String>,
        #[arg(long, value_enum)]
        consistency: Option<QueryConsistency>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    /// Receives one closed update from an exact generated live named query.
    Watch {
        #[arg(long = "module-hash", value_name = "64_HEX_CHARS")]
        module_hash: String,
        #[arg(value_name = "OPERATION")]
        operation: String,
        #[arg(long = "parameter", value_name = "NAME=JSON_VALUE")]
        parameters: Vec<String>,
        #[arg(long, value_name = "BASE64_CURSOR")]
        cursor: Option<String>,
    },
    Deploy {
        #[arg(value_name = "QUERY_DIRECTORY")]
        directory: OsString,
        #[arg(long, value_name = "MODULE_NAME")]
        module_name: String,
        #[arg(long, value_name = "POSITIVE_VERSION")]
        module_version: String,
        #[arg(long, value_name = "any|absent|MODULE_HASH_HEX", default_value = "any")]
        expected_active: String,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    Module {
        #[arg(long, value_name = "MODULE_HASH_HEX")]
        module_hash: Option<String>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    Repl {
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    /// Inspects authoritative vector freshness or model-version state.
    InspectVector {
        /// Symbolic entity name that owns the maintained vector field.
        #[arg(value_name = "ENTITY")]
        entity: String,
        /// Symbolic maintained vector field name.
        #[arg(value_name = "FIELD")]
        field: String,
        /// Exact partition value as typed InputValue JSON.
        #[arg(long, value_name = "JSON_VALUE")]
        partition: String,
        /// Whether to inspect stale evidence or outdated model versions.
        #[arg(long, value_enum, default_value = "stale")]
        kind: VectorInspectionKind,
        /// Maximum returned entity items when row policy forbids summary counts.
        #[arg(long, value_name = "ROWS")]
        limit: Option<String>,
        /// Opaque continuation cursor as lower-hex bytes.
        #[arg(long, value_name = "HEX")]
        cursor_hex: Option<String>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
    /// Executes one org-scoped projected columnar query under a freshness policy.
    Projected {
        /// Registered projection name.
        #[arg(value_name = "PROJECTION_NAME")]
        projection_name: String,
        /// Organization scope as typed InputValue JSON (e.g. `{"type":"uuid","value":"..."}`).
        #[arg(long, value_name = "JSON_VALUE")]
        org_scope: String,
        /// Selected field names (repeatable). Empty = all projected fields.
        #[arg(long = "select", value_name = "FIELD")]
        select: Vec<String>,
        /// Equality predicate as `FIELD=JSON_VALUE` (repeatable).
        #[arg(long = "eq", value_name = "FIELD=JSON_VALUE")]
        eq: Vec<String>,
        /// Range predicate as `FIELD=[LOW_JSON,HIGH_JSON]`: a JSON two-element
        /// array whose bounds are typed JSON values or `null` for unbounded
        /// (inclusive low, exclusive high; at least one bound; repeatable).
        #[arg(long = "range", value_name = "FIELD=[LOW,HIGH]")]
        range: Vec<String>,
        /// Order key as `FIELD` or `FIELD:desc` (repeatable). With `--group-by`,
        /// every ordered field must be a group-by key.
        #[arg(long = "order", value_name = "FIELD[:desc]")]
        order: Vec<String>,
        /// Aggregate as `OP:FIELD` where OP is `count_present`, `count_distinct`,
        /// `count_distinct_present`, `sum`, `mean`, `min`, `max`, `any`, or `all`,
        /// or the bare word `count` (repeatable). Any aggregate returns groups
        /// instead of rows; more than one requires `--group-by`.
        #[arg(long = "aggregate", value_name = "OP:FIELD|count")]
        aggregate: Vec<String>,
        /// Group-by key field name (repeatable).
        #[arg(long = "group-by", value_name = "FIELD")]
        group_by: Vec<String>,
        /// Post-sort row or group limit. With unordered `--group-by` this is the
        /// maximum number of groups (exceeding it is rejected); with `--group-by`
        /// and `--order` it truncates to the top N ordered groups; it does not
        /// apply to an aggregate without `--group-by`.
        #[arg(long, value_name = "ROWS")]
        limit: Option<String>,
        /// Freshness policy: `available`, `bounded:N`, or `causal` (requires token).
        #[arg(long, value_name = "POLICY", default_value = "available")]
        freshness: String,
        /// Opaque commit-token bytes as hex, exactly as `commit_token` is
        /// reported by a ready projected read (causal only).
        #[arg(long, value_name = "HEX", group = "causal_token")]
        token_hex: Option<String>,
        /// Opaque commit-token raw bytes (not hex) from a file (causal only).
        #[arg(long, value_name = "PATH", group = "causal_token")]
        token_file: Option<OsString>,
        /// Opaque commit-token raw bytes (not hex) from stdin (causal only).
        #[arg(long, group = "causal_token")]
        token_stdin: bool,
        /// Maximum wait for causal catch-up (nanoseconds). Default 30s.
        #[arg(long, value_name = "NANOSECONDS")]
        max_wait_nanos: Option<String>,
        /// Request packed column-major Ready encoding.
        #[arg(long)]
        packed: bool,
        #[command(flatten)]
        contract: ContractSelectionArgs,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum ContractCommand {
    Validate {
        #[arg(value_name = "SOURCE")]
        source: OsString,
    },
    /// Describes one local contract's aggregates, keys, and deletion proofs.
    Explain {
        #[arg(value_name = "SOURCE")]
        source: OsString,
    },
    Deploy {
        #[arg(value_name = "SOURCE")]
        source: OsString,
        #[arg(long, value_name = "VERSION")]
        expected_version: Option<String>,
    },
    /// Advances the active serving-window floor to fence contract versions below VERSION.
    RetireBefore {
        #[arg(value_name = "VERSION")]
        version: String,
        #[arg(long, value_name = "VERSION")]
        expected_version: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum CommandCommand {
    /// Runs or resumes bounded ordinary symbolic commands from JSONL.
    Batch {
        #[arg(value_name = "COMMAND_NAME")]
        command_name: String,
        #[arg(value_name = "JSONL_INPUT")]
        input: OsString,
        #[arg(long, value_name = "VERSION")]
        expected_version: Option<String>,
        #[arg(long, default_value = "8", value_name = "1..32")]
        concurrency: String,
        /// Symbolic idempotency input; derived from --application when omitted.
        #[arg(long, value_name = "FIELD")]
        idempotency_field: Option<String>,
        #[arg(long, value_name = "PATH")]
        checkpoint: Option<OsString>,
        #[arg(long = "error-outcome", value_name = "OUTCOME")]
        error_outcomes: Vec<String>,
        #[arg(long)]
        progress: bool,
        /// Exact application source used to preflight compiled collection bounds.
        #[arg(long, value_name = "RIFFDB.APPLICATION.JSON")]
        application: Option<OsString>,
    },
    Run {
        #[arg(value_name = "COMMAND_NAME")]
        command_name: String,
        #[arg(
            long,
            value_name = "JSON_INPUT",
            required_unless_present_any = ["arg", "input_json"]
        )]
        input: Option<OsString>,
        /// Inline command input field as KEY=JSON_OR_STRING_VALUE (repeatable).
        #[arg(long = "arg", value_name = "KEY=VALUE")]
        arg: Vec<String>,
        /// Inline command input fields as a JSON object string.
        #[arg(long = "input-json", value_name = "JSON_OBJECT")]
        input_json: Option<String>,
        #[arg(long, value_name = "VERSION")]
        expected_version: Option<String>,
        /// Exact application source used to preflight compiled collection bounds.
        #[arg(long, value_name = "RIFFDB.APPLICATION.JSON")]
        application: Option<OsString>,
    },
    Execute {
        #[arg(value_name = "COMMAND_NAME")]
        command_name: String,
        #[arg(long, value_name = "JSON_INPUT")]
        input: OsString,
        #[arg(long, value_name = "VERSION")]
        expected_version: Option<String>,
    },
    Outcome {
        #[arg(value_name = "COMMAND_NAME")]
        command_name: Option<String>,
        #[arg(long, value_name = "CONTRACT_LINEAGE")]
        lineage: Option<String>,
        #[arg(long, value_name = "IDEMPOTENCY_KEY")]
        idempotency_key: Option<String>,
        #[arg(long, value_name = "OUTCOME_URI")]
        outcome_uri: Option<String>,
    },
}

#[derive(Debug, Args)]
pub(crate) struct ContractSelectionArgs {
    #[arg(long, requires = "contract_version", value_name = "LINEAGE")]
    pub(crate) contract_lineage: Option<String>,
    #[arg(long, requires = "contract_lineage", value_name = "VERSION")]
    pub(crate) contract_version: Option<String>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum EntityCommand {
    Get {
        #[arg(value_name = "ENTITY_TYPE_ID_OR_NAME")]
        entity_type_id: String,
        #[arg(
            long,
            value_name = "BASE64_ENTITY_KEY",
            required_unless_present_any = ["key", "key_json"],
            conflicts_with_all = ["key", "key_json"]
        )]
        entity_key: Option<String>,
        /// Symbolic primary-key field as FIELD=JSON_OR_STRING_VALUE (repeatable).
        #[arg(
            long = "key",
            value_name = "FIELD=VALUE",
            conflicts_with = "entity_key"
        )]
        key: Vec<String>,
        /// Symbolic primary-key fields as a JSON object string.
        #[arg(
            long = "key-json",
            value_name = "JSON_OBJECT",
            conflicts_with = "entity_key"
        )]
        key_json: Option<String>,
        /// Contract or application source used to resolve symbolic entity, key, and field names.
        #[arg(long = "contract-source", value_name = "PATH")]
        contract_source: Option<OsString>,
        #[command(flatten)]
        contract: ContractSelectionArgs,
        #[arg(long = "field", value_name = "FIELD_ID_OR_NAME")]
        fields: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum CommitCommand {
    Show {
        #[arg(value_name = "COMMIT_SEQUENCE")]
        commit_sequence: String,
        /// Observed history incarnation fence (ADR-0072). Stale values fail closed.
        #[arg(long = "observed-history-incarnation", value_name = "INCARNATION")]
        observed_history_incarnation: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum EventCommand {
    /// Describes one event in the active contract.
    Describe {
        #[arg(value_name = "EVENT")]
        event: String,
    },
    /// Replays one exact event partition.
    Replay {
        #[arg(value_name = "EVENT")]
        event: String,
        #[arg(long = "partition", value_name = "FIELD=JSON_VALUE")]
        partition: Vec<String>,
        #[arg(long = "field", value_name = "FIELD")]
        fields: Vec<String>,
        #[arg(long, value_name = "COMMIT:ORDINAL")]
        after: Option<String>,
        #[arg(long, value_name = "ROWS")]
        limit: Option<String>,
        #[arg(long, value_name = "BASE64_CURSOR")]
        cursor: Option<String>,
        #[arg(long = "observed-history-incarnation", value_name = "INCARNATION")]
        observed_history_incarnation: Option<String>,
    },
    /// Waits for events after one exact partition position.
    Tail {
        #[arg(value_name = "EVENT")]
        event: String,
        #[arg(long = "partition", value_name = "FIELD=JSON_VALUE")]
        partition: Vec<String>,
        #[arg(long = "field", value_name = "FIELD")]
        fields: Vec<String>,
        #[arg(long, value_name = "COMMIT:ORDINAL")]
        after: Option<String>,
        #[arg(long, value_name = "ROWS")]
        limit: Option<String>,
        #[arg(long, default_value = "30000000000", value_name = "NANOSECONDS")]
        wait_nanos: String,
        #[arg(long = "observed-history-incarnation", value_name = "INCARNATION")]
        observed_history_incarnation: Option<String>,
    },
    /// Leases one bounded batch from a named reactive event stream.
    Consume {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, default_value = "1", value_name = "1..64")]
        batch_limit: String,
        #[arg(long, default_value = "16", value_name = "1..64")]
        in_flight_limit: String,
        #[arg(long, default_value = "60", value_name = "5..900")]
        lease_seconds: String,
        #[arg(long, default_value = "0", value_name = "NANOSECONDS")]
        wait_nanos: String,
        #[arg(long, value_name = "BASE64_CURSOR")]
        progress_cursor: Option<String>,
    },
    /// Acknowledges 1 to 64 ascending live leases in one request
    Ack {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(
            long = "lease",
            required = true,
            value_name = "COMMIT:ORDINAL=64_HEX_CHARS"
        )]
        leases: Vec<String>,
        #[arg(long, value_name = "INCARNATION")]
        history_incarnation: String,
    },
    /// Negatively acknowledges one exact live event lease.
    Nack {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, value_name = "COMMIT:ORDINAL")]
        event_id: String,
        #[arg(long, value_name = "64_HEX_CHARS")]
        lease_token: String,
        #[arg(long, value_name = "INCARNATION")]
        history_incarnation: String,
        #[arg(long, default_value = "0", value_name = "NANOSECONDS")]
        retry_delay_nanos: String,
    },
    /// Moves a consumer checkpoint after exact seek authorization.
    Seek {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, value_name = "before-first|COMMIT:ORDINAL")]
        checkpoint: Option<String>,
        /// Opaque protected-consumer cursor returned by status or consume.
        #[arg(long, value_name = "BASE64_CURSOR")]
        progress_cursor: Option<String>,
    },
    /// Retires one consumer and releases its retention fence.
    Retire {
        #[command(flatten)]
        consumer: EventConsumerArgs,
    },
    /// Reads bounded status for one exact consumer.
    Status {
        #[command(flatten)]
        consumer: EventConsumerArgs,
    },
}

#[derive(Debug, Args)]
pub(crate) struct EventConsumerArgs {
    #[arg(long, value_name = "64_HEX_CHARS")]
    pub(crate) module_hash: String,
    #[arg(long, value_name = "OPERATION")]
    pub(crate) operation: String,
    #[arg(long = "parameter", value_name = "NAME=JSON_VALUE")]
    pub(crate) parameters: Vec<String>,
    #[arg(long, value_name = "CONSUMER")]
    pub(crate) consumer_name: String,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ContextualCommand {
    /// Leases at most one event with fresh same-snapshot context.
    Next {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, default_value = "0", value_name = "NANOSECONDS")]
        wait_nanos: String,
        #[arg(long, value_name = "BASE64_CURSOR")]
        progress_cursor: Option<String>,
    },
    /// Acknowledges one exact contextual work-item lease.
    Ack {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, value_name = "COMMIT:ORDINAL")]
        event_id: String,
        #[arg(long, value_name = "64_HEX_CHARS")]
        lease_token: String,
        #[arg(long, value_name = "INCARNATION")]
        history_incarnation: String,
    },
    /// Negatively acknowledges one exact contextual work-item lease.
    Nack {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, value_name = "COMMIT:ORDINAL")]
        event_id: String,
        #[arg(long, value_name = "64_HEX_CHARS")]
        lease_token: String,
        #[arg(long, value_name = "INCARNATION")]
        history_incarnation: String,
        #[arg(long, default_value = "0", value_name = "NANOSECONDS")]
        retry_delay_nanos: String,
    },
    /// Reads bounded status for one exact contextual consumer.
    Status {
        #[command(flatten)]
        consumer: EventConsumerArgs,
    },
    /// Executes one declared command reaction using its server-issued proof.
    React {
        #[command(flatten)]
        consumer: EventConsumerArgs,
        #[arg(long, value_name = "REACTION")]
        reaction: String,
        #[arg(long, value_name = "OPAQUE_LOWER_HEX")]
        causation_token: String,
        #[arg(long, value_name = "COMMAND")]
        command_name: String,
        #[arg(long, value_name = "JSON_INPUT")]
        input: OsString,
        #[arg(long, value_name = "VERSION")]
        expected_version: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum ProjectionCommand {
    Query {
        #[arg(value_name = "PROJECTION_ID")]
        projection_id: String,
        #[arg(long, value_name = "JSON_INPUT")]
        input: OsString,
        #[command(flatten)]
        contract: ContractSelectionArgs,
        #[arg(long, value_name = "COMMIT_SEQUENCE")]
        after: Option<String>,
        #[arg(long, requires = "after", value_name = "NANOSECONDS")]
        wait_nanos: Option<String>,
        #[arg(long, value_name = "ROWS")]
        limit: Option<String>,
        #[arg(long, value_name = "BASE64_CURSOR")]
        cursor: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum CapabilityCommand {
    Bootstrap {
        #[arg(
            long,
            value_name = "JSON_REQUEST",
            required_unless_present = "operator",
            conflicts_with = "operator"
        )]
        request: Option<OsString>,
        /// Provision a standard operator control-plane capability without a JSON request file.
        #[arg(long, conflicts_with = "request")]
        operator: bool,
        /// Principal identifier for --operator (default: "operator").
        #[arg(
            long,
            default_value = "operator",
            requires = "operator",
            value_name = "PRINCIPAL"
        )]
        principal: String,
        /// Requested lifetime in seconds for --operator (default: 2592000 / 30 days).
        #[arg(
            long,
            default_value = "2592000",
            requires = "operator",
            value_name = "SECONDS"
        )]
        lifetime_seconds: String,
        /// Capability audience for --operator (repeatable; defaults to server audience plus riffdb-cli and riffdb-mcp).
        #[arg(long = "audience", requires = "operator", value_name = "AUDIENCE")]
        audiences: Vec<String>,
        #[arg(long, group = "bootstrap_source", value_name = "PATH")]
        generate: Option<OsString>,
        #[arg(long, group = "bootstrap_source", value_name = "PATH")]
        bootstrap_file: Option<OsString>,
        #[arg(long, group = "bootstrap_source")]
        bootstrap_stdin: bool,
        #[arg(long, value_name = "PATH")]
        bearer_output: Option<OsString>,
        #[arg(long, value_name = "PATH")]
        inventory_file: Option<OsString>,
        /// Overwrite existing local bootstrap and bearer output credential files from a prior incomplete bootstrap attempt.
        #[arg(long)]
        force: bool,
    },
    Create {
        #[arg(long, value_name = "JSON_REQUEST")]
        request: OsString,
        #[arg(long, value_name = "CAPABILITY_UUIDV7")]
        capability_id: Option<String>,
        #[arg(long, value_name = "PATH")]
        credential_output: OsString,
        #[arg(long, value_name = "PATH")]
        inventory_file: Option<OsString>,
    },
    Revoke {
        #[arg(value_name = "CAPABILITY_UUIDV7")]
        capability_id: String,
        #[arg(long, value_enum, value_name = "REASON")]
        reason: RevocationReason,
        #[arg(long, value_name = "PATH")]
        inventory_file: Option<OsString>,
    },
    /// Lists non-secret capability summaries from a quiescent database path or local operator inventory file.
    List {
        /// Quiescent local Redb database path to inspect.
        #[arg(
            long,
            value_name = "PATH",
            required_unless_present = "inventory_file",
            conflicts_with = "inventory_file"
        )]
        database_path: Option<OsString>,
        /// Non-secret operator capability inventory JSON file to inspect.
        #[arg(
            long,
            value_name = "PATH",
            required_unless_present = "database_path",
            conflicts_with = "database_path"
        )]
        inventory_file: Option<OsString>,
        /// Filter by capability lifecycle status (`active` or `revoked`).
        #[arg(long, value_enum, value_name = "STATUS")]
        status: Option<CapabilityLifecycleFilter>,
        /// Filter by exact principal identifier.
        #[arg(long, value_name = "PRINCIPAL")]
        principal: Option<String>,
        /// Resume pagination strictly after the given capability UUIDv7.
        #[arg(long, value_name = "CAPABILITY_UUIDV7")]
        after: Option<String>,
        /// Bounded page size (`1..=256`, default `100`).
        #[arg(long, value_name = "COUNT", default_value_t = 100)]
        limit: u16,
    },
    /// Shows non-secret capability details from a quiescent database path or local operator inventory file.
    Show {
        #[arg(value_name = "CAPABILITY_UUIDV7")]
        capability_id: String,
        /// Quiescent local Redb database path to inspect.
        #[arg(
            long,
            value_name = "PATH",
            required_unless_present = "inventory_file",
            conflicts_with = "inventory_file"
        )]
        database_path: Option<OsString>,
        /// Non-secret operator capability inventory JSON file to inspect.
        #[arg(
            long,
            value_name = "PATH",
            required_unless_present = "database_path",
            conflicts_with = "database_path"
        )]
        inventory_file: Option<OsString>,
    },
    /// Rotates an active capability into a replacement capability with identical grants, atomically writes the replacement credential file, and optionally revokes the superseded capability.
    Rotate {
        /// Existing capability UUIDv7 to rotate.
        #[arg(value_name = "CAPABILITY_UUIDV7")]
        capability_id: String,
        /// Destination path for the newly issued bearer credential.
        #[arg(long, value_name = "PATH")]
        credential_output: OsString,
        /// Optional explicit UUIDv7 for the replacement capability.
        #[arg(long = "capability-id", value_name = "NEW_CAPABILITY_UUIDV7")]
        new_capability_id: Option<String>,
        /// Optional lifetime override in milliseconds (rounded up to whole seconds).
        #[arg(long, value_name = "MILLISECONDS")]
        ttl_ms: Option<u64>,
        /// Revoke the superseded capability (`reason = replaced`) after retaining the new credential.
        #[arg(long)]
        revoke_old: bool,
        /// Optional JSON capability-create request template supplying the grant to preserve.
        #[arg(long, value_name = "JSON_REQUEST")]
        request: Option<OsString>,
        /// Non-secret operator capability inventory JSON file to read and update.
        #[arg(long, value_name = "PATH", conflicts_with = "database_path")]
        inventory_file: Option<OsString>,
        /// Quiescent local Redb database path to read the source capability grant from.
        #[arg(long, value_name = "PATH", conflicts_with = "inventory_file")]
        database_path: Option<OsString>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum ServerCommand {
    Health,
}

/// A replicated acknowledgement mode.
#[derive(Clone, Copy, Debug, Eq, PartialEq, clap::ValueEnum)]
pub(crate) enum ClusterAcknowledgementArg {
    Local,
    Quorum,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ClusterCommand {
    /// Creates a one-voter cluster of the answering node under a new random
    /// cluster id, with a policy that fits one voter (local acknowledgement),
    /// and prints it. The node must be configured for a control plane and hold
    /// no control store; its control plane starts when the daemon restarts.
    Init {
        #[arg(long, value_enum, default_value_t = ClusterAcknowledgementArg::Local)]
        mode: ClusterAcknowledgementArg,
        /// K, the follower acknowledgements a quorum release needs.
        #[arg(long, value_name = "COUNT", default_value_t = 0)]
        acknowledgement_count: u32,
    },
    /// Prints the applied membership: the cluster id and every member's node
    /// id, endpoint, identity and role.
    Status {
        /// Also writes the membership as a `riffdb.cluster-join/v1` join
        /// file, which a joining node names as its `join_file`, naming the
        /// designated primary; refused with `cluster_no_designee` when no
        /// designation is applied.
        #[arg(long, value_name = "PATH")]
        join_file: Option<std::path::PathBuf>,
    },
    /// Appends a replicated policy, which governs from the next designation.
    /// Refused while a membership change is in flight, for a quorum count of
    /// 0, and unless the count is in range for the voters.
    Policy {
        #[arg(long, value_enum)]
        mode: ClusterAcknowledgementArg,
        /// K, the follower acknowledgements a quorum release needs.
        #[arg(long, value_name = "COUNT", default_value_t = 0)]
        acknowledgement_count: u32,
        /// Automatic failover; quorum acknowledgement only.
        #[arg(long)]
        auto_failover: bool,
    },
    /// Changes the membership by one explicit phase sequence.
    Member {
        #[command(subcommand)]
        command: ClusterMemberCommand,
    },
    /// Designates a voter as primary when no primary is designated in the
    /// current term (ADR-0387 decision 12). Run it on the control-plane
    /// leader. The target must be a voter whose frontier ranks highest among
    /// the reports of a live majority. When an epoch designated under local
    /// acknowledgement could lose an acknowledged write, it is refused unless
    /// `--accept-loss` is given, and the designation then records the
    /// accepted loss. A leader that is not the target hands leadership to the
    /// target and answers `cluster_not_leader`: run the command again on the
    /// target.
    Promote {
        /// The node id of the voter to designate.
        #[arg(long, value_name = "NONZERO_U64")]
        target: std::num::NonZeroU64,
        /// Accepts the loss of writes acknowledged only under local
        /// acknowledgement.
        #[arg(long)]
        accept_loss: bool,
    },
    /// Hands the primary role to another voter without losing a write
    /// (ADR-0387 Amendments 2 and 9). Run it on the designated primary. It
    /// first waits at most the lease duration, still serving, for the target
    /// to catch up with its tail; then it closes writes and reads, drains
    /// in-flight commits, waits at most the lease duration for the target to
    /// acknowledge the drained position, records the hand-off and transfers
    /// leadership; the target continues the same history and the former
    /// primary rejoins as a follower. A target with no member stream, or
    /// that does not catch up or acknowledge in time, is refused
    /// `cluster_target_behind` with nothing written, and the primary keeps
    /// serving.
    Switchover {
        /// The node id of the voter to hand the primary role to.
        #[arg(long, value_name = "NONZERO_U64")]
        target: std::num::NonZeroU64,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum ClusterMemberCommand {
    /// Records a new member as a learner under a node id and registration
    /// hold the designated primary mints, registers the hold, and prints the
    /// membership to start the new member with.
    Add {
        /// The member's cluster listener, an https URL. Not `--endpoint`,
        /// which names the daemon the CLI calls.
        #[arg(long, value_name = "URL")]
        member_endpoint: String,
        /// The canonical DNS name or IP literal its member leaf is valid for.
        #[arg(long, value_name = "NAME")]
        tls_identity: String,
        /// Also writes the membership as the `riffdb.cluster-join/v1` join
        /// file the new member starts from (its `join_file`), naming this
        /// node as the designated primary.
        #[arg(long, value_name = "PATH")]
        join_file: Option<std::path::PathBuf>,
    },
    /// Makes a caught-up learner a voter.
    Promote {
        #[arg(long, value_name = "NONZERO_U64")]
        node_id: std::num::NonZeroU64,
    },
    /// Removes a learner, or a voter behind the voter-drop barrier. The
    /// designated primary leaves only after a switchover.
    Remove {
        #[arg(long, value_name = "NONZERO_U64")]
        node_id: std::num::NonZeroU64,
    },
    /// Replaces a voter by a caught-up learner behind the voter-drop barrier.
    Replace {
        #[arg(long, value_name = "NONZERO_U64")]
        voter: std::num::NonZeroU64,
        #[arg(long, value_name = "NONZERO_U64")]
        learner: std::num::NonZeroU64,
    },
}

#[derive(Debug, Args)]
pub(crate) struct FollowerSelectionArgs {
    #[arg(long, value_name = "SOURCE_DATABASE_UUIDV7")]
    pub(crate) database_id: String,
    #[arg(long, value_name = "NONZERO_U64")]
    pub(crate) history_incarnation: std::num::NonZeroU64,
    #[arg(long, value_name = "NONZERO_U64")]
    pub(crate) leadership_epoch: std::num::NonZeroU64,
    #[arg(long, value_name = "32_LOWERCASE_HEX_DIGITS")]
    pub(crate) hold_id: String,
}

#[expect(
    clippy::large_enum_variant,
    reason = "CLI subcommand variants hold clap-parsed flag structs once per invocation"
)]
#[derive(Debug, Subcommand)]
pub(crate) enum FollowerCommand {
    /// Inspects replication role, frontiers, lag sequences, and registered followers.
    Status,
    /// Operator only: acknowledges that this retired promotion's external
    /// receipt is lost, quieting the standing `promotion_receipt_missing`
    /// health finding. Audited; it binds only this store's own retired
    /// promotion and never lifts a fence.
    AcknowledgeReceiptLoss,
    /// Under a control plane, permits a member refused `history_diverged`
    /// to rejoin by discarding its suffix (ADR-0410 Amendment 8 decision
    /// 10). Run it on the designated primary, which records one audited
    /// accepted-loss permission for the node; the node's next open consumes
    /// it under a receipt marked accepted loss, then rebuilds whole from the
    /// designated primary. A node has at most one outstanding permission.
    Rebootstrap {
        /// The node id of the member to rebuild.
        #[arg(value_name = "NODE_ID")]
        node_id: std::num::NonZeroU64,
    },
    /// Coordinates a lossless primary-to-follower switchover and delta re-attachment (`RPO = 0`).
    Switchover {
        #[command(flatten)]
        target_selection: FollowerSelectionArgs,
        #[arg(long)]
        registration_generation: std::num::NonZeroU64,
        /// Current primary endpoint URI to drain and demote.
        #[arg(
            long = "primary",
            visible_alias = "primary-endpoint",
            value_name = "URI",
            required_unless_present = "primary_config",
            conflicts_with = "primary_config"
        )]
        primary: Option<String>,
        /// Operator client configuration file targeting the current primary.
        #[arg(
            long = "primary-config",
            value_name = "PATH",
            required_unless_present = "primary",
            conflicts_with = "primary"
        )]
        primary_config: Option<OsString>,
        /// Optional TLS server name override when connecting to `--primary`.
        #[arg(long = "primary-server-name", value_name = "HOST")]
        primary_server_name: Option<String>,
        /// Optional credential file for authenticating to `--primary`.
        #[arg(long = "primary-credential-file", value_name = "PATH")]
        primary_credential_file: Option<OsString>,
        /// Target follower endpoint URI to promote (defaults to the CLI's `--endpoint` / `--config`).
        #[arg(
            long = "target",
            visible_alias = "target-endpoint",
            value_name = "URI",
            conflicts_with = "target_config"
        )]
        target: Option<String>,
        /// Optional client configuration file targeting the follower to promote.
        #[arg(long = "target-config", value_name = "PATH", conflicts_with = "target")]
        target_config: Option<OsString>,
        /// Optional TLS server name override when connecting to `--target`.
        #[arg(long = "target-server-name", value_name = "HOST")]
        target_server_name: Option<String>,
        /// Optional credential file for authenticating to `--target`.
        #[arg(long = "target-credential-file", value_name = "PATH")]
        target_credential_file: Option<OsString>,
        /// Optional follower hold ID registered on the promoted primary for the demoted node.
        #[arg(long = "reattach-hold-id", value_name = "32_LOWERCASE_HEX_DIGITS")]
        reattach_hold_id: Option<String>,
        /// Sequence hold budget registered on the promoted primary for the demoted node.
        #[arg(
            long = "reattach-hold-budget-sequences",
            default_value = "4096",
            value_name = "NONZERO_U64"
        )]
        reattach_hold_budget_sequences: std::num::NonZeroU64,
        /// Optional cluster-internal HTTPS endpoint URI that the demoted node uses to stream from the new primary.
        #[arg(long = "reattach-source-endpoint", value_name = "URI")]
        reattach_source_endpoint: Option<String>,
        /// Optional TLS server name that the demoted node uses to verify the new primary.
        #[arg(long = "reattach-source-server-name", value_name = "HOST")]
        reattach_source_server_name: Option<String>,
        /// Optional server-side TLS trust root path on the demoted node when re-attaching.
        #[arg(long = "reattach-trust-root-path", value_name = "PATH")]
        reattach_trust_root_path: Option<String>,
        /// Optional server-side replication credential file path on the demoted node when re-attaching.
        #[arg(long = "reattach-credential-path", value_name = "PATH")]
        reattach_credential_path: Option<String>,
        /// Stops after draining `--primary` and losslessly promoting `--target` without re-attaching `--primary`.
        #[arg(long = "skip-reattach")]
        skip_reattach: bool,
        /// Promotion operation UUIDv7 (minted automatically when omitted).
        #[arg(long, value_name = "PROMOTION_OPERATION_UUIDV7")]
        operation_id: Option<String>,
        /// Primary fence operation UUIDv7 (minted automatically when omitted).
        #[arg(long, value_name = "FENCE_OPERATION_UUIDV7")]
        fence_operation_id: Option<String>,
    },
    /// Fences the primary and promotes this follower in one audited cutover sequence.
    Failover {
        #[command(flatten)]
        target: FollowerSelectionArgs,
        #[arg(long)]
        registration_generation: std::num::NonZeroU64,
        /// Primary endpoint URI to fence before promoting this follower.
        #[arg(
            long = "primary-endpoint",
            value_name = "URI",
            required_unless_present = "primary_config",
            conflicts_with = "primary_config"
        )]
        primary_endpoint: Option<String>,
        /// Operator client configuration file targeting the primary to fence.
        #[arg(
            long = "primary-config",
            value_name = "PATH",
            required_unless_present = "primary_endpoint",
            conflicts_with = "primary_endpoint"
        )]
        primary_config: Option<OsString>,
        /// Optional credential file for fencing the primary (defaults to primary config or current credential).
        #[arg(long = "primary-credential-file", value_name = "PATH")]
        primary_credential_file: Option<OsString>,
        /// Promotion operation UUIDv7 (minted automatically when omitted).
        #[arg(long, value_name = "PROMOTION_OPERATION_UUIDV7")]
        operation_id: Option<String>,
        /// Primary fence operation UUIDv7 (minted automatically when omitted).
        #[arg(long, value_name = "FENCE_OPERATION_UUIDV7")]
        fence_operation_id: Option<String>,
    },
    /// Promotes a follower using the configured source's authenticated fence proof.
    Promote {
        #[command(flatten)]
        target: FollowerSelectionArgs,
        #[arg(long)]
        registration_generation: std::num::NonZeroU64,
        #[arg(long, value_name = "PROMOTION_OPERATION_UUIDV7")]
        operation_id: String,
        #[arg(long, value_name = "FENCE_OPERATION_UUIDV7")]
        fence_operation_id: String,
        /// Accept dropping the fenced primary's latest quorum-held contract
        /// cutover when this follower has neither applied nor prepared it.
        #[arg(
            long = "accept-cutover-loss",
            value_name = "CONTRACT_MIGRATION_OPERATION_UUIDV7"
        )]
        accept_cutover_loss: Option<String>,
    },
    /// Permanently fences this primary; it may remain unavailable if promotion fails.
    FencePrimary {
        #[command(flatten)]
        target: FollowerSelectionArgs,
        #[arg(long)]
        registration_generation: std::num::NonZeroU64,
        #[arg(long)]
        operation_id: String,
    },
    /// Registers or exactly replays the selected immutable policy.
    Register {
        #[command(flatten)]
        target: FollowerSelectionArgs,
        #[arg(long, value_name = "NONZERO_U64")]
        hold_budget_sequences: std::num::NonZeroU64,
        #[arg(long, value_name = "NONZERO_APPLICATION_SEQUENCE")]
        expires_at_sequence: Option<std::num::NonZeroU64>,
    },
    /// Retires only the original generation reported by registration.
    Retire {
        #[command(flatten)]
        target: FollowerSelectionArgs,
        #[arg(long, value_name = "NONZERO_U64")]
        registration_generation: std::num::NonZeroU64,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum BackupCommand {
    Create {
        #[arg(value_name = "NAME")]
        name: String,
    },
    Restore {
        #[arg(value_name = "NAME")]
        name: String,
        #[arg(long)]
        confirm_replace_current_database: bool,
    },
    /// Retires one exact immutable backup through the receipted public surface.
    Retire {
        #[arg(value_name = "NAME")]
        name: String,
    },
    /// Reads one offline maintenance operation's published receipt. A
    /// `failed_closed` operation exits 1 with `maintenance_failed_closed` and
    /// its failure class; a restore refused because another release's format
    /// wrote its backup or archive exits 1 with `RDB-FORMAT-0101
    /// unsupported_format`, both format identities, the action and its fix.
    Operation {
        #[arg(value_name = "MAINTENANCE_OPERATION_ID")]
        maintenance_operation_id: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum StorageCommand {
    /// Restores a full backup plus its configured archive through maintenance admission.
    Restore {
        #[arg(value_name = "BACKUP_NAME")]
        name: String,
        #[arg(long, value_name = "ARCHIVE_NAME")]
        archive: String,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        stop_at_sequence: Option<u64>,
        #[arg(long)]
        confirm_replace_current_database: bool,
    },
    /// Requests the complete offline storage validation pass. It
    /// takes the database offline, validates it, and reopens it; observe the
    /// printed operation with `riffdb backup operation`.
    Scrub,
    /// Compares the retained format identity without opening the database.
    Preflight {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
    },
    /// Compacts freed pages in a closed database file and lowers its on-disk high-water mark.
    Compact {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum RetentionCommand {
    /// Prints the retention watermark and fencing breakdown for a closed database.
    Status {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
    },
    /// Operator hold management (add / remove).
    Hold {
        #[command(subcommand)]
        command: RetentionHoldCommand,
    },
    /// Detaches a projection identity from the fencing minimum (audited).
    ProjectionDetach {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
        #[arg(long, value_name = "ID")]
        projection_id: String,
        #[arg(long, value_name = "TEXT")]
        reason: String,
    },
    /// Reattaches a previously detached projection to the minimum (audited).
    ProjectionReattach {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
        #[arg(long, value_name = "ID")]
        projection_id: String,
        #[arg(long, value_name = "TEXT")]
        reason: String,
    },
    /// Offline prune of commits/events/outbox through a target inclusive sequence.
    Prune {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
        #[arg(long, value_name = "N")]
        target_sequence: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum RetentionHoldCommand {
    Add {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
        #[arg(long, value_name = "ID")]
        hold_id: String,
        #[arg(long, value_name = "N")]
        sequence: String,
        #[arg(long, value_name = "TEXT")]
        reason: String,
    },
    Remove {
        #[arg(long, value_name = "PATH")]
        database_path: OsString,
        #[arg(long, value_name = "ID")]
        hold_id: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum DemoCommand {
    Budget {
        #[arg(long, value_name = "PATH")]
        runner: OsString,
        #[arg(long, value_enum, value_name = "CASE")]
        case: BudgetCase,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub(crate) enum OutputMode {
    Human,
    Json,
    #[value(name = "json-v2")]
    JsonV2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum RevocationReason {
    Requested,
    Replaced,
    SuspectedCompromise,
    PolicyChange,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum CapabilityLifecycleFilter {
    Active,
    Revoked,
}

impl CapabilityLifecycleFilter {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Revoked => "revoked",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum BudgetCase {
    Sequential,
    Contention,
    SameKeyReplay,
}

impl BudgetCase {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Sequential => "sequential",
            Self::Contention => "contention",
            Self::SameKeyReplay => "same_key_replay",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    // req: REP-006
    fn follower_lifecycle_requires_explicit_lineage_and_positive_policy() {
        let base = [
            "riffdb",
            "follower",
            "register",
            "--database-id",
            "018f22a1-7b3c-7def-8123-456789abcdef",
            "--history-incarnation",
            "1",
            "--leadership-epoch",
            "1",
            "--hold-id",
            "71717171717171717171717171717171",
        ];
        let mut args = base.to_vec();
        args.extend(["--hold-budget-sequences", "10"]);
        let parsed = Cli::try_parse_from(&args).unwrap();
        assert!(
            matches!(parsed.command, TopLevel::Follower { command: FollowerCommand::Register { hold_budget_sequences, expires_at_sequence: None, .. } } if hold_budget_sequences.get() == 10)
        );
        args.extend(["--expires-at-sequence", "100"]);
        assert!(Cli::try_parse_from(&args).is_ok());
        args[12] = "0";
        assert!(Cli::try_parse_from(&args).is_err());
        assert!(Cli::try_parse_from(base).is_err());
        let mut args = base.to_vec();
        args[2] = "retire";
        assert!(Cli::try_parse_from(&args).is_err());
        args.extend(["--registration-generation", "9"]);
        assert!(matches!(Cli::try_parse_from(&args).unwrap().command,
            TopLevel::Follower { command: FollowerCommand::Retire { registration_generation, .. } } if registration_generation.get() == 9));
        args[12] = "0";
        assert!(Cli::try_parse_from(&args).is_err());
    }

    #[test]
    // req: REP-005
    fn primary_fence_requires_explicit_stable_operation_and_generation() {
        let base = [
            "riffdb",
            "follower",
            "fence-primary",
            "--database-id",
            "018f22a1-7b3c-7def-8123-456789abcdef",
            "--history-incarnation",
            "1",
            "--leadership-epoch",
            "1",
            "--hold-id",
            "71717171717171717171717171717171",
        ];
        assert!(Cli::try_parse_from(base).is_err());
        let mut args = base.to_vec();
        args.extend(["--registration-generation", "18446744073709551615"]);
        assert!(Cli::try_parse_from(&args).is_err());
        args.extend(["--operation-id", "018f22a1-7b3c-7def-8123-456789abcdef"]);
        assert!(matches!(Cli::try_parse_from(&args).unwrap().command,
            TopLevel::Follower { command: FollowerCommand::FencePrimary { registration_generation, .. } } if registration_generation.get() == u64::MAX));
        args[12] = "0";
        assert!(Cli::try_parse_from(&args).is_err());
    }

    /// `cluster member add`'s member endpoint never replaces the global
    /// `--endpoint`, the daemon the CLI calls: a shared argument id would.
    #[test]
    fn member_add_keeps_the_daemon_endpoint_apart_from_the_member_endpoint() {
        let parsed = Cli::try_parse_from([
            "riffdb",
            "--endpoint",
            "https://db.example.com:8443",
            "cluster",
            "member",
            "add",
            "--member-endpoint",
            "https://node-2.example.com:7443",
            "--tls-identity",
            "node-2.example.com",
        ])
        .expect("valid member add CLI");
        assert_eq!(
            parsed.endpoint.as_deref(),
            Some("https://db.example.com:8443")
        );
        assert!(matches!(
            parsed.command,
            TopLevel::Cluster {
                command: ClusterCommand::Member {
                    command: ClusterMemberCommand::Add {
                        ref member_endpoint,
                        ..
                    }
                }
            } if member_endpoint == "https://node-2.example.com:7443"
        ));
    }

    #[test]
    // req: REP-011
    fn switchover_accepts_primary_and_target_endpoints_and_reattach_controls() {
        let args = [
            "riffdb",
            "follower",
            "switchover",
            "--primary",
            "https://riffdb-0.example:7443",
            "--target",
            "https://riffdb-1.example:7443",
            "--database-id",
            "018f22a1-7b3c-7def-8123-456789abcdef",
            "--history-incarnation",
            "1",
            "--leadership-epoch",
            "1",
            "--hold-id",
            "71717171717171717171717171717171",
            "--registration-generation",
            "2",
            "--reattach-hold-id",
            "72727272727272727272727272727272",
        ];
        let parsed = Cli::try_parse_from(args).expect("valid switchover CLI");
        assert!(matches!(
            parsed.command,
            TopLevel::Follower {
                command: FollowerCommand::Switchover {
                    ref primary,
                    ref target,
                    skip_reattach: false,
                    ..
                }
            } if primary.as_deref() == Some("https://riffdb-0.example:7443")
                && target.as_deref() == Some("https://riffdb-1.example:7443")
        ));
    }

    #[test]
    // req: REP-005
    fn promotion_requires_both_stable_operations_and_exact_registration() {
        let args = [
            "riffdb",
            "follower",
            "promote",
            "--database-id",
            "018f22a1-7b3c-7def-8123-456789abcdef",
            "--history-incarnation",
            "1",
            "--leadership-epoch",
            "1",
            "--hold-id",
            "71717171717171717171717171717171",
            "--registration-generation",
            "18446744073709551615",
            "--operation-id",
            "018f22a1-7b3c-7def-8123-456789abcdef",
            "--fence-operation-id",
            "018f22a1-7b3c-7def-8123-456789abcdee",
        ];
        assert!(Cli::try_parse_from(args).is_ok());
        for index in [3, 5, 7, 9, 11, 13, 15] {
            let mut missing = args.to_vec();
            missing.drain(index..index + 2);
            assert!(Cli::try_parse_from(missing).is_err());
        }
        for index in [6, 8, 12] {
            let mut zero = args;
            zero[index] = "0";
            assert!(Cli::try_parse_from(zero).is_err());
        }
        for option in [
            "--new-history-incarnation",
            "--new-leadership-epoch",
            "--force",
        ] {
            let mut unsafe_selection = args.to_vec();
            unsafe_selection.push(option);
            assert!(Cli::try_parse_from(unsafe_selection).is_err());
        }
    }

    #[test]
    fn exact_command_tree_and_snake_case_values_parse() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "--output",
            "json",
            "demo",
            "budget",
            "--runner",
            "/tmp/runner",
            "--case",
            "same_key_replay",
        ])
        .expect("accepted command");
        assert_eq!(cli.output, Some(OutputMode::Json));
        assert!(matches!(
            cli.command,
            TopLevel::Demo {
                command: DemoCommand::Budget {
                    case: BudgetCase::SameKeyReplay,
                    ..
                }
            }
        ));
    }

    #[test]
    fn query_projected_parses_and_packed_flag_is_observed() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "query",
            "projected",
            "board",
            "--org-scope",
            r#"{"type":"uuid","value":"11111111-1111-1111-1111-111111111111"}"#,
            "--eq",
            r#"project_id={"type":"uuid","value":"22222222-2222-2222-2222-222222222222"}"#,
            "--range",
            r#"created_at=[{"type":"i64","value":"1"},null]"#,
            "--select",
            "title",
            "--order",
            "ticket_id",
            "--limit",
            "50",
            "--freshness",
            "available",
            "--packed",
            "--contract-lineage",
            "TicketDesk",
            "--contract-version",
            "1",
        ])
        .expect("accepted projected query");
        match cli.command {
            TopLevel::Query {
                command:
                    QueryCommand::Projected {
                        projection_name,
                        packed,
                        limit,
                        freshness,
                        range,
                        ..
                    },
            } => {
                assert_eq!(projection_name, "board");
                assert!(packed, "falsifiability (c): --packed must set packed=true");
                assert_eq!(limit.as_deref(), Some("50"));
                assert_eq!(freshness, "available");
                // JSON-array bounds reach the parser as one unsplit argument.
                assert_eq!(
                    range,
                    vec![r#"created_at=[{"type":"i64","value":"1"},null]"#.to_owned()]
                );
            }
            other => panic!("expected Query::Projected, got {other:?}"),
        }

        let row = Cli::try_parse_from([
            "riffdb",
            "query",
            "projected",
            "board",
            "--org-scope",
            r#"{"type":"uuid","value":"11111111-1111-1111-1111-111111111111"}"#,
            "--freshness",
            "available",
        ])
        .expect("row default");
        match row.command {
            TopLevel::Query {
                command: QueryCommand::Projected { packed: false, .. },
            } => {}
            other => panic!("default must not be packed: {other:?}"),
        }
    }

    #[test]
    fn query_vector_inspection_is_symbolic_and_bounded_at_the_cli_boundary() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "query",
            "inspect-vector",
            "Document",
            "embedding",
            "--partition",
            r#"{"type":"uuid","value":"11111111-1111-1111-1111-111111111111"}"#,
            "--kind",
            "outdated",
            "--limit",
            "20",
            "--cursor-hex",
            "00112233445566778899aabbccddeeff",
        ])
        .expect("accepted symbolic inspection");
        match cli.command {
            TopLevel::Query {
                command:
                    QueryCommand::InspectVector {
                        entity,
                        field,
                        kind,
                        limit,
                        cursor_hex,
                        ..
                    },
            } => {
                assert_eq!(entity, "Document");
                assert_eq!(field, "embedding");
                assert_eq!(kind, VectorInspectionKind::Outdated);
                assert_eq!(limit.as_deref(), Some("20"));
                assert_eq!(
                    cursor_hex.as_deref(),
                    Some("00112233445566778899aabbccddeeff")
                );
            }
            other => panic!("expected Query::InspectVector, got {other:?}"),
        }
    }

    #[test]
    fn query_projected_accepts_repeated_aggregate_and_group_by_flags() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "query",
            "projected",
            "board",
            "--org-scope",
            r#"{"type":"uuid","value":"11111111-1111-1111-1111-111111111111"}"#,
            "--group-by",
            "status",
            "--group-by",
            "project_id",
            "--aggregate",
            "count",
            "--aggregate",
            "sum:story_points",
            "--aggregate",
            "min:title",
            "--freshness",
            "available",
        ])
        .expect("accepted aggregate query");
        match cli.command {
            TopLevel::Query {
                command:
                    QueryCommand::Projected {
                        aggregate,
                        group_by,
                        ..
                    },
            } => {
                assert_eq!(
                    aggregate,
                    vec![
                        "count".to_owned(),
                        "sum:story_points".to_owned(),
                        "min:title".to_owned()
                    ],
                    "aggregates must arrive repeatable and in request order"
                );
                assert_eq!(group_by, vec!["status".to_owned(), "project_id".to_owned()]);
            }
            other => panic!("expected Query::Projected, got {other:?}"),
        }

        // A row query keeps both lists empty.
        let row = Cli::try_parse_from([
            "riffdb",
            "query",
            "projected",
            "board",
            "--org-scope",
            r#"{"type":"uuid","value":"11111111-1111-1111-1111-111111111111"}"#,
            "--freshness",
            "available",
        ])
        .expect("row default");
        match row.command {
            TopLevel::Query {
                command:
                    QueryCommand::Projected {
                        aggregate,
                        group_by,
                        ..
                    },
            } => {
                assert!(aggregate.is_empty());
                assert!(group_by.is_empty());
            }
            other => panic!("expected Query::Projected, got {other:?}"),
        }
    }

    #[test]
    fn retention_offline_verbs_parse() {
        let status = Cli::try_parse_from([
            "riffdb",
            "retention",
            "status",
            "--database-path",
            "/tmp/db.redb",
        ])
        .expect("status");
        assert!(matches!(
            status.command,
            TopLevel::Retention {
                command: RetentionCommand::Status { .. }
            }
        ));

        let hold = Cli::try_parse_from([
            "riffdb",
            "retention",
            "hold",
            "add",
            "--database-path",
            "/tmp/db.redb",
            "--hold-id",
            "cap",
            "--sequence",
            "10",
            "--reason",
            "test",
        ])
        .expect("hold add");
        assert!(matches!(
            hold.command,
            TopLevel::Retention {
                command: RetentionCommand::Hold {
                    command: RetentionHoldCommand::Add { .. }
                }
            }
        ));

        let prune = Cli::try_parse_from([
            "riffdb",
            "retention",
            "prune",
            "--database-path",
            "/tmp/db.redb",
            "--target-sequence",
            "5",
        ])
        .expect("prune");
        assert!(matches!(
            prune.command,
            TopLevel::Retention {
                command: RetentionCommand::Prune { .. }
            }
        ));

        let detach = Cli::try_parse_from([
            "riffdb",
            "retention",
            "projection-detach",
            "--database-path",
            "/tmp/db.redb",
            "--projection-id",
            "7",
            "--reason",
            "replay budget hold",
        ])
        .expect("detach");
        assert!(matches!(
            detach.command,
            TopLevel::Retention {
                command: RetentionCommand::ProjectionDetach { .. }
            }
        ));

        let reattach = Cli::try_parse_from([
            "riffdb",
            "retention",
            "projection-reattach",
            "--database-path",
            "/tmp/db.redb",
            "--projection-id",
            "7",
            "--reason",
            "budget restored",
        ])
        .expect("reattach");
        assert!(matches!(
            reattach.command,
            TopLevel::Retention {
                command: RetentionCommand::ProjectionReattach { .. }
            }
        ));
    }

    #[test]
    fn durable_format_commands_require_explicit_closed_database_paths() {
        let preflight = Cli::try_parse_from([
            "riffdb",
            "storage",
            "preflight",
            "--database-path",
            "/home/operator/data/application.redb",
        ])
        .expect("storage preflight");
        assert!(matches!(
            preflight.command,
            TopLevel::Storage {
                command: StorageCommand::Preflight { .. }
            }
        ));

        // ADR-0399 decision 7: no release before 1.0 upgrades a store, so the
        // storage group has no upgrade subcommand.
        let error = Cli::try_parse_from([
            "riffdb",
            "storage",
            "upgrade",
            "--database-path",
            "/data/application.redb",
        ])
        .expect_err("removed upgrade command");
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidSubcommand);

        let compact = Cli::try_parse_from([
            "riffdb",
            "storage",
            "compact",
            "--database-path",
            "/home/operator/data/application.redb",
        ])
        .expect("storage compact");
        assert!(matches!(
            compact.command,
            TopLevel::Storage {
                command: StorageCommand::Compact { .. }
            }
        ));
    }

    #[test]
    fn dev_is_a_first_class_bounded_top_level_command() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "dev",
            "--role",
            "ticketdesk-application",
            "--seed",
            "--seed-concurrency",
            "4",
        ])
        .expect("accepted dev command");
        assert!(matches!(
            cli.command,
            TopLevel::Dev {
                role,
                seed: true,
                seed_concurrency,
                ..
            } if role == "ticketdesk-application" && seed_concurrency == "4"
        ));
        let run = Cli::try_parse_from(["riffdb", "dev", "--seed", "--run"])
            .expect("accepted generated application run");
        assert!(matches!(
            run.command,
            TopLevel::Dev {
                run: true,
                seed: true,
                go_runner_package: None,
                ..
            }
        ));
        let nested_go = Cli::try_parse_from([
            "riffdb",
            "dev",
            "--run",
            "--go-runner-package",
            "cmd/server",
        ])
        .expect("accepted nested Go runner package");
        assert!(matches!(
            nested_go.command,
            TopLevel::Dev { go_runner_package, .. }
                if go_runner_package.as_deref() == Some(std::ffi::OsStr::new("cmd/server"))
        ));
        assert!(
            Cli::try_parse_from(["riffdb", "dev", "--go-runner-package", "cmd/server"]).is_err()
        );
        assert!(Cli::try_parse_from(["riffdb", "dev", "--run", "--watch"]).is_err());
    }

    #[test]
    fn contextual_commands_require_exact_generated_identity_and_lease_evidence() {
        let module = "ab".repeat(32);
        let next = Cli::try_parse_from([
            "riffdb",
            "contextual",
            "next",
            "--module-hash",
            &module,
            "--operation",
            "TriageTicket",
            "--consumer-name",
            "triage-worker",
            "--parameter",
            "organization_id={\"type\":\"string\",\"value\":\"acme\"}",
            "--wait-nanos",
            "1000000",
        ])
        .expect("contextual next");
        assert!(matches!(
            next.command,
            TopLevel::Contextual {
                command: ContextualCommand::Next { wait_nanos, .. }
            } if wait_nanos == "1000000"
        ));

        let react = Cli::try_parse_from([
            "riffdb",
            "contextual",
            "react",
            "--module-hash",
            &module,
            "--operation",
            "TriageTicket",
            "--consumer-name",
            "triage-worker",
            "--reaction",
            "comment",
            "--causation-token",
            &"cd".repeat(33),
            "--command-name",
            "CreateComment",
            "--input",
            "comment.json",
            "--expected-version",
            "1",
        ])
        .expect("contextual reaction");
        assert!(matches!(
            react.command,
            TopLevel::Contextual {
                command: ContextualCommand::React { command_name, .. }
            } if command_name == "CreateComment"
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "contextual",
                "ack",
                "--module-hash",
                &module,
                "--operation",
                "TriageTicket",
                "--consumer-name",
                "triage-worker",
            ])
            .is_err()
        );
    }

    #[test]
    fn new_is_application_first_and_has_no_kernel_mode() {
        let cli = Cli::try_parse_from(["riffdb", "new", "inventory", "--language", "typescript"])
            .expect("accepted scaffold command");
        assert!(matches!(
            cli.command,
            TopLevel::New {
                application,
                language: ApplicationLanguage::Typescript,
                ..
            } if application == "inventory"
        ));
        let python = Cli::try_parse_from(["riffdb", "new", "inventory", "--language", "python"])
            .expect("accepted Python scaffold command");
        assert!(matches!(
            python.command,
            TopLevel::New {
                language: ApplicationLanguage::Python,
                ..
            }
        ));
        let go = Cli::try_parse_from(["riffdb", "new", "inventory", "--language", "go"])
            .expect("accepted Go scaffold command");
        assert!(matches!(
            go.command,
            TopLevel::New {
                language: ApplicationLanguage::Go,
                ..
            }
        ));
        assert!(Cli::try_parse_from(["riffdb", "new", "inventory", "--kernel"]).is_err());
    }

    #[test]
    fn database_shaped_project_verbs_are_additive_and_exact() {
        let init = Cli::try_parse_from([
            "riffdb",
            "init",
            "inventory",
            "--generator",
            "rust",
            "--generator",
            "typescript",
        ])
        .expect("project init");
        assert!(matches!(
            init.command,
            TopLevel::Init {
                application: Some(application),
                generators,
                starter: false,
            }
                if application == "inventory"
                    && generators == vec![ApplicationGenerator::Rust, ApplicationGenerator::Typescript]
        ));
        let starter_init = Cli::try_parse_from([
            "riffdb",
            "init",
            "inventory",
            "--generator",
            "typescript",
            "--starter",
        ])
        .expect("project starter init");
        assert!(matches!(
            starter_init.command,
            TopLevel::Init {
                application: Some(application),
                generators,
                starter: true,
            }
                if application == "inventory"
                    && generators == vec![ApplicationGenerator::Typescript]
        ));

        let accepted = "ab".repeat(32);
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "push", "--accept-lock", &accepted, "--generate"])
                .expect("accepted push")
                .command,
            TopLevel::Push {
                accept_lock: Some(hash),
                generate: true,
                migrate: false,
                offline: false,
                ..
            } if hash == accepted
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "dev", "--reset", "--watch"])
                .expect("dev reset")
                .command,
            TopLevel::Dev {
                reset: true,
                watch: true,
                ..
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "generate"])
                .expect("generate")
                .command,
            TopLevel::Generate {
                sync_manifest: false,
                sync_role: None
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "agent", "init"])
                .expect("agent init")
                .command,
            TopLevel::Agent {
                command: AgentCommand::Init
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "status"])
                .expect("status")
                .command,
            TopLevel::Status
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "diff"])
                .expect("diff")
                .command,
            TopLevel::Diff
        ));

        let operation = "018f2f85-3c20-7a31-8f11-112233445566";
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "migrate",
                "apply",
                "--operation-id",
                operation,
                "--confirm-apply",
                &accepted,
            ])
            .expect("project migration apply")
            .command,
            TopLevel::Migrate {
                command: ProjectMigrationCommand::Apply {
                    operation_id,
                    confirm_apply,
                    offline: false,
                }
            } if operation_id == operation && confirm_apply == accepted
        ));
        assert!(Cli::try_parse_from(["riffdb", "migrate", "apply"]).is_err());
    }

    #[test]
    fn application_source_and_lock_operations_are_explicit_and_closed() {
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "migration",
                "plan",
                "--application",
                "custom.application.json"
            ])
            .expect("migration plan")
            .command,
            TopLevel::Migration {
                command: MigrationCommand::Plan { application, .. }
            } if application == "custom.application.json"
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "conformance",
                "adapter.conformance.json",
                "--plan",
                "installation-plan.json",
            ])
            .expect("adapter conformance check")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::Conformance {
                    manifest,
                    plan: Some(plan),
                }
            } if manifest == "adapter.conformance.json" && plan == "installation-plan.json"
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "migrate", "--to", "v2"])
                .expect("migration preview")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Migrate { write: false, .. }
            }
        ));
        assert!(Cli::try_parse_from(["riffdb", "application", "migrate", "--to", "v3"]).is_err());
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "check"])
                .expect("check")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Check {
                    source_only: false,
                    ..
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "check", "--source-only"])
                .expect("source-only check")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Check {
                    source_only: true,
                    ..
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "check", "--refusals"])
                .expect("refusal-class check")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Check { refusals: true, .. }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "lock", "--write"])
                .expect("write")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Lock {
                    write: true,
                    check: false,
                    ..
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "lock"])
                .expect("default lock write")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Lock {
                    write: false,
                    check: false,
                    ..
                }
            }
        ));
        assert!(
            Cli::try_parse_from(["riffdb", "application", "lock", "--write", "--check"]).is_err()
        );
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "application", "generate", "--locked"])
                .expect("locked generation")
                .command,
            TopLevel::Application {
                command: ApplicationCommand::Generate { locked: true, .. }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "runtime-catalog",
                "custom.application.json",
                "--lock",
                "custom.application.lock.json",
                "--catalog-output",
                "/tmp/runtime-catalog.json",
            ])
            .expect("runtime catalog")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::RuntimeCatalog { source, lock, catalog_output }
            } if source == "custom.application.json"
                && lock == "custom.application.lock.json"
                && catalog_output == "/tmp/runtime-catalog.json"
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "deploy",
                "--provision-role",
                "TicketDeskAgent",
                "--tenant",
                "organization_acme",
                "--seed",
                "--seed-concurrency",
                "16",
                "--replace-role-credential",
                "--installation-plan",
                "installation-plan.json",
                "--installation-campaign-id",
                "018f2f85-3c20-7a31-8f11-112233445566",
            ])
            .expect("locked installed deployment")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::Deploy {
                    provision_role: Some(role),
                    tenant: Some(tenant),
                    seed: true,
                    seed_concurrency,
                    replace_expired_credential: true,
                    installation_plan: Some(installation_plan),
                    installation_campaign_id: Some(installation_campaign_id),
                    ..
                }
            } if role == "TicketDeskAgent"
                && tenant == "organization_acme"
                && seed_concurrency == "16"
                && installation_plan == "installation-plan.json"
                && installation_campaign_id == "018f2f85-3c20-7a31-8f11-112233445566"
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "deploy",
                "--installation-plan",
                "installation-plan.json",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "deploy",
                "--installation-campaign-id",
                "018f2f85-3c20-7a31-8f11-112233445566",
            ])
            .is_err()
        );
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "bind-dev-role",
                "--role",
                "TicketDeskAgent",
                "--replace-expired-credential",
            ])
            .expect("legacy replacement alias")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::BindDevRole {
                    replace_expired_credential: true,
                    ..
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "bind-dev-role",
                "--role",
                "TicketDeskAgent",
                "--tenant",
                "organization_acme",
            ])
            .expect("standalone development role bind")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::BindDevRole { role, tenant: Some(tenant), .. }
            } if role == "TicketDeskAgent" && tenant == "organization_acme"
        ));

        let campaign_id = "018f2f85-3c20-7a31-8f11-112233445566";
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "install",
                "--plan",
                "installation-plan.json",
                "--campaign-id",
                campaign_id,
                "--driver-proof",
                "rust",
                "--driver-proof",
                "typescript",
            ])
            .expect("exact application installation")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::Install {
                    plan,
                    campaign_id: parsed,
                    driver_proof,
                    seed_receipts: None,
                }
            } if plan == "installation-plan.json"
                && parsed == campaign_id
                && driver_proof == [ApplicationLanguage::Rust, ApplicationLanguage::Typescript]
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "install",
                "--plan",
                "installation-plan.json",
                "--campaign-id",
                campaign_id,
                "--seed-receipts",
                "seed-receipts.json",
            ])
            .expect("exact seed completion")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::Install {
                    seed_receipts: Some(path),
                    driver_proof,
                    ..
                }
            } if path == "seed-receipts.json" && driver_proof.is_empty()
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "install",
                "--plan",
                "installation-plan.json",
                "--campaign-id",
                campaign_id,
                "--driver-proof",
                "rust",
                "--seed-receipts",
                "seed-receipts.json",
            ])
            .is_err(),
            "one resume request can complete only one external stage"
        );
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "installation",
                "--campaign-id",
                campaign_id,
            ])
            .expect("application installation observation")
            .command,
            TopLevel::Application {
                command: ApplicationCommand::Installation { campaign_id: parsed }
            } if parsed == campaign_id
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "application",
                "install",
                "--plan",
                "installation-plan.json",
            ])
            .is_err()
        );
    }

    #[test]
    fn migration_administration_commands_require_explicit_identity_and_confirmation() {
        let operation = "018f2f85-3c20-7a31-8f11-112233445566";
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "migration",
                "check",
                "--operation-id",
                operation,
                "--migration-hash",
                &"ab".repeat(32),
            ])
            .expect("migration check")
            .command,
            TopLevel::Migration {
                command: MigrationCommand::Check { operation_id, migration_hash, .. }
            } if operation_id == operation && migration_hash == Some("ab".repeat(32))
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "migration",
                "apply",
                "--operation-id",
                operation,
                "--confirm-apply",
                &"ab".repeat(32),
            ])
            .expect("migration apply")
            .command,
            TopLevel::Migration {
                command: MigrationCommand::Apply { operation_id, confirm_apply, .. }
            } if operation_id == operation && confirm_apply == "ab".repeat(32)
        ));
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "migration", "operation", operation])
                .expect("migration operation")
                .command,
            TopLevel::Migration {
                command: MigrationCommand::Operation { operation_id }
            } if operation_id == operation
        ));
        assert!(Cli::try_parse_from(["riffdb", "migration", "check"]).is_err());
        assert!(
            Cli::try_parse_from(["riffdb", "migration", "apply", "--operation-id", operation,])
                .is_err()
        );
    }

    #[test]
    fn command_batch_is_symbolic_and_has_no_bulk_write_escape_hatch() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "command",
            "batch",
            "CreateTicket",
            "tickets.jsonl",
            "--concurrency",
            "16",
            "--checkpoint",
            "tickets.checkpoint.json",
            "--error-outcome",
            "InvalidInput",
            "--progress",
            "--application",
            "riffdb.application.json",
        ])
        .expect("symbolic batch");
        assert!(matches!(
            cli.command,
            TopLevel::Command {
                command: CommandCommand::Batch {
                    command_name,
                    concurrency,
                    idempotency_field: None,
                    progress: true,
                    application: Some(application),
                    ..
                }
            } if command_name == "CreateTicket"
                && concurrency == "16"
                && application == "riffdb.application.json"
        ));
        let explicit = Cli::try_parse_from([
            "riffdb",
            "command",
            "batch",
            "CreateTicket",
            "tickets.jsonl",
            "--idempotency-field",
            "request_key",
        ])
        .expect("explicit standalone idempotency field");
        assert!(matches!(
            explicit.command,
            TopLevel::Command {
                command: CommandCommand::Batch {
                    idempotency_field: Some(field),
                    application: None,
                    ..
                }
            } if field == "request_key"
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "command",
                "batch",
                "CreateTicket",
                "tickets.jsonl",
                "--entity-type-id",
                "2",
            ])
            .is_err()
        );
    }

    #[test]
    fn symbolic_role_commands_never_accept_masks_or_stable_ids() {
        let cli = Cli::try_parse_from([
            "riffdb",
            "role",
            "describe",
            "riffdb.application.json",
            "--role",
            "HelpdeskAgent",
        ])
        .expect("symbolic role command");
        assert!(matches!(
            cli.command,
            TopLevel::Role {
                command: RoleCommand::Describe { role, .. }
            } if role == "HelpdeskAgent"
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "role",
                "bind",
                "riffdb.application.json",
                "--role",
                "HelpdeskAgent",
                "--principal",
                "app:helpdesk",
                "--actor-kind",
                "service",
                "--audience",
                "helpdesk",
                "--credential-output",
                "helpdesk.credential",
                "--field-id",
                "7",
            ])
            .is_err()
        );

        let protected = Cli::try_parse_from([
            "riffdb",
            "role",
            "bind",
            "riffdb.application.json",
            "--role",
            "HelpdeskAgent",
            "--principal",
            "00000000-0000-0000-0000-000000000007",
            "--actor-kind",
            "service",
            "--audience",
            "helpdesk",
            "--credential-output",
            "helpdesk.credential",
            "--principal-facts",
            "principal-facts.json",
        ]);
        assert!(
            protected.is_ok(),
            "protected role binding must accept one operator-owned facts document: {protected:?}"
        );
    }

    #[test]
    fn export_commands_expose_only_closed_symbolic_scope_and_bounded_pages() {
        let operation = "018f2f85-3c20-7a31-8f11-112233445566";
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "export",
                "start",
                "--lineage",
                "TicketDesk",
                "--scope",
                "principal",
                "--entities",
                "--events",
                "--lease-seconds",
                "900",
                "--operation-id",
                operation,
            ])
            .expect("symbolic export start")
            .command,
            TopLevel::Export {
                command: ExportCommand::Start {
                    lineage,
                    scope: ExportScope::Principal,
                    entities: true,
                    events: true,
                    operation_id: Some(parsed),
                    ..
                }
            } if lineage == "TicketDesk" && parsed == operation
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "export",
                "page",
                "--operation-id",
                operation,
                "--cursor",
                "AQID",
                "--jsonl",
                "ticketdesk-0001.jsonl",
            ])
            .expect("bounded export page")
            .command,
            TopLevel::Export {
                command: ExportCommand::Page { max_rows, .. }
            } if max_rows == "500"
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "export",
                "start",
                "--lineage",
                "TicketDesk",
                "--scope",
                "whole",
                "--entity-type-id",
                "2",
            ])
            .is_err()
        );
    }

    #[test]
    fn reimport_commands_require_exact_source_identity_and_never_accept_raw_rows() {
        let campaign = "018f2f85-3c20-7a31-8f11-112233445566";
        let operation = "018f2f85-3c20-7a31-8f11-112233445577";
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "reimport",
                "start",
                "--lineage",
                "TicketDesk",
                "--scope",
                "whole",
                "--portability-manifest",
                "portability.json",
                "--export-manifest",
                "manifest.json",
                "--export-receipt",
                "receipt.json",
                "--campaign-id",
                campaign,
            ])
            .expect("closed reimport start")
            .command,
            TopLevel::Reimport {
                command: ReimportCommand::Start {
                    scope: ReimportScope::Whole,
                    campaign_id: Some(parsed),
                    ..
                }
            } if parsed == campaign
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "riffdb",
                "reimport",
                "page",
                "--campaign-id",
                campaign,
                "--export-operation-id",
                operation,
                "--page-number",
                "1",
                "--jsonl",
                "page.jsonl",
                "--page-hash",
                "0101010101010101010101010101010101010101010101010101010101010101",
                "--operation-complete",
                "--class-complete",
            ])
            .expect("hash-bound terminal page")
            .command,
            TopLevel::Reimport {
                command: ReimportCommand::Page {
                    operation_complete: true,
                    class_complete: true,
                    next_cursor: None,
                    ..
                }
            }
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "reimport",
                "page",
                "--campaign-id",
                campaign,
                "--jsonl",
                "page.jsonl",
            ])
            .is_err(),
            "a raw JSONL import without source operation/page/hash is unrepresentable"
        );
    }

    #[test]
    // req: REP-007, AFC-007
    fn archive_restore_stop_requires_archive_and_a_positive_application_sequence() {
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "storage",
                "restore",
                "base",
                "--stop-at-sequence",
                "7"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "storage",
                "restore",
                "base",
                "--archive",
                "daily",
                "--stop-at-sequence",
                "0"
            ])
            .is_err()
        );
        assert!(
            matches!(Cli::try_parse_from(["riffdb", "storage", "restore", "base", "--archive", "daily", "--stop-at-sequence", "7"]).unwrap().command,
            TopLevel::Storage { command: StorageCommand::Restore { archive, stop_at_sequence: Some(7), .. } } if archive == "daily")
        );
        assert!(matches!(
            Cli::try_parse_from(["riffdb", "storage", "restore", "base", "--archive", "daily"])
                .unwrap()
                .command,
            TopLevel::Storage {
                command: StorageCommand::Restore {
                    stop_at_sequence: None,
                    ..
                }
            }
        ));
        assert!(
            Cli::try_parse_from(["riffdb", "backup", "restore", "base", "--archive", "daily"])
                .is_err()
        );
    }

    #[test]
    fn aliases_and_extra_commands_fail_closed() {
        assert!(Cli::try_parse_from(["riffdb", "backup"]).is_err());
        assert!(
            Cli::try_parse_from(["riffdb", "backup", "create", ".maintenance"]).is_ok(),
            "clap leaves semantic backup-name validation to the checked type"
        );
        assert!(Cli::try_parse_from(["riffdb", "backup", "retire", "older"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "demo",
                "budget",
                "--runner=/tmp/runner",
                "--case",
                "same-key-replay"
            ])
            .is_err()
        );
    }

    // req: DX-004, DX-005, DX-014, DX-016, DX-017, DX-046
    #[test]
    fn inline_query_manifest_sync_and_dev_tenant_flags_parse_with_bounded_rules() {
        let inline_query = Cli::try_parse_from([
            "riffdb",
            "query",
            "run",
            "--inline",
            "query AdHoc($id: Item.item_id) { one item from Item where item_id == $id else NotFound return Found { item: item { item_id } } outcomes Found | NotFound }",
            "--param",
            "id=018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10",
            "--params-json",
            "{\"extra\":1}",
            "--contract-lineage",
            "Inventory",
            "--contract-version",
            "1",
        ])
        .expect("inline query run");
        assert!(matches!(
            inline_query.command,
            TopLevel::Query {
                command: QueryCommand::Run {
                    source: None,
                    inline: Some(_),
                    param,
                    params_json: Some(_),
                    ..
                }
            } if param == vec!["id=018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10"]
        ));
        assert!(
            Cli::try_parse_from([
                "riffdb",
                "query",
                "run",
                "query.riffq",
                "--inline",
                "query Q() {}",
                "--contract-lineage",
                "Inventory",
                "--contract-version",
                "1",
            ])
            .is_err()
        );

        let generate_sync = Cli::try_parse_from([
            "riffdb",
            "generate",
            "--sync-manifest",
            "--sync-role",
            "admin",
        ])
        .expect("generate --sync-manifest --sync-role");
        assert!(matches!(
            generate_sync.command,
            TopLevel::Generate {
                sync_manifest: true,
                sync_role: Some(role),
            } if role == "admin"
        ));

        let dev_tenant = Cli::try_parse_from([
            "riffdb",
            "dev",
            "--role",
            "tenant-member",
            "--tenant",
            "acme-corp",
            "--sync-manifest",
        ])
        .expect("dev --tenant --sync-manifest");
        assert!(matches!(
            dev_tenant.command,
            TopLevel::Dev {
                role,
                tenant: Some(tenant),
                sync_manifest: true,
                ..
            } if role == "tenant-member" && tenant == "acme-corp"
        ));
        let telemetry_summary =
            Cli::try_parse_from(["riffdb", "telemetry", "summarize", "flight.ndjson"])
                .expect("telemetry summarize");
        assert!(matches!(
            telemetry_summary.command,
            TopLevel::Telemetry {
                command: TelemetryCommand::Summarize { path }
            } if path == "flight.ndjson"
        ));

        let tls_issue = Cli::try_parse_from([
            "riffdb",
            "--tls-client-cert",
            "client.pem",
            "--tls-client-key",
            "client.key",
            "tls",
            "issue",
            "--out-dir",
            "tls-bundle",
            "--endpoint",
            "https://db.internal.example.com:8443",
            "--validity-days",
            "90",
            "--issue-client",
        ])
        .expect("tls issue with mTLS client flags");
        assert_eq!(tls_issue.tls_client_cert.as_deref(), Some("client.pem"));
        assert_eq!(tls_issue.tls_client_key.as_deref(), Some("client.key"));
        assert!(matches!(
            tls_issue.command,
            TopLevel::Tls {
                command: TlsCommand::Issue {
                    out_dir,
                    endpoint: Some(endpoint),
                    ref san_dns,
                    ref san_ip,
                    validity_days: 90,
                    issue_client: true,
                }
            } if out_dir == "tls-bundle"
                && endpoint == "https://db.internal.example.com:8443"
                && san_dns.is_empty()
                && san_ip.is_empty()
        ));

        let tls_issue_multi_san = Cli::try_parse_from([
            "riffdb",
            "tls",
            "issue",
            "--out-dir",
            "tls-bundle",
            "--san-dns",
            "localhost",
            "--san-dns",
            "riffdbd",
            "--san-ip",
            "127.0.0.1",
        ])
        .expect("tls issue with --san-dns and --san-ip");
        assert!(matches!(
            tls_issue_multi_san.command,
            TopLevel::Tls {
                command: TlsCommand::Issue {
                    out_dir,
                    endpoint: None,
                    ref san_dns,
                    ref san_ip,
                    validity_days: 365,
                    issue_client: false,
                }
            } if out_dir == "tls-bundle"
                && san_dns == &["localhost", "riffdbd"]
                && san_ip == &["127.0.0.1"]
        ));
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum TelemetryCommand {
    /// Aggregates a bounded flight-recorder NDJSON file into throughput, latency, and byte growth metrics.
    Summarize {
        #[arg(value_name = "PATH")]
        path: OsString,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum TlsCommand {
    /// Mints a local CA, server leaf certificate bound to the canonical HTTPS endpoint or SANs, and optional mTLS client identity.
    Issue {
        #[arg(long, value_name = "DIRECTORY")]
        out_dir: OsString,
        #[arg(
            long,
            value_name = "HTTPS_ENDPOINT",
            required_unless_present_any = ["san_dns", "san_ip"]
        )]
        endpoint: Option<String>,
        /// DNS Subject Alternative Name for the server certificate (repeatable).
        #[arg(long = "san-dns", value_name = "DNS_NAME")]
        san_dns: Vec<String>,
        /// IP Subject Alternative Name for the server certificate (repeatable).
        #[arg(long = "san-ip", value_name = "IP_ADDRESS")]
        san_ip: Vec<String>,
        #[arg(long, default_value = "365", value_name = "1..3650")]
        validity_days: u16,
        #[arg(long)]
        issue_client: bool,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum OutboxCommand {
    Archive {
        #[command(subcommand)]
        command: LocalArchiveCommand,
    },
}
#[derive(Debug, Subcommand)]
pub(crate) enum LocalArchiveCommand {
    /// Validates bounded pages without exposing event payloads. Requires exclusive archive custody.
    Inspect {
        #[arg(long, value_name = "ABSOLUTE_DIRECTORY")]
        directory: OsString,
        #[arg(long, value_name = "32_HEX_DATABASE_ID")]
        database_id: String,
        #[arg(long, default_value = "1", value_parser = clap::value_parser!(u16).range(1..=256), value_name = "1..256")]
        max_pages: u16,
    },
}
