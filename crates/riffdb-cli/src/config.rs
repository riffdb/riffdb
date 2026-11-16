use std::env;
use std::ffi::{OsStr, OsString};
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::time::Duration;

use riffdb_config::{
    CanonicalHttpsEndpoint, ClientTlsIdentity, ClientTrustRootConfig, ProtectedFilePath,
    TlsClientConfig, TlsServerIdentity,
};
use riffdb_types::DatabaseAlias;
use serde::Deserialize;

use crate::cli::{Cli, OutputMode};
use crate::config_diagnostics::{
    ConfigCause, ConfigSetting, ConfigSource, ConfigurationDiagnostic,
};
use crate::input::{MAX_CONFIG_BYTES, read_file, validate_path};

const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:7443";
const DEFAULT_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone)]
pub(crate) struct EffectiveConfig {
    pub(crate) endpoint: String,
    pub(crate) database: DatabaseAlias,
    pub(crate) output: OutputMode,
    pub(crate) max_attempts: u32,
    pub(crate) credential_file: Option<PathBuf>,
    pub(crate) tls: Option<TlsClientConfig>,
    pub(crate) config_file: Option<PathBuf>,
    pub(crate) project_mode: bool,
    pub(crate) sources: [ConfigSource; 10],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConfigError {
    Invalid,
    Detailed(ConfigSetting, ConfigCause),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ResolutionError {
    output: OutputMode,
    hint: Option<&'static str>,
    diagnostic: ConfigurationDiagnostic,
}

impl ResolutionError {
    pub(crate) const fn diagnostic(self) -> ConfigurationDiagnostic {
        self.diagnostic
    }

    pub(crate) const fn output(self) -> OutputMode {
        self.output
    }

    pub(crate) const fn hint(self) -> Option<&'static str> {
        self.hint
    }
}

pub(crate) trait Environment {
    fn value(&self, name: &str) -> Option<OsString>;
}

pub(crate) struct ProcessEnvironment;

impl Environment for ProcessEnvironment {
    fn value(&self, name: &str) -> Option<OsString> {
        env::var_os(name)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigDocument {
    client: Option<ClientDocument>,
    project: Option<ProjectDocument>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectDocument {
    schema: String,
    generators: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ProjectGenerator {
    Rust,
    Go,
    Typescript,
    Python,
    Mcp,
}

impl ProjectGenerator {
    pub(crate) const fn from_surface(
        surface: riffdb_query_module::GeneratedApplicationSurface,
    ) -> Self {
        match surface {
            riffdb_query_module::GeneratedApplicationSurface::Rust => Self::Rust,
            riffdb_query_module::GeneratedApplicationSurface::Go => Self::Go,
            riffdb_query_module::GeneratedApplicationSurface::TypeScript => Self::Typescript,
            riffdb_query_module::GeneratedApplicationSurface::Python => Self::Python,
            riffdb_query_module::GeneratedApplicationSurface::Mcp => Self::Mcp,
        }
    }

    pub(crate) const fn surface(self) -> riffdb_query_module::GeneratedApplicationSurface {
        match self {
            Self::Rust => riffdb_query_module::GeneratedApplicationSurface::Rust,
            Self::Go => riffdb_query_module::GeneratedApplicationSurface::Go,
            Self::Typescript => riffdb_query_module::GeneratedApplicationSurface::TypeScript,
            Self::Python => riffdb_query_module::GeneratedApplicationSurface::Python,
            Self::Mcp => riffdb_query_module::GeneratedApplicationSurface::Mcp,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        self.surface().key()
    }

    fn parse(value: &str) -> Option<Self> {
        riffdb_query_module::GeneratedApplicationSurface::parse(value).map(Self::from_surface)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProjectConfig {
    root: PathBuf,
    schema: PathBuf,
    generators: Vec<ProjectGenerator>,
    endpoint: String,
    database: String,
}

impl ProjectConfig {
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn schema(&self) -> &Path {
        &self.schema
    }

    pub(crate) fn generators(&self) -> &[ProjectGenerator] {
        &self.generators
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub(crate) fn database(&self) -> &str {
        &self.database
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientDocument {
    endpoint: Option<String>,
    database: Option<String>,
    output: Option<String>,
    max_attempts: Option<u32>,
    credential_file: Option<String>,
    tls_trust_root: Option<String>,
    tls_server_name: Option<String>,
    tls_client_cert: Option<String>,
    tls_client_key: Option<String>,
}

pub(crate) fn resolve(
    cli: &Cli,
    environment: &dyn Environment,
) -> Result<EffectiveConfig, ResolutionError> {
    let environment_output = environment.value("RIFFDB_OUTPUT");
    let explicit_output = explicit_output(cli.output, environment_output.as_ref());
    let environment_config = environment.value("RIFFDB_CONFIG");
    let config_source =
        ConfigSource::selected(cli.config.is_some(), environment_config.is_some(), false);
    let error = |output, setting, source, cause: ConfigCause| ResolutionError {
        output,
        hint: Some(cause.fix()),
        diagnostic: ConfigurationDiagnostic::new(setting, source, cause),
    };
    let config_path = selected_os(cli.config.as_ref(), environment_config, None).map_err(|_| {
        error(
            explicit_output,
            ConfigSetting::Config,
            config_source,
            ConfigCause::PathInvalid,
        )
    })?;
    let document = match config_path.as_ref() {
        Some(path) => read_resolution_document(Path::new(path)).map_err(|(setting, cause)| {
            error(
                explicit_output,
                setting,
                if setting == ConfigSetting::Config {
                    config_source
                } else {
                    ConfigSource::File
                },
                cause,
            )
        })?,
        None => ConfigDocument::default(),
    };
    let client = document.client.unwrap_or_default();
    let output_source = ConfigSource::selected(
        cli.output.is_some(),
        environment_output.is_some(),
        client.output.is_some(),
    );
    let output = match selected_string(
        cli.output.map(output_text),
        environment_output,
        client.output.as_deref(),
        "human",
    )
    .map_err(|_| {
        error(
            explicit_output,
            ConfigSetting::Output,
            output_source,
            ConfigCause::ValueInvalid,
        )
    })?
    .as_str()
    {
        "human" => OutputMode::Human,
        "json" => OutputMode::Json,
        "json-v2" => OutputMode::JsonV2,
        _ => {
            return Err(error(
                explicit_output,
                ConfigSetting::Output,
                output_source,
                ConfigCause::ValueInvalid,
            ));
        }
    };
    let mut sources = [ConfigSource::Default; 10];
    sources[ConfigSetting::Config.index()] = config_source;
    sources[ConfigSetting::Output.index()] = output_source;
    let mut select = |setting: ConfigSetting,
                      flag: Option<&str>,
                      key: &str,
                      file: Option<&str>,
                      default: &str| {
        let selected_environment = environment.value(key);
        let source = ConfigSource::selected(
            flag.is_some(),
            selected_environment.is_some(),
            file.is_some(),
        );
        sources[setting.index()] = source;
        selected_string(flag, selected_environment, file, default)
            .map_err(|_| error(output, setting, source, ConfigCause::ValueInvalid))
    };
    let endpoint = select(
        ConfigSetting::Endpoint,
        cli.endpoint.as_deref(),
        "RIFFDB_ENDPOINT",
        client.endpoint.as_deref(),
        DEFAULT_ENDPOINT,
    )?;
    let database = select(
        ConfigSetting::Database,
        cli.database.as_deref(),
        "RIFFDB_DATABASE",
        client.database.as_deref(),
        riffdb_types::DEFAULT_DATABASE_ALIAS,
    )?;
    let mut tls_select =
        |setting: ConfigSetting, flag: Option<&str>, key: &str, file: Option<&str>| {
            let value = select(setting, flag, key, file, "");
            // Optional absence is distinct from an explicitly empty winning value.
            match value {
                Ok(value) if value.is_empty() => Ok(None),
                Ok(value) => Ok(Some(value)),
                Err(error) => Err(error),
            }
        };
    let tls_trust_root = tls_select(
        ConfigSetting::TlsTrustRoot,
        cli.tls_trust_root.as_deref(),
        "RIFFDB_TLS_TRUST_ROOT",
        client.tls_trust_root.as_deref(),
    )?;
    let tls_server_name = tls_select(
        ConfigSetting::TlsServerName,
        cli.tls_server_name.as_deref(),
        "RIFFDB_TLS_SERVER_NAME",
        client.tls_server_name.as_deref(),
    )?;
    let tls_client_cert = tls_select(
        ConfigSetting::TlsClientCert,
        cli.tls_client_cert.as_deref(),
        "RIFFDB_TLS_CLIENT_CERT",
        client.tls_client_cert.as_deref(),
    )?;
    let tls_client_key = tls_select(
        ConfigSetting::TlsClientKey,
        cli.tls_client_key.as_deref(),
        "RIFFDB_TLS_CLIENT_KEY",
        client.tls_client_key.as_deref(),
    )?;
    validate_endpoint(&endpoint).map_err(|_| {
        error(
            output,
            ConfigSetting::Endpoint,
            sources[ConfigSetting::Endpoint.index()],
            ConfigCause::EndpointInvalid,
        )
    })?;
    let database = DatabaseAlias::new(database).map_err(|_| {
        error(
            output,
            ConfigSetting::Database,
            sources[ConfigSetting::Database.index()],
            ConfigCause::DatabaseInvalid,
        )
    })?;
    let attempt_environment = environment.value("RIFFDB_MAX_ATTEMPTS");
    let attempt_source = ConfigSource::selected(
        cli.max_attempts.is_some(),
        attempt_environment.is_some(),
        client.max_attempts.is_some(),
    );
    sources[ConfigSetting::MaxAttempts.index()] = attempt_source;
    let attempts = match (&cli.max_attempts, attempt_environment) {
        (Some(value), _) => parse_attempts(value),
        (None, Some(value)) => parse_os_attempts(&value),
        (None, None) => Ok(client.max_attempts.unwrap_or(DEFAULT_ATTEMPTS)),
    }
    .map_err(|_| {
        error(
            output,
            ConfigSetting::MaxAttempts,
            attempt_source,
            ConfigCause::RetryBounds,
        )
    })?;
    if !(1..=10).contains(&attempts) {
        return Err(error(
            output,
            ConfigSetting::MaxAttempts,
            attempt_source,
            ConfigCause::RetryBounds,
        ));
    }
    let credential_environment = environment.value("RIFFDB_CREDENTIAL_FILE");
    let credential_source = ConfigSource::selected(
        cli.credential_file.is_some(),
        credential_environment.is_some(),
        client.credential_file.is_some(),
    );
    sources[ConfigSetting::CredentialFile.index()] = credential_source;
    let credential_file = selected_os(
        cli.credential_file.as_ref(),
        credential_environment,
        client.credential_file.map(OsString::from),
    )
    .map_err(|_| {
        error(
            output,
            ConfigSetting::CredentialFile,
            credential_source,
            ConfigCause::PathInvalid,
        )
    })?
    .map(PathBuf::from);
    let tls = build_cli_tls_config(
        &endpoint,
        tls_trust_root.as_deref(),
        tls_server_name.as_deref(),
        tls_client_cert.as_deref(),
        tls_client_key.as_deref(),
        None,
        None,
    )
    .map_err(|failure| {
        let (setting, cause) = match failure {
            ConfigError::Detailed(setting, cause) => (setting, cause),
            _ => (ConfigSetting::Endpoint, ConfigCause::ValueInvalid),
        };
        error(output, setting, sources[setting.index()], cause)
    })?;
    Ok(EffectiveConfig {
        endpoint,
        database,
        output,
        max_attempts: attempts,
        credential_file,
        tls,
        config_file: config_path.map(PathBuf::from),
        project_mode: false,
        sources,
    })
}

fn read_resolution_document(path: &Path) -> Result<ConfigDocument, (ConfigSetting, ConfigCause)> {
    let config_error = |cause| (ConfigSetting::Config, cause);
    let bytes = read_file(path, MAX_CONFIG_BYTES).map_err(|e| {
        config_error(match e {
            crate::input::InputError::TooLarge => ConfigCause::ConfigTooLarge,
            crate::input::InputError::PathInvalid => ConfigCause::PathInvalid,
            _ => ConfigCause::ConfigUnreadable,
        })
    })?;
    let text = std::str::from_utf8(&bytes).map_err(|_| config_error(ConfigCause::TomlInvalid))?;
    let value: toml::Value =
        toml::from_str(text).map_err(|_| config_error(ConfigCause::TomlInvalid))?;
    let root = value
        .as_table()
        .ok_or(config_error(ConfigCause::TomlShape))?;
    if root
        .keys()
        .any(|key| !matches!(key.as_str(), "client" | "project"))
    {
        return Err(config_error(ConfigCause::UnknownSetting));
    }
    for (table, allowed) in [
        (
            "client",
            &[
                "endpoint",
                "database",
                "output",
                "max_attempts",
                "credential_file",
                "tls_trust_root",
                "tls_server_name",
                "tls_client_cert",
                "tls_client_key",
            ][..],
        ),
        ("project", &["schema", "generators"][..]),
    ] {
        if let Some(table) = root.get(table) {
            let table = table
                .as_table()
                .ok_or(config_error(ConfigCause::TomlShape))?;
            if table.keys().any(|key| !allowed.contains(&key.as_str())) {
                return Err(config_error(ConfigCause::UnknownSetting));
            }
        }
    }
    if let Some(table) = root.get("client").and_then(toml::Value::as_table) {
        for (key, value) in table {
            let setting = match key.as_str() {
                "endpoint" => ConfigSetting::Endpoint,
                "database" => ConfigSetting::Database,
                "output" => ConfigSetting::Output,
                "max_attempts" => ConfigSetting::MaxAttempts,
                "credential_file" => ConfigSetting::CredentialFile,
                "tls_trust_root" => ConfigSetting::TlsTrustRoot,
                "tls_server_name" => ConfigSetting::TlsServerName,
                "tls_client_cert" => ConfigSetting::TlsClientCert,
                "tls_client_key" => ConfigSetting::TlsClientKey,
                _ => return Err(config_error(ConfigCause::UnknownSetting)),
            };
            if setting == ConfigSetting::MaxAttempts {
                match value.as_integer() {
                    Some(value) if u32::try_from(value).is_ok() => {}
                    Some(_) => return Err((setting, ConfigCause::RetryBounds)),
                    None => return Err((setting, ConfigCause::TomlShape)),
                }
            } else if !value.is_str() {
                return Err((setting, ConfigCause::TomlShape));
            }
        }
    }
    toml::from_str(text).map_err(|_| config_error(ConfigCause::TomlShape))
}

pub(crate) fn resolve_secondary(
    base: &EffectiveConfig,
    config_path: Option<&OsStr>,
    endpoint_override: Option<&str>,
    credential_override: Option<&OsStr>,
) -> Result<EffectiveConfig, ConfigError> {
    resolve_secondary_with_server_name(
        base,
        config_path,
        endpoint_override,
        None,
        credential_override,
    )
}

pub(crate) fn resolve_secondary_with_server_name(
    base: &EffectiveConfig,
    config_path: Option<&OsStr>,
    endpoint_override: Option<&str>,
    server_name_override: Option<&str>,
    credential_override: Option<&OsStr>,
) -> Result<EffectiveConfig, ConfigError> {
    let client = match config_path {
        Some(path) => {
            validate_path(path).map_err(|_| ConfigError::Invalid)?;
            read_document(Path::new(path))?.client.unwrap_or_default()
        }
        None => ClientDocument::default(),
    };
    let endpoint = match (endpoint_override, client.endpoint.as_deref()) {
        (Some(endpoint), _) => nonempty(endpoint)?,
        (None, Some(endpoint)) => nonempty(endpoint)?,
        (None, None) => return Err(ConfigError::Invalid),
    };
    validate_endpoint(&endpoint)?;
    let database = match client.database.as_deref() {
        Some(database) => DatabaseAlias::new(database).map_err(|_| ConfigError::Invalid)?,
        None => base.database.clone(),
    };
    let attempts = client.max_attempts.unwrap_or(base.max_attempts);
    if !(1..=10).contains(&attempts) {
        return Err(ConfigError::Invalid);
    }
    let credential_file = match (credential_override, client.credential_file.as_deref()) {
        (Some(path), _) => {
            validate_path(path).map_err(|_| ConfigError::Invalid)?;
            Some(PathBuf::from(path))
        }
        (None, Some(path)) => {
            let os = OsString::from(path);
            validate_path(&os).map_err(|_| ConfigError::Invalid)?;
            Some(PathBuf::from(os))
        }
        (None, None) => base.credential_file.clone(),
    };
    let mut sources = base.sources;
    sources[ConfigSetting::Endpoint.index()] = ConfigSource::selected(
        endpoint_override.is_some(),
        false,
        client.endpoint.is_some(),
    );
    if config_path.is_some() {
        sources[ConfigSetting::Config.index()] = ConfigSource::Flag;
    }
    for (setting, present) in [
        (ConfigSetting::Database, client.database.is_some()),
        (ConfigSetting::MaxAttempts, client.max_attempts.is_some()),
        (ConfigSetting::TlsTrustRoot, client.tls_trust_root.is_some()),
        (
            ConfigSetting::TlsServerName,
            client.tls_server_name.is_some(),
        ),
        (
            ConfigSetting::TlsClientCert,
            client.tls_client_cert.is_some(),
        ),
        (ConfigSetting::TlsClientKey, client.tls_client_key.is_some()),
    ] {
        if present {
            sources[setting.index()] = ConfigSource::File;
        }
    }
    if credential_override.is_some() {
        sources[ConfigSetting::CredentialFile.index()] = ConfigSource::Flag;
    } else if client.credential_file.is_some() {
        sources[ConfigSetting::CredentialFile.index()] = ConfigSource::File;
    }
    let tls = build_cli_tls_config(
        &endpoint,
        client.tls_trust_root.as_deref(),
        server_name_override.or(client.tls_server_name.as_deref()),
        client.tls_client_cert.as_deref(),
        client.tls_client_key.as_deref(),
        base.tls.as_ref().map(TlsClientConfig::trust_root_config),
        base.tls.as_ref().and_then(TlsClientConfig::client_identity),
    )?;
    Ok(EffectiveConfig {
        endpoint,
        database,
        output: base.output,
        sources,
        max_attempts: attempts,
        credential_file,
        tls,
        config_file: config_path.map(PathBuf::from),
        project_mode: false,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_cli_tls_config(
    endpoint: &str,
    tls_trust_root: Option<&str>,
    tls_server_name: Option<&str>,
    tls_client_cert: Option<&str>,
    tls_client_key: Option<&str>,
    inherited_trust_root: Option<&ClientTrustRootConfig>,
    inherited_client_identity: Option<&ClientTlsIdentity>,
) -> Result<Option<TlsClientConfig>, ConfigError> {
    if !endpoint.starts_with("https://") {
        if tls_trust_root.is_some()
            || tls_server_name.is_some()
            || tls_client_cert.is_some()
            || tls_client_key.is_some()
        {
            return Err(ConfigError::Detailed(
                if tls_trust_root.is_some() {
                    ConfigSetting::TlsTrustRoot
                } else if tls_server_name.is_some() {
                    ConfigSetting::TlsServerName
                } else if tls_client_cert.is_some() {
                    ConfigSetting::TlsClientCert
                } else {
                    ConfigSetting::TlsClientKey
                },
                ConfigCause::TlsRequiresHttps,
            ));
        }
        return Ok(None);
    }
    let parsed_endpoint = CanonicalHttpsEndpoint::parse(endpoint).map_err(|_| {
        ConfigError::Detailed(ConfigSetting::Endpoint, ConfigCause::EndpointInvalid)
    })?;
    let trust_root = match (tls_trust_root, inherited_trust_root) {
        (Some(path), _) => {
            if !Path::new(path).is_absolute() {
                return Err(ConfigError::Detailed(
                    ConfigSetting::TlsTrustRoot,
                    ConfigCause::AbsolutePathRequired,
                ));
            }
            ClientTrustRootConfig::ExplicitPemFile(
                ProtectedFilePath::new(PathBuf::from(path)).map_err(|_| {
                    ConfigError::Detailed(ConfigSetting::TlsTrustRoot, ConfigCause::PathInvalid)
                })?,
            )
        }
        (None, Some(inherited)) => inherited.clone(),
        (None, None) => ClientTrustRootConfig::SystemCaBundle,
    };
    let expected_identity = match tls_server_name {
        Some(server_name) => TlsServerIdentity::parse(server_name).map_err(|_| {
            ConfigError::Detailed(
                ConfigSetting::TlsServerName,
                ConfigCause::TlsServerNameInvalid,
            )
        })?,
        None => parsed_endpoint.identity().clone(),
    };
    let mut config = TlsClientConfig::with_trust_root_config(
        parsed_endpoint,
        trust_root,
        expected_identity,
        Duration::from_secs(5),
        Duration::from_secs(30),
        NonZeroU32::new(4).expect("fixed nonzero pool bound"),
        NonZeroU32::new(64).expect("fixed nonzero stream bound"),
    )
    .map_err(|error| match error {
        riffdb_config::RemoteConfigError::EndpointIdentityMismatch => ConfigError::Detailed(
            ConfigSetting::TlsServerName,
            ConfigCause::TlsIdentityMismatch,
        ),
        _ => ConfigError::Detailed(ConfigSetting::Endpoint, ConfigCause::TlsMaterialInvalid),
    })?;
    match (tls_client_cert, tls_client_key, inherited_client_identity) {
        (Some(cert), Some(key), _) => {
            if !Path::new(cert).is_absolute() || !Path::new(key).is_absolute() {
                return Err(ConfigError::Detailed(
                    if !Path::new(cert).is_absolute() {
                        ConfigSetting::TlsClientCert
                    } else {
                        ConfigSetting::TlsClientKey
                    },
                    ConfigCause::AbsolutePathRequired,
                ));
            }
            let identity = ClientTlsIdentity::new(
                ProtectedFilePath::new(PathBuf::from(cert)).map_err(|_| {
                    ConfigError::Detailed(ConfigSetting::TlsClientCert, ConfigCause::PathInvalid)
                })?,
                ProtectedFilePath::new(PathBuf::from(key)).map_err(|_| {
                    ConfigError::Detailed(ConfigSetting::TlsClientKey, ConfigCause::PathInvalid)
                })?,
            )
            .map_err(|_| {
                ConfigError::Detailed(
                    ConfigSetting::TlsClientKey,
                    ConfigCause::ProtectedPathsOverlap,
                )
            })?;
            config = config.with_client_identity(identity).map_err(|_| {
                ConfigError::Detailed(
                    ConfigSetting::TlsClientKey,
                    ConfigCause::ProtectedPathsOverlap,
                )
            })?;
        }
        (None, None, Some(inherited)) => {
            config = config
                .with_client_identity(inherited.clone())
                .map_err(|_| {
                    ConfigError::Detailed(
                        ConfigSetting::TlsClientKey,
                        ConfigCause::ProtectedPathsOverlap,
                    )
                })?;
        }
        (None, None, None) => {}
        (Some(_), None, _) | (None, Some(_), _) => {
            return Err(ConfigError::Detailed(
                if tls_client_cert.is_none() {
                    ConfigSetting::TlsClientCert
                } else {
                    ConfigSetting::TlsClientKey
                },
                ConfigCause::TlsPairRequired,
            ));
        }
    }
    Ok(Some(config))
}

fn explicit_output(flag: Option<OutputMode>, environment: Option<&OsString>) -> OutputMode {
    if let Some(output) = flag {
        return output;
    }
    match environment.and_then(|value| value.to_str()) {
        Some("json") => OutputMode::Json,
        Some("json-v2") => OutputMode::JsonV2,
        _ => OutputMode::Human,
    }
}

fn read_document(path: &Path) -> Result<ConfigDocument, ConfigError> {
    let bytes = read_file(path, MAX_CONFIG_BYTES).map_err(|_| ConfigError::Invalid)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| ConfigError::Invalid)?;
    toml::from_str(text).map_err(|_| ConfigError::Invalid)
}

pub(crate) fn load_project(path: &Path) -> Result<ProjectConfig, ConfigError> {
    let metadata = std::fs::symlink_metadata(path).map_err(|_| ConfigError::Invalid)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(ConfigError::Invalid);
    }
    let document = read_document(path)?;
    let client = document.client.unwrap_or_default();
    let endpoint = client
        .endpoint
        .unwrap_or_else(|| "http://127.0.0.1:7443".to_owned());
    validate_endpoint(&endpoint)?;
    let database = client
        .database
        .unwrap_or_else(|| riffdb_types::DEFAULT_DATABASE_ALIAS.to_owned());
    riffdb_types::DatabaseAlias::new(&database).map_err(|_| ConfigError::Invalid)?;
    let project = document.project.ok_or(ConfigError::Invalid)?;
    let schema = checked_project_path(&project.schema)?;
    if project.generators.is_empty() || project.generators.len() > 5 {
        return Err(ConfigError::Invalid);
    }
    let mut generators = project
        .generators
        .iter()
        .map(|value| ProjectGenerator::parse(value).ok_or(ConfigError::Invalid))
        .collect::<Result<Vec<_>, _>>()?;
    generators.sort_unstable();
    let before = generators.len();
    generators.dedup();
    if generators.len() != before {
        return Err(ConfigError::Invalid);
    }
    let root = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let root = std::fs::canonicalize(root).map_err(|_| ConfigError::Invalid)?;
    Ok(ProjectConfig {
        schema: root.join(schema),
        root,
        generators,
        endpoint,
        database,
    })
}

fn checked_project_path(value: &str) -> Result<PathBuf, ConfigError> {
    use std::path::Component;

    if value.is_empty() || value.len() > crate::input::MAX_PATH_BYTES {
        return Err(ConfigError::Invalid);
    }
    let path = Path::new(value);
    if path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(ConfigError::Invalid);
    }
    Ok(path.to_path_buf())
}

fn selected_string(
    flag: Option<&str>,
    environment: Option<OsString>,
    document: Option<&str>,
    default: &str,
) -> Result<String, ConfigError> {
    if let Some(value) = flag {
        return nonempty(value);
    }
    if let Some(value) = environment {
        return value
            .into_string()
            .map_err(|_| ConfigError::Invalid)
            .and_then(|value| nonempty(&value));
    }
    document.map_or_else(|| Ok(default.to_owned()), nonempty)
}

fn selected_os(
    flag: Option<&OsString>,
    environment: Option<OsString>,
    document: Option<OsString>,
) -> Result<Option<OsString>, ConfigError> {
    let selected = flag.cloned().or(environment).or(document);
    if let Some(value) = &selected {
        validate_path(value).map_err(|_| ConfigError::Invalid)?;
    }
    Ok(selected)
}

fn nonempty(value: &str) -> Result<String, ConfigError> {
    if value.is_empty() {
        Err(ConfigError::Invalid)
    } else {
        Ok(value.to_owned())
    }
}

fn parse_os_attempts(value: &OsStr) -> Result<u32, ConfigError> {
    value
        .to_str()
        .ok_or(ConfigError::Invalid)
        .and_then(parse_attempts)
}

fn parse_attempts(value: &str) -> Result<u32, ConfigError> {
    if !canonical_unsigned(value) {
        return Err(ConfigError::Invalid);
    }
    value.parse().map_err(|_| ConfigError::Invalid)
}

fn canonical_unsigned(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| byte.is_ascii_digit())
        && (value == "0" || !value.starts_with('0'))
}

fn output_text(value: OutputMode) -> &'static str {
    match value {
        OutputMode::Human => "human",
        OutputMode::Json => "json",
        OutputMode::JsonV2 => "json-v2",
    }
}

pub(crate) fn validate_endpoint(endpoint: &str) -> Result<(), ConfigError> {
    if endpoint.is_empty()
        || endpoint.len() > 512
        || !endpoint.is_ascii()
        || endpoint.bytes().any(|byte| byte.is_ascii_whitespace())
    {
        return Err(ConfigError::Invalid);
    }
    if endpoint.starts_with("https://") {
        return CanonicalHttpsEndpoint::parse(endpoint)
            .map(|_| ())
            .map_err(|_| ConfigError::Invalid);
    }
    let authority = endpoint
        .strip_prefix("http://")
        .ok_or(ConfigError::Invalid)?;
    if authority.contains(['/', '?', '#', '@']) {
        return Err(ConfigError::Invalid);
    }
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, port) = rest.split_once("]:").ok_or(ConfigError::Invalid)?;
        if host.is_empty() || port.contains(':') {
            return Err(ConfigError::Invalid);
        }
        (host, port)
    } else {
        let (host, port) = authority.rsplit_once(':').ok_or(ConfigError::Invalid)?;
        if host.is_empty() || host.contains(':') {
            return Err(ConfigError::Invalid);
        }
        (host, port)
    };
    let address: IpAddr = host.parse().map_err(|_| ConfigError::Invalid)?;
    if !address.is_loopback() || !canonical_unsigned(port) {
        return Err(ConfigError::Invalid);
    }
    let port: u16 = port.parse().map_err(|_| ConfigError::Invalid)?;
    if port == 0 {
        return Err(ConfigError::Invalid);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;

    use clap::Parser;

    use super::*;

    #[derive(Default)]
    struct TestEnvironment(BTreeMap<String, OsString>);

    impl Environment for TestEnvironment {
        fn value(&self, name: &str) -> Option<OsString> {
            self.0.get(name).cloned()
        }
    }

    fn health_cli(arguments: &[&str]) -> Cli {
        Cli::try_parse_from(
            std::iter::once("riffdb")
                .chain(arguments.iter().copied())
                .chain(["server", "health"]),
        )
        .expect("CLI")
    }

    #[test]
    fn defaults_and_flag_over_environment_precedence_are_exact() {
        let defaults = resolve(&health_cli(&[]), &TestEnvironment::default()).expect("defaults");
        assert_eq!(defaults.endpoint, DEFAULT_ENDPOINT);
        assert_eq!(
            defaults.database.as_str(),
            riffdb_types::DEFAULT_DATABASE_ALIAS
        );
        assert_eq!(defaults.output, OutputMode::Human);
        assert_eq!(defaults.max_attempts, 3);

        let mut environment = TestEnvironment::default();
        environment
            .0
            .insert("RIFFDB_ENDPOINT".into(), "http://127.0.0.1:8000".into());
        let selected = resolve(
            &health_cli(&["--endpoint", "http://[::1]:9000"]),
            &environment,
        )
        .expect("flag");
        assert_eq!(selected.endpoint, "http://[::1]:9000");
    }

    #[test]
    fn database_precedence_and_canonical_validation_are_exact() {
        let (_scratch, path) = temporary_file(
            "database-precedence",
            b"[client]\ndatabase = \"document_db\"\n",
        );
        let mut environment = TestEnvironment::default();
        environment
            .0
            .insert("RIFFDB_CONFIG".into(), path.as_os_str().to_owned());
        assert_eq!(
            resolve(&health_cli(&[]), &environment)
                .expect("document")
                .database
                .as_str(),
            "document_db"
        );
        environment
            .0
            .insert("RIFFDB_DATABASE".into(), "environment_db".into());
        assert_eq!(
            resolve(&health_cli(&[]), &environment)
                .expect("environment")
                .database
                .as_str(),
            "environment_db"
        );
        assert_eq!(
            resolve(&health_cli(&["--database", "argument_db"]), &environment)
                .expect("argument")
                .database
                .as_str(),
            "argument_db"
        );
        assert!(resolve(&health_cli(&["--database", "Invalid"]), &environment).is_err());
    }

    #[test]
    fn every_configuration_source_obeys_fieldwise_precedence() {
        let (_scratch, path) = temporary_file(
            "precedence",
            concat!(
                "[client]\n",
                "endpoint = \"http://127.0.0.1:7001\"\n",
                "output = \"human\"\n",
                "max_attempts = 2\n",
                "credential_file = \"/toml-token\"\n",
            )
            .as_bytes(),
        );
        let path_text = path.to_str().expect("UTF-8 temp path");
        let mut environment = TestEnvironment::default();
        environment
            .0
            .insert("RIFFDB_CONFIG".into(), path_text.into());

        let from_toml = resolve(&health_cli(&[]), &environment).expect("TOML");
        assert_eq!(from_toml.endpoint, "http://127.0.0.1:7001");
        assert_eq!(from_toml.output, OutputMode::Human);
        assert_eq!(from_toml.max_attempts, 2);
        assert_eq!(
            from_toml.credential_file,
            Some(PathBuf::from("/toml-token"))
        );

        environment
            .0
            .insert("RIFFDB_ENDPOINT".into(), "http://127.0.0.1:7002".into());
        environment.0.insert("RIFFDB_OUTPUT".into(), "json".into());
        environment
            .0
            .insert("RIFFDB_MAX_ATTEMPTS".into(), "4".into());
        environment
            .0
            .insert("RIFFDB_CREDENTIAL_FILE".into(), "/env-token".into());
        let from_environment = resolve(&health_cli(&[]), &environment).expect("environment");
        assert_eq!(from_environment.endpoint, "http://127.0.0.1:7002");
        assert_eq!(from_environment.output, OutputMode::Json);
        assert_eq!(from_environment.max_attempts, 4);
        assert_eq!(
            from_environment.credential_file,
            Some(PathBuf::from("/env-token"))
        );

        let from_flags = resolve(
            &health_cli(&[
                "--config",
                path_text,
                "--endpoint",
                "http://[::1]:7003",
                "--output",
                "human",
                "--max-attempts",
                "6",
                "--credential-file",
                "/flag-token",
            ]),
            &environment,
        )
        .expect("flags");
        assert_eq!(from_flags.endpoint, "http://[::1]:7003");
        assert_eq!(from_flags.output, OutputMode::Human);
        assert_eq!(from_flags.max_attempts, 6);
        assert_eq!(
            from_flags.credential_file,
            Some(PathBuf::from("/flag-token"))
        );
    }

    #[test]
    fn config_flag_wins_over_environment_config_without_discovery_or_fallback() {
        let (_environment_scratch, environment_document) = temporary_file(
            "environment-config",
            b"[client]\nendpoint = \"http://127.0.0.1:7001\"\n",
        );
        let (_flag_scratch, flag_document) = temporary_file(
            "flag-config",
            b"[client]\nendpoint = \"http://127.0.0.1:7002\"\n",
        );
        let mut environment = TestEnvironment::default();
        environment.0.insert(
            "RIFFDB_CONFIG".into(),
            environment_document.as_os_str().to_owned(),
        );
        let selected = resolve(
            &health_cli(&["--config", flag_document.to_str().expect("UTF-8 temp path")]),
            &environment,
        )
        .expect("flag-selected config");
        assert_eq!(selected.endpoint, "http://127.0.0.1:7002");

        let missing = health_cli(&["--config", "/definitely/missing/riffdb.toml"]);
        assert!(
            resolve(&missing, &environment).is_err(),
            "a selected invalid flag path must not fall through to RIFFDB_CONFIG"
        );
    }

    #[test]
    fn invalid_higher_precedence_fields_never_fall_through() {
        let (_scratch, document) = temporary_file(
            "valid-lower-precedence",
            concat!(
                "[client]\n",
                "endpoint = \"http://127.0.0.1:7001\"\n",
                "output = \"human\"\n",
                "max_attempts = 2\n",
                "credential_file = \"/toml-token\"\n",
            )
            .as_bytes(),
        );
        let document_text = document.to_str().expect("UTF-8 temp path");

        let mut invalid_environment = TestEnvironment::default();
        invalid_environment
            .0
            .insert("RIFFDB_CONFIG".into(), document_text.into());
        invalid_environment
            .0
            .insert("RIFFDB_ENDPOINT".into(), "not-an-endpoint".into());
        assert!(resolve(&health_cli(&[]), &invalid_environment).is_err());

        invalid_environment.0.remove("RIFFDB_ENDPOINT");
        invalid_environment
            .0
            .insert("RIFFDB_OUTPUT".into(), "JSON".into());
        assert!(resolve(&health_cli(&[]), &invalid_environment).is_err());

        invalid_environment.0.remove("RIFFDB_OUTPUT");
        invalid_environment
            .0
            .insert("RIFFDB_MAX_ATTEMPTS".into(), "03".into());
        assert!(resolve(&health_cli(&[]), &invalid_environment).is_err());

        invalid_environment.0.remove("RIFFDB_MAX_ATTEMPTS");
        invalid_environment
            .0
            .insert("RIFFDB_CREDENTIAL_FILE".into(), OsString::from(""));
        assert!(resolve(&health_cli(&[]), &invalid_environment).is_err());

        let mut valid_environment = TestEnvironment::default();
        valid_environment
            .0
            .insert("RIFFDB_CONFIG".into(), document_text.into());
        valid_environment
            .0
            .insert("RIFFDB_ENDPOINT".into(), "http://127.0.0.1:7003".into());
        valid_environment
            .0
            .insert("RIFFDB_MAX_ATTEMPTS".into(), "4".into());
        valid_environment
            .0
            .insert("RIFFDB_CREDENTIAL_FILE".into(), "/env-token".into());

        assert!(resolve(&health_cli(&["--endpoint", "invalid"]), &valid_environment).is_err());
        assert!(resolve(&health_cli(&["--max-attempts", "04"]), &valid_environment).is_err());
        assert!(resolve(&health_cli(&["--credential-file", ""]), &valid_environment).is_err());

        let mut invalid_lower_output = valid_environment;
        invalid_lower_output
            .0
            .insert("RIFFDB_OUTPUT".into(), "invalid".into());
        let flag_output = resolve(&health_cli(&["--output", "json"]), &invalid_lower_output)
            .expect("valid flag output must ignore lower-precedence invalid output");
        assert_eq!(flag_output.output, OutputMode::Json);
    }

    #[test]
    fn present_empty_and_noncanonical_values_never_fall_through() {
        let mut environment = TestEnvironment::default();
        environment.0.insert("RIFFDB_OUTPUT".into(), "".into());
        assert!(resolve(&health_cli(&[]), &environment).is_err());
        for value in ["0", "01", "11", "+1", " 1"] {
            let cli = health_cli(&["--max-attempts", value]);
            assert!(resolve(&cli, &TestEnvironment::default()).is_err());
        }
    }

    #[test]
    fn valid_output_selection_survives_unrelated_configuration_failures() {
        let mut environment = TestEnvironment::default();
        environment.0.insert("RIFFDB_OUTPUT".into(), "json".into());
        environment.0.insert("RIFFDB_ENDPOINT".into(), "bad".into());
        assert_eq!(
            resolve(&health_cli(&[]), &environment)
                .expect_err("invalid endpoint")
                .output(),
            OutputMode::Json
        );

        let (_scratch, document) = temporary_file(
            "json-invalid-endpoint",
            b"[client]\noutput = \"json\"\nendpoint = \"bad\"\n",
        );
        let mut document_environment = TestEnvironment::default();
        document_environment
            .0
            .insert("RIFFDB_CONFIG".into(), document.as_os_str().to_owned());
        assert_eq!(
            resolve(&health_cli(&[]), &document_environment)
                .expect_err("invalid document endpoint")
                .output(),
            OutputMode::Json
        );

        let overridden = health_cli(&["--output", "human"]);
        assert_eq!(
            resolve(&overridden, &environment)
                .expect_err("invalid endpoint")
                .output(),
            OutputMode::Human
        );
    }

    #[test]
    fn config_document_bounds_and_closed_toml_shape_are_exact() {
        let prefix = b"[client]\n";
        let mut exact = prefix.to_vec();
        exact.extend_from_slice(b"#");
        exact.resize(MAX_CONFIG_BYTES - 1, b'x');
        exact.push(b'\n');
        assert_eq!(exact.len(), MAX_CONFIG_BYTES);
        let (_exact_scratch, exact_path) = temporary_file("exact", &exact);
        assert!(read_document(&exact_path).is_ok());

        exact.push(b'\n');
        let (_excess_scratch, excess_path) = temporary_file("excess", &exact);
        assert_eq!(
            read_document(&excess_path).unwrap_err(),
            ConfigError::Invalid
        );

        for (name, document) in [
            ("unknown-table", "[unknown]\nvalue = 1\n"),
            ("unknown-key", "[client]\nunknown = 1\n"),
            (
                "duplicate-key",
                "[client]\noutput = \"json\"\noutput = \"human\"\n",
            ),
            ("wrong-type", "[client]\nmax_attempts = \"3\"\n"),
            ("trailing", "[client]\noutput = \"json\"\nnot toml"),
        ] {
            let (_scratch, path) = temporary_file(name, document.as_bytes());
            assert_eq!(
                read_document(&path).unwrap_err(),
                ConfigError::Invalid,
                "{name}"
            );
        }

        let (_empty_scratch, empty_path) = temporary_file("empty", b"");
        assert!(read_document(&empty_path).is_ok());
    }

    #[test]
    fn missing_config_and_invalid_selected_values_do_not_fall_through() {
        let mut environment = TestEnvironment::default();
        environment
            .0
            .insert("RIFFDB_CONFIG".into(), "/definitely/missing".into());
        assert!(resolve(&health_cli(&[]), &environment).is_err());

        let (_scratch, valid) = temporary_file("valid", b"[client]\nmax_attempts = 2\n");
        let valid_text = valid.to_str().expect("UTF-8 path");
        environment
            .0
            .insert("RIFFDB_CONFIG".into(), valid_text.into());
        environment
            .0
            .insert("RIFFDB_MAX_ATTEMPTS".into(), "".into());
        assert!(resolve(&health_cli(&[]), &environment).is_err());

        environment.0.remove("RIFFDB_MAX_ATTEMPTS");
        environment
            .0
            .insert("RIFFDB_UNRECOGNIZED".into(), "must-be-ignored".into());
        assert_eq!(
            resolve(&health_cli(&[]), &environment)
                .expect("unknown environment ignored")
                .max_attempts,
            2
        );
    }

    #[test]
    fn endpoint_requires_literal_loopback_http_and_explicit_canonical_port() {
        for accepted in [
            "http://127.0.0.1:1",
            "http://[::1]:65535",
            "https://riffdb.example.test:7443",
            "https://127.0.0.1:7443",
        ] {
            assert!(validate_endpoint(accepted).is_ok(), "{accepted}");
        }
        for rejected in [
            "http://localhost:7443",
            "http://192.0.2.1:7443",
            "http://127.0.0.1",
            "http://127.0.0.1:0",
            "http://127.0.0.1:07443",
            "http://127.0.0.1:7443/",
            "http://user@127.0.0.1:7443",
            "http://127.0.0.1:+7443",
            "http://127.0.0.1:65536",
            "http://127.0.0.1:7443?query",
            "http://127.0.0.1:7443#fragment",
            "http://127.0.0.1:7443/path",
            "http://127.0.0.1:7443 ",
            "http://[::1%lo]:7443",
            "http://::1:7443",
            "HTTP://127.0.0.1:7443",
        ] {
            assert_eq!(
                validate_endpoint(rejected),
                Err(ConfigError::Invalid),
                "{rejected}"
            );
        }
        assert_eq!(
            validate_endpoint(&format!("http://{}:1", "1".repeat(513))),
            Err(ConfigError::Invalid)
        );
    }

    #[test]
    fn verified_tls_configuration_is_complete_or_rejected() {
        let (_trust_scratch, trust) = temporary_file("tls-root", b"test trust root");
        let trust_text = trust.to_str().expect("UTF-8 test path");
        let (_complete_scratch, complete) = temporary_file(
            "tls-complete",
            format!(
                "[client]\nendpoint = \"https://127.0.0.1:7443\"\ntls_trust_root = {trust_text:?}\ntls_server_name = \"127.0.0.1\"\n"
            )
            .as_bytes(),
        );
        let mut environment = TestEnvironment::default();
        environment
            .0
            .insert("RIFFDB_CONFIG".into(), complete.as_os_str().to_owned());
        let resolved = resolve(&health_cli(&[]), &environment).expect("complete TLS config");
        let tls = resolved.tls.expect("verified TLS selection");
        assert_eq!(tls.endpoint().as_str(), "https://127.0.0.1:7443");
        assert_eq!(tls.trust_root().as_path(), trust.as_path());
        assert_eq!(tls.expected_server_identity().as_str(), "127.0.0.1");

        let (_default_scratch, defaulted) = temporary_file(
            "tls-defaulted",
            b"[client]\nendpoint = \"https://127.0.0.1:7443\"\n",
        );
        let mut defaulted_env = TestEnvironment::default();
        defaulted_env
            .0
            .insert("RIFFDB_CONFIG".into(), defaulted.as_os_str().to_owned());
        let resolved_default =
            resolve(&health_cli(&[]), &defaulted_env).expect("defaulted TLS config");
        let tls_default = resolved_default.tls.expect("verified TLS selection");
        assert_eq!(tls_default.endpoint().as_str(), "https://127.0.0.1:7443");
        assert_eq!(
            tls_default.trust_root_config(),
            &riffdb_config::ClientTrustRootConfig::SystemCaBundle
        );
        assert_eq!(tls_default.expected_server_identity().as_str(), "127.0.0.1");

        for (label, document) in [
            (
                "wrong-name",
                format!(
                    "[client]\nendpoint = \"https://127.0.0.1:7443\"\ntls_trust_root = {trust_text:?}\ntls_server_name = \"other.example\"\n"
                ),
            ),
            (
                "tls-on-cleartext",
                format!(
                    "[client]\nendpoint = \"http://127.0.0.1:7443\"\ntls_trust_root = {trust_text:?}\ntls_server_name = \"127.0.0.1\"\n"
                ),
            ),
        ] {
            let (_scratch, path) = temporary_file(label, document.as_bytes());
            let mut environment = TestEnvironment::default();
            environment
                .0
                .insert("RIFFDB_CONFIG".into(), path.as_os_str().to_owned());
            assert!(resolve(&health_cli(&[]), &environment).is_err(), "{label}");
        }
    }

    #[test]
    fn configured_path_uses_the_general_platform_byte_boundary() {
        let mut environment = TestEnvironment::default();
        environment.0.insert(
            "RIFFDB_CREDENTIAL_FILE".into(),
            OsString::from("x".repeat(crate::input::MAX_PATH_BYTES)),
        );
        assert!(resolve(&health_cli(&[]), &environment).is_ok());
        environment.0.insert(
            "RIFFDB_CREDENTIAL_FILE".into(),
            OsString::from("x".repeat(crate::input::MAX_PATH_BYTES + 1)),
        );
        assert!(resolve(&health_cli(&[]), &environment).is_err());
    }

    #[test]
    fn project_configuration_is_closed_bounded_and_workspace_relative() {
        let (scratch, path) = temporary_file(
            "riffdb.toml",
            b"[client]\ndatabase = \"inventory\"\n\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"rust\", \"typescript\"]\n",
        );
        let project = load_project(&path).expect("project config");
        assert_eq!(project.root(), scratch.path());
        assert_eq!(
            project.schema(),
            scratch.path().join("riffdb.application.json")
        );
        assert_eq!(
            project.generators(),
            &[ProjectGenerator::Rust, ProjectGenerator::Typescript]
        );

        for (label, document) in [
            (
                "escaping.toml",
                "[project]\nschema = \"../schema.json\"\ngenerators = [\"rust\"]\n",
            ),
            (
                "duplicate.toml",
                "[project]\nschema = \"schema.json\"\ngenerators = [\"rust\", \"rust\"]\n",
            ),
            (
                "unknown.toml",
                "[project]\nschema = \"schema.json\"\ngenerators = [\"java\"]\n",
            ),
            (
                "open.toml",
                "[project]\nschema = \"schema.json\"\ngenerators = [\"rust\"]\nextra = true\n",
            ),
        ] {
            let (_scratch, path) = temporary_file(label, document.as_bytes());
            assert_eq!(load_project(&path), Err(ConfigError::Invalid), "{label}");
        }
    }

    fn temporary_file(label: &str, bytes: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let scratch =
            tempfile::TempDir::with_prefix("riffdb-cli-config-").expect("scratch directory");
        let path = scratch.path().join(label);
        fs::write(&path, bytes).expect("temporary config");
        (scratch, path)
    }
}
