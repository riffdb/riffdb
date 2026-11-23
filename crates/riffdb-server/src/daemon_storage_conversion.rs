//! The stopped-node storage conversion host of `riffdbd` (`ADR-0379` decision
//! 12, `ADR-0384` decision 7).
//!
//! `riffdbd --convert-storage <ALIAS> [start arguments]` resolves the start
//! arguments with the daemon's own configuration resolver (flags, then
//! environment, then the document, then defaults), builds the start-up
//! validation inputs from the configured digest key files as a start does, and
//! takes the database's exclusive maintenance owner, which a running daemon
//! holds for its whole life. It therefore reaches exactly the files a start of
//! that database would use and cannot run against a live store.
//!
//! The run has a fixed order, enforced by the types below:
//!
//! 1. **Decide.** The durable-format inventory, the registered marker's state
//!    and every registered conversion's assessment are read without changing
//!    any byte. Every refusal is decided here, so a refused run leaves the
//!    store as it found it.
//! 2. **Prepare.** Each pending conversion prepares in registry order, under
//!    the markers as found. Preparation is durable and idempotent.
//! 3. **Mark.** Only after every pending conversion has prepared, the
//!    registered marker step runs once ([`AllPrepared`] is its only key).
//! 4. **Commit.** Each pending conversion commits in registry order, each
//!    commit under a [`RaisedMarker`] that re-reads the marker before every
//!    durable step and refuses a marker that is not raised.
//!
//! The host owns no marker and no conversion of its own: the registry supplies
//! both. The production registry is empty, so on a current store the host
//! reports that nothing is to be converted and changes nothing, and it refuses
//! every other inventory. No configuration, flag or decoded byte selects, skips
//! or reorders a conversion.
use super::*;
use riffdb_storage_redb::{
    RedbDurableFormatPreflight, RedbDurableFormatPreflightError, preflight_durable_format_path,
};
use std::ffi::OsString;

/// The leading argument that selects the conversion host.
pub(crate) const CONVERT_STORAGE_FLAG: &str = "--convert-storage";
const REPORT_SCHEMA: &str = "riffdbd-storage-conversion/v1";

static PROBE: std::sync::OnceLock<fn(&'static str)> = std::sync::OnceLock::new();

/// Installs the fixture binary's observer of the host's phase edges.
#[cfg(feature = "test-fixtures")]
pub(crate) fn install_probe(probe: fn(&'static str)) -> bool {
    PROBE.set(probe).is_ok()
}

/// One named phase edge, observable only by a fixture binary that installed a
/// probe; the production binary installs none.
pub(crate) fn edge(point: &'static str) {
    if let Some(probe) = PROBE.get() {
        probe(point);
    }
}

/// Whether a registered conversion still has work on this store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConversionAssessment {
    /// The conversion has prepared or committed nothing yet, or only part.
    Pending,
    /// Every commit of the conversion is durable; a rerun does nothing.
    Complete,
}

/// The registered marker's state, decided without changing a byte.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConversionMarkerState {
    /// The marker as the store had it before any conversion ran.
    Original,
    /// The marker step has completed; conversions may commit.
    Raised,
}

/// A refusal decided before any byte changed. `reason` is a fixed token and
/// `remedy` fixed text; neither carries a path, identity or stored value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ConversionRefusal {
    reason: &'static str,
    remedy: &'static str,
}

impl ConversionRefusal {
    pub(crate) const fn new(reason: &'static str, remedy: &'static str) -> Self {
        Self { reason, remedy }
    }
}

/// A failure after the run began changing the store. The run is resumable:
/// every step is idempotent, so the same command completes it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ConversionFault {
    class: &'static str,
}

impl ConversionFault {
    pub(crate) const fn new(class: &'static str) -> Self {
        Self { class }
    }
}

/// Proof that every pending conversion of this run has prepared. Only the
/// host constructs it, after its preparation loop.
pub(crate) struct AllPrepared(());

/// Proof that the marker step completed in this run or an earlier one. Only
/// the host constructs it, after reading the raised marker back.
pub(crate) struct RaisedMarker<'a> {
    marker: &'a dyn ConversionMarker,
    database: &'a Path,
}

impl RaisedMarker<'_> {
    /// Re-reads the marker. A conversion calls this before each durable
    /// commit step, so no commit lands under a marker that is not raised.
    pub(crate) fn verify(&self) -> Result<(), ConversionFault> {
        if self.marker.state(self.database) == Ok(ConversionMarkerState::Raised) {
            Ok(())
        } else {
            Err(ConversionFault::new("marker_not_current"))
        }
    }
}

/// The marker step a registry carries: the one change that makes the store
/// unreadable by the previous writer, made after preparation and before the
/// first commit.
pub(crate) trait ConversionMarker: Sync {
    /// Decides the marker's state without changing a byte; an inventory the
    /// marker does not recognise is a refusal.
    fn state(&self, database: &Path) -> Result<ConversionMarkerState, ConversionRefusal>;

    /// Durably raises the marker. Idempotent.
    fn raise(&self, database: &Path, prepared: &AllPrepared) -> Result<(), ConversionFault>;
}

/// One registered conversion. Each phase is idempotent and bounded by the
/// conversion's own record.
pub(crate) trait StorageConversion: Sync {
    /// Fixed name reported for this conversion.
    fn name(&self) -> &'static str;

    /// Reads the store and decides every refusal of this conversion without
    /// changing a byte.
    fn assess(
        &self,
        database: &Path,
        format: RedbDurableFormatPreflight,
        inputs: &StartupValidationInputs,
    ) -> Result<ConversionAssessment, ConversionRefusal>;

    /// Durable, idempotent preparation under the markers as found.
    fn prepare(&self, database: &Path) -> Result<(), ConversionFault>;

    /// Durable, idempotent commits under the raised marker.
    fn commit(&self, database: &Path, marker: &RaisedMarker<'_>) -> Result<(), ConversionFault>;
}

/// The conversions a binary runs, in their fixed order, and the marker step
/// they share. A registry with conversions always has a marker.
pub(crate) struct ConversionRegistry {
    marker: Option<&'static dyn ConversionMarker>,
    conversions: &'static [&'static dyn StorageConversion],
}

impl ConversionRegistry {
    /// No conversion is registered in a production binary.
    pub(crate) const PRODUCTION: Self = Self {
        marker: None,
        conversions: &[],
    };

    /// Registers conversions under one marker step, in execution order.
    #[cfg(feature = "test-fixtures")]
    pub(crate) const fn new(
        marker: &'static dyn ConversionMarker,
        conversions: &'static [&'static dyn StorageConversion],
    ) -> Self {
        Self {
            marker: Some(marker),
            conversions,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct ConversionRequest {
    alias: OsString,
    start_arguments: Vec<OsString>,
}

/// Recognises the host only as the first argument, so no ordinary start
/// argument selects it. `None` means an ordinary start.
fn conversion_request(
    mut arguments: impl Iterator<Item = OsString>,
) -> Option<Result<ConversionRequest, &'static str>> {
    if arguments.next()? != CONVERT_STORAGE_FLAG {
        return None;
    }
    let Some(alias) = arguments.next() else {
        return Some(Err("--convert-storage requires a database alias"));
    };
    if alias.to_str().is_some_and(|alias| alias.starts_with('-')) {
        return Some(Err("--convert-storage requires a database alias"));
    }
    let mut start_arguments = Vec::new();
    for argument in arguments {
        if argument == CONVERT_STORAGE_FLAG {
            return Some(Err("--convert-storage was given more than once"));
        }
        start_arguments.push(argument);
    }
    Some(Ok(ConversionRequest {
        alias,
        start_arguments,
    }))
}

/// Runs the host when the process was started in it, with `registry`.
pub(crate) fn early_storage_conversion_from_env(registry: &ConversionRegistry) -> Option<ExitCode> {
    let request = match conversion_request(std::env::args_os().skip(1))? {
        Ok(request) => request,
        Err(reason) => {
            eprintln!("riffdbd: invalid_conversion_arguments: {reason}");
            return Some(ExitCode::from(2));
        }
    };
    Some(match convert(&request, registry) {
        Ok(report) => {
            if writeln!(std::io::stdout(), "{report}").is_ok() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(stop) => {
            eprintln!("{stop}");
            ExitCode::FAILURE
        }
    })
}

/// Why a run ended without completing.
enum ConversionStop {
    Configuration(ServerConfigError),
    Refused {
        alias: Option<DatabaseAlias>,
        step: &'static str,
        refusal: ConversionRefusal,
    },
    Interrupted {
        alias: DatabaseAlias,
        phase: &'static str,
        conversion: &'static str,
        fault: ConversionFault,
    },
}

impl fmt::Display for ConversionStop {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(error) => write!(formatter, "RDB-CONFIG-0001: {error}"),
            Self::Refused {
                alias,
                step,
                refusal,
            } => {
                formatter.write_str("riffdbd storage conversion refused")?;
                if let Some(alias) = alias {
                    write!(formatter, " database_alias={}", alias.as_str())?;
                }
                write!(
                    formatter,
                    " step={step} reason={}: {}; the store was not changed",
                    refusal.reason, refusal.remedy
                )
            }
            Self::Interrupted {
                alias,
                phase,
                conversion,
                fault,
            } => write!(
                formatter,
                "riffdbd storage conversion stopped database_alias={} phase={phase} conversion={conversion} class={}; the store is partly converted: run the same command again to complete it",
                alias.as_str(),
                fault.class
            ),
        }
    }
}

fn convert(
    request: &ConversionRequest,
    registry: &ConversionRegistry,
) -> Result<String, ConversionStop> {
    let refused = |alias: Option<&DatabaseAlias>, step, reason, remedy| ConversionStop::Refused {
        alias: alias.cloned(),
        step,
        refusal: ConversionRefusal::new(reason, remedy),
    };
    let alias = request
        .alias
        .to_str()
        .and_then(|alias| DatabaseAlias::new(alias).ok())
        .ok_or_else(|| {
            refused(
                None,
                "arguments",
                "invalid_database_alias",
                "name a database alias from the server configuration",
            )
        })?;
    // The daemon's own resolver, over the arguments that follow the alias.
    let config = ServerConfig::from_explicit_process_args(request.start_arguments.clone())
        .map_err(ConversionStop::Configuration)?;
    let database = config
        .databases()
        .iter()
        .find(|database| database.alias() == &alias)
        .ok_or_else(|| {
            refused(
                Some(&alias),
                "configuration",
                "unknown_database_alias",
                "the server configuration names no database with this alias",
            )
        })?;
    // The validation inputs a start builds, from the configured key files.
    let digest_keys = load_production_digest_keys(&config).map_err(|_| {
        refused(
            Some(&alias),
            "validation_inputs",
            "digest_keys",
            "the configured capability and idempotency digest key files must load as they do for a start",
        )
    })?;
    let authorization_time = ProductionWallClocks::new()
        .authorization()
        .now()
        .map_err(|_| {
            refused(
                Some(&alias),
                "validation_inputs",
                "clock",
                "the wall clock is unavailable",
            )
        })?;
    let inputs = startup_validation_inputs(&digest_keys, authorization_time).map_err(|_| {
        refused(
            Some(&alias),
            "validation_inputs",
            "digest_key_inventory",
            "the configured digest key inventory is not a valid start-up inventory",
        )
    })?;
    // A running daemon holds this owner for its whole life; the host holds it
    // until it exits, so no daemon can start against the store meanwhile.
    let owner = RedbMaintenanceStorage::acquire_for_startup_recovery(
        database.database_path(),
        database.backup_root(),
    )
    .map_err(|_| {
        refused(
            Some(&alias),
            "exclusive_owner",
            "store_in_use",
            "a running riffdbd or another maintenance owner holds this database, or its backup root is unavailable; stop the daemon and run the conversion again",
        )
    })?;
    let report = run_registry(&alias, database.database_path(), &inputs, registry);
    drop(owner);
    report
}

fn run_registry(
    alias: &DatabaseAlias,
    database: &Path,
    inputs: &StartupValidationInputs,
    registry: &ConversionRegistry,
) -> Result<String, ConversionStop> {
    let refused = |step, refusal| ConversionStop::Refused {
        alias: Some(alias.clone()),
        step,
        refusal,
    };
    // 1. Decide, changing nothing.
    let format = decide_format(database).map_err(|refusal| refused("format", refusal))?;
    let Some(marker) = registry.marker else {
        return if format == RedbDurableFormatPreflight::OpenCurrent {
            Ok(report(alias, "none", &[]))
        } else {
            Err(refused(
                "format",
                ConversionRefusal::new(
                    "no_conversion",
                    "this binary registers no conversion for this store; start riffdbd normally, or use the binary its release notes name",
                ),
            ))
        };
    };
    let marker_state = marker
        .state(database)
        .map_err(|refusal| refused("marker", refusal))?;
    let mut assessments = Vec::with_capacity(registry.conversions.len());
    for conversion in registry.conversions {
        assessments.push(
            conversion
                .assess(database, format, inputs)
                .map_err(|refusal| refused(conversion.name(), refusal))?,
        );
    }
    if marker_state == ConversionMarkerState::Original
        && assessments.contains(&ConversionAssessment::Complete)
    {
        return Err(refused(
            "marker",
            ConversionRefusal::new(
                "foreign_inventory",
                "a conversion is complete under the original marker; this store was not converted by this binary",
            ),
        ));
    }
    edge("assessed");
    let interrupted = |phase, conversion, fault| ConversionStop::Interrupted {
        alias: alias.clone(),
        phase,
        conversion,
        fault,
    };
    // 2. Prepare and 3. mark, only while the marker is as found.
    if marker_state == ConversionMarkerState::Original {
        for conversion in registry.conversions {
            conversion
                .prepare(database)
                .map_err(|fault| interrupted("prepare", conversion.name(), fault))?;
            edge("prepared");
        }
        marker
            .raise(database, &AllPrepared(()))
            .map_err(|fault| interrupted("marker", "marker", fault))?;
        edge("marked");
    }
    let raised = RaisedMarker { marker, database };
    raised
        .verify()
        .map_err(|fault| interrupted("marker", "marker", fault))?;
    // 4. Commit, in registry order.
    let mut outcomes = Vec::with_capacity(registry.conversions.len());
    for (conversion, assessment) in registry.conversions.iter().zip(assessments) {
        let outcome = if assessment == ConversionAssessment::Pending {
            conversion
                .commit(database, &raised)
                .map_err(|fault| interrupted("commit", conversion.name(), fault))?;
            edge("committed");
            "converted"
        } else {
            "already_converted"
        };
        outcomes.push((conversion.name(), outcome));
    }
    Ok(report(
        alias,
        match marker_state {
            ConversionMarkerState::Original => "raised",
            ConversionMarkerState::Raised => "already_raised",
        },
        &outcomes,
    ))
}

/// The durable-format inventory, read without opening the engine. An absent
/// store and an inventory the binary cannot classify are refusals.
fn decide_format(database: &Path) -> Result<RedbDurableFormatPreflight, ConversionRefusal> {
    match preflight_durable_format_path(database) {
        Ok(RedbDurableFormatPreflight::InitializeCurrent) => Err(ConversionRefusal::new(
            "no_store",
            "the configured database does not exist; there is nothing to convert",
        )),
        Ok(format) => Ok(format),
        Err(RedbDurableFormatPreflightError::Unavailable) => Err(ConversionRefusal::new(
            "format_unavailable",
            "the database and its format markers could not be read",
        )),
        Err(_) => Err(ConversionRefusal::new(
            "foreign_format",
            "the database's format marker inventory is unknown, ambiguous or corrupt; use the binary that wrote it",
        )),
    }
}

fn report(alias: &DatabaseAlias, marker: &str, outcomes: &[(&str, &str)]) -> String {
    let conversions = outcomes
        .iter()
        .map(|(name, outcome)| format!("{{\"name\":\"{name}\",\"outcome\":\"{outcome}\"}}"))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{{\"schema\":\"{REPORT_SCHEMA}\",\"database_alias\":\"{}\",\"marker\":\"{marker}\",\"conversions\":[{conversions}]}}",
        alias.as_str()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(arguments: &[&str]) -> Option<Result<ConversionRequest, &'static str>> {
        conversion_request(arguments.iter().map(OsString::from))
    }

    #[test]
    fn the_host_is_selected_only_by_its_leading_flag() {
        assert!(request(&[]).is_none());
        assert!(request(&["--config", "server.toml"]).is_none());
        // An ordinary start never becomes a conversion because the flag appears later.
        assert!(request(&["--config", "server.toml", "--convert-storage", "default"]).is_none());
        assert!(request(&["--convert-storage"]).unwrap().is_err());
        assert!(
            request(&["--convert-storage", "--config", "server.toml"])
                .unwrap()
                .is_err()
        );
        assert!(
            request(&["--convert-storage", "default", "--convert-storage", "x"])
                .unwrap()
                .is_err()
        );
        assert_eq!(
            request(&["--convert-storage", "default", "--config", "server.toml"]),
            Some(Ok(ConversionRequest {
                alias: "default".into(),
                start_arguments: vec!["--config".into(), "server.toml".into()],
            }))
        );
    }

    struct FixedMarker(ConversionMarkerState);

    impl ConversionMarker for FixedMarker {
        fn state(&self, _: &Path) -> Result<ConversionMarkerState, ConversionRefusal> {
            Ok(self.0)
        }
        fn raise(&self, _: &Path, _: &AllPrepared) -> Result<(), ConversionFault> {
            Ok(())
        }
    }

    #[test]
    fn a_raised_marker_refuses_a_commit_once_the_marker_is_not_current() {
        let original = FixedMarker(ConversionMarkerState::Original);
        let raised = FixedMarker(ConversionMarkerState::Raised);
        let path = Path::new("store.redb");
        assert_eq!(
            RaisedMarker {
                marker: &original,
                database: path,
            }
            .verify(),
            Err(ConversionFault::new("marker_not_current"))
        );
        assert_eq!(
            RaisedMarker {
                marker: &raised,
                database: path,
            }
            .verify(),
            Ok(())
        );
    }

    #[test]
    fn the_report_is_one_closed_json_line() {
        let alias = DatabaseAlias::default_alias();
        assert_eq!(
            report(&alias, "none", &[]),
            "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[]}"
        );
        assert_eq!(
            report(&alias, "raised", &[("fixture", "converted")]),
            "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"raised\",\"conversions\":[{\"name\":\"fixture\",\"outcome\":\"converted\"}]}"
        );
    }
}
