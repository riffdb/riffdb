//! The stopped-node storage conversion host of `riffdbd` (`ADR-0379` decision
//! 12, `ADR-0384` decisions 7, 10 and 13).
//!
//! `riffdbd --convert-storage <ALIAS> [start arguments]` resolves the start
//! arguments with the daemon's own configuration resolver (flags, then
//! environment, then the document, then defaults), builds the start-up
//! validation inputs from the configured digest key files as a start does, and
//! takes the database's exclusive maintenance owner, which a running daemon
//! holds for its whole life. It therefore reaches exactly the files a start of
//! that database would use and cannot run against a live store. The held
//! owner is lent to every registered conversion and to the marker step, so
//! they act under the same custody and never acquire it again.
//!
//! The run has a fixed order, enforced by the types below:
//!
//! 1. **Decide.** The durable-format inventory, the registered marker's
//!    classification of it (which may accept an intermediate inventory the
//!    ordinary preflight refuses) and every registered conversion's assessment
//!    are read without changing any byte.
//! 2. **Prepare.** While no conversion has committed, each conversion
//!    prepares in registry order: on the first run under the markers as
//!    found, and on a rerun again, whether or not an earlier run raised the
//!    marker. Preparation is durable and idempotent.
//! 3. **Mark.** Only after every conversion has prepared, the registered
//!    marker step runs ([`AllPrepared`] is its only key).
//! 4. **Commit.** Each unfinished conversion commits in registry order under a
//!    [`RaisedMarker`] that re-reads the marker before every durable step, and
//!    is assessed again afterwards; it must then report itself complete.
//!
//! A refusal, or a failure, from the marker step until the first conversion
//! commit lands restores the original marker ([`Uncommitted`] is its only
//! key), so no row has changed and the previous binary opens the store again.
//! After a commit has landed the only way forward is the rerun.
//!
//! The host owns no marker and no conversion of its own: the registry supplies
//! both. The production registry is empty, so on a current store the host
//! reports that nothing is to be converted and changes nothing, and it refuses
//! every other inventory. No configuration, flag or decoded byte selects, skips
//! or reorders a conversion.
use super::*;
use riffdb_storage_api::{DurableFormatIdentity, current_durable_format_manifest};
use riffdb_storage_redb::{
    RedbDurableFormatPreflight, RedbDurableFormatPreflightError, preflight_durable_format_path,
};
use std::ffi::OsString;

#[path = "daemon_storage_conversion_intake.rs"]
mod intake;
use intake::CATALOG_CONVERSION;
#[cfg(feature = "test-fixtures")]
pub(crate) use intake::exhaust_scratch;
#[cfg(feature = "test-fixtures")]
pub(crate) use intake::install_scratch_available_limit;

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

/// The durable-format marker inventory of the target, read without opening
/// the engine. An inventory the ordinary preflight refuses is kept, typed, so
/// a registered marker may recognise it as an intermediate rerun inventory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FormatInventory {
    /// The ordinary preflight classified the inventory.
    Classified(RedbDurableFormatPreflight),
    /// The ordinary preflight refused the inventory.
    Refused(RedbDurableFormatPreflightError),
}

impl FormatInventory {
    /// The typed current identity, when one was decoded (`AFC-003`).
    fn current_identity(self) -> Option<DurableFormatIdentity> {
        match self {
            Self::Classified(RedbDurableFormatPreflight::InitializeCurrent) => None,
            Self::Classified(RedbDurableFormatPreflight::OpenCurrent) => {
                Some(current_durable_format_manifest().identity())
            }
            Self::Classified(RedbDurableFormatPreflight::OnlineCompatibleAdvance {
                current,
                ..
            }) => Some(current.identity()),
            Self::Classified(RedbDurableFormatPreflight::OfflineUpgradeRequired {
                current,
                ..
            }) => Some(current),
            Self::Refused(error) => error.current_identity(),
        }
    }
}

/// Whether a registered conversion still has work on this store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConversionAssessment {
    /// No commit of the conversion has landed; preparation may be repeated.
    Pending,
    /// Some but not all commits of the conversion have landed.
    Committing,
    /// Every commit of the conversion is durable; a rerun does nothing.
    Complete,
}

/// The registered marker's classification of the inventory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConversionMarkerState {
    /// The marker as the store had it before any conversion ran.
    Original,
    /// A raise was cut part-way (`ADR-0384` decision 13's fence without the
    /// rewritten marker). It is restored or raised again like a raised
    /// marker, but no conversion commits under it.
    PartlyRaised,
    /// The marker step has completed; conversions may commit.
    Raised,
}

/// What the run converts: the target database path, which for a real run is
/// the owner's configured database and for a dry run (`ADR-0384` decision 9)
/// a scratch copy, its inventory and the marker's classification of it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ConversionTarget<'a> {
    pub(crate) database: &'a Path,
    pub(crate) inventory: FormatInventory,
    pub(crate) marker: ConversionMarkerState,
}

/// Operator options of one run, passed unchanged to every conversion: the
/// dry run of `ADR-0384` decision 9 and the explicit acceptance of a missing
/// promotion receipt of decisions 8 and 12. No option selects, skips or
/// reorders a conversion, and neither weakens a refusal other than the one it
/// names.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ConversionOptions {
    /// `--dry-run <SCRATCH_DIR>`: run on a copy there, then delete it.
    pub(crate) dry_run: Option<PathBuf>,
    /// `--accept-missing-promotion-receipt`.
    pub(crate) accept_missing_promotion_receipt: bool,
}

/// The host's own flags, which follow the alias and precede nothing else.
const DRY_RUN_FLAG: &str = "--dry-run";
const ACCEPT_MISSING_PROMOTION_RECEIPT_FLAG: &str = "--accept-missing-promotion-receipt";

/// A refusal decided before any byte changed. `reason` is a fixed token and
/// `remedy` fixed text; neither carries a path, identity or stored value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ConversionRefusal {
    reason: &'static str,
    remedy: &'static str,
    detail: Option<(&'static str, u64)>,
}

impl ConversionRefusal {
    pub(crate) const fn new(reason: &'static str, remedy: &'static str) -> Self {
        Self {
            reason,
            remedy,
            detail: None,
        }
    }

    /// One fixed-name count beside the reason, such as the exact bytes a dry
    /// run requires or how many registrations are not retired.
    pub(crate) const fn with_detail(mut self, name: &'static str, value: u64) -> Self {
        self.detail = Some((name, value));
        self
    }
}

/// A failure after the run began changing the store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ConversionFault {
    class: &'static str,
}

impl ConversionFault {
    pub(crate) const fn new(class: &'static str) -> Self {
        Self { class }
    }
}

/// Proof that every conversion of this run has prepared. Only the host
/// constructs it, after its preparation loop.
pub(crate) struct AllPrepared(());

/// Proof that no conversion commit has landed. Only the host constructs it,
/// from assessments that are all pending, before its first commit.
pub(crate) struct Uncommitted(());

/// Proof that the marker was raised and read back. Only the host constructs
/// it, after classifying the inventory again.
pub(crate) struct RaisedMarker<'a> {
    marker: &'a dyn ConversionMarker,
    database: &'a Path,
}

impl RaisedMarker<'_> {
    /// Re-reads the inventory and the marker. A conversion calls this before
    /// each durable commit step, so no commit lands under a marker that is not
    /// raised.
    pub(crate) fn verify(&self, owner: &RedbMaintenanceStorage) -> Result<(), ConversionFault> {
        let state = decide_inventory(self.database)
            .ok()
            .map(|inventory| self.marker.state(owner, self.database, inventory));
        if state == Some(Ok(ConversionMarkerState::Raised)) {
            Ok(())
        } else {
            Err(ConversionFault::new("marker_not_current"))
        }
    }
}

/// The marker step a registry carries: the change that makes the store
/// unreadable by the previous writer, made after preparation and before the
/// first commit, and undone on any stop before the first commit lands.
pub(crate) trait ConversionMarker: Sync {
    /// Classifies the inventory without changing a byte; an inventory the
    /// marker does not recognise is a refusal. Every inventory a cut `raise`
    /// can leave between the original and the completed marker MUST be
    /// reported as [`ConversionMarkerState::PartlyRaised`], never as
    /// `Original` or `Raised`: the host then restores or raises it again
    /// while no commit has landed, refuses it beside a landed commit, and
    /// [`RaisedMarker::verify`] accepts only `Raised`.
    fn state(
        &self,
        owner: &RedbMaintenanceStorage,
        database: &Path,
        inventory: FormatInventory,
    ) -> Result<ConversionMarkerState, ConversionRefusal>;

    /// Durably raises the marker. Idempotent, including over a partly raised
    /// marker left by a cut run; only its last durable step may make `state`
    /// report `Raised`.
    fn raise(
        &self,
        owner: &mut RedbMaintenanceStorage,
        database: &Path,
        prepared: &AllPrepared,
    ) -> Result<(), ConversionFault>;

    /// Durably restores the original marker from a raised or partly raised
    /// one. Idempotent.
    fn restore(
        &self,
        owner: &mut RedbMaintenanceStorage,
        database: &Path,
        uncommitted: &Uncommitted,
    ) -> Result<(), ConversionFault>;
}

/// One registered conversion. Each phase is idempotent and bounded by the
/// conversion's own record.
pub(crate) trait StorageConversion: Sync {
    /// Fixed name reported for this conversion.
    fn name(&self) -> &'static str;

    /// Reads the target and decides every refusal of this conversion without
    /// changing a byte.
    fn assess(
        &self,
        owner: &mut RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
        inputs: &StartupValidationInputs,
        options: &ConversionOptions,
    ) -> Result<ConversionAssessment, ConversionRefusal>;

    /// Reads, without changing a byte and without any refusal, only whether
    /// commits of this conversion have landed: `Pending` when none has,
    /// `Committing` or `Complete` otherwise. For a catalog conversion this is
    /// whether its cut fact or the new catalog is present. An error means the
    /// progress cannot be read. The host decides from it alone whether a
    /// refusal may restore the original marker.
    fn progress(
        &self,
        owner: &RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
    ) -> Result<ConversionAssessment, ConversionFault>;

    /// Durable, idempotent preparation. It runs before the marker step, and
    /// again on a rerun while no commit of any conversion has landed.
    fn prepare(
        &self,
        owner: &mut RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
        inputs: &StartupValidationInputs,
        options: &ConversionOptions,
    ) -> Result<(), ConversionFault>;

    /// Durable, idempotent commits under the raised marker.
    fn commit(
        &self,
        owner: &mut RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
        marker: &RaisedMarker<'_>,
        inputs: &StartupValidationInputs,
        options: &ConversionOptions,
    ) -> Result<(), ConversionFault>;
}

/// The conversions a binary runs, in their fixed order, and the marker step
/// they share. A registry with conversions always has a marker.
pub(crate) struct ConversionRegistry {
    marker: Option<&'static dyn ConversionMarker>,
    conversions: &'static [&'static dyn StorageConversion],
    /// Whether the catalog conversion's intake, preparation and predecessor
    /// validation (`ADR-0384` decisions 7 to 10 (iii)) run on a registry
    /// with no marker.
    intake: bool,
}

impl ConversionRegistry {
    /// The production binary registers the catalog conversion's intake,
    /// preparation and predecessor validation, and no marker or commit yet.
    pub(crate) const PRODUCTION: Self = Self {
        marker: None,
        conversions: &[],
        intake: true,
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
            intake: false,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct ConversionRequest {
    alias: OsString,
    options: ConversionOptions,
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
    let mut arguments = arguments.peekable();
    let mut options = ConversionOptions::default();
    // The host's own flags come first after the alias; the rest are start
    // arguments, which never carry them.
    loop {
        if arguments
            .peek()
            .is_some_and(|argument| argument == DRY_RUN_FLAG)
        {
            arguments.next();
            if options.dry_run.is_some() {
                return Some(Err("--dry-run was given more than once"));
            }
            match arguments.next() {
                Some(directory)
                    if !directory.is_empty()
                        && !directory.to_str().is_some_and(|d| d.starts_with('-')) =>
                {
                    options.dry_run = Some(PathBuf::from(directory));
                }
                _ => return Some(Err("--dry-run requires a scratch directory")),
            }
        } else if arguments
            .peek()
            .is_some_and(|argument| argument == ACCEPT_MISSING_PROMOTION_RECEIPT_FLAG)
        {
            arguments.next();
            if options.accept_missing_promotion_receipt {
                return Some(Err(
                    "--accept-missing-promotion-receipt was given more than once",
                ));
            }
            options.accept_missing_promotion_receipt = true;
        } else {
            break;
        }
    }
    let mut start_arguments = Vec::new();
    for argument in arguments {
        if argument == CONVERT_STORAGE_FLAG
            || argument == DRY_RUN_FLAG
            || argument == ACCEPT_MISSING_PROMOTION_RECEIPT_FLAG
        {
            return Some(Err(
                "--convert-storage, --dry-run and --accept-missing-promotion-receipt are given once, before the start arguments",
            ));
        }
        start_arguments.push(argument);
    }
    Some(Ok(ConversionRequest {
        alias,
        options,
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

/// What a refused run left behind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RefusedStore {
    /// Nothing changed in this run or any earlier one.
    Unchanged,
    /// An earlier run raised the marker and no commit had landed; this run
    /// restored the original marker.
    MarkerRestored,
    /// An earlier run committed part of the conversion; this run changed
    /// nothing.
    PartlyConverted,
    /// An earlier run raised the marker and a conversion's progress could
    /// not be read; this run changed nothing.
    MarkerLeftRaised,
    /// Step (ii) recovered and hydrated the store journal-free under its
    /// unchanged markers and logical content, and the recovered store was
    /// refused; its writer still serves it.
    PreparedOnly,
    /// The catalog cut has committed, by this run or an earlier one, and no
    /// earlier binary opens the store; the post-cut step was refused.
    CutCommitted,
}

/// Why a run ended without completing.
enum ConversionStop {
    Configuration(ServerConfigError),
    Refused {
        alias: Option<DatabaseAlias>,
        step: &'static str,
        refusal: Box<ConversionRefusal>,
        identity: Option<FormatInventory>,
        store: RefusedStore,
    },
    Interrupted {
        alias: DatabaseAlias,
        phase: &'static str,
        conversion: &'static str,
        fault: ConversionFault,
        restored: bool,
    },
    /// The catalog conversion's preparation or predecessor validation
    /// stopped. No marker was changed and every durable sub-step leaves a
    /// store the binary that wrote it opens.
    Unprepared {
        alias: DatabaseAlias,
        phase: &'static str,
        fault: ConversionFault,
    },
}

fn render_identity(identity: Option<DurableFormatIdentity>) -> String {
    identity.map_or_else(
        || "unknown".to_owned(),
        |identity| {
            format!(
                "alpha-{}.{}",
                identity.epoch().get(),
                identity.writer().get()
            )
        },
    )
}

impl fmt::Display for ConversionStop {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(error) => write!(formatter, "RDB-CONFIG-0001: {error}"),
            Self::Refused {
                alias,
                step,
                refusal,
                identity,
                store,
            } => {
                formatter.write_str("riffdbd storage conversion refused")?;
                if let Some(alias) = alias {
                    write!(formatter, " database_alias={}", alias.as_str())?;
                }
                write!(formatter, " step={step} reason={}", refusal.reason)?;
                if let Some((name, value)) = refusal.detail {
                    write!(formatter, " {name}={value}")?;
                }
                if let Some(inventory) = identity {
                    write!(
                        formatter,
                        " current={} binary={}",
                        render_identity(inventory.current_identity()),
                        render_identity(Some(current_durable_format_manifest().identity()))
                    )?;
                }
                write!(formatter, ": {}; ", refusal.remedy)?;
                formatter.write_str(match store {
                    RefusedStore::Unchanged => "the store was not changed",
                    RefusedStore::MarkerRestored => {
                        "an earlier run had raised the conversion marker and no conversion had committed, so the original marker was restored and the store is as it was before any conversion"
                    }
                    RefusedStore::PartlyConverted => {
                        "this run changed nothing, but an earlier run already partly converted the store, which only a rerun of this binary completes"
                    }
                    RefusedStore::PreparedOnly => {
                        "the store was recovered and made journal-free under its unchanged markers and is still served by the binary that wrote it; nothing was converted"
                    }
                    RefusedStore::MarkerLeftRaised => {
                        "this run changed nothing; an earlier run raised the conversion marker and whether a conversion had committed is not known, because its progress could not be read, so the marker was left raised and only a rerun of this binary completes the conversion"
                    }
                    RefusedStore::CutCommitted => {
                        "the catalog cut has committed and no earlier binary opens the store; only a rerun of this binary completes the conversion, and the verified backup taken with the old binary before the conversion is the only way back"
                    }
                })
            }
            Self::Interrupted {
                alias,
                phase,
                conversion,
                fault,
                restored,
            } => {
                write!(
                    formatter,
                    "riffdbd storage conversion stopped database_alias={} phase={phase} conversion={conversion} class={}; ",
                    alias.as_str(),
                    fault.class
                )?;
                formatter.write_str(if *restored {
                    "no conversion had committed and the original marker was restored; run the same command again"
                } else {
                    "the store is partly converted: run the same command again to complete it"
                })
            }
            Self::Unprepared {
                alias,
                phase,
                fault,
            } => write!(
                formatter,
                "riffdbd storage conversion stopped database_alias={} phase={phase} conversion={CATALOG_CONVERSION} class={}; no marker was changed and the binary that wrote the store still opens it; run the same command again",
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
        refusal: Box::new(ConversionRefusal::new(reason, remedy)),
        identity: None,
        store: RefusedStore::Unchanged,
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
    let path = database.database_path();
    // A read-only probe before custody, so an absent store is refused without
    // the owner creating anything in the backup root; decided again below.
    decide_inventory(path).map_err(|refusal| ConversionStop::Refused {
        alias: Some(alias.clone()),
        step: "format",
        refusal: Box::new(refusal),
        identity: None,
        store: RefusedStore::Unchanged,
    })?;
    // A running daemon holds this owner for its whole life; the host holds it
    // until it exits, so no daemon can start against the store meanwhile.
    let mut owner =
        RedbMaintenanceStorage::acquire_for_startup_recovery(path, database.backup_root())
            .map_err(|_| {
                refused(
                    Some(&alias),
                    "exclusive_owner",
                    "store_in_use",
                    "a running riffdbd or another maintenance owner holds this database, or its backup root is unavailable; stop the daemon and run the conversion again",
                )
            })?;
    edge("owner-held");
    let archives = database
        .archives()
        .iter()
        .filter_map(|archive| {
            archive.backup().map(|backup| {
                (
                    archive.path().to_path_buf(),
                    database.backup_root().join(backup.as_str()),
                )
            })
        })
        .collect::<Vec<_>>();
    let report = Run {
        alias: &alias,
        owner: &mut owner,
        database: path,
        inputs: &inputs,
        options: &request.options,
        archives: &archives,
    }
    .execute(registry);
    drop(owner);
    report
}

/// The durable-format inventory, read without opening the engine. Only an
/// absent store or unreadable inventory is refused here.
fn decide_inventory(database: &Path) -> Result<FormatInventory, ConversionRefusal> {
    match preflight_durable_format_path(database) {
        Ok(RedbDurableFormatPreflight::InitializeCurrent) => Err(ConversionRefusal::new(
            "no_store",
            "the configured database does not exist; there is nothing to convert",
        )),
        Ok(format) => Ok(FormatInventory::Classified(format)),
        Err(RedbDurableFormatPreflightError::Unavailable) => Err(ConversionRefusal::new(
            "format_unavailable",
            "the database and its format markers could not be read",
        )),
        Err(error) => Ok(FormatInventory::Refused(error)),
    }
}

const FOREIGN_FORMAT: ConversionRefusal = ConversionRefusal::new(
    "foreign_format",
    "the database's format marker inventory is unknown, ambiguous or corrupt, and no registered conversion recognises it; use the binary that wrote it",
);

/// One run under the held owner.
struct Run<'a> {
    alias: &'a DatabaseAlias,
    owner: &'a mut RedbMaintenanceStorage,
    database: &'a Path,
    inputs: &'a StartupValidationInputs,
    options: &'a ConversionOptions,
    /// Each configured archive's repository and base backup directory.
    archives: &'a [(PathBuf, PathBuf)],
}

impl<'a> Run<'a> {
    fn refused(
        &self,
        step: &'static str,
        refusal: ConversionRefusal,
        identity: Option<FormatInventory>,
        store: RefusedStore,
    ) -> ConversionStop {
        ConversionStop::Refused {
            alias: Some(self.alias.clone()),
            step,
            refusal: Box::new(refusal),
            identity,
            store,
        }
    }

    fn interrupted(
        &self,
        phase: &'static str,
        conversion: &'static str,
        fault: ConversionFault,
        restored: bool,
    ) -> ConversionStop {
        ConversionStop::Interrupted {
            alias: self.alias.clone(),
            phase,
            conversion,
            fault,
            restored,
        }
    }

    /// Classifies the inventory under the held owner.
    fn target(
        &self,
        marker: &dyn ConversionMarker,
    ) -> Result<ConversionTarget<'a>, ConversionStop> {
        let inventory = decide_inventory(self.database)
            .map_err(|refusal| self.refused("format", refusal, None, RefusedStore::Unchanged))?;
        let state = marker
            .state(&*self.owner, self.database, inventory)
            .map_err(|refusal| {
                self.refused("marker", refusal, Some(inventory), RefusedStore::Unchanged)
            })?;
        Ok(ConversionTarget {
            database: self.database,
            inventory,
            marker: state,
        })
    }

    /// Restores the original marker, then reports `stop`; a failed restore
    /// is reported in its place.
    fn restore_then(
        &mut self,
        marker: &dyn ConversionMarker,
        stop: impl FnOnce(&Self) -> ConversionStop,
    ) -> ConversionStop {
        match marker.restore(self.owner, self.database, &Uncommitted(())) {
            Ok(()) => {
                edge("restored");
                stop(self)
            }
            Err(fault) => self.interrupted("marker_restore", "marker", fault, false),
        }
    }

    fn execute(mut self, registry: &ConversionRegistry) -> Result<String, ConversionStop> {
        // 1. Decide, changing nothing.
        let Some(marker) = registry.marker else {
            let inventory = decide_inventory(self.database).map_err(|refusal| {
                self.refused("format", refusal, None, RefusedStore::Unchanged)
            })?;
            if registry.intake {
                return self.catalog_intake(inventory);
            }
            return match inventory {
                FormatInventory::Classified(RedbDurableFormatPreflight::OpenCurrent) => {
                    Ok(report(self.alias, "none", &[]))
                }
                FormatInventory::Refused(_) => Err(self.refused(
                    "format",
                    FOREIGN_FORMAT,
                    Some(inventory),
                    RefusedStore::Unchanged,
                )),
                FormatInventory::Classified(_) => Err(self.refused(
                    "format",
                    ConversionRefusal::new(
                        "no_conversion",
                        "this binary registers no conversion for this store; start riffdbd normally, or use the binary its release notes name",
                    ),
                    Some(inventory),
                    RefusedStore::Unchanged,
                )),
            };
        };
        if self.options.dry_run.is_some() {
            return Err(self.refused(
                "arguments",
                ConversionRefusal::new(
                    "dry_run_unavailable",
                    "this binary's registered conversions have no dry run",
                ),
                None,
                RefusedStore::Unchanged,
            ));
        }
        let target = self.target(marker)?;
        let found_raised = target.marker != ConversionMarkerState::Original;
        // The first refusal ends the assessments; the decision whether it may
        // restore the marker rests on every conversion's progress.
        let mut assessments = Vec::with_capacity(registry.conversions.len());
        for conversion in registry.conversions {
            match conversion.assess(self.owner, target, self.inputs, self.options) {
                Ok(assessment) => assessments.push(assessment),
                Err(refusal) => {
                    return Err(self.refuse_under(
                        marker,
                        registry,
                        target,
                        found_raised,
                        conversion.name(),
                        refusal,
                    ));
                }
            }
        }
        // Conversions commit in order, so completed ones precede at most one
        // committing one, which precedes pending ones; anything else, or a
        // commit under the original marker, was not written by this binary.
        let committed = assessments
            .iter()
            .any(|assessment| *assessment != ConversionAssessment::Pending);
        if !commit_order_is_valid(&assessments)
            || (committed
                && [
                    ConversionMarkerState::Original,
                    ConversionMarkerState::PartlyRaised,
                ]
                .contains(&target.marker))
        {
            return Err(self.refused(
                "marker",
                ConversionRefusal::new(
                    "foreign_inventory",
                    "the conversions' progress is not one this binary writes; this store was not converted by this binary",
                ),
                Some(target.inventory),
                if committed {
                    RefusedStore::PartlyConverted
                } else {
                    RefusedStore::Unchanged
                },
            ));
        }
        edge("assessed");
        // 2. Prepare and 3. mark, while no commit has landed.
        if !committed {
            for conversion in registry.conversions {
                if let Err(fault) =
                    conversion.prepare(self.owner, target, self.inputs, self.options)
                {
                    return Err(self.stop_uncommitted(
                        marker,
                        found_raised,
                        "prepare",
                        conversion.name(),
                        fault,
                    ));
                }
                edge("prepared");
            }
            if let Err(fault) = marker.raise(self.owner, target.database, &AllPrepared(())) {
                return Err(self.stop_uncommitted(marker, true, "marker", "marker", fault));
            }
            edge("marked");
        }
        let raised = RaisedMarker {
            marker,
            database: self.database,
        };
        if let Err(fault) = raised.verify(&*self.owner) {
            return Err(if committed {
                self.interrupted("marker", "marker", fault, false)
            } else {
                self.stop_uncommitted(marker, true, "marker", "marker", fault)
            });
        }
        let target = match self.target(marker) {
            Ok(target) => target,
            Err(stop) if committed => return Err(stop),
            Err(_) => {
                return Err(self.stop_uncommitted(
                    marker,
                    true,
                    "marker",
                    "marker",
                    ConversionFault::new("marker_not_current"),
                ));
            }
        };
        // 4. Commit, in registry order, each followed by a fresh assessment.
        let mut outcomes = Vec::with_capacity(registry.conversions.len());
        let mut landed = committed;
        for (conversion, assessment) in registry.conversions.iter().zip(assessments) {
            let outcome = if assessment == ConversionAssessment::Complete {
                "already_converted"
            } else {
                if let Err(fault) =
                    conversion.commit(self.owner, target, &raised, self.inputs, self.options)
                {
                    // Decision 10 (iv): until a commit has landed, not merely
                    // begun, the original marker is restored.
                    let still_pending = !landed
                        && conversion.assess(self.owner, target, self.inputs, self.options)
                            == Ok(ConversionAssessment::Pending);
                    return Err(if still_pending {
                        self.stop_uncommitted(marker, true, "commit", conversion.name(), fault)
                    } else {
                        self.interrupted("commit", conversion.name(), fault, false)
                    });
                }
                landed = true;
                edge("committed");
                if conversion.assess(self.owner, target, self.inputs, self.options)
                    != Ok(ConversionAssessment::Complete)
                {
                    return Err(self.interrupted(
                        "commit",
                        conversion.name(),
                        ConversionFault::new("commit_incomplete"),
                        false,
                    ));
                }
                "converted"
            };
            outcomes.push((conversion.name(), outcome));
        }
        Ok(report(
            self.alias,
            if found_raised {
                "already_raised"
            } else {
                "raised"
            },
            &outcomes,
        ))
    }

    /// A refusal from an assessment. Under the original marker it changes
    /// nothing. Under a raised marker it restores the original marker exactly
    /// when no commit of any conversion has landed, read from every
    /// conversion's progress (`ADR-0384` decision 10 (iv)); when a progress
    /// cannot be read the marker is left raised.
    fn refuse_under(
        &mut self,
        marker: &dyn ConversionMarker,
        registry: &ConversionRegistry,
        target: ConversionTarget<'_>,
        found_raised: bool,
        step: &'static str,
        refusal: ConversionRefusal,
    ) -> ConversionStop {
        // Under the original marker this binary has committed nothing, and
        // there is no marker to restore.
        if !found_raised {
            return self.refused(step, refusal, None, RefusedStore::Unchanged);
        }
        let progress = registry
            .conversions
            .iter()
            .map(|conversion| conversion.progress(&*self.owner, target))
            .collect::<Result<Vec<_>, _>>();
        let store = match progress {
            Ok(progress)
                if progress
                    .iter()
                    .all(|progress| *progress == ConversionAssessment::Pending) =>
            {
                return self.restore_then(marker, |run| {
                    run.refused(step, refusal, None, RefusedStore::MarkerRestored)
                });
            }
            Ok(_) => RefusedStore::PartlyConverted,
            Err(_) => RefusedStore::MarkerLeftRaised,
        };
        self.refused(step, refusal, None, store)
    }

    /// A failure before the first commit: the marker, if raised in this run
    /// or an earlier one, is restored.
    fn stop_uncommitted(
        &mut self,
        marker: &dyn ConversionMarker,
        raised: bool,
        phase: &'static str,
        conversion: &'static str,
        fault: ConversionFault,
    ) -> ConversionStop {
        if raised {
            self.restore_then(marker, |run| {
                run.interrupted(phase, conversion, fault, true)
            })
        } else {
            self.interrupted(phase, conversion, fault, false)
        }
    }
}

/// Completed conversions, then at most one committing, then pending ones.
fn commit_order_is_valid(assessments: &[ConversionAssessment]) -> bool {
    let rank = |assessment: &ConversionAssessment| match assessment {
        ConversionAssessment::Complete => 0,
        ConversionAssessment::Committing => 1,
        ConversionAssessment::Pending => 2,
    };
    assessments.windows(2).all(|pair| {
        rank(&pair[0]) < rank(&pair[1])
            || (rank(&pair[0]) == rank(&pair[1]) && pair[0] != ConversionAssessment::Committing)
    })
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
    use ConversionAssessment::{Committing, Complete, Pending};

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
                options: ConversionOptions::default(),
                start_arguments: vec!["--config".into(), "server.toml".into()],
            }))
        );
        assert_eq!(
            request(&[
                "--convert-storage",
                "default",
                "--dry-run",
                "scratch",
                "--accept-missing-promotion-receipt",
                "--config",
                "server.toml"
            ]),
            Some(Ok(ConversionRequest {
                alias: "default".into(),
                options: ConversionOptions {
                    dry_run: Some(PathBuf::from("scratch")),
                    accept_missing_promotion_receipt: true,
                },
                start_arguments: vec!["--config".into(), "server.toml".into()],
            }))
        );
        for invalid in [
            &["--convert-storage", "default", "--dry-run"][..],
            &["--convert-storage", "default", "--dry-run", "--config"],
            &[
                "--convert-storage",
                "default",
                "--dry-run",
                "a",
                "--dry-run",
                "b",
            ],
            &[
                "--convert-storage",
                "default",
                "--config",
                "server.toml",
                "--dry-run",
                "a",
            ],
            &[
                "--convert-storage",
                "default",
                "--accept-missing-promotion-receipt",
                "--accept-missing-promotion-receipt",
            ],
        ] {
            assert!(request(invalid).unwrap().is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn conversions_finish_in_registry_order() {
        for valid in [
            &[][..],
            &[Pending, Pending],
            &[Complete, Pending],
            &[Complete, Committing, Pending],
            &[Complete, Complete],
            &[Committing],
        ] {
            assert!(commit_order_is_valid(valid), "{valid:?}");
        }
        for invalid in [
            &[Pending, Complete][..],
            &[Pending, Committing],
            &[Committing, Committing],
            &[Committing, Complete],
        ] {
            assert!(!commit_order_is_valid(invalid), "{invalid:?}");
        }
    }

    #[test]
    fn the_report_is_one_closed_json_line() {
        let alias = DatabaseAlias::default_alias();
        assert_eq!(
            report(&alias, "none", &[]),
            "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[]}"
        );
        assert_eq!(
            report(&alias, "raised", &[("fixture-a", "converted")]),
            "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"raised\",\"conversions\":[{\"name\":\"fixture-a\",\"outcome\":\"converted\"}]}"
        );
    }
}
