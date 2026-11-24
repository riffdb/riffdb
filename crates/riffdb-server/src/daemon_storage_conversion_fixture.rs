//! The test-fixtures conversions registered only by the
//! `riffdbd-storage-conversion-fixture` binary (`PRT-008`).
//!
//! They exercise every phase of the conversion host without changing the
//! store's database file, `.riffdb-format-v2` marker or journal.
//!
//! - The marker step models `ADR-0384` decision 13's two-step raise: it
//!   writes a fixture `.riffdb-format-v1` fence beside the current
//!   `.riffdb-format-v2`, then rewrites the fence as raised. The ordinary
//!   preflight refuses that pair as ambiguous, so a daemon refuses the store
//!   once the fence exists, and only this marker classifies it: partly raised
//!   after the first step, raised after the second. Restoring removes the
//!   fence.
//! - `RIFFDB_TEST_CONVERSION_FAIL=first-ledger` makes the first ledger step
//!   of a conversion stage its bytes and then fail before they land.
//! - Two conversions, `fixture-a` then `fixture-b`, each keep a plan and a
//!   ledger of three bounded commit steps in sibling files of the database,
//!   each file replaced atomically. Assessment reads the promotion receipt
//!   ledger through the host's exclusive owner and runs the complete offline
//!   validator over a private copy with the host's inputs.
use super::storage_conversion::{
    AllPrepared, ConversionAssessment, ConversionFault, ConversionMarker, ConversionMarkerState,
    ConversionOptions, ConversionRefusal, ConversionRegistry, ConversionTarget, FormatInventory,
    RaisedMarker, StorageConversion, Uncommitted, edge,
};
use riffdb_storage_api::StartupValidationInputs;
use riffdb_storage_redb::{
    RedbDurableFormatPreflight, RedbDurableFormatPreflightError, RedbMaintenanceStorage,
    RedbOfflineIntegrityScrub,
};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

const FENCE_SUFFIX: &str = ".riffdb-format-v1";
const STAGING_SUFFIX: &str = ".staging";
const PARTIAL_FENCE_BYTES: &[u8] = b"riffdb-conversion-fixture-fence/v1\nstate=fenced\n";
const FENCE_BYTES: &[u8] = b"riffdb-conversion-fixture-fence/v1\nstate=raised\n";
const PLAN_HEADER: &str = "riffdb-conversion-fixture-plan/v1\n";
const LEDGER_HEADER: &str = "riffdb-conversion-fixture-ledger/v1\n";
/// The fixed number of bounded commit steps of each conversion.
const STEPS: u32 = 3;
/// Every fixture file is far smaller; a larger one is foreign.
const MAX_FIXTURE_FILE_BYTES: u64 = 256;

/// The registry the fixture binary runs: one marker step, two conversions.
pub(crate) const REGISTRY: ConversionRegistry = ConversionRegistry::new(
    &FixtureMarker,
    &[
        &FixtureConversion {
            name: "fixture-a",
            plan: ".riffdb-conversion-fixture-a-plan",
            ledger: ".riffdb-conversion-fixture-a-ledger",
        },
        &FixtureConversion {
            name: "fixture-b",
            plan: ".riffdb-conversion-fixture-b-plan",
            ledger: ".riffdb-conversion-fixture-b-ledger",
        },
    ],
);

struct FixtureMarker;

struct FixtureConversion {
    name: &'static str,
    plan: &'static str,
    ledger: &'static str,
}

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut value: OsString = database.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

fn staging(path: &Path) -> PathBuf {
    let mut value = path.as_os_str().to_owned();
    value.push(STAGING_SUFFIX);
    PathBuf::from(value)
}

/// A bounded read of one fixture file; `None` when absent.
fn read_fixture_file(path: &Path) -> Result<Option<Vec<u8>>, ()> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.file_type().is_file() && metadata.len() <= MAX_FIXTURE_FILE_BYTES =>
        {
            fs::read(path).map(Some).map_err(|_| ())
        }
        Ok(_) => Err(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(()),
    }
}

const fn foreign() -> ConversionRefusal {
    ConversionRefusal::new(
        "foreign_inventory",
        "the conversion fixture's files are not in a state this binary wrote",
    )
}

fn io_fault(_: io::Error) -> ConversionFault {
    ConversionFault::new("fixture_io")
}

fn sync_parent(path: &Path) -> Result<(), ConversionFault> {
    let parent = path.parent().ok_or(ConversionFault::new("fixture_io"))?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(io_fault)
}

/// Replaces `path` atomically: staging file, file sync, rename, directory
/// sync. A stale staging file from a cut run is replaced.
fn publish(path: &Path, bytes: &[u8], staged: &'static str) -> Result<(), ConversionFault> {
    let staging = staging(path);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&staging)
        .map_err(io_fault)?;
    file.write_all(bytes).map_err(io_fault)?;
    file.sync_all().map_err(io_fault)?;
    drop(file);
    edge(staged);
    fs::rename(&staging, path).map_err(io_fault)?;
    sync_parent(path)
}

fn remove_if_present(path: &Path) -> Result<(), ConversionFault> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_fault(error)),
    }
}

/// The plan is a deterministic function of the stopped store, so a rerun
/// computes the same bytes and a changed store is refused.
fn expected_plan(name: &str, database: &Path) -> Result<Vec<u8>, ConversionRefusal> {
    let length = fs::metadata(database)
        .map_err(|_| {
            ConversionRefusal::new(
                "fixture_store_unavailable",
                "the database file is unreadable",
            )
        })?
        .len();
    Ok(
        format!("{PLAN_HEADER}conversion={name}\nsteps={STEPS}\ndatabase_bytes={length}\n")
            .into_bytes(),
    )
}

fn ledger_bytes(steps: u32) -> Vec<u8> {
    let mut ledger = LEDGER_HEADER.to_owned();
    for step in 1..=steps {
        ledger.push_str(&format!("step={step}\n"));
    }
    ledger.into_bytes()
}

/// The committed step count, or `None` for bytes this fixture never writes.
fn ledger_steps(bytes: &[u8]) -> Option<u32> {
    (1..=STEPS).find(|steps| ledger_bytes(*steps) == bytes)
}

impl ConversionMarker for FixtureMarker {
    fn state(
        &self,
        _owner: &RedbMaintenanceStorage,
        database: &Path,
        inventory: FormatInventory,
    ) -> Result<ConversionMarkerState, ConversionRefusal> {
        let fence = read_fixture_file(&sibling(database, FENCE_SUFFIX)).map_err(|()| foreign())?;
        match (fence, inventory) {
            (None, FormatInventory::Classified(_)) => Ok(ConversionMarkerState::Original),
            (
                Some(bytes),
                FormatInventory::Refused(RedbDurableFormatPreflightError::AmbiguousInventory),
            ) if bytes == FENCE_BYTES => Ok(ConversionMarkerState::Raised),
            (
                Some(bytes),
                FormatInventory::Refused(RedbDurableFormatPreflightError::AmbiguousInventory),
            ) if bytes == PARTIAL_FENCE_BYTES => Ok(ConversionMarkerState::PartlyRaised),
            _ => Err(ConversionRefusal::new(
                "foreign_format",
                "the format marker inventory is neither the original nor the conversion fixture's raised one",
            )),
        }
    }

    fn raise(
        &self,
        _owner: &mut RedbMaintenanceStorage,
        database: &Path,
        _prepared: &AllPrepared,
    ) -> Result<(), ConversionFault> {
        let fence = sibling(database, FENCE_SUFFIX);
        publish(&fence, PARTIAL_FENCE_BYTES, "fixture-marker-staged")?;
        edge("fixture-marker-fenced");
        publish(&fence, FENCE_BYTES, "fixture-marker-staged")
    }

    fn restore(
        &self,
        _owner: &mut RedbMaintenanceStorage,
        database: &Path,
        _uncommitted: &Uncommitted,
    ) -> Result<(), ConversionFault> {
        let fence = sibling(database, FENCE_SUFFIX);
        remove_if_present(&staging(&fence))?;
        remove_if_present(&fence)?;
        sync_parent(&fence)
    }
}

impl StorageConversion for FixtureConversion {
    fn name(&self) -> &'static str {
        self.name
    }

    fn assess(
        &self,
        owner: &mut RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
        inputs: &StartupValidationInputs,
        _options: &ConversionOptions,
    ) -> Result<ConversionAssessment, ConversionRefusal> {
        // Read through the host's exclusive owner, as the promotion receipt
        // join of `ADR-0379` decision 12 will be.
        owner.promotion_receipts().map_err(|_| {
            ConversionRefusal::new(
                "receipt_ledger",
                "the promotion receipt ledger in the backup root is unreadable",
            )
        })?;
        let current = matches!(
            (target.marker, target.inventory),
            (
                ConversionMarkerState::Original,
                FormatInventory::Classified(RedbDurableFormatPreflight::OpenCurrent),
            ) | (
                ConversionMarkerState::PartlyRaised | ConversionMarkerState::Raised,
                FormatInventory::Refused(RedbDurableFormatPreflightError::AmbiguousInventory),
            )
        );
        if !current {
            return Err(ConversionRefusal::new(
                "fixture_requires_current_format",
                "the conversion fixture converts only a store of this binary's format",
            ));
        }
        let database = target.database;
        let plan = read_fixture_file(&sibling(database, self.plan)).map_err(|()| foreign())?;
        let ledger = read_fixture_file(&sibling(database, self.ledger)).map_err(|()| foreign())?;
        // The plan precedes the marker and the marker precedes the ledger.
        if ledger.is_some() && (plan.is_none() || target.marker == ConversionMarkerState::Original)
        {
            return Err(foreign());
        }
        if plan.is_some() && plan != Some(expected_plan(self.name, database)?) {
            return Err(ConversionRefusal::new(
                "fixture_plan_mismatch",
                "the store changed after the conversion fixture prepared",
            ));
        }
        let steps = match ledger {
            None => 0,
            Some(bytes) => ledger_steps(&bytes).ok_or_else(foreign)?,
        };
        // The complete validator a start uses, over a private copy, with the
        // inputs the host built from the server configuration.
        RedbOfflineIntegrityScrub::from_inputs(database, inputs.clone())
            .run()
            .map_err(|_| {
                ConversionRefusal::new(
                    "validation",
                    "the store did not pass complete validation with the configured digest keys",
                )
            })?;
        Ok(match steps {
            0 => ConversionAssessment::Pending,
            STEPS => ConversionAssessment::Complete,
            _ => ConversionAssessment::Committing,
        })
    }

    fn progress(
        &self,
        _owner: &RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
    ) -> Result<ConversionAssessment, ConversionFault> {
        let ledger = read_fixture_file(&sibling(target.database, self.ledger))
            .map_err(|()| ConversionFault::new("fixture_progress"))?;
        Ok(match ledger.map(|bytes| ledger_steps(&bytes)) {
            None => ConversionAssessment::Pending,
            Some(None) => return Err(ConversionFault::new("fixture_progress")),
            Some(Some(STEPS)) => ConversionAssessment::Complete,
            Some(Some(_)) => ConversionAssessment::Committing,
        })
    }

    fn prepare(
        &self,
        _owner: &mut RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
        _inputs: &StartupValidationInputs,
        _options: &ConversionOptions,
    ) -> Result<(), ConversionFault> {
        let plan = expected_plan(self.name, target.database)
            .map_err(|_| ConversionFault::new("fixture_io"))?;
        publish(
            &sibling(target.database, self.plan),
            &plan,
            "fixture-plan-staged",
        )
    }

    fn commit(
        &self,
        owner: &mut RedbMaintenanceStorage,
        target: ConversionTarget<'_>,
        marker: &RaisedMarker<'_>,
        _inputs: &StartupValidationInputs,
        _options: &ConversionOptions,
    ) -> Result<(), ConversionFault> {
        let path = sibling(target.database, self.ledger);
        let current = match read_fixture_file(&path)
            .map_err(|()| ConversionFault::new("fixture_io"))?
        {
            None => 0,
            Some(bytes) => ledger_steps(&bytes).ok_or(ConversionFault::new("fixture_ledger"))?,
        };
        for step in current + 1..=STEPS {
            marker.verify(owner)?;
            if step == 1
                && std::env::var("RIFFDB_TEST_CONVERSION_FAIL").as_deref() == Ok("first-ledger")
            {
                fs::write(staging(&path), ledger_bytes(step)).map_err(io_fault)?;
                return Err(ConversionFault::new("fixture_injected"));
            }
            publish(&path, &ledger_bytes(step), "fixture-ledger-staged")?;
            edge("fixture-step-committed");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ledger_decodes_only_the_bytes_it_writes() {
        for steps in 1..=STEPS {
            assert_eq!(ledger_steps(&ledger_bytes(steps)), Some(steps));
        }
        assert_eq!(ledger_steps(b""), None);
        assert_eq!(ledger_steps(&ledger_bytes(0)), None);
        assert_eq!(ledger_steps(&ledger_bytes(STEPS + 1)), None);
    }
}
