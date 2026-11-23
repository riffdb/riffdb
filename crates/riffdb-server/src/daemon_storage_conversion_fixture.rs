//! The test-fixtures conversion registered only by the
//! `riffdbd-storage-conversion-fixture` binary (`PRT-008`).
//!
//! It exercises every phase of the conversion host without changing the
//! store's database file, markers or journal: its whole durable state lives in
//! three sibling files of the database. Assessment runs the complete offline
//! validator over a private copy with the host's validation inputs, so a key
//! inventory that does not cover the store is refused before any change.
//! Preparation writes the plan, the marker step writes the fixture marker,
//! and the commit phase appends a bounded number of steps to the ledger, one
//! atomic replacement per step, each after re-reading the marker.
use super::storage_conversion::{
    ConversionAssessment, ConversionFault, ConversionMarker, ConversionMarkerState,
    ConversionRefusal, ConversionRegistry, RaisedMarker, StorageConversion, edge,
};
use riffdb_storage_api::StartupValidationInputs;
use riffdb_storage_redb::{RedbDurableFormatPreflight, RedbOfflineIntegrityScrub};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

const PLAN_SUFFIX: &str = ".riffdb-conversion-fixture-plan";
const MARKER_SUFFIX: &str = ".riffdb-conversion-fixture-marker";
const LEDGER_SUFFIX: &str = ".riffdb-conversion-fixture-ledger";
const STAGING_SUFFIX: &str = ".staging";
const MARKER_BYTES: &[u8] = b"riffdb-conversion-fixture-marker/v1\n";
const PLAN_HEADER: &str = "riffdb-conversion-fixture-plan/v1\n";
const LEDGER_HEADER: &str = "riffdb-conversion-fixture-ledger/v1\n";
/// The fixed number of bounded commit steps.
const STEPS: u32 = 3;
/// Every fixture file is far smaller; a larger one is foreign.
const MAX_FIXTURE_FILE_BYTES: u64 = 256;

/// The registry the fixture binary runs: one marker step, one conversion.
pub(crate) const REGISTRY: ConversionRegistry =
    ConversionRegistry::new(&FixtureMarker, &[&FixtureConversion]);

struct FixtureMarker;
struct FixtureConversion;

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut value: OsString = database.as_os_str().to_owned();
    value.push(suffix);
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

/// Replaces `path` atomically: staging file, file sync, rename, directory
/// sync. A stale staging file from a cut run is replaced.
fn publish(path: &Path, bytes: &[u8], staged: &'static str) -> Result<(), ConversionFault> {
    let fault = |_| ConversionFault::new("fixture_io");
    let mut staging_name = path.as_os_str().to_owned();
    staging_name.push(STAGING_SUFFIX);
    let staging = PathBuf::from(staging_name);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&staging)
        .map_err(fault)?;
    file.write_all(bytes).map_err(fault)?;
    file.sync_all().map_err(fault)?;
    drop(file);
    edge(staged);
    fs::rename(&staging, path).map_err(fault)?;
    let parent = path.parent().ok_or(ConversionFault::new("fixture_io"))?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(fault)
}

/// The plan is a deterministic function of the stopped store, so a rerun
/// computes the same bytes and a changed store is refused.
fn expected_plan(database: &Path) -> Result<Vec<u8>, ConversionRefusal> {
    let length = fs::metadata(database)
        .map_err(|_| {
            ConversionRefusal::new(
                "fixture_store_unavailable",
                "the database file is unreadable",
            )
        })?
        .len();
    Ok(format!("{PLAN_HEADER}steps={STEPS}\ndatabase_bytes={length}\n").into_bytes())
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
    (0..=STEPS).find(|steps| ledger_bytes(*steps) == bytes)
}

impl ConversionMarker for FixtureMarker {
    fn state(&self, database: &Path) -> Result<ConversionMarkerState, ConversionRefusal> {
        match read_fixture_file(&sibling(database, MARKER_SUFFIX)).map_err(|()| foreign())? {
            None => Ok(ConversionMarkerState::Original),
            Some(bytes) if bytes == MARKER_BYTES => Ok(ConversionMarkerState::Raised),
            Some(_) => Err(foreign()),
        }
    }

    fn raise(
        &self,
        database: &Path,
        _prepared: &super::storage_conversion::AllPrepared,
    ) -> Result<(), ConversionFault> {
        publish(
            &sibling(database, MARKER_SUFFIX),
            MARKER_BYTES,
            "fixture-marker-staged",
        )
    }
}

impl StorageConversion for FixtureConversion {
    fn name(&self) -> &'static str {
        "fixture"
    }

    fn assess(
        &self,
        database: &Path,
        format: RedbDurableFormatPreflight,
        inputs: &StartupValidationInputs,
    ) -> Result<ConversionAssessment, ConversionRefusal> {
        if format != RedbDurableFormatPreflight::OpenCurrent {
            return Err(ConversionRefusal::new(
                "fixture_requires_current_format",
                "the conversion fixture converts only a store of this binary's format",
            ));
        }
        let plan = read_fixture_file(&sibling(database, PLAN_SUFFIX)).map_err(|()| foreign())?;
        let marker =
            read_fixture_file(&sibling(database, MARKER_SUFFIX)).map_err(|()| foreign())?;
        let ledger =
            read_fixture_file(&sibling(database, LEDGER_SUFFIX)).map_err(|()| foreign())?;
        // The plan precedes the marker and the marker precedes the ledger.
        if (plan.is_none() && marker.is_some()) || (marker.is_none() && ledger.is_some()) {
            return Err(foreign());
        }
        if plan.is_some() && plan != Some(expected_plan(database)?) {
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
        Ok(if steps == STEPS {
            ConversionAssessment::Complete
        } else {
            ConversionAssessment::Pending
        })
    }

    fn prepare(&self, database: &Path) -> Result<(), ConversionFault> {
        let plan = expected_plan(database).map_err(|_| ConversionFault::new("fixture_io"))?;
        publish(
            &sibling(database, PLAN_SUFFIX),
            &plan,
            "fixture-plan-staged",
        )
    }

    fn commit(&self, database: &Path, marker: &RaisedMarker<'_>) -> Result<(), ConversionFault> {
        let path = sibling(database, LEDGER_SUFFIX);
        let current = match read_fixture_file(&path)
            .map_err(|()| ConversionFault::new("fixture_io"))?
        {
            None => 0,
            Some(bytes) => ledger_steps(&bytes).ok_or(ConversionFault::new("fixture_ledger"))?,
        };
        for step in current + 1..=STEPS {
            marker.verify()?;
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
        for steps in 0..=STEPS {
            assert_eq!(ledger_steps(&ledger_bytes(steps)), Some(steps));
        }
        assert_eq!(ledger_steps(b""), None);
        assert_eq!(ledger_steps(&ledger_bytes(STEPS + 1)), None);
    }
}
