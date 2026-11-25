#![forbid(unsafe_code)]
//! `riffdbd` whose conversion host runs the test-fixtures registry (`PRT-008`).
//!
//! `RIFFDB_TEST_CONVERSION_CUT=<edge>[#<n>]` aborts the process at the n-th
//! (default first) occurrence of a named phase edge.
//! `RIFFDB_TEST_CONVERSION_PAUSE=<edge>` prints one line to standard error at
//! the first occurrence of the edge and waits for one line on standard input.
//! `RIFFDB_TEST_CONVERSION_REGISTRY=production` runs the production registry
//! (the catalog conversion) instead of the fixture registry, and
//! `RIFFDB_TEST_CONVERSION_SCRATCH_LIMIT=<bytes>` lowers the scratch space a
//! dry run observes, and `RIFFDB_TEST_CONVERSION_SCRATCH_EXHAUSTED_AT=<edge>`
//! leaves it none from the first occurrence of the edge on.
use std::io::BufRead as _;
use std::sync::atomic::{AtomicU32, Ordering};

static SEEN: AtomicU32 = AtomicU32::new(0);
static PAUSED: AtomicU32 = AtomicU32::new(0);

fn main() -> std::process::ExitCode {
    if !riffdb_server::test_fixtures::install_storage_conversion_probe(|point| {
        if std::env::var("RIFFDB_TEST_CONVERSION_SCRATCH_EXHAUSTED_AT")
            .ok()
            .as_deref()
            == Some(point)
        {
            riffdb_server::test_fixtures::exhaust_storage_conversion_scratch();
        }
        if let Ok(cut) = std::env::var("RIFFDB_TEST_CONVERSION_CUT") {
            let (edge, occurrence) = cut.split_once('#').map_or((cut.as_str(), 1), |(edge, n)| {
                (edge, n.parse().expect("cut occurrence"))
            });
            if edge == point && SEEN.fetch_add(1, Ordering::SeqCst) + 1 == occurrence {
                std::process::abort();
            }
        }
        if std::env::var("RIFFDB_TEST_CONVERSION_PAUSE")
            .ok()
            .as_deref()
            == Some(point)
            && PAUSED.fetch_add(1, Ordering::SeqCst) == 0
        {
            eprintln!("riffdb-conversion-paused-v1\t{point}");
            let mut line = String::new();
            std::io::stdin()
                .lock()
                .read_line(&mut line)
                .expect("resume line");
        }
    }) {
        return std::process::ExitCode::FAILURE;
    }
    if let Ok(limit) = std::env::var("RIFFDB_TEST_CONVERSION_SCRATCH_LIMIT")
        && !riffdb_server::test_fixtures::install_storage_conversion_scratch_limit(
            limit.parse().expect("scratch limit"),
        )
    {
        return std::process::ExitCode::FAILURE;
    }
    if std::env::var("RIFFDB_TEST_CONVERSION_REGISTRY").as_deref() == Ok("production") {
        return riffdb_server::test_fixtures::riffdbd_main_with_production_conversion();
    }
    riffdb_server::test_fixtures::riffdbd_main_with_conversion_fixture()
}
