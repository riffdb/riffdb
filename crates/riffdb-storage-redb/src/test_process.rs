#![forbid(unsafe_code)]

//! Runs a unit test in a process of its own.
//!
//! The native locator pool is one per process
//! (`NativeLocatorPool::global`). A test that asserts its exact charged
//! total, or exhausts its capacity, owns that whole pool for its duration.
//! `cargo nextest` gives every test its own process; `cargo test` runs the
//! tests of a binary as threads of one process, where every other running
//! test charges and releases the same pool and the asserted totals race.
//! [`in_own_process`] makes such a test independent of the runner: in a
//! process-per-test runner it runs in place, otherwise it reruns exactly this
//! test in a child of the test binary and requires that the child ran it and
//! passed.

use std::process::Command;

/// Marks the child that runs exactly the named test.
const CHILD: &str = "RIFFDB_STORAGE_REDB_OWN_PROCESS_TEST";

/// Runs `body`, the test named `name` in module `module` (pass
/// `module_path!()`), with the process to itself.
pub(crate) fn in_own_process(module: &str, name: &str, body: impl FnOnce()) {
    // libtest names a test by its module path below the crate root.
    let module = module.split_once("::").map_or("", |(_, rest)| rest);
    let test = if module.is_empty() {
        name.to_owned()
    } else {
        format!("{module}::{name}")
    };
    let process_per_test =
        std::env::var_os("NEXTEST_EXECUTION_MODE").is_some_and(|mode| mode == "process-per-test");
    if process_per_test || std::env::var_os(CHILD).is_some_and(|child| child == *test) {
        body();
        return;
    }
    let output = Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", &test, "--test-threads", "1", "--nocapture"])
        .env(CHILD, &test)
        .output()
        .expect("run the test in its own process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{test} failed in its own process:\n{stdout}\n{stderr}"
    );
    // A misnamed test filters to nothing and exits successfully.
    assert!(
        stdout.contains("running 1 test") && stdout.contains("1 passed"),
        "{test} did not run in its own process:\n{stdout}\n{stderr}"
    );
}
